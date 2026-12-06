//! Multicall binary entrypoint: `boot`, `kernel`, `adapter`, `ctl`, `detect`, `selftest`.

use agent::adapters::{
    cli::run_cli_adapter,
    slack::{run_slack_adapter, SlackConfig},
};
use agent::boot::{run_bootloader, BootConfig};
use agent::bus::send_ctl;
use agent::ctl::run_ctl;
use agent::engine::{detect_installed_clis, engine_from_env, EngineMode, MockEngine};
use agent::error::{Error, Result};
use agent::kernel::{run_kernel, KernelExit, EXIT_RELOAD};
use agent::protocol::{
    decode_frame, encode_frame, AdapterOp, Address, BusFrame, CtlOp, Event, EventKind, RpcResponse,
};
use agent::store::{load_env_file, next_id, now_ms, Layout};
use serde_json::json;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn main() -> ExitCode {
    let layout = Layout::from_env();
    // Load .env before spawning any threads (never overrides existing env vars).
    load_env_file(&layout.env_path());

    let args: Vec<String> = std::env::args().skip(1).collect();
    match dispatch(&layout, &args) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("agent: {err}");
            ExitCode::from(1)
        }
    }
}

fn dispatch(layout: &Layout, args: &[String]) -> Result<ExitCode> {
    let Some((cmd, rest)) = args.split_first() else {
        println!("{}", main_usage());
        return Ok(ExitCode::SUCCESS);
    };
    match cmd.as_str() {
        "-h" | "--help" | "help" => {
            println!("{}", main_usage());
            Ok(ExitCode::SUCCESS)
        }
        "-V" | "--version" => {
            println!("agent {}", env!("CARGO_PKG_VERSION"));
            Ok(ExitCode::SUCCESS)
        }
        "boot" => {
            let stop = register_shutdown_signals()?;
            let cfg = BootConfig::from_env(layout.clone(), rest.to_vec());
            run_bootloader(cfg, stop)?;
            Ok(ExitCode::SUCCESS)
        }
        "kernel" => {
            let mode = if rest.iter().any(|a| a == "--mock") {
                EngineMode::Mock
            } else {
                EngineMode::Production
            };
            let engine = engine_from_env(mode)?;
            let stop = register_shutdown_signals()?;
            match run_kernel(layout.clone(), engine, stop)? {
                KernelExit::Shutdown => Ok(ExitCode::SUCCESS),
                KernelExit::Reload => Ok(ExitCode::from(EXIT_RELOAD as u8)),
            }
        }
        "adapter" => run_adapter(layout, rest),
        "ctl" => {
            run_ctl(layout, rest)?;
            Ok(ExitCode::SUCCESS)
        }
        "detect" => {
            let entries: Vec<_> = detect_installed_clis()
                .into_iter()
                .map(|(kind, path)| {
                    json!({
                        "engine": kind.as_str(),
                        "path": path,
                        "default_model": kind.default_model(),
                        "default_effort": kind.default_effort(),
                    })
                })
                .collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "engines": entries }))?
            );
            Ok(ExitCode::SUCCESS)
        }
        "selftest" => {
            run_selftest()?;
            println!("SELFTEST_OK");
            Ok(ExitCode::SUCCESS)
        }
        other => Err(Error::invalid_input(format!(
            "unknown command: {other}\n\n{}",
            main_usage()
        ))),
    }
}

fn run_adapter(layout: &Layout, args: &[String]) -> Result<ExitCode> {
    let Some((kind, rest)) = args.split_first() else {
        return Err(Error::invalid_input("usage: agent adapter <slack|cli>"));
    };
    let stop = register_shutdown_signals()?;
    match kind.as_str() {
        "cli" => {
            let mut scope = "local".to_string();
            let mut i = 0;
            while i < rest.len() {
                if rest[i] == "--scope" && i + 1 < rest.len() {
                    scope = rest[i + 1].clone();
                    i += 2;
                } else {
                    return Err(Error::invalid_input(format!(
                        "unknown cli adapter option: {}",
                        rest[i]
                    )));
                }
            }
            run_cli_adapter(&layout.socket_path(), &scope, stop)?;
            Ok(ExitCode::SUCCESS)
        }
        "slack" => {
            let cfg = SlackConfig::from_env()?;
            run_slack_adapter(layout.socket_path(), cfg, stop)?;
            Ok(ExitCode::SUCCESS)
        }
        other => Err(Error::invalid_input(format!(
            "unknown adapter {other:?} (built-in: slack, cli)"
        ))),
    }
}

fn register_shutdown_signals() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(sig, Arc::clone(&stop))
            .map_err(|err| Error::io("registering signal handler", err))?;
    }
    Ok(stop)
}

/// Offline self-test verifying socket binding, durable inbox spooling, adapter RPC delivery,
/// and graceful shutdown without touching real credentials or external networks.
fn run_selftest() -> Result<()> {
    let tmp = std::env::temp_dir().join(format!("agent-v2-selftest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let layout = Layout::new(tmp.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let engine = Arc::new(MockEngine::fixed("selftest-reply"));

    let kernel_handle = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    while !layout.ready_path().exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    if !layout.ready_path().exists() {
        stop.store(true, Ordering::Relaxed);
        let _ = kernel_handle.join();
        let _ = std::fs::remove_dir_all(&tmp);
        return Err(Error::boot("selftest kernel did not reach READY"));
    }

    // Exercise status RPC + fake adapter message round trip.
    let status = send_ctl(&layout.socket_path(), CtlOp::Status)?;
    if !status.ok {
        stop.store(true, Ordering::Relaxed);
        let _ = kernel_handle.join();
        let _ = std::fs::remove_dir_all(&tmp);
        return Err(Error::protocol("selftest status returned ok=false"));
    }

    let mut stream = UnixStream::connect(layout.socket_path())
        .map_err(|err| Error::io("selftest connecting adapter", err))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.write_all(
        encode_frame(&BusFrame::Register {
            adapter: "selftest".into(),
        })?
        .as_bytes(),
    )?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    if !matches!(decode_frame(&line)?, BusFrame::Registered { .. }) {
        return Err(Error::protocol("selftest expected registered frame"));
    }

    let event = Event {
        id: next_id("self"),
        addr: Address::try_new("selftest:room")?,
        kind: EventKind::Message,
        sender: "tester".into(),
        text: "ping".into(),
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    };
    stream.write_all(encode_frame(&BusFrame::Event { event })?.as_bytes())?;
    line.clear();
    reader.read_line(&mut line)?;
    if !matches!(decode_frame(&line)?, BusFrame::EventAck { ok: true, .. }) {
        return Err(Error::protocol("selftest expected event ack"));
    }

    line.clear();
    reader.read_line(&mut line)?;
    let BusFrame::Req {
        id,
        op: AdapterOp::Send { text, .. },
    } = decode_frame(&line)?
    else {
        return Err(Error::protocol("selftest expected send req from kernel"));
    };
    if text != "selftest-reply" {
        return Err(Error::protocol(format!(
            "unexpected selftest reply: {text}"
        )));
    }
    stream.write_all(encode_frame(&BusFrame::Res(RpcResponse::ok(id, json!({}))))?.as_bytes())?;

    stop.store(true, Ordering::Relaxed);
    let exit = kernel_handle
        .join()
        .map_err(|_| Error::other("selftest kernel thread panicked"))??;
    let _ = std::fs::remove_dir_all(&tmp);
    if exit != KernelExit::Shutdown {
        return Err(Error::boot("selftest expected clean shutdown"));
    }
    Ok(())
}

fn main_usage() -> &'static str {
    "Usage: agent <command> [args]\n\
     Commands:\n  \
       boot [--mock]                  Run Layer 0 watchdog supervising bin/current kernel\n  \
       kernel [--mock]                Run the microkernel (Comms Bus, queues, timers, turns)\n  \
       adapter <slack|cli>            Run a Comms adapter connected to run/agent.sock\n  \
       ctl <subcommand>               Send a control command over run/agent.sock\n  \
       detect                         List locally installed CLI engines (JSON)\n  \
       selftest                       Verify kernel + bus offline (prints SELFTEST_OK)"
}
