//! Multicall CLI: `boot`, `kernel`, `ctl`, `plugin`, `plugins`, `selftest`.

use agent::boot::{run_bootloader, BootConfig};
use agent::ctl::run_ctl;
use agent::engine::{resolve_engine, EngineMode, MockEngine};
use agent::error::{Error, Result};
use agent::kernel::{run_kernel, KernelExit, EXIT_RELOAD};
use agent::store::{
    discover_plugins, discover_tool_plugins, find_plugin, find_tool_plugin, load_env_file, next_id,
    now_ms, Address, Event, EventKind, InboxSpool, Layout, Outbound, PluginKind,
};
use serde_json::json;
use std::fs;
use std::os::unix::process::CommandExt;
use std::process::{Command, ExitCode};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn main() -> ExitCode {
    let layout = Layout::from_env();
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
        println!("{}", usage());
        return Ok(ExitCode::SUCCESS);
    };
    match cmd.as_str() {
        "-h" | "--help" | "help" => {
            println!("{}", usage());
            Ok(ExitCode::SUCCESS)
        }
        "-V" | "--version" => {
            println!("agent {}", env!("CARGO_PKG_VERSION"));
            Ok(ExitCode::SUCCESS)
        }
        "boot" => {
            let stop = register_signals()?;
            run_bootloader(BootConfig::from_env(layout.clone(), rest.to_vec()), stop)?;
            Ok(ExitCode::SUCCESS)
        }
        "kernel" => {
            let mode = if rest.iter().any(|a| a == "--mock") {
                EngineMode::Mock
            } else {
                EngineMode::Production
            };
            let engine = resolve_engine(layout, mode)?;
            let stop = register_signals()?;
            match run_kernel(layout.clone(), engine, stop)? {
                KernelExit::Shutdown => Ok(ExitCode::SUCCESS),
                KernelExit::Reload => Ok(ExitCode::from(EXIT_RELOAD as u8)),
            }
        }
        "ctl" => {
            run_ctl(layout, rest)?;
            Ok(ExitCode::SUCCESS)
        }
        "plugin" => run_comms_plugin(layout, rest),
        "plugins" => {
            let engines: Vec<_> = discover_plugins(layout, PluginKind::Engine)
                .into_iter()
                .map(|p| json!({ "name": p.name, "dir": p.dir, "manifest": p.manifest }))
                .collect();
            let comms: Vec<_> = discover_plugins(layout, PluginKind::Comms)
                .into_iter()
                .map(|p| json!({ "name": p.name, "dir": p.dir, "manifest": p.manifest }))
                .collect();
            let tools: Vec<_> = discover_tool_plugins(layout)
                .into_iter()
                .map(|p| json!({ "name": p.name, "dir": p.dir, "manifest": p.manifest }))
                .collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "engines": engines,
                    "comms": comms,
                    "tools": tools,
                }))?
            );
            Ok(ExitCode::SUCCESS)
        }
        "selftest" => {
            run_selftest()?;
            println!("SELFTEST_OK");
            Ok(ExitCode::SUCCESS)
        }
        other => Err(Error::msg(format!(
            "unknown command: {other}\n\n{}",
            usage()
        ))),
    }
}

fn run_comms_plugin(layout: &Layout, args: &[String]) -> Result<ExitCode> {
    let Some((name, rest)) = args.split_first() else {
        return Err(Error::msg("usage: agent plugin <name> [args...]"));
    };
    layout.ensure_dirs()?;
    let listen = if let Ok(plugin) = find_plugin(layout, PluginKind::Comms, name) {
        plugin.entrypoint("listen").ok_or_else(|| {
            Error::msg(format!(
                "comms plugin {name:?} lacks executable `listen` entrypoint"
            ))
        })?
    } else if let Some(tool_listen) = find_tool_plugin(layout, name, "listen") {
        tool_listen
    } else {
        return Err(Error::msg(format!(
            "plugin {name:?} not found (no comms or tool plugin with executable `listen`)"
        )));
    };
    let err = Command::new(&listen)
        .args(rest)
        .env("AGENT_ROOT", layout.root())
        .exec();
    Err(Error::msg(format!("executing {}: {err}", listen.display())))
}

fn register_signals() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(sig, Arc::clone(&stop))
            .map_err(|err| Error::io("registering signal handler", err))?;
    }
    Ok(stop)
}

/// Offline self-test verifying inbox → kernel → outbox round trip in an isolated temp dir.
fn run_selftest() -> Result<()> {
    let tmp = std::env::temp_dir().join(format!("agent-selftest-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let layout = Layout::new(tmp.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let engine = Arc::new(MockEngine::fixed("selftest-reply"));

    let handle = {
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
        let _ = handle.join();
        let _ = fs::remove_dir_all(&tmp);
        return Err(Error::msg("selftest kernel did not reach READY"));
    }

    InboxSpool::new(layout.inbox_dir()).push(&Event {
        id: next_id("self"),
        addr: Address::try_new("selftest:room")?,
        kind: EventKind::Message,
        sender: "tester".into(),
        trust: None,
        text: "ping".into(),
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    })?;

    let outbox_dir = layout.outbox_dir("selftest");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut got_reply = false;
    while Instant::now() < deadline {
        if let Ok(entries) = fs::read_dir(&outbox_dir) {
            for entry in entries.flatten() {
                if let Ok(raw) = fs::read_to_string(entry.path()) {
                    if let Ok(msg) = serde_json::from_str::<Outbound>(&raw) {
                        if msg.text == "selftest-reply" {
                            got_reply = true;
                            break;
                        }
                    }
                }
            }
        }
        if got_reply {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }

    stop.store(true, Ordering::Relaxed);
    let exit = handle
        .join()
        .map_err(|_| Error::msg("selftest kernel panicked"))??;
    let _ = fs::remove_dir_all(&tmp);
    if !got_reply || exit != KernelExit::Shutdown {
        return Err(Error::msg("selftest round trip failed"));
    }
    Ok(())
}

fn usage() -> &'static str {
    "Usage: agent <command> [args]\n\
     Commands:\n  \
       boot [--mock]                  Run Layer 0 watchdog supervising bin/current kernel\n  \
       kernel [--mock]                Run the file-spool microkernel\n  \
       plugin <comms> [args...]       Run a comms plugin's `listen` entrypoint\n  \
       plugins                        List discovered engine, comms, and tool plugins (JSON)\n  \
       ctl <subcommand>               Control spools, timers, reload, promote, or plugin ctl\n  \
       selftest                       Verify kernel offline (prints SELFTEST_OK)"
}
