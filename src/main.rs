//! Multicall CLI: `boot`, `kernel`, `turn`, `ctl`, `plugin`, `plugins`, `selftest`.

use krill::api_engine::{ApiEngine, ApiProtocol};
use krill::boot::{run_bootloader, BootConfig};
use krill::ctl::run_ctl;
use krill::engine::{resolve_engine, Engine, EngineMode, MockEngine, TurnInterrupt, TurnRequest};
use krill::error::{Error, Result};
use krill::kernel::{run_kernel, KernelExit, EXIT_RELOAD};
use krill::store::{
    discover_plugins, discover_tool_plugins, find_plugin, find_tool_plugin, load_env_file, next_id,
    now_ms, Address, Event, EventKind, InboxSpool, Layout, Outbound, PluginKind,
};
use serde_json::json;
use std::fs;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const WORKER_SYSTEM_PROMPT: &str = "\
You are a focused worker subagent executing one delegated task in the current working directory.
- Tools (`bash`, `view_image`): chain inspect/edit/verify steps into compound commands; batch independent commands in parallel calls; use `view_image` to inspect local images.
- Stay strictly scoped to the delegated brief; do not spawn nested LLM workers unless explicitly requested.
- Reply concisely with exact outcomes, verified test/command results, and modified file paths.";

fn main() -> ExitCode {
    let layout = Layout::from_env();
    load_env_file(&layout.env_path());

    let args: Vec<String> = std::env::args().skip(1).collect();
    match dispatch(&layout, &args) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("krill: {err}");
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
            println!("krill {}", env!("CARGO_PKG_VERSION"));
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
        "turn" => run_turn_cmd(layout, rest),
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

fn run_turn_cmd(layout: &Layout, args: &[String]) -> Result<ExitCode> {
    let raw_proto = args
        .first()
        .map(String::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .or_else(|| std::env::var("KRILL_ENGINE").ok())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let protocol = match raw_proto.as_str() {
        "openai" => ApiProtocol::OpenAi,
        "anthropic" => ApiProtocol::Anthropic,
        other => {
            return Err(Error::msg(format!(
                "usage: krill turn <openai|anthropic> (got {other:?})"
            )));
        }
    };

    let mut prompt = String::new();
    std::io::stdin()
        .read_to_string(&mut prompt)
        .map_err(|err| Error::io("reading prompt from stdin", err))?;
    if prompt.trim().is_empty() {
        return Err(Error::msg(
            "krill turn requires a non-empty prompt on stdin",
        ));
    }

    let engine = ApiEngine::from_env(layout, protocol)?;
    let workdir = std::env::var("KRILL_WORKDIR")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| layout.root().to_path_buf()));
    let session_id = std::env::var("KRILL_SESSION_ID")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    let needs_system = session_id
        .as_deref()
        .is_none_or(|sid| engine.session_needs_system(sid));
    let system_prompt = needs_system.then(|| {
        std::env::var("KRILL_SYSTEM_PROMPT")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| WORKER_SYSTEM_PROMPT.to_string())
    });

    let current_exe = std::env::current_exe()
        .unwrap_or_else(|_| PathBuf::from("krill"))
        .display()
        .to_string();
    let run_bin = layout.run_bin_dir();
    let path_env = match std::env::var("PATH") {
        Ok(existing) if !existing.is_empty() && run_bin.is_dir() => {
            let bin_str = run_bin.display().to_string();
            if existing.split(':').any(|p| p == bin_str) {
                existing
            } else {
                format!("{bin_str}:{existing}")
            }
        }
        Ok(existing) => existing,
        Err(_) => run_bin.display().to_string(),
    };
    let env = vec![
        ("KRILL_ROOT".into(), layout.root().display().to_string()),
        ("KRILL_WORKDIR".into(), workdir.display().to_string()),
        ("KRILL_BIN".into(), current_exe),
        ("PATH".into(), path_env),
    ];

    let stop = register_signals()?;
    let interrupt_cb = || {
        stop.load(Ordering::Relaxed)
            .then_some(TurnInterrupt::Cancel)
    };
    let req = TurnRequest {
        system: system_prompt.as_deref(),
        prompt: &prompt,
        session_id: session_id.as_deref(),
        workdir: &workdir,
        env: &env,
        on_delta: None,
        poll_interrupt: Some(&interrupt_cb as krill::engine::InterruptCallback<'_>),
    };

    let result = engine.run_turn(&req)?;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "response": result.response,
            "session_id": result.session_id,
            "served_model": result.served_model,
            "usage": result.usage,
        }))?
    );
    Ok(ExitCode::SUCCESS)
}

fn run_comms_plugin(layout: &Layout, args: &[String]) -> Result<ExitCode> {
    let Some((name, rest)) = args.split_first() else {
        return Err(Error::msg("usage: krill plugin <name> [args...]"));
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
        .env("KRILL_ROOT", layout.root())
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
    let tmp = std::env::temp_dir().join(format!("krill-selftest-{}", std::process::id()));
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
    "Usage: krill <command> [args]\n\
     Commands:\n  \
       boot [--mock]                  Run Layer 0 watchdog supervising bin/current kernel\n  \
       kernel [--mock]                Run the file-spool microkernel\n  \
       turn <openai|anthropic>        Run one native API engine turn (stdin prompt → stdout JSON)\n  \
       plugin <comms> [args...]       Run a comms plugin's `listen` entrypoint\n  \
       plugins                        List discovered engine, comms, and tool plugins (JSON)\n  \
       ctl <subcommand>               Control spools, timers, reload, promote, or plugin ctl\n  \
       selftest                       Verify kernel offline (prints SELFTEST_OK)"
}
