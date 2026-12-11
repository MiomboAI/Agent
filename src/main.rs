//! Multicall CLI: `boot`, `kernel`, `turn`, `ctl`, `plugin`, `plugins`, `selftest`.

use krill::api_engine::{ApiEngine, ApiProtocol};
use krill::boot::{run_bootloader, BootConfig};
use krill::ctl::run_ctl;
use krill::engine::{
    resolve_engine, resolve_fallback_engine, Engine, EngineMode, MockEngine, TurnInterrupt,
    TurnRequest,
};
use krill::error::{Error, Result};
use krill::kernel::{run_kernel, run_kernel_with_fallback, KernelExit, EXIT_RELOAD};
use krill::store::{
    build_path_with_shim, create_private_dirs, discover_plugins, discover_tool_plugins,
    find_plugin, find_tool_plugin, next_id, now_ms, parse_env_file, Address, Event, EventKind,
    InboxSpool, Layout, Outbound, PluginKind, KRILL_ENV_FRESH_VAR,
};
use serde_json::json;
use std::fs;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const WORKER_SYSTEM_PROMPT: &str = "\
You are a focused worker subagent executing one delegated task in the current working directory.
- Tools (`bash`, `view_image`): chain inspect/edit/verify steps into compound commands; batch independent commands in parallel calls; use `view_image` to inspect local images.
- Stay strictly scoped to the delegated brief; do not spawn nested LLM workers unless explicitly requested.
- Reply concisely with exact outcomes, verified test/command results, and modified file paths.";

fn main() -> ExitCode {
    let layout = Layout::from_env();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("");
    // Apply `.env` once in single-threaded `main()` except for `boot` (which re-parses `.env`
    // fresh on every child spawn so edits & deletions take effect live), `selftest`/help, or when
    // `boot` already built a fresh child environment (`KRILL_ENV_FRESH=1`).
    if !matches!(
        cmd,
        "" | "-h" | "--help" | "help" | "-V" | "--version" | "selftest" | "boot"
    ) && std::env::var(KRILL_ENV_FRESH_VAR).as_deref() != Ok("1")
    {
        for (key, val) in parse_env_file(&layout.env_path()) {
            if key != KRILL_ENV_FRESH_VAR && std::env::var_os(&key).is_none() {
                std::env::set_var(&key, &val);
            }
        }
    }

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
            let mut mode = EngineMode::Production;
            for flag in rest {
                match flag.as_str() {
                    "--mock" => mode = EngineMode::Mock,
                    other => {
                        return Err(Error::invalid_input(format!(
                            "unknown kernel flag: {other} (supported: --mock)"
                        )));
                    }
                }
            }
            let engine = resolve_engine(layout, mode)?;
            let fallback = resolve_fallback_engine(layout, mode);
            let stop = register_signals()?;
            match run_kernel_with_fallback(layout.clone(), engine, fallback, stop)? {
                KernelExit::Shutdown => Ok(ExitCode::SUCCESS),
                KernelExit::Reload => Ok(ExitCode::from(u8::try_from(EXIT_RELOAD).unwrap_or(75))),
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
        other => Err(Error::invalid_input(format!(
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
            return Err(Error::invalid_input(format!(
                "usage: krill turn <openai|anthropic> (got {other:?})"
            )));
        }
    };

    let mut prompt = String::new();
    std::io::stdin()
        .read_to_string(&mut prompt)
        .map_err(|err| Error::io("reading prompt from stdin", err))?;
    if prompt.trim().is_empty() {
        return Err(Error::invalid_input(
            "krill turn requires a non-empty prompt on stdin",
        ));
    }

    let engine = ApiEngine::from_env(layout, protocol)?;
    let workdir = layout.resolve_workdir();
    if workdir == layout.workspace_dir() && !workdir.is_dir() {
        let _ = create_private_dirs(&workdir);
    }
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
    let path_env = build_path_with_shim(&layout.run_bin_dir());
    let env = vec![
        ("KRILL_ROOT".into(), layout.root().display().to_string()),
        ("KRILL_WORKDIR".into(), workdir.display().to_string()),
        ("KRILL_BIN".into(), current_exe),
        ("PATH".into(), path_env),
    ];

    let stop = register_signals()?;
    let interrupt_cb = |_mask: krill::engine::InterruptMask| {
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
        on_progress: None,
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
        return Err(Error::invalid_input("usage: krill plugin <name> [args...]"));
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

const FORCE_EXIT_SIGNAL_GAP: Duration = Duration::from_millis(500);

fn register_signals() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    let mut signals = signal_hook::iterator::Signals::new([
        signal_hook::consts::SIGINT,
        signal_hook::consts::SIGTERM,
    ])
    .map_err(|err| Error::io("registering signal handler", err))?;
    let stop_flag = Arc::clone(&stop);
    thread::Builder::new()
        .name("krill-signals".into())
        .spawn(move || {
            let mut first_at: Option<Instant> = None;
            for _sig in signals.forever() {
                match first_at {
                    None => {
                        first_at = Some(Instant::now());
                        stop_flag.store(true, Ordering::SeqCst);
                    }
                    // Ignore a second signal within 500 ms (e.g. foreground Ctrl-C pgrp SIGINT
                    // followed immediately by Layer 0 relaying SIGTERM) so graceful drain finishes;
                    // force-exit only on a deliberate second signal after the grace window.
                    Some(t) if t.elapsed() >= FORCE_EXIT_SIGNAL_GAP => {
                        std::process::exit(1);
                    }
                    Some(_) => {}
                }
            }
        })
        .map_err(|err| Error::io("spawning signal handler thread", err))?;
    Ok(stop)
}

struct SelftestGuard {
    tmp: PathBuf,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<Result<KernelExit>>>,
}

impl Drop for SelftestGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        let _ = fs::remove_dir_all(&self.tmp);
    }
}

/// Offline self-test verifying inbox → kernel → outbox round trip in an isolated temp dir.
fn run_selftest() -> Result<()> {
    let tmp = std::env::temp_dir().join(format!("krill-selftest-{}", next_id("run")));
    let _ = fs::remove_dir_all(&tmp);
    let layout = Layout::new(tmp.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let engine = Arc::new(MockEngine::fixed("selftest-reply"));

    let handle = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    let mut guard = SelftestGuard {
        tmp,
        stop: Arc::clone(&stop),
        handle: Some(handle),
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    while !layout.ready_path().exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    if !layout.ready_path().exists() {
        return Err(Error::timeout("selftest kernel did not reach READY"));
    }

    InboxSpool::new(layout.inbox_dir()).push(&Event {
        id: next_id("self"),
        addr: Address::try_new("selftest:room")?,
        kind: EventKind::Message,
        sender: "tester".into(),
        sender_id: None,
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
        thread::sleep(Duration::from_millis(10));
    }

    guard.stop.store(true, Ordering::Relaxed);
    let exit = guard
        .handle
        .take()
        .expect("selftest handle present")
        .join()
        .map_err(|_| Error::msg("selftest kernel panicked"))??;
    drop(guard);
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
