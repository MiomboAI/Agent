//! Control CLI (`agent ctl`) talking to the running kernel over `run/agent.sock`.

use crate::boot::promote_binary;
use crate::bus::send_ctl;
use crate::error::{Error, Result};
use crate::protocol::{Address, CtlOp, Event, EventKind};
use crate::store::{next_id, now_ms, Layout};
use serde_json::json;
use std::path::PathBuf;
use std::process::Command;

/// Execute one `agent ctl <args...>` invocation and print its JSON result to stdout.
///
/// # Errors
///
/// Returns an error if arguments are invalid, the socket cannot be reached, or the
/// kernel rejects the command.
pub fn run_ctl(layout: &Layout, args: &[String]) -> Result<()> {
    let Some((cmd, rest)) = args.split_first() else {
        return Err(Error::invalid_input(ctl_usage()));
    };
    match cmd.as_str() {
        "-h" | "--help" | "help" => {
            println!("{}", ctl_usage());
            Ok(())
        }
        "status" => print_response(send_ctl(&layout.socket_path(), CtlOp::Status)?),
        "reload" => print_response(send_ctl(&layout.socket_path(), CtlOp::Reload)?),
        "timers" => print_response(send_ctl(&layout.socket_path(), CtlOp::Timers)?),
        "cancel-timer" => {
            let id = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::invalid_input("usage: agent ctl cancel-timer <id>"))?;
            print_response(send_ctl(
                &layout.socket_path(),
                CtlOp::CancelTimer { id: id.clone() },
            )?)
        }
        "who" => {
            let adapter = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::invalid_input("usage: agent ctl who <adapter>"))?;
            print_response(send_ctl(
                &layout.socket_path(),
                CtlOp::Directory {
                    adapter: adapter.clone(),
                },
            )?)
        }
        "send" => {
            if rest.len() < 2 {
                return Err(Error::invalid_input(
                    "usage: agent ctl send <addr> <text...>",
                ));
            }
            let addr = Address::try_new(&rest[0])?;
            let text = rest[1..].join(" ");
            print_response(send_ctl(&layout.socket_path(), CtlOp::Send { addr, text })?)
        }
        "read" => {
            let Some(raw_addr) = rest.first() else {
                return Err(Error::invalid_input(
                    "usage: agent ctl read <addr> [--limit N] [--cursor C]",
                ));
            };
            let addr = Address::try_new(raw_addr)?;
            let mut limit = 20usize;
            let mut cursor = None;
            let mut i = 1;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--limit" if i + 1 < rest.len() => {
                        limit = rest[i + 1].parse().map_err(|_| {
                            Error::invalid_input("--limit must be a positive integer")
                        })?;
                        i += 2;
                    }
                    "--cursor" if i + 1 < rest.len() => {
                        cursor = Some(rest[i + 1].clone());
                        i += 2;
                    }
                    other => {
                        return Err(Error::invalid_input(format!(
                            "unknown read option: {other}"
                        )));
                    }
                }
            }
            print_response(send_ctl(
                &layout.socket_path(),
                CtlOp::Read {
                    addr,
                    limit,
                    cursor,
                },
            )?)
        }
        "wake" => run_wake(layout, rest),
        "event" => run_event(layout, rest),
        "promote" => run_promote(layout, rest),
        other => Err(Error::invalid_input(format!(
            "unknown ctl subcommand: {other}\n\n{}",
            ctl_usage()
        ))),
    }
}

fn run_wake(layout: &Layout, args: &[String]) -> Result<()> {
    let mut addr: Option<Address> = None;
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = Some(Address::try_new(&args[i + 1])?);
                i += 2;
            }
            other => {
                positional.push(other.to_string());
                i += 1;
            }
        }
    }
    if positional.len() < 2 {
        return Err(Error::invalid_input(
            "usage: agent ctl wake <delay_secs> <prompt...> [--addr <addr>]",
        ));
    }
    let delay_secs = positional[0]
        .parse::<u64>()
        .map_err(|_| Error::invalid_input("delay_secs must be a positive integer"))?;
    let prompt = positional[1..].join(" ");
    let addr = match addr {
        Some(a) => a,
        None => default_addr("wake")?,
    };
    print_response(send_ctl(
        &layout.socket_path(),
        CtlOp::Wake {
            delay_secs,
            addr,
            prompt,
        },
    )?)
}

fn run_event(layout: &Layout, args: &[String]) -> Result<()> {
    let mut addr: Option<Address> = None;
    let mut sender = "hook".to_string();
    let mut text = String::new();
    let mut kind = EventKind::Signal;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = Some(Address::try_new(&args[i + 1])?);
                i += 2;
            }
            "--sender" if i + 1 < args.len() => {
                sender = args[i + 1].clone();
                i += 2;
            }
            "--text" if i + 1 < args.len() => {
                text = args[i + 1].clone();
                i += 2;
            }
            "--kind" if i + 1 < args.len() => {
                kind = match args[i + 1].as_str() {
                    "signal" => EventKind::Signal,
                    "message" => EventKind::Message,
                    other => {
                        return Err(Error::invalid_input(format!(
                            "--kind must be signal or message, got {other}"
                        )));
                    }
                };
                i += 2;
            }
            other => {
                return Err(Error::invalid_input(format!(
                    "unknown event option: {other}"
                )));
            }
        }
    }
    if text.trim().is_empty() {
        return Err(Error::invalid_input(
            "usage: agent ctl event --text <text> [--addr <addr>] [--sender <name>] [--kind signal|message]",
        ));
    }
    let addr = match addr {
        Some(a) => a,
        None => default_addr("event")?,
    };
    let event = Event {
        id: next_id("evt"),
        addr,
        kind,
        sender,
        text,
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    };
    print_response(send_ctl(&layout.socket_path(), CtlOp::Event { event })?)
}

fn run_promote(layout: &Layout, args: &[String]) -> Result<()> {
    let Some(raw_bin) = args.first() else {
        return Err(Error::invalid_input(
            "usage: agent ctl promote <binary> [--addr <addr>] [--note <text>] [--skip-selftest] [--no-reload]",
        ));
    };
    let bin = PathBuf::from(raw_bin);
    let mut addr: Option<Address> = None;
    let mut note: Option<String> = None;
    let mut skip_selftest = false;
    let mut no_reload = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = Some(Address::try_new(&args[i + 1])?);
                i += 2;
            }
            "--note" if i + 1 < args.len() => {
                note = Some(args[i + 1].clone());
                i += 2;
            }
            "--skip-selftest" => {
                skip_selftest = true;
                i += 1;
            }
            "--no-reload" => {
                no_reload = true;
                i += 1;
            }
            other => {
                return Err(Error::invalid_input(format!(
                    "unknown promote option: {other}"
                )));
            }
        }
    }

    if !skip_selftest {
        let out = Command::new(&bin)
            .arg("selftest")
            .env_remove("AGENT_ROOT")
            .env_remove("AGENT_SOCK")
            .env_remove("AGENT_ENV_FILE")
            .output()
            .map_err(|err| {
                Error::boot(format!(
                    "running candidate selftest {}: {err}",
                    bin.display()
                ))
            })?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || !stdout.contains("SELFTEST_OK") {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(Error::boot(format!(
                "candidate selftest failed ({}): {}",
                out.status,
                stderr.trim()
            )));
        }
    }

    let notify_addr = match addr {
        Some(a) => a,
        None => default_addr("boot")?,
    };
    let outcome = promote_binary(layout, &bin, notify_addr, note.as_deref())?;
    let reloaded = if !no_reload && layout.socket_path().exists() {
        send_ctl(&layout.socket_path(), CtlOp::Reload)?.ok
    } else {
        false
    };

    let payload = json!({
        "ok": true,
        "release": outcome.release_path,
        "previous": outcome.previous_target,
        "reloaded": reloaded,
    });
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

fn default_addr(fallback_scope: &str) -> Result<Address> {
    if let Some(raw) = std::env::var("AGENT_ADDR")
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        return Address::try_new(raw);
    }
    Ok(Address::system(fallback_scope))
}

fn print_response(res: crate::protocol::RpcResponse) -> Result<()> {
    if !res.ok {
        return Err(Error::other(
            res.error.unwrap_or_else(|| "control request failed".into()),
        ));
    }
    if let Some(data) = res.data {
        println!("{}", serde_json::to_string_pretty(&data)?);
    }
    Ok(())
}

fn ctl_usage() -> &'static str {
    "Usage: agent ctl <command>\n\
     Commands:\n  \
       status                                            Show live kernel status\n  \
       send <addr> <text...>                             Send a message via an adapter\n  \
       read <addr> [--limit N] [--cursor C]              Read history via an adapter\n  \
       who <adapter>                                     Fetch adapter contact directory\n  \
       wake <delay_secs> <prompt...> [--addr <addr>]     Schedule a one-shot wake-up\n  \
       timers                                            List pending wake-ups\n  \
       cancel-timer <id>                                 Cancel a pending wake-up\n  \
       event --text <text> [--addr <addr>] [--sender S]  Enqueue an inbound event/signal\n  \
       reload                                            Drain and reload kernel under Layer 0\n  \
       promote <bin> [--addr A] [--note N] [--no-reload] Stage release binary and reload"
}
