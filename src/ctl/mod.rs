//! Control CLI (`krill ctl`) operating directly on file spools and comms/tool plugin `ctl` entrypoints.
//!
//! Organized into three clean submodules:
//! - `mod.rs`: command dispatch, dynamic plugin usage/hints, and plugin `ctl` execution
//! - `introspect`: read/curate self-introspection (`status`, `daemons`, `sessions`, `session [reset|compact|fork]`)
//! - `ops`: operational control (`check`, `promote`, `wake`, `event`, `cancel`, `restart`, `reload`)

mod introspect;
mod ops;

pub use ops::trigger_reload;

use crate::error::{Error, Result};
use crate::store::{
    discover_tool_plugins, find_plugin, find_tool_plugin, is_safe_identifier, Address, Layout,
    PluginInfo, PluginKind, TimerStore,
};
use serde_json::{json, Value};
use std::fmt::Write as _;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Result of dispatching one `krill ctl <args...>` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CtlDispatch {
    /// Executed directly in-process with formatted output (zero subprocess forks).
    InProcess(String),
    /// Resolved to an executable comms or tool plugin entrypoint (`ctl`).
    Plugin {
        /// Plugin executable path.
        program: PathBuf,
        /// Arguments forwarded directly to the plugin.
        args: Vec<String>,
    },
}

/// Dispatch one `krill ctl <args...>` command, running kernel builtins in-process and
/// resolving comms/tool plugins to their direct executable path.
///
/// # Errors
///
/// Returns an error if arguments are invalid, storage operations fail, or the plugin is missing.
pub fn dispatch_ctl(
    layout: &Layout,
    args: &[String],
    default_agent_addr: Option<&str>,
) -> Result<CtlDispatch> {
    let Some((cmd, rest)) = args.split_first() else {
        let tools = discover_tool_plugins(layout);
        return Err(Error::invalid_input(ctl_usage(&tools)));
    };
    if rest.iter().any(|a| matches!(a.as_str(), "-h" | "--help")) {
        if let Some(help) = builtin_help(cmd.as_str()) {
            return Ok(CtlDispatch::InProcess(help.to_string()));
        }
    }
    match cmd.as_str() {
        "-h" | "--help" | "help" => {
            let tools = discover_tool_plugins(layout);
            Ok(CtlDispatch::InProcess(ctl_usage(&tools)))
        }
        "status" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &introspect::status_value(layout, default_agent_addr),
        )?)),
        "daemons" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &introspect::daemons_value(layout),
        )?)),
        "sessions" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &introspect::sessions_value(layout, rest, default_agent_addr)?,
        )?)),
        "session" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &introspect::session_command_value(layout, rest)?,
        )?)),
        "check" => Ok(CtlDispatch::InProcess(ops::check_value(layout, rest)?)),
        "wake" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &ops::wake_value(layout, rest, default_agent_addr)?,
        )?)),
        "timers" => {
            let timers = TimerStore::new(layout.timers_dir()).list()?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "timers": timers }),
            )?))
        }
        "cancel-timer" => {
            let id = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::invalid_input("usage: krill ctl cancel-timer <id>"))?;
            let removed = TimerStore::new(layout.timers_dir()).cancel(id)?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "removed": removed }),
            )?))
        }
        "cancel" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &ops::cancel_value(layout, rest, default_agent_addr)?,
        )?)),
        "restart" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &ops::restart_daemon_value(layout, rest)?,
        )?)),
        "event" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &ops::event_value(layout, rest, default_agent_addr)?,
        )?)),
        "reload" => {
            if !rest.is_empty() {
                return Err(Error::invalid_input("usage: krill ctl reload"));
            }
            ops::trigger_reload(layout)?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "reloading": true }),
            )?))
        }
        "promote" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &ops::promote_value(layout, rest, default_agent_addr)?,
        )?)),
        "send" => {
            if rest.len() < 2 {
                return Err(Error::invalid_input(
                    "usage: krill ctl send <addr> <text...>",
                ));
            }
            let addr = Address::try_new(&rest[0])?;
            let mut plugin_args = vec!["send".to_string(), addr.to_string()];
            plugin_args.extend(rest[1..].iter().cloned());
            resolve_comms_ctl(layout, addr.plugin(), plugin_args)
        }
        "read" => {
            let Some(raw) = rest.first() else {
                return Err(Error::invalid_input(
                    "usage: krill ctl read <addr> [--limit N] [--cursor C]",
                ));
            };
            let addr = Address::try_new(raw)?;
            let mut plugin_args = vec!["read".to_string(), addr.to_string()];
            plugin_args.extend(rest[1..].iter().cloned());
            resolve_comms_ctl(layout, addr.plugin(), plugin_args)
        }
        "who" => {
            let plugin = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::invalid_input("usage: krill ctl who <plugin>"))?;
            resolve_comms_ctl(layout, plugin, vec!["who".to_string()])
        }
        "comms" => {
            let Some((plugin, plugin_args)) = rest.split_first() else {
                return Err(Error::invalid_input(
                    "usage: krill ctl comms <plugin> <args...>",
                ));
            };
            resolve_comms_ctl(layout, plugin, plugin_args.to_vec())
        }
        other => {
            if let Some(ctl) = find_tool_plugin(layout, other, "ctl") {
                return Ok(CtlDispatch::Plugin {
                    program: ctl,
                    args: rest.to_vec(),
                });
            }
            if is_valid_tool_name(other) {
                if let Some(non_exec) = find_non_executable_tool_ctl(layout, other) {
                    return Err(Error::msg(format!(
                        "tool plugin {other:?} entrypoint {} is not executable (run: chmod +x {})",
                        non_exec.display(),
                        non_exec.display()
                    )));
                }
            }
            let tools = discover_tool_plugins(layout);
            let hint = suggest_tool_plugin_for_subcommand(&tools, other)
                .map(|plugin| {
                    format!(
                        "\nhint: `{other}` is a command of tool plugin `{plugin}` — try: `krill ctl {plugin} {other} ...`"
                    )
                })
                .unwrap_or_default();
            Err(Error::invalid_input(format!(
                "unknown ctl subcommand: {other}{hint}\n\n{}",
                ctl_usage(&tools)
            )))
        }
    }
}

/// Execute one `krill ctl <args...>` command from the CLI.
///
/// # Errors
///
/// Returns an error if arguments are invalid, storage operations fail, or a plugin `ctl` fails.
pub fn run_ctl(layout: &Layout, args: &[String]) -> Result<()> {
    match dispatch_ctl(layout, args, None)? {
        CtlDispatch::InProcess(output) => {
            println!("{output}");
            Ok(())
        }
        CtlDispatch::Plugin { program, args } => exec_plugin_ctl(layout, &program, &args),
    }
}

pub(super) fn next_flag_value<'a>(
    args: &'a [String],
    i: &mut usize,
    flag: &str,
) -> Result<&'a str> {
    if *i + 1 >= args.len() {
        return Err(Error::invalid_input(format!("{flag} requires a value")));
    }
    let val = args[*i + 1].as_str();
    *i += 2;
    Ok(val)
}

fn resolve_comms_ctl(layout: &Layout, plugin_name: &str, args: Vec<String>) -> Result<CtlDispatch> {
    let plugin = find_plugin(layout, PluginKind::Comms, plugin_name)?;
    let ctl = plugin.entrypoint("ctl").ok_or_else(|| {
        Error::msg(format!(
            "comms plugin {plugin_name:?} does not provide a `ctl` entrypoint"
        ))
    })?;
    Ok(CtlDispatch::Plugin { program: ctl, args })
}

fn is_valid_tool_name(name: &str) -> bool {
    is_safe_identifier(name) && !matches!(name, "engines" | "comms" | "lib")
}

fn exec_plugin_ctl(layout: &Layout, ctl: &Path, args: &[String]) -> Result<()> {
    let mut cmd = Command::new(ctl);
    cmd.args(args).env("KRILL_ROOT", layout.root());
    if std::env::var_os("KRILL_BIN").is_none() {
        if let Ok(exe) = std::env::current_exe() {
            cmd.env("KRILL_BIN", exe);
        }
    }
    let err = cmd.exec();
    Err(Error::msg(format!("executing {}: {err}", ctl.display())))
}

pub(super) fn default_addr(fallback_scope: &str, explicit_addr: Option<&str>) -> Result<Address> {
    if let Some(raw) = explicit_addr.filter(|v| !v.trim().is_empty()) {
        return Address::try_new(raw);
    }
    if let Some(raw) = std::env::var("KRILL_ADDR")
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        return Address::try_new(raw);
    }
    Ok(Address::system(fallback_scope))
}

fn find_non_executable_tool_ctl(layout: &Layout, name: &str) -> Option<PathBuf> {
    for base in layout.plugin_search_dirs() {
        let candidate = base.join(name).join("ctl");
        if let Ok(meta) = fs::metadata(&candidate) {
            if meta.is_file() && (meta.permissions().mode() & 0o111 == 0) {
                return Some(candidate);
            }
        }
    }
    None
}

fn suggest_tool_plugin_for_subcommand<'a>(
    tools: &'a [PluginInfo],
    subcmd: &str,
) -> Option<&'a str> {
    for plugin in tools {
        if let Some(cmds) = plugin.manifest.get("commands").and_then(Value::as_array) {
            if cmds.iter().any(|c| c.as_str() == Some(subcmd)) {
                return Some(plugin.name.as_str());
            }
        }
    }
    None
}

fn ctl_usage(tools: &[PluginInfo]) -> String {
    let mut out = String::from(
        "Usage: krill ctl <command>\n\
         Commands:\n  \
           status                                            Show live self-introspection, active turns, daemons & plugins\n  \
           daemons                                           Show Layer 0 supervised daemons, PIDs, restarts & log paths\n  \
           sessions [--active] [--limit N]                   List all active & recent sessions (with token/cache telemetry)\n  \
           session <addr|session_id> [--tail N]              Inspect any session's live state, transcript, usage & events\n  \
           session reset <addr>                              Start a fresh context window for <addr> (L2 remains lossless)\n  \
           session compact <addr> <summary...>               Replace <addr>'s working context with a curated checkpoint\n  \
           session fork <src-addr> <dst-addr>                Branch <src-addr>'s working session into <dst-addr>\n  \
           cancel [addr]                                     Cancel an in-flight turn cleanly between tool steps\n  \
           restart <daemon|all>                              Hot-restart a Layer 0 supervised daemon (or all daemons)\n  \
           check [--binary <path>] [--skip-plugins]          Verify binary selftest, Python plugins & JSON configs\n  \
           send <addr> <text...>                             Send via comms plugin ctl\n  \
           read <addr> [--limit N] [--cursor C]              Read history via comms plugin ctl\n  \
           who <plugin>                                      List contacts/peers via comms plugin ctl\n  \
           comms <plugin> <args...>                          Invoke arbitrary comms plugin ctl\n  \
           <tool> <args...>                                  Invoke any discovered tool plugin (`krill plugins`)\n  \
           wake <delay_secs> <prompt...> [--addr A] [--every S]  Schedule one-shot or recurring wake-up\n  \
           timers                                            List pending wake-ups\n  \
           cancel-timer <id>                                 Cancel a pending wake-up\n  \
           event --text <text> [--addr <addr>] [--sender S]  Drop an event directly into state/inbox/\n  \
           reload                                            Trigger graceful kernel reload\n  \
           promote <bin> [--addr A] [--note N] [--no-reload] Verify, stage binary and reload under Layer 0",
    );
    if !tools.is_empty() {
        out.push_str("\nTool plugins (`krill ctl <tool> <cmd>`):");
        for plugin in tools {
            let cmds: Vec<&str> = plugin
                .manifest
                .get("commands")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if cmds.is_empty() {
                let desc = plugin
                    .manifest
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("tool plugin");
                let _ = write!(out, "\n  {:<16} {desc}", plugin.name);
            } else {
                let _ = write!(out, "\n  {:<16} {}", plugin.name, cmds.join(" | "));
            }
        }
    }
    out
}

fn builtin_help(cmd: &str) -> Option<&'static str> {
    Some(match cmd {
        "status" => "usage: krill ctl status\n\nShow live self-introspection, active turns, daemons & plugins.",
        "daemons" => "usage: krill ctl daemons\n\nShow Layer 0 supervised daemons, PIDs, restarts & log paths.",
        "sessions" => "usage: krill ctl sessions [--active] [--limit N]\n\nList active & recent sessions with token/cache telemetry.",
        "session" => "usage: krill ctl session <addr|session_id> [--tail N] | reset <addr> | compact <addr> <summary...> | fork <src> <dst>",
        "check" => "usage: krill ctl check [--binary <path>] [--skip-plugins]\n\nVerify binary selftest, Python plugins & JSON configs.",
        "wake" => "usage: krill ctl wake <delay_secs> <prompt...> [--addr <addr>] [--every <secs>]",
        "timers" => "usage: krill ctl timers\n\nList pending scheduled wake-ups.",
        "cancel-timer" => "usage: krill ctl cancel-timer <id>\n\nCancel a pending scheduled wake-up.",
        "cancel" => "usage: krill ctl cancel [addr]\n\nCancel an in-flight turn cleanly between tool steps.",
        "restart" => "usage: krill ctl restart <daemon|all>\n\nHot-restart a Layer 0 supervised daemon (or all daemons).",
        "event" => "usage: krill ctl event --text <text> [--addr <addr>] [--sender S] [--trust owner|lead|peer|external] [--kind signal|message]",
        "reload" => "usage: krill ctl reload\n\nTrigger graceful kernel reload after in-flight turns drain (re-reads .env under Layer 0).",
        "promote" => "usage: krill ctl promote <binary> [--addr <addr>] [--note <text>] [--skip-selftest] [--skip-plugins] [--no-reload]",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ctl_reload_help_and_unknown_args_never_trigger_live_reload() {
        let dir = std::env::temp_dir().join(format!("krill-ctl-help-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let layout = Layout::new(dir.clone());

        let help = dispatch_ctl(&layout, &["reload".into(), "--help".into()], None)
            .expect("reload --help should succeed");
        match help {
            CtlDispatch::InProcess(txt) => assert!(txt.contains("usage: krill ctl reload")),
            CtlDispatch::Plugin { .. } => panic!("expected in-process help"),
        }
        assert!(
            !layout.reload_path().exists(),
            "reload --help must not write run/reload"
        );

        let err = dispatch_ctl(&layout, &["reload".into(), "--bogus".into()], None);
        assert!(err.is_err(), "reload --bogus must be rejected");
        assert!(
            !layout.reload_path().exists(),
            "reload --bogus must not write run/reload"
        );

        let ok = dispatch_ctl(&layout, &["reload".into()], None).expect("bare reload works");
        match ok {
            CtlDispatch::InProcess(txt) => assert!(txt.contains("\"reloading\": true")),
            CtlDispatch::Plugin { .. } => panic!("expected in-process reload"),
        }
        assert!(layout.reload_path().exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
