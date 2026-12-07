//! Plugin discovery across override, instance-local, and bundled directories.

use super::Layout;
use crate::error::{Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// Plugin category (`engines` or `comms`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginKind {
    /// Engine runner plugin (`plugins/engines/<name>/run`).
    Engine,
    /// Comms adapter plugin (`plugins/comms/<name>/listen` and optional `ctl`).
    Comms,
}

impl PluginKind {
    /// Directory name under `plugins/`.
    #[must_use]
    pub const fn dir_name(self) -> &'static str {
        match self {
            Self::Engine => "engines",
            Self::Comms => "comms",
        }
    }
}

/// Discovered plugin directory and optional `plugin.json` manifest.
#[derive(Debug, Clone)]
pub struct PluginInfo {
    /// Plugin name (directory basename).
    pub name: String,
    /// Plugin directory on disk.
    pub dir: PathBuf,
    /// Parsed `plugin.json` metadata if present.
    pub manifest: Value,
}

impl PluginInfo {
    /// Locate an executable entrypoint inside this plugin folder (e.g. `"run"`, `"listen"`, `"ctl"`).
    #[must_use]
    pub fn entrypoint(&self, name: &str) -> Option<PathBuf> {
        let path = self.dir.join(name);
        is_executable_file(&path).then_some(path)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManifestPolicy {
    Optional,
    Required,
}

fn disabled_plugins() -> HashSet<String> {
    std::env::var("AGENT_DISABLED_PLUGINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn scan_plugin_dirs(
    dirs: impl IntoIterator<Item = PathBuf>,
    policy: ManifestPolicy,
    exclude: &[&str],
) -> Vec<PluginInfo> {
    let disabled = disabled_plugins();
    let mut found: BTreeMap<String, PluginInfo> = BTreeMap::new();
    for dir in dirs {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
            else {
                continue;
            };
            if name.starts_with('.')
                || exclude.contains(&name.as_str())
                || disabled.contains(&name.to_ascii_lowercase())
                || found.contains_key(&name)
            {
                continue;
            }
            let raw = fs::read_to_string(path.join("plugin.json")).ok();
            if policy == ManifestPolicy::Required && raw.is_none() {
                continue;
            }
            let manifest = raw
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or(Value::Null);
            found.insert(
                name.clone(),
                PluginInfo {
                    name,
                    dir: path,
                    manifest,
                },
            );
        }
    }
    found.into_values().collect()
}

/// Discover all plugins of `kind` across [`Layout::plugin_search_dirs`] (first match wins).
#[must_use]
pub fn discover_plugins(layout: &Layout, kind: PluginKind) -> Vec<PluginInfo> {
    let dirs = layout
        .plugin_search_dirs()
        .into_iter()
        .map(|base| base.join(kind.dir_name()));
    scan_plugin_dirs(dirs, ManifestPolicy::Optional, &[])
}

/// Resolve one named plugin of `kind`.
///
/// # Errors
///
/// Returns an error if the plugin name is invalid or not found.
pub fn find_plugin(layout: &Layout, kind: PluginKind, name: &str) -> Result<PluginInfo> {
    let clean = name.trim();
    if clean.is_empty()
        || !clean
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        return Err(Error::msg(format!("invalid plugin name: {name:?}")));
    }
    discover_plugins(layout, kind)
        .into_iter()
        .find(|p| p.name == clean)
        .ok_or_else(|| Error::msg(format!("{} plugin not found: {clean}", kind.dir_name())))
}

/// Discover standalone tool plugins directly under `plugins/<name>/` (such as `plugins/memory/`).
///
/// Ignores the built-in category folders (`engines`, `comms`, `lib`) and requires a `plugin.json`
/// manifest so helper folders are not misreported as plugins.
#[must_use]
pub fn discover_tool_plugins(layout: &Layout) -> Vec<PluginInfo> {
    scan_plugin_dirs(
        layout.plugin_search_dirs(),
        ManifestPolicy::Required,
        &["engines", "comms", "lib"],
    )
}

/// Locate an optional standalone plugin entrypoint under `<plugins_dir>/<subdir>/<entrypoint>`
/// (e.g. `plugins/memory/ctl`).
#[must_use]
pub fn find_tool_plugin(layout: &Layout, subdir: &str, entrypoint: &str) -> Option<PathBuf> {
    if disabled_plugins().contains(&subdir.to_ascii_lowercase()) {
        return None;
    }
    for base in layout.plugin_search_dirs() {
        let candidate = base.join(subdir).join(entrypoint);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
        .unwrap_or(false)
}
