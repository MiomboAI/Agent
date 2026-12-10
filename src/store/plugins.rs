//! Plugin discovery across override, instance-local, and bundled directories.

use super::fs::{is_executable_file, is_safe_identifier};
use super::Layout;
use crate::error::{Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

const RESERVED_PLUGIN_DIRS: &[&str] = &["engines", "comms", "lib"];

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
#[derive(Debug, Clone, PartialEq, Eq)]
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
        if !is_safe_identifier(name) {
            return None;
        }
        let path = self.dir.join(name);
        is_executable_file(&path).then_some(path)
    }

    /// Safe single-segment workspace config filenames declared under `manifest["config_files"]`.
    #[must_use]
    pub fn config_files(&self) -> Vec<&str> {
        self.manifest
            .get("config_files")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.contains('/') && !s.contains(".."))
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManifestPolicy {
    Optional,
    Required,
}

fn disabled_plugins() -> HashSet<String> {
    std::env::var("KRILL_DISABLED_PLUGINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn read_plugin_manifest(dir: &Path) -> Option<Value> {
    let raw = fs::read_to_string(dir.join("plugin.json")).ok()?;
    Some(serde_json::from_str(&raw).unwrap_or(Value::Null))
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
            let manifest = match read_plugin_manifest(&path) {
                Some(m) => m,
                None if policy == ManifestPolicy::Required => continue,
                None => Value::Null,
            };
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

/// Resolve one named plugin of `kind` directly across [`Layout::plugin_search_dirs`] (first match wins).
///
/// # Errors
///
/// Returns an error if the plugin name is invalid, disabled, or not found.
pub fn find_plugin(layout: &Layout, kind: PluginKind, name: &str) -> Result<PluginInfo> {
    let clean = name.trim();
    if !is_safe_identifier(clean) {
        return Err(Error::invalid_input(format!(
            "invalid plugin name: {name:?}"
        )));
    }
    if disabled_plugins().contains(&clean.to_ascii_lowercase()) {
        return Err(Error::msg(format!(
            "{} plugin is disabled: {clean}",
            kind.dir_name()
        )));
    }
    for base in layout.plugin_search_dirs() {
        let dir = base.join(kind.dir_name()).join(clean);
        if dir.is_dir() {
            let manifest = read_plugin_manifest(&dir).unwrap_or(Value::Null);
            return Ok(PluginInfo {
                name: clean.to_string(),
                dir,
                manifest,
            });
        }
    }
    Err(Error::msg(format!(
        "{} plugin not found: {clean}",
        kind.dir_name()
    )))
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
        RESERVED_PLUGIN_DIRS,
    )
}

/// Locate an optional standalone tool plugin entrypoint under `<plugins_dir>/<subdir>/<entrypoint>`
/// (e.g. `plugins/memory/ctl`). Rejects path traversal, reserved category folders, and invalid names.
#[must_use]
pub fn find_tool_plugin(layout: &Layout, subdir: &str, entrypoint: &str) -> Option<PathBuf> {
    let subdir = subdir.trim();
    let entrypoint = entrypoint.trim();
    if !is_safe_identifier(subdir)
        || RESERVED_PLUGIN_DIRS.contains(&subdir)
        || !is_safe_identifier(entrypoint)
    {
        return None;
    }
    if disabled_plugins().contains(&subdir.to_ascii_lowercase()) {
        return None;
    }
    for base in layout.plugin_search_dirs() {
        let dir = base.join(subdir);
        let candidate = dir.join(entrypoint);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}
