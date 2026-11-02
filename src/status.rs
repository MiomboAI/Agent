//! Assistant thread status (`assistant.threads.setStatus`): Slack's
//! typing-indicator analogue for agent apps, ported from the
//! JavaScript supervisor. Pure presentation — best effort,
//! fire-and-forget, never fails a turn. Slack clears the indicator
//! automatically when the app posts a reply, so paths that post
//! mid-work re-apply it while supervision continues.

use std::path::Path;

pub const PHASE_THINKING: &str = "thinking";
pub const PHASE_WORKING: &str = "working";

/// Built-in loading phrases, verbatim from the JavaScript supervisor.
pub fn default_status_lines(phase: &str) -> Vec<String> {
    let lines: &[&str] = match phase {
        PHASE_WORKING => &[
            "is working on it...",
            "is gathering the relevant data...",
            "is verifying the details...",
            "is assembling the results...",
        ],
        // JS: STATUS_LOADING[phase] || STATUS_LOADING.thinking
        _ => &[
            "is thinking...",
            "is reviewing the data...",
            "is considering the variables...",
            "is formulating a response...",
        ],
    };
    lines.iter().map(|s| s.to_string()).collect()
}

/// Loading phrases for `phase`. Instance flavor: the phrases are part
/// of the agent's persona, so they are data, not code — an optional
/// `status-lines.json` next to `identity.md` (in `root`), shaped
/// `{thinking: [...], working: [...]}`. Read fresh at each use (the
/// file is tiny) and applied over the neutral built-ins; absent or
/// malformed means the defaults. A candidate array is only used when
/// it is non-empty and every entry is a non-empty string, exactly as
/// in the JavaScript version.
pub fn status_lines(root: &Path, phase: &str) -> Vec<String> {
    if let Ok(text) = std::fs::read_to_string(root.join("status-lines.json")) {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&text) {
            if let Some(arr) = parsed.get(phase).and_then(|v| v.as_array()) {
                let lines: Vec<String> = arr
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect();
                if !lines.is_empty()
                    && lines.len() == arr.len()
                    && lines.iter().all(|s| !s.is_empty())
                {
                    return lines;
                }
            }
        }
    }
    default_status_lines(phase)
}

/// The status text with the sub-agent count suffix: while sub agents
/// (tmux sessions) are running, the status line says so — with the
/// count — even when the agent itself is idle-waiting on them.
pub fn status_with_suffix(status: &str, sub_agents: usize) -> String {
    if sub_agents == 0 {
        status.to_string()
    } else if sub_agents == 1 {
        format!("{status} · 1 sub agent")
    } else {
        format!("{status} · {sub_agents} sub agents")
    }
}

/// One tracked thread-status entry (the JS `threadStatus` map value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadStatusEntry {
    pub channel: String,
    pub thread_ts: String,
    pub status: String,
    pub loading: Vec<String>,
    pub count: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("rs-status-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp root");
        dir
    }

    #[test]
    fn defaults_match_js_phrases() {
        assert_eq!(default_status_lines("thinking")[0], "is thinking...");
        assert_eq!(default_status_lines("working")[0], "is working on it...");
        // Unknown phases fall back to the thinking lines.
        assert_eq!(default_status_lines("pondering"), default_status_lines("thinking"));
    }

    #[test]
    fn custom_lines_read_fresh_and_malformed_falls_back() {
        let dir = temp_root("lines");
        // Absent file: defaults.
        assert_eq!(status_lines(&dir, "thinking"), default_status_lines("thinking"));
        std::fs::write(
            dir.join("status-lines.json"),
            r#"{"thinking":["is consulting the instruments..."],"working":["is at the bench...","is measuring twice..."]}"#,
        )
        .expect("write status lines");
        assert_eq!(status_lines(&dir, "thinking"), vec!["is consulting the instruments...".to_string()]);
        assert_eq!(status_lines(&dir, "working").len(), 2);
        // Re-read at each use: an edit takes effect immediately.
        std::fs::write(dir.join("status-lines.json"), r#"{"thinking":["new line..."]}"#)
            .expect("rewrite status lines");
        assert_eq!(status_lines(&dir, "thinking"), vec!["new line...".to_string()]);
        // Working has no entry now: defaults for that phase.
        assert_eq!(status_lines(&dir, "working"), default_status_lines("working"));
        // Malformed file: defaults.
        std::fs::write(dir.join("status-lines.json"), "not json").expect("write broken");
        assert_eq!(status_lines(&dir, "thinking"), default_status_lines("thinking"));
        // An array with an empty string is not a valid override.
        std::fs::write(dir.join("status-lines.json"), r#"{"thinking":["ok...",""]}"#)
            .expect("write empty entry");
        assert_eq!(status_lines(&dir, "thinking"), default_status_lines("thinking"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sub_agent_suffix_singular_and_plural() {
        assert_eq!(status_with_suffix("is working on it...", 0), "is working on it...");
        assert_eq!(status_with_suffix("is working on it...", 1), "is working on it... · 1 sub agent");
        assert_eq!(status_with_suffix("is working on it...", 3), "is working on it... · 3 sub agents");
    }
}
