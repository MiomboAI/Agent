use regex::Regex;
use serde::Serialize;
use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Serialize)]
pub(crate) struct BirthSidecar {
    pub session: String,
    pub task: String,
    pub checkpoint: String,
    pub harness: String,
    pub model: String,
    pub pool: String,
    pub effort: String,
}

pub(crate) fn birth_task_link(
    channel: Option<&str>,
    message_ts: Option<&str>,
    brief: &str,
) -> Option<String> {
    slack_message_link(channel, message_ts).or_else(|| ticket_link(brief))
}

fn slack_message_link(channel: Option<&str>, message_ts: Option<&str>) -> Option<String> {
    let channel = channel?.trim();
    let message_ts = message_ts?.trim();
    if channel.is_empty() || !channel.chars().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    let mut parts = message_ts.split('.');
    let seconds = parts.next()?;
    let fraction = parts.next()?;
    if parts.next().is_some()
        || seconds.is_empty()
        || fraction.is_empty()
        || !seconds.chars().all(|c| c.is_ascii_digit())
        || !fraction.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    Some(format!("https://slack.com/archives/{channel}/p{seconds}{fraction}"))
}

fn ticket_link(brief: &str) -> Option<String> {
    let url_re = Regex::new(r#"https?://[^\s<>"']+"#).expect("static URL regex");
    let ticket_re = Regex::new(
        r"(?i)^https?://[^/]+/(?:.*/)?(?:issues/[0-9]+|issue/[a-z0-9][a-z0-9_-]*|browse/[a-z0-9_]+-[0-9]+)(?:[/?#]|$)",
    )
    .expect("static ticket URL regex");
    let link = url_re.find_iter(brief).find_map(|m| {
        let url = m
            .as_str()
            .split('|')
            .next()
            .unwrap_or_default()
            .trim_end_matches(['.', ',', ';', ':', '!', '?', ')', ']', '}']);
        ticket_re.is_match(url).then(|| url.to_string())
    });
    link
}

fn sidecar_path(dir: &Path, session: &str) -> PathBuf {
    dir.join(format!("{}.json", session.replace('/', "_")))
}

pub(crate) fn write_birth_sidecar(dir: &Path, sidecar: &BirthSidecar) -> Result<PathBuf, String> {
    fs::create_dir_all(dir)
        .map_err(|e| format!("create sidecar directory {}: {e}", dir.display()))?;
    let path = sidecar_path(dir, &sidecar.session);
    let filename = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("invalid sidecar filename for session {}", sidecar.session))?;
    let temp = dir.join(format!(
        ".{filename}.{}.{}.tmp",
        std::process::id(),
        TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let mut bytes = serde_json::to_vec_pretty(sidecar)
        .map_err(|e| format!("serialize sidecar {}: {e}", path.display()))?;
    bytes.push(b'\n');
    let result = (|| -> Result<(), String> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)
            .map_err(|e| format!("create temporary sidecar {}: {e}", temp.display()))?;
        file.write_all(&bytes)
            .map_err(|e| format!("write temporary sidecar {}: {e}", temp.display()))?;
        file.sync_all()
            .map_err(|e| format!("fsync temporary sidecar {}: {e}", temp.display()))?;
        drop(file);
        fs::rename(&temp, &path).map_err(|e| {
            format!(
                "rename temporary sidecar {} to {}: {e}",
                temp.display(),
                path.display()
            )
        })?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result.map(|()| path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registration(effort: &str) -> BirthSidecar {
        BirthSidecar {
            session: "agent-atomic".to_string(),
            task: "https://github.com/MiomboAI/Agent/issues/45".to_string(),
            checkpoint: "/tmp/sessions/agent-atomic/TASK.md".to_string(),
            harness: "muse".to_string(),
            model: "test-model".to_string(),
            pool: "test-pool".to_string(),
            effort: effort.to_string(),
        }
    }

    #[test]
    fn sidecar_filename_maps_any_slash_to_underscore() {
        assert_eq!(
            sidecar_path(Path::new("/registry"), "agent-team/lane"),
            PathBuf::from("/registry/agent-team_lane.json")
        );
    }

    #[test]
    fn task_link_prefers_the_turn_then_accepts_only_ticket_urls() {
        assert_eq!(
            birth_task_link(Some("C1"), Some("1700000000.000002"), "brief"),
            Some("https://slack.com/archives/C1/p1700000000000002".to_string())
        );
        assert_eq!(
            birth_task_link(None, None, "See [TST-1](https://linear.app/miombo/issue/TST-1/register)."),
            Some("https://linear.app/miombo/issue/TST-1/register".to_string())
        );
        assert_eq!(birth_task_link(None, None, "https://example.com/issues/not-a-number"), None);
        assert_eq!(birth_task_link(None, None, "free text only"), None);
    }

    #[test]
    fn atomic_replacement_exposes_only_complete_json_and_mode_0600() {
        let dir = std::env::temp_dir().join(format!("rs-sidecar-atomic-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = write_birth_sidecar(&dir, &registration("effort-initial")).expect("initial sidecar");
        let rendezvous = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..12 {
                    rendezvous.wait();
                    let bytes = fs::read(&path).expect("read sidecar during replacement");
                    let value: serde_json::Value =
                        serde_json::from_slice(&bytes).expect("atomic read contains complete JSON");
                    assert_eq!(value["session"], "agent-atomic");
                    assert_eq!(value["pool"], "test-pool");
                    assert!(value["effort"].as_str().expect("effort").starts_with("effort-"));
                }
            });
            for index in 0..12 {
                rendezvous.wait();
                let effort = format!("effort-{}", "x".repeat(index + 1));
                write_birth_sidecar(&dir, &registration(&effort)).expect("atomic replacement");
            }
        });
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&path).expect("sidecar metadata").permissions().mode() & 0o777, 0o600);
        }
        let entries: Vec<_> = fs::read_dir(&dir).expect("sidecar directory").collect();
        assert_eq!(entries.len(), 1, "successful writes leave no temporary files");
        let _ = fs::remove_dir_all(&dir);
    }
}
