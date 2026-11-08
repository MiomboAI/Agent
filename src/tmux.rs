//! Thin tmux wrappers, mirroring the JavaScript tmux() helper.
//!
//! Divergence, stated plainly: the JavaScript version enforces a 30s
//! timeout on every tmux call; this prototype has none (std has no
//! timeout API without a thread). The heartbeat tick must therefore
//! never call a tmux command that can block indefinitely in production.

use std::process::Command;

#[derive(Clone)]
pub struct Tmux {
    pub prefix: String,
    /// The tmux binary (PATH name or absolute path). Test harnesses
    /// point this at a fake `tmux` script via [`Tmux::with_bin`].
    pub bin: String,
    /// Explicit native socket for an incarnation-bound gate handoff.
    pub socket: Option<String>,
}

impl Tmux {
    pub fn new(prefix: &str) -> Self {
        Tmux { prefix: prefix.to_string(), bin: "tmux".to_string(), socket: None }
    }

    pub fn with_bin(prefix: &str, bin: &str) -> Self {
        Tmux { prefix: prefix.to_string(), bin: bin.to_string(), socket: None }
    }

    pub fn on_socket(&self, socket: &str) -> Self {
        Self { prefix: self.prefix.clone(), bin: self.bin.clone(), socket: Some(socket.to_string()) }
    }

    fn run(&self, args: &[&str]) -> Result<String, String> {
        let mut command = Command::new(&self.bin);
        if let Some(socket) = &self.socket { command.args(["-S", socket]); }
        let out = command.args(args)
            .output()
            .map_err(|e| format!("tmux spawn failed: {e}"))?;
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
        }
    }

    pub fn exists(&self, session: &str) -> bool {
        self.run(&["has-session", "-t", session]).is_ok()
    }

    /// Capture the whole pane (JS uses `-S -<lines>`; `-S -` means from the
    /// start of scrollback, which is what supervision hashes).
    pub fn capture(&self, session: &str, lines: usize) -> Result<String, String> {
        self.run(&["capture-pane", "-t", session, "-p", "-S", &format!("-{lines}")])
    }

    /// Capture only the visible screen (no scrollback): the JS
    /// `paneHash` input (`capture-pane -p` with no `-S`).
    pub fn capture_visible(&self, session: &str) -> Result<String, String> {
        self.run(&["capture-pane", "-t", session, "-p"])
    }

    /// All tmux sessions as (name, created-string, windows), the JS
    /// `tmux_list` raw material.
    pub fn list_sessions(&self) -> Result<Vec<(String, String, i64)>, String> {
        let out = self.run(&[
            "list-sessions",
            "-F",
            "#{session_name}|#{session_created_string}|#{session_windows}",
        ])?;
        Ok(out
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| {
                let mut parts = l.split('|');
                let name = parts.next().unwrap_or("").to_string();
                let created = parts.next().unwrap_or("").to_string();
                let windows = parts.next().and_then(|w| w.parse().ok()).unwrap_or(0);
                (name, created, windows)
            })
            .collect())
    }

    /// Create a session running `command` via sh in `workdir`.
    /// Its final session name is the delegation job id in `@fh-job`.
    pub fn create(&self, name: &str, workdir: &str, command: &str) -> Result<(), String> {
        let name = self.sanitize_session_name(name);
        if self.exists(&name) {
            return Err(format!("session already exists: {name}"));
        }
        // Queue the job tag with creation so no second client round trip
        // leaves a newly launched worker without its job association.
        self.run(&[
            "new-session", "-d", "-s", &name, "-c", workdir, "sh", "-c", command,
            ";", "set-option", "-t", &format!("={name}:"), "@fh-job", &name,
        ])?;
        Ok(())
    }

    /// Type literal text into the pane without submitting it.
    pub fn send_literal(&self, session: &str, text: &str) -> Result<(), String> {
        self.run(&["send-keys", "-t", session, "-l", "--", text])?;
        Ok(())
    }

    /// Send one named key (e.g. "Enter").
    pub fn send_key(&self, session: &str, key: &str) -> Result<(), String> {
        self.run(&["send-keys", "-t", session, key])?;
        Ok(())
    }

    pub fn send(&self, session: &str, text: &str) -> Result<(), String> {
        self.send_literal(session, text)?;
        self.send_key(session, "Enter")?;
        Ok(())
    }

    /// Whether tmux actually works here — the binary existing is not
    /// enough (a sandbox can block the tmux socket, which is exactly
    /// what this lane's shell does). Creates and kills one short-lived
    /// probe session; callers treat false as "skip", never "fail".
    pub fn probe(&self) -> bool {
        if self.run(&["-V"]).is_err() {
            return false;
        }
        let session = self.sanitize_session_name(&format!(
            "probe-{}-{:x}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
        ));
        match self.create(&session, "/tmp", "sleep 5") {
            Ok(()) => {
                let _ = self.kill(&session);
                true
            }
            Err(_) => false,
        }
    }

    pub fn kill(&self, session: &str) -> Result<(), String> {
        self.run(&["kill-session", "-t", session])?;
        Ok(())
    }

    pub fn sanitize_session_name(&self, name: &str) -> String {
        let mut base: String = name
            .to_lowercase()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
            .collect();
        let mut collapsed = String::with_capacity(base.len());
        for c in base.chars() {
            if c == '-' && collapsed.ends_with('-') { continue; }
            collapsed.push(c);
        }
        base = collapsed;
        base = base.trim_matches('-').to_string();
        base.truncate(32);
        let base = base.trim_matches('-').to_string();
        let base = if base.is_empty() {
            format!("task-{:x}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis())
        } else {
            base
        };
        let prefixed = format!("{}-", self.prefix);
        if base.starts_with(&prefixed) {
            base
        } else {
            format!("{prefixed}{base}")
        }
    }

    /// Only sessions this agent owns may be touched.
    pub fn assert_own_session(&self, session: &str) -> Result<String, String> {
        let ok = session.starts_with(&format!("{}-", self.prefix))
            && session[self.prefix.len() + 1..]
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
            && !session[self.prefix.len() + 1..].is_empty();
        if ok {
            Ok(session.to_string())
        } else {
            Err(format!("invalid session name (must be one of your own {}-* sessions): {session}", self.prefix))
        }
    }
}

/// The last `lines` lines of a pane, truncated to the last `chars`
/// characters (the JS `paneTail`).
pub fn pane_tail(text: &str, lines: usize, chars: usize) -> String {
    let all: Vec<&str> = text.split('\n').collect();
    let start = all.len().saturating_sub(lines);
    let joined = all[start..].join("\n");
    let total = joined.chars().count();
    if total <= chars {
        joined
    } else {
        joined.chars().skip(total - chars).collect()
    }
}

/// Pane hash for heartbeat change detection: SHA-1, exactly as the
/// JavaScript version (`crypto.createHash('sha1')`), so hashes in a
/// shared `supervision.json` mean the same thing to both services.
pub fn pane_hash(text: &str) -> String {
    sha1_hex(text.as_bytes())
}

/// Hash of a captured *visible screen* with its last three lines
/// excluded (the footer holds clocks and counters that change
/// without the work changing) — the JS `paneHash` input shaping.
pub fn pane_screen_hash(screen: &str) -> String {
    let lines: Vec<&str> = screen.split('\n').collect();
    let keep = lines.len().saturating_sub(3);
    sha1_hex(lines[..keep].join("\n").as_bytes())
}

/// SHA-1 hex digest (FIPS 180-1), implemented directly so the crate
/// needs no hash dependency for one small function.
pub fn sha1_hex(data: &[u8]) -> String {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let tmp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    h.iter().map(|x| format!("{x:08x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_names_are_sanitized_and_owned() {
        let t = Tmux::new("agent");
        assert_eq!(t.sanitize_session_name("My Task! 42"), "agent-my-task-42");
        assert!(t.assert_own_session("agent-foo-1").is_ok());
        assert!(t.assert_own_session("other-foo").is_err());
        assert!(t.assert_own_session("agent-").is_err());
    }

    #[test]
    fn pane_hash_is_stable() {
        assert_eq!(pane_hash("abc"), pane_hash("abc"));
        assert_ne!(pane_hash("abc"), pane_hash("abd"));
    }

    #[test]
    fn sha1_known_vectors() {
        // FIPS 180-1 examples.
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(sha1_hex(b"abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(
            sha1_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
        assert_eq!(pane_hash("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    #[test]
    fn screen_hash_ignores_the_footer_lines() {
        let a = "work line\nmore work\n12:00 clock\ncounter 1\nfooter";
        let b = "work line\nmore work\n12:05 clock\ncounter 99\nother footer";
        assert_eq!(pane_screen_hash(a), pane_screen_hash(b), "footer churn is invisible");
        let c = "work line changed\nmore work\n12:00 clock\ncounter 1\nfooter";
        assert_ne!(pane_screen_hash(a), pane_screen_hash(c), "body changes register");
        // Fewer than three lines: the body is empty, as in the JS slice.
        assert_eq!(pane_screen_hash("only\ntwo"), sha1_hex(b""));
    }
}
