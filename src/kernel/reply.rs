//! Reply sanitization, silence detection, control command recognition, and error classification.

use crate::error::{Error, ErrorKind};

const MAX_PROVIDER_BANNER_CHARS: usize = 500;

/// True when a message is the `/reset` control command (case-insensitive, surrounding whitespace ignored).
pub(super) fn is_reset_command(text: &str) -> bool {
    text.trim().eq_ignore_ascii_case("/reset")
}

/// Detect transient concurrency/burst rate limits while excluding permanent quota exhaustion or cancellations.
pub(super) fn is_transient_rate_limit(err: &Error) -> bool {
    if err.kind() == ErrorKind::Cancelled {
        return false;
    }
    if err.kind() == ErrorKind::RateLimited {
        return true;
    }
    let lower = err.to_string().to_ascii_lowercase();
    if lower.contains("cancelled")
        || lower.contains("quota")
        || lower.contains("weekly")
        || lower.contains("billing")
        || lower.contains("insufficient")
    {
        return false;
    }
    lower.contains("http 429")
        || lower.contains("status 429")
        || lower.contains("code 429")
        || lower.contains("too many requests")
        || lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("速率限制")
        || lower.contains("overloaded")
        || lower.contains("http 503")
        || lower.contains("status 503")
        || lower.contains("503 service")
}

/// Detect upstream quota, rate-limit, auth-expiry, or overload failures eligible for 1-hop failover.
/// Never triggers on operator cancellations or ordinary local tool/prompt errors.
pub(super) fn is_failover_eligible(err: &Error) -> bool {
    if err.kind() == ErrorKind::Cancelled {
        return false;
    }
    if err.kind() == ErrorKind::RateLimited || is_transient_rate_limit(err) {
        return true;
    }
    let low = err.to_string().to_ascii_lowercase();
    if low.contains("cancelled") {
        return false;
    }
    low.contains("http 401")
        || low.contains("http 402")
        || low.contains("http 403")
        || low.contains("http 429")
        || low.contains("http 529")
        || low.contains("status 401")
        || low.contains("status 403")
        || low.contains("status 429")
        || low.contains("quota")
        || low.contains("usage limit")
        || low.contains("rate limit")
        || low.contains("rate_limit")
        || low.contains("too many requests")
        || low.contains("insufficient_balance")
        || low.contains("insufficient_quota")
        || low.contains("credit")
        || low.contains("unauthorized")
        || low.contains("not signed in")
        || low.contains("not logged in")
        || low.contains("login required")
        || low.contains("token expired")
        || low.contains("oauth")
        || low.contains("invalid api key")
        || low.contains("authentication")
        || low.contains("overloaded")
}

/// Detect external CLI failures caused by an expired, missing, or wrong-project session ID so
/// the kernel can recover automatically with a fresh session instead of wedging the thread.
pub(super) fn is_unresumable_session_error(err: &Error) -> bool {
    if matches!(err.kind(), ErrorKind::Cancelled | ErrorKind::RateLimited) {
        return false;
    }
    let lower = err.to_string().to_ascii_lowercase();
    if lower.contains("rate limit")
        || lower.contains("usage limit")
        || lower.contains("unauthorized")
        || lower.contains("not signed in")
    {
        return false;
    }
    lower.contains("no conversation found with session id")
        || lower.contains("session found in different project")
        || lower.contains("fork this session")
        || lower.contains("session not found")
        || lower.contains("conversation not found")
        || lower.contains("thread not found")
        || lower.contains("unknown session")
        || lower.contains("invalid session")
        || lower.contains("could not find session")
        || lower.contains("failed to resume session")
        || lower.contains("no such session")
}

/// Strip `<think>...</think>` reasoning blocks (case-insensitive) from model output.
///
/// An unclosed `<think>` is stripped only when it opens at the very start of the reply
/// (streaming reasoning prefix); literal `<think>` mentions inside normal prose are preserved.
pub(super) fn strip_think_blocks(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(start) = find_ascii_ci(rest, "<think>") {
        let before = &rest[..start];
        let after = &rest[start + "<think>".len()..];
        if let Some(end) = find_ascii_ci(after, "</think>") {
            out.push_str(before);
            rest = &after[end + "</think>".len()..];
        } else if out.trim().is_empty() && before.trim().is_empty() {
            rest = "";
            break;
        } else {
            out.push_str(rest);
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

fn find_ascii_ci(haystack: &str, needle_lower: &str) -> Option<usize> {
    let n = needle_lower.len();
    if n == 0 || haystack.len() < n {
        return None;
    }
    let hb = haystack.as_bytes();
    let nb = needle_lower.as_bytes();
    for i in 0..=hb.len() - n {
        if hb[i..i + n]
            .iter()
            .zip(nb.iter())
            .all(|(a, b)| a.to_ascii_lowercase() == *b)
        {
            return Some(i);
        }
    }
    None
}

/// Return true if visible reply text represents intentional silence (`SILENCE` / `SILENT` /
/// `NO_UPDATE` / `NO_REPLY` / `HEARTBEAT_OK` / empty), tolerating common LLM wrappers.
pub(super) fn is_silence_reply(visible_trimmed: &str) -> bool {
    if visible_trimmed.is_empty() {
        return true;
    }
    let cleaned = visible_trimmed.trim_matches(|c: char| {
        matches!(
            c,
            '`' | '*' | '_' | '"' | '\'' | '.' | '!' | '[' | ']' | '(' | ')' | ' ' | '\n' | '\r'
        )
    });
    cleaned.is_empty()
        || cleaned.eq_ignore_ascii_case("SILENCE")
        || cleaned.eq_ignore_ascii_case("SILENT")
        || cleaned.eq_ignore_ascii_case("NO_UPDATE")
        || cleaned.eq_ignore_ascii_case("NO_REPLY")
        || cleaned.eq_ignore_ascii_case("HEARTBEAT_OK")
}

/// Detect short canned provider quota / usage-limit error banners returned as plain text by
/// external CLI engines so ambient turns never spam channels and repeated direct hits deduplicate.
///
/// Bounded to [`MAX_PROVIDER_BANNER_CHARS`] so long legitimate technical replies discussing
/// rate/usage limits are never misclassified as provider error banners.
pub(super) fn is_provider_error_reply(visible_trimmed: &str) -> bool {
    let low = visible_trimmed.to_ascii_lowercase();
    if low.starts_with("(turn failed:") {
        return true;
    }
    if visible_trimmed.chars().count() > MAX_PROVIDER_BANNER_CHARS {
        return false;
    }
    (low.contains("usage limit")
        && (low.contains("reached")
            || low.contains("until the limit resets")
            || low.contains("reset")))
        || low.contains("quota exceeded")
        || low.contains("insufficient_quota")
}

/// Normalize a failure notice to a coarse signature for cooldown deduplication.
pub(super) fn failure_notice_signature(text: &str) -> String {
    let low = text.to_ascii_lowercase();
    if low.contains("usage limit")
        || low.contains("quota")
        || low.contains("credit")
        || low.contains("insufficient_balance")
    {
        return "quota".to_string();
    }
    if low.contains("429") || low.contains("rate limit") || low.contains("rate_limit") {
        return "rate_limit".to_string();
    }
    if low.contains("401")
        || low.contains("403")
        || low.contains("unauthorized")
        || low.contains("invalid api key")
        || low.contains("expired")
    {
        return "auth".to_string();
    }
    low.chars().take(96).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_think_and_silence_detection_handle_llm_wrappers() {
        assert_eq!(
            strip_think_blocks("<think>hidden</think>\nHello"),
            "\nHello"
        );
        assert_eq!(strip_think_blocks("<THINK>x</THINK>SILENCE"), "SILENCE");
        for silent in [
            "",
            "   ",
            "SILENCE",
            "SILENT",
            "`SILENCE`",
            "`SILENT`",
            "**SILENCE**",
            "[Silence]",
            "[SILENCE]",
            "[SILENT]",
            "(NO_UPDATE)",
            "NO_REPLY",
            "HEARTBEAT_OK",
            "silence.",
            "NO_UPDATE",
            "<think>addressed to Alex</think>\n`SILENCE`",
        ] {
            let visible = strip_think_blocks(silent);
            assert!(
                is_silence_reply(visible.trim()),
                "expected silence for {silent:?}"
            );
        }
        assert!(!is_silence_reply("SILENCE is golden"));
        assert!(!is_silence_reply("Done."));
        assert!(is_provider_error_reply(
            "I have reached the usage limit on the service that powers me — until the limit resets."
        ));
        assert!(is_provider_error_reply(
            "You've reached your Codex subscription usage limit. Next reset in 6 days."
        ));
        assert!(is_provider_error_reply(
            "(turn failed: HTTP 429 rate limit)"
        ));
        assert!(!is_provider_error_reply(
            "All 12 tests passed and usage limit config is updated."
        ));
        let long_discussion = format!(
            "Here is how we handle usage limit reached and reset windows: {}",
            "details ".repeat(80)
        );
        assert!(!is_provider_error_reply(&long_discussion));
        assert_eq!(
            failure_notice_signature("You've reached your weekly usage limit."),
            "quota"
        );
        assert_eq!(
            failure_notice_signature("(turn failed: HTTP 429 too many requests)"),
            "rate_limit"
        );
        assert_eq!(
            failure_notice_signature("(turn failed: HTTP 401 unauthorized)"),
            "auth"
        );
        for stale in [
            "No conversation found with session ID: d7d874e2",
            "Session found in different project: /root/projects/q-agent\nFork this session into current directory? [y/N]",
            "codex error: thread not found",
            "grok error: session not found",
            "invalid session id",
        ] {
            assert!(
                is_unresumable_session_error(&Error::msg(stale)),
                "expected stale session detection for {stale:?}"
            );
        }
        for keep in [
            "HTTP 429 rate limit exceeded",
            "Not signed in. Run grok login",
            "You've reached your usage limit",
            "bash exit code 1",
        ] {
            assert!(
                !is_unresumable_session_error(&Error::msg(keep)),
                "unexpected stale session match for {keep:?}"
            );
        }
        for eligible in [
            "API HTTP 429: too many requests",
            "API HTTP 401: invalid api key",
            "You've reached your weekly usage limit",
            "Not signed in. Run login",
            "insufficient_balance",
        ] {
            assert!(
                is_failover_eligible(&Error::msg(eligible)),
                "expected failover eligible for {eligible:?}"
            );
        }
        assert!(!is_failover_eligible(&Error::cancelled("user cancel")));
        assert!(!is_failover_eligible(&Error::msg(
            "bash exit code 1: file not found"
        )));
    }
}
