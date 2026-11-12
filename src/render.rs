//! Rendering boundary, ported from supervisor.js (postText and friends).
//!
//! Rule that the 2026-10-26 bug violated: callers hand `plan_post` the
//! reply with its markdown INTACT (tool markup stripped only). Converting
//! first flattens every table, so the table check below can never fire.
//! `sanitize_for_user` is kept as a test unit only — never run outbound
//! replies through it before `plan_post`.

use regex::{Captures, Regex};

pub const MAX_SLACK_TEXT: usize = 3900;

/// What the posting path should do with a reply.
#[derive(Debug, PartialEq, Eq)]
pub enum PostPlan {
    /// Nothing worth posting.
    Empty,
    /// Table-bearing reply that fits: one markdown block, `fallback` as
    /// the plain-text field every client and notification shows.
    MarkdownBlock { fallback: String, markdown: String },
    /// Plain converted text, possibly split into chunks.
    TextChunks(Vec<String>),
    /// Three or more chunks: a wall of chunks reads badly and
    /// buries the thread, so the full reply travels as an attached
    /// file and the opening chunk is the message (the JS rule).
    /// `chunks` is the fallback when the upload fails (e.g. the
    /// app lacks the files:write scope).
    FileAttach { full: String, lead: String, chunks: Vec<String> },
}

/// Decide how a raw engine reply should be posted. This is the single
/// rendering boundary; nothing upstream may pre-convert the reply.
pub fn plan_post(raw: &str) -> PostPlan {
    let stripped = strip_tool_markup(raw);
    let clean = to_slack_mrkdwn(&stripped);
    if clean.trim().is_empty() {
        return PostPlan::Empty;
    }
    if has_markdown_table(&stripped) && clean.chars().count() <= MAX_SLACK_TEXT
        && stripped.trim().chars().count() <= 12000
    {
        let markdown = stripped.trim().to_string();
        return PostPlan::MarkdownBlock { fallback: clean, markdown };
    }
    let chunks = chunk_text(&clean);
    if chunks.len() >= 3 {
        return PostPlan::FileAttach { full: clean, lead: chunks[0].clone(), chunks };
    }
    PostPlan::TextChunks(chunks)
}

fn is_table_header(line: &str) -> bool {
    let t = line.trim();
    t.len() >= 2
        && t.starts_with('|')
        && t.ends_with('|')
        && t.chars().filter(|c| *c == '|').count() >= 2
}

fn is_separator(line: &str) -> bool {
    let t = line.trim();
    if !t.contains('-') {
        return false;
    }
    let inner = t.strip_prefix('|').unwrap_or(t);
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    !inner.is_empty()
        && inner
            .chars()
            .all(|c| c == '|' || c == ':' || c == '-' || c == ' ' || c == '\t')
}

pub fn has_markdown_table(text: &str) -> bool {
    let lines: Vec<&str> = text.lines().collect();
    lines.windows(2).any(|w| is_table_header(w[0]) && is_separator(w[1]))
}

fn cells(line: &str) -> Vec<String> {
    let s = line.trim();
    let s = s.strip_prefix('|').unwrap_or(s);
    let s = s.strip_suffix('|').unwrap_or(s);
    s.split('|').map(|c| c.trim().to_string()).collect()
}

pub fn flatten_markdown_tables(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        if i + 1 < lines.len() && is_table_header(lines[i]) && is_separator(lines[i + 1]) {
            out.push(format!("*{}*", cells(lines[i]).join(" — ")));
            i += 2;
            while i < lines.len() && lines[i].trim().starts_with('|') && lines[i].trim().ends_with('|') {
                out.push(cells(lines[i]).join(" — "));
                i += 1;
            }
            continue;
        }
        out.push(lines[i].to_string());
        i += 1;
    }
    out.join("\n")
}

fn replace_once(pattern: &str, text: &str, replacement: &str) -> String {
    // Patterns here run once per posted reply, so compiling per call
    // keeps the code smaller than a static per pattern.
    Regex::new(pattern).unwrap().replace_all(text, replacement).into_owned()
}

/// Convert one prose chunk: headings, rules, task lists, emphasis,
/// links, line breaks. Fenced/inline code is held out by the caller.
pub fn convert_prose_chunk(t: &str) -> String {
    let mut t = t.to_string();
    // Headings have no mrkdwn form; a bold line is the house style.
    t = replace_once(r"(?m)^#{1,6}\s+(.+)$", &t, "*$1*");
    t = replace_once(r"(?m)^\s*(?:-{3,}|\*{3,}|_{3,})\s*$", &t, "──────────");
    t = replace_once(r"(?m)^(\s*)- \[ \]\s+", &t, "${1}☐ ");
    t = replace_once(r"(?m)^(\s*)- \[[xX]\]\s+", &t, "${1}☑ ");
    // Bold-italic, then bold, then strikethrough.
    t = replace_once(r"\*\*\*([^\n*]+)\*\*\*", &t, "*_$1_*");
    t = replace_once(r"\*\*([^\n*]+)\*\*", &t, "*$1*");
    // \w is ASCII-only here to match the JavaScript semantics.
    t = replace_once(r"(^|[^A-Za-z0-9_])__([^\n_]+)__([^A-Za-z0-9_]|$)", &t, "$1*$2*$3");
    t = replace_once(r"~~([^\n~]+)~~", &t, "~$1~");
    // Images before links, so ![...] is not double-converted.
    t = replace_once(r"!\[([^\]]*)\]\((https?:[^)\s]+)\)", &t, "<$2|$1>");
    t = replace_once(r"\[([^\]]+)\]\((https?:[^)\s]+)\)", &t, "<$2|$1>");
    t = replace_once(r"(?i)<br\s*/?>", &t, "\n");
    t
}

/// Hold fenced code blocks out of conversion, exactly like the JS
/// version's placeholder scheme: held pieces are restored by index.
fn hold_fences(text: &str) -> (String, Vec<String>) {
    let mut held = Vec::new();
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("```") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start..];
        let body = &after_open[3..];
        match body.find("```") {
            Some(end) => {
                let piece = &after_open[..3 + end + 3];
                held.push(piece.to_string());
                out.push_str(&format!("\u{1}{}\u{2}", held.len() - 1));
                rest = &after_open[3 + end + 3..];
            }
            None => {
                held.push(after_open.to_string());
                out.push_str(&format!("\u{1}{}\u{2}", held.len() - 1));
                rest = "";
            }
        }
    }
    out.push_str(rest);
    (out, held)
}

pub fn to_slack_mrkdwn(text: &str) -> String {
    let (mut t, mut held) = hold_fences(text);
    t = flatten_markdown_tables(&t);
    // Hold inline code spans.
    let inline_re = Regex::new(r"`[^`\n]+`").unwrap();
    t = inline_re
        .replace_all(&t, |caps: &Captures| {
            held.push(caps[0].to_string());
            format!("\u{1}{}\u{2}", held.len() - 1)
        })
        .into_owned();
    t = convert_prose_chunk(&t);
    let restore_re = Regex::new("\u{1}(\\d+)\u{2}").unwrap();
    restore_re
        .replace_all(&t, |caps: &Captures| {
            let idx: usize = caps[1].parse().unwrap_or(0);
            held.get(idx).cloned().unwrap_or_default()
        })
        .into_owned()
}

/// Test unit only: full strip + convert. Do NOT run outbound replies
/// through this before `plan_post` (see the module docs).
pub fn sanitize_for_user(text: &str) -> String {
    to_slack_mrkdwn(&strip_tool_markup(text))
}

/// Balanced `{...}` object starting at or after `from`, honouring
/// strings and backslash escapes. Returns (json, end_char_index).
/// Shared with the tool-call parser (`tools::parse_tool_call`), as
/// `extractJsonObject` is shared in the JavaScript version.
pub fn extract_json_object(t: &[char], from: usize) -> Option<(String, usize)> {
    let mut i = from;
    while i < t.len() && t[i] != '{' {
        i += 1;
    }
    if i >= t.len() {
        return None;
    }
    let start = i;
    let mut depth = 0i32;
    let mut in_str = false;
    let mut esc = false;
    let mut j = i;
    while j < t.len() {
        let ch = t[j];
        if in_str {
            if esc {
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                in_str = false;
            }
            j += 1;
            continue;
        }
        if ch == '"' {
            in_str = true;
        } else if ch == '{' {
            depth += 1;
        } else if ch == '}' {
            depth -= 1;
            if depth == 0 {
                return Some((t[start..=j].iter().collect(), j + 1));
            }
        }
        j += 1;
    }
    None
}

/// Last line of defense: strip tool markup from user-bound text.
/// Removes model-native tags, marker tokens, and any balanced `{...}` span
/// that parses as a tool call; a dangling fragment drops everything after it.
pub fn strip_tool_markup(text: &str) -> String {
    let mut t = replace_once(r"(?is)<think>[\s\S]*?</think>", text, "");
    t = replace_once(r"(?is)<tool_call>[\s\S]*?</tool_call>", &t, "");

    let tool_call_re = Regex::new(r"(?i)<tool_call>").unwrap();
    if let Some(m) = tool_call_re.find(&t) {
        let after = &t[m.end()..];
        let chars: Vec<char> = after.chars().collect();
        let lead = chars.iter().take_while(|c| c.is_whitespace()).count();
        let object = if chars.get(lead) == Some(&'{') {
            extract_json_object(&chars, lead)
        } else {
            None
        };
        let mut stripped = String::with_capacity(t.len());
        stripped.push_str(&t[..m.start()]);
        match object {
            Some((_, end)) => stripped.extend(chars[end..].iter().copied()),
            None => stripped.push_str(after),
        }
        t = stripped;
    }

    t = replace_once(r"(?i)</?(think|tool_call)>", &t, "");
    let has_marker = t.contains("AGENT_TOOL_CALL");
    let tool_re = Regex::new(r#"\{\s*"tool"\s*:"#).unwrap();
    if !has_marker && !tool_re.is_match(&t) {
        if t == text {
            return t;
        }
        let collapse = Regex::new(r"\n{3,}").unwrap();
        return collapse.replace_all(&t, "\n\n").trim().to_string();
    }
    let t = t.replace("AGENT_TOOL_CALL", "");
    let chars: Vec<char> = t.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '{' {
            match extract_json_object(&chars, i) {
                Some((json, end)) => {
                    let parsed: Result<serde_json::Value, _> = serde_json::from_str(&json);
                    if let Ok(v) = parsed {
                        if v.get("tool").and_then(|x| x.as_str()).is_some() {
                            i = end;
                            continue;
                        }
                    }
                    out.push(chars[i]);
                    i += 1;
                }
                None => {
                    let rest: String = chars[i..].iter().collect();
                    if rest.contains("\"tool\"") {
                        break;
                    }
                    out.push(chars[i]);
                    i += 1;
                }
            }
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    let collapse = Regex::new(r"\n{3,}").unwrap();
    collapse.replace_all(&out, "\n\n").trim().to_string()
}

/// Move a split before a Slack user mention so each token stays in one message.
fn mention_safe_cut(chars: &[char], cut: usize) -> usize {
    let Some(start) = chars[..cut].iter().rposition(|c| *c == '<') else {
        return cut;
    };
    let candidate = &chars[start..];
    if start == 0 || !candidate.starts_with(&['<', '@'])
        || !matches!(candidate.get(2), Some('U' | 'W'))
    {
        return cut;
    }
    let Some(end) = candidate.iter().position(|c| *c == '>') else {
        return cut;
    };
    if start + end >= cut && candidate[2..end].iter().all(char::is_ascii_alphanumeric) {
        start
    } else {
        cut
    }
}

pub fn chunk_text(text: &str) -> Vec<String> {
    let rest = text.trim();
    if rest.is_empty() {
        return vec!["(empty reply)".to_string()];
    }
    let mut chunks = Vec::new();
    let mut chars: Vec<char> = rest.chars().collect();
    while chars.len() > MAX_SLACK_TEXT {
        let prefix: Vec<char> = chars[..MAX_SLACK_TEXT].to_vec();
        let last_nl = prefix.iter().rposition(|c| *c == '\n');
        let cut = match last_nl {
            Some(p) if p >= (MAX_SLACK_TEXT as f64 * 0.4) as usize => p,
            _ => MAX_SLACK_TEXT,
        };
        let cut = mention_safe_cut(&chars, cut);
        let head: String = chars[..cut].iter().collect();
        chunks.push(head.trim().to_string());
        let tail: String = chars[cut..].iter().collect();
        chars = tail.trim().chars().collect();
    }
    if !chars.is_empty() {
        chunks.push(chars.iter().collect::<String>().trim().to_string());
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_detected_and_lone_pipe_is_not() {
        assert!(has_markdown_table("| a | b |\n| --- | --- |\n| 1 | 2 |"));
        assert!(!has_markdown_table("just | a pipe in prose"));
    }

    #[test]
    fn table_flattens_for_plain_text() {
        assert!(!sanitize_for_user("| a | b |\n| --- | --- |\n| 1 | 2 |").contains("---"));
        assert_eq!(to_slack_mrkdwn("**bold** and __strong__"), "*bold* and *strong*");
        assert_eq!(to_slack_mrkdwn("## Heading"), "*Heading*");
        assert_eq!(
            to_slack_mrkdwn("see [the docs](https://example.com/x)"),
            "see <https://example.com/x|the docs>"
        );
        assert_eq!(to_slack_mrkdwn("run `**not bold**` now"), "run `**not bold**` now");
        assert_eq!(to_slack_mrkdwn("```\n**code**\n```"), "```\n**code**\n```");
        assert_eq!(to_slack_mrkdwn("~~gone~~"), "~gone~");
        assert!(to_slack_mrkdwn("- [ ] ship it").starts_with('☐'));
    }

    #[test]
    fn conversion_is_idempotent() {
        let once = sanitize_for_user("**twice** [x](https://e.dev)");
        assert_eq!(once, "*twice* <https://e.dev|x>");
        assert_eq!(sanitize_for_user(&once), once);
    }

    #[test]
    fn model_emitted_mentions_survive_rendering_and_tool_markup_stripping() {
        let prose = "<@U0CD9PCJ39V> please ask <@U0CDAAANRFH> for **one word**.";
        let rendered = "<@U0CD9PCJ39V> please ask <@U0CDAAANRFH> for *one word*.";
        let raw = format!("<think>private reasoning</think>\n{prose}");
        assert_eq!(strip_tool_markup(&raw), prose);
        assert_eq!(to_slack_mrkdwn(prose), rendered);
        assert_eq!(plan_post(&raw), PostPlan::TextChunks(vec![rendered.into()]));
    }

    #[test]
    fn literal_names_and_broadcast_names_are_never_rewritten() {
        for text in ["@Picard", "@Riker", "@channel", "@here", "@everyone"] {
            assert_eq!(strip_tool_markup(text), text);
            assert_eq!(to_slack_mrkdwn(text), text);
            assert_eq!(plan_post(text), PostPlan::TextChunks(vec![text.into()]));
        }
    }

    #[test]
    fn table_mentions_survive_in_markdown_and_fallback() {
        let raw = "| Person | Reply |\n| --- | --- |\n| <@U0CD9PCJ39V> | @Picard @channel @here @everyone |";
        let PostPlan::MarkdownBlock { fallback, markdown } = plan_post(raw) else {
            panic!("expected table posting plan");
        };
        assert_eq!(markdown, raw);
        assert_eq!(fallback, "*Person — Reply*\n<@U0CD9PCJ39V> — @Picard @channel @here @everyone");
    }

    #[test]
    fn chunk_boundaries_do_not_split_model_emitted_mentions() {
        for (mention, padding) in [("<@U0CD9PCJ39V>", "a"), ("<@W1234567890>", "雪")] {
            for offset in 1..mention.len() {
                let prefix = padding.repeat(MAX_SLACK_TEXT - offset);
                let raw = format!("{prefix}{mention} please reply.");
                let PostPlan::TextChunks(chunks) = plan_post(&raw) else {
                    panic!("expected text chunks");
                };
                assert_eq!(chunks.concat(), raw, "split offset {offset}");
                assert!(chunks.iter().any(|chunk| chunk.contains(mention)), "split offset {offset}");
                assert!(chunks.iter().all(|chunk| chunk.chars().count() <= MAX_SLACK_TEXT));
            }
        }
    }

    #[test]
    fn oversized_raw_table_uses_converted_text_without_truncating_mentions() {
        let raw = format!("| Person | Reply |\n| {} | --- |\n| <@U0CD9PCJ39V> | Ready |", "-".repeat(12000));
        assert!(raw.chars().count() > 12000);
        assert_eq!(plan_post(&raw), PostPlan::TextChunks(vec![
            "*Person — Reply*\n<@U0CD9PCJ39V> — Ready".into(),
        ]));
    }

    #[test]
    fn file_plan_preserves_mentions_in_content_lead_and_fallback_chunks() {
        let mention = "<@W1234567890>";
        let names = "@Picard @channel @here @everyone";
        let raw = format!("{mention} {names}\n{}", "雪".repeat(MAX_SLACK_TEXT * 2));
        let PostPlan::FileAttach { full, lead, chunks } = plan_post(&raw) else {
            panic!("expected file attachment");
        };
        assert_eq!(full, raw);
        assert!(lead.starts_with(&format!("{mention} {names}\n")));
        assert_eq!(lead, chunks[0]);
        assert_eq!(chunks.concat(), raw);
    }

    #[test]
    fn model_native_think_blocks_are_stripped() {
        assert_eq!(
            strip_tool_markup("Before\n<think>hidden\nreasoning</think>\nAfter"),
            "Before\n\nAfter"
        );
    }

    #[test]
    fn model_native_orphan_think_tag_is_stripped() {
        assert_eq!(
            strip_tool_markup("First passage.\n</think>\nSecond passage."),
            "First passage.\n\nSecond passage."
        );
    }

    #[test]
    fn model_native_tool_call_blocks_are_stripped() {
        assert_eq!(
            strip_tool_markup(
                "Before\n<tool_call>{\"name\":\"tmux_list\",\"arguments\":{}}</tool_call>\nAfter"
            ),
            "Before\n\nAfter"
        );
    }

    #[test]
    fn model_native_tag_stripping_preserves_prose() {
        assert_eq!(
            strip_tool_markup("<tool_call>\nLet me retry with a simpler task string:\n</think>"),
            "Let me retry with a simpler task string:"
        );
    }

    #[test]
    fn model_native_unclosed_tool_call_json_is_stripped() {
        assert_eq!(
            strip_tool_markup(
                "Before\n<tool_call>\n{\"name\":\"tmux_list\",\"arguments\":{}}\nAfter"
            ),
            "Before\n\nAfter"
        );
    }

    #[test]
    fn sanitizer_drops_directives() {
        assert!(!strip_tool_markup("AGENT_TOOL_CALL {\"tool\":\"tmux_create\",\"args\":").contains("\"tool\""));
        assert!(!strip_tool_markup("Answer {\"tool\":\"tmux_list\",\"args\":{}} done").contains("\"tool\""));
    }

    #[test]
    fn three_or_more_chunks_attach_as_file() {
        let two = "a".repeat(MAX_SLACK_TEXT * 2);
        assert!(matches!(plan_post(&two), PostPlan::TextChunks(_)), "two chunks stay text");
        let three = "a".repeat(MAX_SLACK_TEXT * 2 + 1);
        match plan_post(&three) {
            PostPlan::FileAttach { full, lead, chunks } => {
                assert_eq!(full.chars().count(), MAX_SLACK_TEXT * 2 + 1);
                assert_eq!(chunks.len(), 3);
                assert_eq!(lead, chunks[0], "the opening chunk is the message");
            }
            other => panic!("expected FileAttach, got {other:?}"),
        }
    }

    /// 2026-10-26 regression: a table reply must still read as a table
    /// AFTER tool-markup stripping, and the posting decision must
    /// escalate it to a markdown block. Pre-flattening it first (the
    /// old bug) destroys the pipes and must NOT escalate.
    #[test]
    fn table_survives_stripping_and_escalates() {
        let reply = "Results:\n\n| a | b |\n| --- | --- |\n| 1 | 2 |";
        let stripped = strip_tool_markup(reply);
        assert!(has_markdown_table(&stripped));
        assert!(matches!(plan_post(reply), PostPlan::MarkdownBlock { .. }));
        let with_directive = "AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}\n| a | b |\n| --- | --- |\n| 1 | 2 |";
        assert!(has_markdown_table(&strip_tool_markup(with_directive)));
        // The bug, reproduced as a negative: already-flattened text has
        // no pipes, so it can only take the plain-text path.
        let flattened = to_slack_mrkdwn(reply);
        assert!(!has_markdown_table(&flattened));
        assert!(matches!(plan_post(&flattened), PostPlan::TextChunks(_)));
    }
}
