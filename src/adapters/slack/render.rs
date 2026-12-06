//! Outbound Markdown → Slack `mrkdwn` conversion, table planning, and mention-safe chunking.

use crate::store::utc_civil;
use regex::{Captures, Regex};
use std::sync::OnceLock;

/// Maximum characters per plain Slack message chunk.
pub const MAX_SLACK_TEXT: usize = 3900;

/// Posting strategy planned by [`plan_post`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostPlan {
    /// Empty reply — post nothing.
    Empty,
    /// Table-bearing reply rendered via Slack's `markdown` block with flattened fallback text.
    MarkdownBlock {
        /// Plain `mrkdwn` fallback for notifications and older clients.
        fallback: String,
        /// Original markdown rendered in the `markdown` block.
        markdown: String,
    },
    /// One or two chunks delivered via `chat.postMessage`.
    TextChunks(Vec<String>),
    /// Three or more chunks: upload full reply as a `.md` file with opening chunk comment,
    /// retaining `chunks` as fallback if `files.uploadV2` fails.
    FileAttach {
        /// Full converted reply content for the uploaded file.
        full: String,
        /// Opening chunk used as `initial_comment`.
        lead: String,
        /// Fallback chunks if file upload is unavailable.
        chunks: Vec<String>,
    },
}

/// Decide how a raw model reply should be delivered to Slack.
#[must_use]
pub fn plan_post(raw: &str) -> PostPlan {
    let stripped = strip_think_tags(raw);
    let clean = to_slack_mrkdwn(&stripped);
    if clean.trim().is_empty() {
        return PostPlan::Empty;
    }
    if has_markdown_table(&stripped)
        && clean.chars().count() <= MAX_SLACK_TEXT
        && stripped.trim().chars().count() <= 12_000
    {
        return PostPlan::MarkdownBlock {
            fallback: clean,
            markdown: stripped.trim().to_string(),
        };
    }
    let chunks = chunk_text(&clean);
    if chunks.len() >= 3 {
        return PostPlan::FileAttach {
            full: clean,
            lead: chunks[0].clone(),
            chunks,
        };
    }
    PostPlan::TextChunks(chunks)
}

/// Convert standard Markdown into Slack `mrkdwn`, preserving code blocks and `<@USERID>` tags.
#[must_use]
pub fn to_slack_mrkdwn(text: &str) -> String {
    let (mut t, mut held) = hold_code_fences(text);
    t = flatten_tables(&t);

    static INLINE: OnceLock<Regex> = OnceLock::new();
    let inline_re = INLINE.get_or_init(|| Regex::new(r"`[^`\n]+`").expect("inline code regex"));
    t = inline_re
        .replace_all(&t, |caps: &Captures| {
            held.push(caps[0].to_string());
            format!("\u{1}{}\u{2}", held.len() - 1)
        })
        .into_owned();

    t = convert_prose(&t);

    static RESTORE: OnceLock<Regex> = OnceLock::new();
    let restore_re = RESTORE.get_or_init(|| Regex::new("\u{1}(\\d+)\u{2}").expect("restore regex"));
    restore_re
        .replace_all(&t, |caps: &Captures| {
            let idx: usize = caps[1].parse().unwrap_or(0);
            held.get(idx).cloned().unwrap_or_default()
        })
        .into_owned()
}

/// Split `text` into Slack-safe chunks without breaking `<@USERID>` mentions.
#[must_use]
pub fn chunk_text(text: &str) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut chars: Vec<char> = trimmed.chars().collect();
    while chars.len() > MAX_SLACK_TEXT {
        let last_nl = chars[..MAX_SLACK_TEXT].iter().rposition(|c| *c == '\n');
        let cut = match last_nl {
            Some(pos) if pos >= (MAX_SLACK_TEXT * 2) / 5 => pos,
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

pub(crate) fn upload_filename(now_ms: u64) -> String {
    let (y, mo, d, h, mi, s, _) = utc_civil(now_ms);
    format!("reply-{y:04}-{mo:02}-{d:02}-{h:02}-{mi:02}-{s:02}.md")
}

fn strip_think_tags(text: &str) -> String {
    static THINK: OnceLock<Regex> = OnceLock::new();
    let re =
        THINK.get_or_init(|| Regex::new(r"(?is)<think>[\s\S]*?</think>").expect("think regex"));
    re.replace_all(text, "").trim().to_string()
}

fn is_table_header(line: &str) -> bool {
    let t = line.trim();
    t.len() >= 2
        && t.starts_with('|')
        && t.ends_with('|')
        && t.chars().filter(|c| *c == '|').count() >= 2
}

fn is_table_sep(line: &str) -> bool {
    let t = line.trim();
    if !t.contains('-') {
        return false;
    }
    let inner = t.strip_prefix('|').unwrap_or(t);
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    !inner.is_empty()
        && inner
            .chars()
            .all(|c| matches!(c, '|' | ':' | '-' | ' ' | '\t'))
}

fn has_markdown_table(text: &str) -> bool {
    let lines: Vec<&str> = text.lines().collect();
    lines
        .windows(2)
        .any(|w| is_table_header(w[0]) && is_table_sep(w[1]))
}

fn table_cells(line: &str) -> Vec<String> {
    let s = line.trim();
    let s = s.strip_prefix('|').unwrap_or(s);
    let s = s.strip_suffix('|').unwrap_or(s);
    s.split('|').map(|c| c.trim().to_string()).collect()
}

fn flatten_tables(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut i = 0;
    while i < lines.len() {
        if i + 1 < lines.len() && is_table_header(lines[i]) && is_table_sep(lines[i + 1]) {
            out.push(format!("*{}*", table_cells(lines[i]).join(" — ")));
            i += 2;
            while i < lines.len()
                && lines[i].trim().starts_with('|')
                && lines[i].trim().ends_with('|')
            {
                out.push(table_cells(lines[i]).join(" — "));
                i += 1;
            }
            continue;
        }
        out.push(lines[i].to_string());
        i += 1;
    }
    out.join("\n")
}

fn hold_code_fences(text: &str) -> (String, Vec<String>) {
    let mut held = Vec::new();
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("```") {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        match after[3..].find("```") {
            Some(end) => {
                let len = 3 + end + 3;
                held.push(after[..len].to_string());
                out.push_str(&format!("\u{1}{}\u{2}", held.len() - 1));
                rest = &after[len..];
            }
            None => {
                held.push(after.to_string());
                out.push_str(&format!("\u{1}{}\u{2}", held.len() - 1));
                rest = "";
            }
        }
    }
    out.push_str(rest);
    (out, held)
}

fn convert_prose(input: &str) -> String {
    static PATTERNS: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    let rules = PATTERNS.get_or_init(|| {
        vec![
            (Regex::new(r"(?m)^#{1,6}\s+(.+)$").expect("heading"), "*$1*"),
            (
                Regex::new(r"(?m)^\s*(?:-{3,}|\*{3,}|_{3,})\s*$").expect("hr"),
                "──────────",
            ),
            (Regex::new(r"(?m)^(\s*)- \[ \]\s+").expect("todo"), "${1}☐ "),
            (
                Regex::new(r"(?m)^(\s*)- \[[xX]\]\s+").expect("done"),
                "${1}☑ ",
            ),
            (
                Regex::new(r"\*\*\*([^\n*]+)\*\*\*").expect("bold italic"),
                "*_$1_*",
            ),
            (Regex::new(r"\*\*([^\n*]+)\*\*").expect("bold"), "*$1*"),
            (
                Regex::new(r"(^|[^A-Za-z0-9_])__([^\n_]+)__([^A-Za-z0-9_]|$)").expect("dunder"),
                "$1*$2*$3",
            ),
            (Regex::new(r"~~([^\n~]+)~~").expect("strike"), "~$1~"),
            (
                Regex::new(r"!\[([^\]]*)\]\((https?:[^)\s]+)\)").expect("img"),
                "<$2|$1>",
            ),
            (
                Regex::new(r"\[([^\]]+)\]\((https?:[^)\s]+)\)").expect("link"),
                "<$2|$1>",
            ),
            (Regex::new(r"(?i)<br\s*/?>").expect("br"), "\n"),
        ]
    });
    let mut text = input.to_string();
    for (re, rep) in rules {
        text = re.replace_all(&text, *rep).into_owned();
    }
    text
}

fn mention_safe_cut(chars: &[char], cut: usize) -> usize {
    let Some(start) = chars[..cut].iter().rposition(|c| *c == '<') else {
        return cut;
    };
    let slice = &chars[start..];
    if start == 0 || !slice.starts_with(&['<', '@']) || !matches!(slice.get(2), Some('U' | 'W')) {
        return cut;
    }
    let Some(end) = slice.iter().position(|c| *c == '>') else {
        return cut;
    };
    if start + end >= cut && slice[2..end].iter().all(char::is_ascii_alphanumeric) {
        start
    } else {
        cut
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendering_preserves_mentions_code_and_tables() {
        let raw = "<think>secret</think>\n**Bold** for <@U123> and `**code**`";
        assert_eq!(
            plan_post(raw),
            PostPlan::TextChunks(vec!["*Bold* for <@U123> and `**code**`".into()])
        );

        let table = "| A | B |\n| --- | --- |\n| 1 | 2 |";
        assert!(matches!(plan_post(table), PostPlan::MarkdownBlock { .. }));

        let long = format!("{}<@U123456789> tail", "a".repeat(MAX_SLACK_TEXT - 4));
        let chunks = chunk_text(&long);
        assert_eq!(chunks.len(), 2);
        assert!(chunks[1].starts_with("<@U123456789>"));
    }
}
