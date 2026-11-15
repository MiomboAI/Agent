//! The `AGENT_TOOL_CALL` protocol's pure half, ported from the
//! JavaScript supervisor: parsing a model reply into a tool call /
//! plain prose / protocol error, and judging whether the prose
//! before a marker reads as a postable acknowledgment. Tool
//! *execution* lives on `App` (`app::App::execute_tool`), which owns
//! the tmux layer, configuration, and conversation context.

use crate::render::{extract_json_object, to_slack_mrkdwn};
use serde_json::{json, Value};

/// The operational envelope, named once in the JavaScript version
/// (ARCHITECTURE.md quotes these there).
pub const MAX_TOOL_CALLS_PER_TURN: usize = 25;
pub const TURN_SOFT_LIMIT_MS: u64 = 150_000;
pub const TOOL_RESULT_CAP: usize = 14_000;

/// Tools the service implements (the JS `TOOL_IMPLS` keys). A call to
/// anything else is not a tool call at all: with the marker present
/// it is a protocol error, never executed and never posted.
pub const KNOWN_TOOLS: &[&str] = &[
    "tmux_create",
    "tmux_send",
    "tmux_read",
    "tmux_list",
    "tmux_kill",
    "config_get",
    "config_set",
    "conversation_read",
    "conversation_post",
    "present_choices",
    "timer_set",
];

/// Validate a timer tool call without coercing JSON strings, booleans, or missing values.
///
/// # Errors
/// Returns a model-facing error for malformed arguments or out-of-range timer values.
pub fn validated_timer_args(args: &Value) -> Result<(f64, &str), String> {
    let args = args.as_object().ok_or("timer_set args must be an object")?;
    if args.keys().any(|key| !matches!(key.as_str(), "delay_minutes" | "prompt")) {
        return Err("timer_set accepts only delay_minutes and prompt".to_string());
    }
    let delay_minutes = args
        .get("delay_minutes")
        .and_then(Value::as_f64)
        .ok_or("delay_minutes must be a number between 1 and 10080")?;
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .ok_or("prompt must be a non-empty string of at most 2000 characters")?;
    crate::timers::validate(delay_minutes, prompt).map_err(|error| error.to_string())?;
    Ok((delay_minutes, prompt))
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub tool: String,
    pub args: Value,
    /// Prose before the marker (a candidate acknowledgment).
    pub prose: String,
    /// Prose after the JSON object in the same reply.
    pub trailing_prose: String,
}

/// The three outcomes of [`parse_tool_call`], mirroring the JS
/// function's tool-call / null / `{error}` returns.
#[derive(Debug, Clone, PartialEq)]
pub enum ToolParse {
    Call(ToolCall),
    /// Plain prose: no marker, and no leading tool-shaped object.
    Prose,
    /// The marker was present but the directive could not be
    /// extracted or parsed. Never posted, never executed.
    Error,
}

fn strip_code_fence(text: &str) -> String {
    // JS: t.trim().replace(/^```(?:json)?\s*/i,'').replace(/\s*```$/,'').trim()
    let mut t = text.trim();
    if let Some(rest) = t.strip_prefix("```") {
        let rest = if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("json") {
            &rest[4..]
        } else {
            rest
        };
        t = rest.trim_start();
    }
    if let Some(rest) = t.strip_suffix("```") {
        t = rest.trim_end();
    }
    t.trim().to_string()
}

fn find_subslice(hay: &[char], needle: &[char]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    hay.windows(needle.len()).position(|w| w == needle)
}

/// Parse one model reply, mirroring the JS `parseToolCall` exactly,
/// including its capture of prose before and after the directive (a
/// mixed reply must never be posted raw — that is how a raw tool
/// call leaked to a user on 2026-10-23).
pub fn parse_tool_call(text: &str) -> ToolParse {
    let t = strip_code_fence(text);
    let chars: Vec<char> = t.chars().collect();
    let marker: Vec<char> = "AGENT_TOOL_CALL".chars().collect();
    let idx = find_subslice(&chars, &marker);
    let (mut prose, obj) = match idx {
        Some(i) => (
            chars[..i].iter().collect::<String>().trim().to_string(),
            extract_json_object(&chars, i),
        ),
        None if t.starts_with('{') => (String::new(), extract_json_object(&chars, 0)),
        None => (String::new(), None),
    };
    let Some((json_text, end)) = obj else {
        return if idx.is_some() { ToolParse::Error } else { ToolParse::Prose };
    };
    if let Ok(parsed) = serde_json::from_str::<Value>(&json_text) {
        if let Some(tool) = parsed.get("tool").and_then(Value::as_str) {
            if KNOWN_TOOLS.contains(&tool) {
                if prose.chars().count() > 700 || prose.starts_with('{') {
                    prose = String::new();
                }
                let trailing: String = chars[end..].iter().collect::<String>().trim().to_string();
                return ToolParse::Call(ToolCall {
                    tool: tool.to_string(),
                    args: parsed.get("args").cloned().unwrap_or_else(|| json!({})),
                    prose,
                    trailing_prose: if trailing.chars().count() <= 4000 {
                        trailing
                    } else {
                        String::new()
                    },
                });
            }
        }
    }
    if idx.is_some() {
        ToolParse::Error
    } else {
        ToolParse::Prose
    }
}

/// Whether prose before a tool-call marker reads as a postable
/// acknowledgment: one finished sentence or two, on one line, ending
/// in terminal punctuation, and not the model's working notes.
/// Ported from the JS `isPostableAck` (2026-10-24 incident: a weaker
/// model's drafting was posted verbatim).
pub fn is_postable_ack(prose: &str) -> bool {
    let p = prose.trim();
    if p.is_empty() || p.chars().count() > 220 {
        return false;
    }
    if p.contains('\n') {
        return false;
    }
    // /[.!?…]["'”’)\]]*$/ — ends in terminal punctuation, allowing
    // closing quotes/brackets after it.
    let core = p.trim_end_matches(['\"', '\'', '”', '’', ')', ']']);
    if !core.ends_with(['.', '!', '?', '…']) {
        return false;
    }
    // At most two sentence-ending groups: /[.!?…]+/g
    let mut groups = 0usize;
    let mut in_group = false;
    for c in p.chars() {
        let term = matches!(c, '.' | '!' | '?' | '…');
        if term && !in_group {
            groups += 1;
        }
        in_group = term;
    }
    if groups > 2 {
        return false;
    }
    // /^(draft|thinking|reasoning|analysis|note to self|let me think)\b/i
    let lower = p.to_lowercase();
    for word in ["draft", "thinking", "reasoning", "analysis", "note to self", "let me think"] {
        if let Some(rest) = lower.strip_prefix(word) {
            let boundary = rest
                .chars()
                .next()
                .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
            if boundary {
                return false;
            }
        }
    }
    true
}

/// Button-choice blocks for `present_choices` (the JS
/// `choicesBlocks`): a section with the question, then an actions
/// block of buttons. The conversation key and the chosen option
/// travel in each button's value; the click is routed by them, not
/// by session state. Pure, so the shape is testable without a live
/// conversation.
pub fn choices_blocks(question: &str, options: &[String], key: &str) -> Value {
    let elements: Vec<Value> = options
        .iter()
        .map(|o| {
            json!({
                "type": "button",
                "action_id": "agent_choice",
                "text": { "type": "plain_text", "text": o.chars().take(70).collect::<String>() },
                "value": serde_json::to_string(&json!({ "k": key, "o": o }))
                    .unwrap_or_default(),
            })
        })
        .collect();
    json!([
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": to_slack_mrkdwn(question).chars().take(2900).collect::<String>(),
                "verbatim": true,
            },
        },
        { "type": "actions", "block_id": "agent_choices", "elements": elements },
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timer_tool_is_recognized_without_list_or_cancel_tools() {
        let parsed = call(
            r#"AGENT_TOOL_CALL {"tool":"timer_set","args":{"delay_minutes":1.5,"prompt":"Check again"}}"#,
        );
        assert_eq!(parsed.tool, "timer_set");
        assert_eq!(validated_timer_args(&parsed.args).unwrap(), (1.5, "Check again"));
        for name in ["timer_list", "timer_cancel"] {
            assert_eq!(
                parse_tool_call(&format!(r#"AGENT_TOOL_CALL {{"tool":"{name}","args":{{}}}}"#)),
                ToolParse::Error,
                "unexpected extra timer tool: {name}",
            );
        }
    }

    #[test]
    fn timer_args_reject_wrong_shapes_types_and_ranges() {
        for args in [
            Value::Null,
            json!([]),
            json!("timer"),
            json!({}),
            json!({"prompt":"Check again"}),
            json!({"delay_minutes":1}),
            json!({"delay_minutes":1,"prompt":"Check again","conversation_key":"dm:DOTHER"}),
            json!({"delay_minutes":"1","prompt":"Check again"}),
            json!({"delay_minutes":true,"prompt":"Check again"}),
            json!({"delay_minutes":null,"prompt":"Check again"}),
            json!({"delay_minutes":0,"prompt":"Check again"}),
            json!({"delay_minutes":-1,"prompt":"Check again"}),
            json!({"delay_minutes":0.999,"prompt":"Check again"}),
            json!({"delay_minutes":10080.001,"prompt":"Check again"}),
            json!({"delay_minutes":1,"prompt":null}),
            json!({"delay_minutes":1,"prompt":42}),
            json!({"delay_minutes":1,"prompt":false}),
            json!({"delay_minutes":1,"prompt":""}),
            json!({"delay_minutes":1,"prompt":" \n\t "}),
            json!({"delay_minutes":1,"prompt":"x".repeat(2001)}),
            json!({"delay_minutes":1,"prompt":"🌅".repeat(2001)}),
        ] {
            let error = validated_timer_args(&args)
                .expect_err(&format!("invalid timer args accepted: {args}"));
            assert!(!error.trim().is_empty(), "missing error explanation for {args}");
        }
    }

    #[test]
    fn timer_args_accept_fractional_minutes_and_unicode_character_limit() {
        for delay in [1.0, 1.5, 10080.0] {
            let prompt = "🌅".repeat(2000);
            let args = json!({"delay_minutes":delay,"prompt":prompt});
            let (actual_delay, actual_prompt) = validated_timer_args(&args).unwrap();
            assert_eq!(actual_delay, delay);
            assert_eq!(actual_prompt, prompt);
        }
    }

    #[test]
    fn choices_preserve_explicit_mentions_without_automatic_name_parsing() {
        let question = "<@U0CD9PCJ39V> @Picard @channel @here @everyone";
        let blocks = choices_blocks(question, &["Ready".into()], "dm:D1");
        assert_eq!(blocks[0]["text"]["text"], question);
        assert_eq!(blocks[0]["text"]["verbatim"], true);
    }

    fn call(text: &str) -> ToolCall {
        match parse_tool_call(text) {
            ToolParse::Call(c) => c,
            other => panic!("expected a tool call, got {other:?}"),
        }
    }

    // The JS --selftest parser cases, one for one.
    #[test]
    fn parser_cases_from_js_selftest() {
        let c = call(r#"AGENT_TOOL_CALL {"tool":"tmux_list","args":{}}"#);
        assert_eq!(c.tool, "tmux_list");
        let c = call("On it.\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}");
        assert_eq!(c.tool, "tmux_list");
        assert_eq!(c.prose, "On it.");
        let c = call("AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}\nHere is the report.");
        assert!(c.trailing_prose.contains("report"));
        assert_eq!(
            parse_tool_call(r#"AGENT_TOOL_CALL {"tool":"tmux_create","args":"#),
            ToolParse::Error,
            "truncated directive is a protocol error, not prose"
        );
        assert_eq!(parse_tool_call("Just a normal answer."), ToolParse::Prose);
    }

    #[test]
    fn parser_fences_bare_json_and_unknown_tools() {
        let c = call("```json\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\"}\n```");
        assert_eq!(c.tool, "tmux_list");
        assert_eq!(c.args, json!({}), "missing args default to an empty object");
        // A bare leading object naming a known tool also parses (JS).
        let c = call(r#"{"tool":"config_get","args":{}}"#);
        assert_eq!(c.tool, "config_get");
        // Unknown tool WITH the marker: protocol error, never executed.
        assert_eq!(parse_tool_call(r#"AGENT_TOOL_CALL {"tool":"teleport","args":{}}"#), ToolParse::Error);
        // Unknown tool as a bare object: plain prose (no marker).
        assert_eq!(parse_tool_call(r#"{"tool":"teleport","args":{}}"#), ToolParse::Prose);
        // Ordinary JSON in prose is prose.
        assert_eq!(parse_tool_call(r#"{"answer": 42}"#), ToolParse::Prose);
        // Over-long prose before the marker is dropped, the call stands.
        let long = format!("{}\nAGENT_TOOL_CALL {{\"tool\":\"tmux_list\",\"args\":{{}}}}", "x".repeat(701));
        assert_eq!(call(&long).prose, "");
    }

    // The JS --selftest choices case.
    #[test]
    fn choices_blocks_encode_options() {
        let cb = choices_blocks("Proceed?", &["Yes".to_string(), "No".to_string()], "dm:C1");
        let arr = cb.as_array().expect("blocks array");
        assert_eq!(arr.len(), 2);
        let elements = arr[1]["elements"].as_array().expect("button elements");
        assert_eq!(elements.len(), 2);
        let value: Value =
            serde_json::from_str(elements[0]["value"].as_str().expect("value string")).unwrap();
        assert_eq!(value["o"], "Yes");
        assert_eq!(value["k"], "dm:C1");
        assert_eq!(arr[1]["block_id"], "agent_choices");
        assert_eq!(elements[0]["action_id"], "agent_choice");
    }

    // The JS --selftest ack cases, one for one.
    #[test]
    fn ack_cases_from_js_selftest() {
        assert!(is_postable_ack("On it — checking both sessions now."));
        assert!(is_postable_ack("Acknowledged. I will attend to it."));
        assert!(!is_postable_ack("Let me check both sessions and see where "));
        assert!(!is_postable_ack(
            "Draft: first list the sessions, then read each one and compare against the findings file before summarizing."
        ));
        assert!(!is_postable_ack("Checking now.\nFirst the sessions, then the files."));
    }
}
