//! First-boot setup conversation state, ported from the JavaScript
//! supervisor: until the agent has an identity and a working
//! engine, DMs run a short deterministic conversation (pick an
//! engine from what detection finds, accept or adjust its default
//! model pair, give the persona brief) instead of a model turn.
//! The conversation itself lives on `App` (`App::setup_turn`); this
//! module holds the persisted state shape and the pick parsing.

use crate::detect::DetectedEngine;
use serde::{Deserialize, Serialize};

pub const STEP_ENGINE: &str = "engine";
pub const STEP_MODELS: &str = "models";
pub const STEP_PERSONA: &str = "persona";

fn is_false(b: &bool) -> bool {
    !b
}

/// `state/setup.json`: either an in-progress `{step, ...}` or the
/// terminal `{done: true}` (the JS file shapes).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupState {
    #[serde(default, skip_serializing_if = "is_false")]
    pub done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub front: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub back: Option<String>,
    #[serde(rename = "backEffort", default, skip_serializing_if = "Option::is_none")]
    pub back_effort: Option<String>,
}

impl SetupState {
    pub fn at_engine_step() -> Self {
        SetupState { step: Some(STEP_ENGINE.to_string()), ..Default::default() }
    }

    pub fn done() -> Self {
        SetupState { done: true, ..Default::default() }
    }
}

/// Parse an engine pick (the JS `parseEnginePick`): a leading
/// integer selects by list number; otherwise a case-insensitive
/// exact engine name, or a label containing the whole reply.
pub fn parse_engine_pick(body: &str, usable: &[DetectedEngine]) -> Option<usize> {
    if let Some(n) = parse_int_prefix(body) {
        if n >= 1 && (n as usize) <= usable.len() {
            return Some((n - 1) as usize);
        }
    }
    let low = body.trim().to_lowercase();
    if low.is_empty() {
        return None;
    }
    usable.iter().position(|d| d.name == low || d.label.to_lowercase().contains(&low))
}

/// JS `parseInt`: optional sign, then a digit prefix; trailing
/// non-digits are ignored.
fn parse_int_prefix(s: &str) -> Option<i64> {
    let t = s.trim_start();
    let mut chars = t.chars().peekable();
    let sign = match chars.peek() {
        Some('-') => {
            chars.next();
            -1
        }
        Some('+') => {
            chars.next();
            1
        }
        _ => 1,
    };
    let mut value: i64 = 0;
    let mut any = false;
    for c in chars {
        match c.to_digit(10) {
            Some(d) => {
                any = true;
                value = value.saturating_mul(10).saturating_add(d as i64);
            }
            None => break,
        }
    }
    any.then_some(sign * value)
}

/// How an absent model renders inside the JS setup texts (string
/// concatenation of `undefined`).
pub fn fmt_opt(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or("undefined")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usable() -> Vec<DetectedEngine> {
        vec![
            DetectedEngine::synthetic("muse", true),
            DetectedEngine::synthetic("agy", true),
            DetectedEngine::synthetic("claude", true),
        ]
    }

    #[test]
    fn picks_by_number_name_and_label() {
        let u = usable();
        assert_eq!(parse_engine_pick("1", &u), Some(0));
        assert_eq!(parse_engine_pick("2 please", &u), Some(1), "parseInt takes the prefix");
        assert_eq!(parse_engine_pick("claude", &u), Some(2), "exact engine name");
        assert_eq!(parse_engine_pick("Antigravity", &u), Some(1), "label contains the reply");
        assert_eq!(parse_engine_pick("9", &u), None, "out of range falls through to labels");
        assert_eq!(parse_engine_pick("hello", &u), None);
        assert_eq!(parse_engine_pick("", &u), None);
    }

    #[test]
    fn setup_state_serializes_like_js() {
        let json = serde_json::to_string(&SetupState::at_engine_step()).expect("serialize");
        assert_eq!(json, "{\"step\":\"engine\"}");
        let json = serde_json::to_string(&SetupState::done()).expect("serialize done");
        assert_eq!(json, "{\"done\":true}");
        let parsed: SetupState =
            serde_json::from_str("{\"step\":\"models\",\"engine\":\"muse\",\"backEffort\":\"max\"}")
                .expect("parse JS-written state");
        assert_eq!(parsed.back_effort.as_deref(), Some("max"));
    }
}
