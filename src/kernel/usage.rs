//! Per-thread cumulative token, cache, and cost telemetry aggregation.

use serde_json::{json, Value};

/// Merge one per-turn `usage` JSON object into cumulative thread telemetry.
pub(super) fn merge_thread_usage(
    prev: Option<&Value>,
    turn_usage: &Value,
    duration_ms: u64,
) -> Value {
    let get_u64 = |val: Option<&Value>, key: &str| -> u64 {
        val.and_then(|v| v.get(key))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let get_finite_f64 = |val: Option<&Value>, key: &str| -> Option<f64> {
        val.and_then(|v| v.get(key))
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
    };
    let prev_acc = prev
        .and_then(|p| p.get("accounting"))
        .and_then(Value::as_str);
    let turn_acc = turn_usage.get("accounting").and_then(Value::as_str);
    let accounting_changed = matches!((prev_acc, turn_acc), (Some(a), Some(b)) if a != b);
    let base = if accounting_changed { None } else { prev };

    let turns = get_u64(prev, "turns").saturating_add(1);
    let last_in = get_u64(Some(turn_usage), "input_tokens");
    let last_out = get_u64(Some(turn_usage), "output_tokens");
    let last_cr = get_u64(Some(turn_usage), "cache_read_tokens");
    let last_cw = get_u64(Some(turn_usage), "cache_write_tokens");
    let total_in = get_u64(base, "input_tokens").saturating_add(last_in);
    let total_out = get_u64(base, "output_tokens").saturating_add(last_out);
    let total_cr = get_u64(base, "cache_read_tokens").saturating_add(last_cr);
    let total_cw = get_u64(base, "cache_write_tokens").saturating_add(last_cw);
    let accounting = turn_acc.or(prev_acc);
    let denom = match accounting {
        Some("inclusive") => total_in,
        _ => total_in.saturating_add(total_cr).saturating_add(total_cw),
    };
    let cache_hit_pct = (denom > 0)
        .then(|| (((total_cr as f64 / denom as f64) * 100.0).min(100.0) * 10.0).round() / 10.0);
    let last_ctx = get_u64(Some(turn_usage), "last_context_tokens");
    let last_cost = get_finite_f64(Some(turn_usage), "cost_usd");
    let prev_cost = get_finite_f64(prev, "cost_usd");
    let total_cost = match (prev_cost, last_cost) {
        (Some(a), Some(b)) => Some(((a + b) * 1_000_000.0).round() / 1_000_000.0),
        (None, Some(b)) => Some((b * 1_000_000.0).round() / 1_000_000.0),
        (Some(a), None) => Some(a),
        (None, None) => None,
    };
    let mut out = json!({
        "turns": turns,
        "input_tokens": total_in,
        "output_tokens": total_out,
        "cache_read_tokens": total_cr,
        "cache_write_tokens": total_cw,
        "last_input_tokens": last_in,
        "last_output_tokens": last_out,
        "last_cache_read_tokens": last_cr,
        "last_duration_ms": duration_ms,
    });
    if let Some(obj) = out.as_object_mut() {
        if let Some(acc) = accounting {
            obj.insert("accounting".into(), json!(acc));
        }
        if last_ctx > 0 {
            obj.insert("last_context_tokens".into(), json!(last_ctx));
        }
        if let Some(pct) = cache_hit_pct {
            obj.insert("cache_hit_pct".into(), json!(pct));
        }
        if let Some(c) = total_cost {
            obj.insert("cost_usd".into(), json!(c));
        }
        if let Some(lc) = last_cost {
            obj.insert("last_cost_usd".into(), json!(lc));
        }
    }
    out
}
