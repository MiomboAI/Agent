//! Scheduled-message transport tests use localhost fixtures, never live Slack.

use rust_supervisor_prototype::transport::SlackApi;
use serde_json::{json, Value};

#[path = "support/http.rs"]
mod http;

fn response(body: Value) -> (u16, String, String) {
    (200, String::new(), body.to_string())
}

#[test]
fn schedule_and_delete_use_the_bot_token_and_documented_json_fields() {
    let (base, captured) = http::fake_http::<4096>(vec![
        response(json!({"ok": true, "scheduled_message_id": "Q123"})),
        response(json!({"ok": true})),
    ]);
    let api = SlackApi::with_base_url("test-bot-token".into(), base);
    let text = "⚠ Picard has been silent since 14:05 UTC";
    let id = api.schedule_message("C123", text, 1_800_000_000).unwrap();
    assert_eq!(id, "Q123");
    api.delete_scheduled_message("C123", &id).unwrap();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].request_line, "POST /chat.scheduleMessage HTTP/1.1");
    assert_eq!(requests[1].request_line, "POST /chat.deleteScheduledMessage HTTP/1.1");
    assert_eq!(
        serde_json::from_str::<Value>(&requests[0].body).unwrap(),
        json!({"channel": "C123", "text": text, "post_at": 1_800_000_000})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&requests[1].body).unwrap(),
        json!({"channel": "C123", "scheduled_message_id": "Q123"})
    );
    for request in requests.iter() {
        assert!(request.headers.to_lowercase().contains("authorization: bearer test-bot-token"));
        assert!(!request.body.contains("test-bot-token"));
    }
}

#[test]
fn schedule_rejects_missing_or_invalid_ids() {
    for id in [Value::Null, json!(""), json!("  "), json!(123)] {
        let (base, _) = http::fake_http::<4096>(vec![response(json!({
            "ok": true, "scheduled_message_id": id
        }))]);
        let api = SlackApi::with_base_url("test-bot-token".into(), base);
        assert_eq!(
            api.schedule_message("C123", "alarm", 1_800_000_000).unwrap_err(),
            "chat.scheduleMessage: missing scheduled_message_id in response"
        );
    }
}

#[test]
fn list_reads_all_pages_with_the_channel_and_opaque_cursor() {
    let cursor = "next+/=&channel=CEVIL";
    let (base, captured) = http::fake_http::<4096>(vec![
        response(json!({
            "ok": true, "scheduled_messages": [{"id": "Q1", "channel_id": "C123"}],
            "response_metadata": {"next_cursor": cursor}
        })),
        response(json!({
            "ok": true, "scheduled_messages": [],
            "response_metadata": {"next_cursor": "last-page"}
        })),
        response(json!({
            "ok": true, "scheduled_messages": [{"id": 1298393284, "channel_id": "C123"}],
            "response_metadata": {"next_cursor": ""}
        })),
    ]);
    let api = SlackApi::with_base_url("test-bot-token".into(), base);
    assert_eq!(api.scheduled_message_ids("C123").unwrap(), ["Q1", "1298393284"]);
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for (request, cursor) in requests.iter().zip([None, Some(cursor), Some("last-page")]) {
        assert_eq!(request.request_line, "POST /chat.scheduledMessages.list HTTP/1.1");
        assert!(request.headers.to_lowercase().contains("authorization: bearer test-bot-token"));
        let mut expected = json!({"channel": "C123", "limit": 100});
        if let Some(cursor) = cursor {
            expected["cursor"] = json!(cursor);
        }
        assert_eq!(serde_json::from_str::<Value>(&request.body).unwrap(), expected);
    }
}

#[test]
fn wrappers_propagate_slack_errors_without_credentials() {
    let (base, _) = http::fake_http::<4096>(vec![
        response(json!({"ok": false, "error": "time_in_past"})),
        response(json!({"ok": false, "error": "invalid_scheduled_message_id"})),
        response(json!({
            "ok": true, "scheduled_messages": [{"id": "Q1"}],
            "response_metadata": {"next_cursor": "next-page"}
        })),
        response(json!({"ok": false, "error": "invalid_auth"})),
    ]);
    let api = SlackApi::with_base_url("secret-fake-token".into(), base);
    assert_eq!(
        api.schedule_message("C123", "alarm", 0).unwrap_err(),
        "chat.scheduleMessage failed: time_in_past"
    );
    assert_eq!(
        api.delete_scheduled_message("C123", "Q1").unwrap_err(),
        "chat.deleteScheduledMessage failed: invalid_scheduled_message_id"
    );
    assert_eq!(
        api.scheduled_message_ids("C123").unwrap_err(),
        "chat.scheduledMessages.list failed: invalid_auth"
    );
}

#[test]
fn malformed_list_pages_never_return_an_empty_or_partial_success() {
    for malformed in [
        json!({"ok": true}),
        json!({"ok": true, "scheduled_messages": "not an array"}),
        json!({"ok": true, "scheduled_messages": [null]}),
        json!({"ok": true, "scheduled_messages": [{}]}),
        json!({"ok": true, "scheduled_messages": [{"id": ""}]}),
        json!({"ok": true, "scheduled_messages": [{"id": -1}]}),
        json!({"ok": true, "scheduled_messages": [{"id": 1.5}]}),
        json!({"ok": true, "scheduled_messages": [], "response_metadata": {"next_cursor": 123}}),
    ] {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({
                "ok": true, "scheduled_messages": [{"id": "Q1"}],
                "response_metadata": {"next_cursor": "next-page"}
            })),
            response(malformed.clone()),
        ]);
        let api = SlackApi::with_base_url("test-bot-token".into(), base);
        assert!(
            api.scheduled_message_ids("C123").unwrap_err().starts_with("chat.scheduledMessages.list:"),
            "response: {malformed}"
        );
        assert_eq!(captured.lock().unwrap().len(), 2);
    }
}

#[test]
fn list_retries_rate_limits_once_without_changing_the_page() {
    let ratelimited = (
        429,
        "retry-after: 0\r\n".into(),
        json!({"ok": false, "error": "ratelimited"}).to_string(),
    );
    let (base, captured) = http::fake_http::<4096>(vec![
        response(json!({
            "ok": true, "scheduled_messages": [{"id": "Q1"}],
            "response_metadata": {"next_cursor": "next-page"}
        })),
        ratelimited.clone(),
        ratelimited,
    ]);
    let api = SlackApi::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        api.scheduled_message_ids("C123").unwrap_err(),
        "chat.scheduledMessages.list failed: ratelimited"
    );
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].body, requests[2].body);
}

#[test]
fn list_rejects_repeated_cursors_and_bounds_unending_unique_cursors() {
    for repeats in [true, false] {
        let count = if repeats { 2 } else { 100 };
        let pages = (0..count).map(|page| response(json!({
            "ok": true, "scheduled_messages": [],
            "response_metadata": {"next_cursor": if repeats { "repeated".into() } else { format!("page-{page}") }}
        }))).collect();
        let (base, captured) = http::fake_http::<4096>(pages);
        let api = SlackApi::with_base_url("test-bot-token".into(), base);
        assert_eq!(
            api.scheduled_message_ids("C123").unwrap_err(),
            if repeats {
                "chat.scheduledMessages.list: repeated pagination cursor"
            } else {
                "chat.scheduledMessages.list: pagination exceeded 100 pages"
            }
        );
        assert_eq!(captured.lock().unwrap().len(), count);
    }
}
