//! History transport tests use the existing local HTTP fake, never live Slack.

use rust_supervisor_prototype::transport::{
    HistoryCall, MockTransport, Outgoing, RealSlackTransport, Transport,
};
use serde_json::{json, Value};

#[path = "support/http.rs"]
mod http;

#[test]
fn channel_and_dm_history_reuse_the_posting_client_and_token() {
    let history = json!({
        "ok": true,
        "messages": [{"ts": "2.0", "user": "U1", "text": "latest"}],
        "has_more": true,
        "response_metadata": {"next_cursor": "next-page"}
    });
    let (base, captured) = http::fake_http::<4096>(vec![
        (200, String::new(), history.to_string()),
        (200, String::new(), history.to_string()),
        (
            200,
            String::new(),
            json!({"ok": true, "ts": "3.0"}).to_string(),
        ),
    ]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    for channel in ["C123", "D123"] {
        assert_eq!(
            transport
                .conversation_history(channel, None, 20, None)
                .unwrap(),
            history
        );
    }
    transport
        .post(Outgoing::Message {
            channel: "C123".into(),
            thread_ts: None,
            text: "posted".into(),
            markdown: None,
        })
        .unwrap();

    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for (request, channel) in requests.iter().zip(["C123", "D123"]) {
        assert_eq!(
            request.request_line,
            format!("GET /conversations.history?channel={channel}&limit=20 HTTP/1.1")
        );
        assert!(request.body.is_empty());
    }
    assert!(requests[2]
        .request_line
        .starts_with("POST /chat.postMessage "));
    for request in requests.iter() {
        assert!(request
            .headers
            .to_lowercase()
            .contains("authorization: bearer test-bot-token"));
        assert!(!request.request_line.contains("test-bot-token"));
    }
}

#[test]
fn thread_history_uses_replies_and_preserves_pagination() {
    let history = json!({
        "ok": true,
        "messages": [
            {"ts": "1.2", "text": "root"},
            {"ts": "1.3", "thread_ts": "1.2", "text": "first reply"}
        ],
        "has_more": true,
        "response_metadata": {"next_cursor": "later-replies"}
    });
    let latest = json!({
        "ok": true,
        "messages": [{"ts": "9.9", "thread_ts": "1.2", "text": "latest reply"}],
        "has_more": false,
        "response_metadata": {"next_cursor": ""}
    });
    let (base, captured) = http::fake_http::<4096>(vec![
        (200, String::new(), history.to_string()),
        (200, String::new(), latest.to_string()),
    ]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport
            .conversation_history("C123", Some("1.2"), 2, None)
            .unwrap(),
        history
    );
    assert_eq!(
        transport
            .conversation_history("C123", Some("1.2"), 2, Some("later-replies"))
            .unwrap(),
        latest
    );
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].request_line,
        "GET /conversations.replies?channel=C123&limit=2&ts=1.2 HTTP/1.1"
    );
    assert_eq!(
        requests[1].request_line,
        "GET /conversations.replies?channel=C123&limit=2&ts=1.2&cursor=later-replies HTTP/1.1"
    );
    assert!(requests[0].body.is_empty());
}

#[test]
fn channel_history_cursor_is_encoded_as_a_query_value() {
    let (base, captured) = http::fake_http::<4096>(vec![(
        200,
        String::new(),
        json!({"ok": true, "messages": [], "has_more": false}).to_string(),
    )]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    transport
        .conversation_history("C123", None, 20, Some("next+/=&channel=CEVIL"))
        .unwrap();
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].request_line,
        "GET /conversations.history?channel=C123&limit=20&cursor=next%2B%2F%3D%26channel%3DCEVIL HTTP/1.1"
    );
}

#[test]
fn history_reports_slack_errors_without_credentials() {
    for (thread_ts, method) in [
        (None, "conversations.history"),
        (Some("1.2"), "conversations.replies"),
    ] {
        let (base, captured) = http::fake_http::<4096>(vec![(
            200,
            String::new(),
            json!({"ok": false, "error": "missing_scope"}).to_string(),
        )]);
        let transport = RealSlackTransport::with_base_url("secret-fake-token".into(), base);
        let error = transport
            .conversation_history("C123", thread_ts, 20, None)
            .unwrap_err();
        assert_eq!(error, format!("{method} failed: missing_scope"));
        assert!(!error.contains("secret-fake-token"));
        assert_eq!(captured.lock().unwrap().len(), 1);
    }
}

#[test]
fn history_rate_limit_retry_is_bounded_and_preserves_parameters() {
    let (base, captured) = http::fake_http::<4096>(vec![
        (
            429,
            "retry-after: 0\r\n".into(),
            json!({"ok": false, "error": "ratelimited"}).to_string(),
        );
        2
    ]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport
            .conversation_history("D123", Some("1.2"), 5, Some("next-page"))
            .unwrap_err(),
        "conversations.replies failed: ratelimited"
    );
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].request_line, requests[1].request_line);
}

#[test]
fn malformed_history_does_not_claim_a_successful_read() {
    for response in [
        json!({"ok": true}),
        json!({"ok": true, "messages": "not an array"}),
    ] {
        let (base, _) = http::fake_http::<4096>(vec![(200, String::new(), response.to_string())]);
        let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
        assert_eq!(
            transport
                .conversation_history("C123", None, 20, None)
                .unwrap_err(),
            "conversations.history: missing messages array in response"
        );
    }
}

#[test]
fn mock_history_records_reads_separately_from_posts_and_can_fail() {
    let transport = MockTransport::default();
    assert_eq!(
        transport
            .conversation_history("C123", None, 20, None)
            .unwrap()["messages"],
        json!([])
    );
    let response: Value = json!({"ok": true, "messages": [{"text": "known"}], "has_more": false});
    transport.set_history_response(Ok(response.clone()));
    assert_eq!(
        transport
            .conversation_history("D123", Some("1.2"), 5, Some("next-page"))
            .unwrap(),
        response
    );
    transport.set_history_response(Err("missing_scope".into()));
    assert_eq!(
        transport
            .conversation_history("D123", None, 1, None)
            .unwrap_err(),
        "missing_scope"
    );
    assert_eq!(
        transport.history_calls(),
        vec![
            HistoryCall {
                channel: "C123".into(),
                thread_ts: None,
                limit: 20,
                cursor: None,
            },
            HistoryCall {
                channel: "D123".into(),
                thread_ts: Some("1.2".into()),
                limit: 5,
                cursor: Some("next-page".into()),
            },
            HistoryCall {
                channel: "D123".into(),
                thread_ts: None,
                limit: 1,
                cursor: None,
            },
        ]
    );
    assert!(transport.posted().is_empty());
}
