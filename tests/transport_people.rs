//! Workspace roster and mention posting tests use local HTTP fakes only.

use rust_supervisor_prototype::people::Person;
use rust_supervisor_prototype::render::{plan_post, to_slack_mrkdwn, PostPlan};
use rust_supervisor_prototype::transport::{
    post_message_body, Outgoing, RealSlackTransport, Transport,
};
use serde_json::{json, Value};

#[path = "support/http.rs"]
mod http;

fn response(value: Value) -> (u16, String, String) {
    (200, String::new(), value.to_string())
}

#[test]
fn roster_reads_every_page_even_when_a_page_is_empty_and_reuses_the_posting_token() {
    let cursor = "next+/=&limit=1";
    let (base, captured) = http::fake_http::<4096>(vec![
        response(json!({
            "ok": true,
            "members": [{"id": "U1", "profile": {"display_name": "Picard"}}],
            "response_metadata": {"next_cursor": cursor}
        })),
        response(json!({
            "ok": true, "members": [],
            "response_metadata": {"next_cursor": "last-page"}
        })),
        response(json!({
            "ok": true,
            "members": [{"id": "W2", "profile": {"display_name": "Derek"}}],
            "response_metadata": {"next_cursor": ""}
        })),
        response(json!({"ok": true, "ts": "3.0"})),
    ]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport.workspace_people().unwrap(),
        vec![
            Person {
                id: "U1".into(),
                display_name: "Picard".into(),
                real_name: None,
                username: None,
            },
            Person {
                id: "W2".into(),
                display_name: "Derek".into(),
                real_name: None,
                username: None,
            },
        ]
    );
    transport
        .post(Outgoing::Message {
            channel: "C123".into(),
            thread_ts: None,
            text: "<@U1>".into(),
            markdown: None,
        })
        .unwrap();
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[0].request_line,
        "GET /users.list?limit=200 HTTP/1.1"
    );
    assert_eq!(
        requests[1].request_line,
        "GET /users.list?limit=200&cursor=next%2B%2F%3D%26limit%3D1 HTTP/1.1"
    );
    assert_eq!(
        requests[2].request_line,
        "GET /users.list?limit=200&cursor=last-page HTTP/1.1"
    );
    assert_eq!(requests[3].request_line, "POST /chat.postMessage HTTP/1.1");
    for request in requests.iter() {
        assert!(request
            .headers
            .to_lowercase()
            .contains("authorization: bearer test-bot-token"));
        assert!(!request.request_line.contains("test-bot-token"));
    }
    assert!(requests[..3].iter().all(|request| request.body.is_empty()));
}

#[test]
fn roster_uses_name_fallbacks_keeps_aliases_and_distinguishes_duplicate_names() {
    let (base, _) = http::fake_http::<4096>(vec![response(json!({
        "ok": true,
        "members": [
            {"id": "U1", "name": "derekjblair", "real_name": "Old Name",
             "profile": {"display_name": " Big Dog ", "real_name": "Derek Blair"}},
            {"id": "U2", "name": "picard", "is_bot": true,
             "profile": {"display_name": "", "real_name": "Picard"}},
            {"id": "U3", "name": "riker", "real_name": "Riker",
             "profile": {"display_name": " ", "real_name": ""}},
            {"id": "U4", "name": "username", "profile": {}},
            {"id": "U5"},
            {"id": "W6", "profile": {"display_name": "Picard"}},
            {"id": "U7", "deleted": true, "profile": {"display_name": "Inactive"}},
            {"id": "USLACKBOT", "profile": {"display_name": "Slackbot"}}
        ]
    }))]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    let people = transport.workspace_people().unwrap();
    let names: Vec<_> = people
        .iter()
        .map(|person| (person.id.as_str(), person.display_name.as_str()))
        .collect();
    assert_eq!(
        names,
        vec![
            ("U1", "Big Dog"),
            ("U2", "Picard"),
            ("U3", "Riker"),
            ("U4", "username"),
            ("U5", "U5"),
            ("W6", "Picard"),
        ]
    );
    assert_eq!(people[0].real_name.as_deref(), Some("Derek Blair"));
    assert_eq!(people[0].username.as_deref(), Some("derekjblair"));
    assert_eq!(people[1].username.as_deref(), Some("picard"));
    assert_eq!(people[2].real_name.as_deref(), Some("Riker"));
}

#[test]
fn missing_scope_and_later_page_errors_never_return_a_partial_roster() {
    for first_page in [false, true] {
        let mut responses = Vec::new();
        if first_page {
            responses.push(response(json!({
                "ok": true, "members": [{"id": "U1", "name": "Picard"}],
                "response_metadata": {"next_cursor": "next-page"}
            })));
        }
        responses.push(response(json!({"ok": false, "error": "missing_scope"})));
        let expected_requests = responses.len();
        let (base, captured) = http::fake_http::<4096>(responses);
        let transport = RealSlackTransport::with_base_url("secret-fake-token".into(), base);
        let error = transport.workspace_people().unwrap_err();
        assert_eq!(error, "users.list failed: missing_scope");
        assert!(!error.contains("secret-fake-token"));
        assert_eq!(captured.lock().unwrap().len(), expected_requests);
    }
}

#[test]
fn roster_rate_limit_retry_is_bounded_and_keeps_the_page_cursor() {
    for recovers in [false, true] {
        let ratelimited = (
            429,
            "retry-after: 0\r\n".into(),
            json!({"ok": false, "error": "ratelimited"}).to_string(),
        );
        let last_response = if recovers {
            response(json!({"ok": true, "members": [{"id": "U2"}]}))
        } else {
            ratelimited.clone()
        };
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({
                "ok": true, "members": [{"id": "U1"}],
                "response_metadata": {"next_cursor": "next-page"}
            })),
            ratelimited,
            last_response,
        ]);
        let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
        let result = transport.workspace_people();
        if recovers {
            assert_eq!(result.unwrap().len(), 2);
        } else {
            assert_eq!(result.unwrap_err(), "users.list failed: ratelimited");
        }
        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].request_line, requests[2].request_line);
        assert_eq!(
            requests[2].request_line,
            "GET /users.list?limit=200&cursor=next-page HTTP/1.1"
        );
    }
}

#[test]
fn malformed_roster_pages_fail_instead_of_becoming_an_empty_or_partial_roster() {
    for malformed in [
        json!({"ok": true}),
        json!({"ok": true, "members": "not an array"}),
        json!({"ok": true, "members": [null]}),
        json!({"ok": true, "members": [{"name": "missing id"}]}),
        json!({"ok": true, "members": [{"id": "C123"}]}),
        json!({"ok": true, "members": [{"id": "U1><!channel"}]}),
        json!({"ok": true, "members": [{"id": "U2"}], "response_metadata": {"next_cursor": 123}}),
    ] {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({
                "ok": true, "members": [{"id": "U1"}],
                "response_metadata": {"next_cursor": "next-page"}
            })),
            response(malformed.clone()),
        ]);
        let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
        let error = transport.workspace_people().unwrap_err();
        assert!(error.starts_with("users.list:"), "response: {malformed}");
        assert_eq!(captured.lock().unwrap().len(), 2);
    }
}

#[test]
fn repeated_pagination_cursors_fail_without_returning_a_partial_roster() {
    let page = response(json!({
        "ok": true, "members": [{"id": "U1"}],
        "response_metadata": {"next_cursor": "repeated"}
    }));
    let (base, captured) = http::fake_http::<4096>(vec![page.clone(), page]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport.workspace_people().unwrap_err(),
        "users.list: repeated pagination cursor"
    );
    assert_eq!(captured.lock().unwrap().len(), 2);
}

#[test]
fn unending_unique_pagination_cursors_stop_at_the_page_bound() {
    let pages = (0..100)
        .map(|page| {
            response(json!({
                "ok": true, "members": [],
                "response_metadata": {"next_cursor": format!("page-{page}")}
            }))
        })
        .collect();
    let (base, captured) = http::fake_http::<4096>(pages);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport.workspace_people().unwrap_err(),
        "users.list: pagination exceeded 100 pages"
    );
    assert_eq!(captured.lock().unwrap().len(), 100);
}

#[test]
fn model_mentions_and_plain_names_survive_render_body_builder_and_http_post() {
    let text = "<@U0CD9PCJ39V> <@W123> @Picard @channel @here @everyone";
    assert_eq!(to_slack_mrkdwn(text), text);
    let PostPlan::TextChunks(chunks) = plan_post(text) else {
        panic!("expected a plain text posting plan");
    };
    assert_eq!(chunks, [text]);
    let outgoing = Outgoing::Message {
        channel: "C123".into(),
        thread_ts: Some("1.2".into()),
        text: chunks.into_iter().next().unwrap(),
        markdown: None,
    };
    let expected = json!({"channel": "C123", "thread_ts": "1.2", "text": text});
    assert_eq!(post_message_body(&outgoing), expected);
    let (base, captured) =
        http::fake_http::<4096>(vec![response(json!({"ok": true, "ts": "1.3"}))]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    transport.post(outgoing).unwrap();
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].request_line, "POST /chat.postMessage HTTP/1.1");
    assert_eq!(
        serde_json::from_str::<Value>(&requests[0].body).unwrap(),
        expected
    );
}

#[test]
fn table_mentions_and_broadcast_literals_survive_both_posted_text_fields() {
    let text = "| Recipient | Text |\n| --- | --- |\n| <@U0CD9PCJ39V> | @Picard @channel @here @everyone |";
    let expected_fallback = "*Recipient — Text*\n<@U0CD9PCJ39V> — @Picard @channel @here @everyone";
    assert_eq!(to_slack_mrkdwn(text), expected_fallback);
    let PostPlan::MarkdownBlock { fallback, markdown } = plan_post(text) else {
        panic!("expected a markdown block posting plan");
    };
    assert_eq!(fallback, expected_fallback);
    assert_eq!(markdown, text);
    let outgoing = Outgoing::Message {
        channel: "C123".into(),
        thread_ts: None,
        text: fallback,
        markdown: Some(markdown),
    };
    let expected = json!({
        "channel": "C123", "text": expected_fallback,
        "blocks": [{"type": "markdown", "text": text}]
    });
    assert_eq!(post_message_body(&outgoing), expected);
    let (base, captured) =
        http::fake_http::<4096>(vec![response(json!({"ok": true, "ts": "2.0"}))]);
    let transport = RealSlackTransport::with_base_url("test-bot-token".into(), base);
    assert_eq!(
        transport.post_returning_ts(outgoing).unwrap().as_deref(),
        Some("2.0")
    );
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&requests[0].body).unwrap(),
        expected
    );
    assert!(!requests[0].body.contains("<!"));
    assert!(!requests[0].body.contains("link_names"));
}
