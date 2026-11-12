//! Cross-session tools through the daemon boundary, using local fakes only.

use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::engine::{Engine, MockEngine, Turn};
use rust_supervisor_prototype::heartbeat::{Decision, HEARTBEAT_MS};
use rust_supervisor_prototype::people::Person;
use rust_supervisor_prototype::state::{write_json_atomic, Config};
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::tools::{ToolCall, TOOL_RESULT_CAP};
use rust_supervisor_prototype::transport::{
    route_event, HistoryCall, InboundMessage, MockTransport, Outgoing, RealSlackTransport,
    Transport,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

#[path = "support/http.rs"]
mod http;

struct TestRoot(PathBuf);

impl TestRoot {
    fn new() -> Self {
        static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "agent-conversations-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        Self(path)
    }

    fn config(&self) -> Config {
        let mut config = Config::from_env(self.0.clone());
        config.front_engine = "mock".into();
        config.bridge_channel_id = Some("CBRIDGE".into());
        config.secondary_cron = None;
        config
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn call(tool: &str, args: Value) -> ToolCall {
    ToolCall {
        tool: tool.into(),
        args,
        prose: String::new(),
        trailing_prose: String::new(),
    }
}

fn mock_app(root: &TestRoot) -> App<MockEngine, MockTransport> {
    App::new(
        root.config(),
        MockEngine {
            reply: "Done.".into(),
        },
        MockTransport::default(),
    )
    .expect("construct app")
}

fn assert_success(result: &Value) {
    assert!(result.get("error").is_none(), "tool failed: {result}");
}

fn assert_message(message: &Outgoing, channel: &str, thread_ts: Option<&str>, text: &str) {
    match message {
        Outgoing::Message {
            channel: actual_channel,
            thread_ts: actual_thread,
            text: actual_text,
            ..
        } => {
            assert_eq!(actual_channel, channel);
            assert_eq!(actual_thread.as_deref(), thread_ts);
            assert_eq!(actual_text, text);
        }
        other => panic!("expected a chat.postMessage, got {other:?}"),
    }
}

#[test]
fn persisted_memberships_and_bridge_aliases_allow_reads_and_posts() {
    let root = TestRoot::new();
    let config = root.config();
    config.ensure_dirs().expect("state directories");
    write_json_atomic(
        &config.state_dir().join("conversations.json"),
        &json!({
            "dm:DOLD": "engine-dm",
            "CCHANNEL:123.456": "engine-channel-thread",
            "GPRIVATE:98.7": "engine-private-thread",
            "secondary-cron": "CENGINE"
        }),
    )
    .expect("persist conversation keys");
    let app = mock_app(&root);
    app.transport.set_history_response(Ok(json!({
        "ok": true,
        "messages": [{"text": "Existing history", "ts": "1.1"}],
        "has_more": false
    })));
    let cases = [
        ("DOLD", "DOLD", None),
        ("dm:DOLD", "DOLD", None),
        ("CCHANNEL", "CCHANNEL", None),
        ("CCHANNEL:123.456", "CCHANNEL", Some("123.456")),
        ("GPRIVATE", "GPRIVATE", None),
        ("GPRIVATE:98.7", "GPRIVATE", Some("98.7")),
        ("bridge", "CBRIDGE", None),
        ("#bridge", "CBRIDGE", None),
        ("CBRIDGE", "CBRIDGE", None),
    ];
    for (index, (identifier, channel, thread_ts)) in cases.into_iter().enumerate() {
        let read = app.execute_tool(
            &call(
                "conversation_read",
                json!({"conversation": identifier, "limit": 7}),
            ),
            None,
            None,
        );
        assert_success(&read);
        assert!(read.to_string().contains("Existing history"));
        assert_eq!(
            app.transport.history_calls()[index],
            HistoryCall {
                channel: channel.into(),
                thread_ts: thread_ts.map(str::to_string),
                limit: 7,
                cursor: None
            }
        );
        let post = app.execute_tool(
            &call(
                "conversation_post",
                json!({"conversation": identifier, "text": "Cross-session update."}),
            ),
            None,
            None,
        );
        assert_success(&post);
        assert_message(
            &app.transport.posted()[index],
            channel,
            thread_ts,
            "Cross-session update.",
        );
    }
    assert!(
        !app.conversations().contains_key("CBRIDGE"),
        "bridge needs no model turn first"
    );
}

#[test]
fn unknown_destinations_and_model_session_ids_never_reach_transport() {
    let root = TestRoot::new();
    let app = mock_app(&root);
    app.conversations()
        .insert("dm:DKNOWN".into(), "CENGINE".into());
    app.conversations()
        .insert("CCHANNEL:123.456".into(), "model-session".into());
    app.conversations()
        .insert("secondary-cron".into(), "GINTERNAL".into());
    for identifier in [
        "CMISSING",
        "DNEW",
        "CENGINE",
        "GINTERNAL",
        "model-session",
        "secondary-cron",
        "CCHANNEL:999.000",
        "bridge:123.456",
        "U123",
        "CCHANNEL?channel=CMISSING",
    ] {
        for (tool, args) in [
            ("conversation_read", json!({"conversation": identifier})),
            (
                "conversation_post",
                json!({"conversation": identifier, "text": "Should not send."}),
            ),
        ] {
            // A caller-supplied current-channel hint is not membership evidence.
            let result = app.execute_tool(&call(tool, args), Some("UOWNER"), Some(identifier));
            assert!(
                result["error"].is_string(),
                "{tool} unexpectedly allowed {identifier}: {result}"
            );
        }
    }
    assert!(app.transport.history_calls().is_empty());
    assert!(app.transport.posted().is_empty());
    let unknown = app.execute_tool(&call("conversation_teleport", json!({})), None, None);
    assert_eq!(unknown["error"], "unknown tool: conversation_teleport");
}

#[test]
fn invalid_tool_arguments_fail_before_transport() {
    let root = TestRoot::new();
    let app = mock_app(&root);
    for args in [
        json!({}),
        json!({"conversation": " "}),
        json!({"conversation": 1}),
        json!({"conversation": "bridge", "limit": 0}),
        json!({"conversation": "bridge", "limit": 101}),
        json!({"conversation": "bridge", "limit": -1}),
        json!({"conversation": "bridge", "limit": 1.5}),
        json!({"conversation": "bridge", "limit": "20"}),
        json!({"conversation": "bridge", "limit": null}),
        json!({"conversation": "bridge", "channel": "CMISSING"}),
    ] {
        let result = app.execute_tool(&call("conversation_read", args.clone()), None, None);
        assert!(
            result["error"].is_string(),
            "unexpected success for {args}: {result}"
        );
    }
    for args in [
        json!({"conversation": "bridge"}),
        json!({"conversation": "bridge", "text": ""}),
        json!({"conversation": "bridge", "text": " \n\t"}),
        json!({"conversation": "bridge", "text": 7}),
        json!({"conversation": "bridge", "text": "Hello", "channel": "CMISSING"}),
    ] {
        let result = app.execute_tool(&call("conversation_post", args.clone()), None, None);
        assert!(
            result["error"].is_string(),
            "unexpected success for {args}: {result}"
        );
    }
    assert!(app.transport.history_calls().is_empty());
    assert!(app.transport.posted().is_empty());
}

#[derive(Debug)]
struct RecordedTurn {
    prompt: String,
    conversation_id: Option<String>,
}

struct ScriptedEngine {
    turns: Mutex<Vec<RecordedTurn>>,
    replies: Mutex<VecDeque<String>>,
    omit_conversation_id: bool,
}

impl ScriptedEngine {
    fn new(replies: &[&str]) -> Self {
        Self {
            turns: Mutex::new(Vec::new()),
            replies: Mutex::new(replies.iter().map(|s| s.to_string()).collect()),
            omit_conversation_id: false,
        }
    }
}

impl Engine for ScriptedEngine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        self.turns
            .lock()
            .expect("recorded turns")
            .push(RecordedTurn {
                prompt: prompt.into(),
                conversation_id: conversation_id.map(str::to_string),
            });
        let response = self
            .replies
            .lock()
            .expect("script replies")
            .pop_front()
            .ok_or_else(|| "script exhausted".to_string())?;
        Ok(Turn {
            response,
            conversation_id: if self.omit_conversation_id {
                None
            } else {
                Some(conversation_id.unwrap_or("origin-session").into())
            },
            served_model: None,
        })
    }
}

fn inbound_dm() -> InboundMessage {
    let mut message = route_event(
        &json!({
            "type": "message", "channel_type": "im", "channel": "DORIGIN",
            "user": "UDEREK", "text": "Read the bridge and post an update there.", "ts": "100.200"
        }),
        "UBOT",
        Some("CBRIDGE"),
    )
    .expect("route DM");
    message.user_name = Some("Derek".into());
    message
}

const CREW_PEOPLE: [(&str, &str); 12] = [
    ("Picard", "U0CD9PCJ39V"),
    ("Riker", "U0CDAAANRFH"),
    ("Data", "U0CDURCK7A8"),
    ("Worf", "U0CDKJRRM51"),
    ("Geordi", "U0CDD7FRP7Z"),
    ("Seven", "U0CBR0D5CJE"),
    ("Kimi", "U0CBBRZC2CF"),
    ("Engineer", "U0CDR6D0VL2"),
    ("Q", "U0CGN6PELN4"),
    ("Troi", "U0CFRUFCJ30"),
    ("Hemingway", "U0CFQ7HBZFX"),
    ("Big Dog", "U0C8FCATYSU"),
];

fn crew_people() -> Vec<Person> {
    CREW_PEOPLE.into_iter().map(|(name, id)| Person {
        id: id.into(),
        display_name: name.into(),
        real_name: (name == "Big Dog").then(|| "Derek Blair".into()),
        username: (name == "Big Dog").then(|| "derekjblair".into()),
    }).collect()
}

fn assert_people_context(prompt: &str) {
    let (_, people) = prompt.split_once("[Slack people]\n").expect("people roster in turn");
    assert!(people.contains(
        "To mention a person, emit <@USERID> using a roster ID; @Name alone is plain text and notifies nobody."
    ));
    for (name, id) in CREW_PEOPLE {
        assert!(people.contains(&format!("- \"{name}\": {id}")), "missing {name}: {id}");
    }
    assert!(people.contains("real name \"Derek Blair\""));
    assert!(people.contains("username \"derekjblair\""));
    for broadcast in ["<!channel>", "<!here>", "<!everyone>"] {
        assert!(!people.contains(broadcast), "roster must not offer {broadcast}");
    }
}

#[test]
fn roster_and_mention_instruction_reach_first_resumed_and_tool_followup_turns() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"bridge"}}"#,
        "Read the bridge.",
        "Resumed our conversation.",
    ]);
    let mut app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.tmux = Tmux::with_bin("agent", "/usr/bin/false");
    app.transport.set_people_response(Ok(crew_people()));
    app.handle_inbound(&inbound_dm()).expect("first turn and follow-up");
    app.handle_inbound(&inbound_dm()).expect("resumed turn");
    let turns = app.engine.turns.lock().expect("recorded turns");
    assert_eq!(turns.len(), 3);
    assert!(turns[0].conversation_id.is_none());
    assert_eq!(turns[1].conversation_id.as_deref(), Some("origin-session"));
    assert_eq!(turns[2].conversation_id.as_deref(), Some("origin-session"));
    assert!(turns[1].prompt.contains("[Tool result: conversation_read]"));
    for turn in turns.iter() {
        assert_people_context(&turn.prompt);
        assert!(turn.prompt.contains("[Known Slack conversations]"));
    }
}

#[test]
fn scheduled_and_heartbeat_turns_receive_the_people_roster() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&["Scheduled report.", "NO_UPDATE"]);
    let mut app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.tmux = Tmux::with_bin("agent", "/usr/bin/false");
    app.transport.set_people_response(Ok(crew_people()));
    app.handle_secondary_cron("secondary-cron", "CBRIDGE", "Check in with the crew.")
        .expect("scheduled turn");
    app.supervise("dm:DORIGIN", "DORIGIN", vec!["agent-finished".into()], "Completed work");
    assert_eq!(app.heartbeat_for_key("dm:DORIGIN", HEARTBEAT_MS), Some(Decision::Turn));
    let turns = app.engine.turns.lock().expect("recorded turns");
    assert_eq!(turns.len(), 2);
    assert!(turns[0].prompt.contains("Check in with the crew."));
    assert!(turns[1].prompt.contains("[Heartbeat]"));
    for turn in turns.iter() {
        assert_people_context(&turn.prompt);
    }
}

#[test]
fn roster_fetch_failure_allows_the_turn_without_inventing_people() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&["Still able to respond."]);
    let mut app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.tmux = Tmux::with_bin("agent", "/usr/bin/false");
    app.transport.set_people_response(Err("users.list: temporary failure".into()));
    app.handle_inbound(&inbound_dm()).expect("roster outage does not block the turn");
    let turns = app.engine.turns.lock().expect("recorded turns");
    assert_eq!(turns.len(), 1);
    let (_, people) = turns[0].prompt.split_once("[Slack people]\n").expect("people context");
    assert!(people.contains("roster unavailable; do not guess user IDs"));
    assert!(!people.lines().any(|line| line.starts_with("- \"")));
    for (_, id) in CREW_PEOPLE {
        assert!(!people.contains(id), "outage invented roster ID {id}");
    }
    assert_message(&app.transport.posted()[0], "DORIGIN", None, "Still able to respond.");
}

#[test]
fn model_mentions_and_literal_names_survive_replies_and_conversation_posts() {
    let root = TestRoot::new();
    let reply = "<@U0CD9PCJ39V> @Picard @channel @here @everyone";
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_post","args":{"conversation":"bridge","text":"<@U0CD9PCJ39V> @Picard @channel @here @everyone"}}"#,
        reply,
    ]);
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.handle_inbound(&inbound_dm()).expect("mention turn");
    let posted = app.transport.posted();
    assert_eq!(posted.len(), 2);
    assert_message(&posted[0], "CBRIDGE", None, reply);
    assert_message(&posted[1], "DORIGIN", None, reply);
}

#[test]
fn conversation_post_preserves_mentions_in_the_slack_request_body() {
    let root = TestRoot::new();
    let (base, captured) = http::fake_http::<8192>(vec![(
        200,
        String::new(),
        json!({"ok":true,"ts":"1.2"}).to_string(),
    )]);
    let app = App::new(
        root.config(),
        MockEngine { reply: String::new() },
        RealSlackTransport::with_base_url("test-bot-token".into(), base),
    ).expect("app with local Slack API");
    let text = "<@U0CD9PCJ39V> @Picard @channel @here @everyone";
    let result = app.execute_tool(
        &call("conversation_post", json!({"conversation":"bridge","text":text})),
        None,
        None,
    );
    assert_success(&result);
    let requests = captured.lock().expect("captured HTTP");
    assert_eq!(requests.len(), 1);
    assert!(requests[0].request_line.starts_with("POST /chat.postMessage "));
    let body: Value = serde_json::from_str(&requests[0].body).expect("Slack post body");
    assert_eq!(body["text"], text);
    assert_eq!(body["channel"], "CBRIDGE");
    assert_ne!(body["link_names"], true);
    assert_ne!(body["link_names"], 1);
}

#[test]
fn dm_read_and_cross_post_leave_own_reply_and_engine_session_in_place() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"bridge"}}"#,
        r#"AGENT_TOOL_CALL {"tool":"conversation_post","args":{"conversation":"bridge","text":"Bridge update."}}"#,
        "Posted the update in the bridge.",
        "Still here in our DM.",
    ]);
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.conversations()
        .insert("dm:DORIGIN".into(), "origin-session".into());
    app.conversations()
        .insert("dm:DOTHER".into(), "other-session".into());
    app.transport.set_history_response(Ok(json!({
        "ok": true, "messages": [{"text": "Bridge context", "ts": "1.1"}], "has_more": false
    })));
    app.handle_inbound(&inbound_dm())
        .expect("DM reads and cross-posts");
    let posted = app.transport.posted();
    assert_eq!(posted.len(), 2);
    assert_message(&posted[0], "CBRIDGE", None, "Bridge update.");
    assert_message(
        &posted[1],
        "DORIGIN",
        None,
        "Posted the update in the bridge.",
    );
    assert_eq!(
        app.transport.history_calls(),
        vec![HistoryCall {
            channel: "CBRIDGE".into(),
            thread_ts: None,
            limit: 20,
            cursor: None
        }]
    );
    assert_eq!(
        app.conversations().get("dm:DORIGIN").map(String::as_str),
        Some("origin-session")
    );
    assert_eq!(
        app.conversations().get("dm:DOTHER").map(String::as_str),
        Some("other-session")
    );
    assert!(!app.conversations().contains_key("CBRIDGE"));

    // Membership is refreshed even for an already-resumed model session.
    app.conversations()
        .insert("CNEW:9.9".into(), "new-session".into());
    app.handle_inbound(&inbound_dm()).expect("resumed DM");
    assert_message(
        &app.transport.posted()[2],
        "DORIGIN",
        None,
        "Still here in our DM.",
    );
    let turns = app.engine.turns.lock().expect("turns");
    assert_eq!(turns.len(), 4);
    for turn in turns.iter() {
        assert_eq!(turn.conversation_id.as_deref(), Some("origin-session"));
        for context in [
            "conversation_read",
            "conversation_post",
            "CBRIDGE",
            "DOTHER",
            "Derek",
        ] {
            assert!(
                turn.prompt.contains(context),
                "missing {context} in prompt: {}",
                turn.prompt
            );
        }
    }
    assert!(turns[1].prompt.contains("Bridge context"));
    assert!(turns[3].prompt.contains("CNEW:9.9"));
}

#[test]
fn cross_post_to_known_thread_preserves_the_origin_thread() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_post","args":{"conversation":"CDEST:300.400","text":"Thread update."}}"#,
        "Done in the other thread.",
    ]);
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.conversations()
        .insert("CDEST:300.400".into(), "destination-session".into());
    let message = route_event(
        &json!({
            "type": "app_mention", "channel": "CORIGIN", "user": "UDEREK",
            "text": "<@UBOT> post in the other thread", "ts": "100.201", "thread_ts": "100.200"
        }),
        "UBOT",
        Some("CBRIDGE"),
    )
    .expect("route mention");
    app.handle_inbound(&message).expect("threaded cross-post");
    let posted = app.transport.posted();
    assert_eq!(posted.len(), 2);
    assert_message(&posted[0], "CDEST", Some("300.400"), "Thread update.");
    assert_message(
        &posted[1],
        "CORIGIN",
        Some("100.200"),
        "Done in the other thread.",
    );
    assert_eq!(
        app.conversations().get("CDEST:300.400").map(String::as_str),
        Some("destination-session")
    );
    assert!(app.conversations().contains_key("CORIGIN:100.200"));
}

#[test]
fn first_observed_dm_is_authorized_before_an_engine_returns_a_session_id() {
    let root = TestRoot::new();
    let mut engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"DORIGIN"}}"#,
        "I can read our DM.",
    ]);
    engine.omit_conversation_id = true;
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    assert!(app.conversations().is_empty());
    app.handle_inbound(&inbound_dm()).expect("first DM");
    assert_eq!(
        app.transport.history_calls(),
        vec![HistoryCall {
            channel: "DORIGIN".into(),
            thread_ts: None,
            limit: 20,
            cursor: None
        }]
    );
    let turns = app.engine.turns.lock().expect("turns");
    assert!(turns.iter().all(|turn| turn.conversation_id.is_none()));
    assert!(turns[0].prompt.contains("DORIGIN") && turns[0].prompt.contains("Derek"));
}

#[test]
fn top_level_dm_messages_do_not_invent_threads_but_real_threads_are_addressable() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&["First reply.", "Second reply.", "Thread reply."]);
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    let mut message = inbound_dm();
    app.handle_inbound(&message).expect("first top-level DM");
    message.message_ts = Some("100.300".into());
    message.thread_root = "100.300".into();
    app.handle_inbound(&message).expect("second top-level DM");
    message.message_ts = Some("100.301".into());
    message.thread_root = "100.200".into();
    message.reply_thread_ts = Some("100.200".into());
    app.handle_inbound(&message).expect("actual DM thread");
    let turns = app.engine.turns.lock().expect("turns");
    for turn in &turns[..2] {
        assert!(turn.prompt.contains("DORIGIN"));
        assert!(
            !turn.prompt.contains("DORIGIN:100.200"),
            "top-level timestamp is not a thread"
        );
        assert!(
            !turn.prompt.contains("DORIGIN:100.300"),
            "top-level timestamp is not a thread"
        );
    }
    assert!(
        turns[2].prompt.contains("DORIGIN:100.200"),
        "the observed thread is addressable"
    );
    assert!(!turns[2].prompt.contains("DORIGIN:100.300"));
    assert_message(
        &app.transport.posted()[2],
        "DORIGIN",
        Some("100.200"),
        "Thread reply.",
    );
}

#[test]
fn oversized_history_is_valid_bounded_json_in_tool_results_and_model_prompts() {
    let root = TestRoot::new();
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"CDEST:1.1"}}"#,
        "Read the available preview.",
    ]);
    let app = App::new(root.config(), engine, MockTransport::default()).expect("app");
    app.conversations()
        .insert("CDEST:1.1".into(), "destination-session".into());
    let huge_text = "雪🚀\"\\\n\t".repeat(TOOL_RESULT_CAP);
    app.transport.set_history_response(Ok(json!({
        "ok": true, "messages": [{"text": huge_text, "ts": "1.1"}], "has_more": true,
        "response_metadata": {"next_cursor": "next-after-huge-root"}
    })));
    let result = app.execute_tool(
        &call("conversation_read", json!({"conversation": "CDEST:1.1"})),
        None,
        None,
    );
    assert_success(&result);
    let encoded = result.to_string();
    assert!(
        encoded.chars().count() <= TOOL_RESULT_CAP,
        "{} characters",
        encoded.chars().count()
    );
    assert!(
        encoded.contains("truncated"),
        "explicit truncation marker: {encoded}"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&encoded).expect("valid result JSON"),
        result
    );
    assert_eq!(result["conversation"], "CDEST:1.1");
    assert_eq!(result["order"], "oldest_first");
    assert_eq!(result["history"]["has_more"], true);
    assert_eq!(
        result["history"]["response_metadata"]["next_cursor"],
        "next-after-huge-root"
    );

    app.handle_inbound(&inbound_dm())
        .expect("large history does not break the turn");
    let turns = app.engine.turns.lock().expect("turns");
    let result_line = turns[1]
        .prompt
        .split_once("[Tool result: conversation_read]\n")
        .expect("tool result follow-up")
        .1
        .lines()
        .next()
        .expect("result JSON");
    assert!(result_line.chars().count() <= TOOL_RESULT_CAP);
    assert!(result_line.contains("truncated"));
    let presented: Value =
        serde_json::from_str(result_line).expect("the model receives intact JSON");
    assert_eq!(presented["conversation"], "CDEST:1.1");
    assert_eq!(presented["order"], "oldest_first");
    assert_eq!(presented["history"]["has_more"], true);
    assert_eq!(
        presented["history"]["response_metadata"]["next_cursor"],
        "next-after-huge-root"
    );
    assert_message(
        &app.transport.posted()[0],
        "DORIGIN",
        None,
        "Read the available preview.",
    );
}

#[test]
fn tool_boundary_authorizes_before_real_transport_and_reuses_slack_routes() {
    let root = TestRoot::new();
    let (base, captured) = http::fake_http::<8192>(vec![
        (
            200,
            String::new(),
            json!({"ok":true,"messages":[{"text":"Wire history"}],"has_more":false}).to_string(),
        ),
        (
            200,
            String::new(),
            json!({"ok":true,"ts":"1.2"}).to_string(),
        ),
    ]);
    let app = App::new(
        root.config(),
        MockEngine {
            reply: String::new(),
        },
        RealSlackTransport::with_base_url("test-bot-token".into(), base),
    )
    .expect("app with local Slack API");
    for (tool, args) in [
        ("conversation_read", json!({"conversation":"CUNKNOWN"})),
        (
            "conversation_post",
            json!({"conversation":"CUNKNOWN","text":"Blocked."}),
        ),
    ] {
        let result = app.execute_tool(&call(tool, args), None, None);
        assert!(result["error"].is_string());
    }
    assert!(captured.lock().expect("captured HTTP").is_empty());
    let read = app.execute_tool(
        &call("conversation_read", json!({"conversation":"bridge"})),
        None,
        None,
    );
    assert_success(&read);
    assert!(read.to_string().contains("Wire history"));
    assert_eq!(read["order"], "newest_first");
    assert_success(&app.execute_tool(
        &call(
            "conversation_post",
            json!({"conversation":"bridge","text":"Wire update."}),
        ),
        None,
        None,
    ));
    let requests = captured.lock().expect("captured HTTP");
    assert_eq!(
        requests.len(),
        2,
        "rejected destinations must not call Slack"
    );
    assert!(requests[0]
        .request_line
        .starts_with("GET /conversations.history?"));
    assert!(requests[1]
        .request_line
        .starts_with("POST /chat.postMessage "));
    for request in requests.iter() {
        assert!(request
            .headers
            .to_lowercase()
            .contains("authorization: bearer test-bot-token"));
    }
    let post: Value = serde_json::from_str(&requests[1].body).expect("post body");
    assert_eq!(post["channel"], "CBRIDGE");
    assert_eq!(post["text"], "Wire update.");
}

#[test]
fn slack_read_and_post_errors_are_tool_errors() {
    let root = TestRoot::new();
    let (base, captured) = http::fake_http::<4096>(vec![
        (
            200,
            String::new(),
            json!({"ok":false,"error":"missing_scope"}).to_string(),
        ),
        (
            200,
            String::new(),
            json!({"ok":false,"error":"not_in_channel"}).to_string(),
        ),
    ]);
    let app = App::new(
        root.config(),
        MockEngine {
            reply: String::new(),
        },
        RealSlackTransport::with_base_url("test-bot-token".into(), base),
    )
    .expect("app with local Slack API");
    let read = app.execute_tool(
        &call("conversation_read", json!({"conversation":"bridge"})),
        None,
        None,
    );
    assert!(read["error"]
        .as_str()
        .expect("read error")
        .contains("missing_scope"));
    let post = app.execute_tool(
        &call(
            "conversation_post",
            json!({"conversation":"bridge","text":"Update."}),
        ),
        None,
        None,
    );
    assert!(post["error"]
        .as_str()
        .expect("post error")
        .contains("not_in_channel"));
    assert_eq!(captured.lock().expect("captured HTTP").len(), 2);
}

/// Exercise real reads and posts while keeping presentation-only status calls local.
struct NoStatusTransport(RealSlackTransport);

impl Transport for NoStatusTransport {
    fn post(&self, message: Outgoing) -> Result<(), String> {
        self.0.post(message)
    }

    fn conversation_history(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value, String> {
        self.0
            .conversation_history(channel, thread_ts, limit, cursor)
    }
}

#[test]
fn thread_history_cursor_reaches_later_replies_in_the_same_turn() {
    let root = TestRoot::new();
    let (base, captured) = http::fake_http::<8192>(vec![
        (
            200,
            String::new(),
            json!({
                "ok":true,"messages":[{"text":"Thread root","ts":"1.1"}],"has_more":true,
                "response_metadata":{"next_cursor":"next-page"}
            })
            .to_string(),
        ),
        (
            200,
            String::new(),
            json!({
                "ok":true,"messages":[{"text":"Latest reply","ts":"2.2"}],"has_more":false,
                "response_metadata":{"next_cursor":""}
            })
            .to_string(),
        ),
        (
            200,
            String::new(),
            json!({"ok":true,"ts":"3.3"}).to_string(),
        ),
    ]);
    let engine = ScriptedEngine::new(&[
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"CDEST:1.1","limit":1}}"#,
        r#"AGENT_TOOL_CALL {"tool":"conversation_read","args":{"conversation":"CDEST:1.1","limit":1,"cursor":"next-page"}}"#,
        "Read the latest reply.",
    ]);
    let app = App::new(
        root.config(),
        engine,
        NoStatusTransport(RealSlackTransport::with_base_url(
            "test-bot-token".into(),
            base,
        )),
    )
    .expect("app with paged history");
    app.conversations()
        .insert("CDEST:1.1".into(), "destination-session".into());
    app.handle_inbound(&inbound_dm())
        .expect("read later thread page");
    let turns = app.engine.turns.lock().expect("turns");
    assert!(
        turns[1].prompt.contains("next-page"),
        "cursor is visible to the model"
    );
    assert!(
        turns[2].prompt.contains("Latest reply"),
        "later page reaches the model"
    );
    let requests = captured.lock().expect("captured HTTP");
    assert_eq!(requests.len(), 3);
    assert!(requests[0]
        .request_line
        .starts_with("GET /conversations.replies?"));
    assert!(!requests[0].request_line.contains("cursor="));
    assert!(requests[1].request_line.contains("cursor=next-page"));
    let post: Value = serde_json::from_str(&requests[2].body).expect("final post");
    assert_eq!(post["channel"], "DORIGIN");
    assert_eq!(post["text"], "Read the latest reply.");
}
