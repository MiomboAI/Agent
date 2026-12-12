//! Offline integration tests for the native Rust OpenAI & Anthropic SSE direct-API engine
//! and in-process `krill ctl` fast-path.

use krill::api_engine::{ApiConfig, ApiEngine, ApiProtocol};
use krill::ctl::{dispatch_ctl, CtlDispatch};
use krill::engine::{
    Engine, InterruptCallback, InterruptMask, StreamCallback, TurnInterrupt, TurnRequest,
};
use krill::store::{create_private_dirs, now_ms, Address, Layout, ThreadRecord, ThreadStore};
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "agent-v3-api-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    create_private_dirs(&dir).expect("temp dir");
    dir
}

enum MockReply {
    Json(Value),
    Sse(Vec<String>),
    Status(u16, Value),
}

type Handler = Box<dyn Fn(&str, &[(String, String)], &Value) -> MockReply + Send + Sync>;

fn spawn_mock_http(
    expected_requests: usize,
    handler: Handler,
) -> (String, Arc<Mutex<Vec<Value>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let recorded_bg = Arc::clone(&recorded);

    let handle = thread::spawn(move || {
        let mut handled = 0;
        while handled < expected_requests {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            while handled < expected_requests {
                let mut req_line = String::new();
                match reader.read_line(&mut req_line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                let path = req_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_string();
                let mut headers = Vec::new();
                let mut content_len: usize = 0;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        }
                        headers.push((kl, vt));
                    }
                }
                let mut body_bytes = vec![0u8; content_len];
                if content_len > 0 && reader.read_exact(&mut body_bytes).is_err() {
                    break;
                }
                let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                recorded_bg.lock().expect("rec").push(body.clone());
                match handler(&path, &headers, &body) {
                    MockReply::Json(v) => {
                        let resp_bytes = serde_json::to_vec(&v).expect("json");
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            resp_bytes.len()
                        );
                        if writer.write_all(head.as_bytes()).is_err()
                            || writer.write_all(&resp_bytes).is_err()
                            || writer.flush().is_err()
                        {
                            break;
                        }
                    }
                    MockReply::Status(code, v) => {
                        let resp_bytes = serde_json::to_vec(&v).expect("json");
                        let head = format!(
                            "HTTP/1.1 {code} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            resp_bytes.len()
                        );
                        if writer.write_all(head.as_bytes()).is_err()
                            || writer.write_all(&resp_bytes).is_err()
                            || writer.flush().is_err()
                        {
                            break;
                        }
                    }
                    MockReply::Sse(frames) => {
                        let resp_bytes = frames.join("").into_bytes();
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            resp_bytes.len()
                        );
                        if writer.write_all(head.as_bytes()).is_err()
                            || writer.write_all(&resp_bytes).is_err()
                            || writer.flush().is_err()
                        {
                            break;
                        }
                    }
                }
                handled += 1;
            }
        }
    });

    (format!("http://{addr}/v1"), recorded, handle)
}

#[test]
fn openai_sse_runs_parallel_bash_and_in_process_ctl_fast_path_and_resumes() {
    let dir = temp_dir("openai-sse");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, recorded, server) = spawn_mock_http(
        3,
        Box::new(move |path, headers, body| {
            assert_eq!(path, "/v1/chat/completions");
            assert_eq!(body["stream"], json!(true));
            assert!(headers
                .iter()
                .any(|(k, v)| k == "authorization" && v == "Bearer test-openai-key"));
            let mut n = step_bg.lock().expect("step");
            *n += 1;
            match *n {
                1 => {
                    // Stream 2 tool calls via SSE chunks:
                    //   call_0 -> in-process `krill ctl status` fast-path (works even with empty PATH!)
                    //   call_1 -> parallel bash `sleep 0.2; echo PAR_TWO`
                    MockReply::Sse(vec![
                        format!(
                            "data: {}\n\n",
                            json!({
                                "model": "gpt-test-sse",
                                "choices": [{"delta": {"tool_calls": [
                                    {"index": 0, "id": "call_0", "function": {"name": "bash", "arguments": "{\"command\":\"krill ctl "}},
                                    {"index": 1, "id": "call_1", "function": {"name": "bash", "arguments": "{\"command\":\"sleep 0.2; echo "}}
                                ]}}]
                            })
                        ),
                        format!(
                            "data: {}\n\n",
                            json!({
                                "choices": [{"delta": {"tool_calls": [
                                    {"index": 0, "function": {"arguments": "status\"}"}},
                                    {"index": 1, "function": {"arguments": "PAR_TWO\"}"}}
                                ]}}]
                            })
                        ),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                2 => {
                    let msgs = body["messages"].as_array().expect("messages");
                    let tool_texts: Vec<&str> = msgs
                        .iter()
                        .filter(|m| m["role"] == "tool")
                        .filter_map(|m| m["content"].as_str())
                        .collect();
                    assert_eq!(tool_texts.len(), 2);
                    // In-process ctl status returned real JSON without spawning `agent`!
                    assert!(
                        tool_texts[0].contains("\"pending_inbox\""),
                        "got: {}",
                        tool_texts[0]
                    );
                    assert!(tool_texts[1].contains("PAR_TWO"), "got: {}", tool_texts[1]);
                    // Stream text tokens incrementally!
                    MockReply::Sse(vec![
                        format!(
                            "data: {}\n\n",
                            json!({"model": "gpt-test-sse", "choices": [{"delta": {"content": "BOTH_"}}]})
                        ),
                        format!(
                            "data: {}\n\n",
                            json!({"choices": [{"delta": {"content": "STREAMED"}}]})
                        ),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                _ => {
                    let msgs = body["messages"].as_array().expect("messages");
                    assert_eq!(msgs[0]["role"], "system");
                    assert!(msgs.iter().any(|m| m["content"] == "BOTH_STREAMED"));
                    MockReply::Json(json!({
                        "model": "gpt-test-sse",
                        "choices": [{ "message": { "role": "assistant", "content": "RESUMED_OK" } }]
                    }))
                }
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "test-openai-key",
        "gpt-test-sse",
        layout,
    );
    cfg.effort = Some("low".into());
    cfg.max_tokens = Some(1024);
    cfg.max_tool_steps = 10;
    cfg.http_timeout = Duration::from_secs(10);

    let deltas = Arc::new(Mutex::new(Vec::<String>::new()));
    let deltas_cb = Arc::clone(&deltas);
    let cb = move |s: &str| {
        deltas_cb.lock().expect("deltas").push(s.to_string());
    };

    let engine1 = ApiEngine::new(cfg.clone());
    let t0 = Instant::now();
    let r1 = engine1
        .run_turn(&TurnRequest {
            system: Some("You are fast."),
            prompt: "Run both jobs.",
            session_id: None,
            workdir: &dir,
            env: &[("KRILL_ADDR".into(), "sim:dm:D1".into())],
            on_delta: Some(&cb as StreamCallback<'_>),
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn 1");
    let dt = t0.elapsed();
    assert_eq!(r1.response, "BOTH_STREAMED");
    assert_eq!(r1.served_model.as_deref(), Some("gpt-test-sse"));
    assert_eq!(
        *deltas.lock().expect("deltas"),
        vec!["BOTH_".to_string(), "BOTH_STREAMED".to_string()]
    );
    assert!(dt < Duration::from_millis(600), "too slow: {dt:?}");
    let sid = r1.session_id.expect("session_id");
    // Drop engine1 -> flushes async SessionSaver before reload!
    drop(engine1);

    let engine2 = ApiEngine::new(cfg);
    let r2 = engine2
        .run_turn(&TurnRequest {
            system: None,
            prompt: "What happened?",
            session_id: Some(&sid),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn 2");
    assert_eq!(r2.response, "RESUMED_OK");
    assert_eq!(recorded.lock().expect("rec").len(), 3);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn anthropic_sse_sends_prompt_caching_streams_deltas_and_runs_bash_tool() {
    let dir = temp_dir("anthropic-sse");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, recorded, server) = spawn_mock_http(
        2,
        Box::new(move |path, headers, body| {
            assert_eq!(path, "/v1/messages");
            assert_eq!(body["stream"], json!(true));
            assert!(headers
                .iter()
                .any(|(k, v)| k == "x-api-key" && v == "test-ant-key"));
            assert!(headers
                .iter()
                .any(|(k, v)| k == "anthropic-version" && v == "2023-06-01"));
            assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
            assert_eq!(body["thinking"]["type"], "adaptive");
            assert_eq!(body["output_config"]["effort"], "high");
            assert_eq!(
                body["tools"]
                    .as_array()
                    .and_then(|arr| arr.last())
                    .and_then(|t| t["cache_control"]["type"].as_str()),
                Some("ephemeral")
            );

            let mut n = step_bg.lock().expect("step");
            *n += 1;
            if *n == 1 {
                MockReply::Sse(vec![
                    format!(
                        "event: message_start\ndata: {}\n\n",
                        json!({"type": "message_start", "message": {"model": "claude-sonnet-5-5"}})
                    ),
                    format!(
                        "event: content_block_start\ndata: {}\n\n",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "toolu_01", "name": "bash", "input": {}}})
                    ),
                    format!(
                        "event: content_block_delta\ndata: {}\n\n",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": "{\"command\":\"printf 'ANT_SSE_"}})
                    ),
                    format!(
                        "event: content_block_delta\ndata: {}\n\n",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": "OK'\"}"}})
                    ),
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                ])
            } else {
                let msgs = body["messages"].as_array().expect("messages");
                let last_user = msgs.last().expect("last");
                assert_eq!(last_user["role"], "user");
                assert_eq!(last_user["content"][0]["type"], "tool_result");
                assert_eq!(last_user["content"][0]["tool_use_id"], "toolu_01");
                assert!(last_user["content"][0]["content"]
                    .as_str()
                    .unwrap_or("")
                    .contains("ANT_SSE_OK"));
                MockReply::Sse(vec![
                    format!(
                        "event: message_start\ndata: {}\n\n",
                        json!({"type": "message_start", "message": {"model": "claude-sonnet-5-5"}})
                    ),
                    format!(
                        "event: content_block_start\ndata: {}\n\n",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}})
                    ),
                    format!(
                        "event: content_block_delta\ndata: {}\n\n",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ANTHROPIC_"}})
                    ),
                    format!(
                        "event: content_block_delta\ndata: {}\n\n",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "SSE_DONE"}})
                    ),
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                ])
            }
        }),
    );

    let deltas = Arc::new(Mutex::new(Vec::<String>::new()));
    let deltas_cb = Arc::clone(&deltas);
    let cb = move |s: &str| {
        deltas_cb.lock().expect("deltas").push(s.to_string());
    };

    let mut cfg = ApiConfig::new(
        ApiProtocol::Anthropic,
        base_url,
        "test-ant-key",
        "claude-sonnet-5-5",
        layout,
    );
    cfg.effort = Some("high".into());
    cfg.max_tokens = Some(1024);
    cfg.max_tool_steps = 10;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Anthropic system prompt."),
            prompt: "Run bash.",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: Some(&cb as StreamCallback<'_>),
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("anthropic turn");
    assert_eq!(res.response, "ANTHROPIC_SSE_DONE");
    assert_eq!(res.served_model.as_deref(), Some("claude-sonnet-5-5"));
    assert_eq!(
        *deltas.lock().expect("deltas"),
        vec!["ANTHROPIC_".to_string(), "ANTHROPIC_SSE_DONE".to_string()]
    );
    assert_eq!(recorded.lock().expect("rec").len(), 2);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sse_tools_malformed_json_retry_and_stream_error_handling() {
    let dir = temp_dir("sse-tools");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");
    let marker_path = dir.join("tool0_ran.txt");
    let marker_str = marker_path.display().to_string();

    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, _recorded, server) = spawn_mock_http(
        4,
        Box::new(move |_path, _headers, body| {
            let mut n = step_bg.lock().expect("step");
            *n += 1;
            match *n {
                1 => {
                    // Simulate transient 429 -> must transparently retry.
                    MockReply::Status(429, json!({"error": "rate_limited"}))
                }
                2 => {
                    // Stream valid tool 0 + malformed-JSON tool 1 in one Anthropic response.
                    let cmd0 = format!("touch '{marker_str}'; echo PIPE_ZERO");
                    let args0 = serde_json::to_string(&json!({"command": cmd0})).expect("json");
                    MockReply::Sse(vec![
                        format!(
                            "event: message_start\ndata: {}\n\n",
                            json!({"type": "message_start", "message": {"model": "claude-pipe"}})
                        ),
                        format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t0", "name": "bash", "input": {}}})
                        ),
                        format!(
                            "event: content_block_delta\ndata: {}\n\n",
                            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": args0}})
                        ),
                        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"
                            .into(),
                        format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "t1", "name": "bash", "input": {}}})
                        ),
                        format!(
                            "event: content_block_delta\ndata: {}\n\n",
                            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "{\"command\":\"unterminated"}})
                        ),
                        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n"
                            .into(),
                        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                    ])
                }
                3 => {
                    // Verify tool 0 succeeded AND tool 1 returned a safe malformed-JSON error!
                    let msgs = body["messages"].as_array().expect("messages");
                    let last = msgs.last().expect("last");
                    assert_eq!(last["content"][0]["tool_use_id"], "t0");
                    assert!(last["content"][0]["content"]
                        .as_str()
                        .unwrap_or("")
                        .contains("PIPE_ZERO"));
                    assert_eq!(last["content"][1]["tool_use_id"], "t1");
                    assert!(
                        last["content"][1]["content"]
                            .as_str()
                            .unwrap_or("")
                            .contains("malformed JSON arguments"),
                        "got: {}",
                        last["content"][1]["content"]
                    );
                    // Also check 3rd prompt-cache breakpoint landed on the last block of the last user message!
                    let last_block = last["content"]
                        .as_array()
                        .and_then(|a| a.last())
                        .expect("last user content block");
                    assert_eq!(last_block["cache_control"]["type"], "ephemeral");
                    MockReply::Sse(vec![
                        format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "RECOVERED_OK"}})
                        ),
                        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                    ])
                }
                _ => {
                    // Inline SSE error must propagate cleanly as Err!
                    MockReply::Sse(vec![format!(
                        "event: error\ndata: {}\n\n",
                        json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}})
                    )])
                }
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::Anthropic,
        base_url,
        "test-key",
        "claude-pipe",
        layout,
    );
    cfg.max_tokens = Some(1024);
    cfg.max_tool_steps = 10;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("sys"),
            prompt: "Run tools.",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn with 429 retry + malformed json recovery");
    assert_eq!(res.response, "RECOVERED_OK");
    assert!(marker_path.exists());

    let err = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "Trigger stream error.",
            session_id: res.session_id.as_deref(),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect_err("inline SSE error must return Err");
    assert!(
        err.to_string().contains("overloaded_error"),
        "unexpected error: {err}"
    );

    drop(engine);
    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sse_usage_telemetry_mid_turn_steer_cancel_and_session_surgery() {
    let dir = temp_dir("steer-usage");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let cancel_flag = dir.join("cancel_ready.flag");
    let cancel_flag_cmd = format!("touch '{}' && echo cancelling", cancel_flag.display());
    let cancel_flag_json =
        serde_json::to_string(&json!({"command": cancel_flag_cmd})).expect("json");
    let step_idx = Arc::new(AtomicUsize::new(0));
    let step_idx_bg = Arc::clone(&step_idx);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        3,
        Box::new(move |_path, _headers, _body| {
            match step_idx_bg.fetch_add(1, Ordering::SeqCst) {
                // Turn 1 Step 1 (Anthropic SSE with usage + 1 tool call)
                0 => MockReply::Sse(vec![
                    sse(json!({
                        "type": "message_start",
                        "message": {
                            "model": "claude-sonnet-5-5",
                            "usage": {
                                "input_tokens": 1200,
                                "cache_read_input_tokens": 900,
                                "cache_creation_input_tokens": 100
                            }
                        }
                    })),
                    sse(json!({
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": { "type": "tool_use", "id": "tu_steer_1", "name": "bash", "input": {} }
                    })),
                    sse(json!({
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": { "type": "input_json_delta", "partial_json": r#"{"command":"echo step1"}"# }
                    })),
                    sse(json!({ "type": "content_block_stop", "index": 0 })),
                    sse(json!({ "type": "message_delta", "usage": { "output_tokens": 45 } })),
                    sse(json!({ "type": "message_stop" })),
                ]),
                // Turn 1 Step 2 (after live Steer injection -> final reply with usage)
                1 => MockReply::Sse(vec![
                    sse(json!({
                        "type": "message_start",
                        "message": {
                            "model": "claude-sonnet-5-5",
                            "usage": { "input_tokens": 200, "cache_read_input_tokens": 1800 }
                        }
                    })),
                    sse(
                        json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
                    ),
                    sse(
                        json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "PIVOTED_TO_POSTGRES" } }),
                    ),
                    sse(json!({ "type": "message_delta", "usage": { "output_tokens": 35 } })),
                    sse(json!({ "type": "message_stop" })),
                ]),
                // Turn 2 Step 1 (tool call -> immediately cancelled mid-turn via TurnInterrupt::Cancel)
                _ => MockReply::Sse(vec![
                    sse(json!({
                        "type": "message_start",
                        "message": { "model": "claude-sonnet-5-5", "usage": { "input_tokens": 100 } }
                    })),
                    sse(json!({
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": { "type": "tool_use", "id": "tu_cancel_1", "name": "bash", "input": {} }
                    })),
                    sse(json!({
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": { "type": "input_json_delta", "partial_json": cancel_flag_json }
                    })),
                    sse(json!({ "type": "content_block_stop", "index": 0 })),
                    sse(json!({ "type": "message_delta", "usage": { "output_tokens": 20 } })),
                    sse(json!({ "type": "message_stop" })),
                ]),
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::Anthropic,
        base_url,
        "sk-ant-test",
        "claude-sonnet-5-5",
        layout.clone(),
    );
    cfg.max_tokens = Some(512);
    cfg.max_tool_steps = 5;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    // 1) Mid-turn steer: poll_interrupt returns None before step 1, then Steer after tool step 1!
    let steer_polls = AtomicUsize::new(0);
    let steer_cb = |mask: InterruptMask| {
        if mask == InterruptMask::CancelOrSteer && steer_polls.fetch_add(1, Ordering::SeqCst) == 1 {
            Some(TurnInterrupt::Steer("Use Postgres instead".into()))
        } else {
            None
        }
    };
    let r1 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Build DB layer",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&steer_cb as InterruptCallback<'_>),
        })
        .expect("steered turn");
    assert_eq!(r1.response, "PIVOTED_TO_POSTGRES");
    let sid = r1.session_id.clone().expect("session_id");

    // Verify step 2 request actually contained BOTH tool_result AND the injected steer text block!
    let reqs = recorded.lock().expect("reqs");
    assert_eq!(reqs.len(), 2);
    let last_user = reqs[1]["messages"]
        .as_array()
        .and_then(|a| a.last())
        .expect("step 2 last user msg");
    let blocks_str = last_user.to_string();
    assert!(
        blocks_str.contains("tool_result") && blocks_str.contains("Use Postgres instead"),
        "expected tool_result + live steer text block, got {blocks_str}"
    );
    drop(reqs);

    // 2) Mid-turn cancel: poll_interrupt cancels right after tool execution, preserving valid history!
    let cancel_cb = |_mask: InterruptMask| {
        if cancel_flag.exists() {
            Some(TurnInterrupt::Cancel)
        } else {
            None
        }
    };
    let r2 = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "Long job",
            session_id: Some(&sid),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&cancel_cb as InterruptCallback<'_>),
        })
        .expect("cancelled turn");
    assert_eq!(r2.response, "(turn cancelled)");

    // Drop engine so async SessionSaver flushes telemetry to disk.
    drop(engine);
    server.join().expect("server");

    // Bind thread record and inspect via `krill ctl session` -> verify SSE usage + cache_hit_pct!
    let addr = Address::try_new("cli:telemetry").expect("addr");
    ThreadStore::new(layout.threads_dir())
        .save(&ThreadRecord {
            addr: addr.clone(),
            session_id: Some(sid.clone()),
            last_model: Some("claude-sonnet-5-5".into()),
            updated_ms: now_ms(),
            usage: None,
            revision: 0,
            engine: Some("anthropic".into()),
            prompt_hash: None,
        })
        .expect("save thread");

    let CtlDispatch::InProcess(det_raw) =
        dispatch_ctl(&layout, &["session".into(), "cli:telemetry".into()], None).expect("detail")
    else {
        panic!("expected in-process session");
    };
    let det: Value = serde_json::from_str(&det_raw).expect("detail json");
    assert_eq!(det["usage"]["turns"], 2);
    assert_eq!(det["usage"]["api_calls"], 3);
    assert_eq!(det["usage"]["input_tokens"], 1500);
    assert_eq!(det["usage"]["cache_read_tokens"], 2700);
    assert_eq!(det["usage"]["output_tokens"], 100);
    // Anthropic exclusive total prompt = 1500 uncached + 2700 cache_read + 100 cache_write = 4300 -> 62.8%
    assert_eq!(det["usage"]["cache_hit_pct"], 62.8);

    // 3) Session surgery: fork -> compact -> reset!
    let CtlDispatch::InProcess(fork_raw) = dispatch_ctl(
        &layout,
        &[
            "session".into(),
            "fork".into(),
            "cli:telemetry".into(),
            "cli:forked".into(),
        ],
        None,
    )
    .expect("fork") else {
        panic!("expected in-process fork");
    };
    let fork_json: Value = serde_json::from_str(&fork_raw).expect("fork json");
    assert_eq!(fork_json["forked"], true);
    assert_ne!(fork_json["session_id"], sid);

    let CtlDispatch::InProcess(cmp_raw) = dispatch_ctl(
        &layout,
        &[
            "session".into(),
            "compact".into(),
            "cli:telemetry".into(),
            "Distilled summary [seq 1]".into(),
        ],
        None,
    )
    .expect("compact") else {
        panic!("expected in-process compact");
    };
    let cmp_json: Value = serde_json::from_str(&cmp_raw).expect("compact json");
    assert_eq!(cmp_json["compacted"], true);
    let new_sid = cmp_json["session_id"].as_str().expect("new sid");
    assert_ne!(new_sid, sid);
    let CtlDispatch::InProcess(after_cmp) =
        dispatch_ctl(&layout, &["session".into(), "cli:telemetry".into()], None)
            .expect("after cmp")
    else {
        panic!("expected detail");
    };
    let after_cmp_json: Value = serde_json::from_str(&after_cmp).expect("json");
    assert_eq!(after_cmp_json["transcript_total"], 2);
    assert!(after_cmp.contains("Distilled summary [seq 1]"));

    let CtlDispatch::InProcess(rst_raw) = dispatch_ctl(
        &layout,
        &["session".into(), "reset".into(), "cli:telemetry".into()],
        None,
    )
    .expect("reset") else {
        panic!("expected reset");
    };
    let rst_json: Value = serde_json::from_str(&rst_raw).expect("rst json");
    assert_eq!(rst_json["reset"], true);
    assert_eq!(
        ThreadStore::new(layout.threads_dir())
            .load(&addr)
            .expect("load")
            .and_then(|r| r.session_id),
        None
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn step_entry_steer_graceful_budget_wrapup_reasoning_scoping_and_stream_options_fallback() {
    let dir = temp_dir("durability-rc");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let call_n = Arc::new(AtomicUsize::new(0));
    let call_n_bg = Arc::clone(&call_n);
    let sse = |v: Value| format!("data: {v}\n\n");

    let (base_url, recorded, server) = spawn_mock_http(
        6,
        Box::new(
            move |_path, headers, body| match call_n_bg.fetch_add(1, Ordering::SeqCst) {
                // Call 0: reject stream_options with 400 -> engine must disable stream_options and retry!
                0 => {
                    assert_eq!(body["stream_options"]["include_usage"], true);
                    let affinity = headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("x-session-affinity"))
                        .map(|(_, v)| v.as_str())
                        .expect("x-session-affinity header");
                    assert!(affinity.starts_with("api-"), "got {affinity}");
                    assert!(body.get("user").is_none());
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "unsupported field: stream_options"}}),
                    )
                }
                // Call 1: retried without stream_options; must include step-entry steer! Emits reasoning_content + tool call.
                1 => {
                    assert!(body.get("stream_options").is_none());
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains("URGENT_ENTRY_STEER"),
                        "step-entry steer was dropped! got {joined}"
                    );
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "kimi-k3-test",
                            "choices": [{"delta": {
                                "role": "assistant",
                                "reasoning_content": "step1-private-thought",
                                "tool_calls": [{"index": 0, "id": "call_b1", "type": "function",
                                                "function": {"name": "bash", "arguments": r#"{"command":"echo BUDGET_WORK"}"#}}]
                            }}]
                        })),
                        sse(json!({
                            "choices": [{"delta": {}, "finish_reason": "tool_calls"}],
                            "usage": {"prompt_tokens": 100, "completion_tokens": 20,
                                      "prompt_tokens_details": {"cached_tokens": 80}}
                        })),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 2: max_tool_steps=1 hit -> graceful wrap-up call (keeps tools schema for KV
                // cache with `tool_choice: "none"`). Default active-turn interleaved thinking
                // preserves `reasoning_content` within the active turn; simulate a strict endpoint
                // rejecting `reasoning_content` with HTTP 400 so we verify auto-downgrade + retry!
                2 => {
                    assert_eq!(
                        body["tool_choice"], "none",
                        "wrap-up call must disable tools via tool_choice=none while preserving schema"
                    );
                    let msgs = body["messages"].as_array().expect("messages");
                    let asst = msgs
                        .iter()
                        .find(|m| m["role"] == "assistant")
                        .expect("assistant msg");
                    assert_eq!(
                        asst["reasoning_content"], "step1-private-thought",
                        "active turn reasoning_content must be preserved by default"
                    );
                    assert_eq!(asst["content"], "");
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "unknown field: reasoning_content"}}),
                    )
                }
                // Call 3: retried after auto-downgrade -> `reasoning_content` stripped cleanly!
                3 => {
                    assert_eq!(
                        body["tool_choice"], "none",
                        "wrap-up call must disable tools via tool_choice=none"
                    );
                    let msgs = body["messages"].as_array().expect("messages");
                    let asst = msgs
                        .iter()
                        .find(|m| m["role"] == "assistant")
                        .expect("assistant msg");
                    assert!(
                        asst.get("reasoning_content").is_none(),
                        "downgraded call must omit reasoning_content"
                    );
                    assert_eq!(asst["content"], "");
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "kimi-k3-test",
                            "choices": [{"delta": {"content": "WRAPPED_UP_PROGRESS"}}]
                        })),
                        sse(json!({
                            "choices": [{"delta": {}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 150, "completion_tokens": 15,
                                      "prompt_tokens_details": {"cached_tokens": 120}}
                        })),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 4 (Turn 2, attempt 1): premature SSE EOF without [DONE] -> engine must retry!
                4 => MockReply::Sse(vec![sse(json!({
                    "model": "kimi-k3-test",
                    "choices": [{"delta": {"content": "HALF_CUT_"}}]
                }))]),
                // Call 5 (Turn 2, retry): must STRIP Turn 1's prior `reasoning_content`!
                _ => {
                    let msgs = body["messages"].as_array().expect("messages");
                    assert!(
                        msgs.iter().all(|m| m.get("reasoning_content").is_none()),
                        "prior turn reasoning_content must be stripped on Turn 2: {msgs:?}"
                    );
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "kimi-k3-test",
                            "choices": [{"delta": {"content": "TURN2_RECOVERED"}}]
                        })),
                        sse(json!({
                            "choices": [{"delta": {}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 200, "completion_tokens": 10,
                                      "prompt_tokens_details": {"cached_tokens": 160}}
                        })),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "test-fw-key",
        "kimi-k3-test",
        layout.clone(),
    );
    cfg.max_tool_steps = 1;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    // Emit a Steer on the VERY FIRST poll (poll 0, step entry) — previously dropped!
    let polls = AtomicUsize::new(0);
    let entry_steer = |mask: InterruptMask| {
        if mask == InterruptMask::CancelOrSteer && polls.fetch_add(1, Ordering::SeqCst) == 0 {
            Some(TurnInterrupt::Steer("URGENT_ENTRY_STEER".into()))
        } else {
            None
        }
    };
    let t1 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Do work",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&entry_steer as InterruptCallback<'_>),
        })
        .expect("graceful budget stop must succeed");
    assert_eq!(t1.response, "WRAPPED_UP_PROGRESS");
    // Native engine must now report real TurnResult.usage to the kernel!
    let u1 = t1.usage.expect("native TurnResult.usage must be Some");
    assert_eq!(u1["accounting"], "inclusive");
    assert_eq!(u1["input_tokens"], 250);
    assert_eq!(u1["cache_read_tokens"], 200);
    let sid = t1.session_id.expect("sid");

    // Verify per-step checkpoint persisted on disk immediately (without dropping engine!)
    let saved_raw = fs::read_to_string(layout.sessions_dir().join(format!("{sid}.json")))
        .expect("checkpointed session on disk");
    let saved: Value = serde_json::from_str(&saved_raw).expect("parse saved");
    assert!(saved_raw.contains("BUDGET_WORK"), "tool work must be saved");
    assert_eq!(saved["usage"]["cache_hit_pct"], 80.0);

    // Turn 2: verifies premature EOF retry + stripping prior-turn reasoning_content.
    let t2 = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "Next turn",
            session_id: Some(&sid),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn 2 recovers from premature EOF");
    assert_eq!(t2.response, "TURN2_RECOVERED");

    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 6);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cancel_interrupts_running_bash_promptly_and_low_water_trim_archives_old_turns() {
    let dir = temp_dir("cancel-trim");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        2,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                // Call 0: request a 20s sleep that cancel will abort immediately.
                0 => MockReply::Sse(vec![
                    sse(json!({
                        "model": "m",
                        "choices": [{"delta": {"role": "assistant", "tool_calls": [
                            {"index": 0, "id": "c_sleep", "type": "function",
                             "function": {"name": "bash", "arguments": r#"{"command":"sleep 20"}"#}}
                        ]}}]
                    })),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                    "data: [DONE]\n\n".into(),
                ]),
                // Call 1: oversized session trimmed to 70% low-water mark with archive notice!
                _ => {
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains(".archive.jsonl"),
                        "low-water trim archive note missing: {joined}"
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "m", "choices": [{"delta": {"content": "TRIMMED_OK"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let mut cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "m", layout.clone());
    cfg.max_history_chars = 4_000;
    let engine = ApiEngine::new(cfg);

    // 1) Cancel fires 120ms into the turn -> must abort `sleep 20` in < 1.8s!
    let t0 = Instant::now();
    let cancel_after = |_mask: InterruptMask| {
        if t0.elapsed() >= Duration::from_millis(120) {
            Some(TurnInterrupt::Cancel)
        } else {
            None
        }
    };
    let r1 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Sleep now",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&cancel_after as InterruptCallback<'_>),
        })
        .expect("cancelled turn");
    assert_eq!(r1.response, "(turn cancelled)");
    assert!(
        t0.elapsed() < Duration::from_millis(1800),
        "cancel took too long to kill running bash: {:?}",
        t0.elapsed()
    );

    // 2) Seed an oversized session (>4000 chars) and verify deterministic 70% low-water trim + archive.
    let big_sid = "api-trim-1";
    let mut big_msgs = Vec::new();
    for i in 0..8 {
        big_msgs.push(json!({"role": "user", "content": format!("Turn {i}: {}", "A".repeat(400))}));
        big_msgs
            .push(json!({"role": "assistant", "content": format!("Ack {i}: {}", "B".repeat(400))}));
    }
    fs::write(
        layout.sessions_dir().join(format!("{big_sid}.json")),
        serde_json::to_string(&json!({"system": "Sys", "messages": big_msgs})).expect("json"),
    )
    .expect("seed big session");

    let r2 = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "Continue",
            session_id: Some(big_sid),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("trimmed turn");
    assert_eq!(r2.response, "TRIMMED_OK");
    assert!(
        layout
            .sessions_dir()
            .join(format!("{big_sid}.archive.jsonl"))
            .is_file(),
        "archived older messages file must exist"
    );

    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn max_tokens_reasoning_recovery_and_reactive_context_overflow_trim() {
    let dir = temp_dir("maxtok-overflow");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        5,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                // Call 0: model exhausts max_tokens during pure reasoning (empty content, no tool calls)
                0 => {
                    let long_rc =
                        format!("EARLY_PREFIX_{}FINAL_CONCLUSION_TAIL", "x".repeat(1_500));
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "ds-test",
                            "choices": [{"delta": {"role": "assistant", "reasoning_content": long_rc}}]
                        })),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "length"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 1: engine MUST recover with concise tail-handoff nudge and NOT dump full CoT!
                1 => {
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains("hit max_tokens"),
                        "missing max_tokens recovery nudge: {joined}"
                    );
                    assert!(
                        !joined.contains("EARLY_PREFIX_"),
                        "giant truncated reasoning prefix should not bloat history"
                    );
                    assert!(
                        joined.contains("FINAL_CONCLUSION_TAIL"),
                        "missing thought tail handoff: {joined}"
                    );
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "ds-test",
                            "choices": [{"delta": {
                                "role": "assistant",
                                "reasoning_content": "concise thought",
                                "tool_calls": [{"index": 0, "id": "c_rec", "type": "function",
                                                "function": {"name": "bash", "arguments": r#"{"command":"echo RECOVERED_STEP"}"#}}]
                            }}]
                        })),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 2: verify active-turn reasoning_content IS echoed back on step 2!
                2 => {
                    let msgs = body["messages"].as_array().expect("messages");
                    let has_active_cot = msgs.iter().any(|m| {
                        m.get("reasoning_content").and_then(Value::as_str)
                            == Some("concise thought")
                    });
                    assert!(
                        has_active_cot,
                        "active-turn reasoning_content must be echoed: {msgs:?}"
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "ds-test", "choices": [{"delta": {"content": "DONE_AFTER_RECOVERY"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 3 (Turn 2): simulate HTTP 400 context_length_exceeded -> reactive trim!
                3 => MockReply::Status(
                    400,
                    json!({"error": {"message": "context_length_exceeded: prompt too long"}}),
                ),
                // Call 4 (Turn 2 retry): verify trimmed + pinned root user prompt preserved!
                _ => {
                    let msgs = body["messages"].as_array().expect("messages");
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains("ROOT_TASK_INVARIANTS"),
                        "root prompt must stay pinned after single-turn reactive trim: {joined}"
                    );
                    assert!(
                        joined.contains(".archive.jsonl"),
                        "reactive trim archive note missing: {joined}"
                    );
                    assert!(
                        msgs.len() < 12,
                        "reactive trim must shrink history, got {}",
                        msgs.len()
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "ds-test", "choices": [{"delta": {"content": "OVERFLOW_RECOVERED"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "ds-test",
        layout.clone(),
    );
    cfg.max_tool_steps = 10;
    let engine = ApiEngine::new(cfg);

    let r1 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Solve hard task",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("max_tokens recovery must succeed");
    assert_eq!(r1.response, "DONE_AFTER_RECOVERY");

    // Seed a single-turn 6-step session and verify reactive 400 context_length trim keeps root prompt pinned!
    let big_sid = "api-single-overflow";
    let mut single_msgs = vec![json!({"role": "user", "content": "ROOT_TASK_INVARIANTS"})];
    for i in 0..6 {
        single_msgs.push(json!({
            "role": "assistant",
            "content": "",
            "tool_calls": [{"id": format!("co{i}"), "type": "function", "function": {"name": "bash", "arguments": "{}"}}]
        }));
        single_msgs.push(json!({
            "role": "tool",
            "tool_call_id": format!("co{i}"),
            "content": "X".repeat(1_200),
        }));
    }
    fs::write(
        layout.sessions_dir().join(format!("{big_sid}.json")),
        serde_json::to_string(&json!({"system": "Sys", "messages": single_msgs})).expect("json"),
    )
    .expect("seed single turn");

    let r2 = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "[harness] continue verification",
            session_id: Some(big_sid),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("reactive overflow trim must succeed");
    assert_eq!(r2.response, "OVERFLOW_RECOVERED");

    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 5);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn view_image_multimodal_openai_anthropic_and_vision_fallback() {
    // 1x1 red PNG
    let png_bytes: &[u8] = &[
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8,
        0xcf, 0xc0, 0x00, 0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00,
        0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ];

    // 1) OpenAI: call view_image on valid PNG + non-image, verify image_url payload, then
    //    verify HTTP 400 "image_url not supported" automatically strips images and retries cleanly.
    let dir = temp_dir("view-image-openai");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");
    fs::write(dir.join("red.png"), png_bytes).expect("write png");
    fs::write(dir.join("notes.txt"), b"not an image").expect("write txt");

    let call_n = Arc::new(AtomicUsize::new(0));
    let call_n_bg = Arc::clone(&call_n);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        3,
        Box::new(
            move |_path, _headers, body| match call_n_bg.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    // Verify both bash and view_image tools are advertised.
                    let tool_names: Vec<&str> = body["tools"]
                        .as_array()
                        .expect("tools")
                        .iter()
                        .filter_map(|t| t["function"]["name"].as_str())
                        .collect();
                    assert!(tool_names.contains(&"bash"));
                    assert!(tool_names.contains(&"view_image"));
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "vision-test",
                            "choices": [{"delta": {
                                "role": "assistant",
                                "tool_calls": [
                                    {"index": 0, "id": "call_img_ok", "type": "function",
                                     "function": {"name": "view_image", "arguments": r#"{"path":"red.png"}"#}},
                                    {"index": 1, "id": "call_img_bad", "type": "function",
                                     "function": {"name": "view_image", "arguments": r#"{"path":"notes.txt"}"#}}
                                ]
                            }}]
                        })),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 1: verify multimodal image_url user message attached, and simulate text-only 400 fallback!
                1 => {
                    let msgs = body["messages"].as_array().expect("messages");
                    let bad_tool = msgs
                        .iter()
                        .find(|m| m["tool_call_id"] == "call_img_bad")
                        .expect("bad tool msg");
                    assert!(
                        bad_tool["content"]
                            .as_str()
                            .unwrap_or("")
                            .contains("unsupported image format"),
                        "expected format error, got: {bad_tool}"
                    );
                    let img_msg = msgs.last().expect("image user msg");
                    assert_eq!(img_msg["role"], "user");
                    let parts = img_msg["content"].as_array().expect("multipart content");
                    assert!(parts[0]["text"]
                        .as_str()
                        .unwrap_or("")
                        .starts_with("[harness] attached image(s): red.png"));
                    assert_eq!(parts[1]["type"], "image_url");
                    assert!(parts[1]["image_url"]["url"]
                        .as_str()
                        .unwrap_or("")
                        .starts_with("data:image/png;base64,iVBORw0KGgo"));
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "This model does not support image_url inputs"}}),
                    )
                }
                // Call 2: after vision fallback, image_url must be replaced with text stub!
                _ => {
                    let wire = body["messages"].to_string();
                    assert!(
                        !wire.contains("image_url"),
                        "image_url should be stripped on vision fallback: {wire}"
                    );
                    assert!(wire.contains("does not support vision"));
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "vision-test",
                            "choices": [{"delta": {"role": "assistant", "content": "FALLBACK_OK"}}]
                        })),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "vision-test", layout);
    let engine = ApiEngine::new(cfg);
    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Inspect red.png",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("openai view_image + fallback");
    assert_eq!(r.response, "FALLBACK_OK");
    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 3);
    let _ = fs::remove_dir_all(&dir);

    // 2) Anthropic: verify native `image` block embedded inside `tool_result.content`.
    let adir = temp_dir("view-image-anthropic");
    let alayout = Layout::new(adir.clone());
    alayout.ensure_dirs().expect("dirs");
    fs::write(adir.join("red.png"), png_bytes).expect("write png");

    let acall_n = Arc::new(AtomicUsize::new(0));
    let acall_n_bg = Arc::clone(&acall_n);
    let (abase, arecorded, aserver) = spawn_mock_http(
        2,
        Box::new(
            move |_path, _headers, body| match acall_n_bg.fetch_add(1, Ordering::SeqCst) {
                0 => MockReply::Sse(vec![
                    format!(
                        "event: message_start\ndata: {}\n\n",
                        json!({"type": "message_start", "message": {"model": "claude-vision", "usage": {"input_tokens": 50}}})
                    ),
                    format!(
                        "event: content_block_start\ndata: {}\n\n",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "tu_img1", "name": "view_image", "input": {}}})
                    ),
                    format!(
                        "event: content_block_delta\ndata: {}\n\n",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": r#"{"path":"red.png"}"#}})
                    ),
                    format!(
                        "event: message_delta\ndata: {}\n\n",
                        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 12}})
                    ),
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                ]),
                _ => {
                    let last_user = body["messages"]
                        .as_array()
                        .expect("msgs")
                        .last()
                        .expect("last user");
                    let tr = &last_user["content"][0];
                    assert_eq!(tr["type"], "tool_result");
                    assert_eq!(tr["tool_use_id"], "tu_img1");
                    let blocks = tr["content"].as_array().expect("tool_result content array");
                    assert_eq!(blocks[1]["type"], "image");
                    assert_eq!(blocks[1]["source"]["type"], "base64");
                    assert_eq!(blocks[1]["source"]["media_type"], "image/png");
                    assert!(blocks[1]["source"]["data"]
                        .as_str()
                        .unwrap_or("")
                        .starts_with("iVBORw0KGgo"));
                    MockReply::Sse(vec![
                        format!(
                            "event: message_start\ndata: {}\n\n",
                            json!({"type": "message_start", "message": {"model": "claude-vision", "usage": {"input_tokens": 120}}})
                        ),
                        format!(
                            "event: content_block_start\ndata: {}\n\n",
                            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}})
                        ),
                        format!(
                            "event: content_block_delta\ndata: {}\n\n",
                            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "RED_PIXEL"}})
                        ),
                        format!(
                            "event: message_delta\ndata: {}\n\n",
                            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 8}})
                        ),
                        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                    ])
                }
            },
        ),
    );

    let acfg = ApiConfig::new(ApiProtocol::Anthropic, abase, "k", "claude-vision", alayout);
    let aengine = ApiEngine::new(acfg);
    let ar = aengine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Inspect red.png",
            session_id: None,
            workdir: &adir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("anthropic view_image");
    assert_eq!(ar.response, "RED_PIXEL");
    aserver.join().expect("aserver");
    assert_eq!(arecorded.lock().expect("arec").len(), 2);
    let _ = fs::remove_dir_all(&adir);
}

#[test]
fn resource_budget_clock_appended_only_on_longer_turns() {
    let dir = temp_dir("budget-clock");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        5,
        Box::new(move |_path, _headers, body| {
            let n = step_bg.fetch_add(1, Ordering::SeqCst);
            let msgs = body["messages"].as_array().expect("messages");
            if n == 0 {
                assert!(
                    body.get("max_tokens").is_none(),
                    "OpenAI default should omit max_tokens so provider uses native limit: {body}"
                );
            } else if n < 4 {
                // Steps 1-3: quick turns stay zero-overhead (no [budget: ...] suffix).
                let last_tool = msgs.last().expect("last msg");
                assert_eq!(last_tool["role"], "tool");
                let txt = last_tool["content"].as_str().unwrap_or("");
                assert!(
                    !txt.contains("[budget:"),
                    "unexpected budget clock on step {n}: {txt}"
                );
            } else {
                // Step 4: compact budget/clock appended directly to tool output, no extra user msg.
                let last_tool = msgs.last().expect("last msg");
                assert_eq!(last_tool["role"], "tool");
                let txt = last_tool["content"].as_str().unwrap_or("");
                assert!(
                    txt.contains("[budget: step 4/10 | elapsed ") && txt.contains("/900s]"),
                    "missing budget clock on step 4: {txt}"
                );
            }
            if n < 4 {
                MockReply::Sse(vec![
                    sse(json!({
                        "model": "ds-test",
                        "choices": [{"delta": {
                            "role": "assistant",
                            "tool_calls": [{"index": 0, "id": format!("cb_{n}"), "type": "function",
                                            "function": {"name": "bash", "arguments": format!(r#"{{"command":"echo step_{n}"}}"#)}}]
                        }}]
                    })),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                    "data: [DONE]\n\n".into(),
                ])
            } else {
                MockReply::Sse(vec![
                    sse(
                        json!({"model": "ds-test", "choices": [{"delta": {"content": "BUDGET_OK"}}]}),
                    ),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                    "data: [DONE]\n\n".into(),
                ])
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "ds-test",
        layout.clone(),
    );
    assert_eq!(cfg.max_tokens, None);
    cfg.max_tool_steps = 10;
    let engine = ApiEngine::new(cfg);

    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Run four quick commands",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("budget clock turn");
    assert_eq!(r.response, "BUDGET_OK");
    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 5);
    let _ = fs::remove_dir_all(&dir);
}

/// Build a minimal valid uncompressed RGB PNG (zlib stored blocks, zero external crates).
fn encode_uncompressed_rgb_png(width: u32, height: u32) -> Vec<u8> {
    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &b in bytes {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = if (crc & 1) != 0 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }
    fn push_chunk(out: &mut Vec<u8>, tag: &[u8; 4], data: &[u8]) {
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(tag);
        out.extend_from_slice(data);
        let mut crc_buf = Vec::with_capacity(4 + data.len());
        crc_buf.extend_from_slice(tag);
        crc_buf.extend_from_slice(data);
        out.extend_from_slice(&crc32(&crc_buf).to_be_bytes());
    }
    fn adler32(data: &[u8]) -> u32 {
        let (mut s1, mut s2) = (1u32, 0u32);
        for &b in data {
            s1 = (s1 + u32::from(b)) % 65521;
            s2 = (s2 + s1) % 65521;
        }
        (s2 << 16) | s1
    }

    let stride = (width as usize) * 3;
    let mut raw = Vec::with_capacity((height as usize) * (1 + stride));
    for y in 0..height {
        raw.push(0); // filter type None
        let r = ((y * 255) / height.max(1)) as u8;
        for x in 0..width {
            let g = ((x * 255) / width.max(1)) as u8;
            raw.push(r);
            raw.push(g);
            raw.push(180);
        }
    }

    // Wrap raw scanlines in valid zlib stored (uncompressed) DEFLATE stream.
    let mut zdata = Vec::with_capacity(raw.len() + (raw.len() / 65535 + 1) * 5 + 6);
    zdata.extend_from_slice(&[0x78, 0x01]);
    let mut offset = 0usize;
    while offset < raw.len() {
        let take = (raw.len() - offset).min(65535);
        let is_final = u8::from(offset + take == raw.len());
        zdata.push(is_final);
        let len_u16 = take as u16;
        zdata.extend_from_slice(&len_u16.to_le_bytes());
        zdata.extend_from_slice(&(!len_u16).to_le_bytes());
        zdata.extend_from_slice(&raw[offset..offset + take]);
        offset += take;
    }
    zdata.extend_from_slice(&adler32(&raw).to_be_bytes());

    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&width.to_be_bytes());
    ihdr.extend_from_slice(&height.to_be_bytes());
    ihdr.extend_from_slice(&[8, 2, 0, 0, 0]); // 8-bit truecolor RGB

    let mut png = Vec::with_capacity(zdata.len() + 64);
    png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    push_chunk(&mut png, b"IHDR", &ihdr);
    push_chunk(&mut png, b"IDAT", &zdata);
    push_chunk(&mut png, b"IEND", &[]);
    png
}

#[test]
fn view_image_auto_downscales_oversized_png_over_4mb() {
    let has_resizer = ["sips", "ffmpeg", "magick", "convert"].iter().any(|bin| {
        std::process::Command::new("sh")
            .args(["-c", &format!("command -v {bin} >/dev/null 2>&1")])
            .status()
            .is_ok_and(|s| s.success())
    });
    if !has_resizer {
        return;
    }

    let dir = temp_dir("oversized-view-image");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    // 1250x1250 uncompressed RGB PNG -> ~4.69 MiB (> 4 MiB limit).
    let png_bytes = encode_uncompressed_rgb_png(1250, 1250);
    assert!(
        png_bytes.len() > 4 * 1024 * 1024,
        "expected >4 MiB test PNG, got {}",
        png_bytes.len()
    );
    let img_path = dir.join("huge_screenshot.png");
    fs::write(&img_path, &png_bytes).expect("write huge png");
    let orig_len = png_bytes.len();

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        2,
        Box::new(move |_path, _headers, body| {
            let n = step_bg.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                MockReply::Sse(vec![
                    sse(json!({
                        "model": "vlm-test",
                        "choices": [{"delta": {
                            "role": "assistant",
                            "tool_calls": [{"index": 0, "id": "call_img", "type": "function",
                                            "function": {"name": "view_image", "arguments": r#"{"path":"huge_screenshot.png"}"#}}]
                        }}]
                    })),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                    "data: [DONE]\n\n".into(),
                ])
            } else {
                let msgs = body["messages"].as_array().expect("messages");
                let tool_txt = msgs
                    .iter()
                    .find(|m| m["role"] == "tool")
                    .and_then(|m| m["content"].as_str())
                    .expect("tool output");
                assert!(
                    tool_txt.contains("image/jpeg") && tool_txt.contains("auto-downscaled from"),
                    "expected auto-downscaled JPEG note, got: {tool_txt}"
                );
                let img_url = msgs
                    .iter()
                    .filter(|m| m["role"] == "user")
                    .filter_map(|m| m["content"].as_array())
                    .flatten()
                    .find_map(|p| p["image_url"]["url"].as_str())
                    .expect("attached data URL");
                assert!(
                    img_url.starts_with("data:image/jpeg;base64,/9j/"),
                    "expected valid JPEG base64 header, got prefix: {}",
                    &img_url[..img_url.len().min(48)]
                );
                assert!(
                    img_url.len() < 4 * 1024 * 1024,
                    "downscaled data URL still huge: {}",
                    img_url.len()
                );
                MockReply::Sse(vec![
                    sse(
                        json!({"model": "vlm-test", "choices": [{"delta": {"content": "DOWNSCALED_OK"}}]}),
                    ),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                    "data: [DONE]\n\n".into(),
                ])
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "vlm-test",
        layout.clone(),
    );
    cfg.max_tool_steps = 5;
    let engine = ApiEngine::new(cfg);
    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Inspect huge_screenshot.png",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("oversized view_image turn");
    assert_eq!(r.response, "DOWNSCALED_OK");
    // Original file on disk must remain completely untouched.
    assert_eq!(
        fs::metadata(&img_path).expect("stat").len() as usize,
        orig_len
    );
    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn openai_chunked_sse_reuses_keepalive_tcp_connection() {
    let dir = temp_dir("chunked-keepalive");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let tcp_accepts = Arc::new(AtomicUsize::new(0));
    let tcp_accepts_bg = Arc::clone(&tcp_accepts);

    let server = thread::spawn(move || {
        let mut handled = 0usize;
        while handled < 3 {
            let Ok((stream, _)) = listener.accept() else {
                break;
            };
            tcp_accepts_bg.fetch_add(1, Ordering::SeqCst);
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            while handled < 3 {
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                    break;
                }
                let mut content_len = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let t = line.trim();
                    if t.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = t.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let mut body = vec![0u8; content_len];
                if content_len > 0 && reader.read_exact(&mut body).is_err() {
                    break;
                }
                let payload = format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({
                        "model": "keepalive-m",
                        "choices": [{"delta": {"content": format!("TURN_{handled}")}, "finish_reason": "stop"}]
                    })
                );
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
                let chunk = format!("{:x}\r\n{}\r\n0\r\n\r\n", payload.len(), payload);
                if writer.write_all(head.as_bytes()).is_err()
                    || writer.write_all(chunk.as_bytes()).is_err()
                    || writer.flush().is_err()
                {
                    break;
                }
                handled += 1;
            }
        }
    });

    let cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        format!("http://{addr}/v1"),
        "k",
        "keepalive-m",
        layout,
    );
    let engine = ApiEngine::new(cfg);
    let mut sid: Option<String> = None;
    for i in 0..3 {
        let r = engine
            .run_turn(&TurnRequest {
                system: Some("Sys"),
                prompt: "ping",
                session_id: sid.as_deref(),
                workdir: &dir,
                env: &[],
                on_delta: None,
                on_progress: None,
                poll_interrupt: None,
            })
            .expect("keepalive turn");
        assert_eq!(r.response, format!("TURN_{i}"));
        sid = r.session_id;
    }
    server.join().expect("server");
    assert_eq!(
        tcp_accepts.load(Ordering::SeqCst),
        1,
        "chunked OpenAI SSE must drain 0\\r\\n\\r\\n after [DONE] so ureq reuses 1 TCP socket"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn max_tokens_text_continuation_preserves_prefix_and_streams_seamlessly() {
    let dir = temp_dir("maxtok-prefix");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, _recorded, server) = spawn_mock_http(
        2,
        Box::new(
            move |_path, _headers, _body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                0 => MockReply::Sse(vec![
                    sse(json!({"model": "m", "choices": [{"delta": {"content": "PART_ONE_"}}]})),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "length"}]})),
                    "data: [DONE]\n\n".into(),
                ]),
                _ => MockReply::Sse(vec![
                    sse(json!({"model": "m", "choices": [{"delta": {"content": "PART_TWO"}}]})),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                    "data: [DONE]\n\n".into(),
                ]),
            },
        ),
    );

    let deltas = Arc::new(Mutex::new(Vec::<String>::new()));
    let deltas_cb = Arc::clone(&deltas);
    let cb = move |s: &str| {
        deltas_cb.lock().expect("deltas").push(s.to_string());
    };

    let engine = ApiEngine::new(ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "m",
        layout,
    ));
    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Write two parts",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: Some(&cb as StreamCallback<'_>),
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("max_tokens continuation");
    assert_eq!(r.response, "PART_ONE_PART_TWO");
    assert_eq!(
        *deltas.lock().expect("deltas"),
        vec!["PART_ONE_".to_string(), "PART_ONE_PART_TWO".to_string()]
    );
    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn anthropic_thinking_blocks_is_error_and_max_tokens_tail_handoff() {
    let dir = temp_dir("ant-thinking");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |ev: &str, v: Value| format!("event: {ev}\ndata: {v}\n\n");
    let (base_url, _recorded, server) = spawn_mock_http(
        3,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                // Step 0: unsigned thinking truncated at max_tokens -> hand off tail without poisoning history!
                0 => MockReply::Sse(vec![
                    sse(
                        "message_start",
                        json!({"type":"message_start","message":{"model":"claude-think","usage":{"input_tokens":50}}}),
                    ),
                    sse(
                        "content_block_start",
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
                    ),
                    sse(
                        "content_block_delta",
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"LONG_THINK_TAIL_MARKER"}}),
                    ),
                    sse(
                        "message_delta",
                        json!({"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":40}}),
                    ),
                    sse("message_stop", json!({"type":"message_stop"})),
                ]),
                // Step 1: verify thought tail handed off + no empty assistant message, emit signed thinking + failing bash tool
                1 => {
                    let msgs = body["messages"].as_array().expect("msgs");
                    assert_eq!(
                        msgs.len(),
                        1,
                        "merged into single user msg preserving alternation"
                    );
                    let joined = msgs[0].to_string();
                    assert!(joined.contains("LONG_THINK_TAIL_MARKER"), "got {joined}");
                    MockReply::Sse(vec![
                        sse(
                            "message_start",
                            json!({"type":"message_start","message":{"model":"claude-think","usage":{"input_tokens":60}}}),
                        ),
                        sse(
                            "content_block_start",
                            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
                        ),
                        sse(
                            "content_block_delta",
                            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"plan step"}}),
                        ),
                        sse(
                            "content_block_delta",
                            json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_abc123"}}),
                        ),
                        sse(
                            "content_block_start",
                            json!({"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"enc_blob"}}),
                        ),
                        sse(
                            "content_block_start",
                            json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"tu_fail","name":"bash","input":{}}}),
                        ),
                        sse(
                            "content_block_delta",
                            json!({"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":r#"{"command":"exit 7"}"#}}),
                        ),
                        sse(
                            "message_delta",
                            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":20}}),
                        ),
                        sse("message_stop", json!({"type":"message_stop"})),
                    ])
                }
                // Step 2: verify signed thinking + redacted_thinking replayed AND tool_result has is_error=true!
                _ => {
                    let msgs = body["messages"].as_array().expect("msgs");
                    let asst = &msgs[1];
                    assert_eq!(asst["content"][0]["type"], "thinking");
                    assert_eq!(asst["content"][0]["signature"], "sig_abc123");
                    assert_eq!(asst["content"][1]["type"], "redacted_thinking");
                    assert_eq!(asst["content"][1]["data"], "enc_blob");
                    let user_res = &msgs[2];
                    assert_eq!(user_res["content"][0]["is_error"], true);
                    MockReply::Sse(vec![
                        sse(
                            "message_start",
                            json!({"type":"message_start","message":{"model":"claude-think","usage":{"input_tokens":70}}}),
                        ),
                        sse(
                            "content_block_start",
                            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"THINKING_OK"}}),
                        ),
                        sse(
                            "message_delta",
                            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
                        ),
                        sse("message_stop", json!({"type":"message_stop"})),
                    ])
                }
            },
        ),
    );

    let engine = ApiEngine::new(ApiConfig::new(
        ApiProtocol::Anthropic,
        base_url,
        "k",
        "claude-think",
        layout,
    ));
    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Think and run",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("anthropic thinking turn");
    assert_eq!(r.response, "THINKING_OK");
    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn multi_image_400_evicts_older_images_without_disabling_vision() {
    let dir = temp_dir("multi-image-evict");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");
    let png_bytes = encode_uncompressed_rgb_png(2, 2);
    fs::write(dir.join("a.png"), &png_bytes).expect("a.png");
    fs::write(dir.join("b.png"), &png_bytes).expect("b.png");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, _recorded, server) = spawn_mock_http(
        3,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                0 => MockReply::Sse(vec![
                    sse(json!({
                        "model": "mimo-v",
                        "choices": [{"delta": {"role": "assistant", "tool_calls": [
                            {"index": 0, "id": "i0", "type": "function", "function": {"name": "view_image", "arguments": r#"{"path":"a.png"}"#}},
                            {"index": 1, "id": "i1", "type": "function", "function": {"name": "view_image", "arguments": r#"{"path":"b.png"}"#}}
                        ]}}]
                    })),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                    "data: [DONE]\n\n".into(),
                ]),
                // Simulate MiMo rejecting 2 images with generic HTTP 400 "Invalid request parameters"
                1 => {
                    let raw = body["messages"].to_string();
                    assert_eq!(raw.matches("data:image/png;base64,").count(), 2);
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "Invalid request parameters"}}),
                    )
                }
                // Retry must evict older image keeping newest 1 intact!
                _ => {
                    let raw = body["messages"].to_string();
                    assert_eq!(
                        raw.matches("data:image/png;base64,").count(),
                        1,
                        "expected 1 newest image preserved after multi-image eviction: {raw}"
                    );
                    assert!(raw.contains("rejected multi-image payload"));
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "mimo-v", "choices": [{"delta": {"content": "SINGLE_IMG_OK"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let engine = ApiEngine::new(ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "mimo-v",
        layout,
    ));
    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Compare a.png and b.png",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("multi-image recovery");
    assert_eq!(r.response, "SINGLE_IMG_OK");
    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn openai_compat_negotiates_max_completion_tokens_effort_and_tool_choice_fallback() {
    let dir = temp_dir("compat-neg");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, _recorded, server) = spawn_mock_http(
        5,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    assert_eq!(body["max_tokens"], 512);
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "Unsupported parameter: 'max_tokens'. Use 'max_completion_tokens' instead."}}),
                    )
                }
                1 => {
                    assert_eq!(body["max_completion_tokens"], 512);
                    assert!(body.get("max_tokens").is_none());
                    assert_eq!(body["reasoning_effort"], "high");
                    MockReply::Status(
                        422,
                        json!({"error": {"message": "Unknown field: reasoning_effort"}}),
                    )
                }
                2 => {
                    assert!(body.get("reasoning_effort").is_none());
                    MockReply::Sse(vec![
                        sse(json!({
                            "model": "o-strict",
                            "choices": [{"delta": {"role": "assistant", "tool_calls": [
                                {"index": 0, "id": "c0", "type": "function", "function": {"name": "bash", "arguments": r#"{"command":"echo ok"}"#}}
                            ]}}]
                        })),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Wrap-up call tries tool_choice="none" -> reject -> must fall back to omitting tools!
                3 => {
                    assert_eq!(body["tool_choice"], "none");
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "tool_choice 'none' is not supported"}}),
                    )
                }
                _ => {
                    assert!(body.get("tools").is_none());
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "o-strict", "choices": [{"delta": {"content": "COMPAT_WRAPPED"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let mut cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "o-strict", layout);
    cfg.max_tokens = Some(512);
    cfg.effort = Some("high".into());
    cfg.max_tool_steps = 1;
    let engine = ApiEngine::new(cfg);

    let r = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Test compat",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("compat turn");
    assert_eq!(r.response, "COMPAT_WRAPPED");
    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mid_stream_chunked_drop_retries_and_cancel_aborts_sse_mid_stream() {
    let dir = temp_dir("sse-retry-cancel");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = thread::spawn(move || {
        // Request 1: truncated invalid chunked stream (mid-stream I/O error!) -> client must retry!
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let _ = s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n50\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"half\"}}]}\n\n",
            );
            let _ = s.flush();
            // Drop socket abruptly mid-chunk!
        }
        // Request 2 (retry): complete SSE response!
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let body = "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"RETRIED_STREAM_OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
        }
        // Request 3: slow multi-frame SSE stream cancelled mid-stream!
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let _ = s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            );
            for i in 0..20 {
                let frame = format!(
                    "data: {{\"model\":\"m\",\"choices\":[{{\"delta\":{{\"content\":\"tok{i} \"}}}}]}}\n\n"
                );
                if s.write_all(frame.as_bytes()).is_err() || s.flush().is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(60));
            }
        }
    });

    let cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        format!("http://{addr}/v1"),
        "k",
        "m",
        layout,
    );
    let engine = ApiEngine::new(cfg);

    let r1 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Stream resiliently",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("mid-stream chunk drop must retry cleanly");
    assert_eq!(r1.response, "RETRIED_STREAM_OK");

    let t0 = Instant::now();
    let cancel_after = |_mask: InterruptMask| {
        if t0.elapsed() >= Duration::from_millis(120) {
            Some(TurnInterrupt::Cancel)
        } else {
            None
        }
    };
    let r2 = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Stream slowly",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&cancel_after as InterruptCallback<'_>),
        })
        .expect("cancelled mid-SSE turn");
    assert_eq!(r2.response, "(turn cancelled)");
    assert!(
        t0.elapsed() < Duration::from_millis(800),
        "mid-SSE cancel took too long: {:?}",
        t0.elapsed()
    );

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sse_streaming_only_polls_cancel_mask_and_never_drops_buffered_trailing_steer() {
    let dir = temp_dir("steer-mask");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        2,
        Box::new(
            move |_path, _headers, body| match step_bg.fetch_add(1, Ordering::SeqCst) {
                // Step 0: final text response with zero tool calls; a buggy callback returning Steer
                // even during CancelOnly must STILL be honored instead of silently dropped!
                0 => MockReply::Sse(vec![
                    sse(
                        json!({"model": "m", "choices": [{"delta": {"role": "assistant", "content": "FIRST_FINAL"}}]}),
                    ),
                    sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                    "data: [DONE]\n\n".into(),
                ]),
                // Step 1: receives the trailing steer and responds!
                _ => {
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains("TRAILING_STEER_MUST_NOT_DROP"),
                        "trailing steer lost before returning final reply: {joined}"
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "m", "choices": [{"delta": {"role": "assistant", "content": "ANSWERED_TRAILING_STEER"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "m", layout);
    let engine = ApiEngine::new(cfg);

    let cancel_only_seen = AtomicUsize::new(0);
    let steer_sent = AtomicUsize::new(0);
    let cb = |mask: InterruptMask| {
        if mask == InterruptMask::CancelOnly {
            let n = cancel_only_seen.fetch_add(1, Ordering::SeqCst);
            // Simulate a steer arriving mid-SSE on the 2nd CancelOnly poll: even if a custom
            // callback ignored the mask, turn.rs must NEVER drop it on a no-tool-calls return!
            if n == 1 && steer_sent.swap(1, Ordering::SeqCst) == 0 {
                return Some(TurnInterrupt::Steer("TRAILING_STEER_MUST_NOT_DROP".into()));
            }
        }
        None
    };

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Initial prompt",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: Some(&cb as InterruptCallback<'_>),
        })
        .expect("turn succeeds");
    assert_eq!(res.response, "ANSWERED_TRAILING_STEER");
    assert!(
        cancel_only_seen.load(Ordering::SeqCst) >= 2,
        "expected CancelOnly polls during HTTP/SSE"
    );
    assert_eq!(recorded.lock().expect("rec").len(), 2);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mid_sse_turn_deadline_routes_to_graceful_wrap_up() {
    let dir = temp_dir("deadline-wrapup");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let requests = Arc::new(AtomicUsize::new(0));
    let reqs_bg = Arc::clone(&requests);

    let server = thread::spawn(move || {
        for req_idx in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut line = String::new();
            let mut content_len = 0usize;
            while reader.read_line(&mut line).unwrap_or(0) > 0 {
                if line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
                line.clear();
            }
            let mut body = vec![0u8; content_len];
            let _ = reader.read_exact(&mut body);
            reqs_bg.fetch_add(1, Ordering::SeqCst);

            let head =
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(head.as_bytes());
            if req_idx == 0 {
                let c1 = format!(
                    "data: {}\n\n",
                    json!({"choices": [{"delta": {"role": "assistant", "content": "working..."}}]})
                );
                let _ = stream.write_all(c1.as_bytes());
                let _ = stream.flush();
                thread::sleep(Duration::from_millis(1_150));
                let c2 = format!(
                    "data: {}\n\n",
                    json!({"choices": [{"delta": {"content": "late"}}]})
                );
                let _ = stream.write_all(c2.as_bytes());
                let _ = stream.flush();
            } else {
                let c1 = format!(
                    "data: {}\n\n",
                    json!({"choices": [{"delta": {"role": "assistant", "content": "WRAPPED_UP_CLEANLY"}}]})
                );
                let c2 = format!(
                    "data: {}\n\n",
                    json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})
                );
                let _ = stream.write_all(c1.as_bytes());
                let _ = stream.write_all(c2.as_bytes());
                let _ = stream.write_all(b"data: [DONE]\n\n");
                let _ = stream.flush();
            }
        }
    });

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        format!("http://{addr}/v1"),
        "k",
        "m",
        layout,
    );
    cfg.turn_timeout = Duration::from_secs(1);
    let engine = ApiEngine::new(cfg);

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Do long analysis",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("deadline must wrap up cleanly, not return Err(cancelled)");
    assert_eq!(res.response, "WRAPPED_UP_CLEANLY");
    assert_eq!(requests.load(Ordering::SeqCst), 2);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn api_engine_emits_structured_tool_progress_and_redacts_secrets() {
    use krill::engine::ProgressCallback;
    use krill::store::{TaskStatus, TurnProgress};

    let dir = temp_dir("progress");
    let layout = Layout::new(dir.clone());
    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let (base_url, _recorded, server) = spawn_mock_http(
        2,
        Box::new(move |_path, _headers, _body| {
            let n = step_bg.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                MockReply::Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "content": null,
                            "tool_calls": [
                                {
                                    "id": "call_1",
                                    "type": "function",
                                    "function": {
                                        "name": "bash",
                                        "arguments": r#"{"command":"API_KEY=supersecret123 echo hi"}"#
                                    }
                                },
                                {
                                    "id": "call_2",
                                    "type": "function",
                                    "function": {
                                        "name": "bash",
                                        "arguments": r#"{"command":"echo ok"}"#
                                    }
                                }
                            ]
                        },
                        "finish_reason": "tool_calls"
                    }]
                }))
            } else {
                MockReply::Json(json!({
                    "choices": [{
                        "message": {"role": "assistant", "content": "Done tracing."},
                        "finish_reason": "stop"
                    }]
                }))
            }
        }),
    );

    let cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "m", layout);
    let engine = ApiEngine::new(cfg);
    let snapshots = Arc::new(Mutex::new(Vec::<TurnProgress>::new()));
    let snaps_cb = Arc::clone(&snapshots);
    let prog_cb = move |p: &TurnProgress| {
        snaps_cb.lock().expect("lock").push(p.clone());
    };

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Run checks",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: Some(&prog_cb as ProgressCallback<'_>),
            poll_interrupt: None,
        })
        .expect("turn ok");
    assert_eq!(res.response, "Done tracing.");
    server.join().expect("server");

    let snaps = snapshots.lock().expect("lock");
    assert_eq!(snaps.len(), 2, "expected pre-tool and post-tool snapshots");
    assert_eq!(snaps[0].tasks.len(), 2);
    assert_eq!(snaps[0].tasks[0].status, TaskStatus::InProgress);
    assert!(
        !snaps[0].tasks[0].title.contains("supersecret123"),
        "secret must not appear in progress title: {}",
        snaps[0].tasks[0].title
    );
    assert_eq!(snaps[1].title.as_deref(), Some("2/2 complete"));
    assert!(snaps[1]
        .tasks
        .iter()
        .all(|t| t.status == TaskStatus::Complete));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn api_engine_honors_per_turn_effort_model_and_ephemeral_session() {
    let dir = temp_dir("ephemeral-override");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let seen_body = Arc::new(Mutex::new(None::<Value>));
    let seen_bg = Arc::clone(&seen_body);
    let (base_url, _recorded, server) = spawn_mock_http(
        1,
        Box::new(move |_path, _headers, body| {
            *seen_bg.lock().expect("lock") = Some(body.clone());
            MockReply::Json(json!({
                "choices": [{
                    "message": {"role": "assistant", "content": "NO_UPDATE"},
                    "finish_reason": "stop"
                }]
            }))
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::OpenAi,
        base_url,
        "k",
        "heavy-model",
        layout.clone(),
    );
    cfg.effort = Some("high".into());
    let engine = ApiEngine::new(cfg);
    let env = vec![
        ("KRILL_EFFORT".into(), "low".into()),
        ("KRILL_MODEL".into(), "lean-model".into()),
        ("KRILL_EPHEMERAL_SESSION".into(), "1".into()),
    ];
    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "Heartbeat check",
            session_id: None,
            workdir: &dir,
            env: &env,
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn ok");
    server.join().expect("server");

    assert_eq!(res.response, "NO_UPDATE");
    assert_eq!(
        res.session_id, None,
        "ephemeral turn must not return persisted session_id"
    );
    assert_eq!(res.served_model.as_deref(), Some("lean-model"));
    let body = seen_body
        .lock()
        .expect("lock")
        .clone()
        .expect("request body");
    assert_eq!(
        body.get("model").and_then(Value::as_str),
        Some("lean-model")
    );
    assert_eq!(
        body.get("reasoning_effort").and_then(Value::as_str),
        Some("low")
    );
    let session_files: Vec<_> = fs::read_dir(layout.sessions_dir())
        .expect("sessions dir")
        .flatten()
        .collect();
    assert!(
        session_files.is_empty(),
        "ephemeral turn must leave zero session files on disk: {session_files:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn anthropic_auto_downgrades_adaptive_thinking_and_max_tokens_on_http_400() {
    let dir = temp_dir("anthropic-adaptive-fallback");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, recorded, server) = spawn_mock_http(
        3,
        Box::new(move |_path, _headers, body| {
            let mut n = step_bg.lock().expect("step");
            *n += 1;
            match *n {
                1 => {
                    assert_eq!(body["thinking"]["type"], "adaptive");
                    assert_eq!(body["output_config"]["effort"], "medium");
                    assert_eq!(body["max_tokens"], 32_768);
                    MockReply::Status(
                        400,
                        json!({"type": "error", "error": {"type": "invalid_request_error", "message": "thinking adaptive is not supported by this model"}}),
                    )
                }
                2 => {
                    assert!(body.get("thinking").is_none());
                    assert_eq!(body["output_config"]["effort"], "medium");
                    assert_eq!(body["max_tokens"], 32_768);
                    MockReply::Status(
                        400,
                        json!({"type": "error", "error": {"type": "invalid_request_error", "message": "max_tokens: 32768 > 16384 limit"}}),
                    )
                }
                _ => {
                    assert!(body.get("thinking").is_none());
                    assert_eq!(body["output_config"]["effort"], "medium");
                    assert_eq!(body["max_tokens"], 16_384);
                    MockReply::Json(json!({
                        "model": "claude-legacy",
                        "stop_reason": "end_turn",
                        "content": [{ "type": "text", "text": "FALLBACK_OK" }],
                        "usage": { "input_tokens": 10, "output_tokens": 4 }
                    }))
                }
            }
        }),
    );

    let mut cfg = ApiConfig::new(
        ApiProtocol::Anthropic,
        base_url,
        "test-key",
        "claude-legacy",
        layout.clone(),
    );
    cfg.effort = Some("medium".into());
    let engine = ApiEngine::new(cfg);

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Sys"),
            prompt: "hi",
            session_id: Some("s-fallback"),
            workdir: &dir,
            env: &[],
            on_delta: None,
            on_progress: None,
            poll_interrupt: None,
        })
        .expect("turn should recover via 400 fallback");
    server.join().expect("server");

    assert_eq!(res.response, "FALLBACK_OK");
    assert_eq!(recorded.lock().expect("rec").len(), 3);
    let _ = fs::remove_dir_all(&dir);
}
