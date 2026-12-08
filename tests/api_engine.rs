//! Offline integration tests for the native Rust OpenAI & Anthropic SSE direct-API engine
//! and in-process `agent ctl` fast-path.

use agent::api_engine::{ApiConfig, ApiEngine, ApiProtocol, CompactionMode};
use agent::ctl::{dispatch_ctl, CtlDispatch};
use agent::engine::{Engine, InterruptCallback, StreamCallback, TurnInterrupt, TurnRequest};
use agent::store::{create_private_dirs, now_ms, Address, Layout, ThreadRecord, ThreadStore};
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
    /// Incremental chunked SSE frames with explicit per-frame delays (proves mid-stream pipelining).
    DelayedSse(Vec<(Duration, String)>),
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
                    MockReply::DelayedSse(frames) => {
                        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
                        if writer.write_all(head.as_bytes()).is_err() || writer.flush().is_err() {
                            break;
                        }
                        let mut ok = true;
                        for (delay, frame) in frames {
                            if !delay.is_zero() {
                                thread::sleep(delay);
                            }
                            let bytes = frame.as_bytes();
                            let chunk_hdr = format!("{:x}\r\n", bytes.len());
                            if writer.write_all(chunk_hdr.as_bytes()).is_err()
                                || writer.write_all(bytes).is_err()
                                || writer.write_all(b"\r\n").is_err()
                                || writer.flush().is_err()
                            {
                                ok = false;
                                break;
                            }
                        }
                        if !ok || writer.write_all(b"0\r\n\r\n").is_err() || writer.flush().is_err()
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
                    //   call_0 -> in-process `agent ctl status` fast-path (works even with empty PATH!)
                    //   call_1 -> parallel bash `sleep 0.2; echo PAR_TWO`
                    MockReply::Sse(vec![
                        format!(
                            "data: {}\n\n",
                            json!({
                                "model": "gpt-test-sse",
                                "choices": [{"delta": {"tool_calls": [
                                    {"index": 0, "id": "call_0", "function": {"name": "bash", "arguments": "{\"command\":\"agent ctl "}},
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
    cfg.max_tokens = 1024;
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
            env: &[("AGENT_ADDR".into(), "sim:dm:D1".into())],
            on_delta: Some(&cb as StreamCallback<'_>),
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
    cfg.max_tokens = 1024;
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
fn pipelined_sse_tools_malformed_json_retry_and_stream_error_handling() {
    let dir = temp_dir("pipelined-sse");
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
                    // Stream tool 0 (`touch marker` + sleep 120ms), then pause 140ms BEFORE
                    // sending tool 1 (malformed JSON) so tool 0 overlaps completely with SSE!
                    let cmd0 = format!("touch '{marker_str}'; sleep 0.12; echo PIPE_ZERO");
                    let args0 = serde_json::to_string(&json!({"command": cmd0})).expect("json");
                    MockReply::DelayedSse(vec![
                        (
                            Duration::ZERO,
                            format!(
                                "event: message_start\ndata: {}\n\n",
                                json!({"type": "message_start", "message": {"model": "claude-pipe"}})
                            ),
                        ),
                        (
                            Duration::ZERO,
                            format!(
                                "event: content_block_start\ndata: {}\n\n",
                                json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t0", "name": "bash", "input": {}}})
                            ),
                        ),
                        (
                            Duration::ZERO,
                            format!(
                                "event: content_block_delta\ndata: {}\n\n",
                                json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": args0}})
                            ),
                        ),
                        (
                            Duration::ZERO,
                            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"
                                .into(),
                        ),
                        // While server pauses 150ms generating tool 1, tool 0 should already run!
                        (
                            Duration::from_millis(150),
                            format!(
                                "event: content_block_start\ndata: {}\n\n",
                                json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "t1", "name": "bash", "input": {}}})
                            ),
                        ),
                        (
                            Duration::ZERO,
                            format!(
                                "event: content_block_delta\ndata: {}\n\n",
                                json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "{\"command\":\"unterminated"}})
                            ),
                        ),
                        (
                            Duration::ZERO,
                            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n"
                                .into(),
                        ),
                        (
                            Duration::ZERO,
                            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                        ),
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
    cfg.max_tokens = 1024;
    cfg.max_tool_steps = 10;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    let t0 = Instant::now();
    let res = engine
        .run_turn(&TurnRequest {
            system: Some("sys"),
            prompt: "Run pipelined tools.",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            poll_interrupt: None,
        })
        .expect("turn with 429 retry + pipelining + malformed json recovery");
    let elapsed = t0.elapsed();
    assert_eq!(res.response, "RECOVERED_OK");
    assert!(marker_path.exists());
    // 350ms 429 backoff + ~150ms overlapped stream/tool (if NOT pipelined, 150ms+120ms=270ms+350ms=620ms)
    assert!(
        elapsed < Duration::from_millis(620),
        "pipelined tool should overlap with SSE delay, elapsed={elapsed:?}"
    );

    let err = engine
        .run_turn(&TurnRequest {
            system: None,
            prompt: "Trigger stream error.",
            session_id: res.session_id.as_deref(),
            workdir: &dir,
            env: &[],
            on_delta: None,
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
                        "delta": { "type": "input_json_delta", "partial_json": r#"{"command":"echo cancelling"}"# }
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
    cfg.max_tokens = 512;
    cfg.max_tool_steps = 5;
    cfg.http_timeout = Duration::from_secs(10);
    let engine = ApiEngine::new(cfg);

    // 1) Mid-turn steer: poll_interrupt returns None before step 1, then Steer after tool step 1!
    let steer_polls = AtomicUsize::new(0);
    let steer_cb = || {
        if steer_polls.fetch_add(1, Ordering::SeqCst) == 1 {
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
    let cancel_polls = AtomicUsize::new(0);
    let cancel_cb = || {
        if cancel_polls.fetch_add(1, Ordering::SeqCst) == 1 {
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
            poll_interrupt: Some(&cancel_cb as InterruptCallback<'_>),
        })
        .expect("cancelled turn");
    assert_eq!(r2.response, "(turn cancelled)");

    // Drop engine so async SessionSaver flushes telemetry to disk.
    drop(engine);
    server.join().expect("server");

    // Bind thread record and inspect via `agent ctl session` -> verify SSE usage + cache_hit_pct!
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
            move |_path, _headers, body| match call_n_bg.fetch_add(1, Ordering::SeqCst) {
                // Call 0: reject stream_options with 400 -> engine must disable stream_options and retry!
                0 => {
                    assert_eq!(body["stream_options"]["include_usage"], true);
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
                // Call 2: max_tool_steps=1 hit -> graceful tool-less wrap-up call!
                // Default ReasoningMode::Off omits reasoning_content (max KV cache & zero CoT bloat);
                // simulate a strict provider returning HTTP 400 requiring reasoning_content -> auto-upgrade to Turn!
                2 => {
                    assert!(
                        body.get("tools").is_none(),
                        "wrap-up call must disable tools"
                    );
                    let msgs = body["messages"].as_array().expect("messages");
                    let asst = msgs
                        .iter()
                        .find(|m| m["role"] == "assistant")
                        .expect("assistant msg");
                    assert!(
                        asst.get("reasoning_content").is_none(),
                        "default ReasoningMode::Off must omit reasoning_content"
                    );
                    MockReply::Status(
                        400,
                        json!({"error": {"message": "missing reasoning_content for tool turn"}}),
                    )
                }
                // Call 3: retried after auto-upgrade to ReasoningMode::Turn -> active turn reasoning_content preserved!
                3 => {
                    assert!(
                        body.get("tools").is_none(),
                        "wrap-up call must disable tools"
                    );
                    let msgs = body["messages"].as_array().expect("messages");
                    let asst = msgs
                        .iter()
                        .find(|m| m["role"] == "assistant")
                        .expect("assistant msg");
                    assert_eq!(asst["reasoning_content"], "step1-private-thought");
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
    let entry_steer = || {
        if polls.fetch_add(1, Ordering::SeqCst) == 0 {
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
            poll_interrupt: None,
        })
        .expect("turn 2 recovers from premature EOF");
    assert_eq!(t2.response, "TURN2_RECOVERED");

    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 6);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cancel_interrupts_running_bash_promptly_and_summarize_compaction_archives_old_turns() {
    let dir = temp_dir("cancel-summarize");
    let layout = Layout::new(dir.clone());
    layout.ensure_dirs().expect("dirs");

    let step = Arc::new(AtomicUsize::new(0));
    let step_bg = Arc::clone(&step);
    let sse = |v: Value| format!("data: {v}\n\n");
    let (base_url, recorded, server) = spawn_mock_http(
        3,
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
                // Call 1: tool-less summary compaction call triggered by CompactionMode::Summarize.
                1 => {
                    assert!(
                        body.get("tools").is_none(),
                        "summary call must be tool-less"
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "m", "choices": [{"delta": {"content": "Rule: keep ORION-99."}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
                // Call 2: main turn after summary compaction; must see the summarized checkpoint!
                _ => {
                    let joined = body["messages"].to_string();
                    assert!(
                        joined.contains("Rule: keep ORION-99."),
                        "compacted summary missing: {joined}"
                    );
                    MockReply::Sse(vec![
                        sse(
                            json!({"model": "m", "choices": [{"delta": {"content": "COMPACTED_OK"}}]}),
                        ),
                        sse(json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})),
                        "data: [DONE]\n\n".into(),
                    ])
                }
            },
        ),
    );

    let mut cfg = ApiConfig::new(ApiProtocol::OpenAi, base_url, "k", "m", layout.clone());
    cfg.compaction = CompactionMode::Summarize;
    cfg.max_history_chars = 4_000;
    let engine = ApiEngine::new(cfg);

    // 1) Cancel fires 120ms into the turn -> must abort `sleep 20` in < 1.5s!
    let t0 = Instant::now();
    let cancel_after = || {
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
            poll_interrupt: Some(&cancel_after as InterruptCallback<'_>),
        })
        .expect("cancelled turn");
    assert_eq!(r1.response, "(turn cancelled)");
    assert!(
        t0.elapsed() < Duration::from_millis(1800),
        "cancel took too long to kill running bash: {:?}",
        t0.elapsed()
    );

    // 2) Seed an oversized session (>4000 chars) and run with CompactionMode::Summarize.
    let big_sid = "api-summarize-1";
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
            poll_interrupt: None,
        })
        .expect("compacted turn");
    assert_eq!(r2.response, "COMPACTED_OK");
    assert!(
        layout
            .sessions_dir()
            .join(format!("{big_sid}.archive.jsonl"))
            .is_file(),
        "archived older messages file must exist"
    );

    server.join().expect("server");
    assert_eq!(recorded.lock().expect("rec").len(), 3);
    let _ = fs::remove_dir_all(&dir);
}
