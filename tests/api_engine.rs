//! Offline integration tests for the native Rust OpenAI & Anthropic direct-API engine.

use agent::api_engine::{ApiConfig, ApiEngine, ApiProtocol};
use agent::engine::{Engine, TurnRequest};
use agent::store::{create_private_dirs, now_ms};
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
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

type Handler = Box<dyn Fn(&str, &[(String, String)], &Value) -> Value + Send + Sync>;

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
            // Support keep-alive multiple requests on a single TCP connection!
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
                let resp_val = handler(&path, &headers, &body);
                let resp_bytes = serde_json::to_vec(&resp_val).expect("json");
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
                handled += 1;
            }
        }
    });

    (format!("http://{addr}/v1"), recorded, handle)
}

#[test]
fn openai_api_engine_runs_parallel_bash_tools_and_resumes_across_restarts() {
    let dir = temp_dir("openai");
    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, recorded, server) = spawn_mock_http(
        3,
        Box::new(move |path, headers, body| {
            assert_eq!(path, "/v1/chat/completions");
            assert!(headers
                .iter()
                .any(|(k, v)| k == "authorization" && v == "Bearer test-openai-key"));
            let mut n = step_bg.lock().expect("step");
            *n += 1;
            match *n {
                1 => {
                    // Emit 2 bash calls that each sleep 0.25s -> must run in parallel!
                    json!({
                        "model": "gpt-test-fast",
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
                                            "arguments": "{\"command\":\"sleep 0.25; echo PAR_ONE\"}"
                                        }
                                    },
                                    {
                                        "id": "call_2",
                                        "type": "function",
                                        "function": {
                                            "name": "bash",
                                            "arguments": "{\"command\":\"sleep 0.25; echo PAR_TWO\"}"
                                        }
                                    }
                                ]
                            }
                        }]
                    })
                }
                2 => {
                    let msgs = body["messages"].as_array().expect("messages");
                    let tool_texts: Vec<&str> = msgs
                        .iter()
                        .filter(|m| m["role"] == "tool")
                        .filter_map(|m| m["content"].as_str())
                        .collect();
                    assert_eq!(tool_texts.len(), 2);
                    assert!(tool_texts[0].contains("PAR_ONE"));
                    assert!(tool_texts[1].contains("PAR_TWO"));
                    json!({
                        "model": "gpt-test-fast",
                        "choices": [{ "message": { "role": "assistant", "content": "BOTH_DONE" } }]
                    })
                }
                _ => {
                    // Turn 2 after simulated restart must carry prior messages + system prompt!
                    let msgs = body["messages"].as_array().expect("messages");
                    assert_eq!(msgs[0]["role"], "system");
                    assert!(msgs.iter().any(|m| m["content"] == "BOTH_DONE"));
                    json!({
                        "model": "gpt-test-fast",
                        "choices": [{ "message": { "role": "assistant", "content": "RESUMED_OK" } }]
                    })
                }
            }
        }),
    );

    let cfg = ApiConfig {
        protocol: ApiProtocol::OpenAi,
        base_url,
        api_key: "test-openai-key".into(),
        model: "gpt-test-fast".into(),
        effort: Some("low".into()),
        max_tokens: 1024,
        max_tool_steps: 10,
        max_history_msgs: 40,
        http_timeout: Duration::from_secs(10),
        sessions_dir: dir.join("sessions"),
    };

    let engine1 = ApiEngine::new(cfg.clone());
    let t0 = Instant::now();
    let r1 = engine1
        .run_turn(&TurnRequest {
            system: Some("You are fast."),
            prompt: "Run both jobs.",
            session_id: None,
            workdir: &dir,
            env: &[],
        })
        .expect("turn 1");
    let dt = t0.elapsed();
    assert_eq!(r1.response, "BOTH_DONE");
    assert_eq!(r1.served_model.as_deref(), Some("gpt-test-fast"));
    assert!(
        dt < Duration::from_millis(480),
        "expected 2x0.25s bash calls to run in parallel (<480ms), took {dt:?}"
    );
    let sid = r1.session_id.expect("session_id");
    drop(engine1);

    // Simulate kernel restart: fresh ApiEngine loads session from disk!
    let engine2 = ApiEngine::new(cfg);
    let r2 = engine2
        .run_turn(&TurnRequest {
            system: None,
            prompt: "What happened?",
            session_id: Some(&sid),
            workdir: &dir,
            env: &[],
        })
        .expect("turn 2");
    assert_eq!(r2.response, "RESUMED_OK");
    assert_eq!(recorded.lock().expect("rec").len(), 3);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn anthropic_api_engine_sends_prompt_caching_and_runs_bash_tool() {
    let dir = temp_dir("anthropic");
    let step = Arc::new(Mutex::new(0usize));
    let step_bg = Arc::clone(&step);

    let (base_url, recorded, server) = spawn_mock_http(
        2,
        Box::new(move |path, headers, body| {
            assert_eq!(path, "/v1/messages");
            assert!(headers
                .iter()
                .any(|(k, v)| k == "x-api-key" && v == "test-ant-key"));
            assert!(headers
                .iter()
                .any(|(k, v)| k == "anthropic-version" && v == "2023-06-01"));
            assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
            assert_eq!(body["tools"][0]["cache_control"]["type"], "ephemeral");

            let mut n = step_bg.lock().expect("step");
            *n += 1;
            if *n == 1 {
                json!({
                    "model": "claude-sonnet-5-5",
                    "content": [
                        { "type": "thinking", "thinking": "checking..." },
                        {
                            "type": "tool_use",
                            "id": "toolu_01",
                            "name": "bash",
                            "input": { "command": "printf 'ANT_TOOL_OK'" }
                        }
                    ]
                })
            } else {
                let msgs = body["messages"].as_array().expect("messages");
                let last_user = msgs.last().expect("last");
                assert_eq!(last_user["role"], "user");
                assert_eq!(last_user["content"][0]["type"], "tool_result");
                assert_eq!(last_user["content"][0]["tool_use_id"], "toolu_01");
                assert!(last_user["content"][0]["content"]
                    .as_str()
                    .unwrap_or("")
                    .contains("ANT_TOOL_OK"));
                json!({
                    "model": "claude-sonnet-5-5",
                    "content": [{ "type": "text", "text": "ANTHROPIC_DONE" }]
                })
            }
        }),
    );

    let engine = ApiEngine::new(ApiConfig {
        protocol: ApiProtocol::Anthropic,
        base_url,
        api_key: "test-ant-key".into(),
        model: "claude-sonnet-5-5".into(),
        effort: None,
        max_tokens: 1024,
        max_tool_steps: 10,
        max_history_msgs: 40,
        http_timeout: Duration::from_secs(10),
        sessions_dir: dir.join("sessions"),
    });

    let res = engine
        .run_turn(&TurnRequest {
            system: Some("Anthropic system prompt."),
            prompt: "Run bash.",
            session_id: None,
            workdir: &dir,
            env: &[],
        })
        .expect("anthropic turn");
    assert_eq!(res.response, "ANTHROPIC_DONE");
    assert_eq!(res.served_model.as_deref(), Some("claude-sonnet-5-5"));
    assert_eq!(recorded.lock().expect("rec").len(), 2);

    server.join().expect("server");
    let _ = fs::remove_dir_all(&dir);
}
