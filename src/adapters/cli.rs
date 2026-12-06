//! Interactive local terminal chat adapter (`agent adapter cli`).
//!
//! Registers under adapter name `"cli"` on `run/agent.sock`, reads lines from stdin,
//! sends them as `cli:<scope>` events, and prints replies from the kernel.

use crate::error::{Error, Result};
use crate::protocol::{
    decode_frame, encode_frame, AdapterOp, Address, BusFrame, Event, EventKind, RpcResponse,
};
use crate::store::{next_id, now_ms};
use serde_json::json;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

/// Run the interactive CLI chat adapter against `socket_path`.
///
/// # Errors
///
/// Returns an error if the kernel socket cannot be reached or the handshake fails.
pub fn run_cli_adapter(socket_path: &Path, scope: &str, stop: Arc<AtomicBool>) -> Result<()> {
    let addr = Address::try_new(format!("cli:{}", scope.trim()))?;
    let stream = UnixStream::connect(socket_path).map_err(|err| {
        Error::io(
            format!("connecting cli adapter to {}", socket_path.display()),
            err,
        )
    })?;
    let writer = Arc::new(Mutex::new(
        stream
            .try_clone()
            .map_err(|err| Error::io("cloning cli socket", err))?,
    ));
    send_frame(
        &writer,
        &BusFrame::Register {
            adapter: "cli".into(),
        },
    )?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Err(Error::protocol(
            "kernel closed socket before registration ack",
        ));
    }
    match decode_frame(&line)? {
        BusFrame::Registered { .. } => {}
        other => {
            return Err(Error::protocol(format!(
                "unexpected handshake frame: {other:?}"
            )))
        }
    }

    let history = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let reader_stop = Arc::clone(&stop);
    let reader_writer = Arc::clone(&writer);
    let reader_history = Arc::clone(&history);
    let reader_thread = thread::spawn(move || {
        let mut buf = String::new();
        while !reader_stop.load(Ordering::Relaxed) {
            buf.clear();
            match reader.read_line(&mut buf) {
                Ok(0) | Err(_) => {
                    reader_stop.store(true, Ordering::Relaxed);
                    break;
                }
                Ok(_) => {
                    if buf.trim().is_empty() {
                        continue;
                    }
                    match decode_frame(&buf) {
                        Ok(BusFrame::Req { id, op }) => {
                            let res = handle_cli_op(id, op, &reader_history);
                            if send_frame(&reader_writer, &BusFrame::Res(res)).is_err() {
                                break;
                            }
                        }
                        Ok(BusFrame::EventAck {
                            ok: false, error, ..
                        }) => {
                            eprintln!(
                                "cli: kernel rejected event: {}",
                                error.unwrap_or_else(|| "unknown error".into())
                            );
                        }
                        _ => {}
                    }
                }
            }
        }
    });

    eprintln!("cli adapter connected on {addr}. Type a message and press Enter (Ctrl-D to quit).");
    let stdin = io::stdin();
    for input in stdin.lock().lines() {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let text = match input {
            Ok(line) => line,
            Err(_) => break,
        };
        if text.trim().is_empty() {
            continue;
        }
        let ts_ms = now_ms();
        history
            .lock()
            .expect("history lock poisoned")
            .push(json!({"sender": "local", "text": text, "ts_ms": ts_ms}));
        let event = Event {
            id: next_id("cli"),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "local".into(),
            text,
            ts_ms,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        };
        if let Err(err) = send_frame(&writer, &BusFrame::Event { event }) {
            eprintln!("cli: send error: {err}");
            break;
        }
    }

    stop.store(true, Ordering::Relaxed);
    let _ = reader_thread.join();
    Ok(())
}

fn handle_cli_op(
    id: u64,
    op: AdapterOp,
    history: &Arc<Mutex<Vec<serde_json::Value>>>,
) -> RpcResponse {
    match op {
        AdapterOp::Send { addr, text, .. } => {
            history
                .lock()
                .expect("history lock poisoned")
                .push(json!({"sender": "agent", "addr": addr, "text": text, "ts_ms": now_ms()}));
            println!("\n[{addr}] {text}\n");
            let _ = io::stdout().flush();
            RpcResponse::ok(id, json!({ "delivered": true }))
        }
        AdapterOp::Read { limit, .. } => {
            let guard = history.lock().expect("history lock poisoned");
            let start = guard.len().saturating_sub(limit);
            RpcResponse::ok(id, json!({ "messages": &guard[start..] }))
        }
        AdapterOp::Directory => RpcResponse::ok(
            id,
            json!({ "people": [{"id": "local", "name": "Local Operator"}] }),
        ),
        AdapterOp::Presence { .. } => RpcResponse::ok(id, json!({ "ok": true })),
    }
}

fn send_frame(writer: &Arc<Mutex<UnixStream>>, frame: &BusFrame) -> Result<()> {
    let line = encode_frame(frame)?;
    let mut guard = writer.lock().expect("cli writer lock poisoned");
    guard
        .write_all(line.as_bytes())
        .and_then(|()| guard.flush())
        .map_err(|err| Error::io("writing cli frame", err))
}
