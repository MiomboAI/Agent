//! Local Unix domain socket Comms Bus (`run/agent.sock`).
//!
//! Speaks newline-delimited JSON [`BusFrame`] messages:
//! - Long-lived bidirectional connections for Comms adapters (`register`, `event`, `req`/`res`).
//! - Short-lived request/response connections for `agent ctl` commands.

use crate::error::{Error, Result};
use crate::protocol::{decode_frame, encode_frame, AdapterOp, BusFrame, CtlOp, Event, RpcResponse};
use crate::store::create_private_dirs;
use std::collections::HashMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ACCEPT_POLL: Duration = Duration::from_millis(100);
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_ADAPTER_WAIT: Duration = Duration::from_secs(5);

/// Callbacks supplied by the kernel to handle bus traffic.
pub trait BusHandler: Send + Sync + 'static {
    /// Persist and enqueue an inbound event from a connected adapter.
    ///
    /// # Errors
    ///
    /// Returns an error if durable spooling fails.
    fn on_event(&self, event: Event) -> Result<()>;

    /// Execute one control command from `agent ctl`.
    fn on_ctl(&self, op: CtlOp) -> RpcResponse;
}

struct PendingRpc {
    pair: Mutex<Option<RpcResponse>>,
    ready: Condvar,
}

impl PendingRpc {
    fn new() -> Self {
        Self {
            pair: Mutex::new(None),
            ready: Condvar::new(),
        }
    }

    fn complete(&self, response: RpcResponse) {
        let mut slot = self.pair.lock().expect("pending rpc lock poisoned");
        *slot = Some(response);
        self.ready.notify_all();
    }

    fn wait(&self, timeout: Duration) -> Result<RpcResponse> {
        let deadline = Instant::now() + timeout;
        let mut slot = self.pair.lock().expect("pending rpc lock poisoned");
        loop {
            if let Some(res) = slot.take() {
                return Ok(res);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::protocol("adapter rpc timed out"));
            }
            let (next, _) = self
                .ready
                .wait_timeout(slot, deadline.saturating_duration_since(now))
                .expect("pending rpc condvar poisoned");
            slot = next;
        }
    }
}

struct AdapterConn {
    conn_id: u64,
    writer: Mutex<UnixStream>,
    pending: Mutex<HashMap<u64, Arc<PendingRpc>>>,
}

impl AdapterConn {
    fn send_frame(&self, frame: &BusFrame) -> Result<()> {
        let line = encode_frame(frame)?;
        let mut writer = self.writer.lock().expect("adapter writer lock poisoned");
        writer
            .write_all(line.as_bytes())
            .and_then(|()| writer.flush())
            .map_err(|err| Error::io("writing frame to adapter", err))
    }

    fn fail_all_pending(&self, reason: &str) {
        let pending = std::mem::take(&mut *self.pending.lock().expect("pending lock poisoned"));
        for (id, waiter) in pending {
            waiter.complete(RpcResponse::err(id, reason));
        }
    }
}

struct Registry {
    adapters: Mutex<HashMap<String, Arc<AdapterConn>>>,
    changed: Condvar,
}

impl Registry {
    fn new() -> Self {
        Self {
            adapters: Mutex::new(HashMap::new()),
            changed: Condvar::new(),
        }
    }

    fn insert(&self, name: String, conn: Arc<AdapterConn>) {
        let mut map = self.adapters.lock().expect("registry lock poisoned");
        if let Some(old) = map.insert(name, conn) {
            old.fail_all_pending("adapter replaced by newer connection");
        }
        self.changed.notify_all();
    }

    fn remove_if_same(&self, name: &str, conn_id: u64) {
        let mut map = self.adapters.lock().expect("registry lock poisoned");
        if map.get(name).is_some_and(|c| c.conn_id == conn_id) {
            if let Some(removed) = map.remove(name) {
                removed.fail_all_pending("adapter disconnected");
            }
            self.changed.notify_all();
        }
    }

    fn get_or_wait(&self, name: &str, wait: Duration) -> Option<Arc<AdapterConn>> {
        let deadline = Instant::now() + wait;
        let mut map = self.adapters.lock().expect("registry lock poisoned");
        loop {
            if let Some(conn) = map.get(name) {
                return Some(Arc::clone(conn));
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let (next, _) = self
                .changed
                .wait_timeout(map, deadline.saturating_duration_since(now))
                .expect("registry condvar poisoned");
            map = next;
        }
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .adapters
            .lock()
            .expect("registry lock poisoned")
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }
}

/// Shareable handle to the kernel's Unix socket Comms Bus.
#[derive(Clone)]
pub struct Bus {
    inner: Arc<BusInner>,
}

struct BusInner {
    socket_path: PathBuf,
    registry: Registry,
    next_id: AtomicU64,
    rpc_timeout: Duration,
    adapter_wait: Duration,
}

impl std::fmt::Debug for Bus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bus")
            .field("socket_path", &self.inner.socket_path)
            .field("adapters", &self.connected_adapters())
            .finish()
    }
}

impl Bus {
    /// Construct a bus bound to `socket_path` (the socket itself is opened by [`Bus::bind`]).
    #[must_use]
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            inner: Arc::new(BusInner {
                socket_path,
                registry: Registry::new(),
                next_id: AtomicU64::new(1),
                rpc_timeout: DEFAULT_RPC_TIMEOUT,
                adapter_wait: DEFAULT_ADAPTER_WAIT,
            }),
        }
    }

    /// Return the configured Unix socket path.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.inner.socket_path
    }

    /// Return sorted names of currently connected adapters.
    #[must_use]
    pub fn connected_adapters(&self) -> Vec<String> {
        self.inner.registry.names()
    }

    /// Bind `run/agent.sock` with `0600` permissions and return a listener ready for [`Bus::serve`].
    ///
    /// # Errors
    ///
    /// Returns an error if the parent directory cannot be created or the socket cannot bind.
    pub fn bind(&self) -> Result<UnixListener> {
        let path = &self.inner.socket_path;
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            create_private_dirs(parent)?;
        }
        if path.exists() {
            let _ = fs::remove_file(path);
        }
        let listener = UnixListener::bind(path)
            .map_err(|err| Error::io(format!("binding socket {}", path.display()), err))?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|err| Error::io(format!("chmod socket {}", path.display()), err))?;
        listener
            .set_nonblocking(true)
            .map_err(|err| Error::io("setting nonblocking listener", err))?;
        Ok(listener)
    }

    /// Accept connections on `listener` until `stop` becomes `true`.
    pub fn serve<H: BusHandler>(
        &self,
        listener: UnixListener,
        handler: Arc<H>,
        stop: Arc<AtomicBool>,
    ) {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let bus = self.clone();
                    let handler = Arc::clone(&handler);
                    let stop = Arc::clone(&stop);
                    thread::spawn(move || bus.handle_connection(stream, handler, stop));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(ACCEPT_POLL);
                }
                Err(err) => {
                    eprintln!("bus: accept error: {err}");
                    thread::sleep(ACCEPT_POLL);
                }
            }
        }
        let _ = fs::remove_file(&self.inner.socket_path);
    }

    /// Invoke an [`AdapterOp`] on the adapter registered under `adapter_name`.
    ///
    /// Waits briefly if the adapter is mid-reconnect (e.g. right after a kernel reload).
    ///
    /// # Errors
    ///
    /// Returns [`Error::is_adapter_unavailable`] if the adapter is not connected, or an
    /// error if the transport or remote operation fails.
    pub fn call_adapter(&self, adapter_name: &str, op: AdapterOp) -> Result<RpcResponse> {
        let Some(conn) = self
            .inner
            .registry
            .get_or_wait(adapter_name, self.inner.adapter_wait)
        else {
            return Err(Error::adapter_unavailable(adapter_name));
        };
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let waiter = Arc::new(PendingRpc::new());
        conn.pending
            .lock()
            .expect("pending lock poisoned")
            .insert(id, Arc::clone(&waiter));
        if let Err(err) = conn.send_frame(&BusFrame::Req { id, op }) {
            conn.pending
                .lock()
                .expect("pending lock poisoned")
                .remove(&id);
            return Err(err);
        }
        let result = waiter.wait(self.inner.rpc_timeout);
        if result.is_err() {
            conn.pending
                .lock()
                .expect("pending lock poisoned")
                .remove(&id);
        }
        result
    }

    fn handle_connection<H: BusHandler>(
        &self,
        stream: UnixStream,
        handler: Arc<H>,
        stop: Arc<AtomicBool>,
    ) {
        if stream.set_nonblocking(false).is_err() {
            return;
        }
        let Ok(writer_stream) = stream.try_clone() else {
            return;
        };
        let mut reader = BufReader::new(stream);
        let mut first_line = String::new();
        match reader.read_line(&mut first_line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let frame = match decode_frame(&first_line) {
            Ok(frame) => frame,
            Err(err) => {
                let mut w = writer_stream;
                if let Ok(line) = encode_frame(&BusFrame::Res(RpcResponse::err(
                    0,
                    format!("invalid frame: {err}"),
                ))) {
                    let _ = w.write_all(line.as_bytes());
                }
                return;
            }
        };

        match frame {
            BusFrame::Ctl(op) => {
                let response = handler.on_ctl(op);
                let mut w = writer_stream;
                if let Ok(line) = encode_frame(&BusFrame::Res(response)) {
                    let _ = w.write_all(line.as_bytes());
                    let _ = w.flush();
                }
            }
            BusFrame::Register { adapter } => {
                self.serve_adapter(adapter, reader, writer_stream, handler, stop);
            }
            _ => {
                let mut w = writer_stream;
                if let Ok(line) = encode_frame(&BusFrame::Res(RpcResponse::err(
                    0,
                    "first frame must be register or ctl",
                ))) {
                    let _ = w.write_all(line.as_bytes());
                }
            }
        }
    }

    fn serve_adapter<H: BusHandler>(
        &self,
        adapter: String,
        mut reader: BufReader<UnixStream>,
        writer_stream: UnixStream,
        handler: Arc<H>,
        stop: Arc<AtomicBool>,
    ) {
        let conn_id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let conn = Arc::new(AdapterConn {
            conn_id,
            writer: Mutex::new(writer_stream),
            pending: Mutex::new(HashMap::new()),
        });
        if conn
            .send_frame(&BusFrame::Registered {
                adapter: adapter.clone(),
            })
            .is_err()
        {
            return;
        }
        self.inner
            .registry
            .insert(adapter.clone(), Arc::clone(&conn));
        let _ = reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_millis(250)));

        let mut line = String::new();
        while !stop.load(Ordering::Relaxed) {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    if line.trim().is_empty() {
                        continue;
                    }
                    match decode_frame(&line) {
                        Ok(BusFrame::Event { event }) => {
                            let id = event.id.clone();
                            let ack = match handler.on_event(event) {
                                Ok(()) => BusFrame::EventAck {
                                    id,
                                    ok: true,
                                    error: None,
                                },
                                Err(err) => BusFrame::EventAck {
                                    id,
                                    ok: false,
                                    error: Some(err.to_string()),
                                },
                            };
                            if conn.send_frame(&ack).is_err() {
                                break;
                            }
                        }
                        Ok(BusFrame::Res(response)) => {
                            let waiter = conn
                                .pending
                                .lock()
                                .expect("pending lock poisoned")
                                .remove(&response.id);
                            if let Some(waiter) = waiter {
                                waiter.complete(response);
                            }
                        }
                        Ok(_) => {}
                        Err(err) => {
                            eprintln!("bus: malformed frame from adapter {adapter}: {err}");
                        }
                    }
                }
                Err(err)
                    if err.kind() == io::ErrorKind::WouldBlock
                        || err.kind() == io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(_) => break,
            }
        }
        self.inner.registry.remove_if_same(&adapter, conn_id);
    }
}

/// Send one [`CtlOp`] to a running kernel over `socket_path` and return its [`RpcResponse`].
///
/// # Errors
///
/// Returns an error if the socket cannot be reached or returns a malformed response.
pub fn send_ctl(socket_path: &Path, op: CtlOp) -> Result<RpcResponse> {
    let mut stream = UnixStream::connect(socket_path)
        .map_err(|err| Error::io(format!("connecting to {}", socket_path.display()), err))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(35)))
        .map_err(|err| Error::io("setting ctl read timeout", err))?;
    let line = encode_frame(&BusFrame::Ctl(op))?;
    stream
        .write_all(line.as_bytes())
        .and_then(|()| stream.flush())
        .map_err(|err| Error::io("sending ctl frame", err))?;

    let mut reader = BufReader::new(stream);
    let mut reply = String::new();
    let bytes = reader
        .read_line(&mut reply)
        .map_err(|err| Error::io("reading ctl response", err))?;
    if bytes == 0 {
        return Err(Error::protocol("kernel closed socket before responding"));
    }
    match decode_frame(&reply)? {
        BusFrame::Res(res) => Ok(res),
        other => Err(Error::protocol(format!(
            "unexpected ctl reply frame: {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Address, EventKind};
    use serde_json::json;

    struct TestHandler {
        events: Mutex<Vec<Event>>,
    }

    impl BusHandler for TestHandler {
        fn on_event(&self, event: Event) -> Result<()> {
            self.events.lock().expect("events").push(event);
            Ok(())
        }

        fn on_ctl(&self, op: CtlOp) -> RpcResponse {
            match op {
                CtlOp::Status => RpcResponse::ok(0, json!({"ok": true})),
                _ => RpcResponse::err(0, "unsupported"),
            }
        }
    }

    #[test]
    fn bus_routes_adapter_events_rpcs_and_ctl_commands() {
        let dir = std::env::temp_dir().join(format!("agent-v2-bus-test-{}", std::process::id()));
        create_private_dirs(&dir).expect("dir");
        let sock = dir.join("agent.sock");
        let bus = Bus::new(sock.clone());
        let listener = bus.bind().expect("bind");
        let handler = Arc::new(TestHandler {
            events: Mutex::new(Vec::new()),
        });
        let stop = Arc::new(AtomicBool::new(false));

        let server = {
            let bus = bus.clone();
            let handler = Arc::clone(&handler);
            let stop = Arc::clone(&stop);
            thread::spawn(move || bus.serve(listener, handler, stop))
        };

        // 1. Ctl status round trip.
        let status = send_ctl(&sock, CtlOp::Status).expect("ctl status");
        assert!(status.ok);

        // 2. Connect a fake adapter, push an event, and answer a kernel RPC.
        let adapter_thread = {
            let sock = sock.clone();
            thread::spawn(move || {
                let mut stream = UnixStream::connect(&sock).expect("connect");
                stream
                    .write_all(
                        encode_frame(&BusFrame::Register {
                            adapter: "fake".into(),
                        })
                        .expect("enc")
                        .as_bytes(),
                    )
                    .expect("write");
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                let mut line = String::new();
                reader.read_line(&mut line).expect("registered");
                assert!(matches!(
                    decode_frame(&line).expect("dec"),
                    BusFrame::Registered { .. }
                ));

                let event = Event {
                    id: "e-1".into(),
                    addr: Address::try_new("fake:room1").expect("addr"),
                    kind: EventKind::Message,
                    sender: "derek".into(),
                    text: "ping".into(),
                    ts_ms: 42,
                    from_bot: false,
                    ambient: false,
                    addressed_to_other: false,
                };
                stream
                    .write_all(
                        encode_frame(&BusFrame::Event { event })
                            .expect("enc")
                            .as_bytes(),
                    )
                    .expect("send event");
                let mut got_ack = false;
                let mut got_req = false;
                while !(got_ack && got_req) {
                    line.clear();
                    reader.read_line(&mut line).expect("frame");
                    match decode_frame(&line).expect("dec") {
                        BusFrame::EventAck { ok: true, .. } => got_ack = true,
                        BusFrame::Req {
                            id,
                            op: AdapterOp::Send { text, .. },
                        } => {
                            assert_eq!(text, "pong");
                            stream
                                .write_all(
                                    encode_frame(&BusFrame::Res(RpcResponse::ok(
                                        id,
                                        json!({"delivered": true}),
                                    )))
                                    .expect("enc")
                                    .as_bytes(),
                                )
                                .expect("res");
                            got_req = true;
                        }
                        other => panic!("unexpected frame: {other:?}"),
                    }
                }
            })
        };

        let rpc = bus
            .call_adapter(
                "fake",
                AdapterOp::Send {
                    addr: Address::try_new("fake:room1").expect("addr"),
                    text: "pong".into(),
                    reply_to_bot: false,
                },
            )
            .expect("rpc");
        assert!(rpc.ok);
        adapter_thread.join().expect("adapter thread");
        assert_eq!(handler.events.lock().expect("events").len(), 1);

        stop.store(true, Ordering::Relaxed);
        server.join().expect("server");
        let _ = fs::remove_dir_all(&dir);
    }
}
