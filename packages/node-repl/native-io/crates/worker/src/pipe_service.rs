//! Worker-side user-pipe transport.
//!
//! Control commands arrive on the existing control connection and are answered
//! with `pipe-*-ack` STATUS frames. All native work happens on one bounded pipe
//! service thread: the control loop only validates, deduplicates by `requestId`
//! and enqueues. Bulk bytes use the existing data connection with per-direction
//! credits; no control payload ever carries workload bytes.
//!
//! Native half-close is not implemented. A directional close is a logical fence
//! that stops one managed direction and keeps the opposite handle; only a full
//! close releases the binding, and only after the primitive proves teardown.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use ownership_core::{
    validate_user_pipe_name, AcceptPoll, CancelToken, ConnectPoll, PipeAccess,
    PipeCleanupObservation, PipeListenerOptions, PublishDecision, ReadPoll, UserPipeConnection,
    UserPipeConnector, UserPipeListener, WritePoll,
};

use super::{
    allocate_stream_number, bounded_request_id, direction_name, frame_type, owner_json, Direction,
    Result, Shared, MAX_OUT_CREDIT,
};

pub const TRANSPORT: &str = "native-pipe";

/// A payload the writer can hand back after its transport attempt. The terminal
/// owner keeps the concrete value (an output batch) until the host acknowledges.
pub trait FramePayload: Send {
    fn bytes(&self) -> &[u8];
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any>;
}

pub struct TerminalFrame {
    pub header: super::FrameHeader,
    pub payload: Box<dyn FramePayload>,
    pub ret: std::sync::mpsc::Sender<Box<dyn FramePayload>>,
}

/// One bounded writer wait: a byte frame, re-arbitration, or closure.
#[derive(Debug, PartialEq, Eq)]
enum DataWait {
    Frame(Vec<u8>),
    Idle,
    Closed,
}
const PIPE_TICK: Duration = Duration::from_millis(2);
const READ_CHUNK: usize = 64 * 1024;
const IN_CREDIT_INITIAL: u64 = 65_536;
/// The adapter caps its inbound ledger with `NATIVE_PIPE_MAX_IN_CREDIT`.
const MAX_IN_CREDIT: u64 = 262_144;
const OUT_CREDIT_INITIAL: u64 = 65_536;
const ACK_TIMEOUT_MS: u64 = 10_000;
const MAX_REQUESTS: usize = 1024;
const MAX_LABELS: usize = 128;
const MAX_LISTENERS: usize = 64;
const MAX_CONNECTIONS: usize = 256;

#[cfg(test)]
thread_local! {
    static TEST_CONNECTION_CAP: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

fn connection_cap() -> usize {
    #[cfg(test)]
    {
        if let Some(cap) = TEST_CONNECTION_CAP.with(|cell| cell.get()) {
            return cap;
        }
    }
    MAX_CONNECTIONS
}
const MAX_QUEUE: usize = 1024;
const MAX_DATA_QUEUE_BYTES: u64 = 4 * 1024 * 1024;
/// Fair per-pass batches; owners stay in their maps between passes.
const PENDING_BATCH: usize = 16;
const CONNECTION_BATCH: usize = 16;
const LISTENER_BATCH: usize = 4;

/// One direction of a connection as seen by the data/credit paths.
pub struct PipeStream {
    pub number: u64,
    pub out_credit: AtomicU64,
    pub in_credit: AtomicU64,
    pub ack: Mutex<Option<u64>>,
    pub ack_cv: Condvar,
    /// Set by the adapter open-ack; DATA waits for it.
    pub opened: AtomicBool,
    pub sent_offset: AtomicU64,
}

/// Input bytes received from the adapter, waiting for an OS write.
pub struct PipeInbound {
    pub queue: Mutex<VecDeque<Vec<u8>>>,
    pub accepted: AtomicU64,
    pub fence: Mutex<Option<u64>>,
    pub rejected: AtomicBool,
}

pub struct StreamPair {
    pub out: Arc<PipeStream>,
    pub inbound: Arc<PipeInbound>,
}

struct LedgerRecord {
    canonical: String,
    ack: Option<Value>,
    pinned: bool,
}

#[derive(Default)]
struct Ledger {
    records: HashMap<String, LedgerRecord>,
    order: VecDeque<String>,
}

/// State shared between the control loop, the data loop and the pipe service.
pub struct PipeShared {
    streams: Mutex<HashMap<u64, Arc<StreamPair>>>,
    labels: Mutex<HashMap<String, String>>,
    ledger: Mutex<Ledger>,
    /// Cancellation targets accepted without waiting behind the command queue.
    cancels: Mutex<HashSet<String>>,
    /// Request ids with a live pending accept/connect.
    active: Mutex<HashSet<String>>,
    queue: Mutex<VecDeque<Command>>,
    cv: Condvar,
    /// Frames waiting for the dedicated data writer; charged by bytes.
    data_queue: Mutex<VecDeque<Vec<u8>>>,
    data_bytes: AtomicU64,
    data_cv: Condvar,
    /// Typed terminal frames: the payload is written by reference and returned.
    terminal_queue: Mutex<VecDeque<TerminalFrame>>,
    /// No new data frames are admitted after teardown or writer failure.
    data_closed: AtomicBool,
}

impl PipeShared {
    pub fn new() -> Self {
        Self {
            streams: Mutex::new(HashMap::new()),
            labels: Mutex::new(HashMap::new()),
            ledger: Mutex::new(Ledger::default()),
            cancels: Mutex::new(HashSet::new()),
            active: Mutex::new(HashSet::new()),
            queue: Mutex::new(VecDeque::new()),
            cv: Condvar::new(),
            data_queue: Mutex::new(VecDeque::new()),
            data_bytes: AtomicU64::new(0),
            data_cv: Condvar::new(),
            terminal_queue: Mutex::new(VecDeque::new()),
            data_closed: AtomicBool::new(false),
        }
    }

    pub fn notify_service(&self) {
        self.cv.notify_all();
    }

    /// Records a cancel only for a known active target. Unknown, finished or
    /// never-seen ids are refused without growing the cancel set.
    pub fn request_cancel(&self, target: &str) -> bool {
        if !self
            .active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(target)
        {
            return false;
        }
        let mut cancels = self.cancels.lock().unwrap_or_else(|p| p.into_inner());
        if cancels.len() >= MAX_CONNECTIONS {
            return false;
        }
        cancels.insert(target.to_owned());
        drop(cancels);
        self.cv.notify_all();
        true
    }

    fn sync_active<'a>(&self, ids: impl Iterator<Item = &'a String>) {
        let mut active = self.active.lock().unwrap_or_else(|p| p.into_inner());
        active.clear();
        active.extend(ids.cloned());
    }

    fn pin(&self, request_id: &str) {
        if let Some(record) = self
            .ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .records
            .get_mut(request_id)
        {
            record.pinned = true;
        }
    }

    fn unpin(&self, request_id: &str) {
        if let Some(record) = self
            .ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .records
            .get_mut(request_id)
        {
            record.pinned = false;
        }
    }

    fn take_cancels(&self) -> Vec<String> {
        let mut cancels = self.cancels.lock().unwrap_or_else(|p| p.into_inner());
        cancels.drain().collect()
    }

    /// Bounded data enqueue. The service never blocks on the data pipe; a full
    /// queue leaves the chunk unsent and the service retries next step.
    pub fn enqueue_frame(&self, frame: Vec<u8>) -> bool {
        let length = frame.len() as u64;
        let mut queue = self.data_queue.lock().unwrap_or_else(|p| p.into_inner());
        if self.data_closed.load(Ordering::SeqCst)
            || self.data_bytes.load(Ordering::SeqCst) + length > MAX_DATA_QUEUE_BYTES
        {
            return false;
        }
        // The frame stays charged until the writer proves it wrote or failed.
        self.data_bytes.fetch_add(length, Ordering::SeqCst);
        queue.push_back(frame);
        drop(queue);
        self.data_cv.notify_all();
        true
    }

    /// Bounded typed enqueue; refusal returns the frame with its payload intact.
    pub fn enqueue_terminal(&self, frame: TerminalFrame) -> std::result::Result<(), TerminalFrame> {
        let length = (super::HEADER_LEN + frame.payload.bytes().len()) as u64;
        let mut queue = self
            .terminal_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if self.data_closed.load(Ordering::SeqCst)
            || self.data_bytes.load(Ordering::SeqCst) + length > MAX_DATA_QUEUE_BYTES
        {
            return Err(frame);
        }
        self.data_bytes.fetch_add(length, Ordering::SeqCst);
        queue.push_back(frame);
        drop(queue);
        self.data_cv.notify_all();
        Ok(())
    }

    pub(crate) fn take_terminal(&self) -> Option<TerminalFrame> {
        self.terminal_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pop_front()
    }

    pub(crate) fn terminal_done(&self, length: u64) {
        let _queue = self
            .terminal_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.data_bytes.fetch_sub(length, Ordering::SeqCst);
        self.data_cv.notify_all();
    }

    fn take_frame_now(&self) -> Option<Vec<u8>> {
        self.data_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pop_front()
    }

    fn wait_for_data(&self, shutdown: &AtomicBool) -> DataWait {
        if shutdown.load(Ordering::SeqCst) || self.data_closed.load(Ordering::SeqCst) {
            return DataWait::Closed;
        }
        if !self
            .terminal_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
        {
            // A typed frame is already serviceable; never park on bytes.
            return DataWait::Idle;
        }
        let mut queue = self.data_queue.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(frame) = queue.pop_front() {
            return DataWait::Frame(frame);
        }
        if shutdown.load(Ordering::SeqCst) || self.data_closed.load(Ordering::SeqCst) {
            return DataWait::Closed;
        }
        let (guard, _) = self
            .data_cv
            .wait_timeout(queue, Duration::from_millis(50))
            .unwrap_or_else(|p| p.into_inner());
        queue = guard;
        if let Some(frame) = queue.pop_front() {
            return DataWait::Frame(frame);
        }
        if shutdown.load(Ordering::SeqCst) || self.data_closed.load(Ordering::SeqCst) {
            return DataWait::Closed;
        }
        // Bounded idle: the outer loop re-arbitrates the typed queue and the
        // charge of an unwritten frame stays until its write attempt.
        DataWait::Idle
    }

    /// Releases the charge for a frame after the writer attempted its write.
    fn frame_done(&self, length: u64) {
        let _queue = self.data_queue.lock().unwrap_or_else(|p| p.into_inner());
        self.data_bytes.fetch_sub(length, Ordering::SeqCst);
        self.data_cv.notify_all();
    }

    /// Stops new data admission; already-queued frames keep their charge until
    /// the writer handles them or the process retires.
    pub fn close_data(&self) {
        self.data_closed.store(true, Ordering::SeqCst);
        self.data_cv.notify_all();
    }

    pub fn stream(&self, number: u64) -> Option<Arc<StreamPair>> {
        let streams = self.streams.lock().unwrap_or_else(|p| p.into_inner());
        streams.get(&number).cloned()
    }

    #[cfg(test)]
    pub fn stream_count(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len()
    }

    pub fn remove_stream(&self, number: u64) {
        let mut streams = self.streams.lock().unwrap_or_else(|p| p.into_inner());
        streams.remove(&number);
    }

    fn insert_stream(&self, pair: Arc<StreamPair>) {
        let mut streams = self.streams.lock().unwrap_or_else(|p| p.into_inner());
        streams.insert(pair.out.number, pair);
    }

    pub fn record_inbound(
        &self,
        pair: &Arc<StreamPair>,
        payload: Vec<u8>,
    ) -> std::result::Result<(), &'static str> {
        let fence = *pair.inbound.fence.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(fence) = fence {
            let accepted = pair.inbound.accepted.load(Ordering::SeqCst);
            if accepted + payload.len() as u64 > fence {
                pair.inbound.rejected.store(true, Ordering::SeqCst);
                return Err("STREAM_OFFSET_MISMATCH");
            }
        }
        let granted = pair.out.in_credit.load(Ordering::SeqCst);
        if payload.len() as u64 > granted {
            return Err("STREAM_CREDIT_TIMEOUT");
        }
        pair.out
            .in_credit
            .fetch_sub(payload.len() as u64, Ordering::SeqCst);
        pair.inbound
            .accepted
            .fetch_add(payload.len() as u64, Ordering::SeqCst);
        pair.inbound
            .queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(payload);
        self.cv.notify_all();
        Ok(())
    }

    fn set_fence(&self, pair: &Arc<StreamPair>, requested: u64) -> u64 {
        let mut current = pair.inbound.fence.lock().unwrap_or_else(|p| p.into_inner());
        let accepted = pair.inbound.accepted.load(Ordering::SeqCst);
        let effective = requested.max(accepted);
        *current = Some(effective);
        effective
    }
}

/// The wire operations the service performs.
pub trait Wire: Send + Sync {
    fn now(&self) -> u64;
    fn epoch(&self) -> u64;
    fn status(&self, payload: &Value) -> Result<()>;
    fn open(&self, number: u64, endpoint_id: &str, direction: Direction) -> Result<()>;
    fn data(&self, number: u64, direction: Direction, offset: u64, bytes: &[u8]) -> Result<()>;
    fn eof(&self, number: u64, direction: Direction, offset: u64) -> Result<()>;
    fn error(&self, code: &str, message: &str, stream: Option<u64>) -> Result<()>;
    fn credit(&self, number: u64, direction: Direction, bytes: u64) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandKind {
    Listen,
    Accept,
    Connect,
    ConnectionClose,
    ListenerClose,
    Cancel,
}

impl CommandKind {
    fn wire(self) -> &'static str {
        match self {
            CommandKind::Listen => "pipe-listen",
            CommandKind::Accept => "pipe-accept",
            CommandKind::Connect => "pipe-connect",
            CommandKind::ConnectionClose => "pipe-connection-close",
            CommandKind::ListenerClose => "pipe-listener-close",
            CommandKind::Cancel => "pipe-cancel",
        }
    }
}

struct Command {
    kind: CommandKind,
    value: Value,
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn number(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64)
}

fn bounded_id(value: &Value, key: &str) -> Option<String> {
    bounded_request_id(value.get(key))
}

fn canonical(value: &Value) -> String {
    const KEYS: [&str; 13] = [
        "kind",
        "endpointId",
        "listenerId",
        "endpoint",
        "consumerMode",
        "maxConnections",
        "deadlineNativeMs",
        "direction",
        "finalOffsetIn",
        "finalOffsetOut",
        "drainDeadlineNativeMs",
        "targetRequestId",
        "transport",
    ];
    let mut parts = Vec::new();
    for key in KEYS {
        if let Some(item) = value.get(key) {
            parts.push(format!("{key}={item}"));
        }
    }
    parts.join("&")
}

fn error_value(code: &str, phase: &str, message: &str) -> Value {
    json!({
        "code": code,
        "phase": phase,
        "message": message,
        "retryable": false,
        "certainty": "proved",
    })
}

fn ack_base(kind: CommandKind, epoch: u64, request_id: &str, endpoint_id: &str) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": format!("{}-ack", kind.wire()),
        "transport": TRANSPORT,
        "requestId": request_id,
        "endpointId": endpoint_id,
    })
}

fn failure_ack(
    kind: CommandKind,
    epoch: u64,
    request_id: &str,
    endpoint_id: &str,
    code: &str,
    message: &str,
) -> Value {
    let mut ack = ack_base(kind, epoch, request_id, endpoint_id);
    ack["accepted"] = json!(false);
    ack["error"] = error_value(code, "admission", message);
    ack
}

/// A failure whose caller may retry: nothing was consumed and the resource is
/// still usable. Used by a bounded accept whose deadline elapses.
fn retryable_failure_ack(
    kind: CommandKind,
    epoch: u64,
    request_id: &str,
    endpoint_id: &str,
    code: &str,
    message: &str,
) -> Value {
    let mut ack = failure_ack(kind, epoch, request_id, endpoint_id, code, message);
    ack["error"]["retryable"] = json!(true);
    ack
}

fn map_core_error(code: &str) -> &'static str {
    match code {
        "NATIVE_PIPE_ENDPOINT_MISSING" => "ENDPOINT_MISSING",
        "NATIVE_PIPE_ENDPOINT_BUSY" => "ENDPOINT_BUSY",
        "NATIVE_PIPE_ENDPOINT_BROKEN" => "ENDPOINT_BROKEN",
        "NATIVE_PIPE_NAME_IN_USE" => "ENDPOINT_BUSY",
        "NATIVE_PIPE_MESSAGE_UNSUPPORTED" => "ENDPOINT_UNSUPPORTED",
        "NATIVE_PIPE_CANCELLED" => "OPERATION_TERMINAL",
        "NATIVE_PIPE_DEADLINE_EXPIRED" => "DEADLINE_EXPIRED",
        "NATIVE_INVALID_ARGUMENT" => "ARGUMENT_INVALID",
        "NATIVE_CAPACITY_EXCEEDED" => "CAPACITY_EXCEEDED",
        _ => "ENDPOINT_BROKEN",
    }
}

fn map_core_message(error: &ownership_core::error::CoreError) -> String {
    match error.code() {
        "NATIVE_PIPE_ENDPOINT_MISSING" => {
            "the target did not appear before the deadline".to_owned()
        }
        "NATIVE_PIPE_ENDPOINT_BUSY" => "the target stayed busy until the deadline".to_owned(),
        "NATIVE_PIPE_NAME_IN_USE" => "the pipe name is already owned".to_owned(),
        "NATIVE_PIPE_MESSAGE_UNSUPPORTED" => "message-mode pipes are not supported".to_owned(),
        "NATIVE_PIPE_CANCELLED" => "the pipe request was cancelled".to_owned(),
        "NATIVE_PIPE_DEADLINE_EXPIRED" => "the pipe request deadline elapsed".to_owned(),
        _ => error.message().to_owned(),
    }
}

/// The endpoint the worker will actually open, named by its native kind.
struct ResolvedEndpoint {
    kind: &'static str,
    path: String,
    /// `read`/`write` for a one-way endpoint, absent for a duplex one.
    direction: Option<&'static str>,
}

/// platforms.md:72: an explicit kind requests exact semantics on this target.
/// windows-pipe is taken verbatim; a foreign explicit kind is refused by name
/// and never reinterpreted as this worker's private duplex pipe.
fn resolve_endpoint(
    pipe: &PipeShared,
    value: &Value,
) -> std::result::Result<ResolvedEndpoint, (String, String)> {
    let endpoint = value.get("endpoint").ok_or_else(|| {
        (
            "ARGUMENT_INVALID".to_owned(),
            "endpoint is required".to_owned(),
        )
    })?;
    let kind = text(endpoint, "kind").unwrap_or("");
    match kind {
        "windows-pipe" => {
            let path = text(endpoint, "path")
                .ok_or_else(|| ("ARGUMENT_INVALID".to_owned(), "path is required".to_owned()))?;
            validate_user_pipe_name(path).map_err(|error| {
                (
                    map_core_error(error.code()).to_owned(),
                    map_core_message(&error),
                )
            })?;
            Ok(ResolvedEndpoint {
                kind: "windows-pipe",
                path: path.to_owned(),
                direction: None,
            })
        }
        "local" => {
            let label = text(endpoint, "name")
                .ok_or_else(|| ("ARGUMENT_INVALID".to_owned(), "name is required".to_owned()))?;
            if label.is_empty() || label.len() > 200 || label.contains('\0') {
                return Err((
                    "ARGUMENT_INVALID".to_owned(),
                    "invalid local label".to_owned(),
                ));
            }
            let mut labels = pipe.labels.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(existing) = labels.get(label) {
                return Ok(ResolvedEndpoint {
                    kind: "windows-pipe",
                    path: existing.clone(),
                    direction: None,
                });
            }
            if labels.len() >= MAX_LABELS {
                return Err((
                    "CAPACITY_EXCEEDED".to_owned(),
                    "the worker local-label table is full".to_owned(),
                ));
            }
            let token = local_token()?;
            // platforms.md:61/71: the private OS-native duplex on this target is
            // a byte-mode named pipe, and its name is not client syntax.
            let name = format!(r"\\.\pipe\node-repl-local-{token}");
            labels.insert(label.to_owned(), name.clone());
            Ok(ResolvedEndpoint {
                kind: "windows-pipe",
                path: name,
                direction: None,
            })
        }
        // api.md:422: the one-way form names its direction; the path is the
        // Windows pipe name this worker owns (platforms.md:45/62).
        "fifo" => {
            let path = text(endpoint, "path")
                .ok_or_else(|| ("ARGUMENT_INVALID".to_owned(), "path is required".to_owned()))?;
            validate_user_pipe_name(path).map_err(|error| {
                (
                    map_core_error(error.code()).to_owned(),
                    map_core_message(&error),
                )
            })?;
            let direction = match text(endpoint, "direction") {
                Some("read") => "read",
                Some("write") => "write",
                Some(_) => {
                    return Err((
                        "ARGUMENT_INVALID".to_owned(),
                        "the one-way direction must be read or write".to_owned(),
                    ))
                }
                None => {
                    return Err((
                        "ARGUMENT_INVALID".to_owned(),
                        "a one-way endpoint requires a direction".to_owned(),
                    ))
                }
            };
            Ok(ResolvedEndpoint {
                kind: "fifo",
                path: path.to_owned(),
                direction: Some(direction),
            })
        }
        _ => Err((
            "ENDPOINT_UNSUPPORTED".to_owned(),
            format!("the {kind} endpoint kind is not provided by this worker"),
        )),
    }
}

/// The local-label token is 128 bits of system randomness, exactly as the
/// reference transport's own tokens: nothing a label hashes to can be
/// precomputed by another principal, so neither the listen path nor a
/// retrying connect can be squatted by a pre-created pipe name.
fn local_token() -> std::result::Result<String, (String, String)> {
    ownership_core::random_token().map_err(|error| {
        (
            map_core_error(error.code()).to_owned(),
            map_core_message(&error),
        )
    })
}

fn reply_direct(wire: &dyn Wire, ack: Value) {
    let _ = wire.status(&ack);
}

fn finish(pipe: &PipeShared, wire: &dyn Wire, request_id: &str, ack: Value) {
    let mut ledger = pipe.ledger.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(record) = ledger.records.get_mut(request_id) {
        record.ack = Some(ack.clone());
    }
    drop(ledger);
    let _ = wire.status(&ack);
}

/// Control-thread entry point. No native effect happens here.
pub fn dispatch(shared: &Arc<Shared>, value: &Value) -> Result<()> {
    let wire = SharedWire(Arc::clone(shared));
    dispatch_with(&shared.pipe, shared.epoch, &wire, value)
}

pub fn dispatch_with(
    pipe: &Arc<PipeShared>,
    epoch: u64,
    wire: &dyn Wire,
    value: &Value,
) -> Result<()> {
    let kind = match text(value, "kind").unwrap_or("") {
        "pipe-listen" => CommandKind::Listen,
        "pipe-accept" => CommandKind::Accept,
        "pipe-connect" => CommandKind::Connect,
        "pipe-connection-close" => CommandKind::ConnectionClose,
        "pipe-listener-close" => CommandKind::ListenerClose,
        "pipe-cancel" => CommandKind::Cancel,
        other => {
            let _ = wire.error(
                "PROTOCOL_VIOLATION",
                &format!("unknown pipe status kind {other}"),
                None,
            );
            return Err(format!("unknown pipe status kind {other}"));
        }
    };
    let Some(request_id) = bounded_id(value, "requestId") else {
        reply_direct(
            wire,
            failure_ack(
                kind,
                epoch,
                "",
                text(value, "endpointId").unwrap_or(""),
                "ARGUMENT_INVALID",
                "requestId is required",
            ),
        );
        return Ok(());
    };
    let endpoint_id = bounded_id(value, "endpointId").unwrap_or_default();
    let mut resolved = value.clone();
    if matches!(kind, CommandKind::Listen | CommandKind::Connect) {
        match resolve_endpoint(pipe, value) {
            Ok(target) => {
                // api.md:422: the one-way form carries its own direction.
                resolved["endpoint"] = match target.direction {
                    Some(direction) => {
                        json!({ "kind": target.kind, "path": target.path, "direction": direction })
                    }
                    None => json!({ "kind": target.kind, "path": target.path }),
                };
            }
            Err((code, message)) => {
                reply_direct(
                    wire,
                    failure_ack(kind, epoch, &request_id, &endpoint_id, &code, &message),
                );
                return Ok(());
            }
        }
    } else if kind == CommandKind::Cancel && bounded_id(value, "targetRequestId").is_none() {
        {
            reply_direct(
                wire,
                failure_ack(
                    kind,
                    epoch,
                    &request_id,
                    &endpoint_id,
                    "ARGUMENT_INVALID",
                    "targetRequestId is required",
                ),
            );
            return Ok(());
        }
    }
    if kind == CommandKind::Cancel {
        let target = bounded_id(value, "targetRequestId").unwrap_or_default();
        let cancelled = pipe.request_cancel(&target);
        let mut ack = ack_base(kind, epoch, &request_id, &endpoint_id);
        ack["targetRequestId"] = json!(target);
        ack["cancelled"] = json!(cancelled);
        reply_direct(wire, ack);
        return Ok(());
    }
    let canonical_request = canonical(&resolved);
    {
        let mut ledger = pipe.ledger.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(record) = ledger.records.get_mut(&request_id) {
            if record.canonical != canonical_request {
                drop(ledger);
                reply_direct(
                    wire,
                    failure_ack(
                        kind,
                        epoch,
                        &request_id,
                        &endpoint_id,
                        "REQUEST_CONFLICT",
                        "the request ID was used with different arguments",
                    ),
                );
                return Ok(());
            }
            if let Some(ack) = record.ack.clone() {
                drop(ledger);
                reply_direct(wire, ack);
            }
            return Ok(());
        }
        if ledger.records.len() >= MAX_REQUESTS {
            let mut evicted = false;
            while let Some(oldest) = ledger.order.pop_front() {
                if ledger
                    .records
                    .get(&oldest)
                    .is_some_and(|record| record.ack.is_some() && !record.pinned)
                {
                    ledger.records.remove(&oldest);
                    evicted = true;
                    break;
                }
            }
            if !evicted {
                drop(ledger);
                reply_direct(
                    wire,
                    failure_ack(
                        kind,
                        epoch,
                        &request_id,
                        &endpoint_id,
                        "CAPACITY_EXCEEDED",
                        "the pipe request ledger is full",
                    ),
                );
                return Ok(());
            }
        }
        ledger.records.insert(
            request_id.clone(),
            LedgerRecord {
                canonical: canonical_request,
                ack: None,
                pinned: false,
            },
        );
        ledger.order.push_back(request_id.clone());
    }
    if matches!(
        kind,
        CommandKind::ConnectionClose | CommandKind::ListenerClose
    ) && number(&resolved, "drainDeadlineNativeMs").is_none()
    {
        resolved["drainDeadlineNativeMs"] = json!(pipe.now().saturating_add(5_000));
    }
    let mut queue = pipe.queue.lock().unwrap_or_else(|p| p.into_inner());
    if queue.len() >= MAX_QUEUE {
        drop(queue);
        let mut ledger = pipe.ledger.lock().unwrap_or_else(|p| p.into_inner());
        ledger.records.remove(&request_id);
        drop(ledger);
        reply_direct(
            wire,
            failure_ack(
                kind,
                epoch,
                &request_id,
                &endpoint_id,
                "CAPACITY_EXCEEDED",
                "the pipe service queue is full",
            ),
        );
        return Ok(());
    }
    queue.push_back(Command {
        kind,
        value: resolved,
    });
    drop(queue);
    pipe.cv.notify_all();
    Ok(())
}

impl PipeShared {
    fn now(&self) -> u64 {
        ownership_core::monotonic_millis()
    }
}

pub struct Context {
    pub pipe: Arc<PipeShared>,
    pub wire: Arc<dyn Wire>,
    pub next_stream: Arc<AtomicU64>,
    pub shutdown: Arc<AtomicBool>,
}

fn write_terminal_frame(writer: &Arc<Shared>, frame: TerminalFrame) -> bool {
    let length = (super::HEADER_LEN + frame.payload.bytes().len()) as u64;
    let written = {
        let mut data = writer.data_writer.lock().unwrap_or_else(|p| p.into_inner());
        super::write_all(&mut data, &frame.header.encode()).is_ok()
            && super::write_all(&mut data, frame.payload.bytes()).is_ok()
    };
    writer.pipe.terminal_done(length);
    let _ = frame.ret.send(frame.payload);
    if !written {
        writer.pipe.close_data();
        writer.shutdown.store(true, Ordering::SeqCst);
    }
    written
}

fn write_byte_frame(writer: &Arc<Shared>, frame: Vec<u8>) -> bool {
    let length = frame.len() as u64;
    let written = {
        let mut data = writer.data_writer.lock().unwrap_or_else(|p| p.into_inner());
        super::write_all(&mut data, &frame).is_ok()
    };
    writer.pipe.frame_done(length);
    if !written {
        writer.pipe.close_data();
        writer.shutdown.store(true, Ordering::SeqCst);
    }
    written
}

/// Spawns the single pipe service thread.
pub fn spawn(shared: &Arc<Shared>) -> std::io::Result<()> {
    let context = Arc::new(Context {
        pipe: Arc::clone(&shared.pipe),
        wire: Arc::new(SharedWire(Arc::clone(shared))),
        next_stream: Arc::clone(&shared.next_stream),
        shutdown: Arc::clone(&shared.shutdown),
    });
    let writer = Arc::clone(shared);
    std::thread::Builder::new()
        .name("node-repl-worker-pipe-data".to_owned())
        .spawn(move || {
            let mut terminal_turn = true;
            'writer: loop {
                let mut served = false;
                if terminal_turn {
                    if let Some(frame) = writer.pipe.take_terminal() {
                        if !write_terminal_frame(&writer, frame) {
                            break 'writer;
                        }
                        served = true;
                    }
                }
                if !served {
                    if let Some(frame) = writer.pipe.take_frame_now() {
                        if !write_byte_frame(&writer, frame) {
                            break 'writer;
                        }
                        served = true;
                    }
                }
                if !served {
                    if let Some(frame) = writer.pipe.take_terminal() {
                        if !write_terminal_frame(&writer, frame) {
                            break 'writer;
                        }
                        served = true;
                    }
                }
                if !served {
                    match writer.pipe.wait_for_data(&writer.shutdown) {
                        DataWait::Frame(frame) => {
                            if !write_byte_frame(&writer, frame) {
                                break 'writer;
                            }
                        }
                        // Idle is not closure: re-arbitrate the typed queue.
                        DataWait::Idle => {}
                        DataWait::Closed => break 'writer,
                    }
                }
                terminal_turn = !terminal_turn;
            }
            writer.pipe.close_data();
        })
        .map_err(std::io::Error::other)?;
    std::thread::Builder::new()
        .name("node-repl-worker-pipes".to_owned())
        .spawn(move || serve(context))
        .map(|_| ())
}

fn serve(ctx: Arc<Context>) {
    let mut state = ServiceState::default();
    loop {
        if ctx.shutdown.load(Ordering::SeqCst) {
            break;
        }
        let commands = {
            let mut queue = ctx.pipe.queue.lock().unwrap_or_else(|p| p.into_inner());
            let mut batch = Vec::new();
            for _ in 0..32 {
                match queue.pop_front() {
                    Some(command) => batch.push(command),
                    None => break,
                }
            }
            batch
        };
        let had_commands = !commands.is_empty();
        for command in commands {
            state.handle(&ctx, command);
        }
        let worked = state.step(&ctx);
        if !had_commands && !worked {
            std::thread::sleep(PIPE_TICK);
        }
    }
    state.teardown(&ctx);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Discard {
    direction: Direction,
    start: u64,
    end: u64,
}

struct Awaiting {
    offset: u64,
    bytes: Vec<u8>,
    sent_at: u64,
    sent: bool,
}

struct CloseState {
    request_id: String,
    direction: Option<Direction>,
    deadline_ms: u64,
}

struct ListenerState {
    listener: UserPipeListener,
    listener_id: String,
    request_id: String,
}

struct ClosingListener {
    listener: UserPipeListener,
    request_id: String,
    listener_id: String,
    deadline_ms: u64,
    pending_ids: Vec<Value>,
    closed_undelivered: usize,
}

struct ConnectionState {
    conn: Option<UserPipeConnection>,
    number: u64,
    endpoint_id: String,
    /// The single direction a one-way connection serves; `None` is duplex.
    direction: Option<Direction>,
    pair: Arc<StreamPair>,
    out_closed: bool,
    in_closed: bool,
    awaiting: Option<Awaiting>,
    write_chunk: Option<Vec<u8>>,
    read_started: bool,
    eof_sent: bool,
    last_accepted: u64,
    last_written: u64,
    last_discarded: Vec<Discard>,
    last_pending: bool,
    discarded: Vec<Discard>,
    close: Option<CloseState>,
    failure: Option<String>,
}

#[derive(Default)]
struct ServiceState {
    listeners: HashMap<String, ListenerState>,
    closing_listeners: HashMap<String, ClosingListener>,
    connections: HashMap<String, ConnectionState>,
    pending: HashMap<String, PendingState>,
    pending_rotation: usize,
    listener_rotation: usize,
    connection_rotation: usize,
}

struct PendingState {
    kind: PendingKind,
    /// Set only for a one-way endpoint: the one direction it serves.
    one_way: Option<OneWay>,
    token: CancelToken,
    deadline_ms: u64,
    endpoint_id: String,
    listener_id: Option<String>,
    request_id: String,
    terminal: bool,
}

/// A resolved one-way endpoint: one direction and the path its ack reports.
#[derive(Debug, Clone)]
struct OneWay {
    /// The direction this worker serves: `Out` reads the pipe, `In` writes it.
    direction: Direction,
    path: String,
}

impl OneWay {
    /// The access a server instance needs: `Out` reads the handle, `In` writes it.
    fn listener_access(&self) -> PipeAccess {
        match self.direction {
            Direction::Out => PipeAccess::Inbound,
            Direction::In => PipeAccess::Outbound,
        }
    }

    /// The access this worker needs as a client, which is the peer's mirror.
    fn client_access(&self) -> PipeAccess {
        match self.direction {
            Direction::Out => PipeAccess::Outbound,
            Direction::In => PipeAccess::Inbound,
        }
    }

    /// The request-side name of this direction (api.md:422).
    fn label(&self) -> &'static str {
        match self.direction {
            Direction::Out => "read",
            Direction::In => "write",
        }
    }
}

enum PendingKind {
    Accept {
        listener_endpoint: String,
    },
    Connect {
        connector: UserPipeConnector,
    },
    /// A one-way open: a listener waiting for its single client, or a
    /// connector dialing one. The listener or connector drops with the state.
    OneWay {
        ack_kind: CommandKind,
        connector: Option<UserPipeConnector>,
        listener: Option<Box<UserPipeListener>>,
    },
}

/// The one-way form of a resolved endpoint, if it is one.
fn one_way_of(endpoint: &Value) -> Option<OneWay> {
    if text(endpoint, "kind") != Some("fifo") {
        return None;
    }
    // `resolve_endpoint` admits a fifo only with a direction.
    let direction = match text(endpoint, "direction") {
        Some("read") => Direction::Out,
        Some("write") => Direction::In,
        _ => return None,
    };
    Some(OneWay {
        direction,
        path: text(endpoint, "path").unwrap_or("").to_owned(),
    })
}

impl ServiceState {
    fn handle(&mut self, ctx: &Context, command: Command) {
        match command.kind {
            CommandKind::Listen => self.listen(ctx, &command.value),
            CommandKind::Accept => self.accept(ctx, &command.value),
            CommandKind::Connect => self.connect(ctx, &command.value),
            CommandKind::ConnectionClose => self.connection_close(ctx, &command.value),
            CommandKind::ListenerClose => self.listener_close(ctx, &command.value),
            CommandKind::Cancel => {}
        }
    }

    fn listen(&mut self, ctx: &Context, value: &Value) {
        let request_id = text(value, "requestId").unwrap_or("").to_owned();
        let endpoint_id = text(value, "endpointId").unwrap_or("").to_owned();
        let listener_id = match text(value, "listenerId") {
            Some(id) if !id.is_empty() => id.to_owned(),
            _ => {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::Listen,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        "ARGUMENT_INVALID",
                        "listenerId is required",
                    ),
                );
                return;
            }
        };
        let max_connections = match number(value, "maxConnections") {
            Some(max) if max > 0 && max <= 254 => max as u32,
            None => 16,
            _ => {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::Listen,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        "ARGUMENT_INVALID",
                        "maxConnections must be between 1 and 254",
                    ),
                );
                return;
            }
        };
        if self.listeners.contains_key(&endpoint_id) {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Listen,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "REQUEST_CONFLICT",
                    "the endpoint ID is already in use",
                ),
            );
            return;
        }
        if self.listeners.len() >= MAX_LISTENERS {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Listen,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "CAPACITY_EXCEEDED",
                    "the worker listener table is full",
                ),
            );
            return;
        }
        let endpoint = value.get("endpoint").unwrap_or(&Value::Null);
        let path = text(endpoint, "path").unwrap_or("");
        // The resolved kind is the one admission accepted, never an assumption.
        let resolved_kind = text(endpoint, "kind").unwrap_or("windows-pipe");
        if let Some(one_way) = one_way_of(endpoint) {
            // A one-way listen creates the endpoint and yields its single
            // connection: exactly one instance, accepted before the deadline.
            let Some(deadline_ms) = number(value, "deadlineNativeMs") else {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::Listen,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        "ARGUMENT_INVALID",
                        "deadlineNativeMs is required",
                    ),
                );
                return;
            };
            let options = PipeListenerOptions {
                max_instances: 1,
                access: one_way.listener_access(),
                ..PipeListenerOptions::default()
            };
            match UserPipeListener::create(path, options) {
                Ok(listener) => {
                    ctx.pipe.pin(&request_id);
                    self.pending.insert(
                        request_id.clone(),
                        PendingState {
                            kind: PendingKind::OneWay {
                                ack_kind: CommandKind::Listen,
                                connector: None,
                                listener: Some(Box::new(listener)),
                            },
                            one_way: Some(one_way),
                            token: CancelToken::new(),
                            deadline_ms,
                            endpoint_id,
                            listener_id: Some(listener_id),
                            request_id,
                            terminal: false,
                        },
                    );
                }
                Err(error) => {
                    finish(
                        &ctx.pipe,
                        ctx.wire.as_ref(),
                        &request_id,
                        failure_ack(
                            CommandKind::Listen,
                            ctx.wire.epoch(),
                            &request_id,
                            &endpoint_id,
                            map_core_error(error.code()),
                            &map_core_message(&error),
                        ),
                    );
                }
            }
            return;
        }
        let options = PipeListenerOptions {
            max_instances: max_connections,
            ..PipeListenerOptions::default()
        };
        match UserPipeListener::create(path, options) {
            Ok(listener) => {
                let mut ack = ack_base(
                    CommandKind::Listen,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                );
                ack["listenerId"] = json!(listener_id);
                ack["accepted"] = json!(true);
                ack["resolved"] = json!({"kind": resolved_kind, "path": path});
                ctx.pipe.pin(&request_id);
                self.listeners.insert(
                    endpoint_id.clone(),
                    ListenerState {
                        listener,
                        listener_id,
                        request_id: request_id.clone(),
                    },
                );
                finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            }
            Err(error) => {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::Listen,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        map_core_error(error.code()),
                        &map_core_message(&error),
                    ),
                );
            }
        }
    }

    fn accept(&mut self, ctx: &Context, value: &Value) {
        let request_id = text(value, "requestId").unwrap_or("").to_owned();
        let endpoint_id = text(value, "endpointId").unwrap_or("").to_owned();
        let listener_id = text(value, "listenerId").unwrap_or("").to_owned();
        let Some(deadline_ms) = number(value, "deadlineNativeMs") else {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Accept,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "ARGUMENT_INVALID",
                    "deadlineNativeMs is required",
                ),
            );
            return;
        };
        let Some(listener) = self
            .listeners
            .values()
            .find(|entry| entry.listener_id == listener_id)
            .map(|_| listener_id.clone())
        else {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Accept,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "ENDPOINT_CLOSED",
                    "the listener is not open",
                ),
            );
            return;
        };
        if self.pending.len() >= MAX_CONNECTIONS {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Accept,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "CAPACITY_EXCEEDED",
                    "the worker pending table is full",
                ),
            );
            return;
        }
        let listener_endpoint = self
            .listeners
            .iter()
            .find(|(_, entry)| entry.listener_id == listener)
            .map(|(endpoint, _)| endpoint.clone())
            .unwrap_or_default();
        self.pending.insert(
            request_id.clone(),
            PendingState {
                kind: PendingKind::Accept { listener_endpoint },
                one_way: None,
                token: CancelToken::new(),
                deadline_ms,
                endpoint_id,
                listener_id: Some(listener),
                request_id,
                terminal: false,
            },
        );
    }

    fn connect(&mut self, ctx: &Context, value: &Value) {
        let request_id = text(value, "requestId").unwrap_or("").to_owned();
        let endpoint_id = text(value, "endpointId").unwrap_or("").to_owned();
        let Some(deadline_ms) = number(value, "deadlineNativeMs") else {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Connect,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "ARGUMENT_INVALID",
                    "deadlineNativeMs is required",
                ),
            );
            return;
        };
        if self.pending.len() >= MAX_CONNECTIONS {
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::Connect,
                    ctx.wire.epoch(),
                    &request_id,
                    &endpoint_id,
                    "CAPACITY_EXCEEDED",
                    "the worker pending table is full",
                ),
            );
            return;
        }
        let endpoint = value.get("endpoint").unwrap_or(&Value::Null);
        let path = text(endpoint, "path").unwrap_or("");
        let one_way = one_way_of(endpoint);
        let connector = match match &one_way {
            Some(one_way) => UserPipeConnector::new_with_access(path, one_way.client_access()),
            None => UserPipeConnector::new(path),
        } {
            Ok(connector) => connector,
            Err(error) => {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::Connect,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        map_core_error(error.code()),
                        &map_core_message(&error),
                    ),
                );
                return;
            }
        };
        let kind = if one_way.is_some() {
            PendingKind::OneWay {
                ack_kind: CommandKind::Connect,
                connector: Some(connector),
                listener: None,
            }
        } else {
            PendingKind::Connect { connector }
        };
        self.pending.insert(
            request_id.clone(),
            PendingState {
                kind,
                one_way,
                token: CancelToken::new(),
                deadline_ms,
                endpoint_id,
                listener_id: None,
                request_id,
                terminal: false,
            },
        );
    }

    fn connection_close(&mut self, ctx: &Context, value: &Value) {
        let endpoint_id = text(value, "endpointId").unwrap_or("").to_owned();
        let request_id = text(value, "requestId").unwrap_or("").to_owned();
        let epoch = ctx.wire.epoch();
        if !self.connections.contains_key(&endpoint_id) {
            let mut ack = ack_base(
                CommandKind::ConnectionClose,
                epoch,
                &request_id,
                &endpoint_id,
            );
            ack["accepted"] = json!(true);
            ack["closed"] = json!(true);
            ack["closedDirections"] = json!([]);
            ack["disposition"] = json!("drained");
            ack["discarded"] = json!([]);
            ack["finalOffsetOut"] = json!(0);
            ack["pendingOut"] = json!(false);
            ack["cleanup"] = json!({"complete": true, "certainty": "proved", "pending": []});
            finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            return;
        }
        let entry = self.connections.get_mut(&endpoint_id).expect("connection");
        if let Some(stream) = number(value, "streamNumber") {
            if stream != entry.number {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::ConnectionClose,
                        ctx.wire.epoch(),
                        &request_id,
                        &endpoint_id,
                        "ARGUMENT_INVALID",
                        "streamNumber does not belong to this endpoint",
                    ),
                );
                return;
            }
        }
        if entry.close.is_some() {
            let mut ack = ack_base(
                CommandKind::ConnectionClose,
                epoch,
                &request_id,
                &endpoint_id,
            );
            ack["accepted"] = json!(true);
            ack["closed"] = json!(false);
            ack["closedDirections"] = json!([]);
            ack["disposition"] = json!("drained");
            ack["discarded"] = json!([]);
            ack["finalOffsetOut"] = json!(entry.pair.out.sent_offset.load(Ordering::SeqCst));
            ack["pendingOut"] = json!(entry.awaiting.is_some());
            ack["cleanup"] = json!({"complete": false, "certainty": "uncertain", "pending": ["close-in-flight"]});
            finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            return;
        }
        let direction = match text(value, "direction") {
            Some("in") => Some(Direction::In),
            Some("out") => Some(Direction::Out),
            None => None,
            Some(_) => {
                finish(
                    &ctx.pipe,
                    ctx.wire.as_ref(),
                    &request_id,
                    failure_ack(
                        CommandKind::ConnectionClose,
                        epoch,
                        &request_id,
                        &endpoint_id,
                        "ARGUMENT_INVALID",
                        "direction must be in or out",
                    ),
                );
                return;
            }
        };
        if direction.is_some() && entry.direction.is_some() {
            // A one-way endpoint has no opposite direction to keep; only the
            // whole close is meaningful (api.md:422, transport.md:229).
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &request_id,
                failure_ack(
                    CommandKind::ConnectionClose,
                    epoch,
                    &request_id,
                    &endpoint_id,
                    "PROTOCOL_VIOLATION",
                    "a one-way endpoint closes wholly, never by direction",
                ),
            );
            return;
        }
        let deadline_ms = number(value, "drainDeadlineNativeMs")
            .unwrap_or_else(|| ctx.wire.now().saturating_add(5_000));
        if direction.is_none() || direction == Some(Direction::In) {
            let requested = number(value, "finalOffsetIn")
                .unwrap_or_else(|| entry.pair.inbound.accepted.load(Ordering::SeqCst));
            ctx.pipe.set_fence(&entry.pair, requested);
        }
        entry.close = Some(CloseState {
            request_id,
            direction,
            deadline_ms,
        });
    }

    fn listener_close(&mut self, ctx: &Context, value: &Value) {
        let request_id = text(value, "requestId").unwrap_or("").to_owned();
        let endpoint_id = text(value, "endpointId").unwrap_or("").to_owned();
        let listener_id = text(value, "listenerId").unwrap_or("").to_owned();
        let epoch = ctx.wire.epoch();
        if self.closing_listeners.contains_key(&endpoint_id) {
            let mut ack = ack_base(CommandKind::ListenerClose, epoch, &request_id, &endpoint_id);
            ack["listenerId"] = json!(listener_id);
            ack["accepted"] = json!(true);
            ack["closed"] = json!(false);
            ack["pendingAccepts"] = json!([]);
            ack["closedUndelivered"] = json!(0);
            ack["cleanup"] = json!({"complete": false, "certainty": "uncertain", "pending": ["listener-close-in-flight"]});
            finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            return;
        }
        let Some(listener) = self.listeners.remove(&endpoint_id) else {
            let mut ack = ack_base(CommandKind::ListenerClose, epoch, &request_id, &endpoint_id);
            ack["listenerId"] = json!(listener_id);
            ack["accepted"] = json!(true);
            ack["closed"] = json!(true);
            ack["pendingAccepts"] = json!([]);
            ack["closedUndelivered"] = json!(0);
            ack["cleanup"] = json!({"complete": true, "certainty": "proved", "pending": []});
            finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            return;
        };
        let mut pending_ids = Vec::new();
        for (id, pending) in self.pending.iter_mut() {
            if pending.listener_id.as_deref() == Some(&listener.listener_id) {
                pending.token.cancel();
                pending.terminal = true;
                pending_ids.push(json!(id));
            }
        }
        let deadline_ms = number(value, "drainDeadlineNativeMs")
            .unwrap_or_else(|| ctx.wire.now().saturating_add(5_000));
        self.closing_listeners.insert(
            endpoint_id,
            ClosingListener {
                listener: listener.listener,
                request_id,
                listener_id: listener.listener_id,
                deadline_ms,
                pending_ids,
                closed_undelivered: 0,
            },
        );
    }

    fn step(&mut self, ctx: &Context) -> bool {
        let mut worked = false;
        ctx.pipe.sync_active(self.pending.keys());
        for target in ctx.pipe.take_cancels() {
            if let Some(pending) = self.pending.get_mut(&target) {
                if !pending.terminal {
                    pending.token.cancel();
                }
            }
            worked = true;
        }
        let pending_ids: Vec<String> = self.pending.keys().cloned().collect();
        for id in Self::rotate(&pending_ids, &mut self.pending_rotation, PENDING_BATCH) {
            worked |= self.step_pending(ctx, &id);
        }
        let listener_ids: Vec<String> = self.closing_listeners.keys().cloned().collect();
        for id in Self::rotate(&listener_ids, &mut self.listener_rotation, LISTENER_BATCH) {
            worked |= self.step_closing_listener(ctx, &id);
        }
        let connection_ids: Vec<String> = self.connections.keys().cloned().collect();
        for id in Self::rotate(
            &connection_ids,
            &mut self.connection_rotation,
            CONNECTION_BATCH,
        ) {
            worked |= self.step_connection(ctx, &id);
        }
        worked
    }

    /// Contiguous ring slice of at most the limit, starting at the cursor.
    fn rotate(ids: &[String], cursor: &mut usize, limit: usize) -> Vec<String> {
        if ids.is_empty() {
            *cursor = 0;
            return Vec::new();
        }
        let start = *cursor % ids.len();
        let take = limit.min(ids.len());
        let batch = (0..take)
            .map(|index| ids[(start + index) % ids.len()].clone())
            .collect();
        *cursor = start + take;
        batch
    }

    fn step_closing_listener(&mut self, ctx: &Context, endpoint_id: &str) -> bool {
        let now = ctx.wire.now();
        let Some(closing) = self.closing_listeners.get_mut(endpoint_id) else {
            return false;
        };
        let epoch = ctx.wire.epoch();
        let observation = closing.listener.close(now);
        closing.closed_undelivered += observation.pending_connections.len();
        if !observation.closed && now < closing.deadline_ms {
            return true;
        }
        let still_open = !observation.closed;
        let request_id = closing.request_id.clone();
        let listener_id = closing.listener_id.clone();
        let mut ack = ack_base(CommandKind::ListenerClose, epoch, &request_id, endpoint_id);
        ack["listenerId"] = json!(listener_id);
        ack["accepted"] = json!(true);
        ack["closed"] = json!(observation.closed);
        ack["pendingAccepts"] = json!(closing.pending_ids.clone());
        ack["closedUndelivered"] = json!(closing.closed_undelivered);
        ack["cleanup"] = json!({
            "complete": observation.cleanup.complete,
            "certainty": match observation.cleanup.certainty {
                ownership_core::Certainty::Proved => "proved",
                ownership_core::Certainty::Uncertain => "uncertain",
                ownership_core::Certainty::Pending => "pending",
            },
            "pending": observation.cleanup.pending,
        });
        if !still_open {
            self.closing_listeners.remove(endpoint_id);
            ctx.pipe.unpin(&request_id);
        }
        finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
        true
    }

    fn step_pending(&mut self, ctx: &Context, id: &str) -> bool {
        let now = ctx.wire.now();
        let epoch = ctx.wire.epoch();
        let Some(mut pending) = self.pending.remove(id) else {
            return false;
        };
        if pending.terminal {
            match &mut pending.kind {
                PendingKind::Accept { listener_endpoint } => {
                    let Some(listener) = self.listeners.get_mut(listener_endpoint) else {
                        return true;
                    };
                    // Terminal cleanup uses a short observation slice; any
                    // connection it obtains is dropped and never published.
                    match listener.listener.accept(now + 1, &pending.token) {
                        Ok(AcceptPoll::Pending) => {
                            self.pending.insert(id.to_owned(), pending);
                        }
                        Ok(AcceptPoll::Connected(connection)) => {
                            drop(connection);
                        }
                        Ok(_) | Err(_) => {}
                    }
                }
                PendingKind::Connect { connector } => match connector.poll(now + 1, &pending.token)
                {
                    Ok(ConnectPoll::Pending) => {
                        self.pending.insert(id.to_owned(), pending);
                    }
                    Ok(ConnectPoll::Connected(connection)) => {
                        drop(connection);
                    }
                    Err(_) => {}
                },
                PendingKind::OneWay {
                    connector,
                    listener,
                    ..
                } => {
                    // Settle the cancelled attempt exactly once; the
                    // connection it produced is never published.
                    if let Some(connector) = connector.as_mut() {
                        match connector.poll(now + 1, &pending.token) {
                            Ok(ConnectPoll::Pending) => {
                                self.pending.insert(id.to_owned(), pending);
                            }
                            Ok(ConnectPoll::Connected(connection)) => {
                                drop(connection);
                            }
                            Err(_) => {}
                        }
                    } else if let Some(listener) = listener.as_mut() {
                        match listener.accept(now + 1, &pending.token) {
                            Ok(AcceptPoll::Pending) => {
                                self.pending.insert(id.to_owned(), pending);
                            }
                            Ok(AcceptPoll::Connected(connection)) => {
                                drop(connection);
                            }
                            Ok(_) | Err(_) => {}
                        }
                    }
                }
            }
            return true;
        }
        match &mut pending.kind {
            PendingKind::Accept { listener_endpoint } => {
                let listener_endpoint = listener_endpoint.clone();
                let Some(listener) = self.listeners.get_mut(&listener_endpoint) else {
                    finish(
                        &ctx.pipe,
                        ctx.wire.as_ref(),
                        id,
                        failure_ack(
                            CommandKind::Accept,
                            epoch,
                            id,
                            &pending.endpoint_id,
                            "ENDPOINT_CLOSED",
                            "the listener closed",
                        ),
                    );
                    return true;
                };
                // Expire before observing so a completed undelivered peer stays
                // owned by the listener for a later accept.
                if now >= pending.deadline_ms {
                    pending.token.cancel();
                    let ack = retryable_failure_ack(
                        CommandKind::Accept,
                        epoch,
                        id,
                        &pending.endpoint_id,
                        "DEADLINE_EXPIRED",
                        "the pipe request deadline elapsed",
                    );
                    finish(&ctx.pipe, ctx.wire.as_ref(), id, ack);
                    pending.terminal = true;
                    self.pending.insert(id.to_owned(), pending);
                    return true;
                }
                // Cooperative observation: at most one millisecond, still
                // capped by the real request deadline. One ownership decision
                // runs while the listener still owns the completed instance;
                // a deliver commits publish without another destructive check.
                let observe = pending.deadline_ms.min(now.saturating_add(1));
                let deadline_ms = pending.deadline_ms;
                let token = pending.token.clone();
                let wire = Arc::clone(&ctx.wire);
                let table_full = self.connections.len() >= connection_cap();
                match listener.listener.accept_with_publish(observe, &token, || {
                    if table_full {
                        return PublishDecision::AtCapacity;
                    }
                    if token.is_cancelled() || wire.now() >= deadline_ms {
                        PublishDecision::KeepPending
                    } else {
                        PublishDecision::Deliver
                    }
                }) {
                    Ok(AcceptPoll::Connected(connection)) => {
                        self.publish_committed_connection(ctx, connection, &pending);
                        true
                    }
                    Ok(AcceptPoll::Pending) => {
                        let now = ctx.wire.now();
                        if now >= pending.deadline_ms {
                            pending.token.cancel();
                            let ack = retryable_failure_ack(
                                CommandKind::Accept,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                "DEADLINE_EXPIRED",
                                "the pipe request deadline elapsed",
                            );
                            finish(&ctx.pipe, ctx.wire.as_ref(), id, ack);
                            pending.terminal = true;
                            self.pending.insert(id.to_owned(), pending);
                            true
                        } else if pending.token.is_cancelled() {
                            // Keep observing until Cancelled so queued cancels
                            // drain before the held accept's real deadline.
                            self.pending.insert(id.to_owned(), pending);
                            true
                        } else {
                            self.pending.insert(id.to_owned(), pending);
                            false
                        }
                    }
                    Ok(AcceptPoll::AtCapacity) => {
                        let message = if table_full {
                            "the worker connection table is full"
                        } else {
                            "the listener connection limit is full"
                        };
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                CommandKind::Accept,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                "CAPACITY_EXCEEDED",
                                message,
                            ),
                        );
                        true
                    }
                    Ok(AcceptPoll::Cancelled) => {
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                CommandKind::Accept,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                "OPERATION_TERMINAL",
                                "the accept was cancelled",
                            ),
                        );
                        true
                    }
                    Ok(AcceptPoll::Closed) => {
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                CommandKind::Accept,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                "ENDPOINT_CLOSED",
                                "the listener closed",
                            ),
                        );
                        true
                    }
                    Err(error) => {
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                CommandKind::Accept,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                map_core_error(error.code()),
                                &map_core_message(&error),
                            ),
                        );
                        true
                    }
                }
            }
            PendingKind::Connect { connector } => {
                match connector.poll(pending.deadline_ms, &pending.token) {
                    Ok(ConnectPoll::Connected(connection)) => {
                        self.publish_connection(ctx, connection, &pending);
                        true
                    }
                    Ok(ConnectPoll::Pending) => {
                        let now = ctx.wire.now();
                        if now >= pending.deadline_ms {
                            let deadline_probe = CancelToken::new();
                            let ack = match connector.poll(pending.deadline_ms, &deadline_probe) {
                                Err(error) => failure_ack(
                                    CommandKind::Connect,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    map_core_error(error.code()),
                                    &map_core_message(&error),
                                ),
                                _ => failure_ack(
                                    CommandKind::Connect,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                ),
                            };
                            pending.token.cancel();
                            finish(&ctx.pipe, ctx.wire.as_ref(), id, ack);
                            pending.terminal = true;
                            self.pending.insert(id.to_owned(), pending);
                            true
                        } else {
                            let wake = connector.next_attempt_ms();
                            self.pending.insert(id.to_owned(), pending);
                            // No progress while waiting for a scheduled retry.
                            wake <= now
                        }
                    }
                    Err(error) => {
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                CommandKind::Connect,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                map_core_error(error.code()),
                                &map_core_message(&error),
                            ),
                        );
                        true
                    }
                }
            }
            PendingKind::OneWay {
                ack_kind,
                connector,
                listener,
            } => {
                let ack_kind = *ack_kind;
                let observe = pending.deadline_ms.min(now.saturating_add(1));
                let deadline_ms = pending.deadline_ms;
                let token = pending.token.clone();
                let wire = Arc::clone(&ctx.wire);
                let table_full = self.connections.len() >= connection_cap();
                if let Some(connector) = connector.as_mut() {
                    match connector.poll(pending.deadline_ms, &pending.token) {
                        Ok(ConnectPoll::Connected(connection)) => {
                            self.publish_connection(ctx, connection, &pending);
                            true
                        }
                        Ok(ConnectPoll::Pending) => {
                            let now = ctx.wire.now();
                            if now >= pending.deadline_ms {
                                pending.token.cancel();
                                let ack = failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                );
                                finish(&ctx.pipe, ctx.wire.as_ref(), id, ack);
                                pending.terminal = true;
                                self.pending.insert(id.to_owned(), pending);
                                true
                            } else {
                                let wake = connector.next_attempt_ms();
                                self.pending.insert(id.to_owned(), pending);
                                wake <= now
                            }
                        }
                        Err(error) => {
                            finish(
                                &ctx.pipe,
                                ctx.wire.as_ref(),
                                id,
                                failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    map_core_error(error.code()),
                                    &map_core_message(&error),
                                ),
                            );
                            true
                        }
                    }
                } else if let Some(mut owned_listener) = listener.take() {
                    match owned_listener.accept_with_publish(observe, &token, || {
                        if table_full {
                            return PublishDecision::AtCapacity;
                        }
                        if token.is_cancelled() || wire.now() >= deadline_ms {
                            PublishDecision::KeepPending
                        } else {
                            PublishDecision::Deliver
                        }
                    }) {
                        Ok(AcceptPoll::Connected(connection)) => {
                            // The one-way listener has delivered its only peer;
                            // dropping the empty listener is intentional.
                            drop(owned_listener);
                            self.publish_committed_connection(ctx, connection, &pending);
                            true
                        }
                        Ok(AcceptPoll::Pending) => {
                            *listener = Some(owned_listener);
                            let now = ctx.wire.now();
                            if now >= pending.deadline_ms {
                                pending.token.cancel();
                                let ack = failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                );
                                finish(&ctx.pipe, ctx.wire.as_ref(), id, ack);
                                pending.terminal = true;
                                self.pending.insert(id.to_owned(), pending);
                                true
                            } else {
                                self.pending.insert(id.to_owned(), pending);
                                false
                            }
                        }
                        Ok(AcceptPoll::AtCapacity) => {
                            // One-way listen owns the listener only in this
                            // pending request. CAPACITY_EXCEEDED settles it:
                            // there is no later accept surface for the peer
                            // (api.md one-way listen; RCV-08 identical retry is
                            // for retained successful accepts; DED-06 refused
                            // starts leave no partial record). Close explicitly
                            // so the name and peer are not leaked.
                            let message = if table_full {
                                "the worker connection table is full"
                            } else {
                                "the listener connection limit is full"
                            };
                            // Close before drop so the pipe name is released
                            // deterministically; Drop still runs if close needs
                            // another observation turn.
                            let _ = owned_listener.close(ctx.wire.now().saturating_add(100));
                            drop(owned_listener);
                            finish(
                                &ctx.pipe,
                                ctx.wire.as_ref(),
                                id,
                                failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "CAPACITY_EXCEEDED",
                                    message,
                                ),
                            );
                            true
                        }
                        Ok(AcceptPoll::Cancelled) => {
                            drop(owned_listener);
                            finish(
                                &ctx.pipe,
                                ctx.wire.as_ref(),
                                id,
                                failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "OPERATION_TERMINAL",
                                    "the accept was cancelled",
                                ),
                            );
                            true
                        }
                        Ok(AcceptPoll::Closed) => {
                            drop(owned_listener);
                            finish(
                                &ctx.pipe,
                                ctx.wire.as_ref(),
                                id,
                                failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    "ENDPOINT_CLOSED",
                                    "the listener closed",
                                ),
                            );
                            true
                        }
                        Err(error) => {
                            drop(owned_listener);
                            finish(
                                &ctx.pipe,
                                ctx.wire.as_ref(),
                                id,
                                failure_ack(
                                    ack_kind,
                                    epoch,
                                    id,
                                    &pending.endpoint_id,
                                    map_core_error(error.code()),
                                    &map_core_message(&error),
                                ),
                            );
                            true
                        }
                    }
                } else {
                    let now = ctx.wire.now();
                    if now >= pending.deadline_ms {
                        pending.token.cancel();
                        finish(
                            &ctx.pipe,
                            ctx.wire.as_ref(),
                            id,
                            failure_ack(
                                ack_kind,
                                epoch,
                                id,
                                &pending.endpoint_id,
                                "DEADLINE_EXPIRED",
                                "the pipe request deadline elapsed",
                            ),
                        );
                        pending.terminal = true;
                        self.pending.insert(id.to_owned(), pending);
                        true
                    } else {
                        self.pending.insert(id.to_owned(), pending);
                        false
                    }
                }
            }
        }
    }

    /// The command a pending state answers: its own kind, or the kind the
    /// one-way open was dispatched as.
    fn pending_ack_kind(pending: &PendingState) -> CommandKind {
        match &pending.kind {
            PendingKind::Accept { .. } => CommandKind::Accept,
            PendingKind::Connect { .. } => CommandKind::Connect,
            PendingKind::OneWay { ack_kind, .. } => *ack_kind,
        }
    }

    fn publish_connection(
        &mut self,
        ctx: &Context,
        connection: Box<UserPipeConnection>,
        pending: &PendingState,
    ) {
        // Connectors still apply a fresh deadline/cancel gate: CreateFileW can
        // finish after the caller's real deadline, and dropping that client
        // handle is the correct refusal (no listener peer to retain).
        let now = ctx.wire.now();
        if pending.token.is_cancelled() {
            drop(connection);
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &pending.request_id,
                failure_ack(
                    Self::pending_ack_kind(pending),
                    ctx.wire.epoch(),
                    &pending.request_id,
                    &pending.endpoint_id,
                    "OPERATION_TERMINAL",
                    "the pipe request was cancelled",
                ),
            );
            return;
        }
        if now >= pending.deadline_ms {
            drop(connection);
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &pending.request_id,
                failure_ack(
                    Self::pending_ack_kind(pending),
                    ctx.wire.epoch(),
                    &pending.request_id,
                    &pending.endpoint_id,
                    "DEADLINE_EXPIRED",
                    "the pipe request deadline elapsed",
                ),
            );
            return;
        }
        self.publish_committed_connection(ctx, connection, pending);
    }

    /// Listener handoff after the pre-detach ownership decision. No further
    /// deadline or cancellation sample may drop the peer here.
    fn publish_committed_connection(
        &mut self,
        ctx: &Context,
        connection: Box<UserPipeConnection>,
        pending: &PendingState,
    ) {
        let epoch = ctx.wire.epoch();
        let fail = |code: &str, message: &str| {
            failure_ack(
                Self::pending_ack_kind(pending),
                epoch,
                &pending.request_id,
                &pending.endpoint_id,
                code,
                message,
            )
        };
        if self.connections.len() >= connection_cap() {
            drop(connection);
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &pending.request_id,
                fail("CAPACITY_EXCEEDED", "the worker connection table is full"),
            );
            return;
        }
        let Some(number) = allocate_stream_number(&ctx.next_stream) else {
            drop(connection);
            finish(
                &ctx.pipe,
                ctx.wire.as_ref(),
                &pending.request_id,
                fail("STREAM_NUMBER_EXHAUSTED", "stream numbers are exhausted"),
            );
            return;
        };
        let peer = match connection.peer_pid() {
            Some(pid) => json!(format!("pid:{pid}")),
            None => Value::Null,
        };
        let out = Arc::new(PipeStream {
            number,
            out_credit: AtomicU64::new(OUT_CREDIT_INITIAL),
            in_credit: AtomicU64::new(IN_CREDIT_INITIAL),
            ack: Mutex::new(None),
            ack_cv: Condvar::new(),
            opened: AtomicBool::new(false),
            sent_offset: AtomicU64::new(0),
        });
        let inbound = Arc::new(PipeInbound {
            queue: Mutex::new(VecDeque::new()),
            accepted: AtomicU64::new(0),
            fence: Mutex::new(None),
            rejected: AtomicBool::new(false),
        });
        let pair = Arc::new(StreamPair {
            out: Arc::clone(&out),
            inbound: Arc::clone(&inbound),
        });
        ctx.pipe.insert_stream(Arc::clone(&pair));
        match pending.one_way.as_ref() {
            Some(one_way) => {
                // A one-way endpoint opens exactly one direction, and only
                // the reading direction carries input credit.
                let _ = ctx
                    .wire
                    .open(number, &pending.endpoint_id, one_way.direction);
                if one_way.direction == Direction::In {
                    let _ = ctx.wire.credit(number, Direction::In, IN_CREDIT_INITIAL);
                }
            }
            None => {
                let _ = ctx.wire.open(number, &pending.endpoint_id, Direction::Out);
                let _ = ctx.wire.open(number, &pending.endpoint_id, Direction::In);
                let _ = ctx.wire.credit(number, Direction::In, IN_CREDIT_INITIAL);
            }
        }
        let mut ack = ack_base(
            Self::pending_ack_kind(pending),
            epoch,
            &pending.request_id,
            &pending.endpoint_id,
        );
        ack["accepted"] = json!(true);
        ack["streamNumber"] = json!(number);
        ack["peer"] = peer;
        if let Some(listener_id) = pending.listener_id.clone() {
            ack["listenerId"] = json!(listener_id);
        }
        if let Some(one_way) = pending.one_way.as_ref() {
            // api.md:422: the one-way form carries its own direction.
            ack["direction"] = json!(one_way.label());
            ack["resolved"] = json!({
                "kind": "fifo",
                "path": one_way.path,
                "direction": one_way.label(),
            });
        }
        ctx.pipe.pin(&pending.request_id);
        // The direction a one-way endpoint does not serve is closed at birth,
        // so the close matrix reports exactly one direction.
        let (out_closed, in_closed) =
            match pending.one_way.as_ref().map(|one_way| one_way.direction) {
                Some(Direction::Out) => (false, true),
                Some(Direction::In) => (true, false),
                None => (false, false),
            };
        self.connections.insert(
            pending.endpoint_id.clone(),
            ConnectionState {
                conn: Some(*connection),
                number,
                endpoint_id: pending.endpoint_id.clone(),
                direction: pending.one_way.as_ref().map(|one_way| one_way.direction),
                pair,
                out_closed,
                in_closed,
                awaiting: None,
                write_chunk: None,
                read_started: false,
                eof_sent: false,
                last_accepted: 0,
                last_written: 0,
                last_discarded: Vec::new(),
                last_pending: false,
                discarded: Vec::new(),
                close: None,
                failure: None,
            },
        );
        finish(&ctx.pipe, ctx.wire.as_ref(), &pending.request_id, ack);
    }

    fn step_connection(&mut self, ctx: &Context, endpoint_id: &str) -> bool {
        let now = ctx.wire.now();
        let Some(entry) = self.connections.get_mut(endpoint_id) else {
            return false;
        };
        if entry.pair.inbound.rejected.load(Ordering::SeqCst) {
            entry.failure = Some("STREAM_OFFSET_MISMATCH".to_owned());
        }
        if entry.close.is_some() {
            return self.step_close(ctx, endpoint_id);
        }
        if entry.failure.is_some() {
            entry.out_closed = true;
            entry.in_closed = true;
            return false;
        }
        let mut worked = false;
        let token = CancelToken::new();
        worked |= Self::step_input(ctx, entry, now);
        if !entry.out_closed {
            if entry.awaiting.is_some() {
                let mut awaiting = entry.awaiting.take().expect("awaiting");
                if !awaiting.sent {
                    match ctx.wire.data(
                        entry.number,
                        Direction::Out,
                        awaiting.offset,
                        &awaiting.bytes,
                    ) {
                        Ok(()) => {
                            let length = awaiting.bytes.len() as u64;
                            entry
                                .pair
                                .out
                                .sent_offset
                                .fetch_add(length, Ordering::SeqCst);
                            let _ = entry.pair.out.out_credit.try_update(
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                                |current| Some(current.saturating_sub(length)),
                            );
                            awaiting.sent = true;
                            entry.awaiting = Some(awaiting);
                            worked = true;
                        }
                        Err(_) => {
                            entry.awaiting = Some(awaiting);
                            return worked;
                        }
                    }
                } else {
                    let acked = entry
                        .pair
                        .out
                        .ack
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .take();
                    if let Some(accepted) = acked {
                        let accepted = accepted.min(awaiting.bytes.len() as u64) as usize;
                        let _ = entry.pair.out.out_credit.try_update(
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                            |current| Some((current + accepted as u64).min(MAX_OUT_CREDIT)),
                        );
                        if accepted < awaiting.bytes.len() {
                            entry.awaiting = Some(Awaiting {
                                offset: awaiting.offset + accepted as u64,
                                bytes: awaiting.bytes[accepted..].to_vec(),
                                sent_at: now,
                                sent: false,
                            });
                        }
                        worked = true;
                    } else if now.saturating_sub(awaiting.sent_at) >= ACK_TIMEOUT_MS {
                        entry.awaiting = Some(awaiting);
                        entry.failure = Some("ENDPOINT_BROKEN".to_owned());
                        let _ = ctx.wire.error(
                            "ENDPOINT_BROKEN",
                            "output acknowledgement timed out",
                            Some(entry.number),
                        );
                        worked = true;
                    } else {
                        entry.awaiting = Some(awaiting);
                    }
                }
            } else if !entry.eof_sent && entry.pair.out.opened.load(Ordering::SeqCst) {
                let credit = entry.pair.out.out_credit.load(Ordering::SeqCst);
                if credit > 0 {
                    let window = (credit as usize).min(READ_CHUNK);
                    entry.read_started = true;
                    let conn = entry.conn.as_mut().expect("connection");
                    match conn.read(window, now + 1, &token) {
                        Ok(ReadPoll::Data(bytes)) => {
                            entry.read_started = false;
                            let offset = entry.pair.out.sent_offset.load(Ordering::SeqCst);
                            entry.awaiting = Some(Awaiting {
                                offset,
                                bytes,
                                sent_at: now,
                                sent: false,
                            });
                            worked = true;
                        }
                        Ok(ReadPoll::Eof) => {
                            entry.read_started = false;
                            let offset = entry.pair.out.sent_offset.load(Ordering::SeqCst);
                            let _ = ctx.wire.eof(entry.number, Direction::Out, offset);
                            entry.eof_sent = true;
                            worked = true;
                        }
                        Ok(ReadPoll::Pending) => {}
                        Ok(ReadPoll::Cancelled) => {
                            entry.read_started = false;
                        }
                        Ok(ReadPoll::Failed(_)) | Err(_) => {
                            entry.read_started = false;
                            entry.failure = Some("ENDPOINT_BROKEN".to_owned());
                            let _ = ctx.wire.error(
                                "ENDPOINT_BROKEN",
                                "pipe read failed",
                                Some(entry.number),
                            );
                            worked = true;
                        }
                    }
                }
            }
        }
        worked
    }

    fn step_input(ctx: &Context, entry: &mut ConnectionState, now: u64) -> bool {
        if entry.in_closed {
            return false;
        }
        let mut worked = false;
        if entry.write_chunk.is_none() {
            let next = entry
                .pair
                .inbound
                .queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pop_front();
            if let Some(next) = next {
                entry.write_chunk = Some(next);
                worked = true;
            }
        }
        let Some(chunk) = entry.write_chunk.clone() else {
            return worked;
        };
        let token = CancelToken::new();
        let conn = entry.conn.as_mut().expect("connection");
        match conn.write(&chunk, now + 1, &token) {
            Ok(WritePoll::Written { accepted }) => {
                entry.last_written += accepted as u64;
                if accepted < chunk.len() {
                    entry.write_chunk = Some(chunk[accepted..].to_vec());
                } else {
                    entry.write_chunk = None;
                }
                let accepted_total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
                let written = entry.last_written;
                grant_inbound(ctx.wire.as_ref(), entry, accepted as u64);
                send_progress(ctx.wire.as_ref(), entry, accepted_total, written, false);
                worked = true;
            }
            Ok(WritePoll::Pending) | Ok(WritePoll::Cancelled { .. }) => {}
            Ok(WritePoll::Failed { accepted, error }) => {
                entry.last_written += accepted as u64;
                if accepted < chunk.len() {
                    entry.write_chunk = Some(chunk[accepted..].to_vec());
                } else {
                    entry.write_chunk = None;
                }
                let accepted_total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
                let written = entry.last_written;
                if accepted_total > written {
                    entry.discarded.push(Discard {
                        direction: Direction::In,
                        start: written,
                        end: accepted_total,
                    });
                }
                send_progress(ctx.wire.as_ref(), entry, accepted_total, written, true);
                let _ = ctx.wire.error(
                    "ENDPOINT_BROKEN",
                    &format!("pipe write failed: {}", error.message()),
                    Some(entry.number),
                );
                entry.failure = Some("ENDPOINT_BROKEN".to_owned());
                worked = true;
            }
            Err(_) => {}
        }
        worked
    }

    fn send_out_chunk(ctx: &Context, entry: &mut ConnectionState, bytes: Vec<u8>) -> bool {
        let offset = entry.pair.out.sent_offset.load(Ordering::SeqCst);
        match ctx.wire.data(entry.number, Direction::Out, offset, &bytes) {
            Ok(()) => {
                entry
                    .pair
                    .out
                    .sent_offset
                    .fetch_add(bytes.len() as u64, Ordering::SeqCst);
                let _ = entry.pair.out.out_credit.try_update(
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |current| {
                        Some(
                            current
                                .saturating_sub(bytes.len() as u64)
                                .min(MAX_OUT_CREDIT),
                        )
                    },
                );
                entry.awaiting = Some(Awaiting {
                    offset,
                    bytes,
                    sent_at: ctx.wire.now(),
                    sent: true,
                });
                true
            }
            Err(_) => false,
        }
    }

    fn close_ack(
        ctx: &Context,
        entry: &ConnectionState,
        request_id: &str,
        closed: bool,
        closed_directions: Value,
        cleanup: &PipeCleanupObservation,
    ) -> Value {
        let mut ack = ack_base(
            CommandKind::ConnectionClose,
            ctx.wire.epoch(),
            request_id,
            &entry.endpoint_id,
        );
        ack["accepted"] = json!(true);
        ack["closed"] = json!(closed);
        ack["closedDirections"] = closed_directions;
        ack["disposition"] = json!(if entry.discarded.is_empty() {
            "drained"
        } else {
            "discarded"
        });
        ack["discarded"] = json!(entry
            .discarded
            .iter()
            .map(|range| json!({
                "direction": direction_name(range.direction),
                "start": range.start,
                "end": range.end,
            }))
            .collect::<Vec<_>>());
        ack["finalOffsetOut"] = json!(entry.pair.out.sent_offset.load(Ordering::SeqCst));
        ack["pendingOut"] = json!(entry.awaiting.is_some());
        ack["cleanup"] = json!({
            "complete": cleanup.complete,
            "certainty": match cleanup.certainty {
                ownership_core::Certainty::Proved => "proved",
                ownership_core::Certainty::Uncertain => "uncertain",
                ownership_core::Certainty::Pending => "pending",
            },
            "pending": cleanup.pending,
        });
        ack
    }

    fn step_close(&mut self, ctx: &Context, endpoint_id: &str) -> bool {
        let now = ctx.wire.now();
        let Some(entry) = self.connections.get_mut(endpoint_id) else {
            return false;
        };
        let Some(close) = entry.close.as_ref() else {
            return false;
        };
        let direction = close.direction;
        let deadline = close.deadline_ms;
        let request_id = close.request_id.clone();
        let full = direction.is_none();

        // Retry an output chunk that the bounded writer queue refused earlier.
        if entry
            .awaiting
            .as_ref()
            .is_some_and(|awaiting| !awaiting.sent)
        {
            let awaiting = entry.awaiting.take().expect("awaiting");
            if !Self::send_out_chunk(ctx, entry, awaiting.bytes) {
                return true;
            }
        }

        if (direction.is_none() || direction == Some(Direction::In)) && !entry.in_closed {
            let _ = Self::step_input(ctx, entry, now);
            let fence = *entry
                .pair
                .inbound
                .fence
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let accepted = entry.pair.inbound.accepted.load(Ordering::SeqCst);
            let queue_empty = entry
                .pair
                .inbound
                .queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty()
                && entry.write_chunk.is_none();
            let fence_reached = fence.map(|fence| accepted >= fence).unwrap_or(true);
            if !(fence_reached && queue_empty) && now < deadline {
                return true;
            }
            // Cancel only the write, then reap it before declaring discards.
            let until = now.saturating_add(2);
            let mut settled = entry.write_chunk.is_none();
            if !settled {
                if let Some(conn) = entry.conn.as_mut() {
                    conn.cancel_write();
                }
            }
            while !settled {
                let outcome = match entry.conn.as_mut() {
                    Some(conn) => conn.poll_write(),
                    None => Ok(None),
                };
                match outcome {
                    Ok(Some(WritePoll::Written { accepted })) => {
                        entry.last_written += accepted as u64;
                        grant_inbound(ctx.wire.as_ref(), entry, accepted as u64);
                        settled = true;
                        break;
                    }
                    Ok(Some(WritePoll::Failed { accepted, error })) => {
                        entry.last_written += accepted as u64;
                        grant_inbound(ctx.wire.as_ref(), entry, accepted as u64);
                        let total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
                        if total > entry.last_written {
                            entry.discarded.push(Discard {
                                direction: Direction::In,
                                start: entry.last_written,
                                end: total,
                            });
                        }
                        let _ = ctx.wire.error(
                            "ENDPOINT_BROKEN",
                            &format!("pipe write failed: {}", error.message()),
                            Some(entry.number),
                        );
                        settled = true;
                        break;
                    }
                    Ok(Some(WritePoll::Cancelled { accepted })) => {
                        entry.last_written += accepted as u64;
                        settled = true;
                        break;
                    }
                    Ok(Some(WritePoll::Pending)) | Ok(None) => {
                        if ctx.wire.now() >= until {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(0));
                    }
                    Err(_) => {
                        settled = true;
                        break;
                    }
                }
            }
            if !settled {
                return true;
            }
            let total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
            if total > entry.last_written {
                entry.discarded.push(Discard {
                    direction: Direction::In,
                    start: entry.last_written,
                    end: total,
                });
            }
            entry.write_chunk = None;
            entry.in_closed = true;
        }

        if (direction.is_none() || direction == Some(Direction::Out)) && !entry.out_closed {
            if entry.read_started {
                if let Some(conn) = entry.conn.as_mut() {
                    conn.cancel_read();
                }
                let until = now.saturating_add(2);
                let mut settled = false;
                while !settled {
                    match entry.conn.as_mut().map(|conn| conn.poll_read()) {
                        Some(Ok(Some(ReadPoll::Data(bytes)))) => {
                            entry.read_started = false;
                            let _ = Self::send_out_chunk(ctx, entry, bytes);
                            settled = true;
                        }
                        Some(Ok(Some(ReadPoll::Eof)))
                        | Some(Ok(Some(ReadPoll::Cancelled)))
                        | Some(Ok(Some(ReadPoll::Failed(_))))
                        | Some(Err(_))
                        | None => {
                            entry.read_started = false;
                            settled = true;
                        }
                        Some(Ok(Some(ReadPoll::Pending))) | Some(Ok(None)) => {
                            if ctx.wire.now() >= until {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(0));
                        }
                    }
                }
                if !settled {
                    return true;
                }
            }
            entry.out_closed = true;
            if entry.awaiting.is_some() {
                let acked = entry
                    .pair
                    .out
                    .ack
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take();
                if let Some(accepted) = acked {
                    let awaiting = entry.awaiting.take().expect("awaiting");
                    let accepted = accepted.min(awaiting.bytes.len() as u64) as usize;
                    let _ = entry.pair.out.out_credit.try_update(
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                        |current| Some((current + accepted as u64).min(MAX_OUT_CREDIT)),
                    );
                    if accepted < awaiting.bytes.len() {
                        entry.awaiting = Some(Awaiting {
                            offset: awaiting.offset + accepted as u64,
                            bytes: awaiting.bytes[accepted..].to_vec(),
                            sent_at: now,
                            sent: false,
                        });
                    }
                }
                if entry.awaiting.is_some() && now < deadline {
                    return true;
                }
                if let Some(awaiting) = entry.awaiting.take() {
                    entry.discarded.push(Discard {
                        direction: Direction::Out,
                        start: awaiting.offset,
                        end: awaiting.offset + awaiting.bytes.len() as u64,
                    });
                }
            }
        }

        let accepted_total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
        let pending_input = !entry
            .pair
            .inbound
            .queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
            || entry.write_chunk.is_some();
        let pending_out = entry.awaiting.is_some();
        send_progress(
            ctx.wire.as_ref(),
            entry,
            accepted_total,
            entry.last_written,
            pending_input || pending_out,
        );

        let closed_directions = match (direction, entry.direction) {
            (Some(direction), _) => json!([direction_name(direction)]),
            (None, Some(served)) => json!([direction_name(served)]),
            (None, None) => json!(["in", "out"]),
        };
        if full {
            if !(entry.in_closed && entry.out_closed) {
                return true;
            }
            let result = entry.conn.as_mut().map(|conn| conn.close(now + 1));
            let mut cleanup = PipeCleanupObservation {
                complete: true,
                certainty: ownership_core::Certainty::Proved,
                pending: Vec::new(),
            };
            if let Some(result) = result {
                cleanup = result.cleanup;
                if let Some(ReadPoll::Data(bytes)) = result.late_read {
                    if !Self::send_out_chunk(ctx, entry, bytes) {
                        entry.close = None;
                        return true;
                    }
                }
                match result.late_write {
                    Some(WritePoll::Written { accepted }) => {
                        entry.last_written += accepted as u64;
                        grant_inbound(ctx.wire.as_ref(), entry, accepted as u64);
                    }
                    Some(WritePoll::Failed { accepted, error }) => {
                        entry.last_written += accepted as u64;
                        grant_inbound(ctx.wire.as_ref(), entry, accepted as u64);
                        let total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
                        if total > entry.last_written {
                            entry.discarded.push(Discard {
                                direction: Direction::In,
                                start: entry.last_written,
                                end: total,
                            });
                        }
                        let _ = ctx.wire.error(
                            "ENDPOINT_BROKEN",
                            &format!("pipe write failed: {}", error.message()),
                            Some(entry.number),
                        );
                    }
                    Some(WritePoll::Cancelled { accepted }) => {
                        entry.last_written += accepted as u64;
                        let total = entry.pair.inbound.accepted.load(Ordering::SeqCst);
                        if total > entry.last_written {
                            entry.discarded.push(Discard {
                                direction: Direction::In,
                                start: entry.last_written,
                                end: total,
                            });
                        }
                    }
                    _ => {}
                }
            }
            if !cleanup.complete || entry.awaiting.is_some() {
                let ack =
                    Self::close_ack(ctx, entry, &request_id, false, closed_directions, &cleanup);
                entry.close = None;
                finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
                return true;
            }
            let ack = Self::close_ack(ctx, entry, &request_id, true, closed_directions, &cleanup);
            let number = entry.number;
            self.connections.remove(endpoint_id);
            ctx.pipe.remove_stream(number);
            ctx.pipe.unpin(&request_id);
            finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
            return true;
        }

        if direction == Some(Direction::In) && !entry.in_closed {
            return true;
        }
        let ack = Self::close_ack(
            ctx,
            entry,
            &request_id,
            true,
            closed_directions,
            &PipeCleanupObservation {
                complete: true,
                certainty: ownership_core::Certainty::Proved,
                pending: Vec::new(),
            },
        );
        entry.close = None;
        finish(&ctx.pipe, ctx.wire.as_ref(), &request_id, ack);
        true
    }

    fn teardown(&mut self, ctx: &Context) {
        ctx.pipe.close_data();
        for (_, mut listener) in self.listeners.drain() {
            ctx.pipe.unpin(&listener.request_id);
            let _ = listener.listener.close(ctx.wire.now().saturating_add(100));
        }
        for (_, mut closing) in self.closing_listeners.drain() {
            let _ = closing.listener.close(ctx.wire.now().saturating_add(100));
        }
        for (_, mut entry) in self.connections.drain() {
            if let Some(conn) = entry.conn.as_mut() {
                let _ = conn.close(ctx.wire.now().saturating_add(100));
            }
        }
    }
}

/// Grant exactly the proved input prefix and keep the worker's own inbound
/// ledger equal to what the peer was told. Both sides start at the same window
/// and apply the same capped increments, so neither can spend credit the other
/// did not grant.
fn grant_inbound(wire: &dyn Wire, entry: &ConnectionState, accepted: u64) {
    if accepted == 0 {
        return;
    }
    let credit = &entry.pair.out.in_credit;
    let mut added = 0;
    let _ = credit.try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
        let next = current.saturating_add(accepted).min(MAX_IN_CREDIT);
        added = next.saturating_sub(current);
        Some(next)
    });
    if wire.credit(entry.number, Direction::In, accepted).is_err() {
        // The peer never observed this grant; restore the exact window.
        credit.fetch_sub(added, Ordering::SeqCst);
    }
}

fn send_progress(
    wire: &dyn Wire,
    entry: &mut ConnectionState,
    accepted: u64,
    written: u64,
    pending: bool,
) {
    if accepted == entry.last_accepted
        && written == entry.last_written
        && pending == entry.last_pending
        && entry.discarded == entry.last_discarded
    {
        return;
    }
    entry.last_accepted = accepted;
    entry.last_written = written;
    entry.last_pending = pending;
    entry.last_discarded = entry.discarded.clone();
    let discarded = entry
        .discarded
        .iter()
        .map(|range| json!({"start": range.start, "end": range.end}))
        .collect::<Vec<_>>();
    let _ = wire.status(&json!({
        "v": 1, "epoch": wire.epoch(), "kind": "pipe-progress",
        "transport": TRANSPORT,
        "endpointId": entry.endpoint_id,
        "streamNumber": entry.number,
        "direction": "in",
        "acceptedOffset": accepted,
        "writtenOffset": written,
        "pending": pending,
        "discarded": discarded,
    }));
}

/// Production wire implementation over the worker's existing connections.
struct SharedWire(Arc<Shared>);

impl Wire for SharedWire {
    fn now(&self) -> u64 {
        ownership_core::monotonic_millis()
    }

    fn epoch(&self) -> u64 {
        self.0.epoch
    }

    fn status(&self, payload: &Value) -> Result<()> {
        self.0.send_status(payload)
    }

    fn open(&self, number: u64, endpoint_id: &str, direction: Direction) -> Result<()> {
        self.0.send_control(
            frame_type::OPEN,
            number,
            &json!({
                "v": 1,
                "epoch": self.0.epoch,
                "kind": "open",
                "streamNumber": number,
                "operationId": null,
                "endpointId": endpoint_id,
                "direction": direction_name(direction),
                "media": "bytes",
                "owner": owner_json(&self.0.owner),
                "workerIncarnation": self.0.owner.incarnation,
                "kindName": if direction == Direction::In { "endpoint-sink" } else { "endpoint-source" },
                "halfClose": "unsupported",
                "finalOffset": null,
            }),
        )
    }

    fn data(&self, number: u64, direction: Direction, offset: u64, bytes: &[u8]) -> Result<()> {
        let header = ownership_core::frame::FrameHeader {
            frame_type: frame_type::DATA,
            direction,
            stream_number: number,
            byte_offset: offset,
            payload_length: bytes.len() as u32,
            incarnation_epoch: self.0.epoch,
        };
        header.validate_outgoing().map_err(|e| e.to_string())?;
        let mut buffer = Vec::with_capacity(ownership_core::frame::HEADER_LEN + bytes.len());
        buffer.extend_from_slice(&header.encode());
        buffer.extend_from_slice(bytes);
        if self.0.pipe.enqueue_frame(buffer) {
            Ok(())
        } else {
            Err("pipe data queue is full".to_owned())
        }
    }

    fn eof(&self, number: u64, direction: Direction, offset: u64) -> Result<()> {
        let header = ownership_core::frame::FrameHeader {
            frame_type: frame_type::EOF,
            direction,
            stream_number: number,
            byte_offset: offset,
            payload_length: 0,
            incarnation_epoch: self.0.epoch,
        };
        self.0
            .outbox
            .enqueue(true, header.encode().to_vec())
            .map_err(|_| "control output saturated".to_string())
    }

    fn error(&self, code: &str, message: &str, stream: Option<u64>) -> Result<()> {
        self.0.send_error(code, message, stream)
    }

    fn credit(&self, number: u64, direction: Direction, bytes: u64) -> Result<()> {
        self.0.send_status(&json!({
            "v": 1,
            "epoch": self.0.epoch,
            "kind": "credit",
            "streamNumber": number,
            "direction": direction_name(direction),
            "bytes": bytes,
        }))
    }
}

#[cfg(test)]
mod pipe_service_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::process;
    use std::sync::atomic::AtomicU32;
    use std::thread;
    use std::time::Instant;

    type DataFact = (u64, Direction, u64, Vec<u8>);
    type CreditFact = (u64, Direction, u64);

    #[derive(Default)]
    struct FakeWire {
        statuses: Mutex<Vec<Value>>,
        data: Mutex<Vec<DataFact>>,
        credits: Mutex<Vec<CreditFact>>,
        opens: Mutex<Vec<u64>>,
        open_directions: Mutex<Vec<Direction>>,
        eofs: Mutex<Vec<(u64, Direction, u64)>>,
        fail_data: AtomicU32,
        now_override: AtomicU64,
        now_samples: Mutex<VecDeque<u64>>,
    }

    impl FakeWire {
        fn push_now(&self, sample: u64) {
            self.now_samples
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(sample);
        }
    }

    impl Wire for FakeWire {
        fn now(&self) -> u64 {
            if let Some(sample) = self
                .now_samples
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pop_front()
            {
                return sample;
            }
            match self.now_override.load(Ordering::SeqCst) {
                0 => ownership_core::monotonic_millis(),
                sample => sample,
            }
        }
        fn epoch(&self) -> u64 {
            1
        }
        fn status(&self, payload: &Value) -> Result<()> {
            self.statuses
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(payload.clone());
            Ok(())
        }
        fn open(&self, number: u64, _endpoint: &str, direction: Direction) -> Result<()> {
            self.opens
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(number);
            self.open_directions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(direction);
            Ok(())
        }
        fn data(&self, number: u64, direction: Direction, offset: u64, bytes: &[u8]) -> Result<()> {
            if self.fail_data.load(Ordering::SeqCst) > 0 {
                self.fail_data.fetch_sub(1, Ordering::SeqCst);
                return Err("stalled data writer".to_owned());
            }
            self.data.lock().unwrap_or_else(|p| p.into_inner()).push((
                number,
                direction,
                offset,
                bytes.to_vec(),
            ));
            Ok(())
        }
        fn eof(&self, number: u64, direction: Direction, offset: u64) -> Result<()> {
            self.eofs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((number, direction, offset));
            Ok(())
        }
        fn error(&self, _code: &str, _message: &str, _stream: Option<u64>) -> Result<()> {
            Ok(())
        }
        fn credit(&self, number: u64, direction: Direction, bytes: u64) -> Result<()> {
            self.credits
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((number, direction, bytes));
            Ok(())
        }
    }

    static NEXT: AtomicU32 = AtomicU32::new(1);

    fn unique_name(tag: &str) -> String {
        format!(
            r"\\.\pipe\node-repl-pipe-svc-{}-{}-{}",
            process::id(),
            tag,
            NEXT.fetch_add(1, Ordering::SeqCst)
        )
    }

    fn now() -> u64 {
        ownership_core::monotonic_millis()
    }

    /// MAX_SAFE_INTEGER: the wire's exact stream-number ceiling.
    const STREAM_NUMBER_CEILING: u64 = 9_007_199_254_740_991;

    struct Harness {
        ctx: Context,
        fake: Arc<FakeWire>,
        state: ServiceState,
        name: String,
    }

    impl Harness {
        fn new(tag: &str) -> Self {
            let fake = Arc::new(FakeWire::default());
            let ctx = Context {
                pipe: Arc::new(PipeShared::new()),
                wire: fake.clone(),
                next_stream: Arc::new(AtomicU64::new(1)),
                shutdown: Arc::new(AtomicBool::new(false)),
            };
            Self {
                ctx,
                fake,
                state: ServiceState::default(),
                name: unique_name(tag),
            }
        }

        fn dispatch(&self, value: &Value) {
            dispatch_with(
                &self.ctx.pipe,
                self.ctx.wire.epoch(),
                &*self.ctx.wire,
                value,
            )
            .expect("dispatch");
        }

        fn pump(&mut self, rounds: usize) {
            for _ in 0..rounds {
                let commands = {
                    let mut queue = self
                        .ctx
                        .pipe
                        .queue
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let mut batch = Vec::new();
                    for _ in 0..32 {
                        match queue.pop_front() {
                            Some(command) => batch.push(command),
                            None => break,
                        }
                    }
                    batch
                };
                for command in commands {
                    self.state.handle(&self.ctx, command);
                }
                self.state.step(&self.ctx);
                thread::sleep(Duration::from_millis(2));
            }
        }

        fn flush(&mut self) {
            let commands = {
                let mut queue = self
                    .ctx
                    .pipe
                    .queue
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let mut batch = Vec::new();
                while let Some(command) = queue.pop_front() {
                    batch.push(command);
                }
                batch
            };
            for command in commands {
                self.state.handle(&self.ctx, command);
            }
        }

        fn listen(&mut self) {
            self.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
                "requestId": "r-listen", "endpointId": "ep.l", "listenerId": "ls.l",
                "endpoint": {"kind": "windows-pipe", "path": self.name},
                "consumerMode": "live", "maxConnections": 4,
                "deadlineNativeMs": now() + 5_000,
            }));
            self.pump(10);
            assert!(self.status("pipe-listen-ack", "r-listen").is_some());
        }

        fn open_pair(&mut self) {
            self.listen();
            self.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
                "requestId": "r-connect", "endpointId": "ep.c",
                "endpoint": {"kind": "windows-pipe", "path": self.name},
                "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
            }));
            self.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
                "requestId": "r-accept", "endpointId": "ep.s", "listenerId": "ls.l",
                "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
            }));
            for _ in 0..200 {
                self.pump(1);
                if self.state.connections.len() == 2 {
                    break;
                }
            }
            assert_eq!(self.state.connections.len(), 2, "both endpoints");
            for endpoint in ["ep.c", "ep.s"] {
                let number = self.state.connections[endpoint].number;
                let pair = self.ctx.pipe.stream(number).expect("pair");
                pair.out.opened.store(true, Ordering::SeqCst);
            }
        }

        fn status(&self, kind: &str, request: &str) -> Option<Value> {
            self.fake
                .statuses
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .rev()
                .find(|value| {
                    value.get("kind").and_then(Value::as_str) == Some(kind)
                        && value.get("requestId").and_then(Value::as_str) == Some(request)
                })
                .cloned()
        }

        fn number(&self, endpoint: &str) -> u64 {
            self.state.connections[endpoint].number
        }

        fn feed(&self, endpoint: &str, bytes: &[u8]) {
            let number = self.number(endpoint);
            let pair = self.ctx.pipe.stream(number).expect("pair");
            self.ctx
                .pipe
                .record_inbound(&pair, bytes.to_vec())
                .expect("inbound");
        }

        fn saw_data(&self, number: u64, bytes: &[u8]) -> bool {
            self.fake
                .data
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .any(|(seen, _direction, _offset, payload)| *seen == number && payload == bytes)
        }

        fn inbound_credit(&self, endpoint: &str) -> u64 {
            let pair = self.ctx.pipe.stream(self.number(endpoint)).expect("pair");
            pair.out.in_credit.load(Ordering::SeqCst)
        }

        fn granted_inbound(&self, number: u64) -> u64 {
            self.fake
                .credits
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .filter(|(seen, direction, _)| *seen == number && *direction == Direction::In)
                .map(|(_, _, bytes)| *bytes)
                .sum()
        }

        fn received_bytes(&self, number: u64) -> usize {
            self.fake
                .data
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .filter(|(seen, direction, _, _)| *seen == number && *direction == Direction::Out)
                .map(|(_, _, _, payload)| payload.len())
                .sum()
        }

        /// Seeds the worker stream-number allocator. Test-only: the ceiling
        /// itself lives in the allocator, which the context already owns.
        fn seed_stream_numbers(&self, next: u64) {
            self.ctx.next_stream.store(next, Ordering::SeqCst);
        }

        fn release_output(&self, number: u64, accepted: u64) {
            let pair = self.ctx.pipe.stream(number).expect("pair");
            *pair.out.ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(accepted);
        }
    }

    #[test]
    fn local_label_tokens_are_unpredictable_and_never_repeat() {
        // 128 bits of system randomness each time: nothing a label hashes to
        // can be precomputed, so no other principal can squat the pipe name a
        // local endpoint will take.
        let first = local_token().expect("randomness");
        let second = local_token().expect("randomness");
        assert_ne!(first, second, "a counter or hash would repeat or predict");
        for token in [&first, &second] {
            assert_eq!(token.len(), 32, "128 bits as hex");
            assert!(
                token.chars().all(|c| c.is_ascii_hexdigit()),
                "the reference transport's token shape"
            );
        }
    }

    #[test]
    fn a_local_label_binds_stably_and_distinct_labels_allocate_distinctly() {
        // A retry of the same label must resolve to the identical pipe name â€”
        // a fresh token per retry would strand the first listener's clients on
        // a name nobody serves any more. Distinct labels allocate distinct
        // names: sharing one binding across labels would cross their traffic.
        let pipe = PipeShared::new();
        let endpoint =
            |label: &str| serde_json::json!({ "endpoint": { "kind": "local", "name": label } });
        let first = resolve_endpoint(&pipe, &endpoint("alpha")).expect("first bind");
        let retry = resolve_endpoint(&pipe, &endpoint("alpha")).expect("retry bind");
        assert_eq!(
            first.path, retry.path,
            "the binding is stable across a retry of the same label"
        );
        let distinct = resolve_endpoint(&pipe, &endpoint("beta")).expect("distinct bind");
        assert_ne!(
            first.path, distinct.path,
            "distinct labels never share one allocation"
        );
        for resolved in [&first, &distinct] {
            assert!(
                resolved.path.starts_with(r"\\.\pipe\node-repl-local-"),
                "the allocation keeps its documented shape: {}",
                resolved.path
            );
        }
    }

    #[test]
    fn listener_and_connector_move_bytes_both_directions() {
        let mut harness = Harness::new("duplex");
        harness.open_pair();
        let server = harness.number("ep.s");
        let client = harness.number("ep.c");
        assert!(harness.fake.opens.lock().unwrap().contains(&server));

        harness.feed("ep.s", b"to-client");
        harness.pump(100);
        assert!(
            harness.saw_data(client, b"to-client"),
            "client did not receive"
        );

        harness.feed("ep.c", b"to-server");
        harness.pump(100);
        assert!(
            harness.saw_data(server, b"to-server"),
            "server did not receive"
        );
    }

    #[test]
    fn inbound_credit_is_replenished_by_proved_writes() {
        let mut harness = Harness::new("in-credit");
        harness.open_pair();
        let server = harness.number("ep.s");
        let client = harness.number("ep.c");
        let chunk = vec![7u8; READ_CHUNK];

        for _ in 0..3 {
            harness.feed("ep.s", &chunk);
            for _ in 0..200 {
                harness.pump(1);
                harness.release_output(client, chunk.len() as u64);
                if harness.inbound_credit("ep.s") == IN_CREDIT_INITIAL {
                    break;
                }
            }
            assert_eq!(
                harness.inbound_credit("ep.s"),
                IN_CREDIT_INITIAL,
                "a proved write returns exactly its accepted prefix"
            );
        }

        for _ in 0..200 {
            harness.pump(1);
            harness.release_output(client, chunk.len() as u64);
            if harness.received_bytes(client) == 3 * READ_CHUNK {
                break;
            }
        }
        assert_eq!(harness.received_bytes(client), 3 * READ_CHUNK);
        assert_eq!(
            harness.granted_inbound(server),
            IN_CREDIT_INITIAL + 3 * READ_CHUNK as u64
        );
        assert!(harness.inbound_credit("ep.s") <= MAX_IN_CREDIT);
    }

    #[test]
    fn identical_request_joins_once_and_conflicts_on_change() {
        let mut harness = Harness::new("dedup");
        harness.listen();
        let connect = json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-once", "endpointId": "ep.x",
            "endpoint": {"kind": "windows-pipe", "path": harness.name},
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        });
        harness.dispatch(&connect);
        harness.dispatch(&connect);
        let queued = harness
            .ctx
            .pipe
            .queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len();
        assert_eq!(queued, 1, "a duplicate request is not enqueued twice");
        harness.pump(200);
        let acks = harness
            .fake
            .statuses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|value| {
                value.get("kind").and_then(Value::as_str) == Some("pipe-connect-ack")
                    && value.get("requestId").and_then(Value::as_str) == Some("r-once")
            })
            .count();
        assert_eq!(
            acks, 1,
            "identical in-flight joins yield one completion ack"
        );

        let mut changed = connect.clone();
        changed["endpoint"] = json!({"kind": "windows-pipe", "path": unique_name("other")});
        harness.dispatch(&changed);
        let conflict = harness
            .fake
            .statuses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .any(|value| {
                value
                    .get("error")
                    .and_then(|error| error.get("code"))
                    .and_then(Value::as_str)
                    == Some("REQUEST_CONFLICT")
            });
        assert!(conflict, "changed parameters must conflict");
    }

    #[test]
    fn close_fence_waits_for_the_declared_input_prefix() {
        let mut harness = Harness::new("fence");
        harness.open_pair();
        harness.feed("ep.s", b"abcd");
        harness.pump(20);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-close", "endpointId": "ep.s",
            "finalOffsetIn": 8, "drainDeadlineNativeMs": now() + 2_000,
        }));
        harness.pump(20);
        assert!(
            harness
                .status("pipe-connection-close-ack", "r-close")
                .is_none(),
            "close published before the fence was reached"
        );
        harness.feed("ep.s", b"efgh");
        for _ in 0..200 {
            harness.pump(1);
            if harness
                .status("pipe-connection-close-ack", "r-close")
                .is_some()
            {
                break;
            }
        }
        let ack = harness
            .status("pipe-connection-close-ack", "r-close")
            .expect("close ack");
        assert_eq!(ack["closed"], json!(true));
        assert_eq!(ack["disposition"], json!("drained"));
    }

    #[test]
    fn directional_close_leaves_the_other_direction_usable() {
        let mut harness = Harness::new("directional");
        harness.open_pair();
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-dir", "endpointId": "ep.c", "direction": "in",
            "finalOffsetIn": 0, "drainDeadlineNativeMs": now() + 1_000,
        }));
        for _ in 0..100 {
            harness.pump(1);
            if harness
                .status("pipe-connection-close-ack", "r-dir")
                .is_some()
            {
                break;
            }
        }
        let ack = harness
            .status("pipe-connection-close-ack", "r-dir")
            .expect("directional ack");
        assert_eq!(ack["closedDirections"], json!(["in"]));

        // The client's out direction still delivers server bytes.
        let client = harness.number("ep.c");
        harness.feed("ep.s", b"after-close");
        harness.pump(100);
        assert!(harness.saw_data(client, b"after-close"));
    }

    #[test]
    fn credit_and_fence_bounds_are_strict() {
        let mut harness = Harness::new("credit");
        harness.open_pair();
        let number = harness.number("ep.s");
        let pair = harness.ctx.pipe.stream(number).expect("pair");
        let error = harness
            .ctx
            .pipe
            .record_inbound(&pair, vec![0u8; (IN_CREDIT_INITIAL as usize) + 1]);
        assert_eq!(error, Err("STREAM_CREDIT_TIMEOUT"));
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-fence", "endpointId": "ep.s",
            "finalOffsetIn": 4, "drainDeadlineNativeMs": now() + 1_000,
        }));
        harness.pump(5);
        let pair = harness.ctx.pipe.stream(number).expect("pair");
        let error = harness.ctx.pipe.record_inbound(&pair, vec![0u8; 8]);
        assert_eq!(error, Err("STREAM_OFFSET_MISMATCH"));
    }

    fn connect_after_service_clock_skew(one_way: bool) {
        let mut harness = Harness::new("connect-clock-boundary");
        let access = if one_way {
            PipeAccess::Outbound
        } else {
            PipeAccess::Duplex
        };
        let listener_options = PipeListenerOptions {
            access,
            ..PipeListenerOptions::default()
        };
        let _listener =
            UserPipeListener::create(&harness.name, listener_options).expect("listener");
        let endpoint = if one_way {
            json!({"kind": "fifo", "path": harness.name, "direction": "read"})
        } else {
            json!({"kind": "windows-pipe", "path": harness.name})
        };
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-boundary", "endpointId": "ep.boundary",
            "endpoint": endpoint, "consumerMode": "live",
            "deadlineNativeMs": now() + 5_000,
        }));
        harness.flush();
        // Skew the service clock behind the real monotonic clock. The live
        // connect path must keep using the caller's real deadline, not invent
        // a one-millisecond observer expiry from this sample.
        harness
            .fake
            .now_override
            .store(now().saturating_sub(2), Ordering::SeqCst);
        harness.state.step_pending(&harness.ctx, "r-boundary");
        let ack = harness
            .status("pipe-connect-ack", "r-boundary")
            .expect("connection acknowledgement");
        assert_eq!(ack["accepted"], json!(true), "{ack}");
        assert!(harness.state.connections.contains_key("ep.boundary"));
    }

    #[test]
    fn cap02_duplex_connect_survives_a_clock_boundary() {
        connect_after_service_clock_skew(false);
    }

    #[test]
    fn cap02_one_way_connect_survives_a_clock_boundary() {
        connect_after_service_clock_skew(true);
    }

    #[test]
    fn cap02_expired_duplex_accept_keeps_the_waiting_peer_for_a_fresh_request() {
        let mut harness = Harness::new("accept-real-deadline");
        harness.listen();
        let _peer = one_way_client(&harness.name, PipeAccess::Duplex);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-expired", "endpointId": "ep.expired", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now().saturating_sub(1),
        }));
        harness.flush();
        harness
            .fake
            .now_override
            .store(now() + 1_000, Ordering::SeqCst);
        harness.state.step_pending(&harness.ctx, "r-expired");
        let ack = harness.status("pipe-accept-ack", "r-expired").expect("ack");
        assert_eq!(ack["error"]["code"], json!("DEADLINE_EXPIRED"), "{ack}");
        assert!(harness.state.connections.is_empty());

        harness.fake.now_override.store(0, Ordering::SeqCst);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-fresh", "endpointId": "ep.fresh", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(2);
        let accepted = harness.status("pipe-accept-ack", "r-fresh").expect("ack");
        assert_eq!(accepted["accepted"], json!(true), "{accepted}");
        assert!(harness.state.connections.contains_key("ep.fresh"));
    }

    #[test]
    fn cap02_expired_one_way_listen_reports_its_real_deadline() {
        let mut harness = Harness::new("one-way-real-deadline");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-expired", "endpointId": "ep.expired", "listenerId": "ls.expired",
            "endpoint": {"kind": "fifo", "path": harness.name, "direction": "read"},
            "consumerMode": "live", "maxConnections": 1,
            "deadlineNativeMs": now().saturating_sub(1),
        }));
        harness.flush();
        let _peer = one_way_client(&harness.name, PipeAccess::Inbound);
        harness
            .fake
            .now_override
            .store(now() + 1_000, Ordering::SeqCst);
        harness.state.step_pending(&harness.ctx, "r-expired");
        let ack = harness
            .status("pipe-listen-ack", "r-expired")
            .expect("one-way listen deadline acknowledgement");
        assert_eq!(ack["error"]["code"], json!("DEADLINE_EXPIRED"), "{ack}");
        assert!(harness.state.connections.is_empty());
    }

    #[test]
    fn cap02_connect_refuses_publication_after_deadline_crosses_during_open() {
        let mut harness = Harness::new("late-publish");
        let deadline = now() + 5_000;
        let mut listener = UserPipeListener::create(
            &harness.name,
            PipeListenerOptions::default(),
        )
        .expect("listener");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-late", "endpointId": "ep.late",
            "endpoint": {"kind": "windows-pipe", "path": harness.name},
            "consumerMode": "live", "deadlineNativeMs": deadline,
        }));
        harness.flush();
        // Initial service sample is still before the deadline; the post-open
        // publication sample lands on the deadline. CreateFileW uses the OS clock.
        harness.fake.push_now(deadline.saturating_sub(1));
        harness.fake.push_now(deadline);
        harness.state.step_pending(&harness.ctx, "r-late");
        let ack = harness
            .status("pipe-connect-ack", "r-late")
            .expect("late open acknowledgement");
        assert_eq!(ack["accepted"], json!(false), "{ack}");
        assert_eq!(ack["error"]["code"], json!("DEADLINE_EXPIRED"), "{ack}");
        assert!(harness.state.connections.is_empty());
        assert_eq!(harness.ctx.pipe.stream_count(), 0);
        assert!(ack.get("streamNumber").is_none(), "{ack}");
        assert!(
            harness
                .fake
                .opens
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "refused connect must not OPEN a stream"
        );

        // The client handle was released: the listening peer is connected then
        // sees EOF or a pipe-closed error within one absolute deadline.
        let cancel = CancelToken::new();
        let peer_deadline = now() + 2_000;
        let mut server = loop {
            assert!(
                now() < peer_deadline,
                "peer accept exceeded the absolute deadline"
            );
            match listener.accept(peer_deadline, &cancel).expect("accept peer") {
                AcceptPoll::Connected(connection) => break *connection,
                AcceptPoll::Pending => thread::sleep(Duration::from_millis(1)),
                other => panic!("unexpected peer accept: {other:?}"),
            }
        };
        let disconnect = |win32: Option<u32>| {
            matches!(
                win32,
                Some(windows_sys::Win32::Foundation::ERROR_BROKEN_PIPE)
                    | Some(windows_sys::Win32::Foundation::ERROR_PIPE_NOT_CONNECTED)
                    | Some(windows_sys::Win32::Foundation::ERROR_NO_DATA)
            )
        };
        match server.read(1, peer_deadline, &cancel) {
            Ok(ReadPoll::Eof) => {}
            Ok(ReadPoll::Failed(error)) if disconnect(error.win32_code()) => {}
            Err(error) if disconnect(error.win32_code()) => {}
            other => panic!("client handle still held after refusal: {other:?}"),
        }
    }

    #[test]
    fn cap02_accept_keeps_the_same_peer_when_publication_expires() {
        let mut harness = Harness::new("accept-retain-peer");
        harness.listen();
        let deadline = now() + 5_000;
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-first", "endpointId": "ep.first", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": deadline,
        }));
        harness.flush();
        let mut peer = one_way_client(&harness.name, PipeAccess::Duplex);
        // Step entry stays live; the single pre-detach ownership sample expires
        // while the listener still owns the exact peer.
        harness.fake.push_now(deadline.saturating_sub(1));
        harness.fake.push_now(deadline);
        harness.fake.now_override.store(deadline, Ordering::SeqCst);
        harness.state.step_pending(&harness.ctx, "r-first");
        let refused = harness
            .status("pipe-accept-ack", "r-first")
            .expect("expired accept acknowledgement");
        assert_eq!(refused["error"]["code"], json!("DEADLINE_EXPIRED"), "{refused}");
        assert!(harness.state.connections.is_empty());
        assert_eq!(harness.ctx.pipe.stream_count(), 0);

        harness.fake.now_override.store(0, Ordering::SeqCst);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-second", "endpointId": "ep.second", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(4);
        let accepted = harness
            .status("pipe-accept-ack", "r-second")
            .expect("fresh accept acknowledgement");
        assert_eq!(accepted["accepted"], json!(true), "{accepted}");
        assert!(harness.state.connections.contains_key("ep.second"));

        // Same peer: the original client still writes through to the fresh accept.
        let cancel = CancelToken::new();
        let write_deadline = now() + 2_000;
        let written = loop {
            match peer
                .write(b"same-peer", write_deadline, &cancel)
                .expect("write on retained peer")
            {
                WritePoll::Written { accepted } => break accepted,
                WritePoll::Pending => thread::sleep(Duration::from_millis(1)),
                other => panic!("retained peer could not write: {other:?}"),
            }
        };
        assert_eq!(written, 9);
        let server = harness.state.connections.get_mut("ep.second").expect("server");
        let conn = server.conn.as_mut().expect("connection");
        let read_deadline = now() + 2_000;
        let bytes = loop {
            match conn.read(16, read_deadline, &cancel).expect("read retained peer") {
                ReadPoll::Data(bytes) => break bytes,
                ReadPoll::Pending => thread::sleep(Duration::from_millis(1)),
                other => panic!("fresh accept did not receive the retained peer: {other:?}"),
            }
        };
        assert_eq!(bytes, b"same-peer");
    }

    #[test]
    fn cap02_full_table_refuses_without_consuming_the_ready_peer() {
        struct CapGuard;
        impl Drop for CapGuard {
            fn drop(&mut self) {
                TEST_CONNECTION_CAP.with(|cell| cell.set(None));
            }
        }
        let _cap_guard = CapGuard;
        let mut harness = Harness::new("accept-table-full");
        harness.listen();
        let mut peer = one_way_client(&harness.name, PipeAccess::Duplex);
        TEST_CONNECTION_CAP.with(|cell| cell.set(Some(0)));
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-full", "endpointId": "ep.full", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(8);
        let refused = harness
            .status("pipe-accept-ack", "r-full")
            .expect("capacity acknowledgement");
        assert_eq!(refused["error"]["code"], json!("CAPACITY_EXCEEDED"), "{refused}");
        assert!(
            refused["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("worker connection table"),
            "{refused}"
        );
        assert!(harness.state.connections.is_empty());
        assert_eq!(harness.ctx.pipe.stream_count(), 0);
        TEST_CONNECTION_CAP.with(|cell| cell.set(None));

        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-after", "endpointId": "ep.after", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(8);
        let accepted = harness
            .status("pipe-accept-ack", "r-after")
            .expect("fresh accept after a slot frees");
        assert_eq!(accepted["accepted"], json!(true), "{accepted}");
        assert!(harness.state.connections.contains_key("ep.after"));

        let cancel = CancelToken::new();
        let write_deadline = now() + 2_000;
        let written = loop {
            match peer
                .write(b"kept-peer", write_deadline, &cancel)
                .expect("write on retained peer")
            {
                WritePoll::Written { accepted } => break accepted,
                WritePoll::Pending => thread::sleep(Duration::from_millis(1)),
                other => panic!("retained peer could not write: {other:?}"),
            }
        };
        assert_eq!(written, 9);
        let server = harness.state.connections.get_mut("ep.after").expect("server");
        let conn = server.conn.as_mut().expect("connection");
        let read_deadline = now() + 2_000;
        let bytes = loop {
            match conn.read(16, read_deadline, &cancel).expect("read retained peer") {
                ReadPoll::Data(bytes) => break bytes,
                ReadPoll::Pending => thread::sleep(Duration::from_millis(1)),
                other => panic!("fresh accept did not receive the retained peer: {other:?}"),
            }
        };
        assert_eq!(bytes, b"kept-peer");
    }

    #[test]
    fn cap02_one_way_full_table_closes_the_listener_without_a_leak() {
        // Contract (b): one-way listen's PendingState is the sole owner of its
        // listener (api.md one-way listen as create+single connection).
        // CAPACITY_EXCEEDED settles the requestId; RCV-08 identical retry covers
        // retained successful accepts only; DED-06 refused starts leave no
        // partial record. Retention has no consumer, so close explicitly.
        struct CapGuard;
        impl Drop for CapGuard {
            fn drop(&mut self) {
                TEST_CONNECTION_CAP.with(|cell| cell.set(None));
            }
        }
        let _cap_guard = CapGuard;
        let mut harness = Harness::new("one-way-table-full");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-full", "endpointId": "ep.full", "listenerId": "ls.full",
            "endpoint": {"kind": "fifo", "path": harness.name, "direction": "read"},
            "consumerMode": "live", "maxConnections": 1,
            "deadlineNativeMs": now() + 5_000,
        }));
        harness.flush();
        let mut peer = one_way_client(&harness.name, PipeAccess::Inbound);
        TEST_CONNECTION_CAP.with(|cell| cell.set(Some(0)));
        harness.pump(8);
        let refused = harness
            .status("pipe-listen-ack", "r-full")
            .expect("one-way capacity acknowledgement");
        assert_eq!(refused["error"]["code"], json!("CAPACITY_EXCEEDED"), "{refused}");
        assert!(
            refused["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("worker connection table"),
            "{refused}"
        );
        assert!(harness.state.connections.is_empty());
        assert!(harness.state.pending.is_empty());
        assert_eq!(harness.ctx.pipe.stream_count(), 0);
        TEST_CONNECTION_CAP.with(|cell| cell.set(None));

        // Name released: a new listener can bind the same path.
        let rebind = UserPipeListener::create(
            &harness.name,
            PipeListenerOptions {
                max_instances: 1,
                access: PipeAccess::Inbound,
                ..PipeListenerOptions::default()
            },
        );
        assert!(rebind.is_ok(), "listener name still held after capacity close: {rebind:?}");
        drop(rebind);

        // Write-only peer observes the closed instance within one absolute deadline.
        let cancel = CancelToken::new();
        let peer_deadline = now() + 2_000;
        let disconnect = |win32: Option<u32>| {
            matches!(
                win32,
                Some(windows_sys::Win32::Foundation::ERROR_BROKEN_PIPE)
                    | Some(windows_sys::Win32::Foundation::ERROR_PIPE_NOT_CONNECTED)
                    | Some(windows_sys::Win32::Foundation::ERROR_NO_DATA)
            )
        };
        let outcome = loop {
            assert!(
                now() < peer_deadline,
                "one-way peer write exceeded the absolute deadline"
            );
            match peer.write(b"x", peer_deadline, &cancel) {
                Ok(WritePoll::Pending) => thread::sleep(Duration::from_millis(1)),
                other => break other,
            }
        };
        match outcome {
            Ok(WritePoll::Failed { error, .. }) if disconnect(error.win32_code()) => {}
            Err(error) if disconnect(error.win32_code()) => {}
            other => panic!("one-way peer still held after capacity close: {other:?}"),
        }
    }

    #[test]
    fn cap02_held_accept_stays_cooperative_for_cancel_and_peer_progress() {
        let mut harness = Harness::new("coop-accept");
        // Pre-establish an independent stream on the same worker.
        let other = unique_name("independent");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-listen-b", "endpointId": "ep.lb", "listenerId": "ls.b",
            "endpoint": {"kind": "windows-pipe", "path": other},
            "consumerMode": "live", "maxConnections": 4,
            "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(10);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-connect-b", "endpointId": "ep.cb",
            "endpoint": {"kind": "windows-pipe", "path": other},
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-accept-b", "endpointId": "ep.sb", "listenerId": "ls.b",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        for _ in 0..200 {
            harness.pump(1);
            if harness.state.connections.contains_key("ep.cb")
                && harness.state.connections.contains_key("ep.sb")
            {
                break;
            }
        }
        assert!(harness.state.connections.contains_key("ep.cb"));
        assert!(harness.state.connections.contains_key("ep.sb"));
        for endpoint in ["ep.cb", "ep.sb"] {
            let number = harness.state.connections[endpoint].number;
            let pair = harness.ctx.pipe.stream(number).expect("pair");
            pair.out.opened.store(true, Ordering::SeqCst);
        }

        harness.listen();
        let held_deadline = now() + 60_000;
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-held", "endpointId": "ep.held", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": held_deadline,
        }));
        harness.pump(5);
        assert!(harness.state.pending.contains_key("r-held"));

        // While the held accept still has no result, the worker must actually
        // write the independent stream's bytes (native last_written advances).
        let written_before = harness.state.connections["ep.sb"].last_written;
        let started = Instant::now();
        harness.feed("ep.sb", b"progress");
        let mut wrote = false;
        for _ in 0..200 {
            let _ = harness.state.step(&harness.ctx);
            if harness.state.connections["ep.sb"].last_written > written_before {
                wrote = true;
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "held accept blocked independent stream progress for {:?}",
            started.elapsed()
        );
        assert!(
            wrote,
            "independent stream last_written did not advance (before={written_before})"
        );
        assert!(
            harness.status("pipe-accept-ack", "r-held").is_none(),
            "held accept settled before cancel"
        );

        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-cancel", "transport": "native-pipe",
            "requestId": "r-cancel-held", "targetRequestId": "r-held",
        }));
        let cancel_started = Instant::now();
        for _ in 0..200 {
            harness.pump(1);
            if harness.status("pipe-accept-ack", "r-held").is_some() {
                break;
            }
        }
        let held = harness
            .status("pipe-accept-ack", "r-held")
            .expect("held accept acknowledgement");
        assert_eq!(held["error"]["code"], json!("OPERATION_TERMINAL"), "{held}");
        assert!(
            cancel_started.elapsed() < Duration::from_secs(2),
            "cancel waited {:?}",
            cancel_started.elapsed()
        );
        assert!(cancel_started.elapsed().as_millis() < 60_000);
    }

    #[test]
    fn missing_target_reports_endpoint_missing() {
        let mut harness = Harness::new("missing");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-missing", "endpointId": "ep.m",
            "endpoint": {"kind": "windows-pipe", "path": unique_name("absent")},
            "consumerMode": "live", "deadlineNativeMs": now() + 60,
        }));
        for _ in 0..200 {
            harness.pump(1);
            if harness.status("pipe-connect-ack", "r-missing").is_some() {
                break;
            }
            if now() > now() + 5_000 {
                break;
            }
        }
        let ack = harness
            .status("pipe-connect-ack", "r-missing")
            .expect("missing ack");
        assert_eq!(ack["accepted"], json!(false));
        assert_eq!(ack["error"]["code"], json!("ENDPOINT_MISSING"));
    }

    #[test]
    fn cancelled_accept_never_publishes_a_connection() {
        let mut harness = Harness::new("cancel");
        harness.listen();
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-wait", "endpointId": "ep.wait", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(10);
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-cancel", "transport": "native-pipe",
            "requestId": "r-cancel", "targetRequestId": "r-wait",
        }));
        for _ in 0..200 {
            harness.pump(1);
            if harness.status("pipe-accept-ack", "r-wait").is_some() {
                break;
            }
        }
        let ack = harness
            .status("pipe-accept-ack", "r-wait")
            .expect("cancel ack");
        assert_eq!(ack["accepted"], json!(false));
        assert_eq!(ack["error"]["code"], json!("OPERATION_TERMINAL"));
        assert!(harness.state.connections.is_empty());
    }
    #[test]
    fn an_accept_deadline_is_retryable_and_consumes_no_connection() {
        let mut harness = Harness::new("accept-deadline");
        harness.listen();
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-deadline", "endpointId": "ep.d", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 1,
        }));
        for _ in 0..200 {
            harness.pump(1);
            if harness.status("pipe-accept-ack", "r-deadline").is_some() {
                break;
            }
        }
        let ack = harness
            .status("pipe-accept-ack", "r-deadline")
            .expect("deadline ack");
        assert_eq!(ack["accepted"], json!(false));
        assert_eq!(ack["error"]["code"], json!("DEADLINE_EXPIRED"));
        assert_eq!(ack["error"]["retryable"], json!(true));
        assert!(harness.state.connections.is_empty());
    }
    #[test]
    fn unknown_cancels_are_refused_without_growth() {
        let harness = Harness::new("cancel-unknown");
        for index in 0..2_000 {
            harness.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-cancel", "transport": "native-pipe",
                "requestId": format!("r-c{index}"),
                "targetRequestId": format!("missing-{index}"),
            }));
        }
        let refused = harness
            .fake
            .statuses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|value| {
                value.get("kind").and_then(Value::as_str) == Some("pipe-cancel-ack")
                    && value.get("cancelled") == Some(&json!(false))
            })
            .count();
        assert_eq!(refused, 2_000);
        assert_eq!(
            harness
                .ctx
                .pipe
                .cancels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .len(),
            0,
            "unknown cancels must not grow the cancel set"
        );
    }

    #[test]
    fn live_opening_record_is_pinned_through_ledger_pressure() {
        let mut harness = Harness::new("pin");
        let live = json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-live", "endpointId": "ep.live", "listenerId": "ls.live",
            "endpoint": {"kind": "windows-pipe", "path": harness.name},
            "consumerMode": "live", "maxConnections": 2,
            "deadlineNativeMs": now() + 5_000,
        });
        harness.dispatch(&live);
        harness.flush();
        assert_eq!(
            harness
                .status("pipe-listen-ack", "r-live")
                .expect("live listen")["accepted"],
            json!(true)
        );
        for index in 0..1_100 {
            harness.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
                "requestId": format!("r-a{index}"),
                "endpointId": format!("ep.a{index}"),
                "listenerId": "ls.missing",
                "deadlineNativeMs": now() + 1_000,
            }));
            harness.flush();
        }
        // The live listener's opening record is pinned, so an identical retry
        // replays the original accepted ack instead of opening a second name.
        harness.dispatch(&live);
        let replay = harness
            .fake
            .statuses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .rev()
            .find(|value| {
                value.get("kind").and_then(Value::as_str) == Some("pipe-listen-ack")
                    && value.get("requestId").and_then(Value::as_str) == Some("r-live")
            })
            .cloned()
            .expect("replay ack");
        assert_eq!(replay["accepted"], json!(true));
    }

    #[test]
    fn explicit_windows_pipe_takes_the_requested_path_exactly() {
        let mut harness = Harness::new("explicit-kind");
        let requested = harness.name.clone();
        harness.open_pair();
        let listen = harness
            .status("pipe-listen-ack", "r-listen")
            .expect("listen ack");
        assert_eq!(listen["accepted"], json!(true));
        assert_eq!(listen["resolved"]["kind"], json!("windows-pipe"));
        assert_eq!(listen["resolved"]["path"], json!(requested));
        let connect = harness
            .status("pipe-connect-ack", "r-connect")
            .expect("connect ack");
        assert_eq!(connect["accepted"], json!(true));
    }

    #[test]
    fn local_resolves_to_the_private_duplex_pipe_and_never_the_label() {
        let mut harness = Harness::new("local-kind");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-local", "endpointId": "ep.loc", "listenerId": "ls.loc",
            "endpoint": {"kind": "local", "name": "client-visible-label"},
            "consumerMode": "live", "maxConnections": 4,
            "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(10);
        let ack = harness.status("pipe-listen-ack", "r-local").expect("ack");
        assert_eq!(ack["accepted"], json!(true));
        // platforms.md:61/71: the private OS-native duplex on this target is a
        // byte-mode named pipe; its name is not the client's label.
        assert_eq!(ack["resolved"]["kind"], json!("windows-pipe"));
        let resolved = ack["resolved"]["path"].as_str().expect("resolved path");
        assert!(resolved.starts_with(r"\\.\pipe\node-repl-local-"));
        assert!(!resolved.contains("client-visible-label"));
    }

    #[test]
    fn explicit_unix_socket_is_refused_by_name_and_opens_nothing() {
        let mut harness = Harness::new("foreign-kind");
        for (index, path) in ["/tmp/foreign.sock", harness.name.as_str()]
            .into_iter()
            .enumerate()
        {
            let request = format!("r-foreign-{index}");
            harness.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
                "requestId": request, "endpointId": "ep.foreign", "listenerId": "ls.foreign",
                "endpoint": {"kind": "unix-socket", "path": path},
                "consumerMode": "live", "maxConnections": 4,
                "deadlineNativeMs": now() + 5_000,
            }));
            let ack = harness.status("pipe-listen-ack", &request).expect("ack");
            assert_eq!(ack["accepted"], json!(false));
            assert_eq!(ack["error"]["code"], json!("ENDPOINT_UNSUPPORTED"));
            assert!(ack["error"]["message"]
                .as_str()
                .expect("message")
                .contains("unix-socket"));
        }
        // The refused endpoint id was never claimed, so a real listen may use it.
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-listen", "transport": "native-pipe",
            "requestId": "r-real", "endpointId": "ep.foreign", "listenerId": "ls.foreign",
            "endpoint": {"kind": "windows-pipe", "path": harness.name},
            "consumerMode": "live", "maxConnections": 4,
            "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(10);
        let real = harness.status("pipe-listen-ack", "r-real").expect("ack");
        assert_eq!(real["accepted"], json!(true));
    }

    #[test]
    fn explicit_unix_socket_connect_is_refused_before_any_dial() {
        let mut harness = Harness::new("foreign-connect");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-foreign", "endpointId": "ep.foreign",
            "endpoint": {"kind": "unix-socket", "path": "/tmp/foreign.sock"},
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        harness.pump(4);
        let ack = harness
            .status("pipe-connect-ack", "r-foreign")
            .expect("ack");
        assert_eq!(ack["accepted"], json!(false));
        assert_eq!(ack["error"]["code"], json!("ENDPOINT_UNSUPPORTED"));
        assert!(harness.state.connections.is_empty());
    }

    /// Dial a one-way peer: the access names the *server* side it joins, and
    /// the connector asks for that server's mirror access.
    fn one_way_client(name: &str, access: PipeAccess) -> UserPipeConnection {
        let mut connector =
            UserPipeConnector::new_with_access(name, access).expect("one-way connector");
        let cancel = CancelToken::new();
        let deadline = now() + 2_000;
        loop {
            match connector.poll(deadline, &cancel).expect("connect") {
                ConnectPoll::Connected(connection) => return *connection,
                ConnectPoll::Pending => {}
            }
            if now() >= deadline {
                panic!("one-way client deadline");
            }
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn dispatch_one_way(
        harness: &Harness,
        kind: &str,
        request: &str,
        endpoint: &str,
        direction: &str,
    ) {
        let mut value = json!({
            "v": 1, "epoch": 1, "kind": kind, "transport": "native-pipe",
            "requestId": request, "endpointId": endpoint,
            "endpoint": {"kind": "fifo", "path": harness.name, "direction": direction},
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        });
        if kind == "pipe-listen" {
            value["listenerId"] = json!("ls.oneway");
            value["maxConnections"] = json!(1);
        }
        harness.dispatch(&value);
    }

    fn wait_status(harness: &mut Harness, kind: &str, request: &str) -> Value {
        for _ in 0..400 {
            harness.pump(1);
            if let Some(ack) = harness.status(kind, request) {
                return ack;
            }
        }
        panic!("no {kind} for {request}");
    }

    fn open_directions(harness: &Harness) -> Vec<Direction> {
        harness
            .fake
            .open_directions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    #[test]
    fn one_way_read_endpoint_forwards_peer_bytes_and_reports_one_direction() {
        let mut harness = Harness::new("oneway-read");
        dispatch_one_way(&harness, "pipe-listen", "r-fifo-read", "ep.fr", "read");
        // Run the listen so the instance and its pending accept exist.
        harness.flush();
        let mut peer = one_way_client(&harness.name, PipeAccess::Inbound);
        let ack = wait_status(&mut harness, "pipe-listen-ack", "r-fifo-read");
        assert_eq!(ack["accepted"], json!(true), "{ack}");
        assert_eq!(ack["direction"], json!("read"));
        assert_eq!(ack["resolved"]["kind"], json!("fifo"));
        assert_eq!(ack["resolved"]["direction"], json!("read"));
        assert_eq!(ack["resolved"]["path"], json!(harness.name));
        let number = ack["streamNumber"].as_u64().expect("stream number");
        // A read endpoint produces only: no duplex open, no input credit.
        assert_eq!(open_directions(&harness), vec![Direction::Out]);
        assert!(harness
            .fake
            .credits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty());
        let pair = harness.ctx.pipe.stream(number).expect("pair");
        pair.out.opened.store(true, Ordering::SeqCst);

        let payload = b"one-way peer bytes";
        match peer
            .write(payload, now() + 1_000, &CancelToken::new())
            .expect("peer write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("peer write: {other:?}"),
        }
        for _ in 0..400 {
            harness.pump(1);
            if harness.saw_data(number, payload) {
                break;
            }
        }
        assert!(
            harness.saw_data(number, payload),
            "peer bytes never reached the host"
        );

        // Release the output frame so the worker resumes reading, then the
        // peer closing is the reader's EOF, never a worker-side error.
        harness.release_output(number, payload.len() as u64);
        harness.pump(4);
        drop(peer);
        let mut eofs = Vec::new();
        for _ in 0..400 {
            harness.pump(1);
            eofs = harness
                .fake
                .eofs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            if !eofs.is_empty() {
                break;
            }
        }
        assert_eq!(
            eofs.first().map(|(seen, direction, _)| (*seen, *direction)),
            Some((number, Direction::Out)),
            "{eofs:?}"
        );

        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-close-read", "endpointId": "ep.fr",
            "drainDeadlineNativeMs": now() + 5_000,
        }));
        let close = wait_status(&mut harness, "pipe-connection-close-ack", "r-close-read");
        assert_eq!(close["accepted"], json!(true), "{close}");
        assert_eq!(close["closedDirections"], json!(["out"]));
        assert_eq!(close["cleanup"]["complete"], json!(true));
    }

    #[test]
    fn one_way_write_endpoint_delivers_host_bytes_and_grants_input_credit() {
        let mut harness = Harness::new("oneway-write");
        dispatch_one_way(&harness, "pipe-listen", "r-fifo-write", "ep.fw", "write");
        harness.flush();
        let mut peer = one_way_client(&harness.name, PipeAccess::Outbound);
        let ack = wait_status(&mut harness, "pipe-listen-ack", "r-fifo-write");
        assert_eq!(ack["accepted"], json!(true), "{ack}");
        assert_eq!(ack["direction"], json!("write"));
        let number = ack["streamNumber"].as_u64().expect("stream number");
        assert_eq!(open_directions(&harness), vec![Direction::In]);
        let credits = harness
            .fake
            .credits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        assert_eq!(credits, vec![(number, Direction::In, IN_CREDIT_INITIAL)]);

        harness.feed("ep.fw", b"host bytes");
        let cancel = CancelToken::new();
        let mut seen = Vec::new();
        for _ in 0..400 {
            harness.pump(1);
            match peer.read(64, now() + 20, &cancel).expect("peer read") {
                ReadPoll::Data(bytes) => {
                    seen.extend_from_slice(&bytes);
                    if seen.len() >= 10 {
                        break;
                    }
                }
                ReadPoll::Pending | ReadPoll::Cancelled => {}
                ReadPoll::Eof => break,
                ReadPoll::Failed(error) => panic!("peer read: {error:?}"),
            }
        }
        assert_eq!(seen, b"host bytes");
    }

    #[test]
    fn one_way_connect_attaches_with_the_matching_client_access() {
        let mut harness = Harness::new("oneway-connect");
        // The peer is the server here: an outbound instance serves a reader.
        let mut peer_listener = UserPipeListener::create(
            &harness.name,
            PipeListenerOptions {
                max_instances: 2,
                access: PipeAccess::Outbound,
                ..PipeListenerOptions::default()
            },
        )
        .expect("peer listener");
        dispatch_one_way(&harness, "pipe-connect", "r-fifo-connect", "ep.fc", "read");
        harness.pump(4);
        let mut server = match peer_listener.accept(now() + 2_000, &CancelToken::new()) {
            Ok(AcceptPoll::Connected(connection)) => *connection,
            other => panic!("peer accept: {other:?}"),
        };
        let ack = wait_status(&mut harness, "pipe-connect-ack", "r-fifo-connect");
        assert_eq!(ack["accepted"], json!(true), "{ack}");
        assert_eq!(ack["direction"], json!("read"));
        assert_eq!(ack["resolved"]["direction"], json!("read"));
        let number = ack["streamNumber"].as_u64().expect("stream number");
        assert_eq!(open_directions(&harness), vec![Direction::Out]);
        let pair = harness.ctx.pipe.stream(number).expect("pair");
        pair.out.opened.store(true, Ordering::SeqCst);

        let payload = b"peer to host";
        match server
            .write(payload, now() + 1_000, &CancelToken::new())
            .expect("peer write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("peer write: {other:?}"),
        }
        for _ in 0..400 {
            harness.pump(1);
            if harness.saw_data(number, payload) {
                break;
            }
        }
        assert!(harness.saw_data(number, payload));
    }

    #[test]
    fn a_directional_close_is_refused_on_a_one_way_endpoint() {
        let mut harness = Harness::new("oneway-half-close");
        dispatch_one_way(&harness, "pipe-listen", "r-fifo-half", "ep.fd", "read");
        harness.flush();
        let _peer = one_way_client(&harness.name, PipeAccess::Inbound);
        let ack = wait_status(&mut harness, "pipe-listen-ack", "r-fifo-half");
        assert_eq!(ack["accepted"], json!(true), "{ack}");
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-half", "endpointId": "ep.fd", "direction": "out",
            "drainDeadlineNativeMs": now() + 1_000,
        }));
        harness.pump(4);
        let refused = harness
            .status("pipe-connection-close-ack", "r-half")
            .expect("refusal ack");
        assert_eq!(refused["accepted"], json!(false), "{refused}");
        assert_eq!(refused["error"]["code"], json!("PROTOCOL_VIOLATION"));
        assert!(harness.state.connections.contains_key("ep.fd"));
    }

    #[test]
    fn stream_numbers_are_granted_to_the_ceiling_then_refused() {
        let mut harness = Harness::new("stream-ceiling");
        harness.seed_stream_numbers(STREAM_NUMBER_CEILING);
        harness.listen();
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connect", "transport": "native-pipe",
            "requestId": "r-connect", "endpointId": "ep.c",
            "endpoint": {"kind": "windows-pipe", "path": harness.name},
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        for _ in 0..200 {
            harness.pump(1);
            if harness.status("pipe-connect-ack", "r-connect").is_some() {
                break;
            }
        }
        let granted = harness
            .status("pipe-connect-ack", "r-connect")
            .expect("connect ack");
        assert_eq!(granted["accepted"], json!(true), "{granted}");
        assert_eq!(granted["streamNumber"], json!(STREAM_NUMBER_CEILING));

        // The ceiling was the last number; the next allocation is refused.
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
            "requestId": "r-accept", "endpointId": "ep.s", "listenerId": "ls.l",
            "consumerMode": "live", "deadlineNativeMs": now() + 5_000,
        }));
        let mut refused = None;
        for _ in 0..200 {
            harness.pump(1);
            refused = harness.status("pipe-accept-ack", "r-accept");
            if refused.is_some() {
                break;
            }
        }
        let refused = refused.expect("accept ack");
        assert_eq!(refused["accepted"], json!(false), "{refused}");
        assert_eq!(refused["error"]["code"], json!("STREAM_NUMBER_EXHAUSTED"));
        assert_eq!(
            refused["error"]["message"],
            json!("stream numbers are exhausted")
        );
        assert_eq!(
            harness.state.connections.len(),
            1,
            "only the granted endpoint is bound"
        );
    }

    #[test]
    fn data_queue_is_bounded_and_keeps_the_in_flight_frame_charged() {
        let harness = Harness::new("data-queue");
        assert!(!harness.ctx.pipe.enqueue_frame(vec![0u8; 5 * 1024 * 1024]));
        assert_eq!(harness.ctx.pipe.data_bytes.load(Ordering::SeqCst), 0);
        assert!(harness.ctx.pipe.enqueue_frame(vec![1u8; 1024]));
        assert_eq!(harness.ctx.pipe.data_bytes.load(Ordering::SeqCst), 1024);
        let shutdown = AtomicBool::new(false);
        let frame = match harness.ctx.pipe.wait_for_data(&shutdown) {
            DataWait::Frame(frame) => frame,
            other => panic!("expected a byte frame, got {other:?}"),
        };
        assert_eq!(frame.len(), 1024);
        // The popped frame is still charged until the write finishes.
        assert_eq!(harness.ctx.pipe.data_bytes.load(Ordering::SeqCst), 1024);
        harness.ctx.pipe.frame_done(1024);
        assert_eq!(harness.ctx.pipe.data_bytes.load(Ordering::SeqCst), 0);
    }

    struct TestPayload(Vec<u8>);

    impl FramePayload for TestPayload {
        fn bytes(&self) -> &[u8] {
            &self.0
        }
        fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
            self
        }
    }

    fn typed_frame(
        bytes: Vec<u8>,
    ) -> (
        TerminalFrame,
        std::sync::mpsc::Receiver<Box<dyn FramePayload>>,
    ) {
        let (tx, rx) = std::sync::mpsc::channel();
        let frame = TerminalFrame {
            header: super::super::FrameHeader {
                frame_type: ownership_core::frame::frame_type::DATA,
                direction: Direction::Out,
                stream_number: 7,
                byte_offset: 0,
                payload_length: bytes.len() as u32,
                incarnation_epoch: 1,
            },
            payload: Box::new(TestPayload(bytes)),
            ret: tx,
        };
        (frame, rx)
    }

    #[test]
    fn a_typed_only_wake_is_serviceable_after_an_idle_wait() {
        let harness = Harness::new("typed-idle");
        let pipe = Arc::clone(&harness.ctx.pipe);
        let shutdown = AtomicBool::new(false);
        // Both queues empty: one bounded wait reports idle, never closure.
        assert_eq!(pipe.wait_for_data(&shutdown), DataWait::Idle);
        assert!(pipe.take_frame_now().is_none());
        assert!(pipe.take_terminal().is_none());

        // A typed frame arrives while the writer is parked; no byte frame exists.
        let enqueue = {
            let pipe = Arc::clone(&pipe);
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(10));
                let (frame, _rx) = typed_frame(vec![1, 2, 3, 4]);
                assert!(pipe.enqueue_terminal(frame).is_ok());
            })
        };
        assert_eq!(pipe.wait_for_data(&shutdown), DataWait::Idle);
        enqueue.join().expect("enqueue");
        let charged = pipe.data_bytes.load(Ordering::SeqCst);
        assert!(charged > 0, "the typed frame stays charged until written");
        let taken = pipe
            .take_terminal()
            .expect("the typed-only wake is serviceable");
        assert_eq!(taken.payload.bytes(), &[1, 2, 3, 4]);
        assert_eq!(
            pipe.data_bytes.load(Ordering::SeqCst),
            charged,
            "taking a frame still preserves its charge"
        );
        pipe.terminal_done(charged);
        assert_eq!(pipe.data_bytes.load(Ordering::SeqCst), 0);
        let _ = taken.ret.send(taken.payload);

        // Byte-only readiness is unchanged.
        assert!(pipe.enqueue_frame(vec![9u8; 3]));
        match pipe.wait_for_data(&shutdown) {
            DataWait::Frame(frame) => assert_eq!(frame, vec![9, 9, 9]),
            other => panic!("expected a byte frame, got {other:?}"),
        }
        pipe.frame_done(3);

        // Shutdown is closure, never idle.
        shutdown.store(true, Ordering::SeqCst);
        assert_eq!(pipe.wait_for_data(&shutdown), DataWait::Closed);
    }

    #[test]
    fn data_queue_close_refuses_late_enqueue() {
        let harness = Harness::new("data-close");
        harness.ctx.pipe.close_data();
        assert!(!harness.ctx.pipe.enqueue_frame(vec![1u8; 64]));
        assert_eq!(harness.ctx.pipe.data_bytes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn rotation_covers_every_owner_in_bounded_batches() {
        let ids: Vec<String> = (0..40).map(|index| format!("id{index}")).collect();
        let mut cursor = 0;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..3 {
            let batch = ServiceState::rotate(&ids, &mut cursor, 16);
            assert!(batch.len() <= 16);
            for id in batch {
                seen.insert(id);
            }
        }
        assert_eq!(seen.len(), 40, "every owner is visited without starvation");
    }

    #[test]
    fn step_processes_only_the_pending_batch() {
        let mut harness = Harness::new("batch");
        harness.listen();
        for index in 0..40 {
            harness.dispatch(&json!({
                "v": 1, "epoch": 1, "kind": "pipe-accept", "transport": "native-pipe",
                "requestId": format!("r-b{index}"),
                "endpointId": format!("ep.b{index}"),
                "listenerId": "ls.l",
                "deadlineNativeMs": now() + 5_000,
            }));
        }
        harness.flush();
        assert_eq!(harness.state.pending.len(), 40);
        harness.state.step(&harness.ctx);
        assert_eq!(
            harness.state.pending_rotation, 16,
            "one pass processes at most the pending batch"
        );
        assert_eq!(
            harness.state.pending.len(),
            40,
            "owners stay between passes"
        );
    }

    #[test]
    fn stalled_output_writer_retries_without_blocking_service() {
        let mut harness = Harness::new("stall");
        harness.open_pair();
        harness.fake.fail_data.store(3, Ordering::SeqCst);
        let client = harness.number("ep.c");
        harness.feed("ep.s", b"stalled-chunk");
        harness.pump(200);
        assert!(harness.saw_data(client, b"stalled-chunk"));
    }

    #[test]
    fn close_stream_number_must_match_the_endpoint() {
        let mut harness = Harness::new("stream-check");
        harness.open_pair();
        harness.dispatch(&json!({
            "v": 1, "epoch": 1, "kind": "pipe-connection-close", "transport": "native-pipe",
            "requestId": "r-bad-stream", "endpointId": "ep.s", "streamNumber": 999_999,
            "drainDeadlineNativeMs": now() + 1_000,
        }));
        harness.flush();
        let ack = harness
            .status("pipe-connection-close-ack", "r-bad-stream")
            .expect("invalid stream ack");
        assert_eq!(ack["accepted"], json!(false));
        assert_eq!(ack["error"]["code"], json!("ARGUMENT_INVALID"));
    }
}
