//! Managed terminal v1 producer: reservation plus retained startup.
//!
//! This increment owns the strict reserve parser, exact two-stream allocation,
//! the blocking-slot charge and retained startup: one Job, pre-started lanes, the
//! console controller and barrier, the retained child, OPEN after launch, the
//! spawn acknowledgement with the full snapshot, and releasable held/failed
//! starts. Data, control and final publication follow in later increments; the
//! internal capability is not advertised.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use ownership_core::{
    ChildProcess, ConsoleController, ConsoleInputLane, ConsoleOutputLane, Job, LaunchBarrier,
    OutputBatch,
};

use super::{allocate_stream_number, IoBudget, Shared};

pub const TERMINAL_PROTOCOL: u64 = 1;
/// Two dedicated PTY lanes per terminal, within `threads.perPty`.
const PTY_LANES: u64 = 2;
/// One monitoring and one console-control blocking-pool slot.
const BLOCKING_SLOTS: usize = 2;
const MAX_TERMINAL_BYTES: u64 = 16 * 1024 * 1024;
/// The console close a terminal issues for itself once its child exited. It is
/// a fixed identity no broker request id can take: a broker whole close that
/// arrives later is refused by the controller as a different close and is
/// still recorded and answered by the service.
const EXIT_CLOSE_KEY: &str = "worker-exit-close";
/// How long after the drain window a zero exit still waits for its output end
/// before the decision is taken without it. The drain window itself disposes
/// the output, so the end normally follows within one read poll.
const EXIT_SETTLE_GRACE_MS: u64 = 2_000;

/// The cancellation escalation instants of one terminal, on the native
/// monotonic clock (lifecycle 5.4): when the cancel was accepted, when intake
/// stopped, when forced cleanup ran and when cleanup was proved.
#[derive(Debug, Default, Clone, Copy)]
struct EscalationFacts {
    requested_at: Option<u64>,
    input_closed_at: Option<u64>,
    forced_at: Option<u64>,
    cleanup_completed_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Geometry {
    cols: u16,
    rows: u16,
}

impl Geometry {
    const DEFAULT: Self = Self { cols: 80, rows: 24 };

    fn parse(value: &Value) -> Option<Self> {
        let cols = value.get("cols");
        let rows = value.get("rows");
        match (cols, rows) {
            (None, None) => Some(Self::DEFAULT),
            (Some(cols), Some(rows)) => {
                let cols = cols.as_u64()?;
                let rows = rows.as_u64()?;
                if !(1..=1000).contains(&cols) || !(1..=1000).contains(&rows) {
                    return None;
                }
                Some(Self {
                    cols: cols as u16,
                    rows: rows as u16,
                })
            }
            _ => None,
        }
    }

    fn json(self) -> Value {
        json!({ "cols": self.cols, "rows": self.rows })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdinMode {
    Closed,
    Pipe,
    File,
}

impl StdinMode {
    fn parse(value: &Value) -> Option<Self> {
        match value.as_str() {
            Some("closed") => Some(Self::Closed),
            Some("pipe") => Some(Self::Pipe),
            Some("file") => Some(Self::File),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Pipe => "pipe",
            Self::File => "file",
        }
    }
}

/// Captured terminal limits used by later increments.
#[derive(Debug, Clone, Copy)]
/// Captured terminal limits consumed by the spawn/control increments.
#[allow(dead_code)]
pub struct TerminalLimits {
    pub data_frame_max: u64,
    pub chunk_bytes: u64,
    pub io_write_max: u64,
    pub queued_per_stream: u64,
    pub io_read_max: u64,
    pub graceful_ms: u64,
    pub drain_window_ms: u64,
    per_pty: u64,
    blocking_pool: u64,
    processes: u64,
    ptys: u64,
}

#[allow(dead_code)]
impl TerminalLimits {
    fn parse(value: Option<&Value>) -> Option<Self> {
        let limits = value?;
        let get = |path: &[&str]| -> Option<u64> {
            let mut cursor = limits;
            for key in path {
                cursor = cursor.get(*key)?;
            }
            cursor.as_u64().filter(|number| *number > 0)
        };
        let parsed = Self {
            data_frame_max: get(&["bytes", "dataFrameMax"])?,
            chunk_bytes: get(&["bytes", "dataChunk"])?,
            io_write_max: get(&["bytes", "ioWriteMaxBytes"])?,
            queued_per_stream: get(&["bytes", "queuedPerStream"])?,
            io_read_max: get(&["bytes", "ioReadMaxBytes"])?,
            graceful_ms: get(&["cancellation", "gracefulMs"])?,
            drain_window_ms: get(&["drain", "descendantWindowMs"])?,
            per_pty: get(&["threads", "perPty"])?,
            blocking_pool: get(&["threads", "blockingPoolPerWorker"])?,
            processes: get(&["processes", "perSession"])?,
            ptys: get(&["processes", "ptyPerSession"])?,
        };
        if parsed.data_frame_max > MAX_TERMINAL_BYTES
            || parsed.chunk_bytes > MAX_TERMINAL_BYTES
            || parsed.io_write_max > MAX_TERMINAL_BYTES
            || parsed.queued_per_stream > MAX_TERMINAL_BYTES
            || parsed.io_read_max > MAX_TERMINAL_BYTES
        {
            return None;
        }
        Some(parsed)
    }

    /// Output producer storage B and one borrowed batch bound K.
    ///
    /// B is this worker's own producer window only. The host ledger also holds
    /// its socket high-water mark, one parse batch and one borrowed batch, so
    /// consuming the whole per-stream queue here would leave nothing for them.
    /// K is the largest single batch the host can ask for; B covers exactly one
    /// borrowed batch plus the lane's read scratch (`min(B / 2, K)`).
    pub fn output_bounds(self) -> (u64, u64) {
        let batch = self
            .chunk_bytes
            .min(self.data_frame_max)
            .clamp(1, 1024 * 1024);
        let producer = batch.saturating_mul(2).clamp(2, MAX_TERMINAL_BYTES);
        (producer, batch)
    }

    /// One active input buffer W.
    pub fn active_input_bytes(self) -> u64 {
        self.io_write_max
            .min(self.chunk_bytes)
            .min(self.data_frame_max)
    }
}

/// Pending blocking-slot charge held by a reservation.
pub struct TerminalCharge {
    budget: Arc<Mutex<IoBudget>>,
    threads: usize,
    pending: bool,
    live: bool,
}

impl TerminalCharge {
    fn promote(&mut self) {
        if !self.pending {
            return;
        }
        self.pending = false;
        self.live = true;
        let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(self.threads);
        budget.live += self.threads;
    }

    fn settle(&mut self) {
        if self.pending {
            self.pending = false;
            let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.pending = budget.pending.saturating_sub(self.threads);
        } else if self.live {
            self.live = false;
            let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.live = budget.live.saturating_sub(self.threads);
        }
    }
}

impl Drop for TerminalCharge {
    fn drop(&mut self) {
        self.settle();
    }
}

/// One owned terminal reservation. No native effect exists yet. The spawn
/// increment consumes the typed fields and accessors.
#[allow(dead_code)]
pub struct TerminalReservation {
    pub operation: String,
    pub input: u64,
    pub output: u64,
    geometry: Geometry,
    stdin: StdinMode,
    limits: TerminalLimits,
    charge: TerminalCharge,
}

#[allow(dead_code)]
impl TerminalReservation {
    pub fn geometry_json(&self) -> Value {
        self.geometry.json()
    }

    pub fn stdin_name(&self) -> &'static str {
        self.stdin.name()
    }

    pub fn limits(&self) -> TerminalLimits {
        self.limits
    }
}

#[derive(Default)]
struct DeliverySlot {
    batch: Option<OutputBatch>,
    sent: bool,
    in_flight: bool,
    borrowed: bool,
    token: u64,
}

impl DeliverySlot {
    fn offer(&mut self, batch: OutputBatch) -> bool {
        if self.batch.is_some() {
            return false;
        }
        self.batch = Some(batch);
        self.sent = false;
        self.borrowed = false;
        true
    }

    fn take_unsent(&mut self) -> Option<OutputBatch> {
        if self.sent || self.in_flight || self.borrowed {
            return None;
        }
        let batch = self.batch.take();
        self.borrowed = batch.is_some();
        batch
    }

    fn mark_in_flight(&mut self, token: u64) {
        self.in_flight = true;
        self.borrowed = false;
        self.token = token;
    }

    fn restore_sent(&mut self, batch: OutputBatch, token: u64) {
        if token == self.token {
            self.batch = Some(batch);
            self.sent = true;
            self.in_flight = false;
            self.borrowed = false;
        }
    }

    fn restore_unsent(&mut self, batch: OutputBatch) {
        if !self.in_flight && !self.sent && !self.borrowed {
            self.batch = Some(batch);
        } else if self.borrowed {
            self.batch = Some(batch);
            self.borrowed = false;
        }
    }

    fn take_for_settlement(&mut self) -> Option<OutputBatch> {
        if !self.sent || self.borrowed {
            return None;
        }
        self.sent = false;
        let batch = self.batch.take();
        self.borrowed = batch.is_some();
        batch
    }

    fn settled_borrowed(&mut self) {
        self.borrowed = false;
    }

    fn claim_acquisition(&mut self) -> bool {
        if !self.idle() {
            return false;
        }
        self.borrowed = true;
        true
    }

    fn release_acquisition(&mut self) {
        self.borrowed = false;
    }

    fn idle(&self) -> bool {
        self.batch.is_none() && !self.in_flight && !self.borrowed
    }
}

impl super::pipe_service::FramePayload for OutputBatch {
    fn bytes(&self) -> &[u8] {
        self.bytes()
    }

    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }
}

/// Whether startup has registered, is preparing effects, or has settled.
/// Absent-slot proof is only valid once startup has settled.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StartupPhase {
    Pending,
    InFlight,
    Settled,
}

/// The one retained input observation: counters, fence and discard page are
/// adopted and read together, so a snapshot can never mix two adoptions.
#[derive(Default, Clone)]
struct InputObservation {
    accepted: u64,
    written: u64,
    discarded: u64,
    fence: Option<(u64, String)>,
    fence_applied: bool,
    closed: bool,
    page: Option<Value>,
}

struct Permit(Arc<AtomicBool>);

impl LaunchBarrier for Permit {
    fn claim_issuance(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

fn retain_controller(state: &Arc<TerminalState>, controller: ConsoleController) {
    *state.controller.lock().unwrap_or_else(|p| p.into_inner()) = Some(controller);
}

/// One live terminal owner. It retains the single Job, the console controller,
/// both lanes, the retained child and every wire fact until release.
pub struct TerminalState {
    pub operation_id: String,
    pub reservation_id: u64,
    pub input_number: u64,
    pub output_number: u64,
    requested: Geometry,
    stdin: StdinMode,
    limits: TerminalLimits,
    job: Arc<Job>,
    controller: Mutex<Option<ConsoleController>>,
    input_lane: Mutex<Option<ConsoleInputLane>>,
    output_lane: Mutex<Option<ConsoleOutputLane>>,
    child: Mutex<Option<ChildProcess>>,
    launch: Mutex<&'static str>,
    launch_error: Mutex<Option<Value>>,
    creation: Mutex<&'static str>,
    geometry: Mutex<Option<(Geometry, String)>>,
    decision: Mutex<Option<Value>>,
    failure: Mutex<Option<Value>>,
    scheduled_deadline: Mutex<u64>,
    deadline_observed: Mutex<Option<(u64, u64)>>,
    exit: Mutex<Option<Value>>,
    cancel: AtomicBool,
    grace: Mutex<Option<u64>>,
    input_facts: Mutex<InputObservation>,
    startup: Mutex<StartupPhase>,
    credit_started: AtomicBool,
    credited_written: AtomicU64,
    acknowledged: AtomicU64,
    output_read: AtomicU64,
    revision: AtomicU64,
    record: Mutex<Option<Value>>,
    terminal_sent: AtomicBool,
    released: AtomicBool,
    release_pending: AtomicBool,
    answer_enqueued: AtomicBool,
    input_started: AtomicBool,
    output_started: AtomicBool,
    controller_started: AtomicBool,
    input_joining: AtomicBool,
    output_joining: AtomicBool,
    controller_joining: AtomicBool,
    final_reply: Mutex<Option<Value>>,
    release_request: Mutex<Option<String>>,
    release_lock: Mutex<()>,
    publish_gate: Mutex<()>,
    pending_spawn_ack: Mutex<Option<Value>>,
    input_joined: AtomicBool,
    output_joined: AtomicBool,
    controller_joined: AtomicBool,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    charge: Mutex<Option<TerminalCharge>>,
    spawn_request: Mutex<String>,
    spawn_acked: AtomicBool,
    end: Mutex<Option<Value>>,
    output_discard: Mutex<Option<Value>>,
    closes: Mutex<Vec<Value>>,
    interrupt: Mutex<&'static str>,
    control_active: Mutex<Option<(String, String)>>,
    control_queued: Mutex<Vec<(String, String)>>,
    close_returned: AtomicBool,
    permit: Arc<AtomicBool>,
    stop_sent: AtomicBool,
    stop_retry_at: Mutex<Option<u64>>,
    cancel_prepared: AtomicBool,
    /// The worker's own console close after the child exited, issued once.
    exit_close_issued: AtomicBool,
    /// The cancellation escalation instants this owner actually observed.
    escalation: Mutex<EscalationFacts>,
    published: Mutex<Option<(String, u64, bool)>>,
    drain: Mutex<Option<u64>>,
    pending_gaps: Mutex<VecDeque<Value>>,
    resize_geometry: Mutex<VecDeque<(String, Geometry)>>,
    close_requested: AtomicBool,
    progress_sent: Mutex<(u64, u64, u64)>,
    delivery: Mutex<DeliverySlot>,
    pending_ack: Mutex<Option<u64>>,
    pending_end: Mutex<Option<ownership_core::OutputEnd>>,
    return_tx: std::sync::mpsc::Sender<Box<dyn super::pipe_service::FramePayload>>,
    return_rx: Mutex<std::sync::mpsc::Receiver<Box<dyn super::pipe_service::FramePayload>>>,
    next_token: AtomicU64,
}

impl TerminalState {
    fn snapshot(&self) -> Value {
        let launch = *self.launch.lock().unwrap_or_else(|p| p.into_inner());
        let launch_error = self
            .launch_error
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let pid = self
            .child
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|child| child.pid());
        let geometry = self
            .geometry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let creation = *self.creation.lock().unwrap_or_else(|p| p.into_inner());
        let decision = self
            .decision
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let failure = self
            .failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let exit = self.exit.lock().unwrap_or_else(|p| p.into_inner()).clone();
        let observed_deadline = *self
            .deadline_observed
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let input_state = input_observation(self);
        let read = self.output_read.load(Ordering::SeqCst);
        let acknowledged = self.acknowledged.load(Ordering::SeqCst).min(read);
        let end = self.end.lock().unwrap_or_else(|p| p.into_inner()).clone();
        let closes = self
            .closes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let interrupt = *self.interrupt.lock().unwrap_or_else(|p| p.into_inner());
        let control_queued = self
            .control_queued
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let output_discard = self
            .output_discard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let in_closed = input_state.closed;
        let out_closed = self
            .output_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|lane| lane.settlement().reader_closed)
            .unwrap_or(false)
            || output_discard.is_some();
        let active = if matches!(launch, "reserved" | "creating")
            && !self.spawn_acked.load(Ordering::SeqCst)
        {
            Some(json!({
                "requestId": self.spawn_request.lock().unwrap_or_else(|p| p.into_inner()).clone(),
                "kind": "spawn-terminal",
            }))
        } else {
            self.control_active
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
                .map(|(request, kind)| json!({ "requestId": request, "kind": kind }))
        };
        let reclaimed = reclamation_proof(self);
        if reclaimed {
            let mut facts = self.escalation.lock().unwrap_or_else(|p| p.into_inner());
            facts
                .cleanup_completed_at
                .get_or_insert(ownership_core::monotonic_millis());
        }
        let cleanup = cleanup_leaves(self, reclaimed);
        json!({
            "version": 1,
            "revision": self.revision.load(Ordering::SeqCst).max(1),
            "streams": { "input": self.input_number, "output": self.output_number },
            "launch": { "state": launch, "pid": pid, "error": launch_error },
            "geometry": geometry.map(|(size, request)| json!({
                "cols": size.cols, "rows": size.rows, "requestId": request,
            })),
            "console": {
                "kind": "conpty",
                "creation": creation,
                "closeRequested": self.close_requested.load(Ordering::SeqCst),
                "closeReturned": self
                    .controller
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_ref()
                    .map(|controller| controller.observation().close_returned)
                    .unwrap_or(false),
            },
            "input": {
                "source": self.stdin.name(),
                "counters": {
                    "accepted": input_state.accepted,
                    "written": input_state.written,
                    "discarded": input_state.discarded,
                    "peerRead": null,
                    "retained": 0,
                },
                "fence": input_state.fence.clone().map(|(offset, _)| json!({
                    "finalOffset": offset,
                    "fence": if input_state.fence_applied {
                        "applied"
                    } else {
                        "queued"
                    },
                })),
                "closed": in_closed,
                "discarded": input_state.page.clone(),
            },
            "output": {
                "readOffset": read,
                "acknowledgedOffset": acknowledged,
                "end": end,
                "closed": out_closed,
                "discarded": output_discard,
            },
            "control": {
                "active": active,
                "queued": control_queued.into_iter()
                    .map(|(request, kind)| json!({ "requestId": request, "kind": kind }))
                    .collect::<Vec<_>>(),
            },
            "closes": closes,
            "interrupt": interrupt,
            "decision": decision,
            "failure": failure,
            "exit": exit,
            "deadline": observed_deadline.map(|(deadline, at)| json!({
                "deadlineNativeMs": deadline, "atNativeMs": at,
            })),
            "cleanup": cleanup,
        })
    }
}

pub fn state_of(shared: &Arc<Shared>, operation: &str) -> Option<Arc<TerminalState>> {
    shared
        .terminals
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(operation)
        .cloned()
}

fn reject(
    shared: &Arc<Shared>,
    request: &str,
    operation: &str,
    code: &str,
    message: &str,
) -> super::Result<()> {
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
        "requestId": request, "operationId": operation, "accepted": false,
        "error": { "code": code, "message": message },
    }))
}

pub fn reserve(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    if operation.is_empty() {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "operationId is required",
        );
    }
    if value.get("graph").is_some()
        || value.get("streams").is_some()
        || value.get("referenceBytes").and_then(Value::as_bool) == Some(true)
    {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "a terminal reservation cannot mix graph, byte or reference mode",
        );
    }
    let Some(terminal) = value.get("terminal") else {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "terminal settings are required",
        );
    };
    if terminal.get("version").and_then(Value::as_u64) != Some(TERMINAL_PROTOCOL) {
        return reject(
            shared,
            request,
            operation,
            "CAPABILITY_UNAVAILABLE",
            "terminalProtocol must be 1",
        );
    }
    let Some(geometry) = Geometry::parse(terminal) else {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "terminal geometry must be two positive integers at most 1000",
        );
    };
    let Some(stdin) = terminal.get("stdin").and_then(StdinMode::parse) else {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "terminal stdin must be closed, pipe or file",
        );
    };
    let Some(limits) = TerminalLimits::parse(value.get("limits")) else {
        return reject(
            shared,
            request,
            operation,
            "ARGUMENT_INVALID",
            "terminal limits are incomplete or out of range",
        );
    };
    if limits.per_pty < PTY_LANES {
        return reject(
            shared,
            request,
            operation,
            "CAPACITY_EXCEEDED",
            "the terminal needs two PTY lanes and the per-PTY budget is smaller",
        );
    }
    if limits.blocking_pool < BLOCKING_SLOTS as u64 {
        return reject(
            shared,
            request,
            operation,
            "CAPACITY_EXCEEDED",
            "the terminal needs two blocking-pool slots and the worker budget is smaller",
        );
    }
    if limits.processes == 0 || limits.ptys == 0 {
        return reject(
            shared,
            request,
            operation,
            "CAPACITY_EXCEEDED",
            "the terminal process or PTY budget is zero",
        );
    }
    {
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        if budget.live + budget.pending + BLOCKING_SLOTS > limits.blocking_pool as usize {
            return reject(
                shared,
                request,
                operation,
                "CAPACITY_EXCEEDED",
                "the worker blocking I/O budget is already committed",
            );
        }
        budget.pending += BLOCKING_SLOTS;
    }
    let mut charge = TerminalCharge {
        budget: Arc::clone(&shared.io_budget),
        threads: BLOCKING_SLOTS,
        pending: true,
        live: false,
    };
    let duplicate = {
        let reservations = shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let operations = shared.ops.lock().unwrap_or_else(|p| p.into_inner());
        let pipelines = shared.pipelines.lock().unwrap_or_else(|p| p.into_inner());
        let launching = shared.launching.lock().unwrap_or_else(|p| p.into_inner());
        operations.contains_key(operation)
            || pipelines.contains_key(operation)
            || launching.contains_key(operation)
            || reservations
                .values()
                .any(|entry| entry.operation == operation)
    };
    let full = shared
        .reservations
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .len()
        >= super::MAX_RESERVATIONS;
    if duplicate || full {
        charge.pending = false;
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(BLOCKING_SLOTS);
        return reject(
            shared,
            request,
            operation,
            if duplicate {
                "REQUEST_CONFLICT"
            } else {
                "CAPACITY_EXCEEDED"
            },
            if duplicate {
                "operation already reserved"
            } else {
                "reservation table is full"
            },
        );
    }
    let Some(input) = allocate_stream_number(&shared.next_stream) else {
        charge.pending = false;
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(BLOCKING_SLOTS);
        return reject(
            shared,
            request,
            operation,
            "STREAM_NUMBER_EXHAUSTED",
            "the exact stream-number ceiling was reached",
        );
    };
    let Some(output) = allocate_stream_number(&shared.next_stream) else {
        charge.pending = false;
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(BLOCKING_SLOTS);
        return reject(
            shared,
            request,
            operation,
            "STREAM_NUMBER_EXHAUSTED",
            "the exact stream-number ceiling was reached",
        );
    };
    let reservation_id = shared
        .next_reservation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    shared
        .reservations
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(
            reservation_id,
            super::Reservation {
                operation: operation.to_string(),
                streams: super::StreamIds {
                    stdin: Some(input),
                    stdout: output,
                    stderr: 0,
                },
                reference: None,
                pipeline: None,
                terminal: Some(TerminalReservation {
                    operation: operation.to_string(),
                    input,
                    output,
                    geometry,
                    stdin,
                    limits,
                    charge,
                }),
            },
        );
    let (producer, batch) = limits.output_bounds();
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
        "requestId": request, "operationId": operation,
        "reservationId": reservation_id,
        "terminalProtocol": TERMINAL_PROTOCOL,
        "terminal": {
            "cols": geometry.cols, "rows": geometry.rows,
            "streams": { "input": input, "output": output },
        },
        "outputCredit": {
            "producerBufferedBytes": producer,
            "maxBatchBytes": batch,
        },
    }))
}

const ATTACH_WAIT_MS: u64 = 10_000;
const TICK_MS: u64 = 20;

struct SpawnSpec {
    executable: std::path::PathBuf,
    args: Vec<std::ffi::OsString>,
    command_line: Option<std::ffi::OsString>,
    cwd: Option<std::path::PathBuf>,
    environment: ownership_core::Environment,
    deadline: u64,
    file: Option<std::path::PathBuf>,
}

pub fn spawn(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request = value
        .get("requestId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let Some(reservation_id) = value.get("reservationId").and_then(Value::as_u64) else {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "reservationId is required",
        );
    };
    if value.get("terminalProtocol").and_then(Value::as_u64) != Some(TERMINAL_PROTOCOL) {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "CAPABILITY_UNAVAILABLE",
            "terminalProtocol must be 1",
        );
    }
    let session = value.get("sessionId").and_then(Value::as_str).unwrap_or("");
    if session != shared.owner.session_id {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "sessionId does not match this worker session",
        );
    }
    if value.get("generation").and_then(Value::as_u64) != Some(shared.owner.generation) {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "STREAM_STALE_INCARNATION",
            "the session generation is stale",
        );
    }
    let reservation = shared
        .reservations
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(&reservation_id);
    let Some(mut reservation) = reservation else {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "STREAM_UNBOUND",
            "unknown terminal reservation",
        );
    };
    let Some(terminal) = reservation.terminal.take() else {
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "the reservation is not a terminal",
        );
    };
    if terminal.operation != operation {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "STREAM_UNBOUND",
            "reservation belongs to another operation",
        );
    }
    let geometry = Geometry::parse(value.get("terminal").unwrap_or(&Value::Null));
    if geometry != Some(terminal.geometry) {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "REQUEST_CONFLICT",
            "spawn geometry differs from the reservation",
        );
    }
    let stdin = value
        .get("stdin")
        .and_then(|stdin| stdin.get("mode"))
        .and_then(StdinMode::parse);
    if stdin != Some(terminal.stdin) {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "REQUEST_CONFLICT",
            "spawn stdin differs from the reservation",
        );
    }
    let executable = value
        .get("executable")
        .and_then(Value::as_str)
        .unwrap_or("");
    if executable.is_empty() {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "executable is required",
        );
    }
    let command_line = value
        .get("commandLine")
        .and_then(Value::as_str)
        .map(std::ffi::OsString::from);
    let mut args = Vec::new();
    if let Some(items) = value.get("argv") {
        let Some(items) = items.as_array() else {
            reservation.terminal = Some(terminal);
            shared
                .reservations
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(reservation_id, reservation);
            return reject_spawn(
                shared,
                &request,
                &operation,
                "ARGUMENT_INVALID",
                "argv must be an array of strings",
            );
        };
        for item in items {
            match item.as_str() {
                Some(text) => args.push(std::ffi::OsString::from(text)),
                None => {
                    reservation.terminal = Some(terminal);
                    shared
                        .reservations
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(reservation_id, reservation);
                    return reject_spawn(
                        shared,
                        &request,
                        &operation,
                        "ARGUMENT_INVALID",
                        "argv must be an array of strings",
                    );
                }
            }
        }
    }
    if args.is_empty() == command_line.is_none() {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "exactly one of argv or commandLine is required",
        );
    }
    let environment = match value.get("env") {
        Some(Value::Array(items)) => ownership_core::Environment::Captured(
            items
                .iter()
                .filter_map(|item| {
                    Some((
                        std::ffi::OsString::from(item.get(0)?.as_str()?),
                        std::ffi::OsString::from(item.get(1)?.as_str()?),
                    ))
                })
                .collect(),
        ),
        _ => ownership_core::Environment::Inherited,
    };
    let file = value
        .get("stdin")
        .and_then(|stdin| stdin.get("path"))
        .and_then(Value::as_str)
        .map(std::path::PathBuf::from);
    if terminal.stdin == StdinMode::File && file.is_none() {
        reservation.terminal = Some(terminal);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reservation_id, reservation);
        return reject_spawn(
            shared,
            &request,
            &operation,
            "ARGUMENT_INVALID",
            "file stdin requires a path",
        );
    }
    let spec = SpawnSpec {
        executable: std::path::PathBuf::from(executable),
        args,
        command_line,
        cwd: value
            .get("cwd")
            .and_then(Value::as_str)
            .map(std::path::PathBuf::from),
        environment,
        deadline: value
            .get("deadlineNativeMs")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        file,
    };
    let job = match Job::create() {
        Ok(job) => Arc::new(job),
        Err(_) => {
            reservation.terminal = Some(terminal);
            shared
                .reservations
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(reservation_id, reservation);
            return reject_spawn(
                shared,
                &request,
                &operation,
                "NATIVE_ERROR",
                "the terminal Job could not be created",
            );
        }
    };
    let limits = terminal.limits;
    let (return_tx, return_rx) = std::sync::mpsc::channel();
    let mut charge = terminal.charge;
    charge.promote();
    let state = Arc::new(TerminalState {
        operation_id: operation.clone(),
        reservation_id,
        input_number: terminal.input,
        output_number: terminal.output,
        requested: terminal.geometry,
        stdin: terminal.stdin,
        limits,
        job: Arc::clone(&job),
        controller: Mutex::new(None),
        input_lane: Mutex::new(None),
        output_lane: Mutex::new(None),
        child: Mutex::new(None),
        launch: Mutex::new("reserved"),
        launch_error: Mutex::new(None),
        creation: Mutex::new("not-started"),
        geometry: Mutex::new(None),
        decision: Mutex::new(None),
        failure: Mutex::new(None),
        scheduled_deadline: Mutex::new(spec.deadline),
        deadline_observed: Mutex::new(None),
        exit: Mutex::new(None),
        cancel: AtomicBool::new(false),
        grace: Mutex::new(None),
        input_facts: Mutex::new(InputObservation::default()),
        startup: Mutex::new(StartupPhase::Pending),
        credit_started: AtomicBool::new(false),
        credited_written: AtomicU64::new(0),
        acknowledged: AtomicU64::new(0),
        output_read: AtomicU64::new(0),
        revision: AtomicU64::new(1),
        record: Mutex::new(None),
        terminal_sent: AtomicBool::new(false),
        released: AtomicBool::new(false),
        release_pending: AtomicBool::new(false),
        answer_enqueued: AtomicBool::new(false),
        input_started: AtomicBool::new(false),
        output_started: AtomicBool::new(false),
        controller_started: AtomicBool::new(false),
        input_joining: AtomicBool::new(false),
        output_joining: AtomicBool::new(false),
        controller_joining: AtomicBool::new(false),
        final_reply: Mutex::new(None),
        release_request: Mutex::new(None),
        release_lock: Mutex::new(()),
        publish_gate: Mutex::new(()),
        pending_spawn_ack: Mutex::new(None),
        input_joined: AtomicBool::new(false),
        output_joined: AtomicBool::new(false),
        controller_joined: AtomicBool::new(false),
        threads: Mutex::new(Vec::new()),
        charge: Mutex::new(Some(charge)),
        spawn_request: Mutex::new(request.clone()),
        spawn_acked: AtomicBool::new(false),
        end: Mutex::new(None),
        output_discard: Mutex::new(None),
        closes: Mutex::new(Vec::new()),
        interrupt: Mutex::new("not-requested"),
        control_active: Mutex::new(None),
        control_queued: Mutex::new(Vec::new()),
        close_returned: AtomicBool::new(false),
        permit: Arc::new(AtomicBool::new(true)),
        stop_sent: AtomicBool::new(false),
        stop_retry_at: Mutex::new(None),
        cancel_prepared: AtomicBool::new(false),
        exit_close_issued: AtomicBool::new(false),
        escalation: Mutex::new(EscalationFacts::default()),
        published: Mutex::new(None),
        drain: Mutex::new(None),
        pending_gaps: Mutex::new(VecDeque::new()),
        resize_geometry: Mutex::new(VecDeque::new()),
        close_requested: AtomicBool::new(false),
        progress_sent: Mutex::new((0, 0, 0)),
        delivery: Mutex::new(DeliverySlot::default()),
        pending_ack: Mutex::new(None),
        pending_end: Mutex::new(None),
        return_tx,
        return_rx: Mutex::new(return_rx),
        next_token: AtomicU64::new(1),
    });
    insert_streams(shared, &state);
    shared
        .terminals
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(operation.clone(), Arc::clone(&state));
    let pump_shared = Arc::clone(shared);
    let pump_state = Arc::clone(&state);
    let spawned = std::thread::Builder::new()
        .name(format!("terminal-{operation}"))
        .spawn(move || pump(pump_shared, pump_state, spec));
    match spawned {
        Ok(thread) => {
            state
                .threads
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(thread);
            Ok(())
        }
        Err(_) => {
            let _ = job.terminate(0);
            // No startup ever ran: no effect exists, so absence is proved.
            startup_settle(&state);
            let request = state
                .spawn_request
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            reject_spawn(
                shared,
                &request,
                &operation,
                "NATIVE_ERROR",
                "the terminal lane did not start",
            )
        }
    }
}

fn with_input<R>(state: &TerminalState, adopt: impl FnOnce(&mut InputObservation) -> R) -> R {
    let mut slot = state.input_facts.lock().unwrap_or_else(|p| p.into_inner());
    adopt(&mut slot)
}

fn input_observation(state: &TerminalState) -> InputObservation {
    with_input(state, |input| input.clone())
}

fn input_counters(state: &TerminalState) -> (u64, u64, u64) {
    with_input(state, |input| {
        (input.accepted, input.written, input.discarded)
    })
}

fn settled_input(settle: &ownership_core::InputSettlement) -> (u64, u64, u64) {
    (
        settle.accepted_offset,
        settle.written_prefix,
        settle
            .discard_queued
            .iter()
            .chain(settle.discard_active.iter())
            .map(|range| range.to.saturating_sub(range.from))
            .fold(0u64, u64::saturating_add),
    )
}

fn discard_ranges(settle: &ownership_core::InputSettlement, number: u64) -> Vec<Value> {
    let mut ranges = Vec::new();
    for range in settle
        .discard_queued
        .iter()
        .chain(settle.discard_active.iter())
    {
        ranges.push(json!({
            "streamNumber": number, "direction": "in",
            "start": range.from, "end": range.to, "cause": "cancel-discard",
        }));
    }
    ranges
}

fn adopt_observation(
    state: &TerminalState,
    settle: &ownership_core::InputSettlement,
    number: u64,
    ranges: Vec<Value>,
    fence: Option<(u64, String)>,
) -> Option<(u64, u64, u64, bool)> {
    let (accepted, written, discarded) = settled_input(settle);
    let fence_applied = settle.fence_applied;
    let closed = settle.writer_closed;
    with_input(state, |input| {
        if let Some((offset, request)) = fence {
            match input.fence.as_ref() {
                Some((known, _)) if *known != offset => return None,
                Some(_) => {}
                None => input.fence = Some((offset, request)),
            }
        }
        input.accepted = accepted;
        input.written = written;
        input.discarded = discarded;
        input.fence_applied = fence_applied;
        input.closed = input.closed || closed;
        merge_discard_page(&mut input.page, number, ranges);
        Some((accepted, written, discarded, fence_applied))
    })
}

fn merge_discard_page(page: &mut Option<Value>, number: u64, ranges: Vec<Value>) {
    let mut pairs: Vec<(u64, u64)> = Vec::new();
    let mut cause = "cancel-discard".to_string();
    if let Some(existing) = page.as_ref() {
        for item in existing
            .get("ranges")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let (Some(start), Some(end)) = (
                item.get("start").and_then(Value::as_u64),
                item.get("end").and_then(Value::as_u64),
            ) else {
                continue;
            };
            if let Some(text) = item.get("cause").and_then(Value::as_str) {
                cause = text.to_string();
            }
            pairs.push((start, end));
        }
    }
    for item in ranges {
        let (Some(start), Some(end)) = (
            item.get("start").and_then(Value::as_u64),
            item.get("end").and_then(Value::as_u64),
        ) else {
            continue;
        };
        if let Some(text) = item.get("cause").and_then(Value::as_str) {
            cause = text.to_string();
        }
        pairs.push((start, end));
    }
    if pairs.is_empty() {
        return;
    }
    // Published range records are immutable: sort and dedupe exactly, never
    // merge adjacent or overlapping records into a new range.
    pairs.retain(|(start, end)| end > start);
    pairs.sort_unstable();
    pairs.dedup();
    if pairs.is_empty() {
        return;
    }
    let retained = pairs.len();
    let entries: Vec<Value> = pairs
        .iter()
        .map(|(start, end)| {
            json!({
                "streamNumber": number, "direction": "in",
                "start": start, "end": end, "cause": cause,
            })
        })
        .collect();
    *page = Some(json!({
        "streamNumber": number, "direction": "in",
        "ranges": entries,
        "nextCursor": null, "truncated": false,
        "retainedRanges": retained,
    }));
}

fn revision_for(state: &TerminalState, signature: &str) -> (u64, bool) {
    let mut published = state.published.lock().unwrap_or_else(|p| p.into_inner());
    if let Some((known, revision, delivered)) = published.as_ref() {
        if known == signature {
            return (*revision, *delivered);
        }
    }
    let revision = state.revision.fetch_add(1, Ordering::SeqCst) + 1;
    *published = Some((signature.to_string(), revision, false));
    (revision, false)
}

fn mark_delivered(state: &TerminalState, revision: u64) {
    let mut published = state.published.lock().unwrap_or_else(|p| p.into_inner());
    if let Some((_, known, delivered)) = published.as_mut() {
        if *known == revision {
            *delivered = true;
        }
    }
}

fn reply_snapshot(state: &Arc<TerminalState>) -> Value {
    let mut snapshot = state.snapshot();
    snapshot["revision"] = Value::Null;
    let signature = serde_json::to_string(&snapshot).unwrap_or_default();
    let (revision, _) = revision_for(state.as_ref(), &signature);
    snapshot["revision"] = json!(revision);
    snapshot
}

fn end_fact(end: &ownership_core::OutputEnd) -> (Value, u64) {
    match end {
        ownership_core::OutputEnd::Eof {
            at_native_ms,
            read_prefix,
        } => (
            json!({ "kind": "eof", "finalOffset": read_prefix, "atNativeMs": at_native_ms }),
            *read_prefix,
        ),
        ownership_core::OutputEnd::ForcedClose {
            at_native_ms,
            read_prefix,
        } => (
            json!({
                "kind": "forced-close", "observedOffset": read_prefix,
                "atNativeMs": at_native_ms, "cause": "cancel-discard",
            }),
            *read_prefix,
        ),
        ownership_core::OutputEnd::Failed {
            at_native_ms,
            read_prefix,
        } => (
            json!({
                "kind": "forced-close", "observedOffset": read_prefix,
                "atNativeMs": at_native_ms, "cause": "stream-reset",
            }),
            *read_prefix,
        ),
    }
}

fn gap_page(stream: u64, direction: &str, ranges: &[(u64, u64)], cause: &str) -> Value {
    let entries: Vec<Value> = ranges
        .iter()
        .map(|(from, to)| {
            json!({
                "streamNumber": stream, "direction": direction,
                "start": from, "end": to, "cause": cause,
            })
        })
        .collect();
    json!({
        "streamNumber": stream, "direction": direction,
        "ranges": entries, "nextCursor": null, "truncated": false,
        "retainedRanges": ranges.len(),
    })
}

fn refusal_snapshot(
    operation: &str,
    reservation_id: u64,
    input: u64,
    output: u64,
    _geometry: Option<Geometry>,
    stdin: StdinMode,
    error: Value,
) -> Value {
    json!({
        "version": 1, "revision": 1,
        "streams": { "input": input, "output": output },
        "launch": { "state": "not-launched", "pid": null, "error": null },
        "geometry": null,
        "console": {
            "kind": "conpty", "creation": "not-started",
            "closeRequested": false, "closeReturned": false,
        },
        "input": {
            "source": stdin.name(),
            "counters": { "accepted": 0, "written": 0, "discarded": 0, "peerRead": null, "retained": 0 },
            "fence": null, "closed": false, "discarded": null,
        },
        "output": { "readOffset": 0, "acknowledgedOffset": 0, "end": null, "closed": false, "discarded": null },
        "control": { "active": null, "queued": [] },
        "closes": [], "interrupt": "not-requested", "decision": null,
        "failure": error, "exit": null, "deadline": null,
        "cleanup": {
            "termination": "not-requested",
            "jobEmptiness": "unknown",
            "pendingIo": "none",
            "finalization": "pending",
            "certainty": "uncertain",
        },
        "operationId": operation, "reservationId": reservation_id,
    })
}

fn queue_gap(state: &Arc<TerminalState>, gap: Value) {
    let mut queue = state.pending_gaps.lock().unwrap_or_else(|p| p.into_inner());
    if queue.len() < 4 {
        queue.push_back(gap);
        return;
    }
    drop(queue);
    let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
    if failure.is_none() {
        *failure = Some(json!({
            "code": "NATIVE_ERROR", "phase": "publication", "retryable": false,
            "message": "the gap publication queue is full", "certainty": "proved",
        }));
    }
}

fn flush_gaps(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    loop {
        let mut queue = state.pending_gaps.lock().unwrap_or_else(|p| p.into_inner());
        let Some(gap) = queue.front() else {
            return;
        };
        let number = gap.get("streamNumber").and_then(Value::as_u64).unwrap_or(0);
        if shared
            .send_control(ownership_core::frame::frame_type::GAP, number, gap)
            .is_err()
        {
            return;
        }
        queue.pop_front();
    }
}

fn finish_drain(state: &Arc<TerminalState>) {
    let due = state
        .drain
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some_and(|deadline| ownership_core::monotonic_millis() >= deadline);
    if !due {
        return;
    }
    let owned = {
        let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        if slot.in_flight || slot.borrowed || slot.sent {
            return;
        }
        slot.take_unsent()
    };
    if let Some(batch) = owned {
        let mut guard = state.output_lane.lock().unwrap_or_else(|p| p.into_inner());
        match guard.as_mut() {
            // The host never received these bytes: accept a zero prefix and let
            // disposal publish the exact retained range as a gap.
            Some(lane) => match lane.settle_batch(batch, 0) {
                Ok(ack) => {
                    if let ownership_core::OutputAck::Acknowledged {
                        acknowledged_prefix,
                        ..
                    } = ack
                    {
                        state
                            .acknowledged
                            .store(acknowledged_prefix, Ordering::SeqCst);
                    }
                    drop(guard);
                    state
                        .delivery
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .settled_borrowed();
                }
                Err((_, returned)) => {
                    drop(guard);
                    state
                        .delivery
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .restore_unsent(returned);
                }
            },
            None => {
                drop(guard);
                state
                    .delivery
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .restore_unsent(batch);
            }
        }
    }
    let outstanding = {
        let slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        !slot.idle()
    };
    if outstanding {
        return;
    }
    let Some(lane) = state
        .output_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take()
    else {
        return;
    };
    let disposal = lane.dispose_retained();
    *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
    let range = match disposal {
        ownership_core::OutputDisposal::Disposed {
            discarded: Some(range),
        }
        | ownership_core::OutputDisposal::AlreadyDisposed {
            discarded: Some(range),
        } => Some(range),
        _ => None,
    };
    if let Some(range) = range {
        let mut page = state
            .output_discard
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if page.is_none() {
            *page = Some(gap_page(
                state.output_number,
                "out",
                &[(range.from, range.to)],
                "stream-reset",
            ));
            drop(page);
            queue_gap(
                state,
                json!({
                    "v": 1, "kind": "gap", "operationId": state.operation_id,
                    "streamNumber": state.output_number, "direction": "out",
                    "start": range.from, "end": range.to, "cause": "stream-reset",
                }),
            );
        }
    }
}

fn insert_streams(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let mut streams = shared.streams.lock().unwrap_or_else(|p| p.into_inner());
    streams.insert(
        state.input_number,
        Arc::new(super::StreamState {
            operation: state.operation_id.clone(),
            direction: ownership_core::frame::Direction::In,
            number: state.input_number,
            out_credit: AtomicU64::new(0),
            in_credit: AtomicU64::new(if state.stdin == StdinMode::Pipe {
                super::STDIN_CREDIT_INITIAL.min(state.limits.queued_per_stream)
            } else {
                0
            }),
            ack: Mutex::new(None),
            ack_cv: std::sync::Condvar::new(),
            opened: AtomicBool::new(false),
            sent_offset: AtomicU64::new(0),
        }),
    );
    streams.insert(
        state.output_number,
        Arc::new(super::StreamState {
            operation: state.operation_id.clone(),
            direction: ownership_core::frame::Direction::Out,
            number: state.output_number,
            out_credit: AtomicU64::new(super::OUTPUT_CREDIT_INITIAL),
            in_credit: AtomicU64::new(0),
            ack: Mutex::new(None),
            ack_cv: std::sync::Condvar::new(),
            opened: AtomicBool::new(false),
            sent_offset: AtomicU64::new(0),
        }),
    );
}

fn remove_streams(shared: &Arc<Shared>, state: &TerminalState) {
    let mut streams = shared.streams.lock().unwrap_or_else(|p| p.into_inner());
    streams.remove(&state.input_number);
    streams.remove(&state.output_number);
}

fn pump(shared: Arc<Shared>, state: Arc<TerminalState>, spec: SpawnSpec) {
    if !start_effects(&shared, &state, spec) {
        // No native child exists; the retained owner still needs bounded
        // release/publication maintenance.
    }
    wait_attach(&shared, &state);
    let mut last_snapshot = 0u64;
    loop {
        if shared.shutdown.load(Ordering::SeqCst) {
            state.cancel.store(true, Ordering::SeqCst);
            note_cancel(&state);
        }
        recover_start(&shared, &state);
        observe(&state);
        service_output(&shared, &state);
        flush_end(&shared.publication, shared.epoch, &state);
        close_after_exit(&state);
        finish_drain(&state);
        flush_gaps(&shared, &state);
        flush_release(&shared, &state);
        flush_spawn_ack(&shared, &state);
        flush_opens(&shared, &state);
        refresh_close_directions(&state);
        pump_input(&shared, &state);
        pump_control(&state);
        publish_progress(&shared, &state);
        commit_decision(&state);
        settle_exit(&state);
        publish_record(&shared, &state);
        retire_finished(&state);
        let now = ownership_core::monotonic_millis();
        if now.saturating_sub(last_snapshot) >= 100
            || state
                .decision
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
        {
            last_snapshot = now;
            let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
            let mut snapshot = state.snapshot();
            snapshot["revision"] = Value::Null;
            let signature = serde_json::to_string(&snapshot).unwrap_or_default();
            let (revision, delivered) = revision_for(state.as_ref(), &signature);
            if !delivered {
                snapshot["revision"] = json!(revision);
                if shared
                    .send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "terminal-state",
                        "operationId": state.operation_id, "reservationId": state.reservation_id,
                        "terminal": snapshot,
                    }))
                    .is_ok()
                {
                    mark_delivered(state.as_ref(), revision);
                }
            }
        }
        if state.released.load(Ordering::SeqCst)
            && state.terminal_sent.load(Ordering::SeqCst)
            && !state.release_pending.load(Ordering::SeqCst)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(TICK_MS));
    }
    finalize_on_exit(&shared, &state);
}

struct StartupClaim<'a>(&'a Arc<TerminalState>);

impl Drop for StartupClaim<'_> {
    fn drop(&mut self) {
        startup_settle(self.0);
    }
}

fn start_effects(shared: &Arc<Shared>, state: &Arc<TerminalState>, spec: SpawnSpec) -> bool {
    startup_begin(state);
    let _claim = StartupClaim(state);
    start_effects_inner(shared, state, spec)
}

fn start_effects_inner(shared: &Arc<Shared>, state: &Arc<TerminalState>, spec: SpawnSpec) -> bool {
    if state.cancel.load(Ordering::SeqCst) || !state.permit.load(Ordering::SeqCst) {
        let error = json!({
            "code": "NATIVE_ERROR", "phase": "launch", "retryable": true,
            "message": "cancelled before creation", "certainty": "uncertain",
        });
        *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = "not-launched";
        *state.failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(error.clone());
        send_ack(shared, state, false, Some(error));
        return false;
    }
    let feed = match spec.file.as_ref() {
        Some(path) => match std::fs::File::open(path) {
            Ok(file) => match ownership_core::InputFeed::file(file) {
                Ok(feed) => feed,
                Err(error) => {
                    fail_start(
                        shared,
                        state,
                        error.code(),
                        "the captured input file could not be owned",
                    );
                    return false;
                }
            },
            Err(_) => {
                fail_start(
                    shared,
                    state,
                    "ARGUMENT_INVALID",
                    "the captured input file could not be opened",
                );
                return false;
            }
        },
        None => ownership_core::InputFeed::User,
    };
    let (input_read, writer) = match ownership_core::create_input_pipe(Some(64 * 1024)) {
        Ok(pair) => pair,
        Err(_) => {
            fail_start(
                shared,
                state,
                "NATIVE_ERROR",
                "the input pipe could not be created",
            );
            return false;
        }
    };
    let (output_write, reader) = match ownership_core::create_output_pipe(Some(64 * 1024)) {
        Ok(pair) => pair,
        Err(_) => {
            fail_start(
                shared,
                state,
                "NATIVE_ERROR",
                "the output pipe could not be created",
            );
            return false;
        }
    };
    let (producer, batch) = state.limits.output_bounds();
    let output_limits = match ownership_core::OutputLimits::new(producer as usize, batch as usize) {
        Ok(limits) => limits,
        Err(_) => {
            fail_start(
                shared,
                state,
                "CAPACITY_EXCEEDED",
                "the output bounds are invalid",
            );
            return false;
        }
    };
    state.output_started.store(true, Ordering::SeqCst);
    let output =
        match ownership_core::ConsoleOutputLane::start(reader, state.reservation_id, output_limits)
        {
            ownership_core::OutputStart::Started(lane) => lane,
            ownership_core::OutputStart::Refused { error, .. } => {
                state.output_started.store(false, Ordering::SeqCst);
                fail_start(shared, state, error.code(), "the output lane did not start");
                return false;
            }
        };
    let ready = output.ready();
    *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(output);
    let input_limits = match ownership_core::InputLimits::new(
        state.limits.queued_per_stream as usize,
        state.limits.active_input_bytes() as usize,
    ) {
        Ok(limits) => limits,
        Err(_) => {
            fail_start(
                shared,
                state,
                "CAPACITY_EXCEEDED",
                "the input bounds are invalid",
            );
            return false;
        }
    };
    state.input_started.store(true, Ordering::SeqCst);
    let input = match ownership_core::ConsoleInputLane::start(
        writer,
        state.reservation_id,
        input_limits,
        feed,
    ) {
        ownership_core::InputStart::Started(lane) => lane,
        ownership_core::InputStart::Refused { error, .. } => {
            state.input_started.store(false, Ordering::SeqCst);
            fail_start(shared, state, error.code(), "the input lane did not start");
            return false;
        }
    };
    *state.input_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(input);
    let reservation = match ownership_core::ConsoleControlReservation::new(64, 256) {
        Ok(reservation) => reservation,
        Err(_) => {
            fail_start(
                shared,
                state,
                "CAPACITY_EXCEEDED",
                "the control reservation is invalid",
            );
            return false;
        }
    };
    state.controller_started.store(true, Ordering::SeqCst);
    let mut controller = match ownership_core::ConsoleController::prepare(reservation) {
        Ok(controller) => controller,
        Err(error) => {
            state.controller_started.store(false, Ordering::SeqCst);
            fail_start(
                shared,
                state,
                error.code(),
                "the console controller could not be prepared",
            );
            return false;
        }
    };
    let Ok(size) = ownership_core::ConsoleSize::new(state.requested.cols, state.requested.rows)
    else {
        retain_controller(state, controller);
        fail_start(
            shared,
            state,
            "ARGUMENT_INVALID",
            "the console geometry is invalid",
        );
        return false;
    };
    let Ok(key) = ownership_core::ConsoleCommandKey::new(format!("spawn-{}", state.operation_id))
    else {
        retain_controller(state, controller);
        fail_start(
            shared,
            state,
            "ARGUMENT_INVALID",
            "the spawn command key is invalid",
        );
        return false;
    };
    let issued = controller.start(ownership_core::ConsoleStartRequest {
        key,
        size,
        spec: ownership_core::ConsoleLaunchSpec {
            executable: spec.executable,
            args: spec.args,
            command_line: spec.command_line,
            cwd: spec.cwd,
            environment: spec.environment,
        },
        job: Arc::clone(&state.job),
        input_read,
        output_write,
        output_ready: ready,
        launch_permit: Arc::new(Permit(Arc::clone(&state.permit))),
    });
    if !matches!(issued, ownership_core::ConsoleStartIssue::Issued) {
        retain_controller(state, controller);
        fail_start(
            shared,
            state,
            "NATIVE_ERROR",
            "the console controller refused the start",
        );
        return false;
    }
    retain_controller(state, controller);
    *state.creation.lock().unwrap_or_else(|p| p.into_inner()) = "pending";
    *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = "creating";
    true
}

fn activate_input(state: &Arc<TerminalState>) {
    if let Some(input) = state
        .input_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
    {
        let _ = input.activate();
        if state.stdin == StdinMode::Closed {
            let _ = input.fence(0, ownership_core::monotonic_millis());
            let operation = state.operation_id.clone();
            with_input(state, |input| {
                if input.fence.is_none() {
                    input.fence = Some((0, operation));
                }
            });
        }
    }
}

/// The created-owner timeout refusal. It is a launch observation, not a proved
/// protocol fact: the host error map admits only proved/uncertain, so pending
/// would be projected as a proved violation.
fn creating_timeout_error() -> Value {
    json!({
        "code": "NATIVE_ERROR", "phase": "launch", "retryable": true,
        "message": "the console client creation is still pending",
        "certainty": "uncertain",
    })
}

fn wait_attach(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let deadline = Instant::now() + Duration::from_millis(ATTACH_WAIT_MS);
    loop {
        let observation = state
            .controller
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|controller| controller.observation());
        let Some(observation) = observation else {
            break;
        };
        match observation.attach {
            ownership_core::ConsoleAttachObservation::Launched => {
                *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = "launched";
                *state.creation.lock().unwrap_or_else(|p| p.into_inner()) = "created";
                let request_id = state
                    .spawn_request
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                *state.geometry.lock().unwrap_or_else(|p| p.into_inner()) =
                    Some((state.requested, request_id));
                let child = state
                    .controller
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_mut()
                    .and_then(|controller| controller.take_child());
                *state.child.lock().unwrap_or_else(|p| p.into_inner()) = child;
                activate_input(state);
                send_open(shared, state.input_number, "terminal-input");
                send_open(shared, state.output_number, "terminal-output");
                send_ack(shared, state, true, None);
                return;
            }
            ownership_core::ConsoleAttachObservation::Failed
            | ownership_core::ConsoleAttachObservation::Skipped => {
                let error = observation
                    .first_error
                    .as_ref()
                    .map(core_error_json)
                    .unwrap_or_else(|| {
                        json!({
                            "code": "NATIVE_ERROR", "phase": "launch", "retryable": false,
                            "message": "the client did not attach", "certainty": "proved",
                        })
                    });
                let launch = if observation.create
                    == ownership_core::ConsoleCreateObservation::Failed
                    || observation.attach == ownership_core::ConsoleAttachObservation::Skipped
                {
                    if observation.create == ownership_core::ConsoleCreateObservation::Created {
                        "not-launched"
                    } else {
                        "failed"
                    }
                } else {
                    "failed"
                };
                *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = launch;
                *state.launch_error.lock().unwrap_or_else(|p| p.into_inner()) =
                    if launch == "failed" {
                        Some(error.clone())
                    } else {
                        None
                    };
                *state.failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(error.clone());
                *state.creation.lock().unwrap_or_else(|p| p.into_inner()) =
                    if observation.create == ownership_core::ConsoleCreateObservation::Created {
                        "created"
                    } else {
                        "failed"
                    };
                send_ack(shared, state, false, Some(error));
                let _ = state.job.terminate(0);
                return;
            }
            _ => {}
        }
        if Instant::now() >= deadline {
            let error = creating_timeout_error();
            send_ack(shared, state, false, Some(error));
            return;
        }
        std::thread::sleep(Duration::from_millis(TICK_MS));
    }
}

fn recover_start(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let launch = *state.launch.lock().unwrap_or_else(|p| p.into_inner());
    if launch == "launched" || launch == "failed" || launch == "not-launched" {
        return;
    }
    let observation = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|controller| controller.observation());
    let Some(observation) = observation else {
        return;
    };
    match observation.attach {
        ownership_core::ConsoleAttachObservation::Launched => {
            *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = "launched";
            *state.creation.lock().unwrap_or_else(|p| p.into_inner()) = "created";
            let request_id = state
                .spawn_request
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            *state.geometry.lock().unwrap_or_else(|p| p.into_inner()) =
                Some((state.requested, request_id));
            let child = state
                .controller
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
                .and_then(|controller| controller.take_child());
            *state.child.lock().unwrap_or_else(|p| p.into_inner()) = child;
            activate_input(state);
            send_open(shared, state.input_number, "terminal-input");
            send_open(shared, state.output_number, "terminal-output");
        }
        ownership_core::ConsoleAttachObservation::Failed
        | ownership_core::ConsoleAttachObservation::Skipped => {
            let launch = if observation.create == ownership_core::ConsoleCreateObservation::Failed {
                "failed"
            } else {
                "not-launched"
            };
            *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = launch;
            *state.creation.lock().unwrap_or_else(|p| p.into_inner()) =
                if observation.create == ownership_core::ConsoleCreateObservation::Created {
                    "created"
                } else {
                    "failed"
                };
            let error = observation
                .first_error
                .as_ref()
                .map(core_error_json)
                .unwrap_or_else(|| {
                    json!({
                        "code": "NATIVE_ERROR", "phase": "launch", "retryable": false,
                        "message": "the client did not attach", "certainty": "proved",
                    })
                });
            *state.launch_error.lock().unwrap_or_else(|p| p.into_inner()) = if launch == "failed" {
                Some(error.clone())
            } else {
                None
            };
            *state.failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(error);
        }
        _ => {}
    }
}

fn fail_start(shared: &Arc<Shared>, state: &Arc<TerminalState>, code: &str, message: &str) {
    let error = json!({
        "code": code, "phase": "launch", "retryable": false,
        "message": message, "certainty": "proved",
    });
    *state.launch.lock().unwrap_or_else(|p| p.into_inner()) = "failed";
    *state.launch_error.lock().unwrap_or_else(|p| p.into_inner()) = Some(error.clone());
    *state.failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(error.clone());
    *state.creation.lock().unwrap_or_else(|p| p.into_inner()) = "not-started";
    send_ack(shared, state, false, Some(error));
}

fn send_open(shared: &Arc<Shared>, number: u64, kind: &str) {
    if let Some(stream) = super::stream_of(shared, number) {
        if shared.send_open_kind(&stream, kind).is_ok() {
            stream.opened.store(true, Ordering::SeqCst);
        }
    }
}

fn flush_opens(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    if *state.launch.lock().unwrap_or_else(|p| p.into_inner()) != "launched" {
        return;
    }
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    for (number, kind) in [
        (state.input_number, "terminal-input"),
        (state.output_number, "terminal-output"),
    ] {
        if let Some(stream) = super::stream_of(shared, number) {
            if !stream.opened.load(Ordering::SeqCst) && shared.send_open_kind(&stream, kind).is_ok()
            {
                stream.opened.store(true, Ordering::SeqCst);
            }
        }
    }
}

fn flush_spawn_ack(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let frame = state
        .pending_spawn_ack
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let Some(frame) = frame else {
        return;
    };
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if shared.send_status(&frame).is_ok() {
        state
            .pending_spawn_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        state.spawn_acked.store(true, Ordering::SeqCst);
    }
}

fn send_ack(
    shared: &Arc<Shared>,
    state: &Arc<TerminalState>,
    accepted: bool,
    error: Option<Value>,
) {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let request = state
        .spawn_request
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let frame = json!({
        "v": 1, "epoch": shared.epoch, "kind": "spawn-terminal-ack",
        "requestId": request, "operationId": state.operation_id,
        "reservationId": state.reservation_id,
        "accepted": accepted, "error": error,
        "terminal": reply_snapshot(state),
    });
    let revision = frame
        .get("terminal")
        .and_then(|terminal| terminal.get("revision"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let delivered = shared.send_status(&frame).is_ok();
    if delivered {
        state
            .pending_spawn_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        state.spawn_acked.store(true, Ordering::SeqCst);
        if revision > 0 {
            mark_delivered(state.as_ref(), revision);
        }
    } else {
        *state
            .pending_spawn_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(frame);
        state.spawn_acked.store(false, Ordering::SeqCst);
    }
}

fn core_error_json(error: &ownership_core::error::CoreError) -> Value {
    let mut frame = json!({
        "code": error.code(), "phase": "launch", "retryable": false,
        "message": error.message(), "certainty": "proved",
    });
    // The public parser refuses a present null, so an absent win32 code must be
    // absent from the frame rather than serialized as null.
    if let Some(code) = error.win32_code() {
        frame["nativeCode"] = json!(code);
    }
    frame
}

fn observe(state: &Arc<TerminalState>) {
    let exit = state
        .child
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .and_then(|child| child.observed_exit_code().ok().flatten());
    if let Some(code) = exit {
        let mut slot = state.exit.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            let at = ownership_core::monotonic_millis();
            *slot = Some(json!({
                "exitCode": code,
                "signal": null,
                "atNativeMs": at,
                "certainty": "proved",
            }));
            drop(slot);
            if code != 0 {
                // A nonzero exit is a terminal failure on its own.
                commit_at(state, "exited", at, None);
            } else {
                // lifecycle 5.1: a zero exit is a fact, not a cause. It decides
                // only once the output reached its end (`settle_exit`), so a
                // deadline or cancel can still win meanwhile (5.3). The 6.3
                // drain window starts now and bounds that wait.
                start_drain(state, at);
            }
        }
    }
    if let Some(lane) = state
        .input_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
    {
        let settle = lane.settlement();
        let number = state.input_number;
        let _ = adopt_observation(
            state,
            &settle,
            number,
            discard_ranges(&settle, number),
            None,
        );
    }
    if let Some(lane) = state
        .output_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
    {
        state
            .acknowledged
            .store(lane.settlement().acknowledged_prefix, Ordering::SeqCst);
        state
            .output_read
            .store(lane.settlement().read_prefix, Ordering::SeqCst);
    }
}

fn commit_at(
    state: &Arc<TerminalState>,
    cause: &'static str,
    at_native_ms: u64,
    error: Option<Value>,
) {
    let mut slot = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    if slot.is_some() {
        return;
    }
    *slot = Some(json!({
        "cause": cause, "atNativeMs": at_native_ms, "error": error,
    }));
    drop(slot);
    state.permit.store(false, Ordering::SeqCst);
    if let Some(error) = error {
        let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
        if failure.is_none() {
            *failure = Some(error);
        }
    }
    start_drain(state, at_native_ms);
}

/// Starts (or keeps the earlier) descendant/output drain window (lifecycle 6.3).
fn start_drain(state: &Arc<TerminalState>, at_native_ms: u64) {
    let drain = at_native_ms.saturating_add(state.limits.drain_window_ms);
    let mut slot = state.drain.lock().unwrap_or_else(|p| p.into_inner());
    *slot = Some(slot.map_or(drain, |existing| existing.min(drain)));
}

fn drain_due(state: &TerminalState, now: u64, grace: u64) -> bool {
    state
        .drain
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some_and(|deadline| now >= deadline.saturating_add(grace))
}

fn exit_at(state: &TerminalState) -> Option<u64> {
    state
        .exit
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|exit| {
            exit.get("atNativeMs")
                .and_then(Value::as_u64)
                .unwrap_or_default()
        })
}

/// ConPTY reports no output end until its pseudoconsole closes, so once the
/// child exited the console is closed by the terminal itself: at once when the
/// Job holds no other process, otherwise when the drain window ends, so a
/// lingering descendant keeps its console for at most that window. The close
/// runs on the controller thread, never on the output reader, and the output
/// lane keeps draining what the console emits while it closes (PTY-01).
fn close_after_exit(state: &Arc<TerminalState>) {
    if state.exit_close_issued.load(Ordering::SeqCst) || exit_at(state).is_none() {
        return;
    }
    let now = ownership_core::monotonic_millis();
    let empty = matches!(state.job.is_empty(), Ok(true));
    if !empty && !drain_due(state, now, 0) {
        return;
    }
    let mut guard = state.controller.lock().unwrap_or_else(|p| p.into_inner());
    // A release took the controller and closes it itself.
    let Some(controller) = guard.as_mut() else {
        return;
    };
    state.exit_close_issued.store(true, Ordering::SeqCst);
    state.close_requested.store(true, Ordering::SeqCst);
    if let Ok(key) = ownership_core::ConsoleCommandKey::new(EXIT_CLOSE_KEY) {
        let _ = controller.close(key);
    }
}

/// The deferred decision of a zero exit: taken once the output end is
/// published (EOF, or the drain window's forced close), so the decision and
/// the terminal record carry the finished output. A first cause that already
/// committed keeps it.
fn settle_exit(state: &Arc<TerminalState>) {
    if state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some()
    {
        return;
    }
    let Some(exited) = exit_at(state) else {
        return;
    };
    let now = ownership_core::monotonic_millis();
    let ended = state
        .end
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some();
    if ended || drain_due(state, now, EXIT_SETTLE_GRACE_MS) {
        commit_at(state, "exited", now.max(exited), None);
    }
}

/// A finished terminal retires its own lanes once its child exited, its output
/// end was published and its console close returned. The broker resolves and
/// releases an owner only after cleanup is proved, and a zero exit succeeds only
/// after that proof (lifecycle 5.1, 6.1), so a terminal that waited for the
/// release before joining its lanes could never succeed. Bounded: every join
/// here is a non-waiting probe retried on the next tick.
fn retire_finished(state: &Arc<TerminalState>) {
    if state.released.load(Ordering::SeqCst)
        || exit_at(state).is_none()
        || state
            .decision
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none()
        || state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none()
        || state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
        || !state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .idle()
    {
        return;
    }
    let console_closed = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .is_none_or(|controller| {
            let observation = controller.observation();
            observation.close_returned
                || observation.create != ownership_core::ConsoleCreateObservation::Created
        });
    if !console_closed {
        return;
    }
    let _guard = state.release_lock.lock().unwrap_or_else(|p| p.into_inner());
    if state.released.load(Ordering::SeqCst) {
        return;
    }
    if !state.input_joined.load(Ordering::SeqCst) {
        state.input_joining.store(true, Ordering::SeqCst);
        let input = state
            .input_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(mut lane) = input {
            // The console is gone: nothing can read accepted input any more,
            // so the unwritten suffix is the exact published discard.
            let accepted = with_input(state, |input| input.accepted);
            let _ = lane.fence(accepted, ownership_core::monotonic_millis());
            let _ = lane.abort(ownership_core::InputFenceTarget::Accepted, None);
            if let ownership_core::InputJoin::Joined(settle) = lane.join(Duration::ZERO) {
                state.input_joined.store(true, Ordering::SeqCst);
                adopt_input_settlement(state, &settle);
            } else {
                let settle = lane.settlement();
                let number = state.input_number;
                let _ = adopt_observation(
                    state,
                    &settle,
                    number,
                    discard_ranges(&settle, number),
                    None,
                );
            }
            *state.input_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
        } else if absent_slot_proof(state, &state.input_started) {
            state.input_joined.store(true, Ordering::SeqCst);
        }
        state.input_joining.store(false, Ordering::SeqCst);
    }
    if !state.output_joined.load(Ordering::SeqCst) {
        state.output_joining.store(true, Ordering::SeqCst);
        let output = state
            .output_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(mut lane) = output {
            if let ownership_core::OutputJoin::Joined(settle) = lane.join(Duration::ZERO) {
                state.output_joined.store(true, Ordering::SeqCst);
                state
                    .output_read
                    .store(settle.read_prefix, Ordering::SeqCst);
                state
                    .acknowledged
                    .store(settle.acknowledged_prefix, Ordering::SeqCst);
            }
            *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
        } else if absent_slot_proof(state, &state.output_started) {
            state.output_joined.store(true, Ordering::SeqCst);
        }
        state.output_joining.store(false, Ordering::SeqCst);
    }
    if !state.controller_joined.load(Ordering::SeqCst) {
        state.controller_joining.store(true, Ordering::SeqCst);
        let controller = state
            .controller
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(mut controller) = controller {
            if matches!(
                controller.join(Duration::ZERO),
                ownership_core::ConsoleJoin::Joined
            ) {
                state.controller_joined.store(true, Ordering::SeqCst);
            }
            *state.controller.lock().unwrap_or_else(|p| p.into_inner()) = Some(controller);
        } else if absent_slot_proof(state, &state.controller_started) {
            state.controller_joined.store(true, Ordering::SeqCst);
        }
        state.controller_joining.store(false, Ordering::SeqCst);
    }
}

fn commit_decision(state: &Arc<TerminalState>) {
    if state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_none()
    {
        let now = ownership_core::monotonic_millis();
        let scheduled = *state
            .scheduled_deadline
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if scheduled > 0 && now >= scheduled {
            *state
                .deadline_observed
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some((scheduled, now));
            commit_at(state, "deadline", now, None);
        } else if state.cancel.load(Ordering::SeqCst) {
            let grace = note_cancel(state);
            if !state.cancel_prepared.swap(true, Ordering::SeqCst) {
                note_input_closed(state);
                if let Some(lane) = state
                    .input_lane
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_ref()
                {
                    let accepted = with_input(state, |input| input.accepted);
                    let _ = lane.fence(accepted, grace);
                    let _ = lane.abort(ownership_core::InputFenceTarget::Accepted, Some(grace));
                    let _ = lane.request_interrupt(grace);
                }
            }
            commit_at(state, "cancelled", now, None);
        }
    }
    if state.cancel.load(Ordering::SeqCst) {
        if let Some(lane) = state
            .input_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            let _ = lane.cancel_tick();
        }
    }
    // Stop maintenance runs every tick for the retained first cause.
    let cause = state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .and_then(|decision| decision.get("cause"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let now = ownership_core::monotonic_millis();
    let stop_now = match cause.as_deref() {
        Some("deadline") => true,
        Some("cancelled") => state
            .grace
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some_and(|grace| now >= grace),
        _ => false,
    };
    if stop_now && !state.stop_sent.load(Ordering::SeqCst) {
        let now = ownership_core::monotonic_millis();
        let next = *state
            .stop_retry_at
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if next.is_none_or(|next| now >= next) {
            match force_job(state) {
                Ok(()) => state.stop_sent.store(true, Ordering::SeqCst),
                Err(error) => {
                    *state
                        .stop_retry_at
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = Some(now.saturating_add(200));
                    let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
                    if failure.is_none() {
                        *failure = Some(core_error_json(&error));
                    }
                }
            }
        }
    }
}

fn publish_record(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    if state.terminal_sent.load(Ordering::SeqCst) {
        return;
    }
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if state.terminal_sent.load(Ordering::SeqCst) {
        return;
    }
    let Some(decision) = state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    else {
        return;
    };
    let record = {
        let mut slot = state.record.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            let snapshot = reply_snapshot(state);
            *slot = Some(json!({
                "v": 1, "epoch": shared.epoch, "kind": "terminal-record",
                "operationId": state.operation_id, "reservationId": state.reservation_id,
                "cause": decision["cause"], "error": decision["error"],
                "cleanup": snapshot["cleanup"],
                "terminal": snapshot,
            }));
        }
        slot.clone().expect("record")
    };
    let cause = decision["cause"].clone();
    if shared
        .send_control(
            ownership_core::frame::frame_type::TERMINAL,
            0,
            &json!({
                "v": 1, "epoch": shared.epoch, "kind": "terminal",
                "operationId": state.operation_id, "cause": cause,
            }),
        )
        .is_ok()
        && shared
            .send_control(
                ownership_core::frame::frame_type::TERMINAL_RECORD,
                0,
                &record,
            )
            .is_ok()
    {
        let record_revision = record
            .get("terminal")
            .and_then(|terminal| terminal.get("revision"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        state.terminal_sent.store(true, Ordering::SeqCst);
        if record_revision > 0 {
            mark_delivered(state.as_ref(), record_revision);
        }
    }
}

pub fn cancel(shared: &Arc<Shared>, operation: &str) -> bool {
    let Some(state) = state_of(shared, operation) else {
        return false;
    };
    state.cancel.store(true, Ordering::SeqCst);
    state.permit.store(false, Ordering::SeqCst);
    note_cancel(&state);
    true
}

/// Composed cleanup answer for a retained terminal owner. Never fabricates an
/// owner that is absent: the caller keeps its own not-found shape.
pub fn cleanup_answer(shared: &Arc<Shared>, operation: &str) -> Option<Value> {
    if let Some(state) = state_of(shared, operation) {
        let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
        return Some(composed_answer(&state));
    }
    released_answer(operation)
}

fn composed_answer(state: &Arc<TerminalState>) -> Value {
    let snapshot = reply_snapshot(state);
    let mut cleanup = snapshot["cleanup"].clone();
    cleanup["terminal"] = snapshot.clone();
    let mut answer = json!({
        "operationId": state.operation_id,
        "found": true,
        "cleanup": cleanup,
        "terminal": snapshot,
    });
    let escalation = escalation_json(state);
    if !escalation.is_null() {
        answer["escalation"] = escalation;
    }
    answer
}

fn released_answer(operation: &str) -> Option<Value> {
    let retained = released_identity(operation)?;
    let cleanup = retained.get("cleanup")?.clone();
    let terminal = retained.get("terminal")?.clone();
    let mut answer = json!({
        "operationId": operation,
        "found": true,
        "cleanup": cleanup,
        "terminal": terminal,
    });
    if let Some(escalation) = retained.get("escalation") {
        answer["escalation"] = escalation.clone();
    }
    Some(answer)
}

pub fn cleanup_reply(shared: &Arc<Shared>, operation: &str) -> Option<super::Result<()>> {
    if let Some(state) = state_of(shared, operation) {
        let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
        if state_of(shared, operation).is_none() {
            let retained = released_cleanup(operation)?;
            return Some(shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                "operationId": operation,
                "found": true,
                "cleanup": retained["cleanup"],
            })));
        }
        let snapshot = reply_snapshot(&state);
        let mut cleanup = snapshot["cleanup"].clone();
        cleanup["terminal"] = snapshot.clone();
        let mut reply = json!({
            "v": 1, "epoch": shared.epoch, "kind": "cleanup",
            "operationId": operation,
            "found": true,
            "cleanup": cleanup,
        });
        let escalation = escalation_json(&state);
        if !escalation.is_null() {
            reply["escalation"] = escalation;
        }
        return Some(shared.send_status(&reply));
    }
    let retained = released_cleanup(operation)?;
    Some(shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "cleanup",
        "operationId": operation,
        "found": true,
        "cleanup": retained["cleanup"],
    })))
}

fn released_cleanup(operation: &str) -> Option<Value> {
    let retained = released_identity(operation)?;
    let mut cleanup = retained.get("cleanup")?.clone();
    cleanup["terminal"] = retained.get("terminal")?.clone();
    Some(json!({
        "operationId": operation,
        "found": true,
        "cleanup": cleanup,
    }))
}

fn reclamation_proof(state: &TerminalState) -> bool {
    let lanes_ok =
        state.input_joined.load(Ordering::SeqCst) && state.output_joined.load(Ordering::SeqCst);
    let creation = *state.creation.lock().unwrap_or_else(|p| p.into_inner());
    let control_ok = state.controller_joined.load(Ordering::SeqCst)
        && (creation != "created"
            || state
                .controller
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .map(|controller| controller.observation().close_returned)
                .unwrap_or(false));
    let delivery_idle = {
        let slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        slot.idle()
    };
    let publication_idle = state
        .pending_gaps
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_empty()
        && state
            .pending_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none()
        && state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none();
    lanes_ok
        && control_ok
        && state.job.is_empty().unwrap_or(false)
        && state.terminal_sent.load(Ordering::SeqCst)
        && delivery_idle
        && publication_idle
}

fn finalize_on_exit(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    if state.answer_enqueued.load(Ordering::SeqCst) && !state.release_pending.load(Ordering::SeqCst)
    {
        finalize_release(shared, state);
    }
}

/// The five native cleanup leaves. Each dimension is an actual retained
/// observation; `reclamation_proof` remains the authority for completion.
fn cleanup_leaves(state: &TerminalState, reclaimed: bool) -> Value {
    let exit_observed = state
        .exit
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some();
    let close_returned = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|controller| controller.observation().close_returned)
        .unwrap_or(false);
    let termination = if exit_observed || close_returned {
        "observed"
    } else if state.cancel.load(Ordering::SeqCst)
        || state.close_requested.load(Ordering::SeqCst)
        || state.released.load(Ordering::SeqCst)
    {
        "requested"
    } else {
        "not-requested"
    };
    let job_emptiness = match state.job.is_empty() {
        Ok(true) => "empty",
        Ok(false) => "active",
        Err(_) => "unknown",
    };
    let delivery_idle = state
        .delivery
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .idle();
    let pending_io = !delivery_idle
        || state
            .pending_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
        || state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
        || !state
            .pending_gaps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty();
    json!({
        "termination": termination,
        "jobEmptiness": job_emptiness,
        "pendingIo": if pending_io { "pending" } else { "none" },
        "finalization": if reclaimed { "complete" } else { "pending" },
        "certainty": if reclaimed { "proved" } else { "uncertain" },
    })
}

/// A final answer is final only when the leaves captured with it are complete.
/// A later live proof must never relabel an earlier incomplete observation.
fn captured_cleanup_final(cleanup: &Value) -> bool {
    cleanup["certainty"].as_str() == Some("proved")
        && cleanup["jobEmptiness"].as_str() == Some("empty")
        && cleanup["pendingIo"].as_str() == Some("none")
        && cleanup["finalization"].as_str() == Some("complete")
}

/// A release retires only after the captured final answer was actually enqueued.
fn released_final_answer(state: &TerminalState, enqueued: bool) -> bool {
    enqueued
        && state
            .final_reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
}

fn release_proofs(state: &Arc<TerminalState>) -> bool {
    reclamation_proof(state.as_ref())
}

fn absent_slot_joined(started: bool) -> bool {
    !started
}

fn startup_begin(state: &TerminalState) {
    *state.startup.lock().unwrap_or_else(|p| p.into_inner()) = StartupPhase::InFlight;
}

fn startup_settle(state: &TerminalState) {
    *state.startup.lock().unwrap_or_else(|p| p.into_inner()) = StartupPhase::Settled;
}

fn absent_slot_proof(state: &TerminalState, started: &AtomicBool) -> bool {
    let phase = *state.startup.lock().unwrap_or_else(|p| p.into_inner());
    if phase != StartupPhase::Settled {
        return false;
    }
    absent_slot_joined(started.load(Ordering::SeqCst))
}

fn note_cancel(state: &Arc<TerminalState>) -> u64 {
    let now = ownership_core::monotonic_millis();
    let mut slot = state.grace.lock().unwrap_or_else(|p| p.into_inner());
    if slot.is_none() {
        let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
        facts.requested_at.get_or_insert(now);
    }
    *slot.get_or_insert(now.saturating_add(state.limits.graceful_ms))
}

/// Records the instant intake stopped, once, for a terminal that had input.
fn note_input_closed(state: &TerminalState) {
    if state.stdin == StdinMode::Closed {
        return;
    }
    let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
    if facts.requested_at.is_some() {
        facts
            .input_closed_at
            .get_or_insert(ownership_core::monotonic_millis());
    }
}

/// Whether a cancellation's graceful window is still open for a live tree, so
/// forced cleanup must wait for it (lifecycle 5.4: forced no earlier than the
/// graceful step plus its grace, and only if the tree is still live).
fn grace_pending(state: &TerminalState, now: u64) -> bool {
    let open = state
        .grace
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some_and(|grace| now < grace);
    open && !matches!(state.job.is_empty(), Ok(true))
}

/// One forced Job termination. The instant is an escalation fact only when a
/// cancellation was requested and the tree was still live when it ran.
fn force_job(state: &TerminalState) -> ownership_core::error::Result<()> {
    let live = !matches!(state.job.is_empty(), Ok(true));
    state.job.terminate(0)?;
    if live {
        let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
        if facts.requested_at.is_some() {
            facts
                .forced_at
                .get_or_insert(ownership_core::monotonic_millis());
        }
    }
    Ok(())
}

/// Records the declared grace's forced step on the reported escalation.
///
/// An empty Job at the grace is not proof the owned scope was clean: a ConPTY
/// session can outlive its client. When the grace expires with cancellation
/// cleanup still unproved, the step the operation takes is the forced Job
/// cleanup, and it is reported at the grace it is due at, never later than the
/// cleanup it is reported beside. Cleanup proved inside the window leaves the
/// step graceful.
fn note_grace_forced(state: &TerminalState) {
    let grace = *state.grace.lock().unwrap_or_else(|p| p.into_inner());
    let Some(grace) = grace else {
        return;
    };
    if ownership_core::monotonic_millis() < grace {
        return;
    }
    let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
    if facts.requested_at.is_none() || facts.forced_at.is_some() {
        return;
    }
    if facts.cleanup_completed_at.is_some_and(|at| at < grace) {
        return;
    }
    facts.forced_at = Some(grace);
}

/// The cancellation escalation member of a cleanup answer, or null when no
/// cancellation was requested. Every instant is clamped so none runs before
/// the request (the parser refuses a backwards sequence).
fn escalation_json(state: &TerminalState) -> Value {
    note_grace_forced(state);
    let facts = *state.escalation.lock().unwrap_or_else(|p| p.into_inner());
    let Some(requested) = facts.requested_at else {
        return Value::Null;
    };
    let input = input_observation(state);
    let forced = facts.forced_at.map(|at| at.max(requested));
    json!({
        "gracefulAction": "interrupt",
        "gracefulDetail": null,
        "requestedAtNativeMs": requested,
        "inputClosedAtNativeMs": facts.input_closed_at.map_or(0, |at| at.max(requested)),
        "discardedBytes": input.accepted.saturating_sub(input.written),
        "forcedAtNativeMs": forced.unwrap_or(0),
        "forcedScope": if forced.is_some() { json!("job") } else { Value::Null },
        "cleanupCompletedAtNativeMs": facts
            .cleanup_completed_at
            .map_or(0, |at| at.max(forced.unwrap_or(requested))),
    })
}

fn prepare_release(shared: &Arc<Shared>, state: &Arc<TerminalState>, request: &str) {
    state.released.store(true, Ordering::SeqCst);
    state.cancel.store(true, Ordering::SeqCst);
    state.permit.store(false, Ordering::SeqCst);
    state.release_pending.store(true, Ordering::SeqCst);
    // A release inside a cancellation's graceful window tears nothing down yet:
    // closing the console or the lanes would end the tree as surely as the
    // forced step (lifecycle 5.4). This runs again every tick while the release
    // is pending, so the teardown follows the window's end.
    if grace_pending(state, ownership_core::monotonic_millis()) {
        publish_record(shared, state);
        return;
    }
    let _ = force_job(state);
    state.input_joining.store(true, Ordering::SeqCst);
    let input = state
        .input_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    if let Some(mut lane) = input {
        note_input_closed(state);
        let accepted = with_input(state, |input| input.accepted);
        let _ = lane.fence(accepted, ownership_core::monotonic_millis());
        let _ = lane.abort(ownership_core::InputFenceTarget::Accepted, None);
        if let ownership_core::InputJoin::Joined(settle) = lane.join(Duration::from_millis(200)) {
            state.input_joined.store(true, Ordering::SeqCst);
            adopt_input_settlement(state, &settle);
        }
        *state.input_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
    } else if absent_slot_proof(state, &state.input_started) {
        state.input_joined.store(true, Ordering::SeqCst);
    }
    state.input_joining.store(false, Ordering::SeqCst);
    state.output_joining.store(true, Ordering::SeqCst);
    let output = state
        .output_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    if let Some(mut lane) = output {
        let _ = lane.request_close(request, ownership_core::monotonic_millis());
        if let ownership_core::OutputJoin::Joined(settle) = lane.join(Duration::from_millis(200)) {
            state.output_joined.store(true, Ordering::SeqCst);
            state
                .output_read
                .store(settle.read_prefix, Ordering::SeqCst);
            state
                .acknowledged
                .store(settle.acknowledged_prefix, Ordering::SeqCst);
            if let Some(end) = settle.end {
                adopt_joined_end(state, end);
            }
        }
        if let ownership_core::OutputDisposal::Disposed {
            discarded: Some(range),
        } = lane.dispose_retained()
        {
            let mut page = state
                .output_discard
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if page.is_none() {
                *page = Some(gap_page(
                    state.output_number,
                    "out",
                    &[(range.from, range.to)],
                    "stream-reset",
                ));
                drop(page);
                queue_gap(
                    state,
                    json!({
                        "v": 1, "kind": "gap", "operationId": state.operation_id,
                        "streamNumber": state.output_number, "direction": "out",
                        "start": range.from, "end": range.to, "cause": "stream-reset",
                    }),
                );
            }
        }
        *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
    } else if absent_slot_proof(state, &state.output_started) {
        state.output_joined.store(true, Ordering::SeqCst);
    }
    flush_end(&shared.publication, shared.epoch, state);
    state.output_joining.store(false, Ordering::SeqCst);
    state.controller_joining.store(true, Ordering::SeqCst);
    let controller = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    if let Some(mut controller) = controller {
        state.close_requested.store(true, Ordering::SeqCst);
        if let Ok(key) = ownership_core::ConsoleCommandKey::new(request) {
            let _ = controller.close(key);
        }
        if matches!(
            controller.join(Duration::from_millis(200)),
            ownership_core::ConsoleJoin::Joined
        ) {
            state.controller_joined.store(true, Ordering::SeqCst);
        }
        *state.controller.lock().unwrap_or_else(|p| p.into_inner()) = Some(controller);
    } else if absent_slot_proof(state, &state.controller_started) {
        state.controller_joined.store(true, Ordering::SeqCst);
    }
    state.controller_joining.store(false, Ordering::SeqCst);
    if state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_none()
    {
        commit_at(state, "cancelled", ownership_core::monotonic_millis(), None);
    }
    publish_record(shared, state);
    flush_gaps(shared, state);
    refresh_close_directions(state);
}

fn adopt_input_settlement(state: &Arc<TerminalState>, settle: &ownership_core::InputSettlement) {
    let number = state.input_number;
    let _ = adopt_observation(state, settle, number, discard_ranges(settle, number), None);
}

fn release_answer(
    link: &super::pipeline_service::ServiceLink,
    epoch: u64,
    state: &Arc<TerminalState>,
    request: &str,
) -> bool {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(mut reply) = state
        .final_reply
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    {
        reply["requestId"] = json!(request);
        return link.status(&reply);
    }
    let snapshot = reply_snapshot(state);
    let cleanup = snapshot["cleanup"].clone();
    let complete = captured_cleanup_final(&cleanup);
    let terminal = snapshot;
    let mut reply = json!({
        "v": 1, "epoch": epoch, "kind": "cleanup",
        "requestId": request, "operationId": state.operation_id,
        "found": true, "cleanup": cleanup, "terminal": terminal,
    });
    let escalation = escalation_json(state);
    if !escalation.is_null() {
        reply["escalation"] = escalation;
    }
    if complete {
        *state.final_reply.lock().unwrap_or_else(|p| p.into_inner()) = Some(reply.clone());
    }
    link.status(&reply)
}

static RELEASED_REPLIES: Mutex<VecDeque<(String, String, Value)>> = Mutex::new(VecDeque::new());

#[cfg(test)]
static RELEASE_TEST_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
fn released_len() -> usize {
    RELEASED_REPLIES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .len()
}

#[cfg(test)]
fn reset_released_replies() {
    RELEASED_REPLIES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clear();
}

fn retain_released_reply(operation: &str, request: &str, reply: Value) {
    let mut replies = RELEASED_REPLIES.lock().unwrap_or_else(|p| p.into_inner());
    if replies.len() >= 16 {
        replies.pop_front();
    }
    replies.push_back((operation.to_string(), request.to_string(), reply));
}

fn released_identity(operation: &str) -> Option<Value> {
    RELEASED_REPLIES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .rev()
        .find(|(known_operation, _, _)| known_operation == operation)
        .map(|(_, _, reply)| reply.clone())
}

fn released_reply(operation: &str, request: &str) -> Option<Value> {
    let mut reply = released_identity(operation)?;
    if let Some(object) = reply.as_object_mut() {
        object.insert("requestId".to_string(), json!(request));
    }
    Some(reply)
}

fn finalize_release(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(reply) = state
        .final_reply
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    {
        let request = state
            .release_request
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_default();
        retain_released_reply(&state.operation_id, &request, reply);
    }
    if let Some(charge) = state
        .charge
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_mut()
    {
        charge.settle();
    }
    remove_streams(shared, state);
    shared
        .terminals
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(&state.operation_id);
    state.release_pending.store(false, Ordering::SeqCst);
}

pub fn flush_release(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    if !state.release_pending.load(Ordering::SeqCst) {
        return;
    }
    let _guard = state.release_lock.lock().unwrap_or_else(|p| p.into_inner());
    if !state.release_pending.load(Ordering::SeqCst) {
        return;
    }
    let Some(request) = state
        .release_request
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    else {
        return;
    };
    prepare_release(shared, state, &request);
    let enqueued = release_answer(&shared.publication, shared.epoch, state, &request);
    if released_final_answer(state, enqueued) && release_proofs(state) {
        state.answer_enqueued.store(true, Ordering::SeqCst);
        state.release_pending.store(false, Ordering::SeqCst);
    }
}

/// Hand the synthetic interrupt byte to a live terminal without ending it. The
/// authoritative observation stays the snapshot interrupt leaf; this answer only
/// reports that the request reached the input lane.
pub fn interrupt(shared: &Arc<Shared>, operation: &str, request: &str) -> bool {
    let Some(state) = state_of(shared, operation) else {
        return false;
    };
    let mut requested = false;
    let mut detail: Option<&str> = None;
    if state.released.load(Ordering::SeqCst) || state.cancel.load(Ordering::SeqCst) {
        detail = Some("the terminal is already ending");
    } else {
        let lane = state.input_lane.lock().unwrap_or_else(|p| p.into_inner());
        match lane.as_ref() {
            Some(lane) => {
                let grace = note_cancel(&state);
                match lane.request_interrupt(grace) {
                    ownership_core::InterruptObservation::Requested { .. }
                    | ownership_core::InterruptObservation::AlreadyRequested { .. } => {
                        requested = true;
                        *state.interrupt.lock().unwrap_or_else(|p| p.into_inner()) = "pending";
                    }
                    ownership_core::InterruptObservation::Written { .. } => {
                        requested = true;
                        *state.interrupt.lock().unwrap_or_else(|p| p.into_inner()) = "written";
                    }
                    ownership_core::InterruptObservation::NotIssued { reason } => {
                        detail = Some(reason);
                    }
                }
            }
            None => detail = Some("the terminal owns no input lane"),
        }
    }
    let interrupt = *state.interrupt.lock().unwrap_or_else(|p| p.into_inner());
    let mut reply = json!({
        "v": 1, "epoch": shared.epoch, "kind": "terminal-interrupt-ack",
        "requestId": request, "operationId": operation,
        "requested": requested,
        "interrupt": interrupt,
    });
    if let Some(message) = detail {
        if !requested {
            reply["error"] = json!({
                "code": "CAPABILITY_UNAVAILABLE",
                "phase": "running",
                "message": message,
                "retryable": false,
                "certainty": "uncertain",
            });
        }
    }
    let _ = shared.send_status(&reply);
    true
}

pub fn release(shared: &Arc<Shared>, operation: &str, request: &str) -> bool {
    if let Some(reply) = released_reply(operation, request) {
        let _ = shared.send_status(&reply);
        return true;
    }
    let Some(state) = state_of(shared, operation) else {
        return false;
    };
    *state
        .release_request
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some(request.to_string());
    let _guard = state.release_lock.lock().unwrap_or_else(|p| p.into_inner());
    prepare_release(shared, &state, request);
    let enqueued = release_answer(&shared.publication, shared.epoch, &state, request);
    if released_final_answer(&state, enqueued) && release_proofs(&state) {
        state.answer_enqueued.store(true, Ordering::SeqCst);
        state.release_pending.store(false, Ordering::SeqCst);
        let finished = state
            .threads
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .all(|thread| thread.is_finished());
        if finished {
            finalize_release(shared, &state);
        }
    }
    true
}

pub fn extend_deadline(
    shared: &Arc<Shared>,
    operation: &str,
    deadline: u64,
) -> Option<(bool, u64, u64, &'static str)> {
    let state = state_of(shared, operation)?;
    let committed = state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some();
    let now = ownership_core::monotonic_millis();
    let mut slot = state
        .scheduled_deadline
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let current = *slot;
    let accepted = !committed && deadline > current && deadline > now;
    if accepted {
        *slot = deadline;
    }
    let effective = *slot;
    drop(slot);
    Some((accepted, now, effective, "process"))
}

fn service_output(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    loop {
        let received = state
            .return_rx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .try_recv();
        let Ok(payload) = received else {
            break;
        };
        let any = payload.into_any();
        let Ok(batch) = any.downcast::<OutputBatch>() else {
            continue;
        };
        let token = state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .token;
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .restore_sent(*batch, token);
        try_settle(state);
    }
    let acquisition = {
        let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        slot.claim_acquisition()
    };
    if acquisition {
        let lane = state
            .output_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        let Some(mut lane) = lane else {
            state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .release_acquisition();
            return;
        };
        let poll = lane.take_batch(state.limits.data_frame_max as usize);
        *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
        let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        slot.release_acquisition();
        match poll {
            ownership_core::OutputPoll::Batch(batch) => {
                let _ = slot.offer(batch);
            }
            ownership_core::OutputPoll::End(end) => {
                drop(slot);
                *state.pending_end.lock().unwrap_or_else(|p| p.into_inner()) = Some(end);
            }
            ownership_core::OutputPoll::Failed(error) => {
                drop(slot);
                let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
                if failure.is_none() {
                    *failure = Some(core_error_json(&error));
                }
            }
            _ => {}
        }
    }
    let handoff = {
        let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        if slot.idle() {
            None
        } else {
            slot.take_unsent()
        }
    };
    let Some(batch) = handoff else {
        return;
    };
    let Some(stream) = super::stream_of(shared, state.output_number) else {
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .restore_unsent(batch);
        return;
    };
    let length = batch.len() as u64;
    if !stream.opened.load(Ordering::SeqCst) || stream.out_credit.load(Ordering::SeqCst) < length {
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .restore_unsent(batch);
        return;
    }
    stream.out_credit.fetch_sub(length, Ordering::SeqCst);
    let from = batch.from();
    let token = state.next_token.fetch_add(1, Ordering::SeqCst);
    let header = super::FrameHeader {
        frame_type: ownership_core::frame::frame_type::DATA,
        direction: ownership_core::frame::Direction::Out,
        stream_number: state.output_number,
        byte_offset: from,
        payload_length: batch.len() as u32,
        incarnation_epoch: shared.epoch,
    };
    let frame = super::pipe_service::TerminalFrame {
        header,
        payload: Box::new(batch),
        ret: state.return_tx.clone(),
    };
    match shared.pipe.enqueue_terminal(frame) {
        Ok(()) => {
            state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .mark_in_flight(token);
        }
        Err(frame) => {
            stream.out_credit.fetch_add(length, Ordering::SeqCst);
            let any = frame.payload.into_any();
            if let Ok(batch) = any.downcast::<OutputBatch>() {
                state
                    .delivery
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .restore_unsent(*batch);
            }
        }
    }
}

fn adopt_joined_end(state: &Arc<TerminalState>, end: ownership_core::OutputEnd) {
    if state
        .end
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some()
    {
        return;
    }
    let mut slot = state.pending_end.lock().unwrap_or_else(|p| p.into_inner());
    if slot.is_none() {
        *slot = Some(end);
    }
}

fn flush_end(link: &super::pipeline_service::ServiceLink, epoch: u64, state: &Arc<TerminalState>) {
    let outstanding = {
        let slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
        !slot.idle()
    };
    if outstanding {
        return;
    }
    let Some(end) = state
        .pending_end
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    else {
        return;
    };
    publish_end(link, epoch, state, end);
}

fn publish_end(
    link: &super::pipeline_service::ServiceLink,
    epoch: u64,
    state: &Arc<TerminalState>,
    end: ownership_core::OutputEnd,
) {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let (fact, read_prefix) = end_fact(&end);
    let mut slot = state.end.lock().unwrap_or_else(|p| p.into_inner());
    if slot.is_some() {
        drop(slot);
        state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        return;
    }
    let sent = link.control_at(
        ownership_core::frame::frame_type::EOF,
        state.output_number,
        read_prefix,
        &json!({
            "v": 1, "epoch": epoch, "kind": "eof",
            "operationId": state.operation_id,
            "streamNumber": state.output_number,
            "direction": "out",
            "fact": fact.clone(),
        }),
    );
    if sent {
        *slot = Some(fact);
        state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }
}

pub fn ack_output(state: &Arc<TerminalState>, number: u64, accepted: u64) {
    if number != state.output_number {
        return;
    }
    *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(accepted);
    try_settle(state);
}

fn try_settle(state: &Arc<TerminalState>) {
    let token = state
        .delivery
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .token;
    let batch = state
        .delivery
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take_for_settlement();
    let Some(batch) = batch else {
        return;
    };
    let Some(accepted) = *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) else {
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .restore_sent(batch, token);
        return;
    };
    let mut lane_guard = state.output_lane.lock().unwrap_or_else(|p| p.into_inner());
    let Some(lane) = lane_guard.as_mut() else {
        drop(lane_guard);
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .restore_sent(batch, token);
        *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(accepted);
        return;
    };
    *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) = None;
    match lane.settle_batch(batch, accepted as usize) {
        Ok(ack) => {
            if let ownership_core::OutputAck::Acknowledged {
                acknowledged_prefix,
                ..
            } = ack
            {
                state
                    .acknowledged
                    .store(acknowledged_prefix, Ordering::SeqCst);
            }
            drop(lane_guard);
            state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .settled_borrowed();
        }
        Err((_, returned)) => {
            drop(lane_guard);
            state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .restore_sent(returned, token);
            *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(accepted);
            let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
            if failure.is_none() {
                *failure = Some(json!({
                    "code": "NATIVE_ERROR", "phase": "output", "retryable": true,
                    "message": "the output batch settlement was rejected",
                    "certainty": "unproved",
                }));
            }
        }
    }
}

fn refresh_close_directions(state: &Arc<TerminalState>) {
    let in_closed = with_input(state, |input| input.closed);
    let out_closed = state
        .output_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|lane| lane.settlement().reader_closed)
        .unwrap_or(false)
        || state
            .output_discard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
    let mut closes = state.closes.lock().unwrap_or_else(|p| p.into_inner());
    for close in closes.iter_mut() {
        let direction = close
            .get("direction")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut closed: Vec<&str> = close
            .get("closedDirections")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        if direction.as_deref() != Some("out") && in_closed && !closed.contains(&"in") {
            closed.push("in");
        }
        if direction.as_deref() != Some("in") && out_closed && !closed.contains(&"out") {
            closed.push("out");
        }
        close["closedDirections"] = json!(closed);
    }
}

/// Initial pipe-mode credit, then only the exact proved-write delta. File and
/// closed input never receive external credit, and the synthetic interrupt byte
/// is not part of the input lane's written prefix.
fn credit_due(
    pipe: bool,
    started: bool,
    written: u64,
    credited: u64,
    lane_capacity: u64,
) -> Option<u64> {
    if !pipe {
        return None;
    }
    if !started {
        // The host may frame up to its granted window in one write; the first
        // chunk must fit an empty lane whose queue is queuedPerStream.
        return Some(super::STDIN_CREDIT_INITIAL.min(lane_capacity));
    }
    (written > credited).then_some(written - credited)
}

fn grant_input_credit(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let pipe = state.stdin == StdinMode::Pipe;
    let written = with_input(state, |input| input.written);
    let started = state.credit_started.load(Ordering::SeqCst);
    let credited = state.credited_written.load(Ordering::SeqCst);
    let lane_capacity = state.limits.queued_per_stream;
    let Some(bytes) = credit_due(pipe, started, written, credited, lane_capacity) else {
        return;
    };
    let Some(stream) = super::stream_of(shared, state.input_number) else {
        return;
    };
    // A refused enqueue keeps the fact pending: the same delta is retried.
    if shared.send_credit(&stream, bytes).is_ok() {
        if started {
            state.credited_written.store(written, Ordering::SeqCst);
        } else {
            state.credit_started.store(true, Ordering::SeqCst);
        }
    }
}

fn pump_input(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let guard = state.input_lane.lock().unwrap_or_else(|p| p.into_inner());
    let Some(lane) = guard.as_ref() else {
        return;
    };
    let settle = lane.settlement();
    if let Some(observation) = settle.interrupt.clone() {
        let name = match observation {
            ownership_core::InterruptObservation::Requested { .. }
            | ownership_core::InterruptObservation::AlreadyRequested { .. } => "pending",
            ownership_core::InterruptObservation::Written { .. } => "written",
            ownership_core::InterruptObservation::NotIssued { .. } => "not-issued",
        };
        *state.interrupt.lock().unwrap_or_else(|p| p.into_inner()) = name;
    }
    let number = state.input_number;
    let _ = adopt_observation(
        state,
        &settle,
        number,
        discard_ranges(&settle, number),
        None,
    );
    grant_input_credit(shared, state);
}

fn progress_due(state: &TerminalState) -> Option<(u64, u64, u64)> {
    let next = input_counters(state);
    let sent = state
        .progress_sent
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if *sent == next {
        None
    } else {
        Some(next)
    }
}

fn progress_published(state: &TerminalState, next: (u64, u64, u64)) {
    *state
        .progress_sent
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = next;
}

fn publish_progress(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let Some(next) = progress_due(state) else {
        return;
    };
    let enqueued = shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "input-progress",
        "operationId": state.operation_id,
        "streamNumber": state.input_number,
        "direction": "in",
        "acceptedBytes": next.0,
        "writtenBytes": next.1,
        "discardedBytes": next.2,
    }));
    if enqueued.is_ok() {
        progress_published(state, next);
    }
}

fn pump_control(state: &Arc<TerminalState>) {
    let mut keys: Vec<(String, String)> = Vec::new();
    if let Some((request, kind)) = state
        .control_queued
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
        .into_iter()
        .next()
    {
        keys.push((request, kind));
    }
    if let Some((request, kind)) = state
        .control_active
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
    {
        keys.push((request, kind));
    }
    let controller_guard = state.controller.lock().unwrap_or_else(|p| p.into_inner());
    let Some(controller) = controller_guard.as_ref() else {
        return;
    };
    for (request, kind) in keys {
        let Ok(key) = ownership_core::ConsoleCommandKey::new(request.clone()) else {
            continue;
        };
        let poll = controller.poll(&key);
        apply_control_poll(state, &key, &kind, poll);
    }
}

/// One controller observation applied to the retained control bookkeeping.
fn apply_control_poll(
    state: &Arc<TerminalState>,
    key: &ownership_core::ConsoleCommandKey,
    kind: &str,
    poll: ownership_core::ConsoleCommandPoll,
) {
    match poll {
        ownership_core::ConsoleCommandPoll::Applied { geometry, .. } => {
            let observed = Geometry {
                cols: geometry.columns(),
                rows: geometry.rows(),
            };
            let mut slot = state.geometry.lock().unwrap_or_else(|p| p.into_inner());
            let same = slot.as_ref().map(|(size, _)| *size) == Some(observed);
            let same_id = slot.as_ref().is_some_and(|(_, id)| id == key.as_str());
            if !same || !same_id {
                *slot = Some((observed, key.as_str().to_string()));
                drop(slot);
            } else {
                drop(slot);
            }
            let mut active = state
                .control_active
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if active
                .as_ref()
                .is_some_and(|(request, _)| request == key.as_str())
            {
                *active = None;
            } else {
                state
                    .control_queued
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .retain(|(request, _)| request != key.as_str());
            }
        }
        ownership_core::ConsoleCommandPoll::Closed { .. } => {
            state.close_returned.store(true, Ordering::SeqCst);
        }
        ownership_core::ConsoleCommandPoll::Failed { error, .. } => {
            {
                let mut failure = state.failure.lock().unwrap_or_else(|p| p.into_inner());
                if failure.is_none() {
                    *failure = Some(core_error_json(&error));
                }
            }
            if kind == "terminal-resize" {
                let mut active = state
                    .control_active
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if active
                    .as_ref()
                    .is_some_and(|(request, _)| request == key.as_str())
                {
                    *active = None;
                } else {
                    state
                        .control_queued
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .retain(|(request, _)| request != key.as_str());
                }
            }
        }
        _ => {}
    }
}

#[derive(Debug, PartialEq, Eq)]
enum CloseAdmission {
    New,
    Replay,
    Conflict,
}

fn close_admission(
    closes: &[Value],
    direction: Option<&str>,
    request: &str,
    deadline: u64,
    final_offset: Option<u64>,
) -> CloseAdmission {
    let Some(fact) = closes
        .iter()
        .find(|close| close.get("direction").and_then(Value::as_str) == direction)
    else {
        return CloseAdmission::New;
    };
    let same_request = fact.get("requestId").and_then(Value::as_str) == Some(request);
    let same_deadline = fact.get("drainDeadlineNativeMs").and_then(Value::as_u64) == Some(deadline);
    let same_final = fact.get("requestedFinalOffset").and_then(Value::as_u64) == final_offset;
    if same_request && same_deadline && same_final {
        CloseAdmission::Replay
    } else {
        CloseAdmission::Conflict
    }
}

fn record_close(
    state: &Arc<TerminalState>,
    request: &str,
    direction: Option<&str>,
    requested_final_offset: Option<u64>,
    final_offset: Option<u64>,
    deadline: u64,
    closed: Vec<&str>,
) {
    let mut closes = state.closes.lock().unwrap_or_else(|p| p.into_inner());
    if closes
        .iter()
        .any(|close| close.get("direction").and_then(Value::as_str) == direction)
    {
        return;
    }
    closes.push(json!({
        "requestId": request,
        "direction": direction,
        "requestedFinalOffset": requested_final_offset,
        "finalOffset": final_offset,
        "drainDeadlineNativeMs": deadline,
        "closedDirections": closed,
        "error": null,
    }));
}

pub fn accept_stdin(
    shared: &Arc<Shared>,
    state: &Arc<TerminalState>,
    offset: u64,
    bytes: &[u8],
) -> Result<(), &'static str> {
    if state.stdin != StdinMode::Pipe {
        return Err("STREAM_CLOSED");
    }
    let attempt = state
        .input_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|lane| lane.enqueue(offset, bytes.to_vec()));
    let _ = shared;
    match attempt {
        Some(ownership_core::InputEnqueue::Queued { .. }) => Ok(()),
        Some(ownership_core::InputEnqueue::OffsetMismatch { .. }) => Err("STREAM_OFFSET_MISMATCH"),
        Some(ownership_core::InputEnqueue::FenceExceeded { .. })
        | Some(ownership_core::InputEnqueue::FileOwned)
        | Some(ownership_core::InputEnqueue::Closed) => Err("STREAM_CLOSED"),
        Some(ownership_core::InputEnqueue::Full) => Err("CAPACITY_EXCEEDED"),
        None => Err("NATIVE_ERROR"),
    }
}

fn fence_input(
    state: &Arc<TerminalState>,
    request: &str,
    final_offset: u64,
    deadline: u64,
) -> Result<(u64, u64, u64, bool), &'static str> {
    let attempt = state
        .input_lane
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|lane| lane.fence(final_offset, deadline));
    match attempt {
        Some(ownership_core::InputFence::Fenced { .. })
        | Some(ownership_core::InputFence::AlreadyFenced { .. }) => {}
        Some(ownership_core::InputFence::Conflict { .. }) => return Err("STREAM_OFFSET_MISMATCH"),
        Some(ownership_core::InputFence::Closed) | None => return Err("STREAM_CLOSED"),
    }
    let conflicted = with_input(
        state,
        |input| matches!(input.fence.as_ref(), Some((offset, _)) if *offset != final_offset),
    );
    if conflicted {
        return Err("STREAM_CLOSED");
    }
    let observed = {
        let guard = state.input_lane.lock().unwrap_or_else(|p| p.into_inner());
        match guard.as_ref() {
            Some(lane) => {
                let settle = lane.settlement();
                let number = state.input_number;
                adopt_observation(
                    state,
                    &settle,
                    number,
                    discard_ranges(&settle, number),
                    Some((final_offset, request.to_string())),
                )
            }
            None => with_input(state, |input| match input.fence.as_ref() {
                Some((offset, _)) if *offset != final_offset => None,
                Some(_) => Some((
                    input.accepted,
                    input.written,
                    input.discarded,
                    input.fence_applied,
                )),
                None => {
                    input.fence = Some((final_offset, request.to_string()));
                    Some((
                        input.accepted,
                        input.written,
                        input.discarded,
                        input.fence_applied,
                    ))
                }
            }),
        }
    };
    let Some((accepted, written, discarded, applied)) = observed else {
        return Err("STREAM_CLOSED");
    };
    Ok((accepted, written, discarded, applied))
}

fn close_ack_payload(
    epoch: u64,
    request: &str,
    state: &TerminalState,
    final_offset: u64,
    snapshot: Value,
) -> Value {
    let counters = snapshot["input"]["counters"].clone();
    let applied = snapshot["input"]["fence"]["fence"].as_str() == Some("applied");
    json!({
        "v": 1, "epoch": epoch, "kind": "close-ack",
        "requestId": request, "operationId": state.operation_id,
        "reservationId": state.reservation_id,
        "streamNumber": state.input_number, "direction": "in",
        "finalOffset": final_offset,
        "accepted": true,
        "error": Value::Null,
        "acceptedBytes": counters["accepted"].as_u64().unwrap_or(0),
        "writtenBytes": counters["written"].as_u64().unwrap_or(0),
        "discardedBytes": counters["discarded"].as_u64().unwrap_or(0),
        "fence": if applied { "applied" } else { "queued" },
        "terminal": snapshot,
    })
}

fn close_refusal_error(code: &str) -> Value {
    let message = match code {
        "REQUEST_CONFLICT" => "the close request conflicts with retained input ownership",
        "STREAM_OFFSET_MISMATCH" => "the close fence conflicts with the retained input fence",
        "STREAM_CLOSED" => "the terminal input is already closed",
        _ => "the terminal input close was refused",
    };
    json!({
        "code": code, "phase": "close", "retryable": false,
        "message": message, "certainty": "proved",
    })
}

/// A refusal of this request only: the exact owned snapshot keeps its real prior
/// fence (possibly a different one), the outer fence is null, and the outer
/// counters come from the same observation.
fn close_refusal_payload(
    epoch: u64,
    request: &str,
    state: &Arc<TerminalState>,
    final_offset: u64,
    code: &str,
) -> Value {
    let snapshot = reply_snapshot(state);
    let counters = snapshot["input"]["counters"].clone();
    json!({
        "v": 1, "epoch": epoch, "kind": "close-ack",
        "requestId": request, "operationId": state.operation_id,
        "reservationId": state.reservation_id,
        "streamNumber": state.input_number, "direction": "in",
        "finalOffset": final_offset,
        "accepted": false,
        "error": close_refusal_error(code),
        "fence": Value::Null,
        "acceptedBytes": counters["accepted"].as_u64().unwrap_or(0),
        "writtenBytes": counters["written"].as_u64().unwrap_or(0),
        "discardedBytes": counters["discarded"].as_u64().unwrap_or(0),
        "terminal": snapshot,
    })
}

/// Send the scoped refusal for a found terminal owner. Never falls back to a
/// global ERROR frame; an enqueue failure is left to the ordinary timeout.
pub fn close_refusal_ack(
    shared: &Arc<Shared>,
    state: &Arc<TerminalState>,
    request: &str,
    final_offset: u64,
    code: &str,
) {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let payload = close_refusal_payload(shared.epoch, request, state, final_offset, code);
    let _ = shared.send_status(&payload);
}

pub fn close_stdin_frame(
    shared: &Arc<Shared>,
    state: &Arc<TerminalState>,
    request: &str,
    final_offset: u64,
    deadline: u64,
) -> Result<(), &'static str> {
    if state.stdin == StdinMode::File {
        return Err("STREAM_CLOSED");
    }
    let admission = {
        let closes = state.closes.lock().unwrap_or_else(|p| p.into_inner());
        close_admission(&closes, Some("in"), request, deadline, Some(final_offset))
    };
    if admission == CloseAdmission::Conflict {
        return Err("REQUEST_CONFLICT");
    }
    let _ = fence_input(state, request, final_offset, deadline)?;
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if admission == CloseAdmission::New {
        record_close(
            state,
            request,
            Some("in"),
            Some(final_offset),
            Some(final_offset),
            deadline,
            Vec::new(),
        );
    }
    let snapshot = reply_snapshot(state);
    shared
        .send_status(&close_ack_payload(
            shared.epoch,
            request,
            state,
            final_offset,
            snapshot,
        ))
        .map_err(|_| "NATIVE_ERROR")
}

pub fn terminal_close(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Some(state) = state_of(shared, operation) else {
        return reject_command(
            shared,
            "terminal-close-ack",
            request,
            operation,
            None,
            "STREAM_UNBOUND",
            "unknown terminal operation",
        );
    };
    if value.get("reservationId").and_then(Value::as_u64) != Some(state.reservation_id) {
        return reject_command(
            shared,
            "terminal-close-ack",
            request,
            operation,
            Some(&state),
            "REQUEST_CONFLICT",
            "reservationId does not match this terminal",
        );
    }
    let number = value
        .get("streamNumber")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if number != state.input_number && number != state.output_number {
        return reject_command(
            shared,
            "terminal-close-ack",
            request,
            operation,
            Some(&state),
            "ARGUMENT_INVALID",
            "the selected stream is not this terminal",
        );
    }
    let direction = match value.get("direction") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if text == "in" => Some("in"),
        Some(Value::String(text)) if text == "out" => Some("out"),
        _ => {
            return reject_command(
                shared,
                "terminal-close-ack",
                request,
                operation,
                Some(&state),
                "ARGUMENT_INVALID",
                "direction must be in, out or null",
            )
        }
    };
    if let Some(direction) = direction {
        let expected = if number == state.input_number {
            "in"
        } else {
            "out"
        };
        if direction != expected {
            return reject_command(
                shared,
                "terminal-close-ack",
                request,
                operation,
                Some(&state),
                "ARGUMENT_INVALID",
                "direction does not match the selected stream",
            );
        }
    }
    let deadline = value
        .get("drainDeadlineNativeMs")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| ownership_core::monotonic_millis() + 1_000);
    let final_offset = value.get("finalOffset").and_then(Value::as_u64);
    let whole = direction.is_none();
    if (whole || direction == Some("in"))
        && state.stdin == StdinMode::Closed
        && final_offset.unwrap_or(0) != 0
    {
        return reject_command(
            shared,
            "terminal-close-ack",
            request,
            operation,
            Some(&state),
            "ARGUMENT_INVALID",
            "closed input owns only a zero fence",
        );
    }
    if (whole || direction == Some("in"))
        && state.stdin == StdinMode::Pipe
        && final_offset.is_none()
    {
        return reject_command(
            shared,
            "terminal-close-ack",
            request,
            operation,
            Some(&state),
            "ARGUMENT_INVALID",
            "pipe input close requires finalOffset",
        );
    }
    let scope_final = if direction == Some("out") {
        None
    } else {
        final_offset
    };
    let admission = {
        let closes = state.closes.lock().unwrap_or_else(|p| p.into_inner());
        close_admission(&closes, direction, request, deadline, scope_final)
    };
    match admission {
        CloseAdmission::Conflict => {
            return reject_command(
                shared,
                "terminal-close-ack",
                request,
                operation,
                Some(&state),
                "REQUEST_CONFLICT",
                "the close request id retains other content",
            );
        }
        CloseAdmission::Replay => {
            let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
            return shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "terminal-close-ack",
                "requestId": request, "operationId": operation,
                "reservationId": state.reservation_id,
                "accepted": true, "error": null, "terminal": reply_snapshot(&state),
            }));
        }
        CloseAdmission::New => {}
    }
    let input_final = if whole || direction == Some("in") {
        let offset = if state.stdin == StdinMode::Closed {
            0
        } else {
            final_offset.unwrap_or(0)
        };
        if state.stdin == StdinMode::File {
            let guard = state.input_lane.lock().unwrap_or_else(|p| p.into_inner());
            let Some(lane) = guard.as_ref() else {
                return reject_command(
                    shared,
                    "terminal-close-ack",
                    request,
                    operation,
                    Some(&state),
                    "NATIVE_ERROR",
                    "the input lane is not retained",
                );
            };
            match lane.abort(ownership_core::InputFenceTarget::Accepted, Some(deadline)) {
                Ok(abort) => {
                    let sampled = abort.final_offset;
                    let number = state.input_number;
                    let settle = lane.settlement();
                    let ranges = discard_ranges(&settle, number);
                    let _ = adopt_observation(
                        &state,
                        &settle,
                        number,
                        ranges,
                        Some((sampled, request.to_string())),
                    );
                    Some(sampled)
                }
                Err(error) => {
                    return reject_command(
                        shared,
                        "terminal-close-ack",
                        request,
                        operation,
                        Some(&state),
                        error.code(),
                        "the file input close was refused",
                    );
                }
            }
        } else {
            match fence_input(&state, request, offset, deadline) {
                Ok(_) => Some(offset),
                Err(code) => {
                    return reject_command(
                        shared,
                        "terminal-close-ack",
                        request,
                        operation,
                        Some(&state),
                        code,
                        "the input fence was refused",
                    );
                }
            }
        }
    } else {
        None
    };
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    if direction == Some("in") {
        let requested = if state.stdin == StdinMode::File {
            None
        } else {
            final_offset
        };
        record_close(
            &state,
            request,
            Some("in"),
            requested,
            input_final,
            deadline,
            Vec::new(),
        );
    }
    if whole || direction == Some("out") {
        if let Some(lane) = state
            .output_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            let _ = lane.request_close(request, deadline);
        }
        {
            let mut slot = state.drain.lock().unwrap_or_else(|p| p.into_inner());
            *slot = Some(slot.map_or(deadline, |existing| existing.min(deadline)));
        }
    }
    if direction == Some("out") {
        record_close(
            &state,
            request,
            Some("out"),
            None,
            None,
            deadline,
            Vec::new(),
        );
    }
    if whole {
        state.close_requested.store(true, Ordering::SeqCst);
        let requested = if state.stdin == StdinMode::File {
            None
        } else {
            final_offset
        };
        record_close(
            &state,
            request,
            None,
            requested,
            input_final,
            deadline,
            Vec::new(),
        );
        if let Some(controller) = state
            .controller
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            if let Ok(key) = ownership_core::ConsoleCommandKey::new(request) {
                let _ = controller.close(key);
            }
        }
    }
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "terminal-close-ack",
        "requestId": request, "operationId": operation,
        "reservationId": state.reservation_id,
        "accepted": true, "error": null, "terminal": reply_snapshot(&state),
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResizeAdmission {
    Replay,
    New,
    Conflict,
    Full,
}

fn resize_admission(state: &TerminalState, request: &str, geometry: Geometry) -> ResizeAdmission {
    let known = state
        .resize_geometry
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .find(|(known, _)| known == request)
        .map(|(_, known)| *known);
    if let Some(known) = known {
        return if known == geometry {
            ResizeAdmission::Replay
        } else {
            ResizeAdmission::Conflict
        };
    }
    let active = state
        .control_active
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .is_some();
    let queued = state
        .control_queued
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .len();
    if active && queued >= 1 {
        ResizeAdmission::Full
    } else {
        ResizeAdmission::New
    }
}

struct ResizeAck<'a> {
    epoch: u64,
    request: &'a str,
    operation: &'a str,
    reservation_id: u64,
    current: Geometry,
    error: Option<Value>,
    terminal: Value,
}

impl ResizeAck<'_> {
    fn payload(&self, accepted: bool, applied: bool) -> Value {
        json!({
            "v": 1, "epoch": self.epoch, "kind": "terminal-resize-ack",
            "requestId": self.request, "operationId": self.operation,
            "reservationId": self.reservation_id,
            "accepted": accepted, "applied": applied,
            "cols": self.current.cols, "rows": self.current.rows,
            "error": self.error.clone(), "terminal": self.terminal.clone(),
        })
    }
}

pub fn terminal_resize(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Some(state) = state_of(shared, operation) else {
        return reject_command(
            shared,
            "terminal-resize-ack",
            request,
            operation,
            None,
            "STREAM_UNBOUND",
            "unknown terminal operation",
        );
    };
    if value.get("reservationId").and_then(Value::as_u64) != Some(state.reservation_id) {
        return reject_resize(
            shared,
            request,
            operation,
            &state,
            "REQUEST_CONFLICT",
            "reservationId does not match this terminal",
        );
    }
    let Some(geometry) = Geometry::parse(value) else {
        return reject_resize(
            shared,
            request,
            operation,
            &state,
            "ARGUMENT_INVALID",
            "resize geometry is invalid",
        );
    };
    if state.close_requested.load(Ordering::SeqCst) {
        return reject_resize(
            shared,
            request,
            operation,
            &state,
            "STREAM_CLOSED",
            "the terminal is closing",
        );
    }
    let Ok(key) = ownership_core::ConsoleCommandKey::new(request) else {
        return reject_resize(
            shared,
            request,
            operation,
            &state,
            "ARGUMENT_INVALID",
            "the resize request id is invalid",
        );
    };
    let Ok(size) = ownership_core::ConsoleSize::new(geometry.cols, geometry.rows) else {
        return reject_resize(
            shared,
            request,
            operation,
            &state,
            "ARGUMENT_INVALID",
            "resize geometry is invalid",
        );
    };
    match resize_admission(&state, request, geometry) {
        ResizeAdmission::Conflict => {
            return reject_resize(
                shared,
                request,
                operation,
                &state,
                "REQUEST_CONFLICT",
                "the request id retains another geometry",
            );
        }
        ResizeAdmission::Full => {
            return reject_resize(
                shared,
                request,
                operation,
                &state,
                "CAPACITY_EXCEEDED",
                "one resize is already queued",
            );
        }
        ResizeAdmission::Replay | ResizeAdmission::New => {}
    }
    let issue = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_mut()
        .map(|controller| controller.resize(key, size));
    let (accepted, error) = match issue {
        Some(ownership_core::ConsoleIssue::Issued) => {
            let mut history = state
                .resize_geometry
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if history.len() >= 8 {
                history.pop_front();
            }
            history.push_back((request.to_string(), geometry));
            drop(history);
            {
                let mut active = state
                    .control_active
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if active.is_none() {
                    *active = Some((request.to_string(), "terminal-resize".to_string()));
                } else {
                    let mut queued = state
                        .control_queued
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    if queued.is_empty() {
                        queued.push((request.to_string(), "terminal-resize".to_string()));
                    }
                }
            }
            (true, None)
        }
        Some(ownership_core::ConsoleIssue::Replayed) => (true, None),
        Some(ownership_core::ConsoleIssue::Refused(error)) => {
            (false, Some(core_error_json(&error)))
        }
        None => (
            false,
            Some(json!({
                "code": "NATIVE_ERROR", "phase": "running", "retryable": false,
                "message": "the console controller is not live", "certainty": "proved",
            })),
        ),
    };
    let applied_now = state
        .controller
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .and_then(|controller| {
            let key = ownership_core::ConsoleCommandKey::new(request).ok()?;
            match controller.poll(&key) {
                ownership_core::ConsoleCommandPoll::Applied { geometry, .. } => Some(Geometry {
                    cols: geometry.columns(),
                    rows: geometry.rows(),
                }),
                _ => None,
            }
        });
    let applied = state.geometry.lock().unwrap_or_else(|p| p.into_inner());
    let current = applied_now
        .or_else(|| applied.as_ref().map(|(size, _)| *size))
        .unwrap_or(state.requested);
    drop(applied);
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let ack = ResizeAck {
        epoch: shared.epoch,
        request,
        operation,
        reservation_id: state.reservation_id,
        current,
        error,
        terminal: reply_snapshot(&state),
    };
    shared.send_status(&ack.payload(accepted, applied_now.is_some()))
}

fn reject_resize(
    shared: &Arc<Shared>,
    request: &str,
    operation: &str,
    state: &Arc<TerminalState>,
    code: &str,
    message: &str,
) -> super::Result<()> {
    let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
    let current = state
        .geometry
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|(size, _)| *size)
        .unwrap_or(state.requested);
    let ack = ResizeAck {
        epoch: shared.epoch,
        request,
        operation,
        reservation_id: state.reservation_id,
        current,
        error: Some(json!({
            "code": code, "phase": "running", "retryable": false,
            "message": message, "certainty": "proved",
        })),
        terminal: reply_snapshot(state),
    };
    shared.send_status(&ack.payload(false, false))
}

fn reject_command(
    shared: &Arc<Shared>,
    kind: &str,
    request: &str,
    operation: &str,
    state: Option<&Arc<TerminalState>>,
    code: &str,
    message: &str,
) -> super::Result<()> {
    let error = json!({
        "code": code, "phase": "running", "retryable": false,
        "message": message, "certainty": "proved",
    });
    let publish = state.map(|state| state.publish_gate.lock().unwrap_or_else(|p| p.into_inner()));
    let (reservation, terminal) = match state {
        Some(state) => (json!(state.reservation_id), reply_snapshot(state)),
        None => (Value::Null, Value::Null),
    };
    let sent = shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": kind,
        "requestId": request, "operationId": operation,
        "reservationId": reservation,
        "accepted": false, "error": error,
        "terminal": terminal,
    }));
    drop(publish);
    sent
}

pub fn reject_spawn(
    shared: &Arc<Shared>,
    request: &str,
    operation: &str,
    code: &str,
    message: &str,
) -> super::Result<()> {
    let facts = shared
        .reservations
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .find(|(_, reservation)| reservation.operation == operation)
        .and_then(|(id, reservation)| {
            reservation.terminal.as_ref().map(|terminal| {
                (
                    *id,
                    terminal.input,
                    terminal.output,
                    terminal.geometry,
                    terminal.stdin,
                )
            })
        });
    let error = json!({
        "code": code, "phase": "launch", "retryable": false,
        "message": message, "certainty": "proved",
    });
    let (reservation_id, terminal) = match facts {
        Some((id, input, output, geometry, stdin)) => (
            json!(id),
            refusal_snapshot(
                operation,
                id,
                input,
                output,
                Some(geometry),
                stdin,
                error.clone(),
            ),
        ),
        None => (Value::Null, Value::Null),
    };
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "spawn-terminal-ack",
        "requestId": request, "operationId": operation,
        "reservationId": reservation_id,
        "accepted": false, "error": error,
        "terminal": terminal,
    }))
}

#[cfg(test)]
fn test_terminal_state() -> Arc<TerminalState> {
    let job = Arc::new(Job::create().expect("job"));
    Arc::new(TerminalState {
        operation_id: "op".to_string(),
        reservation_id: 1,
        input_number: 1,
        output_number: 2,
        requested: Geometry { cols: 80, rows: 24 },
        stdin: StdinMode::Closed,
        limits: TerminalLimits {
            data_frame_max: 1024,
            chunk_bytes: 1024,
            io_write_max: 1024,
            queued_per_stream: 1024,
            io_read_max: 1024,
            graceful_ms: 1000,
            drain_window_ms: 1000,
            per_pty: 2,
            blocking_pool: 16,
            processes: 4,
            ptys: 1,
        },
        job,
        controller: Mutex::new(None),
        input_lane: Mutex::new(None),
        output_lane: Mutex::new(None),
        child: Mutex::new(None),
        launch: Mutex::new("reserved"),
        launch_error: Mutex::new(None),
        creation: Mutex::new("not-started"),
        geometry: Mutex::new(None),
        decision: Mutex::new(None),
        failure: Mutex::new(None),
        exit: Mutex::new(None),
        cancel: AtomicBool::new(false),
        grace: Mutex::new(None),
        input_facts: Mutex::new(InputObservation::default()),
        startup: Mutex::new(StartupPhase::Pending),
        credit_started: AtomicBool::new(false),
        credited_written: AtomicU64::new(0),
        acknowledged: AtomicU64::new(0),
        output_read: AtomicU64::new(0),
        revision: AtomicU64::new(1),
        record: Mutex::new(None),
        terminal_sent: AtomicBool::new(false),
        released: AtomicBool::new(false),
        release_pending: AtomicBool::new(false),
        answer_enqueued: AtomicBool::new(false),
        input_started: AtomicBool::new(false),
        output_started: AtomicBool::new(false),
        controller_started: AtomicBool::new(false),
        input_joining: AtomicBool::new(false),
        output_joining: AtomicBool::new(false),
        controller_joining: AtomicBool::new(false),
        final_reply: Mutex::new(None),
        release_lock: Mutex::new(()),
        publish_gate: Mutex::new(()),
        pending_spawn_ack: Mutex::new(None),
        input_joined: AtomicBool::new(false),
        output_joined: AtomicBool::new(false),
        controller_joined: AtomicBool::new(false),
        release_request: Mutex::new(None),
        threads: Mutex::new(Vec::new()),
        charge: Mutex::new(None),
        spawn_request: Mutex::new("req".to_string()),
        spawn_acked: AtomicBool::new(false),
        end: Mutex::new(None),
        output_discard: Mutex::new(None),
        closes: Mutex::new(Vec::new()),
        interrupt: Mutex::new("not-requested"),
        control_active: Mutex::new(None),
        control_queued: Mutex::new(Vec::new()),
        close_requested: AtomicBool::new(false),
        progress_sent: Mutex::new((0, 0, 0)),
        delivery: Mutex::new(DeliverySlot::default()),
        pending_ack: Mutex::new(None),
        permit: Arc::new(AtomicBool::new(true)),
        stop_sent: AtomicBool::new(false),
        stop_retry_at: Mutex::new(None),
        cancel_prepared: AtomicBool::new(false),
        exit_close_issued: AtomicBool::new(false),
        escalation: Mutex::new(EscalationFacts::default()),
        published: Mutex::new(None),
        drain: Mutex::new(None),
        pending_gaps: Mutex::new(VecDeque::new()),
        resize_geometry: Mutex::new(VecDeque::new()),
        close_returned: AtomicBool::new(false),
        scheduled_deadline: Mutex::new(0),
        deadline_observed: Mutex::new(None),
        return_tx: {
            let (tx, _rx) = std::sync::mpsc::channel();
            tx
        },
        return_rx: {
            let (_tx, rx) = std::sync::mpsc::channel();
            Mutex::new(rx)
        },
        next_token: AtomicU64::new(1),
        pending_end: Mutex::new(None),
    })
}

#[cfg(test)]
mod control_queue_tests {
    use super::*;
    use serde_json::json;

    fn failed_poll() -> ownership_core::ConsoleCommandPoll {
        ownership_core::ConsoleCommandPoll::Failed {
            hresult: Some(0x8007_0057),
            error: ownership_core::error::CoreError::win32(
                "CONSOLE_FAILED",
                "ResizePseudoConsole",
                0x8007_0057,
            ),
        }
    }

    #[test]
    fn a_failed_queued_resize_is_dequeued_and_retains_its_refusal() {
        let state = test_terminal_state();
        *state
            .control_queued
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            vec![("resize-b".to_string(), "terminal-resize".to_string())];
        let key = ownership_core::ConsoleCommandKey::new("resize-b").expect("key");
        apply_control_poll(&state, &key, "terminal-resize", failed_poll());
        assert!(
            state
                .control_queued
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "a failed queued resize must leave the service control queue"
        );
        let failure = state
            .failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("the refusal is retained");
        assert_eq!(failure["code"], json!("CONSOLE_FAILED"));
        assert_eq!(failure["nativeCode"], json!(0x8007_0057u32));
    }

    #[test]
    fn a_failed_active_resize_clears_only_the_active_control() {
        let state = test_terminal_state();
        *state
            .control_active
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            Some(("resize-a".to_string(), "terminal-resize".to_string()));
        *state
            .control_queued
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            vec![("resize-b".to_string(), "terminal-resize".to_string())];
        let key = ownership_core::ConsoleCommandKey::new("resize-a").expect("key");
        apply_control_poll(&state, &key, "terminal-resize", failed_poll());
        assert!(state
            .control_active
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert_eq!(
            state
                .control_queued
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .len(),
            1,
            "the queued resize is not the failed one"
        );
    }
}

#[cfg(test)]
mod escalation_tests {
    use super::*;
    use serde_json::json;

    fn cancelled_at(requested: u64, grace: u64) -> Arc<TerminalState> {
        let state = test_terminal_state();
        {
            let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
            facts.requested_at = Some(requested);
        }
        *state.grace.lock().unwrap_or_else(|p| p.into_inner()) = Some(grace);
        state
    }

    /// A grace that expired with cleanup still unproved reports the forced Job
    /// step at that grace even when no process is left in the Job, because a
    /// ConPTY session can outlive its client.
    #[test]
    fn a_grace_expired_with_cleanup_unproved_reports_the_forced_job_step() {
        let now = ownership_core::monotonic_millis();
        let requested = now.saturating_sub(1_000);
        let grace = requested.saturating_add(1_000);
        let state = cancelled_at(requested, grace);
        assert!(
            matches!(state.job.is_empty(), Ok(true)),
            "the step is still a fact with no live Job process"
        );
        let escalation = escalation_json(&state);
        assert_eq!(escalation["gracefulAction"], json!("interrupt"));
        assert_eq!(escalation["requestedAtNativeMs"], json!(requested));
        assert_eq!(escalation["forcedAtNativeMs"], json!(grace));
        assert_eq!(escalation["forcedScope"], json!("job"));
        assert_eq!(escalation["cleanupCompletedAtNativeMs"], json!(0));
        let facts = *state.escalation.lock().unwrap_or_else(|p| p.into_inner());
        assert_eq!(facts.forced_at, Some(grace), "the step is retained");
    }

    /// Cleanup proved inside the declared window leaves the step graceful.
    #[test]
    fn cleanup_proved_inside_the_grace_reports_no_forced_step() {
        let now = ownership_core::monotonic_millis();
        let requested = now.saturating_sub(1_000);
        let grace = now.saturating_sub(1);
        let state = cancelled_at(requested, grace);
        {
            let mut facts = state.escalation.lock().unwrap_or_else(|p| p.into_inner());
            facts.cleanup_completed_at = Some(requested.saturating_add(500));
        }
        let escalation = escalation_json(&state);
        assert_eq!(escalation["forcedAtNativeMs"], json!(0));
        assert_eq!(escalation["forcedScope"], Value::Null);
    }

    /// Before the declared grace the forced step has not run yet.
    #[test]
    fn before_the_declared_grace_reports_no_forced_step() {
        let now = ownership_core::monotonic_millis();
        let grace = now.saturating_add(1_000);
        let state = cancelled_at(now, grace);
        let escalation = escalation_json(&state);
        assert_eq!(escalation["forcedAtNativeMs"], json!(0));
        assert_eq!(escalation["forcedScope"], Value::Null);
    }
}

#[cfg(all(test, feature = "terminal-fault-injection"))]
mod control_queue_seam_tests {
    use super::*;

    #[test]
    fn a_controller_rejected_queued_resize_leaves_the_service_queue() {
        let state = test_terminal_state();
        let mut controller = ConsoleController::prepare(
            ownership_core::ConsoleControlReservation::new(8, 64).expect("reservation"),
        )
        .expect("controller");
        controller.simulate_launched(ownership_core::ConsoleSize::new(80, 24).expect("size"));
        let size = ownership_core::ConsoleSize::new(100, 40).expect("size");
        assert!(matches!(
            controller.resize(
                ownership_core::ConsoleCommandKey::new("resize-a").expect("key"),
                size
            ),
            ownership_core::ConsoleIssue::Issued
        ));
        assert!(matches!(
            controller.resize(
                ownership_core::ConsoleCommandKey::new("resize-b").expect("key"),
                size
            ),
            ownership_core::ConsoleIssue::Issued
        ));
        assert!(
            controller.fail_queued_resize(ownership_core::error::CoreError::win32(
                "CONSOLE_FAILED",
                "ResizePseudoConsole",
                0x8007_0057,
            ))
        );
        retain_controller(&state, controller);
        *state
            .control_queued
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            vec![("resize-b".to_string(), "terminal-resize".to_string())];
        pump_control(&state);
        assert!(
            state
                .control_queued
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "the failed queued resize must not stay retained"
        );
        assert!(state
            .failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn geometry_normalizes_only_when_both_axes_are_absent() {
        assert_eq!(Geometry::parse(&json!({})), Some(Geometry::DEFAULT));
        assert_eq!(
            Geometry::parse(&json!({ "cols": 80, "rows": 24 })),
            Some(Geometry::DEFAULT)
        );
        assert_eq!(Geometry::parse(&json!({ "cols": 0, "rows": 24 })), None);
        assert_eq!(Geometry::parse(&json!({ "cols": 1001, "rows": 24 })), None);
        assert_eq!(Geometry::parse(&json!({ "cols": 80 })), None);
        assert_eq!(Geometry::parse(&json!({ "rows": 24 })), None);
    }

    #[test]
    fn stdin_modes_are_closed() {
        assert_eq!(StdinMode::parse(&json!("closed")), Some(StdinMode::Closed));
        assert_eq!(StdinMode::parse(&json!("pipe")), Some(StdinMode::Pipe));
        assert_eq!(StdinMode::parse(&json!("file")), Some(StdinMode::File));
        assert_eq!(StdinMode::parse(&json!("stderr")), None);
        assert_eq!(StdinMode::parse(&json!(null)), None);
    }

    #[test]
    fn terminal_output_bounds_leave_room_for_the_host_ledger() {
        let complete = json!({
            "bytes": {
                "dataFrameMax": 262144, "dataChunk": 65536, "ioWriteMaxBytes": 262144,
                // The default per-stream ledger is 4 MiB.
                "queuedPerStream": 4194304, "ioReadMaxBytes": 262144,
            },
            "cancellation": { "gracefulMs": 2000 },
            "drain": { "descendantWindowMs": 5000 },
            "threads": { "perPty": 2, "blockingPoolPerWorker": 16 },
            "processes": { "perSession": 8, "ptyPerSession": 2 },
        });
        let limits = TerminalLimits::parse(Some(&complete)).expect("limits");
        let (producer, batch) = limits.output_bounds();
        // K is the single borrowed batch: dataChunk, frame and 1 MiB capped.
        assert_eq!(batch, 65536);
        // B covers one batch and its scratch, never the whole ledger.
        assert_eq!(producer, 131072);
        assert!(producer < limits.queued_per_stream);
        let lane =
            ownership_core::OutputLimits::new(producer as usize, batch as usize).expect("bounds");
        assert_eq!(lane.producer_bytes(), producer as usize);
        assert_eq!(lane.batch_bytes(), batch as usize);
        assert_eq!(lane.scratch_bytes(), batch as usize);
        assert_eq!(lane.queue_bytes(), batch as usize);

        // A chunk larger than the frame stays frame-bounded.
        let mut frame_bound = complete.clone();
        frame_bound["bytes"]["dataChunk"] = json!(1048576);
        let limits = TerminalLimits::parse(Some(&frame_bound)).expect("limits");
        assert_eq!(limits.output_bounds(), (524288, 262144));

        // Tiny declared limits stay honest and constructible.
        let tiny = json!({
            "bytes": {
                "dataFrameMax": 1, "dataChunk": 1, "ioWriteMaxBytes": 1,
                "queuedPerStream": 1, "ioReadMaxBytes": 1,
            },
            "cancellation": { "gracefulMs": 1 },
            "drain": { "descendantWindowMs": 1 },
            "threads": { "perPty": 1, "blockingPoolPerWorker": 1 },
            "processes": { "perSession": 1, "ptyPerSession": 1 },
        });
        let limits = TerminalLimits::parse(Some(&tiny)).expect("limits");
        let (producer, batch) = limits.output_bounds();
        assert_eq!((producer, batch), (2, 1));
        assert!(ownership_core::OutputLimits::new(producer as usize, batch as usize).is_ok());
    }

    #[test]
    fn limits_reject_incomplete_or_oversized_bounds() {
        let complete = json!({
            "bytes": {
                "dataFrameMax": 262144, "dataChunk": 65536, "ioWriteMaxBytes": 262144,
                "queuedPerStream": 262144, "ioReadMaxBytes": 262144,
            },
            "cancellation": { "gracefulMs": 2000 },
            "drain": { "descendantWindowMs": 5000 },
            "threads": { "perPty": 2, "blockingPoolPerWorker": 16 },
            "processes": { "perSession": 8, "ptyPerSession": 2 },
        });
        let limits = TerminalLimits::parse(Some(&complete)).expect("limits");
        assert_eq!(limits.active_input_bytes(), 65536);
        let (producer, batch) = limits.output_bounds();
        assert!(producer >= batch && batch == 65536);

        let mut oversized = complete.clone();
        oversized["bytes"]["dataFrameMax"] = json!(64 * 1024 * 1024);
        assert!(TerminalLimits::parse(Some(&oversized)).is_none());

        let mut missing = complete.clone();
        missing["threads"]
            .as_object_mut()
            .expect("threads")
            .remove("perPty");
        assert!(TerminalLimits::parse(Some(&missing)).is_none());
    }
}

#[cfg(test)]
mod seam_tests {
    use super::*;
    use ownership_core::{create_input_pipe, create_output_pipe, PipeReader, PipeWriter};

    fn bounded<F: FnMut() -> bool>(mut condition: F) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    #[test]
    fn the_output_seam_keeps_a_partial_settlement_suffix_oldest_first() {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let mut writer = PipeWriter::adopt(value).expect("writer");
        let mut lane = match ownership_core::ConsoleOutputLane::start(
            reader,
            1,
            ownership_core::OutputLimits::new(16, 8).expect("limits"),
        ) {
            ownership_core::OutputStart::Started(lane) => lane,
            ownership_core::OutputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        assert!(writer.write(b"hello").error.is_none());
        assert!(bounded(|| lane.settlement().read_prefix == 5));
        let first = match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected a batch, got {other:?}"),
        };
        assert_eq!(first.bytes(), b"hello");
        match lane.settle_batch(first, 3) {
            Ok(ownership_core::OutputAck::Acknowledged {
                accepted,
                acknowledged_prefix,
            }) => {
                assert_eq!(accepted, 3);
                assert_eq!(acknowledged_prefix, 3);
            }
            other => panic!("unexpected settlement: {other:?}"),
        }
        let second = match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected the retained suffix, got {other:?}"),
        };
        assert_eq!(second.from(), 3);
        assert_eq!(second.bytes(), b"lo");
        assert!(matches!(
            lane.settle_batch(second, 2),
            Ok(ownership_core::OutputAck::Acknowledged {
                acknowledged_prefix: 5,
                ..
            })
        ));
        assert!(matches!(
            lane.request_close("close", ownership_core::monotonic_millis()),
            ownership_core::OutputCloseIssue::Accepted { .. }
        ));
        assert!(bounded(|| lane.settlement().reader_closed));
        assert!(matches!(
            lane.dispose_retained(),
            ownership_core::OutputDisposal::Disposed { discarded: None }
        ));
        drop(writer);
    }

    #[test]
    fn the_input_seam_aborts_the_unissued_tail_with_exact_discard() {
        let (read_end, writer) = create_input_pipe(None).expect("input pipe");
        let value = read_end.value();
        std::mem::forget(read_end);
        let _reader = PipeReader::adopt(value).expect("reader");
        let lane = match ownership_core::ConsoleInputLane::start(
            writer,
            1,
            ownership_core::InputLimits::new(1024, 4).expect("limits"),
            ownership_core::InputFeed::User,
        ) {
            ownership_core::InputStart::Started(lane) => lane,
            ownership_core::InputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        assert!(matches!(
            lane.enqueue(0, b"abcd".to_vec()),
            ownership_core::InputEnqueue::Queued { .. }
        ));
        assert!(matches!(
            lane.enqueue(4, b"efgh".to_vec()),
            ownership_core::InputEnqueue::Queued { .. }
        ));
        let abort = lane
            .abort(ownership_core::InputFenceTarget::Accepted, None)
            .expect("abort");
        assert_eq!(abort.final_offset, 8);
        assert_eq!(
            abort.discarded,
            Some(ownership_core::LaneDiscardRange { from: 0, to: 8 })
        );
        assert!(lane.activate().is_err());
        assert!(bounded(|| lane.settlement().writer_closed));
        assert_eq!(lane.settlement().written_prefix, 0);
        assert_eq!(
            lane.settlement().discard_queued,
            Some(ownership_core::LaneDiscardRange { from: 0, to: 8 })
        );
    }
}

#[cfg(test)]
mod red_delivery_tests {
    use super::*;
    use ownership_core::{create_output_pipe, PipeWriter};

    #[test]
    fn send_success_alone_never_advances_the_acknowledged_prefix() {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let mut writer = PipeWriter::adopt(value).expect("writer");
        let mut lane = match ownership_core::ConsoleOutputLane::start(
            reader,
            1,
            ownership_core::OutputLimits::new(16, 8).expect("limits"),
        ) {
            ownership_core::OutputStart::Started(lane) => lane,
            ownership_core::OutputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        assert!(writer.write(b"hello").error.is_none());
        let deadline = Instant::now() + Duration::from_secs(10);
        while lane.settlement().read_prefix != 5 {
            assert!(Instant::now() < deadline, "the lane never read the batch");
            std::thread::sleep(Duration::from_millis(5));
        }
        let batch = match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected a batch, got {other:?}"),
        };
        let mut slot = DeliverySlot::default();
        assert!(slot.offer(batch));
        let offered = slot.take_unsent().expect("offered batch");
        slot.restore_sent(offered, 0);
        // Sending is not host acceptance: the lane acknowledgement must not move.
        assert_eq!(lane.settlement().acknowledged_prefix, 0);
        let accepted = slot.take_for_settlement().expect("outstanding batch");
        assert!(matches!(
            lane.settle_batch(accepted, 5),
            Ok(ownership_core::OutputAck::Acknowledged {
                acknowledged_prefix: 5,
                ..
            })
        ));
        assert_eq!(lane.settlement().acknowledged_prefix, 5);
        drop(writer);
    }
}

#[cfg(test)]
mod handoff_tests {
    use super::super::pipe_service::FramePayload;
    use super::*;
    use ownership_core::{create_output_pipe, PipeWriter};

    fn lane_with(bytes: &[u8]) -> (ownership_core::ConsoleOutputLane, PipeWriter) {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let mut writer = PipeWriter::adopt(value).expect("writer");
        let lane = match ownership_core::ConsoleOutputLane::start(
            reader,
            1,
            ownership_core::OutputLimits::new(16, 8).expect("limits"),
        ) {
            ownership_core::OutputStart::Started(lane) => lane,
            ownership_core::OutputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        assert!(writer.write(bytes).error.is_none());
        let deadline = Instant::now() + Duration::from_secs(10);
        while lane.settlement().read_prefix != bytes.len() as u64 {
            assert!(Instant::now() < deadline, "the lane never read the bytes");
            std::thread::sleep(Duration::from_millis(5));
        }
        (lane, writer)
    }

    fn take(lane: &mut ownership_core::ConsoleOutputLane) -> OutputBatch {
        match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected a batch, got {other:?}"),
        }
    }

    fn header() -> super::super::FrameHeader {
        super::super::FrameHeader {
            frame_type: ownership_core::frame::frame_type::DATA,
            direction: ownership_core::frame::Direction::Out,
            stream_number: 1,
            byte_offset: 0,
            payload_length: 5,
            incarnation_epoch: 1,
        }
    }

    #[test]
    fn enqueue_and_write_success_without_a_host_ack_keeps_the_batch_owned() {
        let (mut lane, writer) = lane_with(b"hello");
        let batch = take(&mut lane);
        let pipe = super::super::pipe_service::PipeShared::new();
        let (tx, rx) = std::sync::mpsc::channel();
        let frame = super::super::pipe_service::TerminalFrame {
            header: header(),
            payload: Box::new(batch),
            ret: tx,
        };
        assert!(pipe.enqueue_terminal(frame).is_ok());
        let frame = pipe.take_terminal().expect("typed frame");
        let length = (super::super::HEADER_LEN + frame.payload.bytes().len()) as u64;
        pipe.terminal_done(length);
        let _ = frame.ret.send(frame.payload);
        let returned = rx.try_recv().expect("returned payload");
        let batch = returned
            .into_any()
            .downcast::<OutputBatch>()
            .expect("output batch");
        let mut slot = DeliverySlot::default();
        assert!(slot.offer(*batch));
        let offered = slot.take_unsent().expect("offered");
        slot.mark_in_flight(0);
        let any = Box::new(offered).into_any();
        let batch = any.downcast::<OutputBatch>().expect("batch");
        slot.restore_sent(*batch, 0);
        // Write success is not host acceptance.
        assert_eq!(lane.settlement().acknowledged_prefix, 0);
        let settled = slot.take_for_settlement().expect("sent batch");
        assert!(matches!(
            lane.settle_batch(settled, 3),
            Ok(ownership_core::OutputAck::Acknowledged {
                acknowledged_prefix: 3,
                ..
            })
        ));
        let suffix = take(&mut lane);
        assert_eq!(suffix.from(), 3);
        assert_eq!(suffix.bytes(), b"lo");
        assert!(matches!(
            lane.settle_batch(suffix, 2),
            Ok(ownership_core::OutputAck::Acknowledged {
                acknowledged_prefix: 5,
                ..
            })
        ));
        drop(writer);
    }

    #[test]
    fn a_refused_terminal_enqueue_preserves_the_payload_exactly() {
        let (mut lane, writer) = lane_with(b"hello");
        let batch = take(&mut lane);
        let pipe = super::super::pipe_service::PipeShared::new();
        pipe.close_data();
        let (tx, _rx) = std::sync::mpsc::channel();
        let frame = super::super::pipe_service::TerminalFrame {
            header: header(),
            payload: Box::new(batch),
            ret: tx,
        };
        let refused = pipe.enqueue_terminal(frame).expect_err("closed queue");
        let batch = refused
            .payload
            .into_any()
            .downcast::<OutputBatch>()
            .expect("output batch");
        assert_eq!(batch.bytes(), b"hello");
        drop(writer);
    }

    #[test]
    fn an_in_flight_or_unacked_batch_is_never_settlement_proof() {
        let (mut lane, writer) = lane_with(b"hello");
        let batch = take(&mut lane);
        let mut slot = DeliverySlot::default();
        assert!(slot.offer(batch));
        let offered = slot.take_unsent().expect("offered");
        slot.mark_in_flight(1);
        let any = Box::new(offered).into_any();
        let batch = any.downcast::<OutputBatch>().expect("batch");
        slot.restore_sent(*batch, 1);
        // A restored batch without a host acknowledgement is not settleable.
        assert!(slot.take_for_settlement().is_some());
        assert_eq!(lane.settlement().acknowledged_prefix, 0);
        drop(writer);
    }
}

#[cfg(test)]
mod startup_ownership_tests {
    use super::*;

    #[test]
    fn the_launch_permit_shares_the_owner_revocation() {
        let flag = Arc::new(AtomicBool::new(true));
        let permit = Permit(Arc::clone(&flag));
        assert!(permit.claim_issuance());
        flag.store(false, Ordering::SeqCst);
        assert!(!permit.claim_issuance());
    }

    #[test]
    fn a_prepared_controller_is_retained_in_the_owner() {
        let state = test_terminal_state();
        let controller = ConsoleController::prepare(
            ownership_core::ConsoleControlReservation::new(8, 64).expect("reservation"),
        )
        .expect("controller");
        retain_controller(&state, controller);
        assert!(state
            .controller
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
    }
}

#[cfg(test)]
mod service_state_tests {
    use super::*;

    #[test]
    fn a_refusal_snapshot_has_no_applied_geometry() {
        let snapshot = refusal_snapshot(
            "op",
            3,
            4,
            5,
            Some(Geometry { cols: 80, rows: 24 }),
            StdinMode::Pipe,
            json!({ "code": "REQUEST_CONFLICT", "phase": "launch", "message": "x", "retryable": false }),
        );
        assert_eq!(snapshot["geometry"], Value::Null);
        assert_eq!(snapshot["launch"]["state"], json!("not-launched"));
        assert_eq!(snapshot["launch"]["error"], Value::Null);
        assert_eq!(snapshot["cleanup"]["termination"], json!("not-requested"));
        assert_eq!(snapshot["cleanup"]["finalization"], json!("pending"));
        assert_eq!(snapshot["cleanup"]["certainty"], json!("uncertain"));
        assert!(snapshot["cleanup"].get("complete").is_none());
        assert_eq!(snapshot["reservationId"], json!(3));
    }
}

#[cfg(test)]
mod close_admission_tests {
    use super::*;

    fn fact(request: &str, deadline: u64, final_offset: u64) -> Value {
        json!({
            "requestId": request, "direction": "in",
            "requestedFinalOffset": final_offset, "finalOffset": final_offset,
            "drainDeadlineNativeMs": deadline, "closedDirections": [], "error": null,
        })
    }

    #[test]
    fn close_admission_is_exact_and_immutable() {
        let closes = vec![fact("a", 100, 8)];
        assert_eq!(
            close_admission(&closes, Some("in"), "a", 100, Some(8)),
            CloseAdmission::Replay
        );
        assert_eq!(
            close_admission(&closes, Some("in"), "a", 101, Some(8)),
            CloseAdmission::Conflict
        );
        assert_eq!(
            close_admission(&closes, Some("in"), "a", 100, Some(9)),
            CloseAdmission::Conflict
        );
        assert_eq!(
            close_admission(&closes, Some("in"), "b", 100, Some(8)),
            CloseAdmission::Conflict
        );
        assert_eq!(
            close_admission(&closes, Some("out"), "b", 100, None),
            CloseAdmission::New
        );
        assert_eq!(
            close_admission(&[], None, "c", 100, None),
            CloseAdmission::New
        );
    }
}

#[cfg(test)]
mod causal_release_tests {
    use super::*;
    use serde_json::json;

    struct TestSink {
        frames: Mutex<Vec<(u8, u64, Value)>>,
        refuse: AtomicBool,
    }

    impl super::super::pipeline_service::StatusSink for TestSink {
        fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
            if self.refuse.load(Ordering::SeqCst) {
                return false;
            }
            self.frames.lock().unwrap_or_else(|p| p.into_inner()).push((
                frame_type,
                stream,
                payload.clone(),
            ));
            true
        }
    }

    pub(super) fn fixture() -> Arc<TerminalState> {
        let job = Arc::new(Job::create().expect("job"));
        let (tx, rx) = std::sync::mpsc::channel();
        Arc::new(TerminalState {
            operation_id: "op".to_string(),
            reservation_id: 1,
            input_number: 1,
            output_number: 2,
            requested: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Closed,
            limits: TerminalLimits {
                data_frame_max: 1024,
                chunk_bytes: 1024,
                io_write_max: 1024,
                queued_per_stream: 1024,
                io_read_max: 1024,
                graceful_ms: 1000,
                drain_window_ms: 1000,
                per_pty: 2,
                blocking_pool: 16,
                processes: 4,
                ptys: 1,
            },
            job,
            controller: Mutex::new(None),
            input_lane: Mutex::new(None),
            output_lane: Mutex::new(None),
            child: Mutex::new(None),
            launch: Mutex::new("reserved"),
            launch_error: Mutex::new(None),
            creation: Mutex::new("not-started"),
            geometry: Mutex::new(None),
            decision: Mutex::new(None),
            failure: Mutex::new(None),
            exit: Mutex::new(None),
            cancel: AtomicBool::new(false),
            grace: Mutex::new(None),
            input_facts: Mutex::new(InputObservation::default()),
            startup: Mutex::new(StartupPhase::Pending),
            credit_started: AtomicBool::new(false),
            credited_written: AtomicU64::new(0),
            acknowledged: AtomicU64::new(0),
            output_read: AtomicU64::new(0),
            revision: AtomicU64::new(1),
            record: Mutex::new(None),
            terminal_sent: AtomicBool::new(false),
            released: AtomicBool::new(false),
            release_pending: AtomicBool::new(false),
            release_lock: Mutex::new(()),
            publish_gate: Mutex::new(()),
            pending_spawn_ack: Mutex::new(None),
            release_request: Mutex::new(None),
            input_joined: AtomicBool::new(false),
            output_joined: AtomicBool::new(false),
            controller_joined: AtomicBool::new(false),
            answer_enqueued: AtomicBool::new(false),
            final_reply: Mutex::new(None),
            threads: Mutex::new(Vec::new()),
            charge: Mutex::new(None),
            spawn_request: Mutex::new("req".to_string()),
            spawn_acked: AtomicBool::new(false),
            end: Mutex::new(None),
            output_discard: Mutex::new(None),
            closes: Mutex::new(Vec::new()),
            interrupt: Mutex::new("not-requested"),
            control_active: Mutex::new(None),
            control_queued: Mutex::new(Vec::new()),
            close_requested: AtomicBool::new(false),
            progress_sent: Mutex::new((0, 0, 0)),
            delivery: Mutex::new(DeliverySlot::default()),
            pending_ack: Mutex::new(None),
            pending_end: Mutex::new(None),
            permit: Arc::new(AtomicBool::new(true)),
            stop_sent: AtomicBool::new(false),
            stop_retry_at: Mutex::new(None),
            cancel_prepared: AtomicBool::new(false),
            exit_close_issued: AtomicBool::new(false),
            escalation: Mutex::new(EscalationFacts::default()),
            published: Mutex::new(None),
            drain: Mutex::new(None),
            pending_gaps: Mutex::new(VecDeque::new()),
            resize_geometry: Mutex::new(VecDeque::new()),
            close_returned: AtomicBool::new(false),
            scheduled_deadline: Mutex::new(0),
            deadline_observed: Mutex::new(None),
            input_started: AtomicBool::new(false),
            output_started: AtomicBool::new(false),
            controller_started: AtomicBool::new(false),
            input_joining: AtomicBool::new(false),
            output_joining: AtomicBool::new(false),
            controller_joining: AtomicBool::new(false),
            return_tx: tx,
            return_rx: Mutex::new(rx),
            next_token: AtomicU64::new(1),
        })
    }

    #[test]
    fn a_held_release_keeps_the_charge_and_refuses_reclamation() {
        let state = fixture();
        let budget = Arc::new(Mutex::new(IoBudget {
            live: 0,
            pending: 2,
        }));
        *state.charge.lock().unwrap_or_else(|p| p.into_inner()) = Some(TerminalCharge {
            budget: Arc::clone(&budget),
            threads: 2,
            pending: true,
            live: false,
        });
        assert!(!reclamation_proof(&state));
        // Held ownership is not proof: no finalize path runs, so the charge stays pending.
        assert_eq!(budget.lock().unwrap_or_else(|p| p.into_inner()).pending, 2);
        if let Some(charge) = state
            .charge
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            charge.settle();
        }
        assert_eq!(budget.lock().unwrap_or_else(|p| p.into_inner()).pending, 0);
    }

    #[test]
    fn a_held_startup_absence_is_not_joined_proof() {
        assert!(!absent_slot_joined(true));
        assert!(absent_slot_joined(false));
        let state = fixture();
        state.input_started.store(true, Ordering::SeqCst);
        state.input_joining.store(true, Ordering::SeqCst);
        assert!(!reclamation_proof(&state));
        state.input_joining.store(false, Ordering::SeqCst);
        assert!(!absent_slot_joined(true));
    }

    fn complete(state: &Arc<TerminalState>) {
        state.input_joined.store(true, Ordering::SeqCst);
        state.output_joined.store(true, Ordering::SeqCst);
        state.controller_joined.store(true, Ordering::SeqCst);
        state.terminal_sent.store(true, Ordering::SeqCst);
    }

    fn link(sink: Arc<TestSink>) -> super::super::pipeline_service::ServiceLink {
        super::super::pipeline_service::ServiceLink::new(7, Arc::new(AtomicBool::new(false)), sink)
    }

    #[test]
    fn a_refused_final_answer_is_replayed_byte_for_byte() {
        let state = fixture();
        complete(&state);
        let sink = Arc::new(TestSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(true),
        });
        let link = link(sink.clone());
        assert!(!release_answer(&link, 7, &state, "release-1"));
        let retained = state
            .final_reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("the refused final reply is retained");
        assert_eq!(retained["cleanup"]["certainty"], json!("proved"));
        assert_eq!(retained["cleanup"]["finalization"], json!("complete"));
        sink.refuse.store(false, Ordering::SeqCst);
        assert!(release_answer(&link, 7, &state, "release-1"));
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        let (_, _, sent) = frames.last().expect("one replayed frame");
        assert_eq!(sent, &retained);
        assert_eq!(sent["requestId"], json!("release-1"));
    }

    #[test]
    fn a_pending_answer_is_not_frozen_and_advances_to_the_final_one() {
        let state = fixture();
        let sink = Arc::new(TestSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(false),
        });
        let link = link(sink.clone());
        assert!(release_answer(&link, 7, &state, "r1"));
        assert!(state
            .final_reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        let pending = {
            let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
            frames.last().expect("pending answer").2.clone()
        };
        assert_eq!(pending["cleanup"]["certainty"], json!("uncertain"));
        complete(&state);
        assert!(release_answer(&link, 7, &state, "r1"));
        let frozen = state
            .final_reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("the complete answer is frozen");
        assert_eq!(frozen["cleanup"]["certainty"], json!("proved"));
        assert!(
            frozen["terminal"]["revision"].as_u64() > pending["terminal"]["revision"].as_u64(),
            "the final observation must own a newer revision"
        );
        let before = sink.frames.lock().unwrap_or_else(|p| p.into_inner()).len();
        assert!(release_answer(&link, 7, &state, "r2"));
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        assert_eq!(frames.len(), before + 1);
        let (_, _, replayed) = frames.last().expect("replay");
        assert_eq!(replayed["terminal"], frozen["terminal"]);
        assert_eq!(replayed["requestId"], json!("r2"));
    }

    #[test]
    fn a_new_request_recovers_the_retained_identity() {
        let _serial = RELEASE_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_released_replies();
        let reply = json!({
            "requestId": "r1", "found": true,
            "cleanup": {
                "termination": "observed", "jobEmptiness": "empty",
                "pendingIo": "none", "finalization": "complete", "certainty": "proved",
            },
            "terminal": { "version": 1, "revision": 9 },
        });
        retain_released_reply("op-recover", "r1", reply);
        let replayed = released_reply("op-recover", "r2").expect("identity recovery");
        assert_eq!(replayed["requestId"], json!("r2"));
        assert_eq!(replayed["terminal"]["revision"], json!(9));
        let cleanup = released_cleanup("op-recover").expect("retained cleanup");
        assert_eq!(cleanup["operationId"], json!("op-recover"));
        assert_eq!(cleanup["cleanup"]["certainty"], json!("proved"));
        assert_eq!(cleanup["cleanup"]["finalization"], json!("complete"));
        assert_eq!(cleanup["cleanup"]["terminal"]["revision"], json!(9));
        assert_eq!(released_reply("op-unknown", "r3"), None);
    }

    struct BlockingSink {
        frames: Mutex<Vec<(u8, u64, Value)>>,
        entered: Mutex<bool>,
        entered_cv: std::sync::Condvar,
        open: Mutex<bool>,
        open_cv: std::sync::Condvar,
        first: AtomicBool,
    }

    impl super::super::pipeline_service::StatusSink for BlockingSink {
        fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
            self.frames.lock().unwrap_or_else(|p| p.into_inner()).push((
                frame_type,
                stream,
                payload.clone(),
            ));
            if self.first.swap(false, Ordering::SeqCst) {
                *self.entered.lock().unwrap_or_else(|p| p.into_inner()) = true;
                self.entered_cv.notify_all();
                let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
                let deadline = Instant::now() + Duration::from_secs(5);
                while !*open {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    let (guard, _) = self
                        .open_cv
                        .wait_timeout(open, remaining)
                        .unwrap_or_else(|p| p.into_inner());
                    open = guard;
                }
            }
            true
        }
    }

    #[test]
    fn a_newer_observation_cannot_overtake_a_blocked_older_reply() {
        let state = fixture();
        let sink = Arc::new(BlockingSink {
            frames: Mutex::new(Vec::new()),
            entered: Mutex::new(false),
            entered_cv: std::sync::Condvar::new(),
            open: Mutex::new(false),
            open_cv: std::sync::Condvar::new(),
            first: AtomicBool::new(true),
        });
        let first_link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        let second_link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        let first = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || release_answer(&first_link, 7, &state, "r1"))
        };
        {
            let mut entered = sink.entered.lock().unwrap_or_else(|p| p.into_inner());
            let deadline = Instant::now() + Duration::from_secs(5);
            while !*entered {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "the first reply never entered the sink"
                );
                let (guard, _) = sink
                    .entered_cv
                    .wait_timeout(entered, remaining)
                    .unwrap_or_else(|p| p.into_inner());
                entered = guard;
            }
        }
        complete(&state);
        let second = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || release_answer(&second_link, 7, &state, "r2"))
        };
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            assert_eq!(
                sink.frames.lock().unwrap_or_else(|p| p.into_inner()).len(),
                1,
                "a newer observation reached the sink before the older publication"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        *sink.open.lock().unwrap_or_else(|p| p.into_inner()) = true;
        sink.open_cv.notify_all();
        assert!(first.join().expect("first"));
        assert!(second.join().expect("second"));
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].2["requestId"], json!("r1"));
        assert_eq!(frames[1].2["requestId"], json!("r2"));
        assert!(
            frames[1].2["terminal"]["revision"].as_u64()
                > frames[0].2["terminal"]["revision"].as_u64()
        );
        assert_eq!(frames[0].2["cleanup"]["certainty"], json!("uncertain"));
        assert_eq!(frames[1].2["cleanup"]["certainty"], json!("proved"));
    }

    #[test]
    fn a_joining_flag_does_not_hide_an_absent_slot() {
        let state = fixture();
        state.input_joining.store(true, Ordering::SeqCst);
        assert!(absent_slot_joined(
            state.input_started.load(Ordering::SeqCst)
        ));
        state.input_started.store(true, Ordering::SeqCst);
        assert!(!absent_slot_joined(
            state.input_started.load(Ordering::SeqCst)
        ));
    }
}

#[cfg(test)]
mod causal_publication_tests {
    use super::*;

    struct RefusableSink {
        frames: Mutex<Vec<(u8, u64, Value)>>,
        refuse: AtomicBool,
    }

    impl super::super::pipeline_service::StatusSink for RefusableSink {
        fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
            if self.refuse.load(Ordering::SeqCst) {
                return false;
            }
            self.frames.lock().unwrap_or_else(|p| p.into_inner()).push((
                frame_type,
                stream,
                payload.clone(),
            ));
            true
        }
    }

    #[test]
    fn a_refused_eof_keeps_the_pending_end_and_retries() {
        let state = causal_release_tests::fixture();
        let sink = Arc::new(RefusableSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(true),
        });
        let link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        *state.pending_end.lock().unwrap_or_else(|p| p.into_inner()) =
            Some(ownership_core::OutputEnd::Eof {
                at_native_ms: 10,
                read_prefix: 5,
            });
        flush_end(&link, 7, &state);
        assert!(state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
        sink.refuse.store(false, Ordering::SeqCst);
        flush_end(&link, 7, &state);
        assert!(state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, 2);
    }

    #[test]
    fn released_replies_are_bounded_and_identity_keyed() {
        let _serial = RELEASE_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_released_replies();
        let reply = json!({
            "requestId": "r1", "found": true,
            "terminal": { "version": 1, "revision": 3 },
        });
        retain_released_reply("op-bounded", "r1", reply.clone());
        assert_eq!(released_reply("op-bounded", "r1"), Some(reply.clone()));
        let recovered = released_reply("op-bounded", "other").expect("identity recovery");
        assert_eq!(recovered["requestId"], json!("other"));
        assert_eq!(recovered["terminal"], reply["terminal"]);
        for index in 0..20 {
            retain_released_reply("op-evict", &format!("r{index}"), json!(index));
        }
        assert_eq!(released_len(), 16);
        assert!(released_identity("op-bounded").is_none());
        assert_eq!(released_identity("op-evict"), Some(json!(19)));
    }

    #[test]
    fn a_repeated_end_observation_is_idempotent() {
        let state = causal_release_tests::fixture();
        let sink = Arc::new(RefusableSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(false),
        });
        let link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        let end = ownership_core::OutputEnd::Eof {
            at_native_ms: 10,
            read_prefix: 5,
        };
        *state.pending_end.lock().unwrap_or_else(|p| p.into_inner()) = Some(end.clone());
        flush_end(&link, 7, &state);
        let published = state.end.lock().unwrap_or_else(|p| p.into_inner()).clone();
        assert!(published.is_some());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        *state.pending_end.lock().unwrap_or_else(|p| p.into_inner()) = Some(end);
        flush_end(&link, 7, &state);
        assert_eq!(
            state.end.lock().unwrap_or_else(|p| p.into_inner()).clone(),
            published
        );
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert_eq!(
            sink.frames.lock().unwrap_or_else(|p| p.into_inner()).len(),
            1
        );
    }

    #[test]
    fn the_progress_cursor_advances_only_after_publication() {
        let state = causal_release_tests::fixture();
        assert_eq!(progress_due(&state), None);
        with_input(&state, |input| input.accepted = 5);
        let next = progress_due(&state).expect("a progress fact is due");
        assert_eq!(next, (5, 0, 0));
        assert_eq!(
            *state
                .progress_sent
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
            (0, 0, 0)
        );
        progress_published(&state, next);
        assert_eq!(progress_due(&state), None);
        with_input(&state, |input| input.written = 3);
        assert_eq!(progress_due(&state), Some((5, 3, 0)));
    }
}

#[cfg(test)]
mod input_facts_tests {
    use super::*;

    fn observed(snapshot: &Value) -> (u64, u64, u64, Option<u64>, Option<u64>) {
        (
            snapshot["input"]["counters"]["accepted"]
                .as_u64()
                .expect("accepted"),
            snapshot["input"]["counters"]["written"]
                .as_u64()
                .expect("written"),
            snapshot["input"]["counters"]["discarded"]
                .as_u64()
                .expect("discarded"),
            snapshot["input"]["fence"]["finalOffset"].as_u64(),
            snapshot["input"]["discarded"]["ranges"][0]["end"].as_u64(),
        )
    }

    #[test]
    fn a_snapshot_reads_one_input_adoption_whole() {
        let state = causal_release_tests::fixture();
        with_input(&state, |input| {
            input.accepted = 5;
            input.written = 5;
            input.discarded = 2;
            input.fence = Some((5, "close-1".to_string()));
            input.page = Some(json!({
                "streamNumber": 1, "direction": "in",
                "ranges": [{
                    "streamNumber": 1, "direction": "in",
                    "start": 3, "end": 5, "cause": "cancel-discard",
                }],
                "nextCursor": null, "truncated": false, "retainedRanges": 1,
            }));
        });
        let snapshot = state.snapshot();
        assert_eq!(observed(&snapshot), (5, 5, 2, Some(5), Some(5)));
        with_input(&state, |input| {
            input.accepted = 10;
            input.written = 10;
            input.discarded = 0;
        });
        let snapshot = state.snapshot();
        assert_eq!(observed(&snapshot), (10, 10, 0, Some(5), Some(5)));
    }

    #[test]
    fn concurrent_adoptions_never_tear_the_snapshot() {
        let state = causal_release_tests::fixture();
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let state = Arc::clone(&state);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                for step in 1..=4_000u64 {
                    with_input(&state, |input| {
                        input.accepted = step;
                        input.written = step;
                        input.discarded = step;
                        input.fence = Some((step, format!("r{step}")));
                        input.page = Some(json!({
                            "streamNumber": 1, "direction": "in",
                            "ranges": [{
                                "streamNumber": 1, "direction": "in",
                                "start": step - 1, "end": step, "cause": "cancel-discard",
                            }],
                            "nextCursor": null, "truncated": false, "retainedRanges": 1,
                        }));
                    });
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        let mut reads = 0u64;
        while !done.load(Ordering::SeqCst) {
            let (accepted, written, discarded, fence, page_end) = observed(&state.snapshot());
            assert_eq!(accepted, written, "two adoptions mixed in one snapshot");
            assert_eq!(accepted, discarded, "two adoptions mixed in one snapshot");
            match fence {
                Some(offset) => {
                    assert_eq!(offset, accepted, "the fence is from another adoption");
                    assert_eq!(
                        page_end,
                        Some(accepted),
                        "the discard page is from another adoption"
                    );
                }
                None => assert_eq!(accepted, 0, "a fence-less snapshot shows no bytes"),
            }
            reads += 1;
        }
        writer.join().expect("writer");
        assert!(reads > 0, "the reader never observed an adoption");
        let (accepted, written, discarded, fence, page_end) = observed(&state.snapshot());
        assert_eq!((accepted, written, discarded), (4_000, 4_000, 4_000));
        assert_eq!(fence, Some(4_000));
        assert_eq!(page_end, Some(4_000));
    }
}

#[cfg(test)]
mod i43_correction_tests {
    use super::*;
    use ownership_core::{create_output_pipe, LaneDiscardRange, PipeWriter};

    struct RefusingSink {
        frames: Mutex<Vec<(u8, u64, Value)>>,
        refuse: AtomicBool,
    }

    impl super::super::pipeline_service::StatusSink for RefusingSink {
        fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
            if self.refuse.load(Ordering::SeqCst) {
                return false;
            }
            self.frames.lock().unwrap_or_else(|p| p.into_inner()).push((
                frame_type,
                stream,
                payload.clone(),
            ));
            true
        }
    }

    fn bounded<F: FnMut() -> bool>(mut condition: F) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    fn output_lane() -> (ConsoleOutputLane, PipeWriter) {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let writer = PipeWriter::adopt(value).expect("writer");
        let lane = match ConsoleOutputLane::start(
            reader,
            1,
            ownership_core::OutputLimits::new(16, 8).expect("limits"),
        ) {
            ownership_core::OutputStart::Started(lane) => lane,
            ownership_core::OutputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        (lane, writer)
    }

    #[test]
    fn a_pending_release_snapshot_is_never_frozen_by_a_later_proof() {
        let state = causal_release_tests::fixture();
        // The release answer captured its leaves while finalization was pending.
        let captured = state.snapshot();
        assert!(!captured_cleanup_final(&captured["cleanup"]));

        // The Job and lanes settle after that capture.
        state.input_joined.store(true, Ordering::SeqCst);
        state.output_joined.store(true, Ordering::SeqCst);
        state.controller_joined.store(true, Ordering::SeqCst);
        state.terminal_sent.store(true, Ordering::SeqCst);
        assert!(reclamation_proof(&state));
        assert!(
            !captured_cleanup_final(&captured["cleanup"]),
            "a live proof must not relabel the captured answer"
        );

        // The next answer composes from the now-proved facts and may freeze.
        let sink = Arc::new(RefusingSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(false),
        });
        let link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        assert!(!released_final_answer(&state, true));
        assert!(release_answer(&link, 7, &state, "r1"));
        let frozen = state
            .final_reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("the complete answer is frozen");
        assert_eq!(frozen["cleanup"]["certainty"], json!("proved"));
        assert_eq!(frozen["cleanup"]["finalization"], json!("complete"));
        assert!(captured_cleanup_final(&frozen["cleanup"]));
        assert!(released_final_answer(&state, true));
        assert!(!released_final_answer(&state, false));
    }

    #[test]
    fn pipe_input_credit_is_initial_then_exactly_replenished() {
        assert_eq!(credit_due(false, false, 0, 0, 4096), None);
        assert_eq!(credit_due(false, true, 10, 0, 4096), None);
        assert_eq!(credit_due(true, false, 0, 0, 32768), Some(32768));
        assert_eq!(
            credit_due(true, false, 0, 0, 1 << 20),
            Some(super::super::STDIN_CREDIT_INITIAL)
        );
        assert_eq!(credit_due(true, true, 0, 0, 4096), None);
        assert_eq!(credit_due(true, true, 4, 0, 4096), Some(4));
        assert_eq!(credit_due(true, true, 4, 4, 4096), None);
        assert_eq!(credit_due(true, true, 9, 4, 4096), Some(5));
    }

    #[test]
    fn a_small_input_lane_admits_exactly_the_initial_credit() {
        use ownership_core::{create_input_pipe, PipeReader};
        let cap = 32 * 1024u64;
        let grant = credit_due(true, false, 0, 0, cap).expect("initial grant");
        assert_eq!(grant, cap, "initial credit never exceeds the lane queue");

        let (read_end, writer) = create_input_pipe(None).expect("input pipe");
        let value = read_end.value();
        std::mem::forget(read_end);
        let _reader = PipeReader::adopt(value).expect("reader");
        let lane = match ownership_core::ConsoleInputLane::start(
            writer,
            1,
            ownership_core::InputLimits::new(cap as usize, 1024).expect("limits"),
            ownership_core::InputFeed::User,
        ) {
            ownership_core::InputStart::Started(lane) => lane,
            ownership_core::InputStart::Refused { error, .. } => panic!("refused: {error:?}"),
        };
        // The granted window fits an empty lane exactly; one more byte is Full.
        assert!(matches!(
            lane.enqueue(0, vec![1u8; grant as usize]),
            ownership_core::InputEnqueue::Queued { .. }
        ));
        assert!(matches!(
            lane.enqueue(grant, vec![2u8; 1]),
            ownership_core::InputEnqueue::Full
        ));
    }

    #[test]
    fn a_retained_terminal_answer_keeps_the_five_leaves_for_release_refusals() {
        let _serial = RELEASE_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_released_replies();
        let leaves = json!({
            "termination": "observed", "jobEmptiness": "empty",
            "pendingIo": "none", "finalization": "complete", "certainty": "proved",
        });
        let reply = json!({
            "requestId": "r1", "found": true,
            "cleanup": leaves,
            "terminal": { "version": 1, "revision": 9, "cleanup": leaves },
        });
        retain_released_reply("op-refuse", "r1", reply);
        let answer = released_answer("op-refuse").expect("retained answer");
        assert_eq!(answer["found"], json!(true));
        assert_eq!(answer["cleanup"]["certainty"], json!("proved"));
        assert_eq!(answer["cleanup"]["finalization"], json!("complete"));
        assert_eq!(answer["terminal"]["revision"], json!(9));
        assert!(released_answer("op-missing").is_none());
    }

    #[test]
    fn a_found_terminal_close_refusal_is_scoped_and_authentic() {
        let state = causal_release_tests::fixture();
        // No fence at all: the refusal is still expressible and scoped.
        let refused = close_refusal_payload(7, "r", &state, 8, "REQUEST_CONFLICT");
        assert_eq!(refused["accepted"], json!(false));
        assert_eq!(refused["fence"], Value::Null);
        assert_eq!(refused["error"]["code"], json!("REQUEST_CONFLICT"));
        assert_eq!(refused["error"]["certainty"], json!("proved"));
        assert_eq!(refused["finalOffset"], json!(8));
        assert_eq!(refused["reservationId"], json!(state.reservation_id));
        assert_eq!(refused["streamNumber"], json!(state.input_number));
        assert_eq!(
            refused["acceptedBytes"],
            refused["terminal"]["input"]["counters"]["accepted"]
        );

        // A different retained fence stays truthful in the snapshot only.
        with_input(&state, |input| {
            input.accepted = 4;
            input.written = 4;
            input.fence = Some((4, "other".to_string()));
            input.fence_applied = true;
        });
        let refused = close_refusal_payload(7, "r", &state, 8, "STREAM_OFFSET_MISMATCH");
        assert_eq!(refused["fence"], Value::Null);
        assert_eq!(
            refused["terminal"]["input"]["fence"]["finalOffset"],
            json!(4)
        );
        assert_eq!(
            refused["terminal"]["input"]["fence"]["fence"],
            json!("applied")
        );
        assert_eq!(refused["writtenBytes"], json!(4));
        assert_eq!(
            refused["discardedBytes"],
            refused["terminal"]["input"]["counters"]["discarded"]
        );
    }

    #[test]
    fn a_creating_timeout_refusal_is_uncertain_not_pending() {
        let error = creating_timeout_error();
        assert_eq!(error["code"], json!("NATIVE_ERROR"));
        assert_eq!(error["phase"], json!("launch"));
        assert_eq!(error["retryable"], json!(true));
        // The host error map admits only proved/uncertain; "pending" was
        // projected as a proved protocol violation.
        assert_eq!(error["certainty"], json!("uncertain"));
        assert!(matches!(
            error["certainty"].as_str(),
            Some("proved") | Some("uncertain")
        ));
    }

    #[test]
    fn a_console_error_without_a_win32_code_omits_it() {
        let error = core_error_json(&ownership_core::error::CoreError::new(
            ownership_core::error::CONSOLE_FAILED,
            "the output lane is not live",
        ));
        assert_eq!(error["code"], json!("NATIVE_CONSOLE_FAILED"));
        assert_eq!(error["phase"], json!("launch"));
        assert_eq!(error["retryable"], json!(false));
        assert_eq!(error["certainty"], json!("proved"));
        // A present null is refused by the public parser, so an absent code
        // must be absent from the frame rather than written as null.
        assert!(!error
            .as_object()
            .is_some_and(|frame| frame.contains_key("nativeCode")));
        let win32 = core_error_json(&ownership_core::error::CoreError::win32(
            ownership_core::error::CONSOLE_FAILED,
            "CreatePseudoConsole",
            0x8007_0057,
        ));
        assert_eq!(win32["nativeCode"], json!(0x8007_0057u32));
    }

    #[test]
    fn terminal_cleanup_leaves_track_retained_proofs() {
        let state = causal_release_tests::fixture();
        let running = cleanup_leaves(&state, reclamation_proof(&state));
        assert_eq!(running["termination"], json!("not-requested"));
        assert_eq!(running["jobEmptiness"], json!("empty"));
        assert_eq!(running["pendingIo"], json!("none"));
        assert_eq!(running["finalization"], json!("pending"));
        assert_eq!(running["certainty"], json!("uncertain"));

        state.released.store(true, Ordering::SeqCst);
        state.cancel.store(true, Ordering::SeqCst);
        let pending = cleanup_leaves(&state, reclamation_proof(&state));
        assert_eq!(pending["termination"], json!("requested"));
        assert_eq!(pending["finalization"], json!("pending"));
        assert_eq!(pending["certainty"], json!("uncertain"));

        state.input_joined.store(true, Ordering::SeqCst);
        state.output_joined.store(true, Ordering::SeqCst);
        state.controller_joined.store(true, Ordering::SeqCst);
        state.terminal_sent.store(true, Ordering::SeqCst);
        let proved = cleanup_leaves(&state, reclamation_proof(&state));
        assert_eq!(proved["jobEmptiness"], json!("empty"));
        assert_eq!(proved["pendingIo"], json!("none"));
        assert_eq!(proved["finalization"], json!("complete"));
        assert_eq!(proved["certainty"], json!("proved"));

        // The snapshot and every nested copy share one captured observation.
        let snapshot = state.snapshot();
        assert_eq!(snapshot["cleanup"], proved);
    }

    #[test]
    fn a_core_batch_acquisition_is_owned_before_the_take() {
        let state = causal_release_tests::fixture();
        // The release take finds an empty slot, but startup has not settled.
        assert!(!absent_slot_proof(&state, &state.input_started));
        startup_begin(&state);
        state.input_joining.store(true, Ordering::SeqCst);
        state.output_joining.store(true, Ordering::SeqCst);
        state.controller_joining.store(true, Ordering::SeqCst);
        assert!(!absent_slot_proof(&state, &state.input_started));
        // A startup that settles without claiming the slot proves absence.
        startup_settle(&state);
        assert!(absent_slot_proof(&state, &state.input_started));
        // A startup that claimed the slot is never absence.
        state.input_started.store(true, Ordering::SeqCst);
        assert!(!absent_slot_proof(&state, &state.input_started));
    }

    #[test]
    fn a_settled_startup_with_a_claimed_slot_never_reads_as_absence() {
        let state = causal_release_tests::fixture();
        startup_begin(&state);
        let writer = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                state.input_started.store(true, Ordering::SeqCst);
                startup_settle(&state);
            })
        };
        // The release caller re-evaluates its condition across the transition.
        loop {
            assert!(
                !absent_slot_proof(&state, &state.input_started),
                "a claimed slot was proved absent"
            );
            if *state.startup.lock().unwrap_or_else(|p| p.into_inner()) == StartupPhase::Settled {
                break;
            }
        }
        assert!(!absent_slot_proof(&state, &state.input_started));
        writer.join().expect("writer");
    }

    #[test]
    fn a_joined_end_waits_for_the_eof_enqueue_proof() {
        let state = causal_release_tests::fixture();
        let sink = Arc::new(RefusingSink {
            frames: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(true),
        });
        let link = super::super::pipeline_service::ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            sink.clone(),
        );
        adopt_joined_end(
            &state,
            ownership_core::OutputEnd::Eof {
                at_native_ms: 10,
                read_prefix: 5,
            },
        );
        assert!(state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
        flush_end(&link, 7, &state);
        assert!(state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
        sink.refuse.store(false, Ordering::SeqCst);
        flush_end(&link, 7, &state);
        assert!(state
            .end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some());
        assert!(state
            .pending_end
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none());
        assert_eq!(
            sink.frames.lock().unwrap_or_else(|p| p.into_inner()).len(),
            1
        );
    }

    #[test]
    fn a_drained_worker_batch_never_claims_a_host_ack() {
        let state = causal_release_tests::fixture();
        let (mut lane, mut writer) = output_lane();
        assert!(writer.write(b"hello").error.is_none());
        assert!(bounded(|| lane.settlement().read_prefix == 5));
        let batch = match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected a batch, got {other:?}"),
        };
        assert!(matches!(
            lane.request_close("drain", ownership_core::monotonic_millis()),
            ownership_core::OutputCloseIssue::Accepted { .. }
        ));
        assert!(bounded(|| lane.settlement().reader_closed));
        *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
        assert!(state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .offer(batch));
        *state.drain.lock().unwrap_or_else(|p| p.into_inner()) = Some(0);
        finish_drain(&state);
        assert_eq!(
            state.acknowledged.load(Ordering::SeqCst),
            0,
            "a drained batch must not claim host acceptance"
        );
        let page = state
            .output_discard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .expect("the retained range is published");
        assert_eq!(page["ranges"][0]["start"], json!(0));
        assert_eq!(page["ranges"][0]["end"], json!(5));
        let lane = state
            .output_lane
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("lane retained");
        let settlement = lane.settlement();
        assert_eq!(settlement.acknowledged_prefix, 0);
        assert_eq!(
            settlement.discarded,
            Some(LaneDiscardRange { from: 0, to: 5 })
        );
        drop(writer);
    }

    #[test]
    fn a_known_resize_replays_without_new_capacity() {
        let state = causal_release_tests::fixture();
        let geometry = Geometry {
            cols: 100,
            rows: 40,
        };
        state
            .resize_geometry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(("r1".to_string(), geometry));
        *state
            .control_active
            .lock()
            .unwrap_or_else(|p| p.into_inner()) =
            Some(("other".to_string(), "terminal-resize".to_string()));
        state
            .control_queued
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(("other-2".to_string(), "terminal-resize".to_string()));
        assert_eq!(
            resize_admission(&state, "r1", geometry),
            ResizeAdmission::Replay,
            "an exact known request must replay independently of new capacity"
        );
        assert_eq!(
            resize_admission(&state, "r2", geometry),
            ResizeAdmission::Full
        );
        assert_eq!(
            resize_admission(&state, "r1", Geometry { cols: 80, rows: 24 }),
            ResizeAdmission::Conflict
        );
    }

    #[test]
    fn the_resize_ack_carries_the_found_owner_shape() {
        let conflict = ResizeAck {
            epoch: 7,
            request: "r1",
            operation: "op",
            reservation_id: 1,
            current: Geometry { cols: 80, rows: 24 },
            error: Some(json!({ "code": "REQUEST_CONFLICT" })),
            terminal: json!({ "version": 1 }),
        }
        .payload(false, false);
        assert_eq!(conflict["accepted"], json!(false));
        assert_eq!(conflict["applied"], json!(false));
        assert_eq!(conflict["cols"], json!(80));
        assert_eq!(conflict["rows"], json!(24));
        assert_eq!(conflict["error"]["code"], json!("REQUEST_CONFLICT"));
        let replay = ResizeAck {
            epoch: 7,
            request: "r1",
            operation: "op",
            reservation_id: 1,
            current: Geometry {
                cols: 100,
                rows: 40,
            },
            error: None,
            terminal: json!({ "version": 1 }),
        }
        .payload(true, true);
        assert_eq!(replay["accepted"], json!(true));
        assert_eq!(replay["applied"], json!(true));
        assert_eq!(replay["cols"], json!(100));
        assert_eq!(replay["rows"], json!(40));
        assert_eq!(replay["error"], Value::Null);
    }

    #[test]
    fn the_snapshot_reads_closure_and_fence_application_from_one_observation() {
        let state = causal_release_tests::fixture();
        with_input(&state, |input| {
            input.accepted = 4;
            input.written = 4;
            input.fence = Some((4, "close-1".to_string()));
            input.fence_applied = true;
            input.closed = true;
        });
        let snapshot = state.snapshot();
        assert_eq!(snapshot["input"]["fence"]["fence"], json!("applied"));
        assert_eq!(snapshot["input"]["closed"], json!(true));
    }

    #[test]
    fn a_lane_observation_adopts_counters_ranges_and_closure_together() {
        let state = causal_release_tests::fixture();
        let settle = ownership_core::InputSettlement {
            generation: 1,
            accepted_offset: 8,
            written_prefix: 2,
            queued_bytes: 0,
            active_generation: None,
            fence: Some(8),
            fence_applied: true,
            discard_queued: Some(LaneDiscardRange { from: 4, to: 8 }),
            discard_active: Some(LaneDiscardRange { from: 2, to: 4 }),
            interrupt: None,
            last_write: None,
            writer_closed: true,
            aborted: false,
            error: None,
            joined: true,
        };
        with_input(&state, |input| {
            input.fence = Some((8, "close-1".to_string()));
        });
        let number = state.input_number;
        let _ = adopt_observation(
            &state,
            &settle,
            number,
            discard_ranges(&settle, number),
            None,
        );
        let snapshot = state.snapshot();
        let accepted = snapshot["input"]["counters"]["accepted"].as_u64().unwrap();
        let written = snapshot["input"]["counters"]["written"].as_u64().unwrap();
        let discarded = snapshot["input"]["counters"]["discarded"].as_u64().unwrap();
        assert_eq!((accepted, written, discarded), (8, 2, 6));
        assert!(
            written + discarded <= accepted,
            "written and discarded must be disjoint"
        );
        let ranges = snapshot["input"]["discarded"]["ranges"]
            .as_array()
            .expect("ranges");
        assert_eq!(ranges.len(), 2);
        assert_eq!(ranges[0]["start"], json!(2));
        assert_eq!(ranges[0]["end"], json!(4));
        assert_eq!(ranges[1]["start"], json!(4));
        assert_eq!(ranges[1]["end"], json!(8));
        assert_eq!(snapshot["input"]["closed"], json!(true));
        assert_eq!(snapshot["input"]["fence"]["fence"], json!("applied"));
    }

    #[test]
    fn the_discard_page_is_an_ascending_canonical_union() {
        let state = causal_release_tests::fixture();
        let number = state.input_number;
        let first = json!({
            "streamNumber": number, "direction": "in",
            "start": 4, "end": 8, "cause": "cancel-discard",
        });
        let second = json!({
            "streamNumber": number, "direction": "in",
            "start": 2, "end": 4, "cause": "cancel-discard",
        });
        let later = json!({
            "streamNumber": number, "direction": "in",
            "start": 10, "end": 12, "cause": "cancel-discard",
        });
        {
            let mut page = state.input_facts.lock().unwrap_or_else(|p| p.into_inner());
            merge_discard_page(&mut page.page, number, vec![later]);
            merge_discard_page(&mut page.page, number, vec![first]);
            merge_discard_page(&mut page.page, number, vec![second.clone()]);
            merge_discard_page(&mut page.page, number, vec![second]);
        }
        let snapshot = state.snapshot();
        let ranges = snapshot["input"]["discarded"]["ranges"]
            .as_array()
            .expect("ranges");
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0]["start"], json!(2));
        assert_eq!(ranges[0]["end"], json!(4));
        assert_eq!(ranges[1]["start"], json!(4));
        assert_eq!(ranges[1]["end"], json!(8));
        assert_eq!(ranges[2]["start"], json!(10));
        assert_eq!(ranges[2]["end"], json!(12));
        assert_eq!(snapshot["input"]["discarded"]["retainedRanges"], json!(3));
    }

    #[test]
    fn a_file_close_adopts_the_retained_discard_once() {
        let state = causal_release_tests::fixture();
        let settle = ownership_core::InputSettlement {
            generation: 1,
            accepted_offset: 8,
            written_prefix: 2,
            queued_bytes: 0,
            active_generation: None,
            fence: Some(8),
            fence_applied: true,
            discard_queued: Some(LaneDiscardRange { from: 2, to: 8 }),
            discard_active: None,
            interrupt: None,
            last_write: None,
            writer_closed: true,
            aborted: true,
            error: None,
            joined: true,
        };
        let number = state.input_number;
        // A file in-close and then a whole close both replay the retained abort.
        for _ in 0..2 {
            let ranges = discard_ranges(&settle, number);
            let _ = adopt_observation(
                &state,
                &settle,
                number,
                ranges,
                Some((8, "close-1".to_string())),
            );
        }
        let snapshot = state.snapshot();
        assert_eq!(snapshot["input"]["counters"]["discarded"], json!(6));
        assert_eq!(
            snapshot["input"]["discarded"]["ranges"]
                .as_array()
                .expect("ranges")
                .len(),
            1
        );
    }

    #[test]
    fn a_batch_acquisition_is_visible_before_the_core_take() {
        let state = causal_release_tests::fixture();
        {
            let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
            assert!(slot.claim_acquisition());
        }
        assert!(
            !state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .idle(),
            "an acquired batch must not read as idle"
        );
        assert!(!reclamation_proof(&state));
        {
            let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
            assert!(
                !slot.claim_acquisition(),
                "a second producer cannot own the acquisition"
            );
        }
        *state.drain.lock().unwrap_or_else(|p| p.into_inner()) = Some(0);
        finish_drain(&state);
        assert_eq!(state.acknowledged.load(Ordering::SeqCst), 0);
        state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .release_acquisition();
        assert!(state
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .idle());
    }

    #[test]
    fn the_close_ack_counters_match_its_embedded_snapshot() {
        let state = causal_release_tests::fixture();
        with_input(&state, |input| {
            input.accepted = 8;
            input.written = 2;
            input.discarded = 6;
            input.fence = Some((8, "close-1".to_string()));
            input.fence_applied = true;
            input.closed = true;
        });
        let snapshot = reply_snapshot(&state);
        let ack = close_ack_payload(7, "close-1", &state, 8, snapshot);
        assert_eq!(
            ack["acceptedBytes"],
            ack["terminal"]["input"]["counters"]["accepted"]
        );
        assert_eq!(
            ack["writtenBytes"],
            ack["terminal"]["input"]["counters"]["written"]
        );
        assert_eq!(
            ack["discardedBytes"],
            ack["terminal"]["input"]["counters"]["discarded"]
        );
        assert_eq!(ack["fence"], ack["terminal"]["input"]["fence"]["fence"]);
        assert_eq!(ack["finalOffset"], json!(8));
    }

    #[test]
    fn a_settled_batch_returns_the_borrowed_proof() {
        let state = causal_release_tests::fixture();
        let (mut lane, mut writer) = output_lane();
        assert!(writer.write(b"hello").error.is_none());
        assert!(bounded(|| lane.settlement().read_prefix == 5));
        let batch = match lane.take_batch(8) {
            ownership_core::OutputPoll::Batch(batch) => batch,
            other => panic!("expected a batch, got {other:?}"),
        };
        *state.output_lane.lock().unwrap_or_else(|p| p.into_inner()) = Some(lane);
        {
            let mut slot = state.delivery.lock().unwrap_or_else(|p| p.into_inner());
            assert!(slot.offer(batch));
            let handed = slot.take_unsent().expect("handoff");
            slot.mark_in_flight(1);
            slot.restore_sent(handed, 1);
        }
        *state.pending_ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(5);
        try_settle(&state);
        assert!(
            state
                .delivery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .idle(),
            "a successful settlement must release the borrowed proof"
        );
        assert_eq!(state.acknowledged.load(Ordering::SeqCst), 5);
        drop(writer);
    }
}
