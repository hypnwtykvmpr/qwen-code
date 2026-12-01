// SPDX-License-Identifier: Apache-2.0

//! Terminal v1 reservation on the Unix worker (UT1).
//!
//! This module owns the admission half of terminal v1: the request's `terminal`
//! branch, the two stream numbers a reservation allocates, the accepted and
//! refused `reserve-ack` payloads, and the reservation facts UT2 consumes when it
//! opens the PTY. Nothing here touches a descriptor, a child or a thread, so the
//! builders stay pure and unit-testable; the shell itself arrives with UT2.

use std::ffi::OsString;
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;

use ownership_core::frame::Direction;
use ownership_core::worker_transport::{
    launch_pty, monotonic_millis, open_pty, request_group_termination, signal_name, ChildHandle,
    ExitFact, Observed, PtyChildPlan, PtyMaster, PtyWindowSize, ReadOutcome, WriteOutcome,
};
use ownership_core::{Environment, JobEmptiness};
use serde_json::{json, Value};

pub use crate::unix_frames::*;

/// One bounded input round performs at most this many `write(2)` attempts, so no
/// terminal can hold the body's 20 ms loop.
const INPUT_WRITE_STEPS: usize = 16;

/// VINTR on the kernel-default line discipline of a freshly opened pty. Writing
/// it through the master is the whole interrupt: the line discipline signals the
/// foreground process group, so the worker never sends a signal itself.
const INTERRUPT_BYTE: [u8; 1] = [0x03];

/// The documented `limits.cancellation.gracefulMs` default (api.md, defaults
/// table): how long a cancelled terminal may take to die from VINTR before its
/// process group is terminated. The name tracks the documented limit so the two
/// cannot drift silently.
const CANCELLATION_GRACEFUL_MS: u64 = 2_000;

/// The documented `limits.drain.descendantWindowMs` default (lifecycle 6.3):
/// after the child exits, a descendant that still holds the terminal keeps it
/// for at most this long before the output is force-closed and reported.
const DRAIN_WINDOW_MS: u64 = 5_000;

#[derive(Default)]
pub struct TerminalReservations {
    entries: Vec<TerminalReservation>,
    terminals: Vec<TerminalChild>,
}

impl TerminalReservations {
    /// Admits or refuses one reservation against the pure table.
    pub fn reserve(
        &mut self,
        epoch: u64,
        worker_incarnation: &str,
        plan: ReservePlan,
        next_reservation: &mut u64,
        next_stream: &mut u64,
    ) -> Value {
        crate::unix_frames::reserve(
            &mut self.entries,
            epoch,
            worker_incarnation,
            plan,
            next_reservation,
            next_stream,
        )
    }
}

/// The terminal limits a spawn carries. The pump reads `chunk_bytes` and the
/// input lane the queued bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpawnLimits {
    pub data_frame_max: u64,
    pub chunk_bytes: u64,
    pub queued_per_stream: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnRequest {
    reservation_id: u64,
    session_id: String,
    generation: Option<u64>,
    program: PathBuf,
    argv: Vec<OsString>,
    cwd: Option<PathBuf>,
    environment: Environment,
    stdin: Option<StdinMode>,
    stdin_path: Option<PathBuf>,
    geometry: Geometry,
    deadline_ms: u64,
    limits: SpawnLimits,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnOutcome {
    Admit(SpawnRequest),
    Refuse {
        code: &'static str,
        message: &'static str,
    },
}

/// One parsed `spawn-terminal` record: the identity to echo and the outcome of
/// the shape checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnCommand {
    pub request: String,
    pub operation: String,
    pub outcome: SpawnOutcome,
}

/// The input lane of one terminal: the stdin mode it was launched with, the
/// three counters the snapshot publishes, the accepted-but-unwritten queue, the
/// single input fence and the credit the broker may still frame.
struct InputLane {
    source: StdinMode,
    accepted: u64,
    written: u64,
    discarded: u64,
    queued: Vec<u8>,
    file: Option<File>,
    source_done: bool,
    capacity: usize,
    sent_initial: bool,
    credited_written: u64,
    fence: Option<u64>,
    applied: bool,
    closed: bool,
}

impl InputLane {
    fn new(source: StdinMode, file: Option<File>, capacity: u64) -> Self {
        Self {
            source,
            accepted: 0,
            written: 0,
            discarded: 0,
            queued: Vec::new(),
            file,
            source_done: source == StdinMode::Closed,
            capacity: capacity.clamp(1, TERMINAL_INPUT_CREDIT) as usize,
            sent_initial: false,
            credited_written: 0,
            fence: None,
            applied: false,
            closed: source == StdinMode::Closed,
        }
    }

    /// The broker may frame exactly the empty queue once, then only the exact
    /// proved-write delta; file and closed input receive no credit at all.
    fn credit_due(&mut self) -> Option<u64> {
        if self.source != StdinMode::Pipe || self.closed {
            return None;
        }
        if !self.sent_initial {
            self.sent_initial = true;
            return Some(TERMINAL_INPUT_CREDIT.min(self.capacity as u64));
        }
        (self.written > self.credited_written).then(|| {
            let delta = self.written - self.credited_written;
            self.credited_written = self.written;
            delta
        })
    }

    /// One broker DATA frame on the input stream. A frame past the retained
    /// fence is a protocol violation: the fence is the last accepted offset, so
    /// nothing may follow it.
    fn accept(&mut self, offset: u64, payload: &[u8]) -> Result<(), &'static str> {
        if self.source != StdinMode::Pipe || self.closed {
            return Err("STREAM_CLOSED");
        }
        if offset != self.accepted {
            return Err("STREAM_OFFSET_MISMATCH");
        }
        if let Some(fence) = self.fence {
            if offset + payload.len() as u64 > fence {
                return Err("STREAM_OFFSET_MISMATCH");
            }
        }
        if self.queued.len() + payload.len() > self.capacity {
            return Err("STREAM_CREDIT_TIMEOUT");
        }
        self.queued.extend_from_slice(payload);
        self.accepted += payload.len() as u64;
        Ok(())
    }

    /// Queues the one input fence. A second, different fence is a conflict; a
    /// fence behind already accepted bytes can never settle, and only a pipe
    /// source has a broker-supplied fence at all.
    fn request_fence(&mut self, offset: u64) -> Result<(), &'static str> {
        if self.source != StdinMode::Pipe {
            return Err("STREAM_CLOSED");
        }
        match self.fence {
            Some(known) if known != offset => Err("STREAM_CLOSED"),
            Some(_) => Ok(()),
            None if offset < self.accepted => Err("STREAM_OFFSET_MISMATCH"),
            None => {
                self.fence = Some(offset);
                Ok(())
            }
        }
    }

    /// Stops a source the broker does not fence: a file keeps the bytes it has
    /// already given and its accepted frontier becomes the fence; closed input
    /// retains the zero fence a closed close fact names.
    fn close_source(&mut self, offset: u64) {
        if self.source == StdinMode::File {
            self.file = None;
            self.source_done = true;
        }
        if self.fence.is_none() {
            self.fence = Some(offset);
        }
        self.settle();
    }

    /// One bounded round: pull file bytes, then write the queue up to the fence.
    fn pump(&mut self, master: Option<&PtyMaster>) -> Result<(), String> {
        self.read_file()?;
        let Some(master) = master else {
            self.discard_queued();
            self.settle();
            return Ok(());
        };
        let mut steps = 0;
        while !self.queued.is_empty() && steps < INPUT_WRITE_STEPS {
            let start = self.written + self.discarded;
            let room = match self.fence {
                Some(fence) => fence.saturating_sub(start),
                None => u64::MAX,
            };
            if room == 0 {
                self.discard_queued();
                break;
            }
            let take = (self.queued.len() as u64).min(room) as usize;
            steps += 1;
            match master.write_once(&self.queued[..take]) {
                Ok(WriteOutcome::Written(n)) if n > 0 => {
                    self.queued.drain(..n);
                    self.written += n as u64;
                    if n < take {
                        break;
                    }
                }
                Ok(WriteOutcome::Written(_)) => break,
                Ok(WriteOutcome::WouldBlock) => break,
                Ok(WriteOutcome::Interrupted) => {}
                Ok(WriteOutcome::Closed) => {
                    self.discard_queued();
                    break;
                }
                Err(error) => return Err(error.to_string()),
            }
        }
        self.settle();
        Ok(())
    }

    /// Reads at most one bounded chunk of the stdin file into the queue. A file
    /// end closes the input once the queue has drained.
    fn read_file(&mut self) -> Result<(), String> {
        if self.source != StdinMode::File || self.source_done {
            return Ok(());
        }
        let room = self.capacity.saturating_sub(self.queued.len());
        let Some(file) = self.file.as_mut() else {
            self.source_done = true;
            self.settle();
            return Ok(());
        };
        if room == 0 {
            return Ok(());
        }
        let mut buffer = [0u8; 8_192];
        let take = room.min(buffer.len());
        match file.read(&mut buffer[..take]) {
            Ok(0) => {
                self.file = None;
                self.source_done = true;
            }
            Ok(n) => {
                self.queued.extend_from_slice(&buffer[..n]);
                self.accepted += n as u64;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.to_string()),
        }
        self.settle();
        Ok(())
    }

    /// Applies the fence only once every accepted byte is written or discarded.
    fn settle(&mut self) {
        if let Some(fence) = self.fence {
            if !self.applied && self.accepted == fence && self.queued.is_empty() {
                self.applied = true;
                self.closed = true;
            }
        }
        if self.source_done && self.queued.is_empty() {
            self.closed = true;
        }
    }

    /// Queued bytes the master can never take are discarded exactly once, as the
    /// suffix [written, accepted) the snapshot publishes.
    fn discard_queued(&mut self) {
        if self.queued.is_empty() {
            return;
        }
        self.discarded += self.queued.len() as u64;
        self.queued.clear();
        self.closed = true;
    }

    /// The terminal is gone (its child exited and no process holds the slave):
    /// nothing can ever read input again, so the unwritten suffix is the exact
    /// discard and the lane closes. No fence is invented for it.
    fn terminal_gone(&mut self) {
        self.file = None;
        self.source_done = true;
        self.discard_queued();
        self.closed = true;
    }

    /// Whether the lane still owes bytes or direction the worker must settle.
    fn owes(&self) -> bool {
        !self.queued.is_empty() || !self.closed
    }

    fn fence_label(&self) -> Option<&'static str> {
        self.fence
            .map(|_| if self.applied { "applied" } else { "queued" })
    }

    fn facts(&self) -> InputFacts {
        InputFacts {
            accepted: self.accepted,
            written: self.written,
            discarded: self.discarded,
            fence: self.fence.map(|offset| (offset, self.applied)),
            closed: self.closed,
        }
    }
}

pub struct TerminalChild {
    pub record: TerminalRecord,
    pub pid: u64,
    pub master: Option<PtyMaster>,
    pub handle: ChildHandle,
    scope: &'static str,
    revision: u64,
    signature: String,
    chunk_bytes: usize,
    outstanding: Vec<u8>,
    pending: Vec<u8>,
    acknowledged: u64,
    read_total: u64,
    hung_up: bool,
    end: Option<Value>,
    closed: bool,
    input: InputLane,
    exit: Option<Value>,
    failure: Option<Value>,
    decision: Option<Value>,
    resend: bool,
    closes: Vec<CloseRecord>,
    close_requested: bool,
    close_returned: bool,
    geometry: Geometry,
    geometry_request: String,
    interrupt: &'static str,
    /// The absolute spawn deadline on this worker's monotonic clock.
    deadline: u64,
    deadline_fact: Option<Value>,
    /// When the broker cancelled, so the grace can be measured from it.
    cancel_at: Option<u64>,
    /// A cancel closed an open input lane with its own fence: the interrupt
    /// still follows that close (lifecycle 5.4: close queued input, then the
    /// terminal interrupt), so the closed lane does not suppress it.
    interrupt_after_fence: bool,
    /// One group termination attempt at most, whichever cause asked first.
    terminated: bool,
    /// The answer a release already returned. A released terminal is no longer
    /// polled and replays this answer instead of re-deriving facts.
    released: Option<Value>,
    /// The one record this terminal publishes once its end is observed.
    record_sent: bool,
    /// When the 6.3 drain window after the child's exit ends.
    drain_at: Option<u64>,
    /// A broker release arrived; the answer is retained only once it is final.
    release_requested: bool,
    /// Cancellation escalation instants (lifecycle 5.4) on the native clock.
    input_closed_at: Option<u64>,
    forced_at: Option<u64>,
    cleanup_completed_at: Option<u64>,
}

/// One retained close fact. `direction` is None for the whole close; the scope is
/// the direction itself, so a second close of the same scope can only replay.
pub struct CloseRecord {
    pub request: String,
    pub direction: Option<&'static str>,
    pub requested_final: Option<u64>,
    pub final_offset: Option<u64>,
    pub deadline: u64,
}

/// What one pump round produced, for the body to put on the wire.
#[derive(Default)]
pub struct TerminalStep {
    pub data: Vec<(u64, u64, Vec<u8>)>,
    pub eof: Option<(u64, u64, Vec<u8>)>,
    pub states: Vec<Value>,
    pub credits: Vec<(u64, u64)>,
    pub record: Option<Value>,
}

pub enum SpawnReply {
    Launched { opens: Vec<Value>, ack: Value },
    Refused(Value),
}

fn refuse_spawn(code: &'static str, message: &'static str) -> SpawnOutcome {
    SpawnOutcome::Refuse { code, message }
}

fn text_of(value: Option<&Value>, max: usize) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && text.len() <= max && !text.contains('\0'))
        .map(str::to_string)
}

/// `env` is an object of strings, as the broker sends it, or the pair array the
/// Windows service accepts.
fn spawn_environment(value: Option<&Value>) -> Option<Environment> {
    match value {
        None => Some(Environment::Inherited),
        Some(Value::Object(entries)) => {
            let mut pairs = Vec::with_capacity(entries.len());
            for (key, entry) in entries {
                let text = entry.as_str()?;
                if key.is_empty()
                    || key.contains('\0')
                    || text.contains('\0')
                    || text.len() > 32_768
                {
                    return None;
                }
                pairs.push((OsString::from(key.as_str()), OsString::from(text)));
            }
            Some(Environment::Captured(pairs))
        }
        Some(Value::Array(items)) => {
            let mut pairs = Vec::with_capacity(items.len());
            for item in items {
                let key = item.get(0)?.as_str()?;
                let entry = item.get(1)?.as_str()?;
                if key.is_empty() || key.contains('\0') || entry.contains('\0') {
                    return None;
                }
                pairs.push((OsString::from(key), OsString::from(entry)));
            }
            Some(Environment::Captured(pairs))
        }
        Some(_) => None,
    }
}

/// A spawn names both dimensions; the reservation's default is never silently
/// reused for a different request.
fn spawn_geometry(value: Option<&Value>) -> Option<Geometry> {
    let value = value?;
    let cols = value.get("cols")?.as_u64()?;
    let rows = value.get("rows")?.as_u64()?;
    if !(1..=1000).contains(&cols) || !(1..=1000).contains(&rows) {
        return None;
    }
    Some(Geometry { cols, rows })
}

fn spawn_limits(value: Option<&Value>) -> Option<SpawnLimits> {
    let value = value?;
    let get = |key: &str| -> Option<u64> { value.get(key)?.as_u64().filter(|count| *count > 0) };
    let limits = SpawnLimits {
        data_frame_max: get("dataFrameMax")?,
        chunk_bytes: get("chunkBytes")?,
        queued_per_stream: get("queuedBytesPerStream")?,
    };
    if limits.data_frame_max > 16 * 1024 * 1024 || limits.chunk_bytes > 16 * 1024 * 1024 {
        return None;
    }
    Some(limits)
}

pub fn spawn_command(value: &Value) -> SpawnCommand {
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
    let outcome = plan_spawn(value, &operation);
    SpawnCommand {
        request,
        operation,
        outcome,
    }
}

fn plan_spawn(value: &Value, operation: &str) -> SpawnOutcome {
    if operation.is_empty() {
        return refuse_spawn("ARGUMENT_INVALID", "operationId is required");
    }
    let Some(reservation_id) = value
        .get("reservationId")
        .and_then(Value::as_u64)
        .filter(|id| *id > 0)
    else {
        return refuse_spawn("ARGUMENT_INVALID", "reservationId is required");
    };
    if value.get("terminalProtocol").and_then(Value::as_u64) != Some(TERMINAL_PROTOCOL) {
        return refuse_spawn("CAPABILITY_UNAVAILABLE", "terminalProtocol must be 1");
    }
    if value.get("commandLine").is_some() {
        return refuse_spawn(
            "CAPABILITY_UNAVAILABLE",
            "raw command lines are not supported on this worker",
        );
    }
    let Some(program) = text_of(value.get("executable"), 4096) else {
        return refuse_spawn("ARGUMENT_INVALID", "executable is required");
    };
    // `argv` is the argument list after the program, as the broker sends it and
    // the Windows terminal service reads it; argv[0] is the executable itself.
    let argv = match value.get("argv") {
        None | Some(Value::Null) => &Vec::new(),
        Some(Value::Array(items)) => items,
        Some(_) => return refuse_spawn("ARGUMENT_INVALID", "argv must hold bounded strings"),
    };
    let mut arguments = Vec::with_capacity(argv.len() + 1);
    arguments.push(OsString::from(&program));
    for item in argv {
        let Some(text) = item
            .as_str()
            .filter(|text| text.len() <= 32_768 && !text.contains('\0'))
        else {
            return refuse_spawn("ARGUMENT_INVALID", "argv must hold bounded strings");
        };
        arguments.push(OsString::from(text));
    }
    let cwd = match value.get("cwd").and_then(Value::as_str) {
        None => None,
        Some(text) => {
            let path = PathBuf::from(text);
            if text.is_empty() || text.len() > 4096 || text.contains('\0') || !path.is_absolute() {
                return refuse_spawn("ARGUMENT_INVALID", "cwd must be an absolute path");
            }
            Some(path)
        }
    };
    let Some(environment) = spawn_environment(value.get("env")) else {
        return refuse_spawn("ARGUMENT_INVALID", "env must hold bounded string entries");
    };
    let stdin_value = value.get("stdin");
    let stdin = stdin_value
        .and_then(|stdin| stdin.get("mode"))
        .and_then(StdinMode::parse);
    let stdin_path = stdin_value
        .and_then(|stdin| stdin.get("path"))
        .and_then(Value::as_str)
        .filter(|path| !path.is_empty() && path.len() <= 4096 && !path.contains('\0'))
        .map(PathBuf::from);
    if matches!(stdin, Some(StdinMode::File)) && stdin_path.is_none() {
        return refuse_spawn("ARGUMENT_INVALID", "file stdin requires a path");
    }
    let Some(geometry) = spawn_geometry(value.get("terminal")) else {
        return refuse_spawn(
            "ARGUMENT_INVALID",
            "terminal geometry must be two positive integers at most 1000",
        );
    };
    let Some(deadline_ms) = value
        .get("deadlineNativeMs")
        .and_then(Value::as_u64)
        .filter(|ms| *ms > 0 && *ms < MAX_STREAM_NUMBER)
    else {
        return refuse_spawn("ARGUMENT_INVALID", "deadlineNativeMs is required");
    };
    let Some(limits) = spawn_limits(value.get("limits")) else {
        return refuse_spawn(
            "ARGUMENT_INVALID",
            "terminal limits are incomplete or out of range",
        );
    };
    SpawnOutcome::Admit(SpawnRequest {
        reservation_id,
        session_id: value
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        generation: value.get("generation").and_then(Value::as_u64),
        program: PathBuf::from(program),
        argv: arguments,
        cwd,
        environment,
        stdin,
        stdin_path,
        geometry,
        deadline_ms,
        limits,
    })
}

impl TerminalReservations {
    /// Admits the spawn, launches the child on a fresh pty and answers with the
    /// ack and the two OPEN frames, or with one refusal ack.
    pub fn spawn(
        &mut self,
        epoch: u64,
        scope: &'static str,
        owner: Owner<'_>,
        worker_incarnation: &str,
        command: SpawnCommand,
    ) -> SpawnReply {
        let SpawnCommand {
            request,
            operation,
            outcome,
        } = command;
        let spec = match outcome {
            SpawnOutcome::Admit(spec) => spec,
            SpawnOutcome::Refuse { code, message } => {
                return SpawnReply::Refused(spawn_refusal_ack(
                    epoch, &request, &operation, None, None, scope, code, message,
                ));
            }
        };
        if spec.session_id != owner.session {
            return SpawnReply::Refused(spawn_refusal_ack(
                epoch,
                &request,
                &operation,
                None,
                None,
                scope,
                "ARGUMENT_INVALID",
                "sessionId does not match this worker session",
            ));
        }
        if spec.generation != Some(owner.generation) {
            return SpawnReply::Refused(spawn_refusal_ack(
                epoch,
                &request,
                &operation,
                None,
                None,
                scope,
                "STREAM_STALE_INCARNATION",
                "the session generation is stale",
            ));
        }
        let Some(index) = self
            .entries
            .iter()
            .position(|entry| entry.id == spec.reservation_id)
        else {
            return SpawnReply::Refused(spawn_refusal_ack(
                epoch,
                &request,
                &operation,
                None,
                None,
                scope,
                "STREAM_UNBOUND",
                "unknown terminal reservation",
            ));
        };
        let reservation = self.entries.remove(index);
        let record = TerminalRecord {
            operation: operation.clone(),
            request_id: request.clone(),
            reservation_id: reservation.id,
            input: reservation.input,
            output: reservation.output,
            geometry: reservation.geometry,
            stdin: reservation.stdin,
        };
        for (matches, code, message) in [
            (
                reservation.operation == operation,
                "STREAM_UNBOUND",
                "reservation belongs to another operation",
            ),
            (
                spec.geometry == reservation.geometry,
                "REQUEST_CONFLICT",
                "spawn geometry differs from the reservation",
            ),
            (
                spec.stdin == Some(reservation.stdin),
                "REQUEST_CONFLICT",
                "spawn stdin differs from the reservation",
            ),
        ] {
            if matches {
                continue;
            }
            self.entries.insert(index, reservation);
            return SpawnReply::Refused(spawn_refusal_ack(
                epoch,
                &request,
                &operation,
                Some(record.reservation_id),
                Some(&record),
                scope,
                code,
                message,
            ));
        }
        // A file stdin is opened before the console exists, so a missing or
        // unreadable path is an admission refusal rather than a launched
        // terminal with no input source. Only a regular file is served: opening
        // a FIFO here would block the body that multiplexes every operation.
        let file = match record.stdin {
            StdinMode::File => {
                let path = spec.stdin_path.clone().unwrap_or_default();
                let regular = std::fs::metadata(&path)
                    .map(|metadata| metadata.is_file())
                    .unwrap_or(false);
                if !regular {
                    return SpawnReply::Refused(spawn_refusal_ack(
                        epoch,
                        &request,
                        &operation,
                        Some(record.reservation_id),
                        Some(&record),
                        scope,
                        "ARGUMENT_INVALID",
                        "file stdin must name a readable regular file",
                    ));
                }
                match File::open(&path) {
                    Ok(file) => Some(file),
                    Err(error) => {
                        return SpawnReply::Refused(spawn_refusal_ack(
                            epoch,
                            &request,
                            &operation,
                            Some(record.reservation_id),
                            Some(&record),
                            scope,
                            "NATIVE_ERROR",
                            &format!("opening the stdin file failed: {error}"),
                        ));
                    }
                }
            }
            StdinMode::Closed | StdinMode::Pipe => None,
        };
        // The reservation already enforced 1..=1000, so both casts are exact.
        let size =
            match PtyWindowSize::new(record.geometry.cols as u16, record.geometry.rows as u16) {
                Ok(size) => size,
                Err(error) => {
                    return SpawnReply::Refused(spawn_failure_ack(
                        epoch,
                        &record,
                        "failed",
                        None,
                        "NATIVE_ERROR",
                        &error.to_string(),
                        scope,
                    ));
                }
            };
        let pair = match open_pty(size) {
            Ok(pair) => pair,
            Err(error) => {
                return SpawnReply::Refused(spawn_failure_ack(
                    epoch,
                    &record,
                    "failed",
                    None,
                    "NATIVE_ERROR",
                    &error.to_string(),
                    scope,
                ));
            }
        };
        let plan = PtyChildPlan {
            program: spec.program,
            argv: spec.argv,
            environment: spec.environment,
            cwd: spec.cwd,
            size,
            slave: pair.slave,
        };
        match launch_pty(plan) {
            Ok(launched) => {
                let pid = launched.pid as u64;
                let handle = ChildHandle::from_launched(launched);
                super::record_group(handle.group_identity());
                let limits = spec.limits;
                self.terminals.push(TerminalChild::new(
                    record.clone(),
                    pid,
                    pair.master,
                    handle,
                    scope,
                    limits,
                    file,
                    spec.deadline_ms,
                ));
                let ack = spawn_ack(epoch, &record, pid, scope);
                let mut opens = vec![
                    terminal_open(
                        epoch,
                        record.input,
                        &record.operation,
                        "terminal-input",
                        Direction::In,
                        &owner,
                        worker_incarnation,
                    ),
                    terminal_open(
                        epoch,
                        record.output,
                        &record.operation,
                        "terminal-output",
                        Direction::Out,
                        &owner,
                        worker_incarnation,
                    ),
                ];
                if let Some(bytes) = self
                    .terminals
                    .last_mut()
                    .and_then(|child| child.input.credit_due())
                {
                    opens.push(input_credit(epoch, record.input, bytes));
                }
                SpawnReply::Launched { opens, ack }
            }
            Err(error) => SpawnReply::Refused(spawn_failure_ack(
                epoch,
                &record,
                "created",
                Some(record.geometry),
                "NATIVE_ERROR",
                &format!("{error:?}"),
                scope,
            )),
        }
    }
}
fn running_failure(message: &str) -> Value {
    json!({
        "code": "NATIVE_ERROR",
        "phase": "running",
        "message": message,
        "retryable": false,
        "certainty": "proved",
    })
}

/// One exact exit fact: the POSIX signal name when the child was killed, and the
/// kernel's core-dump bit as its own field.
fn exit_facts(fact: ExitFact, at_native_ms: u64) -> Value {
    match fact {
        ExitFact::Exited { code } => json!({
            "exitCode": code,
            "signal": null,
            "coreDump": false,
            "atNativeMs": at_native_ms,
            "certainty": "proved",
        }),
        ExitFact::Signaled {
            signal,
            core_dumped,
        } => json!({
            "exitCode": null,
            "signal": signal_name(signal),
            "coreDump": core_dumped,
            "atNativeMs": at_native_ms,
            "certainty": "proved",
        }),
    }
}

impl TerminalChild {
    #[allow(clippy::too_many_arguments)]
    fn new(
        record: TerminalRecord,
        pid: u64,
        master: PtyMaster,
        handle: ChildHandle,
        scope: &'static str,
        limits: SpawnLimits,
        file: Option<File>,
        deadline: u64,
    ) -> Self {
        let mut child = Self {
            input: InputLane::new(record.stdin, file, limits.queued_per_stream),
            geometry: record.geometry,
            geometry_request: record.request_id.clone(),
            interrupt: "not-requested",
            deadline,
            deadline_fact: None,
            cancel_at: None,
            interrupt_after_fence: false,
            terminated: false,
            released: None,
            record_sent: false,
            record,
            pid,
            master: Some(master),
            handle,
            scope,
            revision: 1,
            signature: String::new(),
            chunk_bytes: limits.chunk_bytes.clamp(1, TERMINAL_CREDIT) as usize,
            outstanding: Vec::new(),
            pending: Vec::new(),
            acknowledged: 0,
            read_total: 0,
            hung_up: false,
            end: None,
            closed: false,
            exit: None,
            failure: None,
            decision: None,
            resend: false,
            closes: Vec::new(),
            close_requested: false,
            close_returned: false,
            drain_at: None,
            release_requested: false,
            input_closed_at: None,
            forced_at: None,
            cleanup_completed_at: None,
        };
        child.signature = child.content_key();
        child
    }

    fn snapshot(&self) -> Value {
        let mut facts = fresh_facts(
            &self.record,
            self.scope,
            self.revision,
            "launched",
            Some(self.pid),
            Value::Null,
            Some(self.geometry),
            "created",
            self.failure.clone().unwrap_or(Value::Null),
        );
        facts.geometry_request = &self.geometry_request;
        facts.interrupt = self.interrupt;
        facts.read_offset = self.read_total;
        facts.acknowledged = self.acknowledged;
        facts.end = self.end.clone().unwrap_or(Value::Null);
        facts.output_closed = self.closed;
        facts.output_discarded = self.output_discard_page();
        facts.input = self.input.facts();
        facts.close_requested = self.close_requested;
        facts.close_returned = self.close_returned;
        facts.closes = self
            .closes
            .iter()
            .map(|close| self.close_fact(close))
            .collect();
        facts.exit = self.exit.clone().unwrap_or(Value::Null);
        facts.decision = self.decision.clone().unwrap_or(Value::Null);
        facts.deadline = self.deadline_fact.clone().unwrap_or(Value::Null);
        facts.cleanup = self.cleanup_facts();
        snapshot(&facts)
    }

    /// The cleanup leaves this terminal can honestly publish. Emptiness is the
    /// session leader's own process group, observed only after its exit was
    /// reaped here: that is the `process-group` scope and nothing wider, since
    /// original-group emptiness does not prove terminal-session emptiness
    /// (lifecycle 6.4). Only an observed empty group with no pending I/O is
    /// complete and proved.
    fn cleanup_facts(&self) -> TerminalCleanup {
        let emptiness = if self.exit.is_some() {
            self.handle.process_group_emptiness()
        } else {
            JobEmptiness::Unknown
        };
        let pending = self.input.owes() || !self.closed;
        let complete = emptiness == JobEmptiness::Empty && !pending;
        TerminalCleanup {
            termination: if self.cancel_at.is_some() || self.terminated {
                "requested"
            } else {
                "not-requested"
            },
            job_emptiness: match emptiness {
                JobEmptiness::Empty => "empty",
                JobEmptiness::Active => "active",
                JobEmptiness::Unknown => "unknown",
            },
            pending_io: if pending { "pending" } else { "none" },
            finalization: if complete { "complete" } else { "pending" },
            certainty: if complete { "proved" } else { "uncertain" },
        }
    }

    /// Worker shutdown: the master is closed (a session leader cannot finish
    /// exiting on macOS while its terminal holds unread output), a live group is
    /// terminated and its exit awaited up to `deadline`. True only when the
    /// session leader was reaped and its group is then observed empty.
    fn shutdown(&mut self, deadline: u64) -> bool {
        self.master = None;
        if self.exit.is_none() {
            self.terminate_group();
            match self.handle.observe(deadline) {
                Ok(Observed::Exited(_)) => {}
                Ok(Observed::Pending) | Ok(Observed::ReapedElsewhere) | Err(_) => return false,
            }
        }
        self.handle.process_group_emptiness() == JobEmptiness::Empty
    }

    /// The one terminal record this terminal publishes, once the end its decision
    /// names is actually observed: an exit, or a lost child that can never exit.
    fn finished_record(&self, epoch: u64) -> Option<Value> {
        let cause = self
            .decision
            .as_ref()
            .and_then(|decision| decision.get("cause"))
            .and_then(Value::as_str);
        if self.exit.is_none() && cause != Some("lost") {
            return None;
        }
        terminal_record(epoch, &self.record, &self.snapshot(), &self.escalation())
    }

    /// The snapshot without its revision, so identical facts publish nothing.
    fn content_key(&self) -> String {
        let mut value = self.snapshot();
        if let Some(object) = value.as_object_mut() {
            object.remove("revision");
        }
        serde_json::to_string(&value).unwrap_or_default()
    }

    /// Advances the revision when the content changed, so an identical fact set
    /// never publishes twice and a reply that carries new facts owns its
    /// revision.
    fn advance(&mut self) -> bool {
        let key = self.content_key();
        if key == self.signature {
            return false;
        }
        self.signature = key;
        self.revision += 1;
        true
    }

    fn publish(&mut self, epoch: u64, step: &mut TerminalStep) {
        if !self.advance() {
            return;
        }
        step.states.push(terminal_state(
            epoch,
            &self.record,
            self.snapshot(),
            &self.escalation(),
        ));
    }

    fn note_failure(&mut self, message: &str) {
        if self.failure.is_none() {
            self.failure = Some(running_failure(message));
        }
    }

    /// One bounded pump round on the body's poll loop: read the master, spend
    /// the reserved output window, write the input queue, publish the EOF and
    /// the child's end.
    fn step(&mut self, epoch: u64, step: &mut TerminalStep) -> Result<(), String> {
        if !self.hung_up && !self.closed {
            if let Some(master) = self.master.as_ref() {
                let mut buffer = [0u8; 8_192];
                match master.read_once(&mut buffer) {
                    Ok(ReadOutcome::Data(0)) => {}
                    Ok(ReadOutcome::Data(n)) => {
                        self.read_total += n as u64;
                        self.pending.extend_from_slice(&buffer[..n]);
                    }
                    Ok(ReadOutcome::Closed) => self.hung_up = true,
                    Ok(ReadOutcome::WouldBlock) | Ok(ReadOutcome::Interrupted) => {}
                    Err(error) => self.note_failure(&error.to_string()),
                }
            } else {
                self.hung_up = true;
            }
        }
        let master = self.master.as_ref();
        if let Err(message) = self.input.pump(master) {
            self.note_failure(&message);
        }
        if let Some(bytes) = self.input.credit_due() {
            step.credits.push((self.record.input, bytes));
        }
        self.write_interrupt();
        if self.resend {
            if !self.outstanding.is_empty() {
                step.data.push((
                    self.record.output,
                    self.acknowledged,
                    self.outstanding.clone(),
                ));
            }
            self.resend = false;
        } else if self.outstanding.is_empty() && !self.pending.is_empty() {
            let take = self.chunk_bytes.min(self.pending.len());
            let bytes: Vec<u8> = self.pending.drain(..take).collect();
            step.data
                .push((self.record.output, self.acknowledged, bytes.clone()));
            self.outstanding = bytes;
        }
        if self.hung_up && !self.closed && self.outstanding.is_empty() && self.pending.is_empty() {
            let at = monotonic_millis().map_err(|error| error.to_string())?;
            self.end = Some(json!({
                "kind": "eof",
                "finalOffset": self.read_total,
                "atNativeMs": at,
            }));
            let payload = serde_json::to_vec(&end_frame(epoch, &self.record, self.read_total, at))
                .map_err(|error| error.to_string())?;
            step.eof = Some((self.record.output, self.read_total, payload));
            self.closed = true;
        }
        if self.exit.is_none() && self.failure.is_none() {
            let now = monotonic_millis().map_err(|error| error.to_string())?;
            match self.handle.observe(now) {
                Ok(Observed::Exited(fact)) => {
                    let at = monotonic_millis().map_err(|error| error.to_string())?;
                    self.exit = Some(exit_facts(fact, at));
                    self.drain_at = Some(at.saturating_add(DRAIN_WINDOW_MS));
                }
                Ok(Observed::ReapedElsewhere) => {
                    let message = "the child was reaped elsewhere";
                    self.note_failure(message);
                }
                Ok(Observed::Pending) => {}
                Err(error) => self.note_failure(&error.to_string()),
            }
        }
        if self.decision.is_none() && self.deadline > 0 {
            let now = monotonic_millis().map_err(|error| error.to_string())?;
            if now >= self.deadline {
                self.deadline_fact = Some(json!({
                    "deadlineNativeMs": self.deadline,
                    "atNativeMs": now,
                }));
                self.decision = Some(json!({
                    "cause": "deadline",
                    "atNativeMs": now,
                    "error": null,
                }));
                self.terminate_group();
            }
        }
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        if self.cancel_at.is_some()
            && !self.terminated
            && self.exit.is_none()
            && !self.grace_pending(now)
        {
            self.force_group(now);
        }
        // A release inside a cancellation's graceful window forces only once
        // the window ended (lifecycle 5.4).
        if self.release_requested && !self.grace_pending(now) {
            self.release_now(now);
        }
        // lifecycle 6.3: a descendant still holding the slave after the exit
        // keeps the output open for at most the drain window; then the output is
        // force-closed at its observed frontier and reported, never left open.
        if self.exit.is_some() && !self.closed && self.drain_at.is_some_and(|at| now >= at) {
            self.close_output();
        }
        // Once the child exited and its output ended, the terminal itself is
        // gone: the input can never be read again and the master is closed, so
        // a finished terminal proves its own cleanup without waiting for a
        // release the broker only sends after that proof.
        if self.exit.is_some() && self.closed && self.master.is_some() {
            self.input.terminal_gone();
            self.drop_master();
        }
        // lifecycle 5.1: a nonzero exit or a signal decides at once; a zero
        // exit is a fact that decides only once the output reached its end
        // (EOF, or the drain window's forced close above), so a deadline or a
        // cancel can still commit first (5.3). The drain window bounds the wait,
        // so a slave held open can no longer strand the operation (D50-H-9).
        if self.decision.is_none() {
            let at = now;
            let clean = self
                .exit
                .as_ref()
                .is_some_and(|exit| exit.get("exitCode") == Some(&json!(0)));
            if let Some(exit) = self.exit.as_ref().filter(|_| !clean || self.closed) {
                let exit_at = exit
                    .get("atNativeMs")
                    .and_then(Value::as_u64)
                    .unwrap_or_default();
                self.decision = Some(json!({
                    "cause": "exited",
                    "atNativeMs": at.max(exit_at),
                    "error": null,
                }));
            } else if self.exit.is_none() && self.closed {
                if let Some(failure) = &self.failure {
                    self.decision = Some(json!({
                        "cause": "lost",
                        "atNativeMs": at,
                        "error": failure,
                    }));
                }
            }
        }
        if self.cleanup_completed_at.is_none() && self.cleanup_facts().finalization == "complete" {
            self.cleanup_completed_at = Some(now);
        }
        self.publish(epoch, step);
        if !self.record_sent {
            if let Some(record) = self.finished_record(epoch) {
                step.record = Some(record);
                self.record_sent = true;
            }
        }
        Ok(())
    }

    /// One broker `output-ack`: the accepted prefix leaves the outstanding
    /// buffer; a partial acceptance resends exactly the unacknowledged suffix.
    /// A closed output accepts nothing: the forced-close discard page starts at
    /// this frontier and must never be crossed.
    fn acknowledge(&mut self, accepted: u64) {
        if self.closed {
            return;
        }
        let take = accepted.min(self.outstanding.len() as u64) as usize;
        self.outstanding.drain(..take);
        self.acknowledged += take as u64;
        self.resend = !self.outstanding.is_empty();
    }

    fn accept_input(&mut self, offset: u64, payload: &[u8]) -> Result<(), &'static str> {
        self.input.accept(offset, payload)
    }

    /// Applies one resize and answers with the geometry the kernel reports back.
    /// The published geometry is always that read-back, labelled with the request
    /// that produced it; `applied` is true only when the read-back is the request.
    fn resize(&mut self, request: &str, geometry: Geometry) -> Result<bool, &'static str> {
        if self.close_requested {
            return Err("STREAM_CLOSED");
        }
        let Some(master) = self.master.as_ref() else {
            return Err("STREAM_CLOSED");
        };
        let size = PtyWindowSize::new(geometry.cols as u16, geometry.rows as u16)
            .map_err(|_| "ARGUMENT_INVALID")?;
        master.resize(size).map_err(|_| "NATIVE_ERROR")?;
        let read = master.window_size().map_err(|_| "NATIVE_ERROR")?;
        self.geometry = Geometry {
            cols: read.cols() as u64,
            rows: read.rows() as u64,
        };
        self.geometry_request = request.to_string();
        self.advance();
        Ok(self.geometry == geometry)
    }

    /// Requests the interrupt. The byte leaves through the master and is never
    /// part of the input lane's accepted or written prefix.
    fn request_interrupt(&mut self) {
        if self.interrupt != "not-requested" {
            return;
        }
        self.interrupt = "pending";
        self.write_interrupt();
        self.advance();
    }

    /// One bounded attempt at the interrupt byte, retried by the loop while it is
    /// still pending. A gone master, or a closed input lane that a cancel's own
    /// fence did not close, makes it not-issued. Accepted input still queued is
    /// written first, so the byte follows ordinary input as on Windows.
    fn write_interrupt(&mut self) {
        if self.interrupt != "pending" {
            return;
        }
        if self.input.closed && !self.interrupt_after_fence {
            self.interrupt = "not-issued";
            return;
        }
        if !self.input.queued.is_empty() && self.master.is_some() {
            return;
        }
        let Some(master) = self.master.as_ref() else {
            self.interrupt = "not-issued";
            return;
        };
        match master.write_once(&INTERRUPT_BYTE) {
            Ok(WriteOutcome::Written(1)) => self.interrupt = "written",
            Ok(WriteOutcome::Written(_)) => {}
            Ok(WriteOutcome::WouldBlock) | Ok(WriteOutcome::Interrupted) => {}
            Ok(WriteOutcome::Closed) => self.interrupt = "not-issued",
            Err(_) => self.interrupt = "not-issued",
        }
    }

    /// One broker cancel: the input is fenced at the accepted offset, the
    /// interrupt is requested first, and the first cause wins. The group is only
    /// terminated later, after the documented grace, if the child is still alive.
    fn cancel(&mut self) -> Result<(), String> {
        if self.decision.is_some() {
            return Ok(());
        }
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let accepted = self.input.accepted;
        self.interrupt_after_fence = !self.input.closed;
        match self.record.stdin {
            StdinMode::Pipe => {
                let _ = self.input.request_fence(accepted);
            }
            StdinMode::File => self.input.close_source(accepted),
            StdinMode::Closed => {}
        }
        self.input.settle();
        if self.record.stdin != StdinMode::Closed {
            self.input_closed_at = Some(now);
        }
        self.request_interrupt();
        self.cancel_at = Some(now);
        self.decision = Some(json!({
            "cause": "cancelled",
            "atNativeMs": now,
            "error": null,
        }));
        self.advance();
        Ok(())
    }

    /// Whether a cancellation's graceful window is still open for a live
    /// session leader, so forcing must wait (lifecycle 5.4).
    fn grace_pending(&self, now: u64) -> bool {
        self.exit.is_none()
            && self
                .cancel_at
                .is_some_and(|at| now < at.saturating_add(CANCELLATION_GRACEFUL_MS))
    }

    /// Forced cleanup of the process group. Its instant is an escalation fact
    /// only for a cancelled terminal whose leader was still live.
    fn force_group(&mut self, now: u64) {
        if self.terminated {
            return;
        }
        if self.cancel_at.is_some() && self.exit.is_none() {
            self.forced_at.get_or_insert(now);
        }
        self.terminate_group();
    }

    /// Closes the master: the console close of a Unix terminal. A whole close
    /// always records its intent first, so the published console fact stays a
    /// requested-then-returned pair.
    fn drop_master(&mut self) {
        if self.master.is_none() && self.close_returned {
            return;
        }
        self.master = None;
        self.close_requested = true;
        self.close_returned = true;
    }

    /// What a release does once no graceful window holds it: intake stops, the
    /// group is forced, the master closes and the unacknowledged output suffix
    /// becomes the published discard, since the broker reads no more.
    fn release_now(&mut self, now: u64) {
        let accepted = self.input.accepted;
        self.input.close_source(accepted);
        self.force_group(now);
        self.close_output();
        self.input.terminal_gone();
        self.drop_master();
    }

    /// The cancellation escalation member of a cleanup answer, or null when no
    /// cancellation was requested. No instant runs before the request.
    fn escalation(&self) -> Value {
        let Some(requested) = self.cancel_at else {
            return Value::Null;
        };
        let forced = self.forced_at.map(|at| at.max(requested));
        json!({
            "gracefulAction": "interrupt",
            "gracefulDetail": null,
            "requestedAtNativeMs": requested,
            "inputClosedAtNativeMs": self.input_closed_at.map_or(0, |at| at.max(requested)),
            "discardedBytes": self.input.accepted.saturating_sub(self.input.written),
            "forcedAtNativeMs": forced.unwrap_or(0),
            "forcedScope": if forced.is_some() { json!(self.scope) } else { Value::Null },
            "cleanupCompletedAtNativeMs": self
                .cleanup_completed_at
                .map_or(0, |at| at.max(forced.unwrap_or(requested))),
        })
    }

    /// A cleanup answer with this terminal's escalation member when it has one.
    fn answer(&self, epoch: u64, request: Option<&str>) -> Value {
        let mut answer = cleanup_answer(epoch, &self.record, &self.snapshot(), request);
        let escalation = self.escalation();
        if !escalation.is_null() {
            answer["escalation"] = escalation;
        }
        answer
    }

    /// One group termination attempt, recorded so the cleanup answer can say the
    /// termination was requested and so it is never repeated.
    fn terminate_group(&mut self) {
        if self.terminated {
            return;
        }
        self.terminated = true;
        let _ = request_group_termination(&self.handle);
    }

    /// Applies a pipe-input close to this terminal: one fence, then the exact
    /// counters the answer and the snapshot both carry. The answer's snapshot
    /// owns the revision the fence introduced, so no duplicate publication
    /// follows it.
    fn close_stdin(&mut self, final_offset: u64) -> Result<(), &'static str> {
        self.input.request_fence(final_offset)?;
        self.input.settle();
        self.advance();
        Ok(())
    }

    fn stdin_close(&self, request: &str) -> StdinClose {
        let accepted = self.input.fence_label();
        StdinClose {
            request: request.to_string(),
            final_offset: self.input.fence.unwrap_or(0),
            accepted: accepted.is_some(),
            error: match accepted {
                Some(_) => Value::Null,
                None => close_refusal("STREAM_CLOSED"),
            },
            fence: accepted.map_or(Value::Null, |label| json!(label)),
            snapshot: self.snapshot(),
        }
    }

    /// The retained fact for one close, with the closed directions read from the
    /// live lanes so a queued fence never reports its direction as closed.
    fn close_fact(&self, close: &CloseRecord) -> Value {
        let mut closed: Vec<&'static str> = Vec::new();
        if close.direction != Some("out") && self.input.facts().closed {
            closed.push("in");
        }
        if close.direction != Some("in") && self.closed {
            closed.push("out");
        }
        close_fact_value(
            &close.request,
            close.direction,
            close.requested_final,
            close.final_offset,
            close.deadline,
            closed,
        )
    }

    fn close_scope(&self, direction: Option<&str>) -> Option<&CloseRecord> {
        self.closes
            .iter()
            .find(|close| close.direction == direction)
    }

    /// One directional or whole close. Output stops at the observed frontier and
    /// keeps its unacknowledged suffix as the forced-close discard page; a whole
    /// close additionally drops the master, so closeReturned is true only after
    /// that close returned. A close never implies an exit.
    fn apply_close(&mut self, close: CloseRecord) -> Result<(), &'static str> {
        let direction = close.direction;
        if direction != Some("out") {
            match self.record.stdin {
                StdinMode::Pipe => {
                    let offset = close.final_offset.ok_or("STREAM_CLOSED")?;
                    self.input.request_fence(offset)?;
                }
                StdinMode::File => {
                    let accepted = self.input.accepted;
                    self.input.close_source(accepted);
                }
                StdinMode::Closed => self.input.close_source(0),
            }
            self.input.settle();
        }
        if direction != Some("in") {
            self.close_output();
        }
        if direction.is_none() {
            // One bounded chance to write what the fence accepted before the
            // master goes away; whatever is left is the published discard.
            if let Some(master) = self.master.as_ref() {
                let input = &mut self.input;
                let _ = input.pump(Some(master));
            }
            self.close_requested = true;
            self.master = None;
            self.close_returned = true;
        }
        self.closes.push(close);
        self.advance();
        Ok(())
    }

    /// The output end a close forces: the observed frontier with its
    /// unacknowledged suffix given up, never a natural EOF.
    fn close_output(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.pending.clear();
        self.outstanding.clear();
        self.end = Some(json!({
            "kind": "forced-close",
            "observedOffset": self.read_total,
            "cause": "cancel-discard",
        }));
    }

    /// The one discard page a forced output close justifies: the observed bytes
    /// the broker never acknowledged, as the final suffix.
    fn output_discard_page(&self) -> Value {
        let forced = self
            .end
            .as_ref()
            .and_then(|end| end.get("kind"))
            .and_then(Value::as_str)
            == Some("forced-close");
        if !forced || self.acknowledged >= self.read_total {
            return Value::Null;
        }
        json!({
            "streamNumber": self.record.output,
            "direction": "out",
            "ranges": [{
                "streamNumber": self.record.output,
                "direction": "out",
                "start": self.acknowledged,
                "end": self.read_total,
                "cause": "cancel-discard",
            }],
            "nextCursor": null,
            "truncated": false,
            "retainedRanges": 1,
        })
    }
}

impl TerminalReservations {
    /// One bounded round for every live terminal on the body's poll loop.
    pub fn step(&mut self, epoch: u64) -> Result<TerminalStep, String> {
        let mut step = TerminalStep::default();
        for child in self.terminals.iter_mut() {
            if child.released.is_none() {
                child.step(epoch, &mut step)?;
            }
        }
        Ok(step)
    }

    /// Moves a live terminal's spawn deadline later, by the Windows rule; a
    /// terminal whose end was decided or recorded refuses. `None` when no
    /// terminal has that operation.
    pub fn extend_deadline(
        &mut self,
        operation: &str,
        requested: u64,
        now: u64,
    ) -> Option<(bool, u64)> {
        let child = self
            .terminals
            .iter_mut()
            .find(|child| child.record.operation == operation)?;
        let settled = child.decision.is_some() || child.record_sent || child.released.is_some();
        let accepted = extension_accepted(child.deadline, now, requested, settled);
        if accepted {
            child.deadline = requested;
        }
        Some((accepted, child.deadline))
    }

    /// Applies one `output-ack` to the terminal that owns the output stream.
    pub fn acknowledge(&mut self, stream: u64, accepted: u64) {
        for child in self.terminals.iter_mut() {
            if child.record.output == stream {
                child.acknowledge(accepted);
            }
        }
    }

    /// One inbound DATA frame. `None` means the stream is not a terminal input,
    /// so the body's endpoint routing keeps it; `Some(Err(code))` is the exact
    /// refusal for a frame this lane cannot take.
    pub fn accept_data(
        &mut self,
        stream: u64,
        offset: u64,
        payload: &[u8],
    ) -> Option<Result<(), &'static str>> {
        let child = self
            .terminals
            .iter_mut()
            .find(|child| child.record.input == stream)?;
        Some(child.accept_input(offset, payload))
    }

    /// One broker `close` on the terminal input stream: the retained fence, the
    /// exact counters and the snapshot, or the refusal for this request only.
    pub fn close_stdin(&mut self, epoch: u64, value: &Value) -> Option<Value> {
        let stream = value.get("streamNumber").and_then(Value::as_u64)?;
        let child = self
            .terminals
            .iter_mut()
            .find(|child| child.record.input == stream)?;
        let request = value
            .get("requestId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let final_offset = value.get("finalOffset").and_then(Value::as_u64);
        let foreign = value
            .get("reservationId")
            .and_then(Value::as_u64)
            .is_some_and(|id| id != child.record.reservation_id);
        let reply = match (child.record.stdin, final_offset, foreign) {
            (StdinMode::Pipe, Some(offset), false) => match child.close_stdin(offset) {
                Ok(()) => child.stdin_close(&request),
                Err(code) => StdinClose {
                    request,
                    final_offset: offset,
                    accepted: false,
                    error: close_refusal(code),
                    fence: Value::Null,
                    snapshot: child.snapshot(),
                },
            },
            (_, offset, _) => StdinClose {
                request,
                final_offset: offset.unwrap_or(0),
                accepted: false,
                error: close_refusal(if foreign {
                    "REQUEST_CONFLICT"
                } else {
                    "STREAM_CLOSED"
                }),
                fence: Value::Null,
                snapshot: child.snapshot(),
            },
        };
        Some(stdin_close_ack(epoch, &child.record, &reply))
    }

    /// Worker shutdown of every terminal; true only when each is settled.
    pub fn shutdown(&mut self, deadline: u64) -> bool {
        self.entries.clear();
        let mut settled = true;
        for mut child in self.terminals.drain(..) {
            settled &= child.shutdown(deadline);
        }
        settled
    }

    /// One broker cancel for a terminal operation. `None` means no terminal owns
    /// the operation, so the body's other cancel paths keep it.
    /// One broker `terminal-interrupt`: VINTR is written through the master,
    /// after any accepted input, and the terminal keeps running. The answer has
    /// the Windows `terminal-interrupt-ack` shape; `None` when no terminal has
    /// the operation.
    pub fn interrupt_terminal(
        &mut self,
        epoch: u64,
        request: &str,
        operation: &str,
    ) -> Option<Value> {
        let child = self
            .terminals
            .iter_mut()
            .find(|child| child.record.operation == operation)?;
        let ending = child.decision.is_some() || child.released.is_some() || child.record_sent;
        if !ending {
            child.request_interrupt();
        }
        let requested = !ending && matches!(child.interrupt, "pending" | "written");
        let mut reply = json!({
            "v": 1,
            "epoch": epoch,
            "kind": "terminal-interrupt-ack",
            "requestId": request,
            "operationId": operation,
            "requested": requested,
            "interrupt": child.interrupt,
        });
        if !requested {
            let message = if ending {
                "the terminal is already ending"
            } else {
                "the interrupt could not be issued: the terminal input is closed or gone"
            };
            reply["error"] = json!({
                "code": "CAPABILITY_UNAVAILABLE",
                "phase": "running",
                "message": message,
                "retryable": false,
                "certainty": "uncertain",
            });
        }
        Some(reply)
    }

    pub fn cancel_terminal(&mut self, epoch: u64, operation: &str) -> Option<Value> {
        let child = self
            .terminals
            .iter_mut()
            .find(|child| child.record.operation == operation)?;
        if let Err(message) = child.cancel() {
            return Some(json!({
                "v": 1,
                "epoch": epoch,
                "kind": "cancelled",
                "operationId": operation,
                "termination": "not-requested",
                "certainty": "uncertain",
                "error": {
                    "code": "NATIVE_ERROR",
                    "phase": "running",
                    "retryable": false,
                    "message": message,
                    "certainty": "uncertain",
                },
            }));
        }
        Some(json!({
            "v": 1,
            "epoch": epoch,
            "kind": "cancelled",
            "operationId": operation,
            "termination": "requested",
            "certainty": "uncertain",
        }))
    }

    /// One broker cleanup query for a terminal. `None` means no terminal owns the
    /// operation, so the body's byte cleanup answer keeps it.
    pub fn cleanup_terminal(&self, epoch: u64, operation: &str) -> Option<Value> {
        let child = self
            .terminals
            .iter()
            .find(|child| child.record.operation == operation)?;
        Some(child.answer(epoch, None))
    }

    /// One broker release for a terminal. The answer carries the final snapshot,
    /// the group is terminated and both directions are dropped, so nothing is
    /// left polling a terminal the broker no longer owns. A repeated release
    /// replays the retained answer with its own request id.
    pub fn release_terminal(
        &mut self,
        epoch: u64,
        operation: &str,
        request: &str,
    ) -> Option<Value> {
        let Some(index) = self
            .terminals
            .iter()
            .position(|child| child.record.operation == operation)
        else {
            // A released reservation never spawned, so there is no terminal and
            // no facts to publish; the reservation itself is the only thing the
            // worker still holds.
            let held = self
                .entries
                .iter()
                .any(|entry| entry.operation == operation);
            if !held {
                return None;
            }
            self.entries.retain(|entry| entry.operation != operation);
            return Some(json!({
                "v": 1,
                "epoch": epoch,
                "kind": "cleanup",
                "requestId": request,
                "operationId": operation,
                "found": false,
                "cleanup": Value::Null,
            }));
        };
        let child = &mut self.terminals[index];
        if let Some(retained) = child.released.as_ref() {
            let mut answer = retained.clone();
            answer["requestId"] = json!(request);
            return Some(answer);
        }
        // A release inside a cancellation's graceful window keeps the terminal
        // polled and forces only when the window ends (lifecycle 5.4).
        child.release_requested = true;
        let now = monotonic_millis().unwrap_or(0);
        if !child.grace_pending(now) {
            child.release_now(now);
        }
        // Observe a finished leader now so the answer is current; it is retained,
        // and the terminal stops being polled, only once its cleanup is final.
        // Until then a repeated release recomputes it.
        if child.exit.is_none() {
            if let Ok(Observed::Exited(fact)) = child.handle.observe(now) {
                let at = monotonic_millis().unwrap_or(now);
                child.exit = Some(exit_facts(fact, at));
                child.drain_at = Some(at.saturating_add(DRAIN_WINDOW_MS));
            }
        }
        if child.cleanup_completed_at.is_none() && child.cleanup_facts().finalization == "complete"
        {
            child.cleanup_completed_at = Some(now);
        }
        child.advance();
        let answer = child.answer(epoch, Some(request));
        if child.cleanup_completed_at.is_some() {
            child.released = Some(answer.clone());
        }
        Some(answer)
    }

    /// One broker `terminal-resize`. It is applied before it is answered, so no
    /// resize is ever queued and the snapshot's control leaves stay empty by
    /// construction; the answer carries the geometry the kernel reports back.
    pub fn resize_terminal(&mut self, epoch: u64, value: &Value) -> TerminalReply {
        let request = value
            .get("requestId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some(child) = self
            .terminals
            .iter_mut()
            .find(|child| child.record.operation == operation)
        else {
            return TerminalReply::Unknown;
        };
        let refuse = |child: &TerminalChild, code: &'static str| {
            TerminalReply::Answer(resize_ack(
                epoch,
                &child.record,
                &ResizeAnswer {
                    request: request.clone(),
                    accepted: false,
                    applied: false,
                    geometry: child.geometry,
                    error: resize_refusal(code),
                    snapshot: child.snapshot(),
                },
            ))
        };
        if value
            .get("reservationId")
            .and_then(Value::as_u64)
            .is_some_and(|id| id != child.record.reservation_id)
        {
            return refuse(child, "REQUEST_CONFLICT");
        }
        let Some(geometry) = spawn_geometry(Some(value)) else {
            return refuse(child, "ARGUMENT_INVALID");
        };
        match child.resize(&request, geometry) {
            Ok(applied) => TerminalReply::Answer(resize_ack(
                epoch,
                &child.record,
                &ResizeAnswer {
                    request,
                    accepted: true,
                    applied,
                    geometry: child.geometry,
                    error: Value::Null,
                    snapshot: child.snapshot(),
                },
            )),
            Err(code) => refuse(child, code),
        }
    }

    /// One broker `terminal-close`: in, out or whole. The input lane is fenced,
    /// the output is ended as a forced close, a whole close additionally closes
    /// the master, and the retained fact answers every replay. A close never
    /// implies an exit.
    pub fn close_terminal(&mut self, epoch: u64, value: &Value) -> TerminalReply {
        let request = value
            .get("requestId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some(child) = self
            .terminals
            .iter_mut()
            .find(|child| child.record.operation == operation)
        else {
            return TerminalReply::Unknown;
        };
        let refuse = |child: &TerminalChild, code: &'static str| {
            TerminalReply::Answer(close_ack(
                epoch,
                &child.record,
                &CloseAnswer {
                    request: request.clone(),
                    accepted: false,
                    error: close_refusal(code),
                    snapshot: child.snapshot(),
                },
            ))
        };
        if value
            .get("reservationId")
            .and_then(Value::as_u64)
            .is_some_and(|id| id != child.record.reservation_id)
        {
            return refuse(child, "REQUEST_CONFLICT");
        }
        let direction = match value.get("direction") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) if text == "in" => Some("in"),
            Some(Value::String(text)) if text == "out" => Some("out"),
            _ => return refuse(child, "ARGUMENT_INVALID"),
        };
        let selected = value.get("streamNumber").and_then(Value::as_u64);
        let expected = match direction {
            Some("in") => Some(child.record.input),
            Some("out") => Some(child.record.output),
            _ => None,
        };
        let valid_stream = match expected {
            Some(number) => selected == Some(number),
            None => selected == Some(child.record.input) || selected == Some(child.record.output),
        };
        if !valid_stream {
            return refuse(child, "ARGUMENT_INVALID");
        }
        let Some(deadline) = value.get("drainDeadlineNativeMs").and_then(Value::as_u64) else {
            return refuse(child, "ARGUMENT_INVALID");
        };
        let supplied = value.get("finalOffset").and_then(Value::as_u64);
        let fenced = direction != Some("out");
        let requested_final = if !fenced {
            if supplied.is_some() {
                return refuse(child, "ARGUMENT_INVALID");
            }
            None
        } else if child.record.stdin == StdinMode::Pipe {
            match supplied {
                Some(offset) => Some(offset),
                None => return refuse(child, "ARGUMENT_INVALID"),
            }
        } else {
            if supplied.is_some() {
                return refuse(child, "ARGUMENT_INVALID");
            }
            None
        };
        let final_offset = match (fenced, child.record.stdin) {
            (false, _) => None,
            (true, StdinMode::Pipe) => requested_final,
            (true, StdinMode::File) => Some(child.input.accepted),
            (true, StdinMode::Closed) => Some(0),
        };
        if let Some(existing) = child.close_scope(direction) {
            let replayable = existing.requested_final == requested_final
                && existing.final_offset == final_offset
                && existing.deadline == deadline;
            if !replayable {
                return refuse(child, "REQUEST_CONFLICT");
            }
            return TerminalReply::Answer(close_ack(
                epoch,
                &child.record,
                &CloseAnswer {
                    request: existing.request.clone(),
                    accepted: true,
                    error: Value::Null,
                    snapshot: child.snapshot(),
                },
            ));
        }
        let close = CloseRecord {
            request: request.clone(),
            direction,
            requested_final,
            final_offset,
            deadline,
        };
        if let Err(code) = child.apply_close(close) {
            return refuse(child, code);
        }
        TerminalReply::Answer(close_ack(
            epoch,
            &child.record,
            &CloseAnswer {
                request,
                accepted: true,
                error: Value::Null,
                snapshot: child.snapshot(),
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reserve(value: Value, epoch: u64) -> (Value, TerminalReservations) {
        let mut reservations = TerminalReservations::default();
        let mut next_reservation = 1;
        let mut next_stream = 3;
        let ack = reservations.reserve(
            epoch,
            "inc",
            plan(&value),
            &mut next_reservation,
            &mut next_stream,
        );
        (ack, reservations)
    }

    fn request(operation: &str, terminal: Value) -> Value {
        json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt",
            "operationId": operation, "terminal": terminal,
        })
    }

    fn terminal_for_tests() -> Value {
        json!({ "version": 1, "cols": 80, "rows": 24, "stdin": "pipe" })
    }

    #[test]
    fn a_terminal_reserve_admits_and_records_the_two_streams() {
        let (ack, reservations) = reserve(
            request(
                "opt",
                json!({ "version": 1, "cols": 100, "rows": 30, "stdin": "pipe" }),
            ),
            9,
        );
        assert_eq!(ack["kind"], json!("reserve-ack"));
        assert_eq!(ack["terminalProtocol"], json!(1));
        assert_eq!(ack["reservationId"], json!(1));
        assert_eq!(ack["workerIncarnation"], json!("inc"));
        assert_eq!(ack["terminal"]["cols"], json!(100));
        assert_eq!(ack["terminal"]["rows"], json!(30));
        assert_eq!(ack["terminal"]["streams"]["input"], json!(3));
        assert_eq!(ack["terminal"]["streams"]["output"], json!(4));
        assert!(ack.get("streams").is_none());
        assert!(ack.get("accepted").is_none());
        assert_eq!(ack["outputCredit"]["maxBatchBytes"], json!(TERMINAL_CREDIT));
        assert_eq!(
            ack["outputCredit"]["producerBufferedBytes"],
            json!(TERMINAL_CREDIT)
        );
        let recorded = &reservations.entries[0];
        assert_eq!(recorded.operation, "opt");
        assert_eq!(recorded.input, 3);
        assert_eq!(recorded.output, 4);
        assert_eq!(
            recorded.geometry,
            Geometry {
                cols: 100,
                rows: 30
            }
        );
        assert_eq!(recorded.stdin, StdinMode::Pipe);
    }

    #[test]
    fn a_terminal_reserve_defaults_geometry_and_takes_both_stream_numbers_from_one_counter() {
        let mut reservations = TerminalReservations::default();
        let mut next_reservation = 7;
        let mut next_stream = 40;
        let ack = reservations.reserve(
            9,
            "inc",
            plan(&request("opt", json!({ "version": 1, "stdin": "closed" }))),
            &mut next_reservation,
            &mut next_stream,
        );
        assert_eq!(ack["terminal"]["cols"], json!(80));
        assert_eq!(ack["terminal"]["rows"], json!(24));
        assert_eq!(ack["reservationId"], json!(7));
        assert_eq!(ack["terminal"]["streams"]["input"], json!(40));
        assert_eq!(ack["terminal"]["streams"]["output"], json!(41));
        assert_eq!(next_stream, 42);
        assert_eq!(next_reservation, 8);
        assert_eq!(reservations.entries[0].stdin, StdinMode::Closed);
    }

    #[test]
    fn a_terminal_reserve_refuses_a_bad_version_geometry_or_stdin_mode() {
        for (terminal, code, message) in [
            (
                json!({ "version": 2, "cols": 80, "rows": 24, "stdin": "pipe" }),
                "CAPABILITY_UNAVAILABLE",
                "terminalProtocol must be 1",
            ),
            (
                json!({ "version": 1, "cols": 0, "rows": 24, "stdin": "pipe" }),
                "ARGUMENT_INVALID",
                "terminal geometry must be two positive integers at most 1000",
            ),
            (
                json!({ "version": 1, "cols": 1001, "rows": 24, "stdin": "pipe" }),
                "ARGUMENT_INVALID",
                "terminal geometry must be two positive integers at most 1000",
            ),
            (
                json!({ "version": 1, "cols": 80, "rows": 24, "stdin": "tty" }),
                "ARGUMENT_INVALID",
                "terminal stdin must be closed, pipe or file",
            ),
        ] {
            let (ack, reservations) = reserve(request("opt", terminal), 9);
            assert_eq!(ack["accepted"], json!(false));
            assert_eq!(ack["error"]["code"], json!(code));
            assert_eq!(ack["error"]["phase"], json!("admission"));
            assert_eq!(ack["error"]["message"], json!(message));
            assert_eq!(ack["error"]["certainty"], json!("proved"));
            assert!(reservations.entries.is_empty());
        }
    }

    #[test]
    fn a_terminal_reservation_cannot_mix_modes_and_repeats_are_refused() {
        let mixed = json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt",
            "operationId": "opt",
            "terminal": { "version": 1, "cols": 80, "rows": 24, "stdin": "pipe" },
            "graph": { "kind": "pipeline", "stages": [] },
        });
        let (ack, _) = reserve(mixed, 9);
        assert_eq!(ack["error"]["code"], json!("ARGUMENT_INVALID"));

        let byte_mode = json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt",
            "operationId": "opt",
            "terminal": { "version": 1, "cols": 80, "rows": 24, "stdin": "pipe" },
            "streams": { "stdout": 1 },
        });
        let (ack, _) = reserve(byte_mode, 9);
        assert_eq!(ack["error"]["code"], json!("ARGUMENT_INVALID"));

        let mut reservations = TerminalReservations::default();
        let mut next_reservation = 1;
        let mut next_stream = 3;
        let terminal = json!({ "version": 1, "cols": 80, "rows": 24, "stdin": "pipe" });
        let first = reservations.reserve(
            9,
            "inc",
            plan(&request("opt", terminal.clone())),
            &mut next_reservation,
            &mut next_stream,
        );
        assert_eq!(first["reservationId"], json!(1));
        let second = reservations.reserve(
            9,
            "inc",
            plan(&request("opt", terminal)),
            &mut next_reservation,
            &mut next_stream,
        );
        assert_eq!(second["accepted"], json!(false));
        assert_eq!(second["error"]["code"], json!("REQUEST_CONFLICT"));
        assert_eq!(reservations.entries.len(), 1);
        assert_eq!(next_stream, 5);
    }

    #[test]
    fn the_table_is_bounded_and_stream_numbers_can_exhaust() {
        let mut reservations = TerminalReservations::default();
        let mut next_reservation = 1;
        let mut next_stream = 3;
        for index in 0..MAX_TERMINAL_RESERVATIONS {
            let ack = reservations.reserve(
                9,
                "inc",
                plan(&request(&format!("op{index}"), terminal_for_tests())),
                &mut next_reservation,
                &mut next_stream,
            );
            assert_eq!(ack["reservationId"], json!(index as u64 + 1));
        }
        let full = reservations.reserve(
            9,
            "inc",
            plan(&request("opt-overflow", terminal_for_tests())),
            &mut next_reservation,
            &mut next_stream,
        );
        assert_eq!(full["error"]["code"], json!("CAPACITY_EXCEEDED"));
        assert_eq!(full["error"]["retryable"], json!(true));

        let mut exhausted = TerminalReservations::default();
        let mut next_reservation = 1;
        let mut next_stream = MAX_STREAM_NUMBER;
        let ack = exhausted.reserve(
            9,
            "inc",
            plan(&request("opt", terminal_for_tests())),
            &mut next_reservation,
            &mut next_stream,
        );
        assert_eq!(ack["error"]["code"], json!("STREAM_NUMBER_EXHAUSTED"));
        assert!(exhausted.entries.is_empty());
    }

    #[test]
    fn an_empty_operation_is_refused_before_admission() {
        let plan_value = json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt",
            "terminal": { "version": 1, "cols": 80, "rows": 24, "stdin": "pipe" },
        });
        let (ack, reservations) = reserve(plan_value, 9);
        assert_eq!(ack["error"]["code"], json!("ARGUMENT_INVALID"));
        assert_eq!(ack["error"]["message"], json!("operationId is required"));
        assert!(reservations.entries.is_empty());
    }

    #[test]
    fn a_stdin_mode_name_round_trips() {
        assert_eq!(StdinMode::Closed.name(), "closed");
        assert_eq!(StdinMode::Pipe.name(), "pipe");
        assert_eq!(StdinMode::File.name(), "file");
    }

    fn reserved() -> (TerminalReservations, u64) {
        reserved_with(terminal_for_tests())
    }

    /// A reservation whose stdin mode is `closed`, for spawns that ask for it:
    /// a spawn must repeat its reservation's stdin mode exactly.
    fn reserved_closed() -> (TerminalReservations, u64) {
        reserved_with(json!({ "version": 1, "cols": 80, "rows": 24, "stdin": "closed" }))
    }

    fn reserved_with(terminal: Value) -> (TerminalReservations, u64) {
        let mut reservations = TerminalReservations::default();
        let mut next_reservation = 1;
        let mut next_stream = 3;
        let ack = reservations.reserve(
            9,
            "inc",
            plan(&request("opt", terminal)),
            &mut next_reservation,
            &mut next_stream,
        );
        let id = ack["reservationId"].as_u64().expect("reservation id");
        (reservations, id)
    }

    fn owner() -> Owner<'static> {
        Owner {
            host: "h",
            broker: "b",
            session: "s",
            generation: 4,
        }
    }

    fn spawn_value(id: u64, operation: &str, geometry: (u64, u64), stdin: &str) -> Value {
        // `deadlineNativeMs` is absolute on the worker's native clock, which
        // counts from boot: a fixed small number is already in the past.
        let deadline = monotonic_millis().expect("clock").saturating_add(60_000);
        json!({
            "v": 1, "epoch": 9, "kind": "spawn-terminal",
            "requestId": "st", "operationId": operation,
            "reservationId": id, "sessionId": "s", "generation": 4,
            "terminalProtocol": 1, "executable": "/bin/sh",
            "argv": ["-c", "exit 0"],
            "cwd": "/",
            "env": { "TERM": "xterm-256color" },
            "stdin": { "mode": stdin },
            "terminal": { "cols": geometry.0, "rows": geometry.1 },
            "deadlineNativeMs": deadline,
            "limits": {
                "dataFrameMax": 262_144,
                "chunkBytes": 65_536,
                "queuedBytesPerStream": 65_536,
            },
        })
    }

    #[test]
    fn a_spawn_parses_the_command_exactly() {
        let mut value = spawn_value(7, "opt", (100, 30), "file");
        let deadline = value["deadlineNativeMs"].as_u64().expect("deadline");
        value["stdin"] = json!({ "mode": "file", "path": "/tmp/in" });
        let command = spawn_command(&value);
        assert_eq!(command.request, "st");
        assert_eq!(command.operation, "opt");
        match command.outcome {
            SpawnOutcome::Admit(spec) => {
                assert_eq!(spec.reservation_id, 7);
                assert_eq!(spec.session_id, "s");
                assert_eq!(spec.generation, Some(4));
                assert_eq!(spec.program, PathBuf::from("/bin/sh"));
                assert_eq!(
                    spec.argv,
                    vec![
                        OsString::from("/bin/sh"),
                        OsString::from("-c"),
                        OsString::from("exit 0"),
                    ]
                );
                assert_eq!(spec.cwd, Some(PathBuf::from("/")));
                assert_eq!(
                    spec.environment,
                    Environment::Captured(vec![(
                        OsString::from("TERM"),
                        OsString::from("xterm-256color"),
                    )])
                );
                assert_eq!(spec.stdin, Some(StdinMode::File));
                assert_eq!(spec.stdin_path, Some(PathBuf::from("/tmp/in")));
                assert_eq!(
                    spec.geometry,
                    Geometry {
                        cols: 100,
                        rows: 30,
                    }
                );
                assert_eq!(spec.deadline_ms, deadline);
                assert_eq!(
                    spec.limits,
                    SpawnLimits {
                        data_frame_max: 262_144,
                        chunk_bytes: 65_536,
                        queued_per_stream: 65_536,
                    }
                );
            }
            SpawnOutcome::Refuse { code, .. } => panic!("spawn refused with {code}"),
        }

        // An empty argument list runs the program alone, as on Windows.
        let mut empty = spawn_value(7, "opt", (100, 30), "pipe");
        empty["argv"] = json!([]);
        match spawn_command(&empty).outcome {
            SpawnOutcome::Admit(spec) => assert_eq!(spec.argv, vec![OsString::from("/bin/sh")]),
            SpawnOutcome::Refuse { code, .. } => panic!("empty argv refused with {code}"),
        }
        let mut bad = spawn_value(7, "opt", (100, 30), "pipe");
        bad["argv"] = json!([1]);
        match spawn_command(&bad).outcome {
            SpawnOutcome::Refuse { code, .. } => assert_eq!(code, "ARGUMENT_INVALID"),
            SpawnOutcome::Admit(_) => panic!("a non-string argument must be refused"),
        }

        let mut raw = spawn_value(7, "opt", (100, 30), "pipe");
        raw["commandLine"] = json!("/bin/sh -c exit");
        match spawn_command(&raw).outcome {
            SpawnOutcome::Refuse { code, .. } => assert_eq!(code, "CAPABILITY_UNAVAILABLE"),
            SpawnOutcome::Admit(_) => panic!("commandLine refusal"),
        }
    }

    #[test]
    fn a_spawn_refuses_a_foreign_session_and_a_stale_generation() {
        let (mut reservations, id) = reserved();
        let mut foreign = spawn_value(id, "opt", (80, 24), "pipe");
        foreign["sessionId"] = json!("other");
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&foreign)) {
            SpawnReply::Refused(ack) => {
                assert_eq!(ack["accepted"], json!(false));
                assert_eq!(ack["error"]["code"], json!("ARGUMENT_INVALID"));
                assert_eq!(ack["error"]["phase"], json!("launch"));
                assert_eq!(ack["terminal"], Value::Null);
            }
            SpawnReply::Launched { .. } => panic!("session refusal"),
        }
        let mut stale = spawn_value(id, "opt", (80, 24), "pipe");
        stale["generation"] = json!(3);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&stale)) {
            SpawnReply::Refused(ack) => {
                assert_eq!(ack["error"]["code"], json!("STREAM_STALE_INCARNATION"))
            }
            SpawnReply::Launched { .. } => panic!("generation refusal"),
        }
        assert_eq!(reservations.entries.len(), 1);
    }

    #[test]
    fn a_spawn_refuses_an_unknown_reservation_without_a_snapshot() {
        let mut reservations = TerminalReservations::default();
        match reservations.spawn(
            9,
            "process-group",
            owner(),
            "inc",
            spawn_command(&spawn_value(9, "opt", (80, 24), "pipe")),
        ) {
            SpawnReply::Refused(ack) => {
                assert_eq!(ack["error"]["code"], json!("STREAM_UNBOUND"));
                assert_eq!(ack["reservationId"], Value::Null);
                assert_eq!(ack["terminal"], Value::Null);
            }
            SpawnReply::Launched { .. } => panic!("unknown reservation"),
        }
    }

    #[test]
    fn a_spawn_refuses_geometry_and_stdin_that_differ_from_the_reservation() {
        let (mut reservations, id) = reserved();
        match reservations.spawn(
            9,
            "process-group",
            owner(),
            "inc",
            spawn_command(&spawn_value(id, "opt", (90, 30), "pipe")),
        ) {
            SpawnReply::Refused(ack) => {
                assert_eq!(ack["error"]["code"], json!("REQUEST_CONFLICT"));
                assert_eq!(ack["reservationId"], json!(1));
                assert_eq!(ack["terminal"]["launch"]["state"], json!("not-launched"));
                assert_eq!(ack["terminal"]["streams"]["input"], json!(3));
                assert_eq!(ack["terminal"]["streams"]["output"], json!(4));
                assert_eq!(
                    ack["terminal"]["failure"]["code"],
                    json!("REQUEST_CONFLICT")
                );
            }
            SpawnReply::Launched { .. } => panic!("geometry refusal"),
        }
        match reservations.spawn(
            9,
            "process-group",
            owner(),
            "inc",
            spawn_command(&spawn_value(id, "opt", (80, 24), "closed")),
        ) {
            SpawnReply::Refused(ack) => {
                assert_eq!(ack["error"]["code"], json!("REQUEST_CONFLICT"));
                assert_eq!(ack["reservationId"], json!(1));
            }
            SpawnReply::Launched { .. } => panic!("stdin refusal"),
        }
        assert_eq!(reservations.entries.len(), 1);
        assert!(reservations.terminals.is_empty());
    }

    #[test]
    fn a_terminal_spawn_launches_on_its_own_pty() {
        let (mut reservations, id) = reserved_closed();
        match reservations.spawn(
            9,
            "process-group",
            owner(),
            "inc",
            spawn_command(&spawn_value(id, "opt", (80, 24), "closed")),
        ) {
            SpawnReply::Launched { opens, ack } => {
                assert_eq!(ack["accepted"], json!(true));
                assert_eq!(ack["error"], Value::Null);
                assert_eq!(ack["terminal"]["launch"]["state"], json!("launched"));
                assert_eq!(ack["terminal"]["launch"]["error"], Value::Null);
                assert!(ack["terminal"]["launch"]["pid"].as_u64().unwrap_or(0) > 0);
                assert_eq!(ack["terminal"]["console"]["kind"], json!("unix-pty"));
                assert_eq!(ack["terminal"]["console"]["creation"], json!("created"));
                assert_eq!(ack["terminal"]["geometry"]["requestId"], json!("st"));
                assert_eq!(ack["terminal"]["geometry"]["cols"], json!(80));
                assert_eq!(ack["terminal"]["input"]["closed"], json!(true));
                assert_eq!(ack["terminal"]["output"]["closed"], json!(false));
                assert_eq!(ack["terminal"]["cleanup"]["scope"], json!("process-group"));
                assert_eq!(opens.len(), 2);
                assert_eq!(opens[0]["media"], json!("terminal"));
                assert_eq!(opens[0]["kindName"], json!("terminal-input"));
                assert_eq!(opens[0]["direction"], json!("in"));
                assert_eq!(opens[0]["streamNumber"], json!(3));
                assert_eq!(opens[1]["kindName"], json!("terminal-output"));
                assert_eq!(opens[1]["direction"], json!("out"));
                assert_eq!(opens[1]["streamNumber"], json!(4));
                assert_eq!(opens[1]["workerIncarnation"], json!("inc"));
                let window = reservations.terminals[0]
                    .master
                    .as_ref()
                    .expect("live master")
                    .window_size()
                    .expect("terminal window");
                assert_eq!((window.cols(), window.rows()), (80, 24));
            }
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
    }

    #[test]
    fn an_input_lane_counts_accepted_bytes_and_grants_exact_credit() {
        let mut lane = InputLane::new(StdinMode::Pipe, None, 65_536);
        assert_eq!(lane.credit_due(), Some(65_536));
        assert_eq!(lane.credit_due(), None, "the initial grant is sent once");
        lane.accept(0, b"abcd").expect("first frame");
        lane.accept(4, b"efgh").expect("second frame");
        assert_eq!(lane.facts().accepted, 8);
        assert_eq!(lane.facts().written, 0);
        assert_eq!(
            lane.accept(9, b"x"),
            Err("STREAM_OFFSET_MISMATCH"),
            "a frame must continue the accepted prefix"
        );
        lane.accept(8, b"ij").expect("third frame");
        lane.request_fence(10).expect("fence");
        assert_eq!(
            lane.accept(10, b"x"),
            Err("STREAM_OFFSET_MISMATCH"),
            "nothing may follow the retained input fence"
        );
    }

    #[test]
    fn an_input_fence_queues_then_applies_only_when_settled() {
        let mut lane = InputLane::new(StdinMode::Pipe, None, 65_536);
        lane.accept(0, b"abcd").expect("frame");
        lane.request_fence(4).expect("fence");
        assert_eq!(lane.fence_label(), Some("queued"));
        assert!(!lane.closed);
        assert_eq!(
            lane.request_fence(5),
            Err("STREAM_CLOSED"),
            "a second, different fence is refused"
        );
        assert_eq!(
            lane.request_fence(3),
            Err("STREAM_CLOSED"),
            "the retained fence keeps its own offset"
        );
        // Dropping the master settles the lane as a discard, never as a write.
        lane.pump(None).expect("pump");
        assert_eq!(lane.facts().accepted, 4);
        assert_eq!(lane.facts().written, 0);
        assert_eq!(lane.facts().discarded, 4);
        assert!(lane.facts().closed);
        assert_eq!(lane.fence_label(), Some("applied"));
        assert_eq!(lane.credit_due(), None, "a closed lane grants no credit");
    }

    #[test]
    fn a_fence_behind_accepted_bytes_never_settles() {
        let mut lane = InputLane::new(StdinMode::Pipe, None, 65_536);
        lane.accept(0, b"abcdef").expect("frame");
        assert_eq!(lane.request_fence(4), Err("STREAM_OFFSET_MISMATCH"));
        assert_eq!(lane.facts().fence, None, "a refused fence is not retained");
    }

    #[test]
    fn closed_and_file_input_never_grant_credit() {
        let mut closed = InputLane::new(StdinMode::Closed, None, 65_536);
        assert!(closed.closed);
        assert_eq!(
            closed.accept(0, b"x"),
            Err("STREAM_CLOSED"),
            "closed input refuses every frame"
        );
        let mut file = InputLane::new(StdinMode::File, None, 65_536);
        assert_eq!(file.credit_due(), None);
        assert_eq!(file.accept(0, b"x"), Err("STREAM_CLOSED"));
        // A missing file source settles the lane closed without inventing bytes.
        file.pump(None).expect("pump");
        assert!(file.closed);
        assert_eq!(file.facts().accepted, 0);
    }

    #[test]
    fn a_full_queue_refuses_more_credit_than_it_granted() {
        let mut lane = InputLane::new(StdinMode::Pipe, None, 4);
        assert_eq!(lane.credit_due(), Some(4));
        lane.accept(0, b"abcd").expect("the granted window");
        assert_eq!(lane.accept(4, b"e"), Err("STREAM_CREDIT_TIMEOUT"));
    }

    #[test]
    fn the_close_ack_copies_the_snapshot_counters_and_fence() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        let snapshot = input_snapshot(
            &record,
            "process-group",
            2,
            4242,
            InputState {
                accepted: 8,
                written: 5,
                discarded: 3,
                fence: Some((8, true)),
                closed: true,
            },
        );
        assert_eq!(
            snapshot["input"]["discarded"]["ranges"][0]["start"],
            json!(5)
        );
        assert_eq!(snapshot["input"]["discarded"]["ranges"][0]["end"], json!(8));
        let ack = stdin_close_ack(
            9,
            &record,
            &StdinClose {
                request: "rc".into(),
                final_offset: 8,
                accepted: true,
                error: Value::Null,
                fence: json!("applied"),
                snapshot: snapshot.clone(),
            },
        );
        assert_eq!(ack["kind"], json!("close-ack"));
        assert_eq!(ack["streamNumber"], json!(3));
        assert_eq!(ack["direction"], json!("in"));
        assert_eq!(ack["finalOffset"], json!(8));
        assert_eq!(
            ack["acceptedBytes"],
            snapshot["input"]["counters"]["accepted"]
        );
        assert_eq!(
            ack["writtenBytes"],
            snapshot["input"]["counters"]["written"]
        );
        assert_eq!(
            ack["discardedBytes"],
            snapshot["input"]["counters"]["discarded"]
        );
        assert_eq!(ack["fence"], snapshot["input"]["fence"]["fence"]);
        assert_eq!(ack["terminal"]["input"]["fence"]["finalOffset"], json!(8));
    }

    #[test]
    fn an_unsupported_input_command_is_refused() {
        let mut reservations = TerminalReservations::default();
        assert_eq!(
            reservations.accept_data(3, 0, b"x"),
            None,
            "no terminal owns this stream"
        );
        assert_eq!(
            reservations.close_stdin(9, &json!({"streamNumber": 3})),
            None
        );
    }

    #[test]
    fn a_finished_terminal_publishes_its_end_exit_and_decision() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        let facts = TerminalEndFacts {
            read_offset: 12,
            at_native_ms: 1_200,
            exit: json!({
                "exitCode": 0, "signal": null, "atNativeMs": 1200, "certainty": "proved",
            }),
            decision: json!({ "cause": "exited", "atNativeMs": 1210, "error": null }),
        };
        let snapshot = finished_snapshot(&record, "process-group", 2, 4242, &facts);
        assert_eq!(snapshot["revision"], json!(2));
        assert_eq!(snapshot["output"]["readOffset"], json!(12));
        assert_eq!(snapshot["output"]["acknowledgedOffset"], json!(12));
        assert_eq!(snapshot["output"]["end"]["kind"], json!("eof"));
        assert_eq!(snapshot["output"]["end"]["finalOffset"], json!(12));
        assert_eq!(snapshot["output"]["closed"], json!(true));
        assert_eq!(snapshot["exit"]["exitCode"], json!(0));
        assert_eq!(snapshot["decision"]["cause"], json!("exited"));
        assert_eq!(snapshot["cleanup"]["complete"], Value::Null);
        assert_eq!(snapshot["cleanup"]["certainty"], json!("uncertain"));
        let state = terminal_state(9, &record, snapshot, &Value::Null);
        assert_eq!(state["kind"], json!("terminal-state"));
        assert_eq!(state["operationId"], json!("opt"));
        assert_eq!(state["reservationId"], json!(1));
        let end = end_frame(9, &record, 12, 1_200);
        assert_eq!(end["kind"], json!("eof"));
        assert_eq!(end["streamNumber"], json!(4));
        assert_eq!(end["direction"], json!("out"));
        assert_eq!(end["fact"]["kind"], json!("eof"));
        assert_eq!(end["fact"]["finalOffset"], json!(12));
        assert_eq!(end["fact"]["atNativeMs"], json!(1_200));
    }

    /// Steps one spawned terminal, acknowledging every chunk, until `done`
    /// holds for a published state or the bound runs out; returns every state.
    fn step_until(
        reservations: &mut TerminalReservations,
        bound: std::time::Duration,
        mut done: impl FnMut(&Value) -> bool,
    ) -> Vec<Value> {
        let begun = std::time::Instant::now();
        let mut states = Vec::new();
        while begun.elapsed() < bound {
            let step = reservations.step(9).expect("step");
            for (stream, _, chunk) in &step.data {
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            let finished = step.states.iter().any(&mut done);
            states.extend(step.states);
            if finished {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        states
    }

    /// D-A: a zero exit decides only together with its output end, and the
    /// finished terminal then proves its own cleanup (input closed, master
    /// closed, group empty) so the broker can commit success without waiting for
    /// a release it only sends after that proof.
    #[test]
    fn a_zero_exit_decides_with_its_output_end_and_proves_its_own_cleanup() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "printf bye"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let states = step_until(
            &mut reservations,
            std::time::Duration::from_secs(10),
            |state| state["terminal"]["cleanup"]["finalization"] == json!("complete"),
        );
        for state in &states {
            let terminal = &state["terminal"];
            if terminal["decision"].is_object() {
                assert_eq!(
                    terminal["output"]["closed"],
                    json!(true),
                    "a zero exit decided before its output end: {terminal}"
                );
            }
        }
        let terminal = &states.last().expect("published state")["terminal"];
        assert_eq!(terminal["decision"]["cause"], json!("exited"));
        assert_eq!(terminal["exit"]["exitCode"], json!(0));
        assert_eq!(terminal["output"]["end"]["kind"], json!("eof"));
        assert_eq!(terminal["output"]["end"]["finalOffset"], json!(3));
        assert_eq!(terminal["input"]["closed"], json!(true));
        assert_eq!(terminal["console"]["closeRequested"], json!(true));
        assert_eq!(terminal["console"]["closeReturned"], json!(true));
        assert_eq!(terminal["cleanup"]["jobEmptiness"], json!("empty"));
        assert_eq!(terminal["cleanup"]["pendingIo"], json!("none"));
        assert_eq!(terminal["cleanup"]["certainty"], json!("proved"));
    }

    /// D-A: a descendant that keeps the slave open after a zero exit holds the
    /// output for at most the drain window; the exit decides only once the
    /// output ended, so the operation can never stay running. The holder
    /// ignores the hangup the leader's exit sends its group. Linux keeps its
    /// slave open, so the window force-closes the output; macOS revokes the
    /// session's terminal when the leader exits, so the output ends at once.
    #[test]
    fn a_held_slave_after_a_zero_exit_ends_within_the_drain_window() {
        let (mut reservations, id) = reserved_closed();
        let mut value = spawn_value(id, "opt", (80, 24), "closed");
        value["argv"] = json!(["-c", "trap '' HUP; sleep 8 & exit 0"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let begun = std::time::Instant::now();
        let states = step_until(
            &mut reservations,
            std::time::Duration::from_secs(12),
            |state| state["terminal"]["decision"].is_object(),
        );
        let elapsed = begun.elapsed();
        for state in &states {
            let terminal = &state["terminal"];
            if terminal["decision"].is_object() {
                assert_eq!(terminal["output"]["closed"], json!(true), "{terminal}");
            }
        }
        let terminal = &states.last().expect("published state")["terminal"];
        assert_eq!(terminal["decision"]["cause"], json!("exited"), "{terminal}");
        assert_eq!(terminal["exit"]["exitCode"], json!(0));
        assert!(
            elapsed < std::time::Duration::from_millis(DRAIN_WINDOW_MS + 3_000),
            "the drain window bounded the held output: {elapsed:?}"
        );
        #[cfg(target_os = "linux")]
        {
            assert_eq!(terminal["output"]["end"]["kind"], json!("forced-close"));
            assert!(elapsed >= std::time::Duration::from_millis(DRAIN_WINDOW_MS - 500));
            // The held group is not claimed empty.
            assert_ne!(terminal["cleanup"]["certainty"], json!("proved"));
        }
        let _ = reservations.release_terminal(9, "opt", "rl");
    }

    /// PRC-06 escalation: a release inside the cancellation grace forces only
    /// when the grace ends, and the retained answer reports the interrupt, the
    /// forced instant (no earlier than the request plus the grace) in the
    /// process-group scope, and the proved cleanup instant.
    #[test]
    fn a_cancelled_terminal_reports_its_escalation_and_forces_after_the_grace() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "trap '' INT; sleep 30"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        // Let the shell install its trap before the interrupt arrives.
        let _ = step_until(
            &mut reservations,
            std::time::Duration::from_millis(300),
            |_| false,
        );
        assert!(reservations.cancel_terminal(9, "opt").is_some());
        let first = reservations
            .release_terminal(9, "opt", "rl")
            .expect("the release answer");
        let escalation = &first["escalation"];
        assert_eq!(escalation["gracefulAction"], json!("interrupt"));
        assert_eq!(escalation["gracefulDetail"], Value::Null);
        assert_eq!(
            escalation["forcedAtNativeMs"],
            json!(0),
            "forced inside the grace"
        );
        assert!(
            reservations.terminals[0].master.is_some(),
            "the grace keeps the terminal"
        );
        let requested = escalation["requestedAtNativeMs"]
            .as_u64()
            .expect("requested");
        let mut answer = first;
        let begun = std::time::Instant::now();
        while answer["cleanup"]["finalization"] != json!("complete")
            && begun.elapsed() < std::time::Duration::from_secs(10)
        {
            let _ = reservations.step(9).expect("step");
            std::thread::sleep(std::time::Duration::from_millis(5));
            answer = reservations
                .release_terminal(9, "opt", "rl")
                .expect("the recomputed release");
        }
        assert_eq!(answer["cleanup"]["certainty"], json!("proved"), "{answer}");
        let escalation = &answer["escalation"];
        let forced = escalation["forcedAtNativeMs"].as_u64().expect("forced");
        let completed = escalation["cleanupCompletedAtNativeMs"]
            .as_u64()
            .expect("completed");
        assert!(
            forced >= requested + CANCELLATION_GRACEFUL_MS,
            "{escalation}"
        );
        assert_eq!(escalation["forcedScope"], json!("process-group"));
        assert!(completed >= forced, "{escalation}");
        assert!(
            escalation["inputClosedAtNativeMs"].as_u64().expect("input") >= requested,
            "{escalation}"
        );
    }

    /// PRC-06 frame parity: the escalation is a fact of every lane, not only of
    /// answers. A cancelled terminal's state frames and its terminal record carry
    /// the escalation member, so a completing frame can never publish cleanup
    /// completion beside a stale pre-force escalation (the broker merges frames
    /// without re-asking).
    #[test]
    fn a_cancelled_terminal_carries_escalation_in_state_and_record() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "trap '' INT HUP; printf ready; exec /bin/sleep 30"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let started = std::time::Instant::now();
        let mut ready = Vec::new();
        while ready.len() < b"ready".len() && started.elapsed() < std::time::Duration::from_secs(10)
        {
            let step = reservations.step(9).expect("readiness step");
            for (stream, _, chunk) in &step.data {
                ready.extend_from_slice(chunk);
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(ready, b"ready", "the signal dispositions were installed");
        assert!(reservations.cancel_terminal(9, "opt").is_some());
        // Drive the terminal to completion, collecting every frame it emits.
        let mut states: Vec<Value> = Vec::new();
        let mut record: Option<Value> = None;
        let begun = std::time::Instant::now();
        loop {
            let step = reservations.step(9).expect("step");
            for (stream, _, chunk) in &step.data {
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            states.extend(step.states);
            if step.record.is_some() {
                record = step.record;
            }
            let complete = states
                .iter()
                .any(|state| state["terminal"]["cleanup"]["finalization"] == json!("complete"));
            if complete || begun.elapsed() > std::time::Duration::from_secs(10) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        // Every post-cancel state frame carries the escalation member.
        let completing = states
            .iter()
            .find(|state| state["terminal"]["cleanup"]["finalization"] == json!("complete"))
            .expect("a completing frame");
        for state in states.iter() {
            assert!(
                state.get("escalation").is_some(),
                "a state frame without the escalation member: {state}"
            );
        }
        let escalation = &completing["escalation"];
        let requested = states
            .first()
            .and_then(|state| state["escalation"]["requestedAtNativeMs"].as_u64())
            .expect("the first post-cancel state's request instant");
        assert_eq!(escalation["requestedAtNativeMs"], json!(requested));
        let forced = escalation["forcedAtNativeMs"]
            .as_u64()
            .expect("the completing frame's forced instant");
        assert!(
            forced >= requested + CANCELLATION_GRACEFUL_MS,
            "the completing frame carries the recorded force: {escalation}"
        );
        assert_eq!(escalation["forcedScope"], json!("process-group"));
        assert!(
            escalation["cleanupCompletedAtNativeMs"]
                .as_u64()
                .unwrap_or(0)
                >= forced,
            "completion is never earlier than the force: {escalation}"
        );
        // The terminal record carries the same final escalation.
        let record = record.expect("the terminal record");
        let recorded = &record["escalation"];
        assert_eq!(
            recorded["forcedAtNativeMs"],
            json!(forced),
            "the record and the completing frame agree: {recorded}"
        );
    }

    #[test]
    fn a_terminal_echo_produces_output_eof_a_proved_exit_and_one_decision() {
        let (mut reservations, id) = reserved_closed();
        let mut value = spawn_value(id, "opt", (80, 24), "closed");
        value["argv"] = json!(["-c", "printf hi"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let mut bytes = Vec::new();
        let mut states = Vec::new();
        let mut eof_seen = false;
        for _ in 0..400 {
            let step = reservations.step(9).expect("step");
            for (stream, _, chunk) in &step.data {
                bytes.extend_from_slice(chunk);
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            if step.eof.is_some() {
                eof_seen = true;
            }
            states.extend(step.states);
            let decided = states
                .iter()
                .any(|state| state["terminal"]["decision"].is_object());
            if eof_seen && decided {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(bytes, b"hi");
        assert!(eof_seen, "the master never hung up");
        let last = states.last().expect("published state");
        assert_eq!(last["kind"], json!("terminal-state"));
        let terminal = &last["terminal"];
        assert_eq!(terminal["output"]["closed"], json!(true));
        assert_eq!(terminal["output"]["end"]["kind"], json!("eof"));
        assert_eq!(terminal["output"]["end"]["finalOffset"], json!(2));
        assert_eq!(terminal["exit"]["exitCode"], json!(0));
        assert_eq!(terminal["decision"]["cause"], json!("exited"));
        assert!(terminal["decision"]["atNativeMs"].is_u64());
    }

    #[test]
    fn the_close_matrix_publishes_its_facts_console_leaves_and_forced_end() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry {
                cols: 100,
                rows: 30,
            },
            stdin: StdinMode::Pipe,
        };
        let input = InputState {
            accepted: 8,
            written: 8,
            discarded: 0,
            fence: Some((8, true)),
            closed: true,
        };
        let in_fact = close_fact_value("rc", Some("in"), Some(8), Some(8), 5_000, vec!["in"]);
        let out_fact = close_fact_value("rc2", Some("out"), None, None, 5_000, vec!["out"]);
        let whole_fact = close_fact_value("rc3", None, Some(8), Some(8), 5_000, vec!["in", "out"]);
        let snapshot = state_snapshot(
            &record,
            "process-group",
            4242,
            &SnapshotState {
                geometry: record.geometry,
                geometry_request: "st".into(),
                interrupt: "not-requested",
                revision: 5,
                input,
                read_offset: 12,
                acknowledged: 6,
                forced_close: true,
                close_requested: true,
                close_returned: true,
                closes: vec![in_fact, out_fact, whole_fact],
            },
        );
        assert_eq!(snapshot["console"]["closeRequested"], json!(true));
        assert_eq!(snapshot["console"]["closeReturned"], json!(true));
        assert_eq!(snapshot["output"]["end"]["kind"], json!("forced-close"));
        assert_eq!(snapshot["output"]["end"]["observedOffset"], json!(12));
        assert_eq!(snapshot["output"]["closed"], json!(true));
        assert_eq!(
            snapshot["output"]["discarded"]["ranges"][0]["start"],
            json!(6)
        );
        assert_eq!(
            snapshot["output"]["discarded"]["ranges"][0]["end"],
            json!(12)
        );
        assert_eq!(snapshot["closes"].as_array().expect("closes").len(), 3);
        assert_eq!(
            snapshot["closes"][2]["closedDirections"],
            json!(["in", "out"])
        );
        // A forced close never invents an exit or a decision.
        assert_eq!(snapshot["exit"], Value::Null);
        assert_eq!(snapshot["decision"], Value::Null);
        let ack = close_ack(
            9,
            &record,
            &CloseAnswer {
                request: "rc3".into(),
                accepted: true,
                error: Value::Null,
                snapshot: snapshot.clone(),
            },
        );
        assert_eq!(ack["kind"], json!("terminal-close-ack"));
        assert_eq!(ack["operationId"], json!("opt"));
        assert_eq!(ack["reservationId"], json!(1));
        assert_eq!(ack["accepted"], json!(true));
        assert_eq!(
            ack["terminal"]["closes"].as_array().expect("closes").len(),
            3
        );
    }

    #[test]
    fn a_resize_answer_carries_the_read_back_geometry_and_an_empty_control() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry {
                cols: 100,
                rows: 30,
            },
            stdin: StdinMode::Pipe,
        };
        let resized = state_snapshot(
            &record,
            "process-group",
            4242,
            &SnapshotState {
                geometry: Geometry {
                    cols: 120,
                    rows: 40,
                },
                geometry_request: "rz".into(),
                interrupt: "not-requested",
                revision: 2,
                input: InputState {
                    accepted: 0,
                    written: 0,
                    discarded: 0,
                    fence: None,
                    closed: false,
                },
                read_offset: 0,
                acknowledged: 0,
                forced_close: false,
                close_requested: false,
                close_returned: false,
                closes: Vec::new(),
            },
        );
        assert_eq!(
            resized["geometry"],
            json!({ "cols": 120, "rows": 40, "requestId": "rz" })
        );
        // Nothing is ever queued: a resize is applied before it is answered.
        assert_eq!(resized["control"], json!({ "active": null, "queued": [] }));
        let ack = resize_ack(
            9,
            &record,
            &ResizeAnswer {
                request: "rz".into(),
                accepted: true,
                applied: true,
                geometry: Geometry {
                    cols: 120,
                    rows: 40,
                },
                error: Value::Null,
                snapshot: resized.clone(),
            },
        );
        assert_eq!(ack["kind"], json!("terminal-resize-ack"));
        assert_eq!(ack["accepted"], json!(true));
        assert_eq!(ack["applied"], json!(true));
        assert_eq!(ack["cols"], json!(120));
        assert_eq!(ack["rows"], json!(40));
        let refusal = resize_ack(
            9,
            &record,
            &ResizeAnswer {
                request: "rz2".into(),
                accepted: false,
                applied: false,
                geometry: record.geometry,
                error: resize_refusal("STREAM_CLOSED"),
                snapshot: resized,
            },
        );
        assert_eq!(refusal["accepted"], json!(false));
        assert_eq!(refusal["applied"], json!(false));
        assert_eq!(refusal["error"]["code"], json!("STREAM_CLOSED"));
        assert_eq!(refusal["error"]["phase"], json!("running"));
        assert_eq!(refusal["cols"], json!(100));
    }

    #[test]
    fn the_interrupt_leaf_is_published_as_the_state_it_reached() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        for interrupt in ["not-requested", "pending", "written", "not-issued"] {
            let snapshot = state_snapshot(
                &record,
                "process-group",
                4242,
                &SnapshotState {
                    geometry: record.geometry,
                    geometry_request: "st".into(),
                    interrupt,
                    revision: 2,
                    input: InputState {
                        accepted: 0,
                        written: 0,
                        discarded: 0,
                        fence: None,
                        closed: false,
                    },
                    read_offset: 0,
                    acknowledged: 0,
                    forced_close: false,
                    close_requested: false,
                    close_returned: false,
                    closes: Vec::new(),
                },
            );
            assert_eq!(snapshot["interrupt"], json!(interrupt));
            // The interrupt never becomes a signal the worker claims to have sent.
            assert_eq!(snapshot["exit"], Value::Null);
        }
    }

    #[test]
    fn an_unfenced_close_names_the_scope_it_actually_closed() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        // A queued fence that has not settled must not report its direction.
        let snapshot = state_snapshot(
            &record,
            "process-group",
            4242,
            &SnapshotState {
                geometry: record.geometry,
                geometry_request: "st".into(),
                interrupt: "not-requested",
                revision: 2,
                input: InputState {
                    accepted: 4,
                    written: 4,
                    discarded: 0,
                    fence: Some((8, false)),
                    closed: false,
                },
                read_offset: 0,
                acknowledged: 0,
                forced_close: false,
                close_requested: false,
                close_returned: false,
                closes: vec![close_fact_value(
                    "rc",
                    Some("in"),
                    Some(8),
                    Some(8),
                    5_000,
                    Vec::new(),
                )],
            },
        );
        assert_eq!(snapshot["input"]["fence"]["fence"], json!("queued"));
        assert_eq!(snapshot["closes"][0]["closedDirections"], json!([]));
    }

    #[test]
    fn a_terminal_pipe_input_writes_to_the_master_and_fences_exactly() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "cat; printf tail"]);
        let opens =
            match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
                SpawnReply::Launched { opens, .. } => opens,
                SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
            };
        let input = reservations.terminals[0].record.input;
        // The empty queue's one initial credit travels with the spawn's opens;
        // after that only the proved-write delta of a still-open lane is due.
        let initial: Vec<&Value> = opens
            .iter()
            .filter(|open| open["kind"] == json!("credit"))
            .collect();
        assert_eq!(initial.len(), 1, "the lane granted its initial credit");
        assert_eq!(initial[0]["streamNumber"], json!(input));
        assert_eq!(initial[0]["direction"], json!("in"));
        assert!(
            initial[0]["bytes"].as_u64().unwrap_or(0) >= 5,
            "the initial credit covers the first frame"
        );
        let output = reservations.terminals[0].record.output;
        assert_eq!(
            reservations.accept_data(input, 0, b"hello"),
            Some(Ok(())),
            "the lane accepts its granted first frame"
        );
        assert_eq!(
            reservations.accept_data(input, 4, b"x"),
            Some(Err("STREAM_OFFSET_MISMATCH"))
        );
        let ack = reservations
            .close_stdin(
                9,
                &json!({
                    "requestId": "rc",
                    "operationId": "opt",
                    "reservationId": 1,
                    "streamNumber": input,
                    "direction": "in",
                    "finalOffset": 5,
                    "drainDeadlineNativeMs": 5_000,
                }),
            )
            .expect("terminal stdin close");
        assert_eq!(ack["kind"], json!("close-ack"));
        assert_eq!(ack["accepted"], json!(true));
        assert_eq!(ack["finalOffset"], json!(5));
        assert_eq!(
            ack["acceptedBytes"],
            ack["terminal"]["input"]["counters"]["accepted"]
        );
        assert_eq!(
            ack["writtenBytes"],
            ack["terminal"]["input"]["counters"]["written"]
        );
        assert_eq!(ack["fence"], ack["terminal"]["input"]["fence"]["fence"]);
        let mut answered = Vec::new();
        let mut written = 0;
        let mut states = Vec::new();
        for _ in 0..400 {
            let step = reservations.step(9).expect("step");
            for (stream, _, chunk) in &step.data {
                assert_eq!(*stream, output);
                answered.extend_from_slice(chunk);
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            states.extend(step.states);
            if let Some(terminal) = states.last().map(|state| &state["terminal"]) {
                if terminal["input"]["fence"]["fence"] == json!("applied") {
                    written = terminal["input"]["counters"]["written"]
                        .as_u64()
                        .expect("written");
                }
            }
            if answered.ends_with(b"tail") {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(written, 5, "every accepted input byte was written once");
        assert!(
            answered.windows(5).any(|window| window == b"hello"),
            "the child received the exact input bytes"
        );
        let last = states.last().expect("published state");
        assert_eq!(last["terminal"]["input"]["closed"], json!(true));
        assert_eq!(last["terminal"]["input"]["counters"]["discarded"], json!(0));
    }

    #[test]
    fn a_whole_close_forces_the_output_and_never_invents_an_exit() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "sleep 30"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let input = reservations.terminals[0].record.input;
        let output = reservations.terminals[0].record.output;
        assert_eq!(reservations.accept_data(input, 0, b"xy"), Some(Ok(())));
        reservations.step(9).expect("step");
        let close = |request: &str, direction: Value, number: u64, offset: Value| {
            json!({
                "requestId": request,
                "operationId": "opt",
                "reservationId": 1,
                "streamNumber": number,
                "direction": direction,
                "finalOffset": offset,
                "drainDeadlineNativeMs": 5_000,
            })
        };
        let out = match reservations
            .close_terminal(9, &close("rc2", json!("out"), output, json!(null)))
        {
            TerminalReply::Answer(ack) => ack,
            TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
        };
        assert_eq!(out["accepted"], json!(true));
        assert_eq!(out["terminal"]["console"]["closeRequested"], json!(false));
        assert_eq!(out["terminal"]["console"]["closeReturned"], json!(false));
        assert_eq!(
            out["terminal"]["output"]["end"]["kind"],
            json!("forced-close")
        );
        assert_eq!(out["terminal"]["output"]["closed"], json!(true));
        assert_eq!(out["terminal"]["exit"], Value::Null);
        let whole =
            match reservations.close_terminal(9, &close("rc3", json!(null), input, json!(2))) {
                TerminalReply::Answer(ack) => ack,
                TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
            };
        assert_eq!(whole["accepted"], json!(true));
        assert_eq!(whole["terminal"]["console"]["closeRequested"], json!(true));
        assert_eq!(whole["terminal"]["console"]["closeReturned"], json!(true));
        assert_eq!(
            whole["terminal"]["closes"]
                .as_array()
                .expect("closes")
                .len(),
            2
        );
        let whole_fact = &whole["terminal"]["closes"][1];
        assert_eq!(whole_fact["requestId"], json!("rc3"));
        assert_eq!(whole_fact["direction"], Value::Null);
        assert_eq!(whole_fact["requestedFinalOffset"], json!(2));
        assert_eq!(whole_fact["finalOffset"], json!(2));
        assert_eq!(whole_fact["closedDirections"], json!(["in", "out"]));
        assert_eq!(
            whole["terminal"]["input"]["fence"]["fence"],
            json!("applied")
        );
        // A close is not an exit: the raw exit still comes only from the child.
        assert_eq!(whole["terminal"]["exit"], Value::Null);
        assert_eq!(whole["terminal"]["decision"], Value::Null);
        let replay =
            match reservations.close_terminal(9, &close("rc3", json!(null), input, json!(2))) {
                TerminalReply::Answer(ack) => ack,
                TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
            };
        assert_eq!(replay["requestId"], json!("rc3"));
        assert_eq!(
            replay["terminal"]["closes"]
                .as_array()
                .expect("closes")
                .len(),
            2
        );
        let conflict =
            match reservations.close_terminal(9, &close("rc9", json!(null), input, json!(1))) {
                TerminalReply::Answer(ack) => ack,
                TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
            };
        assert_eq!(conflict["accepted"], json!(false));
        assert_eq!(conflict["error"]["code"], json!("REQUEST_CONFLICT"));
        assert!(matches!(
            reservations.close_terminal(9, &json!({"operationId": "other"})),
            TerminalReply::Unknown
        ));
    }

    #[test]
    fn a_resize_applies_the_kernel_geometry_and_answers_its_read_back() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "sleep 30"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let ack = match reservations.resize_terminal(
            9,
            &json!({
                "requestId": "rz",
                "operationId": "opt",
                "reservationId": 1,
                "cols": 120,
                "rows": 40,
            }),
        ) {
            TerminalReply::Answer(ack) => ack,
            TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
        };
        assert_eq!(ack["accepted"], json!(true));
        assert_eq!(ack["applied"], json!(true));
        assert_eq!(ack["cols"], json!(120));
        assert_eq!(ack["rows"], json!(40));
        assert_eq!(
            ack["terminal"]["geometry"],
            json!({ "cols": 120, "rows": 40, "requestId": "rz" })
        );
        assert_eq!(
            ack["terminal"]["control"],
            json!({ "active": null, "queued": [] })
        );
        let read = reservations.terminals[0]
            .master
            .as_ref()
            .expect("live master")
            .window_size()
            .expect("window size");
        assert_eq!((read.cols(), read.rows()), (120, 40));
        let foreign = match reservations.resize_terminal(
            9,
            &json!({
                "requestId": "rz2",
                "operationId": "opt",
                "reservationId": 9,
                "cols": 100,
                "rows": 30,
            }),
        ) {
            TerminalReply::Answer(ack) => ack,
            TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
        };
        assert_eq!(foreign["accepted"], json!(false));
        assert_eq!(foreign["error"]["code"], json!("REQUEST_CONFLICT"));
        assert_eq!(foreign["terminal"]["geometry"]["cols"], json!(120));
        let closed = match reservations.close_terminal(
            9,
            &json!({
                "requestId": "rc",
                "operationId": "opt",
                "reservationId": 1,
                "streamNumber": 3,
                "direction": null,
                "finalOffset": 0,
                "drainDeadlineNativeMs": 5_000,
            }),
        ) {
            TerminalReply::Answer(ack) => ack,
            TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
        };
        assert_eq!(closed["accepted"], json!(true));
        let after = match reservations.resize_terminal(
            9,
            &json!({
                "requestId": "rz3",
                "operationId": "opt",
                "reservationId": 1,
                "cols": 100,
                "rows": 30,
            }),
        ) {
            TerminalReply::Answer(ack) => ack,
            TerminalReply::Unknown => panic!("the terminal is owned by this worker"),
        };
        assert_eq!(after["accepted"], json!(false));
        assert_eq!(after["error"]["code"], json!("STREAM_CLOSED"));
    }

    #[test]
    fn a_due_deadline_publishes_its_fact_decides_and_terminates_the_group() {
        let deadline = monotonic_millis().expect("clock").saturating_add(150);
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "sleep 30"]);
        value["deadlineNativeMs"] = json!(deadline);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let mut fact = Value::Null;
        let mut decision = Value::Null;
        let mut exit_at_decision = Value::Null;
        for _ in 0..400 {
            let step = reservations.step(9).expect("step");
            if let Some(state) = step.states.last() {
                let terminal = &state["terminal"];
                if terminal["deadline"].is_object() {
                    fact = terminal["deadline"].clone();
                    decision = terminal["decision"].clone();
                    exit_at_decision = terminal["exit"].clone();
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(fact["deadlineNativeMs"], json!(deadline));
        let at = fact["atNativeMs"].as_u64().expect("deadline time");
        assert!(at >= deadline, "the deadline fact precedes the deadline");
        assert_eq!(decision["cause"], json!("deadline"));
        assert_eq!(decision["atNativeMs"], json!(at));
        assert_eq!(decision["error"], Value::Null);
        assert_eq!(
            exit_at_decision,
            Value::Null,
            "a deadline never fabricates an exit"
        );
        assert!(
            reservations.terminals[0].terminated,
            "the group was terminated"
        );
        // The group termination still ends the child, observed through its handle.
        let mut exit = Value::Null;
        for _ in 0..400 {
            let step = reservations.step(9).expect("step");
            if let Some(state) = step.states.last() {
                if state["terminal"]["exit"].is_object() {
                    exit = state["terminal"]["exit"].clone();
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(exit.is_object(), "the terminated child was never observed");
        assert_eq!(exit["certainty"], json!("proved"));
        assert_eq!(
            reservations.terminals[0]
                .decision
                .as_ref()
                .expect("decision")["cause"],
            json!("deadline")
        );
    }

    const INTERRUPT_FIXTURE_ENV: &str = "NODE_REPL_TEST_PTY_INTERRUPT_CHILD";
    const INTERRUPT_FIXTURE_READY: &str = "nrio-sigint-ready";

    fn run_interrupt_fixture_child() -> ! {
        use std::io::Write;

        // SAFETY: this dedicated subprocess runs only the fixture branch.
        // Restore and unblock SIGINT before it announces readiness.
        unsafe {
            assert_ne!(libc::signal(libc::SIGINT, libc::SIG_DFL), libc::SIG_ERR);
            let mut signals: libc::sigset_t = std::mem::zeroed();
            assert_eq!(libc::sigemptyset(&mut signals), 0);
            assert_eq!(libc::sigaddset(&mut signals, libc::SIGINT), 0);
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_UNBLOCK, &signals, std::ptr::null_mut()),
                0
            );
            assert_eq!(
                libc::tcgetpgrp(libc::STDIN_FILENO),
                libc::getpgrp(),
                "the dedicated child group must own the terminal foreground"
            );
        }
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{INTERRUPT_FIXTURE_READY}").expect("write terminal readiness");
        stdout.flush().expect("flush terminal readiness");
        drop(stdout);
        loop {
            std::thread::park();
        }
    }

    fn start_interrupt_fixture() -> (TerminalReservations, libc::id_t) {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        let (_, module) = module_path!()
            .split_once("::")
            .expect("test module in crate");
        value["executable"] = json!(std::env::current_exe().expect("worker test executable"));
        value["argv"] = json!([
            "--exact",
            format!("{module}::an_interrupt_writes_vintr_and_the_line_discipline_signals"),
            "--nocapture"
        ]);
        value["env"][INTERRUPT_FIXTURE_ENV] = json!("1");
        let pid =
            match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
                SpawnReply::Launched { ack, .. } => ack["terminal"]["launch"]["pid"]
                    .as_u64()
                    .and_then(|pid| libc::id_t::try_from(pid).ok())
                    .filter(|&pid| pid != 0)
                    .expect("the fixture has an owned launch PID"),
                SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
            };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut output = Vec::new();
        loop {
            let step = reservations.step(9).expect("readiness step");
            for (stream, _, chunk) in &step.data {
                output.extend_from_slice(chunk);
                reservations.acknowledge(*stream, chunk.len() as u64);
            }
            if output
                .windows(INTERRUPT_FIXTURE_READY.len())
                .any(|chunk| chunk == INTERRUPT_FIXTURE_READY.as_bytes())
            {
                return (reservations, pid);
            }
            let child = &reservations.terminals[0];
            assert!(
                child.exit.is_none() && std::time::Instant::now() < deadline,
                "PID {pid} never signalled readiness; output={output:?}, exit={:?}",
                child.exit
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    fn observe_fixture_interrupt(
        reservations: &mut TerminalReservations,
        pid: libc::id_t,
    ) -> Value {
        let child = &mut reservations.terminals[0];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while child.interrupt == "pending" && std::time::Instant::now() < deadline {
            child.write_interrupt();
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(
            child.interrupt, "written",
            "ready PID {pid} did not receive VINTR; cancel={:?}, force={:?}, exit={:?}",
            child.cancel_at, child.forced_at, child.exit
        );
        // Wait for the real exit without running the force tick or consuming
        // the status the worker must reap and publish in its next step.
        loop {
            // SAFETY: waitid writes to local siginfo storage and the test
            // observes its own child without consuming the exit status.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
                )
            };
            if result == 0 {
                let observed = unsafe { info.si_pid() };
                if observed != 0 {
                    assert_eq!(libc::id_t::try_from(observed).ok(), Some(pid));
                    break;
                }
            } else {
                let error = std::io::Error::last_os_error();
                assert_eq!(
                    error.kind(),
                    std::io::ErrorKind::Interrupted,
                    "waitid for PID {pid}: {error}"
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "ready PID {pid} did not exit; interrupt={}, cancel={:?}, force={:?}, exit={:?}",
                child.interrupt,
                child.cancel_at,
                child.forced_at,
                child.exit
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let step = reservations
            .step(9)
            .expect("reap and publish the interrupt exit");
        let terminal = &step.states.last().expect("published terminal state")["terminal"];
        let child = &reservations.terminals[0];
        let exit = &terminal["exit"];
        assert_eq!(
            exit["signal"],
            json!("SIGINT"),
            "ready PID {pid}; interrupt={}, cancel={:?}, force={:?}, exit={exit}",
            child.interrupt,
            child.cancel_at,
            child.forced_at
        );
        assert_eq!(exit["certainty"], json!("proved"), "{exit}");
        assert_eq!(child.forced_at, None, "escalation: {}", child.escalation());
        exit.clone()
    }

    #[test]
    fn a_cancel_interrupts_first_commits_cancelled_and_leaves_the_exit_to_the_child() {
        let (mut reservations, pid) = start_interrupt_fixture();
        let reply = reservations
            .cancel_terminal(9, "opt")
            .expect("the terminal answers its own cancel");
        assert_eq!(reply["kind"], json!("cancelled"));
        assert_eq!(reply["termination"], json!("requested"));
        assert_eq!(reply["certainty"], json!("uncertain"));
        let child = &reservations.terminals[0];
        assert_eq!(
            child.decision.as_ref().expect("decision")["cause"],
            json!("cancelled")
        );
        assert_eq!(
            child.decision.as_ref().expect("decision")["error"],
            Value::Null
        );
        assert_ne!(child.interrupt, "not-requested");
        assert_eq!(child.exit, None, "a cancel never fabricates an exit");
        assert!(child.cancel_at.is_some());
        let _ = observe_fixture_interrupt(&mut reservations, pid);
        assert_eq!(
            reservations.terminals[0]
                .decision
                .as_ref()
                .expect("decision")["cause"],
            json!("cancelled")
        );
        assert_eq!(
            reservations.terminals[0].input.facts().written,
            0,
            "the interrupt is not part of the input lane's written prefix"
        );
    }

    #[test]
    fn an_interrupt_writes_vintr_and_the_line_discipline_signals() {
        if std::env::var_os(INTERRUPT_FIXTURE_ENV).is_some() {
            run_interrupt_fixture_child();
        }
        let (mut reservations, pid) = start_interrupt_fixture();
        reservations.terminals[0].request_interrupt();
        assert_ne!(reservations.terminals[0].interrupt, "not-requested");
        let exit = observe_fixture_interrupt(&mut reservations, pid);
        assert_eq!(
            reservations.terminals[0].input.facts().written,
            0,
            "the interrupt is not part of the input lane's written prefix"
        );
        assert_eq!(exit["exitCode"], Value::Null);
        assert_eq!(exit["coreDump"], json!(false));
    }

    #[test]
    fn a_cleanup_answer_carries_the_snapshots_own_leaves() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        let mut state = launched_snapshot(&record, 4242, "process-group");
        state["cleanup"] = json!({
            "scope": "process-group",
            "termination": "requested",
            "jobEmptiness": "unknown",
            "pendingIo": "pending",
            "finalization": "pending",
            "certainty": "uncertain",
        });
        let query = cleanup_answer(9, &record, &state, None);
        assert_eq!(query["kind"], json!("cleanup"));
        assert_eq!(query["operationId"], json!("opt"));
        assert_eq!(query["found"], json!(true));
        assert!(query.get("requestId").is_none());
        assert_eq!(query["cleanup"], state["cleanup"]);
        assert_eq!(query["terminal"], state);
        let release = cleanup_answer(9, &record, &state, Some("rl"));
        assert_eq!(release["requestId"], json!("rl"));
        assert_eq!(release["cleanup"], query["cleanup"]);
        assert_eq!(release["terminal"], query["terminal"]);
    }

    #[test]
    fn a_terminal_record_reads_its_own_decision() {
        let record = TerminalRecord {
            operation: "opt".into(),
            request_id: "st".into(),
            reservation_id: 1,
            input: 3,
            output: 4,
            geometry: Geometry { cols: 80, rows: 24 },
            stdin: StdinMode::Pipe,
        };
        let running = launched_snapshot(&record, 4242, "process-group");
        assert!(
            terminal_record(9, &record, &running, &Value::Null).is_none(),
            "a running terminal publishes no record"
        );
        let failure = json!({
            "code": "NATIVE_ERROR",
            "phase": "running",
            "retryable": false,
            "message": "the child was lost",
        });
        let finished = finished_snapshot(
            &record,
            "process-group",
            2,
            4242,
            &TerminalEndFacts {
                read_offset: 12,
                at_native_ms: 1_200,
                exit: json!({
                    "exitCode": 0,
                    "signal": null,
                    "atNativeMs": 1200,
                    "certainty": "proved",
                }),
                decision: json!({ "cause": "failed", "atNativeMs": 1210, "error": failure }),
            },
        );
        let record_frame =
            terminal_record(9, &record, &finished, &Value::Null).expect("the record");
        assert_eq!(record_frame["kind"], json!("terminal-record"));
        assert_eq!(record_frame["reservationId"], json!(1));
        assert_eq!(record_frame["cause"], json!("failed"));
        assert_eq!(record_frame["error"], finished["decision"]["error"]);
        assert_eq!(record_frame["cleanup"], finished["cleanup"]);
        assert_eq!(record_frame["terminal"], finished);
    }

    #[test]
    fn a_release_answers_the_final_snapshot_and_stops_polling() {
        let (mut reservations, id) = reserved();
        let mut value = spawn_value(id, "opt", (80, 24), "pipe");
        value["argv"] = json!(["-c", "sleep 30"]);
        match reservations.spawn(9, "process-group", owner(), "inc", spawn_command(&value)) {
            SpawnReply::Launched { .. } => {}
            SpawnReply::Refused(ack) => panic!("spawn refused: {ack}"),
        }
        let query = reservations
            .cleanup_terminal(9, "opt")
            .expect("the terminal answers its own cleanup query");
        assert_eq!(query["kind"], json!("cleanup"));
        assert!(query.get("requestId").is_none());
        assert_eq!(query["cleanup"], query["terminal"]["cleanup"]);
        let answer = reservations
            .release_terminal(9, "opt", "rl")
            .expect("the terminal answers its own release");
        assert_eq!(answer["kind"], json!("cleanup"));
        assert_eq!(answer["requestId"], json!("rl"));
        assert_eq!(answer["found"], json!(true));
        assert_eq!(answer["cleanup"], answer["terminal"]["cleanup"]);
        assert_eq!(
            answer["terminal"]["cleanup"]["termination"],
            json!("requested"),
            "the release forced the group"
        );
        assert_eq!(
            answer["terminal"]["decision"],
            Value::Null,
            "a release is not a cancellation"
        );
        assert!(answer.get("escalation").is_none(), "nothing was cancelled");
        {
            let child = &reservations.terminals[0];
            assert!(child.master.is_none(), "the master descriptor is gone");
            assert!(child.terminated, "the group was terminated");
        }
        // The answer is retained only once its cleanup is final; until then the
        // terminal is still polled and a repeated release recomputes it.
        let mut answer = answer;
        let begun = std::time::Instant::now();
        while answer["cleanup"]["finalization"] != json!("complete")
            && begun.elapsed() < std::time::Duration::from_secs(10)
        {
            let _ = reservations.step(9).expect("step");
            std::thread::sleep(std::time::Duration::from_millis(5));
            answer = reservations
                .release_terminal(9, "opt", "rl")
                .expect("the recomputed release");
        }
        assert_eq!(answer["cleanup"]["finalization"], json!("complete"));
        assert_eq!(answer["cleanup"]["certainty"], json!("proved"));
        assert!(
            reservations.terminals[0].released.is_some(),
            "the final answer is retained for replay"
        );
        let step = reservations.step(9).expect("step");
        assert!(
            step.states.is_empty(),
            "a released terminal never publishes"
        );
        assert!(
            step.record.is_none(),
            "a released terminal publishes no record"
        );
        let replay = reservations
            .release_terminal(9, "opt", "rl2")
            .expect("the replay");
        assert_eq!(replay["requestId"], json!("rl2"));
        assert_eq!(replay["cleanup"], answer["cleanup"]);
        assert!(
            reservations.cleanup_terminal(9, "nope").is_none(),
            "an unowned operation keeps the byte cleanup answer"
        );
    }
    #[test]
    fn a_release_before_spawn_drops_the_reservation() {
        let (mut reservations, _id) = reserved();
        assert_eq!(reservations.entries.len(), 1);
        let answer = reservations
            .release_terminal(9, "opt", "rl")
            .expect("a reservation is released");
        assert_eq!(answer["kind"], json!("cleanup"));
        assert_eq!(answer["requestId"], json!("rl"));
        assert_eq!(answer["found"], json!(false));
        assert_eq!(answer["cleanup"], Value::Null);
        assert!(
            reservations.entries.is_empty(),
            "the released reservation is dropped"
        );
        assert!(
            reservations.release_terminal(9, "opt", "rl2").is_none(),
            "a second release has nothing to answer"
        );
    }
}
