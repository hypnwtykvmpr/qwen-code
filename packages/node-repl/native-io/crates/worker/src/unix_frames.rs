// SPDX-License-Identifier: Apache-2.0

//! Pure wire builders for the Unix worker, compiled on every target so the golden
//! fixture is checked wherever `cargo test` runs.
//!
//! Nothing here opens a descriptor, spawns a child, reads a clock or touches
//! `ownership_core::unix`. A platform value arrives as plain data and a time
//! arrives as the `atNativeMs` its caller observed.

#![cfg_attr(windows, allow(dead_code))]

use ownership_core::frame::Direction;
use ownership_core::{NATIVE_ARCH, NATIVE_TARGET};
use serde_json::{json, Value};

pub(crate) const TERMINAL_PROTOCOL: u64 = 1;

/// The output credit pair every accepted terminal reservation promises: one
/// borrowed batch plus the lane's producer window, below the 256 KiB data-frame
/// bound the broker enforces.
pub const TERMINAL_CREDIT: u64 = 65_536;

/// Mirrors the Windows reservation-table bound so a broker meets the same
/// capacity refusal on both platforms.
pub(crate) const MAX_TERMINAL_RESERVATIONS: usize = 256;

/// The exact-JSON integer ceiling stream numbers share with the Windows worker.
pub(crate) const MAX_STREAM_NUMBER: u64 = 9_007_199_254_740_991;

/// The initial pipe-input credit, before the first proved write. It is capped by
/// the spawn's `queuedBytesPerStream` so the broker can frame exactly the queue
/// it was promised.
pub(crate) const TERMINAL_INPUT_CREDIT: u64 = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Geometry {
    pub cols: u64,
    pub rows: u64,
}

impl Geometry {
    const DEFAULT: Self = Self { cols: 80, rows: 24 };

    pub(crate) fn parse(value: &Value) -> Option<Self> {
        match (value.get("cols"), value.get("rows")) {
            (None, None) => Some(Self::DEFAULT),
            (Some(cols), Some(rows)) => {
                let cols = cols.as_u64()?;
                let rows = rows.as_u64()?;
                if !(1..=1000).contains(&cols) || !(1..=1000).contains(&rows) {
                    return None;
                }
                Some(Self { cols, rows })
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StdinMode {
    Closed,
    Pipe,
    File,
}

impl StdinMode {
    pub(crate) fn parse(value: &Value) -> Option<Self> {
        match value.as_str() {
            Some("closed") => Some(Self::Closed),
            Some("pipe") => Some(Self::Pipe),
            Some("file") => Some(Self::File),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Pipe => "pipe",
            Self::File => "file",
        }
    }
}

/// The reserved terminal, kept whole for UT2's spawn and geometry work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TerminalReservation {
    pub(crate) id: u64,
    pub(crate) operation: String,
    pub(crate) input: u64,
    pub(crate) output: u64,
    pub(crate) geometry: Geometry,
    pub(crate) stdin: StdinMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Admit {
        geometry: Geometry,
        stdin: StdinMode,
    },
    Refuse {
        code: &'static str,
        message: &'static str,
    },
}

/// The parsed reservation the dispatcher carries into admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservePlan {
    pub request: String,
    pub operation: String,
    pub outcome: Outcome,
}

pub(crate) fn refuse(code: &'static str, message: &'static str) -> Outcome {
    Outcome::Refuse { code, message }
}

pub(crate) fn settings(terminal: &Value) -> Outcome {
    if terminal.get("version").and_then(Value::as_u64) != Some(TERMINAL_PROTOCOL) {
        return refuse("CAPABILITY_UNAVAILABLE", "terminalProtocol must be 1");
    }
    let Some(geometry) = Geometry::parse(terminal) else {
        return refuse(
            "ARGUMENT_INVALID",
            "terminal geometry must be two positive integers at most 1000",
        );
    };
    let Some(stdin) = terminal.get("stdin").and_then(StdinMode::parse) else {
        return refuse(
            "ARGUMENT_INVALID",
            "terminal stdin must be closed, pipe or file",
        );
    };
    Outcome::Admit { geometry, stdin }
}

/// Parses one `reserve` control record's terminal branch into a plan.
pub fn plan(value: &Value) -> ReservePlan {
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
    let outcome = if operation.is_empty() {
        refuse("ARGUMENT_INVALID", "operationId is required")
    } else if value.get("graph").is_some()
        || value.get("streams").is_some()
        || value.get("referenceBytes").and_then(Value::as_bool) == Some(true)
    {
        refuse(
            "ARGUMENT_INVALID",
            "a terminal reservation cannot mix graph, byte or reference mode",
        )
    } else {
        match value.get("terminal") {
            Some(terminal) => settings(terminal),
            None => refuse("ARGUMENT_INVALID", "terminal settings are required"),
        }
    };
    ReservePlan {
        request,
        operation,
        outcome,
    }
}

/// The accepted `reserve-ack`: envelope, negotiated protocol, the reservation id,
/// the geometry and two stream numbers equal to the request, and the credit pair.
#[allow(clippy::too_many_arguments)]
pub fn admission_ack(
    epoch: u64,
    worker_incarnation: &str,
    request: &str,
    operation: &str,
    reservation_id: u64,
    geometry: Geometry,
    input: u64,
    output: u64,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "reserve-ack",
        "requestId": request,
        "operationId": operation,
        "workerIncarnation": worker_incarnation,
        "terminalProtocol": TERMINAL_PROTOCOL,
        "reservationId": reservation_id,
        "terminal": {
            "cols": geometry.cols,
            "rows": geometry.rows,
            "streams": { "input": input, "output": output },
        },
        "outputCredit": {
            "producerBufferedBytes": TERMINAL_CREDIT,
            "maxBatchBytes": TERMINAL_CREDIT,
        },
    })
}

/// The refused `reserve-ack`: the same envelope, `accepted: false` and one
/// normalized admission error the broker can surface unchanged.
pub fn refusal_ack(
    epoch: u64,
    request: &str,
    operation: &str,
    code: &str,
    message: &str,
    retryable: bool,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "reserve-ack",
        "requestId": request,
        "operationId": operation,
        "accepted": false,
        "error": {
            "code": code,
            "phase": "admission",
            "message": message,
            "retryable": retryable,
            "certainty": "proved",
        },
    })
}

pub(crate) fn take_stream(next: &mut u64) -> Option<u64> {
    if *next >= MAX_STREAM_NUMBER {
        return None;
    }
    let number = *next;
    *next += 1;
    Some(number)
}

/// Two distinct numbers from the worker-wide counter, input first.
pub(crate) fn allocate_pair(next: &mut u64) -> Option<(u64, u64)> {
    let input = take_stream(next)?;
    let output = take_stream(next)?;
    Some((input, output))
}

/// Admits or refuses one reservation and answers with the exact ack payload.
/// `next_reservation` and `next_stream` are the worker-wide counters the
/// pipeline reservations already draw from.
pub fn reserve(
    entries: &mut Vec<TerminalReservation>,
    epoch: u64,
    worker_incarnation: &str,
    plan: ReservePlan,
    next_reservation: &mut u64,
    next_stream: &mut u64,
) -> Value {
    let ReservePlan {
        request,
        operation,
        outcome,
    } = plan;
    let (geometry, stdin) = match outcome {
        Outcome::Admit { geometry, stdin } => (geometry, stdin),
        Outcome::Refuse { code, message } => {
            return refusal_ack(epoch, &request, &operation, code, message, false);
        }
    };
    if entries.iter().any(|entry| entry.operation == operation) {
        return refusal_ack(
            epoch,
            &request,
            &operation,
            "REQUEST_CONFLICT",
            "the operation already holds a terminal reservation",
            false,
        );
    }
    if entries.len() >= MAX_TERMINAL_RESERVATIONS {
        return refusal_ack(
            epoch,
            &request,
            &operation,
            "CAPACITY_EXCEEDED",
            "the terminal reservation table is full",
            true,
        );
    }
    let Some((input, output)) = allocate_pair(next_stream) else {
        return refusal_ack(
            epoch,
            &request,
            &operation,
            "STREAM_NUMBER_EXHAUSTED",
            "the exact stream-number ceiling was reached",
            false,
        );
    };
    let reservation_id = *next_reservation;
    *next_reservation = next_reservation.saturating_add(1);
    let ack = admission_ack(
        epoch,
        worker_incarnation,
        &request,
        &operation,
        reservation_id,
        geometry,
        input,
        output,
    );
    entries.push(TerminalReservation {
        id: reservation_id,
        operation,
        input,
        output,
        geometry,
        stdin,
    });
    ack
}

/// The owner facts the OPEN frames carry and the spawn checks compare.
pub struct Owner<'a> {
    pub host: &'a str,
    pub broker: &'a str,
    pub session: &'a str,
    pub generation: u64,
}

pub(crate) fn launch_failure(code: &str, message: &str) -> Value {
    json!({
        "code": code,
        "phase": "launch",
        "message": message,
        "retryable": false,
        "certainty": "proved",
    })
}

/// The input facts one snapshot publishes. They are built from one lane read so
/// a snapshot can never mix two counter observations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InputFacts {
    pub(crate) accepted: u64,
    pub(crate) written: u64,
    pub(crate) discarded: u64,
    pub(crate) fence: Option<(u64, bool)>,
    pub(crate) closed: bool,
}

/// The five cleanup leaves one terminal publishes. The snapshot and every answer
/// that carries it are built from the same value, so the outer leaves can never
/// disagree with the snapshot's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TerminalCleanup {
    pub(crate) termination: &'static str,
    pub(crate) job_emptiness: &'static str,
    pub(crate) pending_io: &'static str,
    pub(crate) finalization: &'static str,
    pub(crate) certainty: &'static str,
}

impl Default for TerminalCleanup {
    fn default() -> Self {
        Self {
            termination: "not-requested",
            job_emptiness: "unknown",
            pending_io: "none",
            finalization: "pending",
            certainty: "uncertain",
        }
    }
}

pub(crate) struct SnapshotFacts<'a> {
    pub(crate) record: &'a TerminalRecord,
    pub(crate) scope: &'a str,
    pub(crate) revision: u64,
    pub(crate) state: &'static str,
    pub(crate) pid: Option<u64>,
    pub(crate) launch_error: Value,
    pub(crate) geometry: Option<Geometry>,
    pub(crate) geometry_request: &'a str,
    pub(crate) creation: &'static str,
    pub(crate) failure: Value,
    pub(crate) input: InputFacts,
    pub(crate) read_offset: u64,
    pub(crate) acknowledged: u64,
    pub(crate) end: Value,
    pub(crate) output_closed: bool,
    pub(crate) output_discarded: Value,
    pub(crate) close_requested: bool,
    pub(crate) close_returned: bool,
    pub(crate) closes: Vec<Value>,
    pub(crate) interrupt: &'static str,
    pub(crate) exit: Value,
    pub(crate) decision: Value,
    pub(crate) deadline: Value,
    pub(crate) cleanup: TerminalCleanup,
}

/// The single discarded suffix page the input counters justify: the bytes in
/// [written, accepted) that can never reach the child.
pub(crate) fn input_discard_page(record: &TerminalRecord, facts: &InputFacts) -> Value {
    if facts.discarded == 0 {
        return Value::Null;
    }
    json!({
        "streamNumber": record.input,
        "direction": "in",
        "ranges": [{
            "streamNumber": record.input,
            "direction": "in",
            "start": facts.written,
            "end": facts.accepted,
            "cause": "cancel-discard",
        }],
        "nextCursor": null,
        "truncated": false,
        "retainedRanges": 1,
    })
}

pub(crate) fn snapshot(facts: &SnapshotFacts<'_>) -> Value {
    let record = facts.record;
    json!({
        "version": 1,
        "revision": facts.revision,
        "streams": { "input": record.input, "output": record.output },
        "launch": { "state": facts.state, "pid": facts.pid, "error": facts.launch_error },
        "geometry": facts.geometry.map(|geometry| json!({
            "cols": geometry.cols,
            "rows": geometry.rows,
            "requestId": facts.geometry_request,
        })),
        "console": {
            "kind": "unix-pty",
            "creation": facts.creation,
            "closeRequested": facts.close_requested,
            "closeReturned": facts.close_returned,
        },
        "input": {
            "source": record.stdin.name(),
            "counters": {
                "accepted": facts.input.accepted,
                "written": facts.input.written,
                "discarded": facts.input.discarded,
                "peerRead": null,
                "retained": 0,
            },
            "fence": facts.input.fence.map(|(offset, applied)| json!({
                "finalOffset": offset,
                "fence": if applied { "applied" } else { "queued" },
            })),
            "closed": facts.input.closed,
            "discarded": input_discard_page(record, &facts.input),
        },
        "output": {
            "readOffset": facts.read_offset,
            "acknowledgedOffset": facts.acknowledged,
            "end": facts.end,
            "closed": facts.output_closed,
            "discarded": facts.output_discarded,
        },
        "control": { "active": null, "queued": [] },
        "closes": facts.closes,
        "interrupt": facts.interrupt,
        "decision": facts.decision,
        "failure": facts.failure,
        "exit": facts.exit,
        "deadline": facts.deadline,
        "cleanup": {
            "scope": facts.scope,
            "termination": facts.cleanup.termination,
            "jobEmptiness": facts.cleanup.job_emptiness,
            "pendingIo": facts.cleanup.pending_io,
            "finalization": facts.cleanup.finalization,
            "certainty": facts.cleanup.certainty,
        },
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn fresh_facts<'a>(
    record: &'a TerminalRecord,
    scope: &'a str,
    revision: u64,
    state: &'static str,
    pid: Option<u64>,
    launch_error: Value,
    geometry: Option<Geometry>,
    creation: &'static str,
    failure: Value,
) -> SnapshotFacts<'a> {
    SnapshotFacts {
        record,
        scope,
        revision,
        state,
        pid,
        launch_error,
        geometry,
        geometry_request: &record.request_id,
        creation,
        failure,
        input: InputFacts {
            accepted: 0,
            written: 0,
            discarded: 0,
            fence: None,
            closed: record.stdin == StdinMode::Closed,
        },
        read_offset: 0,
        acknowledged: 0,
        end: Value::Null,
        output_closed: false,
        output_discarded: Value::Null,
        close_requested: false,
        close_returned: false,
        closes: Vec::new(),
        interrupt: "not-requested",
        exit: Value::Null,
        decision: Value::Null,
        deadline: Value::Null,
        cleanup: TerminalCleanup::default(),
    }
}

pub fn launched_snapshot(record: &TerminalRecord, pid: u64, scope: &str) -> Value {
    snapshot(&fresh_facts(
        record,
        scope,
        1,
        "launched",
        Some(pid),
        Value::Null,
        Some(record.geometry),
        "created",
        Value::Null,
    ))
}

pub fn failed_snapshot(
    record: &TerminalRecord,
    creation: &'static str,
    geometry: Option<Geometry>,
    error: Value,
    scope: &str,
) -> Value {
    snapshot(&fresh_facts(
        record,
        scope,
        1,
        "failed",
        None,
        error,
        geometry,
        creation,
        Value::Null,
    ))
}

pub fn refusal_snapshot(record: &TerminalRecord, code: &str, message: &str, scope: &str) -> Value {
    snapshot(&fresh_facts(
        record,
        scope,
        1,
        "not-launched",
        None,
        Value::Null,
        None,
        "not-started",
        launch_failure(code, message),
    ))
}

/// The published output end and child end of one finished terminal.
pub struct TerminalEndFacts {
    pub read_offset: u64,
    pub at_native_ms: u64,
    pub exit: Value,
    pub decision: Value,
}

/// The snapshot a finished terminal publishes: the observed output frontier, the
/// EOF end, the owned child's exit and the committed decision.
pub fn finished_snapshot(
    record: &TerminalRecord,
    scope: &str,
    revision: u64,
    pid: u64,
    facts: &TerminalEndFacts,
) -> Value {
    let mut value = fresh_facts(
        record,
        scope,
        revision,
        "launched",
        Some(pid),
        Value::Null,
        Some(record.geometry),
        "created",
        Value::Null,
    );
    value.read_offset = facts.read_offset;
    value.acknowledged = facts.read_offset;
    value.end = json!({
        "kind": "eof",
        "finalOffset": facts.read_offset,
        "atNativeMs": facts.at_native_ms,
    });
    value.output_closed = true;
    value.exit = facts.exit.clone();
    value.decision = facts.decision.clone();
    snapshot(&value)
}

/// The input facts one caller supplies for a pure snapshot: the same five facts
/// the live lane publishes, without a descriptor behind them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputState {
    pub accepted: u64,
    pub written: u64,
    pub discarded: u64,
    /// The retained fence offset and whether it has been applied.
    pub fence: Option<(u64, bool)>,
    pub closed: bool,
}

/// A launched snapshot carrying exactly these input facts; everything else is
/// the revision-1 launched state.
pub fn input_snapshot(
    record: &TerminalRecord,
    scope: &str,
    revision: u64,
    pid: u64,
    input: InputState,
) -> Value {
    let mut value = fresh_facts(
        record,
        scope,
        revision,
        "launched",
        Some(pid),
        Value::Null,
        Some(record.geometry),
        "created",
        Value::Null,
    );
    value.input = InputFacts {
        accepted: input.accepted,
        written: input.written,
        discarded: input.discarded,
        fence: input.fence,
        closed: input.closed,
    };
    snapshot(&value)
}

pub fn terminal_state(
    epoch: u64,
    record: &TerminalRecord,
    snapshot: Value,
    escalation: &Value,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "terminal-state",
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "terminal": snapshot,
        "escalation": escalation,
    })
}

pub fn end_frame(
    epoch: u64,
    record: &TerminalRecord,
    read_offset: u64,
    at_native_ms: u64,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "eof",
        "operationId": &record.operation,
        "streamNumber": record.output,
        "direction": "out",
        "fact": {
            "kind": "eof",
            "finalOffset": read_offset,
            "atNativeMs": at_native_ms,
        },
    })
}

pub fn spawn_ack(epoch: u64, record: &TerminalRecord, pid: u64, scope: &str) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "spawn-terminal-ack",
        "requestId": &record.request_id,
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "accepted": true,
        "error": null,
        "terminal": launched_snapshot(record, pid, scope),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_failure_ack(
    epoch: u64,
    record: &TerminalRecord,
    creation: &'static str,
    geometry: Option<Geometry>,
    code: &str,
    message: &str,
    scope: &str,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "spawn-terminal-ack",
        "requestId": &record.request_id,
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "accepted": false,
        "error": launch_failure(code, message),
        "terminal": failed_snapshot(record, creation, geometry, launch_failure(code, message), scope),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_refusal_ack(
    epoch: u64,
    request: &str,
    operation: &str,
    reservation_id: Option<u64>,
    record: Option<&TerminalRecord>,
    scope: &str,
    code: &str,
    message: &str,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "spawn-terminal-ack",
        "requestId": request,
        "operationId": operation,
        "reservationId": reservation_id,
        "accepted": false,
        "error": launch_failure(code, message),
        "terminal": match record {
            Some(record) => refusal_snapshot(record, code, message, scope),
            None => Value::Null,
        },
    })
}

/// The credit grant the broker's input lane consumes; the same shape the pipes
/// path sends on its inbound streams.
pub fn input_credit(epoch: u64, number: u64, bytes: u64) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "credit",
        "streamNumber": number,
        "direction": "in",
        "bytes": bytes,
    })
}

pub fn terminal_open(
    epoch: u64,
    number: u64,
    operation: &str,
    kind: &str,
    direction: Direction,
    owner: &Owner<'_>,
    worker_incarnation: &str,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "open",
        "streamNumber": number,
        "operationId": operation,
        "endpointId": null,
        "direction": if direction == Direction::In { "in" } else { "out" },
        "media": "terminal",
        "owner": {
            "hostId": owner.host,
            "brokerInstance": owner.broker,
            "sessionId": owner.session,
            "generation": owner.generation,
        },
        "workerIncarnation": worker_incarnation,
        "kindName": kind,
        "halfClose": "unsupported",
        "finalOffset": null,
    })
}

/// The refusal error a terminal close answers with. The snapshot keeps its real
/// prior fence; only this reply carries the error.
pub fn close_refusal(code: &'static str) -> Value {
    let message = match code {
        "REQUEST_CONFLICT" => "the close request conflicts with retained input ownership",
        "STREAM_OFFSET_MISMATCH" => "the close fence conflicts with the retained input fence",
        "STREAM_CLOSED" => "the terminal input is already closed",
        _ => "the terminal input close was refused",
    };
    json!({
        "code": code,
        "phase": "close",
        "retryable": false,
        "message": message,
        "certainty": "proved",
    })
}

/// The facts one `close-ack` answers with. Counter values are copied from the
/// snapshot it carries, so the answer and the snapshot can never disagree.
pub struct StdinClose {
    pub request: String,
    pub final_offset: u64,
    pub accepted: bool,
    pub error: Value,
    pub fence: Value,
    pub snapshot: Value,
}

pub fn stdin_close_ack(epoch: u64, record: &TerminalRecord, close: &StdinClose) -> Value {
    let counters = &close.snapshot["input"]["counters"];
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "close-ack",
        "requestId": &close.request,
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "streamNumber": record.input,
        "direction": "in",
        "finalOffset": close.final_offset,
        "accepted": close.accepted,
        "error": close.error,
        "acceptedBytes": counters["accepted"],
        "writtenBytes": counters["written"],
        "discardedBytes": counters["discarded"],
        "fence": close.fence,
        "terminal": close.snapshot,
    })
}

/// The wire form of one retained close fact. The live path and the golden render
/// both build it here, so the published fact and the fixture cannot drift.
pub fn close_fact_value(
    request: &str,
    direction: Option<&str>,
    requested_final: Option<u64>,
    final_offset: Option<u64>,
    deadline: u64,
    closed: Vec<&'static str>,
) -> Value {
    json!({
        "requestId": request,
        "direction": direction,
        "requestedFinalOffset": requested_final,
        "finalOffset": final_offset,
        "drainDeadlineNativeMs": deadline,
        "closedDirections": closed,
        "error": Value::Null,
    })
}

/// The leaves one caller supplies for a pure snapshot: the same facts the live
/// child publishes, without a descriptor behind them.
pub struct SnapshotState {
    pub revision: u64,
    pub input: InputState,
    pub read_offset: u64,
    pub acknowledged: u64,
    pub forced_close: bool,
    pub close_requested: bool,
    pub close_returned: bool,
    pub closes: Vec<Value>,
    pub geometry: Geometry,
    pub geometry_request: String,
    pub interrupt: &'static str,
}

/// A launched snapshot carrying exactly these facts.
pub fn state_snapshot(
    record: &TerminalRecord,
    scope: &str,
    pid: u64,
    state: &SnapshotState,
) -> Value {
    let mut value = fresh_facts(
        record,
        scope,
        state.revision,
        "launched",
        Some(pid),
        Value::Null,
        Some(state.geometry),
        "created",
        Value::Null,
    );
    value.geometry_request = &state.geometry_request;
    value.interrupt = state.interrupt;
    value.input = InputFacts {
        accepted: state.input.accepted,
        written: state.input.written,
        discarded: state.input.discarded,
        fence: state.input.fence,
        closed: state.input.closed,
    };
    value.read_offset = state.read_offset;
    value.acknowledged = state.acknowledged;
    value.output_closed = state.forced_close;
    if state.forced_close {
        value.end = json!({
            "kind": "forced-close",
            "observedOffset": state.read_offset,
            "cause": "cancel-discard",
        });
        if state.acknowledged < state.read_offset {
            value.output_discarded = json!({
                "streamNumber": record.output,
                "direction": "out",
                "ranges": [{
                    "streamNumber": record.output,
                    "direction": "out",
                    "start": state.acknowledged,
                    "end": state.read_offset,
                    "cause": "cancel-discard",
                }],
                "nextCursor": null,
                "truncated": false,
                "retainedRanges": 1,
            });
        }
    }
    value.close_requested = state.close_requested;
    value.close_returned = state.close_returned;
    value.closes = state.closes.clone();
    snapshot(&value)
}

/// The facts one `terminal-close-ack` answers with. The snapshot it carries is
/// the live one, so the retained close fact and the console leaves agree.
pub struct CloseAnswer {
    pub request: String,
    pub accepted: bool,
    pub error: Value,
    pub snapshot: Value,
}

pub fn close_ack(epoch: u64, record: &TerminalRecord, answer: &CloseAnswer) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "terminal-close-ack",
        "requestId": &answer.request,
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "accepted": answer.accepted,
        "error": answer.error,
        "terminal": answer.snapshot,
    })
}

/// The answer to one terminal close. `Unknown` carries no snapshot: a terminal
/// this worker does not own cannot be described, so the body answers with an
/// error frame instead of a fabricated one.
pub enum TerminalReply {
    Answer(Value),
    Unknown,
}

/// The refusal error one resize answers with. The snapshot keeps the geometry the
/// worker last applied; only this reply carries the error.
pub fn resize_refusal(code: &'static str) -> Value {
    let message = match code {
        "STREAM_CLOSED" => "the terminal is closing or has no console",
        "ARGUMENT_INVALID" => "the resize geometry is out of range",
        "REQUEST_CONFLICT" => "the resize names another terminal",
        _ => "the terminal resize was refused",
    };
    json!({
        "code": code,
        "phase": "running",
        "retryable": false,
        "message": message,
        "certainty": "proved",
    })
}

/// The facts one `terminal-resize-ack` answers with: the read-back geometry, the
/// applied flag and the live snapshot.
pub struct ResizeAnswer {
    pub request: String,
    pub accepted: bool,
    pub applied: bool,
    pub geometry: Geometry,
    pub error: Value,
    pub snapshot: Value,
}

pub fn resize_ack(epoch: u64, record: &TerminalRecord, answer: &ResizeAnswer) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "terminal-resize-ack",
        "requestId": &answer.request,
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "accepted": answer.accepted,
        "applied": answer.applied,
        "cols": answer.geometry.cols,
        "rows": answer.geometry.rows,
        "error": answer.error,
        "terminal": answer.snapshot,
    })
}

/// One terminal cleanup answer: the snapshot's own five leaves, so the outer
/// cleanup and the embedded snapshot always agree. A release answer is the same
/// frame carrying its `requestId`, because the broker resolves a release waiter
/// only on a `cleanup` frame.
pub fn cleanup_answer(
    epoch: u64,
    record: &TerminalRecord,
    snapshot: &Value,
    request: Option<&str>,
) -> Value {
    let mut answer = json!({
        "v": 1,
        "epoch": epoch,
        "kind": "cleanup",
        "operationId": &record.operation,
        "found": true,
        "cleanup": snapshot.get("cleanup").cloned().unwrap_or(Value::Null),
        "terminal": snapshot,
    });
    if let Some(request) = request {
        answer["requestId"] = json!(request);
    }
    answer
}

/// The one `terminal-record` a finished terminal publishes: its live snapshot
/// plus the cause and error that snapshot's own decision carries.
pub fn terminal_record(
    epoch: u64,
    record: &TerminalRecord,
    snapshot: &Value,
    escalation: &Value,
) -> Option<Value> {
    let decision = snapshot.get("decision")?;
    let cause = decision.get("cause")?.as_str()?;
    Some(json!({
        "v": 1,
        "epoch": epoch,
        "kind": "terminal-record",
        "operationId": &record.operation,
        "reservationId": record.reservation_id,
        "cause": cause,
        "cleanup": snapshot.get("cleanup").cloned().unwrap_or(Value::Null),
        "terminal": snapshot,
        "escalation": escalation,
        "error": decision.get("error").cloned().unwrap_or(Value::Null),
    }))
}

/// The launched terminal's fixed facts. The pty master and the child handle live
/// beside them in `TerminalChild`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRecord {
    pub operation: String,
    pub request_id: String,
    pub reservation_id: u64,
    pub input: u64,
    pub output: u64,
    pub geometry: Geometry,
    pub stdin: StdinMode,
}

/// A raw child exit as plain data, so the builders stay free of platform types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StageExit {
    Exited { code: i32 },
    Signaled { signal: String, core_dumped: bool },
}

/// A byte-operation exit as plain data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ByteExit {
    Exited { code: i32 },
    Signaled { signal: String, core_dumped: bool },
}

/// The one `kind: exit` frame shape the Windows worker also emits: top-level
/// `exitCode`, `signal` and `coreDump` (main.rs:3355-3361,
/// pipeline_service.rs:4117-4125).
pub(crate) fn byte_exit_frame(operation: &str, exit: ByteExit, at_native_ms: u64) -> Value {
    match exit {
        ByteExit::Exited { code } => json!({
            "v": 1,
            "kind": "exit",
            "operationId": operation,
            "exitCode": code,
            "signal": null,
            "coreDump": false,
            "atNativeMs": at_native_ms,
        }),
        ByteExit::Signaled {
            signal,
            core_dumped,
        } => json!({
            "v": 1,
            "kind": "exit",
            "operationId": operation,
            "exitCode": null,
            "signal": signal,
            "coreDump": core_dumped,
            "atNativeMs": at_native_ms,
        }),
    }
}

pub(crate) const PIPE_TRANSPORT: &str = "native-pipe";

pub(crate) struct Config {
    pub(crate) host_id: String,
    pub(crate) broker_instance: String,
    pub(crate) session_id: String,
    pub(crate) generation: u64,
    pub(crate) worker_incarnation: String,
    pub(crate) incarnation_epoch: u64,
    pub(crate) nonce: Option<String>,
    pub(crate) outer_scope: OuterScope,
}

/// The placement the launcher actually gave this worker. The worker never infers
/// its own outer containment: a delegated host can still put it in a process
/// group, and claiming a cgroup it cannot observe would be a false cleanup
/// promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OuterScope {
    ProcessGroup,
    Cgroup,
}

impl OuterScope {
    /// Missing, empty and unknown values are the process-group floor. Only the
    /// exact word `cgroup` asks for the cgroup surface.
    pub(crate) fn parse(value: Option<&str>) -> Self {
        match value {
            Some("cgroup") => OuterScope::Cgroup,
            _ => OuterScope::ProcessGroup,
        }
    }
}

/// Whether this artifact serves terminal v1: the POSIX PTY path with a
/// controlling terminal, session and foreground group that platforms.md
/// requires on macOS and Linux.
pub(crate) const TERMINAL_SERVED: bool = cfg!(any(target_os = "linux", target_os = "macos"));

/// The sentence an artifact that does not serve terminal v1 carries, so the
/// broker can say why a platform has no terminal surface.
pub(crate) const TERMINAL_UNSERVED_DETAIL: &str =
    "terminal v1 is not served by this artifact; the protocol is served on Linux and macOS only";

/// The cleanup promise the worker can keep. `process-group` is the floor on
/// every Unix target; `cgroup` is claimed only when delegation exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CleanupKind {
    ProcessGroup,
    Cgroup,
}

impl CleanupKind {
    pub(crate) fn scope(self) -> &'static str {
        match self {
            CleanupKind::ProcessGroup => "process-group",
            CleanupKind::Cgroup => "cgroup",
        }
    }

    pub(crate) fn certainty(self) -> &'static str {
        match self {
            CleanupKind::ProcessGroup => "uncertain",
            CleanupKind::Cgroup => "supported",
        }
    }
}

/// The capability sentence every hello carries, before any degradation note.
pub(crate) const CAPABILITY_DETAIL: &str = "duplex local and unix-socket endpoints, one-way FIFO endpoints, and strict or managed-consumer linear pipelines with per-stage stderr, a graph deadline, independent stage deadlines and worker-owned relay edges";

pub(crate) fn hello_payload(
    config: &Config,
    kind: CleanupKind,
    degraded: Option<&str>,
    terminal_served: bool,
) -> Result<Vec<u8>, String> {
    // The worker's stderr is /dev/null, so a degradation is recorded where the
    // broker can read it: the hello's own capability sentence.
    let mut detail = match degraded {
        Some(reason) => format!("{CAPABILITY_DETAIL}; {reason}"),
        None => CAPABILITY_DETAIL.to_string(),
    };
    if !terminal_served {
        detail.push_str("; ");
        detail.push_str(TERMINAL_UNSERVED_DETAIL);
    }
    let value = json!({
        "kind": "worker-hello",
        "protocolVersion": "1.0",
        "hostId": config.host_id,
        "brokerInstance": config.broker_instance,
        "sessionId": config.session_id,
        "generation": config.generation,
        "workerIncarnation": config.worker_incarnation,
        "incarnationEpoch": config.incarnation_epoch,
        "nonce": config.nonce,
        "platform": { "os": NATIVE_TARGET, "arch": NATIVE_ARCH, "osBuild": "" },
        "capabilities": {
            "terminal": terminal_served,
            "userPipes": true,
            "oneWayPipes": true,
            "pipelines": true,
            "diagnostics": false,
            "detail": detail
        },
        "limits": {},
        "cleanup": {
            "scope": kind.scope(),
            "certainty": kind.certainty(),
            "jobEmptiness": "unknown"
        },
        "build": {
            "version": ownership_core::BUILD_VERSION,
            "targetTriple": ownership_core::TARGET_TRIPLE
        }
    });
    serde_json::to_vec(&value).map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReservedStage {
    pub(crate) stdin: Option<u64>,
    pub(crate) stdout: u64,
    pub(crate) stderr: u64,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn pipeline_open(
    epoch: u64,
    number: u64,
    operation: &str,
    kind: &str,
    direction: Direction,
    owner: (&str, &str, &str, u64),
    incarnation: &str,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "open",
        "streamNumber": number,
        "operationId": operation,
        "endpointId": null,
        "direction": if direction == Direction::In { "in" } else { "out" },
        "media": "bytes",
        "owner": {
            "hostId": owner.0,
            "brokerInstance": owner.1,
            "sessionId": owner.2,
            "generation": owner.3,
        },
        "workerIncarnation": incarnation,
        "kindName": kind,
        "halfClose": "unsupported",
        "finalOffset": null,
    })
}

/// Builds the spawn acknowledgement rows from the launch facts. `pid` stays
/// null because this worker reports the process through its own exit facts,
/// not through the launch reply.
pub(crate) fn pipeline_spawn_rows(
    stage_count: usize,
    launched: &[usize],
    failed: Option<usize>,
    _not_launched: &[usize],
    message: &str,
) -> Value {
    let rows: Vec<Value> = (0..stage_count)
        .map(|index| {
            let launched = launched.contains(&index);
            let failed = failed == Some(index);
            json!({
                "index": index,
                "state": if launched {
                    "launched"
                } else if failed {
                    "failed"
                } else {
                    "not-launched"
                },
                "pid": null,
                "error": if failed {
                    json!({
                        "code": "NATIVE_ERROR",
                        "phase": "launch",
                        "message": message,
                        "retryable": false,
                    })
                } else {
                    Value::Null
                },
            })
        })
        .collect();
    Value::Array(rows)
}

/// The maxBatchBytes/producerBufferedBytes pair every accepted stream uses.
pub(crate) const PIPELINE_CREDIT: u64 = 65_536;

#[allow(clippy::too_many_arguments)]
pub(crate) fn reserve_ack(
    epoch: u64,
    reservation_id: u64,
    worker_incarnation: &str,
    request: &str,
    operation: &str,
    stages: &[ReservedStage],
    graph_stdin: Option<u64>,
    consumer_relay: bool,
) -> Value {
    let graph: Vec<Value> = stages
        .iter()
        .enumerate()
        .map(|(index, stage)| {
            json!({
                "index": index,
                "stdin": stage.stdin,
                "stdout": stage.stdout,
                "stderr": stage.stderr,
            })
        })
        .collect();
    let stderr_credit: Vec<Value> = stages
        .iter()
        .enumerate()
        .map(|(index, _)| {
            json!({
                "stageIndex": index,
                "producerBufferedBytes": PIPELINE_CREDIT,
                "maxBatchBytes": PIPELINE_CREDIT,
            })
        })
        .collect();
    let mut ack = json!({
        "v": 1,
        "epoch": epoch,
        "kind": "reserve-ack",
        "requestId": request,
        "reservationId": reservation_id,
        "operationId": operation,
        "workerIncarnation": worker_incarnation,
        "graph": { "kind": "pipeline", "stages": graph },
        "streams": {
            "stdin": graph_stdin,
            "stdout": stages.last().map(|stage| stage.stdout),
            "stderr": stages.first().map(|stage| stage.stderr),
        },
        "outputCredit": {
            "stdout": {
                "producerBufferedBytes": PIPELINE_CREDIT,
                "maxBatchBytes": PIPELINE_CREDIT,
            },
            "stderr": stderr_credit,
        },
        // Stage caps are negotiated here, before any spawn row carries one.
        "pipelineStageDeadlines": 1,
    });
    // Consumer completion is negotiated only for a consumer graph.
    if consumer_relay {
        ack["pipelineConsumerRelay"] = json!(1);
    }
    ack
}

pub(crate) fn pipe_ack(epoch: u64, kind: &str, request: &str, endpoint: &str) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": format!("{kind}-ack"),
        "transport": PIPE_TRANSPORT,
        "requestId": request,
        "endpointId": endpoint,
    })
}

/// The answer a one-way open gives: its single direction, the resolved form
/// (api.md:422), and the listener identity the request named.
#[allow(clippy::too_many_arguments)]
pub(crate) fn one_way_ack(
    epoch: u64,
    kind: &str,
    request: &str,
    endpoint: &str,
    number: u64,
    peer: Value,
    listener_id: Option<&str>,
    path: &std::path::Path,
    read: bool,
) -> Value {
    let direction = if read { "read" } else { "write" };
    let mut ack = pipe_ack(epoch, kind, request, endpoint);
    ack["accepted"] = json!(true);
    ack["streamNumber"] = json!(number);
    ack["peer"] = peer;
    if let Some(listener_id) = listener_id {
        ack["listenerId"] = json!(listener_id);
    }
    ack["direction"] = json!(direction);
    ack["resolved"] = json!({
        "kind": "fifo",
        "path": path.display().to_string(),
        "direction": direction,
    });
    ack
}

/// An endpoint OPEN. The broker binds it only when it names the reserving
/// owner and this worker's incarnation, exactly as a pipeline OPEN does.
pub(crate) fn pipe_open(
    epoch: u64,
    number: u64,
    endpoint: &str,
    direction: Direction,
    owner: (&str, &str, &str, u64),
    incarnation: &str,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "open",
        "streamNumber": number,
        "operationId": null,
        "endpointId": endpoint,
        "direction": if direction == Direction::In { "in" } else { "out" },
        "media": "bytes",
        "owner": {
            "hostId": owner.0,
            "brokerInstance": owner.1,
            "sessionId": owner.2,
            "generation": owner.3,
        },
        "workerIncarnation": incarnation,
        "kindName": if direction == Direction::In { "endpoint-sink" } else { "endpoint-source" },
        "halfClose": "unsupported",
        "finalOffset": null,
    })
}

pub(crate) fn stage_exit_payload(
    epoch: u64,
    operation: &str,
    index: usize,
    fact: StageExit,
    terminated: bool,
    timed_out: bool,
    at_native_ms: u64,
) -> Value {
    let (exit_code, signal, core_dump) = match fact {
        StageExit::Exited { code } => (json!(code), Value::Null, json!(false)),
        StageExit::Signaled {
            signal,
            core_dumped,
        } => (Value::Null, json!(signal), json!(core_dumped)),
    };
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "stage-exit",
        "operationId": operation,
        "stageIndex": index,
        "exitCode": exit_code,
        "signal": signal,
        "coreDump": core_dump,
        "atNativeMs": at_native_ms,
        "certainty": "proved",
        "terminated": terminated,
        "timedOut": timed_out,
    })
}

// ---------------------------------------------------------------------------
// Deadline extension (`extend-deadline`)
// ---------------------------------------------------------------------------

/// The Windows one-process extension rule (main.rs
/// `one_process_extension_accepted`): only a later bound, within the exact-JSON
/// ceiling, before the current bound elapsed and before the operation settled.
pub(crate) fn extension_accepted(stored: u64, now: u64, requested: u64, settled: bool) -> bool {
    !settled && now < stored && requested > stored && requested <= MAX_STREAM_NUMBER
}

/// The `deadline-ack`, shaped as the Windows worker's (main.rs `deadline_ack`):
/// it always carries the request it settles, and a graph names its effective
/// bound and the stage caps that limit it.
pub(crate) fn deadline_ack(
    epoch: u64,
    request_id: &str,
    operation: &str,
    accepted: bool,
    native_deadline_ms: u64,
    effective: Option<(u64, &[usize])>,
) -> Value {
    let mut ack = json!({
        "v": 1,
        "epoch": epoch,
        "kind": "deadline-ack",
        "requestId": request_id,
        "operationId": operation,
        "accepted": accepted,
        "nativeDeadlineMs": native_deadline_ms,
    });
    if let Some((effective_ms, limiting)) = effective {
        ack["effectiveDeadlineNativeMs"] = json!(effective_ms);
        ack["limitingStageIndices"] = json!(limiting);
    }
    ack
}

/// One deadline decision frame. A graph decision carries no stage indices; a
/// stage decision names its exact tied unfinished set, sorted by index.
pub(crate) fn deadline_status(
    epoch: u64,
    operation: &str,
    source: &str,
    stage_indices: &[usize],
    deadline_native_ms: u64,
    at_native_ms: u64,
) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "deadline",
        "operationId": operation,
        "source": source,
        "stageIndices": stage_indices,
        "deadlineNativeMs": deadline_native_ms,
        "atNativeMs": at_native_ms,
    })
}

// ---------------------------------------------------------------------------
// Endpoint identity bindings (`endpoint-open` / `endpoint-release`)
// ---------------------------------------------------------------------------

/// Mirrors the Windows binding-table bound (main.rs `MAX_ENDPOINT_BINDINGS`).
pub(crate) const MAX_ENDPOINT_BINDINGS: usize = 256;

/// The ordered direction set of one endpoint binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndpointDirections {
    pub out: bool,
    pub sink: bool,
}

impl EndpointDirections {
    /// A non-empty set of `out` and `in`, each at most once.
    pub(crate) fn parse(values: &[Value]) -> Option<Self> {
        let mut directions = Self {
            out: false,
            sink: false,
        };
        for value in values {
            match value.as_str()? {
                "out" if !directions.out => directions.out = true,
                "in" if !directions.sink => directions.sink = true,
                _ => return None,
            }
        }
        (directions.out || directions.sink).then_some(directions)
    }

    /// The OPEN directions, `out` first, as the Windows worker sends them.
    pub(crate) fn directions(self) -> Vec<Direction> {
        let mut directions = Vec::with_capacity(2);
        if self.out {
            directions.push(Direction::Out);
        }
        if self.sink {
            directions.push(Direction::In);
        }
        directions
    }
}

/// One endpoint identity bound to one stream number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EndpointBinding {
    pub endpoint_id: String,
    pub directions: EndpointDirections,
    pub number: u64,
}

/// A validated `endpoint-open` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EndpointRequest {
    pub request_id: String,
    pub endpoint_id: String,
    pub directions: EndpointDirections,
}

fn bounded_identity(value: Option<&Value>) -> Option<String> {
    let text = value?.as_str()?;
    if text.is_empty() || text.len() > 256 || text.contains('\0') {
        return None;
    }
    Some(text.to_string())
}

/// Validates an `endpoint-open` with the Windows worker's codes and wording.
pub(crate) fn parse_endpoint_open(
    value: &Value,
) -> std::result::Result<EndpointRequest, (&'static str, String)> {
    let Some(request_id) = bounded_identity(value.get("requestId")) else {
        return Err((
            "ARGUMENT_INVALID",
            "endpoint-open requires a bounded requestId".to_string(),
        ));
    };
    let Some(endpoint_id) = bounded_identity(value.get("endpointId")) else {
        return Err((
            "ARGUMENT_INVALID",
            "endpoint-open requires a bounded endpointId".to_string(),
        ));
    };
    let Some(items) = value.get("directions").and_then(Value::as_array) else {
        return Err((
            "ARGUMENT_INVALID",
            "endpoint-open requires a directions array".to_string(),
        ));
    };
    if items.iter().any(|item| !item.is_string()) {
        return Err((
            "ARGUMENT_INVALID",
            "directions entries must be strings".to_string(),
        ));
    }
    let Some(directions) = EndpointDirections::parse(items) else {
        return Err((
            "ARGUMENT_INVALID",
            "directions must be a non-empty ordered set of out/in".to_string(),
        ));
    };
    Ok(EndpointRequest {
        request_id,
        endpoint_id,
        directions,
    })
}

/// Validates an `endpoint-release`: its request and endpoint identities.
pub(crate) fn parse_endpoint_release(
    value: &Value,
) -> std::result::Result<(String, String), (&'static str, String)> {
    let Some(request_id) = bounded_identity(value.get("requestId")) else {
        return Err((
            "ARGUMENT_INVALID",
            "endpoint-release requires a bounded requestId".to_string(),
        ));
    };
    let Some(endpoint_id) = bounded_identity(value.get("endpointId")) else {
        return Err((
            "ARGUMENT_INVALID",
            "endpoint-release requires a bounded endpointId".to_string(),
        ));
    };
    Ok((request_id, endpoint_id))
}

/// Bounded endpoint binding registry, the Unix mirror of the Windows worker's
/// (main.rs `EndpointBindings`). Numbers come from the worker-wide counter and
/// are never recycled, so a release removes only the identity mapping. A
/// repeated request with the same identity replays its binding.
#[derive(Debug, Default)]
pub(crate) struct EndpointBindings {
    by_request: std::collections::HashMap<String, EndpointBinding>,
    by_endpoint: std::collections::HashMap<String, String>,
}

impl EndpointBindings {
    /// Binds `request` to a fresh number from `next`, or replays the binding a
    /// matching earlier request made. The flag is true for a fresh binding.
    pub(crate) fn open(
        &mut self,
        request: &EndpointRequest,
        next: &mut u64,
    ) -> std::result::Result<(EndpointBinding, bool), (&'static str, String)> {
        if let Some(existing) = self.by_request.get(&request.request_id) {
            if existing.endpoint_id == request.endpoint_id
                && existing.directions == request.directions
            {
                return Ok((existing.clone(), false));
            }
            return Err((
                "REQUEST_CONFLICT",
                "the requestId was used with a different endpoint or directions".to_string(),
            ));
        }
        if self.by_endpoint.contains_key(&request.endpoint_id) {
            return Err((
                "REQUEST_CONFLICT",
                "the endpointId is already bound to another request".to_string(),
            ));
        }
        if self.by_request.len() >= MAX_ENDPOINT_BINDINGS {
            return Err((
                "CAPACITY_EXCEEDED",
                "the endpoint binding table is full".to_string(),
            ));
        }
        let Some(number) = take_stream(next) else {
            return Err((
                "STREAM_NUMBER_EXHAUSTED",
                "the exact stream-number ceiling was reached".to_string(),
            ));
        };
        let binding = EndpointBinding {
            endpoint_id: request.endpoint_id.clone(),
            directions: request.directions,
            number,
        };
        self.by_request
            .insert(request.request_id.clone(), binding.clone());
        self.by_endpoint
            .insert(request.endpoint_id.clone(), request.request_id.clone());
        Ok((binding, true))
    }

    /// Removes the binding only when both identities name it.
    pub(crate) fn release(&mut self, request_id: &str, endpoint_id: &str) -> bool {
        match self.by_request.get(request_id) {
            Some(binding) if binding.endpoint_id == endpoint_id => {
                self.by_request.remove(request_id);
                self.by_endpoint.remove(endpoint_id);
                true
            }
            _ => false,
        }
    }
}

/// The `endpoint-open-ack`, shaped exactly as the Windows worker's.
pub(crate) fn endpoint_open_ack(
    epoch: u64,
    value: &Value,
    binding: Option<&EndpointBinding>,
    error: Option<(&'static str, String)>,
) -> Value {
    let streams = match binding {
        Some(binding) => {
            let mut streams = serde_json::Map::new();
            if binding.directions.out {
                streams.insert("out".to_string(), json!(binding.number));
            }
            if binding.directions.sink {
                streams.insert("in".to_string(), json!(binding.number));
            }
            Value::Object(streams)
        }
        None => Value::Null,
    };
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "endpoint-open-ack",
        "requestId": value.get("requestId").and_then(Value::as_str).unwrap_or(""),
        "endpointId": value.get("endpointId").and_then(Value::as_str).unwrap_or(""),
        "accepted": binding.is_some(),
        "streams": streams,
        "error": match error {
            Some((code, message)) => json!({ "code": code, "message": message }),
            None => Value::Null,
        },
    })
}

/// The `endpoint-release-ack`, shaped exactly as the Windows worker's.
pub(crate) fn endpoint_release_ack(
    epoch: u64,
    value: &Value,
    released: bool,
    error: Option<(&'static str, String)>,
) -> Value {
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "endpoint-release-ack",
        "requestId": value.get("requestId").and_then(Value::as_str).unwrap_or(""),
        "endpointId": value.get("endpointId").and_then(Value::as_str).unwrap_or(""),
        "released": released,
        "error": match error {
            Some((code, message)) => json!({ "code": code, "message": message }),
            None => Value::Null,
        },
    })
}

#[cfg(test)]
mod golden {
    use super::*;

    fn endpoint_request(request: &str, endpoint: &str, directions: Value) -> EndpointRequest {
        parse_endpoint_open(&json!({
            "kind": "endpoint-open",
            "requestId": request,
            "endpointId": endpoint,
            "directions": directions,
        }))
        .expect("valid endpoint-open")
    }

    #[test]
    fn endpoint_open_validates_identities_and_directions() {
        let refused = |value: Value| parse_endpoint_open(&value).expect_err("refused").0;
        assert_eq!(
            refused(json!({ "endpointId": "e", "directions": ["out"] })),
            "ARGUMENT_INVALID"
        );
        assert_eq!(
            refused(json!({ "requestId": "r", "directions": ["out"] })),
            "ARGUMENT_INVALID"
        );
        assert_eq!(
            refused(json!({ "requestId": "r", "endpointId": "e" })),
            "ARGUMENT_INVALID"
        );
        for directions in [json!([]), json!(["out", "out"]), json!(["up"]), json!([1])] {
            assert_eq!(
                refused(json!({ "requestId": "r", "endpointId": "e", "directions": directions })),
                "ARGUMENT_INVALID"
            );
        }
        let long = "x".repeat(257);
        assert_eq!(
            refused(json!({ "requestId": long, "endpointId": "e", "directions": ["in"] })),
            "ARGUMENT_INVALID"
        );
        let both = endpoint_request("r", "e", json!(["in", "out"]));
        assert_eq!(
            both.directions,
            EndpointDirections {
                out: true,
                sink: true
            }
        );
        assert_eq!(
            both.directions.directions(),
            vec![Direction::Out, Direction::In]
        );
    }

    #[test]
    fn endpoint_bindings_replay_conflict_bound_and_release_like_windows() {
        let mut bindings = EndpointBindings::default();
        let mut next = 1;
        let first = endpoint_request("r1", "e1", json!(["out"]));
        let (binding, fresh) = bindings.open(&first, &mut next).expect("bound");
        assert!(fresh);
        assert_eq!(
            binding.number, 1,
            "endpoint numbers come from the worker counter"
        );
        assert_eq!(next, 2);
        // The same request replays its binding without a new number.
        let (replayed, fresh) = bindings.open(&first, &mut next).expect("replayed");
        assert!(!fresh);
        assert_eq!(replayed, binding);
        assert_eq!(next, 2);
        // A reused request id or endpoint id with another identity conflicts.
        let other_endpoint = endpoint_request("r1", "e2", json!(["out"]));
        assert_eq!(
            bindings
                .open(&other_endpoint, &mut next)
                .expect_err("conflict")
                .0,
            "REQUEST_CONFLICT"
        );
        let other_request = endpoint_request("r2", "e1", json!(["out"]));
        assert_eq!(
            bindings
                .open(&other_request, &mut next)
                .expect_err("conflict")
                .0,
            "REQUEST_CONFLICT"
        );
        // A release needs both identities; numbers are never recycled.
        assert!(!bindings.release("r1", "e2"));
        assert!(bindings.release("r1", "e1"));
        assert!(!bindings.release("r1", "e1"));
        let (again, _) = bindings.open(&first, &mut next).expect("rebound");
        assert_eq!(again.number, 2);
        // The table is bounded.
        let mut full = EndpointBindings::default();
        let mut counter = 1;
        for index in 0..MAX_ENDPOINT_BINDINGS {
            let request =
                endpoint_request(&format!("r{index}"), &format!("e{index}"), json!(["in"]));
            full.open(&request, &mut counter).expect("room");
        }
        let overflow = endpoint_request("over", "over", json!(["in"]));
        assert_eq!(
            full.open(&overflow, &mut counter).expect_err("full").0,
            "CAPACITY_EXCEEDED"
        );
        // The counter ceiling is refused, never wrapped.
        let mut ceiling = MAX_STREAM_NUMBER;
        let late = endpoint_request("late", "late", json!(["in"]));
        assert_eq!(
            EndpointBindings::default()
                .open(&late, &mut ceiling)
                .expect_err("exhausted")
                .0,
            "STREAM_NUMBER_EXHAUSTED"
        );
    }

    #[test]
    fn deadline_extensions_follow_the_windows_rule() {
        assert!(extension_accepted(5_000, 1, 6_000, false));
        assert!(!extension_accepted(5_000, 1, MAX_STREAM_NUMBER + 1, false));
        assert!(!extension_accepted(5_000, 1, 5_000, false), "not later");
        assert!(
            !extension_accepted(5_000, 5_000, 6_000, false),
            "already elapsed"
        );
        assert!(
            !extension_accepted(5_000, 1, 6_000, true),
            "already settled"
        );
        let ack = deadline_ack(7, "d-3", "op", false, 5_000, None);
        assert_eq!(ack["kind"], "deadline-ack");
        assert_eq!(ack["requestId"], "d-3");
        assert_eq!(ack["nativeDeadlineMs"], 5_000);
        assert!(ack.get("effectiveDeadlineNativeMs").is_none());
        let graph = deadline_ack(7, "d-4", "op", true, 9_000, Some((9_000, &[])));
        assert_eq!(graph["effectiveDeadlineNativeMs"], 9_000);
        assert_eq!(graph["limitingStageIndices"], json!([]));
    }

    #[test]
    fn endpoint_acks_have_the_windows_shape() {
        let value = json!({ "kind": "endpoint-open", "requestId": "r", "endpointId": "e" });
        let binding = EndpointBinding {
            endpoint_id: "e".to_string(),
            directions: EndpointDirections {
                out: true,
                sink: true,
            },
            number: 7,
        };
        let ack = endpoint_open_ack(3, &value, Some(&binding), None);
        assert_eq!(ack["kind"], "endpoint-open-ack");
        assert_eq!(ack["epoch"], 3);
        assert_eq!(ack["accepted"], true);
        assert_eq!(ack["streams"], json!({ "out": 7, "in": 7 }));
        assert_eq!(ack["error"], Value::Null);
        let refused = endpoint_open_ack(
            3,
            &value,
            None,
            Some(("REQUEST_CONFLICT", "no".to_string())),
        );
        assert_eq!(refused["accepted"], false);
        assert_eq!(refused["streams"], Value::Null);
        assert_eq!(refused["error"]["code"], "REQUEST_CONFLICT");
        let release = endpoint_release_ack(3, &value, true, None);
        assert_eq!(release["kind"], "endpoint-release-ack");
        assert_eq!(release["released"], true);
        assert_eq!(release["requestId"], "r");
        assert_eq!(release["endpointId"], "e");
    }

    /// Renders the wire frames the Unix body produces, for the cross-language
    /// golden fixture. Pure: no descriptor, socket or child is touched.
    fn render_unix_frames() -> Value {
        let config = Config {
            host_id: "h".into(),
            broker_instance: "b".into(),
            session_id: "s".into(),
            generation: 4,
            worker_incarnation: "inc".into(),
            incarnation_epoch: 9,
            nonce: Some("n".into()),
            outer_scope: OuterScope::ProcessGroup,
        };
        let mut hello: Value = serde_json::from_slice(
            &hello_payload(&config, CleanupKind::ProcessGroup, None, true).expect("hello"),
        )
        .expect("hello json");
        hello["platform"]["os"] = json!("linux");
        hello["platform"]["arch"] = json!("x64");
        hello["build"]["targetTriple"] = json!("<target-triple>");
        let mut listen = pipe_ack(9, "pipe-listen", "r", "e");
        listen["accepted"] = json!(true);
        listen["listenerId"] = json!("l");
        listen["resolved"] = json!({"kind": "unix-socket", "path": "/run/user/1000/nr-x.sock"});
        // A Unix FIFO listen answers like a connection: one direction, its
        // resolved form, and the listener identity the request named.
        let fifo_listen = one_way_ack(
            9,
            "pipe-listen",
            "rf",
            "ef",
            6,
            Value::Null,
            Some("lf"),
            std::path::Path::new("/run/user/1000/nr-f.fifo"),
            true,
        );
        let endpoint_open = pipe_open(9, 3, "e", Direction::Out, ("h", "b", "s", 4), "inc");
        let stages = vec![
            ReservedStage {
                stdin: Some(3),
                stdout: 4,
                stderr: 5,
            },
            ReservedStage {
                stdin: Some(6),
                stdout: 7,
                stderr: 8,
            },
        ];
        let reserve_frame = reserve_ack(9, 1, "inc", "r", "op", &stages, Some(3), false);
        let spawn = json!({
            "v": 1, "epoch": 9, "kind": "spawn-pipeline-ack",
            "requestId": "r", "operationId": "op", "reservationId": "1",
            "accepted": true,
            "stages": pipeline_spawn_rows(2, &[0, 1], None, &[], ""),
        });
        let owner = ("h", "b", "s", 4u64);
        let stdout_open = pipeline_open(9, 7, "op", "process-stdout", Direction::Out, owner, "inc");
        let stderr_open = pipeline_open(9, 8, "op", "process-stderr", Direction::Out, owner, "inc");
        let stdin_open = pipeline_open(9, 3, "op", "process-stdin", Direction::In, owner, "inc");
        let stage = stage_exit_payload(
            9,
            "op",
            1,
            StageExit::Exited { code: 3 },
            false,
            false,
            1_234,
        );
        let close = json!({
            "v": 1, "epoch": 9, "kind": "close-ack",
            "requestId": "rc", "operationId": "op", "streamNumber": 3,
            "direction": "in", "finalOffset": 0, "acceptedBytes": 0, "writtenBytes": 0,
        });
        let byte_cleanup = json!({
            "scope": "process-group", "certainty": "uncertain",
            "jobEmptiness": "unknown", "pendingIo": "none",
            "finalization": "pending", "termination": "not-requested",
        });
        let cleanup = json!({
            "v": 1, "epoch": 9, "kind": "cleanup", "operationId": "op",
            "cleanup": byte_cleanup.clone(),
        });
        // A release answer is the same cleanup frame the broker's release waiter
        // resolves, carrying its request id and the same facts.
        let release_answer = json!({
            "v": 1, "epoch": 9, "kind": "cleanup", "requestId": "rr", "operationId": "op",
            "found": true, "cleanup": byte_cleanup,
        });
        let mut frames = json!({
            "hello": hello,
            "pipeListenAck": listen,
            "pipeFifoListenAck": fifo_listen,
            "pipeOpen": endpoint_open,
            "pipelineReserveAck": reserve_frame,
            "pipelineSpawnAck": spawn,
            "pipelineOpenStdout": stdout_open,
            "pipelineOpenStderr": stderr_open,
            "pipelineOpenStdin": stdin_open,
            "stageExit": stage,
            "closeAck": close,
            "cleanup": cleanup,
            "releaseAnswer": release_answer,
        });
        let mut entries: Vec<TerminalReservation> = Vec::new();
        let mut next_reservation = 1u64;
        let mut next_stream = 3u64;
        let admit = json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt",
            "operationId": "opt",
            "terminal": { "version": 1, "cols": 100, "rows": 30, "stdin": "pipe" },
        });
        frames["terminalReserveAck"] = crate::unix_frames::reserve(
            &mut entries,
            9,
            "inc",
            plan(&admit),
            &mut next_reservation,
            &mut next_stream,
        );
        let refuse = json!({
            "v": 1, "epoch": 9, "kind": "reserve", "requestId": "rt2",
            "operationId": "opt2",
            "terminal": { "version": 1, "cols": 0, "rows": 30, "stdin": "pipe" },
        });
        frames["terminalReserveRefusal"] = crate::unix_frames::reserve(
            &mut entries,
            9,
            "inc",
            plan(&refuse),
            &mut next_reservation,
            &mut next_stream,
        );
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
        frames["terminalSpawnAck"] = spawn_ack(9, &record, 4242, "process-group");
        frames["terminalSpawnFailure"] = spawn_failure_ack(
            9,
            &record,
            "created",
            Some(record.geometry),
            "NATIVE_ERROR",
            "the terminal program could not be executed",
            "process-group",
        );
        let terminal_owner = Owner {
            host: "h",
            broker: "b",
            session: "s",
            generation: 4,
        };
        frames["terminalOpenInput"] = terminal_open(
            9,
            3,
            "opt",
            "terminal-input",
            Direction::In,
            &terminal_owner,
            "inc",
        );
        frames["terminalOpenOutput"] = terminal_open(
            9,
            4,
            "opt",
            "terminal-output",
            Direction::Out,
            &terminal_owner,
            "inc",
        );
        let ended = TerminalEndFacts {
            read_offset: 12,
            at_native_ms: 1_200,
            exit: json!({
                "exitCode": 0,
                "signal": null,
                "coreDump": false,
                "atNativeMs": 1200,
                "certainty": "proved",
            }),
            decision: json!({ "cause": "exited", "atNativeMs": 1210, "error": null }),
        };
        frames["terminalEndFrame"] = end_frame(9, &record, 12, 1_200);
        frames["terminalStateAfterExit"] = terminal_state(
            9,
            &record,
            finished_snapshot(&record, "process-group", 2, 4242, &ended),
            &Value::Null,
        );
        let fenced = InputState {
            accepted: 8,
            written: 8,
            discarded: 0,
            fence: Some((8, true)),
            closed: true,
        };
        frames["terminalStdinCloseAck"] = stdin_close_ack(
            9,
            &record,
            &StdinClose {
                request: "rc".into(),
                final_offset: 8,
                accepted: true,
                error: Value::Null,
                fence: json!("applied"),
                snapshot: input_snapshot(&record, "process-group", 2, 4242, fenced),
            },
        );
        let queued = InputState {
            accepted: 4,
            written: 4,
            discarded: 0,
            fence: Some((8, false)),
            closed: false,
        };
        frames["terminalStdinCloseQueued"] = stdin_close_ack(
            9,
            &record,
            &StdinClose {
                request: "rc2".into(),
                final_offset: 8,
                accepted: true,
                error: Value::Null,
                fence: json!("queued"),
                snapshot: input_snapshot(&record, "process-group", 2, 4242, queued),
            },
        );
        frames["terminalStdinCloseRefusal"] = stdin_close_ack(
            9,
            &record,
            &StdinClose {
                request: "rc3".into(),
                final_offset: 4,
                accepted: false,
                error: close_refusal("STREAM_CLOSED"),
                fence: Value::Null,
                snapshot: input_snapshot(&record, "process-group", 2, 4242, queued),
            },
        );
        let discarded = InputState {
            accepted: 8,
            written: 5,
            discarded: 3,
            fence: Some((8, true)),
            closed: true,
        };
        frames["terminalInputDiscarded"] = terminal_state(
            9,
            &record,
            input_snapshot(&record, "process-group", 3, 4242, discarded),
            &Value::Null,
        );
        frames["terminalInputCredit"] = input_credit(9, 3, 65_536);
        let fenced_input = InputState {
            accepted: 8,
            written: 8,
            discarded: 0,
            fence: Some((8, true)),
            closed: true,
        };
        let in_fact = close_fact_value("rc", Some("in"), Some(8), Some(8), 5_000, vec!["in"]);
        let out_fact = close_fact_value("rc2", Some("out"), None, None, 5_000, vec!["out"]);
        let whole_fact = close_fact_value("rc3", None, Some(8), Some(8), 5_000, vec!["in", "out"]);
        frames["terminalCloseInAck"] = close_ack(
            9,
            &record,
            &CloseAnswer {
                request: "rc".into(),
                accepted: true,
                error: Value::Null,
                snapshot: state_snapshot(
                    &record,
                    "process-group",
                    4242,
                    &SnapshotState {
                        geometry: record.geometry,
                        geometry_request: "st".into(),
                        interrupt: "not-requested",
                        revision: 3,
                        input: fenced_input,
                        read_offset: 0,
                        acknowledged: 0,
                        forced_close: false,
                        close_requested: false,
                        close_returned: false,
                        closes: vec![in_fact.clone()],
                    },
                ),
            },
        );
        frames["terminalCloseOutAck"] = close_ack(
            9,
            &record,
            &CloseAnswer {
                request: "rc2".into(),
                accepted: true,
                error: Value::Null,
                snapshot: state_snapshot(
                    &record,
                    "process-group",
                    4242,
                    &SnapshotState {
                        geometry: record.geometry,
                        geometry_request: "st".into(),
                        interrupt: "not-requested",
                        revision: 4,
                        input: fenced_input,
                        read_offset: 12,
                        acknowledged: 6,
                        forced_close: true,
                        close_requested: false,
                        close_returned: false,
                        closes: vec![in_fact.clone(), out_fact.clone()],
                    },
                ),
            },
        );
        frames["terminalCloseWholeAck"] = close_ack(
            9,
            &record,
            &CloseAnswer {
                request: "rc3".into(),
                accepted: true,
                error: Value::Null,
                snapshot: state_snapshot(
                    &record,
                    "process-group",
                    4242,
                    &SnapshotState {
                        geometry: record.geometry,
                        geometry_request: "st".into(),
                        interrupt: "not-requested",
                        revision: 5,
                        input: fenced_input,
                        read_offset: 12,
                        acknowledged: 6,
                        forced_close: true,
                        close_requested: true,
                        close_returned: true,
                        closes: vec![in_fact, out_fact, whole_fact],
                    },
                ),
            },
        );
        frames["terminalResizeAck"] = resize_ack(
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
                snapshot: state_snapshot(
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
                ),
            },
        );
        frames["terminalResizeRefusal"] = resize_ack(
            9,
            &record,
            &ResizeAnswer {
                request: "rz2".into(),
                accepted: false,
                applied: false,
                geometry: record.geometry,
                error: resize_refusal("STREAM_CLOSED"),
                snapshot: state_snapshot(
                    &record,
                    "process-group",
                    4242,
                    &SnapshotState {
                        geometry: record.geometry,
                        geometry_request: "st".into(),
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
                ),
            },
        );
        frames["terminalInterruptWritten"] = terminal_state(
            9,
            &record,
            state_snapshot(
                &record,
                "process-group",
                4242,
                &SnapshotState {
                    geometry: record.geometry,
                    geometry_request: "st".into(),
                    interrupt: "written",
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
            ),
            &Value::Null,
        );
        let plain_input = InputState {
            accepted: 0,
            written: 0,
            discarded: 0,
            fence: None,
            closed: false,
        };
        let mut deadline_state = input_snapshot(&record, "process-group", 2, 4242, plain_input);
        deadline_state["decision"] =
            json!({ "cause": "deadline", "atNativeMs": 60_005, "error": null });
        deadline_state["deadline"] = json!({ "deadlineNativeMs": 60_000, "atNativeMs": 60_005 });
        frames["terminalDeadlineDecision"] =
            terminal_state(9, &record, deadline_state, &Value::Null);
        let mut cancelled_state = input_snapshot(&record, "process-group", 2, 4242, plain_input);
        cancelled_state["decision"] =
            json!({ "cause": "cancelled", "atNativeMs": 1_000, "error": null });
        let cancelled_escalation = json!({
            "gracefulAction": "interrupt",
            "gracefulDetail": null,
            "requestedAtNativeMs": 1_000,
            "inputClosedAtNativeMs": 0,
            "discardedBytes": 0,
            "forcedAtNativeMs": 0,
            "forcedScope": null,
            "cleanupCompletedAtNativeMs": 0,
        });
        frames["terminalCancelledDecision"] =
            terminal_state(9, &record, cancelled_state, &cancelled_escalation);
        let mut cleanup_state = input_snapshot(&record, "process-group", 2, 4242, plain_input);
        cleanup_state["decision"] =
            json!({ "cause": "cancelled", "atNativeMs": 1_000, "error": null });
        cleanup_state["cleanup"] = json!({
            "scope": "process-group",
            "termination": "requested",
            "jobEmptiness": "unknown",
            "pendingIo": "pending",
            "finalization": "pending",
            "certainty": "uncertain",
        });
        frames["terminalCleanupAnswer"] = cleanup_answer(9, &record, &cleanup_state, None);
        frames["terminalReleaseAnswer"] = cleanup_answer(9, &record, &cleanup_state, Some("rl"));
        frames["stageExitSignaled"] = stage_exit_payload(
            9,
            "op",
            0,
            StageExit::Signaled {
                signal: "SIGKILL".to_string(),
                core_dumped: true,
            },
            false,
            false,
            1_234,
        );
        frames["byteExit"] = byte_exit_frame("op", ByteExit::Exited { code: 0 }, 1_200);
        frames["byteExitSignaled"] = byte_exit_frame(
            "op",
            ByteExit::Signaled {
                signal: "SIGKILL".to_string(),
                core_dumped: true,
            },
            1_200,
        );
        let finished_state = finished_snapshot(&record, "process-group", 2, 4242, &ended);
        frames["terminalFinishedRecord"] =
            terminal_record(9, &record, &finished_state, &Value::Null).expect("terminal record");
        frames
    }

    #[test]
    fn wire_frames_match_the_golden_fixture() {
        let rendered = render_unix_frames();
        let golden: Value = serde_json::from_str(include_str!(
            "../../../../tests/io/fixtures/unix-worker-frames.json"
        ))
        .expect("golden fixture json");
        assert_eq!(rendered, golden);
    }
}
