// SPDX-License-Identifier: Apache-2.0

//! The plain byte operation on the Unix worker: one process, three standard
//! streams, the same reserve/spawn wire the Windows service speaks
//! (main.rs `reserve`, `spawn`, `output_loop`, `stdin_loop`, `waiter_loop`).
//!
//! A byte reserve allocates the stdout, stderr and optional stdin stream numbers
//! from the worker's one counter. A spawn consumes its reservation, launches the
//! program in its own process group (or the delegated cgroup), publishes the
//! three OPEN bindings and the stdin credit, and answers `spawn-ack`. The body's
//! poll loop then advances it: output is framed only within the broker's
//! credit and only after the broker acknowledged the OPEN, stdin is written in
//! accepted order and credited back by the written delta, a stdin close is
//! applied only once every byte through its final offset was written, and the
//! exit, the deadline, the terminal frame and the terminal record follow the
//! Windows order.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::File;
use std::io::Write;
use std::os::fd::{AsFd, OwnedFd};
use std::path::PathBuf;

use ownership_core::frame::{frame_type, Direction, FrameHeader};
use ownership_core::worker_transport::{
    anonymous_pipe, launch, launch_atomic, monotonic_millis, read_once, request_group_termination,
    AnonymousPipe, CgroupScope, ChildHandle, DescendantLedger, ExitFact, LaunchError, LaunchSpec,
    Observed, ReadOutcome, Stdio,
};
use ownership_core::{Environment, JobEmptiness};
use serde_json::{json, Value};

use super::{
    byte_exit_frame, extension_accepted, pipeline_open, send_control, send_open,
    send_terminal_record, signal_name, ByteExit, ChannelSide, Delegation, Wire,
};

/// The producer window each output starts with, and its ceiling.
const OUTPUT_CREDIT_INITIAL: u64 = 65_536;
const MAX_OUT_CREDIT: u64 = 262_144;
/// The stdin window the broker may frame before the first written delta.
const STDIN_CREDIT_INITIAL: u64 = 65_536;
const READ_CHUNK: usize = 65_536;
const MAX_RESERVATIONS: usize = 256;
const MAX_ARG: usize = 32_768;
const MAX_ENV_KEYS: usize = 512;
/// How long the worker waits for both outputs before reporting the exit snapshot.
const OUTPUT_WAIT_MS: u64 = 2_000;
/// Cadence of the detached-descendant attribution. darwin attributes by a
/// remembered identity or a fork notice first, so the pass can run after the
/// parent's exit; Linux keeps only a parent chain, which a delegated cgroup
/// backs.
const ESCAPED_SAMPLE_MS: u64 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ByteReservation {
    operation: String,
    stdin: Option<u64>,
    stdout: u64,
    stderr: u64,
}

/// One exposed output: its stream number, the worker's read end, the exact
/// framed offset, the broker's remaining credit and whether its OPEN is bound.
struct Output {
    number: u64,
    fd: OwnedFd,
    offset: u64,
    credit: u64,
    opened: bool,
    closed: bool,
    /// The direction this output carries, for a cancellation range.
    direction: &'static str,
    /// Set when a cancellation ended this direction; its exact transport
    /// prefix is declared instead of a clean end, and it never reports
    /// complete output.
    abandoned: bool,
    /// Set when a native read failure ended this direction: the range it
    /// reports names the failure rather than a cancellation.
    faulted: bool,
    /// A DATA frame the broker has not acknowledged. The broker's reader takes
    /// exactly one frame and waits for its `output-ack` before the next, as the
    /// Windows output loop waits for each acceptance, so nothing more is read
    /// or ended until the acknowledgement arrives.
    unacked: bool,
    /// When the broker bound this output's OPEN; 0 until it does.
    opened_at: u64,
}

struct RunningByte {
    operation: String,
    pid: i64,
    handle: ChildHandle,
    container: Option<CgroupScope>,
    outputs: Vec<Output>,
    stdin_number: Option<u64>,
    stdin: Option<File>,
    queue: Vec<u8>,
    accepted: u64,
    written: u64,
    /// The pending close: its request id and final offset.
    close: Option<(String, u64)>,
    /// The final offset a reconciled close applied, retained so a retry can be
    /// answered with the same final state. Persisted only after exact
    /// reconciliation — never for a close that failed.
    close_applied: Option<u64>,
    /// A close that ended unreconciled: the fence failed and the exact
    /// discarded range was reported. Retained so a retry replays the failure.
    close_failed: Option<u64>,
    stdin_done: bool,
    deadline: u64,
    cause: &'static str,
    terminated: bool,
    exit: Option<(ExitFact, u64)>,
    lost: bool,
    output_wait_started_at: Option<u64>,
    terminal_sent: bool,
    released: bool,
    /// When the broker asked to cancel; 0 until the first request.
    cancel_requested_at: u64,
    /// When forced native cleanup was invoked; 0 until it is.
    forced_at: u64,
    /// When intake stopped; 0 until it does.
    input_closed_at: u64,
    /// Descendants this operation owns outside its group, attributed by the
    /// platform so a descendant that left the group is remembered rather than
    /// claimed gone.
    descendants: DescendantLedger,
    /// When the attribution pass last ran; 0 until it does.
    descendants_sampled_at: u64,
    /// The creation return the first-byte interval is measured from.
    spawn_returned_at: u64,
    /// One fact per operation, from whichever output read the first byte.
    first_byte_sent: bool,
}

/// How many byte operations one worker runs at once; a spawn past it is
/// refused, never queued.
const MAX_BYTE_OPERATIONS: usize = 256;

/// The byte reservations and every running byte operation. Each operation owns
/// its own streams, so concurrent operations never share an output.
#[derive(Default)]
pub(super) struct ByteOps {
    reservations: HashMap<u64, ByteReservation>,
    running: Vec<RunningByte>,
}

/// The stdin a spawn asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ByteStdin {
    Closed,
    Pipe,
    File(PathBuf),
}

/// A spawn that passed validation, ready to launch.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ByteSpawn {
    program: PathBuf,
    args: Vec<OsString>,
    cwd: Option<PathBuf>,
    environment: Vec<(OsString, OsString)>,
    stdin: ByteStdin,
    deadline: u64,
}

fn reserve_refusal(epoch: u64, request: &str, code: &str, message: &str) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "reserve-ack",
        "requestId": request, "accepted": false,
        "error": { "code": code, "message": message },
    })
}

fn spawn_refusal(epoch: u64, request: &str, operation: &str, code: &str, message: &str) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "spawn-ack",
        "requestId": request, "operationId": operation, "accepted": false,
        "error": { "code": code, "message": message },
    })
}

fn stdin_requested(value: &Value) -> bool {
    match value.get("stdin") {
        Some(Value::String(mode)) => mode == "pipe",
        Some(Value::Object(object)) => object.get("mode").and_then(Value::as_str) == Some("pipe"),
        _ => false,
    }
}

/// Validates the launch half of a spawn exactly as the Windows service does;
/// a refusal is `(code, message)`.
fn parse_spawn(value: &Value, now: u64) -> Result<ByteSpawn, (&'static str, String)> {
    let program = value
        .get("executable")
        .and_then(Value::as_str)
        .filter(|program| !program.is_empty() && !program.contains('\0'))
        .ok_or(("ARGUMENT_INVALID", "missing executable".to_string()))?;
    let args = match (value.get("argv"), value.get("commandLine")) {
        (_, Some(_)) => {
            return Err((
                "CAPABILITY_UNAVAILABLE",
                "a raw command line is Windows-only".to_string(),
            ))
        }
        (Some(Value::Array(items)), None) => {
            let mut args = Vec::with_capacity(items.len());
            for item in items {
                let Some(text) = item.as_str() else {
                    return Err(("ARGUMENT_INVALID", "argv must be strings".to_string()));
                };
                if text.len() > MAX_ARG || text.contains('\0') {
                    return Err((
                        "ARGUMENT_INVALID",
                        "an argument is out of bounds".to_string(),
                    ));
                }
                args.push(OsString::from(text));
            }
            args
        }
        (None, None) => Vec::new(),
        (Some(_), None) => return Err(("ARGUMENT_INVALID", "argv must be an array".to_string())),
    };
    let cwd = match value.get("cwd") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if !text.is_empty() && !text.contains('\0') => {
            Some(PathBuf::from(text))
        }
        Some(_) => return Err(("ARGUMENT_INVALID", "cwd is out of bounds".to_string())),
    };
    let environment = match value.get("env") {
        Some(Value::Object(vars)) if vars.len() <= MAX_ENV_KEYS => {
            let mut entries = Vec::with_capacity(vars.len());
            for (key, entry) in vars {
                let Some(text) = entry.as_str() else {
                    return Err((
                        "ENVIRONMENT_INVALID",
                        "environment values must be strings".to_string(),
                    ));
                };
                if key.is_empty() || key.len() > 256 || text.len() > MAX_ARG {
                    return Err((
                        "ENVIRONMENT_INVALID",
                        "environment entry is out of bounds".to_string(),
                    ));
                }
                entries.push((OsString::from(key), OsString::from(text)));
            }
            if Environment::Captured(entries.clone()).validate().is_err() {
                return Err((
                    "ENVIRONMENT_INVALID",
                    "environment entry contains NUL or '='".to_string(),
                ));
            }
            entries
        }
        // A captured environment is required; the worker never inherits.
        _ => {
            return Err((
                "ENVIRONMENT_INVALID",
                "a captured environment is required".to_string(),
            ))
        }
    };
    let stdin = match value.get("stdin") {
        Some(Value::String(mode)) if mode == "pipe" => ByteStdin::Pipe,
        Some(Value::Object(object)) => match object.get("mode").and_then(Value::as_str) {
            Some("pipe") => ByteStdin::Pipe,
            Some("file") => {
                let path = object
                    .get("path")
                    .or_else(|| object.get("file"))
                    .and_then(Value::as_str)
                    .filter(|path| !path.is_empty() && !path.contains('\0'))
                    .ok_or(("ARGUMENT_INVALID", "file stdin requires path".to_string()))?;
                ByteStdin::File(PathBuf::from(path))
            }
            _ => ByteStdin::Closed,
        },
        _ => ByteStdin::Closed,
    };
    let deadline = value
        .get("deadlineNativeMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if deadline <= now {
        return Err(("DEADLINE_ELAPSED", "deadline already elapsed".to_string()));
    }
    Ok(ByteSpawn {
        program: PathBuf::from(program),
        args,
        cwd,
        environment,
        stdin,
        deadline,
    })
}

/// Maps a launch failure onto the public pair. A refused spawn or exec is a
/// launch failure of its own class, exactly as `CreateProcessW` failing is on
/// Windows, so a caller can tell "the platform refused to start it" from an
/// unrelated native error. A program that does not exist stays a lookup
/// failure, because the resolver owns that answer.
fn launch_refusal(error: &LaunchError) -> (&'static str, String) {
    let code = match error {
        LaunchError::Spawn { errno, .. } | LaunchError::ExecFailed { errno, .. }
            if *errno == ENOENT =>
        {
            "PROGRAM_NOT_FOUND"
        }
        LaunchError::Spawn { .. } | LaunchError::ExecFailed { .. } => "NATIVE_LAUNCH_FAILED",
        _ => "NATIVE_ERROR",
    };
    (code, error.to_string())
}

/// `ENOENT` is 2 on every supported Unix target.
const ENOENT: i32 = 2;

impl ByteOps {
    pub(super) fn owns(&self, operation: &str) -> bool {
        self.running
            .iter()
            .any(|running| running.operation == operation)
    }

    fn operation_mut(&mut self, operation: &str) -> Option<&mut RunningByte> {
        self.running
            .iter_mut()
            .find(|running| running.operation == operation)
    }

    fn stdin_owner_mut(&mut self, number: Option<u64>) -> Option<&mut RunningByte> {
        number?;
        self.running
            .iter_mut()
            .find(|running| running.stdin_number == number)
    }

    pub(super) fn reserves(&self, operation: &str) -> bool {
        self.reservations
            .values()
            .any(|reservation| reservation.operation == operation)
    }

    /// A byte reserve: three (or two) numbers from the worker's one counter.
    pub(super) fn reserve(
        &mut self,
        value: &Value,
        busy: bool,
        next_stream: &mut u64,
        next_reservation: &mut u64,
        epoch: u64,
    ) -> Value {
        let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        if operation.is_empty() {
            return reserve_refusal(
                epoch,
                request,
                "ARGUMENT_INVALID",
                "operationId is required",
            );
        }
        if busy || self.owns(operation) || self.reserves(operation) {
            return reserve_refusal(
                epoch,
                request,
                "REQUEST_CONFLICT",
                "operation already reserved",
            );
        }
        if self.reservations.len() >= MAX_RESERVATIONS {
            return reserve_refusal(
                epoch,
                request,
                "CAPACITY_EXCEEDED",
                "reservation table is full",
            );
        }
        if value.get("referenceBytes").and_then(Value::as_bool) == Some(true) {
            return reserve_refusal(
                epoch,
                request,
                "CAPABILITY_UNAVAILABLE",
                "the Node reference transport is not served by the Unix worker",
            );
        }
        let wants_stdin = value
            .get("streams")
            .and_then(|streams| streams.get("stdin"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let needed = if wants_stdin { 3 } else { 2 };
        if next_stream.saturating_add(needed) > 9_007_199_254_740_991 {
            return reserve_refusal(
                epoch,
                request,
                "STREAM_NUMBER_EXHAUSTED",
                "the exact stream-number ceiling was reached",
            );
        }
        let mut take = || {
            let number = *next_stream;
            *next_stream += 1;
            number
        };
        let stdin = wants_stdin.then(&mut take);
        let stdout = take();
        let stderr = take();
        let reservation = *next_reservation;
        *next_reservation = next_reservation.saturating_add(1);
        self.reservations.insert(
            reservation,
            ByteReservation {
                operation: operation.to_string(),
                stdin,
                stdout,
                stderr,
            },
        );
        json!({
            "v": 1, "epoch": epoch, "kind": "reserve-ack",
            "requestId": request, "reservationId": reservation,
            "operationId": operation,
            "streams": { "stdin": stdin, "stdout": stdout, "stderr": stderr },
            "outputCredit": {
                "stdout": { "producerBufferedBytes": OUTPUT_CREDIT_INITIAL, "maxBatchBytes": READ_CHUNK },
                "stderr": { "producerBufferedBytes": OUTPUT_CREDIT_INITIAL, "maxBatchBytes": READ_CHUNK },
            },
        })
    }

    /// A byte spawn against its reservation. Every refusal ends the reservation,
    /// as on Windows, and is answered as a `spawn-ack`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn(
        &mut self,
        value: &Value,
        owner: (&str, &str, &str, u64),
        incarnation: &str,
        delegation: &Delegation,
        busy: bool,
        wire: &mut Wire,
        epoch: u64,
        received_at: u64,
    ) -> Result<(), String> {
        let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let refuse = |wire: &mut Wire, code: &str, message: &str| {
            send_control(
                wire,
                epoch,
                &spawn_refusal(epoch, request, operation, code, message),
            )
        };
        let Some(reservation_id) = value.get("reservationId").and_then(Value::as_u64) else {
            return refuse(wire, "ARGUMENT_INVALID", "missing reservationId");
        };
        let Some(reservation) = self.reservations.remove(&reservation_id) else {
            return refuse(wire, "STREAM_UNBOUND", "unknown reservation");
        };
        if reservation.operation != operation {
            return refuse(
                wire,
                "REQUEST_CONFLICT",
                "reservation belongs to another operation",
            );
        }
        if reservation.stdin.is_some() != stdin_requested(value) {
            return refuse(
                wire,
                "ARGUMENT_INVALID",
                "stdin does not match the reservation",
            );
        }
        if busy || self.owns(operation) {
            return refuse(wire, "REQUEST_CONFLICT", "operation already spawned");
        }
        if self.running.len() >= MAX_BYTE_OPERATIONS {
            return refuse(
                wire,
                "CAPACITY_EXCEEDED",
                "the byte operation table is full",
            );
        }
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let plan = match parse_spawn(value, now) {
            Ok(plan) => plan,
            Err((code, message)) => return refuse(wire, code, &message),
        };
        let mut running = match start(&plan, &reservation, operation, delegation) {
            Ok(running) => running,
            Err((code, message)) => {
                // The creation call returned without a process: the interval is
                // still a measured fact, reported for diagnosis and never as a
                // sample.
                let returned_at = monotonic_millis().map_err(|error| error.to_string())?;
                let mut ack = spawn_refusal(epoch, request, operation, code, &message);
                if let Some(timing) = crate::dispatch_timing::DispatchTiming::measured(
                    received_at,
                    returned_at,
                    "failure",
                ) {
                    timing.attach(&mut ack);
                }
                return send_control(wire, epoch, &ack);
            }
        };
        // The creation returned here, before any stream setup: the interval ends.
        let spawn_returned_at = monotonic_millis().map_err(|error| error.to_string())?;
        running.spawn_returned_at = spawn_returned_at;
        let pid = running.pid;
        // Ledger first: a survivor must know this group before the broker does.
        super::record_group(running.handle.group_identity());
        // A byte operation's outputs are both `process-output`, as the Windows
        // service names them; only a graph distinguishes stdout and stderr.
        for number in [reservation.stdout, reservation.stderr] {
            let open = pipeline_open(
                epoch,
                number,
                operation,
                "process-output",
                Direction::Out,
                owner,
                incarnation,
            );
            send_open(wire, epoch, &open)?;
        }
        if let Some(number) = reservation.stdin {
            let open = pipeline_open(
                epoch,
                number,
                operation,
                "process-stdin",
                Direction::In,
                owner,
                incarnation,
            );
            send_open(wire, epoch, &open)?;
            send_control(wire, epoch, &credit(epoch, number, STDIN_CREDIT_INITIAL))?;
        }
        self.running.push(running);
        let mut ack = json!({
            "v": 1, "epoch": epoch, "kind": "spawn-ack",
            "requestId": request, "operationId": operation, "accepted": true,
            "processPid": pid,
            "streams": {
                "stdin": reservation.stdin,
                "stdout": reservation.stdout,
                "stderr": reservation.stderr,
            },
        });
        if let Some(timing) = crate::dispatch_timing::DispatchTiming::measured(
            received_at,
            spawn_returned_at,
            "success",
        ) {
            timing.attach(&mut ack);
        }
        send_control(wire, epoch, &ack)
    }

    /// The broker bound an output's OPEN; its bytes may now be framed.
    pub(super) fn note_open(&mut self, number: u64) -> bool {
        for running in &mut self.running {
            if let Some(output) = running
                .outputs
                .iter_mut()
                .find(|output| output.number == number)
            {
                output.opened = true;
                if output.opened_at == 0 {
                    output.opened_at = monotonic_millis().unwrap_or(0);
                }
                return true;
            }
            if running.stdin_number == Some(number) {
                return true;
            }
        }
        false
    }

    /// The broker accepted `accepted` bytes of an output; that is new credit.
    pub(super) fn ack_output(&mut self, number: u64, accepted: u64) -> bool {
        let Some(output) = self
            .running
            .iter_mut()
            .flat_map(|running| running.outputs.iter_mut())
            .find(|output| output.number == number)
        else {
            return false;
        };
        output.credit = output.credit.saturating_add(accepted).min(MAX_OUT_CREDIT);
        output.unacked = false;
        true
    }

    /// One inbound stdin DATA frame, accepted only at the exact next offset.
    pub(super) fn accept_stdin(
        &mut self,
        number: u64,
        offset: u64,
        payload: &[u8],
    ) -> Option<Result<(), &'static str>> {
        let running = self.stdin_owner_mut(Some(number))?;
        if running.stdin_done || running.stdin.is_none() {
            return Some(Err("STREAM_CLOSED"));
        }
        if offset != running.accepted {
            return Some(Err("STREAM_OFFSET_MISMATCH"));
        }
        if let Some((_, final_offset)) = running.close.as_ref() {
            if offset + payload.len() as u64 > *final_offset {
                return Some(Err("STREAM_OFFSET_MISMATCH"));
            }
        }
        running.queue.extend_from_slice(payload);
        running.accepted += payload.len() as u64;
        Some(Ok(()))
    }

    /// A broker CLOSE for the byte stdin. It is applied, and acknowledged, by the
    /// step once every byte through its final offset was written.
    pub(super) fn close_stdin(&mut self, value: &Value) -> bool {
        let number = value.get("streamNumber").and_then(Value::as_u64);
        let Some(running) = self.stdin_owner_mut(number) else {
            return false;
        };
        let request = value
            .get("requestId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let final_offset = value
            .get("finalOffset")
            .and_then(Value::as_u64)
            .unwrap_or(running.accepted);
        // Every close is recorded — a first request, a matching retry, or a
        // mismatching one. The step answers each from the persisted outcome;
        // nothing is consumed silently ever again.
        running.close = Some((request, final_offset));
        true
    }

    /// A broker cancel: the group is terminated and the first cause wins.
    pub(super) fn cancel(&mut self, operation: &str, epoch: u64) -> Option<Value> {
        if self.reserves(operation) {
            self.reservations
                .retain(|_, reservation| reservation.operation != operation);
        }
        let running = self.operation_mut(operation)?;
        if running.cancel_requested_at == 0 {
            running.cancel_requested_at = ownership_core::monotonic_millis().max(1);
        }
        if running.input_closed_at == 0 {
            running.input_closed_at = running.cancel_requested_at;
        }
        if running.exit.is_none() {
            running.terminate();
        }
        #[cfg(target_os = "linux")]
        if running.exit.is_some() && !running.lost {
            running.terminate();
        }
        running.observe_descendants_now();
        running.terminate_escaped();
        if running.forced_at == 0 {
            running.forced_at = ownership_core::monotonic_millis().max(running.cancel_requested_at);
        }
        if running.cause == "exited" && !running.lost {
            running.cause = "cancelled";
        }
        Some(json!({
            "v": 1, "epoch": epoch, "kind": "cancelled",
            "operationId": operation,
            "termination": if running.terminated { "requested" } else { "not-requested" },
            "certainty": "uncertain",
        }))
    }

    /// Moves the running operation's deadline later, by the Windows rule.
    /// `None` when no running byte operation has that id.
    pub(super) fn extend_deadline(
        &mut self,
        operation: &str,
        requested: u64,
        now: u64,
    ) -> Option<(bool, u64)> {
        let running = self.operation_mut(operation)?;
        let accepted = extension_accepted(running.deadline, now, requested, running.terminal_sent);
        if accepted {
            running.deadline = requested;
        }
        Some((accepted, running.deadline))
    }

    /// The cleanup facts and the descendant census together, for an answer that
    /// reports both. One attribution pass runs first, so the census is current
    /// rather than a snapshot from the terminal record.
    pub(super) fn cleanup_with_descendants(&mut self, operation: &str) -> Option<(Value, Value)> {
        let index = self
            .running
            .iter()
            .position(|running| running.operation == operation)?;
        let running = &mut self.running[index];
        running.observe_descendants_now();
        Some((running.cleanup(), running.descendants_facts()))
    }

    /// A release answers the current facts; a still-running child is terminated
    /// and kept until its exit is observed, a settled one is retired.
    pub(super) fn release(&mut self, operation: &str) -> Option<(Value, Value)> {
        self.reservations
            .retain(|_, reservation| reservation.operation != operation);
        let index = self
            .running
            .iter()
            .position(|running| running.operation == operation)?;
        let running = &mut self.running[index];
        let settled = running.exit.is_some() || running.lost;
        if !settled {
            let _ = running.terminate();
            if running.cause == "exited" && !running.lost {
                // We end it here, so its death is our termination.
                running.cause = "cancelled";
            }
            if running.forced_at == 0 {
                running.forced_at =
                    ownership_core::monotonic_millis().max(running.cancel_requested_at);
            }
        }
        // A settled leader still owes its escaped descendants: attribute them
        // so this answer describes what is actually left. A release reports;
        // only a cancel or a shutdown ends them.
        running.observe_descendants_now();
        let mut facts = running.cleanup();
        let descendants = running.descendants_facts();
        let completed = facts["finalization"] == json!("complete");
        running.released = true;
        let escalation = running.escalation(if completed {
            ownership_core::monotonic_millis()
        } else {
            0
        });
        // Retirement waits for the complete cleanup verdict as well as
        // settlement and terminal publication: a reply that reports pending
        // facts must keep the record so the retry can read the proof.
        let retire = settled && running.terminal_sent && completed;
        if escalation != Value::Null {
            facts["escalation"] = escalation;
        }
        if retire {
            self.retire(index);
        }
        Some((facts, descendants))
    }

    /// Worker shutdown: every live operation is terminated first, then each
    /// exit is awaited up to `deadline`. True only when every scope is then
    /// observed empty.
    pub(super) fn shutdown(&mut self, deadline: u64) -> bool {
        self.reservations.clear();
        for running in &mut self.running {
            if running.exit.is_none() && !running.lost {
                let _ = running.terminate();
            }
            #[cfg(target_os = "linux")]
            if running.exit.is_some() && !running.lost {
                let _ = running.terminate();
            }
            // A settled leader can still owe a descendant that left its group,
            // and shutdown is a stop cause like a cancel.
            running.terminate_escaped();
        }
        let mut empty = true;
        for running in &mut self.running {
            if running.exit.is_none() && !running.lost {
                match running.handle.observe(deadline) {
                    Ok(Observed::Exited(fact)) => running.exit = Some((fact, 0)),
                    Ok(Observed::ReapedElsewhere) => running.lost = true,
                    Ok(Observed::Pending) | Err(_) => {}
                }
            }
            empty &= running.exit.is_some()
                && !running.escaped_live()
                && match running.container.as_ref() {
                    Some(scope) => matches!(scope.emptiness(), Ok(JobEmptiness::Empty)),
                    None => running.handle.process_group_emptiness() == JobEmptiness::Empty,
                };
        }
        while !self.running.is_empty() {
            self.retire(0);
        }
        empty
    }

    fn retire(&mut self, index: usize) {
        let running = self.running.remove(index);
        if let Some(scope) = running.container.as_ref() {
            if matches!(scope.emptiness(), Ok(JobEmptiness::Empty)) {
                let _ = scope.remove();
            }
        }
    }

    /// Whether any byte operation is still served. The serve loop wakes faster
    /// while one is, so its fork and exit events are read before a descendant
    /// can leave the group.
    pub(super) fn is_running(&self) -> bool {
        !self.running.is_empty()
    }

    /// One bounded advance of every running operation.
    pub(super) fn step(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let mut index = 0;
        while index < self.running.len() {
            let running = &mut self.running[index];
            running.sample_group();
            running.observe_descendants();
            running.pump_outputs(wire, epoch)?;
            running.pump_stdin(wire, epoch)?;
            running.observe_exit(wire, epoch)?;
            running.apply_close(wire, epoch)?;
            running.check_deadline(wire, epoch)?;
            running.publish_terminal(wire, epoch)?;
            // A released record is never retired by stepping: only an
            // explicit RELEASE retires it, once exit or the lost-child
            // decision, terminal publication and complete cleanup all hold,
            // so the retry after a lost reply still finds the proof.
            index += 1;
        }
        Ok(())
    }
}

fn credit(epoch: u64, number: u64, bytes: u64) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "credit",
        "streamNumber": number, "direction": "in", "bytes": bytes,
    })
}

/// Launches the program on fresh standard streams. The child's ends are
/// blocking; the worker's own ends stay non-blocking for the poll loop.
fn start(
    plan: &ByteSpawn,
    reservation: &ByteReservation,
    operation: &str,
    delegation: &Delegation,
) -> Result<RunningByte, (&'static str, String)> {
    let native = |error: ownership_core::error::CoreError| ("NATIVE_ERROR", error.to_string());
    let stdout = anonymous_pipe()
        .and_then(AnonymousPipe::child_writes)
        .map_err(native)?;
    let stderr = anonymous_pipe()
        .and_then(AnonymousPipe::child_writes)
        .map_err(native)?;
    let (child_stdin, parent_stdin): (OwnedFd, Option<OwnedFd>) = match &plan.stdin {
        ByteStdin::Closed => (
            File::open("/dev/null")
                .map_err(|error| ("NATIVE_ERROR", format!("/dev/null: {error}")))?
                .into(),
            None,
        ),
        ByteStdin::File(path) => (
            File::open(path)
                .map_err(|error| ("ARGUMENT_INVALID", format!("the stdin file: {error}")))?
                .into(),
            None,
        ),
        ByteStdin::Pipe => {
            let pipe = anonymous_pipe()
                .and_then(AnonymousPipe::child_reads)
                .map_err(native)?;
            (pipe.read, Some(pipe.write))
        }
    };
    let environment = Environment::Captured(plan.environment.clone());
    let spec = LaunchSpec {
        program: &plan.program,
        args: &plan.args,
        environment: &environment,
        cwd: plan.cwd.as_deref(),
        stdio: Stdio {
            stdin: child_stdin.as_fd(),
            stdout: stdout.write.as_fd(),
            stderr: stderr.write.as_fd(),
        },
        controls: &[],
        new_process_group: true,
        transport: None,
    };
    let (launched, container) = match delegation {
        Delegation::None => (launch(spec).map_err(|error| launch_refusal(&error))?, None),
        Delegation::Available(scope) => {
            let container = scope.create_child().map_err(|error| {
                (
                    "NATIVE_ERROR",
                    format!("create the operation container cgroup: {error}"),
                )
            })?;
            match launch_atomic(&spec, &container) {
                Ok(launched) => (launched, Some(container)),
                Err(error) => {
                    // No child exists, so the container is empty and is removed.
                    let _ = container.remove();
                    return Err(launch_refusal(&error));
                }
            }
        }
    };
    // The parent's copies of the child ends close here, so EOF is observable.
    drop(child_stdin);
    let output = |number: u64, fd: OwnedFd, direction: &'static str| Output {
        number,
        fd,
        offset: 0,
        credit: OUTPUT_CREDIT_INITIAL,
        opened: false,
        closed: false,
        direction,
        abandoned: false,
        faulted: false,
        unacked: false,
        opened_at: 0,
    };
    // The ledger seeds from the leader's own identity, read here while it is
    // certainly still alive.
    let leader_pid = i64::from(launched.pid);
    Ok(RunningByte {
        operation: operation.to_string(),
        pid: leader_pid,
        handle: ChildHandle::from_launched(launched),
        container,
        outputs: vec![
            output(reservation.stdout, stdout.read, "stdout"),
            output(reservation.stderr, stderr.read, "stderr"),
        ],
        stdin_number: reservation.stdin,
        stdin: parent_stdin.map(File::from),
        queue: Vec::new(),
        accepted: 0,
        written: 0,
        close: None,
        close_applied: None,
        close_failed: None,
        stdin_done: reservation.stdin.is_none(),
        deadline: plan.deadline,
        cause: "exited",
        terminated: false,
        exit: None,
        lost: false,
        output_wait_started_at: None,
        terminal_sent: false,
        released: false,
        cancel_requested_at: 0,
        forced_at: 0,
        input_closed_at: 0,
        descendants: DescendantLedger::new(leader_pid),
        descendants_sampled_at: 0,
        spawn_returned_at: 0,
        first_byte_sent: false,
    })
}

impl RunningByte {
    /// One termination request for the operation's scope; true when requested.
    fn terminate(&mut self) -> bool {
        let requested = match self.container.as_ref() {
            Some(scope) => matches!(
                scope.kill(),
                Ok(ownership_core::worker_transport::KillAttempt::Requested)
            ),
            None => {
                #[cfg(target_os = "linux")]
                let result = if self.exit.is_some() {
                    self.handle.request_reaped_group_termination()
                } else {
                    request_group_termination(&self.handle)
                };
                #[cfg(not(target_os = "linux"))]
                let result = request_group_termination(&self.handle);
                matches!(
                    result,
                    Ok(ownership_core::worker_transport::GroupTermination::Requested)
                )
            }
        };
        self.terminated |= requested;
        self.terminate_escaped();
        requested
    }

    /// Signal exactly the remembered descendants that still hold their pid.
    ///
    /// A descendant that called `setsid` is outside the group, so terminating
    /// the group never reaches it. Only an identity match (same pid, same start
    /// time) is signalled: a reused pid belongs to a stranger.
    fn terminate_escaped(&mut self) {
        self.descendants.kill_live();
    }

    /// Attribute the descendants this operation owns outside its group.
    ///
    /// A darwin attribution keeps the descendant's own identity, which outlives
    /// the parent's exit, so this can run after the leader is gone; the
    /// remembered set is what proves an escape later. The pass costs a
    /// process-table read, hence the cadence.
    fn observe_descendants(&mut self) {
        if self.lost {
            return;
        }
        let Ok(now) = monotonic_millis() else {
            return;
        };
        if self.descendants_sampled_at != 0
            && now.saturating_sub(self.descendants_sampled_at) < ESCAPED_SAMPLE_MS
        {
            return;
        }
        self.descendants_sampled_at = now.max(1);
        self.descendants.observe(self.pid);
    }

    /// One attribution pass with no cadence, for a cancel, a release or the
    /// terminal record: the group sample names a member still inside its group,
    /// and the identity pass adopts any process whose parent identity is still
    /// owned.
    fn observe_descendants_now(&mut self) {
        if !self.lost {
            self.descendants.sample_groups(&[self.pid]);
            self.descendants.observe(self.pid);
        }
    }

    /// Samples the leader's own group with one libproc call, so a child that is
    /// still inside it is remembered before it can `setsid`.
    fn sample_group(&mut self) {
        if !self.lost {
            self.descendants.sample_groups(&[self.pid]);
        }
    }

    /// Attribute descendants when the kernel reported a fork or this step
    /// observed the exit; both are moments a child can start leaving the group.
    fn attribute_event(&mut self) {
        let forked = self.handle.drain_notices();
        if forked || self.exit.is_some() || self.lost {
            self.observe_descendants_now();
        }
    }

    /// The record's descendant census, in the shape every worker path reports.
    fn descendants_facts(&self) -> Value {
        let escaped = self.descendants.live().len();
        let detached = u32::try_from(escaped).unwrap_or(u32::MAX);
        let census = i32::try_from(self.pid)
            .ok()
            .and_then(ownership_core::worker_transport::group_census);
        match census {
            Some(census) => json!({
                "ownedLive": census.live,
                "ownedReaped": Value::Null,
                "zombies": census.zombies,
                "detachedUncertain": detached,
            }),
            None => json!({
                "ownedLive": Value::Null,
                "ownedReaped": Value::Null,
                "zombies": Value::Null,
                "detachedUncertain": Value::Null,
            }),
        }
    }

    /// Whether a remembered descendant is still the same live process.
    fn escaped_live(&self) -> bool {
        !self.descendants.live().is_empty()
    }

    /// Ends every output a cancellation interrupted, remembering the exact
    /// prefix it handed to the transport. A direction already closed by its own
    /// EOF keeps that clean end.
    fn abandon_outputs(&mut self, mut late: Option<(&mut Wire, u64)>) -> Result<(), String> {
        for output in &mut self.outputs {
            if output.opened && !output.closed {
                output.abandoned = true;
                if let Some((wire, epoch)) = &mut late {
                    Self::send_output_gap(wire, *epoch, &self.operation, output)?;
                }
            }
            output.closed = true;
        }
        Ok(())
    }

    fn abandoned_range(output: &Output) -> Value {
        json!({
            "streamNumber": output.number,
            "direction": output.direction,
            "from": output.offset,
            "to": output.offset,
            "cause": if output.faulted { "read-failure" } else { "cancel-discard" },
        })
    }

    fn output_gap(epoch: u64, operation: &str, output: &Output) -> Value {
        let mut gap = Self::abandoned_range(output);
        gap["v"] = json!(1);
        gap["epoch"] = json!(epoch);
        gap["kind"] = json!("gap");
        gap["direction"] = json!("out");
        gap["operationId"] = json!(operation);
        gap
    }

    fn send_output_gap(
        wire: &mut Wire,
        epoch: u64,
        operation: &str,
        output: &Output,
    ) -> Result<(), String> {
        let gap = Self::output_gap(epoch, operation, output);
        let bytes = serde_json::to_vec(&gap).map_err(|error| error.to_string())?;
        let header = FrameHeader {
            frame_type: frame_type::GAP,
            direction: Direction::Out,
            stream_number: output.number,
            byte_offset: output.offset,
            payload_length: bytes.len() as u32,
            incarnation_epoch: epoch,
        };
        wire.send(ChannelSide::Control, &header, &bytes)
    }

    /// The cancellation ranges the terminal record carries. `from` is the exact
    /// transport prefix; a tail the worker never read is uncountable and stays
    /// unnamed rather than guessed.
    fn abandoned_ranges(&self) -> Vec<Value> {
        self.outputs
            .iter()
            .filter(|output| output.abandoned)
            .map(Self::abandoned_range)
            .collect()
    }

    /// Output is complete only after every direction closed and none was
    /// abandoned at a cancellation.
    fn output_complete(&self) -> bool {
        self.outputs_closed() && !self.outputs.iter().any(|output| output.abandoned)
    }

    /// Sends one control `GAP` per abandoned direction and returns the ranges
    /// the terminal record also carries, so a lost live frame still fences the
    /// held data. A failed live frame never suppresses the record that repeats
    /// the same ranges.
    fn abandoned_output(&self, wire: &mut Wire, epoch: u64) -> Vec<Value> {
        for output in self.outputs.iter().filter(|output| output.abandoned) {
            let _ = send_control(
                wire,
                epoch,
                &Self::output_gap(epoch, &self.operation, output),
            );
        }
        self.abandoned_ranges()
    }

    fn pump_outputs(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        self.pump_outputs_reading(wire, epoch, &mut |fd, buffer| read_once(fd, buffer))
    }

    /// The output pump with its reader injectable, so a test can answer a
    /// native fault where the transport would answer one.
    fn pump_outputs_reading(
        &mut self,
        wire: &mut Wire,
        epoch: u64,
        read: &mut dyn FnMut(
            std::os::fd::BorrowedFd<'_>,
            &mut [u8],
        ) -> ownership_core::error::Result<ReadOutcome>,
    ) -> Result<(), String> {
        if self.cause == "cancelled" {
            // A cancel ends output service, as the Windows output loop stops on
            // its cancel flag: bytes already framed may still be held by the
            // broker, so the direction is declared at its exact transport prefix
            // and never claimed as a clean end.
            return self.abandon_outputs(self.terminal_sent.then_some((wire, epoch)));
        }
        let mut first_byte: Option<(u64, u64)> = None;
        for output in &mut self.outputs {
            if output.closed || !output.opened || output.unacked {
                continue;
            }
            let window = (output.credit as usize).min(READ_CHUNK);
            if window == 0 {
                continue;
            }
            let mut buffer = vec![0u8; window];
            match read(output.fd.as_fd(), &mut buffer) {
                Ok(ReadOutcome::Data(n)) if n > 0 => {
                    if first_byte.is_none() {
                        first_byte = Some((
                            output.number,
                            monotonic_millis().map_err(|error| error.to_string())?,
                        ));
                    }
                    let header = FrameHeader {
                        frame_type: frame_type::DATA,
                        direction: Direction::Out,
                        stream_number: output.number,
                        byte_offset: output.offset,
                        payload_length: n as u32,
                        incarnation_epoch: epoch,
                    };
                    wire.send(ChannelSide::Data, &header, &buffer[..n])?;
                    output.offset += n as u64;
                    output.credit -= n as u64;
                    output.unacked = true;
                }
                Ok(ReadOutcome::Data(_))
                | Ok(ReadOutcome::WouldBlock)
                | Ok(ReadOutcome::Interrupted) => {}
                // An orderly end of stream: the EOF frame fences the exact
                // framed prefix and the direction can report complete output.
                Ok(ReadOutcome::Closed) => {
                    let header = FrameHeader {
                        frame_type: frame_type::EOF,
                        direction: Direction::Out,
                        stream_number: output.number,
                        byte_offset: output.offset,
                        payload_length: 0,
                        incarnation_epoch: epoch,
                    };
                    wire.send(ChannelSide::Control, &header, &[])?;
                    output.closed = true;
                }
                // A read failure is not an EOF: nothing beyond the framed
                // prefix is known, so the direction ends undeclared â€” no EOF
                // frame â€” and the abandoned-evidence machinery declares the
                // exact prefix while the tail stays uncertain. outputComplete
                // is never true for a stream that ended this way.
                Err(_) => {
                    output.closed = true;
                    output.abandoned = true;
                    output.faulted = true;
                    if self.terminal_sent {
                        Self::send_output_gap(wire, epoch, &self.operation, output)?;
                    }
                }
            }
        }
        if let Some((number, at)) = first_byte {
            self.report_first_byte(wire, epoch, number, at)?;
        }
        Ok(())
    }

    /// Publishes the one-shot `native-first-byte` fact. A fact that would be
    /// unordered is dropped rather than clamped, exactly as the Windows output
    /// loop decides it.
    fn report_first_byte(
        &mut self,
        wire: &mut Wire,
        epoch: u64,
        number: u64,
        first_byte_at: u64,
    ) -> Result<(), String> {
        let opened_at = self
            .outputs
            .iter()
            .map(|output| output.opened_at)
            .filter(|at| *at != 0)
            .min()
            .unwrap_or(0);
        let Some(fact) = crate::dispatch_timing::first_byte_fact(
            &self.operation,
            epoch,
            number,
            self.spawn_returned_at,
            opened_at,
            first_byte_at,
            self.first_byte_sent,
        ) else {
            return Ok(());
        };
        self.first_byte_sent = true;
        send_control(wire, epoch, &fact)
    }

    fn pump_stdin(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let (Some(number), Some(writer)) = (self.stdin_number, self.stdin.as_mut()) else {
            return Ok(());
        };
        if self.queue.is_empty() {
            return Ok(());
        }
        match writer.write(&self.queue) {
            Ok(n) if n > 0 => {
                self.queue.drain(..n);
                self.written += n as u64;
                send_control(wire, epoch, &credit(epoch, number, n as u64))?;
            }
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) => {}
            // The child's read end is gone: what is queued can never be written.
            Err(_) => {
                self.queue.clear();
                self.stdin = None;
            }
        }
        Ok(())
    }

    fn observe_exit(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        if self.exit.is_some() || self.lost {
            return Ok(());
        }
        // Drain the child events the kernel queued at each fork before the exit
        // reap can consume them; the pid survives the parent's death.
        self.attribute_event();
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        match self.handle.observe(now) {
            Ok(Observed::Exited(fact)) => {
                let at = monotonic_millis().map_err(|error| error.to_string())?;
                self.exit = Some((fact, at));
                let exit = match fact {
                    ExitFact::Exited { code } => ByteExit::Exited { code },
                    ExitFact::Signaled {
                        signal,
                        core_dumped,
                    } => ByteExit::Signaled {
                        signal: signal_name(signal),
                        core_dumped,
                    },
                };
                let mut frame = byte_exit_frame(&self.operation, exit, at);
                frame["epoch"] = json!(epoch);
                frame["terminated"] = json!(self.cause != "exited");
                send_control(wire, epoch, &frame)?;
            }
            Ok(Observed::ReapedElsewhere) => {
                self.lost = true;
                self.cause = "lost";
            }
            Ok(Observed::Pending) | Err(_) => {}
        }
        // A fork or an exit is the moment a descendant can start leaving the
        // group; attribute it here, while the link still exists.
        self.attribute_event();
        Ok(())
    }

    /// Applies a pending stdin close once its final offset is written, or once
    /// the child, a cancel or a release makes further writes impossible.
    fn apply_close(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let Some(number) = self.stdin_number else {
            return Ok(());
        };
        if self.stdin_done {
            // A close retry recorded after the fence reconciled is answered
            // with the final state at once.
            if let Some((request, final_offset)) = self.close.take() {
                if self.close_applied == Some(final_offset) {
                    send_control(
                        wire,
                        epoch,
                        &json!({
                            "v": 1, "epoch": epoch, "kind": "close-ack",
                            "requestId": request,
                            "operationId": self.operation,
                            "streamNumber": number, "direction": "in",
                            "finalOffset": final_offset,
                            "acceptedBytes": self.accepted,
                            "writtenBytes": self.written,
                            "fence": "applied",
                        }),
                    )?;
                } else if self.close_failed == Some(final_offset) {
                    // The failed outcome replays exactly: same counters, same
                    // discarded range, never an upgrade to applied.
                    let written = self.written;
                    let accepted = self.accepted;
                    send_control(
                        wire,
                        epoch,
                        &json!({
                            "v": 1, "epoch": epoch, "kind": "close-ack",
                            "requestId": request,
                            "operationId": self.operation,
                            "streamNumber": number, "direction": "in",
                            "finalOffset": final_offset,
                            "acceptedBytes": accepted,
                            "writtenBytes": written,
                            "discarded": [{ "start": written, "end": accepted }],
                            "fence": "failed",
                        }),
                    )?;
                } else {
                    // A mismatched retry is answered as the conflict it is —
                    // never swallowed, never answered with the other offset's
                    // outcome.
                    send_control(
                        wire,
                        epoch,
                        &json!({
                            "v": 1, "epoch": epoch, "kind": "error",
                            "code": "STREAM_OFFSET_MISMATCH",
                            "message": "close final offset conflicts with the settled fence",
                            "streamNumber": number,
                        }),
                    )?;
                }
            }
            return Ok(());
        }
        let ended = self.exit.is_some() || self.lost || self.terminated || self.released;
        let Some((request, final_offset)) = self.close.clone() else {
            if ended {
                self.stdin = None;
                self.stdin_done = true;
                self.queue.clear();
            }
            return Ok(());
        };
        let satisfied = self.accepted >= final_offset && self.queue.is_empty();
        if !satisfied && !ended && self.stdin.is_some() {
            return Ok(());
        }
        self.stdin = None;
        self.stdin_done = true;
        self.close = None;
        // An applied outcome exists only after exact reconciliation: every
        // accepted byte was written and the fence is exactly the final offset.
        // Anything else is a failed fence with its exact discarded range —
        // never an applied lie over unwritten input.
        let reconciled =
            self.accepted == final_offset && self.written == final_offset && self.queue.is_empty();
        if reconciled {
            self.close_applied = Some(final_offset);
        } else {
            self.close_failed = Some(final_offset);
            self.queue.clear();
        }
        let written = self.written;
        let accepted = self.accepted;
        send_control(
            wire,
            epoch,
            &json!({
                "v": 1, "epoch": epoch, "kind": "close-ack",
                "requestId": request,
                "operationId": self.operation,
                "streamNumber": number, "direction": "in",
                "finalOffset": final_offset,
                "acceptedBytes": accepted,
                "writtenBytes": written,
                "discarded": if reconciled { json!([]) } else { json!([{ "start": written, "end": accepted }]) },
                "fence": if reconciled { "applied" } else { "failed" },
            }),
        )
    }

    fn check_deadline(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        if self.exit.is_some() || self.lost || self.terminal_sent || self.cause != "exited" {
            return Ok(());
        }
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        if now < self.deadline {
            return Ok(());
        }
        // Native ownership is revoked first; the notification follows.
        self.cause = "deadline";
        let _ = self.terminate();
        send_control(
            wire,
            epoch,
            &json!({
                "v": 1, "epoch": epoch, "kind": "deadline",
                "operationId": self.operation,
                "atNativeMs": monotonic_millis().map_err(|error| error.to_string())?,
            }),
        )
    }

    fn outputs_closed(&self) -> bool {
        self.outputs.iter().all(|output| output.closed)
    }

    /// The cleanup facts: only an observed empty scope with no pending I/O is
    /// complete and proved.
    /// The cancellation escalation behind a termination predicate: the intake
    /// that stopped, the graceful step bytes mode does not define, and the
    /// forced group cleanup that took its place.
    fn escalation(&self, cleanup_completed_at: u64) -> Value {
        if self.cancel_requested_at == 0 {
            return Value::Null;
        }
        json!({
            "gracefulAction": "unavailable",
            "gracefulDetail": "no platform graceful action for bytes mode",
            "requestedAtNativeMs": self.cancel_requested_at,
            "inputClosedAtNativeMs": self.input_closed_at,
            "discardedBytes": self.accepted.saturating_sub(self.written),
            "forcedAtNativeMs": self.forced_at,
            "forcedScope": if self.container.is_some() { "cgroup" } else { "process-group" },
            "cleanupCompletedAtNativeMs": cleanup_completed_at,
        })
    }

    fn cleanup(&self) -> Value {
        let emptiness = match self.container.as_ref() {
            Some(scope) => scope.emptiness().unwrap_or(JobEmptiness::Unknown),
            None => self.handle.process_group_emptiness(),
        };
        let pending_io = !self.queue.is_empty()
            || (self.stdin_number.is_some() && !self.stdin_done)
            || !self.outputs_closed();
        // Group emptiness is not scope emptiness: a descendant that left the
        // group is still this operation's, so it keeps the answer uncertain.
        let escaped = self.escaped_live();
        let empty = emptiness == JobEmptiness::Empty && !escaped;
        let complete = empty && !pending_io;
        json!({
            "scope": if self.container.is_some() { "cgroup" } else { "process-group" },
            "certainty": if complete { "proved" } else { "uncertain" },
            "termination": if self.terminated { "requested" } else { "not-requested" },
            "jobEmptiness": match emptiness {
                JobEmptiness::Empty => "empty",
                JobEmptiness::Active => "active",
                JobEmptiness::Unknown => "unknown",
            },
            "pendingIo": if pending_io { "pending" } else { "none" },
            "finalization": if complete { "complete" } else { "pending" },
        })
    }

    /// The record the broker parses, built from the facts this step sends.
    fn terminal_record(&self, epoch: u64, output_complete: bool, discards: &[Value]) -> Value {
        let cleanup = self.cleanup();
        let cleanup_completed_at = if cleanup["finalization"] == json!("complete") {
            ownership_core::monotonic_millis()
        } else {
            0
        };
        let stdin = match self.stdin_number {
            Some(_) if self.stdin_done => json!({
                "acceptedBytes": self.accepted,
                "writtenBytes": self.written,
                "discardedBytes": self.accepted.saturating_sub(self.written),
            }),
            _ => Value::Null,
        };
        json!({
            "v": 1, "epoch": epoch, "kind": "terminal-record",
            "operationId": self.operation,
            "cause": self.cause,
            "cleanup": cleanup,
            "descendants": self.descendants_facts(),
            "outputComplete": output_complete,
            "stdin": stdin,
            "discarded": discards,
            "escalation": self.escalation(cleanup_completed_at),
        })
    }

    /// Report a bounded exit snapshot even when a descendant holds output.
    /// A later stop still owes an exact end for any output the snapshot left open.
    fn publish_terminal(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        if self.exit.is_none() && !self.lost {
            return Ok(());
        }
        let stopping = self.cause != "exited" || self.released;
        if self.terminal_sent && (!stopping || self.outputs_closed()) {
            return Ok(());
        }
        if !self.outputs_closed() {
            let now = monotonic_millis().map_err(|error| error.to_string())?;
            let exited_at = match self.exit {
                Some((_, at)) => at,
                None => *self.output_wait_started_at.get_or_insert(now),
            };
            if now < exited_at.saturating_add(OUTPUT_WAIT_MS) {
                return Ok(());
            }
            if stopping {
                if self.terminal_sent {
                    return self.abandon_outputs(Some((wire, epoch)));
                }
                self.abandon_outputs(None)?;
            }
        }
        // A descendant that left the group must keep the terminal record from
        // claiming an empty scope.
        self.observe_descendants_now();
        let output_complete = self.output_complete();
        let terminal = json!({
            "v": 1, "epoch": epoch, "kind": "terminal", "operationId": self.operation,
        });
        let bytes = serde_json::to_vec(&terminal).map_err(|error| error.to_string())?;
        let header = FrameHeader {
            frame_type: frame_type::TERMINAL,
            direction: Direction::Out,
            stream_number: 0,
            byte_offset: 0,
            payload_length: bytes.len() as u32,
            incarnation_epoch: epoch,
        };
        wire.send(ChannelSide::Control, &header, &bytes)?;
        let discards = self.abandoned_output(wire, epoch);
        let record = self.terminal_record(epoch, output_complete, &discards);
        send_terminal_record(wire, epoch, &record)?;
        self.terminal_sent = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spawn_value() -> Value {
        json!({
            "kind": "spawn", "requestId": "s", "operationId": "op", "reservationId": 1,
            "executable": "/bin/echo", "argv": ["hi"], "cwd": "/",
            "env": { "A": "1" }, "stdin": { "mode": "closed" },
            "deadlineNativeMs": 10_000,
        })
    }

    #[test]
    fn a_byte_reserve_allocates_two_or_three_numbers_from_the_one_counter() {
        let mut ops = ByteOps::default();
        let (mut next_stream, mut next_reservation) = (3, 1);
        let request = json!({
            "kind": "reserve", "requestId": "r", "operationId": "op",
            "streams": { "stdin": true, "stdout": true, "stderr": true },
        });
        let ack = ops.reserve(&request, false, &mut next_stream, &mut next_reservation, 9);
        assert_eq!(ack["kind"], "reserve-ack");
        assert_eq!(ack["reservationId"], 1);
        assert_eq!(
            ack["streams"],
            json!({ "stdin": 3, "stdout": 4, "stderr": 5 })
        );
        assert_eq!(
            ack["outputCredit"]["stdout"]["producerBufferedBytes"],
            65_536
        );
        assert_eq!(next_stream, 6);
        let duplicate = ops.reserve(&request, false, &mut next_stream, &mut next_reservation, 9);
        assert_eq!(duplicate["accepted"], false);
        assert_eq!(duplicate["error"]["code"], "REQUEST_CONFLICT");
        let closed = json!({
            "kind": "reserve", "requestId": "r2", "operationId": "op2",
            "streams": { "stdin": false, "stdout": true, "stderr": true },
        });
        let ack = ops.reserve(&closed, false, &mut next_stream, &mut next_reservation, 9);
        assert_eq!(
            ack["streams"],
            json!({ "stdin": null, "stdout": 6, "stderr": 7 })
        );
        assert_eq!(ack["reservationId"], 2);
        let reference = json!({
            "kind": "reserve", "requestId": "r3", "operationId": "op3",
            "streams": { "stdin": false }, "referenceBytes": true,
        });
        let refused = ops.reserve(
            &reference,
            false,
            &mut next_stream,
            &mut next_reservation,
            9,
        );
        assert_eq!(refused["error"]["code"], "CAPABILITY_UNAVAILABLE");
        assert_eq!(next_stream, 8, "a refusal spends no number");
        let busy = ops.reserve(
            &json!({ "requestId": "r4", "operationId": "graph-op" }),
            true,
            &mut next_stream,
            &mut next_reservation,
            9,
        );
        assert_eq!(busy["error"]["code"], "REQUEST_CONFLICT");
    }

    #[test]
    fn a_spawn_parses_like_the_windows_service() {
        let plan = parse_spawn(&spawn_value(), 5_000).expect("plan");
        assert_eq!(plan.program, PathBuf::from("/bin/echo"));
        assert_eq!(plan.args, vec![OsString::from("hi")]);
        assert_eq!(plan.cwd, Some(PathBuf::from("/")));
        assert_eq!(
            plan.environment,
            vec![(OsString::from("A"), OsString::from("1"))]
        );
        assert_eq!(plan.stdin, ByteStdin::Closed);
        assert_eq!(plan.deadline, 10_000);

        let mut file = spawn_value();
        file["stdin"] = json!({ "mode": "file", "path": "/tmp/in" });
        assert_eq!(
            parse_spawn(&file, 0).expect("file").stdin,
            ByteStdin::File(PathBuf::from("/tmp/in"))
        );
        let refusals = [
            ("executable", Value::Null, "ARGUMENT_INVALID"),
            ("argv", json!([1]), "ARGUMENT_INVALID"),
            ("commandLine", json!("x"), "CAPABILITY_UNAVAILABLE"),
            ("env", Value::Null, "ENVIRONMENT_INVALID"),
            ("env", json!({ "A": 1 }), "ENVIRONMENT_INVALID"),
            ("deadlineNativeMs", json!(4_000), "DEADLINE_ELAPSED"),
        ];
        for (field, value, code) in refusals {
            let mut bad = spawn_value();
            if value.is_null() {
                bad.as_object_mut().expect("object").remove(field);
            } else {
                bad[field] = value;
            }
            match parse_spawn(&bad, 5_000) {
                Err((found, _)) => assert_eq!(found, code, "{field}"),
                Ok(_) => panic!("{field} must be refused"),
            }
        }
        assert!(stdin_requested(&json!({ "stdin": { "mode": "pipe" } })));
        assert!(stdin_requested(&json!({ "stdin": "pipe" })));
        assert!(!stdin_requested(&json!({ "stdin": { "mode": "file" } })));
    }
    /// Native qualification test: compiled only under `delegated-cgroup-tests`,
    /// and failing, never skipping, on a host without a delegated cgroup v2 scope.
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        feature = "delegated-cgroup-tests"
    ))]
    #[test]
    fn an_atomically_placed_byte_operation_is_proved_empty_and_retired() {
        use ownership_core::worker_transport::{deadline_after, discover_scope};
        let base = match discover_scope() {
            Ok(Some(scope)) => scope,
            Ok(None) => panic!("delegation probe found no writable delegated cgroup v2 scope"),
            Err(error) => panic!("delegation probe failed: {error}"),
        };
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![OsString::from("-c"), OsString::from("exit 0")];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::Available(base))
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        assert!(
            running.container.is_some(),
            "the launch is placed atomically"
        );
        let deadline = deadline_after(5_000).expect("deadline");
        loop {
            match running.handle.observe(deadline) {
                Ok(Observed::Exited(fact)) => {
                    running.exit = Some((fact, 0));
                    break;
                }
                Ok(Observed::Pending) => {}
                other => panic!("the placed child did not exit: {other:?}"),
            }
        }
        for output in &mut running.outputs {
            output.closed = true;
        }
        let cleanup = running.cleanup();
        assert_eq!(cleanup["scope"], "cgroup");
        assert_eq!(cleanup["jobEmptiness"], "empty");
        assert_eq!(cleanup["certainty"], "proved");
        let mut ops = ByteOps {
            running: vec![running],
            ..ByteOps::default()
        };
        ops.retire(0);
        assert!(ops.running.is_empty());
    }

    // Linux has no unique id to follow across `setsid`; its answer is a
    // delegated cgroup, so this shape is only attributable on darwin.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_reaped_byte_leader_does_not_settle_a_setsid_descendant() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        // The descendant stays in the leader's group for 200 ms before it calls
        // setsid, so the exit attribution still has a real member to remember.
        plan.args = vec![
            OsString::from("-c"),
            OsString::from(concat!(
                "perl -MPOSIX -e 'select(undef,undef,undef,0.2); POSIX::setsid(); ",
                "exec(\"sleep\",\"0.6\")' >/dev/null 2>&1 &"
            )),
        ];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while std::time::Instant::now() < deadline {
            running.observe_descendants();
            if running.exit.is_none() && !running.lost {
                let now = ownership_core::monotonic_millis();
                match running.handle.observe(now) {
                    Ok(Observed::Exited(fact)) => {
                        let at = ownership_core::monotonic_millis();
                        running.exit = Some((fact, at));
                    }
                    Ok(Observed::ReapedElsewhere) => running.lost = true,
                    Ok(Observed::Pending) | Err(_) => {}
                }
            }
            running.attribute_event();
            if running.exit.is_some() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(running.exit.is_some(), "the leader exited");
        // The descendant needs an unbounded-by-the-test moment to start and
        // call setsid; poll the reclassification instead of assuming a fixed
        // startup latency on any host.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut descendants = running.descendants_facts();
        while descendants["detachedUncertain"].as_u64().unwrap_or(0) == 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
            running.observe_descendants_now();
            descendants = running.descendants_facts();
        }
        assert!(
            descendants["detachedUncertain"].as_u64().unwrap_or(0) > 0,
            "the escaped descendant is remembered: {descendants}"
        );
        let cleanup = running.cleanup();
        assert_eq!(cleanup["jobEmptiness"], json!("empty"));
        assert_ne!(
            cleanup["certainty"],
            json!("proved"),
            "an escape is not proof: {cleanup}"
        );
    }

    /// The shape the broker actually launches: it writes the script to a file
    /// and runs `<shell> <script>`, with the exact command from ujg.test.ts:214.
    /// The descendant calls `setsid` at once, so only a pid captured at the fork
    /// can still own it after the leader exits.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_real_shell_launch_reports_its_setsid_descendant() {
        let path = std::env::temp_dir().join(format!("ujg-{}.sh", std::process::id()));
        std::fs::write(
            &path,
            concat!(
                "perl -MPOSIX -e 'POSIX::setsid(); exec(\"sleep\",\"0.6\")' ",
                ">/dev/null 2>&1 & echo started; exit 0\n"
            ),
        )
        .expect("script file");
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![path.clone().into_os_string()];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(600);
        while std::time::Instant::now() < deadline {
            running.observe_descendants();
            running.attribute_event();
            if running.exit.is_none() && !running.lost {
                let now = ownership_core::monotonic_millis();
                match running.handle.observe(now) {
                    Ok(Observed::Exited(fact)) => {
                        let at = ownership_core::monotonic_millis();
                        running.exit = Some((fact, at));
                    }
                    Ok(Observed::ReapedElsewhere) => running.lost = true,
                    Ok(Observed::Pending) | Err(_) => {}
                }
                running.attribute_event();
            }
            if running.exit.is_some() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let _ = std::fs::remove_file(&path);
        assert!(running.exit.is_some(), "the leader exited");
        // Exactly what publish_terminal does before it sends the record: one
        // attribution pass, then the record is built from these facts.
        running.observe_descendants_now();
        let record = running.terminal_record(0, true, &[]);
        assert_ne!(
            record["cleanup"]["certainty"],
            json!("proved"),
            "the published record never claims proof: {record}"
        );
        assert!(
            record["descendants"].is_object(),
            "the record carries the descendant block: {record}"
        );
        // The child calls setsid at once, so the identity kept at the record is
        // what still owns it after it leaves the group.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let after = running.descendants_facts();
        assert!(
            after["detachedUncertain"].as_u64().unwrap_or(0) > 0,
            "the setsid child is remembered by identity: {after}"
        );
    }

    /// A remembered descendant is dropped from the count once it exits: the
    /// identity is the process's own, so a dead pid cannot keep matching. The
    /// child stays in the leader's group for 200 ms so the group sample can
    /// remember it by that identity; it then calls `setsid`, leaves the group
    /// and exits, and the same pass must stop counting it.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_remembered_descendant_stops_counting_after_it_exits() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![
            OsString::from("-c"),
            OsString::from(concat!(
                "perl -MPOSIX -e 'select(undef,undef,undef,0.2); POSIX::setsid(); ",
                "exec(\"sleep\",\"0.4\")' >/dev/null 2>&1 &"
            )),
        ];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        // The production cadence: the group sample and the identity pass.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while std::time::Instant::now() < deadline {
            running.sample_group();
            running.observe_descendants();
            if running.exit.is_none() && !running.lost {
                let now = ownership_core::monotonic_millis();
                match running.handle.observe(now) {
                    Ok(Observed::Exited(fact)) => {
                        let at = ownership_core::monotonic_millis();
                        running.exit = Some((fact, at));
                    }
                    Ok(Observed::ReapedElsewhere) => running.lost = true,
                    Ok(Observed::Pending) | Err(_) => {}
                }
            }
            if running.exit.is_some() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(running.exit.is_some(), "the leader exited");
        // The child needs an unbounded-by-the-test moment to start and call
        // setsid; poll the reclassification instead of assuming a fixed
        // startup latency on any host.
        let escape_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        running.sample_group();
        running.observe_descendants();
        let mut before = running.descendants_facts();
        while before["detachedUncertain"].as_u64().unwrap_or(0) == 0
            && std::time::Instant::now() < escape_deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
            running.observe_descendants_now();
            before = running.descendants_facts();
        }
        let counted = running.descendants.live_pids();
        assert!(
            before["detachedUncertain"].as_u64().unwrap_or(0) > 0,
            "the child is remembered while it is outside the group: {before} pids {counted:?}"
        );
        // The same pass must drop it once it exits.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut after = running.descendants_facts();
        while after["detachedUncertain"].as_u64().unwrap_or(0) > 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(50));
            running.observe_descendants_now();
            after = running.descendants_facts();
        }
        assert_eq!(
            after["detachedUncertain"].as_u64(),
            Some(0),
            "the remembered descendant drops out after it exits: {after} pids {:?}",
            running.descendants.live_pids()
        );
    }

    #[test]
    fn a_refused_launch_keeps_its_own_class_and_a_missing_program_stays_a_lookup() {
        let program = PathBuf::from("/tmp/not-a-program");
        let refused = launch_refusal(&LaunchError::ExecFailed {
            errno: 8, // ENOEXEC
            program: program.clone(),
        });
        assert_eq!(refused.0, "NATIVE_LAUNCH_FAILED");
        let spawned = launch_refusal(&LaunchError::Spawn {
            errno: 13, // EACCES
            program: program.clone(),
        });
        assert_eq!(spawned.0, "NATIVE_LAUNCH_FAILED");
        let missing = launch_refusal(&LaunchError::ExecFailed {
            errno: ENOENT,
            program,
        });
        assert_eq!(missing.0, "PROGRAM_NOT_FOUND");
        let helper = launch_refusal(&LaunchError::Resource {
            operation: "pipe",
            errno: 24, // EMFILE
        });
        assert_eq!(helper.0, "NATIVE_ERROR");
    }

    #[test]
    fn a_cancelled_open_output_is_declared_at_its_transport_prefix() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![OsString::from("-c"), OsString::from("exit 0")];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        // The broker bound stdout and the worker framed a prefix before the
        // cancel; stderr already ended with its own EOF.
        running.outputs[0].opened = true;
        running.outputs[0].offset = 4_096;
        running.outputs[1].opened = true;
        running.outputs[1].closed = true;
        running.cause = "cancelled";
        running.abandon_outputs(None).unwrap();
        let ranges = running.abandoned_ranges();
        assert_eq!(
            ranges.len(),
            1,
            "only the interrupted direction is declared"
        );
        assert_eq!(ranges[0]["streamNumber"], json!(1));
        assert_eq!(ranges[0]["direction"], json!("stdout"));
        assert_eq!(ranges[0]["from"], json!(4_096));
        assert_eq!(ranges[0]["to"], json!(4_096));
        assert_eq!(ranges[0]["cause"], json!("cancel-discard"));
        assert!(
            !running.output_complete(),
            "an abandoned direction is never complete"
        );
        let record = running.terminal_record(7, running.output_complete(), &ranges);
        assert_eq!(record["discarded"], json!(ranges));
        assert_eq!(record["outputComplete"], json!(false));
        assert_eq!(record["cause"], json!("cancelled"));
        let _ = running.terminate();
        let deadline = ownership_core::worker_transport::deadline_after(5_000).expect("deadline");
        let _ = running.handle.observe(deadline);
    }

    /// One transport pair with the worker wire and the broker ends, for
    /// driving a running byte operation directly.
    fn byte_wire() -> (Wire, OwnedFd, OwnedFd) {
        let pair = ownership_core::worker_transport::create_pair().expect("create pair");
        let broker_control = pair.control.broker;
        let broker_data = pair.data.broker;
        let wire = Wire {
            control: pair.control.worker,
            data: pair.data.worker,
            lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                pair.lifeline.worker,
            ),
            control_in: Vec::new(),
            data_in: Vec::new(),
        };
        (wire, broker_control, broker_data)
    }

    fn collect_wire_frames(fd: &OwnedFd) -> Vec<(FrameHeader, Vec<u8>)> {
        use ownership_core::worker_transport::{
            deadline_after, recv_once, wait_readable, PollWait, RecvOutcome,
        };
        let mut frames = Vec::new();
        let mut pending: Vec<u8> = Vec::new();
        loop {
            let deadline = deadline_after(150).expect("deadline");
            match wait_readable(fd.as_fd(), deadline).expect("poll") {
                PollWait::Ready => {}
                _ => break,
            }
            let mut chunk = [0u8; 16_384];
            match recv_once(fd.as_fd(), &mut chunk).expect("recv") {
                RecvOutcome::Data(n) => pending.extend_from_slice(&chunk[..n]),
                _ => break,
            }
        }
        let mut cursor = 0;
        while pending.len() - cursor >= ownership_core::frame::HEADER_LEN {
            let header = FrameHeader::decode(&pending[cursor..]).expect("header");
            let take = ownership_core::frame::HEADER_LEN + header.payload_length as usize;
            assert!(pending.len() - cursor >= take, "a whole frame arrived");
            let payload = cursor + ownership_core::frame::HEADER_LEN;
            frames.push((header, pending[payload..cursor + take].to_vec()));
            cursor += take;
        }
        frames
    }

    fn collect_frames(fd: &OwnedFd) -> Vec<(u8, u64, u64)> {
        collect_wire_frames(fd)
            .into_iter()
            .map(|(header, _)| (header.frame_type, header.stream_number, header.byte_offset))
            .collect()
    }

    /// Starts the echo byte operation the spawn fixture names.
    fn start_echo_byte() -> RunningByte {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        // The broker binds every OPEN at once: these tests drive the read
        // classification, not the open handshake.
        for output in running.outputs.iter_mut() {
            output.opened = true;
        }
        running
    }

    #[test]
    fn released_byte_child_stays_owned_until_a_proved_retry() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sleep");
        plan.args = vec![OsString::from("10")];
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: None,
            stdout: 1,
            stderr: 2,
        };
        let running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        let mut ops = ByteOps {
            running: vec![running],
            ..ByteOps::default()
        };
        let (mut wire, _broker_control, _broker_data) = byte_wire();
        let (first, _) = ops.release("op").expect("owned child");
        assert_eq!(first["finalization"], "pending");
        assert_eq!(ops.running.len(), 1);
        let deadline = monotonic_millis().unwrap() + 5_000;
        loop {
            ops.step(&mut wire, 9).expect("serve the release");
            let running = ops.running.first().expect("retain until RELEASE retry");
            if running.terminal_sent && running.cleanup()["finalization"] == "complete" {
                break;
            }
            assert!(
                monotonic_millis().unwrap() < deadline,
                "cleanup did not settle"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let (proved, _) = ops.release("op").expect("proof on explicit retry");
        assert_eq!(proved["certainty"], "proved");
        assert_eq!(proved["finalization"], "complete");
        assert!(
            ops.release("op").is_none(),
            "the proved reply retires the record"
        );
    }

    #[test]
    fn a_natural_exit_reports_pending_output_and_delivers_descendant_bytes_later() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![
            OsString::from("-c"),
            OsString::from("exec 3<&0; (IFS= read -r line <&3 && printf '%s' \"$line\") &"),
        ];
        plan.stdin = ByteStdin::Pipe;
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: Some(1),
            stdout: 2,
            stderr: 3,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None).expect("launch");
        let mut descendant_gate = running.stdin.take().expect("descendant input");
        running.outputs[0].opened = true;
        let deadline = monotonic_millis().unwrap() + 5_000;
        let Ok(Observed::Exited(fact)) = running.handle.observe(deadline) else {
            panic!("the root must exit before the descendant is released");
        };
        assert!(matches!(fact, ExitFact::Exited { code: 0 }));
        running.exit = Some((
            fact,
            monotonic_millis().unwrap().saturating_sub(OUTPUT_WAIT_MS),
        ));
        let (mut wire, broker_control, broker_data) = byte_wire();
        running.publish_terminal(&mut wire, 9).unwrap();
        assert!(running.terminal_sent);
        assert!(!running.outputs[0].closed);
        let record: Value = collect_wire_frames(&broker_control)
            .iter()
            .find(|(header, _)| header.frame_type == frame_type::TERMINAL_RECORD)
            .map(|(_, payload)| serde_json::from_slice(payload).expect("terminal record"))
            .expect("the bounded terminal record");
        assert_eq!(record["outputComplete"], false);
        assert_eq!(record["discarded"], json!([]));

        descendant_gate
            .write_all(b"late\n")
            .expect("release descendant");
        drop(descendant_gate);
        let deadline = monotonic_millis().unwrap() + 2_000;
        while !running.outputs[0].closed {
            running
                .pump_outputs(&mut wire, 9)
                .expect("pump late output");
            acknowledge_all(&mut running);
            assert!(
                monotonic_millis().unwrap() < deadline,
                "stdout must reach EOF"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let data = collect_wire_frames(&broker_data);
        assert!(data.iter().any(|(header, payload)| {
            header.frame_type == frame_type::DATA
                && header.stream_number == 2
                && header.byte_offset == 0
                && payload == b"late"
        }));
    }

    #[test]
    fn a_reaped_byte_child_settles_queued_input_and_abandons_only_open_output() {
        let mut plan = parse_spawn(&spawn_value(), 0).expect("plan");
        plan.program = PathBuf::from("/bin/sh");
        plan.args = vec![OsString::from("-c"), OsString::from("exit 0")];
        plan.stdin = ByteStdin::Pipe;
        plan.deadline = u64::MAX;
        let reservation = ByteReservation {
            operation: "op".into(),
            stdin: Some(1),
            stdout: 2,
            stderr: 3,
        };
        let mut running = start(&plan, &reservation, "op", &Delegation::None)
            .unwrap_or_else(|(code, message)| panic!("start refused: {code}: {message}"));
        let deadline = monotonic_millis().unwrap() + 5_000;
        let Ok(Observed::Exited(fact)) = running.handle.observe(deadline) else {
            panic!("fixture child did not exit");
        };
        running.exit = Some((
            fact,
            monotonic_millis().unwrap().saturating_sub(OUTPUT_WAIT_MS),
        ));
        running.queue.extend_from_slice(b"cd");
        running.accepted = 4;
        running.written = 2;
        running.close = Some(("fence".into(), 4));
        running.outputs[0].closed = true;
        running.outputs[1].opened = true;
        running.outputs[1].offset = 7;
        let (mut wire, broker_control, _broker_data) = byte_wire();
        running.publish_terminal(&mut wire, 9).unwrap();
        assert!(running.terminal_sent);
        assert!(!running.outputs[1].closed);
        assert!(running.abandoned_ranges().is_empty());
        let initial = collect_frames(&broker_control);
        assert!(initial
            .iter()
            .any(|(kind, _, _)| *kind == frame_type::TERMINAL_RECORD));
        let mut ops = ByteOps {
            running: vec![running],
            ..ByteOps::default()
        };
        let (pending, _) = ops.release("op").expect("record with pending I/O");
        assert_eq!(pending["pendingIo"], "pending");
        assert_eq!(
            ops.accept_stdin(1, 4, b"x"),
            Some(Err("STREAM_OFFSET_MISMATCH"))
        );
        let running = &mut ops.running[0];
        running.apply_close(&mut wire, 9).unwrap();
        running.publish_terminal(&mut wire, 9).unwrap();
        assert!(running.queue.is_empty());
        assert_eq!(running.close_failed, Some(4));
        let discards = running.abandoned_ranges();
        assert_eq!(discards.len(), 1);
        assert_eq!(discards[0]["streamNumber"], 3);
        assert_eq!(discards[0]["from"], 7);
        let after = collect_wire_frames(&broker_control);
        let gaps: Vec<_> = after
            .iter()
            .filter(|(header, _)| header.frame_type == frame_type::GAP)
            .collect();
        assert_eq!(gaps.len(), 1);
        let (header, payload) = gaps[0];
        assert_eq!(header.stream_number, 3);
        assert_eq!(header.byte_offset, 7);
        let gap: Value = serde_json::from_slice(payload).expect("gap payload");
        assert_eq!(gap["from"], 7);
        assert_eq!(gap["to"], 7);
        assert!(!after
            .iter()
            .any(|(header, _)| header.frame_type == frame_type::TERMINAL_RECORD));
        let record = running.terminal_record(9, running.output_complete(), &discards);
        assert_eq!(record["stdin"]["discardedBytes"], 2);
        assert_eq!(record["outputComplete"], false);
        assert_eq!(record["cause"], "exited");
        assert_eq!(ops.accept_stdin(1, 4, b"x"), Some(Err("STREAM_CLOSED")));
        let (proved, _) = ops.release("op").expect("proof after native I/O settles");
        assert_eq!(proved["finalization"], "complete");
    }

    /// The broker answers every frame at once: the unacked latch never holds
    /// the pump back in these tests.
    fn acknowledge_all(running: &mut RunningByte) {
        for output in running.outputs.iter_mut() {
            output.unacked = false;
        }
    }

    #[test]
    fn a_read_fault_preserves_the_framed_prefix_and_never_claims_complete_output() {
        use std::os::fd::AsRawFd;
        let mut running = start_echo_byte();
        let stdout_fd = running
            .outputs
            .iter()
            .find(|output| output.direction == "stdout")
            .expect("stdout output")
            .fd
            .as_raw_fd();
        let stdout_number = running
            .outputs
            .iter()
            .find(|output| output.direction == "stdout")
            .expect("stdout output")
            .number;
        let (mut wire, broker_control, broker_data) = byte_wire();
        // The injected reader answers one data chunk for stdout, then faults
        // it forever; every other descriptor reads the real pipe.
        let mut served = false;
        let mut inject = move |fd: std::os::fd::BorrowedFd<'_>, buffer: &mut [u8]| {
            if fd.as_raw_fd() == stdout_fd {
                if !served {
                    served = true;
                    buffer[..3].copy_from_slice(b"abc");
                    return Ok(ReadOutcome::Data(3));
                }
                return Err(ownership_core::error::CoreError::new(
                    "injected-fault",
                    "the injected reader fault",
                ));
            }
            read_once(fd, buffer)
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(2_000);
        loop {
            running
                .pump_outputs_reading(&mut wire, 9, &mut inject)
                .expect("pump");
            let faulted = running
                .outputs
                .iter()
                .any(|output| output.direction == "stdout" && output.abandoned);
            if faulted {
                break;
            }
            acknowledge_all(&mut running);
            assert!(
                std::time::Instant::now() < deadline,
                "the fault must abandon the direction"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let stdout = running
            .outputs
            .iter()
            .find(|output| output.direction == "stdout")
            .expect("stdout");
        assert_eq!(
            stdout.offset, 3,
            "the framed prefix stands at its exact offset"
        );
        assert!(stdout.closed, "the faulted direction is closed");
        assert!(stdout.abandoned, "the faulted direction is abandoned");
        assert!(
            !running.output_complete(),
            "a stream fault must never claim complete output"
        );
        let control = collect_frames(&broker_control);
        assert!(
            !control
                .iter()
                .any(|(kind, number, _)| *kind == frame_type::EOF && *number == stdout_number),
            "no EOF frame may fence a faulted stream: {control:?}"
        );
        let data = collect_frames(&broker_data);
        assert!(
            data.iter()
                .any(|(kind, number, offset)| *kind == frame_type::DATA
                    && *number == stdout_number
                    && *offset == 0),
            "the exact prefix crossed the transport: {data:?}"
        );
    }

    #[test]
    fn a_normal_eof_reports_complete_output() {
        let mut running = start_echo_byte();
        let (mut wire, broker_control, _broker_data) = byte_wire();
        // The control: every read passes through to the real descriptor, so
        // echo's short write ends in a genuine end of stream.
        let mut passthrough =
            move |fd: std::os::fd::BorrowedFd<'_>, buffer: &mut [u8]| read_once(fd, buffer);
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(2_000);
        while !running.output_complete() {
            running
                .pump_outputs_reading(&mut wire, 9, &mut passthrough)
                .expect("pump");
            acknowledge_all(&mut running);
            assert!(
                std::time::Instant::now() < deadline,
                "echo's output ends in a clean EOF quickly"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let control = collect_frames(&broker_control);
        for direction in ["stdout", "stderr"] {
            let output = running
                .outputs
                .iter()
                .find(|output| output.direction == direction)
                .expect("output");
            assert!(output.closed, "{direction} closed by its EOF");
            assert!(!output.abandoned, "{direction} never abandoned");
            assert!(
                control
                    .iter()
                    .any(|(kind, number, _)| *kind == frame_type::EOF && *number == output.number),
                "the EOF frame fences the clean end of {direction}: {control:?}"
            );
        }
    }
}
