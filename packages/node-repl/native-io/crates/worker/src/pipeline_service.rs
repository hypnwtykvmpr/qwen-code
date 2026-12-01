//! Graph reserve/spawn dispatch for the native worker.
//!
//! One graph owns one Job and one indexed stream matrix. Only the final stdout
//! and each stderr are exposed readers; every interior edge number is an
//! accounting identity with no callback. The graph library owns launch and raw
//! exit facts; this module owns wire frames, readers, the input fence and exact
//! cleanup.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ownership_core::error::CoreError;
use ownership_core::frame::{frame_type, Direction};
use ownership_core::{
    monotonic_millis, ChildProcess, Environment, Job, PipeReader, PipeWriter, ReadOutcome,
};
use ownership_core::{
    PipelineRelay, RelayConsumerClosure, RelayPoll, RelayProducerEof, RelaySettlement,
};
use ownership_worker::{
    claim_cause, claim_harvested_failure, decide_deadline, decide_due_deadline, decide_extension,
    pipeline_demand, CompletionMode, Pipeline, PipelineCapacity, PipelineCause,
    PipelineDeadlineFact, PipelineDecisionState, PipelineInput, PipelineIntent, PipelineParts,
    PipelineSpec, PipelineStageRecord, PipelineStageSpec, PipelineStageState, PipelineTermination,
    StageObservation, MAX_SAFE_NATIVE_MS,
};
use serde_json::{json, Value};

use super::{
    allocate_stream_number, stream_of, IoBudget, Shared, StreamState, OUTPUT_CREDIT_INITIAL,
    STDIN_CREDIT_INITIAL,
};

const POLL_INTERVAL_MS: u64 = 20;
const OUTPUT_WAIT_MS: u64 = 2_000;
const RELEASE_WAIT_MS: u64 = 5_000;

/// The exact production publication boundary shared by every pipeline service
/// decision. Production binds it to the worker control outbox; a bounded test
/// driver can bind a deterministic sink without a transport, so maintenance,
/// arbitration and publication paths are exercised directly.
pub trait StatusSink: Send + Sync {
    /// Enqueues one control frame. False means the frame was refused and no
    /// fact may be marked published.
    fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool;

    fn status(&self, payload: &Value) -> bool {
        self.control(frame_type::STATUS, 0, payload)
    }

    /// Frame with an exact header byte offset (terminal EOF facts).
    fn control_at(&self, frame_type: u8, stream: u64, _byte_offset: u64, payload: &Value) -> bool {
        self.control(frame_type, stream, payload)
    }
}

#[derive(Clone)]
pub struct ServiceLink {
    pub epoch: u64,
    pub shutdown: Arc<AtomicBool>,
    sink: Arc<dyn StatusSink>,
}

impl ServiceLink {
    pub fn new(epoch: u64, shutdown: Arc<AtomicBool>, sink: Arc<dyn StatusSink>) -> Self {
        Self {
            epoch,
            shutdown,
            sink,
        }
    }

    pub fn status(&self, payload: &Value) -> bool {
        self.sink.status(payload)
    }

    pub fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
        self.sink.control(frame_type, stream, payload)
    }

    pub fn control_at(
        &self,
        frame_type: u8,
        stream: u64,
        byte_offset: u64,
        payload: &Value,
    ) -> bool {
        self.sink
            .control_at(frame_type, stream, byte_offset, payload)
    }

    /// The existing structured error envelope on the same publication path, so
    /// a collateral error cannot be recorded separately from its facts.
    pub fn error(&self, code: &str, message: &str, stream: Option<u64>) -> bool {
        let mut payload = json!({
            "v": 1,
            "epoch": self.epoch,
            "kind": "error",
            "code": code,
            "message": message,
        });
        if let Some(stream) = stream {
            payload["streamNumber"] = json!(stream);
        }
        self.control(frame_type::ERROR, 0, &payload)
    }
}

#[derive(Clone)]
pub struct StageStreams {
    pub index: usize,
    pub stdin: Option<u64>,
    pub stdout: u64,
    pub stderr: u64,
}

pub struct IoCharge {
    budget: Arc<Mutex<IoBudget>>,
    threads: usize,
    released: bool,
}

impl IoCharge {
    fn promote_to_live(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(self.threads);
        budget.live += self.threads;
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(self.threads);
    }
}

impl Drop for IoCharge {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct PipelineReservation {
    pub completion: CompletionMode,
    pub stages: Vec<StageStreams>,
    pub graph_stdin: Option<u64>,
    pub processes: usize,
    pub stream_numbers: usize,
    pub io_threads: usize,
    pub charge: IoCharge,
}

impl PipelineReservation {
    pub fn promote_to_live(&mut self) {
        self.charge.promote_to_live();
    }
}

pub struct IoNames {
    pub stdin: Option<u64>,
    pub stdout: u64,
    pub stderr: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageFact {
    exit_code: u32,
    at_native_ms: u64,
    terminated: bool,
    timed_out: bool,
}

#[derive(Clone)]
pub struct StageFactSlot {
    pub candidate: Option<StageFact>,
    pub published: bool,
}

pub struct RelaySlot {
    edge_index: usize,
    relay: PipelineRelay,
    started: bool,
    eof_published: bool,
    closure_published: bool,
    settlement_published: bool,
    /// The complete settlement wire fact, created once and reused by every
    /// retry and every snapshot so its timestamp and error cannot change.
    settlement_fact: Option<Value>,
    close_authorized: bool,
    uncertain: bool,
    settled_clean: bool,
    guard: Option<ThreadChargeGuard>,
}

#[derive(Default)]
pub struct ConsumerSnapshot {
    eofs: Vec<Option<Value>>,
    closures: Vec<Option<Value>>,
    settlements: Vec<Option<Value>>,
    retirements: Vec<Value>,
    stops: Vec<Option<Value>>,
}

impl ConsumerSnapshot {
    fn new(edges: usize, stages: usize) -> Self {
        Self {
            eofs: (0..edges).map(|_| None).collect(),
            closures: (0..edges).map(|_| None).collect(),
            settlements: (0..edges).map(|_| None).collect(),
            retirements: Vec::new(),
            stops: (0..stages).map(|_| None).collect(),
        }
    }

    fn json(&self) -> Value {
        let compact =
            |values: &Vec<Option<Value>>| Value::Array(values.iter().flatten().cloned().collect());
        json!({
            "producerEofs": compact(&self.eofs),
            "closures": compact(&self.closures),
            "retirements": Value::Array(self.retirements.clone()),
            "stops": compact(&self.stops),
            "settlements": compact(&self.settlements),
        })
    }
}

pub struct StopState {
    pub decision_sequence: u64,
    pub revision: u64,
    pub completed: bool,
    pub next_attempt_ms: u64,
    /// The exact committed disposition: only a live root may manage an exit.
    pub root: &'static str,
    /// Monotonic time of the decision; an exit first observed before this is a
    /// prior/outside failure, never a managed one.
    pub decided_at: u64,
    pub pending_fact: Option<Value>,
    pub pending_revision: u64,
}

pub struct StagedRetirement {
    fact: Value,
    sequence: u64,
    at: u64,
    cut: usize,
    edge_index: usize,
    targets: Vec<(usize, &'static str)>,
}

pub struct RetirementState {
    next_sequence: u64,
    last_cut: usize,
    targeted: Vec<bool>,
    staged: Option<StagedRetirement>,
    stops: Vec<Option<StopState>>,
}

impl RetirementState {
    fn new(stages: usize) -> Self {
        Self {
            next_sequence: 1,
            last_cut: 0,
            targeted: (0..stages).map(|_| false).collect(),
            staged: None,
            stops: (0..stages).map(|_| None).collect(),
        }
    }
}

/// One whole-graph stop transaction. `revision` advances for every accepted
/// request; `in_flight` covers the native call and its flag commit.
#[derive(Default)]
pub struct StopRequest {
    revision: u64,
    in_flight: bool,
}

/// What a failed fence settled at: the original final offset with the
/// accepted and written counts of its acknowledgement. Retries replay exactly
/// this; nothing about it is recomputed from the live counters.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FailedFenceOutcome {
    pub final_offset: u64,
    pub accepted: u64,
    pub written: u64,
}

/// The done-stream close answer for the graph lane, decided in one pure
/// place: a matching retry replays the retained outcome exactly, a changed
/// offset after either outcome is the conflict, and a done stream that never
/// held a fence is closed â€” never silently swallowed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DoneCloseAnswer {
    Applied,
    Failed,
    Conflict,
    Closed,
}

fn done_close_answer(
    applied: Option<u64>,
    failed: Option<u64>,
    final_offset: u64,
) -> DoneCloseAnswer {
    if applied == Some(final_offset) {
        DoneCloseAnswer::Applied
    } else if failed == Some(final_offset) {
        DoneCloseAnswer::Failed
    } else if applied.is_some() || failed.is_some() {
        DoneCloseAnswer::Conflict
    } else {
        DoneCloseAnswer::Closed
    }
}

pub struct PipelineState {
    pub operation_id: String,
    pub job: Job,
    pub matrix: Vec<StageStreams>,
    pub stages: Mutex<Vec<PipelineStageRecord>>,
    pub streams: IoNames,
    pub stdout: Mutex<Option<PipeReader>>,
    pub stderr: Mutex<Vec<Option<PipeReader>>>,
    pub stdin: Mutex<Option<PipeWriter>>,
    pub partial: bool,
    pub stage_deadlines: Vec<Option<u64>>,
    /// Completion mode; consumer-only fields below are inert in strict mode.
    pub completion: CompletionMode,
    /// The one decision state: current graph bound, retained deadline fact,
    /// first cause, successful-enqueue flag and terminal commitment.
    pub decision: Arc<Mutex<PipelineDecisionState>>,
    pub relays: Mutex<Vec<RelaySlot>>,
    pub relay_busy: AtomicBool,
    pub launch_committed: AtomicBool,
    pub consumer: Mutex<ConsumerSnapshot>,
    pub retirement: Mutex<RetirementState>,
    /// Serializes deadline STATUS enqueue attempts so no collateral frame can
    /// overtake a retained decision.
    pub deadline_publish: Mutex<()>,
    /// A failure-caused refusal prepared but withheld until its winning raw
    /// stage exit is actually published.
    pub spawn_ack: Mutex<Option<Value>>,
    pub cancel: Arc<AtomicBool>,
    pub termination: Mutex<PipelineTermination>,
    /// The whole-graph stop transaction. `in_flight` is set before the native
    /// observation/termination and cleared only after the outcome and any
    /// warranted flags are committed, so a first exit observed during the
    /// request is deferred instead of freezing a stale flag. No native call is
    /// made while this lock is held.
    pub stop_request: Mutex<StopRequest>,
    pub released: AtomicBool,
    pub releasing: AtomicBool,
    pub terminal_sent: AtomicBool,
    pub io_workers: AtomicUsize,
    pub output_open: AtomicUsize,
    pub output_done: Mutex<bool>,
    pub output_cv: Condvar,
    pub threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    pub stdin_queue: Mutex<VecDeque<(u64, Vec<u8>)>>,
    pub stdin_cv: Condvar,
    pub stdin_closed: AtomicBool,
    pub stdin_done: AtomicBool,
    pub stdin_accepted: AtomicU64,
    pub stdin_written: AtomicU64,
    pub close_request: Mutex<Option<String>>,
    pub close_final: Mutex<Option<u64>>,
    /// The final offset a reconciled close applied, retained so a retry is
    /// answered after the writer thread is gone.
    pub close_applied: Mutex<Option<u64>>,
    pub close_failed: Mutex<Option<FailedFenceOutcome>>,
    pub facts: Mutex<Vec<StageFactSlot>>,
    pub publish_cv: Condvar,
    pub final_exit_fact: Mutex<Option<StageFact>>,
    pub terminal_frame_sent: AtomicBool,
    pub exit_sent: AtomicBool,
    pub output_failed: AtomicBool,
    /// The graph creation return the first-byte interval is measured from.
    pub spawn_returned_at: u64,
    /// One fact per graph, from whichever exposed output read the first byte.
    pub first_byte_sent: AtomicBool,
}

pub fn state_of(shared: &Arc<Shared>, operation: &str) -> Option<Arc<PipelineState>> {
    shared
        .pipelines
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(operation)
        .cloned()
}

fn operation_error(code: &str, phase: &str, message: &str, retryable: bool) -> Value {
    json!({
        "code": code,
        "phase": phase,
        "message": message,
        "retryable": retryable,
    })
}

fn reject_reserve(
    shared: &Arc<Shared>,
    request_id: &str,
    code: &str,
    message: &str,
) -> super::Result<()> {
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
        "requestId": request_id, "accepted": false,
        "error": operation_error(code, "admission", message, code == "CAPACITY_EXCEEDED"),
    }))
}

fn reject_spawn(
    shared: &Arc<Shared>,
    request_id: &str,
    operation: &str,
    code: &str,
    message: &str,
    rows: Value,
) -> super::Result<()> {
    shared.send_status(&json!({
        "v": 1, "epoch": shared.epoch, "kind": "spawn-pipeline-ack",
        "requestId": request_id, "operationId": operation, "accepted": false,
        "error": operation_error(code, "launch", message, code == "CAPACITY_EXCEEDED"),
        "stages": rows,
    }))
}

fn request_rows(value: &Value, code: &str, message: &str) -> Value {
    let Some(rows) = value.get("stages").and_then(Value::as_array) else {
        return Value::Array(Vec::new());
    };
    Value::Array(
        rows.iter()
            .enumerate()
            .map(|(position, row)| {
                let index = row
                    .get("index")
                    .and_then(Value::as_u64)
                    .unwrap_or(position as u64);
                json!({
                    "index": index,
                    "state": if position == 0 { "failed" } else { "not-launched" },
                    "pid": null,
                    "error": if position == 0 {
                        operation_error(code, "launch", message, false)
                    } else {
                        Value::Null
                    },
                })
            })
            .collect(),
    )
}

fn rejection_rows(reservation: &PipelineReservation, code: &str, message: &str) -> Value {
    Value::Array(
        reservation
            .stages
            .iter()
            .map(|stage| {
                let first = stage.index == 0;
                json!({
                    "index": stage.index,
                    "state": if first { "failed" } else { "not-launched" },
                    "pid": null,
                    "error": if first {
                        operation_error(code, "launch", message, false)
                    } else {
                        Value::Null
                    },
                })
            })
            .collect(),
    )
}

/// Parses `limits.threads` and `limits.processes`; a missing or invalid value
/// is refused, never replaced by a larger default.
fn graph_limits(value: &Value) -> Result<(usize, usize), (&'static str, &'static str)> {
    let limits = value.get("limits").and_then(Value::as_object).ok_or((
        "ARGUMENT_INVALID",
        "limits are required for a graph reservation",
    ))?;
    let threads = limits
        .get("threads")
        .and_then(Value::as_object)
        .ok_or(("ARGUMENT_INVALID", "limits.threads is required"))?;
    let per_worker = threads
        .get("blockingPoolPerWorker")
        .and_then(Value::as_u64)
        .ok_or((
            "ARGUMENT_INVALID",
            "limits.threads.blockingPoolPerWorker is required",
        ))?;
    let derived = threads
        .get("derivedGlobalBlockingMax")
        .and_then(Value::as_u64)
        .unwrap_or(per_worker);
    let processes = limits
        .get("processes")
        .and_then(Value::as_object)
        .and_then(|processes| processes.get("global"))
        .and_then(Value::as_u64)
        .ok_or(("ARGUMENT_INVALID", "limits.processes.global is required"))?;
    Ok(((per_worker.min(derived)) as usize, processes as usize))
}

fn stage_inputs(value: &Value) -> Result<Vec<String>, (&'static str, &'static str)> {
    let stages = value
        .get("graph")
        .and_then(|graph| graph.get("stages"))
        .and_then(Value::as_array)
        .ok_or(("ARGUMENT_INVALID", "graph.stages must be an array"))?;
    let mut inputs = Vec::with_capacity(stages.len());
    for (index, stage) in stages.iter().enumerate() {
        let stage = stage
            .as_object()
            .ok_or(("ARGUMENT_INVALID", "a graph stage must be an object"))?;
        if stage.get("index").and_then(Value::as_u64) != Some(index as u64) {
            return Err((
                "ARGUMENT_INVALID",
                "graph stage indices must be contiguous from zero",
            ));
        }
        let stdin = stage
            .get("stdin")
            .and_then(Value::as_str)
            .ok_or(("ARGUMENT_INVALID", "a graph stage needs its stdin shape"))?;
        if index > 0 && stdin != "pipe" {
            return Err((
                "ARGUMENT_INVALID",
                "only stage zero may declare closed or file stdin",
            ));
        }
        if !matches!(stdin, "closed" | "file" | "pipe") {
            return Err((
                "ARGUMENT_INVALID",
                "a graph stdin shape must be closed, file or pipe",
            ));
        }
        inputs.push(stdin.to_string());
    }
    Ok(inputs)
}

pub fn reserve(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    if operation.is_empty() {
        return reject_reserve(
            shared,
            request_id,
            "ARGUMENT_INVALID",
            "operationId is required",
        );
    }
    if value.get("referenceBytes").and_then(Value::as_bool) == Some(true) {
        return reject_reserve(
            shared,
            request_id,
            "CAPABILITY_UNAVAILABLE",
            "reference stdio is unavailable for a graph reservation",
        );
    }
    if value
        .get("graph")
        .and_then(|graph| graph.get("kind"))
        .and_then(Value::as_str)
        != Some("pipeline")
    {
        return reject_reserve(
            shared,
            request_id,
            "ARGUMENT_INVALID",
            "graph.kind must be pipeline",
        );
    }
    let inputs = match stage_inputs(value) {
        Ok(inputs) => inputs,
        Err((code, message)) => return reject_reserve(shared, request_id, code, message),
    };
    let graph_stdin_pipe = inputs.first().map(|shape| shape == "pipe").unwrap_or(false);
    let (thread_cap, process_cap) = match graph_limits(value) {
        Ok(limits) => limits,
        Err((code, message)) => return reject_reserve(shared, request_id, code, message),
    };
    let completion = match value.get("completion").and_then(Value::as_str) {
        None => CompletionMode::Strict,
        Some("strict") => CompletionMode::Strict,
        Some("consumer") => CompletionMode::Consumer,
        _ => {
            return reject_reserve(
                shared,
                request_id,
                "ARGUMENT_INVALID",
                "completion must be strict or consumer",
            )
        }
    };
    let demand = match pipeline_demand(
        inputs.len(),
        &if graph_stdin_pipe {
            PipelineInput::Pipe
        } else {
            PipelineInput::Closed
        },
        completion,
    ) {
        Ok(demand) => demand,
        Err(error) => return reject_reserve(shared, request_id, error.code(), error.message()),
    };
    if demand.processes > process_cap {
        return reject_reserve(
            shared,
            request_id,
            "CAPACITY_EXCEEDED",
            &format!(
                "pipeline processes {} exceed the passed process budget {process_cap}",
                demand.processes
            ),
        );
    }
    let thread_need = demand.io_threads + 2;
    if thread_need > thread_cap {
        return reject_reserve(
            shared,
            request_id,
            "CAPACITY_EXCEEDED",
            &format!(
                "pipeline needs {thread_need} threads (readers, writer, launch and waiter) but the passed worker budget is {thread_cap}"
            ),
        );
    }
    {
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        if budget.live + budget.pending + thread_need > thread_cap {
            return reject_reserve(
                shared,
                request_id,
                "CAPACITY_EXCEEDED",
                "the worker blocking I/O budget is already committed",
            );
        }
        budget.pending += thread_need;
    }

    let (duplicate, table_full) = {
        let operations = shared.ops.lock().unwrap_or_else(|p| p.into_inner());
        let pipelines = shared.pipelines.lock().unwrap_or_else(|p| p.into_inner());
        let launching = shared.launching.lock().unwrap_or_else(|p| p.into_inner());
        let reservations = shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        (
            operations.contains_key(operation)
                || pipelines.contains_key(operation)
                || launching.contains_key(operation)
                || reservations
                    .values()
                    .any(|entry| entry.operation == operation),
            reservations.len() >= super::MAX_RESERVATIONS,
        )
    };
    if duplicate || table_full {
        let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.pending = budget.pending.saturating_sub(thread_need);
        return if duplicate {
            reject_reserve(
                shared,
                request_id,
                "REQUEST_CONFLICT",
                "operation already reserved",
            )
        } else {
            reject_reserve(
                shared,
                request_id,
                "CAPACITY_EXCEEDED",
                "reservation table is full",
            )
        };
    }

    let mut stages = Vec::with_capacity(inputs.len());
    let mut graph_stdin = None;
    for (index, shape) in inputs.iter().enumerate() {
        let stdin_number = if index > 0 || shape == "pipe" {
            match allocate_stream_number(&shared.next_stream) {
                Some(number) => Some(number),
                None => {
                    let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
                    budget.pending = budget.pending.saturating_sub(thread_need);
                    return reject_reserve(
                        shared,
                        request_id,
                        "STREAM_NUMBER_EXHAUSTED",
                        "the stream-number ceiling was reached",
                    );
                }
            }
        } else {
            None
        };
        if index == 0 {
            graph_stdin = stdin_number;
        }
        let stdout = match allocate_stream_number(&shared.next_stream) {
            Some(number) => number,
            None => {
                let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
                budget.pending = budget.pending.saturating_sub(thread_need);
                return reject_reserve(
                    shared,
                    request_id,
                    "STREAM_NUMBER_EXHAUSTED",
                    "the stream-number ceiling was reached",
                );
            }
        };
        let stderr = match allocate_stream_number(&shared.next_stream) {
            Some(number) => number,
            None => {
                let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
                budget.pending = budget.pending.saturating_sub(thread_need);
                return reject_reserve(
                    shared,
                    request_id,
                    "STREAM_NUMBER_EXHAUSTED",
                    "the stream-number ceiling was reached",
                );
            }
        };
        stages.push(StageStreams {
            index,
            stdin: stdin_number,
            stdout,
            stderr,
        });
    }
    let final_stdout = stages.last().expect("non-empty graph").stdout;
    let first_stderr = stages.first().expect("non-empty graph").stderr;
    let reservation_id = shared.next_reservation.fetch_add(1, Ordering::SeqCst);
    shared
        .reservations
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(
            reservation_id,
            super::Reservation {
                operation: operation.to_string(),
                streams: super::StreamIds {
                    stdin: graph_stdin,
                    stdout: final_stdout,
                    stderr: first_stderr,
                },
                reference: None,
                terminal: None,
                pipeline: Some(PipelineReservation {
                    completion,
                    stages: stages.clone(),
                    graph_stdin,
                    processes: demand.processes,
                    stream_numbers: demand.stream_numbers,
                    io_threads: demand.io_threads,
                    charge: IoCharge {
                        budget: Arc::clone(&shared.io_budget),
                        threads: demand.io_threads + 2,
                        released: false,
                    },
                }),
            },
        );

    let graph: Vec<Value> = stages
        .iter()
        .map(|stage| {
            json!({
                "index": stage.index, "stdin": stage.stdin,
                "stdout": stage.stdout, "stderr": stage.stderr,
            })
        })
        .collect();
    let stderr_credit: Vec<Value> = stages
        .iter()
        .map(|stage| {
            json!({
                "stageIndex": stage.index,
                "producerBufferedBytes": OUTPUT_CREDIT_INITIAL,
                "maxBatchBytes": 65_536,
            })
        })
        .collect();
    let mut ack = json!({
        "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
        "requestId": request_id, "reservationId": reservation_id,
        "operationId": operation, "workerIncarnation": shared.owner.incarnation,
        "graph": { "kind": "pipeline", "stages": graph },
        "streams": { "stdin": graph_stdin, "stdout": final_stdout, "stderr": first_stderr },
        "pipelineStageDeadlines": 1,
        "outputCredit": {
            "stdout": { "producerBufferedBytes": OUTPUT_CREDIT_INITIAL, "maxBatchBytes": 65_536 },
            "stderr": stderr_credit,
        },
    });
    if completion.is_consumer() {
        ack["pipelineConsumerRelay"] = json!(1);
    }
    shared.send_status(&ack)
}

fn parse_graph_deadline(value: &Value) -> Result<u64, (&'static str, &'static str)> {
    let deadline = value
        .get("deadlineNativeMs")
        .and_then(Value::as_u64)
        .ok_or(("ARGUMENT_INVALID", "deadlineNativeMs is required"))?;
    if deadline == 0 || deadline > MAX_SAFE_NATIVE_MS {
        return Err((
            "ARGUMENT_INVALID",
            "deadlineNativeMs must be positive and at or below the safe integer ceiling",
        ));
    }
    Ok(deadline)
}

fn parse_stage_specs(
    rows: &[Value],
    reservation: &PipelineReservation,
    graph_deadline: u64,
) -> Result<Vec<PipelineStageSpec>, (&'static str, &'static str)> {
    if rows.len() != reservation.stages.len() {
        return Err((
            "ARGUMENT_INVALID",
            "stage rows do not match the reservation",
        ));
    }
    let mut specs = Vec::with_capacity(rows.len());
    for (index, stage) in rows.iter().enumerate() {
        let object = stage
            .as_object()
            .ok_or(("ARGUMENT_INVALID", "a stage must be an object"))?;
        if object.get("index").and_then(Value::as_u64) != Some(index as u64) {
            return Err((
                "ARGUMENT_INVALID",
                "stage indices must be contiguous from zero",
            ));
        }
        let executable = object
            .get("executable")
            .and_then(Value::as_str)
            .ok_or(("ARGUMENT_INVALID", "a stage needs an executable"))?;
        let args = match object.get("argv") {
            Some(Value::Array(items)) if items.len() <= super::MAX_ARGV => {
                let mut parsed = Vec::with_capacity(items.len());
                for item in items {
                    match item.as_str() {
                        Some(text) if text.len() <= super::MAX_ARG && !text.contains('\0') => {
                            parsed.push(std::ffi::OsString::from(text));
                        }
                        _ => {
                            return Err((
                                "ARGUMENT_INVALID",
                                "argv entries must be bounded strings without NUL",
                            ));
                        }
                    }
                }
                parsed
            }
            _ => return Err(("ARGUMENT_INVALID", "argv must be an array of strings")),
        };
        let cwd = object
            .get("cwd")
            .and_then(Value::as_str)
            .map(std::path::PathBuf::from);
        let environment = match object.get("env") {
            Some(Value::Object(vars)) if vars.len() <= super::MAX_ENV_KEYS => {
                let mut entries = Vec::with_capacity(vars.len());
                for (key, entry) in vars {
                    let text = entry
                        .as_str()
                        .ok_or(("ENVIRONMENT_INVALID", "environment values must be strings"))?;
                    if key.is_empty() || key.len() > 256 || text.len() > super::MAX_ARG {
                        return Err(("ENVIRONMENT_INVALID", "environment entry is out of bounds"));
                    }
                    entries.push((
                        std::ffi::OsString::from(key),
                        std::ffi::OsString::from(text),
                    ));
                }
                Environment::Captured(entries)
            }
            _ => return Err(("ENVIRONMENT_INVALID", "a captured environment is required")),
        };
        let deadline_native_ms = match object.get("deadlineNativeMs") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let cap = value.as_u64().ok_or((
                    "ARGUMENT_INVALID",
                    "a stage deadline must be an absolute native millisecond count or null",
                ))?;
                if cap == 0 || cap > graph_deadline {
                    return Err((
                        "ARGUMENT_INVALID",
                        "a stage deadline must be positive and no later than the initial graph deadline",
                    ));
                }
                Some(cap)
            }
        };
        specs.push(PipelineStageSpec {
            executable: std::path::PathBuf::from(executable),
            args,
            cwd,
            environment,
            deadline_native_ms,
        });
    }
    Ok(specs)
}

fn graph_input(value: &Value) -> Result<PipelineInput, (&'static str, &'static str)> {
    let object = value
        .get("stdin")
        .and_then(Value::as_object)
        .ok_or(("ARGUMENT_INVALID", "stdin is required"))?;
    match object.get("mode").and_then(Value::as_str) {
        Some("closed") => Ok(PipelineInput::Closed),
        Some("pipe") => Ok(PipelineInput::Pipe),
        Some("file") => {
            let path = object
                .get("path")
                .and_then(Value::as_str)
                .ok_or(("ARGUMENT_INVALID", "file stdin requires a path"))?;
            Ok(PipelineInput::File(std::path::PathBuf::from(path)))
        }
        _ => Err((
            "ARGUMENT_INVALID",
            "stdin mode must be closed, pipe or file",
        )),
    }
}

#[allow(clippy::too_many_lines)]
pub fn spawn(shared: &Arc<Shared>, value: &Value) -> super::Result<()> {
    let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
    let operation = value
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Some(reservation_id) = value.get("reservationId").and_then(Value::as_u64) else {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "ARGUMENT_INVALID",
            "missing reservationId",
            Value::Array(Vec::new()),
        );
    };
    let mut reservation = {
        let mut reservations = shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(entry) = reservations.remove(&reservation_id) else {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "STREAM_UNBOUND",
                "unknown reservation",
                request_rows(value, "STREAM_UNBOUND", "unknown reservation"),
            );
        };
        entry
    };
    let Some(pipeline_reservation) = reservation.pipeline.take() else {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "ARGUMENT_INVALID",
            "the reservation is not a graph",
            request_rows(value, "ARGUMENT_INVALID", "the reservation is not a graph"),
        );
    };
    if reservation.operation != operation {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "REQUEST_CONFLICT",
            "reservation belongs to another operation",
            rejection_rows(
                &pipeline_reservation,
                "REQUEST_CONFLICT",
                "reservation belongs to another operation",
            ),
        );
    }
    let Some(rows) = value.get("stages").and_then(Value::as_array) else {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "ARGUMENT_INVALID",
            "stages must be an array",
            rejection_rows(
                &pipeline_reservation,
                "ARGUMENT_INVALID",
                "stages must be an array",
            ),
        );
    };
    let completion = match value.get("completion").and_then(Value::as_str) {
        None => CompletionMode::Strict,
        Some("strict") => CompletionMode::Strict,
        Some("consumer") => CompletionMode::Consumer,
        _ => {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "completion must be strict or consumer",
                rejection_rows(
                    &pipeline_reservation,
                    "ARGUMENT_INVALID",
                    "completion must be strict or consumer",
                ),
            )
        }
    };
    if completion != pipeline_reservation.completion {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "REQUEST_CONFLICT",
            "spawn completion does not match the reservation",
            rejection_rows(
                &pipeline_reservation,
                "REQUEST_CONFLICT",
                "spawn completion does not match the reservation",
            ),
        );
    }
    let relay_segment_bytes = if completion.is_consumer() {
        let limits = value.get("limits").and_then(Value::as_object);
        let chunk = limits
            .and_then(|limits| limits.get("chunkBytes"))
            .and_then(Value::as_u64);
        let queued = limits
            .and_then(|limits| limits.get("queuedBytesPerStream"))
            .and_then(Value::as_u64);
        let (Some(chunk), Some(queued)) = (chunk, queued) else {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "consumer relay limits.chunkBytes and queuedBytesPerStream are required",
                rejection_rows(
                    &pipeline_reservation,
                    "ARGUMENT_INVALID",
                    "consumer relay limits are required",
                ),
            );
        };
        let segment = chunk.min(queued);
        if segment == 0 {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "consumer relay segment must be positive",
                rejection_rows(
                    &pipeline_reservation,
                    "ARGUMENT_INVALID",
                    "consumer relay segment must be positive",
                ),
            );
        }
        Some(usize::try_from(segment).unwrap_or(usize::MAX))
    } else {
        None
    };
    let deadline = match parse_graph_deadline(value) {
        Ok(deadline) => deadline,
        Err((code, message)) => {
            return reject_spawn(
                shared,
                request_id,
                operation,
                code,
                message,
                rejection_rows(&pipeline_reservation, code, message),
            )
        }
    };
    let specs = match parse_stage_specs(rows, &pipeline_reservation, deadline) {
        Ok(specs) => specs,
        Err((code, message)) => {
            return reject_spawn(
                shared,
                request_id,
                operation,
                code,
                message,
                rejection_rows(&pipeline_reservation, code, message),
            )
        }
    };
    let stdin = match graph_input(value) {
        Ok(stdin) => stdin,
        Err((code, message)) => {
            return reject_spawn(
                shared,
                request_id,
                operation,
                code,
                message,
                rejection_rows(&pipeline_reservation, code, message),
            )
        }
    };
    let reserved_pipe = pipeline_reservation
        .stages
        .first()
        .and_then(|stage| stage.stdin)
        .is_some();
    if matches!(stdin, PipelineInput::Pipe) != reserved_pipe {
        return reject_spawn(
            shared,
            request_id,
            operation,
            "REQUEST_CONFLICT",
            "stdin does not match the reservation",
            rejection_rows(
                &pipeline_reservation,
                "REQUEST_CONFLICT",
                "stdin does not match the reservation",
            ),
        );
    }
    let cancel = Arc::new(AtomicBool::new(false));
    // Publish the intent before any launch work so CANCEL can reach the stage
    // loop while CreateProcessW is still running on the launch lane.
    shared
        .launching
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(operation.to_string(), Arc::clone(&cancel));
    let spec = PipelineSpec {
        stages: specs,
        stdin,
        intent: PipelineIntent {
            deadline_native_ms: deadline,
            cancel: Arc::clone(&cancel),
            shutdown: Arc::clone(&shared.shutdown),
        },
        completion,
        relay_segment_bytes,
        capacity: Some(PipelineCapacity {
            processes: pipeline_reservation.processes,
            stream_numbers: pipeline_reservation.stream_numbers,
            io_threads: pipeline_reservation.io_threads,
        }),
        before_stage: None,
        terminate_hook: None,
    };
    let failure_rows = rejection_rows(
        &pipeline_reservation,
        "NATIVE_ERROR",
        "the graph launch lane could not start",
    );
    let launch = Launch {
        request_id: request_id.to_string(),
        operation: operation.to_string(),
        cancel,
        spec,
        reservation: pipeline_reservation,
    };
    let operation_key = operation.to_string();
    let lane_shared = Arc::clone(shared);
    let launched = std::thread::Builder::new()
        .name("pipeline-launch".to_string())
        .spawn(move || {
            run_launch(Arc::clone(&lane_shared), launch);
            lane_shared
                .launching
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&operation_key);
        });
    if launched.is_err() {
        shared
            .launching
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(operation);
        // No launch will drain a bound recorded for this operation.
        shared
            .pending_deadline_extensions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(operation);
        return reject_spawn(
            shared,
            request_id,
            operation,
            "NATIVE_ERROR",
            "the graph launch lane could not start",
            failure_rows,
        );
    }
    Ok(())
}

struct Launch {
    request_id: String,
    operation: String,
    cancel: Arc<AtomicBool>,
    spec: PipelineSpec,
    reservation: PipelineReservation,
}

#[allow(clippy::too_many_lines)]
fn run_launch(shared: Arc<Shared>, launch: Launch) {
    let Launch {
        request_id,
        operation,
        cancel,
        spec,
        mut reservation,
    } = launch;
    let request_id = request_id.as_str();
    let operation = operation.as_str();
    let mut spec = spec;
    if let Some(extended) = shared
        .pending_deadline_extensions
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(operation)
    {
        // Accepted before this operation had a pipeline state: the launch applies
        // the extended graph bound and leaves explicit stage caps fixed.
        spec.intent.deadline_native_ms = extended;
    }
    let pipeline = match Pipeline::spawn(spec) {
        Ok(pipeline) => pipeline,
        Err(error) => {
            let _ = reject_spawn(
                &shared,
                request_id,
                operation,
                error.code(),
                error.message(),
                rejection_rows(&reservation, error.code(), error.message()),
            );
            return;
        }
    };
    // The graph creation return: every stage exists and the spawn call has
    // returned, before any stream setup.
    let spawn_returned_at = monotonic_millis();
    let PipelineParts {
        job,
        stages,
        stdout,
        stderr,
        stdin,
        failure,
        abort,
        termination,
        stage_deadlines,
        decision,
        completion,
        relays,
    } = pipeline.into_parts();
    let partial = failure.is_some()
        || abort.is_some()
        || stages
            .iter()
            .any(|stage| !matches!(stage.state, PipelineStageState::Launched(_)));
    let stage_rows: Vec<Value> = stages
        .iter()
        .map(|stage| match &stage.state {
            PipelineStageState::Launched(process) => json!({
                "index": stage.index, "state": "launched",
                "pid": process.pid(), "error": null,
            }),
            PipelineStageState::Failed(error) => json!({
                "index": stage.index, "state": "failed", "pid": null,
                "error": operation_error(error.code(), "launch", error.message(), false),
            }),
            PipelineStageState::NotLaunched => json!({
                "index": stage.index, "state": "not-launched",
                "pid": null, "error": null,
            }),
        })
        .collect();
    let matrix = reservation.stages.clone();
    let has_graph_stdin = stdin.is_some();
    let stdin_number = reservation.graph_stdin;
    let stdout_number = matrix.last().expect("graph").stdout;
    let stderr_numbers: Vec<u64> = matrix.iter().map(|stage| stage.stderr).collect();
    {
        // Seed the handoff with the launch lane's first decision. The graph
        // already claimed a deadline or a harvested failure; only a pure
        // launch/abort cause needs to be added.
        let mut decision = decision.lock().unwrap_or_else(|p| p.into_inner());
        if failure.is_some() {
            decision.cause = PipelineCause::LaunchFailure;
        } else if decision.cause == PipelineCause::Exited {
            if let Some(reason) = abort {
                decision.cause = match reason {
                    ownership_worker::AbortReason::Shutdown => PipelineCause::Lost,
                    _ => PipelineCause::Cancelled,
                };
            }
        }
    }
    let stage_count = stderr_numbers.len();
    let relay_slots: Vec<RelaySlot> = relays
        .into_iter()
        .enumerate()
        .map(|(edge_index, relay)| RelaySlot {
            edge_index,
            relay,
            started: false,
            eof_published: false,
            closure_published: false,
            settlement_published: false,
            settlement_fact: None,
            close_authorized: false,
            uncertain: false,
            settled_clean: false,
            guard: None,
        })
        .collect();
    let consumer_snapshot = if completion.is_consumer() {
        ConsumerSnapshot::new(stage_count.saturating_sub(1), stage_count)
    } else {
        ConsumerSnapshot::default()
    };
    let retirement = RetirementState::new(stage_count);
    let state = Arc::new(PipelineState {
        operation_id: operation.to_string(),
        job,
        matrix: matrix.clone(),
        stages: Mutex::new(stages),
        streams: IoNames {
            stdin: stdin_number,
            stdout: stdout_number,
            stderr: stderr_numbers.clone(),
        },
        stdout: Mutex::new(Some(stdout)),
        stderr: Mutex::new(stderr.into_iter().map(Some).collect()),
        stdin: Mutex::new(stdin),
        partial,
        completion,
        stage_deadlines,
        decision,
        relays: Mutex::new(relay_slots),
        relay_busy: AtomicBool::new(false),
        launch_committed: AtomicBool::new(false),
        consumer: Mutex::new(consumer_snapshot),
        retirement: Mutex::new(retirement),
        deadline_publish: Mutex::new(()),
        spawn_ack: Mutex::new(None),
        cancel,
        termination: Mutex::new(termination),
        stop_request: Mutex::new(StopRequest::default()),
        released: AtomicBool::new(false),
        releasing: AtomicBool::new(false),
        terminal_sent: AtomicBool::new(false),
        io_workers: AtomicUsize::new(0),
        output_open: AtomicUsize::new(stderr_numbers.len() + 1),
        output_done: Mutex::new(false),
        output_cv: Condvar::new(),
        threads: Mutex::new(Vec::new()),
        stdin_queue: Mutex::new(VecDeque::new()),
        stdin_cv: Condvar::new(),
        stdin_closed: AtomicBool::new(false),
        stdin_done: AtomicBool::new(!has_graph_stdin),
        stdin_accepted: AtomicU64::new(0),
        stdin_written: AtomicU64::new(0),
        close_request: Mutex::new(None),
        close_final: Mutex::new(None),
        close_applied: Mutex::new(None),
        close_failed: Mutex::new(None),
        facts: Mutex::new(
            (0..stderr_numbers.len())
                .map(|_| StageFactSlot {
                    candidate: None,
                    published: false,
                })
                .collect(),
        ),
        publish_cv: Condvar::new(),
        final_exit_fact: Mutex::new(None),
        terminal_frame_sent: AtomicBool::new(false),
        exit_sent: AtomicBool::new(false),
        output_failed: AtomicBool::new(false),
        spawn_returned_at,
        first_byte_sent: AtomicBool::new(false),
    });
    let pending_deadline = {
        // The registry insert and the pending drain share one lock order with the
        // extension path, so an extension either reaches this drain or finds the
        // registered decision.
        let mut pending = shared
            .pending_deadline_extensions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let pending_deadline = pending.remove(operation);
        shared
            .pipelines
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(operation.to_string(), Arc::clone(&state));
        pending_deadline
    };
    insert_streams(&shared, &state);
    if let Some(deadline) = pending_deadline {
        // Accepted before this graph registered: run the same transaction the
        // service runs, so the acknowledged bound is the one the graph keeps.
        let _ = extend_deadline(&shared, operation, deadline);
    }

    let accepted = !partial && failure.is_none();
    let (retained, cause) = {
        let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        (decision.deadline.clone(), decision.cause)
    };
    if let Some(fact) = retained.as_ref() {
        // A deadline-caused refusal must deliver its decision before the ack;
        // the ack then carries the same retained fact as a fallback.
        publish_deadline(&shared.publication, &state, fact);
    }
    if cause == PipelineCause::Failed {
        // The raw failing stage fact must be enqueued before the refusal. Only
        // proved exits are published; a running, unlaunched or query-error
        // winner fabricates nothing.
        let observation = observe(&state);
        let _ = publish_stage_facts(
            &shared.publication,
            &state,
            &observation.facts,
            &observation.launched,
        );
    }
    let mut ack = json!({
        "v": 1, "epoch": shared.epoch, "kind": "spawn-pipeline-ack",
        "requestId": request_id, "operationId": operation, "accepted": accepted,
        "stages": stage_rows,
    });
    if let (false, Some(fact)) = (accepted, retained.as_ref()) {
        ack["deadline"] = deadline_payload(fact);
    }
    if !accepted {
        match abort {
            Some(ownership_worker::AbortReason::Deadline) => {
                ack["error"] = operation_error(
                    "DEADLINE_EXPIRED",
                    "launch",
                    "the effective pipeline deadline expired before every stage launched",
                    false,
                );
            }
            Some(_) => {
                ack["error"] = operation_error(
                    "OPERATION_TERMINAL",
                    "launch",
                    "the graph launch was cancelled before every stage launched",
                    false,
                );
            }
            None => {
                if let Some(error) = failure.as_ref() {
                    ack["error"] = operation_error(error.code(), "launch", error.message(), false);
                } else if cause == PipelineCause::Failed {
                    ack["error"] = operation_error(
                        "NATIVE_ERROR",
                        "launch",
                        "a stage failed before every stage launched",
                        false,
                    );
                }
            }
        }
    }
    let mut acknowledged = true;
    let mut ack_withheld = false;
    if !accepted && cause == PipelineCause::Failed && !winning_failure_published(&state) {
        // The winning raw failure is not proved yet. Keep exact ownership and
        // let the waiter flush the refusal only after a successful enqueue.
        *state.spawn_ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(ack.clone());
        ack_withheld = true;
    }
    if !ack_withheld {
        acknowledged = shared.send_status(&ack).is_ok();
        if acknowledged {
            acknowledged = send_exposed_bindings(&shared, &state);
        }
    }
    if !acknowledged {
        // The ack or an exposed binding could not be enqueued. Keep the exact
        // retained ownership and start the normal lifecycle so readers, waiter,
        // io_workers and the charge settle; no reader may wait for an OPEN that
        // can never arrive.
        state.cancel.store(true, Ordering::SeqCst);
        claim_failure(&state);
        state.output_failed.store(true, Ordering::SeqCst);
        terminate(&state, &shared.publication);
    }
    if accepted && acknowledged && completion.is_consumer() {
        start_relays(&state);
        state.launch_committed.store(true, Ordering::SeqCst);
    }
    reservation.promote_to_live();
    if completion.is_consumer() {
        let mut slots = state.relays.lock().unwrap_or_else(|p| p.into_inner());
        for slot in slots.iter_mut() {
            if slot.started {
                slot.guard = Some(thread_charge_guard(&shared));
            } else {
                // A refused/partial launch never starts this lane; release its
                // reserved lane charge immediately.
                drop(thread_charge_guard(&shared));
            }
        }
    }
    let _launch_charge = thread_charge_guard(&shared);
    start_readers(&shared, &state);
    if let Some(writer) = state.stdin.lock().unwrap_or_else(|p| p.into_inner()).take() {
        state.io_workers.fetch_add(1, Ordering::SeqCst);
        let guard = IoGuard {
            state: Arc::clone(&state),
            budget: Arc::clone(&shared.io_budget),
        };
        let started = spawn_thread(&shared, &state, "pipeline-stdin", move |shared, state| {
            let _guard = guard;
            stdin_loop(shared, state, writer);
        });
        if !started {
            // The failed closure dropped its guard: io_workers and the live
            // charge are released, and stdin is reported done/failed.
            state.stdin_done.store(true, Ordering::SeqCst);
            claim_failure(&state);
            let _ = shared.send_error(
                "NATIVE_ERROR",
                "the graph stdin thread could not start",
                state.streams.stdin,
            );
            terminate(&state, &shared.publication);
        }
    }
    let waiter_charge = thread_charge_guard(&shared);
    let started = spawn_thread(&shared, &state, "pipeline-waiter", move |shared, state| {
        let _charge = waiter_charge;
        waiter_loop(shared, state);
    });
    if !started {
        // The failed closure dropped its charge guard. Without a monitoring
        // waiter, mark the graph failed, terminate the retained Job and leave a
        // discoverable terminal record with outputComplete false. A decision
        // already committed during creation stays authoritative.
        claim_failure(&state);
        state.output_failed.store(true, Ordering::SeqCst);
        terminate(&state, &shared.publication);
        send_deadline_gated_error(
            &shared,
            &state,
            "NATIVE_ERROR",
            "the graph waiter could not start",
            None,
        );
        terminal_record(&shared, &state, false);
    }
}

struct ExposedBinding {
    number: u64,
    kind: &'static str,
    credit: bool,
}

fn exposed_bindings(stdout: u64, stderr: &[u64], stdin: Option<u64>) -> Vec<ExposedBinding> {
    let mut bindings = vec![ExposedBinding {
        number: stdout,
        kind: "process-stdout",
        credit: false,
    }];
    for number in stderr {
        bindings.push(ExposedBinding {
            number: *number,
            kind: "process-stderr",
            credit: false,
        });
    }
    if let Some(number) = stdin {
        bindings.push(ExposedBinding {
            number,
            kind: "process-stdin",
            credit: true,
        });
    }
    bindings
}

fn insert_streams(shared: &Arc<Shared>, state: &Arc<PipelineState>) {
    let mut streams = shared.streams.lock().unwrap_or_else(|p| p.into_inner());
    let last = state.matrix.len().saturating_sub(1);
    for stage in &state.matrix {
        if let Some(stdin) = stage.stdin {
            let exposed = stage.index == 0 && state.streams.stdin == Some(stdin);
            streams.insert(
                stdin,
                Arc::new(StreamState {
                    operation: state.operation_id.clone(),
                    direction: Direction::In,
                    number: stdin,
                    out_credit: AtomicU64::new(0),
                    in_credit: AtomicU64::new(if exposed { STDIN_CREDIT_INITIAL } else { 0 }),
                    ack: Mutex::new(None),
                    ack_cv: Condvar::new(),
                    opened: AtomicBool::new(!exposed),
                    sent_offset: AtomicU64::new(0),
                }),
            );
        }
        let exposed_stdout = stage.index == last;
        streams.insert(
            stage.stdout,
            Arc::new(StreamState {
                operation: state.operation_id.clone(),
                direction: Direction::Out,
                number: stage.stdout,
                out_credit: AtomicU64::new(if exposed_stdout {
                    OUTPUT_CREDIT_INITIAL
                } else {
                    0
                }),
                in_credit: AtomicU64::new(0),
                ack: Mutex::new(None),
                ack_cv: Condvar::new(),
                opened: AtomicBool::new(!exposed_stdout),
                sent_offset: AtomicU64::new(0),
            }),
        );
        streams.insert(
            stage.stderr,
            Arc::new(StreamState {
                operation: state.operation_id.clone(),
                direction: Direction::Out,
                number: stage.stderr,
                out_credit: AtomicU64::new(OUTPUT_CREDIT_INITIAL),
                in_credit: AtomicU64::new(0),
                ack: Mutex::new(None),
                ack_cv: Condvar::new(),
                opened: AtomicBool::new(false),
                sent_offset: AtomicU64::new(0),
            }),
        );
    }
}

fn remove_streams(shared: &Arc<Shared>, state: &PipelineState) {
    let mut streams = shared.streams.lock().unwrap_or_else(|p| p.into_inner());
    for stage in &state.matrix {
        if let Some(stdin) = stage.stdin {
            streams.remove(&stdin);
        }
        streams.remove(&stage.stdout);
        streams.remove(&stage.stderr);
    }
}

struct IoGuard {
    state: Arc<PipelineState>,
    budget: Arc<Mutex<IoBudget>>,
}

impl Drop for IoGuard {
    fn drop(&mut self) {
        self.state.io_workers.fetch_sub(1, Ordering::SeqCst);
        let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.live = budget.live.saturating_sub(1);
    }
}

struct ThreadChargeGuard {
    budget: Arc<Mutex<IoBudget>>,
}

impl Drop for ThreadChargeGuard {
    fn drop(&mut self) {
        let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
        budget.live = budget.live.saturating_sub(1);
    }
}

fn thread_charge_guard(shared: &Arc<Shared>) -> ThreadChargeGuard {
    ThreadChargeGuard {
        budget: Arc::clone(&shared.io_budget),
    }
}

fn spawn_thread<F>(shared: &Arc<Shared>, state: &Arc<PipelineState>, name: &str, body: F) -> bool
where
    F: FnOnce(Arc<Shared>, Arc<PipelineState>) + Send + 'static,
{
    let shared = Arc::clone(shared);
    let thread_state = Arc::clone(state);
    match std::thread::Builder::new()
        .name(name.to_string())
        .spawn(move || body(shared, thread_state))
    {
        Ok(handle) => {
            state
                .threads
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(handle);
            true
        }
        Err(_) => false,
    }
}

fn start_readers(shared: &Arc<Shared>, state: &Arc<PipelineState>) {
    let stdout = state
        .stdout
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    if let Some(reader) = stdout {
        start_reader(
            shared,
            state,
            "pipeline-stdout",
            state.streams.stdout,
            reader,
        );
    }
    let readers = std::mem::take(&mut *state.stderr.lock().unwrap_or_else(|p| p.into_inner()));
    for (index, reader) in readers.into_iter().enumerate() {
        if let Some(reader) = reader {
            start_reader(
                shared,
                state,
                "pipeline-stderr",
                state.streams.stderr[index],
                reader,
            );
        }
    }
}

fn start_reader(
    shared: &Arc<Shared>,
    state: &Arc<PipelineState>,
    name: &str,
    number: u64,
    reader: PipeReader,
) {
    // Register the reader before the thread can become visible, so cleanup can
    // never observe io_workers == 0 between spawn and the thread's first step.
    state.io_workers.fetch_add(1, Ordering::SeqCst);
    let guard = IoGuard {
        state: Arc::clone(state),
        budget: Arc::clone(&shared.io_budget),
    };
    let started = spawn_thread(shared, state, name, move |shared, state| {
        let _guard = guard;
        output_loop(shared, state, number, reader);
    });
    if !started {
        // The failed closure dropped its guard: io_workers and the live charge
        // are already released. Report the missing stream honestly through the
        // one decision state.
        state.output_failed.store(true, Ordering::SeqCst);
        claim_failure(state);
        send_deadline_gated_error(
            shared,
            state,
            "NATIVE_ERROR",
            "a graph output reader could not start",
            Some(number),
        );
        finish_output(state);
    }
}

#[derive(Debug)]
enum AckFailure {
    Missing,
    Zero,
    OverAccepted,
}

fn validate_ack(accepted: Option<u64>, take: usize) -> std::result::Result<usize, AckFailure> {
    match accepted {
        None => Err(AckFailure::Missing),
        Some(0) => Err(AckFailure::Zero),
        Some(accepted) if accepted > take as u64 => Err(AckFailure::OverAccepted),
        Some(accepted) => Ok(accepted as usize),
    }
}

enum ReadChunk {
    Data(Vec<u8>),
    Eof,
    Failed(String),
}

fn classify_read(
    result: std::result::Result<ReadOutcome, ownership_core::error::CoreError>,
) -> Option<ReadChunk> {
    match result {
        Ok(ReadOutcome::Data(bytes)) => Some(ReadChunk::Data(bytes)),
        Ok(ReadOutcome::Eof) => Some(ReadChunk::Eof),
        Ok(ReadOutcome::Timeout) => None,
        Err(error) => Some(ReadChunk::Failed(error.to_string())),
    }
}

/// Publishes the one-shot `native-first-byte` fact for a graph. A read stamped
/// before the creation return is unordered and publishes nothing, and the graph
/// keeps no per-stream OPEN instant, so `openedAtNativeMs` is null.
fn report_first_byte(shared: &Arc<Shared>, state: &Arc<PipelineState>, number: u64, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let first_byte_at = monotonic_millis();
    if first_byte_at < state.spawn_returned_at {
        return;
    }
    if state.first_byte_sent.swap(true, Ordering::SeqCst) {
        return;
    }
    let Some(fact) = crate::dispatch_timing::first_byte_fact(
        &state.operation_id,
        shared.epoch,
        number,
        state.spawn_returned_at,
        0,
        first_byte_at,
        false,
    ) else {
        return;
    };
    let _ = shared.send_status(&fact);
}

fn output_loop(
    shared: Arc<Shared>,
    state: Arc<PipelineState>,
    number: u64,
    mut reader: PipeReader,
) {
    let Some(stream) = stream_of(&shared, number) else {
        return;
    };
    loop {
        if shared.shutdown.load(Ordering::SeqCst) || state.cancel.load(Ordering::SeqCst) {
            break;
        }
        // A quiet drain or a withheld OPEN must still observe the bound.
        if deadline_reached(&shared, &state) {
            state.output_failed.store(true, Ordering::SeqCst);
            finish_output(&state);
            return;
        }
        if !stream.opened.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        let chunk = classify_read(ownership_worker::Operation::read(
            &mut reader,
            65_536,
            Duration::from_millis(50),
        ));
        let Some(chunk) = chunk else {
            continue;
        };
        let bytes = match chunk {
            ReadChunk::Data(bytes) => {
                report_first_byte(&shared, &state, number, &bytes);
                bytes
            }
            ReadChunk::Eof => {
                let offset = stream.sent_offset.load(Ordering::SeqCst);
                if shared.send_eof(&stream, offset).is_err() {
                    output_failure(
                        &shared,
                        &state,
                        &stream,
                        format!("the output EOF could not be enqueued at offset {offset}"),
                    );
                    return;
                }
                finish_output(&state);
                return;
            }
            ReadChunk::Failed(message) => {
                let offset = stream.sent_offset.load(Ordering::SeqCst);
                output_failure(
                    &shared,
                    &state,
                    &stream,
                    format!("output read failed at offset {offset}: {message}"),
                );
                return;
            }
        };
        let mut offset = stream.sent_offset.load(Ordering::SeqCst);
        let mut sent = 0usize;
        while sent < bytes.len() {
            if shared.shutdown.load(Ordering::SeqCst) || state.cancel.load(Ordering::SeqCst) {
                finish_output(&state);
                return;
            }
            if deadline_reached(&shared, &state) {
                state.output_failed.store(true, Ordering::SeqCst);
                output_failure(
                    &shared,
                    &state,
                    &stream,
                    format!("the effective pipeline deadline expired while writing output at offset {offset}"),
                );
                return;
            }
            let credit = stream.out_credit.load(Ordering::SeqCst);
            if credit == 0 {
                let ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
                let (guard, _) = stream
                    .ack_cv
                    .wait_timeout(ack, Duration::from_millis(50))
                    .unwrap_or_else(|p| p.into_inner());
                drop(guard);
                continue;
            }
            let take = (bytes.len() - sent).min(credit as usize);
            if shared
                .send_data(&stream, offset, &bytes[sent..sent + take])
                .is_err()
            {
                output_failure(
                    &shared,
                    &state,
                    &stream,
                    format!("output data could not be enqueued at offset {offset}"),
                );
                return;
            }
            stream.out_credit.fetch_sub(take as u64, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
            while ack.is_none() {
                if shared.shutdown.load(Ordering::SeqCst) || state.cancel.load(Ordering::SeqCst) {
                    drop(ack);
                    finish_output(&state);
                    return;
                }
                if deadline_reached(&shared, &state) {
                    drop(ack);
                    output_failure(
                        &shared,
                        &state,
                        &stream,
                        format!("the effective pipeline deadline expired while awaiting output ack at offset {offset}"),
                    );
                    return;
                }
                if Instant::now() >= deadline {
                    drop(ack);
                    output_failure(
                        &shared,
                        &state,
                        &stream,
                        format!("output acknowledgement timed out at offset {offset}"),
                    );
                    return;
                }
                let (guard, _) = stream
                    .ack_cv
                    .wait_timeout(ack, Duration::from_millis(50))
                    .unwrap_or_else(|p| p.into_inner());
                ack = guard;
            }
            let accepted = ack.take();
            drop(ack);
            let accepted = match validate_ack(accepted, take) {
                Ok(accepted) => accepted,
                Err(AckFailure::Missing) => {
                    output_failure(
                        &shared,
                        &state,
                        &stream,
                        format!("output acknowledgement disappeared at offset {offset}"),
                    );
                    return;
                }
                Err(_) => {
                    output_failure(
                        &shared,
                        &state,
                        &stream,
                        format!("invalid output acknowledgement at offset {offset}"),
                    );
                    return;
                }
            };
            offset += accepted as u64;
            sent += accepted;
        }
        stream.sent_offset.store(offset, Ordering::SeqCst);
    }
    finish_output(&state);
}

/// The complete root observation. A nonzero exit and a failed observation are
/// distinct from a live or unlaunched root and are never relabelled.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RootObservation {
    Pending,
    Exited(u32),
    /// A first exit observed while a whole-graph stop request is in flight. It
    /// is not committed and carries no failure or live-target meaning; the
    /// waiter retries the observation after the stop commits its flags.
    Deferred,
    ObservationError,
    FailedLaunch,
    NotLaunched,
}

/// The retained observation handles, taken under the stage lock and queried
/// after it is released. No native call runs under the stage lock.
enum StageSnapshot {
    Process(Arc<ChildProcess>),
    FailedLaunch,
    NotLaunched,
}

fn stage_snapshots(state: &PipelineState) -> Vec<StageSnapshot> {
    state
        .stages
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .map(|record| match &record.state {
            PipelineStageState::Launched(process) => StageSnapshot::Process(Arc::clone(process)),
            PipelineStageState::Failed(_) => StageSnapshot::FailedLaunch,
            PipelineStageState::NotLaunched => StageSnapshot::NotLaunched,
        })
        .collect()
}

/// A committed live-root target whose first retained raw exit was observed at
/// or after the decision is managed. Classification uses the retained raw fact,
/// never an outbound publication: the waiter retains before it arbitrates.
/// A prior/outside failure, a query error and a descendant-only target keep
/// their ordinary meaning.
fn managed_exits(state: &Arc<PipelineState>) -> Vec<bool> {
    let stops: Vec<Option<u64>> = {
        let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement
            .stops
            .iter()
            .map(|stop| {
                stop.as_ref()
                    .and_then(|stop| (stop.root == "live").then_some(stop.decided_at))
            })
            .collect()
    };
    let retained: Vec<Option<u64>> = {
        let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
        facts
            .iter()
            .map(|slot| slot.candidate.as_ref().map(|fact| fact.at_native_ms))
            .collect()
    };
    stops
        .iter()
        .zip(retained)
        .map(|(decided_at, observed_at)| {
            decided_at.is_some_and(|decided_at| {
                observed_at.is_some_and(|observed_at| observed_at >= decided_at)
            })
        })
        .collect()
}

/// The one shared classification. Only a managed live target's proved exit is
/// removed from the ordinary failure set; raw facts are untouched.
fn classify(observations: &[RootObservation], managed: &[bool]) -> Vec<StageObservation> {
    observations
        .iter()
        .enumerate()
        .map(|(index, observation)| match observation {
            RootObservation::Exited(0) => StageObservation {
                unfinished: false,
                failure: false,
            },
            RootObservation::Exited(_) if managed.get(index).copied().unwrap_or(false) => {
                StageObservation {
                    unfinished: false,
                    failure: false,
                }
            }
            RootObservation::Exited(_) => StageObservation {
                unfinished: false,
                failure: true,
            },
            RootObservation::ObservationError => StageObservation {
                unfinished: true,
                failure: true,
            },
            RootObservation::Pending | RootObservation::Deferred | RootObservation::NotLaunched => {
                StageObservation {
                    unfinished: true,
                    failure: false,
                }
            }
            RootObservation::FailedLaunch => StageObservation {
                unfinished: false,
                failure: false,
            },
        })
        .collect()
}

/// Classifies one already-retained observation. Publication is a separate
/// obligation and cannot authorize the managed-exit policy.
fn harvest_observed(
    state: &Arc<PipelineState>,
    observation: &Observation,
) -> Vec<StageObservation> {
    let managed = managed_exits(state);
    classify(&observation.roots, &managed)
}

/// Harvests and retains one complete observation set for a decision
/// transaction. Callers that already observed reuse `harvest_observed`.
fn harvest_rows(state: &Arc<PipelineState>) -> Vec<StageObservation> {
    let observation = observe(state);
    harvest_observed(state, &observation)
}

/// Marks the decision's due set. A stage whose raw exit is already retained is
/// left alone: its immutable fact owns `timedOut`, so a later flag write can
/// never contradict the published or retained observation.
fn mark_timed_out(state: &Arc<PipelineState>, indices: &[usize]) {
    if indices.is_empty() {
        return;
    }
    let mut stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
    let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
    for index in indices {
        let retained = facts
            .get(*index)
            .is_some_and(|slot| slot.candidate.is_some());
        if retained {
            continue;
        }
        if let Some(record) = stages.get_mut(*index) {
            record.timed_out = true;
        }
    }
}

/// One decision transaction. The observation set is taken before the decision
/// lock; the retained fact and its due set are committed together.
fn deadline_decision(state: &Arc<PipelineState>) -> Option<PipelineDeadlineFact> {
    // Hot-path gate: a cheap clock plus the earliest possible bound avoids
    // process queries on every poll while nothing can be due.
    {
        let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(fact) = decision.deadline.as_ref() {
            return Some(fact.clone());
        }
        if decision.cause != PipelineCause::Exited || decision.terminal {
            return None;
        }
        let mut earliest = decision.graph_deadline_ms;
        for cap in state.stage_deadlines.iter().flatten() {
            earliest = earliest.min(*cap);
        }
        if monotonic_millis() < earliest {
            return None;
        }
    }
    let rows = harvest_rows(state);
    let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    let fact = decide_deadline(
        &mut decision,
        &state.stage_deadlines,
        &rows,
        monotonic_millis(),
    );
    drop(decision);
    if let Some(fact) = fact.as_ref() {
        mark_timed_out(state, &fact.stage_indices);
    }
    fact
}

fn deadline_committed(state: &Arc<PipelineState>) -> bool {
    state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .deadline
        .is_some()
}

/// Commits only the due bound for an already harvested row set. The failure
/// step runs separately and before explicit intent.
fn commit_due_deadline(
    state: &Arc<PipelineState>,
    rows: &[StageObservation],
) -> Option<PipelineDeadlineFact> {
    let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    let fact = decide_due_deadline(
        &mut decision,
        &state.stage_deadlines,
        rows,
        monotonic_millis(),
    );
    drop(decision);
    if let Some(fact) = fact.as_ref() {
        mark_timed_out(state, &fact.stage_indices);
    }
    fact
}

/// Harvest-first explicit intent: an ordinary failure already observable when
/// cancel arrives becomes the first cause, and an earlier committed cause is
/// preserved.
fn claim_explicit_cancel(state: &Arc<PipelineState>) {
    let rows = harvest_rows(state);
    let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    if !claim_harvested_failure(&mut decision, &rows) {
        claim_cause(&mut decision, PipelineCause::Cancelled);
    }
}

fn deadline_payload(fact: &PipelineDeadlineFact) -> Value {
    json!({
        "source": fact.source.as_str(),
        "stageIndices": fact.stage_indices,
        "deadlineNativeMs": fact.deadline_native_ms,
        "atNativeMs": fact.at_native_ms,
    })
}

fn deadline_status_payload(epoch: u64, operation: &str, fact: &PipelineDeadlineFact) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "deadline",
        "operationId": operation,
        "source": fact.source.as_str(),
        "stageIndices": fact.stage_indices,
        "deadlineNativeMs": fact.deadline_native_ms,
        "atNativeMs": fact.at_native_ms,
    })
}

/// Claims a failure cause only when nothing stronger has won.
fn claim_failure(state: &Arc<PipelineState>) {
    claim_cause(
        &mut state.decision.lock().unwrap_or_else(|p| p.into_inner()),
        PipelineCause::Failed,
    );
}

/// One serialized STATUS attempt. The fact is marked published only after the
/// enqueue succeeded; a failed attempt leaves it retryable and no collateral
/// frame may pass while it is unpublished.
fn publish_deadline_once<F>(
    gauge: &Mutex<()>,
    decision: &Mutex<PipelineDecisionState>,
    send: F,
) -> bool
where
    F: FnOnce() -> bool,
{
    let _guard = gauge.lock().unwrap_or_else(|p| p.into_inner());
    if decision.lock().unwrap_or_else(|p| p.into_inner()).published {
        return true;
    }
    if send() {
        decision.lock().unwrap_or_else(|p| p.into_inner()).published = true;
        true
    } else {
        false
    }
}

fn publish_deadline_locked(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    fact: &PipelineDeadlineFact,
) -> bool {
    if state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .published
    {
        return true;
    }
    if link.status(&deadline_status_payload(
        link.epoch,
        &state.operation_id,
        fact,
    )) {
        state
            .decision
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .published = true;
        true
    } else {
        false
    }
}

/// Enqueues the retained deadline STATUS at most once, and only marks it
/// published after a successful enqueue. The caller must hold the publication
/// gauge.
fn flush_deadline_locked(link: &ServiceLink, state: &Arc<PipelineState>) -> bool {
    let fact = state
        .decision
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .deadline
        .clone();
    match fact {
        None => true,
        Some(fact) => publish_deadline_locked(link, state, &fact),
    }
}

fn publish_deadline(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    fact: &PipelineDeadlineFact,
) -> bool {
    let payload = deadline_status_payload(link.epoch, &state.operation_id, fact);
    publish_deadline_once(&state.deadline_publish, &state.decision, || {
        link.status(&payload)
    })
}

/// A collateral error may not overtake a retained deadline STATUS. If the
/// STATUS cannot be enqueued, the error is dropped too: the ack, terminal
/// record or a later cycle carries the decision.
fn send_deadline_gated_error(
    shared: &Arc<Shared>,
    state: &Arc<PipelineState>,
    code: &str,
    message: &str,
    stream: Option<u64>,
) {
    let _guard = state
        .deadline_publish
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if !flush_deadline_locked(&shared.publication, state) {
        return;
    }
    let _ = shared.send_error(code, message, stream);
}

/// The shared decision path for an I/O loop: publish the winning decision,
/// then request the stop. Stop attempts stay independent of publication so a
/// failed OS request is retried by the waiter.
fn deadline_reached(shared: &Arc<Shared>, state: &Arc<PipelineState>) -> bool {
    let Some(fact) = deadline_decision(state) else {
        return false;
    };
    publish_deadline(&shared.publication, state, &fact);
    terminate(state, &shared.publication);
    true
}

fn ensure_stopped(shared: &Arc<Shared>, state: &Arc<PipelineState>) {
    if stop_required(state) {
        terminate(state, &shared.publication);
    }
}

fn output_failure(
    shared: &Arc<Shared>,
    state: &Arc<PipelineState>,
    stream: &Arc<StreamState>,
    message: String,
) {
    state.output_failed.store(true, Ordering::SeqCst);
    claim_failure(state);
    send_deadline_gated_error(shared, state, "NATIVE_ERROR", &message, Some(stream.number));
    terminate(state, &shared.publication);
    finish_output(state);
}

fn finish_output(state: &Arc<PipelineState>) {
    if state.output_open.fetch_sub(1, Ordering::SeqCst) == 1 {
        let mut done = state.output_done.lock().unwrap_or_else(|p| p.into_inner());
        *done = true;
        drop(done);
        state.output_cv.notify_all();
    }
}

fn stdin_loop(shared: Arc<Shared>, state: Arc<PipelineState>, mut writer: PipeWriter) {
    let stream = state
        .streams
        .stdin
        .and_then(|number| stream_of(&shared, number));
    loop {
        let chunk = {
            let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
            loop {
                let close_ready = {
                    let pending = state.close_final.lock().unwrap_or_else(|p| p.into_inner());
                    pending
                        .map(|offset| state.stdin_accepted.load(Ordering::SeqCst) >= offset)
                        .unwrap_or(false)
                };
                if !queue.is_empty()
                    || close_ready
                    || state.stdin_closed.load(Ordering::SeqCst)
                    || shared.shutdown.load(Ordering::SeqCst)
                    || state.cancel.load(Ordering::SeqCst)
                    || state.released.load(Ordering::SeqCst)
                    || deadline_committed(&state)
                {
                    break;
                }
                let (guard, _) = state
                    .stdin_cv
                    .wait_timeout(queue, Duration::from_millis(50))
                    .unwrap_or_else(|p| p.into_inner());
                queue = guard;
            }
            queue.pop_front()
        };
        match chunk {
            Some((offset, bytes)) => {
                let result = writer.write(&bytes);
                state
                    .stdin_written
                    .fetch_add(result.written as u64, Ordering::SeqCst);
                if result.written > 0 {
                    if let Some(stream) = stream.as_ref() {
                        let written_total = state.stdin_written.load(Ordering::SeqCst);
                        let _ = shared.send_status(&json!({
                            "v": 1, "epoch": shared.epoch, "kind": "stdin-written",
                            "operationId": state.operation_id,
                            "streamNumber": stream.number,
                            "from": offset, "to": offset + result.written as u64,
                            "writtenBytes": written_total,
                        }));
                        stream
                            .in_credit
                            .fetch_add(result.written as u64, Ordering::SeqCst);
                        let _ = shared.send_credit(stream, result.written as u64);
                    }
                }
                if let Some(error) = result.error {
                    let _ = shared.send_control(
                        frame_type::GAP,
                        0,
                        &json!({
                            "v": 1, "epoch": shared.epoch, "kind": "gap",
                            "operationId": state.operation_id,
                            "streamNumber": state.streams.stdin,
                            "direction": "in",
                            "from": offset + result.written as u64,
                            "to": offset + bytes.len() as u64,
                            "cause": "cancel-discard",
                        }),
                    );
                    claim_failure(&state);
                    terminate(&state, &shared.publication);
                    send_deadline_gated_error(
                        &shared,
                        &state,
                        "NATIVE_ERROR",
                        &error.to_string(),
                        state.streams.stdin,
                    );
                    {
                        // One critical section with the clear, matching the
                        // lock intake holds for its settled check: nothing
                        // lands between the drain and the done transition.
                        let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                        queue.clear();
                        state.stdin_done.store(true, Ordering::SeqCst);
                    }
                    return;
                }
            }
            None => {
                if deadline_reached(&shared, &state) {
                    // The deadline stop publishes done inside the intake lock
                    // only when the queue is still empty; a frame that arrived
                    // first is written by the loop instead of surviving.
                    let queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                    if queue.is_empty() {
                        state.stdin_done.store(true, Ordering::SeqCst);
                        return;
                    }
                    drop(queue);
                }
                let pending = *state.close_final.lock().unwrap_or_else(|p| p.into_inner());
                let accepted = state.stdin_accepted.load(Ordering::SeqCst);
                if let Some(offset) = pending {
                    if accepted < offset
                        && !state.stdin_closed.load(Ordering::SeqCst)
                        && !shared.shutdown.load(Ordering::SeqCst)
                        && !state.cancel.load(Ordering::SeqCst)
                    {
                        continue;
                    }
                }
                let fence_satisfied = pending.map(|offset| accepted >= offset).unwrap_or(false);
                if !(fence_satisfied
                    || state.stdin_closed.load(Ordering::SeqCst)
                    || shared.shutdown.load(Ordering::SeqCst)
                    || state.cancel.load(Ordering::SeqCst)
                    || state.released.load(Ordering::SeqCst))
                {
                    continue;
                }
                // An applied outcome exists only after exact reconciliation:
                // every accepted byte was written and the fence is exactly its
                // final offset. A stop satisfied by cancellation or closure
                // with an unwritten suffix is a failed fence with its exact
                // discarded range — never an applied lie.
                let written_now = state.stdin_written.load(Ordering::SeqCst);
                let final_offset = pending.unwrap_or(accepted);
                let reconciled =
                    fence_satisfied && accepted == final_offset && written_now == final_offset;
                // The empty-queue observation, the outcome publication and the
                // done transition are one critical section under the intake
                // lock. A credited frame that lands after the pop is seen here
                // and written by the loop instead of surviving the writer's
                // exit; a retry can never observe done before its outcome
                // exists, because the outcome is stored first and done last,
                // inside the lock intake holds for its own settled check.
                if !finalize_stdin_stop(
                    &state.stdin_queue,
                    &state.close_applied,
                    &state.close_failed,
                    &state.close_final,
                    &state.stdin_done,
                    reconciled,
                    pending,
                    FailedFenceOutcome {
                        final_offset,
                        accepted,
                        written: written_now,
                    },
                ) {
                    // A frame landed after the pop: write it instead of
                    // letting it survive the writer's exit.
                    continue;
                }
                if let Some(stream) = stream.as_ref() {
                    let request = state
                        .close_request
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone()
                        .unwrap_or_default();
                    let _ = shared.send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                        "requestId": request, "streamNumber": stream.number,
                        "direction": "in", "finalOffset": final_offset,
                        "acceptedBytes": accepted,
                        "writtenBytes": written_now,
                        "discarded": if reconciled { json!([]) } else { json!([{ "start": written_now, "end": accepted }]) },
                        "fence": if reconciled { "applied" } else { "failed" },
                    }));
                }
                return;
            }
        }
    }
}

/// The stop finalization critical section, extracted for direct testing:
/// the empty-queue observation, the outcome publication and the done
/// transition happen under the one intake lock, in that order. A retry
/// observing done therefore always finds its outcome already stored, and a
/// frame that arrived after the writer's pop is reported (false) so the loop
/// writes it instead of abandoning it.
#[allow(clippy::too_many_arguments)]
fn finalize_stdin_stop(
    queue: &Mutex<VecDeque<(u64, Vec<u8>)>>,
    close_applied: &Mutex<Option<u64>>,
    close_failed: &Mutex<Option<FailedFenceOutcome>>,
    close_final: &Mutex<Option<u64>>,
    done: &AtomicBool,
    reconciled: bool,
    pending: Option<u64>,
    failure: FailedFenceOutcome,
) -> bool {
    let guard = queue.lock().unwrap_or_else(|p| p.into_inner());
    if !guard.is_empty() {
        return false;
    }
    let mut current_fence = close_final.lock().unwrap_or_else(|p| p.into_inner());
    if *current_fence != pending {
        return false;
    }
    if reconciled {
        *close_applied.lock().unwrap_or_else(|p| p.into_inner()) = pending;
    } else if pending.is_some() {
        *close_failed.lock().unwrap_or_else(|p| p.into_inner()) = Some(failure);
    }
    *current_fence = None;
    done.store(true, Ordering::SeqCst);
    true
}

/// Any committed non-success cause owns whole-graph cleanup. A successful
/// terminal keeps the existing drain policy and is not force-stopped.
fn stop_required(state: &PipelineState) -> bool {
    let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    decision.cause != PipelineCause::Exited
}

/// Requests whole-Job termination. A successful request is idempotent and a
/// failed request is retried by the next caller.
/// Test-only pause points for the exact production interleavings. Each gate is
/// armed for the calling thread only. A bounded wait keeps a panicking test
/// from hanging the harness, but an expiry is recorded and must fail the owning
/// test: it never silently counts as the intended ordering.
#[cfg(test)]
struct PauseGate {
    owner: std::thread::ThreadId,
    entered: Mutex<bool>,
    entered_cv: Condvar,
    open: Mutex<bool>,
    open_cv: Condvar,
    expired: AtomicBool,
}

#[cfg(test)]
impl PauseGate {
    fn arm(cell: &Mutex<Option<Arc<PauseGate>>>) -> Arc<Self> {
        let gate = Arc::new(Self {
            owner: std::thread::current().id(),
            entered: Mutex::new(false),
            entered_cv: Condvar::new(),
            open: Mutex::new(false),
            open_cv: Condvar::new(),
            expired: AtomicBool::new(false),
        });
        *cell.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::clone(&gate));
        gate
    }

    fn wait_entered(&self) -> bool {
        let mut entered = self.entered.lock().unwrap_or_else(|p| p.into_inner());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !*entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, timeout) = self
                .entered_cv
                .wait_timeout(entered, remaining)
                .unwrap_or_else(|p| p.into_inner());
            entered = guard;
            if timeout.timed_out() {
                return *entered;
            }
        }
        true
    }

    fn release(&self) {
        *self.open.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.open_cv.notify_all();
    }

    /// True when the pause ended on its own bound instead of `release`.
    fn expired_without_release(&self) -> bool {
        self.expired.load(Ordering::SeqCst)
    }

    /// Blocks only the armed thread, then disarms. A bounded wait keeps a
    /// test-side mistake from hanging the harness, and records the expiry so
    /// the owning test can reject an ordering it never established.
    fn pause(cell: &Mutex<Option<Arc<PauseGate>>>) {
        let gate = {
            let armed = cell.lock().unwrap_or_else(|p| p.into_inner());
            armed
                .as_ref()
                .filter(|gate| gate.owner == std::thread::current().id())
                .cloned()
        };
        let Some(gate) = gate else {
            return;
        };
        *gate.entered.lock().unwrap_or_else(|p| p.into_inner()) = true;
        gate.entered_cv.notify_all();
        let mut open = gate.open.lock().unwrap_or_else(|p| p.into_inner());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !*open {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (guard, timeout) = gate
                .open_cv
                .wait_timeout(open, remaining)
                .unwrap_or_else(|p| p.into_inner());
            open = guard;
            if timeout.timed_out() {
                break;
            }
        }
        if !*open {
            gate.expired.store(true, Ordering::SeqCst);
        }
        drop(open);
        let mut armed = cell.lock().unwrap_or_else(|p| p.into_inner());
        if armed
            .as_ref()
            .is_some_and(|armed| Arc::ptr_eq(armed, &gate))
        {
            *armed = None;
        }
    }
}

#[cfg(test)]
static STOP_COMMIT_GATE: Mutex<Option<Arc<PauseGate>>> = Mutex::new(None);
#[cfg(test)]
static MAINTAIN_COMMIT_GATE: Mutex<Option<Arc<PauseGate>>> = Mutex::new(None);
#[cfg(test)]
static TERMINAL_QUERY_GATE: Mutex<Option<Arc<PauseGate>>> = Mutex::new(None);
#[cfg(test)]
static FORCE_STOP_FAILURE: Mutex<Option<std::thread::ThreadId>> = Mutex::new(None);

/// Arms the next forced stop failure for the calling thread only, so a parallel
/// test that calls `request_stop` cannot consume the injection.
#[cfg(test)]
fn force_stop_failure_next() {
    *FORCE_STOP_FAILURE.lock().unwrap_or_else(|p| p.into_inner()) =
        Some(std::thread::current().id());
}

#[cfg(test)]
fn take_forced_stop_failure() -> bool {
    let mut armed = FORCE_STOP_FAILURE.lock().unwrap_or_else(|p| p.into_inner());
    let mine = armed
        .as_ref()
        .is_some_and(|owner| *owner == std::thread::current().id());
    if mine {
        *armed = None;
    }
    mine
}

/// Requests whole-Job termination. A successful request is idempotent and a
/// failed request is retried by the next caller. No stage or retirement lock is
/// held across the process query or the Job terminate. `in_flight` is set
/// before the native observation and cleared only after the outcome and any
/// warranted flags are committed under one short stop->stage->fact transaction,
/// so an observer can tell that a first exit is still unresolved.
fn request_stop(state: &PipelineState) -> ownership_core::error::Result<()> {
    {
        let termination = state.termination.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(*termination, PipelineTermination::Succeeded) {
            return Ok(());
        }
    }
    let revision = {
        let mut request = state.stop_request.lock().unwrap_or_else(|p| p.into_inner());
        if request.in_flight {
            return Ok(());
        }
        request.in_flight = true;
        request.revision = request.revision.saturating_add(1);
        request.revision
    };
    #[cfg(test)]
    let forced = take_forced_stop_failure();
    #[cfg(not(test))]
    let forced = false;
    let (live, outcome) = if forced {
        (
            Vec::new(),
            Err(CoreError::new("NATIVE_ERROR", "forced stop failure")),
        )
    } else {
        let snapshots = stage_snapshots(state);
        let live: Vec<bool> = snapshots
            .iter()
            .map(|snapshot| match snapshot {
                StageSnapshot::Process(process) => !process.has_exited(),
                _ => false,
            })
            .collect();
        let outcome = state.job.terminate(0);
        (live, outcome)
    };
    // The exact outcome-before-commit pause for the interleaving regression.
    #[cfg(test)]
    PauseGate::pause(&STOP_COMMIT_GATE);
    {
        let mut request = state.stop_request.lock().unwrap_or_else(|p| p.into_inner());
        debug_assert!(request.in_flight && request.revision == revision);
        let mut stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
        let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
        if outcome.is_ok() {
            for (index, live) in live.iter().enumerate() {
                let retained = facts
                    .get(index)
                    .is_some_and(|slot| slot.candidate.is_some());
                if *live && !retained {
                    if let Some(record) = stages.get_mut(index) {
                        record.terminated = true;
                    }
                }
            }
        }
        // The outcome, the termination result and any warranted flags are all
        // visible before in-flight clears, so a deferred first observation can
        // only commit against the settled request.
        let result = match &outcome {
            Ok(()) => {
                *state.termination.lock().unwrap_or_else(|p| p.into_inner()) =
                    PipelineTermination::Succeeded;
                Ok(())
            }
            Err(error) => {
                *state.termination.lock().unwrap_or_else(|p| p.into_inner()) =
                    PipelineTermination::Failed(error.clone());
                Err(error.clone())
            }
        };
        request.in_flight = false;
        result
    }
}

fn terminate(state: &Arc<PipelineState>, link: &ServiceLink) {
    if let Err(error) = request_stop(state) {
        let _ = link.error("NATIVE_ERROR", &error.to_string(), None);
    }
}

fn stage_exit_payload(operation: &str, index: usize, fact: &StageFact, epoch: u64) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "stage-exit",
        "operationId": operation,
        "stageIndex": index,
        "exitCode": fact.exit_code,
        "signal": null,
        "atNativeMs": fact.at_native_ms,
        "certainty": "proved",
        "terminated": fact.terminated,
        "timedOut": fact.timed_out,
    })
}

/// Deterministic stage-fact order: the raw failing stage first so a broker
/// can latch the real exit before any collateral exit or refusal.
fn stage_publication_order(
    len: usize,
    cause: PipelineCause,
    failure_stage: Option<usize>,
) -> Vec<usize> {
    match (cause, failure_stage) {
        (PipelineCause::Failed, Some(first)) if first < len => std::iter::once(first)
            .chain((0..len).filter(|index| *index != first))
            .collect(),
        _ => (0..len).collect(),
    }
}

/// Publishes one retained stage fact. The slot is marked published only after
/// the sender reports success; a failed attempt keeps the candidate retryable.
fn publish_one_stage_fact<F>(
    slot: &mut StageFactSlot,
    fact: &Fact,
    send: F,
) -> std::result::Result<bool, ()>
where
    F: FnOnce(&StageFact) -> bool,
{
    match stage_fact_publication(slot, fact) {
        Ok(None) => Ok(true),
        Ok(Some(candidate)) => {
            if send(&candidate) {
                slot.published = true;
                Ok(true)
            } else {
                Ok(false)
            }
        }
        Err(()) => Err(()),
    }
}

/// True when a failure-caused refusal may be issued: its winning failure stage
/// already has a successfully enqueued raw exit. Other still-running stages do
/// not gate the refusal, and an unproved winner (no raw exit, query error or
/// failed enqueue) keeps the refusal withheld with ownership retained.
fn winning_failure_published(state: &Arc<PipelineState>) -> bool {
    let (cause, failure_stage) = {
        let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        (decision.cause, decision.failure_stage)
    };
    if cause != PipelineCause::Failed {
        return true;
    }
    let Some(index) = failure_stage else {
        return true;
    };
    state
        .facts
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(index)
        .is_some_and(|slot| slot.published)
}

/// Sends the exposed OPEN/credit bindings for a settled spawn. Shared by the
/// immediate and the withheld-ack paths.
fn send_exposed_bindings(shared: &Arc<Shared>, state: &Arc<PipelineState>) -> bool {
    for binding in exposed_bindings(
        state.streams.stdout,
        &state.streams.stderr,
        state.streams.stdin,
    ) {
        let Some(stream) = stream_of(shared, binding.number) else {
            return false;
        };
        if shared.send_open_kind(&stream, binding.kind).is_err() {
            return false;
        }
        if binding.credit && shared.send_credit(&stream, STDIN_CREDIT_INITIAL).is_err() {
            return false;
        }
    }
    true
}

/// Flushes a withheld failure refusal once its winning raw stage exit has been
/// published. Safe to call every waiter cycle; a still-unproved winner leaves
/// the operation pending without issuing the refusal.
fn flush_spawn_ack(shared: &Arc<Shared>, state: &Arc<PipelineState>) -> bool {
    let mut slot = state.spawn_ack.lock().unwrap_or_else(|p| p.into_inner());
    let Some(ack) = slot.as_ref() else {
        return true;
    };
    if !winning_failure_published(state) {
        return false;
    }
    if shared.send_status(ack).is_err() {
        return false;
    }
    *slot = None;
    drop(slot);
    send_exposed_bindings(shared, state)
}

fn publish_stage_facts(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    facts: &[Option<Fact>],
    launched: &[bool],
) -> bool {
    let _gate = state
        .deadline_publish
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if !flush_deadline_locked(link, state) {
        return false;
    }
    let (cause, failure_stage) = {
        let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        (decision.cause, decision.failure_stage)
    };
    let order = stage_publication_order(facts.len(), cause, failure_stage);
    let mut slots = state.facts.lock().unwrap_or_else(|p| p.into_inner());
    let mut all_published = true;
    for index in order {
        if !launched.get(index).copied().unwrap_or(false) {
            continue;
        }
        let Some(fact) = facts.get(index).and_then(|fact| fact.as_ref()) else {
            all_published = false;
            continue;
        };
        let slot = &mut slots[index];
        match publish_one_stage_fact(slot, fact, |candidate| {
            link.status(&stage_exit_payload(
                &state.operation_id,
                index,
                candidate,
                link.epoch,
            ))
        }) {
            Ok(true) => {}
            Ok(false) => {
                all_published = false;
                break;
            }
            Err(()) => {
                drop(slots);
                let _ = link.error(
                    "PROTOCOL_VIOLATION",
                    "a stage exit fact changed after publication",
                    None,
                );
                state.publish_cv.notify_all();
                return false;
            }
        }
    }
    drop(slots);
    state.publish_cv.notify_all();
    all_published
}

fn stage_fact_publication(
    slot: &mut StageFactSlot,
    fact: &Fact,
) -> std::result::Result<Option<StageFact>, ()> {
    if let Some(candidate) = slot.candidate.as_ref() {
        if candidate.exit_code != fact.exit_code
            || candidate.terminated != fact.terminated
            || candidate.timed_out != fact.timed_out
        {
            return Err(());
        }
    }
    if slot.published {
        return Ok(None);
    }
    if slot.candidate.is_none() {
        slot.candidate = Some(StageFact {
            exit_code: fact.exit_code,
            at_native_ms: fact.at_native_ms,
            terminated: fact.terminated,
            timed_out: fact.timed_out,
        });
    }
    Ok(slot.candidate.clone())
}

fn publication_settled_slots(launched: &[bool], slots: &[StageFactSlot]) -> bool {
    launched
        .iter()
        .enumerate()
        .all(|(index, launched)| !*launched || slots.get(index).is_some_and(|slot| slot.published))
}

fn publication_settled(state: &Arc<PipelineState>) -> bool {
    let stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
    let launched: Vec<bool> = stages
        .iter()
        .map(|record| matches!(record.state, PipelineStageState::Launched(_)))
        .collect();
    let slots = state.facts.lock().unwrap_or_else(|p| p.into_inner());
    publication_settled_slots(&launched, &slots)
}

fn release_ready(
    job_empty: bool,
    io_workers: usize,
    queued: bool,
    facts_settled: bool,
    relays_settled: bool,
    stops_settled: bool,
    terminal_sent: bool,
) -> bool {
    job_empty
        && io_workers == 0
        && !queued
        && facts_settled
        && relays_settled
        && stops_settled
        && terminal_sent
}

/// Replay readiness for the latest stop per target: a queued but unenqueued
/// revision keeps ownership pending rather than silently dropping the fact.
/// Every committed target must have produced its final completed revision and
/// have it published. A successfully enqueued `requested`/`failed` revision is
/// a native request, not completion, and never qualifies. An empty target list
/// requires no fabricated proof.
fn stops_settled(state: &Arc<PipelineState>) -> bool {
    if !state.completion.is_consumer() {
        return true;
    }
    let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
    retirement.stops.iter().flatten().all(|stop| {
        // `completed` is set only after the completed revision was successfully
        // enqueued, and the retained snapshot already holds that revision.
        stop.completed && stop.pending_fact.is_none()
    })
}

/// The final release observation. The top-level consumer value is copied from
/// the same captured `cleanup.consumer`, never read again after the workers
/// stop, so the two representations are always identical.
fn final_release_observation(state: &Arc<PipelineState>) -> (Value, Option<Value>) {
    let cleanup = cleanup_state(state);
    let consumer = state
        .completion
        .is_consumer()
        .then(|| cleanup.get("consumer").cloned())
        .flatten();
    (cleanup, consumer)
}

/// One terminal-cleanup reconciliation round in production order: retain and
/// publish raw exits, poll relays, then maintain stops. Release uses this so a
/// committed target's completed revision is produced before ownership is
/// forgotten. Returns whether every proof obligation for this round is met.
fn reconcile_cleanup(link: &ServiceLink, state: &Arc<PipelineState>) -> bool {
    let observation = observe(state);
    if observation.conflict {
        let _ = link.error(
            "PROTOCOL_VIOLATION",
            "a stage exit fact changed after retention",
            None,
        );
        return false;
    }
    let published = publish_stage_facts(link, state, &observation.facts, &observation.launched);
    poll_relays(link, state);
    maintain_stops(link, state);
    settle_relays_for_release(link, state);
    published
        && publication_settled(state)
        && relays_settled(state)
        && stops_settled(state)
        && state.terminal_sent.load(Ordering::SeqCst)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Fact {
    exit_code: u32,
    at_native_ms: u64,
    terminated: bool,
    timed_out: bool,
}

/// Retains the first authoritative raw fact for one stage. The exit code is the
/// fact's identity: a later observation with the same code reuses the retained
/// fact and never re-decides its request-time flags, so a stop or deadline
/// update that lands after retention cannot fabricate a second fact. Only a
/// different code is a contradiction.
fn retain_observed_exit(
    slot: &mut StageFactSlot,
    observed: &Fact,
) -> std::result::Result<Option<StageFact>, ()> {
    if let Some(candidate) = slot.candidate.as_ref() {
        if candidate.exit_code != observed.exit_code {
            return Err(());
        }
        return Ok(Some(candidate.clone()));
    }
    let fact = StageFact {
        exit_code: observed.exit_code,
        at_native_ms: observed.at_native_ms,
        terminated: observed.terminated,
        timed_out: observed.timed_out,
    };
    slot.candidate = Some(fact.clone());
    Ok(Some(fact))
}

struct Observation {
    roots: Vec<RootObservation>,
    facts: Vec<Option<Fact>>,
    launched: Vec<bool>,
    all_launched_exited: bool,
    final_exit: Option<u32>,
    /// A retained raw exit was contradicted by a later observation. The waiter
    /// reports it once and stops publishing; the retained fact is untouched.
    conflict: bool,
}

/// One observation round in a fixed order: retain the exact handles under a
/// short lock, query every exit with no lock held, then commit the first raw
/// fact and its flags under one short stage lock. No stop-request or deadline
/// update can interleave between the flag read and the retention, and a
/// retained fact is never rewritten by a later observation.
fn observe(state: &Arc<PipelineState>) -> Observation {
    let snapshots = stage_snapshots(state);
    let queried: Vec<std::result::Result<Option<u32>, CoreError>> = snapshots
        .iter()
        .map(|snapshot| match snapshot {
            StageSnapshot::Process(process) => process.observed_exit_code(),
            _ => Ok(None),
        })
        .collect();
    let mut roots = Vec::with_capacity(snapshots.len());
    let mut facts = Vec::with_capacity(snapshots.len());
    let mut launched = Vec::with_capacity(snapshots.len());
    let mut all_launched_exited = true;
    let mut conflict = false;
    {
        // stop -> stages -> facts is the one commit order. A whole-graph stop
        // that is still resolving its outcome makes a first exit uncommittable:
        // the flag it would freeze is not yet decided.
        let stop = state.stop_request.lock().unwrap_or_else(|p| p.into_inner());
        let stop_in_flight = stop.in_flight;
        let stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
        let mut slots = state.facts.lock().unwrap_or_else(|p| p.into_inner());
        for (index, snapshot) in snapshots.iter().enumerate() {
            match snapshot {
                StageSnapshot::FailedLaunch => {
                    launched.push(false);
                    roots.push(RootObservation::FailedLaunch);
                    facts.push(None);
                }
                StageSnapshot::NotLaunched => {
                    launched.push(false);
                    roots.push(RootObservation::NotLaunched);
                    facts.push(None);
                }
                StageSnapshot::Process(_) => {
                    launched.push(true);
                    match queried.get(index) {
                        Some(Ok(Some(code))) => {
                            if slots[index].candidate.is_none() && stop_in_flight {
                                // Deferred: no fact, no failure, no target.
                                all_launched_exited = false;
                                roots.push(RootObservation::Deferred);
                                facts.push(None);
                            } else {
                                let record = &stages[index];
                                let observed = Fact {
                                    exit_code: *code,
                                    at_native_ms: monotonic_millis(),
                                    terminated: record.terminated,
                                    timed_out: record.timed_out,
                                };
                                roots.push(RootObservation::Exited(*code));
                                match retain_observed_exit(&mut slots[index], &observed) {
                                    Ok(candidate) => facts.push(candidate.map(|candidate| Fact {
                                        exit_code: candidate.exit_code,
                                        at_native_ms: candidate.at_native_ms,
                                        terminated: candidate.terminated,
                                        timed_out: candidate.timed_out,
                                    })),
                                    Err(()) => {
                                        conflict = true;
                                        facts.push(None);
                                    }
                                }
                            }
                        }
                        Some(Ok(None)) => {
                            all_launched_exited = false;
                            roots.push(RootObservation::Pending);
                            facts.push(None);
                        }
                        _ => {
                            all_launched_exited = false;
                            roots.push(RootObservation::ObservationError);
                            facts.push(None);
                        }
                    }
                }
            }
        }
    }
    let final_exit = if all_launched_exited {
        queried
            .last()
            .and_then(|result| result.as_ref().ok().copied().flatten())
    } else {
        None
    };
    Observation {
        roots,
        facts,
        launched,
        all_launched_exited,
        final_exit,
        conflict,
    }
}

fn start_relays(state: &Arc<PipelineState>) {
    let mut slots = state.relays.lock().unwrap_or_else(|p| p.into_inner());
    for slot in slots.iter_mut() {
        if slot.started {
            continue;
        }
        if slot.relay.start_lane().is_ok() {
            slot.started = true;
        }
    }
}

fn relay_eof_payload(epoch: u64, operation: &str, edge: usize, eof: &RelayProducerEof) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "producer-eof",
        "operationId": operation,
        "atNativeMs": eof.at_native_ms,
        "edgeIndex": edge,
        "readPrefix": eof.read_prefix,
        "retainedBytes": eof.retained_bytes,
    })
}

fn relay_error(error: &CoreError) -> Value {
    json!({
        "code": "NATIVE_ERROR",
        "phase": "running",
        "message": error.message(),
        "retryable": false,
        "nativeCode": error.code(),
    })
}

fn relay_closure_kind(win32_code: u32) -> &'static str {
    match win32_code {
        233 => "disconnect",
        _ => "write-refused",
    }
}

fn relay_closure_payload(
    epoch: u64,
    operation: &str,
    edge: usize,
    closure: &RelayConsumerClosure,
) -> Value {
    let read_prefix = closure
        .written_prefix
        .saturating_add(closure.retained_bytes);
    json!({
        "v": 1, "epoch": epoch, "kind": "consumer-closure",
        "operationId": operation,
        "atNativeMs": closure.at_native_ms,
        "edgeIndex": edge,
        "closure": relay_closure_kind(closure.win32_code),
        "readPrefix": read_prefix,
        "writtenPrefix": closure.written_prefix,
    })
}

fn relay_settlement_payload(
    epoch: u64,
    operation: &str,
    edge: usize,
    settlement: &RelaySettlement,
) -> Value {
    let error = settlement
        .error
        .as_ref()
        .map(relay_error)
        .unwrap_or(Value::Null);
    json!({
        "v": 1, "epoch": epoch, "kind": "relay-settlement",
        "operationId": operation,
        "atNativeMs": monotonic_millis(),
        "edgeIndex": edge,
        "state": if settlement.error.is_some() { "failed" } else { "settled" },
        "readPrefix": settlement.read_prefix,
        "writtenPrefix": settlement.written_prefix,
        "retainedBytes": 0,
        "discarded": settlement
            .discarded
            .iter()
            .map(|range| json!({ "from": range.from, "to": range.to }))
            .collect::<Vec<_>>(),
        "error": error,
    })
}

fn store_relay_eof(state: &Arc<PipelineState>, edge: usize, payload: Value) {
    let mut snapshot = state.consumer.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(slot) = snapshot.eofs.get_mut(edge) {
        *slot = Some(payload);
    }
}

fn store_relay_closure(state: &Arc<PipelineState>, edge: usize, payload: Value) {
    let mut snapshot = state.consumer.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(slot) = snapshot.closures.get_mut(edge) {
        *slot = Some(payload);
    }
}

fn store_relay_settlement(state: &Arc<PipelineState>, edge: usize, payload: Value) {
    let mut snapshot = state.consumer.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(slot) = snapshot.settlements.get_mut(edge) {
        *slot = Some(payload);
    }
}

fn publish_relay_eof(link: &ServiceLink, state: &Arc<PipelineState>, slot: &mut RelaySlot) -> bool {
    if slot.eof_published {
        return true;
    }
    let Some(eof) = slot.relay.producer_eof() else {
        return false;
    };
    let payload = relay_eof_payload(link.epoch, &state.operation_id, slot.edge_index, &eof);
    // The observation is authoritative even when this attempt is refused; the
    // published flag alone tracks enqueue success so the attempt is replayed.
    store_relay_eof(state, slot.edge_index, payload.clone());
    if !link.status(&payload) {
        return false;
    }
    slot.eof_published = true;
    true
}

fn publish_relay_closure(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    slot: &mut RelaySlot,
) -> bool {
    if slot.closure_published {
        return true;
    }
    let Some(closure) = slot.relay.consumer_closure() else {
        return false;
    };
    let payload = relay_closure_payload(link.epoch, &state.operation_id, slot.edge_index, &closure);
    store_relay_closure(state, slot.edge_index, payload.clone());
    if !link.status(&payload) {
        return false;
    }
    slot.closure_published = true;
    true
}

fn publish_relay_settlement(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    slot: &mut RelaySlot,
) -> bool {
    if slot.settlement_published {
        return true;
    }
    if slot.settlement_fact.is_none() {
        let Some(settlement) = slot.relay.settlement().cloned() else {
            return false;
        };
        // EOF eligibility and final proof are derived from the settlement
        // itself, not from a successful enqueue. The complete wire fact is
        // frozen here, before the first snapshot or enqueue exposure.
        slot.settled_clean = settlement.error.is_none()
            && settlement.read_prefix == settlement.written_prefix
            && settlement.discarded.is_empty();
        let payload = relay_settlement_payload(
            link.epoch,
            &state.operation_id,
            slot.edge_index,
            &settlement,
        );
        store_relay_settlement(state, slot.edge_index, payload.clone());
        slot.settlement_fact = Some(payload);
    }
    let payload = slot.settlement_fact.clone().expect("settlement fact");
    // A retry replays the same fact byte for byte; it never re-samples a clock.
    if !link.status(&payload) {
        return false;
    }
    slot.settlement_published = true;
    true
}

struct RelayWorking<'a> {
    state: &'a Arc<PipelineState>,
    slots: Option<Vec<RelaySlot>>,
}

impl Drop for RelayWorking<'_> {
    fn drop(&mut self) {
        if let Some(slots) = self.slots.take() {
            *self.state.relays.lock().unwrap_or_else(|p| p.into_inner()) = slots;
        }
        self.state.relay_busy.store(false, Ordering::SeqCst);
    }
}

/// Runs relay work without holding the relay lock across lane I/O,
/// cancellation or control publication. The slots are returned on unwind.
fn with_relays<T>(
    state: &Arc<PipelineState>,
    body: impl FnOnce(&mut Vec<RelaySlot>) -> T,
) -> Option<T> {
    let slots = {
        let mut guard = state.relays.lock().unwrap_or_else(|p| p.into_inner());
        if state.relay_busy.swap(true, Ordering::SeqCst) {
            return None;
        }
        std::mem::take(&mut *guard)
    };
    let mut working = RelayWorking {
        state,
        slots: Some(slots),
    };
    Some(body(working.slots.as_mut().expect("relay slots")))
}

fn poll_relays(link: &ServiceLink, state: &Arc<PipelineState>) {
    if !state.completion.is_consumer() {
        return;
    }
    let _ = with_relays(state, |slots| {
        for slot in slots.iter_mut() {
            let _ = publish_relay_eof(link, state, slot);
            match slot.relay.poll() {
                RelayPoll::Idle | RelayPoll::Pending { .. } => {}
                RelayPoll::FailedPending { .. } => {
                    slot.guard.take();
                    // An unexpected relay failure claims terminal cleanup before
                    // the retained read-A is released.
                    claim_failure(state);
                    terminate(state, link);
                    if slot.relay.authorize_close() {
                        let _ = publish_relay_settlement(link, state, slot);
                    }
                }
                RelayPoll::AwaitingClose { .. } => {
                    slot.guard.take();
                    let _ = publish_relay_closure(link, state, slot);
                }
                RelayPoll::Settled(_) | RelayPoll::Failed(_) => {
                    slot.guard.take();
                    let _ = publish_relay_settlement(link, state, slot);
                }
                RelayPoll::Uncertain(uncertainty) => {
                    slot.guard.take();
                    if !slot.uncertain {
                        slot.uncertain = true;
                        claim_failure(state);
                        terminate(state, link);
                        let _ = link.error("NATIVE_ERROR", &uncertainty.error.to_string(), None);
                    }
                }
            }
        }
    });
}

fn authorize_decision_edge(link: &ServiceLink, state: &Arc<PipelineState>, edge: usize) {
    let _ = with_relays(state, |slots| {
        if let Some(slot) = slots.iter_mut().find(|slot| slot.edge_index == edge) {
            if slot.relay.authorize_close() {
                slot.close_authorized = true;
                let _ = publish_relay_settlement(link, state, slot);
            }
        }
    });
}

fn terminal_committed(state: &Arc<PipelineState>) -> bool {
    let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    decision.terminal
        || decision.cause != PipelineCause::Exited
        || state.terminal_frame_sent.load(Ordering::SeqCst)
        || state.terminal_sent.load(Ordering::SeqCst)
}

/// The exact retained stage Job handles. Taking the snapshot under the stage
/// lock and releasing it lets every later native query run without a lock.
fn stage_job_handles(state: &Arc<PipelineState>) -> Vec<Option<Arc<Job>>> {
    state
        .stages
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .map(|record| record.job.clone())
        .collect()
}

fn apply_target_stops(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    sequence: u64,
    targets: &[(usize, &'static str)],
) {
    let jobs = stage_job_handles(state);
    for (stage, root) in targets {
        // The stop request runs with no stage or retirement lock held.
        let outcome = match jobs.get(*stage).and_then(Option::as_ref) {
            Some(job) => job.terminate(0).err(),
            None => Some(CoreError::new(
                "NATIVE_ERROR",
                "the retained stage Job is missing",
            )),
        };
        let status = if outcome.is_some() {
            "failed"
        } else {
            "requested"
        };
        {
            let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            let stop = retirement.stops[*stage].get_or_insert_with(|| StopState {
                decision_sequence: sequence,
                revision: 0,
                completed: false,
                next_attempt_ms: monotonic_millis().saturating_add(100),
                root,
                decided_at: monotonic_millis(),
                pending_fact: None,
                pending_revision: 0,
            });
            let _ = queue_stop_fact(
                link,
                state,
                *stage,
                stop,
                sequence,
                status,
                outcome.as_ref(),
            );
        }
        // Publish outside the retirement lock: maintain_stop_fact acquires it.
        maintain_stop_fact(link, state, *stage);
    }
}

/// Queues one stop revision. Completion is irreversible and a pending final
/// payload is never replaced, so stale work cannot downgrade a target. Returns
/// false when the revision was refused.
fn queue_stop_fact(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    stage: usize,
    stop: &mut StopState,
    decision_sequence: u64,
    status: &'static str,
    error: Option<&CoreError>,
) -> bool {
    if stop.completed {
        return false;
    }
    let pending_final = stop
        .pending_fact
        .as_ref()
        .and_then(|payload| payload.get("status"))
        .and_then(Value::as_str)
        == Some("completed");
    if pending_final {
        return false;
    }
    let revision = stop.pending_revision.max(stop.revision).saturating_add(1);
    let payload = json!({
        "v": 1, "epoch": link.epoch, "kind": "retirement-stop",
        "operationId": state.operation_id,
        "atNativeMs": monotonic_millis(),
        "decisionSequence": decision_sequence,
        "stageIndex": stage,
        "scope": "stage-job",
        "method": "terminate-job",
        "revision": revision,
        "status": status,
        "error": error.map(relay_error).unwrap_or(Value::Null),
    });
    stop.pending_fact = Some(payload);
    stop.pending_revision = revision;
    true
}

/// The latest stop observation is authoritative even when this enqueue is
/// refused, so recovery can replay it after a dropped STATUS. Lower revisions
/// never replace newer retained state.
fn store_relay_stop(state: &Arc<PipelineState>, stage: usize, payload: &Value) {
    let revision = payload
        .get("revision")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let mut snapshot = state.consumer.lock().unwrap_or_else(|p| p.into_inner());
    let Some(slot) = snapshot.stops.get_mut(stage) else {
        return;
    };
    let retained = slot
        .as_ref()
        .and_then(|value| value.get("revision"))
        .and_then(Value::as_u64)
        .unwrap_or_default();
    if revision >= retained {
        *slot = Some(payload.clone());
    }
}

fn maintain_stop_fact(link: &ServiceLink, state: &Arc<PipelineState>, stage: usize) {
    let (payload, revision) = {
        let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        let Some(stop) = retirement.stops[stage].as_ref() else {
            return;
        };
        let Some(payload) = stop.pending_fact.clone() else {
            return;
        };
        (payload, stop.pending_revision)
    };
    store_relay_stop(state, stage, &payload);
    if !link.status(&payload) {
        return;
    }
    let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(stop) = retirement.stops[stage].as_mut() {
        if stop.pending_revision == revision {
            stop.revision = revision;
            stop.pending_fact = None;
            if payload.get("status").and_then(Value::as_str) == Some("completed") {
                // Completion is monotone: a later observation never resets it.
                stop.completed = true;
            }
        }
    }
}

fn maintain_stops(link: &ServiceLink, state: &Arc<PipelineState>) {
    let jobs = stage_job_handles(state);
    let now = monotonic_millis();
    for (stage, job) in jobs.iter().enumerate() {
        // Retry a queued but unenqueued stop fact first.
        maintain_stop_fact(link, state, stage);
        // Admission captures the published revision this observation is based
        // on. Every later commit revalidates it, so a caller that paused cannot
        // act on a target another caller already completed.
        let (sequence, retry, observed_revision) = {
            let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            let Some(stop) = retirement.stops[stage].as_ref() else {
                continue;
            };
            if stop.completed || stop.pending_fact.is_some() {
                continue;
            }
            let retry = now >= stop.next_attempt_ms;
            (stop.decision_sequence, retry, stop.revision)
        };
        // Both observations run outside every lock.
        let job_empty = job.as_ref().and_then(|job| job.is_empty().ok());
        let raw_exit_published = {
            let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
            facts
                .get(stage)
                .is_some_and(|slot| slot.published && slot.candidate.is_some())
        };
        let complete = job_empty == Some(true) && raw_exit_published;
        if !complete && !retry {
            continue;
        }
        {
            let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            let Some(stop) = retirement.stops[stage].as_mut() else {
                continue;
            };
            if stop.completed || stop.pending_fact.is_some() || stop.revision != observed_revision {
                continue;
            }
            stop.next_attempt_ms = now.saturating_add(100);
        }
        // The exact stale-admission pause for the regression.
        #[cfg(test)]
        PauseGate::pause(&MAINTAIN_COMMIT_GATE);
        if complete {
            let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(stop) = retirement.stops[stage].as_mut() {
                if !stop.completed
                    && stop.pending_fact.is_none()
                    && stop.revision == observed_revision
                {
                    let _ = queue_stop_fact(link, state, stage, stop, sequence, "completed", None);
                }
            }
        } else {
            // Revalidate before the native retry: stale work issues no stop.
            let current = {
                let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
                retirement.stops[stage].as_ref().is_some_and(|stop| {
                    !stop.completed
                        && stop.pending_fact.is_none()
                        && stop.revision == observed_revision
                })
            };
            if !current {
                continue;
            }
            let outcome = job.as_ref().and_then(|job| job.terminate(0).err());
            let status = if outcome.is_some() {
                "failed"
            } else {
                "requested"
            };
            let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(stop) = retirement.stops[stage].as_mut() {
                if !stop.completed
                    && stop.pending_fact.is_none()
                    && stop.revision == observed_revision
                {
                    let _ = queue_stop_fact(
                        link,
                        state,
                        stage,
                        stop,
                        sequence,
                        status,
                        outcome.as_ref(),
                    );
                }
            }
        }
        // Publish after the queue guard is released.
        maintain_stop_fact(link, state, stage);
    }
}

struct StageView {
    observation: RootObservation,
    exit_zero_published: bool,
    exit_zero_at: Option<u64>,
    job_empty: Option<bool>,
}

/// Builds the eligibility view from the caller's single observation round.
/// `exit_zero_published` is the publication fact the wire requires before a
/// cut; it is separate from the managed-exit policy classification.
fn gather_stage_views(state: &Arc<PipelineState>, observation: &Observation) -> Vec<StageView> {
    let counts = state.matrix.len();
    let published: Vec<Option<StageFact>> = {
        let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
        (0..counts)
            .map(|index| {
                facts
                    .get(index)
                    .filter(|slot| slot.published)
                    .and_then(|slot| slot.candidate.clone())
            })
            .collect()
    };
    let jobs = stage_job_handles(state);
    (0..counts)
        .map(|index| {
            let published_exit = published.get(index).cloned().flatten();
            StageView {
                observation: observation
                    .roots
                    .get(index)
                    .copied()
                    .unwrap_or(RootObservation::NotLaunched),
                exit_zero_published: published_exit
                    .as_ref()
                    .is_some_and(|fact| fact.exit_code == 0),
                exit_zero_at: published_exit
                    .filter(|fact| fact.exit_code == 0)
                    .map(|fact| fact.at_native_ms),
                job_empty: jobs
                    .get(index)
                    .and_then(Option::as_ref)
                    .map(|job| job.is_empty().ok())
                    .unwrap_or(None),
            }
        })
        .collect()
}

struct EdgeView {
    eof_ready: bool,
    closure_ready: bool,
}

fn gather_edge_views(state: &Arc<PipelineState>, edges: usize) -> Vec<EdgeView> {
    let slots = state.relays.lock().unwrap_or_else(|p| p.into_inner());
    if state.relay_busy.load(Ordering::SeqCst) {
        return (0..edges)
            .map(|_| EdgeView {
                eof_ready: false,
                closure_ready: false,
            })
            .collect();
    }
    (0..edges)
        .map(|edge| {
            let slot = slots.iter().find(|slot| slot.edge_index == edge);
            let eof_ready = slot.is_some_and(|slot| {
                slot.eof_published && slot.settlement_published && slot.settled_clean
            });
            let closure_ready = slot.is_some_and(|slot| {
                slot.closure_published && slot.relay.consumer_closure().is_some()
            });
            EdgeView {
                eof_ready,
                closure_ready,
            }
        })
        .collect()
}

/// One lifecycle transaction: admission, the bounded nonblocking outbox
/// enqueue and the action commit are serialized against every terminal-cause
/// writer on the decision lock. Only bounded publication and state mutation run
/// inside it; no pipe write, queue wait, native query or callback does.
///
/// Lock order: decision -> retirement, then stages -> facts for snapshots.
/// No path holds retirement while taking stages or facts.
fn retry_staged(link: &ServiceLink, state: &Arc<PipelineState>) {
    let staged = {
        let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement.staged.take()
    };
    let Some(staged) = staged else {
        return;
    };
    let decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    if decision.terminal || decision.cause != PipelineCause::Exited {
        // A terminal or failure/cancel/deadline winner that precedes the
        // enqueue abandons the action: no sequence, target or stop authority.
        return;
    }
    if !link.status(&staged.fact) {
        // Refusal consumes no sequence and leaves whole-graph cleanup
        // available. The waiter re-derives a fresh action from later evidence.
        return;
    }
    {
        let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement.last_cut = staged.cut;
        retirement.next_sequence = staged.sequence.saturating_add(1);
        for (stage, root) in &staged.targets {
            if let Some(targeted) = retirement.targeted.get_mut(*stage) {
                *targeted = true;
            }
            retirement.stops[*stage] = Some(StopState {
                decision_sequence: staged.sequence,
                revision: 0,
                completed: false,
                next_attempt_ms: monotonic_millis().saturating_add(100),
                root,
                decided_at: staged.at,
                pending_fact: None,
                pending_revision: 0,
            });
        }
        retirement.staged = None;
    }
    drop(decision);
    state
        .consumer
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .retirements
        .push(staged.fact);
    let targets = staged.targets.clone();
    apply_target_stops(link, state, staged.sequence, &targets);
    authorize_decision_edge(link, state, staged.edge_index);
}

fn create_retirement(link: &ServiceLink, state: &Arc<PipelineState>) {
    if terminal_committed(state) {
        return;
    }
    let stage_count = state.matrix.len();
    let (last_cut, staged_busy) = {
        let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        (retirement.last_cut, retirement.staged.is_some())
    };
    if staged_busy || stage_count < 2 {
        return;
    }
    // One observation round retains the raw facts before any arbitration.
    let observation = observe(state);
    let views = gather_stage_views(state, &observation);
    // An observation that fails or reports a nonzero exit is a prior failure,
    // never a live target. Harvest it into the first-cause path before any new
    // action is chosen.
    let rows = harvest_observed(state, &observation);
    if claim_harvested_failure(
        &mut state.decision.lock().unwrap_or_else(|p| p.into_inner()),
        &rows,
    ) {
        return;
    }
    let edge_views = gather_edge_views(state, stage_count.saturating_sub(1));
    let targeted = {
        let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement.targeted.clone()
    };
    for cut in (last_cut.saturating_add(1))..stage_count {
        let consumer = &views[cut];
        if !consumer.exit_zero_published {
            continue;
        }
        let edge = cut - 1;
        let proof = &edge_views[edge];
        if !(proof.eof_ready || proof.closure_ready) {
            continue;
        }
        let mut targets: Vec<(usize, &'static str)> = Vec::new();
        for (stage, view) in views.iter().enumerate().take(cut) {
            if targeted.get(stage).copied().unwrap_or(true) {
                continue;
            }
            let root = match view.observation {
                RootObservation::Exited(0) => "exited",
                RootObservation::Pending => "live",
                // Nonzero, observation error, failed launch or a stage that
                // never launched is not a target disposition.
                _ => continue,
            };
            // A live root is its own proved scope. An exited root needs a
            // proved nonempty stage scope; an unknown scope is not proof.
            let has_scope = root == "live" || view.job_empty == Some(false);
            if has_scope {
                targets.push((stage, root));
            }
        }
        if targets.is_empty() {
            continue;
        }
        let (sequence, epoch) = {
            let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            (retirement.next_sequence, link.epoch)
        };
        let at = monotonic_millis();
        let exit_at = consumer.exit_zero_at.unwrap_or(at);
        let fact = json!({
            "v": 1, "epoch": epoch, "kind": "retirement",
            "operationId": state.operation_id,
            "atNativeMs": at,
            "sequence": sequence,
            "cutConsumerStageIndex": cut,
            "edgeIndex": edge,
            "reason": "consumer-success",
            "affectedPrefix": (0..cut).collect::<Vec<_>>(),
            "targets": targets
                .iter()
                .map(|(stage, root)| json!({ "stageIndex": stage, "root": root }))
                .collect::<Vec<_>>(),
            "consumerExit": {
                "exitCode": 0,
                "atNativeMs": exit_at,
                "certainty": "proved",
            },
        });
        {
            let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            retirement.staged = Some(StagedRetirement {
                fact,
                sequence,
                at,
                cut,
                edge_index: edge,
                targets,
            });
        }
        retry_staged(link, state);
        return;
    }
}

fn maintain_retirement(link: &ServiceLink, state: &Arc<PipelineState>) {
    if !state.completion.is_consumer() || !state.launch_committed.load(Ordering::SeqCst) {
        return;
    }
    maintain_stops(link, state);
    retry_staged(link, state);
    create_retirement(link, state);
}

fn drain_relays(link: &ServiceLink, state: &Arc<PipelineState>, bound: Duration) {
    if !state.completion.is_consumer() {
        return;
    }
    let deadline = Instant::now() + bound;
    loop {
        let outcome = with_relays(state, |slots| {
            let mut settled = true;
            for slot in slots.iter_mut() {
                if !slot.started
                    && slot.relay.settlement().is_none()
                    && slot.relay.start_error().is_none()
                {
                    // Terminal cleanup authority over a lane that never began:
                    // release its exact ends and buffer and retain the exact
                    // zero-prefix settlement. Idle is not proof, so a refused
                    // closure keeps the edge pending instead of claiming it. A
                    // failed start retains its ends and is settled by the poll
                    // and authorization below.
                    slot.guard.take();
                    if slot.relay.close_unstarted() {
                        if !publish_relay_settlement(link, state, slot) {
                            settled = false;
                        }
                    } else {
                        settled = false;
                    }
                    continue;
                }
                let _ = publish_relay_eof(link, state, slot);
                slot.relay.stop(Duration::from_millis(25));
                match slot.relay.poll() {
                    RelayPoll::Idle | RelayPoll::Pending { .. } => {
                        settled = false;
                    }
                    RelayPoll::FailedPending { .. } | RelayPoll::AwaitingClose { .. } => {
                        slot.guard.take();
                        if slot.relay.authorize_close() {
                            slot.close_authorized = true;
                            if !publish_relay_settlement(link, state, slot) {
                                settled = false;
                            }
                        } else {
                            settled = false;
                        }
                    }
                    RelayPoll::Settled(_) | RelayPoll::Failed(_) => {
                        slot.guard.take();
                        if !publish_relay_settlement(link, state, slot) {
                            settled = false;
                        }
                    }
                    RelayPoll::Uncertain(_) => {
                        slot.guard.take();
                        slot.uncertain = true;
                        settled = false;
                    }
                }
            }
            settled
        });
        if matches!(outcome, Some(true)) {
            return;
        }
        if Instant::now() >= deadline {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn settle_relays_for_release(link: &ServiceLink, state: &Arc<PipelineState>) {
    drain_relays(link, state, Duration::from_millis(50));
}

fn relays_settled(state: &Arc<PipelineState>) -> bool {
    if !state.completion.is_consumer() {
        return true;
    }
    let slots = state.relays.lock().unwrap_or_else(|p| p.into_inner());
    if state.relay_busy.load(Ordering::SeqCst) {
        return false;
    }
    slots
        .iter()
        .all(|slot| !slot.uncertain && slot.settlement_published)
}

fn waiter_loop(shared: Arc<Shared>, state: Arc<PipelineState>) {
    loop {
        if state.released.load(Ordering::SeqCst) {
            return;
        }
        // Harvest raw exits once; apply the failure/loss claim before explicit
        // intent and before the due bound. A retained decision is never
        // rewritten.
        // One observation round: it retains the first raw fact before any
        // arbitration, so classification never depends on outbound publication.
        let observation = observe(&state);
        let Observation {
            facts,
            launched,
            all_launched_exited,
            final_exit,
            conflict,
            ..
        } = &observation;
        if *conflict {
            // The retained fact is authoritative. Report once, stop publishing
            // and let the normal failed-cleanup path settle ownership.
            let _ = shared.publication.error(
                "PROTOCOL_VIOLATION",
                "a stage exit fact changed after retention",
                None,
            );
            claim_failure(&state);
            terminate(&state, &shared.publication);
        }
        // One shared classification for every harvester: only a proved
        // post-decision exit of a committed live target is managed. Raw facts
        // stay unchanged.
        let rows = harvest_observed(&state, &observation);
        claim_harvested_failure(
            &mut state.decision.lock().unwrap_or_else(|p| p.into_inner()),
            &rows,
        );
        if shared.publication.shutdown.load(Ordering::SeqCst) {
            claim_cause(
                &mut state.decision.lock().unwrap_or_else(|p| p.into_inner()),
                PipelineCause::Lost,
            );
        }
        if state.cancel.load(Ordering::SeqCst) {
            claim_explicit_cancel(&state);
            terminate(&state, &shared.publication);
        } else if let Some(fact) = commit_due_deadline(&state, &rows) {
            publish_deadline(&shared.publication, &state, &fact);
        }
        // A failed stop request is retried independently of publication.
        ensure_stopped(&shared, &state);
        let facts_published =
            !*conflict && publish_stage_facts(&shared.publication, &state, facts, launched);
        // A withheld failure refusal waits only for its own winning raw exit,
        // never for unrelated still-running stages.
        let _ = flush_spawn_ack(&shared, &state);
        poll_relays(&shared.publication, &state);
        maintain_retirement(&shared.publication, &state);
        if !facts_published {
            std::thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
            continue;
        }
        if state.terminal_sent.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
            continue;
        }
        if state.partial {
            if *all_launched_exited {
                terminal_record(&shared, &state, false);
            }
        } else if let Some(code) = *final_exit {
            let retained = state
                .facts
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .last()
                .and_then(|slot| slot.candidate.clone());
            let stored = {
                let mut slot = state
                    .final_exit_fact
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                slot.get_or_insert_with(|| {
                    retained.unwrap_or_else(|| {
                        let timed_out = state
                            .stages
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .last()
                            .map(|record| record.timed_out)
                            .unwrap_or(false);
                        StageFact {
                            exit_code: code,
                            at_native_ms: monotonic_millis(),
                            terminated: false,
                            timed_out,
                        }
                    })
                })
                .clone()
            };
            if !state.exit_sent.load(Ordering::SeqCst) {
                let sent = {
                    let _gate = state
                        .deadline_publish
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    flush_deadline_locked(&shared.publication, &state)
                        && shared
                            .send_status(&exit_frame(&state.operation_id, &stored, shared.epoch))
                            .is_ok()
                };
                if !sent {
                    std::thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
                    continue;
                }
                state.exit_sent.store(true, Ordering::SeqCst);
            }
            terminal_record(&shared, &state, true);
        }
        std::thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
    }
}

fn exit_frame(operation: &str, fact: &StageFact, epoch: u64) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "exit",
        "operationId": operation,
        "exitCode": fact.exit_code, "signal": null,
        "atNativeMs": fact.at_native_ms,
        "stagesComplete": true,
    })
}

/// Waits for output completion while re-evaluating the one decision, so a
/// bound that expires during the drain is still selected before the terminal
/// cause is read. Returns whether output actually completed.
fn drain_output(shutdown: &AtomicBool, state: &Arc<PipelineState>, wait_for_output: bool) -> bool {
    let bound = if wait_for_output {
        None
    } else {
        Some(Instant::now() + Duration::from_millis(OUTPUT_WAIT_MS))
    };
    loop {
        if *state.output_done.lock().unwrap_or_else(|p| p.into_inner())
            || state.released.load(Ordering::SeqCst)
            || shutdown.load(Ordering::SeqCst)
        {
            break;
        }
        if bound.is_some_and(|limit| Instant::now() >= limit) {
            break;
        }
        if deadline_decision(state).is_some() {
            break;
        }
        let done = state.output_done.lock().unwrap_or_else(|p| p.into_inner());
        let (guard, _) = state
            .output_cv
            .wait_timeout(done, Duration::from_millis(100))
            .unwrap_or_else(|p| p.into_inner());
        drop(guard);
    }
    *state.output_done.lock().unwrap_or_else(|p| p.into_inner())
}

struct TerminalSnapshot {
    rows: Vec<Value>,
    empty: bool,
    pending_io: bool,
}

/// Resolves the per-stage stream counters before any state lock is taken.
fn terminal_counters(
    shared: &Arc<Shared>,
    state: &Arc<PipelineState>,
) -> Vec<(Value, Value, Value)> {
    let last = state.matrix.len().saturating_sub(1);
    (0..state.matrix.len())
        .map(|index| {
            let stdin_counter = if index == 0 && state.streams.stdin.is_some() {
                json!(state.stdin_accepted.load(Ordering::SeqCst))
            } else {
                Value::Null
            };
            let stdout_counter = if index == last {
                stream_of(shared, state.streams.stdout)
                    .map(|stream| json!(stream.sent_offset.load(Ordering::SeqCst)))
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            let stderr_counter = state
                .streams
                .stderr
                .get(index)
                .and_then(|number| stream_of(shared, *number))
                .map(|stream| json!(stream.sent_offset.load(Ordering::SeqCst)))
                .unwrap_or(Value::Null);
            (stdin_counter, stdout_counter, stderr_counter)
        })
        .collect()
}

/// Snapshots the immutable terminal rows under one short stage/fact scope,
/// releases both guards, and only then queries the Job. No stage, fact or
/// retirement mutex surrounds the native query.
fn terminal_snapshot(
    state: &Arc<PipelineState>,
    counters: &[(Value, Value, Value)],
    relays_ready: bool,
) -> TerminalSnapshot {
    let rows: Vec<Value> = {
        let stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
        let facts = state.facts.lock().unwrap_or_else(|p| p.into_inner());
        stages
            .iter()
            .enumerate()
            .map(|(index, record)| {
                let fact = facts.get(index).and_then(|slot| slot.candidate.as_ref());
                let (stdin_counter, stdout_counter, stderr_counter) = counters
                    .get(index)
                    .cloned()
                    .unwrap_or((Value::Null, Value::Null, Value::Null));
                json!({
                    "index": record.index,
                    "launched": matches!(record.state, PipelineStageState::Launched(_)),
                    "exitCode": fact.map(|fact| fact.exit_code),
                    "signal": Value::Null,
                    "atNativeMs": fact.map(|fact| fact.at_native_ms),
                    "certainty": if fact.is_some() { "proved" } else { "uncertain" },
                    "terminated": record.terminated,
                    "timedOut": record.timed_out,
                    "counters": {
                        "stdin": stdin_counter,
                        "stdout": stdout_counter,
                        "stderr": stderr_counter,
                    },
                })
            })
            .collect()
    };
    #[cfg(test)]
    PauseGate::pause(&TERMINAL_QUERY_GATE);
    let empty = state.job.is_empty().unwrap_or(false);
    let pending_io = state.io_workers.load(Ordering::SeqCst) > 0
        || !state.stdin_done.load(Ordering::SeqCst)
        || !relays_ready;
    TerminalSnapshot {
        rows,
        empty,
        pending_io,
    }
}

fn terminal_record(shared: &Arc<Shared>, state: &Arc<PipelineState>, wait_for_output: bool) {
    if state.completion.is_consumer() {
        drain_relays(
            &shared.publication,
            state,
            Duration::from_millis(OUTPUT_WAIT_MS),
        );
    }
    // The drain keeps observing the effective bound. A decision selected here
    // is published and stopped before the terminal cause is read.
    let output_complete = drain_output(&shared.shutdown, state, wait_for_output)
        && !state.output_failed.load(Ordering::SeqCst);
    let (retained_deadline, cause) = {
        let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        decision.terminal = true;
        (decision.deadline.clone(), decision.cause)
    };
    if let Some(fact) = retained_deadline.as_ref() {
        publish_deadline(&shared.publication, state, fact);
        // A deadline selected during the drain owns the stop; retry it here as
        // well as in the waiter.
        terminate(state, &shared.publication);
    }
    let cause = cause.as_str();
    let termination_state = {
        let termination = state.termination.lock().unwrap_or_else(|p| p.into_inner());
        termination.clone()
    };
    let final_exit_code = state
        .final_exit_fact
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|fact| fact.exit_code);
    // Compute relay readiness and the consumer snapshot before holding the
    // stage/fact locks so no stage->relay lock order is introduced.
    let relays_ready = relays_settled(state);
    let consumer_snapshot = if state.completion.is_consumer() {
        Some(
            state
                .consumer
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .json(),
        )
    } else {
        None
    };
    let counters = terminal_counters(shared, state);
    let TerminalSnapshot {
        rows,
        empty,
        pending_io,
    } = terminal_snapshot(state, &counters, relays_ready);
    if !state.terminal_frame_sent.load(Ordering::SeqCst) {
        if shared
            .send_control(
                frame_type::TERMINAL,
                0,
                &json!({ "v": 1, "epoch": shared.epoch, "kind": "terminal", "operationId": state.operation_id }),
            )
            .is_err()
        {
            return;
        }
        state.terminal_frame_sent.store(true, Ordering::SeqCst);
    }
    let mut record = json!({
        "v": 1, "epoch": shared.epoch, "kind": "terminal-record",
        "operationId": state.operation_id,
        "cause": cause,
        "exitCode": final_exit_code,
        "stagesComplete": final_exit_code.is_some(),
        "stages": rows,
        "cleanup": {
            "termination": if termination_state == PipelineTermination::Succeeded {
                "requested"
            } else {
                "not-requested"
            },
            "jobEmptiness": if empty { "empty" } else { "active" },
            "pendingIo": if pending_io { "pending" } else { "none" },
            "finalization": if empty && !pending_io { "complete" } else { "pending" },
        },
        "outputComplete": output_complete,
    });
    if let Some(fact) = retained_deadline.as_ref() {
        record["deadline"] = deadline_payload(fact);
    }
    if let Some(consumer) = consumer_snapshot {
        record["consumer"] = consumer;
    }
    if shared
        .send_control(frame_type::TERMINAL_RECORD, 0, &record)
        .is_err()
    {
        return;
    }
    state.terminal_sent.store(true, Ordering::SeqCst);
    state.publish_cv.notify_all();
}

pub fn cancel(shared: &Arc<Shared>, operation: &str) -> bool {
    if let Some(flag) = shared
        .launching
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(operation)
        .cloned()
    {
        flag.store(true, Ordering::SeqCst);
        return true;
    }
    let Some(state) = state_of(shared, operation) else {
        return false;
    };
    claim_explicit_cancel(&state);
    state.cancel.store(true, Ordering::SeqCst);
    terminate(&state, &shared.publication);
    true
}

pub fn cleanup_facts(shared: &Arc<Shared>, operation: &str) -> Option<Value> {
    let state = state_of(shared, operation)?;
    Some(cleanup_state(&state))
}

/// The authoritative cleanup observation for one operation. It is the same
/// object the query path and release report, so a late settlement or the latest
/// stop revision stays recoverable after the one terminal record.
fn cleanup_state(state: &Arc<PipelineState>) -> Value {
    let empty = state.job.is_empty().unwrap_or(false);
    let pending_io =
        state.io_workers.load(Ordering::SeqCst) > 0 || !state.stdin_done.load(Ordering::SeqCst);
    let facts_settled = publication_settled(state);
    let relays_settled = relays_settled(state);
    let stops_settled = stops_settled(state);
    let terminal_sent = state.terminal_sent.load(Ordering::SeqCst);
    let termination = state.termination.lock().unwrap_or_else(|p| p.into_inner());
    let complete =
        empty && !pending_io && facts_settled && relays_settled && stops_settled && terminal_sent;
    let mut reply = json!({
        "termination": if *termination == PipelineTermination::Succeeded {
            "requested"
        } else {
            "not-requested"
        },
        "jobEmptiness": if empty { "empty" } else { "active" },
        "pendingIo": if pending_io
            || !facts_settled
            || !relays_settled
            || !stops_settled
            || !terminal_sent
        {
            "pending"
        } else {
            "none"
        },
        "finalization": if complete { "complete" } else { "pending" },
    });
    drop(termination);
    if state.completion.is_consumer() {
        // The authoritative eventual snapshot: late settlements and the latest
        // stop revision stay recoverable after the one terminal record.
        reply["consumer"] = state
            .consumer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .json();
    }
    reply
}

/// Reconciles exits and any committed decision before answering, then performs
/// the extension as one transaction: harvest, clock, decision and graph update
/// are serialized. A future local cap never blocks; an elapsed graph bound, an
/// elapsed unfinished cap, a committed cause, a terminal commitment or an
/// inexact requested count refuses.
pub fn extend_deadline(
    shared: &Arc<Shared>,
    operation: &str,
    deadline: u64,
) -> Option<(bool, u64, u64, Vec<usize>)> {
    let state = state_of(shared, operation)?;
    if let Some(fact) = deadline_decision(&state) {
        publish_deadline(&shared.publication, &state, &fact);
    }
    let rows = harvest_rows(&state);
    let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
    claim_harvested_failure(&mut decision, &rows);
    let outcome = decide_extension(
        &mut decision,
        &state.stage_deadlines,
        &rows,
        monotonic_millis(),
        deadline,
        state.terminal_frame_sent.load(Ordering::SeqCst),
        state.terminal_sent.load(Ordering::SeqCst),
    );
    Some(outcome)
}

/// The outcome of an extension that arrived while the graph was launching.
pub enum LaunchExtension {
    /// The decision existed already, so the transaction applied it.
    Applied((bool, u64, u64, Vec<usize>)),
    /// The graph is not registered yet; the launch applies the bound at spawn.
    Recorded,
}

/// Takes one extension for an operation whose graph may still be launching. The
/// pending map is taken before the registry, the same order the launch uses, so
/// the bound is either recorded for the launch or applied to the registered
/// decision, never both and never neither.
pub fn extend_launching(shared: &Arc<Shared>, operation: &str, deadline: u64) -> LaunchExtension {
    let mut pending = shared
        .pending_deadline_extensions
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if state_of(shared, operation).is_some() {
        drop(pending);
        if let Some(outcome) = extend_deadline(shared, operation, deadline) {
            return LaunchExtension::Applied(outcome);
        }
        pending = shared
            .pending_deadline_extensions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
    }
    pending.insert(operation.to_string(), deadline);
    LaunchExtension::Recorded
}

pub fn release(shared: &Arc<Shared>, operation: &str, request_id: &str) -> bool {
    if let Some(flag) = shared
        .launching
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(operation)
        .cloned()
    {
        flag.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let launching = shared
                .launching
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(operation);
            if !launching {
                break;
            }
            if Instant::now() >= deadline {
                let _ = shared.send_status(&json!({
                    "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                    "requestId": request_id, "operationId": operation,
                    "found": false, "cleanup": null, "pending": ["launch"],
                }));
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let Some(state) = state_of(shared, operation) else {
        return false;
    };
    if state.releasing.swap(true, Ordering::SeqCst) {
        let _ = shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "cleanup",
            "requestId": request_id, "operationId": operation,
            "cleanup": cleanup_facts(shared, operation), "pending": ["release-in-flight"],
        }));
        return true;
    }
    state.cancel.store(true, Ordering::SeqCst);
    terminate(&state, &shared.publication);
    state.stdin_closed.store(true, Ordering::SeqCst);
    state.stdin_cv.notify_all();
    let deadline = Instant::now() + Duration::from_millis(RELEASE_WAIT_MS);
    loop {
        let empty = state.job.is_empty().unwrap_or(false);
        let io_workers = state.io_workers.load(Ordering::SeqCst);
        let queued = !state
            .stdin_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty();
        // Retention, raw-fact publication, relay settlement and stop
        // completion run before forgetting anything. A requested revision is
        // not a completed target.
        reconcile_cleanup(&shared.publication, &state);
        let facts_settled = publication_settled(&state);
        let relays_settled = relays_settled(&state);
        let stops_settled = stops_settled(&state);
        let terminal_sent = state.terminal_sent.load(Ordering::SeqCst);
        if release_ready(
            empty,
            io_workers,
            queued,
            facts_settled,
            relays_settled,
            stops_settled,
            terminal_sent,
        ) {
            break;
        }
        if Instant::now() >= deadline {
            state.releasing.store(false, Ordering::SeqCst);
            let mut pending = Vec::new();
            if !empty || io_workers != 0 || queued {
                pending.push("io");
            }
            if !facts_settled {
                pending.push("stage-facts");
            }
            if !terminal_sent {
                pending.push("terminal");
            }
            if !relays_settled {
                pending.push("relays");
            }
            if !stops_settled {
                pending.push("stops");
            }
            let _ = shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                "requestId": request_id, "operationId": operation,
                "found": true, "cleanup": cleanup_facts(shared, operation),
                "pending": pending,
            }));
            return true;
        }
        let (guard, _) = state
            .publish_cv
            .wait_timeout(
                state.facts.lock().unwrap_or_else(|p| p.into_inner()),
                Duration::from_millis(10),
            )
            .unwrap_or_else(|p| p.into_inner());
        drop(guard);
    }
    // One authoritative observation captured before release joins.
    let (cleanup, consumer) = final_release_observation(&state);
    state.released.store(true, Ordering::SeqCst);
    state.stdin_cv.notify_all();
    state.publish_cv.notify_all();
    let threads = std::mem::take(&mut *state.threads.lock().unwrap_or_else(|p| p.into_inner()));
    for thread in threads {
        let _ = thread.join();
    }
    remove_streams(shared, &state);
    shared
        .pipelines
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(operation);
    let mut reply = json!({
        "v": 1, "epoch": shared.epoch, "kind": "cleanup",
        "requestId": request_id, "operationId": operation, "found": true,
        "cleanup": cleanup,
        "stdin": state.streams.stdin.map(|_| json!({
            "acceptedBytes": state.stdin_accepted.load(Ordering::SeqCst),
            "writtenBytes": state.stdin_written.load(Ordering::SeqCst),
            "discardedBytes": state.stdin_accepted.load(Ordering::SeqCst)
                .saturating_sub(state.stdin_written.load(Ordering::SeqCst)),
        })),
    });
    if let Some(consumer) = consumer {
        // The identical normalized observation carried under cleanup.consumer.
        reply["consumer"] = consumer;
    }
    let _ = shared.send_status(&reply);
    true
}

pub fn accept_stdin(
    link: &ServiceLink,
    state: &Arc<PipelineState>,
    stream: &Arc<StreamState>,
    offset: u64,
    payload: &[u8],
) -> std::result::Result<(), &'static str> {
    if state.streams.stdin != Some(stream.number) {
        return Err("PROTOCOL_VIOLATION");
    }
    let expected = state.stdin_accepted.load(Ordering::SeqCst);
    let available = stream.in_credit.load(Ordering::SeqCst);
    if offset != expected || payload.len() as u64 > available {
        return Err("STREAM_OFFSET_MISMATCH");
    }
    // Over-fence bytes are never admitted: once the close fence exists â€”
    // pending or settled â€” input past it is refused without advancing any
    // count. A pending fence is already the operation's committed end of
    // input; waiting for settlement would admit bytes the writer can never
    // reconcile.
    let fence = (*state.close_final.lock().unwrap_or_else(|p| p.into_inner())).or(*state
        .close_applied
        .lock()
        .unwrap_or_else(|p| p.into_inner()));
    if let Some(final_offset) = fence {
        if offset.saturating_add(payload.len() as u64) > final_offset {
            return Err("STREAM_OFFSET_MISMATCH");
        }
    }
    stream
        .in_credit
        .fetch_sub(payload.len() as u64, Ordering::SeqCst);
    state
        .stdin_accepted
        .fetch_add(payload.len() as u64, Ordering::SeqCst);
    {
        // The settled check and the insertion run under the one queue lock the
        // writer uses to close and drain: a writer finishing between the check
        // and the insertion can no longer strand admitted bytes behind a drain
        // that already ran.
        let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
        if state.stdin_closed.load(Ordering::SeqCst) || state.stdin_done.load(Ordering::SeqCst) {
            // The writer is gone: nothing queued here ever drains, so the bytes are
            // accepted-discarded and named exactly, never queued.
            // The range is the cumulative discard width the broker accounts, as
            // the release gap names it: from what was written to what was accepted.
            let written = state.stdin_written.load(Ordering::SeqCst);
            let accepted_now = state.stdin_accepted.load(Ordering::SeqCst);
            drop(queue);
            let _ = link.control(
                frame_type::GAP,
                0,
                &json!({
                    "v": 1, "epoch": link.epoch, "kind": "gap",
                    "operationId": state.operation_id,
                    "streamNumber": state.streams.stdin,
                    "direction": "in",
                    "from": written,
                    "to": accepted_now,
                    "cause": "cancel-discard",
                }),
            );
            return Ok(());
        }
        queue.push_back((offset, payload.to_vec()));
        drop(queue);
    }
    state.stdin_cv.notify_all();
    Ok(())
}

pub fn apply_close(
    shared: &Arc<Shared>,
    state: &Arc<PipelineState>,
    number: u64,
    request: String,
    final_offset: u64,
) -> std::result::Result<(), &'static str> {
    if state.streams.stdin != Some(number) {
        return Err("PROTOCOL_VIOLATION");
    }
    let queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
    let accepted = state.stdin_accepted.load(Ordering::SeqCst);
    if final_offset < accepted {
        return Err("STREAM_OFFSET_MISMATCH");
    }
    if state.stdin_done.load(Ordering::SeqCst) {
        drop(queue);
        // The writer thread is gone: every answer comes from the retained
        // outcome. Queueing a new close here could never be answered and
        // would leave the broker retransmitting forever.
        let written = state.stdin_written.load(Ordering::SeqCst);
        let applied = *state
            .close_applied
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let failed_outcome = *state.close_failed.lock().unwrap_or_else(|p| p.into_inner());
        let answer = done_close_answer(
            applied,
            failed_outcome.map(|outcome| outcome.final_offset),
            final_offset,
        );
        if matches!(answer, DoneCloseAnswer::Applied) {
            let _ = shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                "requestId": request, "streamNumber": number,
                "direction": "in", "finalOffset": final_offset,
                "acceptedBytes": accepted,
                "writtenBytes": written,
                "discarded": [],
                "fence": "applied",
            }));
        } else if matches!(answer, DoneCloseAnswer::Failed) {
            // The matching retry replays exactly what the fence settled at.
            let outcome = failed_outcome.expect("the match implies the outcome");
            let _ = shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                "requestId": request, "streamNumber": number,
                "direction": "in", "finalOffset": outcome.final_offset,
                "acceptedBytes": outcome.accepted,
                "writtenBytes": outcome.written,
                "discarded": [{ "start": outcome.written, "end": outcome.accepted }],
                "fence": "failed",
            }));
        } else if matches!(answer, DoneCloseAnswer::Conflict) {
            // A changed offset after either outcome is the conflict.
            return Err("STREAM_OFFSET_MISMATCH");
        } else {
            return Err("STREAM_CLOSED");
        }
        return Ok(());
    }
    let mut pending = state.close_final.lock().unwrap_or_else(|p| p.into_inner());
    if pending.is_some_and(|offset| offset != final_offset) {
        return Err("STREAM_OFFSET_MISMATCH");
    }
    *state
        .close_request
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some(request);
    *pending = Some(final_offset);
    drop(pending);
    drop(queue);
    state.stdin_cv.notify_all();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reservation(stages: usize) -> PipelineReservation {
        PipelineReservation {
            completion: CompletionMode::Strict,
            stages: (0..stages)
                .map(|index| StageStreams {
                    index,
                    stdin: (index > 0).then_some(10 + index as u64),
                    stdout: 100 + index as u64,
                    stderr: 200 + index as u64,
                })
                .collect(),
            graph_stdin: None,
            processes: stages,
            stream_numbers: 3 * stages - 1,
            io_threads: stages + 1,
            charge: IoCharge {
                budget: Arc::new(Mutex::new(IoBudget {
                    live: 0,
                    pending: 0,
                })),
                threads: stages + 1 + 2,
                released: false,
            },
        }
    }

    #[test]
    fn limits_must_be_explicit() {
        let value = json!({
            "limits": {
                "threads": { "blockingPoolPerWorker": 16, "derivedGlobalBlockingMax": 64 },
                "processes": { "global": 128 }
            }
        });
        assert_eq!(graph_limits(&value), Ok((16, 128)));
        assert!(graph_limits(&json!({})).is_err());
        assert!(graph_limits(&json!({"limits": {}})).is_err());
    }

    #[test]
    fn sixteen_stage_pipe_need_exceeds_the_default_worker_pool() {
        let pipe =
            pipeline_demand(16, &PipelineInput::Pipe, CompletionMode::Strict).expect("demand");
        assert_eq!(pipe.io_threads + 2, 20);
        let default = PipelineCapacity {
            processes: 128,
            stream_numbers: 512,
            io_threads: 16,
        };
        assert_eq!(
            pipe.check(&default).expect_err("refused").code(),
            "NATIVE_CAPACITY_EXCEEDED"
        );
        // One configured thread is reserved for the fixed release lane.
        let twelve =
            pipeline_demand(12, &PipelineInput::Closed, CompletionMode::Strict).expect("demand");
        assert_eq!(twelve.io_threads + 2 + 1, 16);
        twelve.check(&default).expect("fits");
        let thirteen =
            pipeline_demand(13, &PipelineInput::Closed, CompletionMode::Strict).expect("demand");
        assert_eq!(thirteen.io_threads + 2 + 1, 17);
        assert!(thirteen.io_threads + 2 + 1 > default.io_threads);
    }

    #[test]
    fn graph_stage_shapes_are_contiguous_and_only_zero_is_special() {
        let good = json!({"graph": {"stages": [
            {"index": 0, "stdin": "file"},
            {"index": 1, "stdin": "pipe"}
        ]}});
        assert_eq!(stage_inputs(&good).expect("shapes"), vec!["file", "pipe"]);

        let closed_later = json!({"graph": {"stages": [
            {"index": 0, "stdin": "closed"},
            {"index": 1, "stdin": "closed"}
        ]}});
        assert!(stage_inputs(&closed_later).is_err());

        let gap = json!({"graph": {"stages": [
            {"index": 0, "stdin": "closed"},
            {"index": 2, "stdin": "pipe"}
        ]}});
        assert!(stage_inputs(&gap).is_err());
    }

    #[test]
    fn refusal_rows_are_complete_and_indexed() {
        let rows = rejection_rows(&reservation(3), "ARGUMENT_INVALID", "bad stage");
        let rows = rows.as_array().expect("rows");
        assert_eq!(rows.len(), 3);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["index"], json!(index));
            assert!(row["pid"].is_null());
            if index == 0 {
                assert_eq!(row["state"], json!("failed"));
                assert_eq!(row["error"]["code"], json!("ARGUMENT_INVALID"));
                assert_eq!(row["error"]["phase"], json!("launch"));
                assert_eq!(row["error"]["retryable"], json!(false));
            } else {
                assert_eq!(row["state"], json!("not-launched"));
                assert!(row["error"].is_null());
            }
        }
    }

    #[test]
    fn request_rows_are_complete_even_without_a_reservation() {
        let value = json!({"stages": [
            {"index": 0, "executable": "a"},
            {"index": 1, "executable": "b"}
        ]});
        let rows = request_rows(&value, "ARGUMENT_INVALID", "bad graph");
        let rows = rows.as_array().expect("rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["state"], json!("failed"));
        assert_eq!(rows[0]["error"]["retryable"], json!(false));
        assert_eq!(rows[1]["state"], json!("not-launched"));
    }

    #[test]
    fn held_stage_publication_keeps_release_pending() {
        let launched = [true];
        let fact = Fact {
            exit_code: 0,
            at_native_ms: 123,
            terminated: false,
            timed_out: false,
        };
        let mut slots = vec![StageFactSlot {
            candidate: None,
            published: false,
        }];
        let first = stage_fact_publication(&mut slots[0], &fact)
            .expect("candidate")
            .expect("first publication attempt");
        assert_eq!(first.at_native_ms, 123);
        assert!(!slots[0].published, "attempt is not enqueue proof");
        let retry = stage_fact_publication(&mut slots[0], &fact)
            .expect("candidate")
            .expect("retry keeps the timestamp");
        assert_eq!(retry.at_native_ms, 123);
        assert!(!publication_settled_slots(&launched, &slots));
        assert!(
            !release_ready(true, 0, false, false, true, true, true),
            "Job empty and readers done are not enough while the fact is unpublished"
        );
        slots[0].published = true;
        assert!(publication_settled_slots(&launched, &slots));
        assert!(release_ready(true, 0, false, true, true, true, true));
    }

    #[test]
    fn unlaunched_stages_need_no_fabricated_exit_fact() {
        let launched = [false];
        let slots = vec![StageFactSlot {
            candidate: None,
            published: false,
        }];
        assert!(publication_settled_slots(&launched, &slots));
    }
}

#[cfg(test)]
mod correction_tests {
    use super::*;

    #[test]
    fn exit_frame_uses_the_retained_fact_timestamp() {
        let fact = StageFact {
            exit_code: 9,
            at_native_ms: 777,
            terminated: true,
            timed_out: true,
        };
        let frame = exit_frame("op", &fact, 3);
        assert_eq!(frame["exitCode"], json!(9));
        assert_eq!(frame["atNativeMs"], json!(777));
        assert_eq!(frame["stagesComplete"], json!(true));
    }

    #[test]
    fn exposed_bindings_cover_the_exact_open_set_and_single_input_credit() {
        let bindings = exposed_bindings(7, &[2, 5], Some(1));
        assert_eq!(bindings.len(), 4);
        assert_eq!(
            bindings
                .iter()
                .map(|binding| binding.kind)
                .collect::<Vec<_>>(),
            vec![
                "process-stdout",
                "process-stderr",
                "process-stderr",
                "process-stdin"
            ]
        );
        assert_eq!(
            bindings
                .iter()
                .map(|binding| binding.number)
                .collect::<Vec<_>>(),
            vec![7, 2, 5, 1]
        );
        assert_eq!(
            bindings.iter().filter(|binding| binding.credit).count(),
            1,
            "only the exposed graph stdin carries initial credit"
        );
        let closed = exposed_bindings(7, &[2, 5], None);
        assert_eq!(closed.len(), 3);
        assert!(closed.iter().all(|binding| !binding.credit));
    }

    #[test]
    fn read_errors_are_failures_not_eof() {
        let error = ownership_core::error::CoreError::new("NATIVE_ERROR", "boom");
        match classify_read(Err(error)) {
            Some(ReadChunk::Failed(message)) => assert!(message.contains("boom")),
            _ => panic!("a read error must not become EOF"),
        }
        assert!(matches!(
            classify_read(Ok(ReadOutcome::Eof)),
            Some(ReadChunk::Eof)
        ));
    }

    #[test]
    fn invalid_acks_are_rejected() {
        assert!(matches!(validate_ack(None, 4), Err(AckFailure::Missing)));
        assert!(matches!(validate_ack(Some(0), 4), Err(AckFailure::Zero)));
        assert!(matches!(
            validate_ack(Some(5), 4),
            Err(AckFailure::OverAccepted)
        ));
        assert_eq!(validate_ack(Some(4), 4).expect("valid"), 4);
    }

    #[test]
    fn reserved_charge_moves_to_live_and_guards_release_it() {
        let budget = Arc::new(Mutex::new(IoBudget {
            live: 0,
            pending: 4,
        }));
        let mut charge = IoCharge {
            budget: Arc::clone(&budget),
            threads: 4,
            released: false,
        };
        charge.promote_to_live();
        {
            let state = budget.lock().unwrap();
            assert_eq!(state.pending, 0, "pending charge must be consumed");
            assert_eq!(state.live, 4, "the full charge must be live atomically");
        }
        drop(ThreadChargeGuard {
            budget: Arc::clone(&budget),
        });
        assert_eq!(budget.lock().unwrap().live, 3);
        drop(charge);
        assert_eq!(budget.lock().unwrap().live, 3);
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;
    use ownership_core::{spawn_in_job, LaunchRequest, Stdio};
    use ownership_worker::{effective_limit, evaluate_deadline};
    use std::sync::mpsc;

    fn reservation(stages: usize) -> PipelineReservation {
        PipelineReservation {
            completion: CompletionMode::Strict,
            stages: (0..stages)
                .map(|index| StageStreams {
                    index,
                    stdin: (index > 0).then_some(10 + index as u64),
                    stdout: 100 + index as u64,
                    stderr: 200 + index as u64,
                })
                .collect(),
            graph_stdin: None,
            processes: stages,
            stream_numbers: 3 * stages - 1,
            io_threads: stages + 1,
            charge: IoCharge {
                budget: Arc::new(Mutex::new(IoBudget {
                    live: 0,
                    pending: 0,
                })),
                threads: stages + 1 + 2,
                released: false,
            },
        }
    }

    fn row(index: usize, deadline: Value) -> Value {
        json!({
            "index": index,
            "executable": "fixture",
            "argv": [],
            "env": {},
            "deadlineNativeMs": deadline,
        })
    }

    fn open() -> StageObservation {
        StageObservation {
            unfinished: true,
            failure: false,
        }
    }

    fn done() -> StageObservation {
        StageObservation {
            unfinished: false,
            failure: false,
        }
    }

    fn failed() -> StageObservation {
        StageObservation {
            unfinished: false,
            failure: true,
        }
    }

    fn fact(graph: u64) -> PipelineDeadlineFact {
        PipelineDeadlineFact {
            source: ownership_worker::DeadlineSource::Graph,
            stage_indices: Vec::new(),
            deadline_native_ms: graph,
            at_native_ms: graph,
        }
    }

    #[test]
    fn a_missing_or_null_stage_cap_inherits_the_graph() {
        let graph = 10_000;
        let mut rows = vec![row(0, Value::Null), row(1, json!(400))];
        rows[0]
            .as_object_mut()
            .expect("row object")
            .remove("deadlineNativeMs");
        let specs = parse_stage_specs(&rows, &reservation(2), graph).expect("parsed");
        assert_eq!(specs[0].deadline_native_ms, None);
        assert_eq!(specs[1].deadline_native_ms, Some(400));

        let again = parse_stage_specs(&[row(0, Value::Null)], &reservation(1), graph)
            .expect("null inherits");
        assert_eq!(again[0].deadline_native_ms, None);
    }

    #[test]
    fn a_stage_cap_must_be_positive_and_no_later_than_the_graph() {
        let graph = 10_000;
        for bad in [json!(0), json!(10_001), json!(-1), json!(1.5), json!("400")] {
            match parse_stage_specs(&[row(0, bad.clone())], &reservation(1), graph) {
                Err((code, _)) => {
                    assert_eq!(code, "ARGUMENT_INVALID", "cap {bad} must be refused")
                }
                Ok(_) => panic!("cap {bad} must be refused"),
            }
        }
        let boundary = parse_stage_specs(&[row(0, json!(graph))], &reservation(1), graph)
            .expect("equality is a fixed cap");
        assert_eq!(boundary[0].deadline_native_ms, Some(graph));
    }

    #[test]
    fn a_graph_deadline_must_be_exact_and_positive() {
        assert_eq!(parse_graph_deadline(&json!({"deadlineNativeMs": 5})), Ok(5));
        assert_eq!(
            parse_graph_deadline(&json!({"deadlineNativeMs": MAX_SAFE_NATIVE_MS})),
            Ok(MAX_SAFE_NATIVE_MS)
        );
        for bad in [
            json!({"deadlineNativeMs": 0}),
            json!({"deadlineNativeMs": MAX_SAFE_NATIVE_MS + 1}),
            json!({"deadlineNativeMs": 1.5}),
            json!({"deadlineNativeMs": "5"}),
            json!({}),
        ] {
            assert!(parse_graph_deadline(&bad).is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn extension_accepts_a_future_cap_and_reports_the_effective_limit() {
        let caps = [Some(100)];
        let mut decision = PipelineDecisionState::new(10_000);
        let (accepted, graph, effective, limiting) =
            decide_extension(&mut decision, &caps, &[open()], 50, 20_000, false, false);
        assert!(accepted);
        assert_eq!(graph, 20_000);
        assert_eq!(effective, 100);
        assert_eq!(limiting, vec![0]);
        assert_eq!(decision.graph_deadline_ms, 20_000);
    }

    #[test]
    fn extension_refuses_non_increase_elapsed_graph_and_elapsed_cap() {
        let caps = [Some(100)];
        let mut decision = PipelineDecisionState::new(10_000);
        let refused = [
            decide_extension(&mut decision, &caps, &[open()], 50, 10_000, false, false),
            decide_extension(&mut decision, &caps, &[open()], 50, 9_000, false, false),
            decide_extension(
                &mut decision,
                &caps,
                &[open()],
                10_000,
                20_000,
                false,
                false,
            ),
            decide_extension(&mut decision, &caps, &[open()], 100, 20_000, false, false),
        ];
        for (accepted, graph, _, _) in refused {
            assert!(!accepted);
            assert_eq!(graph, 10_000, "a refusal never moves the graph bound");
        }
        assert!(!decide_extension(&mut decision, &[], &[open()], 50, 20_000, true, false).0);
        assert!(!decide_extension(&mut decision, &[], &[open()], 50, 20_000, false, true).0);
    }

    #[test]
    fn an_exited_stage_cap_is_inert_for_extension() {
        let caps = [Some(100), None];
        let rows = [done(), open()];
        let mut decision = PipelineDecisionState::new(10_000);
        let (accepted, graph, effective, limiting) =
            decide_extension(&mut decision, &caps, &rows, 500, 20_000, false, false);
        assert!(accepted);
        assert_eq!(graph, 20_000);
        assert_eq!(effective, 20_000);
        assert!(limiting.is_empty());
        assert_eq!(
            effective_limit(20_000, &caps, &[false, true]),
            (20_000, vec![])
        );
    }

    #[test]
    fn an_unsafe_extension_is_refused_without_moving_the_bound() {
        let mut decision = PipelineDecisionState::new(10_000);
        let (accepted, graph, effective, limiting) = decide_extension(
            &mut decision,
            &[],
            &[open()],
            50,
            MAX_SAFE_NATIVE_MS + 1,
            false,
            false,
        );
        assert!(!accepted);
        assert_eq!(graph, 10_000);
        assert_eq!(effective, 10_000);
        assert!(limiting.is_empty());
    }

    #[test]
    fn a_cancelled_decision_blocks_a_later_deadline() {
        let mut decision = PipelineDecisionState::new(10_000);
        assert!(claim_cause(&mut decision, PipelineCause::Cancelled));
        assert!(decide_deadline(&mut decision, &[Some(100)], &[open()], 200).is_none());
        assert_eq!(decision.cause, PipelineCause::Cancelled);
        assert!(!claim_cause(&mut decision, PipelineCause::Failed));
    }

    #[test]
    fn a_retained_deadline_survives_a_later_cancel_or_failure() {
        let mut decision = PipelineDecisionState::new(10_000);
        let retained =
            decide_deadline(&mut decision, &[], &[open()], 10_000).expect("graph decision");
        assert_eq!(decision.cause, PipelineCause::Deadline);
        assert!(!claim_cause(&mut decision, PipelineCause::Cancelled));
        assert!(!claim_cause(&mut decision, PipelineCause::Failed));
        assert!(!claim_cause(&mut decision, PipelineCause::Lost));
        assert_eq!(decision.cause, PipelineCause::Deadline);
        assert_eq!(
            decide_deadline(&mut decision, &[], &[open()], 20_000).expect("retained"),
            retained
        );
        assert_eq!(decision.deadline, Some(retained));
    }

    #[test]
    fn a_harvested_failure_is_claimed_before_any_due_bound() {
        let mut decision = PipelineDecisionState::new(60_000);
        assert!(
            decide_deadline(&mut decision, &[Some(50_000)], &[open(), failed()], 100).is_none(),
            "no bound is due, yet the harvested failure is still claimed"
        );
        assert_eq!(decision.cause, PipelineCause::Failed);
        assert_eq!(decision.failure_stage, Some(1));
        assert!(decision.deadline.is_none());

        // A failure claimed first refuses both a later cancel and an extension.
        assert!(!claim_cause(&mut decision, PipelineCause::Cancelled));
        assert_eq!(decision.cause, PipelineCause::Failed);
        let (accepted, graph, _, _) = decide_extension(
            &mut decision,
            &[Some(50_000)],
            &[open(), failed()],
            100,
            90_000,
            false,
            false,
        );
        assert!(!accepted, "a harvested failure refuses extension");
        assert_eq!(graph, 60_000);
    }

    #[test]
    fn a_cancel_claimed_first_blocks_a_harvested_failure() {
        let mut decision = PipelineDecisionState::new(60_000);
        assert!(claim_cause(&mut decision, PipelineCause::Cancelled));
        assert!(!claim_harvested_failure(&mut decision, &[failed()]));
        assert_eq!(decision.cause, PipelineCause::Cancelled);
        assert!(decision.failure_stage.is_none());
    }

    #[test]
    fn a_terminal_commitment_blocks_new_decisions() {
        let mut decision = PipelineDecisionState::new(10_000);
        decision.terminal = true;
        assert!(decide_deadline(&mut decision, &[], &[open()], 20_000).is_none());
        assert!(!claim_cause(&mut decision, PipelineCause::Cancelled));
        assert_eq!(decision.cause, PipelineCause::Exited);
    }

    #[test]
    fn a_failed_enqueue_is_retried_and_only_then_marked_published() {
        let gauge = Mutex::new(());
        let decision = Mutex::new(PipelineDecisionState::new(10_000));
        decision.lock().unwrap().deadline = Some(fact(10_000));
        let mut attempts = 0;
        assert!(!publish_deadline_once(&gauge, &decision, || {
            attempts += 1;
            false
        }));
        assert_eq!(attempts, 1);
        assert!(!decision.lock().unwrap().published);
        assert!(publish_deadline_once(&gauge, &decision, || {
            attempts += 1;
            true
        }));
        assert_eq!(attempts, 2, "a failed enqueue does not suppress the retry");
        assert!(decision.lock().unwrap().published);
        assert!(publish_deadline_once(&gauge, &decision, || {
            attempts += 1;
            true
        }));
        assert_eq!(attempts, 2, "a published STATUS is enqueued at most once");
    }

    #[test]
    fn a_second_publisher_cannot_overtake_an_in_flight_first() {
        let gauge = Arc::new(Mutex::new(()));
        let decision = Arc::new(Mutex::new(PipelineDecisionState::new(10_000)));
        decision.lock().unwrap().deadline = Some(fact(10_000));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let gauge_a = Arc::clone(&gauge);
        let decision_a = Arc::clone(&decision);
        let first = std::thread::spawn(move || {
            publish_deadline_once(&gauge_a, &decision_a, || {
                entered_tx.send(()).expect("entered");
                release_rx.recv().expect("release");
                true
            })
        });
        entered_rx.recv().expect("first attempt entered");
        let second_sent = Arc::new(AtomicBool::new(false));
        let gauge_b = Arc::clone(&gauge);
        let decision_b = Arc::clone(&decision);
        let second_sent_inner = Arc::clone(&second_sent);
        let second = std::thread::spawn(move || {
            publish_deadline_once(&gauge_b, &decision_b, || {
                second_sent_inner.store(true, Ordering::SeqCst);
                true
            })
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !second_sent.load(Ordering::SeqCst),
            "a collateral publisher waits behind the in-flight STATUS"
        );
        release_tx.send(()).expect("release first");
        assert!(first.join().expect("first join"));
        assert!(second.join().expect("second join"));
        assert!(
            !second_sent.load(Ordering::SeqCst),
            "after a successful publish the second attempt sends nothing"
        );
        assert!(decision.lock().unwrap().published);
    }

    fn shell() -> std::path::PathBuf {
        std::env::var_os("COMSPEC")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::PathBuf::from(r"C:\Windows\System32\cmd.exe"))
    }

    fn exited_root(index: usize) -> PipelineStageRecord {
        let job = Job::create().expect("job");
        let launched = spawn_in_job(
            &job,
            LaunchRequest {
                executable: shell(),
                args: vec!["/c".into(), "exit".into(), "0".into()],
                command_line: None,
                cwd: None,
                environment: Environment::Inherited,
                stdio: Stdio::Null,
                reference: None,
                inheritance: None,
                console_code_page: None,
            },
        )
        .expect("spawn root");
        let limit = Instant::now() + Duration::from_secs(10);
        while !launched.process.has_exited() {
            assert!(Instant::now() < limit, "the root did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
        PipelineStageRecord {
            index,
            job: None,
            state: PipelineStageState::Launched(Arc::new(launched.process)),
            terminated: false,
            timed_out: false,
        }
    }

    fn exited_root_with(index: usize, code: u32) -> PipelineStageRecord {
        let job = Job::create().expect("job");
        let launched = spawn_in_job(
            &job,
            LaunchRequest {
                executable: shell(),
                args: vec!["/c".into(), "exit".into(), code.to_string().into()],
                command_line: None,
                cwd: None,
                environment: Environment::Inherited,
                stdio: Stdio::Null,
                reference: None,
                inheritance: None,
                console_code_page: None,
            },
        )
        .expect("spawn root");
        let limit = Instant::now() + Duration::from_secs(10);
        while !launched.process.has_exited() {
            assert!(Instant::now() < limit, "the root did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
        PipelineStageRecord {
            index,
            job: None,
            state: PipelineStageState::Launched(Arc::new(launched.process)),
            terminated: false,
            timed_out: false,
        }
    }

    fn test_state(
        stages: Vec<PipelineStageRecord>,
        graph: u64,
        caps: Vec<Option<u64>>,
    ) -> Arc<PipelineState> {
        let count = stages.len();
        Arc::new(PipelineState {
            operation_id: "op".to_string(),
            job: Job::create().expect("job"),
            matrix: (0..count)
                .map(|index| StageStreams {
                    index,
                    stdin: None,
                    stdout: 100 + index as u64,
                    stderr: 200 + index as u64,
                })
                .collect(),
            stages: Mutex::new(stages),
            streams: IoNames {
                stdin: None,
                stdout: 100 + count as u64,
                stderr: (0..count).map(|index| 200 + index as u64).collect(),
            },
            stdout: Mutex::new(None),
            stderr: Mutex::new(Vec::new()),
            stdin: Mutex::new(None),
            partial: false,
            completion: CompletionMode::Strict,
            stage_deadlines: caps,
            decision: Arc::new(Mutex::new(PipelineDecisionState::new(graph))),
            relays: Mutex::new(Vec::new()),
            relay_busy: AtomicBool::new(false),
            launch_committed: AtomicBool::new(false),
            consumer: Mutex::new(ConsumerSnapshot::default()),
            retirement: Mutex::new(RetirementState::new(count)),
            deadline_publish: Mutex::new(()),
            spawn_ack: Mutex::new(None),
            cancel: Arc::new(AtomicBool::new(false)),
            termination: Mutex::new(PipelineTermination::NotRequested),
            stop_request: Mutex::new(StopRequest::default()),
            released: AtomicBool::new(false),
            releasing: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            io_workers: AtomicUsize::new(0),
            output_open: AtomicUsize::new(1),
            output_done: Mutex::new(false),
            output_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
            stdin_queue: Mutex::new(VecDeque::new()),
            stdin_cv: Condvar::new(),
            stdin_closed: AtomicBool::new(false),
            stdin_done: AtomicBool::new(true),
            stdin_accepted: AtomicU64::new(0),
            stdin_written: AtomicU64::new(0),
            close_request: Mutex::new(None),
            close_final: Mutex::new(None),
            close_applied: Mutex::new(None),
            close_failed: Mutex::new(None),
            facts: Mutex::new(
                (0..count)
                    .map(|_| StageFactSlot {
                        candidate: None,
                        published: false,
                    })
                    .collect(),
            ),
            publish_cv: Condvar::new(),
            final_exit_fact: Mutex::new(None),
            terminal_frame_sent: AtomicBool::new(false),
            exit_sent: AtomicBool::new(false),
            output_failed: AtomicBool::new(false),
            spawn_returned_at: 0,
            first_byte_sent: AtomicBool::new(false),
        })
    }

    struct RecordingSink {
        frames: Mutex<Vec<Value>>,
    }

    impl StatusSink for RecordingSink {
        fn control(&self, _frame_type: u8, _stream: u64, payload: &Value) -> bool {
            self.frames
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(payload.clone());
            true
        }
    }

    fn recording_link() -> (ServiceLink, Arc<RecordingSink>) {
        let sink = Arc::new(RecordingSink {
            frames: Mutex::new(Vec::new()),
        });
        let link = ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&sink) as Arc<dyn StatusSink>,
        );
        (link, sink)
    }

    fn test_state_with_graph_stdin() -> (Arc<PipelineState>, Arc<StreamState>) {
        let stages = vec![PipelineStageRecord {
            index: 0,
            job: None,
            state: PipelineStageState::NotLaunched,
            terminated: false,
            timed_out: false,
        }];
        let count = stages.len();
        let state = Arc::new(PipelineState {
            operation_id: "op".to_string(),
            job: Job::create().expect("job"),
            matrix: (0..count)
                .map(|index| StageStreams {
                    index,
                    stdin: None,
                    stdout: 100 + index as u64,
                    stderr: 200 + index as u64,
                })
                .collect(),
            stages: Mutex::new(stages),
            streams: IoNames {
                stdin: Some(5),
                stdout: 100 + count as u64,
                stderr: (0..count).map(|index| 200 + index as u64).collect(),
            },
            stdout: Mutex::new(None),
            stderr: Mutex::new(Vec::new()),
            stdin: Mutex::new(None),
            partial: false,
            completion: CompletionMode::Strict,
            stage_deadlines: vec![None],
            decision: Arc::new(Mutex::new(PipelineDecisionState::new(
                monotonic_millis() + 60_000,
            ))),
            relays: Mutex::new(Vec::new()),
            relay_busy: AtomicBool::new(false),
            launch_committed: AtomicBool::new(false),
            consumer: Mutex::new(ConsumerSnapshot::default()),
            retirement: Mutex::new(RetirementState::new(count)),
            deadline_publish: Mutex::new(()),
            spawn_ack: Mutex::new(None),
            cancel: Arc::new(AtomicBool::new(false)),
            termination: Mutex::new(PipelineTermination::NotRequested),
            stop_request: Mutex::new(StopRequest::default()),
            released: AtomicBool::new(false),
            releasing: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            io_workers: AtomicUsize::new(0),
            output_open: AtomicUsize::new(1),
            output_done: Mutex::new(false),
            output_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
            stdin_queue: Mutex::new(VecDeque::new()),
            stdin_cv: Condvar::new(),
            stdin_closed: AtomicBool::new(false),
            stdin_done: AtomicBool::new(false),
            stdin_accepted: AtomicU64::new(0),
            stdin_written: AtomicU64::new(0),
            close_request: Mutex::new(None),
            close_final: Mutex::new(None),
            close_applied: Mutex::new(None),
            close_failed: Mutex::new(None),
            facts: Mutex::new(
                (0..count)
                    .map(|_| StageFactSlot {
                        candidate: None,
                        published: false,
                    })
                    .collect(),
            ),
            publish_cv: Condvar::new(),
            final_exit_fact: Mutex::new(None),
            terminal_frame_sent: AtomicBool::new(false),
            exit_sent: AtomicBool::new(false),
            output_failed: AtomicBool::new(false),
            spawn_returned_at: 0,
            first_byte_sent: AtomicBool::new(false),
        });
        let stream = Arc::new(StreamState {
            operation: "op".to_string(),
            direction: Direction::In,
            number: 5,
            out_credit: AtomicU64::new(0),
            in_credit: AtomicU64::new(65_536),
            ack: Mutex::new(None),
            ack_cv: Condvar::new(),
            opened: AtomicBool::new(true),
            sent_offset: AtomicU64::new(0),
        });
        (state, stream)
    }

    #[test]
    fn late_stdin_data_is_accounted_and_discarded_never_queued() {
        let (link, sink) = recording_link();
        let (state, stream) = test_state_with_graph_stdin();
        // The writer has exited: the close landed and the lane is done.
        state.stdin_closed.store(true, Ordering::SeqCst);
        state.stdin_done.store(true, Ordering::SeqCst);
        accept_stdin(&link, &state, &stream, 0, b"late").expect("accepted");
        assert_eq!(
            state.stdin_accepted.load(Ordering::SeqCst),
            4,
            "the bytes are counted as accepted"
        );
        assert!(
            state
                .stdin_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "nothing is queued behind a dead writer: the release can complete"
        );
        // A second late frame is accounted the same way, and its gap widens
        // the cumulative discard rather than repeating one frame's width: the
        // broker takes the width as the cumulative total.
        accept_stdin(&link, &state, &stream, 4, b"more").expect("accepted");
        assert_eq!(state.stdin_accepted.load(Ordering::SeqCst), 8);
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        let gaps: Vec<&Value> = frames
            .iter()
            .filter(|frame| frame["kind"] == json!("gap"))
            .collect();
        assert_eq!(gaps.len(), 2, "each late frame names its discard");
        for gap in &gaps {
            assert_eq!(gap["cause"], json!("cancel-discard"));
            assert_eq!(gap["direction"], json!("in"));
        }
        assert_eq!(gaps[0]["from"], json!(0));
        assert_eq!(gaps[0]["to"], json!(4));
        assert_eq!(
            gaps[1]["from"],
            json!(0),
            "nothing was ever written, so the cumulative range starts there"
        );
        assert_eq!(
            gaps[1]["to"],
            json!(8),
            "the second gap is the cumulative discard width, not one frame's"
        );
    }

    #[test]
    fn over_fence_input_is_refused_without_advancing_anything() {
        let (link, sink) = recording_link();
        let (state, stream) = test_state_with_graph_stdin();
        // The fence at 4 is applied: bytes past it are refused, and neither
        // the accepted count nor the credit nor the queue moves.
        *state
            .close_applied
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(4);
        stream.in_credit.store(65_536, Ordering::SeqCst);
        let refused = accept_stdin(&link, &state, &stream, 0, b"over-fence!");
        assert_eq!(refused, Err("STREAM_OFFSET_MISMATCH"));
        assert_eq!(
            state.stdin_accepted.load(Ordering::SeqCst),
            0,
            "nothing was accepted past the fence"
        );
        assert_eq!(
            stream.in_credit.load(Ordering::SeqCst),
            65_536,
            "the credit was never consumed"
        );
        assert!(
            state
                .stdin_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "nothing was queued"
        );
        // Input exactly at the fence boundary is still admissible.
        accept_stdin(&link, &state, &stream, 0, b"four").expect("in-fence bytes admit");
        assert_eq!(state.stdin_accepted.load(Ordering::SeqCst), 4);
        let _ = sink;
    }

    #[test]
    fn a_pending_fence_is_enforced_before_any_count_advances() {
        let (link, sink) = recording_link();
        let (state, stream) = test_state_with_graph_stdin();
        // The fence is requested but not yet applied: input past it is already
        // refused, because the fence is the committed end of input.
        *state.close_final.lock().unwrap_or_else(|p| p.into_inner()) = Some(4);
        stream.in_credit.store(65_536, Ordering::SeqCst);
        let refused = accept_stdin(&link, &state, &stream, 0, b"over-fence!");
        assert_eq!(refused, Err("STREAM_OFFSET_MISMATCH"));
        assert_eq!(state.stdin_accepted.load(Ordering::SeqCst), 0);
        assert_eq!(stream.in_credit.load(Ordering::SeqCst), 65_536);
        assert!(state
            .stdin_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty());
        let _ = sink;
    }

    #[test]
    fn a_matching_retry_close_through_apply_close_carries_the_retained_outcome_on_the_wire() {
        // The settlement boundary on the graph lane: the fence failed and
        // settled, the writer is gone, and a retry arrives through the real
        // dispatch entry carrying a request id the fence never saw. The wire
        // answer must be the retained outcome exactly.
        let fixture = crate::worker::dispatch_fixture::shared_for_tests();
        let (state, _stream) = test_state_with_graph_stdin();
        state.stdin_accepted.store(8, Ordering::SeqCst);
        state.stdin_written.store(6, Ordering::SeqCst);
        crate::worker::dispatch_fixture::settle_with_retry_waiting(
            &state.stdin_queue,
            || {
                apply_close(
                    &fixture.shared,
                    &state,
                    5,
                    "retry-new-request-id".to_string(),
                    8,
                )
                .expect("the matching retry is answered");
            },
            || {
                *state.close_failed.lock().unwrap() = Some(FailedFenceOutcome {
                    final_offset: 8,
                    accepted: 8,
                    written: 6,
                });
                state.stdin_done.store(true, Ordering::SeqCst);
            },
        );

        let acks: Vec<_> = fixture
            .sink
            .frames
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|frame| frame["kind"] == "close-ack")
            .cloned()
            .collect();
        assert_eq!(acks.len(), 1, "exactly one close-ack on the wire");
        let ack = &acks[0];
        assert_eq!(
            ack["requestId"], "retry-new-request-id",
            "the ACK answers the retry's own new request id"
        );
        assert_eq!(ack["fence"], "failed");
        assert_eq!(ack["finalOffset"], 8, "the fence's original offset");
        assert_eq!(ack["acceptedBytes"], 8, "the settled accepted count");
        assert_eq!(ack["writtenBytes"], 6, "the settled written count");
        assert_eq!(ack["discarded"][0]["start"], 6);
        assert_eq!(ack["discarded"][0]["end"], 8);

        // A changed offset through the same dispatch entry is the conflict.
        let before = fixture
            .sink
            .frames
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len();
        let conflict = apply_close(
            &fixture.shared,
            &state,
            5,
            "retry-changed-offset".to_string(),
            12,
        );
        assert_eq!(conflict, Err("STREAM_OFFSET_MISMATCH"));
        let frames = fixture
            .sink
            .frames
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let new_acks: Vec<_> = frames[before..]
            .iter()
            .filter(|frame| frame["kind"] == "close-ack")
            .collect();
        assert!(
            new_acks.is_empty(),
            "the conflict never carries a replayed outcome"
        );
    }

    #[test]
    fn a_changed_offset_after_a_failed_close_is_the_conflict() {
        // The failed fence settled at its original offset: a retry at any
        // other offset is never answered with counters belonging to a
        // different fence.
        assert!(matches!(
            done_close_answer(None, Some(8), 12),
            DoneCloseAnswer::Conflict
        ));
        assert!(matches!(
            done_close_answer(None, Some(8), 4),
            DoneCloseAnswer::Conflict
        ));
        // The matching retry replays the failed outcome exactly.
        assert!(matches!(
            done_close_answer(None, Some(8), 8),
            DoneCloseAnswer::Failed
        ));
        // An applied fence keeps its own replay and conflict shapes.
        assert!(matches!(
            done_close_answer(Some(8), None, 8),
            DoneCloseAnswer::Applied
        ));
        assert!(matches!(
            done_close_answer(Some(8), None, 12),
            DoneCloseAnswer::Conflict
        ));
    }

    #[test]
    fn input_after_the_done_transition_is_discarded_never_queued() {
        let (link, sink) = recording_link();
        let (state, stream) = test_state_with_graph_stdin();
        // The writer's final state: queue cleared and done published in one
        // critical section. Input landing now must never queue behind the
        // finished drain â€” it is accepted-discarded and named in a gap.
        {
            let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
            queue.clear();
            state.stdin_done.store(true, Ordering::SeqCst);
        }
        stream.in_credit.store(65_536, Ordering::SeqCst);
        accept_stdin(&link, &state, &stream, 0, b"late").expect("discard is not an error");
        assert!(
            state
                .stdin_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty(),
            "nothing ever queues behind a finished drain"
        );
        let gaps = sink
            .frames
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|frame| frame["kind"] == "gap")
            .count();
        assert_eq!(gaps, 1, "the discard is named exactly once");
        let _ = sink;
    }

    #[test]
    fn open_stdin_data_is_queued_without_a_gap() {
        let (link, sink) = recording_link();
        let (state, stream) = test_state_with_graph_stdin();
        accept_stdin(&link, &state, &stream, 0, b"live").expect("accepted");
        assert_eq!(
            state
                .stdin_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .len(),
            1,
            "a live writer still receives its input"
        );
        let frames = sink.frames.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            !frames.iter().any(|frame| frame["kind"] == json!("gap")),
            "no discard is reported for queued input"
        );
    }

    #[test]
    fn a_failure_refusal_waits_for_its_own_successful_enqueue() {
        let state = test_state(
            vec![
                PipelineStageRecord {
                    index: 0,
                    job: None,
                    state: PipelineStageState::NotLaunched,
                    terminated: false,
                    timed_out: false,
                },
                PipelineStageRecord {
                    index: 1,
                    job: None,
                    state: PipelineStageState::NotLaunched,
                    terminated: false,
                    timed_out: false,
                },
            ],
            monotonic_millis() + 60_000,
            vec![None, None],
        );
        {
            let mut decision = state.decision.lock().unwrap();
            decision.cause = PipelineCause::Failed;
            decision.failure_stage = Some(0);
        }
        assert!(!winning_failure_published(&state));
        let fact = Fact {
            exit_code: 7,
            at_native_ms: monotonic_millis(),
            terminated: false,
            timed_out: false,
        };
        let first = {
            let mut slots = state.facts.lock().unwrap();
            let mut sends = 0;
            let result = publish_one_stage_fact(&mut slots[0], &fact, |_| {
                sends += 1;
                false
            });
            (result, sends)
        };
        assert_eq!(first.0, Ok(false));
        assert_eq!(first.1, 1);
        assert!(
            !winning_failure_published(&state),
            "a failed enqueue never proves the refusal"
        );

        let second = {
            let mut slots = state.facts.lock().unwrap();
            let mut sends = 0;
            let result = publish_one_stage_fact(&mut slots[0], &fact, |_| {
                sends += 1;
                true
            });
            (result, sends)
        };
        assert_eq!(second.0, Ok(true));
        assert_eq!(second.1, 1, "the same retained fact is sent on the retry");
        assert!(
            winning_failure_published(&state),
            "the refusal is proved only after the successful enqueue"
        );
        assert!(
            !state.facts.lock().unwrap()[1].published,
            "an unrelated unfinished stage does not gate the refusal"
        );

        let third = {
            let mut slots = state.facts.lock().unwrap();
            let mut sends = 0;
            let result = publish_one_stage_fact(&mut slots[0], &fact, |_| {
                sends += 1;
                true
            });
            (result, sends)
        };
        assert_eq!(third.0, Ok(true));
        assert_eq!(third.1, 0, "a published slot is never re-sent");
    }

    #[test]
    fn an_early_real_failure_keeps_its_code_and_publishes_first() {
        let state = test_state(
            vec![
                exited_root_with(0, 7),
                exited_root_with(1, 0),
                PipelineStageRecord {
                    index: 2,
                    job: None,
                    state: PipelineStageState::NotLaunched,
                    terminated: false,
                    timed_out: false,
                },
            ],
            monotonic_millis() + 60_000,
            vec![None, None, None],
        );
        {
            let mut decision = state.decision.lock().unwrap();
            decision.cause = PipelineCause::Failed;
            decision.failure_stage = Some(0);
        }
        let observation = observe(&state);
        let early = observation.facts[0].as_ref().expect("real failing exit");
        assert_eq!(early.exit_code, 7, "the raw stage exit keeps its code");
        assert!(early.at_native_ms > 0, "the observation keeps a real time");
        assert!(
            observation.facts[2].is_none(),
            "an unlaunched stage never fabricates an exit"
        );

        assert_eq!(
            stage_publication_order(3, PipelineCause::Failed, Some(0)),
            vec![0, 1, 2]
        );
        assert_eq!(
            stage_publication_order(3, PipelineCause::Failed, Some(1)),
            vec![1, 0, 2],
            "the failing stage precedes collateral exits"
        );
        assert_eq!(
            stage_publication_order(3, PipelineCause::Deadline, None),
            vec![0, 1, 2]
        );
        assert_eq!(
            stage_publication_order(3, PipelineCause::Failed, Some(9)),
            vec![0, 1, 2],
            "an out-of-range failing index falls back to index order"
        );
    }

    #[test]
    fn a_committed_failure_stops_a_live_survivor_without_a_deadline() {
        let graph = monotonic_millis() + 60_000;
        let state = test_state(
            vec![
                PipelineStageRecord {
                    index: 0,
                    job: None,
                    state: PipelineStageState::Failed(ownership_core::error::CoreError::new(
                        "NATIVE_ERROR",
                        "harvested failure",
                    )),
                    terminated: false,
                    timed_out: false,
                },
                PipelineStageRecord {
                    index: 1,
                    job: None,
                    state: PipelineStageState::NotLaunched,
                    terminated: false,
                    timed_out: false,
                },
            ],
            graph,
            vec![None, None],
        );
        let survivor = spawn_in_job(
            &state.job,
            LaunchRequest {
                executable: shell(),
                args: vec![
                    "/c".into(),
                    "ping".into(),
                    "-n".into(),
                    "30".into(),
                    "127.0.0.1".into(),
                ],
                command_line: None,
                cwd: None,
                environment: Environment::Inherited,
                stdio: Stdio::Null,
                reference: None,
                inheritance: None,
                console_code_page: None,
            },
        )
        .expect("spawn survivor");
        state.stages.lock().unwrap()[1].state =
            PipelineStageState::Launched(Arc::new(survivor.process));
        state.decision.lock().unwrap().cause = PipelineCause::Failed;

        assert!(
            state.decision.lock().unwrap().deadline.is_none(),
            "the failure decision owns no deadline fact"
        );
        assert!(stop_required(&state));
        request_stop(&state).expect("stop");
        assert_eq!(
            *state.termination.lock().unwrap(),
            PipelineTermination::Succeeded
        );
        assert!(
            state.stages.lock().unwrap()[1].terminated,
            "the idle survivor was live when the stop was requested"
        );
        request_stop(&state).expect("a successful stop is idempotent");
        let limit = Instant::now() + Duration::from_secs(10);
        while !state.job.is_empty().expect("job query") {
            assert!(Instant::now() < limit, "the survivor did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        state.decision.lock().unwrap().cause = PipelineCause::Exited;
        assert!(
            !stop_required(&state),
            "a successful undecided graph is not force-stopped"
        );
    }

    #[test]
    fn a_quiet_drain_observes_an_expired_graph_with_exited_roots() {
        let now = monotonic_millis();
        let graph = now.saturating_sub(1);
        let stage = exited_root(0);
        let state = test_state(vec![stage], graph, vec![Some(graph)]);
        let shutdown = AtomicBool::new(false);
        let begun = Instant::now();
        let done = drain_output(&shutdown, &state, true);
        assert!(!done, "the output is still held open");
        assert!(
            begun.elapsed() < Duration::from_secs(2),
            "the drain must observe the bound instead of blocking"
        );
        let decision = state.decision.lock().unwrap();
        let retained = decision.deadline.as_ref().expect("decision during drain");
        assert_eq!(retained.source, ownership_worker::DeadlineSource::Graph);
        assert!(retained.stage_indices.is_empty());
        assert_eq!(retained.deadline_native_ms, graph);
        assert_eq!(decision.cause, PipelineCause::Deadline);
        drop(decision);
        assert!(
            state
                .stages
                .lock()
                .unwrap()
                .iter()
                .all(|record| !record.timed_out),
            "an exited root keeps its local cap inert"
        );
    }

    #[test]
    fn evaluator_helpers_still_agree_on_the_shared_rules() {
        assert_eq!(
            evaluate_deadline(10_000, 10_000, &[Some(10_000)], &[true]),
            Some(PipelineDeadlineFact {
                source: ownership_worker::DeadlineSource::Graph,
                stage_indices: Vec::new(),
                deadline_native_ms: 10_000,
                at_native_ms: 10_000,
            })
        );
    }
}

#[cfg(test)]
mod consumer_tests {
    use super::*;
    use ownership_core::RelayDiscardRange;

    #[test]
    fn relay_closure_kind_maps_exact_codes() {
        assert_eq!(relay_closure_kind(109), "write-refused");
        assert_eq!(relay_closure_kind(232), "write-refused");
        assert_eq!(relay_closure_kind(233), "disconnect");
    }

    #[test]
    fn relay_fact_payloads_match_the_contract() {
        let eof = relay_eof_payload(
            7,
            "op",
            1,
            &RelayProducerEof {
                read_prefix: 100,
                retained_bytes: 10,
                at_native_ms: 50,
            },
        );
        assert_eq!(eof["kind"], "producer-eof");
        assert_eq!(eof["operationId"], "op");
        assert_eq!(eof["edgeIndex"], 1);
        assert_eq!(eof["readPrefix"], 100);
        assert_eq!(eof["retainedBytes"], 10);
        assert_eq!(eof["atNativeMs"], 50);

        let closure = relay_closure_payload(
            7,
            "op",
            0,
            &RelayConsumerClosure {
                written_prefix: 40,
                retained_bytes: 60,
                win32_code: 233,
                at_native_ms: 60,
            },
        );
        assert_eq!(closure["kind"], "consumer-closure");
        assert_eq!(closure["closure"], "disconnect");
        assert_eq!(closure["readPrefix"], 100);
        assert_eq!(closure["writtenPrefix"], 40);
        assert_eq!(closure["atNativeMs"], 60);

        let settlement = RelaySettlement {
            lane_generation: 1,
            read_prefix: 100,
            written_prefix: 40,
            retained_bytes: 0,
            discarded: vec![RelayDiscardRange { from: 40, to: 100 }],
            eof: None,
            closure: None,
            error: None,
            closed_with_authorization: true,
        };
        let payload = relay_settlement_payload(7, "op", 0, &settlement);
        assert_eq!(payload["kind"], "relay-settlement");
        assert_eq!(payload["state"], "settled");
        assert_eq!(payload["retainedBytes"], 0);
        assert_eq!(payload["discarded"][0]["from"], 40);
        assert_eq!(payload["discarded"][0]["to"], 100);
        assert!(payload["error"].is_null());

        let failed = RelaySettlement {
            lane_generation: 1,
            read_prefix: 100,
            written_prefix: 40,
            retained_bytes: 0,
            discarded: vec![RelayDiscardRange { from: 40, to: 100 }],
            eof: None,
            closure: None,
            error: Some(CoreError::new("NATIVE_LAUNCH_FAILED", "relay failed")),
            closed_with_authorization: true,
        };
        let payload = relay_settlement_payload(7, "op", 0, &failed);
        assert_eq!(payload["state"], "failed");
        assert_eq!(payload["error"]["code"], "NATIVE_ERROR");
        assert_eq!(payload["error"]["phase"], "running");
        assert_eq!(payload["error"]["nativeCode"], "NATIVE_LAUNCH_FAILED");
        assert_eq!(payload["error"]["retryable"], false);
    }

    #[test]
    fn a_consumer_snapshot_is_dense_and_ordered() {
        let mut snapshot = ConsumerSnapshot::new(2, 3);
        snapshot.eofs[1] = Some(json!({"kind": "producer-eof", "edgeIndex": 1}));
        snapshot.closures[0] = Some(json!({"kind": "consumer-closure", "edgeIndex": 0}));
        snapshot.settlements[1] = Some(json!({"kind": "relay-settlement", "edgeIndex": 1}));
        snapshot
            .retirements
            .push(json!({"kind": "retirement", "sequence": 1}));
        snapshot.stops[2] = Some(json!({"kind": "retirement-stop", "stageIndex": 2}));
        let value = snapshot.json();
        assert_eq!(value["producerEofs"].as_array().expect("eofs").len(), 1);
        assert_eq!(value["producerEofs"][0]["edgeIndex"], 1);
        assert_eq!(value["closures"][0]["edgeIndex"], 0);
        assert_eq!(value["settlements"][0]["edgeIndex"], 1);
        assert_eq!(value["retirements"][0]["sequence"], 1);
        assert_eq!(value["stops"][0]["stageIndex"], 2);
    }
}

#[cfg(test)]
#[cfg(test)]
mod finalize_stdin_stop_tests {
    use super::{finalize_stdin_stop, FailedFenceOutcome};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    #[test]
    fn finalize_stdin_stop_refuses_done_when_a_frame_landed() {
        // The frame-between-observation-and-publication interleaving: the
        // queue holds a frame, so finalization reports false and neither done
        // nor any outcome is published â€” the loop writes the frame instead.
        let queue = Mutex::new(VecDeque::from([(6u64, b"xy".to_vec())]));
        let applied = Mutex::new(None);
        let failed = Mutex::new(None);
        let final_close: Mutex<Option<u64>> = Mutex::new(Some(8));
        let done = AtomicBool::new(false);
        let published = finalize_stdin_stop(
            &queue,
            &applied,
            &failed,
            &final_close,
            &done,
            false,
            Some(8),
            FailedFenceOutcome {
                final_offset: 8,
                accepted: 8,
                written: 6,
            },
        );
        assert!(!published);
        assert!(!done.load(Ordering::SeqCst));
        assert!(applied.lock().unwrap().is_none());
        assert!(failed.lock().unwrap().is_none());
        assert!(final_close.lock().unwrap().is_some());
    }

    #[test]
    fn finalize_stdin_stop_publishes_outcome_before_done() {
        let queue = Mutex::new(VecDeque::new());
        let applied = Mutex::new(None);
        let failed = Mutex::new(None);
        let final_close: Mutex<Option<u64>> = Mutex::new(Some(8));
        let done = AtomicBool::new(false);
        let published = finalize_stdin_stop(
            &queue,
            &applied,
            &failed,
            &final_close,
            &done,
            false,
            Some(8),
            FailedFenceOutcome {
                final_offset: 8,
                accepted: 8,
                written: 6,
            },
        );
        assert!(published);
        assert!(done.load(Ordering::SeqCst));
        let retained = (*failed.lock().unwrap()).expect("failed outcome retained");
        assert_eq!(retained.final_offset, 8);
        assert_eq!(retained.accepted, 8);
        assert_eq!(retained.written, 6);
        assert!(final_close.lock().unwrap().is_none());
    }

    #[test]
    fn finalize_stdin_stop_applied_reconciled_fence() {
        let queue = Mutex::new(VecDeque::new());
        let applied = Mutex::new(None);
        let failed = Mutex::new(None);
        let final_close: Mutex<Option<u64>> = Mutex::new(Some(8));
        let done = AtomicBool::new(false);
        let published = finalize_stdin_stop(
            &queue,
            &applied,
            &failed,
            &final_close,
            &done,
            true,
            Some(8),
            FailedFenceOutcome {
                final_offset: 8,
                accepted: 8,
                written: 8,
            },
        );
        assert!(published);
        assert!(done.load(Ordering::SeqCst));
        assert_eq!(*applied.lock().unwrap(), Some(8));
        assert!(failed.lock().unwrap().is_none());
    }
}

#[cfg(test)]
mod service_driver_tests {
    use super::*;
    use ownership_core::{
        spawn_in_job_chain_with_stdio, ChildProcess, ChildStdio, ChildStdioEnd, LaunchSpec,
    };

    /// The stop transaction has one process-wide failure injection and one
    /// thread-keyed pause gate; tests that use them must not overlap.
    static STOP_TESTS: Mutex<()> = Mutex::new(());
    static MAINTAIN_TESTS: Mutex<()> = Mutex::new(());

    /// A deterministic publication boundary. Refusal is a controlled
    /// recoverable fault, distinct from the production connection-loss path.
    struct TestSink {
        frames: Mutex<Vec<Value>>,
        refuse: AtomicUsize,
        gate: Mutex<Option<Arc<Gate>>>,
    }

    struct Gate {
        entered: Mutex<bool>,
        entered_cv: Condvar,
        open: Mutex<bool>,
        open_cv: Condvar,
    }

    impl Gate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Mutex::new(false),
                entered_cv: Condvar::new(),
                open: Mutex::new(false),
                open_cv: Condvar::new(),
            })
        }

        fn wait_entered(&self) {
            let mut entered = self.entered.lock().unwrap_or_else(|p| p.into_inner());
            while !*entered {
                entered = self
                    .entered_cv
                    .wait(entered)
                    .unwrap_or_else(|p| p.into_inner());
            }
        }

        fn open(&self) {
            *self.open.lock().unwrap_or_else(|p| p.into_inner()) = true;
            self.open_cv.notify_all();
        }
    }

    impl TestSink {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                frames: Mutex::new(Vec::new()),
                refuse: AtomicUsize::new(0),
                gate: Mutex::new(None),
            })
        }

        fn refuse_next(&self, count: usize) {
            self.refuse.store(count, Ordering::SeqCst);
        }

        fn hold_next(&self) -> Arc<Gate> {
            let gate = Gate::new();
            *self.gate.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::clone(&gate));
            gate
        }

        fn frames(&self) -> Vec<Value> {
            self.frames
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
        }

        fn frames_of(&self, kind: &str) -> Vec<Value> {
            self.frames()
                .into_iter()
                .filter(|frame| frame.get("kind").and_then(Value::as_str) == Some(kind))
                .collect()
        }
    }

    impl StatusSink for TestSink {
        fn control(&self, _frame_type: u8, _stream: u64, payload: &Value) -> bool {
            if let Some(gate) = self.gate.lock().unwrap_or_else(|p| p.into_inner()).take() {
                *gate.entered.lock().unwrap_or_else(|p| p.into_inner()) = true;
                gate.entered_cv.notify_all();
                let mut open = gate.open.lock().unwrap_or_else(|p| p.into_inner());
                while !*open {
                    open = gate.open_cv.wait(open).unwrap_or_else(|p| p.into_inner());
                }
            }
            if self.refuse.load(Ordering::SeqCst) > 0 {
                self.refuse.fetch_sub(1, Ordering::SeqCst);
                return false;
            }
            self.frames
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(payload.clone());
            true
        }
    }

    fn link_with_sink() -> (ServiceLink, Arc<TestSink>) {
        let sink = TestSink::new();
        let link = ServiceLink::new(
            7,
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&sink) as Arc<dyn StatusSink>,
        );
        (link, sink)
    }

    fn null() -> ChildStdioEnd {
        ChildStdioEnd::null().expect("null stdio")
    }

    fn launch_in(graph: &Job, stage: &Job, args: &[&str]) -> ChildProcess {
        spawn_in_job_chain_with_stdio(
            graph,
            stage,
            LaunchSpec {
                executable: std::env::var_os("COMSPEC")
                    .map(std::path::PathBuf::from)
                    .unwrap_or_else(|| std::path::PathBuf::from(r"C:\Windows\System32\cmd.exe")),
                args: args.iter().map(std::ffi::OsString::from).collect(),
                command_line: None,
                cwd: None,
                environment: ownership_core::Environment::Inherited,
            },
            ChildStdio {
                stdin: null(),
                stdout: null(),
                stderr: null(),
            },
        )
        .expect("nested launch")
        .process
    }

    fn wait_exit(process: &ChildProcess, code: Option<u32>, limit: Duration) -> u32 {
        let deadline = Instant::now() + limit;
        loop {
            if let Ok(Some(observed)) = process.observed_exit_code() {
                if code.is_none_or(|code| code == observed) {
                    return observed;
                }
            }
            assert!(Instant::now() < deadline, "the root did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn wait_empty(job: &Job, limit: Duration) {
        let deadline = Instant::now() + limit;
        while !job.is_empty().expect("job query") {
            assert!(Instant::now() < deadline, "the stage Job did not empty");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// TerminateJobObject is asynchronous: an empty Job is not a signalled
    /// process, so wait for the retained handle to report its raw exit.
    fn wait_observed_exit(state: &Arc<PipelineState>, index: usize, limit: Duration) -> u32 {
        let deadline = Instant::now() + limit;
        loop {
            let observed = {
                let stages = state.stages.lock().unwrap_or_else(|p| p.into_inner());
                stages[index]
                    .process()
                    .expect("launched root")
                    .observed_exit_code()
                    .expect("exit observation")
            };
            if let Some(code) = observed {
                return code;
            }
            assert!(Instant::now() < deadline, "the root exit was not observed");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Observations before any terminal drain: the waiter polls each cycle, so
    /// a naturally finished lane publishes its EOF and settlement first.
    fn settle_edges(link: &ServiceLink, state: &Arc<PipelineState>) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            poll_relays(link, state);
            if relays_settled(state) {
                return;
            }
            assert!(Instant::now() < deadline, "the edges did not settle");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn record(
        index: usize,
        state: PipelineStageState,
        job: Option<Arc<Job>>,
    ) -> PipelineStageRecord {
        PipelineStageRecord {
            index,
            state,
            terminated: false,
            timed_out: false,
            job,
        }
    }

    fn exited(code: u32) -> ChildProcess {
        let job = Job::create().expect("graph");
        let stage = Job::create().expect("stage");
        let process = launch_in(&job, &stage, &["/c", "exit", &code.to_string()]);
        wait_exit(&process, Some(code), Duration::from_secs(10));
        process
    }

    fn relay_slot(edge: usize) -> RelaySlot {
        let creation = PipelineRelay::create(Some(4_096), 4_096, edge as u64 + 1).expect("relay");
        drop(creation.producer_write);
        drop(creation.consumer_read);
        RelaySlot {
            edge_index: edge,
            relay: creation.relay,
            started: false,
            eof_published: false,
            closure_published: false,
            settlement_published: false,
            settlement_fact: None,
            close_authorized: false,
            uncertain: false,
            settled_clean: false,
            guard: None,
        }
    }

    /// A genuinely settled edge: one lane whose only writer is already closed
    /// observes a natural zero-byte EOF, so the eof/settlement flags come from
    /// the production publication path rather than a fabricated snapshot.
    fn settled_edge(edge: usize) -> RelaySlot {
        let mut slot = relay_slot(edge);
        slot.relay.start_lane().expect("start lane");
        slot.started = true;
        slot
    }

    fn service_state(
        graph: Job,
        stages: Vec<PipelineStageRecord>,
        completion: CompletionMode,
        relays: Vec<RelaySlot>,
        caps: Vec<Option<u64>>,
    ) -> Arc<PipelineState> {
        let count = stages.len();
        let edges = relays.len();
        Arc::new(PipelineState {
            operation_id: "op".to_string(),
            job: graph,
            matrix: (0..count)
                .map(|index| StageStreams {
                    index,
                    stdin: None,
                    stdout: 100 + index as u64,
                    stderr: 200 + index as u64,
                })
                .collect(),
            stages: Mutex::new(stages),
            streams: IoNames {
                stdin: None,
                stdout: 100 + count as u64,
                stderr: (0..count).map(|index| 200 + index as u64).collect(),
            },
            stdout: Mutex::new(None),
            stderr: Mutex::new(Vec::new()),
            stdin: Mutex::new(None),
            partial: false,
            completion,
            stage_deadlines: caps,
            decision: Arc::new(Mutex::new(PipelineDecisionState::new(MAX_SAFE_NATIVE_MS))),
            relays: Mutex::new(relays),
            relay_busy: AtomicBool::new(false),
            launch_committed: AtomicBool::new(completion.is_consumer()),
            consumer: Mutex::new(if completion.is_consumer() {
                ConsumerSnapshot::new(edges, count)
            } else {
                ConsumerSnapshot::default()
            }),
            retirement: Mutex::new(RetirementState::new(count)),
            deadline_publish: Mutex::new(()),
            spawn_ack: Mutex::new(None),
            cancel: Arc::new(AtomicBool::new(false)),
            termination: Mutex::new(PipelineTermination::NotRequested),
            stop_request: Mutex::new(StopRequest::default()),
            released: AtomicBool::new(false),
            releasing: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            io_workers: AtomicUsize::new(0),
            output_open: AtomicUsize::new(1),
            output_done: Mutex::new(true),
            output_cv: Condvar::new(),
            threads: Mutex::new(Vec::new()),
            stdin_queue: Mutex::new(VecDeque::new()),
            stdin_cv: Condvar::new(),
            stdin_closed: AtomicBool::new(false),
            stdin_done: AtomicBool::new(true),
            stdin_accepted: AtomicU64::new(0),
            stdin_written: AtomicU64::new(0),
            close_request: Mutex::new(None),
            close_final: Mutex::new(None),
            close_applied: Mutex::new(None),
            close_failed: Mutex::new(None),
            facts: Mutex::new(
                (0..count)
                    .map(|_| StageFactSlot {
                        candidate: None,
                        published: false,
                    })
                    .collect(),
            ),
            publish_cv: Condvar::new(),
            final_exit_fact: Mutex::new(None),
            terminal_frame_sent: AtomicBool::new(false),
            exit_sent: AtomicBool::new(false),
            output_failed: AtomicBool::new(false),
            spawn_returned_at: 0,
            first_byte_sent: AtomicBool::new(false),
        })
    }

    /// The production publication order: observe (which retains the first raw
    /// fact) and then publish it.
    fn publish_now(link: &ServiceLink, state: &Arc<PipelineState>) {
        let observation = observe(state);
        assert!(!observation.conflict);
        let _ = publish_stage_facts(link, state, &observation.facts, &observation.launched);
    }

    fn commit_stop(state: &Arc<PipelineState>, stage: usize, root: &'static str, decided_at: u64) {
        let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement.stops[stage] = Some(StopState {
            decision_sequence: 1,
            revision: 0,
            completed: false,
            next_attempt_ms: 0,
            root,
            decided_at,
            pending_fact: None,
            pending_revision: 0,
        });
    }

    fn stage_action(
        state: &Arc<PipelineState>,
        sequence: u64,
        cut: usize,
        targets: Vec<(usize, &'static str)>,
    ) {
        let fact = json!({
            "v": 1, "epoch": 7, "kind": "retirement",
            "operationId": "op",
            "atNativeMs": monotonic_millis(),
            "sequence": sequence,
            "cutConsumerStageIndex": cut,
            "edgeIndex": cut - 1,
            "reason": "consumer-success",
            "affectedPrefix": (0..cut).collect::<Vec<_>>(),
            "targets": targets
                .iter()
                .map(|(stage, root)| json!({ "stageIndex": stage, "root": root }))
                .collect::<Vec<_>>(),
            "consumerExit": { "exitCode": 0, "atNativeMs": monotonic_millis(), "certainty": "proved" },
        });
        let mut retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
        retirement.staged = Some(StagedRetirement {
            fact,
            sequence,
            at: monotonic_millis(),
            cut,
            edge_index: cut - 1,
            targets,
        });
    }

    /// N1: requested -> empty + proved raw exit -> completed, through the real
    /// maintenance path and with no lock re-entry.
    #[test]
    fn a_completed_stop_is_enqueued_and_maintenance_progresses() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None, None],
        );
        commit_stop(&state, 0, "live", 0);

        maintain_stops(&link, &state);
        let requested = sink.frames_of("retirement-stop");
        assert_eq!(requested.len(), 1, "one requested stop fact");
        assert_eq!(requested[0]["status"], json!("requested"));
        assert_eq!(requested[0]["stageIndex"], json!(0));

        stage_job.terminate(0).expect("stop the stage Job");
        wait_empty(&stage_job, Duration::from_secs(10));
        // An empty Job is not a signalled process; observe the exact raw exit
        // before the completed revision is eligible.
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        publish_now(&link, &state);
        assert!(state.facts.lock().unwrap()[0].published);

        maintain_stops(&link, &state);
        let completed = sink.frames_of("retirement-stop");
        assert_eq!(completed.len(), 2, "a completed fact follows the request");
        assert_eq!(completed[1]["status"], json!("completed"));
        assert!(
            completed[1]["revision"].as_u64() > completed[0]["revision"].as_u64(),
            "a completed fact is a newer revision"
        );
        assert!(
            state.retirement.lock().unwrap().stops[0]
                .as_ref()
                .expect("stop")
                .completed,
            "completion is retained after publication"
        );

        // The waiter keeps progressing: a further cycle publishes nothing new
        // and release readiness for stops holds.
        maintain_stops(&link, &state);
        assert_eq!(sink.frames_of("retirement-stop").len(), 2);
        assert!(stops_settled(&state));
    }

    /// N2: created-but-never-started edges are closed under terminal authority
    /// with E real settlements, and no retirement action is ever created.
    #[test]
    fn an_unaccepted_launch_settles_every_edge_without_retirement() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![relay_slot(0), relay_slot(1)],
            vec![None, None],
        );
        state.launch_committed.store(false, Ordering::SeqCst);
        assert!(!relays_settled(&state), "idle is not proof");

        drain_relays(&link, &state, Duration::from_millis(200));
        assert!(relays_settled(&state), "every created edge is settled");
        let settlements = sink.frames_of("relay-settlement");
        assert_eq!(settlements.len(), 2, "E exact settlements");
        for settlement in &settlements {
            assert_eq!(settlement["state"], json!("settled"));
            assert_eq!(settlement["readPrefix"], json!(0));
            assert_eq!(settlement["writtenPrefix"], json!(0));
            assert_eq!(settlement["retainedBytes"], json!(0));
            assert!(settlement["discarded"]
                .as_array()
                .expect("ranges")
                .is_empty());
            assert!(settlement["error"].is_null());
        }

        // The refused launch never started a lane and never retires anything.
        maintain_retirement(&link, &state);
        assert!(sink.frames_of("retirement").is_empty());
        assert!(state.retirement.lock().unwrap().staged.is_none());
        assert_eq!(state.retirement.lock().unwrap().next_sequence, 1);
        assert!(
            state.relays.lock().unwrap()[0].relay.start_lane().is_err(),
            "a lane cannot start after its charge was returned"
        );
    }

    /// N3: a terminal winner before the enqueue abandons the staged action with
    /// no sequence, target authority or selective stop.
    #[test]
    fn a_terminal_winner_before_enqueue_abandons_the_action() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(stage_job),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        stage_action(&state, 1, 1, vec![(0, "exited")]);
        claim_explicit_cancel(&state);
        retry_staged(&link, &state);

        assert!(sink.frames().is_empty(), "nothing is enqueued");
        let retirement = state.retirement.lock().unwrap();
        assert!(retirement.staged.is_none(), "the action is abandoned");
        assert_eq!(retirement.next_sequence, 1, "no sequence is consumed");
        assert_eq!(retirement.last_cut, 0);
        assert!(!retirement.targeted[0], "no target authority");
        assert!(retirement.stops[0].is_none(), "no selective stop");
    }

    /// N3: enqueue refusal consumes no sequence and leaves cleanup available.
    #[test]
    fn a_refused_retirement_enqueue_consumes_no_sequence() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(3))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None, None],
        );
        stage_action(&state, 1, 1, vec![(0, "exited")]);
        sink.refuse_next(1);
        retry_staged(&link, &state);

        assert!(sink.frames().is_empty());
        let retirement = state.retirement.lock().unwrap();
        assert_eq!(retirement.next_sequence, 1);
        assert_eq!(retirement.last_cut, 0);
        assert!(retirement.stops[0].is_none());
        drop(retirement);

        // A later cycle re-derives a fresh action from current evidence.
        stage_action(&state, 1, 1, vec![(0, "exited")]);
        retry_staged(&link, &state);
        assert_eq!(sink.frames_of("retirement").len(), 1);
        let retirement = state.retirement.lock().unwrap();
        assert_eq!(retirement.next_sequence, 2);
        assert!(retirement.targeted[0]);
    }

    /// N3: one lifecycle lock covers only the bounded enqueue and the commit, so
    /// a concurrent terminal cause cannot win between the admission check and
    /// the enqueue.
    #[test]
    fn the_lifecycle_lock_serializes_enqueue_and_terminal_cause() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(3))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None, None],
        );
        stage_action(&state, 1, 1, vec![(0, "exited")]);
        let gate = sink.hold_next();
        let publisher = {
            let link = link.clone();
            let state = Arc::clone(&state);
            std::thread::spawn(move || retry_staged(&link, &state))
        };
        gate.wait_entered();

        let cancelled = Arc::new(AtomicBool::new(false));
        let canceller = {
            let state = Arc::clone(&state);
            let cancelled = Arc::clone(&cancelled);
            std::thread::spawn(move || {
                claim_explicit_cancel(&state);
                cancelled.store(true, Ordering::SeqCst);
            })
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !cancelled.load(Ordering::SeqCst),
            "the terminal cause waits for the bounded publication transaction"
        );
        gate.open();
        publisher.join().expect("publisher");
        canceller.join().expect("canceller");

        assert_eq!(sink.frames_of("retirement").len(), 1);
        let retirement = state.retirement.lock().unwrap();
        assert_eq!(retirement.next_sequence, 2, "the published action stands");
        assert!(retirement.targeted[0]);
        drop(retirement);
        assert_eq!(
            state.decision.lock().unwrap().cause,
            PipelineCause::Failed,
            "the later harvest keeps the raw failure of a non-live target"
        );
    }

    /// N4: a nonzero root observed during gathering is a prior failure, never a
    /// live target.
    #[test]
    fn a_prior_nonzero_exit_is_harvested_instead_of_a_live_target() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(3))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);

        create_retirement(&link, &state);
        assert!(sink.frames_of("retirement").is_empty());
        assert!(state.retirement.lock().unwrap().staged.is_none());
        let decision = state.decision.lock().unwrap();
        assert_eq!(decision.cause, PipelineCause::Failed);
        assert_eq!(decision.failure_stage, Some(0));
    }

    /// N4: an observation error keeps its ordinary failure meaning and is
    /// never cleared by a managed-target classification.
    #[test]
    fn an_observation_error_keeps_its_ordinary_failure_meaning() {
        let rows = classify(
            &[
                RootObservation::ObservationError,
                RootObservation::Pending,
                RootObservation::Exited(0),
            ],
            &[true, true, false],
        );
        assert!(rows[0].unfinished && rows[0].failure);
        assert!(rows[1].unfinished && !rows[1].failure);
        assert!(!rows[2].unfinished && !rows[2].failure);
    }

    /// N4: a refused action is re-derived, so a root zero exit published after
    /// the refusal is never retried under the old live-target classification.
    #[test]
    fn a_zero_exit_published_after_a_refused_action_is_not_retried_as_live() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        stage_action(&state, 1, 1, vec![(0, "live")]);
        sink.refuse_next(1);
        retry_staged(&link, &state);
        assert!(sink.frames().is_empty());
        assert!(state.retirement.lock().unwrap().staged.is_none());

        publish_now(&link, &state);
        publish_now(&link, &state);
        create_retirement(&link, &state);
        for frame in sink.frames_of("retirement") {
            for target in frame["targets"].as_array().expect("targets") {
                assert!(
                    !(target["stageIndex"] == json!(0) && target["root"] == json!("live")),
                    "an exited root with no proved scope is never a live target"
                );
            }
        }
    }

    /// N4: an exited root is a target only with a proved nonempty stage scope.
    #[test]
    fn an_exited_root_needs_a_proved_nonempty_stage_scope() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let survivor_job = Arc::new(Job::create().expect("stage"));
        let _survivor = launch_in(
            &graph,
            &survivor_job,
            &["/c", "ping", "-n", "30", "127.0.0.1"],
        );
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(exited(0))),
                    Some(Arc::clone(&survivor_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);
        let views = gather_stage_views(&state, &observe(&state));
        assert_eq!(
            views[0].job_empty,
            Some(false),
            "the descendant scope is proved"
        );
        create_retirement(&link, &state);
        assert_eq!(sink.frames_of("retirement").len(), 1);
        wait_empty(&survivor_job, Duration::from_secs(10));

        // The same raw zero root with an empty stage Job has no scope, so no
        // action can be created from it.
        let (link, sink) = link_with_sink();
        let empty_job = Arc::new(Job::create().expect("empty stage"));
        let state = service_state(
            Job::create().expect("graph"),
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(exited(0))),
                    Some(empty_job),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);
        let views = gather_stage_views(&state, &observe(&state));
        assert_eq!(views[0].job_empty, Some(true));
        create_retirement(&link, &state);
        assert!(sink.frames_of("retirement").is_empty());
        assert!(state.retirement.lock().unwrap().staged.is_none());
    }

    /// N4/N5: an exited-descendant target is created only with proved scope.
    #[test]
    fn an_exited_descendant_target_is_created_with_proved_scope() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let survivor_job = Arc::new(Job::create().expect("stage"));
        let _survivor = launch_in(
            &graph,
            &survivor_job,
            &["/c", "ping", "-n", "30", "127.0.0.1"],
        );
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(exited(0))),
                    Some(Arc::clone(&survivor_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);

        create_retirement(&link, &state);
        let retirements = sink.frames_of("retirement");
        assert_eq!(retirements.len(), 1);
        assert_eq!(retirements[0]["targets"][0]["stageIndex"], json!(0));
        assert_eq!(
            retirements[0]["targets"][0]["root"],
            json!("exited"),
            "an exited root keeps its raw disposition"
        );
        wait_empty(&survivor_job, Duration::from_secs(10));
    }

    /// N5: the shared classification treats a proved post-decision exit of a
    /// committed live target as managed for extension and deadlines.
    #[test]
    fn a_managed_live_target_exit_is_not_an_ordinary_failure() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        let decided_at = monotonic_millis();
        commit_stop(&state, 0, "live", decided_at);
        // A nonzero raw exit after the decision, as an ordinary failing root
        // would produce. The test controls the stage Job directly.
        stage_job.terminate(3).expect("stop");
        wait_empty(&stage_job, Duration::from_secs(10));
        let code = wait_observed_exit(&state, 0, Duration::from_secs(10));
        assert_eq!(code, 3, "the exact raw exit code is retained");

        // Production order: observe retains the first raw fact, classification
        // reads that retained fact, and publication is a separate obligation.
        let observation = observe(&state);
        assert!(!observation.conflict);
        let rows = harvest_observed(&state, &observation);
        assert!(
            !rows[0].failure,
            "the managed exit is not an ordinary failure before publication"
        );
        assert!(!rows[0].unfinished);
        assert!(
            state.facts.lock().unwrap()[0].candidate.is_some(),
            "the raw fact is retained by the observation"
        );
        assert!(
            !state.facts.lock().unwrap()[0].published,
            "classification does not depend on publication"
        );
        sink.refuse_next(1);
        assert!(
            !publish_stage_facts(&link, &state, &observation.facts, &observation.launched),
            "a refused enqueue leaves the fact unpublished"
        );
        let rows = harvest_rows(&state);
        assert!(
            !rows[0].failure,
            "a refused publication keeps the managed interpretation"
        );
        publish_now(&link, &state);
        assert!(state.facts.lock().unwrap()[0].published);

        let now = monotonic_millis();
        state.decision.lock().unwrap().graph_deadline_ms = now + 30_000;
        let (accepted, ..) = extend_deadline_for(&state, now + 60_000);
        assert!(accepted, "a managed exit does not block the extension");
        assert_eq!(state.decision.lock().unwrap().cause, PipelineCause::Exited);
        drop(link);
    }

    /// N5: the same nonzero exit is ordinary when the committed target is not a
    /// live root.
    #[test]
    fn a_descendant_only_target_exit_remains_an_ordinary_failure() {
        let (link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        commit_stop(&state, 0, "exited", monotonic_millis().saturating_sub(1));
        stage_job.terminate(3).expect("stop");
        wait_empty(&stage_job, Duration::from_secs(10));
        let code = wait_observed_exit(&state, 0, Duration::from_secs(10));
        assert_eq!(code, 3, "the exact raw exit code is retained");
        publish_now(&link, &state);

        let rows = harvest_rows(&state);
        assert!(
            rows[0].failure,
            "a descendant-only target keeps the raw failure"
        );
        let now = monotonic_millis();
        state.decision.lock().unwrap().graph_deadline_ms = now + 30_000;
        let (accepted, ..) = extend_deadline_for(&state, now + 60_000);
        assert!(!accepted, "the ordinary failure refuses the extension");
        assert_eq!(state.decision.lock().unwrap().cause, PipelineCause::Failed);
    }

    /// N5: an ordinary failure already observable when cancel arrives becomes
    /// the first cause.
    #[test]
    fn a_prior_ordinary_failure_wins_over_cancel() {
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(exited(3))),
                None,
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        claim_explicit_cancel(&state);
        let decision = state.decision.lock().unwrap();
        assert_eq!(decision.cause, PipelineCause::Failed);
        assert_eq!(decision.failure_stage, Some(0));
        assert_ne!(decision.cause, PipelineCause::Cancelled);
    }

    /// N5: an earlier committed cause is preserved by explicit intent.
    #[test]
    fn an_earlier_cause_survives_explicit_intent() {
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(exited(0))),
                None,
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        claim_cause(
            &mut state.decision.lock().unwrap_or_else(|p| p.into_inner()),
            PipelineCause::Deadline,
        );
        claim_explicit_cancel(&state);
        assert_eq!(
            state.decision.lock().unwrap().cause,
            PipelineCause::Deadline
        );
    }

    /// N6/V3: a refused settlement keeps one immutable fact. The cleanup view,
    /// the retried STATUS and the final snapshot are byte-identical, including
    /// the timestamp and the error field.
    #[test]
    fn a_dropped_settlement_replays_the_same_fact() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![relay_slot(0)],
            vec![None, None],
        );
        sink.refuse_next(1_000);
        drain_relays(&link, &state, Duration::from_millis(100));

        assert!(
            !relays_settled(&state),
            "an unpublished final proof is not replay-ready"
        );
        let first = state.consumer.lock().unwrap().settlements[0]
            .clone()
            .expect("retained settlement");
        let cleanup = cleanup_state(&state);
        assert_eq!(cleanup["finalization"], json!("pending"));
        assert_eq!(cleanup["consumer"]["settlements"][0], first);

        // A retry after the refusal must replay the exact same fact.
        sink.refuse_next(0);
        drain_relays(&link, &state, Duration::from_millis(100));
        assert!(relays_settled(&state));
        let frames = sink.frames_of("relay-settlement");
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0], first, "the wire fact is immutable");
        assert_eq!(
            state.consumer.lock().unwrap().settlements[0]
                .clone()
                .expect("final settlement"),
            first,
            "recovery and STATUS agree"
        );
    }

    /// N6: a settlement that becomes final after the initial bounded drain is
    /// still retained and recoverable.
    #[test]
    fn a_late_join_is_recovered_after_the_initial_drain_bound() {
        let (link, _sink) = link_with_sink();
        let creation = PipelineRelay::create(Some(4_096), 4_096, 1).expect("relay");
        let writer = creation.producer_write;
        let mut slot = RelaySlot {
            edge_index: 0,
            relay: creation.relay,
            started: false,
            eof_published: false,
            closure_published: false,
            settlement_published: false,
            settlement_fact: None,
            close_authorized: false,
            uncertain: false,
            settled_clean: false,
            guard: None,
        };
        slot.relay.start_lane().expect("start lane");
        slot.started = true;
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![slot],
            vec![None, None],
        );

        // An observation round that does not latch a stop: the lane is still
        // pending and no settlement exists yet.
        poll_relays(&link, &state);
        assert!(!relays_settled(&state));
        assert!(state.consumer.lock().unwrap().settlements[0].is_none());

        drop(writer);
        drain_relays(&link, &state, Duration::from_millis(500));
        assert!(relays_settled(&state));
        assert!(state.consumer.lock().unwrap().settlements[0].is_some());
    }

    /// N6: a refused stop revision is retained and keeps release pending.
    #[test]
    fn a_refused_stop_revision_is_retained_and_keeps_release_pending() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        commit_stop(&state, 0, "live", 0);
        sink.refuse_next(1);
        maintain_stops(&link, &state);

        assert!(!stops_settled(&state));
        let snapshot = state.consumer.lock().unwrap();
        let retained = snapshot.stops[0].as_ref().expect("retained stop");
        assert!(retained["revision"].as_u64().expect("revision") >= 1);
        drop(snapshot);

        // The requested revision is published but the target has not
        // completed, so release readiness must still refuse.
        maintain_stops(&link, &state);
        assert!(
            !stops_settled(&state),
            "an enqueued requested revision is not completion"
        );
        assert_eq!(sink.frames_of("retirement-stop").len(), 1);

        // Completion needs the empty stage Job plus the retained/published raw
        // exit, and then the completed revision must be published.
        stage_job.terminate(0).expect("stop");
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        publish_now(&link, &state);
        maintain_stops(&link, &state);
        assert!(stops_settled(&state));
        let stops = sink.frames_of("retirement-stop");
        assert_eq!(stops.last().expect("stop")["status"], json!("completed"));
    }

    /// Original scenario: an early consumer success retires only the live
    /// prefix, and a later cut does not re-target the same stage.
    #[test]
    fn an_early_consumer_success_retires_the_prefix_without_duplicate_targets() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let survivor_job = Arc::new(Job::create().expect("stage"));
        let _survivor = launch_in(
            &graph,
            &survivor_job,
            &["/c", "ping", "-n", "30", "127.0.0.1"],
        );
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                ),
                record(
                    1,
                    PipelineStageState::Launched(Arc::new(exited(0))),
                    Some(Arc::clone(&survivor_job)),
                ),
                record(2, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0), settled_edge(1)],
            vec![None, None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);

        create_retirement(&link, &state);
        let first = sink.frames_of("retirement");
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["sequence"], json!(1));
        assert_eq!(first[0]["targets"][0]["stageIndex"], json!(0));
        assert_eq!(first[0]["targets"][0]["root"], json!("live"));
        wait_empty(&stage_job, Duration::from_secs(10));
        assert!(
            !state.consumer.lock().unwrap().retirements.is_empty(),
            "the decision is retained"
        );

        publish_now(&link, &state);
        create_retirement(&link, &state);
        let both = sink.frames_of("retirement");
        assert_eq!(both.len(), 2, "the next cut is a new decision");
        assert_eq!(both[1]["sequence"], json!(2));
        let targets = both[1]["targets"].as_array().expect("targets");
        assert_eq!(
            targets.len(),
            1,
            "an already-targeted stage is not repeated"
        );
        assert_eq!(targets[0]["stageIndex"], json!(1));
        assert_eq!(targets[0]["root"], json!("exited"));
        wait_empty(&survivor_job, Duration::from_secs(10));
    }

    /// Original scenario: a consumer failure is a prior failure and creates no
    /// retirement action.
    #[test]
    fn a_consumer_failure_creates_no_retirement_action() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(2))), None),
            ],
            CompletionMode::Consumer,
            vec![settled_edge(0)],
            vec![None, None],
        );
        settle_edges(&link, &state);
        publish_now(&link, &state);

        create_retirement(&link, &state);
        assert!(sink.frames_of("retirement").is_empty());
        assert_eq!(state.decision.lock().unwrap().cause, PipelineCause::Failed);
        assert_eq!(state.decision.lock().unwrap().failure_stage, Some(1));
        let _ = stage_job.terminate(0);
    }

    /// Strict mode keeps its existing wire and allocates no consumer state.
    #[test]
    fn a_strict_graph_retires_nothing_and_exposes_no_consumer_snapshot() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Strict,
            Vec::new(),
            vec![None, None],
        );
        state.launch_committed.store(true, Ordering::SeqCst);
        publish_now(&link, &state);
        maintain_retirement(&link, &state);
        assert!(sink.frames_of("retirement").is_empty());
        assert!(sink.frames_of("retirement-stop").is_empty());
        assert!(cleanup_state(&state).get("consumer").is_none());
        assert!(relays_settled(&state), "strict allocates no relay lane");
        assert!(stops_settled(&state));
    }

    /// V2: once a raw exit fact is retained, a later stop request cannot change
    /// its flags, and a forced later flag write is never re-published as a
    /// conflict. Strict and consumer share the same observer.
    #[test]
    fn a_retained_exit_fact_freezes_its_flags_under_a_later_stop() {
        let _serial = STOP_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        for completion in [CompletionMode::Strict, CompletionMode::Consumer] {
            let (_link, _sink) = link_with_sink();
            let graph = Job::create().expect("graph");
            let stage_job = Arc::new(Job::create().expect("stage"));
            let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
            let state = service_state(
                graph,
                vec![record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                )],
                completion,
                Vec::new(),
                vec![None],
            );
            stage_job.terminate(3).expect("stop the stage Job");
            wait_empty(&stage_job, Duration::from_secs(10));
            wait_observed_exit(&state, 0, Duration::from_secs(10));

            let first = observe(&state);
            assert!(!first.conflict);
            let retained = state.facts.lock().unwrap()[0]
                .candidate
                .clone()
                .expect("retained fact");
            assert!(!retained.terminated);

            // A whole-graph stop after the exit observes a dead root and must
            // not rewrite the retained fact.
            request_stop(&state).expect("stop request");
            assert!(!state.stages.lock().unwrap()[0].terminated);
            let second = observe(&state);
            assert!(!second.conflict);
            assert_eq!(
                state.facts.lock().unwrap()[0].candidate,
                Some(retained.clone())
            );
            assert_eq!(
                second.facts[0].as_ref().map(|fact| (
                    fact.exit_code,
                    fact.at_native_ms,
                    fact.terminated,
                    fact.timed_out
                )),
                Some((
                    retained.exit_code,
                    retained.at_native_ms,
                    retained.terminated,
                    retained.timed_out
                ))
            );

            // Even a forced late flag write cannot produce a second fact.
            state.stages.lock().unwrap()[0].terminated = true;
            let third = observe(&state);
            assert!(!third.conflict);
            assert_eq!(state.facts.lock().unwrap()[0].candidate, Some(retained));
        }
    }

    /// V2: a stop requested while the root is live is the first observation's
    /// flag, and the retained fact never flips afterwards.
    #[test]
    fn a_stop_before_the_exit_is_retained_by_the_first_observation() {
        let _serial = STOP_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        let (_link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        request_stop(&state).expect("stop request");
        assert!(state.stages.lock().unwrap()[0].terminated);
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        let first = observe(&state);
        assert!(!first.conflict);
        assert!(
            state.facts.lock().unwrap()[0]
                .candidate
                .as_ref()
                .expect("retained fact")
                .terminated
        );
        let second = observe(&state);
        assert!(!second.conflict);
        assert_eq!(second.facts, first.facts);
    }

    /// R3-1: a first exit observed while a successful stop is between its
    /// native result and its flag commit is deferred, never frozen as
    /// `terminated:false`. The observation carries no failure or target meaning,
    /// and one consistent fact is committed after the stop settles.
    #[test]
    fn a_first_exit_during_a_stop_is_deferred_then_committed() {
        let _serial = STOP_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        let (_link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let stopper = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                let gate = PauseGate::arm(&STOP_COMMIT_GATE);
                tx.send(Arc::clone(&gate)).expect("gate");
                request_stop(&state)
            })
        };
        let gate = rx.recv().expect("armed");
        assert!(gate.wait_entered(), "the stop reached its commit boundary");

        // The native termination already succeeded; the flags are not committed.
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        let observation = observe(&state);
        assert!(matches!(observation.roots[0], RootObservation::Deferred));
        assert!(observation.facts[0].is_none());
        assert!(
            state.facts.lock().unwrap()[0].candidate.is_none(),
            "a deferred observation commits no fact"
        );
        let rows = harvest_observed(&state, &observation);
        assert!(rows[0].unfinished);
        assert!(
            !rows[0].failure,
            "a deferred observation is not an ordinary failure"
        );
        {
            let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
            assert!(!claim_harvested_failure(&mut decision, &rows));
            assert_eq!(decision.cause, PipelineCause::Exited);
        }

        gate.release();
        assert!(stopper.join().expect("stopper").is_ok());
        assert!(
            !gate.expired_without_release(),
            "the stop must stay paused until the test releases it"
        );
        assert_eq!(
            *state.termination.lock().unwrap(),
            PipelineTermination::Succeeded
        );
        assert!(
            state.stages.lock().unwrap()[0].terminated,
            "the successful live-root stop keeps its attribution"
        );
        let observation = observe(&state);
        assert!(!observation.conflict);
        assert!(matches!(observation.roots[0], RootObservation::Exited(_)));
        assert!(
            state.facts.lock().unwrap()[0]
                .candidate
                .as_ref()
                .expect("committed fact")
                .terminated
        );
    }

    /// R3-1: a failed stop leaves the flags and facts untouched before a later
    /// successful retry.
    #[test]
    fn a_failed_stop_leaves_the_flags_and_facts_unchanged() {
        let _serial = STOP_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        let (_link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Strict,
            Vec::new(),
            vec![None],
        );
        force_stop_failure_next();
        let error = request_stop(&state).expect_err("the forced stop failed");
        assert_eq!(error.code(), "NATIVE_ERROR");
        assert!(matches!(
            *state.termination.lock().unwrap(),
            PipelineTermination::Failed(_)
        ));
        assert!(!state.stages.lock().unwrap()[0].terminated);
        assert!(state.facts.lock().unwrap()[0].candidate.is_none());
        let observation = observe(&state);
        assert!(matches!(observation.roots[0], RootObservation::Pending));
        assert!(!state.stop_request.lock().unwrap().in_flight);

        request_stop(&state).expect("the retry succeeds");
        assert_eq!(
            *state.termination.lock().unwrap(),
            PipelineTermination::Succeeded
        );
        assert!(state.stages.lock().unwrap()[0].terminated);
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        let observation = observe(&state);
        assert!(!observation.conflict);
        assert!(
            state.facts.lock().unwrap()[0]
                .candidate
                .as_ref()
                .expect("committed fact")
                .terminated
        );
    }

    /// R3-3: a maintenance caller that admitted a stale non-complete
    /// observation cannot downgrade a completed target or replace its final
    /// payload.
    #[test]
    fn concurrent_maintenance_cannot_downgrade_a_completed_stop() {
        let _serial = MAINTAIN_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        commit_stop(&state, 0, "live", 0);

        let (tx, rx) = std::sync::mpsc::channel();
        let stale = {
            let state = Arc::clone(&state);
            let link = link.clone();
            std::thread::spawn(move || {
                let gate = PauseGate::arm(&MAINTAIN_COMMIT_GATE);
                tx.send(Arc::clone(&gate)).expect("gate");
                maintain_stops(&link, &state);
            })
        };
        let gate = rx.recv().expect("armed");
        assert!(gate.wait_entered(), "the stale caller passed admission");

        // The other caller observes the exact empty Job and published exit,
        // then publishes the completed revision.
        stage_job.terminate(0).expect("stop");
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        publish_now(&link, &state);
        maintain_stops(&link, &state);
        assert!(stops_settled(&state));
        let completed = sink.frames_of("retirement-stop");
        assert_eq!(
            completed.last().expect("stop")["status"],
            json!("completed")
        );

        gate.release();
        stale.join().expect("stale caller");
        assert!(
            !gate.expired_without_release(),
            "the stale caller must stay paused until completion is published"
        );
        assert!(
            state.retirement.lock().unwrap().stops[0]
                .as_ref()
                .expect("stop")
                .completed,
            "completion is irreversible"
        );
        let stops = sink.frames_of("retirement-stop");
        assert_eq!(
            stops.last().expect("stop")["status"],
            json!("completed"),
            "no later requested/failed revision"
        );
        assert!(
            stops
                .iter()
                .filter(|frame| frame["status"] == json!("completed"))
                .count()
                == 1,
            "the completed revision is not duplicated"
        );
        assert!(stops_settled(&state));
    }

    /// R3-3: a refused completion enqueue stays the pending final revision; a
    /// stale caller cannot replace it, and the retry publishes it.
    #[test]
    fn concurrent_maintenance_cannot_replace_a_pending_completion() {
        let _serial = MAINTAIN_TESTS.lock().unwrap_or_else(|p| p.into_inner());
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(process)),
                Some(Arc::clone(&stage_job)),
            )],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None],
        );
        commit_stop(&state, 0, "live", 0);

        let (tx, rx) = std::sync::mpsc::channel();
        let stale = {
            let state = Arc::clone(&state);
            let link = link.clone();
            std::thread::spawn(move || {
                let gate = PauseGate::arm(&MAINTAIN_COMMIT_GATE);
                tx.send(Arc::clone(&gate)).expect("gate");
                maintain_stops(&link, &state);
            })
        };
        let gate = rx.recv().expect("armed");
        assert!(gate.wait_entered());

        stage_job.terminate(0).expect("stop");
        wait_empty(&stage_job, Duration::from_secs(10));
        wait_observed_exit(&state, 0, Duration::from_secs(10));
        publish_now(&link, &state);
        sink.refuse_next(1);
        maintain_stops(&link, &state);
        let (pending_status, pending_revision) = {
            let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            let stop = retirement.stops[0].as_ref().expect("stop");
            let pending = stop
                .pending_fact
                .as_ref()
                .expect("the completion stays pending");
            (
                pending["status"].clone(),
                pending["revision"].as_u64().expect("revision"),
            )
        };
        assert_eq!(pending_status, json!("completed"));

        gate.release();
        stale.join().expect("stale caller");
        assert!(
            !gate.expired_without_release(),
            "the stale caller must stay paused until the completion is pending"
        );
        let (still_revision, still_status, still_completed) = {
            let retirement = state.retirement.lock().unwrap_or_else(|p| p.into_inner());
            let stop = retirement.stops[0].as_ref().expect("stop");
            let still = stop
                .pending_fact
                .as_ref()
                .expect("the final payload is retained");
            (
                still["revision"].as_u64(),
                still["status"].clone(),
                stop.completed,
            )
        };
        assert_eq!(still_revision, Some(pending_revision));
        assert_eq!(still_status, json!("completed"));
        assert!(!still_completed);

        maintain_stops(&link, &state);
        assert!(stops_settled(&state));
        assert!(
            state.retirement.lock().unwrap().stops[0]
                .as_ref()
                .expect("stop")
                .completed
        );
    }

    /// R3-2: the terminal snapshot releases the stage/fact guards before the
    /// Job query, so another observer progresses while the query boundary is
    /// held.
    #[test]
    fn terminal_snapshot_releases_state_locks_before_the_job_query() {
        let (_link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Strict,
            Vec::new(),
            vec![None, None],
        );
        // Retain the exact raw exit before the snapshot so the row proves it.
        assert!(!observe(&state).conflict);
        let counters = vec![
            (Value::Null, Value::Null, Value::Null),
            (Value::Null, Value::Null, Value::Null),
        ];
        let (tx, rx) = std::sync::mpsc::channel();
        let snapshotter = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                let gate = PauseGate::arm(&TERMINAL_QUERY_GATE);
                tx.send(Arc::clone(&gate)).expect("gate");
                terminal_snapshot(&state, &counters, true)
            })
        };
        let gate = rx.recv().expect("armed");
        assert!(gate.wait_entered(), "the snapshot reached the Job query");

        assert!(
            state.stages.try_lock().is_ok(),
            "no stage guard survives into the Job query"
        );
        assert!(
            state.facts.try_lock().is_ok(),
            "no fact guard survives into the Job query"
        );
        let observation = observe(&state);
        assert!(!observation.conflict, "another observer progresses");

        gate.release();
        let snapshot = snapshotter.join().expect("snapshotter");
        assert!(
            !gate.expired_without_release(),
            "the snapshotter must stay paused until the test releases it"
        );
        assert_eq!(snapshot.rows.len(), 2);
        assert_eq!(snapshot.rows[1]["index"], json!(1));
        assert_eq!(snapshot.rows[1]["certainty"], json!("proved"));
        assert_eq!(snapshot.rows[1]["exitCode"], json!(0));
        assert!(!snapshot.empty);
        assert!(!snapshot.pending_io);
        let _ = stage_job.terminate(0);
    }

    /// The final release reply derives its top-level consumer value from the
    /// captured cleanup observation, so the two copies cannot diverge.
    #[test]
    fn the_final_release_observation_carries_one_identical_snapshot() {
        let (_link, _sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let state = service_state(
            graph,
            vec![
                record(0, PipelineStageState::Launched(Arc::new(exited(0))), None),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            vec![relay_slot(0)],
            vec![None, None],
        );
        {
            let mut snapshot = state.consumer.lock().unwrap_or_else(|p| p.into_inner());
            snapshot.settlements[0] = Some(json!({
                "kind": "relay-settlement", "edgeIndex": 0, "atNativeMs": 99,
            }));
            snapshot.stops[0] = Some(json!({
                "kind": "retirement-stop", "stageIndex": 0, "revision": 2,
                "status": "completed",
            }));
        }
        let (cleanup, consumer) = final_release_observation(&state);
        let top = consumer.expect("top-level consumer snapshot");
        assert_eq!(top, cleanup["consumer"]);
        assert_eq!(top["settlements"][0]["atNativeMs"], json!(99));
        assert_eq!(top["stops"][0]["revision"], json!(2));

        let strict = service_state(
            Job::create().expect("graph"),
            vec![record(
                0,
                PipelineStageState::Launched(Arc::new(exited(0))),
                None,
            )],
            CompletionMode::Strict,
            Vec::new(),
            vec![None],
        );
        let (cleanup, consumer) = final_release_observation(&strict);
        assert!(consumer.is_none());
        assert!(cleanup.get("consumer").is_none());
    }

    /// V4: release must not forget a committed target before its completed stop
    /// revision exists, even after the terminal record was already sent.
    #[test]
    fn release_reconciliation_requires_the_completed_stop_revision() {
        let (link, sink) = link_with_sink();
        let graph = Job::create().expect("graph");
        let stage_job = Arc::new(Job::create().expect("stage"));
        let process = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let _descendant = launch_in(&graph, &stage_job, &["/c", "ping", "-n", "30", "127.0.0.1"]);
        let state = service_state(
            graph,
            vec![
                record(
                    0,
                    PipelineStageState::Launched(Arc::new(process)),
                    Some(Arc::clone(&stage_job)),
                ),
                record(1, PipelineStageState::Launched(Arc::new(exited(0))), None),
            ],
            CompletionMode::Consumer,
            Vec::new(),
            vec![None, None],
        );
        state.terminal_sent.store(true, Ordering::SeqCst);
        state.decision.lock().unwrap().terminal = true;
        commit_stop(&state, 0, "live", 0);

        // The terminal record is already out and descendants are still present.
        assert!(!reconcile_cleanup(&link, &state));
        assert!(
            !stops_settled(&state),
            "a requested revision is not a completed target"
        );
        assert!(
            !release_ready(
                true,
                0,
                false,
                publication_settled(&state),
                relays_settled(&state),
                stops_settled(&state),
                state.terminal_sent.load(Ordering::SeqCst),
            ),
            "release must not run on a requested-only stop"
        );

        let deadline = Instant::now() + Duration::from_secs(10);
        while !stops_settled(&state) {
            let _ = reconcile_cleanup(&link, &state);
            assert!(Instant::now() < deadline, "the target never completed");
            std::thread::sleep(Duration::from_millis(10));
        }
        let stops = sink.frames_of("retirement-stop");
        assert_eq!(stops.last().expect("stop")["status"], json!("completed"));
        assert!(
            state.retirement.lock().unwrap().stops[0]
                .as_ref()
                .expect("stop")
                .completed
        );
        assert!(release_ready(
            true,
            0,
            false,
            publication_settled(&state),
            relays_settled(&state),
            stops_settled(&state),
            state.terminal_sent.load(Ordering::SeqCst),
        ));
    }

    fn extend_deadline_for(
        state: &Arc<PipelineState>,
        deadline: u64,
    ) -> (bool, u64, u64, Vec<usize>) {
        let rows = harvest_rows(state);
        let mut decision = state.decision.lock().unwrap_or_else(|p| p.into_inner());
        claim_harvested_failure(&mut decision, &rows);
        decide_extension(
            &mut decision,
            &state.stage_deadlines,
            &rows,
            monotonic_millis(),
            deadline,
            state.terminal_frame_sent.load(Ordering::SeqCst),
            state.terminal_sent.load(Ordering::SeqCst),
        )
    }
}
