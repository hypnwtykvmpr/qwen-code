// SPDX-License-Identifier: Apache-2.0

//! Minimal Unix worker body (M3-WORKER-1).
//!
//! Adopts the inherited transport slots, emits HELLO first on control and data,
//! and serves a small control subset: `spawn` (one launch-and-exit operation),
//! `cleanup-query`, `cancel` and `release`. stdout/stderr are pumped from Unix
//! pipes into DATA frames with exact offsets; EOF is sent when the pipe reports
//! closure, and the raw exit fact is a separate STATUS frame. Every other
//! request answers with the existing error vocabulary.
//!
//! Capabilities reported in HELLO are honest: `userPipes` and
//! `oneWayPipes` are true for the duplex `local`/`unix-socket` endpoints and
//! the one-way FIFO endpoints this body serves; `pipelines` is true for the
//! strict linear stage shape with a graph deadline and independent stage
//! deadlines (consumer completion and consumer relay are implemented);
//! `terminal` follows this
//! artifact and `diagnostics` stays false. Cleanup is `process-group` with
//! `uncertain` certainty and `unknown` Job emptiness.

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::fd::{AsFd, OwnedFd};
use std::path::PathBuf;

use ownership_core::frame::{frame_type, Direction, FrameHeader, HEADER_LEN};
use ownership_core::worker_transport::{
    adopt_group_ledger, adopt_worker_transport, deadline_after, discover_scope, local_path,
    monotonic_millis, private_endpoint_directory, recv_once, send_once, signal_name, wait_readable,
    wait_writable, AcceptPoll, CgroupScope, ConnectPoll, ExitFact, FifoEndpoint, FifoReader,
    FifoWriter, GroupIdentity, GroupTermination, LifelineWatcher, Pipeline, PipelineError,
    PipelineSpec, PipelineStage, PipelineStdin, PipelineStream, PollWait, ReadOutcome, RecvOutcome,
    RelayClosed, RelayClosure, RelayEof, RelaySettled, RelayUpdate, SendOutcome, SocketPeer,
    SocketWrite, UserSocketConnection, UserSocketConnector, UserSocketListener,
};
use ownership_core::{Environment, NATIVE_TARGET};
use serde_json::{json, Value};

pub(crate) use crate::unix_frames::{
    byte_exit_frame, deadline_ack, deadline_status, endpoint_open_ack, endpoint_release_ack,
    extension_accepted, hello_payload, one_way_ack, parse_endpoint_open, parse_endpoint_release,
    pipe_ack, pipe_open, pipeline_open, pipeline_spawn_rows, reserve_ack, stage_exit_payload,
    ByteExit, CleanupKind, Config, EndpointBindings, OuterScope, ReservedStage, StageExit,
    TERMINAL_SERVED,
};

impl From<ExitFact> for StageExit {
    fn from(fact: ExitFact) -> Self {
        match fact {
            ExitFact::Exited { code } => StageExit::Exited { code },
            ExitFact::Signaled {
                signal,
                core_dumped,
            } => StageExit::Signaled {
                signal: signal_name(signal),
                core_dumped,
            },
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "unix_terminal.rs"]
mod unix_terminal;

#[path = "unix_byte.rs"]
mod unix_byte;

pub enum Outcome {
    WindowsOnly,
    Finished,
    Failed(String),
}

const OPERATION_ID_MAX: usize = 64;
/// The first stream number this worker allocates. Every stream, byte,
/// graph, terminal or endpoint, comes from the one counter that starts here,
/// as the Windows worker's counter does (main.rs `next_stream`).
const STREAM_FIRST: u64 = 1;
const MAX_PIPE_LISTENERS: usize = 64;
const MAX_PIPE_CONNECTIONS: usize = 256;
const MAX_PIPE_PENDING: usize = 256;
const MAX_PIPE_LABELS: usize = 256;
const PIPE_OUT_CREDIT_INITIAL: u64 = 65_536;
const PIPE_IN_CREDIT_INITIAL: u64 = 65_536;
const MAX_PIPE_CREDIT: u64 = 262_144;
const PIPE_READ_CHUNK: usize = 65_536;

/// Whether this worker can place an operation into a cgroup it owns before the
/// child runs. The launcher's named scope decides whether the probe runs at all;
/// an absent or unreadable delegation degrades to the process-group floor rather
/// than claiming cgroup facts the worker cannot observe.
enum Delegation {
    None,
    Available(CgroupScope),
}

impl Delegation {
    /// `scope` is the launcher's placement. A process-group placement never probes
    /// at all; a cgroup placement is available only when a delegated scope is
    /// really discoverable, otherwise the floor stands and the reason is returned
    /// for the hello record.
    fn probe(scope: OuterScope) -> (Self, Option<String>) {
        if scope != OuterScope::Cgroup {
            return (Delegation::None, None);
        }
        if !cfg!(all(target_os = "linux", target_env = "gnu")) {
            return (
                Delegation::None,
                Some(format!(
                    "the launcher named a cgroup but {NATIVE_TARGET} cannot open a cgroup scope, so cleanup stays process-group"
                )),
            );
        }
        match discover_scope() {
            Ok(Some(scope)) => (Delegation::Available(scope), None),
            Ok(None) => (
                Delegation::None,
                Some(
                    "the launcher named a cgroup but no delegated cgroup v2 scope is discoverable, so cleanup stays process-group"
                        .to_string(),
                ),
            ),
            Err(error) => (
                Delegation::None,
                Some(format!(
                    "the launcher named a cgroup but the delegated scope could not be read ({error}), so cleanup stays process-group"
                )),
            ),
        }
    }

    fn cleanup_kind(&self) -> CleanupKind {
        match self {
            Delegation::None => CleanupKind::ProcessGroup,
            Delegation::Available(_) => CleanupKind::Cgroup,
        }
    }
}

/// The group ledger the launching bootstrap reads: one line per operation group
/// this worker launches, written before the broker hears of the operation, so a
/// survivor can end every group this worker leaves behind if it dies.
static GROUP_LEDGER: std::sync::Mutex<Option<std::fs::File>> = std::sync::Mutex::new(None);

fn install_group_ledger(fd: std::os::raw::c_int) {
    // The launcher named this inherited descriptor for the ledger; it is adopted
    // exactly once, here, and a descriptor that is not open is not adopted.
    let Some(file) = adopt_group_ledger(fd) else {
        return;
    };
    *GROUP_LEDGER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(file);
}

/// Records one launched operation group: its leader pid and start time, read
/// while the leader is unreaped here so the pid cannot have been recycled.
pub(crate) fn record_group(identity: Option<GroupIdentity>) {
    use std::io::Write;
    let Some(identity) = identity else {
        return;
    };
    let mut ledger = GROUP_LEDGER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(file) = ledger.as_mut() {
        let line = format!("group {} {}\n", identity.leader, identity.started);
        let _ = file.write_all(line.as_bytes());
    }
}

fn fd_argument(args: &[String], flag: &str) -> Option<std::os::raw::c_int> {
    let index = args.iter().position(|argument| argument == flag)?;
    args.get(index + 1)?.parse::<std::os::raw::c_int>().ok()
}

fn string_argument(args: &[String], flag: &str) -> Option<String> {
    let index = args.iter().position(|argument| argument == flag)?;
    args.get(index + 1).cloned()
}

fn number_argument(args: &[String], flag: &str) -> Option<u64> {
    let index = args.iter().position(|argument| argument == flag)?;
    args.get(index + 1)?.parse::<u64>().ok()
}

/// Adopts the inherited slots and runs the body. Missing slot arguments keep the
/// historical "Windows only" refusal.
pub fn run() -> Outcome {
    let args: Vec<String> = std::env::args().collect();
    let (Some(control), Some(data), Some(lifeline)) = (
        fd_argument(&args, "--ipc-control-fd"),
        fd_argument(&args, "--ipc-data-fd"),
        fd_argument(&args, "--ipc-lifeline-fd"),
    ) else {
        return Outcome::WindowsOnly;
    };
    let config = Config {
        host_id: string_argument(&args, "--host-id").unwrap_or_default(),
        broker_instance: string_argument(&args, "--broker-instance").unwrap_or_default(),
        session_id: string_argument(&args, "--session-id").unwrap_or_default(),
        generation: number_argument(&args, "--generation").unwrap_or(0),
        worker_incarnation: string_argument(&args, "--worker-incarnation").unwrap_or_default(),
        incarnation_epoch: number_argument(&args, "--incarnation-epoch").unwrap_or(0),
        nonce: string_argument(&args, "--ipc-nonce"),
        outer_scope: OuterScope::parse(string_argument(&args, "--outer-scope").as_deref()),
    };
    if let Some(ledger) = fd_argument(&args, "--ipc-groups-fd") {
        install_group_ledger(ledger);
    }
    let adopted = adopt_worker_transport(control, data, lifeline);
    let (control, data, lifeline) = match adopted {
        Ok(parts) => parts,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let mut wire = Wire {
        control,
        data,
        lifeline,
        control_in: Vec::new(),
        data_in: Vec::new(),
    };
    match run_body(&mut wire, &config) {
        Ok(()) => Outcome::Finished,
        Err(error) => Outcome::Failed(error),
    }
}

struct Wire {
    control: OwnedFd,
    data: OwnedFd,
    lifeline: LifelineWatcher,
    control_in: Vec<u8>,
    data_in: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChannelSide {
    Control,
    Data,
}

impl Wire {
    fn send(&self, side: ChannelSide, header: &FrameHeader, payload: &[u8]) -> Result<(), String> {
        header
            .validate_outgoing()
            .map_err(|error| error.to_string())?;
        let mut bytes = Vec::with_capacity(HEADER_LEN + payload.len());
        bytes.extend_from_slice(&header.encode());
        bytes.extend_from_slice(payload);
        let fd = match side {
            ChannelSide::Control => &self.control,
            ChannelSide::Data => &self.data,
        };
        let deadline = deadline_after(5_000).map_err(|error| error.to_string())?;
        let mut offset = 0;
        while offset < bytes.len() {
            match send_once(fd.as_fd(), &bytes[offset..]).map_err(|error| error.to_string())? {
                SendOutcome::Sent(n) => offset += n,
                SendOutcome::WouldBlock => {
                    wait_writable(fd.as_fd(), deadline).map_err(|error| error.to_string())?;
                }
                SendOutcome::Interrupted => continue,
                SendOutcome::Closed => return Err(TRANSPORT_CLOSED.to_string()),
            }
        }
        Ok(())
    }

    /// Reads one complete frame if available within the deadline.
    fn poll_frame(
        &mut self,
        side: ChannelSide,
        deadline_native_ms: u64,
    ) -> Result<Option<(FrameHeader, Vec<u8>)>, String> {
        loop {
            if let Some(frame) = take_frame(self.buffer_mut(side))? {
                return Ok(Some(frame));
            }
            let now = monotonic_millis().map_err(|error| error.to_string())?;
            if now >= deadline_native_ms {
                return Ok(None);
            }
            let slice = deadline_native_ms.saturating_sub(now).min(100);
            let slice_deadline = deadline_after(slice).map_err(|error| error.to_string())?;
            let fd = match side {
                ChannelSide::Control => &self.control,
                ChannelSide::Data => &self.data,
            };
            match wait_readable(fd.as_fd(), slice_deadline).map_err(|error| error.to_string())? {
                PollWait::Ready => {}
                PollWait::Timeout => return Ok(None),
                PollWait::Failed(errno) => return Err(format!("poll failed with errno {errno}")),
            }
            let mut chunk = [0u8; 16_384];
            match recv_once(fd.as_fd(), &mut chunk).map_err(|error| error.to_string())? {
                RecvOutcome::Data(0) => return Ok(None),
                RecvOutcome::Data(n) => self.buffer_mut(side).extend_from_slice(&chunk[..n]),
                RecvOutcome::Closed => return Err(TRANSPORT_CLOSED.to_string()),
                RecvOutcome::WouldBlock | RecvOutcome::Interrupted => continue,
            }
        }
    }

    fn buffer_mut(&mut self, side: ChannelSide) -> &mut Vec<u8> {
        match side {
            ChannelSide::Control => &mut self.control_in,
            ChannelSide::Data => &mut self.data_in,
        }
    }
}

fn take_frame(buffer: &mut Vec<u8>) -> Result<Option<(FrameHeader, Vec<u8>)>, String> {
    if buffer.len() < HEADER_LEN {
        return Ok(None);
    }
    let header = FrameHeader::decode(&buffer[..HEADER_LEN]).map_err(|error| error.to_string())?;
    let total = HEADER_LEN + header.payload_length as usize;
    if buffer.len() < total {
        return Ok(None);
    }
    let payload = buffer[HEADER_LEN..total].to_vec();
    buffer.drain(..total);
    Ok(Some((header, payload)))
}

fn hello_header(epoch: u64, payload: &[u8]) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::HELLO,
        direction: Direction::Out,
        stream_number: 0,
        byte_offset: 0,
        payload_length: payload.len() as u32,
        incarnation_epoch: epoch,
    }
}

fn status_header(epoch: u64, payload: &[u8]) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::STATUS,
        direction: Direction::Out,
        stream_number: 0,
        byte_offset: 0,
        payload_length: payload.len() as u32,
        incarnation_epoch: epoch,
    }
}

fn data_header(epoch: u64, stream: u64, offset: u64, length: usize) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::DATA,
        direction: Direction::Out,
        stream_number: stream,
        byte_offset: offset,
        payload_length: length as u32,
        incarnation_epoch: epoch,
    }
}

fn eof_header(epoch: u64, stream: u64, offset: u64) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::EOF,
        direction: Direction::Out,
        stream_number: stream,
        byte_offset: offset,
        payload_length: 0,
        incarnation_epoch: epoch,
    }
}

fn eof_fact_header(epoch: u64, stream: u64, offset: u64, payload: &[u8]) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::EOF,
        direction: Direction::Out,
        stream_number: stream,
        byte_offset: offset,
        payload_length: payload.len() as u32,
        incarnation_epoch: epoch,
    }
}

fn error_header(epoch: u64, payload: &[u8]) -> FrameHeader {
    FrameHeader {
        frame_type: frame_type::ERROR,
        direction: Direction::Out,
        stream_number: 0,
        byte_offset: 0,
        payload_length: payload.len() as u32,
        incarnation_epoch: epoch,
    }
}

/// Pure control planning: the dispatch seam.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ControlPlan {
    /// An endpoint identity binding, mirrored from the Windows worker.
    EndpointOpen(Value),
    EndpointRelease(Value),
    /// A later deadline for a byte, terminal or graph operation.
    ExtendDeadline(Value),
    /// A foreground interrupt for a live terminal.
    TerminalInterrupt(Value),
    Cleanup {
        operation: String,
    },
    Cancel {
        operation: String,
    },
    Release {
        operation: String,
        request: String,
    },
    PipeListen(PipeListenPlan),
    PipeAccept(PipeWaitPlan),
    PipeConnect(PipeWaitPlan),
    PipeConnectionClose(PipeClosePlan),
    PipeListenerClose(PipeListenerClosePlan),
    PipeCancel {
        request: String,
        endpoint: String,
        target: String,
    },
    ReservePipeline {
        request: String,
        operation: String,
        stages: Vec<PipelineStdinMode>,
        completion: PipelineCompletion,
    },
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    ReserveTerminal(unix_terminal::ReservePlan),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    SpawnTerminal(unix_terminal::SpawnCommand),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    TerminalAck {
        stream: u64,
        accepted: u64,
    },
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    TerminalClose(Value),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    TerminalResize(Value),
    SpawnPipeline {
        request: String,
        operation: String,
        reservation: String,
        deadline_ms: u64,
        stdin: PipelineStdinMode,
        stages: Vec<PipelineStagePlan>,
        completion: PipelineCompletion,
    },

    /// A well-formed pipe command this worker serves no target for.
    PipeRefused {
        kind: &'static str,
        request: String,
        endpoint: String,
        code: String,
        message: String,
    },
    Unsupported {
        kind: String,
    },
    /// An acknowledgement that needs no answer.
    Noted,
    /// The broker bound an OPEN this worker sent.
    OpenAck {
        stream: u64,
    },
    ReserveByte(Value),
    SpawnByte(Value),
}

/// The endpoint forms this worker resolves. `local` is a broker label; the
/// worker owns the path it maps to. A FIFO is one-way: `read` means the worker
/// reads it and the broker receives the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EndpointTarget {
    Local(String),
    Socket(PathBuf),
    Fifo { path: PathBuf, read: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PipeListenPlan {
    request: String,
    endpoint: String,
    listener: String,
    max_connections: u32,
    deadline_ms: Option<u64>,
    target: EndpointTarget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PipeWaitPlan {
    request: String,
    endpoint: String,
    listener: Option<String>,
    deadline_ms: u64,
    target: Option<EndpointTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PipeClosePlan {
    request: String,
    endpoint: String,
    stream_number: Option<u64>,
    direction: Option<Direction>,
    final_offset_in: Option<u64>,
    drain_deadline: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PipeListenerClosePlan {
    request: String,
    endpoint: String,
    listener: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PipelineStdinMode {
    Closed,
    Pipe,
    File(PathBuf),
}

/// Strict graphs never observe an edge; consumer graphs own every edge and may
/// retire a live upstream producer when a proved zero consumer exit closes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PipelineCompletion {
    Strict,
    Consumer,
}

fn parse_completion(value: &Value) -> Result<PipelineCompletion, String> {
    match value.get("completion") {
        None | Some(Value::Null) => Ok(PipelineCompletion::Strict),
        Some(Value::String(mode)) if mode == "strict" => Ok(PipelineCompletion::Strict),
        Some(Value::String(mode)) if mode == "consumer" => Ok(PipelineCompletion::Consumer),
        _ => Err("completion must be strict or consumer".to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PipelineStagePlan {
    index: usize,
    program: PathBuf,
    args: Vec<OsString>,
    cwd: Option<PathBuf>,
    environment: Vec<(OsString, OsString)>,
    /// This stage's own immutable cap as an absolute native instant; `None`
    /// inherits the graph bound.
    deadline_native_ms: Option<u64>,
}

struct SpawnPipelineParams {
    request: String,
    operation: String,
    reservation: String,
    deadline_ms: u64,
    stdin: PipelineStdinMode,
    stages: Vec<PipelineStagePlan>,
    completion: PipelineCompletion,
}

struct PipelineReservation {
    operation: String,
    stdin_mode: PipelineStdinMode,
    stages: Vec<ReservedStage>,
    completion: PipelineCompletion,
}

/// Reaped facts retained for the later publication pass. A reaped exit is
/// never dropped with the iterator that observed it.
#[derive(Debug, Default)]
struct StageFacts {
    exits: Vec<Option<ExitFact>>,
    /// When each exit was observed. The stage-exit frame, the graph exit and
    /// the terminal record all publish this one value: the broker refuses a
    /// record that restamps a retained exit.
    at: Vec<u64>,
    lost: Vec<bool>,
}

impl StageFacts {
    fn new(count: usize) -> Self {
        Self {
            exits: vec![None; count],
            at: vec![0; count],
            lost: vec![false; count],
        }
    }

    fn record(&mut self, index: usize, fact: ExitFact) {
        if let Some(slot) = self.exits.get_mut(index) {
            *slot = Some(fact);
            self.at[index] = monotonic_millis().unwrap_or(0);
        }
    }

    fn at(&self, index: usize) -> u64 {
        self.at.get(index).copied().unwrap_or(0)
    }

    /// Every stage has an observed exit; a lost stage never completes a graph.
    fn complete(&self) -> bool {
        self.exits.iter().all(Option::is_some)
    }

    fn mark_lost(&mut self, index: usize) {
        if let Some(slot) = self.lost.get_mut(index) {
            *slot = true;
        }
    }

    fn exit(&self, index: usize) -> Option<ExitFact> {
        self.exits.get(index).copied().flatten()
    }
}

/// One consumer edge's published facts. The payloads are retained verbatim so a
/// replay and the terminal snapshot can never restamp an observation.
#[derive(Default)]
struct ConsumerEdgeState {
    eof: Option<Value>,
    closure: Option<Value>,
    settlement: Option<Value>,
}

/// One committed retirement decision.
struct ConsumerDecision {
    sequence: u64,
    cut: usize,
    at: u64,
    targets: Vec<(usize, &'static str)>,
}

/// The last published stop revision for one targeted stage.
struct ConsumerStopState {
    decision_sequence: u64,
    revision: u64,
    status: &'static str,
    payload: Value,
}

/// Consumer-only graph state: relay facts, committed retirements and stops.
struct ConsumerState {
    edges: Vec<ConsumerEdgeState>,
    decisions: Vec<ConsumerDecision>,
    retirements: Vec<Value>,
    stops: Vec<Option<ConsumerStopState>>,
    next_sequence: u64,
    last_cut: usize,
    targeted: Vec<bool>,
    /// The earliest cut whose consumer exited zero while its edge proof was
    /// still in flight, and when it was first observed.
    pending_cut: Option<(usize, u64)>,
}

impl ConsumerState {
    fn new(stages: usize) -> Self {
        Self {
            edges: (0..stages.saturating_sub(1))
                .map(|_| ConsumerEdgeState::default())
                .collect(),
            decisions: Vec::new(),
            retirements: Vec::new(),
            stops: (0..stages).map(|_| None).collect(),
            next_sequence: 1,
            last_cut: 0,
            targeted: (0..stages).map(|_| false).collect(),
            pending_cut: None,
        }
    }

    fn settled(&self) -> bool {
        self.edges.iter().all(|edge| edge.settlement.is_some())
    }

    fn stops_complete(&self) -> bool {
        self.decisions.iter().all(|decision| {
            decision.targets.iter().all(|(stage, _)| {
                self.stops
                    .get(*stage)
                    .and_then(Option::as_ref)
                    .is_some_and(|stop| stop.status == "completed")
            })
        })
    }

    fn snapshot(&self) -> Value {
        let compact =
            |slots: &[Option<Value>]| Value::Array(slots.iter().flatten().cloned().collect());
        let eofs: Vec<Option<Value>> = self.edges.iter().map(|edge| edge.eof.clone()).collect();
        let closures: Vec<Option<Value>> =
            self.edges.iter().map(|edge| edge.closure.clone()).collect();
        let settlements: Vec<Option<Value>> = self
            .edges
            .iter()
            .map(|edge| edge.settlement.clone())
            .collect();
        let stops: Vec<Value> = self
            .stops
            .iter()
            .flatten()
            .map(|stop| stop.payload.clone())
            .collect();
        json!({
            "producerEofs": compact(&eofs),
            "closures": compact(&closures),
            "settlements": compact(&settlements),
            "retirements": self.retirements.clone(),
            "stops": stops,
        })
    }

    fn stop(&self, stage: usize) -> Option<&ConsumerStopState> {
        self.stops.get(stage).and_then(Option::as_ref)
    }

    /// A stage this consumer retired whose stop is proved complete: its proved
    /// exit is explained by the retirement, never by an ordinary failure.
    fn managed_exit(&self, stage: usize) -> bool {
        self.targeted.get(stage).copied().unwrap_or(false)
            && self
                .stop(stage)
                .is_some_and(|stop| stop.status == "completed")
    }
}

/// One producer EOF fact.
fn producer_eof_payload(epoch: u64, operation: &str, edge: usize, eof: &RelayEof) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "producer-eof",
        "operationId": operation,
        "atNativeMs": eof.at_native_ms,
        "edgeIndex": edge,
        "readPrefix": eof.read_prefix,
        "retainedBytes": eof.retained_bytes,
    })
}

/// One consumer closure fact: the write was refused at this exact prefix.
fn consumer_closure_payload(
    epoch: u64,
    operation: &str,
    edge: usize,
    closed: &RelayClosed,
) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "consumer-closure",
        "operationId": operation,
        "atNativeMs": closed.at_native_ms,
        "edgeIndex": edge,
        "closure": match closed.closure {
            RelayClosure::WriteRefused => "write-refused",
        },
        "readPrefix": closed.read_prefix,
        "writtenPrefix": closed.written_prefix,
    })
}

/// One relay settlement fact with its exact discarded suffix. The instant is the
/// publication instant, as the Windows worker stamps it: the broker dates a
/// retirement decision against this fact, and the decision is chosen only after
/// the settlement exists.
fn relay_settlement_payload(
    epoch: u64,
    operation: &str,
    edge: usize,
    settled: &RelaySettled,
    published_at: u64,
) -> Value {
    let error = settled
        .error
        .as_ref()
        .map(|error| {
            json!({
                "code": "NATIVE_ERROR",
                "phase": "running",
                "message": error.message(),
                "retryable": false,
                "nativeCode": error.code(),
            })
        })
        .unwrap_or(Value::Null);
    json!({
        "v": 1, "epoch": epoch, "kind": "relay-settlement",
        "operationId": operation,
        "atNativeMs": published_at,
        "edgeIndex": edge,
        "state": if settled.error.is_some() { "failed" } else { "settled" },
        "readPrefix": settled.read_prefix,
        "writtenPrefix": settled.written_prefix,
        "retainedBytes": 0,
        "discarded": settled.discarded.iter().map(|range| json!({
            "from": range.from,
            "to": range.to,
        })).collect::<Vec<_>>(),
        "error": error,
    })
}

/// One committed retirement decision.
#[allow(clippy::too_many_arguments)]
fn retirement_payload(
    epoch: u64,
    operation: &str,
    sequence: u64,
    cut: usize,
    at_native_ms: u64,
    consumer_exit_at: u64,
    targets: &[(usize, &'static str)],
) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "retirement",
        "operationId": operation,
        "atNativeMs": at_native_ms,
        "sequence": sequence,
        "cutConsumerStageIndex": cut,
        "edgeIndex": cut.saturating_sub(1),
        "reason": "consumer-success",
        "affectedPrefix": (0..cut).collect::<Vec<_>>(),
        "targets": targets.iter().map(|(stage, root)| json!({
            "stageIndex": stage,
            "root": root,
        })).collect::<Vec<_>>(),
        "consumerExit": {
            "exitCode": 0,
            "atNativeMs": consumer_exit_at,
            "certainty": "proved",
        },
    })
}

/// One retirement-stop revision. `error` is null for requested/completed.
#[allow(clippy::too_many_arguments)]
fn retirement_stop_payload(
    epoch: u64,
    operation: &str,
    sequence: u64,
    stage: usize,
    revision: u64,
    status: &'static str,
    error: Value,
    at_native_ms: u64,
) -> Value {
    json!({
        "v": 1, "epoch": epoch, "kind": "retirement-stop",
        "operationId": operation,
        "atNativeMs": at_native_ms,
        "decisionSequence": sequence,
        "stageIndex": stage,
        "scope": "stage-job",
        "method": "terminate-job",
        "revision": revision,
        "status": status,
        "error": error,
    })
}

struct RunningPipeline {
    operation: String,
    stages: Vec<ReservedStage>,
    stdin_mode: PipelineStdinMode,
    stdin_number: Option<u64>,
    stdin_accepted: u64,
    stdin_written: u64,
    stdin_chunk: Option<Vec<u8>>,
    /// The pending graph-stdin close: its request id and final offset. It is
    /// persisted here until the written and settled state matches the fence,
    /// exactly as the byte lane holds its own close.
    stdin_close: Option<(String, u64)>,
    /// True once the close was applied: the writer is dropped and no further
    /// DATA may be accepted.
    stdin_done: bool,
    /// The exact discarded suffix when a write failure made accepted input
    /// unwritable: (written, accepted) at the failure. It is reported under
    /// the close-ack rather than pretending a successful drain.
    stdin_write_failed: bool,
    /// Exposed streams whose reads failed natively. A fault is never an EOF:
    /// the framed prefix stands, the tail is uncertain, and the terminal
    /// record must never claim complete output for the graph.
    stream_failures: Vec<PipelineStream>,
    /// The reconciled fence outcome, retained after the close itself is
    /// cleared: (final offset, applied, accepted, written). A close retry is
    /// answered from it exactly.
    fence_outcome: Option<(u64, bool, u64, u64)>,
    facts: StageFacts,
    terminated: bool,
    cancelled: bool,
    /// The graph deadline ended the graph. It is retained, so every later
    /// stage row and the terminal record name the deadline, not only the one
    /// advance that observed it.
    timed_out: bool,
    terminal_sent: bool,
    /// Consumer-only policy state; absent for a strict graph.
    consumer: Option<ConsumerState>,
    /// The graph creation return the first-byte interval is measured from.
    spawn_returned_at: u64,
    /// One fact per operation, from whichever exposed output produced a byte.
    first_byte_sent: bool,
    pipeline: Pipeline,
}

/// Allocates `2n + (n-1) + pipe` unique stream numbers from `next`.
fn allocate_pipeline_streams(
    modes: &[PipelineStdinMode],
    next: &mut u64,
) -> std::result::Result<(Vec<ReservedStage>, Option<u64>), String> {
    if modes.is_empty() || modes.len() > 16 {
        return Err("a graph needs between 1 and 16 stages".to_string());
    }
    let take = |next: &mut u64| -> std::result::Result<u64, String> {
        if *next >= 9_007_199_254_740_991 {
            return Err("stream numbers are exhausted".to_string());
        }
        let number = *next;
        *next += 1;
        Ok(number)
    };
    let mut stdin = None;
    if matches!(modes[0], PipelineStdinMode::Pipe) {
        stdin = Some(take(next)?);
    }
    let mut stages = Vec::with_capacity(modes.len());
    for index in 0..modes.len() {
        let stage_stdin = if index == 0 { stdin } else { Some(take(next)?) };
        let stdout = take(next)?;
        let stderr = take(next)?;
        stages.push(ReservedStage {
            stdin: stage_stdin,
            stdout,
            stderr,
        });
    }
    Ok((stages, stdin))
}

fn validated_id(value: Option<&Value>, what: &str) -> Result<String, String> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(format!("{what} is required"));
    };
    if text.is_empty() || text.len() > OPERATION_ID_MAX {
        return Err(format!("{what} is out of bounds"));
    }
    Ok(text.to_string())
}

fn bounded_text(value: Option<&Value>, what: &str, max: usize) -> Result<String, String> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(format!("{what} is required"));
    };
    if text.is_empty() || text.len() > max || text.contains('\0') {
        return Err(format!("{what} is out of bounds"));
    }
    Ok(text.to_string())
}

/// A reservation id as the broker sends it: the safe integer the reserve
/// acknowledgement handed out, or its canonical decimal string. Kept as that
/// decimal text, the key of the reservation table.
fn reservation_id(value: Option<&Value>) -> Result<String, String> {
    let number = match value {
        Some(Value::Number(number)) => number.as_u64(),
        Some(Value::String(text))
            if !text.is_empty()
                && text.len() <= 16
                && text.bytes().all(|byte| byte.is_ascii_digit())
                && (text == "0" || !text.starts_with('0')) =>
        {
            text.parse::<u64>().ok()
        }
        None | Some(Value::Null) => return Err("reservationId is required".to_string()),
        _ => None,
    };
    match number {
        Some(number) if number > 0 && number <= 9_007_199_254_740_991 => Ok(number.to_string()),
        _ => Err("reservationId is out of bounds".to_string()),
    }
}

/// The wire form of a reservation id: the number the reserve acknowledgement
/// sent, as the Windows service answers it.
fn reservation_json(reservation: &str) -> Value {
    reservation
        .parse::<u64>()
        .map_or_else(|_| json!(reservation), |number| json!(number))
}

fn optional_count(value: Option<&Value>, what: &str) -> Result<Option<u64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{what} must be an exact count")),
    }
}

enum EndpointParse {
    Target(EndpointTarget),
    Refused {
        code: &'static str,
        message: &'static str,
    },
}

fn parse_endpoint(value: &Value) -> Result<EndpointParse, String> {
    let endpoint = value.get("endpoint").ok_or("endpoint is required")?;
    match endpoint.get("kind").and_then(Value::as_str).unwrap_or("") {
        "local" => Ok(EndpointParse::Target(EndpointTarget::Local(bounded_text(
            endpoint.get("name"),
            "endpoint.name",
            200,
        )?))),
        "unix-socket" => Ok(EndpointParse::Target(EndpointTarget::Socket(
            PathBuf::from(bounded_text(endpoint.get("path"), "endpoint.path", 1024)?),
        ))),
        "fifo" => {
            let path = PathBuf::from(bounded_text(endpoint.get("path"), "endpoint.path", 1024)?);
            let read = match endpoint.get("direction").and_then(Value::as_str) {
                Some("read") => true,
                Some("write") => false,
                Some(_) => return Err("fifo direction must be read or write".to_string()),
                None => return Err("fifo direction is required".to_string()),
            };
            Ok(EndpointParse::Target(EndpointTarget::Fifo { path, read }))
        }
        "windows-pipe" => Ok(EndpointParse::Refused {
            code: "ENDPOINT_UNSUPPORTED",
            message: "windows-pipe targets are not supported on this worker",
        }),
        _ => Ok(EndpointParse::Refused {
            code: "ENDPOINT_UNSUPPORTED",
            message: "only local, unix-socket and fifo targets are supported on this worker",
        }),
    }
}

fn plan_control(payload: &[u8]) -> Result<ControlPlan, String> {
    let value: Value =
        serde_json::from_slice(payload).map_err(|error| format!("unparsable payload: {error}"))?;
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .ok_or("kind is required")?;
    match kind {
        // A byte spawn consumes its reservation; a spawn without one is refused
        // as a `spawn-ack`, as the Windows service refuses it.
        "spawn" => Ok(ControlPlan::SpawnByte(value)),
        "endpoint-open" => Ok(ControlPlan::EndpointOpen(value)),
        "extend-deadline" => Ok(ControlPlan::ExtendDeadline(value)),
        "terminal-interrupt" => Ok(ControlPlan::TerminalInterrupt(value)),
        "endpoint-release" => Ok(ControlPlan::EndpointRelease(value)),
        // The broker's acknowledgements of an OPEN or a CLOSE answer frames this
        // worker sent; nothing in them asks for work, as on Windows.
        "open-ack" => Ok(ControlPlan::OpenAck {
            stream: optional_count(value.get("streamNumber"), "streamNumber")?.unwrap_or(0),
        }),
        "close-ack" => Ok(ControlPlan::Noted),
        "cleanup-query" => Ok(ControlPlan::Cleanup {
            operation: validated_id(value.get("operationId"), "operationId")?,
        }),
        "cancel" => Ok(ControlPlan::Cancel {
            operation: validated_id(value.get("operationId"), "operationId")?,
        }),
        "release" => Ok(ControlPlan::Release {
            operation: validated_id(value.get("operationId"), "operationId")?,
            request: validated_id(value.get("requestId"), "requestId")?,
        }),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "reserve" if value.get("terminal").is_some() => {
            Ok(ControlPlan::ReserveTerminal(unix_terminal::plan(&value)))
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "spawn-terminal" => Ok(ControlPlan::SpawnTerminal(unix_terminal::spawn_command(
            &value,
        ))),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "output-ack" => Ok(ControlPlan::TerminalAck {
            stream: optional_count(value.get("streamNumber"), "streamNumber")?.unwrap_or(0),
            accepted: optional_count(value.get("acceptedBytes"), "acceptedBytes")?.unwrap_or(0),
        }),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "terminal-close" => Ok(ControlPlan::TerminalClose(value.clone())),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "terminal-resize" => Ok(ControlPlan::TerminalResize(value.clone())),
        "reserve" if value.get("graph").is_some() => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let operation = validated_id(value.get("operationId"), "operationId")?;
            let completion = parse_completion(&value)?;
            let graph = value.get("graph").ok_or("graph is required")?;
            if graph.get("kind").and_then(Value::as_str) != Some("pipeline") {
                return Err("only a pipeline graph is supported".to_string());
            }
            let rows = graph
                .get("stages")
                .and_then(Value::as_array)
                .ok_or("graph.stages is required")?;
            let mut stages = Vec::with_capacity(rows.len());
            for (position, row) in rows.iter().enumerate() {
                if row.get("index").and_then(Value::as_u64) != Some(position as u64) {
                    return Err("stage indices must be contiguous from zero".to_string());
                }
                let mode = match row.get("stdin").and_then(Value::as_str) {
                    Some("closed") => PipelineStdinMode::Closed,
                    Some("pipe") => PipelineStdinMode::Pipe,
                    Some("file") => PipelineStdinMode::File(PathBuf::new()),
                    _ => return Err("a reserved stage needs a stdin mode".to_string()),
                };
                if position > 0 && mode != PipelineStdinMode::Pipe {
                    return Err("stages after the first must use a pipe stdin".to_string());
                }
                stages.push(mode);
            }
            Ok(ControlPlan::ReservePipeline {
                request,
                operation,
                stages,
                completion,
            })
        }
        // A plain byte reserve: neither a terminal nor a graph.
        "reserve" => Ok(ControlPlan::ReserveByte(value)),
        "spawn-pipeline" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let operation = validated_id(value.get("operationId"), "operationId")?;
            let reservation = reservation_id(value.get("reservationId"))?;
            let deadline_ms = optional_count(value.get("deadlineNativeMs"), "deadlineNativeMs")?
                .ok_or("deadlineNativeMs is required")?;
            if deadline_ms == 0 || deadline_ms > 9_007_199_254_740_991 {
                return Err("deadlineNativeMs is out of bounds".to_string());
            }
            let completion = parse_completion(&value)?;
            let stdin = match value.get("stdin").and_then(|stdin| stdin.get("mode")) {
                Some(Value::String(mode)) if mode == "closed" => PipelineStdinMode::Closed,
                Some(Value::String(mode)) if mode == "pipe" => PipelineStdinMode::Pipe,
                Some(Value::String(mode)) if mode == "file" => {
                    PipelineStdinMode::File(PathBuf::from(bounded_text(
                        value.get("stdin").and_then(|stdin| stdin.get("path")),
                        "stdin.path",
                        4096,
                    )?))
                }
                _ => return Err("stdin.mode is required".to_string()),
            };
            let rows = value
                .get("stages")
                .and_then(Value::as_array)
                .ok_or("stages is required")?;
            let mut stages = Vec::with_capacity(rows.len());
            for (position, row) in rows.iter().enumerate() {
                if row.get("index").and_then(Value::as_u64) != Some(position as u64) {
                    return Err("stage indices must be contiguous from zero".to_string());
                }
                let program = PathBuf::from(bounded_text(
                    row.get("executable"),
                    "stage.executable",
                    4096,
                )?);
                let args = match row.get("argv") {
                    None => Vec::new(),
                    Some(Value::Array(items)) => items
                        .iter()
                        .map(|item| {
                            item.as_str()
                                .filter(|text| text.len() <= 32_768 && !text.contains('\0'))
                                .map(OsString::from)
                                .ok_or_else(|| "argv must hold bounded strings".to_string())
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    Some(_) => return Err("argv must be an array".to_string()),
                };
                let cwd = row.get("cwd").and_then(Value::as_str).map(PathBuf::from);
                let environment = match row.get("env") {
                    None => Vec::new(),
                    Some(Value::Object(entries)) => {
                        let mut pairs = Vec::with_capacity(entries.len());
                        for (key, entry) in entries {
                            let Some(text) = entry.as_str() else {
                                return Err("env values must be strings".to_string());
                            };
                            if key.is_empty() || key.contains('\0') || text.contains('\0') {
                                return Err("env entries must be bounded strings".to_string());
                            }
                            pairs.push((OsString::from(key), OsString::from(text)));
                        }
                        pairs
                    }
                    Some(_) => return Err("env must be an object".to_string()),
                };
                let deadline_native_ms =
                    optional_count(row.get("deadlineNativeMs"), "stage.deadlineNativeMs")?;
                if deadline_native_ms
                    .is_some_and(|cap| cap == 0 || cap > deadline_ms || cap > 9_007_199_254_740_991)
                {
                    return Err(
                        "a stage deadline must be positive and no later than the initial graph deadline"
                            .to_string(),
                    );
                }
                stages.push(PipelineStagePlan {
                    index: position,
                    program,
                    args,
                    cwd,
                    environment,
                    deadline_native_ms,
                });
            }
            Ok(ControlPlan::SpawnPipeline {
                request,
                operation,
                reservation,
                deadline_ms,
                stdin,
                stages,
                completion,
            })
        }
        "pipe-listen" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let listener = bounded_text(value.get("listenerId"), "listenerId", 256)?;
            let max_connections =
                optional_count(value.get("maxConnections"), "maxConnections")?.unwrap_or(16);
            if max_connections == 0 || max_connections > 254 {
                return Err("maxConnections must be between 1 and 254".to_string());
            }
            match parse_endpoint(&value)? {
                EndpointParse::Target(target) => Ok(ControlPlan::PipeListen(PipeListenPlan {
                    request,
                    endpoint,
                    listener,
                    max_connections: max_connections as u32,
                    deadline_ms: optional_count(value.get("deadlineNativeMs"), "deadlineNativeMs")?,
                    target,
                })),
                EndpointParse::Refused { code, message } => Ok(ControlPlan::PipeRefused {
                    kind: "pipe-listen",
                    request,
                    endpoint,
                    code: code.to_string(),
                    message: message.to_string(),
                }),
            }
        }
        "pipe-accept" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let listener = bounded_text(value.get("listenerId"), "listenerId", 256)?;
            let deadline_ms = optional_count(value.get("deadlineNativeMs"), "deadlineNativeMs")?
                .ok_or("deadlineNativeMs is required")?;
            Ok(ControlPlan::PipeAccept(PipeWaitPlan {
                request,
                endpoint,
                listener: Some(listener),
                deadline_ms,
                target: None,
            }))
        }
        "pipe-connect" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let deadline_ms = optional_count(value.get("deadlineNativeMs"), "deadlineNativeMs")?
                .ok_or("deadlineNativeMs is required")?;
            match parse_endpoint(&value)? {
                EndpointParse::Target(target) => Ok(ControlPlan::PipeConnect(PipeWaitPlan {
                    request,
                    endpoint,
                    listener: None,
                    deadline_ms,
                    target: Some(target),
                })),
                EndpointParse::Refused { code, message } => Ok(ControlPlan::PipeRefused {
                    kind: "pipe-connect",
                    request,
                    endpoint,
                    code: code.to_string(),
                    message: message.to_string(),
                }),
            }
        }
        "pipe-connection-close" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let direction = match value.get("direction").and_then(Value::as_str) {
                None => None,
                Some("in") => Some(Direction::In),
                Some("out") => Some(Direction::Out),
                Some(_) => return Err("direction must be in or out".to_string()),
            };
            Ok(ControlPlan::PipeConnectionClose(PipeClosePlan {
                request,
                endpoint,
                stream_number: optional_count(value.get("streamNumber"), "streamNumber")?,
                direction,
                final_offset_in: optional_count(value.get("finalOffsetIn"), "finalOffsetIn")?,
                drain_deadline: optional_count(
                    value.get("drainDeadlineNativeMs"),
                    "drainDeadlineNativeMs",
                )?,
            }))
        }
        "pipe-listener-close" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let listener = bounded_text(value.get("listenerId"), "listenerId", 256)?;
            Ok(ControlPlan::PipeListenerClose(PipeListenerClosePlan {
                request,
                endpoint,
                listener,
            }))
        }
        "pipe-cancel" => {
            let request = bounded_text(value.get("requestId"), "requestId", 256)?;
            let endpoint = bounded_text(value.get("endpointId"), "endpointId", 256)?;
            let target = bounded_text(value.get("targetRequestId"), "targetRequestId", 256)?;
            Ok(ControlPlan::PipeCancel {
                request,
                endpoint,
                target,
            })
        }
        other => Ok(ControlPlan::Unsupported {
            kind: other.to_string(),
        }),
    }
}

/// The three cleanup leaves a group observation can prove.
///
/// An empty process group is not, by itself, proof that nothing it launched is
/// still running: a descendant that called `setsid` left the group and survives
/// the emptiness check. Only a settled census turns emptiness into proof.
fn cleanup_verdict(
    atomic: bool,
    empty: bool,
    descendants_settled: bool,
) -> (&'static str, &'static str, &'static str) {
    if empty && descendants_settled {
        return ("proved", "empty", "complete");
    }
    (
        "uncertain",
        if atomic && !empty {
            "active"
        } else {
            "unknown"
        },
        "pending",
    )
}

/// The cleanup facts of the running graph, when it owns `operation`.
fn pipeline_cleanup(pipe: &PipeState, operation: &str) -> Option<Value> {
    let running = pipe
        .running_pipeline
        .as_ref()
        .filter(|running| running.operation == operation)?;
    let (atomic, empty) = running.pipeline.graph_cleanup();
    // The census is the one observation that can see a descendant which left
    // the group, so it is only worth taking once the group itself looks empty.
    let escaped = empty && !descendants_facts(&running.pipeline).1;
    let (certainty, job_emptiness, finalization) = cleanup_verdict(atomic, empty, !escaped);
    Some(json!({
        "scope": if atomic { "cgroup" } else { "process-group" },
        "certainty": certainty,
        "jobEmptiness": job_emptiness,
        "pendingIo": "none",
        "finalization": finalization,
        "termination": if running.terminated { "requested" } else { "not-requested" },
    }))
}

/// The error a closed broker connection ends the serve loop with.
const TRANSPORT_CLOSED: &str = "transport peer closed";
/// How long worker shutdown waits for terminated operations to exit.
const SHUTDOWN_WAIT_MS: u64 = 2_000;

/// Worker shutdown: every operation still live is terminated and its exit is
/// awaited up to one bound. True only when each launched scope is observed
/// empty; anything unobserved leaves the worker's exit uncertain.
fn settle_operations(pipe: &mut PipeState) -> bool {
    let deadline = deadline_after(SHUTDOWN_WAIT_MS).unwrap_or(0);
    let mut settled = pipe.bytes.shutdown(deadline);
    if let Some(mut graph) = pipe.running_pipeline.take() {
        let _ = graph.pipeline.terminate();
        loop {
            match graph.pipeline.advance() {
                Ok(step) if step.finished => break,
                Ok(_) => {}
                Err(_) => break,
            }
            if monotonic_millis().map_or(true, |now| now >= deadline) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        settled &= graph.pipeline.graph_cleanup().1;
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        settled &= pipe.terminal.shutdown(deadline);
    }
    settled
}

fn run_body(wire: &mut Wire, config: &Config) -> Result<(), String> {
    let epoch = config.incarnation_epoch;
    let (delegation, degraded) = Delegation::probe(config.outer_scope);
    let hello = hello_payload(
        config,
        delegation.cleanup_kind(),
        degraded.as_deref(),
        TERMINAL_SERVED,
    )?;
    let header = hello_header(epoch, &hello);
    wire.send(ChannelSide::Control, &header, &hello)?;
    wire.send(ChannelSide::Data, &header, &hello)?;

    let mut pipe = PipeState::new(
        private_endpoint_directory().map_err(|error| error.to_string()),
        config.worker_incarnation.clone(),
        (
            config.host_id.clone(),
            config.broker_instance.clone(),
            config.session_id.clone(),
            config.generation,
        ),
    );

    // The serve loop's locals outlive it: whatever ends the loop, every live
    // operation is settled before the worker exits.
    let served = (|| -> Result<(), String> {
        loop {
            // Serve endpoint work before waiting on control.
            pipe.step(wire, epoch)?;
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            pipe.step_terminal(wire, epoch)?;
            // The lifeline check and the control wait each get their own bound: a
            // shared one is spent entirely by the lifeline wait, which then leaves
            // the control socket unread for as long as the broker stays alive.
            let lifeline_deadline = deadline_after(1).map_err(|error| error.to_string())?;
            if wire
                .lifeline
                .broker_gone(lifeline_deadline)
                .map_err(|error| error.to_string())?
            {
                return Ok(());
            }
            // While a graph or a byte operation is live, wake often enough to
            // read its kqueue fork notices and exits before a descendant can
            // leave the group; an idle worker sleeps longer.
            let running = pipe.bytes.is_running()
                || pipe
                    .running_pipeline
                    .as_ref()
                    .is_some_and(|graph| !graph.terminal_sent);
            let wait_ms = if running { 2 } else { 20 };
            let deadline = deadline_after(wait_ms).map_err(|error| error.to_string())?;
            let Some((header, payload)) = wire.poll_frame(ChannelSide::Control, deadline)? else {
                continue;
            };
            // The receipt instant a native-dispatch interval starts at: the
            // control read that delivered this command has just returned.
            let received_at = monotonic_millis().map_err(|error| error.to_string())?;
            // The control frame contract of the Windows reader (main.rs
            // `dispatch`): a stale epoch ends the connection, DATA never travels
            // here, and a malformed payload is that one frame's failure, named
            // by its stream, never the connection's.
            if header.incarnation_epoch != epoch {
                return Err("stale incarnation epoch".to_string());
            }
            if header.frame_type == frame_type::DATA {
                send_stream_error(
                    wire,
                    epoch,
                    "PROTOCOL_VIOLATION",
                    "DATA must travel on the data connection",
                    Some(header.stream_number),
                )?;
                return Err("DATA is not allowed on the control connection".to_string());
            }
            let parsed = match serde_json::from_slice::<Value>(&payload) {
                Ok(value) => value,
                Err(error) => {
                    send_stream_error(
                        wire,
                        epoch,
                        "PROTOCOL_VIOLATION",
                        &format!("the frame payload is not valid JSON: {error}"),
                        (header.stream_number != 0).then_some(header.stream_number),
                    )?;
                    continue;
                }
            };
            match header.frame_type {
                frame_type::CREDIT
                | frame_type::CLOSE
                | frame_type::STATUS
                | frame_type::CANCEL
                | frame_type::ERROR => {}
                // A drain request carries nothing this worker must answer.
                frame_type::DRAIN => continue,
                other => {
                    send_error(
                        wire,
                        epoch,
                        "PROTOCOL_VIOLATION",
                        &format!("unexpected control frame type {other}"),
                    )?;
                    return Err(format!("unexpected control frame type {other}"));
                }
            }
            if header.frame_type == frame_type::CREDIT {
                pipe.grant(&payload)?;
                continue;
            }
            if header.frame_type == frame_type::CLOSE {
                if let Ok(value) = serde_json::from_slice::<Value>(&payload) {
                    // A byte stdin close is acknowledged once it is applied.
                    if pipe.bytes.close_stdin(&value) {
                        continue;
                    }
                    let number = value.get("streamNumber").and_then(Value::as_u64);
                    let is_stdin = pipe
                        .running_pipeline
                        .as_ref()
                        .is_some_and(|running| number == running.stdin_number);
                    if is_stdin {
                        // The close is persisted, not forced: in-flight DATA inside
                        // the fence may still arrive, and the ack is owed only once
                        // the accepted and written counters reconcile to it. The
                        // step's apply-close both applies it and acknowledges.
                        if let Some(running) = pipe.running_pipeline.as_mut() {
                            let request = value
                                .get("requestId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let final_offset = value
                                .get("finalOffset")
                                .and_then(Value::as_u64)
                                .unwrap_or(running.stdin_accepted);
                            if final_offset < running.stdin_accepted {
                                // The fence is behind bytes already accepted:
                                // it can never reconcile, so it is refused
                                // rather than applied to a lie.
                                let refusal = json!({
                                    "v": 1, "epoch": epoch, "kind": "error",
                                    "code": "STREAM_OFFSET_MISMATCH",
                                    "message": "close final offset is behind accepted bytes",
                                    "streamNumber": running.stdin_number,
                                });
                                send_control(wire, epoch, &refusal)?;
                            } else if running.stdin_close.is_none() && !running.stdin_done {
                                running.stdin_close = Some((request, final_offset));
                            } else if running.stdin_done {
                                // A retry after the fence: the retained outcome
                                // answers it exactly, rather than vanishing
                                // silently and leaving the broker retransmitting.
                                if let Some((offset, applied, accepted, written)) =
                                    running.fence_outcome
                                {
                                    if offset == final_offset {
                                        let mut ack = json!({
                                            "v": 1, "epoch": epoch, "kind": "close-ack",
                                            "operationId": running.operation,
                                            "streamNumber": running.stdin_number,
                                            "direction": "in",
                                            "finalOffset": final_offset,
                                            "acceptedBytes": accepted,
                                            "writtenBytes": written,
                                        });
                                        ack["requestId"] = json!(request);
                                        if applied {
                                            ack["fence"] = json!("applied");
                                        } else {
                                            ack["fence"] = json!("failed");
                                            ack["discarded"] = json!([{
                                                "start": written,
                                                "end": accepted,
                                            }]);
                                        }
                                        send_control(wire, epoch, &ack)?;
                                    } else {
                                        // A mismatched retry is the established
                                        // conflict, answered â€” never swallowed.
                                        send_control(
                                            wire,
                                            epoch,
                                            &json!({
                                                "v": 1, "epoch": epoch, "kind": "error",
                                                "code": "STREAM_OFFSET_MISMATCH",
                                                "message": "close final offset conflicts with the settled fence",
                                                "streamNumber": running.stdin_number,
                                            }),
                                        )?;
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    if let Some(ack) = pipe.close_terminal_stdin(epoch, &value) {
                        send_control(wire, epoch, &ack)?;
                    }
                }
                continue;
            }
            // A broker ERROR ends the operation it names, as on Windows; one
            // that names none asks nothing of this worker.
            let planned = if header.frame_type == frame_type::ERROR {
                match parsed.get("operationId").and_then(Value::as_str) {
                    Some(operation) => Ok(ControlPlan::Cancel {
                        operation: operation.to_string(),
                    }),
                    None => continue,
                }
            } else {
                plan_control(&payload)
            };
            let plan = match planned {
                Ok(plan) => plan,
                Err(message) => {
                    send_error(wire, epoch, "PROTOCOL_VIOLATION", &message)?;
                    continue;
                }
            };
            match plan {
                ControlPlan::Cleanup { operation } => {
                    if let Some((cleanup, descendants)) =
                        pipe.bytes.cleanup_with_descendants(&operation)
                    {
                        let payload = json!({
                            "v": 1, "epoch": epoch, "kind": "cleanup",
                            "operationId": &operation, "cleanup": cleanup,
                            "descendants": descendants,
                        });
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    if let Some(payload) = pipe.cleanup_terminal(epoch, &operation) {
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    // The graph answers its own facts; an operation this worker
                    // does not own is answered as not found, never invented.
                    let payload = match pipeline_cleanup(&pipe, &operation) {
                        Some(cleanup) => json!({
                            "v": 1, "epoch": epoch, "kind": "cleanup",
                            "operationId": &operation, "cleanup": cleanup,
                        }),
                        None => json!({
                            "v": 1, "epoch": epoch, "kind": "cleanup",
                            "operationId": &operation, "found": false, "cleanup": Value::Null,
                        }),
                    };
                    send_control(wire, epoch, &payload)?;
                }
                ControlPlan::Cancel { operation } => {
                    if let Some(payload) = pipe.bytes.cancel(&operation, epoch) {
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    if let Some(payload) = pipe.cancel_terminal(epoch, &operation) {
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    let pipeline_owned = pipe
                        .running_pipeline
                        .as_ref()
                        .is_some_and(|running| running.operation == operation);
                    if pipeline_owned {
                        if let Some(running) = pipe.running_pipeline.as_mut() {
                            running.terminated = true;
                            running.cancelled = true;
                            let _ = running.pipeline.terminate();
                        }
                        let payload = json!({
                            "v": 1, "epoch": epoch, "kind": "cancelled",
                            "operationId": operation, "termination": "requested",
                            "certainty": "uncertain",
                        });
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    let payload = json!({
                        "v": 1,
                        "epoch": epoch,
                        "kind": "cancelled",
                        "operationId": operation,
                        "termination": "not-requested",
                        "certainty": "uncertain",
                    });
                    let bytes = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
                    let header = status_header(epoch, &bytes);
                    wire.send(ChannelSide::Control, &header, &bytes)?;
                }
                ControlPlan::Release { operation, request } => {
                    if let Some((cleanup, descendants)) = pipe.bytes.release(&operation) {
                        let payload = json!({
                            "v": 1, "epoch": epoch, "kind": "cleanup",
                            "requestId": request, "operationId": &operation,
                            "found": true, "cleanup": cleanup,
                            "descendants": descendants,
                        });
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    if let Some(payload) = pipe.release_terminal(epoch, &operation, &request) {
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    let pipeline_owned = pipe
                        .running_pipeline
                        .as_ref()
                        .is_some_and(|running| running.operation == operation);
                    if !pipeline_owned {
                        let payload = json!({
                            "v": 1,
                            "epoch": epoch,
                            "kind": "cleanup",
                            "requestId": request,
                            "operationId": &operation,
                            "found": false,
                            "cleanup": Value::Null,
                        });
                        send_control(wire, epoch, &payload)?;
                        continue;
                    }
                    pipe.pipeline_reservations
                        .retain(|_, reservation| reservation.operation != operation);
                    // A release answers the current facts and stays repeatable:
                    // termination is requested once, the exact graph is retained
                    // until its reaping and terminal publication are both proved
                    // (terminal_sent), and only then retired. While it remains
                    // owned the answer is the pending cleanup verdict.
                    // The retire decision reads the verdict as it stands;
                    // the answer's own verdict is computed after termination
                    // is requested, so its facts are never stale.
                    let finalization_complete = pipeline_cleanup(&pipe, &operation)
                        .as_ref()
                        .and_then(|value| value.get("finalization"))
                        .and_then(Value::as_str)
                        == Some("complete");
                    let mut retire = false;
                    if let Some(running) = pipe
                        .running_pipeline
                        .as_mut()
                        .filter(|running| running.operation == operation)
                    {
                        // Retirement waits for both proofs: the terminal record
                        // is published and the cleanup verdict is final. While
                        // either is pending the exact graph stays owned and the
                        // answer is the pending cleanup verdict.
                        retire = running.terminal_sent && finalization_complete;
                        if !running.terminated {
                            running.terminated = true;
                            let _ = running.pipeline.terminate();
                        }
                    }
                    let cleanup = pipeline_cleanup(&pipe, &operation);
                    if retire {
                        let _ = pipe.running_pipeline.take();
                    }
                    let payload = json!({
                        "v": 1,
                        "epoch": epoch,
                        "kind": "cleanup",
                        "requestId": request,
                        "operationId": &operation,
                        "found": true,
                        "cleanup": cleanup,
                    });
                    send_control(wire, epoch, &payload)?;
                }
                ControlPlan::ReservePipeline {
                    request,
                    operation,
                    stages,
                    completion,
                } => pipe.reserve_pipeline(request, operation, stages, completion, wire, epoch)?,
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                ControlPlan::ReserveTerminal(plan) => pipe.reserve_terminal(plan, wire, epoch)?,
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                ControlPlan::SpawnTerminal(command) => {
                    pipe.spawn_terminal(command, delegation.cleanup_kind().scope(), wire, epoch)?
                }
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                ControlPlan::TerminalAck { stream, accepted } => {
                    if !pipe.bytes.ack_output(stream, accepted) && !pipe.ack_endpoint(stream) {
                        pipe.ack_terminal(stream, accepted);
                    }
                }
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                ControlPlan::TerminalClose(value) => pipe.close_terminal(epoch, &value, wire)?,
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                ControlPlan::TerminalResize(value) => pipe.resize_terminal(epoch, &value, wire)?,
                ControlPlan::SpawnPipeline {
                    request,
                    operation,
                    reservation,
                    deadline_ms,
                    stdin,
                    stages,
                    completion,
                } => pipe.spawn_pipeline(
                    SpawnPipelineParams {
                        request,
                        operation,
                        reservation,
                        deadline_ms,
                        stdin,
                        stages,
                        completion,
                    },
                    &delegation,
                    wire,
                    epoch,
                )?,
                ControlPlan::PipeListen(plan) => pipe.listen(plan, wire, epoch)?,
                ControlPlan::PipeAccept(plan) => pipe.accept(plan, wire, epoch)?,
                ControlPlan::PipeConnect(plan) => pipe.connect(plan, wire, epoch)?,
                ControlPlan::PipeConnectionClose(plan) => {
                    pipe.connection_close(plan, wire, epoch)?
                }
                ControlPlan::PipeListenerClose(plan) => pipe.listener_close(plan, wire, epoch)?,
                ControlPlan::PipeCancel {
                    request,
                    endpoint,
                    target,
                } => pipe.cancel(&request, &endpoint, &target, wire, epoch)?,
                ControlPlan::PipeRefused {
                    kind,
                    request,
                    endpoint,
                    code,
                    message,
                } => {
                    let ack = pipe_failure(epoch, kind, &request, &endpoint, &code, &message);
                    send_control(wire, epoch, &ack)?;
                }
                ControlPlan::EndpointOpen(value) => pipe.endpoint_open(&value, wire, epoch)?,
                ControlPlan::TerminalInterrupt(value) => {
                    let ack = pipe.interrupt_terminal(&value, epoch);
                    send_control(wire, epoch, &ack)?;
                }
                ControlPlan::ExtendDeadline(value) => {
                    let ack = pipe.extend_deadline(&value, epoch)?;
                    send_control(wire, epoch, &ack)?;
                }
                ControlPlan::EndpointRelease(value) => {
                    let ack = match parse_endpoint_release(&value) {
                        Ok((request, endpoint)) => {
                            let released = pipe.endpoints.release(&request, &endpoint);
                            endpoint_release_ack(epoch, &value, released, None)
                        }
                        Err(error) => endpoint_release_ack(epoch, &value, false, Some(error)),
                    };
                    send_control(wire, epoch, &ack)?;
                }
                ControlPlan::Noted => {}
                ControlPlan::OpenAck { stream } => {
                    pipe.bytes.note_open(stream);
                }
                ControlPlan::ReserveByte(value) => {
                    let operation = value
                        .get("operationId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let busy = pipe.holds_graph(operation);
                    let ack = pipe.bytes.reserve(
                        &value,
                        busy,
                        &mut pipe.next_stream,
                        &mut pipe.next_reservation,
                        epoch,
                    );
                    send_control(wire, epoch, &ack)?;
                }
                ControlPlan::SpawnByte(value) => {
                    let operation = value
                        .get("operationId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let busy = pipe.holds_graph(operation);
                    pipe.spawn_byte(&value, &delegation, busy, wire, epoch, received_at)?;
                }
                ControlPlan::Unsupported { kind } => {
                    send_error(
                        wire,
                        epoch,
                        "PROTOCOL_VIOLATION",
                        &format!("unsupported operation `{kind}`"),
                    )?;
                }
            }
        }
    })();
    let settled = settle_operations(&mut pipe);
    match served {
        // The broker closing its connections or its lifeline is an orderly end:
        // the worker exits cleanly only when it left nothing it launched alive.
        Ok(()) => {}
        Err(message) if message == TRANSPORT_CLOSED => {}
        Err(message) => return Err(message),
    }
    if settled {
        Ok(())
    } else {
        Err("operations this worker launched were not observed settled at shutdown".to_string())
    }
}

fn send_error(wire: &mut Wire, epoch: u64, code: &str, message: &str) -> Result<(), String> {
    send_stream_error(wire, epoch, code, message, None)
}

/// An ERROR frame, shaped as the Windows worker's (main.rs `send_error`): it
/// names the stream of the frame it refuses when that frame addressed one.
fn send_stream_error(
    wire: &mut Wire,
    epoch: u64,
    code: &str,
    message: &str,
    stream: Option<u64>,
) -> Result<(), String> {
    let mut payload = json!({
        "v": 1,
        "epoch": epoch,
        "kind": "error",
        "code": code,
        "message": message,
    });
    if let Some(stream) = stream {
        payload["streamNumber"] = json!(stream);
    }
    let bytes = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
    let header = error_header(epoch, &bytes);
    wire.send(ChannelSide::Control, &header, &bytes)
}

// ---------------------------------------------------------------------------
// Unix user endpoints
//
// The wire shapes, stream numbering, credits and acknowledgements mirror the
// Windows pipe service. FIFO (one-way) and message framing stay unsupported.
// ---------------------------------------------------------------------------

fn map_pipe_code(code: &str) -> &'static str {
    match code {
        "NATIVE_PIPE_ENDPOINT_MISSING" => "ENDPOINT_MISSING",
        "NATIVE_PIPE_ENDPOINT_BUSY" => "ENDPOINT_BUSY",
        "NATIVE_PIPE_ENDPOINT_BROKEN" => "ENDPOINT_BROKEN",
        "NATIVE_PIPE_NAME_IN_USE" => "ENDPOINT_BUSY",
        "NATIVE_PIPE_DEADLINE_EXPIRED" => "DEADLINE_EXPIRED",
        "NATIVE_PIPE_PATH_LIMIT" => "ENDPOINT_PATH_LIMIT",
        "NATIVE_PIPE_PEER_MISMATCH" => "ENDPOINT_BROKEN",
        "NATIVE_INVALID_ARGUMENT" => "ARGUMENT_INVALID",
        "NATIVE_CAPACITY_EXCEEDED" => "CAPACITY_EXCEEDED",
        _ => "ENDPOINT_BROKEN",
    }
}

fn pipe_failure(
    epoch: u64,
    kind: &str,
    request: &str,
    endpoint: &str,
    code: &str,
    message: &str,
) -> Value {
    let mut ack = pipe_ack(epoch, kind, request, endpoint);
    ack["accepted"] = json!(false);
    ack["error"] = json!({
        "code": code,
        "phase": "admission",
        "message": message,
        "retryable": false,
        "certainty": "proved",
    });
    ack
}

fn peer_json(peer: Option<SocketPeer>) -> Value {
    match peer {
        Some(peer) => match peer.pid {
            Some(pid) => json!(format!("pid:{pid}")),
            None => json!(format!("uid:{}", peer.uid)),
        },
        None => Value::Null,
    }
}

#[derive(Debug)]
struct PipeListenerState {
    listener: UserSocketListener,
    listener_id: String,
}

struct PipePending {
    kind: PendingKind,
    request: String,
    endpoint: String,
    deadline_ms: u64,
    listener_id: Option<String>,
    listener_endpoint: Option<String>,
    connector: Option<UserSocketConnector>,
    ack_kind: &'static str,
    fifo: Option<FifoEndpoint>,
    path: Option<PathBuf>,
}

enum PendingKind {
    Accept,
    Connect,
    FifoOpen,
}

/// One published endpoint stream, duplex socket or one-way FIFO.
enum EndpointIo {
    Socket(UserSocketConnection),
    FifoReader(FifoReader),
    FifoWriter(FifoWriter),
}

impl EndpointIo {
    /// A FIFO reader is read only when `poll` reports it readable: before any
    /// writer has opened the FIFO, a non-blocking read returns zero bytes that
    /// are not an end-of-file, while `poll` stays quiet until a writer has
    /// written or come and gone (on both Linux and macOS).
    fn readable(&self) -> bool {
        match self {
            EndpointIo::FifoReader(reader) => deadline_after(1).is_ok_and(|deadline| {
                matches!(wait_readable(reader.as_fd(), deadline), Ok(PollWait::Ready))
            }),
            EndpointIo::Socket(_) | EndpointIo::FifoWriter(_) => true,
        }
    }

    fn read_once(&self, buffer: &mut [u8]) -> std::result::Result<ReadOutcome, String> {
        match self {
            EndpointIo::Socket(socket) => socket
                .read_once(buffer)
                .map_err(|error| error.message().to_string()),
            EndpointIo::FifoReader(reader) => reader
                .read_once(buffer)
                .map_err(|error| error.message().to_string()),
            EndpointIo::FifoWriter(_) => Ok(ReadOutcome::WouldBlock),
        }
    }

    fn write_once(&self, bytes: &[u8]) -> std::result::Result<SocketWrite, String> {
        match self {
            EndpointIo::Socket(socket) => socket
                .write_once(bytes)
                .map_err(|error| error.message().to_string()),
            EndpointIo::FifoWriter(writer) => writer
                .write_once(bytes)
                .map_err(|error| error.message().to_string()),
            EndpointIo::FifoReader(_) => Ok(SocketWrite::WouldBlock),
        }
    }

    fn shutdown_write(&self) {
        if let EndpointIo::Socket(socket) = self {
            socket.shutdown_write();
        }
    }

    fn peer(&self) -> Option<SocketPeer> {
        match self {
            EndpointIo::Socket(socket) => socket.peer(),
            _ => None,
        }
    }
}

/// How long a closing input lane may drain toward its fence when the broker
/// names no drain deadline.
const CLOSE_FLUSH_MS: u64 = 2_000;

struct PipeConnectionState {
    endpoint_id: String,
    listener_id: Option<String>,
    number: u64,
    io: EndpointIo,
    opens_in: bool,
    opens_out: bool,
    out_credit: u64,
    in_credit: u64,
    sent_offset: u64,
    accepted: u64,
    written: u64,
    out_eof: bool,
    in_closed: bool,
    inbound: std::collections::VecDeque<Vec<u8>>,
    write_chunk: Option<Vec<u8>>,
    failure: Option<&'static str>,
    /// The FIFO this connection's listen created: kept for the connection's
    /// lifetime, so a writer can still find the path, and unlinked with it.
    fifo: Option<FifoEndpoint>,
    /// A close whose input lane is still draining to its fence; it is
    /// acknowledged once the fence is written or its drain deadline passes.
    closing: Option<PendingClose>,
    /// An output DATA frame the broker has not acknowledged yet. The broker
    /// holds exactly one unacknowledged frame per endpoint stream, as the
    /// Windows pipe service sends them, so no further output is read until its
    /// `output-ack` arrives.
    out_unacked: bool,
}

/// Applies a close once its input lane reached the fence (or its deadline) and
/// builds the acknowledgement. Returns whether the connection is now closed in
/// every direction it opened.
fn finish_close(
    connection: &mut PipeConnectionState,
    pending: PendingClose,
    endpoint: &str,
    epoch: u64,
) -> (Value, bool) {
    let mut closed_directions = Vec::new();
    let mut discarded = Vec::new();
    let mut disposition = "drained";
    if pending.close_in {
        // Bytes accepted past what was written are discarded with their exact
        // range; only then is the write side shut, so the peer reads every
        // delivered byte before its end-of-file.
        if connection.written < connection.accepted || connection.written < pending.fence {
            let end = connection.accepted.max(pending.fence);
            discarded.push(json!({"start": connection.written, "end": end}));
            disposition = "partial";
        }
        connection.inbound.clear();
        connection.write_chunk = None;
        connection.in_closed = true;
        connection.io.shutdown_write();
    }
    if pending.close_out && connection.opens_out && !connection.out_eof {
        // Closing the output lane stops reading it; the opposite direction
        // keeps its own lane, so the socket's write side is left alone.
        connection.out_eof = true;
    }
    // The closed directions are the ones the close named, as the Windows
    // service reports them: a lane that had already ended is still closed.
    match pending.direction {
        Some(Direction::In) => closed_directions.push(json!("in")),
        Some(Direction::Out) => closed_directions.push(json!("out")),
        None => {
            if connection.opens_in {
                closed_directions.push(json!("in"));
            }
            if connection.opens_out {
                closed_directions.push(json!("out"));
            }
        }
    }
    let closed = (!connection.opens_in || connection.in_closed)
        && (!connection.opens_out || connection.out_eof);
    let mut ack = pipe_ack(epoch, "pipe-connection-close", &pending.request, endpoint);
    ack["accepted"] = json!(true);
    ack["closed"] = json!(closed);
    ack["closedDirections"] = json!(closed_directions);
    ack["disposition"] = json!(disposition);
    ack["discarded"] = json!(discarded);
    ack["finalOffsetOut"] = json!(connection.sent_offset);
    ack["pendingOut"] = json!(false);
    ack["cleanup"] = if closed {
        json!({"complete": true, "certainty": "proved", "pending": []})
    } else {
        json!({"complete": false, "certainty": "uncertain", "pending": ["close-in-flight"]})
    };
    if let Some(code) = connection.failure {
        ack["error"] = json!({
            "code": code,
            "phase": "running",
            "message": "the endpoint failed while closing",
            "retryable": false,
            "certainty": "proved",
        });
    }
    (ack, closed)
}

/// One accepted `pipe-connection-close` waiting for its input fence.
struct PendingClose {
    request: String,
    /// The direction the broker named; `None` closes every direction.
    direction: Option<Direction>,
    close_in: bool,
    close_out: bool,
    fence: u64,
    deadline: u64,
}

/// The graph `exit` frame: the final stage's retained exit fact, sent once every
/// stage has one.
fn graph_exit(epoch: u64, operation: &str, facts: &StageFacts) -> Option<Value> {
    let last = facts.exits.len().checked_sub(1)?;
    let (exit_code, signal, core_dump) = match facts.exit(last)? {
        ExitFact::Exited { code } => (json!(code), Value::Null, json!(false)),
        ExitFact::Signaled {
            signal,
            core_dumped,
        } => (Value::Null, json!(signal_name(signal)), json!(core_dumped)),
    };
    Some(json!({
        "v": 1, "epoch": epoch, "kind": "exit",
        "operationId": operation,
        "exitCode": exit_code, "signal": signal, "coreDump": core_dump,
        "atNativeMs": facts.at(last),
        "stagesComplete": true,
    }))
}

/// The terminal record's descendant facts on a Unix target.
///
/// POSIX has no Job, so each stage's own process group is censused from the one
/// platform process table. A group that cannot be read contributes nothing and
/// makes the whole answer unavailable rather than zero: an unreadable table is
/// not proof that a group was empty.
///
/// `ownedReaped` stays null: a reaped descendant leaves the process table, so
/// the group cannot count what has already been reaped. `ownedLive` and
/// `zombies` are exact counts for the groups this graph owns; `detachedUncertain`
/// counts the live descendants the graph owns outside those groups, taken from
/// the graph's own ledger rather than from a group census.
fn descendants_facts(pipeline: &Pipeline) -> (Value, bool) {
    // The ledger is consulted before the groups: a descendant that left its
    // group is only visible there, and a graph with no group left to census
    // still owns anything the ledger remembers.
    let escaped = pipeline.observed_descendants().len();
    let detached = u32::try_from(escaped).unwrap_or(u32::MAX);
    let groups = pipeline.stage_groups();
    if groups.is_empty() {
        return (
            json!({
                "ownedLive": 0,
                "ownedReaped": Value::Null,
                "zombies": 0,
                "detachedUncertain": detached,
            }),
            detached == 0,
        );
    }
    let mut live = 0u32;
    let mut zombies = 0u32;
    for leader in groups {
        let Some(census) = ownership_core::worker_transport::group_census(leader) else {
            return (
                json!({
                    "ownedLive": Value::Null,
                    "ownedReaped": Value::Null,
                    "zombies": Value::Null,
                    "detachedUncertain": Value::Null,
                }),
                false,
            );
        };
        live = live.saturating_add(census.live);
        zombies = zombies.saturating_add(census.zombies);
    }
    // A live descendant, a zombie, or a descendant that left the group makes
    // the owned scope non-empty even when every group reports no member, so the
    // record cannot claim proved completion over it.
    let settled = live == 0 && zombies == 0 && detached == 0;
    (
        json!({
            "ownedLive": live,
            "ownedReaped": Value::Null,
            "zombies": zombies,
            "detachedUncertain": detached,
        }),
        settled,
    )
}

// One pure builder of one record: each flag is an independent observed fact.
#[allow(clippy::too_many_arguments)]
fn terminal_record(
    epoch: u64,
    operation: &str,
    facts: &StageFacts,
    managed: &[bool],
    terminated: bool,
    cancelled: bool,
    deadline: bool,
    output_complete: bool,
    group_empty: bool,
    descendants: Value,
) -> Value {
    let settled = facts
        .exits
        .iter()
        .enumerate()
        .all(|(index, exit)| exit.is_some() || facts.lost[index]);
    let stages: Vec<Value> = facts
        .exits
        .iter()
        .enumerate()
        .map(|(index, exit)| match exit {
            Some(ExitFact::Exited { code }) => json!({
                "index": index, "launched": true, "exitCode": code, "signal": null,
                "coreDump": false, "atNativeMs": facts.at(index),
                "certainty": "proved", "terminated": terminated, "timedOut": deadline,
            }),
            Some(ExitFact::Signaled {
                signal,
                core_dumped,
            }) => json!({
                "index": index, "launched": true, "exitCode": null,
                "signal": signal_name(*signal), "coreDump": *core_dumped,
                "atNativeMs": facts.at(index),
                "certainty": "proved", "terminated": terminated, "timedOut": deadline,
            }),
            None => json!({
                "index": index, "launched": true, "exitCode": null, "signal": null,
                "coreDump": Value::Null, "atNativeMs": monotonic_millis().unwrap_or(0),
                "certainty": "uncertain", "terminated": terminated, "timedOut": deadline,
            }),
        })
        .collect();
    // A managed exit is a live target the consumer retired and stopped, so its
    // proved death is explained by that decision and never fails the graph. An
    // unobserved exit still cannot complete one on its own.
    let failure = facts
        .exits
        .iter()
        .enumerate()
        .any(|(index, exit)| match exit {
            Some(ExitFact::Exited { code: 0 }) => false,
            Some(_) => !managed.get(index).copied().unwrap_or(false),
            None => true,
        });
    let cause = if cancelled {
        json!({"kind": "cancelled"})
    } else if deadline {
        json!({"kind": "deadline"})
    } else if failure || facts.lost.iter().any(|lost| *lost) {
        json!({"kind": "failed"})
    } else {
        json!({"kind": "completed"})
    };
    json!({
        "v": 1,
        "epoch": epoch,
        "kind": "terminal-record",
        "operationId": operation,
        "cause": cause,
        "exitCode": facts
            .exits
            .last()
            .copied()
            .flatten()
            .and_then(|fact| match fact { ExitFact::Exited { code } => Some(code), _ => None }),
        "stagesComplete": facts.complete(),
        "stages": stages,
        "cleanup": {
            "termination": if terminated { "requested" } else { "not-requested" },
            "jobEmptiness": if group_empty { "empty" } else { "unknown" },
            "pendingIo": "none",
            "finalization": if settled { "complete" } else { "pending" },
        },
        "outputComplete": output_complete,
        "descendants": descendants,
    })
}

struct PipeState {
    directory: std::result::Result<PathBuf, String>,
    worker_incarnation: String,
    owner_host: String,
    owner_broker: String,
    owner_session: String,
    owner_generation: u64,
    pipeline_reservations: HashMap<String, PipelineReservation>,
    running_pipeline: Option<RunningPipeline>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    terminal: unix_terminal::TerminalReservations,
    next_reservation: u64,
    labels: HashMap<String, PathBuf>,
    listeners: HashMap<String, PipeListenerState>,
    connections: HashMap<String, PipeConnectionState>,
    pending: HashMap<String, PipePending>,
    next_stream: u64,
    bytes: unix_byte::ByteOps,
    endpoints: EndpointBindings,
}

/// Publishes the relay facts a lane observed in this step, in the order the
/// broker's ledger applies them: EOF, closure, then settlement.
fn publish_relay_update(
    consumer: &mut ConsumerState,
    operation: &str,
    edge: usize,
    update: RelayUpdate,
    wire: &mut Wire,
    epoch: u64,
    now: u64,
) -> Result<(), String> {
    if let Some(eof) = update.eof {
        let payload = producer_eof_payload(epoch, operation, edge, &eof);
        send_control(wire, epoch, &payload)?;
        if let Some(slot) = consumer.edges.get_mut(edge) {
            slot.eof = Some(payload);
        }
    }
    if let Some(closed) = update.closure {
        let payload = consumer_closure_payload(epoch, operation, edge, &closed);
        send_control(wire, epoch, &payload)?;
        if let Some(slot) = consumer.edges.get_mut(edge) {
            slot.closure = Some(payload);
        }
    }
    if let Some(settled) = update.settlement {
        let payload = relay_settlement_payload(epoch, operation, edge, &settled, now);
        send_control(wire, epoch, &payload)?;
        if let Some(slot) = consumer.edges.get_mut(edge) {
            slot.settlement = Some(payload);
        }
    }
    Ok(())
}

/// The published zero exit of a stage, if it has one.
fn zero_exit_at(facts: &StageFacts, index: usize) -> Option<u64> {
    match facts.exit(index) {
        Some(ExitFact::Exited { code: 0 }) => Some(facts.at(index)),
        _ => None,
    }
}

/// One consumer-only advance: relay bytes, settle a finishing graph, complete
/// requested stops, then commit at most one retirement.
fn step_consumer(
    running: &mut RunningPipeline,
    consumer: &mut ConsumerState,
    finishing: bool,
    wire: &mut Wire,
    epoch: u64,
) -> Result<(), String> {
    let now = monotonic_millis().map_err(|error| error.to_string())?;
    let operation = running.operation.clone();

    for (edge, update) in running.pipeline.step_relays(now) {
        publish_relay_update(consumer, &operation, edge, update, wire, epoch, now)?;
    }

    // A graph that can make no further progress settles every remaining edge.
    // The exit facts are observed before this point, so a consumer that is gone
    // can never be handed another byte.
    if finishing {
        for (edge, update) in running.pipeline.shutdown_relays(now) {
            publish_relay_update(consumer, &operation, edge, update, wire, epoch, now)?;
        }
    }

    // Complete a requested stop once its target was reaped and its owned scope
    // is proved empty. The completion instant is never earlier than the exit.
    for stage in 0..consumer.stops.len() {
        let Some(stop) = consumer.stops[stage].as_ref() else {
            continue;
        };
        if stop.status != "requested" {
            continue;
        }
        if running.facts.exit(stage).is_none() || !running.pipeline.stage_group_empty(stage) {
            continue;
        }
        let sequence = stop.decision_sequence;
        let revision = stop.revision.saturating_add(1);
        let at = now.max(running.facts.at(stage));
        let payload = retirement_stop_payload(
            epoch,
            &operation,
            sequence,
            stage,
            revision,
            "completed",
            Value::Null,
            at,
        );
        send_control(wire, epoch, &payload)?;
        consumer.stops[stage] = Some(ConsumerStopState {
            decision_sequence: sequence,
            revision,
            status: "completed",
            payload,
        });
    }

    if running.terminated || running.cancelled {
        return Ok(());
    }

    // An observed ordinary failure is never superseded by a retirement.
    let failure = running.facts.lost.iter().any(|lost| *lost)
        || (0..consumer.stops.len()).any(|stage| {
            running.facts.exit(stage).is_some_and(|fact| {
                !matches!(fact, ExitFact::Exited { code: 0 }) && !consumer.targeted[stage]
            })
        });
    if failure {
        return Ok(());
    }

    // Two closures settling a step apart must not invert the cuts: the earliest
    // zero-exited consumer owns the next cut, and a later cut waits a bounded
    // window for its edge proof. When the window elapses the edge simply never
    // closed (a live producer with nothing further to write), and a later
    // attributable cut may proceed.
    const PROOF_WAIT_MS: u64 = 250;
    let stages = consumer.stops.len();
    for cut in (consumer.last_cut.saturating_add(1))..stages {
        let Some(exit_at) = zero_exit_at(&running.facts, cut) else {
            continue;
        };
        let edge = cut - 1;
        let proof = consumer.edges.get(edge).is_some_and(|state| {
            state.closure.is_some()
                || (state.eof.is_some()
                    && state.settlement.as_ref().is_some_and(|fact| {
                        fact["state"] == "settled"
                            && fact["readPrefix"] == fact["writtenPrefix"]
                            && fact["discarded"]
                                .as_array()
                                .is_some_and(|discarded| discarded.is_empty())
                    }))
        });
        if !proof {
            let since = match consumer.pending_cut {
                Some((index, since)) if index == cut => since,
                _ => {
                    consumer.pending_cut = Some((cut, now));
                    now
                }
            };
            if now.saturating_sub(since) < PROOF_WAIT_MS {
                return Ok(());
            }
            consumer.pending_cut = None;
            continue;
        }
        consumer.pending_cut = None;
        // Only a live root is a stop this backend can prove: an already exited
        // leader's group cannot be signalled safely after the pid was reaped.
        let targets: Vec<(usize, &'static str)> = (0..cut)
            .filter(|stage| !consumer.targeted[*stage])
            .filter(|stage| running.facts.exit(*stage).is_none())
            .map(|stage| (stage, "live"))
            .collect();
        if targets.is_empty() {
            continue;
        }
        let sequence = consumer.next_sequence;
        // Edge proofs can arrive out of timestamp order across cuts. Date the
        // decision when it is made and keep the underlying proof times intact.
        let decided_at = monotonic_millis().map_err(|error| error.to_string())?;
        let payload = retirement_payload(
            epoch, &operation, sequence, cut, decided_at, exit_at, &targets,
        );
        send_control(wire, epoch, &payload)?;
        consumer.retirements.push(payload.clone());
        consumer.decisions.push(ConsumerDecision {
            sequence,
            cut,
            at: decided_at,
            targets: targets.clone(),
        });
        consumer.next_sequence = sequence.saturating_add(1);
        consumer.last_cut = cut;
        for (stage, _) in &targets {
            consumer.targeted[*stage] = true;
        }
        for (stage, _) in &targets {
            let (status, error) = match running.pipeline.stop_stage(*stage) {
                Some(GroupTermination::Requested) => ("requested", Value::Null),
                Some(GroupTermination::Refused(_)) => (
                    "failed",
                    json!({
                        "code": "NATIVE_ERROR",
                        "phase": "cleanup",
                        "message": "the stage scope refused termination",
                        "retryable": false,
                    }),
                ),
                None => (
                    "failed",
                    json!({
                        "code": "NATIVE_ERROR",
                        "phase": "cleanup",
                        "message": "the stage scope could not be requested",
                        "retryable": false,
                    }),
                ),
            };
            let stop = retirement_stop_payload(
                epoch, &operation, sequence, *stage, 1, status, error, decided_at,
            );
            send_control(wire, epoch, &stop)?;
            consumer.stops[*stage] = Some(ConsumerStopState {
                decision_sequence: sequence,
                revision: 1,
                status,
                payload: stop,
            });
        }
        // One decision per step keeps sequences contiguous and lets the broker
        // apply the closure proof before it reads the retirement.
        break;
    }
    Ok(())
}

impl PipeState {
    fn new(
        directory: std::result::Result<PathBuf, String>,
        worker_incarnation: String,
        owner: (String, String, String, u64),
    ) -> Self {
        Self {
            directory,
            worker_incarnation,
            owner_host: owner.0,
            owner_broker: owner.1,
            owner_session: owner.2,
            owner_generation: owner.3,
            pipeline_reservations: HashMap::new(),
            running_pipeline: None,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            terminal: unix_terminal::TerminalReservations::default(),
            next_reservation: 1,
            labels: HashMap::new(),
            listeners: HashMap::new(),
            connections: HashMap::new(),
            pending: HashMap::new(),
            next_stream: {
                #[cfg(feature = "test-seams")]
                {
                    crate::test_seams::stream_allocator_start()
                }
                #[cfg(not(feature = "test-seams"))]
                {
                    STREAM_FIRST
                }
            },
            bytes: unix_byte::ByteOps::default(),
            endpoints: EndpointBindings::default(),
        }
    }

    /// Answers one `terminal-interrupt`, always with its requestId; an operation
    /// with no live terminal is refused as on Windows.
    fn interrupt_terminal(&mut self, value: &Value, epoch: u64) -> Value {
        let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(reply) = self.terminal.interrupt_terminal(epoch, request, operation) {
            return reply;
        }
        json!({
            "v": 1, "epoch": epoch, "kind": "terminal-interrupt-ack",
            "requestId": request, "operationId": operation,
            "requested": false, "interrupt": "not-requested",
            "error": {
                "code": "OPERATION_UNKNOWN", "phase": "running",
                "message": "no live terminal has this identity",
                "retryable": false,
            },
        })
    }

    /// Answers one `extend-deadline`, always with its requestId, as the Windows
    /// worker does: a malformed or unknown request is refused, never silent.
    fn extend_deadline(&mut self, value: &Value, epoch: u64) -> Result<Value, String> {
        let request = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value.get("operationId").and_then(Value::as_str);
        let requested = value.get("deadlineNativeMs").and_then(Value::as_u64);
        let (Some(operation), Some(requested)) = (operation, requested) else {
            return Ok(deadline_ack(
                epoch,
                request,
                operation.unwrap_or(""),
                false,
                requested.unwrap_or(0),
                None,
            ));
        };
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        if let Some((accepted, bound)) = self.bytes.extend_deadline(operation, requested, now) {
            return Ok(deadline_ack(
                epoch, request, operation, accepted, bound, None,
            ));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some((accepted, bound)) = self.terminal.extend_deadline(operation, requested, now) {
            return Ok(deadline_ack(
                epoch, request, operation, accepted, bound, None,
            ));
        }
        if let Some(running) = self
            .running_pipeline
            .as_mut()
            .filter(|running| running.operation == operation)
        {
            let settled = running.terminated || running.cancelled || running.terminal_sent;
            let outcome = if settled {
                None
            } else {
                running.pipeline.extend_deadline(requested, now)
            };
            let (accepted, bound, effective, limiting) = match outcome {
                Some((accepted, bound, effective, limiting)) => {
                    (accepted, bound, effective, limiting)
                }
                None => {
                    let bound = running.pipeline.deadline_native_ms().unwrap_or(0);
                    (false, bound, bound, Vec::new())
                }
            };
            return Ok(deadline_ack(
                epoch,
                request,
                operation,
                accepted,
                bound,
                Some((effective, &limiting)),
            ));
        }
        Ok(deadline_ack(
            epoch, request, operation, false, requested, None,
        ))
    }

    /// Binds an endpoint identity to a stream number from the worker counter,
    /// sends one OPEN per direction and acknowledges, as the Windows worker does
    /// (main.rs `handle_endpoint_open`); a replayed request re-sends its OPENs.
    fn endpoint_open(&mut self, value: &Value, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let bound = parse_endpoint_open(value)
            .and_then(|request| self.endpoints.open(&request, &mut self.next_stream));
        let (binding, _fresh) = match bound {
            Ok(bound) => bound,
            Err(error) => {
                return send_control(
                    wire,
                    epoch,
                    &endpoint_open_ack(epoch, value, None, Some(error)),
                );
            }
        };
        let owner = (
            self.owner_host.as_str(),
            self.owner_broker.as_str(),
            self.owner_session.as_str(),
            self.owner_generation,
        );
        for direction in binding.directions.directions() {
            let open = pipe_open(
                epoch,
                binding.number,
                &binding.endpoint_id,
                direction,
                owner,
                &self.worker_incarnation,
            );
            send_open(wire, epoch, &open)?;
        }
        send_control(
            wire,
            epoch,
            &endpoint_open_ack(epoch, value, Some(&binding), None),
        )
    }

    /// Whether a graph reservation or the running graph already owns the id.
    fn holds_graph(&self, operation: &str) -> bool {
        self.pipeline_reservations
            .values()
            .any(|reservation| reservation.operation == operation)
            || self
                .running_pipeline
                .as_ref()
                .is_some_and(|running| running.operation == operation)
    }

    fn spawn_byte(
        &mut self,
        value: &Value,
        delegation: &Delegation,
        busy: bool,
        wire: &mut Wire,
        epoch: u64,
        received_at: u64,
    ) -> Result<(), String> {
        let owner = (
            self.owner_host.as_str(),
            self.owner_broker.as_str(),
            self.owner_session.as_str(),
            self.owner_generation,
        );
        self.bytes.spawn(
            value,
            owner,
            &self.worker_incarnation,
            delegation,
            busy,
            wire,
            epoch,
            received_at,
        )
    }

    fn resolve(&mut self, target: EndpointTarget) -> Result<PathBuf, String> {
        match target {
            EndpointTarget::Socket(path) => Ok(path),
            EndpointTarget::Fifo { .. } => unreachable!("FIFO targets do not resolve to a socket"),
            EndpointTarget::Local(label) => {
                let directory = match &self.directory {
                    Ok(directory) => directory.clone(),
                    Err(message) => return Err(format!("ENDPOINT_BROKEN: {message}")),
                };
                if let Some(path) = self.labels.get(&label) {
                    return Ok(path.clone());
                }
                if self.labels.len() >= MAX_PIPE_LABELS {
                    return Err("CAPACITY_EXCEEDED: the worker local-label table is full".into());
                }
                let path = local_path(&directory, &label);
                self.labels.insert(label, path.clone());
                Ok(path)
            }
        }
    }

    fn listen(&mut self, plan: PipeListenPlan, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        if let EndpointTarget::Fifo { path, read } = plan.target.clone() {
            let deadline = match plan.deadline_ms {
                Some(ms) => ms,
                None => monotonic_millis()
                    .map_err(|error| error.to_string())?
                    .saturating_add(5_000),
            };
            return self.fifo_open(
                "pipe-listen",
                plan.request,
                plan.endpoint,
                path,
                read,
                true,
                deadline,
                Some(plan.listener),
                wire,
                epoch,
            );
        }
        let path = match self.resolve(plan.target) {
            Ok(path) => path,
            Err(message) => {
                let (code, text) = message.split_once(':').unwrap_or(("INTERNAL", &message));
                let ack = pipe_failure(
                    epoch,
                    "pipe-listen",
                    &plan.request,
                    &plan.endpoint,
                    code,
                    text.trim(),
                );
                return send_control(wire, epoch, &ack);
            }
        };
        if self.listeners.contains_key(&plan.endpoint) {
            let ack = pipe_failure(
                epoch,
                "pipe-listen",
                &plan.request,
                &plan.endpoint,
                "REQUEST_CONFLICT",
                "the endpoint ID is already in use",
            );
            return send_control(wire, epoch, &ack);
        }
        if self.listeners.len() >= MAX_PIPE_LISTENERS {
            let ack = pipe_failure(
                epoch,
                "pipe-listen",
                &plan.request,
                &plan.endpoint,
                "CAPACITY_EXCEEDED",
                "the worker listener table is full",
            );
            return send_control(wire, epoch, &ack);
        }
        match UserSocketListener::bind(&path, plan.max_connections as i32) {
            Ok(listener) => {
                let mut ack = pipe_ack(epoch, "pipe-listen", &plan.request, &plan.endpoint);
                ack["accepted"] = json!(true);
                ack["listenerId"] = json!(plan.listener);
                ack["resolved"] = json!({
                    "kind": "unix-socket",
                    "path": path.display().to_string(),
                });
                self.listeners.insert(
                    plan.endpoint,
                    PipeListenerState {
                        listener,
                        listener_id: plan.listener,
                    },
                );
                send_control(wire, epoch, &ack)
            }
            Err(error) => {
                let ack = pipe_failure(
                    epoch,
                    "pipe-listen",
                    &plan.request,
                    &plan.endpoint,
                    map_pipe_code(error.code()),
                    error.message(),
                );
                send_control(wire, epoch, &ack)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn fifo_open(
        &mut self,
        kind: &'static str,
        request: String,
        endpoint: String,
        path: PathBuf,
        read: bool,
        create: bool,
        deadline_ms: u64,
        listener_id: Option<String>,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let fifo = match FifoEndpoint::open(&path, create) {
            Ok(fifo) => fifo,
            Err(error) => {
                let ack = pipe_failure(
                    epoch,
                    kind,
                    &request,
                    &endpoint,
                    map_pipe_code(error.code()),
                    error.message(),
                );
                return send_control(wire, epoch, &ack);
            }
        };
        if read {
            match fifo.open_reader() {
                Ok(reader) => {
                    let pending = PipePending {
                        kind: PendingKind::FifoOpen,
                        ack_kind: kind,
                        request,
                        endpoint,
                        deadline_ms,
                        listener_id: listener_id.clone(),
                        listener_endpoint: None,
                        connector: None,
                        fifo: None,
                        path: Some(path),
                    };
                    self.publish(
                        &pending,
                        EndpointIo::FifoReader(reader),
                        false,
                        true,
                        wire,
                        epoch,
                    )?;
                    self.adopt_fifo(&pending.endpoint, fifo);
                    Ok(())
                }
                Err(error) => {
                    let ack = pipe_failure(
                        epoch,
                        kind,
                        &request,
                        &endpoint,
                        map_pipe_code(error.code()),
                        error.message(),
                    );
                    send_control(wire, epoch, &ack)
                }
            }
        } else {
            match fifo.open_writer() {
                Ok(Some(writer)) => {
                    let pending = PipePending {
                        kind: PendingKind::FifoOpen,
                        ack_kind: kind,
                        request,
                        endpoint,
                        deadline_ms,
                        listener_id: listener_id.clone(),
                        listener_endpoint: None,
                        connector: None,
                        fifo: None,
                        path: Some(path),
                    };
                    self.publish(
                        &pending,
                        EndpointIo::FifoWriter(writer),
                        true,
                        false,
                        wire,
                        epoch,
                    )
                }
                Ok(None) => {
                    self.pending.insert(
                        request.clone(),
                        PipePending {
                            kind: PendingKind::FifoOpen,
                            ack_kind: kind,
                            request,
                            endpoint,
                            deadline_ms,
                            listener_id: listener_id.clone(),
                            listener_endpoint: None,
                            connector: None,
                            fifo: Some(fifo),
                            path: Some(path),
                        },
                    );
                    Ok(())
                }
                Err(error) => {
                    let ack = pipe_failure(
                        epoch,
                        kind,
                        &request,
                        &endpoint,
                        map_pipe_code(error.code()),
                        error.message(),
                    );
                    send_control(wire, epoch, &ack)
                }
            }
        }
    }

    fn accept(&mut self, plan: PipeWaitPlan, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let Some(listener_id) = plan.listener.clone() else {
            return Ok(());
        };
        let listener_endpoint = self
            .listeners
            .iter()
            .find(|(_, entry)| entry.listener_id == listener_id)
            .map(|(endpoint, _)| endpoint.clone());
        let Some(listener_endpoint) = listener_endpoint else {
            let ack = pipe_failure(
                epoch,
                "pipe-accept",
                &plan.request,
                &plan.endpoint,
                "ENDPOINT_CLOSED",
                "the listener is not open",
            );
            return send_control(wire, epoch, &ack);
        };
        if self.pending.len() >= MAX_PIPE_PENDING {
            let ack = pipe_failure(
                epoch,
                "pipe-accept",
                &plan.request,
                &plan.endpoint,
                "CAPACITY_EXCEEDED",
                "the worker pending table is full",
            );
            return send_control(wire, epoch, &ack);
        }
        self.pending.insert(
            plan.request.clone(),
            PipePending {
                kind: PendingKind::Accept,
                ack_kind: "pipe-accept",
                request: plan.request,
                endpoint: plan.endpoint,
                deadline_ms: plan.deadline_ms,
                listener_id: Some(listener_id),
                listener_endpoint: Some(listener_endpoint),
                connector: None,
                fifo: None,
                path: None,
            },
        );
        Ok(())
    }

    fn connect(&mut self, plan: PipeWaitPlan, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        if let Some(EndpointTarget::Fifo { path, read }) = plan.target.clone() {
            return self.fifo_open(
                "pipe-connect",
                plan.request,
                plan.endpoint,
                path,
                read,
                false,
                plan.deadline_ms,
                None,
                wire,
                epoch,
            );
        }
        if self.pending.len() >= MAX_PIPE_PENDING {
            let ack = pipe_failure(
                epoch,
                "pipe-connect",
                &plan.request,
                &plan.endpoint,
                "CAPACITY_EXCEEDED",
                "the worker pending table is full",
            );
            return send_control(wire, epoch, &ack);
        }
        let Some(target) = plan.target else {
            return Ok(());
        };
        let path = match self.resolve(target) {
            Ok(path) => path,
            Err(message) => {
                let (code, text) = message.split_once(':').unwrap_or(("INTERNAL", &message));
                let ack = pipe_failure(
                    epoch,
                    "pipe-connect",
                    &plan.request,
                    &plan.endpoint,
                    code,
                    text.trim(),
                );
                return send_control(wire, epoch, &ack);
            }
        };
        match UserSocketConnector::start(&path) {
            Ok(connector) => {
                self.pending.insert(
                    plan.request.clone(),
                    PipePending {
                        kind: PendingKind::Connect,
                        ack_kind: "pipe-connect",
                        request: plan.request,
                        endpoint: plan.endpoint,
                        deadline_ms: plan.deadline_ms,
                        listener_id: None,
                        listener_endpoint: None,
                        connector: Some(connector),
                        fifo: None,
                        path: None,
                    },
                );
                Ok(())
            }
            Err(error) => {
                let ack = pipe_failure(
                    epoch,
                    "pipe-connect",
                    &plan.request,
                    &plan.endpoint,
                    map_pipe_code(error.code()),
                    error.message(),
                );
                send_control(wire, epoch, &ack)
            }
        }
    }

    fn reserve_pipeline(
        &mut self,
        request: String,
        operation: String,
        stages: Vec<PipelineStdinMode>,
        completion: PipelineCompletion,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        if self
            .pipeline_reservations
            .values()
            .any(|reservation| reservation.operation == operation)
        {
            let ack = json!({
                "v": 1,
                "epoch": epoch,
                "kind": "reserve-ack",
                "requestId": request,
                "accepted": false,
                "error": {
                    "code": "REQUEST_CONFLICT",
                    "phase": "admission",
                    "message": "the operation already holds a graph reservation",
                    "retryable": false,
                },
            });
            return send_control(wire, epoch, &ack);
        }
        let (reserved, graph_stdin) =
            match allocate_pipeline_streams(&stages, &mut self.next_stream) {
                Ok(value) => value,
                Err(message) => {
                    let ack = json!({
                        "v": 1,
                        "epoch": epoch,
                        "kind": "reserve-ack",
                        "requestId": request,
                        "accepted": false,
                        "error": {
                            "code": "CAPACITY_EXCEEDED",
                            "phase": "admission",
                            "message": message,
                            "retryable": true,
                        },
                    });
                    return send_control(wire, epoch, &ack);
                }
            };
        let reservation_id = self.next_reservation;
        self.next_reservation = self.next_reservation.saturating_add(1);
        let stdin_mode = stages.first().cloned().unwrap_or(PipelineStdinMode::Closed);
        let ack = reserve_ack(
            epoch,
            reservation_id,
            &self.worker_incarnation,
            &request,
            &operation,
            &reserved,
            graph_stdin,
            completion == PipelineCompletion::Consumer,
        );
        self.pipeline_reservations.insert(
            reservation_id.to_string(),
            PipelineReservation {
                operation,
                stdin_mode,
                stages: reserved,
                completion,
            },
        );
        send_control(wire, epoch, &ack)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn reserve_terminal(
        &mut self,
        plan: unix_terminal::ReservePlan,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let ack = self.terminal.reserve(
            epoch,
            &self.worker_incarnation,
            plan,
            &mut self.next_reservation,
            &mut self.next_stream,
        );
        send_control(wire, epoch, &ack)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn spawn_terminal(
        &mut self,
        command: unix_terminal::SpawnCommand,
        scope: &'static str,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let owner = unix_terminal::Owner {
            host: &self.owner_host,
            broker: &self.owner_broker,
            session: &self.owner_session,
            generation: self.owner_generation,
        };
        match self
            .terminal
            .spawn(epoch, scope, owner, &self.worker_incarnation, command)
        {
            unix_terminal::SpawnReply::Refused(ack) => send_control(wire, epoch, &ack),
            unix_terminal::SpawnReply::Launched { opens, ack } => {
                // The list carries the two stream bindings and then the input
                // lane's initial credit, which stays a status frame.
                for open in opens {
                    if open["kind"] == "open" {
                        send_open(wire, epoch, &open)?;
                    } else {
                        send_control(wire, epoch, &open)?;
                    }
                }
                send_control(wire, epoch, &ack)
            }
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn ack_terminal(&mut self, stream: u64, accepted: u64) {
        self.terminal.acknowledge(stream, accepted);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn cancel_terminal(&mut self, epoch: u64, operation: &str) -> Option<Value> {
        self.terminal.cancel_terminal(epoch, operation)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn cleanup_terminal(&self, epoch: u64, operation: &str) -> Option<Value> {
        self.terminal.cleanup_terminal(epoch, operation)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn release_terminal(&mut self, epoch: u64, operation: &str, request: &str) -> Option<Value> {
        self.terminal.release_terminal(epoch, operation, request)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn close_terminal_stdin(&mut self, epoch: u64, value: &Value) -> Option<Value> {
        self.terminal.close_stdin(epoch, value)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn close_terminal(&mut self, epoch: u64, value: &Value, wire: &mut Wire) -> Result<(), String> {
        match self.terminal.close_terminal(epoch, value) {
            unix_terminal::TerminalReply::Answer(ack) => send_control(wire, epoch, &ack),
            unix_terminal::TerminalReply::Unknown => send_error(
                wire,
                epoch,
                "STREAM_UNBOUND",
                "terminal-close names an operation this worker does not own",
            ),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn resize_terminal(
        &mut self,
        epoch: u64,
        value: &Value,
        wire: &mut Wire,
    ) -> Result<(), String> {
        match self.terminal.resize_terminal(epoch, value) {
            unix_terminal::TerminalReply::Answer(ack) => send_control(wire, epoch, &ack),
            unix_terminal::TerminalReply::Unknown => send_error(
                wire,
                epoch,
                "STREAM_UNBOUND",
                "terminal-resize names an operation this worker does not own",
            ),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn step_terminal(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let step = self.terminal.step(epoch)?;
        for (stream, offset, bytes) in step.data {
            let header = data_header(epoch, stream, offset, bytes.len());
            wire.send(ChannelSide::Data, &header, &bytes)?;
        }
        // The end fact is a control frame, as the Windows terminal sends it; the
        // data connection carries DATA only.
        if let Some((stream, offset, payload)) = step.eof {
            let header = eof_fact_header(epoch, stream, offset, &payload);
            wire.send(ChannelSide::Control, &header, &payload)?;
        }
        for (stream, bytes) in step.credits {
            send_control(
                wire,
                epoch,
                &unix_terminal::input_credit(epoch, stream, bytes),
            )?;
        }
        for state in step.states {
            send_control(wire, epoch, &state)?;
        }
        if let Some(record) = step.record {
            send_terminal_record(wire, epoch, &record)?;
        }
        Ok(())
    }

    fn spawn_pipeline(
        &mut self,
        params: SpawnPipelineParams,
        delegation: &Delegation,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let SpawnPipelineParams {
            request,
            operation,
            reservation,
            deadline_ms,
            stdin,
            stages,
            completion,
        } = params;
        let Some(stored) = self.pipeline_reservations.get(&reservation) else {
            let ack = json!({
                "v": 1,
                "epoch": epoch,
                "kind": "spawn-pipeline-ack",
                "requestId": request,
                "operationId": operation,
                "accepted": false,
                "error": {
                    "code": "REQUEST_CONFLICT",
                    "phase": "launch",
                    "message": "the reservation is unknown",
                    "retryable": false,
                },
                "stages": Value::Array(Vec::new()),
            });
            return send_control(wire, epoch, &ack);
        };
        if self.running_pipeline.is_some() {
            let ack = json!({
                "v": 1,
                "epoch": epoch,
                "kind": "spawn-pipeline-ack",
                "requestId": request,
                "operationId": operation,
                "accepted": false,
                "error": {
                    "code": "CAPACITY_EXCEEDED",
                    "phase": "launch",
                    "message": "this worker already owns a pipeline graph",
                    "retryable": true,
                },
                "stages": Value::Array(Vec::new()),
            });
            return send_control(wire, epoch, &ack);
        }
        // A reservation records only the stdin mode; the file path arrives
        // with the spawn, so a file reservation matches any file spawn.
        let same_stdin = match (&stored.stdin_mode, &stdin) {
            (PipelineStdinMode::File(_), PipelineStdinMode::File(_)) => true,
            (reserved, spawned) => reserved == spawned,
        };
        if stored.operation != operation
            || stored.stages.len() != stages.len()
            || !same_stdin
            || stored.completion != completion
        {
            let ack = json!({
                "v": 1,
                "epoch": epoch,
                "kind": "spawn-pipeline-ack",
                "requestId": request,
                "operationId": operation,
                "accepted": false,
                "error": {
                    "code": "ARGUMENT_INVALID",
                    "phase": "launch",
                    "message": "the spawn does not match its reservation",
                    "retryable": false,
                },
                "stages": Value::Array(Vec::new()),
            });
            return send_control(wire, epoch, &ack);
        }
        let stored_stages = stored.stages.clone();
        let environments: Vec<Environment> = stages
            .iter()
            .map(|stage| Environment::Captured(stage.environment.clone()))
            .collect();
        let specs: Vec<PipelineStage<'_>> = stages
            .iter()
            .enumerate()
            .map(|(index, stage)| PipelineStage {
                program: &stage.program,
                args: &stage.args,
                cwd: stage.cwd.as_deref(),
                environment: &environments[index],
                capture_stderr: true,
                deadline_native_ms: stage.deadline_native_ms,
            })
            .collect();
        let stdin_spec = match &stdin {
            PipelineStdinMode::Closed => PipelineStdin::Closed,
            PipelineStdinMode::Pipe => PipelineStdin::Pipe,
            PipelineStdinMode::File(path) => PipelineStdin::File(path),
        };
        // `deadlineNativeMs` is an absolute instant on this worker's monotonic
        // clock; the graph spec takes a budget from now, so the instant is
        // converted here and pinned exactly once the graph exists.
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let spec = PipelineSpec {
            stages: &specs,
            stdin: stdin_spec,
            deadline_ms: Some(deadline_ms.saturating_sub(now).max(1)),
        };
        let cgroup = match delegation {
            Delegation::Available(scope) => scope.create_child().ok(),
            Delegation::None => None,
        };
        let spawned = if completion == PipelineCompletion::Consumer {
            Pipeline::spawn_consumer(&spec, cgroup)
        } else {
            Pipeline::spawn(&spec, cgroup)
        };
        match spawned {
            Ok(mut pipeline) => {
                // The graph creation return: every stage exists and the spawn
                // call has returned, before any stream setup.
                let spawn_returned_at = monotonic_millis().map_err(|error| error.to_string())?;
                pipeline.pin_deadline(deadline_ms);
                for identity in pipeline.group_identities() {
                    record_group(Some(identity));
                }
                let launched: Vec<usize> = (0..stages.len()).collect();
                let ack = json!({
                    "v": 1,
                    "epoch": epoch,
                    "kind": "spawn-pipeline-ack",
                    "requestId": request,
                    "operationId": operation.clone(),
                    "reservationId": reservation_json(&reservation),
                    "accepted": true,
                    "stages": pipeline_spawn_rows(stages.len(), &launched, None, &[], ""),
                });
                let stdin_number = if matches!(stdin, PipelineStdinMode::Pipe) {
                    stored_stages.first().and_then(|stage| stage.stdin)
                } else {
                    None
                };
                let consumer = (completion == PipelineCompletion::Consumer)
                    .then(|| ConsumerState::new(stored_stages.len()));
                self.running_pipeline = Some(RunningPipeline {
                    operation: operation.clone(),
                    stages: stored_stages.clone(),
                    stdin_mode: stdin.clone(),
                    stdin_number,
                    stdin_accepted: 0,
                    stdin_written: 0,
                    stdin_chunk: None,
                    stdin_close: None,
                    stdin_done: false,
                    stdin_write_failed: false,
                    stream_failures: Vec::new(),
                    fence_outcome: None,
                    facts: StageFacts::new(stored_stages.len()),
                    terminated: false,
                    cancelled: false,
                    timed_out: false,
                    terminal_sent: false,
                    spawn_returned_at,
                    first_byte_sent: false,
                    consumer,
                    pipeline,
                });
                let stdout = stored_stages
                    .last()
                    .map(|stage| stage.stdout)
                    .unwrap_or_default();
                let owner = (
                    self.owner_host.as_str(),
                    self.owner_broker.as_str(),
                    self.owner_session.as_str(),
                    self.owner_generation,
                );
                let open = pipeline_open(
                    epoch,
                    stdout,
                    &operation,
                    "process-stdout",
                    Direction::Out,
                    owner,
                    &self.worker_incarnation,
                );
                send_open(wire, epoch, &open)?;
                for stage in &stored_stages {
                    let open = pipeline_open(
                        epoch,
                        stage.stderr,
                        &operation,
                        "process-stderr",
                        Direction::Out,
                        owner,
                        &self.worker_incarnation,
                    );
                    send_open(wire, epoch, &open)?;
                }
                if let Some(number) = stdin_number {
                    let open = pipeline_open(
                        epoch,
                        number,
                        &operation,
                        "process-stdin",
                        Direction::In,
                        owner,
                        &self.worker_incarnation,
                    );
                    send_open(wire, epoch, &open)?;
                    let credit = json!({
                        "v": 1,
                        "epoch": epoch,
                        "kind": "credit",
                        "streamNumber": number,
                        "direction": "in",
                        "bytes": PIPE_IN_CREDIT_INITIAL,
                    });
                    send_control(wire, epoch, &credit)?;
                }
                send_control(wire, epoch, &ack)
            }
            Err(error) => {
                let (launched, failed, not_launched, message, adopted) = match &error {
                    PipelineError::Launch {
                        index,
                        launched,
                        not_launched,
                        adopted,
                        error,
                        ..
                    } => (
                        launched.clone(),
                        Some(*index),
                        not_launched.clone(),
                        format!("{error:?}"),
                        *adopted,
                    ),
                    PipelineError::Invalid(message) => (
                        Vec::new(),
                        None,
                        (0..stages.len()).collect(),
                        message.clone(),
                        0usize,
                    ),
                };
                let ack = json!({
                    "v": 1,
                    "epoch": epoch,
                    "kind": "spawn-pipeline-ack",
                    "requestId": request,
                    "operationId": operation,
                    "reservationId": reservation_json(&reservation),
                    "accepted": false,
                    "error": {
                        "code": if failed.is_some() { "NATIVE_ERROR" } else { "ARGUMENT_INVALID" },
                        "phase": "launch",
                        "message": message,
                        "retryable": false,
                        // A child the never-giving-up reaper adopted is still
                        // owned and still being reaped: cleanup is uncertain
                        // until its exact-pid wait settles, never silently
                        // "proved" because the signalled stages looked dead.
                        "certainty": if adopted > 0 { "uncertain" } else { "proved" },
                    },
                    "stages": pipeline_spawn_rows(
                        stages.len(),
                        &launched,
                        failed,
                        &not_launched,
                        "the stage did not launch",
                    ),
                });
                send_control(wire, epoch, &ack)
            }
        }
    }

    /// Pumps the running graph: exposed readers become DATA/EOF, graph stdin is
    /// drained, every reaped fact is published as `stage-exit`, and the terminal
    /// decision is taken only after every stage is settled or lost.
    fn step_pipeline(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let Some(mut running) = self.running_pipeline.take() else {
            return Ok(());
        };
        let step = running
            .pipeline
            .advance()
            .map_err(|error| error.to_string())?;
        if !running.timed_out && !running.cancelled {
            // One deadline decision, complete at the source: the graph bound, or
            // the immutable stage cap that fired with its exact tied set. The
            // broker validates both against the caps it sent.
            let now = monotonic_millis().map_err(|error| error.to_string())?;
            let fact = if step.deadline {
                let bound = running.pipeline.deadline_native_ms().unwrap_or(now);
                Some(deadline_status(
                    epoch,
                    &running.operation,
                    "graph",
                    &[],
                    bound,
                    now,
                ))
            } else {
                step.stage_deadline.as_ref().map(|stage| {
                    deadline_status(
                        epoch,
                        &running.operation,
                        "stage",
                        &stage.indices,
                        stage.limit,
                        now,
                    )
                })
            };
            if let Some(status) = fact {
                running.timed_out = true;
                running.terminated = true;
                send_control(wire, epoch, &status)?;
            }
        }
        let mut first_byte: Option<(u64, u64)> = None;
        for chunk in step.chunks {
            let number = match chunk.stream {
                PipelineStream::Stdout => running.stages.last().map(|stage| stage.stdout),
                PipelineStream::Stderr(index) => {
                    running.stages.get(index).map(|stage| stage.stderr)
                }
            };
            let Some(number) = number else { continue };
            if first_byte.is_none() {
                first_byte = Some((
                    number,
                    monotonic_millis().map_err(|error| error.to_string())?,
                ));
            }
            let header = FrameHeader {
                frame_type: frame_type::DATA,
                direction: Direction::Out,
                stream_number: number,
                byte_offset: chunk.offset,
                payload_length: chunk.bytes.len() as u32,
                incarnation_epoch: epoch,
            };
            wire.send(ChannelSide::Data, &header, &chunk.bytes)?;
        }
        if let Some((number, at)) = first_byte {
            // A graph keeps no per-stream OPEN instant; the interval still
            // starts at the graph creation return.
            if let Some(fact) = crate::dispatch_timing::first_byte_fact(
                &running.operation,
                epoch,
                number,
                running.spawn_returned_at,
                0,
                at,
                running.first_byte_sent,
            ) {
                running.first_byte_sent = true;
                send_control(wire, epoch, &fact)?;
            }
        }
        for stream in step.eofs {
            let number = match stream {
                PipelineStream::Stdout => running.stages.last().map(|stage| stage.stdout),
                PipelineStream::Stderr(index) => {
                    running.stages.get(index).map(|stage| stage.stderr)
                }
            };
            if let Some(number) = number {
                let header = FrameHeader {
                    frame_type: frame_type::EOF,
                    direction: Direction::Out,
                    stream_number: number,
                    byte_offset: running.pipeline.stream_offset(stream),
                    payload_length: 0,
                    incarnation_epoch: epoch,
                };
                wire.send(ChannelSide::Control, &header, &[])?;
            }
        }
        for stream in step.failed {
            // A failed reader is no end of stream: no EOF frame is owed, the
            // exact framed prefix is declared as a gap instead, and the graph
            // remembers the fault so its record never claims complete output.
            if !running.stream_failures.contains(&stream) {
                running.stream_failures.push(stream);
            }
            let number = match stream {
                PipelineStream::Stdout => running.stages.last().map(|stage| stage.stdout),
                PipelineStream::Stderr(index) => {
                    running.stages.get(index).map(|stage| stage.stderr)
                }
            };
            if let Some(number) = number {
                let gap = json!({
                    "v": 1, "epoch": epoch, "kind": "gap",
                    "operationId": running.operation,
                    "streamNumber": number,
                    "direction": "out",
                    "from": running.pipeline.stream_offset(stream),
                    "to": running.pipeline.stream_offset(stream),
                    "cause": "read-failure",
                });
                send_control(wire, epoch, &gap)?;
            }
        }
        for (index, fact) in step.exits {
            running.facts.record(index, fact);
            let payload = stage_exit_payload(
                epoch,
                &running.operation,
                index,
                StageExit::from(fact),
                running.terminated,
                running.timed_out,
                running.facts.at(index),
            );
            send_control(wire, epoch, &payload)?;
        }
        for index in step.lost {
            running.facts.mark_lost(index);
            let payload = json!({
                "v": 1, "epoch": epoch, "kind": "stage-exit",
                "operationId": running.operation, "stageIndex": index,
                "exitCode": null, "signal": null, "coreDump": Value::Null,
                "atNativeMs": monotonic_millis().unwrap_or(0),
                "certainty": "uncertain", "terminated": running.terminated, "timedOut": running.timed_out,
            });
            send_control(wire, epoch, &payload)?;
        }
        if let Some(chunk) = running.stdin_chunk.take() {
            match running.pipeline.write_stdin(&chunk) {
                Ok(n) if n > 0 => {
                    running.stdin_written += n as u64;
                    if n < chunk.len() {
                        running.stdin_chunk = Some(chunk[n..].to_vec());
                    }
                    if let Some(number) = running.stdin_number {
                        let credit = json!({
                            "v": 1, "epoch": epoch, "kind": "credit",
                            "streamNumber": number, "direction": "in", "bytes": n,
                        });
                        send_control(wire, epoch, &credit)?;
                    }
                }
                Ok(_) => running.stdin_chunk = Some(chunk),
                Err(_) => {
                    // The reader's end is gone: every accepted byte past the
                    // written counter is the exact discarded suffix. Account it
                    // under the close-ack rather than draining into the void and
                    // reporting a success that never happened.
                    running.stdin_chunk = None;
                    running.stdin_write_failed = true;
                }
            }
        }
        // A persisted close is applied only when the accepted and written
        // counters reconcile to its fence, or when a write failure or the
        // graph's own end makes further writes impossible. The ack names the
        // exact counters either way; only a reconciled drain is applied.
        if !running.stdin_done && running.stdin_number.is_some() {
            if let Some((request, final_offset)) = running.stdin_close.clone() {
                // A natural graph end settles a pending fence too: nothing
                // more can ever be written once the readers and the writer's
                // child are gone, so an unreconciled fence ends failed rather
                // than pending forever.
                let settled_input = running.stdin_write_failed
                    || running.terminated
                    || running.cancelled
                    || step.finished;
                let reconciled = running.stdin_accepted == final_offset
                    && running.stdin_chunk.is_none()
                    && running.stdin_written == final_offset;
                if reconciled || settled_input {
                    if !running.stdin_write_failed {
                        running.pipeline.close_stdin();
                    }
                    running.stdin_done = true;
                    running.fence_outcome = Some((
                        final_offset,
                        reconciled && !running.stdin_write_failed,
                        running.stdin_accepted,
                        running.stdin_written,
                    ));
                    running.stdin_close = None;
                    let mut ack = json!({
                        "v": 1, "epoch": epoch, "kind": "close-ack",
                        "operationId": running.operation,
                        "streamNumber": running.stdin_number,
                        "direction": "in",
                        "finalOffset": final_offset,
                        "acceptedBytes": running.stdin_accepted,
                        "writtenBytes": running.stdin_written,
                    });
                    ack["requestId"] = json!(request);
                    if reconciled && !running.stdin_write_failed {
                        ack["fence"] = json!("applied");
                    } else {
                        ack["fence"] = json!("failed");
                        ack["discarded"] = json!([{
                            "start": running.stdin_written,
                            "end": running.stdin_accepted,
                        }]);
                    }
                    send_control(wire, epoch, &ack)?;
                }
            }
        }
        if running.consumer.is_some() && !running.terminal_sent {
            let finishing = step.finished || running.terminated || running.cancelled;
            let mut consumer = running.consumer.take().expect("consumer state");
            step_consumer(&mut running, &mut consumer, finishing, wire, epoch)?;
            running.consumer = Some(consumer);
        }
        let consumer_ready = running
            .consumer
            .as_ref()
            .is_none_or(|consumer| consumer.settled() && consumer.stops_complete());
        if step.finished && consumer_ready && !running.terminal_sent {
            running.terminal_sent = true;
            // The graph exit names the final stage's own retained fact, and only
            // once every stage has one (pipeline_service.rs `exit_frame`).
            if running.facts.complete() {
                if let Some(exit) = graph_exit(epoch, &running.operation, &running.facts) {
                    send_control(wire, epoch, &exit)?;
                }
            }
            let terminal = json!({
                "v": 1, "epoch": epoch, "kind": "terminal", "operationId": running.operation,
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
            let (descendants_record, descendants_settled) = descendants_facts(&running.pipeline);
            let managed: Vec<bool> = (0..running.facts.exits.len())
                .map(|index| {
                    running
                        .consumer
                        .as_ref()
                        .is_some_and(|consumer| consumer.managed_exit(index))
                })
                .collect();
            let mut record = terminal_record(
                epoch,
                &running.operation,
                &running.facts,
                &managed,
                running.terminated,
                running.cancelled,
                running.timed_out,
                running.stream_failures.is_empty(),
                running.pipeline.graph_cleanup().1 && descendants_settled,
                descendants_record,
            );
            if let Some(consumer) = running.consumer.as_ref() {
                record["consumer"] = consumer.snapshot();
            }
            send_terminal_record(wire, epoch, &record)?;
        }
        self.running_pipeline = Some(running);
        Ok(())
    }

    fn step(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        self.step_pending(wire, epoch)?;
        self.step_connections(wire, epoch)?;
        self.poll_data(wire, epoch)?;
        self.settle_closes(wire, epoch)?;
        self.step_pipeline(wire, epoch)?;
        self.bytes.step(wire, epoch)?;
        Ok(())
    }

    fn step_pending(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let ids: Vec<String> = self.pending.keys().cloned().collect();
        for id in ids {
            let Some(mut pending) = self.pending.remove(&id) else {
                continue;
            };
            match pending.kind {
                PendingKind::Accept => {
                    let Some(listener_endpoint) = pending.listener_endpoint.as_deref() else {
                        continue;
                    };
                    let Some(listener) = self.listeners.get(listener_endpoint) else {
                        let ack = pipe_failure(
                            epoch,
                            "pipe-accept",
                            &pending.request,
                            &pending.endpoint,
                            "ENDPOINT_CLOSED",
                            "the listener closed",
                        );
                        send_control(wire, epoch, &ack)?;
                        continue;
                    };
                    match listener.listener.accept() {
                        Ok(AcceptPoll::Connected(connection)) => {
                            self.publish(
                                &pending,
                                EndpointIo::Socket(*connection),
                                true,
                                true,
                                wire,
                                epoch,
                            )?;
                        }
                        Ok(AcceptPoll::Pending) => {
                            if now >= pending.deadline_ms {
                                let ack = pipe_failure(
                                    epoch,
                                    "pipe-accept",
                                    &pending.request,
                                    &pending.endpoint,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                );
                                send_control(wire, epoch, &ack)?;
                            } else {
                                self.pending.insert(id, pending);
                            }
                        }
                        Err(error) => {
                            let ack = pipe_failure(
                                epoch,
                                "pipe-accept",
                                &pending.request,
                                &pending.endpoint,
                                map_pipe_code(error.code()),
                                error.message(),
                            );
                            send_control(wire, epoch, &ack)?;
                        }
                    }
                }
                PendingKind::Connect => {
                    let Some(mut connector) = pending.connector.take() else {
                        continue;
                    };
                    match connector.poll() {
                        Ok(ConnectPoll::Connected(connection)) => {
                            self.publish(
                                &pending,
                                EndpointIo::Socket(*connection),
                                true,
                                true,
                                wire,
                                epoch,
                            )?;
                        }
                        Ok(ConnectPoll::Pending) => {
                            if now >= pending.deadline_ms {
                                let ack = pipe_failure(
                                    epoch,
                                    "pipe-connect",
                                    &pending.request,
                                    &pending.endpoint,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                );
                                send_control(wire, epoch, &ack)?;
                            } else {
                                pending.connector = Some(connector);
                                self.pending.insert(id, pending);
                            }
                        }
                        Err(error) => {
                            let ack = pipe_failure(
                                epoch,
                                pending.ack_kind,
                                &pending.request,
                                &pending.endpoint,
                                map_pipe_code(error.code()),
                                error.message(),
                            );
                            send_control(wire, epoch, &ack)?;
                        }
                    }
                }
                PendingKind::FifoOpen => {
                    let Some(fifo) = pending.fifo.as_ref() else {
                        continue;
                    };
                    match fifo.open_writer() {
                        Ok(Some(writer)) => {
                            self.publish(
                                &pending,
                                EndpointIo::FifoWriter(writer),
                                true,
                                false,
                                wire,
                                epoch,
                            )?;
                            if let Some(fifo) = pending.fifo.take() {
                                self.adopt_fifo(&pending.endpoint, fifo);
                            }
                        }
                        Ok(None) => {
                            if now >= pending.deadline_ms {
                                let ack = pipe_failure(
                                    epoch,
                                    "pipe-connect",
                                    &pending.request,
                                    &pending.endpoint,
                                    "DEADLINE_EXPIRED",
                                    "the pipe request deadline elapsed",
                                );
                                send_control(wire, epoch, &ack)?;
                            } else {
                                self.pending.insert(id, pending);
                            }
                        }
                        Err(error) => {
                            let ack = pipe_failure(
                                epoch,
                                "pipe-connect",
                                &pending.request,
                                &pending.endpoint,
                                map_pipe_code(error.code()),
                                error.message(),
                            );
                            send_control(wire, epoch, &ack)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn publish(
        &mut self,
        pending: &PipePending,
        io: EndpointIo,
        opens_in: bool,
        opens_out: bool,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let kind = pending.ack_kind;
        if self.connections.len() >= MAX_PIPE_CONNECTIONS {
            let ack = pipe_failure(
                epoch,
                kind,
                &pending.request,
                &pending.endpoint,
                "CAPACITY_EXCEEDED",
                "the worker connection table is full",
            );
            return send_control(wire, epoch, &ack);
        }
        let number = self.next_stream;
        if number >= 9_007_199_254_740_991 {
            let ack = pipe_failure(
                epoch,
                kind,
                &pending.request,
                &pending.endpoint,
                "STREAM_NUMBER_EXHAUSTED",
                "stream numbers are exhausted",
            );
            return send_control(wire, epoch, &ack);
        }
        self.next_stream += 1;
        let peer = io.peer();
        let owner = (
            self.owner_host.as_str(),
            self.owner_broker.as_str(),
            self.owner_session.as_str(),
            self.owner_generation,
        );
        if opens_out {
            let open = pipe_open(
                epoch,
                number,
                &pending.endpoint,
                Direction::Out,
                owner,
                &self.worker_incarnation,
            );
            send_open(wire, epoch, &open)?;
        }
        if opens_in {
            let open = pipe_open(
                epoch,
                number,
                &pending.endpoint,
                Direction::In,
                owner,
                &self.worker_incarnation,
            );
            send_open(wire, epoch, &open)?;
            let credit = json!({
                "v": 1,
                "epoch": epoch,
                "kind": "credit",
                "streamNumber": number,
                "direction": "in",
                "bytes": PIPE_IN_CREDIT_INITIAL,
            });
            send_control(wire, epoch, &credit)?;
        }
        let ack = match pending.path.as_ref() {
            Some(path) => one_way_ack(
                epoch,
                kind,
                &pending.request,
                &pending.endpoint,
                number,
                peer_json(peer),
                pending.listener_id.as_deref(),
                path,
                opens_out,
            ),
            None => {
                let mut ack = pipe_ack(epoch, kind, &pending.request, &pending.endpoint);
                ack["accepted"] = json!(true);
                ack["streamNumber"] = json!(number);
                ack["peer"] = peer_json(peer);
                if let Some(listener_id) = pending.listener_id.as_ref() {
                    ack["listenerId"] = json!(listener_id);
                }
                ack
            }
        };
        send_control(wire, epoch, &ack)?;
        self.connections.insert(
            pending.endpoint.clone(),
            PipeConnectionState {
                endpoint_id: pending.endpoint.clone(),
                listener_id: pending.listener_id.clone(),
                number,
                io,
                opens_in,
                opens_out,
                out_credit: PIPE_OUT_CREDIT_INITIAL,
                in_credit: PIPE_IN_CREDIT_INITIAL,
                sent_offset: 0,
                accepted: 0,
                written: 0,
                out_eof: !opens_out,
                in_closed: !opens_in,
                inbound: std::collections::VecDeque::new(),
                write_chunk: None,
                failure: None,
                fifo: None,
                closing: None,
                out_unacked: false,
            },
        );
        Ok(())
    }

    /// Keeps the FIFO endpoint alive with the connection published for it.
    fn adopt_fifo(&mut self, endpoint: &str, fifo: FifoEndpoint) {
        if let Some(connection) = self.connections.get_mut(endpoint) {
            connection.fifo = Some(fifo);
        }
    }

    fn step_connections(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        for connection in self.connections.values_mut() {
            if connection.opens_in && !connection.in_closed {
                if connection.write_chunk.is_none() {
                    connection.write_chunk = connection.inbound.pop_front();
                }
                if let Some(chunk) = connection.write_chunk.take() {
                    match connection.io.write_once(&chunk) {
                        Ok(SocketWrite::Written(n)) if n > 0 => {
                            connection.written += n as u64;
                            // The written bytes are returned to the broker as
                            // credit, so the worker's own window grows with them.
                            connection.in_credit =
                                (connection.in_credit + n as u64).min(MAX_PIPE_CREDIT);
                            if n < chunk.len() {
                                connection.write_chunk = Some(chunk[n..].to_vec());
                            }
                            let credit = json!({
                                "v": 1,
                                "epoch": epoch,
                                "kind": "credit",
                                "streamNumber": connection.number,
                                "direction": "in",
                                "bytes": n,
                            });
                            send_control(wire, epoch, &credit)?;
                        }
                        Ok(SocketWrite::Written(_))
                        | Ok(SocketWrite::WouldBlock)
                        | Ok(SocketWrite::Interrupted) => {
                            connection.write_chunk = Some(chunk);
                        }
                        Ok(SocketWrite::Closed) => {
                            connection.in_closed = true;
                            connection.failure = Some("ENDPOINT_BROKEN");
                        }
                        Err(_) => {
                            connection.in_closed = true;
                            connection.failure = Some("ENDPOINT_BROKEN");
                        }
                    }
                }
            }
            if !connection.opens_out
                || connection.out_eof
                || connection.out_unacked
                || connection.out_credit == 0
            {
                continue;
            }
            if !connection.io.readable() {
                continue;
            }
            let window = (connection.out_credit as usize).min(PIPE_READ_CHUNK);
            let mut buffer = vec![0u8; window];
            match connection.io.read_once(&mut buffer) {
                Ok(ReadOutcome::Data(n)) if n > 0 => {
                    let header = FrameHeader {
                        frame_type: frame_type::DATA,
                        direction: Direction::Out,
                        stream_number: connection.number,
                        byte_offset: connection.sent_offset,
                        payload_length: n as u32,
                        incarnation_epoch: epoch,
                    };
                    wire.send(ChannelSide::Data, &header, &buffer[..n])?;
                    connection.sent_offset += n as u64;
                    connection.out_credit = connection.out_credit.saturating_sub(n as u64);
                    connection.out_unacked = true;
                }
                Ok(ReadOutcome::Data(_))
                | Ok(ReadOutcome::WouldBlock)
                | Ok(ReadOutcome::Interrupted) => {}
                Ok(ReadOutcome::Closed) => {
                    let header = FrameHeader {
                        frame_type: frame_type::EOF,
                        direction: Direction::Out,
                        stream_number: connection.number,
                        byte_offset: connection.sent_offset,
                        payload_length: 0,
                        incarnation_epoch: epoch,
                    };
                    wire.send(ChannelSide::Control, &header, &[])?;
                    connection.out_eof = true;
                }
                Err(_) => {
                    connection.out_eof = true;
                    connection.failure = Some("ENDPOINT_BROKEN");
                }
            }
        }
        Ok(())
    }

    fn poll_data(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        for _ in 0..16 {
            let Some((header, payload)) =
                wire.poll_frame(ChannelSide::Data, now.saturating_add(1))?
            else {
                break;
            };
            match header.frame_type {
                frame_type::DATA => {
                    if header.direction != Direction::In {
                        continue;
                    }
                    if let Some(outcome) =
                        self.bytes
                            .accept_stdin(header.stream_number, header.byte_offset, &payload)
                    {
                        if let Err(code) = outcome {
                            send_stream_error(
                                wire,
                                epoch,
                                code,
                                "byte stdin DATA was refused",
                                Some(header.stream_number),
                            )?;
                        }
                        continue;
                    }
                    if let Some(running) = self.running_pipeline.as_mut() {
                        if running.stdin_number == Some(header.stream_number) {
                            if running.stdin_done {
                                send_error(
                                    wire,
                                    epoch,
                                    "STREAM_CLOSED",
                                    "graph stdin DATA arrived after the close was applied",
                                )?;
                                continue;
                            }
                            if header.byte_offset != running.stdin_accepted {
                                send_error(
                                    wire,
                                    epoch,
                                    "STREAM_OFFSET_MISMATCH",
                                    "graph stdin DATA offset disagrees with accepted bytes",
                                )?;
                                continue;
                            }
                            if let Some((_, final_offset)) = running.stdin_close.as_ref() {
                                if header.byte_offset + payload.len() as u64 > *final_offset {
                                    send_error(
                                        wire,
                                        epoch,
                                        "STREAM_OFFSET_MISMATCH",
                                        "graph stdin DATA exceeds the close fence",
                                    )?;
                                    continue;
                                }
                            }
                            running.stdin_accepted += payload.len() as u64;
                            match running.stdin_chunk.as_mut() {
                                Some(chunk) => chunk.extend_from_slice(&payload),
                                None => running.stdin_chunk = Some(payload),
                            }
                            continue;
                        }
                    }
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    if let Some(outcome) = self.terminal.accept_data(
                        header.stream_number,
                        header.byte_offset,
                        &payload,
                    ) {
                        if let Err(code) = outcome {
                            send_error(
                                wire,
                                epoch,
                                code,
                                "terminal input DATA was refused by its lane",
                            )?;
                        }
                        continue;
                    }
                    let Some(connection) = self
                        .connections
                        .values_mut()
                        .find(|connection| connection.number == header.stream_number)
                    else {
                        if header.stream_number >= STREAM_FIRST {
                            send_error(
                                wire,
                                epoch,
                                "STREAM_UNBOUND",
                                "inbound DATA names no live endpoint stream",
                            )?;
                        }
                        continue;
                    };
                    if header.byte_offset != connection.accepted {
                        connection.failure = Some("STREAM_OFFSET_MISMATCH");
                        send_error(
                            wire,
                            epoch,
                            "STREAM_OFFSET_MISMATCH",
                            "inbound DATA offset disagrees with accepted bytes",
                        )?;
                        continue;
                    }
                    if payload.len() as u64 > connection.in_credit {
                        connection.failure = Some("STREAM_CREDIT_TIMEOUT");
                        send_error(
                            wire,
                            epoch,
                            "STREAM_CREDIT_TIMEOUT",
                            "inbound DATA exceeds the granted credit",
                        )?;
                        continue;
                    }
                    connection.in_credit -= payload.len() as u64;
                    connection.accepted += payload.len() as u64;
                    connection.inbound.push_back(payload);
                }
                frame_type::CREDIT => {
                    let value: Value =
                        serde_json::from_slice(&payload).map_err(|error| error.to_string())?;
                    let Some(number) = value.get("streamNumber").and_then(Value::as_u64) else {
                        continue;
                    };
                    let bytes = value.get("bytes").and_then(Value::as_u64).unwrap_or(0);
                    if let Some(connection) = self
                        .connections
                        .values_mut()
                        .find(|connection| connection.number == number)
                    {
                        connection.out_credit =
                            (connection.out_credit + bytes).min(MAX_PIPE_CREDIT);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn grant(&mut self, payload: &[u8]) -> Result<(), String> {
        let value: Value = serde_json::from_slice(payload).map_err(|error| error.to_string())?;
        let Some(number) = value.get("streamNumber").and_then(Value::as_u64) else {
            return Ok(());
        };
        let bytes = value.get("bytes").and_then(Value::as_u64).unwrap_or(0);
        if let Some(connection) = self
            .connections
            .values_mut()
            .find(|connection| connection.number == number)
        {
            connection.out_credit = (connection.out_credit + bytes).min(MAX_PIPE_CREDIT);
        }
        Ok(())
    }

    fn connection_close(
        &mut self,
        plan: PipeClosePlan,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let Some(connection) = self.connections.get_mut(&plan.endpoint) else {
            let mut ack = pipe_ack(
                epoch,
                "pipe-connection-close",
                &plan.request,
                &plan.endpoint,
            );
            ack["accepted"] = json!(true);
            ack["closed"] = json!(true);
            ack["closedDirections"] = json!([]);
            ack["disposition"] = json!("drained");
            ack["discarded"] = json!([]);
            ack["finalOffsetOut"] = json!(0);
            ack["pendingOut"] = json!(false);
            ack["cleanup"] = json!({"complete": true, "certainty": "proved", "pending": []});
            return send_control(wire, epoch, &ack);
        };
        if let Some(number) = plan.stream_number {
            if number != connection.number {
                let ack = pipe_failure(
                    epoch,
                    "pipe-connection-close",
                    &plan.request,
                    &plan.endpoint,
                    "ARGUMENT_INVALID",
                    "streamNumber does not belong to this endpoint",
                );
                return send_control(wire, epoch, &ack);
            }
        }
        if connection.closing.is_some() {
            let mut ack = pipe_ack(
                epoch,
                "pipe-connection-close",
                &plan.request,
                &plan.endpoint,
            );
            ack["accepted"] = json!(true);
            ack["closed"] = json!(false);
            ack["closedDirections"] = json!([]);
            ack["disposition"] = json!("drained");
            ack["discarded"] = json!([]);
            ack["finalOffsetOut"] = json!(connection.sent_offset);
            ack["pendingOut"] = json!(false);
            ack["cleanup"] = json!({"complete": false, "certainty": "uncertain", "pending": ["close-in-flight"]});
            return send_control(wire, epoch, &ack);
        }
        let close_in = plan.direction.is_none() || plan.direction == Some(Direction::In);
        let close_out = plan.direction.is_none() || plan.direction == Some(Direction::Out);
        // The broker's final input offset may name bytes still in flight on the
        // data connection, so the fence is never cut to what has arrived: the
        // lane drains to it, and only the drain deadline ends it short.
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let pending = PendingClose {
            request: plan.request,
            direction: plan.direction,
            close_in: close_in && connection.opens_in && !connection.in_closed,
            close_out,
            fence: plan.final_offset_in.unwrap_or(connection.accepted),
            deadline: plan
                .drain_deadline
                .unwrap_or_else(|| now.saturating_add(CLOSE_FLUSH_MS)),
        };
        if pending.close_in && connection.written < pending.fence && now < pending.deadline {
            connection.closing = Some(pending);
            return Ok(());
        }
        let endpoint = plan.endpoint;
        let (ack, closed) = finish_close(connection, pending, &endpoint, epoch);
        if closed {
            self.connections.remove(&endpoint);
        }
        send_control(wire, epoch, &ack)
    }

    /// The broker acknowledged an endpoint's output frame; the next one may be
    /// read. False when no endpoint owns the stream.
    fn ack_endpoint(&mut self, stream: u64) -> bool {
        match self
            .connections
            .values_mut()
            .find(|connection| connection.number == stream && connection.opens_out)
        {
            Some(connection) => {
                connection.out_unacked = false;
                true
            }
            None => false,
        }
    }

    /// Answers every close whose input fence is now written or whose drain
    /// deadline has passed.
    fn settle_closes(&mut self, wire: &mut Wire, epoch: u64) -> Result<(), String> {
        let now = monotonic_millis().map_err(|error| error.to_string())?;
        let due: Vec<String> = self
            .connections
            .iter()
            .filter(|(_, connection)| {
                connection.closing.as_ref().is_some_and(|pending| {
                    connection.written >= pending.fence || now >= pending.deadline
                })
            })
            .map(|(endpoint, _)| endpoint.clone())
            .collect();
        for endpoint in due {
            let Some(connection) = self.connections.get_mut(&endpoint) else {
                continue;
            };
            let Some(pending) = connection.closing.take() else {
                continue;
            };
            let (ack, closed) = finish_close(connection, pending, &endpoint, epoch);
            if closed {
                self.connections.remove(&endpoint);
            }
            send_control(wire, epoch, &ack)?;
        }
        Ok(())
    }

    fn listener_close(
        &mut self,
        plan: PipeListenerClosePlan,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let removed = self.listeners.remove(&plan.endpoint);
        if removed.is_none() {
            let mut ack = pipe_ack(epoch, "pipe-listener-close", &plan.request, &plan.endpoint);
            ack["listenerId"] = json!(plan.listener);
            ack["accepted"] = json!(true);
            ack["closed"] = json!(true);
            ack["pendingAccepts"] = json!([]);
            ack["closedUndelivered"] = json!(0);
            ack["cleanup"] = json!({"complete": true, "certainty": "proved", "pending": []});
            return send_control(wire, epoch, &ack);
        }
        let mut pending_accepts = Vec::new();
        let ids: Vec<String> = self.pending.keys().cloned().collect();
        for id in ids {
            let belongs = self
                .pending
                .get(&id)
                .is_some_and(|pending| pending.listener_id.as_deref() == Some(&plan.listener));
            if belongs {
                self.pending.remove(&id);
                let ack = pipe_failure(
                    epoch,
                    "pipe-accept",
                    &id,
                    &plan.endpoint,
                    "ENDPOINT_CLOSED",
                    "the listener closed",
                );
                send_control(wire, epoch, &ack)?;
                pending_accepts.push(json!(id));
            }
        }
        // Connections accepted by this listener stay open; the protocol says a
        // listener close never closes an accepted connection.
        let mut ack = pipe_ack(epoch, "pipe-listener-close", &plan.request, &plan.endpoint);
        ack["listenerId"] = json!(plan.listener);
        ack["accepted"] = json!(true);
        ack["closed"] = json!(true);
        ack["pendingAccepts"] = json!(pending_accepts);
        ack["closedUndelivered"] = json!(0);
        ack["cleanup"] = json!({"complete": true, "certainty": "proved", "pending": []});
        send_control(wire, epoch, &ack)
    }

    fn cancel(
        &mut self,
        request: &str,
        endpoint: &str,
        target: &str,
        wire: &mut Wire,
        epoch: u64,
    ) -> Result<(), String> {
        let cancelled = self.pending.remove(target).is_some();
        let mut ack = pipe_ack(epoch, "pipe-cancel", request, endpoint);
        ack["targetRequestId"] = json!(target);
        ack["cancelled"] = json!(cancelled);
        send_control(wire, epoch, &ack)
    }
}

/// Sends one stream binding as an OPEN frame numbered with its stream, as the
/// Windows services do; the broker binds streams only from OPEN frames.
fn send_open(wire: &mut Wire, epoch: u64, open: &Value) -> Result<(), String> {
    let number = open
        .get("streamNumber")
        .and_then(Value::as_u64)
        .ok_or("an open names no stream number")?;
    let bytes = serde_json::to_vec(open).map_err(|error| error.to_string())?;
    let header = FrameHeader {
        frame_type: frame_type::OPEN,
        direction: Direction::Out,
        stream_number: number,
        byte_offset: 0,
        payload_length: bytes.len() as u32,
        incarnation_epoch: epoch,
    };
    wire.send(ChannelSide::Control, &header, &bytes)
}

/// Sends a terminal record on its own frame type, as the Windows services do;
/// the broker settles an operation only from a TERMINAL_RECORD frame.
fn send_terminal_record(wire: &mut Wire, epoch: u64, record: &Value) -> Result<(), String> {
    let bytes = serde_json::to_vec(record).map_err(|error| error.to_string())?;
    let header = FrameHeader {
        frame_type: frame_type::TERMINAL_RECORD,
        direction: Direction::Out,
        stream_number: 0,
        byte_offset: 0,
        payload_length: bytes.len() as u32,
        incarnation_epoch: epoch,
    };
    wire.send(ChannelSide::Control, &header, &bytes)
}

fn send_control(wire: &mut Wire, epoch: u64, value: &Value) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|error| error.to_string())?;
    let header = status_header(epoch, &bytes);
    wire.send(ChannelSide::Control, &header, &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_frames::{CAPABILITY_DETAIL, TERMINAL_UNSERVED_DETAIL};

    #[test]
    fn unsupported_kinds_plan_as_unsupported() {
        assert_eq!(
            plan_control(br#"{"kind":"terminal-pause"}"#).expect("plan"),
            ControlPlan::Unsupported {
                kind: "terminal-pause".to_string()
            }
        );
        // Resize is served now: it plans as a terminal command, and only a kind
        // this worker does not know stays unsupported.
        assert!(matches!(
            plan_control(br#"{"kind":"terminal-resize"}"#).expect("plan"),
            ControlPlan::TerminalResize(_)
        ));
    }

    #[test]
    fn cleanup_and_release_plan_from_bounded_ids() {
        assert_eq!(
            plan_control(br#"{"kind":"cleanup-query","operationId":"op"}"#).expect("plan"),
            ControlPlan::Cleanup {
                operation: "op".to_string()
            }
        );
        assert_eq!(
            plan_control(br#"{"kind":"release","operationId":"op","requestId":"r"}"#)
                .expect("plan"),
            ControlPlan::Release {
                operation: "op".to_string(),
                request: "r".to_string()
            }
        );
        assert!(plan_control(br#"{"kind":"release","operationId":"op"}"#).is_err());
    }

    #[test]
    fn a_clean_group_with_an_escaped_descendant_is_never_proved() {
        assert_eq!(
            cleanup_verdict(false, true, true),
            ("proved", "empty", "complete")
        );
        // An empty group whose census still shows an escape is not proof.
        assert_eq!(
            cleanup_verdict(false, true, false),
            ("uncertain", "unknown", "pending")
        );
        assert_eq!(
            cleanup_verdict(true, true, false),
            ("uncertain", "unknown", "pending")
        );
        assert_eq!(
            cleanup_verdict(false, false, false),
            ("uncertain", "unknown", "pending")
        );
        assert_eq!(
            cleanup_verdict(true, false, false),
            ("uncertain", "active", "pending")
        );
    }

    /// Cooperative stop for an escaped setsid fixture: Drop writes the stop
    /// file so success and unwind (including a poll-timeout panic) both release
    /// the child. The child also self-exits after a few seconds as a backstop.
    /// No numeric-PID kill: that races with PID reuse after `live()`.
    struct EscapeStop {
        stop: PathBuf,
    }

    impl EscapeStop {
        fn create() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "nr-setsid-stop-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            std::fs::create_dir_all(&dir).expect("escape stop dir");
            let stop = dir.join("stop");
            let _ = std::fs::remove_file(&stop);
            Self { stop }
        }

        fn shell_path(&self) -> String {
            let raw = self.stop.to_string_lossy();
            assert!(
                !raw.contains('\''),
                "escape stop path must not contain a single quote: {raw}"
            );
            format!("'{raw}'")
        }
    }

    impl Drop for EscapeStop {
        fn drop(&mut self) {
            // Leave the file in place so the waiter can observe it; the unique
            // temp dir is per-test and the child exits within the backstop.
            let _ = std::fs::write(&self.stop, b"stop");
        }
    }

    #[test]
    fn a_reaped_leader_does_not_settle_a_setsid_descendant() {
        let environment = Environment::Inherited;
        // Stop file lives for the whole test; Drop signals even on panic.
        let escape_stop = EscapeStop::create();
        let stop_arg = escape_stop.shell_path();
        // The descendant stays in the leader's group for 200 ms before it
        // calls setsid: the advance that observes the leader's exit still has
        // a real member, and afterwards only the remembered identity is left.
        // After setsid it waits on the stop file (8 s self-exit backstop) so
        // the poll can observe a live escape without a PID kill.
        #[cfg(target_os = "macos")]
        let script = format!(
            concat!(
                "perl -MPOSIX -e '",
                "select(undef,undef,undef,0.2); POSIX::setsid(); ",
                "my $s=$ARGV[0]; my $d=time()+8; ",
                "while (time()<$d) {{ exit 0 if -e $s; select(undef,undef,undef,0.05); }}",
                "' {stop} >/dev/null 2>&1 &"
            ),
            stop = stop_arg
        );
        // Linux discovers an escaped child through the leader's live parent
        // chain. Keep the shell reading stdin until the test observes it.
        // Same cooperative stop: terminate() cannot reach a setsid escape, and
        // a poll timeout would otherwise leave sleep-until-backstop running.
        #[cfg(target_os = "linux")]
        let script = format!(
            concat!(
                "perl -MPOSIX -e '",
                "POSIX::setsid() != -1 or die; ",
                "my $s=$ARGV[0]; my $d=time()+8; ",
                "while (time()<$d) {{ exit 0 if -e $s; select(undef,undef,undef,0.05); }}",
                "' {stop} </dev/null >/dev/null 2>&1 & read -r done || :"
            ),
            stop = stop_arg
        );
        let args = vec![OsString::from("-c"), OsString::from(script)];
        let stages = [PipelineStage {
            program: std::path::Path::new("/bin/sh"),
            args: &args,
            cwd: None,
            environment: &environment,
            capture_stderr: false,
            deadline_native_ms: None,
        }];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: if cfg!(target_os = "linux") {
                PipelineStdin::Pipe
            } else {
                PipelineStdin::Closed
            },
            deadline_ms: None,
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        #[cfg(target_os = "linux")]
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                pipeline.advance().expect("advance while the leader is live");
                let (facts, _) = descendants_facts(&pipeline);
                if facts["detachedUncertain"].as_u64().unwrap_or(0) > 0 {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "{facts}");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            pipeline.close_stdin();
        }
        // Poll the observable condition instead of a fixed wall-clock window:
        // a slow host can still be inside the pre-setsid sleep after 500 ms.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let (facts, settled) = loop {
            pipeline.advance().expect("advance");
            let (facts, settled) = descendants_facts(&pipeline);
            if pipeline.graph_cleanup().1
                && facts["detachedUncertain"].as_u64().unwrap_or(0) > 0
            {
                break (facts, settled);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for an empty group with a remembered escape: {facts}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert!(
            pipeline.graph_cleanup().1,
            "the leader's own group is empty: {facts}"
        );
        assert!(
            facts["detachedUncertain"].as_u64().unwrap_or(0) > 0,
            "the escaped descendant is remembered: {facts}"
        );
        assert!(!settled, "an empty group with an escape is not settled");
        let _ = pipeline.terminate();
        // escape_stop drops here (and on unwind): writes the stop file so the
        // escaped waiter exits without a numeric-PID signal.
        drop(escape_stop);
    }

    #[test]
    fn frame_reassembly_handles_partial_chunks() {
        let header = status_header(3, b"ok");
        let mut bytes = header.encode().to_vec();
        bytes.extend_from_slice(b"ok");
        let mut buffer = bytes[..HEADER_LEN + 1].to_vec();
        assert!(take_frame(&mut buffer).expect("partial").is_none());
        buffer.push(bytes[HEADER_LEN + 1]);
        let (decoded, payload) = take_frame(&mut buffer).expect("frame").expect("complete");
        assert_eq!(decoded.frame_type, frame_type::STATUS);
        assert_eq!(payload, b"ok");
        assert!(buffer.is_empty());
    }

    #[test]
    fn hello_payload_is_honest_and_protocol_v1() {
        let config = Config {
            host_id: "h".into(),
            broker_instance: "b".into(),
            session_id: "s".into(),
            generation: 4,
            worker_incarnation: "i".into(),
            incarnation_epoch: 9,
            nonce: Some("n".into()),
            outer_scope: OuterScope::ProcessGroup,
        };
        let bytes = hello_payload(&config, CleanupKind::ProcessGroup, None, true).expect("hello");
        let value: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(value["protocolVersion"], "1.0");
        assert_eq!(value["cleanup"]["scope"], "process-group");
        assert_eq!(value["cleanup"]["certainty"], "uncertain");
        assert_eq!(value["capabilities"]["terminal"], true);
        assert_eq!(value["capabilities"]["pipelines"], true);
        assert_eq!(value["capabilities"]["userPipes"], true);
        assert_eq!(value["capabilities"]["oneWayPipes"], true);
        assert!(value["capabilities"]["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("FIFO")));
        assert!(
            !value["capabilities"]["detail"]
                .as_str()
                .expect("detail")
                .contains("not served"),
            "the serving artifact explains no omission"
        );
        assert_eq!(value["platform"]["os"], NATIVE_TARGET);
    }

    #[test]
    fn an_unserved_artifact_declares_terminal_false_and_says_why() {
        let config = Config {
            host_id: "h".into(),
            broker_instance: "b".into(),
            session_id: "s".into(),
            generation: 4,
            worker_incarnation: "i".into(),
            incarnation_epoch: 9,
            nonce: Some("n".into()),
            outer_scope: OuterScope::ProcessGroup,
        };
        let bytes = hello_payload(&config, CleanupKind::ProcessGroup, None, false).expect("hello");
        let value: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(value["capabilities"]["terminal"], false);
        let detail = value["capabilities"]["detail"].as_str().expect("detail");
        assert!(detail.starts_with(CAPABILITY_DETAIL), "{detail}");
        assert!(detail.ends_with(TERMINAL_UNSERVED_DETAIL), "{detail}");
        assert!(detail.contains("Linux and macOS"), "{detail}");
    }

    #[test]
    fn hello_cleanup_follows_the_delegation_actually_available() {
        let config = Config {
            host_id: "h".into(),
            broker_instance: "b".into(),
            session_id: "s".into(),
            generation: 4,
            worker_incarnation: "i".into(),
            incarnation_epoch: 9,
            nonce: Some("n".into()),
            outer_scope: OuterScope::ProcessGroup,
        };
        let cgroup = hello_payload(&config, CleanupKind::Cgroup, None, true).expect("hello");
        let value: Value = serde_json::from_slice(&cgroup).expect("json");
        assert_eq!(value["cleanup"]["scope"], "cgroup");
        assert_eq!(value["cleanup"]["certainty"], "supported");
        let group = hello_payload(&config, CleanupKind::ProcessGroup, None, true).expect("hello");
        let value: Value = serde_json::from_slice(&group).expect("json");
        assert_eq!(value["cleanup"]["scope"], "process-group");
        assert_eq!(value["cleanup"]["certainty"], "uncertain");
    }

    fn outer_scope_config(scope: OuterScope) -> Config {
        Config {
            host_id: "h".into(),
            broker_instance: "b".into(),
            session_id: "s".into(),
            generation: 4,
            worker_incarnation: "i".into(),
            incarnation_epoch: 9,
            nonce: Some("n".into()),
            outer_scope: scope,
        }
    }

    #[test]
    fn the_outer_scope_flag_never_defaults_to_a_cgroup() {
        assert_eq!(OuterScope::parse(None), OuterScope::ProcessGroup);
        assert_eq!(OuterScope::parse(Some("")), OuterScope::ProcessGroup);
        assert_eq!(OuterScope::parse(Some("CGROUP")), OuterScope::ProcessGroup);
        assert_eq!(
            OuterScope::parse(Some("cgroup-v2")),
            OuterScope::ProcessGroup
        );
        assert_eq!(OuterScope::parse(Some("cgroup ")), OuterScope::ProcessGroup);
        assert_eq!(
            OuterScope::parse(Some("process-group")),
            OuterScope::ProcessGroup
        );
        assert_eq!(OuterScope::parse(Some("cgroup")), OuterScope::Cgroup);
    }

    #[test]
    fn a_process_group_placement_never_probes_for_a_delegation() {
        // The launcher said process-group, so no probe runs at all: a host whose
        // discover_scope would succeed still answers with the floor and no note.
        let (delegation, reason) = Delegation::probe(OuterScope::ProcessGroup);
        assert!(matches!(delegation, Delegation::None));
        assert!(
            reason.is_none(),
            "a decided floor needs no degradation note"
        );
        assert_eq!(delegation.cleanup_kind().scope(), "process-group");
    }

    #[test]
    fn a_cgroup_placement_claims_a_cgroup_only_when_the_scope_is_discoverable() {
        let (delegation, reason) = Delegation::probe(OuterScope::Cgroup);
        match &delegation {
            Delegation::Available(_) => {
                assert!(reason.is_none(), "a real scope needs no degradation note");
                assert_eq!(delegation.cleanup_kind().scope(), "cgroup");
            }
            Delegation::None => {
                // No delegated scope on this host: the claim must degrade, say
                // why, and never publish a cgroup it does not own.
                let reason = reason.expect("a degraded cgroup claim carries its reason");
                assert!(reason.contains("process-group"), "{reason}");
                assert_eq!(delegation.cleanup_kind().scope(), "process-group");
            }
        }
    }

    #[test]
    fn a_degraded_placement_is_recorded_in_the_hello_detail() {
        let config = outer_scope_config(OuterScope::Cgroup);
        let hello = hello_payload(
            &config,
            CleanupKind::ProcessGroup,
            Some("the launcher named a cgroup but none is discoverable"),
            true,
        )
        .expect("hello");
        let value: Value = serde_json::from_slice(&hello).expect("json");
        let detail = value["capabilities"]["detail"].as_str().expect("detail");
        assert!(detail.starts_with(CAPABILITY_DETAIL));
        assert!(detail.ends_with("the launcher named a cgroup but none is discoverable"));
        assert_eq!(value["cleanup"]["scope"], "process-group");
        let plain = hello_payload(&config, CleanupKind::ProcessGroup, None, true).expect("hello");
        let plain: Value = serde_json::from_slice(&plain).expect("json");
        assert_eq!(plain["capabilities"]["detail"], CAPABILITY_DETAIL);
    }

    #[test]
    fn pipe_plans_parse_listen_accept_connect_and_close() {
        match plan_control(br#"{"kind":"pipe-listen","requestId":"r1","endpointId":"e1","listenerId":"l1","maxConnections":8,"endpoint":{"kind":"unix-socket","path":"/tmp/x.sock"}}"#).expect("listen") {
            ControlPlan::PipeListen(plan) => {
                assert_eq!(plan.listener, "l1");
                assert_eq!(plan.max_connections, 8);
                assert_eq!(plan.target, EndpointTarget::Socket(PathBuf::from("/tmp/x.sock")));
            }
            _ => panic!("listen plan"),
        }
        match plan_control(br#"{"kind":"pipe-listen","requestId":"r1","endpointId":"e1","listenerId":"l1","endpoint":{"kind":"local","name":"demo"}}"#).expect("local") {
            ControlPlan::PipeListen(plan) => assert_eq!(plan.target, EndpointTarget::Local("demo".into())),
            _ => panic!("local plan"),
        }
        match plan_control(br#"{"kind":"pipe-accept","requestId":"r2","endpointId":"e1","listenerId":"l1","deadlineNativeMs":1234}"#).expect("accept") {
            ControlPlan::PipeAccept(plan) => {
                assert_eq!(plan.listener.as_deref(), Some("l1"));
                assert_eq!(plan.deadline_ms, 1234);
            }
            _ => panic!("accept plan"),
        }
        match plan_control(br#"{"kind":"pipe-connect","requestId":"r3","endpointId":"e2","deadlineNativeMs":7,"endpoint":{"kind":"local","name":"demo"}}"#).expect("connect") {
            ControlPlan::PipeConnect(plan) => assert_eq!(plan.target, Some(EndpointTarget::Local("demo".into()))),
            _ => panic!("connect plan"),
        }
        match plan_control(br#"{"kind":"pipe-connection-close","requestId":"r4","endpointId":"e2","direction":"in","finalOffsetIn":9}"#).expect("close") {
            ControlPlan::PipeConnectionClose(plan) => {
                assert_eq!(plan.direction, Some(Direction::In));
                assert_eq!(plan.final_offset_in, Some(9));
            }
            _ => panic!("close plan"),
        }
        match plan_control(br#"{"kind":"pipe-listener-close","requestId":"r5","endpointId":"e1","listenerId":"l1"}"#).expect("listener close") {
            ControlPlan::PipeListenerClose(plan) => assert_eq!(plan.listener, "l1"),
            _ => panic!("listener close plan"),
        }
        match plan_control(
            br#"{"kind":"pipe-cancel","requestId":"r6","endpointId":"e1","targetRequestId":"r2"}"#,
        )
        .expect("cancel")
        {
            ControlPlan::PipeCancel { target, .. } => assert_eq!(target, "r2"),
            _ => panic!("cancel plan"),
        }
    }

    #[test]
    fn pipe_plans_parse_fifo_directions_and_refuse_windows_pipe() {
        match plan_control(br#"{"kind":"pipe-listen","requestId":"r","endpointId":"e","listenerId":"l","endpoint":{"kind":"fifo","path":"/tmp/f","direction":"read"}}"#).expect("fifo read") {
            ControlPlan::PipeListen(plan) => assert_eq!(
                plan.target,
                EndpointTarget::Fifo {
                    path: PathBuf::from("/tmp/f"),
                    read: true,
                }
            ),
            _ => panic!("fifo read plan"),
        }
        match plan_control(br#"{"kind":"pipe-connect","requestId":"r","endpointId":"e","deadlineNativeMs":5,"endpoint":{"kind":"fifo","path":"/tmp/f","direction":"write"}}"#).expect("fifo write") {
            ControlPlan::PipeConnect(plan) => assert!(matches!(
                plan.target,
                Some(EndpointTarget::Fifo { read: false, .. })
            )),
            _ => panic!("fifo write plan"),
        }
        assert!(plan_control(br#"{"kind":"pipe-listen","requestId":"r","endpointId":"e","listenerId":"l","endpoint":{"kind":"fifo","path":"/tmp/f"}}"#).is_err());
        assert!(plan_control(br#"{"kind":"pipe-listen","requestId":"r","endpointId":"e","listenerId":"l","endpoint":{"kind":"fifo","path":"/tmp/f","direction":"sideways"}}"#).is_err());
        match plan_control(br#"{"kind":"pipe-connect","requestId":"r","endpointId":"e","deadlineNativeMs":1,"endpoint":{"kind":"windows-pipe","path":"x"}}"#).expect("windows refuse") {
            ControlPlan::PipeRefused { code, .. } => assert_eq!(code, "ENDPOINT_UNSUPPORTED"),
            _ => panic!("expected a refusal plan"),
        }
    }

    #[test]
    fn pipe_plans_require_bounded_ids_and_deadlines() {
        assert!(plan_control(
            br#"{"kind":"pipe-accept","requestId":"r","endpointId":"e","listenerId":"l"}"#
        )
        .is_err());
        assert!(plan_control(br#"{"kind":"pipe-listen","requestId":"","endpointId":"e","listenerId":"l","endpoint":{"kind":"local","name":"x"}}"#).is_err());
        assert!(plan_control(br#"{"kind":"pipe-listen","requestId":"r","endpointId":"e","listenerId":"l","maxConnections":0,"endpoint":{"kind":"local","name":"x"}}"#).is_err());
        assert!(plan_control(br#"{"kind":"pipe-connection-close","requestId":"r","endpointId":"e","direction":"sideways"}"#).is_err());
        assert!(
            plan_control(br#"{"kind":"pipe-cancel","requestId":"r","endpointId":"e"}"#).is_err()
        );
    }

    #[test]
    fn a_pipeline_reserve_allocates_unique_numbers_in_matrix_order() {
        let modes = [PipelineStdinMode::Pipe, PipelineStdinMode::Pipe];
        let mut next = STREAM_FIRST;
        let (stages, stdin) = allocate_pipeline_streams(&modes, &mut next).expect("allocate");
        assert_eq!(stdin, Some(1));
        assert_eq!(
            stages,
            vec![
                ReservedStage {
                    stdin: Some(1),
                    stdout: 2,
                    stderr: 3,
                },
                ReservedStage {
                    stdin: Some(4),
                    stdout: 5,
                    stderr: 6,
                },
            ]
        );
        assert_eq!(next, 7);
    }

    #[test]
    fn a_pipeline_without_pipe_stdin_reserves_one_number_fewer() {
        let modes = [PipelineStdinMode::Closed, PipelineStdinMode::Pipe];
        let mut next = STREAM_FIRST;
        let (stages, stdin) = allocate_pipeline_streams(&modes, &mut next).expect("allocate");
        assert_eq!(stdin, None);
        // Matrix order, as with piped stdin and as the Windows service numbers
        // a graph: stage 0 takes stdout and stderr first, then stage 1 its
        // stdin, stdout and stderr.
        assert_eq!(
            stages,
            vec![
                ReservedStage {
                    stdin: None,
                    stdout: 1,
                    stderr: 2,
                },
                ReservedStage {
                    stdin: Some(3),
                    stdout: 4,
                    stderr: 5,
                },
            ]
        );
        assert_eq!(next, 6);
    }

    #[test]
    fn a_reserve_ack_echoes_the_matrix_the_compatibility_streams_and_credit() {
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
        let ack = reserve_ack(9, 1, "inc", "r", "op", &stages, Some(3), false);
        assert_eq!(ack["kind"], "reserve-ack");
        assert_eq!(ack["reservationId"], 1);
        assert_eq!(ack["workerIncarnation"], "inc");
        assert_eq!(ack["graph"]["stages"][1]["stdin"], 6);
        assert_eq!(ack["streams"]["stdin"], 3);
        assert_eq!(ack["streams"]["stdout"], 7);
        assert_eq!(ack["streams"]["stderr"], 5);
        assert_eq!(ack["outputCredit"]["stdout"]["maxBatchBytes"], 65_536);
        assert_eq!(
            ack["outputCredit"]["stderr"].as_array().map(Vec::len),
            Some(2)
        );
        // Stage caps are negotiated by every graph reserve; consumer relay is not.
        assert_eq!(ack["pipelineStageDeadlines"], 1);
        assert!(ack.get("pipelineConsumerRelay").is_none());
    }

    #[test]
    fn reserve_plans_validate_graph_rows_and_refuse_consumer_relay() {
        let plan = plan_control(br#"{"kind":"reserve","requestId":"r","operationId":"op","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"pipe"},{"index":1,"stdin":"pipe"}]}}"#).expect("reserve");
        match plan {
            ControlPlan::ReservePipeline { stages, .. } => assert_eq!(
                stages,
                vec![PipelineStdinMode::Pipe, PipelineStdinMode::Pipe]
            ),
            _ => panic!("reserve plan"),
        }
        assert!(plan_control(br#"{"kind":"reserve","requestId":"r","operationId":"op","graph":{"kind":"pipeline","stages":[{"index":1,"stdin":"pipe"}]}}"#).is_err());
        assert!(plan_control(br#"{"kind":"reserve","requestId":"r","operationId":"op","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"pipe"},{"index":1,"stdin":"closed"}]}}"#).is_err());
        match plan_control(br#"{"kind":"reserve","requestId":"r","operationId":"op","completion":"consumer","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"pipe"}]}}"#).expect("consumer") {
            ControlPlan::ReservePipeline { completion, .. } => {
                assert_eq!(completion, PipelineCompletion::Consumer)
            }
            _ => panic!("consumer reserve plan"),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_terminal_reserve_plans_to_the_terminal_module() {
        let plan = plan_control(
            br#"{"kind":"reserve","requestId":"rt","operationId":"opt","terminal":{"version":1,"cols":80,"rows":24,"stdin":"pipe"}}"#,
        )
        .expect("reserve");
        match plan {
            ControlPlan::ReserveTerminal(plan) => {
                assert_eq!(plan.request, "rt");
                assert_eq!(plan.operation, "opt");
                assert_eq!(
                    plan.outcome,
                    unix_terminal::Outcome::Admit {
                        geometry: unix_terminal::Geometry { cols: 80, rows: 24 },
                        stdin: unix_terminal::StdinMode::Pipe,
                    }
                );
            }
            other => panic!("terminal reserve planned as {other:?}"),
        }
    }

    #[test]
    fn spawn_pipeline_plans_parse_rows_and_environment() {
        let plan = plan_control(br#"{"kind":"spawn-pipeline","requestId":"r","operationId":"op","reservationId":"7","deadlineNativeMs":5000,"stdin":{"mode":"pipe"},"stages":[{"index":0,"executable":"/bin/echo","argv":["hi"],"cwd":"/tmp","env":{"A":"1"}},{"index":1,"executable":"/bin/cat","argv":[],"cwd":"/tmp","env":{}}]}"#).expect("spawn");
        match plan {
            ControlPlan::SpawnPipeline {
                reservation,
                deadline_ms,
                stdin,
                stages,
                ..
            } => {
                assert_eq!(reservation, "7");
                assert_eq!(deadline_ms, 5000);
                assert_eq!(stdin, PipelineStdinMode::Pipe);
                assert_eq!(stages.len(), 2);
                assert_eq!(stages[0].program, PathBuf::from("/bin/echo"));
                assert_eq!(stages[0].args, vec![OsString::from("hi")]);
                assert_eq!(
                    stages[0].environment,
                    vec![(OsString::from("A"), OsString::from("1"))]
                );
                assert!(stages[1].environment.is_empty());
                assert_eq!(stages[0].deadline_native_ms, None);
            }
            _ => panic!("spawn plan"),
        }
        match plan_control(br#"{"kind":"spawn-pipeline","requestId":"r","operationId":"op","reservationId":"7","deadlineNativeMs":5000,"stdin":{"mode":"pipe"},"stages":[{"index":0,"executable":"/bin/echo","deadlineNativeMs":4000},{"index":1,"executable":"/bin/cat","deadlineNativeMs":null}]}"#).expect("stage caps") {
            ControlPlan::SpawnPipeline { stages, .. } => {
                assert_eq!(stages[0].deadline_native_ms, Some(4_000));
                assert_eq!(stages[1].deadline_native_ms, None);
            }
            _ => panic!("stage cap plan"),
        }
        assert!(plan_control(br#"{"kind":"spawn-pipeline","requestId":"r","operationId":"op","reservationId":"7","deadlineNativeMs":5000,"stdin":{"mode":"pipe"},"stages":[{"index":0,"executable":"/bin/echo","deadlineNativeMs":0}]}"#).is_err());
        assert!(plan_control(br#"{"kind":"spawn-pipeline","requestId":"r","operationId":"op","reservationId":"7","deadlineNativeMs":5000,"stdin":{"mode":"pipe"},"stages":[{"index":1,"executable":"/bin/cat"}]}"#).is_err());
        match plan_control(br#"{"kind":"spawn-pipeline","requestId":"r","operationId":"op","reservationId":"7","completion":"consumer","deadlineNativeMs":5000,"stdin":{"mode":"pipe"},"stages":[{"index":0,"executable":"/bin/cat"}]}"#).expect("consumer") {
            ControlPlan::SpawnPipeline { completion, .. } => {
                assert_eq!(completion, PipelineCompletion::Consumer)
            }
            _ => panic!("consumer spawn plan"),
        }
    }

    #[test]
    fn spawn_rows_report_launched_failed_and_not_launched() {
        let rows = pipeline_spawn_rows(3, &[0], Some(1), &[2], "boom");
        assert_eq!(rows[0]["state"], "launched");
        assert_eq!(rows[0]["error"], Value::Null);
        assert_eq!(rows[1]["state"], "failed");
        assert_eq!(rows[1]["error"]["code"], "NATIVE_ERROR");
        assert_eq!(rows[1]["error"]["phase"], "launch");
        assert_eq!(rows[2]["state"], "not-launched");
        assert_eq!(rows[2]["error"], Value::Null);
        let success = pipeline_spawn_rows(2, &[0, 1], None, &[], "");
        assert_eq!(success[1]["state"], "launched");
    }

    #[test]
    fn a_reaped_exit_fact_is_retained_on_the_claim_until_publication() {
        let mut facts = StageFacts::new(2);
        facts.record(0, ExitFact::Exited { code: 7 });
        facts.mark_lost(1);
        assert_eq!(facts.exit(0), Some(ExitFact::Exited { code: 7 }));
        assert_eq!(facts.exit(1), None);
        assert!(facts.lost[1]);
        // Recording a later fact replaces only its own slot.
        facts.record(
            0,
            ExitFact::Signaled {
                signal: 9,
                core_dumped: false,
            },
        );
        assert_eq!(
            facts.exit(0),
            Some(ExitFact::Signaled {
                signal: 9,
                core_dumped: false
            })
        );
    }

    /// Exact mirror of the TS OPEN rules for a pipeline stream
    /// (native-process-backend.ts:6283-6347).
    fn open_satisfies_pipeline_rules(
        open: &Value,
        kind: &str,
        direction: &str,
        owner: (&str, &str, &str, u64),
        incarnation: &str,
    ) -> bool {
        open["kind"] == "open"
            && open["media"] == "bytes"
            && open["endpointId"] == Value::Null
            && open["owner"]["hostId"] == owner.0
            && open["owner"]["brokerInstance"] == owner.1
            && open["owner"]["sessionId"] == owner.2
            && open["owner"]["generation"] == owner.3
            && open["workerIncarnation"] == incarnation
            && open["kindName"] == kind
            && open["direction"] == direction
            && open["halfClose"] == "unsupported"
    }

    #[test]
    fn every_pipeline_open_satisfies_the_ts_open_rules() {
        let owner = ("h", "b", "s", 4);
        let incarnation = "inc";
        let stdout = pipeline_open(
            9,
            7,
            "op",
            "process-stdout",
            Direction::Out,
            owner,
            incarnation,
        );
        let stderr = pipeline_open(
            9,
            8,
            "op",
            "process-stderr",
            Direction::Out,
            owner,
            incarnation,
        );
        let stdin = pipeline_open(
            9,
            3,
            "op",
            "process-stdin",
            Direction::In,
            owner,
            incarnation,
        );
        assert!(open_satisfies_pipeline_rules(
            &stdout,
            "process-stdout",
            "out",
            owner,
            incarnation
        ));
        assert!(open_satisfies_pipeline_rules(
            &stderr,
            "process-stderr",
            "out",
            owner,
            incarnation
        ));
        assert!(open_satisfies_pipeline_rules(
            &stdin,
            "process-stdin",
            "in",
            owner,
            incarnation
        ));
        assert_eq!(stdout["operationId"], "op");
        assert_eq!(stdout["streamNumber"], 7);
        // The former pipeline-* kinds and a missing owner are both violations.
        assert!(!open_satisfies_pipeline_rules(
            &stdout,
            "pipeline-stdout",
            "out",
            owner,
            incarnation
        ));
        assert!(!open_satisfies_pipeline_rules(
            &stdout,
            "process-stdout",
            "in",
            owner,
            incarnation
        ));
        assert!(!open_satisfies_pipeline_rules(
            &stdout,
            "process-stdout",
            "out",
            ("other", "b", "s", 4),
            incarnation
        ));
    }

    #[test]
    fn stage_exit_payload_keeps_exit_codes_and_signals_distinct() {
        let exited = stage_exit_payload(
            9,
            "op",
            1,
            StageExit::Exited { code: 3 },
            false,
            false,
            1_234,
        );
        assert_eq!(exited["kind"], "stage-exit");
        assert_eq!(exited["stageIndex"], 1);
        assert_eq!(exited["exitCode"], 3);
        assert_eq!(exited["signal"], Value::Null);
        assert_eq!(exited["coreDump"], false);
        assert_eq!(exited["certainty"], "proved");
        let signaled = stage_exit_payload(
            9,
            "op",
            0,
            StageExit::Signaled {
                signal: "SIGKILL".to_string(),
                core_dumped: true,
            },
            true,
            false,
            1_234,
        );
        assert_eq!(signaled["exitCode"], Value::Null);
        assert_eq!(signaled["signal"], "SIGKILL");
        assert_eq!(signaled["coreDump"], true);
        assert_eq!(signaled["terminated"], true);
    }

    #[test]
    fn a_deadline_status_names_its_source_and_exact_tied_set() {
        let graph = deadline_status(9, "op", "graph", &[], 5_000, 5_010);
        assert_eq!(graph["kind"], "deadline");
        assert_eq!(graph["source"], "graph");
        assert_eq!(graph["stageIndices"], json!([]));
        assert_eq!(graph["deadlineNativeMs"], 5_000);
        assert_eq!(graph["atNativeMs"], 5_010);
        let stage = deadline_status(9, "op", "stage", &[0, 2], 4_000, 4_020);
        assert_eq!(stage["source"], "stage");
        assert_eq!(stage["stageIndices"], json!([0, 2]));
        assert_eq!(stage["deadlineNativeMs"], 4_000);
        assert_eq!(stage["atNativeMs"], 4_020);
    }

    #[test]
    fn terminal_record_is_not_settled_until_every_stage_is_settled_or_lost() {
        let mut facts = StageFacts::new(2);
        facts.record(0, ExitFact::Exited { code: 0 });
        let pending = terminal_record(
            9,
            "op",
            &facts,
            &[],
            false,
            false,
            false,
            false,
            false,
            Value::Null,
        );
        assert_eq!(pending["stagesComplete"], false);
        assert_eq!(pending["cleanup"]["finalization"], "pending");
        facts.record(1, ExitFact::Exited { code: 0 });
        let settled = terminal_record(
            9,
            "op",
            &facts,
            &[],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(settled["stagesComplete"], true);
        assert_eq!(settled["cause"]["kind"], "completed");
        assert_eq!(settled["cleanup"]["finalization"], "complete");
        assert_eq!(settled["cleanup"]["jobEmptiness"], "empty");
        assert_eq!(pending["cleanup"]["jobEmptiness"], "unknown");
        let mut lost = StageFacts::new(1);
        lost.mark_lost(0);
        let lost_record = terminal_record(
            9,
            "op",
            &lost,
            &[],
            false,
            false,
            false,
            true,
            false,
            Value::Null,
        );
        assert_eq!(lost_record["cause"]["kind"], "failed");
        // A lost stage settles the graph but never completes it: the broker
        // refuses a complete record with an unobserved exit.
        assert_eq!(lost_record["stagesComplete"], false);
        assert_eq!(lost_record["cleanup"]["finalization"], "complete");
        assert_eq!(lost_record["stages"][0]["certainty"], "uncertain");
        assert_eq!(graph_exit(9, "op", &lost), None);
    }

    #[test]
    fn only_a_completed_retirement_manages_its_target() {
        let mut consumer = ConsumerState::new(2);
        consumer.targeted[0] = true;
        assert!(
            !consumer.managed_exit(0),
            "a target with no stop yet is not managed"
        );
        consumer.stops[0] = Some(ConsumerStopState {
            decision_sequence: 1,
            revision: 1,
            status: "requested",
            payload: Value::Null,
        });
        assert!(!consumer.managed_exit(0), "a requested stop is not proved");
        consumer.stops[0] = Some(ConsumerStopState {
            decision_sequence: 1,
            revision: 2,
            status: "completed",
            payload: Value::Null,
        });
        assert!(consumer.managed_exit(0));
        assert!(
            !consumer.managed_exit(1),
            "an untargeted stage is never managed"
        );
    }

    #[test]
    fn a_managed_signal_death_never_fails_the_graph() {
        let mut facts = StageFacts::new(2);
        facts.record(
            0,
            ExitFact::Signaled {
                signal: 9,
                core_dumped: false,
            },
        );
        facts.record(1, ExitFact::Exited { code: 0 });
        let completed = terminal_record(
            9,
            "op",
            &facts,
            &[true, false],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(completed["cause"]["kind"], "completed");
        assert_eq!(completed["stages"][0]["signal"], "SIGKILL");
        let failed = terminal_record(
            9,
            "op",
            &facts,
            &[false, false],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(failed["cause"]["kind"], "failed");
        facts.record(1, ExitFact::Exited { code: 3 });
        let mixed = terminal_record(
            9,
            "op",
            &facts,
            &[true, false],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(
            mixed["cause"]["kind"], "failed",
            "an ordinary failure outside the managed set still fails the graph"
        );
        facts.record(1, ExitFact::Exited { code: 0 });
        facts.mark_lost(1);
        let lost = terminal_record(
            9,
            "op",
            &facts,
            &[true, true],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(
            lost["cause"]["kind"], "failed",
            "no retirement excuses a lost stage"
        );
    }

    #[test]
    fn the_graph_exit_and_the_record_repeat_the_retained_stage_facts() {
        let mut facts = StageFacts::new(2);
        facts.record(0, ExitFact::Exited { code: 0 });
        assert_eq!(
            graph_exit(9, "op", &facts),
            None,
            "the final stage has no exit"
        );
        facts.record(
            1,
            ExitFact::Signaled {
                signal: 9, // SIGKILL on Linux and macOS
                core_dumped: false,
            },
        );
        let exit = graph_exit(9, "op", &facts).expect("graph exit");
        assert_eq!(exit["kind"], "exit");
        assert_eq!(exit["exitCode"], Value::Null);
        assert_eq!(exit["signal"], "SIGKILL");
        assert_eq!(exit["coreDump"], false);
        assert_eq!(exit["stagesComplete"], true);
        assert_eq!(exit["atNativeMs"], json!(facts.at(1)));
        let record = terminal_record(
            9,
            "op",
            &facts,
            &[],
            false,
            false,
            false,
            true,
            true,
            Value::Null,
        );
        assert_eq!(record["stagesComplete"], true);
        assert_eq!(record["stages"][0]["atNativeMs"], json!(facts.at(0)));
        assert_eq!(record["stages"][1]["atNativeMs"], json!(facts.at(1)));
    }

    #[test]
    fn every_stream_number_comes_from_one_counter_starting_at_one() {
        // The Windows worker's numbering: stdout of the first byte operation is
        // stream 1 (main.rs `next_stream`).
        assert_eq!(STREAM_FIRST, 1);
        assert_eq!(
            PipeState::new(
                Ok(PathBuf::from("/tmp")),
                "inc".to_string(),
                ("h".to_string(), "b".to_string(), "s".to_string(), 1),
            )
            .next_stream,
            STREAM_FIRST
        );
    }

    #[test]
    fn pipe_error_codes_map_like_the_windows_service() {
        assert_eq!(
            map_pipe_code("NATIVE_PIPE_ENDPOINT_MISSING"),
            "ENDPOINT_MISSING"
        );
        assert_eq!(map_pipe_code("NATIVE_PIPE_ENDPOINT_BUSY"), "ENDPOINT_BUSY");
        assert_eq!(map_pipe_code("NATIVE_PIPE_NAME_IN_USE"), "ENDPOINT_BUSY");
        assert_eq!(
            map_pipe_code("NATIVE_PIPE_PATH_LIMIT"),
            "ENDPOINT_PATH_LIMIT"
        );
        assert_eq!(
            map_pipe_code("NATIVE_PIPE_DEADLINE_EXPIRED"),
            "DEADLINE_EXPIRED"
        );
        assert_eq!(
            map_pipe_code("NATIVE_PIPE_PEER_MISMATCH"),
            "ENDPOINT_BROKEN"
        );
        assert_eq!(map_pipe_code("NATIVE_SOMETHING_ELSE"), "ENDPOINT_BROKEN");
    }

    #[test]
    fn pipe_ack_shapes_match_the_windows_wire() {
        let ack = pipe_ack(9, "pipe-listen", "r", "e");
        assert_eq!(ack["kind"], "pipe-listen-ack");
        assert_eq!(ack["transport"], "native-pipe");
        let failure = pipe_failure(9, "pipe-connect", "r", "e", "ENDPOINT_MISSING", "gone");
        assert_eq!(failure["accepted"], false);
        assert_eq!(failure["error"]["code"], "ENDPOINT_MISSING");
        assert_eq!(failure["error"]["phase"], "admission");
        assert_eq!(failure["error"]["retryable"], false);
        let inbound = pipe_open(9, 3, "e", Direction::In, ("h", "b", "s", 4), "inc");
        assert_eq!(inbound["kindName"], "endpoint-sink");
        assert_eq!(inbound["operationId"], Value::Null);
        assert_eq!(
            inbound["owner"],
            json!({"hostId": "h", "brokerInstance": "b", "sessionId": "s", "generation": 4})
        );
        assert_eq!(inbound["workerIncarnation"], "inc");
        assert_eq!(inbound["direction"], "in");
        assert_eq!(inbound["media"], "bytes");
        assert_eq!(inbound["halfClose"], "unsupported");
        let outbound = pipe_open(9, 3, "e", Direction::Out, ("h", "b", "s", 4), "inc");
        assert_eq!(outbound["kindName"], "endpoint-source");
        assert_eq!(
            peer_json(Some(SocketPeer {
                pid: Some(5),
                uid: 1,
                gid: 2
            })),
            json!("pid:5")
        );
        assert_eq!(
            peer_json(Some(SocketPeer {
                pid: None,
                uid: 7,
                gid: 2
            })),
            json!("uid:7")
        );
        assert_eq!(peer_json(None), Value::Null);
    }

    // Native end-to-end test, written but unrun.
    mod native {
        use super::*;

        fn read_frame(fd: &OwnedFd, buffer: &mut Vec<u8>) -> (FrameHeader, Vec<u8>) {
            loop {
                if let Some(frame) = take_frame(buffer).expect("frame") {
                    return frame;
                }
                let deadline = deadline_after(5_000).expect("deadline");
                match wait_readable(fd.as_fd(), deadline).expect("poll") {
                    PollWait::Ready => {}
                    other => panic!("poll while reading: {other:?}"),
                }
                let mut chunk = [0u8; 16_384];
                match recv_once(fd.as_fd(), &mut chunk).expect("recv") {
                    RecvOutcome::Data(n) => buffer.extend_from_slice(&chunk[..n]),
                    other => panic!("recv while reading: {other:?}"),
                }
            }
        }

        fn send_frame(fd: &OwnedFd, header: FrameHeader, payload: &[u8]) {
            let mut bytes = header.encode().to_vec();
            bytes.extend_from_slice(payload);
            let mut offset = 0;
            let deadline = deadline_after(5_000).expect("deadline");
            while offset < bytes.len() {
                match send_once(fd.as_fd(), &bytes[offset..]).expect("send") {
                    SendOutcome::Sent(n) => offset += n,
                    SendOutcome::WouldBlock => {
                        wait_writable(fd.as_fd(), deadline).expect("writable");
                    }
                    SendOutcome::Interrupted => continue,
                    SendOutcome::Closed => panic!("broker closed"),
                }
            }
        }

        #[test]
        fn hello_echo_data_eof_exit_and_release_over_a_socketpair() {
            let pair = ownership_core::worker_transport::create_pair();
            let pair = match pair {
                Ok(pair) => pair,
                Err(error) => panic!("create pair: {error}"),
            };
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));

            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello_control, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello_control.frame_type, frame_type::HELLO);
            let (hello_data, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello_data.frame_type, frame_type::HELLO);

            // The broker's byte wire: reserve, spawn against the reservation,
            // acknowledge both OPEN bindings, then observe the output, its end
            // facts, the exit, the terminal record, the cleanup and the release.
            let reserve = br#"{"kind":"reserve","requestId":"r1","operationId":"op","streams":{"stdin":false,"stdout":true,"stderr":true}}"#;
            send_status(&broker_control, 9, reserve);
            let (_, ack) = read_frame(&broker_control, &mut control_in);
            let ack: Value = serde_json::from_slice(&ack).expect("reserve-ack json");
            assert_eq!(ack["kind"], "reserve-ack");
            assert_eq!(ack["reservationId"], 1);
            // One counter from 1, as the Windows worker numbers streams.
            assert_eq!(
                ack["streams"],
                json!({ "stdin": null, "stdout": 1, "stderr": 2 })
            );

            let deadline = monotonic_millis().expect("clock") + 10_000;
            let spawn = format!(
                r#"{{"kind":"spawn","requestId":"s1","operationId":"op","reservationId":1,"executable":"/bin/echo","argv":["hi"],"cwd":"/","env":{{"PATH":"/usr/bin:/bin"}},"stdin":{{"mode":"closed"}},"deadlineNativeMs":{deadline}}}"#
            );
            send_status(&broker_control, 9, spawn.as_bytes());
            let mut opened = Vec::new();
            let spawn_returned_at: u64;
            loop {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                if header.frame_type == frame_type::OPEN {
                    assert_eq!(value["kindName"], "process-output");
                    assert_eq!(
                        header.stream_number,
                        value["streamNumber"].as_u64().expect("n")
                    );
                    opened.push(header.stream_number);
                    continue;
                }
                assert_eq!(value["kind"], "spawn-ack", "unexpected {value}");
                assert_eq!(value["accepted"], true);
                assert_eq!(value["streams"]["stdout"], 1);
                // The worker measured this creation and reports the
                // control-receipt-to-spawn interval, as the Windows service does.
                assert_eq!(
                    value["nativeTiming"]["dispatch"]["outcome"], "success",
                    "the creation interval is a success fact: {value}"
                );
                assert!(
                    value["nativeTiming"]["dispatch"]["receivedAtNativeMs"].is_u64(),
                    "the receipt instant is a whole millisecond: {value}"
                );
                assert!(
                    value["nativeTiming"]["dispatch"]["spawnReturnedAtNativeMs"].is_u64(),
                    "the creation return is a whole millisecond: {value}"
                );
                spawn_returned_at = value["nativeTiming"]["dispatch"]["spawnReturnedAtNativeMs"]
                    .as_u64()
                    .expect("the creation return is a whole millisecond");
                break;
            }
            assert_eq!(opened, vec![1, 2]);
            for number in opened {
                let open_ack = format!(r#"{{"kind":"open-ack","streamNumber":{number}}}"#);
                send_status(&broker_control, 9, open_ack.as_bytes());
            }

            let mut collected = Vec::new();
            while collected.len() < 3 {
                let (header, payload) = read_frame(&broker_data, &mut data_in);
                assert_eq!(header.frame_type, frame_type::DATA);
                assert_eq!(header.stream_number, 1, "echo wrote only to stdout");
                assert_eq!(header.byte_offset, collected.len() as u64);
                collected.extend_from_slice(&payload);
                // The broker acknowledges each frame before the next is sent.
                let ack = format!(
                    r#"{{"kind":"output-ack","streamNumber":1,"acceptedBytes":{}}}"#,
                    payload.len()
                );
                send_status(&broker_control, 9, ack.as_bytes());
            }
            assert_eq!(String::from_utf8_lossy(&collected), "hi\n");

            // Control carries both end facts, the exit, the terminal frame and
            // the record; the end facts name exactly the bytes delivered.
            let (mut stdout_end, mut stderr_end, mut exit, mut record) = (None, None, None, None);
            let mut first_byte: Option<Value> = None;
            while record.is_none() {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                match header.frame_type {
                    frame_type::EOF if header.stream_number == 1 => {
                        stdout_end = Some(header.byte_offset)
                    }
                    frame_type::EOF if header.stream_number == 2 => {
                        stderr_end = Some(header.byte_offset)
                    }
                    frame_type::TERMINAL => assert!(exit.is_some(), "terminal before exit"),
                    frame_type::TERMINAL_RECORD => {
                        record = Some(serde_json::from_slice::<Value>(&payload).expect("record"))
                    }
                    frame_type::STATUS => {
                        let value: Value = serde_json::from_slice(&payload).expect("status");
                        if value["kind"] == "exit" {
                            exit = Some(value);
                        } else if value["kind"] == "native-first-byte" {
                            first_byte = Some(value);
                        }
                    }
                    other => panic!("unexpected control frame {other}"),
                }
            }
            assert_eq!(stdout_end, Some(3));
            assert_eq!(stderr_end, Some(0));
            // The byte-exit wire shape of the golden fixture (`byteExit`).
            let exit = exit.expect("exit");
            assert_eq!(exit["operationId"], "op");
            assert_eq!(exit["exitCode"], 0);
            assert_eq!(exit["signal"], Value::Null);
            assert_eq!(exit["coreDump"], false);
            let record = record.expect("record");
            assert_eq!(record["cause"], "exited");
            assert_eq!(record["outputComplete"], true);

            // The one measured output read: published once, on the same clock,
            // no earlier than the creation return it is measured from.
            let first_byte = first_byte.expect("the first byte was published");
            assert_eq!(first_byte["kind"], "native-first-byte");
            assert_eq!(first_byte["operationId"], "op");
            assert_eq!(first_byte["streamNumber"], 1);
            assert_eq!(
                first_byte["spawnReturnedAtNativeMs"],
                json!(spawn_returned_at)
            );
            let first_byte_at = first_byte["firstByteAtNativeMs"]
                .as_u64()
                .expect("a whole millisecond");
            assert!(
                first_byte_at >= spawn_returned_at,
                "the read is ordered after the creation return: {first_byte}"
            );
            assert!(
                first_byte["openedAtNativeMs"].is_u64() || first_byte["openedAtNativeMs"].is_null(),
                "the OPEN instant is observed or null: {first_byte}"
            );

            let cleanup = br#"{"kind":"cleanup-query","operationId":"op"}"#;
            send_status(&broker_control, 9, cleanup);
            let (_, cleanup_payload) = read_frame(&broker_control, &mut control_in);
            let cleanup: Value = serde_json::from_slice(&cleanup_payload).expect("cleanup json");
            assert_eq!(cleanup["cleanup"]["scope"], "process-group");
            assert_eq!(cleanup["cleanup"]["certainty"], "proved");

            let release = br#"{"kind":"release","operationId":"op","requestId":"r"}"#;
            send_status(&broker_control, 9, release);
            let (_, release_payload) = read_frame(&broker_control, &mut control_in);
            let release: Value = serde_json::from_slice(&release_payload).expect("release json");
            // The broker resolves a release waiter only on a cleanup frame.
            assert_eq!(release["kind"], "cleanup");
            assert_eq!(release["requestId"], "r");
            assert_eq!(release["found"], true);
            assert_eq!(release["cleanup"]["scope"], "process-group");

            drop(broker_lifeline);
            body.join().expect("body thread").expect("body result");
        }

        /// The broker halves of a booted test worker.
        type BootedWorker = (
            OwnedFd,
            OwnedFd,
            OwnedFd,
            Vec<u8>,
            Vec<u8>,
            std::thread::JoinHandle<Result<(), String>>,
        );

        /// Boots the worker over a socketpair and returns the broker ends, the
        /// frame buffers and the body handle, hellos already read.
        fn boot_pipeline_worker() -> BootedWorker {
            let pair = ownership_core::worker_transport::create_pair().expect("create pair");
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));
            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);
            let (hello, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);
            (
                broker_control,
                broker_data,
                broker_lifeline,
                control_in,
                data_in,
                body,
            )
        }

        /// Reserves and spawns a one-stage graph with a pipe stdin; answers the
        /// stdin stream number.
        fn spawn_stdin_graph(
            control: &OwnedFd,
            control_in: &mut Vec<u8>,
            operation: &str,
            executable: &str,
            argv: &[&str],
        ) -> u64 {
            let reserve = format!(
                r#"{{"kind":"reserve","requestId":"r1","operationId":"{operation}","graph":{{"kind":"pipeline","stages":[{{"index":0,"stdin":"pipe"}}]}}}}"#
            );
            send_status(control, 9, reserve.as_bytes());
            let (_, payload) = read_frame(control, control_in);
            let ack: Value = serde_json::from_slice(&payload).expect("reserve-ack json");
            assert_eq!(ack["kind"], "reserve-ack");
            let reservation = ack["reservationId"].as_u64().expect("reservation id");
            let deadline = monotonic_millis().expect("clock") + 60_000;
            let spawn = json!({
                "kind": "spawn-pipeline",
                "requestId": "s1",
                "operationId": operation,
                "reservationId": reservation.to_string(),
                "deadlineNativeMs": deadline,
                "stdin": { "mode": "pipe" },
                "stages": [
                    {
                        "index": 0,
                        "executable": executable,
                        "argv": argv,
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                ],
            });
            send_status(
                control,
                9,
                serde_json::to_vec(&spawn).expect("spawn json").as_slice(),
            );
            loop {
                let (header, payload) = read_frame(control, control_in);
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                if value["kind"] == "spawn-pipeline-ack" {
                    assert_eq!(value["accepted"], true, "the graph launches: {value}");
                    return value["streams"]["stdin"]
                        .as_u64()
                        .unwrap_or_else(|| value["stdinStreamNumber"].as_u64().unwrap_or(1));
                }
                let _ = header;
            }
        }

        /// One inbound DATA frame on the graph stdin lane.
        fn send_stdin_data(data: &OwnedFd, number: u64, offset: u64, bytes: &[u8]) {
            let header = FrameHeader {
                frame_type: frame_type::DATA,
                direction: Direction::In,
                stream_number: number,
                byte_offset: offset,
                payload_length: bytes.len() as u32,
                incarnation_epoch: 9,
            };
            send_frame(data, header, bytes);
        }

        /// A broker CLOSE for the graph stdin lane.
        fn send_stdin_close(control: &OwnedFd, number: u64, request: &str, final_offset: u64) {
            let close = format!(
                r#"{{"requestId":"{request}","streamNumber":{number},"direction":"in","finalOffset":{final_offset}}}"#
            );
            let header = FrameHeader {
                frame_type: frame_type::CLOSE,
                direction: Direction::In,
                stream_number: number,
                byte_offset: 0,
                payload_length: close.len() as u32,
                incarnation_epoch: 9,
            };
            send_frame(control, header, close.as_bytes());
        }

        /// The next close-ack control frame, skipping everything else up to a
        /// bound.
        fn read_close_outcome(control: &OwnedFd, control_in: &mut Vec<u8>) -> Value {
            let deadline = monotonic_millis().expect("clock") + 10_000;
            loop {
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the close outcome arrives"
                );
                let (_, payload) = read_frame(control, control_in);
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "close-ack" {
                    return value;
                }
            }
        }

        /// CLOSE before late in-fence DATA: the close is persisted, the late
        /// bytes inside the fence are accepted, the ack comes only when the
        /// counters reconcile, and over-fence and after-close DATA are refused.
        #[test]
        fn a_graph_stdin_close_is_persisted_until_the_fence_reconciles() {
            let (control, data, lifeline, mut control_in, mut _data_in, body) =
                boot_pipeline_worker();
            let number = spawn_stdin_graph(&control, &mut control_in, "cop", "/bin/cat", &[]);

            send_stdin_data(&data, number, 0, b"ab");
            // The close lands before the rest of its own fence: persisted, not forced.
            send_stdin_close(&control, number, "cl1", 4);
            // CLOSE rides the control channel and DATA the data channel, so a
            // same-channel roundtrip is the ordering proof: when the cleanup
            // answer comes back, the close ahead of it was processed.
            let cleanup_probe = br#"{"kind":"cleanup-query","operationId":"cop"}"#;
            send_status(&control, 9, cleanup_probe);
            let deadline = monotonic_millis().expect("clock") + 10_000;
            loop {
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "cleanup answer"
                );
                let (_, payload) = read_frame(&control, &mut control_in);
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "cleanup" {
                    break;
                }
            }
            // Over-fence: offsets 2..5 exceed the fence at 4 — refused, nothing accepted.
            send_stdin_data(&data, number, 2, b"cde");
            // Late but inside the fence: offsets 2..4 are in-flight and allowed.
            send_stdin_data(&data, number, 2, b"cd");

            let mut saw_overfence_refusal = false;
            let deadline = monotonic_millis().expect("clock") + 10_000;
            let ack = loop {
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the close-ack arrives"
                );
                let (_, payload) = read_frame(&control, &mut control_in);
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "error" && value["code"] == "STREAM_OFFSET_MISMATCH" {
                    saw_overfence_refusal = true;
                    continue;
                }
                if value["kind"] == "close-ack" {
                    break value;
                }
            };
            assert!(saw_overfence_refusal, "the over-fence DATA was refused");
            assert_eq!(ack["requestId"], "cl1");
            assert_eq!(ack["finalOffset"], 4);
            assert_eq!(ack["acceptedBytes"], 4);
            assert_eq!(ack["writtenBytes"], 4);
            assert_eq!(
                ack["fence"], "applied",
                "reconciled counters apply the close: {ack}"
            );

            // After the applied close, further DATA is refused as closed.
            send_stdin_data(&data, number, 4, b"e");
            let mut saw_closed_refusal = false;
            let deadline = monotonic_millis().expect("clock") + 10_000;
            while !saw_closed_refusal {
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the after-close refusal arrives"
                );
                let (_, payload) = read_frame(&control, &mut control_in);
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "error" && value["code"] == "STREAM_CLOSED" {
                    saw_closed_refusal = true;
                }
            }

            let cancel = br#"{"kind":"cancel","operationId":"cop"}"#;
            send_status(&control, 9, cancel);
            let release = br#"{"kind":"release","operationId":"cop","requestId":"fin"}"#;
            send_status(&control, 9, release);
            drop(lifeline);
            let _ = body.join();
        }

        /// A write failure — the reader's end is gone — accounts the exact
        /// discarded suffix and never reports a successful drain.
        #[test]
        fn a_graph_stdin_write_failure_accounts_the_discarded_suffix() {
            let (control, data, lifeline, mut control_in, mut _data_in, body) =
                boot_pipeline_worker();
            let number = spawn_stdin_graph(
                &control,
                &mut control_in,
                "fop",
                "/bin/sh",
                &["-c", "exit 0"],
            );

            // The stage exits at once; wait until its exit is published so the
            // read end is certainly gone before input arrives.
            let deadline = monotonic_millis().expect("clock") + 10_000;
            loop {
                let (header, payload) = read_frame(&control, &mut control_in);
                if header.frame_type == frame_type::TERMINAL_RECORD {
                    break;
                }
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "stage-exit" {
                    break;
                }
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the stage exit arrives"
                );
            }

            send_stdin_data(&data, number, 0, b"xyz");
            send_stdin_close(&control, number, "clf", 3);
            let ack = read_close_outcome(&control, &mut control_in);
            assert_eq!(
                ack["fence"], "failed",
                "a write failure is never a successful drain: {ack}"
            );
            assert_eq!(ack["writtenBytes"], 0);
            assert_eq!(ack["acceptedBytes"], 3);
            assert_eq!(
                ack["discarded"],
                json!([{ "start": 0, "end": 3 }]),
                "the exact discarded suffix: {ack}"
            );

            let release = br#"{"kind":"release","operationId":"fop","requestId":"fin"}"#;
            send_status(&control, 9, release);
            drop(lifeline);
            let _ = body.join();
        }

        /// A short write â€” a nonzero prefix written before the reader goes â€”
        /// accounts the exact suffix past it, never the whole input.
        #[test]
        fn a_graph_stdin_short_write_accounts_only_the_unwritten_suffix() {
            let (control, data, lifeline, mut control_in, mut _data_in, body) =
                boot_pipeline_worker();
            let number = spawn_stdin_graph(
                &control,
                &mut control_in,
                "fsw",
                "/bin/sh",
                &["-c", "head -c 2 >/dev/null; exit 0"],
            );

            // The child waits for exactly two bytes; the first frame is written
            // while the reader certainly lives, and the child exits on them.
            send_stdin_data(&data, number, 0, b"ab");
            let deadline = monotonic_millis().expect("clock") + 10_000;
            loop {
                let (header, payload) = read_frame(&control, &mut control_in);
                if header.frame_type == frame_type::TERMINAL_RECORD {
                    break;
                }
                let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                if value["kind"] == "stage-exit" {
                    break;
                }
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the stage exit arrives"
                );
            }

            send_stdin_data(&data, number, 2, b"xyz");
            send_stdin_close(&control, number, "csw", 5);
            let ack = read_close_outcome(&control, &mut control_in);
            assert_eq!(ack["fence"], "failed", "the drain failed: {ack}");
            assert_eq!(ack["writtenBytes"], 2, "the exact written prefix: {ack}");
            assert_eq!(ack["acceptedBytes"], 5);
            assert_eq!(
                ack["discarded"],
                json!([{ "start": 2, "end": 5 }]),
                "only the unwritten suffix is discarded: {ack}"
            );

            let release = br#"{"kind":"release","operationId":"fsw","requestId":"fin"}"#;
            send_status(&control, 9, release);
            drop(lifeline);
            let _ = body.join();
        }

        /// A release of a live graph requests termination once, answers the
        /// pending verdict while the exact graph stays owned, and only a later
        /// release â€” after reaping and terminal publication are both proved â€”
        /// retires it. A third release then finds nothing.
        #[test]
        fn a_repeat_release_retains_the_graph_until_reaping_is_proved() {
            let pair = ownership_core::worker_transport::create_pair().expect("create pair");
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));

            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);
            let (hello, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);

            let reserve = br#"{"kind":"reserve","requestId":"r1","operationId":"rop","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"closed"}]}}"#;
            send_status(&broker_control, 9, reserve);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let ack: Value = serde_json::from_slice(&payload).expect("reserve-ack json");
            assert_eq!(ack["kind"], "reserve-ack");
            let reservation = ack["reservationId"].as_u64().expect("reservation id");

            let deadline = monotonic_millis().expect("clock") + 60_000;
            let spawn = json!({
                "kind": "spawn-pipeline",
                "requestId": "s1",
                "operationId": "rop",
                "reservationId": reservation.to_string(),
                "deadlineNativeMs": deadline,
                "stdin": { "mode": "closed" },
                "stages": [
                    {
                        "index": 0,
                        "executable": "/bin/sleep",
                        "argv": ["30"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                ],
            });
            send_status(
                &broker_control,
                9,
                serde_json::to_vec(&spawn).expect("spawn json").as_slice(),
            );
            loop {
                let (_, payload) = read_frame(&broker_control, &mut control_in);
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                if value["kind"] == "spawn-pipeline-ack" {
                    assert_eq!(value["accepted"], true, "the graph launches: {value}");
                    break;
                }
            }

            // The first release while the stage is genuinely live: termination
            // is requested, the verdict is pending, and the graph stays owned.
            let release1 = br#"{"kind":"release","operationId":"rop","requestId":"rel1"}"#;
            send_status(&broker_control, 9, release1);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let first: Value = serde_json::from_slice(&payload).expect("release json");
            assert_eq!(first["kind"], "cleanup");
            assert_eq!(first["requestId"], "rel1");
            assert_eq!(first["found"], true);
            assert_eq!(
                first["cleanup"]["termination"], "requested",
                "the release requests termination: {first}"
            );
            assert_ne!(
                first["cleanup"]["finalization"], "complete",
                "a still-owned graph answers pending: {first}"
            );

            // While owned, the worker keeps advancing the exact graph: the
            // terminated stage is reaped and the terminal record is published.
            let mut record_seen = false;
            let deadline = monotonic_millis().expect("clock") + 10_000;
            while !record_seen {
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the terminal record arrives while owned"
                );
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                if header.frame_type == frame_type::TERMINAL_RECORD {
                    let record: Value = serde_json::from_slice(&payload).expect("record json");
                    assert_eq!(record["operationId"], "rop");
                    record_seen = true;
                }
            }

            // The repeat release answers the proved verdict and retires the
            // graph; a third release then finds nothing at all.
            let release2 = br#"{"kind":"release","operationId":"rop","requestId":"rel2"}"#;
            send_status(&broker_control, 9, release2);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let second: Value = serde_json::from_slice(&payload).expect("release json");
            assert_eq!(second["found"], true);
            assert_eq!(second["requestId"], "rel2");
            assert_eq!(
                second["cleanup"]["finalization"], "complete",
                "reaping and publication proved, the verdict completes: {second}"
            );

            let release3 = br#"{"kind":"release","operationId":"rop","requestId":"rel3"}"#;
            send_status(&broker_control, 9, release3);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let third: Value = serde_json::from_slice(&payload).expect("release json");
            assert_eq!(third["kind"], "cleanup");
            assert_eq!(
                third["found"], false,
                "retirement happened at the proved release, not before: {third}"
            );

            drop(broker_lifeline);
            body.join().expect("body thread").expect("body result");
        }

        /// A two-stage graph writes one line; the worker frames it and publishes
        /// one `native-first-byte` fact whose interval starts at the graph
        /// creation return. A graph keeps no per-stream OPEN instant, so that
        /// leaf is null and the ordering is still exact.
        #[test]
        fn a_two_stage_graph_publishes_its_first_byte_from_the_creation_return() {
            let pair = ownership_core::worker_transport::create_pair().expect("create pair");
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));

            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);
            let (hello, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);

            let reserve = br#"{"kind":"reserve","requestId":"r1","operationId":"gop","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"pipe"},{"index":1,"stdin":"pipe"}]}}"#;
            send_status(&broker_control, 9, reserve);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let ack: Value = serde_json::from_slice(&payload).expect("reserve-ack json");
            assert_eq!(ack["kind"], "reserve-ack");
            let reservation = ack["reservationId"].as_u64().expect("reservation id");

            let deadline = monotonic_millis().expect("clock") + 10_000;
            let before_spawn = monotonic_millis().expect("clock");
            let spawn = json!({
                "kind": "spawn-pipeline",
                "requestId": "s1",
                "operationId": "gop",
                "reservationId": reservation.to_string(),
                "deadlineNativeMs": deadline,
                "stdin": { "mode": "pipe" },
                "stages": [
                    {
                        "index": 0,
                        "executable": "/bin/echo",
                        "argv": ["hi"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                    {
                        "index": 1,
                        "executable": "/bin/cat",
                        "argv": [],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                ],
            })
            .to_string();
            send_status(&broker_control, 9, spawn.as_bytes());
            // Every OPEN is acknowledged as it arrives; the stdin credit and the
            // spawn ack follow it, in that order.
            loop {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                if header.frame_type == frame_type::OPEN {
                    let open_ack = format!(
                        r#"{{"kind":"open-ack","streamNumber":{}}}"#,
                        header.stream_number
                    );
                    send_status(&broker_control, 9, open_ack.as_bytes());
                    continue;
                }
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                if value["kind"] == "credit" {
                    continue;
                }
                assert_eq!(value["kind"], "spawn-pipeline-ack", "unexpected {value}");
                assert_eq!(value["accepted"], true);
                break;
            }

            let mut collected = Vec::new();
            let mut stdout_number = None;
            while collected.len() < 3 {
                let (header, payload) = read_frame(&broker_data, &mut data_in);
                assert_eq!(header.frame_type, frame_type::DATA);
                stdout_number = Some(header.stream_number);
                collected.extend_from_slice(&payload);
                let ack = format!(
                    r#"{{"kind":"output-ack","streamNumber":{},"acceptedBytes":{}}}"#,
                    header.stream_number,
                    payload.len()
                );
                send_status(&broker_control, 9, ack.as_bytes());
            }
            assert_eq!(String::from_utf8_lossy(&collected), "hi\n");

            let fact = loop {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                if header.frame_type != frame_type::STATUS {
                    continue;
                }
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                if value["kind"] == "native-first-byte" {
                    break value;
                }
            };
            assert_eq!(fact["operationId"], "gop");
            assert_eq!(fact["streamNumber"], json!(stdout_number.unwrap()));
            let spawn_returned_at = fact["spawnReturnedAtNativeMs"]
                .as_u64()
                .expect("the creation return is a whole millisecond");
            let first_byte_at = fact["firstByteAtNativeMs"]
                .as_u64()
                .expect("the first byte is a whole millisecond");
            assert!(
                spawn_returned_at >= before_spawn,
                "the graph creation return follows the request: {fact} vs {before_spawn}"
            );
            assert!(
                first_byte_at >= spawn_returned_at,
                "the read is ordered after the creation return: {fact}"
            );
            assert!(
                fact["openedAtNativeMs"].is_null(),
                "a graph keeps no per-stream OPEN instant: {fact}"
            );

            drop(broker_lifeline);
            body.join().expect("body thread").expect("body result");
        }

        /// A four-stage consumer graph with two early consumers must retire both
        /// live producers (cuts 1 and 3), complete both stops and then publish a
        /// terminal record. This is the shape the acceptance case drives.
        #[test]
        fn a_four_stage_consumer_graph_retires_both_producers_and_settles() {
            fn read_frame_bounded(
                fd: &OwnedFd,
                buffer: &mut Vec<u8>,
                deadline: u64,
            ) -> Option<(FrameHeader, Vec<u8>)> {
                loop {
                    if let Some(frame) = take_frame(buffer).expect("frame") {
                        return Some(frame);
                    }
                    if monotonic_millis().expect("clock") >= deadline {
                        return None;
                    }
                    match wait_readable(fd.as_fd(), deadline_after(25).expect("slice"))
                        .expect("poll")
                    {
                        PollWait::Ready => {}
                        _ => continue,
                    }
                    let mut chunk = [0u8; 16_384];
                    match recv_once(fd.as_fd(), &mut chunk).expect("recv") {
                        RecvOutcome::Data(n) => buffer.extend_from_slice(&chunk[..n]),
                        RecvOutcome::WouldBlock => continue,
                        other => panic!("recv while reading: {other:?}"),
                    }
                }
            }

            let pair = ownership_core::worker_transport::create_pair().expect("create pair");
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));

            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);
            let (hello, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello.frame_type, frame_type::HELLO);

            let reserve = br#"{"kind":"reserve","requestId":"r1","operationId":"gop","completion":"consumer","graph":{"kind":"pipeline","stages":[{"index":0,"stdin":"closed"},{"index":1,"stdin":"pipe"},{"index":2,"stdin":"pipe"},{"index":3,"stdin":"pipe"}]}}"#;
            send_status(&broker_control, 9, reserve);
            let (_, payload) = read_frame(&broker_control, &mut control_in);
            let ack: Value = serde_json::from_slice(&payload).expect("reserve-ack json");
            assert_eq!(ack["kind"], "reserve-ack");
            assert_eq!(ack["pipelineConsumerRelay"], json!(1));
            let reservation = ack["reservationId"].as_u64().expect("reservation id");
            let graph = ack["graph"]["stages"].as_array().expect("graph rows");
            let mut expected_eofs: Vec<u64> = graph
                .iter()
                .map(|row| row["stderr"].as_u64().expect("stderr"))
                .collect();
            expected_eofs.push(
                graph.last().expect("a last stage")["stdout"]
                    .as_u64()
                    .expect("stdout"),
            );
            let mut eofs: Vec<u64> = Vec::new();

            let deadline = monotonic_millis().expect("clock") + 20_000;
            let spawn = json!({
                "kind": "spawn-pipeline",
                "requestId": "s1",
                "operationId": "gop",
                "completion": "consumer",
                "reservationId": reservation.to_string(),
                "deadlineNativeMs": deadline,
                "stdin": { "mode": "closed" },
                "stages": [
                    {
                        "index": 0,
                        "executable": "/bin/sh",
                        "argv": ["-c", "trap '' PIPE; while :; do printf 'tick\\n' 2>/dev/null; sleep 0.1; done"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                    {
                        "index": 1,
                        "executable": "/bin/sh",
                        "argv": ["-c", "IFS= read -r line; exit 0"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                    {
                        "index": 2,
                        "executable": "/bin/sh",
                        "argv": ["-c", "trap '' PIPE; while :; do printf 'tick\\n' 2>/dev/null; sleep 0.1; done"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                    {
                        "index": 3,
                        "executable": "/bin/sh",
                        "argv": ["-c", "IFS= read -r line; exit 0"],
                        "cwd": "/",
                        "env": { "PATH": "/usr/bin:/bin" },
                    },
                ],
            })
            .to_string();
            send_status(&broker_control, 9, spawn.as_bytes());

            let mut kinds: Vec<String> = Vec::new();
            let mut retirements: Vec<Value> = Vec::new();
            let mut stops: Vec<Value> = Vec::new();
            let mut closures: Vec<Value> = Vec::new();
            let mut settlements: Vec<Value> = Vec::new();
            let read_deadline = monotonic_millis().expect("clock") + 15_000;
            let terminal = loop {
                let Some((header, payload)) =
                    read_frame_bounded(&broker_control, &mut control_in, read_deadline)
                else {
                    panic!(
                        "the graph never sent a terminal record; frames: {kinds:?}; \
                         retirements: {retirements:?}; stops: {stops:?}"
                    );
                };
                if header.frame_type == frame_type::OPEN {
                    let open_ack = format!(
                        r#"{{"kind":"open-ack","streamNumber":{}}}"#,
                        header.stream_number
                    );
                    send_status(&broker_control, 9, open_ack.as_bytes());
                    continue;
                }
                if header.frame_type == frame_type::EOF {
                    eofs.push(header.stream_number);
                    continue;
                }
                if header.frame_type == frame_type::TERMINAL_RECORD {
                    break serde_json::from_slice::<Value>(&payload).expect("terminal json");
                }
                if header.frame_type != frame_type::STATUS {
                    continue;
                }
                let value: Value = serde_json::from_slice(&payload).expect("control json");
                let kind = value["kind"].as_str().unwrap_or("?").to_string();
                if kind == "retirement" {
                    retirements.push(value.clone());
                }
                if kind == "retirement-stop" {
                    stops.push(value.clone());
                }
                if kind == "consumer-closure" {
                    closures.push(value.clone());
                }
                if kind == "relay-settlement" {
                    settlements.push(value.clone());
                }
                kinds.push(kind);
            };

            assert_eq!(
                terminal["stagesComplete"],
                json!(true),
                "record: {terminal}"
            );
            assert_eq!(
                terminal["cleanup"]["finalization"], "complete",
                "record: {terminal}"
            );
            assert_eq!(
                terminal["cause"]["kind"], "completed",
                "a completed retirement stop explains its target's signal death: {terminal}"
            );
            let cuts: Vec<u64> = retirements
                .iter()
                .map(|retirement| retirement["cutConsumerStageIndex"].as_u64().expect("cut"))
                .collect();
            assert_eq!(cuts, vec![1, 3], "retirements: {retirements:?}");
            let targets: Vec<u64> = retirements
                .iter()
                .flat_map(|retirement| {
                    retirement["targets"]
                        .as_array()
                        .expect("targets")
                        .iter()
                        .map(|target| target["stageIndex"].as_u64().expect("stage"))
                })
                .collect();
            assert_eq!(targets, vec![0, 2], "retirements: {retirements:?}");
            let decision_times: Vec<u64> = retirements
                .iter()
                .map(|retirement| retirement["atNativeMs"].as_u64().expect("decision at"))
                .collect();
            assert!(
                decision_times.windows(2).all(|pair| pair[0] <= pair[1]),
                "decision times must follow publication order: {retirements:?}"
            );
            // A cut's own closed-edge discard relies on closure and zero exit
            // evidence already present at settlement, even if action came later.
            for retirement in &retirements {
                let edge = retirement["edgeIndex"].as_u64().expect("edge");
                let decided = retirement["atNativeMs"].as_u64().expect("decision at");
                let closure = closures
                    .iter()
                    .find(|fact| fact["edgeIndex"].as_u64() == Some(edge))
                    .expect("the cut edge closed");
                let settled = settlements
                    .iter()
                    .find(|fact| fact["edgeIndex"].as_u64() == Some(edge))
                    .expect("the cut edge settled");
                let closed_at = closure["atNativeMs"].as_u64().expect("closure at");
                let settled_at = settled["atNativeMs"].as_u64().expect("settlement at");
                let exit_at = retirement["consumerExit"]["atNativeMs"]
                    .as_u64()
                    .expect("consumer exit at");
                assert!(
                    closed_at <= decided && exit_at <= decided,
                    "retirement {decided} must follow closure {closed_at} \
                     and consumer exit {exit_at}: {retirement}"
                );
                assert!(closed_at <= settled_at);
                if settled["discarded"]
                    .as_array()
                    .is_some_and(|discarded| !discarded.is_empty())
                {
                    assert!(
                        exit_at <= settled_at,
                        "discard settlement {settled_at} must follow consumer exit {exit_at}"
                    );
                    assert_eq!(closure["readPrefix"], settled["readPrefix"]);
                    assert_eq!(closure["writtenPrefix"], settled["writtenPrefix"]);
                }
            }
            let completed = stops
                .iter()
                .filter(|stop| stop["status"] == "completed")
                .count();
            assert_eq!(
                completed, 2,
                "both stops must complete before the terminal: {stops:?}"
            );
            expected_eofs.sort_unstable();
            eofs.sort_unstable();
            assert_eq!(
                eofs, expected_eofs,
                "every exposed stream publishes its producer end; frames: {kinds:?}"
            );

            drop(broker_lifeline);
            body.join().expect("body thread").expect("body result");
        }

        fn send_status(fd: &OwnedFd, epoch: u64, payload: &[u8]) {
            send_frame(
                fd,
                FrameHeader {
                    frame_type: frame_type::STATUS,
                    direction: Direction::In,
                    stream_number: 0,
                    byte_offset: 0,
                    payload_length: payload.len() as u32,
                    incarnation_epoch: epoch,
                },
                payload,
            );
        }

        #[test]
        fn a_unix_socket_endpoint_accepts_pumps_bytes_and_reports_eof() {
            let pair = ownership_core::worker_transport::create_pair().expect("create pair");
            let config = Config {
                host_id: "h".into(),
                broker_instance: "b".into(),
                session_id: "s".into(),
                generation: 4,
                worker_incarnation: "i".into(),
                incarnation_epoch: 9,
                nonce: Some("n".into()),
                outer_scope: OuterScope::ProcessGroup,
            };
            let broker_control = pair.control.broker;
            let broker_data = pair.data.broker;
            let broker_lifeline = pair.lifeline.broker;
            let mut wire = Wire {
                control: pair.control.worker,
                data: pair.data.worker,
                lifeline: ownership_core::worker_transport::LifelineWatcher::from_fd(
                    pair.lifeline.worker,
                ),
                control_in: Vec::new(),
                data_in: Vec::new(),
            };
            let body = std::thread::spawn(move || run_body(&mut wire, &config));

            let mut control_in = Vec::new();
            let mut data_in = Vec::new();
            let (hello_control, _) = read_frame(&broker_control, &mut control_in);
            assert_eq!(hello_control.frame_type, frame_type::HELLO);
            let (hello_data, _) = read_frame(&broker_data, &mut data_in);
            assert_eq!(hello_data.frame_type, frame_type::HELLO);

            let path = std::env::temp_dir().join(format!("nr-body-{}.sock", std::process::id()));
            let listen = format!(
                r#"{{"kind":"pipe-listen","requestId":"r-listen","endpointId":"e1","listenerId":"l1","endpoint":{{"kind":"unix-socket","path":"{}"}}}}"#,
                path.display()
            );
            send_status(&broker_control, 9, listen.as_bytes());
            let (header, payload) = read_frame(&broker_control, &mut control_in);
            assert_eq!(header.frame_type, frame_type::STATUS);
            let listen_ack: Value = serde_json::from_slice(&payload).expect("listen ack");
            assert_eq!(listen_ack["kind"], "pipe-listen-ack");
            assert_eq!(listen_ack["accepted"], true);
            assert_eq!(listen_ack["resolved"]["kind"], "unix-socket");

            let mut connector = UserSocketConnector::start(&path).expect("connect");
            let client = loop {
                match connector.poll().expect("connect poll") {
                    ConnectPoll::Connected(connection) => break connection,
                    ConnectPoll::Pending => std::thread::yield_now(),
                }
            };

            let now = monotonic_millis().expect("clock");
            let accept = format!(
                r#"{{"kind":"pipe-accept","requestId":"r-accept","endpointId":"e1","listenerId":"l1","deadlineNativeMs":{}}}"#,
                now + 5_000
            );
            send_status(&broker_control, 9, accept.as_bytes());

            let mut stream_number = 0;
            let mut opened = Vec::new();
            let accept_ack = loop {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                if header.frame_type == frame_type::OPEN {
                    let open: Value = serde_json::from_slice(&payload).expect("open");
                    opened.push(open.clone());
                    if open["direction"] == "out" {
                        stream_number = open["streamNumber"].as_u64().expect("stream");
                    }
                    continue;
                }
                if header.frame_type == frame_type::STATUS {
                    let value: Value = serde_json::from_slice(&payload).expect("status");
                    if value["kind"] == "pipe-accept-ack" {
                        break value;
                    }
                }
            };
            assert_eq!(accept_ack["accepted"], true);
            assert_eq!(accept_ack["streamNumber"], json!(stream_number));
            assert_eq!(stream_number, STREAM_FIRST);
            assert_eq!(opened.len(), 2);
            // The broker binds an endpoint OPEN only for the reserving owner and
            // this worker's incarnation.
            for open in &opened {
                assert_eq!(
                    open["owner"],
                    json!({"hostId": "h", "brokerInstance": "b", "sessionId": "s", "generation": 4})
                );
                assert_eq!(open["workerIncarnation"], "i");
                assert_eq!(open["operationId"], Value::Null);
            }
            assert!(opened
                .iter()
                .any(|open| open["kindName"] == "endpoint-source"));
            assert!(opened
                .iter()
                .any(|open| open["kindName"] == "endpoint-sink"));

            // Broker to endpoint: one inbound DATA frame becomes socket bytes.
            let inbound = b"ping";
            let mut frame = FrameHeader {
                frame_type: frame_type::DATA,
                direction: Direction::In,
                stream_number,
                byte_offset: 0,
                payload_length: inbound.len() as u32,
                incarnation_epoch: 9,
            }
            .encode()
            .to_vec();
            frame.extend_from_slice(inbound);
            send_frame(
                &broker_data,
                FrameHeader::decode(&frame[..HEADER_LEN]).expect("header"),
                &frame[HEADER_LEN..],
            );
            let mut received = Vec::new();
            let mut buffer = [0u8; 16];
            let deadline = deadline_after(5_000).expect("deadline");
            while received.len() < inbound.len() {
                match client.read_once(&mut buffer).expect("read") {
                    ownership_core::worker_transport::ReadOutcome::Data(n) => {
                        received.extend_from_slice(&buffer[..n])
                    }
                    ownership_core::worker_transport::ReadOutcome::WouldBlock => {
                        ownership_core::worker_transport::wait_readable(client.as_fd(), deadline)
                            .expect("poll");
                    }
                    ownership_core::worker_transport::ReadOutcome::Interrupted => {}
                    ownership_core::worker_transport::ReadOutcome::Closed => {
                        panic!("endpoint closed before the inbound bytes arrived")
                    }
                }
            }
            assert_eq!(&received, inbound);

            // Endpoint to broker: socket bytes become one DATA frame at offset 0.
            client.write_once(b"pong").expect("write");
            let (header, payload) = read_frame(&broker_data, &mut data_in);
            assert_eq!(header.frame_type, frame_type::DATA);
            assert_eq!(header.direction, Direction::Out);
            assert_eq!(header.stream_number, stream_number);
            assert_eq!(header.byte_offset, 0);
            assert_eq!(&payload, b"pong");
            // The broker acknowledges the frame; only then is more read.
            let ack = format!(
                r#"{{"kind":"output-ack","streamNumber":{stream_number},"acceptedBytes":4}}"#
            );
            let ack_header = FrameHeader {
                frame_type: frame_type::STATUS,
                direction: Direction::In,
                stream_number: 0,
                byte_offset: 0,
                payload_length: ack.len() as u32,
                incarnation_epoch: 9,
            };
            send_frame(&broker_control, ack_header, ack.as_bytes());

            // Closing the peer is observed as EOF at the exact offset. An
            // endpoint EOF travels on the control channel, as the Windows pipe
            // service sends it and the broker's pipe transport reads it; only
            // the inbound credit returns may precede it there.
            drop(client);
            let header = loop {
                let (header, payload) = read_frame(&broker_control, &mut control_in);
                if header.frame_type == frame_type::STATUS {
                    let value: Value = serde_json::from_slice(&payload).expect("status");
                    assert_eq!(value["kind"], "credit", "unexpected status {value}");
                    continue;
                }
                break header;
            };
            assert_eq!(header.frame_type, frame_type::EOF);
            assert_eq!(header.direction, Direction::Out);
            assert_eq!(header.stream_number, stream_number);
            assert_eq!(header.byte_offset, 4);

            drop(broker_lifeline);
            body.join().expect("body thread").expect("body result");
        }
    }
}
