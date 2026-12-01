//! Truthful non-Windows surface.
//!
//! Every ownership operation reports `NATIVE_UNSUPPORTED_PLATFORM`. No type here
//! pretends to hold a Job, a process handle or a control endpoint.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::error::{unsupported, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitOutcome {
    Signaled,
    TimedOut,
    Abandoned,
    Failed,
}

pub struct Job;

impl Job {
    pub fn create() -> Result<Self> {
        Err(unsupported())
    }

    pub fn active_processes(&self) -> Result<u32> {
        Err(unsupported())
    }

    pub fn is_empty(&self) -> Result<bool> {
        Err(unsupported())
    }

    pub fn terminate(&self, _exit_code: u32) -> Result<()> {
        Err(unsupported())
    }

    pub fn contains_process(&self, _process: &ChildProcess) -> Result<bool> {
        Err(unsupported())
    }

    pub fn contains_current_process(&self) -> Result<bool> {
        Err(unsupported())
    }
}

pub fn process_is_in_job() -> bool {
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildEndpointValues {
    pub hello_write: u64,
    pub control_read: u64,
    pub broker_liveness: u64,
}

pub struct ChildInheritance;

impl ChildInheritance {
    pub fn values(&self) -> ChildEndpointValues {
        ChildEndpointValues {
            hello_write: 0,
            control_read: 0,
            broker_liveness: 0,
        }
    }
}

pub struct ControlEndpoints;

impl ControlEndpoints {
    pub fn create() -> Result<(Self, ChildInheritance)> {
        Err(unsupported())
    }

    pub fn read_line(&mut self, _max_bytes: usize, _deadline: Instant) -> Result<Option<String>> {
        Err(unsupported())
    }

    pub fn send_line(&self, _text: &str) -> Result<()> {
        Err(unsupported())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StdinSource {
    Pipe,
    File(std::path::PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stdio {
    Null,
    Captured { stdin: StdinSource },
}

pub struct LaunchedProcess {
    pub process: ChildProcess,
    pub stdin: Option<PipeWriter>,
    pub stdout: Option<PipeReader>,
    pub stderr: Option<PipeReader>,
}

pub struct PipeReader;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutcome {
    Data(Vec<u8>),
    Eof,
    Timeout,
}

impl PipeReader {
    pub fn adopt(_value: u64) -> Result<Self> {
        Err(unsupported())
    }

    pub fn read(
        &mut self,
        _max_bytes: usize,
        _deadline: std::time::Instant,
    ) -> Result<ReadOutcome> {
        Err(unsupported())
    }
}

pub struct PipeWriter;

impl PipeWriter {
    pub fn adopt(_value: u64) -> Result<Self> {
        Err(unsupported())
    }

    pub fn write(&mut self, _bytes: &[u8]) -> WriteResult {
        WriteResult::failed(0, unsupported())
    }

    pub fn close(self) {}
}

pub struct ChildPipes;

impl ChildPipes {
    pub fn create() -> Result<Self> {
        Err(unsupported())
    }
}

pub struct DuplexPipe;

impl DuplexPipe {
    pub fn connect(_path: &std::ffi::OsStr, _deadline: std::time::Instant) -> Result<Self> {
        Err(unsupported())
    }

    pub fn read(
        &mut self,
        _max_bytes: usize,
        _deadline: std::time::Instant,
    ) -> Result<ReadOutcome> {
        Err(unsupported())
    }

    pub fn write(&mut self, _bytes: &[u8]) -> WriteResult {
        WriteResult::failed(0, unsupported())
    }
}

#[derive(Debug)]
pub struct WriteResult {
    pub written: usize,
    pub error: Option<crate::error::CoreError>,
}

impl WriteResult {
    /// Parity with the Windows constructor: a completed write with no error.
    pub fn complete(written: usize) -> Self {
        Self {
            written,
            error: None,
        }
    }

    pub fn failed(written: usize, error: crate::error::CoreError) -> Self {
        Self {
            written,
            error: Some(error),
        }
    }
}

pub struct LaunchRequest {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: crate::Environment,
    pub stdio: Stdio,
    pub reference: Option<ReferenceEnds>,
    pub inheritance: Option<ChildInheritance>,
    pub console_code_page: Option<u32>,
}

/// No executable stdio handle exists without Windows ownership.
pub struct OwnedStdioHandle;

pub enum ChildStdioEnd {
    Null(OwnedStdioHandle),
    File(OwnedStdioHandle),
    Handle(OwnedStdioHandle),
}

impl ChildStdioEnd {
    pub fn null() -> Result<Self> {
        Err(unsupported())
    }

    pub fn file(_path: &std::path::Path) -> Result<Self> {
        Err(unsupported())
    }

    pub fn handle(handle: OwnedStdioHandle) -> Self {
        Self::Handle(handle)
    }
}

pub struct ChildStdio {
    pub stdin: ChildStdioEnd,
    pub stdout: ChildStdioEnd,
    pub stderr: ChildStdioEnd,
}

pub struct LaunchSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: crate::Environment,
}

pub struct LaunchedStage {
    pub process: ChildProcess,
}

pub fn validate_launch_spec(_spec: &LaunchSpec) -> Result<()> {
    Err(unsupported())
}

pub fn spawn_in_job_with_stdio(
    _job: &Job,
    _spec: LaunchSpec,
    _stdio: ChildStdio,
) -> Result<LaunchedStage> {
    Err(unsupported())
}

pub fn spawn_in_job_chain_with_stdio(
    _graph: &Job,
    _stage: &Job,
    _spec: LaunchSpec,
    _stdio: ChildStdio,
) -> Result<LaunchedStage> {
    Err(unsupported())
}

pub fn create_input_pipe(_buffer_bytes: Option<u32>) -> Result<(OwnedStdioHandle, PipeWriter)> {
    Err(unsupported())
}

pub fn create_output_pipe(_buffer_bytes: Option<u32>) -> Result<(OwnedStdioHandle, PipeReader)> {
    Err(unsupported())
}

pub fn create_edge_pipe(
    _buffer_bytes: Option<u32>,
) -> Result<(OwnedStdioHandle, OwnedStdioHandle)> {
    Err(unsupported())
}

/// No consumer relay exists without Windows ownership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayProducerEof {
    pub read_prefix: u64,
    pub retained_bytes: u64,
    pub at_native_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayConsumerClosure {
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub win32_code: u32,
    pub at_native_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayDiscardRange {
    pub from: u64,
    pub to: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelaySettlement {
    pub lane_generation: u64,
    pub read_prefix: u64,
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub discarded: Vec<RelayDiscardRange>,
    pub eof: Option<RelayProducerEof>,
    pub closure: Option<RelayConsumerClosure>,
    pub error: Option<crate::error::CoreError>,
    pub closed_with_authorization: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayUncertainty {
    pub lane_generation: u64,
    pub read_prefix: u64,
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub error: crate::error::CoreError,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayPoll {
    Idle,
    Pending {
        read_prefix: u64,
        written_prefix: u64,
        retained_bytes: u64,
    },
    AwaitingClose {
        read_prefix: u64,
        written_prefix: u64,
        retained_bytes: u64,
    },
    FailedPending {
        read_prefix: u64,
        written_prefix: u64,
        retained_bytes: u64,
        error: crate::error::CoreError,
    },
    Settled(RelaySettlement),
    Failed(RelaySettlement),
    Uncertain(RelayUncertainty),
}

pub struct RelayCreation {
    pub producer_write: OwnedStdioHandle,
    pub consumer_read: OwnedStdioHandle,
    pub relay: PipelineRelay,
}

pub const MAX_RELAY_SEGMENT_BYTES: usize = 16 * 1024 * 1024;

pub struct PipelineRelay;

impl PipelineRelay {
    pub fn create(
        _buffer_bytes: Option<u32>,
        _segment_bytes: usize,
        _lane_generation: u64,
    ) -> Result<RelayCreation> {
        Err(unsupported())
    }

    pub fn start_lane(&mut self) -> Result<()> {
        Err(unsupported())
    }

    pub fn stop(&self, _bound: Duration) {}

    pub fn poll(&mut self) -> RelayPoll {
        RelayPoll::Idle
    }

    pub fn authorize_close(&mut self) -> bool {
        false
    }

    pub fn start_error(&self) -> Option<&crate::error::CoreError> {
        None
    }

    pub fn settlement(&self) -> Option<&RelaySettlement> {
        None
    }

    pub fn producer_eof(&self) -> Option<RelayProducerEof> {
        None
    }

    pub fn consumer_closure(&self) -> Option<RelayConsumerClosure> {
        None
    }

    pub fn read_prefix(&self) -> u64 {
        0
    }

    pub fn written_prefix(&self) -> u64 {
        0
    }

    pub fn retained_bytes(&self) -> u64 {
        0
    }

    pub fn lane_generation(&self) -> u64 {
        0
    }
}

/// No reference transport exists without Windows ownership.
pub struct ReferenceEnds;

pub struct ReferenceEnd;

impl ReferenceEnds {
    pub fn new(_stdin: Option<ReferenceEnd>, _stdout: ReferenceEnd, _stderr: ReferenceEnd) -> Self {
        Self
    }
}

pub struct ChildProcess;

impl ChildProcess {
    pub fn pid(&self) -> u32 {
        0
    }

    pub fn wait(&self, _milliseconds: u32) -> WaitOutcome {
        WaitOutcome::Failed
    }

    pub fn has_exited(&self) -> bool {
        false
    }

    pub fn exit_code(&self) -> Result<u32> {
        Err(unsupported())
    }

    pub fn observed_exit_code(&self) -> Result<Option<u32>> {
        Err(unsupported())
    }
}

pub fn spawn_in_job(_job: &Job, _request: LaunchRequest) -> Result<LaunchedProcess> {
    Err(unsupported())
}

pub struct LivenessHandle;

impl LivenessHandle {
    pub fn adopt(_value: u64) -> Result<Self> {
        Err(unsupported())
    }

    pub fn broker_pid(&self) -> Option<u32> {
        None
    }

    pub fn wait(&self, _milliseconds: u32) -> WaitOutcome {
        WaitOutcome::Failed
    }

    pub fn is_broker_gone(&self) -> bool {
        false
    }
}

pub struct InheritedChannel;

impl InheritedChannel {
    pub fn adopt(_value: u64) -> Result<Self> {
        Err(unsupported())
    }

    pub fn send_line(&self, _text: &str) -> Result<()> {
        Err(unsupported())
    }

    pub fn read_line(&mut self, _max_bytes: usize, _deadline: Instant) -> Result<Option<String>> {
        Err(unsupported())
    }
}

/// The broker's native clock. On Linux and macOS it is the same sleep-inclusive
/// boot-wide clock the worker stamps its facts with (`unix::time`), so a host
/// deadline and a worker observation are comparable; elsewhere nothing native
/// exists to compare with.
pub fn monotonic_millis() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        crate::unix::time::monotonic_millis().unwrap_or(0)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

pub fn current_pid() -> u32 {
    0
}

// Terminal controllers and lanes are Windows-only mechanisms. The truthful
// non-Windows surface exposes the names and refuses every effect.

use crate::error::CoreError;
use crate::Environment;
use std::sync::Arc;
pub const MAX_CONSOLE_DIMENSION: u16 = 1000;
pub const MAX_COMPLETED_RESIZE_OUTCOMES: usize = 64;
pub const MAX_COMMAND_KEY_BYTES: usize = 256;
pub const MAX_OUTPUT_STORAGE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_OUTPUT_BATCH_BYTES: usize = 1024 * 1024;
pub const MAX_INPUT_QUEUE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_INPUT_ACTIVE_BYTES: usize = 256 * 1024;
pub const MAX_INPUT_DISCARDS: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleSize {
    columns: i16,
    rows: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsoleCommandKey(String);

#[derive(Clone, PartialEq, Eq)]
pub struct ConsoleLaunchSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
}

pub trait LaunchBarrier: Send + Sync {
    /// Claimed on the control thread immediately before a native launch effect,
    /// under the owner's synchronization and with no state lock held across the
    /// call. `false` means the owner's decision revoked issuance.
    fn claim_issuance(&self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleControlReservation {
    max_completed_resizes: usize,
    max_key_bytes: usize,
}

pub struct ConsoleStartRequest {
    pub key: ConsoleCommandKey,
    pub size: ConsoleSize,
    pub spec: ConsoleLaunchSpec,
    pub job: Arc<Job>,
    pub input_read: OwnedStdioHandle,
    pub output_write: OwnedStdioHandle,
    pub output_ready: OutputReady,
    pub launch_permit: Arc<dyn LaunchBarrier>,
}

pub enum ConsoleStartIssue {
    Issued,
    Replayed {
        request: ConsoleStartRequest,
    },
    Refused {
        error: CoreError,
        request: ConsoleStartRequest,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsoleIssue {
    Issued,
    Replayed,
    Refused(CoreError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsoleCreateObservation {
    NotStarted,
    Pending,
    Created,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsoleAttachObservation {
    NotAttempted,
    Pending,
    Launched,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsoleCommandPhase {
    Resize,
    Close,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsoleCommandSnapshot {
    pub key: ConsoleCommandKey,
    pub phase: ConsoleCommandPhase,
}

#[derive(Debug, Clone)]
pub struct ConsoleObservation {
    pub create: ConsoleCreateObservation,
    pub attach: ConsoleAttachObservation,
    pub geometry: Option<ConsoleSize>,
    pub active: Option<ConsoleCommandSnapshot>,
    pub queued: Option<ConsoleCommandSnapshot>,
    pub close_key: Option<ConsoleCommandKey>,
    pub close_started: bool,
    pub close_returned: bool,
    pub child_pending: bool,
    pub first_error: Option<CoreError>,
}

#[derive(Debug, Clone)]
pub enum ConsoleCommandPoll {
    Pending,
    Applied {
        geometry: ConsoleSize,
        at_native_ms: u64,
    },
    Closed {
        returned_at_native_ms: u64,
    },
    Failed {
        hresult: Option<u32>,
        error: CoreError,
    },
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsoleJoin {
    Joined,
    Pending,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneDiscardRange {
    pub from: u64,
    pub to: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimits {
    producer_bytes: usize,
    batch_bytes: usize,
    scratch_bytes: usize,
    queue_bytes: usize,
}

#[derive(Debug)]
pub struct OutputBatch {
    id: u64,
    from: u64,
    bytes: Vec<u8>,
    start: usize,
    end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputEnd {
    Eof { at_native_ms: u64, read_prefix: u64 },
    ForcedClose { at_native_ms: u64, read_prefix: u64 },
    Failed { at_native_ms: u64, read_prefix: u64 },
}

#[derive(Debug)]
pub enum OutputPoll {
    Idle,
    Outstanding { batch_id: u64 },
    Batch(OutputBatch),
    End(OutputEnd),
    Failed(CoreError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputAck {
    Acknowledged {
        accepted: usize,
        acknowledged_prefix: u64,
    },
    UnknownBatch {
        batch_id: u64,
    },
    TooLarge {
        batch_id: u64,
        accepted: usize,
        length: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputCloseIssue {
    Accepted {
        key: String,
        deadline_native_ms: u64,
    },
    Replayed {
        key: String,
        deadline_native_ms: u64,
    },
    Refused(CoreError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputCloseObservation {
    Pending {
        key: String,
        deadline_native_ms: u64,
        read_prefix: u64,
    },
    Returned {
        key: String,
        read_prefix: u64,
        reader_closed: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputDisposal {
    Pending,
    Disposed { discarded: Option<LaneDiscardRange> },
    AlreadyDisposed { discarded: Option<LaneDiscardRange> },
    Outstanding { batch_id: u64 },
}

#[derive(Debug, Clone)]
pub struct OutputSettlement {
    pub generation: u64,
    pub read_prefix: u64,
    pub acknowledged_prefix: u64,
    pub outstanding_batch: Option<u64>,
    pub end: Option<OutputEnd>,
    pub discarded: Option<LaneDiscardRange>,
    pub close_requested: Option<String>,
    pub reader_closed: bool,
    pub error: Option<CoreError>,
    pub joined: bool,
}

pub enum OutputStart {
    Started(ConsoleOutputLane),
    Refused {
        error: CoreError,
        reader: PipeReader,
    },
}

pub enum OutputJoin {
    Joined(OutputSettlement),
    Pending(OutputSettlement),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputLimits {
    queued_bytes: usize,
    active_bytes: usize,
}

pub enum InputFeed {
    /// Ordinary user bytes enqueued by offsets.
    User,
    /// One captured read-only file feeds the same sole writer.
    File(OwnedStdioHandle),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputEnqueue {
    Queued { offset: u64, length: usize },
    OffsetMismatch { expected: u64, requested: u64 },
    FenceExceeded { final_offset: u64 },
    FileOwned,
    Full,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputFenceTarget {
    Accepted,
    Final(u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputFence {
    Fenced {
        final_offset: u64,
        deadline_native_ms: u64,
    },
    AlreadyFenced {
        final_offset: u64,
        deadline_native_ms: u64,
    },
    Conflict {
        final_offset: u64,
        requested: u64,
    },
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputAbort {
    pub final_offset: u64,
    pub discarded: Option<LaneDiscardRange>,
    pub grace_native_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptObservation {
    Requested { at_native_ms: u64 },
    AlreadyRequested { at_native_ms: u64 },
    Written { at_native_ms: u64 },
    NotIssued { reason: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputCancelObservation {
    Idle,
    Cancelled { generation: u64 },
    CancelledFileRead { generation: u64 },
    CancelledSynthetic { generation: u64 },
    NoThreadHandle,
    Failed { generation: u64, win32_code: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputWriteSettlement {
    pub generation: u64,
    pub from: u64,
    pub length: usize,
    pub written: usize,
    pub cancelled: bool,
    pub win32_code: Option<u32>,
    pub error: Option<CoreError>,
}

#[derive(Debug, Clone)]
pub struct InputSettlement {
    pub generation: u64,
    pub accepted_offset: u64,
    pub written_prefix: u64,
    pub queued_bytes: usize,
    pub active_generation: Option<u64>,
    pub fence: Option<u64>,
    pub fence_applied: bool,
    pub discard_queued: Option<LaneDiscardRange>,
    pub discard_active: Option<LaneDiscardRange>,
    pub interrupt: Option<InterruptObservation>,
    pub last_write: Option<InputWriteSettlement>,
    pub writer_closed: bool,
    pub aborted: bool,
    pub error: Option<CoreError>,
    pub joined: bool,
}

pub enum InputJoin {
    Joined(InputSettlement),
    Pending(InputSettlement),
}

pub enum InputStart {
    Started(ConsoleInputLane),
    Refused {
        error: CoreError,
        writer: PipeWriter,
        file: Option<OwnedStdioHandle>,
    },
}

// Private constructors keep unsupported instances from claiming native lifetime.
pub struct ConsoleController {
    _private: (),
}
pub struct ConsoleInputLane {
    _private: (),
}
pub struct ConsoleOutputLane {
    _private: (),
}
#[derive(Clone)]
pub struct OutputReady {
    _private: (),
}

impl ConsoleSize {
    pub fn new(_columns: u16, _rows: u16) -> Result<Self> {
        Err(unsupported())
    }
    pub fn columns(self) -> u16 {
        self.columns as u16
    }
    pub fn rows(self) -> u16 {
        self.rows as u16
    }
}
impl ConsoleCommandKey {
    pub fn new(_value: impl Into<String>) -> Result<Self> {
        Err(unsupported())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl ConsoleControlReservation {
    pub fn new(_completed: usize, _keys: usize) -> Result<Self> {
        Err(unsupported())
    }
    pub fn max_completed_resizes(self) -> usize {
        self.max_completed_resizes
    }
    pub fn max_key_bytes(self) -> usize {
        self.max_key_bytes
    }
}
impl ConsoleController {
    pub fn prepare(_reservation: ConsoleControlReservation) -> Result<Self> {
        Err(unsupported())
    }
    pub fn start(&mut self, request: ConsoleStartRequest) -> ConsoleStartIssue {
        ConsoleStartIssue::Refused {
            error: unsupported(),
            request,
        }
    }
    pub fn resize(&mut self, _key: ConsoleCommandKey, _size: ConsoleSize) -> ConsoleIssue {
        ConsoleIssue::Refused(unsupported())
    }
    pub fn close(&mut self, _key: ConsoleCommandKey) -> ConsoleIssue {
        ConsoleIssue::Refused(unsupported())
    }
    pub fn poll(&self, _key: &ConsoleCommandKey) -> ConsoleCommandPoll {
        ConsoleCommandPoll::Failed {
            hresult: None,
            error: unsupported(),
        }
    }
    pub fn observation(&self) -> ConsoleObservation {
        ConsoleObservation {
            create: ConsoleCreateObservation::NotStarted,
            attach: ConsoleAttachObservation::NotAttempted,
            geometry: None,
            active: None,
            queued: None,
            close_key: None,
            close_started: false,
            close_returned: false,
            child_pending: false,
            first_error: Some(unsupported()),
        }
    }
    pub fn take_child(&mut self) -> Option<ChildProcess> {
        None
    }
    pub fn join(&mut self, _bound: Duration) -> ConsoleJoin {
        ConsoleJoin::Pending
    }
}
impl OutputReady {
    pub fn is_live(&self) -> bool {
        false
    }
}
impl OutputLimits {
    pub fn new(_producer_bytes: usize, _batch_bytes: usize) -> Result<Self> {
        Err(unsupported())
    }
    pub fn producer_bytes(self) -> usize {
        self.producer_bytes
    }
    pub fn batch_bytes(self) -> usize {
        self.batch_bytes
    }
    pub fn scratch_bytes(self) -> usize {
        self.scratch_bytes
    }
    pub fn queue_bytes(self) -> usize {
        self.queue_bytes
    }
}
impl OutputBatch {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn from(&self) -> u64 {
        self.from
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[self.start..self.end]
    }
    pub fn len(&self) -> usize {
        self.end - self.start
    }
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }
}
impl ConsoleOutputLane {
    pub fn start(reader: PipeReader, _generation: u64, _limits: OutputLimits) -> OutputStart {
        OutputStart::Refused {
            error: unsupported(),
            reader,
        }
    }
    pub fn ready(&self) -> OutputReady {
        OutputReady { _private: () }
    }
    pub fn generation(&self) -> u64 {
        0
    }
    pub fn take_batch(&mut self, _max_bytes: usize) -> OutputPoll {
        OutputPoll::Failed(unsupported())
    }
    pub fn acknowledge(&mut self, batch_id: u64, _accepted: usize) -> OutputAck {
        OutputAck::UnknownBatch { batch_id }
    }
    pub fn settle_batch(
        &mut self,
        batch: OutputBatch,
        _accepted: usize,
    ) -> std::result::Result<OutputAck, (OutputAck, OutputBatch)> {
        Err((OutputAck::UnknownBatch { batch_id: batch.id }, batch))
    }
    pub fn request_close(
        &self,
        _key: impl Into<String>,
        _deadline_native_ms: u64,
    ) -> OutputCloseIssue {
        OutputCloseIssue::Refused(unsupported())
    }
    pub fn close_observation(&self) -> Option<OutputCloseObservation> {
        None
    }
    pub fn dispose_retained(&self) -> OutputDisposal {
        OutputDisposal::Pending
    }
    pub fn settlement(&self) -> OutputSettlement {
        OutputSettlement {
            generation: 0,
            read_prefix: 0,
            acknowledged_prefix: 0,
            outstanding_batch: None,
            end: None,
            discarded: None,
            close_requested: None,
            reader_closed: false,
            error: Some(unsupported()),
            joined: false,
        }
    }
    pub fn join(&mut self, _bound: Duration) -> OutputJoin {
        OutputJoin::Pending(self.settlement())
    }
}
impl InputLimits {
    pub fn new(_queued_bytes: usize, _active_bytes: usize) -> Result<Self> {
        Err(unsupported())
    }
    pub fn queued_bytes(self) -> usize {
        self.queued_bytes
    }
    pub fn active_bytes(self) -> usize {
        self.active_bytes
    }
}
impl InputFeed {
    pub fn file(_file: std::fs::File) -> Result<Self> {
        Err(unsupported())
    }
}
impl ConsoleInputLane {
    pub fn start(
        writer: PipeWriter,
        _generation: u64,
        _limits: InputLimits,
        feed: InputFeed,
    ) -> InputStart {
        let file = match feed {
            InputFeed::User => None,
            InputFeed::File(file) => Some(file),
        };
        InputStart::Refused {
            error: unsupported(),
            writer,
            file,
        }
    }
    pub fn generation(&self) -> u64 {
        0
    }
    pub fn activate(&self) -> Result<()> {
        Err(unsupported())
    }
    pub fn enqueue(&self, _offset: u64, _bytes: Vec<u8>) -> InputEnqueue {
        InputEnqueue::Closed
    }
    pub fn fence(&self, _final_offset: u64, _deadline_native_ms: u64) -> InputFence {
        InputFence::Closed
    }
    pub fn abort(
        &self,
        _target: InputFenceTarget,
        _grace_native_ms: Option<u64>,
    ) -> Result<InputAbort> {
        Err(unsupported())
    }
    pub fn request_interrupt(&self, _grace_native_ms: u64) -> InterruptObservation {
        InterruptObservation::NotIssued {
            reason: "unsupported platform",
        }
    }
    pub fn cancel_tick(&self) -> InputCancelObservation {
        InputCancelObservation::NoThreadHandle
    }
    pub fn settlement(&self) -> InputSettlement {
        InputSettlement {
            generation: 0,
            accepted_offset: 0,
            written_prefix: 0,
            queued_bytes: 0,
            active_generation: None,
            fence: None,
            fence_applied: false,
            discard_queued: None,
            discard_active: None,
            interrupt: None,
            last_write: None,
            writer_closed: false,
            aborted: false,
            error: Some(unsupported()),
            joined: false,
        }
    }
    pub fn join(&mut self, _bound: Duration) -> InputJoin {
        InputJoin::Pending(self.settlement())
    }
}
