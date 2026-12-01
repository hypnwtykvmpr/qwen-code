//! Windows ownership primitives.
//!
//! Every handle is owned by exactly one `OwnedHandle`. Handle values never leave
//! this crate except as the explicit child-side values the broker must pass to a
//! launched worker.

mod channel;
mod console;
mod console_section;
pub(crate) mod desktop_lock;
mod endpoints;
mod handle;
mod ipc;
mod job;
mod job_fault;
mod launch;
mod pipeline_relay;
mod pipes;
mod process;
mod reference_pipes;
mod secure_directory;
mod terminal_lane;
mod time;
mod user_pipes;
mod worker;

pub use console::{
    ConsoleAttachObservation, ConsoleCommandKey, ConsoleCommandPhase, ConsoleCommandPoll,
    ConsoleCommandSnapshot, ConsoleControlReservation, ConsoleController, ConsoleCreateObservation,
    ConsoleIssue, ConsoleJoin, ConsoleLaunchSpec, ConsoleObservation, ConsoleSize,
    ConsoleStartIssue, ConsoleStartRequest, LaunchBarrier, MAX_COMMAND_KEY_BYTES,
    MAX_COMPLETED_RESIZE_OUTCOMES, MAX_CONSOLE_DIMENSION,
};
pub use terminal_lane::{
    ConsoleInputLane, ConsoleOutputLane, InputAbort, InputCancelObservation, InputEnqueue,
    InputFeed, InputFence, InputFenceTarget, InputJoin, InputLimits, InputSettlement, InputStart,
    InputWriteSettlement, InterruptObservation, LaneDiscardRange, OutputAck, OutputBatch,
    OutputCloseIssue, OutputCloseObservation, OutputDisposal, OutputEnd, OutputJoin, OutputLimits,
    OutputPoll, OutputReady, OutputSettlement, OutputStart, MAX_INPUT_ACTIVE_BYTES,
    MAX_INPUT_DISCARDS, MAX_INPUT_QUEUE_BYTES, MAX_OUTPUT_BATCH_BYTES, MAX_OUTPUT_STORAGE_BYTES,
};

pub use endpoints::{ChildEndpointValues, ChildInheritance, ControlEndpoints};
pub use handle::WaitOutcome;
pub use ipc::DuplexPipe;
pub use job::{process_is_in_job, Job};
pub use launch::{
    spawn_in_job, spawn_in_job_chain_with_stdio, spawn_in_job_with_stdio, validate_launch_spec,
    ChildStdio, ChildStdioEnd, LaunchRequest, LaunchSpec, LaunchedProcess, LaunchedStage,
    StdinSource, Stdio,
};
pub use pipeline_relay::{
    PipelineRelay, RelayConsumerClosure, RelayCreation, RelayDiscardRange, RelayPoll,
    RelayProducerEof, RelaySettlement, RelayUncertainty, MAX_RELAY_SEGMENT_BYTES,
};
pub use pipes::{
    create_edge_pipe, create_input_pipe, create_output_pipe, ChildPipes, PipeReader, PipeWriter,
    ReadOutcome, WriteResult,
};
pub use process::ChildProcess;
pub use reference_pipes::{
    random_token, validate_name, AttachCheck, PipeDirection, PipeInstance, ReferenceEnd,
    ReferenceEnds,
};
pub use secure_directory::{secure_directory_path, verify_private_path_text};
pub use time::monotonic_millis;
pub use user_pipes::{
    pool_saturated, validate_user_pipe_name, AcceptPoll, CancelToken, ConnectPoll, PipeAccess,
    PipeCleanupObservation, PipeConnectionClose, PipeListenerClose, PipeListenerOptions,
    PublishDecision, ReadPoll, ReapOutcome, UserPipeConnection, UserPipeConnector,
    UserPipeListener, WritePoll, PIPE_CANCELLED, PIPE_DEADLINE_EXPIRED, PIPE_ENDPOINT_BROKEN,
    PIPE_ENDPOINT_BUSY, PIPE_ENDPOINT_MISSING, PIPE_MESSAGE_MODE_UNSUPPORTED, PIPE_NAME_IN_USE,
    USER_PIPE_MAX_INSTANCES, USER_PIPE_MAX_READ_BYTES, USER_PIPE_MAX_WRITE_BYTES,
    USER_PIPE_NAME_MAX,
};
pub use worker::{current_pid, InheritedChannel, LivenessHandle};
