//! Product native worker containment core.
//!
//! One `Operation` owns one process tree: an unnamed kill-on-close Job created
//! before launch, the process handle returned by creation-time containment, and
//! the parent ends of its stdio pipes. Nothing here identifies a process by name
//! or pid after ownership is established.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use ownership_core::error::Result;
use ownership_core::{
    monotonic_millis, spawn_in_job, ChildProcess, Environment, Job, LaunchRequest, PipeReader,
    PipeWriter, ReadOutcome, ReferenceEnds, Stdio,
};

#[cfg(windows)]
mod pipeline;
#[cfg(windows)]
pub use pipeline::{
    claim_cause, claim_harvested_failure, decide_deadline, decide_due_deadline, decide_extension,
    effective_limit, evaluate_deadline, pipeline_demand, AbortReason, CompletionMode,
    DeadlineSource, Pipeline, PipelineCapacity, PipelineCause, PipelineDeadlineFact,
    PipelineDecisionState, PipelineDemand, PipelineFinalExit, PipelineInput, PipelineIntent,
    PipelineParts, PipelinePoll, PipelineSpec, PipelineStagePoll, PipelineStageRecord,
    PipelineStageSpec, PipelineStageState, PipelineTermination, StageObservation,
    MAX_SAFE_NATIVE_MS,
};

/// How the operation's stdin is wired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StdinMode {
    /// The writer is closed immediately after launch, so the child sees EOF.
    Closed,
    /// The writer stays open for bounded writes from the broker.
    Pipe,
    /// The child's stdin is the named file, opened read-only at launch.
    File(PathBuf),
}

/// `CreateProcessW` accepts at most 32,767 UTF-16 units including the
/// terminating NUL, so a supplied command line may hold at most 32,766.
pub const MAX_COMMAND_LINE_UNITS: usize = 32_766;

pub struct OperationSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    /// Full mutable command line, including the executable token. Mutually
    /// exclusive with `args`; the raw line is the only input then.
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
    pub stdin: StdinMode,
    /// Reservation-owned reference server ends. Mutually exclusive with a
    /// captured stdin; the worker owns no byte for those directions.
    pub reference: Option<ReferenceEnds>,
    /// Total budget from admission, on the sleep-inclusive monotonic clock.
    pub deadline_ms: Option<u64>,
    /// Input and output code page of the child's own windowless console.
    /// `None` keeps the system-created console at the OEM code page.
    pub console_code_page: Option<u32>,
}

pub struct Operation {
    pub job: Job,
    pub process: ChildProcess,
    pub stdin: Option<PipeWriter>,
    pub stdout: Option<PipeReader>,
    pub stderr: Option<PipeReader>,
    /// True when the reference transport owns the byte path.
    pub reference: bool,
    pub started_ms: u64,
    pub deadline_ms: Option<u64>,
}

/// Owned pieces of a launched operation. Splitting them lets the worker keep Job
/// and process control independent of blocking stdio I/O.
pub struct OperationParts {
    pub job: Job,
    pub process: ChildProcess,
    pub stdin: Option<PipeWriter>,
    pub stdout: Option<PipeReader>,
    pub stderr: Option<PipeReader>,
    /// True when the operation uses the reference byte transport and therefore
    /// owns no standard-stream byte fact.
    pub reference: bool,
    pub started_ms: u64,
    pub deadline_ms: Option<u64>,
}

impl Operation {
    pub fn into_parts(self) -> OperationParts {
        OperationParts {
            job: self.job,
            process: self.process,
            stdin: self.stdin,
            stdout: self.stdout,
            stderr: self.stderr,
            reference: self.reference,
            started_ms: self.started_ms,
            deadline_ms: self.deadline_ms,
        }
    }

    pub fn spawn(spec: OperationSpec) -> Result<Self> {
        let job = Job::create()?;
        let reference = spec.reference.is_some();
        let closed_stdin = !reference && spec.stdin == StdinMode::Closed;
        let stdio = if reference {
            Stdio::Null
        } else {
            Stdio::Captured {
                stdin: match &spec.stdin {
                    StdinMode::Closed | StdinMode::Pipe => ownership_core::StdinSource::Pipe,
                    StdinMode::File(path) => ownership_core::StdinSource::File(path.clone()),
                },
            }
        };
        let launched = spawn_in_job(
            &job,
            LaunchRequest {
                executable: spec.executable,
                args: spec.args,
                command_line: spec.command_line,
                cwd: spec.cwd,
                environment: spec.environment,
                stdio,
                reference: spec.reference,
                inheritance: None,
                console_code_page: spec.console_code_page,
            },
        )?;
        let started_ms = monotonic_millis();
        let mut stdin = launched.stdin;
        if closed_stdin {
            if let Some(writer) = stdin.take() {
                writer.close();
            }
        }
        Ok(Self {
            job,
            process: launched.process,
            stdin,
            stdout: launched.stdout,
            stderr: launched.stderr,
            reference,
            started_ms,
            deadline_ms: spec
                .deadline_ms
                .map(|budget| started_ms.saturating_add(budget)),
        })
    }

    pub fn pid(&self) -> u32 {
        self.process.pid()
    }

    pub fn has_exited(&self) -> bool {
        self.process.has_exited()
    }

    pub fn exit_code(&self) -> Result<Option<u32>> {
        self.process.observed_exit_code()
    }

    pub fn deadline_expired(&self) -> bool {
        self.deadline_ms
            .is_some_and(|deadline| monotonic_millis() >= deadline)
    }

    pub fn remaining_ms(&self) -> Option<u64> {
        self.deadline_ms
            .map(|deadline| deadline.saturating_sub(monotonic_millis()))
    }

    /// Reads one bounded chunk from a captured stream.
    pub fn read(
        reader: &mut PipeReader,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<ReadOutcome> {
        reader.read(max_bytes, Instant::now() + timeout)
    }

    pub fn write_stdin(&mut self, bytes: &[u8]) -> ownership_core::WriteResult {
        match self.stdin.as_mut() {
            Some(writer) => writer.write(bytes),
            None => ownership_core::WriteResult::complete(0),
        }
    }

    pub fn close_stdin(&mut self) {
        if let Some(writer) = self.stdin.take() {
            writer.close();
        }
    }

    /// Requests termination of the whole owned tree.
    pub fn terminate(&self) -> Result<()> {
        self.job.terminate(0)
    }

    /// Observes whether the Job hierarchy is empty, polling up to `timeout`.
    pub fn observe_empty(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            match self.job.active_processes() {
                Ok(0) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
