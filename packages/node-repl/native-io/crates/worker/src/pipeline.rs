//! One native linear pipeline: one Job, N indexed process slots, direct edges.
//!
//! The handles for every edge, the final stdout, every stderr and the graph
//! stdin are allocated before the first child starts. Handles are then moved
//! into the frozen explicit-stdio launch one stage at a time. A launch failure
//! or an expired intent keeps every retained Job, process and reader and
//! returns indexed launched/failed/not-launched facts for worker settlement.
//!
//! This module reports raw OS facts only. It never decides graph success and
//! never attributes a stop to a consumer.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use ownership_core::error::{CoreError, Result};
use ownership_core::{
    create_edge_pipe, create_input_pipe, create_output_pipe, monotonic_millis,
    spawn_in_job_chain_with_stdio, spawn_in_job_with_stdio, ChildProcess, ChildStdio,
    ChildStdioEnd, Environment, Job, LaunchSpec, PipeReader, PipeWriter, PipelineRelay,
};

/// Bound on a graph; mirrors the plan's `processes.pipelineStages`.
const MAX_STAGES: usize = 16;

/// Completion mode. Strict is the byte-identical legacy path and creates no
/// relay lanes or stage Jobs. Consumer adds the relay graph and managed
/// retirement facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionMode {
    Strict,
    Consumer,
}

impl CompletionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            CompletionMode::Strict => "strict",
            CompletionMode::Consumer => "consumer",
        }
    }

    pub fn is_consumer(self) -> bool {
        matches!(self, CompletionMode::Consumer)
    }
}
/// Advisory request to `CreatePipe`; never treated as a guarantee.
const PIPE_BUFFER_BYTES: u32 = 65_536;

/// The largest absolute native millisecond value an IEEE-754 double can carry
/// exactly. Every wire deadline stays at or below it so JSON never rounds a
/// bound into a different instant.
pub const MAX_SAFE_NATIVE_MS: u64 = 9_007_199_254_740_991;

/// Graph-level stdin shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineInput {
    Closed,
    File(PathBuf),
    Pipe,
}

/// One stage's launch facts. Pipeline v1 carries argv launches only; the core's
/// raw command line remains available to other launch paths but is not part of
/// this graph seam.
pub struct PipelineStageSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
    /// Absolute explicit local cap on the admission clock, or `None` to inherit
    /// the graph deadline. An explicit value stays fixed across graph
    /// extension, including when it equals the initial graph deadline.
    pub deadline_native_ms: Option<u64>,
}

/// One immutable deadline decision. `Graph` owns an empty index set; `Stage`
/// owns the complete sorted set tied at the earliest unfinished explicit cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadlineSource {
    Graph,
    Stage,
}

impl DeadlineSource {
    pub fn as_str(self) -> &'static str {
        match self {
            DeadlineSource::Graph => "graph",
            DeadlineSource::Stage => "stage",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineDeadlineFact {
    pub source: DeadlineSource,
    pub stage_indices: Vec<usize>,
    pub deadline_native_ms: u64,
    pub at_native_ms: u64,
}

/// One evaluator for the launch lane and the service. Callers harvest observed
/// exits first and pass the resulting unfinished set; graph equality always
/// wins over an explicit cap tied with it.
pub fn evaluate_deadline(
    now: u64,
    graph: u64,
    caps: &[Option<u64>],
    unfinished: &[bool],
) -> Option<PipelineDeadlineFact> {
    let local = caps
        .iter()
        .zip(unfinished)
        .filter(|(_, open)| **open)
        .filter_map(|(cap, _)| *cap)
        .min();
    let effective = match local {
        Some(local) => graph.min(local),
        None => graph,
    };
    if now < effective {
        return None;
    }
    match local {
        Some(local) if local < graph => Some(PipelineDeadlineFact {
            source: DeadlineSource::Stage,
            stage_indices: tied_indices(caps, unfinished, local),
            deadline_native_ms: local,
            at_native_ms: now,
        }),
        _ => Some(PipelineDeadlineFact {
            source: DeadlineSource::Graph,
            stage_indices: Vec::new(),
            deadline_native_ms: graph,
            at_native_ms: now,
        }),
    }
}

/// The currently effective bound and its exact limiting stage set. The graph
/// owns an empty set when it is at or below every unfinished explicit cap.
pub fn effective_limit(graph: u64, caps: &[Option<u64>], unfinished: &[bool]) -> (u64, Vec<usize>) {
    let local = caps
        .iter()
        .zip(unfinished)
        .filter(|(_, open)| **open)
        .filter_map(|(cap, _)| *cap)
        .min();
    match local {
        Some(local) if local < graph => (local, tied_indices(caps, unfinished, local)),
        _ => (graph, Vec::new()),
    }
}

/// One terminal cause. `Exited` means no terminal decision has been claimed
/// yet; every other value is retained for the operation once claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineCause {
    Exited,
    Deadline,
    Cancelled,
    Lost,
    Failed,
    LaunchFailure,
}

impl PipelineCause {
    pub fn as_str(self) -> &'static str {
        match self {
            PipelineCause::Exited => "exited",
            PipelineCause::Deadline => "deadline",
            PipelineCause::Cancelled => "cancelled",
            PipelineCause::Lost => "lost",
            PipelineCause::Failed => "failed",
            PipelineCause::LaunchFailure => "launch-failure",
        }
    }
}

/// The one native decision state. The current graph bound, the retained
/// deadline fact, the first claimed cause, the successful-enqueue flag and the
/// terminal commitment live under a single lock so no producer can observe a
/// half-transition.
pub struct PipelineDecisionState {
    pub graph_deadline_ms: u64,
    pub deadline: Option<PipelineDeadlineFact>,
    pub cause: PipelineCause,
    /// The first harvested failing stage, when the cause came from a raw exit.
    pub failure_stage: Option<usize>,
    /// True only after a deadline STATUS was successfully enqueued.
    pub published: bool,
    /// True once a terminal record is being committed.
    pub terminal: bool,
}

impl PipelineDecisionState {
    pub fn new(graph_deadline_ms: u64) -> Self {
        Self {
            graph_deadline_ms,
            deadline: None,
            cause: PipelineCause::Exited,
            failure_stage: None,
            published: false,
            terminal: false,
        }
    }
}

/// Claims the first terminal cause. A deadline or any other committed decision
/// is never overwritten, and a terminal commitment blocks new causes.
pub fn claim_cause(decision: &mut PipelineDecisionState, cause: PipelineCause) -> bool {
    if decision.cause != PipelineCause::Exited || decision.terminal {
        return false;
    }
    decision.cause = cause;
    true
}

/// One harvested stage row for a decision transaction. `failure` is a proved
/// nonzero exit or an observation error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageObservation {
    pub unfinished: bool,
    pub failure: bool,
}

/// Claims a harvested failure or loss as its own transaction step. This runs
/// before any due-cap calculation and before cancel intent can win.
pub fn claim_harvested_failure(
    decision: &mut PipelineDecisionState,
    rows: &[StageObservation],
) -> bool {
    if decision.cause != PipelineCause::Exited || decision.terminal {
        return false;
    }
    let Some(index) = rows.iter().position(|row| row.failure) else {
        return false;
    };
    decision.cause = PipelineCause::Failed;
    decision.failure_stage = Some(index);
    true
}

/// Evaluates the due bound only while the decision is still undecided. The
/// caller has already applied the failure step.
pub fn decide_due_deadline(
    decision: &mut PipelineDecisionState,
    caps: &[Option<u64>],
    rows: &[StageObservation],
    now: u64,
) -> Option<PipelineDeadlineFact> {
    if let Some(fact) = decision.deadline.as_ref() {
        return Some(fact.clone());
    }
    if decision.cause != PipelineCause::Exited || decision.terminal {
        return None;
    }
    let unfinished: Vec<bool> = rows.iter().map(|row| row.unfinished).collect();
    let fact = evaluate_deadline(now, decision.graph_deadline_ms, caps, &unfinished)?;
    decision.deadline = Some(fact.clone());
    decision.cause = PipelineCause::Deadline;
    Some(fact)
}

/// The composed transaction for callers with no separate intent step: failure
/// first, then the due bound.
pub fn decide_deadline(
    decision: &mut PipelineDecisionState,
    caps: &[Option<u64>],
    rows: &[StageObservation],
    now: u64,
) -> Option<PipelineDeadlineFact> {
    if let Some(fact) = decision.deadline.as_ref() {
        return Some(fact.clone());
    }
    if decision.cause != PipelineCause::Exited || decision.terminal {
        return None;
    }
    claim_harvested_failure(decision, rows);
    decide_due_deadline(decision, caps, rows, now)
}

/// The extension transaction. Must be called with harvested rows and the
/// decision lock held; a cause or terminal commitment already present refuses.
pub fn decide_extension(
    decision: &mut PipelineDecisionState,
    caps: &[Option<u64>],
    rows: &[StageObservation],
    now: u64,
    requested: u64,
    terminal_frame_sent: bool,
    terminal_record_sent: bool,
) -> (bool, u64, u64, Vec<usize>) {
    let cap_elapsed = caps
        .iter()
        .zip(rows)
        .any(|(cap, row)| row.unfinished && cap.is_some_and(|cap| now >= cap));
    let harvested_failure = rows.iter().any(|row| row.failure);
    let committed = decision.cause != PipelineCause::Exited
        || decision.terminal
        || terminal_frame_sent
        || terminal_record_sent;
    let accepted = !committed
        && !harvested_failure
        && !cap_elapsed
        && requested <= MAX_SAFE_NATIVE_MS
        && now < decision.graph_deadline_ms
        && requested > decision.graph_deadline_ms;
    if accepted {
        decision.graph_deadline_ms = requested;
    }
    let unfinished: Vec<bool> = rows.iter().map(|row| row.unfinished).collect();
    let (effective, limiting) = effective_limit(decision.graph_deadline_ms, caps, &unfinished);
    (accepted, decision.graph_deadline_ms, effective, limiting)
}

fn tied_indices(caps: &[Option<u64>], unfinished: &[bool], limit: u64) -> Vec<usize> {
    caps.iter()
        .zip(unfinished)
        .enumerate()
        .filter(|(_, (cap, open))| **open && **cap == Some(limit))
        .map(|(index, _)| index)
        .collect()
}

/// Absolute intent, on the sleep-inclusive monotonic clock.
///
/// The deadline is never rebased: the same absolute value is checked before the
/// first stage, before every later stage, and immediately after a child is
/// created.
pub struct PipelineIntent {
    pub deadline_native_ms: u64,
    pub cancel: Arc<AtomicBool>,
    pub shutdown: Arc<AtomicBool>,
}

impl PipelineIntent {
    /// Explicit stop intent only. The effective deadline is evaluated by the
    /// shared decision, which also attributes a local due set.
    fn stop_reason(&self) -> Option<AbortReason> {
        if self.cancel.load(Ordering::SeqCst) {
            return Some(AbortReason::Cancelled);
        }
        if self.shutdown.load(Ordering::SeqCst) {
            return Some(AbortReason::Shutdown);
        }
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortReason {
    Cancelled,
    Shutdown,
    Deadline,
}

/// Exact graph demand, reconciled with the caller's worker budget before any
/// child starts. `stream_numbers` follows the wire formula
/// `3*N-1+[graph stdin is pipe]`; `io_threads` counts the readers and writer
/// the graph needs, never a control thread.
pub struct PipelineDemand {
    pub processes: usize,
    pub stream_numbers: usize,
    pub edges: usize,
    pub stderr_readers: usize,
    pub final_stdout: usize,
    pub stdin_writer: bool,
    pub io_threads: usize,
    pub child_handles: usize,
    /// Consumer-only additions, reported separately from the strict demand.
    pub relay_lanes: usize,
    pub relay_endpoints: usize,
    pub stage_jobs: usize,
}

/// A caller-supplied worker budget. Values come from the existing limits; the
/// graph never invents them.
pub struct PipelineCapacity {
    pub processes: usize,
    pub stream_numbers: usize,
    pub io_threads: usize,
}

impl PipelineDemand {
    pub fn check(&self, capacity: &PipelineCapacity) -> Result<()> {
        for (used, limit, dimension) in [
            (self.processes, capacity.processes, "processes"),
            (self.stream_numbers, capacity.stream_numbers, "streams"),
            (self.io_threads, capacity.io_threads, "threads"),
        ] {
            if used > limit {
                return Err(CoreError::new(
                    ownership_core::error::CAPACITY_EXCEEDED,
                    format!("pipeline {dimension} demand {used} exceeds capacity {limit}"),
                ));
            }
        }
        Ok(())
    }
}

pub fn pipeline_demand(
    stages: usize,
    stdin: &PipelineInput,
    completion: CompletionMode,
) -> Result<PipelineDemand> {
    if stages == 0 || stages > MAX_STAGES {
        return Err(CoreError::new(
            ownership_core::error::INVALID_ARGUMENT,
            format!("a pipeline needs between 1 and {MAX_STAGES} stages"),
        ));
    }
    let stdin_pipe = matches!(stdin, PipelineInput::Pipe);
    let edges = stages - 1;
    let consumer = completion.is_consumer();
    let relay_lanes = if consumer { edges } else { 0 };
    Ok(PipelineDemand {
        processes: stages,
        stream_numbers: stages * 2 + edges + usize::from(stdin_pipe),
        edges,
        stderr_readers: stages,
        final_stdout: 1,
        stdin_writer: stdin_pipe,
        io_threads: stages + 1 + usize::from(stdin_pipe) + relay_lanes,
        child_handles: stages * 3,
        relay_lanes,
        relay_endpoints: relay_lanes * 2,
        stage_jobs: if consumer { stages } else { 0 },
    })
}

/// Narrow test seam signature: the stage index, the retained stage records and
/// the graph stdin writer. Production callers pass no hook.
#[doc(hidden)]
pub type BeforeStageHook =
    dyn Fn(usize, &[PipelineStageRecord], &mut Option<PipeWriter>) + Send + Sync;

pub struct PipelineSpec {
    pub stages: Vec<PipelineStageSpec>,
    pub stdin: PipelineInput,
    pub intent: PipelineIntent,
    pub completion: CompletionMode,
    /// Consumer-only bounded relay segment size. Strict leaves this `None`.
    pub relay_segment_bytes: Option<usize>,
    /// When present, `pipeline_demand` must fit before any effect.
    pub capacity: Option<PipelineCapacity>,
    /// Narrow test seam: called with the stage index, the retained stage
    /// records and the graph stdin writer before the launch decision for that
    /// stage. It must not spawn processes; the writer is the same graph stdin
    /// the caller already owns.
    #[doc(hidden)]
    pub before_stage: Option<Arc<BeforeStageHook>>,
    /// Narrow test seam for termination failure and retry. Production callers
    /// leave this `None`.
    #[doc(hidden)]
    pub terminate_hook: Option<Arc<dyn Fn() -> Result<()> + Send + Sync>>,
}

impl PipelineSpec {
    pub fn demand(&self) -> Result<PipelineDemand> {
        pipeline_demand(self.stages.len(), &self.stdin, self.completion)
    }
}

pub enum PipelineStageState {
    /// The retained process handle. An `Arc` lets a maintenance decision
    /// observe the exact handle without holding the stage list lock across the
    /// native query.
    Launched(Arc<ChildProcess>),
    Failed(CoreError),
    NotLaunched,
}

pub struct PipelineStageRecord {
    pub index: usize,
    pub state: PipelineStageState,
    /// True when whole-Job termination was successfully requested while this
    /// launched stage had not been observed exited. It is an observation at
    /// request time, never inferred from a code.
    pub terminated: bool,
    /// True only for a member of the retained local deadline set. It is
    /// independent of successful native termination.
    pub timed_out: bool,
    /// Consumer-only retained stage subtree. Strict records keep `None`. An
    /// `Arc` lets a maintenance decision retain the exact handle and observe it
    /// without holding the stage list lock across the native query.
    pub job: Option<Arc<Job>>,
}

impl PipelineStageRecord {
    pub fn process(&self) -> Option<&ChildProcess> {
        match &self.state {
            PipelineStageState::Launched(process) => Some(process.as_ref()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineTermination {
    NotRequested,
    Succeeded,
    Failed(CoreError),
}

pub struct Pipeline {
    job: Job,
    stages: Vec<PipelineStageRecord>,
    stdout: PipeReader,
    stderr: Vec<PipeReader>,
    stdin: Option<PipeWriter>,
    stdin_is_pipe: bool,
    intent: PipelineIntent,
    completion: CompletionMode,
    stage_deadlines: Vec<Option<u64>>,
    decision: Arc<Mutex<PipelineDecisionState>>,
    relays: Vec<PipelineRelay>,
    failure: Option<CoreError>,
    abort: Option<AbortReason>,
    termination: PipelineTermination,
    terminate_hook: Option<Arc<dyn Fn() -> Result<()> + Send + Sync>>,
}

pub struct PipelineParts {
    pub job: Job,
    pub stages: Vec<PipelineStageRecord>,
    pub stdout: PipeReader,
    pub stderr: Vec<PipeReader>,
    pub stdin: Option<PipeWriter>,
    pub failure: Option<CoreError>,
    pub abort: Option<AbortReason>,
    pub termination: PipelineTermination,
    pub completion: CompletionMode,
    pub stage_deadlines: Vec<Option<u64>>,
    pub decision: Arc<Mutex<PipelineDecisionState>>,
    /// Consumer-only relay lanes, in edge order.
    pub relays: Vec<PipelineRelay>,
}

pub struct PipelineStagePoll {
    pub index: usize,
    pub launched: bool,
    pub exit_code: Option<u32>,
    pub terminated: bool,
    pub timed_out: bool,
}

pub struct PipelinePoll {
    pub stages: Vec<PipelineStagePoll>,
    pub all_exited: bool,
    pub empty: bool,
}

/// The final stage's actual exit, available only once every launched stage has
/// exited. Never a synthesized graph aggregate.
pub struct PipelineFinalExit {
    pub final_stage: usize,
    pub exit_code: u32,
    pub stages: Vec<PipelineStagePoll>,
}

impl Pipeline {
    /// Validates every stage, allocates every handle, then launches in index
    /// order. `Err` is returned only before the first child exists; a launch
    /// failure or expired intent returns `Ok` with retained facts.
    pub fn spawn(spec: PipelineSpec) -> Result<Self> {
        preflight(&spec)?;
        let PipelineSpec {
            stages,
            stdin,
            intent,
            completion,
            relay_segment_bytes,
            capacity: _,
            before_stage,
            terminate_hook,
        } = spec;
        let stage_count = stages.len();
        let stdin_is_pipe = matches!(stdin, PipelineInput::Pipe);
        let consumer = completion.is_consumer();
        let stage_deadlines: Vec<Option<u64>> = stages
            .iter()
            .map(|stage| stage.deadline_native_ms)
            .collect();
        let graph_deadline_ms = intent.deadline_native_ms;

        let job = Job::create()?;
        let mut stage_jobs: Vec<Option<Arc<Job>>> = Vec::with_capacity(stage_count);
        if consumer {
            for _ in 0..stage_count {
                stage_jobs.push(Some(Arc::new(Job::create()?)));
            }
        } else {
            for _ in 0..stage_count {
                stage_jobs.push(None);
            }
        }

        let mut relays = Vec::new();
        let mut edge_reads = Vec::with_capacity(stage_count.saturating_sub(1));
        let mut edge_writes = Vec::with_capacity(stage_count.saturating_sub(1));
        if consumer {
            let segment = relay_segment_bytes.expect("validated consumer segment");
            for edge in 0..stage_count.saturating_sub(1) {
                let creation =
                    PipelineRelay::create(Some(PIPE_BUFFER_BYTES), segment, edge as u64 + 1)?;
                relays.push(creation.relay);
                edge_writes.push(creation.producer_write);
                edge_reads.push(creation.consumer_read);
            }
        } else {
            for _ in 0..stage_count.saturating_sub(1) {
                let (read, write) = create_edge_pipe(Some(PIPE_BUFFER_BYTES))?;
                edge_reads.push(read);
                edge_writes.push(write);
            }
        }
        let (final_write, stdout) = create_output_pipe(Some(PIPE_BUFFER_BYTES))?;
        let mut stderr_writes = Vec::with_capacity(stage_count);
        let mut stderr = Vec::with_capacity(stage_count);
        for _ in 0..stage_count {
            let (write, read) = create_output_pipe(Some(PIPE_BUFFER_BYTES))?;
            stderr_writes.push(write);
            stderr.push(read);
        }
        let (first_stdin, stdin_writer) = match stdin {
            PipelineInput::Closed => (ChildStdioEnd::null()?, None),
            PipelineInput::File(path) => (ChildStdioEnd::file(&path)?, None),
            PipelineInput::Pipe => {
                let (read, write) = create_input_pipe(Some(PIPE_BUFFER_BYTES))?;
                (ChildStdioEnd::handle(read), Some(write))
            }
        };

        let mut plans: Vec<Option<ChildStdio>> = Vec::with_capacity(stage_count);
        let mut first_stdin = Some(first_stdin);
        let mut final_write = Some(final_write);
        for index in 0..stage_count {
            let stdin_end = if index == 0 {
                first_stdin.take().expect("graph stdin")
            } else {
                ChildStdioEnd::handle(edge_reads.remove(0))
            };
            let stdout_end = if index + 1 == stage_count {
                ChildStdioEnd::handle(final_write.take().expect("final stdout"))
            } else {
                ChildStdioEnd::handle(edge_writes.remove(0))
            };
            let stderr_end = ChildStdioEnd::handle(stderr_writes.remove(0));
            plans.push(Some(ChildStdio {
                stdin: stdin_end,
                stdout: stdout_end,
                stderr: stderr_end,
            }));
        }

        let mut stage_jobs = stage_jobs.into_iter();
        let mut pipeline = Self {
            job,
            stages: (0..stage_count)
                .map(|index| PipelineStageRecord {
                    index,
                    state: PipelineStageState::NotLaunched,
                    terminated: false,
                    timed_out: false,
                    job: stage_jobs.next().expect("stage job slot"),
                })
                .collect(),
            stdout,
            stderr,
            stdin: stdin_writer,
            stdin_is_pipe,
            intent,
            completion,
            stage_deadlines,
            decision: Arc::new(Mutex::new(PipelineDecisionState::new(graph_deadline_ms))),
            relays,
            failure: None,
            abort: None,
            termination: PipelineTermination::NotRequested,
            terminate_hook,
        };

        for (index, stage) in stages.into_iter().enumerate() {
            if let Some(hook) = before_stage.as_ref() {
                hook(index, &pipeline.stages, &mut pipeline.stdin);
            }
            if pipeline.decide_stop() {
                close_from(&mut plans, index);
                break;
            }
            let stdio = plans[index].take().expect("preallocated stdio");
            let launch = LaunchSpec {
                executable: stage.executable,
                args: stage.args,
                command_line: None,
                cwd: stage.cwd,
                environment: stage.environment,
            };
            let outcome = match pipeline.stages[index].job.as_ref() {
                Some(stage_job) => {
                    spawn_in_job_chain_with_stdio(&pipeline.job, stage_job.as_ref(), launch, stdio)
                }
                None => spawn_in_job_with_stdio(&pipeline.job, launch, stdio),
            };
            match outcome {
                Ok(launched) => {
                    pipeline.stages[index].state =
                        PipelineStageState::Launched(Arc::new(launched.process));
                    if pipeline.decide_stop() {
                        close_from(&mut plans, index + 1);
                        break;
                    }
                }
                Err(error) => {
                    pipeline.failure = Some(error.clone());
                    pipeline.stages[index].state = PipelineStageState::Failed(error);
                    pipeline.terminate_once();
                    close_from(&mut plans, index + 1);
                    break;
                }
            }
        }

        Ok(pipeline)
    }

    /// One ordered launch decision: a retained decision is respected, then a
    /// harvested failure/loss is claimed, then explicit cancel/shutdown intent,
    /// and only then the due bound. A stop marks the due set and requests
    /// termination once; a failed request stays retryable.
    fn decide_stop(&mut self) -> bool {
        {
            let decision = self.decision.lock().unwrap_or_else(|p| p.into_inner());
            if decision.deadline.is_some() {
                if self.abort.is_none() {
                    self.abort = Some(AbortReason::Deadline);
                }
                return true;
            }
            match decision.cause {
                PipelineCause::Failed => return true,
                PipelineCause::Cancelled | PipelineCause::Lost => return true,
                _ => {}
            }
        }
        let rows: Vec<StageObservation> = self
            .stages
            .iter()
            .map(|record| match &record.state {
                PipelineStageState::Launched(process) => match process.observed_exit_code() {
                    Ok(Some(0)) => StageObservation {
                        unfinished: false,
                        failure: false,
                    },
                    Ok(Some(_)) | Err(_) => StageObservation {
                        unfinished: false,
                        failure: true,
                    },
                    Ok(None) => StageObservation {
                        unfinished: true,
                        failure: false,
                    },
                },
                PipelineStageState::NotLaunched => StageObservation {
                    unfinished: true,
                    failure: false,
                },
                PipelineStageState::Failed(_) => StageObservation {
                    unfinished: false,
                    failure: false,
                },
            })
            .collect();
        if claim_harvested_failure(
            &mut self.decision.lock().unwrap_or_else(|p| p.into_inner()),
            &rows,
        ) {
            self.terminate_once();
            return true;
        }
        if let Some(reason) = self.intent.stop_reason() {
            claim_cause(
                &mut self.decision.lock().unwrap_or_else(|p| p.into_inner()),
                match reason {
                    AbortReason::Shutdown => PipelineCause::Lost,
                    _ => PipelineCause::Cancelled,
                },
            );
            self.abort = Some(reason);
            self.terminate_once();
            return true;
        }
        let mut decision = self.decision.lock().unwrap_or_else(|p| p.into_inner());
        let fact = decide_due_deadline(
            &mut decision,
            &self.stage_deadlines,
            &rows,
            monotonic_millis(),
        );
        drop(decision);
        let Some(fact) = fact else {
            return false;
        };
        for index in &fact.stage_indices {
            if let Some(record) = self.stages.get_mut(*index) {
                record.timed_out = true;
            }
        }
        self.abort = Some(AbortReason::Deadline);
        self.terminate_once();
        true
    }

    pub fn stages(&self) -> &[PipelineStageRecord] {
        &self.stages
    }

    /// The exact demand of this graph, for reconciliation before advertising
    /// or before the next graph is admitted.
    pub fn demand(&self) -> Result<PipelineDemand> {
        pipeline_demand(
            self.stages.len(),
            &if self.stdin_is_pipe {
                PipelineInput::Pipe
            } else {
                PipelineInput::Closed
            },
            self.completion,
        )
    }

    pub fn stage(&self, index: usize) -> Option<&PipelineStageRecord> {
        self.stages.get(index)
    }

    pub fn failure(&self) -> Option<&CoreError> {
        self.failure.as_ref()
    }

    pub fn abort_reason(&self) -> Option<AbortReason> {
        self.abort
    }

    /// The retained immutable decision, once one exists.
    pub fn deadline_fact(&self) -> Option<PipelineDeadlineFact> {
        self.decision
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .deadline
            .clone()
    }

    /// The first claimed terminal cause.
    pub fn cause(&self) -> PipelineCause {
        self.decision
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .cause
    }

    pub fn stdout_mut(&mut self) -> &mut PipeReader {
        &mut self.stdout
    }

    pub fn stderr_mut(&mut self, index: usize) -> Option<&mut PipeReader> {
        self.stderr.get_mut(index)
    }

    pub fn stdin_mut(&mut self) -> Option<&mut PipeWriter> {
        self.stdin.as_mut()
    }

    pub fn close_stdin(&mut self) {
        if let Some(writer) = self.stdin.take() {
            writer.close();
        }
    }

    /// Requests whole-Job termination at most once.
    pub fn termination(&self) -> &PipelineTermination {
        &self.termination
    }

    /// Requests whole-Job termination. A successful request is never repeated;
    /// a failed request keeps its error and may be retried. Each successful
    /// request marks the launched stages that had not yet been observed exited.
    pub fn terminate(&mut self) -> Result<()> {
        if matches!(self.termination, PipelineTermination::Succeeded) {
            return Ok(());
        }
        let live: Vec<bool> = self
            .stages
            .iter()
            .map(|record| match &record.state {
                PipelineStageState::Launched(process) => !process.has_exited(),
                _ => false,
            })
            .collect();
        let outcome = match self.terminate_hook.as_ref() {
            Some(hook) => hook(),
            None => self.job.terminate(0),
        };
        match outcome {
            Ok(()) => {
                self.termination = PipelineTermination::Succeeded;
                for (record, live) in self.stages.iter_mut().zip(live) {
                    if live {
                        record.terminated = true;
                    }
                }
                Ok(())
            }
            Err(error) => {
                self.termination = PipelineTermination::Failed(error.clone());
                Err(error)
            }
        }
    }

    fn terminate_once(&mut self) {
        let _ = self.terminate();
    }

    pub fn is_empty(&self) -> Result<bool> {
        self.job.is_empty()
    }

    /// Non-blocking per-stage exit facts plus observed Job emptiness.
    pub fn poll(&self) -> Result<PipelinePoll> {
        let mut stages = Vec::with_capacity(self.stages.len());
        let mut all_exited = !self.stages.is_empty();
        for record in &self.stages {
            match &record.state {
                PipelineStageState::Launched(process) => {
                    let exit = process.observed_exit_code()?;
                    if exit.is_none() {
                        all_exited = false;
                    }
                    stages.push(PipelineStagePoll {
                        index: record.index,
                        launched: true,
                        exit_code: exit,
                        terminated: record.terminated,
                        timed_out: record.timed_out,
                    });
                }
                PipelineStageState::Failed(_) | PipelineStageState::NotLaunched => {
                    all_exited = false;
                    stages.push(PipelineStagePoll {
                        index: record.index,
                        launched: false,
                        exit_code: None,
                        terminated: false,
                        timed_out: record.timed_out,
                    });
                }
            }
        }
        Ok(PipelinePoll {
            stages,
            all_exited,
            empty: self.job.is_empty()?,
        })
    }

    /// The final stage's actual exit code, delivered only after every stage
    /// launched by this graph has exited. A partial launch or a still-live
    /// stage yields `None`; no aggregate 0/null is invented.
    pub fn final_exit(&self) -> Result<Option<PipelineFinalExit>> {
        let poll = self.poll()?;
        if !poll.all_exited {
            return Ok(None);
        }
        let Some(final_stage) = self.stages.len().checked_sub(1) else {
            return Ok(None);
        };
        let Some(PipelineStageState::Launched(process)) =
            self.stages.get(final_stage).map(|record| &record.state)
        else {
            return Ok(None);
        };
        Ok(Some(PipelineFinalExit {
            final_stage,
            exit_code: process.exit_code()?,
            stages: poll.stages,
        }))
    }

    pub fn into_parts(self) -> PipelineParts {
        PipelineParts {
            job: self.job,
            stages: self.stages,
            stdout: self.stdout,
            stderr: self.stderr,
            stdin: self.stdin,
            failure: self.failure,
            abort: self.abort,
            termination: self.termination,
            completion: self.completion,
            stage_deadlines: self.stage_deadlines,
            decision: self.decision,
            relays: self.relays,
        }
    }
}

fn close_from(plans: &mut [Option<ChildStdio>], index: usize) {
    let start = index.min(plans.len());
    for plan in &mut plans[start..] {
        *plan = None;
    }
}

fn preflight(spec: &PipelineSpec) -> Result<()> {
    let demand = pipeline_demand(spec.stages.len(), &spec.stdin, spec.completion)?;
    if let Some(capacity) = spec.capacity.as_ref() {
        demand.check(capacity)?;
    }
    match (spec.completion, spec.relay_segment_bytes) {
        (CompletionMode::Consumer, Some(segment))
            if segment > 0 && segment <= ownership_core::MAX_RELAY_SEGMENT_BYTES => {}
        (CompletionMode::Consumer, _) => {
            return Err(CoreError::new(
                ownership_core::error::INVALID_ARGUMENT,
                "consumer mode needs a positive bounded relay segment",
            ));
        }
        (CompletionMode::Strict, _) => {}
    }
    if matches!(&spec.stdin, PipelineInput::File(path) if path.as_os_str().is_empty()) {
        return Err(CoreError::new(
            ownership_core::error::INVALID_ARGUMENT,
            "a file graph stdin needs a path",
        ));
    }
    if spec.intent.deadline_native_ms == 0 || spec.intent.deadline_native_ms > MAX_SAFE_NATIVE_MS {
        return Err(CoreError::new(
            ownership_core::error::INVALID_ARGUMENT,
            "the graph deadline must be positive and at or below the safe integer ceiling",
        ));
    }
    for stage in &spec.stages {
        preflight_stage(stage)?;
        if let Some(cap) = stage.deadline_native_ms {
            if cap == 0 || cap > MAX_SAFE_NATIVE_MS || cap > spec.intent.deadline_native_ms {
                return Err(CoreError::new(
                    ownership_core::error::INVALID_ARGUMENT,
                    "a stage deadline must be positive and no later than the graph deadline",
                ));
            }
        }
    }
    Ok(())
}

fn preflight_stage(stage: &PipelineStageSpec) -> Result<()> {
    ownership_core::validate_launch_spec(&LaunchSpec {
        executable: stage.executable.clone(),
        args: stage.args.clone(),
        command_line: None,
        cwd: stage.cwd.clone(),
        environment: stage.environment.clone(),
    })
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    #[test]
    fn an_omitted_cap_inherits_the_graph() {
        assert_eq!(evaluate_deadline(9_999, 10_000, &[None], &[true]), None);
        let fact = evaluate_deadline(10_000, 10_000, &[None], &[true]).expect("graph decision");
        assert_eq!(fact.source, DeadlineSource::Graph);
        assert!(fact.stage_indices.is_empty());
        assert_eq!(fact.deadline_native_ms, 10_000);
        assert_eq!(fact.at_native_ms, 10_000);
        assert_eq!(effective_limit(20_000, &[None], &[true]), (20_000, vec![]));
    }

    #[test]
    fn explicit_equality_is_a_fixed_cap_but_the_graph_wins_the_tie() {
        let caps = [Some(10_000)];
        let fact = evaluate_deadline(10_000, 10_000, &caps, &[true]).expect("graph decision");
        assert_eq!(fact.source, DeadlineSource::Graph);
        assert!(fact.stage_indices.is_empty());
        assert_eq!(effective_limit(10_000, &caps, &[true]), (10_000, vec![]));

        let fact = evaluate_deadline(10_000, 20_000, &caps, &[true]).expect("local cap");
        assert_eq!(fact.source, DeadlineSource::Stage);
        assert_eq!(fact.stage_indices, vec![0]);
        assert_eq!(fact.deadline_native_ms, 10_000);
        assert_eq!(effective_limit(20_000, &caps, &[true]), (10_000, vec![0]));
    }

    #[test]
    fn a_narrow_cap_limits_the_effective_bound_before_it_elapses() {
        let caps = [Some(100)];
        assert_eq!(evaluate_deadline(50, 10_000, &caps, &[true]), None);
        assert_eq!(effective_limit(20_000, &caps, &[true]), (100, vec![0]));
    }

    #[test]
    fn ties_are_complete_sorted_and_a_later_cap_never_enlarges_them() {
        let caps = [Some(100), Some(200), Some(100)];
        let fact = evaluate_deadline(300, 10_000, &caps, &[true, true, true]).expect("decision");
        assert_eq!(fact.source, DeadlineSource::Stage);
        assert_eq!(fact.stage_indices, vec![0, 2]);
        assert_eq!(fact.deadline_native_ms, 100);
        assert_eq!(fact.at_native_ms, 300);
        assert_eq!(
            effective_limit(10_000, &caps, &[true, true, true]),
            (100, vec![0, 2])
        );
    }

    #[test]
    fn a_harvested_exit_is_excluded_from_the_due_set() {
        let caps = [Some(300), Some(300)];
        let fact = evaluate_deadline(400, 10_000, &caps, &[false, true]).expect("decision");
        assert_eq!(fact.source, DeadlineSource::Stage);
        assert_eq!(fact.stage_indices, vec![1]);
    }

    #[test]
    fn a_finished_stage_that_is_exactly_tied_is_not_attributed() {
        let caps = [Some(100)];
        assert_eq!(evaluate_deadline(100, 10_000, &caps, &[false]), None);
        let fact = evaluate_deadline(10_000, 10_000, &caps, &[false]).expect("graph decision");
        assert_eq!(fact.source, DeadlineSource::Graph);
        assert!(fact.stage_indices.is_empty());
    }

    #[test]
    fn an_empty_cap_slice_that_is_tied_with_the_graph_stays_graph_sourced() {
        let fact = evaluate_deadline(500, 500, &[], &[]).expect("graph decision");
        assert_eq!(fact.source, DeadlineSource::Graph);
        assert!(fact.stage_indices.is_empty());
        assert_eq!(fact.deadline_native_ms, 500);
    }
}
