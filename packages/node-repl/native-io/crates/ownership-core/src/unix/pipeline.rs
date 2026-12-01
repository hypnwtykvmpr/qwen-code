// SPDX-License-Identifier: Apache-2.0

//! Native linear pipelines on the Unix foundation.
//!
//! One anonymous pipe per edge, every stage launched with explicit `Stdio`
//! through the accepted launcher, one `ChildHandle` per stage, and one graph
//! claim that owns every stage. With a delegated scope the whole graph is
//! placed in one child cgroup and terminated through it; otherwise each stage
//! runs in the process group its own launch created and the graph terminates
//! every one of them.
//!
//! The module reports raw facts only. It never synthesizes EOF, never invents
//! an exit, and never decides graph success.

use std::ffi::OsString;
use std::os::fd::{AsFd, BorrowedFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{CoreError, Result, INVALID_ARGUMENT};
use crate::unix::clone_launch::launch_atomic;
use crate::unix::contain::{request_group_termination, CgroupScope, GroupTermination};
use crate::unix::exit::{ChildHandle, ExitFact, Observed};
use crate::unix::fd::last_errno;
use crate::unix::launch::{launch, LaunchError, LaunchSpec, Stdio};
use crate::unix::pipeline_relay::{RelayLane, RelayUpdate};
use crate::unix::pipes::{anonymous_pipe, read_once, AnonymousPipe, ReadOutcome};
use crate::unix::time::{deadline_after, monotonic_millis};
use crate::Environment;

const READ_CHUNK: usize = 65_536;
/// How often a live graph re-reads the process table to attribute descendants
/// that left a stage's group on their own.
const ESCAPED_SAMPLE_MS: u64 = 100;

/// How the graph's stdin is wired.
pub enum PipelineStdin<'a> {
    Closed,
    Pipe,
    File(&'a Path),
}

/// One stage. `args` is `argv[1..]`; `program` is `argv[0]`.
pub struct PipelineStage<'a> {
    pub program: &'a Path,
    pub args: &'a [OsString],
    pub cwd: Option<&'a Path>,
    pub environment: &'a Environment,
    /// Capture this stage's stderr into a reader; otherwise discard it.
    pub capture_stderr: bool,
    /// This stage's own immutable cap as an absolute native instant. The graph
    /// bound never moves it, and it never moves the graph bound.
    pub deadline_native_ms: Option<u64>,
}

pub struct PipelineSpec<'a> {
    pub stages: &'a [PipelineStage<'a>],
    pub stdin: PipelineStdin<'a>,
    /// Total budget from admission; absent means no deadline.
    pub deadline_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineStream {
    Stdout,
    Stderr(usize),
}

#[derive(Debug)]
pub struct PipelineChunk {
    pub stream: PipelineStream,
    pub offset: u64,
    pub bytes: Vec<u8>,
}

/// One bounded advance. Every entry is an observed fact.
#[derive(Debug, Default)]
pub struct PipelineStep {
    pub chunks: Vec<PipelineChunk>,
    pub eofs: Vec<PipelineStream>,
    /// Readers that failed. A failure is reported as a failure, never as EOF.
    pub failed: Vec<PipelineStream>,
    pub exits: Vec<(usize, ExitFact)>,
    /// Stages whose exit could not be observed here; the fact is lost, not
    /// guessed.
    pub lost: Vec<usize>,
    /// The graph bound fired.
    pub deadline: bool,
    /// A stage's own cap fired. The tied set is every unfinished stage whose cap
    /// equals `limit`; the whole graph was terminated with it.
    pub stage_deadline: Option<StageDeadline>,
    pub finished: bool,
}

/// One immutable stage-cap decision: the earliest due cap and its exact tied
/// unfinished set, sorted by stage index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageDeadline {
    pub limit: u64,
    pub indices: Vec<usize>,
}

#[derive(Debug)]
pub enum PipelineError {
    /// Structurally invalid; nothing was launched.
    Invalid(String),
    /// A launch failed. `launched` stages were started and then terminated;
    /// `not_launched` stages were never attempted.
    Launch {
        index: usize,
        launched: Vec<usize>,
        not_launched: Vec<usize>,
        /// The pids of the started stages, signalled and reaped before this
        /// error returns: diagnostics, and the proof hook a reaping test needs.
        launched_pids: Vec<libc::pid_t>,
        /// How many signalled children the never-giving-up reaper adopted
        /// because their reap was still unproved. Zero means every started
        /// child is provably reaped; nonzero means cleanup is uncertain.
        adopted: usize,
        error: LaunchError,
    },
}

impl PipelineError {
    pub fn message(&self) -> String {
        match self {
            PipelineError::Invalid(message) => message.clone(),
            PipelineError::Launch { index, error, .. } => {
                format!("stage {index} did not launch: {error:?}")
            }
        }
    }
}

struct StageState {
    index: usize,
    handle: ChildHandle,
    exit: Option<ExitFact>,
    lost: bool,
}

/// How long a failed launch waits for its signalled stages before the
/// handles' own one-shot drop is the last resort.
const LAUNCH_REAP_BUDGET_MS: u64 = 2_000;

/// The stages a partial launch failure already started are signalled by the
/// caller; dropping their handles unreaped would be a single non-blocking
/// wait against children the signal has not yet killed, which is how zombies
/// are made. Complete each wait here, bounded: the reap itself retries EINTR
/// and settles a child another reaper took as reaped-elsewhere, and a stage
/// still resisting at the budget falls through to the handle's own drop.
fn reap_signalled_stages(stages: &mut [StageState]) {
    let Ok(end) = deadline_after(launch_reap_budget_ms()) else {
        return;
    };
    for stage in stages.iter_mut() {
        while !stage.handle.leader_settled() {
            if monotonic_millis().map_or(true, |now| now >= end) {
                break;
            }
            match stage.handle.observe(end) {
                Ok(Observed::Exited(fact)) => {
                    stage.exit = Some(fact);
                    break;
                }
                Ok(Observed::ReapedElsewhere) | Err(_) => break,
                Ok(Observed::Pending) => {}
            }
        }
    }
}

/// The reap budget a failed launch allows before the reaper adopts what is
/// left; zero in a test so the adoption path itself is exercised.
fn launch_reap_budget_ms() -> u64 {
    #[cfg(test)]
    {
        LAUNCH_REAP_BUDGET_OVERRIDE.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[cfg(not(test))]
    {
        LAUNCH_REAP_BUDGET_MS
    }
}

#[cfg(test)]
static LAUNCH_REAP_BUDGET_OVERRIDE: AtomicU64 = AtomicU64::new(LAUNCH_REAP_BUDGET_MS);

/// Children the launch-failure reaper still owns. A nonzero count means an
/// unproved reap is in flight, never that a child was dropped unowned.
static REAPER_OWNED: AtomicU64 = AtomicU64::new(0);

/// How many children the adoption reaper still owns; test and diagnostics only.
pub fn reaper_owned_count() -> u64 {
    REAPER_OWNED.load(std::sync::atomic::Ordering::SeqCst)
}

/// Adopts the handles a bounded launch reap could not settle. They are never
/// dropped unowned: one bounded thread completes each wait, so a slow death
/// after the signal still ends reaped rather than zombied.
fn adopt_unsettled(handles: Vec<ChildHandle>) {
    if handles.is_empty() {
        return;
    }
    REAPER_OWNED.fetch_add(handles.len() as u64, std::sync::atomic::Ordering::SeqCst);
    std::thread::spawn(move || {
        for mut handle in handles {
            // An adopted child is owned until its reap is proved: the exact-pid
            // wait never gives up. No budget expires into a drop, because a
            // dropped unreaped child is a zombie this operation pretended to
            // own. `observe` retries EINTR inside the reap; an observation
            // error retries at a cadence rather than abandoning the child.
            let far_future = u64::MAX / 2;
            while !handle.leader_settled() {
                match handle.observe(far_future) {
                    Ok(Observed::Exited(_)) | Ok(Observed::ReapedElsewhere) => break,
                    Ok(Observed::Pending) => {}
                    Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
                }
            }
            REAPER_OWNED.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    });
}

struct ReaderState {
    stream: PipelineStream,
    fd: OwnedFd,
    offset: u64,
    closed: bool,
}

/// One graph claim owning every stage, edge, reader and the graph cgroup.
pub struct Pipeline {
    stages: Vec<StageState>,
    readers: Vec<ReaderState>,
    stdin: Option<OwnedFd>,
    cgroup: Option<CgroupScope>,
    deadline_native_ms: Option<u64>,
    /// Each stage's own absolute cap, in stage order; absent means inherited.
    stage_deadlines: Vec<Option<u64>>,
    /// One worker-owned lane per edge in consumer mode; empty in strict mode.
    lanes: Vec<RelayLane>,
    terminated: bool,
    /// Descendants that left any stage's group, remembered from the leaders'
    /// own identities while they were still alive.
    descendants: std::sync::Mutex<crate::unix::contain::DescendantLedger>,
    /// Native instant of the last cadence sample, so a live graph does not read
    /// the process table on every advance.
    descendants_sampled_at: AtomicU64,
}

fn open_null(read: bool) -> Result<OwnedFd> {
    let path = std::ffi::CString::new("/dev/null").expect("literal");
    let flags = if read { libc::O_RDONLY } else { libc::O_WRONLY } | libc::O_CLOEXEC;
    // SAFETY: a literal path and fixed flags.
    let fd = unsafe { libc::open(path.as_ptr(), flags) };
    if fd < 0 {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            format!("/dev/null could not be opened: errno {}", last_errno()),
        ));
    }
    // SAFETY: `open` returned a fresh descriptor this process owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn open_stdin_file(path: &Path) -> Result<OwnedFd> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| CoreError::new(INVALID_ARGUMENT, "the stdin path contains a NUL byte"))?;
    // SAFETY: a valid path and fixed flags.
    let fd = unsafe { libc::open(bytes.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            format!("opening the stdin file failed with errno {}", last_errno()),
        ));
    }
    // SAFETY: `open` returned a fresh descriptor this process owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

impl Pipeline {
    /// Launches every stage with direct stage-to-stage edges. `cgroup` is one
    /// graph scope the caller created; when present, every stage is placed into
    /// it atomically.
    pub fn spawn(
        spec: &PipelineSpec<'_>,
        cgroup: Option<CgroupScope>,
    ) -> std::result::Result<Self, PipelineError> {
        Self::spawn_with(spec, cgroup, false)
    }

    /// Launches every stage with worker-owned edges. Each edge is two pipes and
    /// a lane this process steps, so a consumer close, a producer EOF and the
    /// exact relayed prefix are observed here instead of inside the child.
    pub fn spawn_consumer(
        spec: &PipelineSpec<'_>,
        cgroup: Option<CgroupScope>,
    ) -> std::result::Result<Self, PipelineError> {
        Self::spawn_with(spec, cgroup, true)
    }

    fn spawn_with(
        spec: &PipelineSpec<'_>,
        cgroup: Option<CgroupScope>,
        consumer: bool,
    ) -> std::result::Result<Self, PipelineError> {
        if spec.stages.is_empty() {
            return Err(PipelineError::Invalid(
                "a pipeline needs at least one stage".to_string(),
            ));
        }
        if spec.deadline_ms == Some(0) {
            return Err(PipelineError::Invalid(
                "a graph deadline must be positive".to_string(),
            ));
        }
        const MAX_SAFE_NATIVE_MS: u64 = 9_007_199_254_740_991;
        let mut stage_deadlines: Vec<Option<u64>> = Vec::with_capacity(spec.stages.len());
        for (index, stage) in spec.stages.iter().enumerate() {
            if stage.program.as_os_str().is_empty() {
                return Err(PipelineError::Invalid(format!(
                    "stage {index} has an empty program"
                )));
            }
            if let Some(cap) = stage.deadline_native_ms {
                if cap == 0 || cap > MAX_SAFE_NATIVE_MS {
                    return Err(PipelineError::Invalid(format!(
                        "stage {index} has an out-of-bounds deadline"
                    )));
                }
            }
            stage_deadlines.push(stage.deadline_native_ms);
        }
        let deadline_native_ms = match spec.deadline_ms {
            Some(ms) => Some(
                deadline_after(ms).map_err(|error| PipelineError::Invalid(error.to_string()))?,
            ),
            None => None,
        };
        let invalid = |error: CoreError| PipelineError::Invalid(error.to_string());

        // One anonymous pipe per edge plus the exposed stdout. Every end a
        // stage receives is blocking (both ends of an edge); only the ends this
        // process keeps stay non-blocking.
        // Strict mode hands each edge's one pipe to both stages; consumer mode
        // owns two pipes per edge and relays between them here.
        enum EdgeWiring {
            Direct(AnonymousPipe),
            Relayed {
                producer: AnonymousPipe,
                consumer: AnonymousPipe,
            },
        }
        let mut edges: Vec<EdgeWiring> = Vec::new();
        for _ in 0..spec.stages.len().saturating_sub(1) {
            if consumer {
                let producer = anonymous_pipe()
                    .and_then(AnonymousPipe::child_writes)
                    .map_err(invalid)?;
                // The consumer pipe's read end is the child's stdin.
                let consuming = anonymous_pipe()
                    .and_then(AnonymousPipe::child_reads)
                    .map_err(invalid)?;
                edges.push(EdgeWiring::Relayed {
                    producer,
                    consumer: consuming,
                });
            } else {
                let edge = anonymous_pipe().and_then(|pipe| pipe.child_reads()?.child_writes());
                edges.push(EdgeWiring::Direct(edge.map_err(invalid)?));
            }
        }
        let stdout_pipe = anonymous_pipe()
            .and_then(AnonymousPipe::child_writes)
            .map_err(invalid)?;

        let stdin_file = match spec.stdin {
            PipelineStdin::Closed => Some(open_null(true).map_err(invalid)?),
            PipelineStdin::File(path) => Some(open_stdin_file(path).map_err(invalid)?),
            PipelineStdin::Pipe => None,
        };
        let stdin_pipe = if matches!(spec.stdin, PipelineStdin::Pipe) {
            Some(
                anonymous_pipe()
                    .and_then(AnonymousPipe::child_reads)
                    .map_err(invalid)?,
            )
        } else {
            None
        };

        let mut stderr_pipes: Vec<Option<AnonymousPipe>> = Vec::new();
        let mut stderr_nulls: Vec<Option<OwnedFd>> = Vec::new();
        for stage in spec.stages {
            if stage.capture_stderr {
                stderr_pipes.push(Some(
                    anonymous_pipe()
                        .and_then(AnonymousPipe::child_writes)
                        .map_err(invalid)?,
                ));
                stderr_nulls.push(None);
            } else {
                stderr_pipes.push(None);
                stderr_nulls.push(Some(open_null(false).map_err(invalid)?));
            }
        }

        let mut stages: Vec<StageState> = Vec::new();
        let mut launched_indices: Vec<usize> = Vec::new();
        let last = spec.stages.len() - 1;
        for (index, stage) in spec.stages.iter().enumerate() {
            let child_stdin: &OwnedFd = if index == 0 {
                stdin_pipe
                    .as_ref()
                    .map(|pipe| &pipe.read)
                    .or(stdin_file.as_ref())
                    .expect("stdin source")
            } else {
                match &edges[index - 1] {
                    EdgeWiring::Direct(edge) => &edge.read,
                    EdgeWiring::Relayed { consumer, .. } => &consumer.read,
                }
            };
            let child_stdout: &OwnedFd = if index == last {
                &stdout_pipe.write
            } else {
                match &edges[index] {
                    EdgeWiring::Direct(edge) => &edge.write,
                    EdgeWiring::Relayed { producer, .. } => &producer.write,
                }
            };
            let child_stderr: &OwnedFd = match (&stderr_pipes[index], &stderr_nulls[index]) {
                (Some(pipe), _) => &pipe.write,
                (_, Some(null)) => null,
                _ => unreachable!("stderr source"),
            };
            let stdio = Stdio {
                stdin: child_stdin.as_fd(),
                stdout: child_stdout.as_fd(),
                stderr: child_stderr.as_fd(),
            };
            let launch_spec = LaunchSpec {
                program: stage.program,
                args: stage.args,
                environment: stage.environment,
                cwd: stage.cwd,
                stdio,
                controls: &[],
                new_process_group: true,
                transport: None,
            };
            let launched = match &cgroup {
                Some(scope) => launch_atomic(&launch_spec, scope),
                None => launch(launch_spec),
            };
            let launched = match launched {
                Ok(launched) => launched,
                Err(error) => {
                    for started in &stages {
                        let _ = request_group_termination(&started.handle);
                    }
                    let launched_pids = stages.iter().map(|stage| stage.handle.pid()).collect();
                    reap_signalled_stages(&mut stages);
                    let (settled, unsettled): (Vec<_>, Vec<_>) = stages
                        .into_iter()
                        .partition(|stage| stage.handle.leader_settled());
                    drop(settled);
                    let adopted = unsettled.len();
                    adopt_unsettled(unsettled.into_iter().map(|stage| stage.handle).collect());
                    return Err(PipelineError::Launch {
                        index,
                        launched: launched_indices,
                        not_launched: (index..spec.stages.len()).collect(),
                        launched_pids,
                        adopted,
                        error,
                    });
                }
            };
            launched_indices.push(index);
            stages.push(StageState {
                index,
                handle: ChildHandle::from_launched(launched),
                exit: None,
                lost: false,
            });
        }

        // The parent keeps only the exposed ends; dropping every child-side
        // copy is what makes a real EOF observable.
        let AnonymousPipe {
            read: stdout_read,
            write: stdout_write,
        } = stdout_pipe;
        drop(stdout_write);
        let mut readers = vec![ReaderState {
            stream: PipelineStream::Stdout,
            fd: stdout_read,
            offset: 0,
            closed: false,
        }];
        for (index, pipe) in stderr_pipes.into_iter().enumerate() {
            if let Some(AnonymousPipe { read, write }) = pipe {
                drop(write);
                readers.push(ReaderState {
                    stream: PipelineStream::Stderr(index),
                    fd: read,
                    offset: 0,
                    closed: false,
                });
            }
        }
        let mut lanes: Vec<RelayLane> = Vec::new();
        for edge in edges {
            match edge {
                EdgeWiring::Direct(pipe) => drop(pipe),
                EdgeWiring::Relayed { producer, consumer } => {
                    // The stage ends were handed to their launches; this process
                    // keeps only the relay ends, so a real EOF is observable.
                    drop(producer.write);
                    drop(consumer.read);
                    lanes.push(RelayLane::new(producer.read, consumer.write));
                }
            }
        }
        let stdin = stdin_pipe.map(|AnonymousPipe { read, write }| {
            drop(read);
            write
        });

        let leaders: Vec<i64> = stages
            .iter()
            .filter_map(|stage| stage.handle.group().map(|group| i64::from(group.leader())))
            .collect();
        Ok(Self {
            stages,
            readers,
            stdin,
            cgroup,
            deadline_native_ms,
            stage_deadlines,
            lanes,
            terminated: false,
            descendants: std::sync::Mutex::new(
                crate::unix::contain::DescendantLedger::for_leaders(&leaders),
            ),
            descendants_sampled_at: AtomicU64::new(0),
        })
    }

    pub fn stdin_fd(&self) -> Option<BorrowedFd<'_>> {
        self.stdin.as_ref().map(|fd| fd.as_fd())
    }

    pub fn stdout_fd(&self) -> BorrowedFd<'_> {
        self.readers[0].fd.as_fd()
    }

    pub fn stderr_fd(&self, index: usize) -> Option<BorrowedFd<'_>> {
        self.readers
            .iter()
            .find(|reader| reader.stream == PipelineStream::Stderr(index))
            .map(|reader| reader.fd.as_fd())
    }

    /// Sets the graph's absolute deadline to an instant the caller already
    /// holds, so a budget converted from it carries no rounding drift.
    pub fn pin_deadline(&mut self, deadline_native_ms: u64) {
        self.deadline_native_ms = Some(deadline_native_ms);
    }

    /// The graph's absolute deadline on the monotonic clock, if it has one.
    pub fn deadline_native_ms(&self) -> Option<u64> {
        self.deadline_native_ms
    }

    /// Moves the graph deadline later: only a later bound within the exact-JSON
    /// ceiling, before the current bound elapsed and before the graph was
    /// terminated. Returns whether it was accepted, the graph bound now in force,
    /// the effective bound (the earlier of that bound and every unfinished
    /// stage's own cap), and the sorted stage indices whose cap is the effective
    /// bound. The limiting set is empty when the graph bound is the effective
    /// one. `None` for a graph without a deadline.
    pub fn extend_deadline(
        &mut self,
        requested: u64,
        now: u64,
    ) -> Option<(bool, u64, u64, Vec<usize>)> {
        const MAX_SAFE_NATIVE_MS: u64 = 9_007_199_254_740_991;
        let stored = self.deadline_native_ms?;
        let accepted = !self.terminated
            && now < stored
            && requested > stored
            && requested <= MAX_SAFE_NATIVE_MS;
        if accepted {
            self.deadline_native_ms = Some(requested);
        }
        let bound = self.deadline_native_ms.unwrap_or(stored);
        let (effective, limiting) = self.effective_deadline(bound);
        Some((accepted, bound, effective, limiting))
    }

    /// The effective bound and its limiting set against `graph_bound`: the
    /// earliest cap of a stage that has not exited yet, or the graph bound with
    /// an empty set when no cap is earlier.
    fn effective_deadline(&self, graph_bound: u64) -> (u64, Vec<usize>) {
        let mut effective = graph_bound;
        let mut limiting: Vec<usize> = Vec::new();
        for (index, cap) in self.stage_deadlines.iter().enumerate() {
            let Some(cap) = *cap else { continue };
            let unfinished = self
                .stages
                .get(index)
                .is_some_and(|stage| stage.exit.is_none() && !stage.lost);
            if !unfinished {
                continue;
            }
            if cap < effective {
                effective = cap;
                limiting.clear();
                limiting.push(index);
            } else if cap == effective && !limiting.is_empty() {
                limiting.push(index);
            }
        }
        if effective < graph_bound {
            (effective, limiting)
        } else {
            (graph_bound, Vec::new())
        }
    }

    /// The earliest due stage cap among unfinished stages, with its complete
    /// tied set. `None` while no cap has elapsed.
    fn due_stage_deadline(&self, now: u64) -> Option<StageDeadline> {
        let limit = self
            .stages
            .iter()
            .zip(&self.stage_deadlines)
            .filter(|(stage, _)| stage.exit.is_none() && !stage.lost)
            .filter_map(|(_, cap)| *cap)
            .filter(|cap| *cap <= now)
            .min()?;
        let indices = self
            .stages
            .iter()
            .zip(&self.stage_deadlines)
            .enumerate()
            .filter(|(_, (stage, _))| stage.exit.is_none() && !stage.lost)
            .filter(|(_, (_, cap))| **cap == Some(limit))
            .map(|(index, _)| index)
            .collect();
        Some(StageDeadline { limit, indices })
    }

    /// One bounded advance over readers, stages and the two deadline classes.
    pub fn advance(&mut self) -> Result<PipelineStep> {
        let mut step = PipelineStep::default();
        let now = monotonic_millis()?;
        for reader in &mut self.readers {
            if reader.closed {
                continue;
            }
            let mut buffer = vec![0u8; READ_CHUNK];
            match read_once(reader.fd.as_fd(), &mut buffer) {
                Ok(ReadOutcome::Data(n)) if n > 0 => {
                    step.chunks.push(PipelineChunk {
                        stream: reader.stream,
                        offset: reader.offset,
                        bytes: buffer[..n].to_vec(),
                    });
                    reader.offset += n as u64;
                }
                Ok(ReadOutcome::Data(_))
                | Ok(ReadOutcome::WouldBlock | ReadOutcome::Interrupted) => {}
                Ok(ReadOutcome::Closed) => {
                    reader.closed = true;
                    step.eofs.push(reader.stream);
                }
                Err(_) => {
                    reader.closed = true;
                    step.failed.push(reader.stream);
                }
            }
        }
        let observe_deadline = deadline_after(1)?;
        for stage in &mut self.stages {
            if stage.exit.is_some() || stage.lost {
                continue;
            }
            match stage.handle.observe(observe_deadline) {
                Ok(Observed::Exited(fact)) => {
                    stage.exit = Some(fact);
                    step.exits.push((stage.index, fact));
                }
                Ok(Observed::Pending) => {}
                Ok(Observed::ReapedElsewhere) | Err(_) => {
                    stage.lost = true;
                    step.lost.push(stage.index);
                }
            }
        }
        // A fork or an exit is the only moment a descendant can start leaving
        // the group. The group sample costs one libproc call per stage and names
        // a child while it is still inside its group; the identity pass that
        // follows adopts it by its own remembered id or by a parent identity that
        // is still owned.
        let mut forked = false;
        for stage in &mut self.stages {
            forked |= stage.handle.drain_notices();
        }
        self.sample_groups();
        if forked || !step.exits.is_empty() || !step.lost.is_empty() {
            let _ = self.observed_descendants();
        } else {
            self.observe_descendants();
        }
        // Decide the two deadline classes from the exits observed in this same
        // round, so a stage that already exited is never reclassified. The graph
        // bound wins a tie: an inherited cap never renames a graph decision, and
        // a cap never moves the graph bound.
        if !self.terminated {
            if self
                .deadline_native_ms
                .is_some_and(|deadline| now >= deadline)
            {
                self.terminate()?;
                step.deadline = true;
            } else if let Some(stage) = self.due_stage_deadline(now) {
                // A due stage cap is its own immutable decision: the graph ends
                // with the source that fired.
                self.terminate()?;
                step.stage_deadline = Some(stage);
            }
        }
        step.finished = self
            .stages
            .iter()
            .all(|stage| stage.exit.is_some() || stage.lost)
            && self.readers.iter().all(|reader| reader.closed);
        Ok(step)
    }

    /// The identities of every stage's own group whose leader is still live.
    pub fn group_identities(&self) -> Vec<crate::unix::contain::GroupIdentity> {
        self.stages
            .iter()
            .filter_map(|stage| stage.handle.group_identity())
            .collect()
    }

    /// Whether the graph was placed atomically, and whether its scope is proved
    /// empty right now: the cgroup when placed, otherwise every stage's own
    /// process group observed empty after its leader was reaped here.
    pub fn graph_cleanup(&self) -> (bool, bool) {
        match &self.cgroup {
            Some(scope) => (
                true,
                matches!(scope.emptiness(), Ok(crate::JobEmptiness::Empty)),
            ),
            None => (
                false,
                self.stages.iter().all(|stage| {
                    stage.handle.process_group_emptiness() == crate::JobEmptiness::Empty
                }),
            ),
        }
    }

    /// The exact readable offset of an exposed stream.
    pub fn stream_offset(&self, stream: PipelineStream) -> u64 {
        self.readers
            .iter()
            .find(|reader| reader.stream == stream)
            .map(|reader| reader.offset)
            .unwrap_or(0)
    }

    /// The raw exit for each stage that observed one, never invented.
    pub fn exit_facts(&self) -> Vec<(usize, ExitFact)> {
        self.stages
            .iter()
            .filter_map(|stage| stage.exit.map(|fact| (stage.index, fact)))
            .collect()
    }

    /// Terminates the whole graph: the one child cgroup when present, otherwise
    /// every process group this graph's launches created.
    pub fn terminate(&mut self) -> Result<Vec<GroupTermination>> {
        if self.terminated {
            return Ok(Vec::new());
        }
        self.terminated = true;
        if let Some(scope) = &self.cgroup {
            let _ = scope.kill();
            return Ok(Vec::new());
        }
        let mut outcomes = Vec::new();
        for stage in &self.stages {
            if let Ok(outcome) = request_group_termination(&stage.handle) {
                outcomes.push(outcome);
            }
        }
        Ok(outcomes)
    }

    /// One bounded step of every consumer edge; strict graphs have no lanes.
    pub fn step_relays(&mut self, now: u64) -> Vec<(usize, RelayUpdate)> {
        self.lanes
            .iter_mut()
            .enumerate()
            .map(|(edge, lane)| (edge, lane.step(now)))
            .collect()
    }

    /// Ends every unsettled lane at teardown and reports its settlement.
    pub fn shutdown_relays(&mut self, now: u64) -> Vec<(usize, RelayUpdate)> {
        self.lanes
            .iter_mut()
            .enumerate()
            .filter(|(_, lane)| !lane.settled())
            .map(|(edge, lane)| (edge, lane.shutdown(now)))
            .collect()
    }

    /// Whether every consumer edge has settled.
    pub fn relay_settled(&self) -> bool {
        self.lanes.iter().all(RelayLane::settled)
    }

    /// Whether this stage's own process group has no member left.
    pub fn stage_group_empty(&self, index: usize) -> bool {
        self.stages.get(index).is_some_and(|stage| {
            stage.handle.process_group_emptiness() == crate::JobEmptiness::Empty
        })
    }

    /// The process groups this graph owns, one per launched stage: the leader
    /// pid is also the group id, so a census of each group needs no extra
    /// state.
    pub fn stage_groups(&self) -> Vec<libc::pid_t> {
        self.stages
            .iter()
            .filter_map(|stage| stage.handle.group().map(|group| group.leader()))
            .collect()
    }

    /// The live descendants this graph owns outside its stages' groups: one
    /// attribution pass, so the answer is current. A descendant that left a
    /// stage's group stays attributable on darwin after its parent is gone,
    /// because the ledger seeds the leaders' own identities.
    pub fn observed_descendants(&self) -> Vec<crate::unix::contain::OwnedDescendant> {
        let leaders: Vec<i64> = self.stage_groups().into_iter().map(i64::from).collect();
        let mut ledger = self
            .descendants
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ledger.observe_all(&leaders)
    }

    /// Remembers every member of the stages' groups, by its own unique id, with
    /// one libproc call per group. Cheap enough for every advance, and it names
    /// a descendant while the link still exists.
    fn sample_groups(&self) {
        let leaders: Vec<i64> = self.stage_groups().into_iter().map(i64::from).collect();
        if leaders.is_empty() {
            return;
        }
        let mut ledger = self
            .descendants
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ledger.sample_groups(&leaders);
    }

    /// One cadence-limited attribution pass, so a graph that outlives its
    /// leaders' forks still remembers a descendant that leaves the group.
    fn observe_descendants(&self) {
        let now = monotonic_millis().unwrap_or(0);
        let last = self.descendants_sampled_at.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < ESCAPED_SAMPLE_MS {
            return;
        }
        self.descendants_sampled_at
            .store(now.max(1), Ordering::Relaxed);
        let _ = self.observed_descendants();
    }

    /// Requests termination of one stage's owned process group. `None` when the
    /// stage does not exist or the request itself could not be made; a refusal
    /// is returned as `GroupTermination::Refused`.
    pub fn stop_stage(&self, index: usize) -> Option<GroupTermination> {
        self.stages
            .get(index)
            .and_then(|stage| request_group_termination(&stage.handle).ok())
    }

    /// One bounded write to the graph stdin.
    pub fn write_stdin(&mut self, bytes: &[u8]) -> Result<usize> {
        let Some(fd) = self.stdin.as_ref() else {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "this graph has no pipe stdin",
            ));
        };
        match crate::unix::pipes::write_once(fd.as_fd(), bytes)? {
            crate::unix::pipes::WriteOutcome::Written(n) => Ok(n),
            crate::unix::pipes::WriteOutcome::WouldBlock
            | crate::unix::pipes::WriteOutcome::Interrupted => Ok(0),
            crate::unix::pipes::WriteOutcome::Closed => Err(CoreError::new(
                INVALID_ARGUMENT,
                "the graph stdin reader closed",
            )),
        }
    }

    /// Closes the graph stdin, so a reader sees a real EOF.
    pub fn close_stdin(&mut self) {
        self.stdin = None;
    }
}

// Pure tests: validation only, nothing is launched.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_stage_list_is_refused() {
        let spec = PipelineSpec {
            stages: &[],
            stdin: PipelineStdin::Closed,
            deadline_ms: None,
        };
        match Pipeline::spawn(&spec, None) {
            Err(PipelineError::Invalid(message)) => assert!(message.contains("at least one")),
            _ => panic!("an empty graph must not launch"),
        }
    }

    #[test]
    fn a_stage_without_a_program_is_refused() {
        let environment = Environment::Captured(Vec::new());
        let stage = PipelineStage {
            program: Path::new(""),
            args: &[],
            cwd: None,
            environment: &environment,
            capture_stderr: false,
            deadline_native_ms: None,
        };
        let spec = PipelineSpec {
            stages: std::slice::from_ref(&stage),
            stdin: PipelineStdin::Closed,
            deadline_ms: None,
        };
        match Pipeline::spawn(&spec, None) {
            Err(PipelineError::Invalid(message)) => assert!(message.contains("empty program")),
            _ => panic!("an empty program must not launch"),
        }
    }

    #[test]
    fn a_zero_deadline_is_refused() {
        let environment = Environment::Captured(Vec::new());
        let stage = PipelineStage {
            program: Path::new("/bin/true"),
            args: &[],
            cwd: None,
            environment: &environment,
            capture_stderr: false,
            deadline_native_ms: None,
        };
        let spec = PipelineSpec {
            stages: std::slice::from_ref(&stage),
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(0),
        };
        match Pipeline::spawn(&spec, None) {
            Err(PipelineError::Invalid(message)) => assert!(message.contains("positive")),
            _ => panic!("a zero deadline must not launch"),
        }
    }
}

// Native tests: real processes, Linux or macOS only, compiled and unrun here.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod native_tests {
    use super::*;

    fn drain(pipeline: &mut Pipeline) -> (Vec<u8>, Vec<(usize, ExitFact)>) {
        let mut output = Vec::new();
        let deadline = deadline_after(10_000).expect("deadline");
        loop {
            let step = pipeline.advance().expect("advance");
            for chunk in step.chunks {
                if chunk.stream == PipelineStream::Stdout {
                    assert_eq!(chunk.offset, output.len() as u64);
                    output.extend_from_slice(&chunk.bytes);
                }
            }
            if step.finished {
                break;
            }
            if monotonic_millis().expect("clock") >= deadline {
                panic!("pipeline did not finish");
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        (output, pipeline.exit_facts())
    }

    #[test]
    fn a_later_stage_launch_failure_leaves_no_unreaped_stage() {
        let _guard = REAP_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let environment = Environment::Inherited;
        let sleep_args = vec![OsString::from("30")];
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
            PipelineStage {
                program: Path::new("/nonexistent/f12-missing-binary"),
                args: &[],
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: None,
        };
        match Pipeline::spawn(&spec, None) {
            Err(PipelineError::Launch {
                index,
                launched,
                launched_pids,
                ..
            }) => {
                assert_eq!(index, 1, "the second stage is the one that failed");
                assert_eq!(launched, vec![0]);
                assert_eq!(launched_pids.len(), 1, "one stage was started");
                for pid in launched_pids {
                    // A signalled stage the failure path reaped is gone entirely:
                    // kill(2) answers ESRCH. A zombie still answers it, and a
                    // live unsignalled child would too â€” both fail this test.
                    // SAFETY: signal 0 is a pure existence query.
                    let rc = unsafe { libc::kill(pid, 0) };
                    assert_eq!(rc, -1, "pid {pid} must not answer at all");
                    assert_eq!(
                        last_errno(),
                        libc::ESRCH,
                        "pid {pid} reaped and gone, not a zombie"
                    );
                }
            }
            _ => panic!("the later stage must fail the launch"),
        }
    }

    /// The budget override is process-wide; the launch-failure tests that
    /// touch it run one at a time.
    static REAP_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn an_unproved_launch_reap_is_adopted_never_dropped() {
        let _guard = REAP_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        LAUNCH_REAP_BUDGET_OVERRIDE.store(0, std::sync::atomic::Ordering::SeqCst);
        let environment = Environment::Inherited;
        let sleep_args = vec![OsString::from("30")];
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
            PipelineStage {
                program: Path::new("/nonexistent/f12-missing-binary"),
                args: &[],
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: None,
        };
        let launched_pids = match Pipeline::spawn(&spec, None) {
            Err(PipelineError::Launch { launched_pids, .. }) => launched_pids,
            _ => panic!("the later stage must fail the launch"),
        };
        LAUNCH_REAP_BUDGET_OVERRIDE
            .store(LAUNCH_REAP_BUDGET_MS, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(launched_pids.len(), 1, "one stage was started");
        // The zero budget proved nothing, so the reaper owns the child now;
        // it settles the signalled sleep inside its own wider budget.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(10_000);
        while reaper_owned_count() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the adoption reaper settles the child it owns"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        for pid in launched_pids {
            // SAFETY: signal 0 is a pure existence query.
            let rc = unsafe { libc::kill(pid, 0) };
            assert_eq!(rc, -1, "pid {pid} must not answer at all");
            assert_eq!(
                last_errno(),
                libc::ESRCH,
                "pid {pid} reaped by the adopter, not zombied"
            );
        }
    }

    #[test]
    fn a_pending_observation_outlives_the_old_budget_and_ends_reaped() {
        let _guard = REAP_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        // A live child whose observations stay pending well past the reaper's
        // old two-second budget: the never-giving-up reaper still owns it at
        // that point, and its exit is reaped rather than dropped.
        let child = std::process::Command::new("/bin/sleep")
            .arg("4")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id() as libc::pid_t;
        // Ownership of the child passes to the reaper's exact-pid wait; the
        // standard library handle is forgotten so it never races the reap.
        std::mem::forget(child);
        let before = reaper_owned_count();
        adopt_unsettled(vec![ChildHandle::new(pid)]);
        let adopt_deadline = std::time::Instant::now() + std::time::Duration::from_millis(2_000);
        while reaper_owned_count() == before {
            assert!(
                std::time::Instant::now() < adopt_deadline,
                "the reaper takes ownership of the adopted child"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        // Past the old budget the observation is still pending â€” the child is
        // alive â€” and the reaper has NOT given up on it.
        std::thread::sleep(std::time::Duration::from_millis(2_500));
        assert_eq!(
            reaper_owned_count(),
            before + 1,
            "still owned past the old two-second budget"
        );
        // SAFETY: signal 0 is a pure existence query.
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0, "the child is still alive");
        // When it exits, the adoption ends reaped: ownership drops and the pid
        // is gone entirely, never a zombie.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(6_000);
        while reaper_owned_count() != before {
            assert!(
                std::time::Instant::now() < deadline,
                "the reaper settles the child it owns"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // SAFETY: signal 0 is a pure existence query.
        let rc = unsafe { libc::kill(pid, 0) };
        assert_eq!(rc, -1, "pid {pid} must not answer at all");
        assert_eq!(
            last_errno(),
            libc::ESRCH,
            "pid {pid} reaped after a pending past-budget observation, not zombied"
        );
    }

    #[test]
    fn two_stages_relay_the_first_output() {
        let environment = Environment::Inherited;
        let echo_args = vec![OsString::from("hello")];
        let tr_args = vec![OsString::from("a-z"), OsString::from("A-Z")];
        let stages = [
            PipelineStage {
                program: Path::new("/bin/echo"),
                args: &echo_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
            PipelineStage {
                program: Path::new("/usr/bin/tr"),
                args: &tr_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(10_000),
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        let (output, exits) = drain(&mut pipeline);
        assert_eq!(output, b"HELLO\n");
        assert_eq!(exits.len(), 2);
        for (_, fact) in exits {
            assert_eq!(fact, ExitFact::Exited { code: 0 });
        }
    }

    #[test]
    fn a_failing_stage_keeps_its_raw_exit() {
        let environment = Environment::Inherited;
        let args = vec![OsString::from("-c"), OsString::from("exit 3")];
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sh"),
                args: &args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
            PipelineStage {
                program: Path::new("/bin/cat"),
                args: &[],
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(10_000),
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        let (output, exits) = drain(&mut pipeline);
        assert!(output.is_empty());
        let first = exits
            .iter()
            .find(|(index, _)| *index == 0)
            .map(|(_, fact)| *fact);
        assert_eq!(first, Some(ExitFact::Exited { code: 3 }));
    }

    #[test]
    fn the_graph_deadline_terminates_every_stage() {
        let environment = Environment::Inherited;
        let sleep_args = vec![OsString::from("30")];
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
            PipelineStage {
                program: Path::new("/bin/cat"),
                args: &[],
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(200),
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        let deadline = deadline_after(5_000).expect("deadline");
        let mut saw_deadline = false;
        loop {
            let step = pipeline.advance().expect("advance");
            saw_deadline |= step.deadline;
            if step.finished {
                break;
            }
            if monotonic_millis().expect("clock") >= deadline {
                panic!("the deadline did not terminate the graph");
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(saw_deadline);
        assert_eq!(pipeline.exit_facts().len(), 2);
    }

    #[test]
    fn a_stage_cap_names_its_tied_set_and_ends_the_graph() {
        let environment = Environment::Inherited;
        let sleep_args = vec![OsString::from("30")];
        let cap = deadline_after(200).expect("stage cap");
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: Some(cap),
            },
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: Some(cap),
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(10_000),
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        let bound = deadline_after(5_000).expect("bound");
        let mut decision = None;
        let mut saw_graph_deadline = false;
        loop {
            let step = pipeline.advance().expect("advance");
            saw_graph_deadline |= step.deadline;
            if step.stage_deadline.is_some() {
                decision = step.stage_deadline;
            }
            if step.finished {
                break;
            }
            if monotonic_millis().expect("clock") >= bound {
                panic!("the stage cap did not terminate the graph");
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let decision = decision.expect("stage decision");
        assert_eq!(decision.limit, cap);
        assert_eq!(decision.indices, vec![0, 1]);
        assert!(!saw_graph_deadline);
        assert_eq!(pipeline.exit_facts().len(), 2);
    }

    #[test]
    fn a_stage_cap_bounds_the_effective_deadline_without_moving_the_graph() {
        let environment = Environment::Inherited;
        let sleep_args = vec![OsString::from("30")];
        let cap = deadline_after(5_000).expect("stage cap");
        let stages = [
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: Some(cap),
            },
            PipelineStage {
                program: Path::new("/bin/sleep"),
                args: &sleep_args,
                cwd: None,
                environment: &environment,
                capture_stderr: false,
                deadline_native_ms: None,
            },
        ];
        let spec = PipelineSpec {
            stages: &stages,
            stdin: PipelineStdin::Closed,
            deadline_ms: Some(10_000),
        };
        let mut pipeline = Pipeline::spawn(&spec, None).expect("spawn");
        let now = monotonic_millis().expect("clock");
        let requested = deadline_after(60_000).expect("requested");
        let (accepted, bound, effective, limiting) = pipeline
            .extend_deadline(requested, now)
            .expect("pipeline extension");
        assert!(accepted);
        assert_eq!(bound, requested);
        assert_eq!(effective, cap);
        assert_eq!(limiting, vec![0]);
        pipeline.terminate().expect("terminate");
    }
}
