//! Retained pseudoconsole controller.
//!
//! One controller owns the HPCON, the console-side pipe copies during creation,
//! the console-specific client attachment and every later resize/close command.
//! Creation and attachment run on the controller's own reserved thread, so a
//! pending native call never blocks the dispatcher, publication or the lanes.
//! The controller never returns an HPCON, never reports an optimistic geometry
//! and never reports `closeReturned` unless the local close invocation returned.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use windows_sys::Win32::System::Console::{
    ClosePseudoConsole, CreatePseudoConsole, ResizePseudoConsole, COORD, HPCON,
};

use super::handle::OwnedHandle;
use super::job::Job;
use super::launch::{spawn_in_job_console, validate_launch_spec, LaunchSpec};
use super::process::ChildProcess;
use super::terminal_lane::OutputReady;
use super::time::monotonic_millis;
use crate::error::{
    CoreError, Result, CAPACITY_EXCEEDED, CONSOLE_FAILED, INVALID_ARGUMENT, LAUNCH_FAILED, REVOKED,
};
use crate::Environment;

/// Largest accepted console dimension on either axis.
pub const MAX_CONSOLE_DIMENSION: u16 = 1000;
/// Bounded completed-resize replay cache selected by the corrected seam.
pub const MAX_COMPLETED_RESIZE_OUTCOMES: usize = 64;
/// Largest accepted exact command key.
pub const MAX_COMMAND_KEY_BYTES: usize = 256;

static CONTROL_GENERATION: AtomicU64 = AtomicU64::new(0);

/// A checked console geometry. Fields are private so no public constructor can
/// bypass validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleSize {
    columns: i16,
    rows: i16,
}

impl ConsoleSize {
    /// Positive exact integers, both at most `MAX_CONSOLE_DIMENSION`.
    pub fn new(columns: u16, rows: u16) -> Result<Self> {
        if columns == 0
            || rows == 0
            || columns > MAX_CONSOLE_DIMENSION
            || rows > MAX_CONSOLE_DIMENSION
        {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "console geometry must be positive and at most 1000 by 1000",
            ));
        }
        Ok(Self {
            columns: columns as i16,
            rows: rows as i16,
        })
    }

    pub fn columns(self) -> u16 {
        self.columns as u16
    }

    pub fn rows(self) -> u16 {
        self.rows as u16
    }

    fn coord(self) -> COORD {
        COORD {
            X: self.columns,
            Y: self.rows,
        }
    }
}

/// Exact native request identity. It is not an allocator or a wire field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsoleCommandKey(String);

impl ConsoleCommandKey {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty() || value.len() > MAX_COMMAND_KEY_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "a console command key must be non-empty and bounded",
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

/// Owned launch payload for the console-attached client.
#[derive(Clone, PartialEq, Eq)]
pub struct ConsoleLaunchSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
}

impl ConsoleLaunchSpec {
    fn owned(&self) -> LaunchSpec {
        LaunchSpec {
            executable: self.executable.clone(),
            args: self.args.clone(),
            command_line: self.command_line.clone(),
            cwd: self.cwd.clone(),
            environment: self.environment.clone(),
        }
    }
}

/// The worker's existing revocable launch decision, viewed by the controller.
pub trait LaunchBarrier: Send + Sync {
    /// Claimed on the control thread immediately before a native launch effect,
    /// under the owner's synchronization and with no state lock held across the
    /// call. `false` means the owner's decision revoked issuance.
    fn claim_issuance(&self) -> bool;
}

/// Precharged bounded control metadata. No native call and no thread allocate
/// is performed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleControlReservation {
    max_completed_resizes: usize,
    max_key_bytes: usize,
}

impl ConsoleControlReservation {
    pub fn new(max_completed_resizes: usize, max_key_bytes: usize) -> Result<Self> {
        if max_completed_resizes == 0 || max_completed_resizes > MAX_COMPLETED_RESIZE_OUTCOMES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the completed resize cache must be between 1 and 64 outcomes",
            ));
        }
        if max_key_bytes == 0 || max_key_bytes > MAX_COMMAND_KEY_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the command key bound must be positive and bounded",
            ));
        }
        Ok(Self {
            max_completed_resizes,
            max_key_bytes,
        })
    }

    pub fn max_completed_resizes(self) -> usize {
        self.max_completed_resizes
    }

    pub fn max_key_bytes(self) -> usize {
        self.max_key_bytes
    }
}

pub struct ConsoleStartRequest {
    pub key: ConsoleCommandKey,
    pub size: ConsoleSize,
    pub spec: ConsoleLaunchSpec,
    pub job: Arc<Job>,
    pub input_read: OwnedHandle,
    pub output_write: OwnedHandle,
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

struct ResizeResult {
    key: ConsoleCommandKey,
    requested: ConsoleSize,
    applied: Option<ConsoleSize>,
    hresult: Option<u32>,
    error: Option<CoreError>,
    at_native_ms: u64,
}

struct CloseFact {
    key: ConsoleCommandKey,
    started: bool,
    returned_at: Option<u64>,
    error: Option<CoreError>,
}

enum ControlJob {
    Resize(ConsoleCommandKey, ConsoleSize),
    Close,
}

struct ControlState {
    create: ConsoleCreateObservation,
    attach: ConsoleAttachObservation,
    geometry: Option<ConsoleSize>,
    active: Option<ConsoleCommandSnapshot>,
    active_size: Option<ConsoleSize>,
    queued: Option<(ConsoleCommandKey, ConsoleSize)>,
    close: Option<CloseFact>,
    local_close_started: bool,
    local_close_returned_at: Option<u64>,
    results: VecDeque<ResizeResult>,
    child: Option<ChildProcess>,
    first_error: Option<CoreError>,
    commands: VecDeque<ControlJob>,
    shutdown: bool,
    thread_done: bool,
}

struct ControlShared {
    reservation: ConsoleControlReservation,
    state: Mutex<ControlState>,
    wake: Condvar,
    startup: Mutex<Option<ConsoleStartRequest>>,
}

impl ControlShared {
    fn lock(&self) -> std::sync::MutexGuard<'_, ControlState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn first_error(&self, error: &CoreError) {
        let mut state = self.lock();
        if state.first_error.is_none() {
            state.first_error = Some(error.clone());
        }
    }
}

pub struct ConsoleController {
    shared: Arc<ControlShared>,
    thread: Option<JoinHandle<()>>,
    started: bool,
    start_key: Option<ConsoleCommandKey>,
    start_identity: Option<(ConsoleSize, ConsoleLaunchSpec, Arc<Job>)>,
    #[cfg(test)]
    wait_startup_completion: bool,
}

struct ControlDone {
    shared: Arc<ControlShared>,
}

impl Drop for ControlDone {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        if std::thread::panicking() {
            let error = CoreError::new(CONSOLE_FAILED, "the console controller panicked");
            if state.first_error.is_none() {
                state.first_error = Some(error.clone());
            }
            if state.create == ConsoleCreateObservation::Pending {
                state.create = ConsoleCreateObservation::Failed;
            }
            if state.attach == ConsoleAttachObservation::Pending {
                state.attach = ConsoleAttachObservation::Failed;
            }
            if let Some(close) = state.close.as_mut() {
                if close.returned_at.is_none() {
                    close.error = Some(error);
                }
            }
        }
        state.thread_done = true;
        drop(state);
        self.shared.wake.notify_all();
    }
}

struct HpcGuard {
    hpc: Option<HPCON>,
    shared: Arc<ControlShared>,
}

impl HpcGuard {
    fn new(hpc: HPCON, shared: Arc<ControlShared>) -> Self {
        Self {
            hpc: Some(hpc),
            shared,
        }
    }

    fn raw(&self) -> Option<HPCON> {
        self.hpc
    }

    /// Takes ownership of the raw console exactly once and closes it.
    fn close(&mut self) -> bool {
        match self.hpc.take() {
            Some(hpc) => {
                unsafe { ClosePseudoConsole(hpc) };
                true
            }
            None => false,
        }
    }
}

impl Drop for HpcGuard {
    fn drop(&mut self) {
        let shared = Arc::clone(&self.shared);
        close_console(&shared, self);
    }
}

impl ConsoleController {
    /// Allocates only bounded, precharged metadata. No native call, no thread.
    pub fn prepare(reservation: ConsoleControlReservation) -> Result<Self> {
        Ok(Self {
            shared: Arc::new(ControlShared {
                reservation,
                state: Mutex::new(ControlState {
                    create: ConsoleCreateObservation::NotStarted,
                    attach: ConsoleAttachObservation::NotAttempted,
                    geometry: None,
                    active: None,
                    active_size: None,
                    queued: None,
                    close: None,
                    local_close_started: false,
                    local_close_returned_at: None,
                    results: VecDeque::with_capacity(reservation.max_completed_resizes()),
                    child: None,
                    first_error: None,
                    commands: VecDeque::with_capacity(2),
                    shutdown: false,
                    thread_done: false,
                }),
                wake: Condvar::new(),
                startup: Mutex::new(None),
            }),
            thread: None,
            started: false,
            start_key: None,
            start_identity: None,
            #[cfg(test)]
            wait_startup_completion: false,
        })
    }

    /// Moves the request into the retained startup slot, then starts the
    /// reserved control thread. It never waits for create or attachment.
    pub fn start(&mut self, request: ConsoleStartRequest) -> ConsoleStartIssue {
        let key = request.key.clone();
        if self.started {
            if self.start_key.as_ref() == Some(&key)
                && self
                    .start_identity
                    .as_ref()
                    .is_some_and(|(size, spec, job)| {
                        *size == request.size
                            && *spec == request.spec
                            && Arc::ptr_eq(job, &request.job)
                    })
            {
                return ConsoleStartIssue::Replayed { request };
            }
            return ConsoleStartIssue::Refused {
                error: CoreError::new(
                    INVALID_ARGUMENT,
                    "a started console controller cannot accept different content",
                ),
                request,
            };
        }
        if let Err(error) = validate_launch_spec(&request.spec.owned()) {
            return ConsoleStartIssue::Refused { error, request };
        }
        let identity = (request.size, request.spec.clone(), Arc::clone(&request.job));
        if key.len() > self.shared.reservation.max_key_bytes() {
            return ConsoleStartIssue::Refused {
                error: CoreError::new(
                    INVALID_ARGUMENT,
                    "the console start key exceeds the reserved bound",
                ),
                request,
            };
        }
        *self
            .shared
            .startup
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(request);
        let generation = CONTROL_GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
        self.shared.lock().create = ConsoleCreateObservation::Pending;
        let thread_shared = Arc::clone(&self.shared);
        let spawned = std::thread::Builder::new()
            .name(format!("terminal-console-{generation}"))
            .spawn(move || {
                let _done = ControlDone {
                    shared: Arc::clone(&thread_shared),
                };
                control_main(thread_shared);
            });
        #[cfg(test)]
        if spawned.is_ok() && self.wait_startup_completion {
            let mut state = self.shared.lock();
            while !state.thread_done {
                state = self
                    .shared
                    .wake
                    .wait(state)
                    .unwrap_or_else(|p| p.into_inner());
            }
        }
        match spawned {
            Ok(thread) => {
                self.thread = Some(thread);
                self.started = true;
                self.start_key = Some(key);
                self.start_identity = Some(identity);
                ConsoleStartIssue::Issued
            }
            Err(error) => {
                self.shared.lock().create = ConsoleCreateObservation::NotStarted;
                let request = self
                    .shared
                    .startup
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take()
                    .expect("the retained startup payload is recovered");
                ConsoleStartIssue::Refused {
                    error: CoreError::new(
                        LAUNCH_FAILED,
                        format!("the console control thread did not start: {error}"),
                    ),
                    request,
                }
            }
        }
    }

    /// Enqueue only. Identical identity replays; changed identity is a conflict.
    pub fn resize(&mut self, key: ConsoleCommandKey, size: ConsoleSize) -> ConsoleIssue {
        if key.len() > self.shared.reservation.max_key_bytes() {
            return ConsoleIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "the resize key exceeds the reserved bound",
            ));
        }
        let mut state = self.shared.lock();
        let previous = if state
            .active
            .as_ref()
            .is_some_and(|active| active.key == key)
        {
            state.active_size
        } else if let Some((_, requested)) =
            state.queued.as_ref().filter(|(queued, _)| *queued == key)
        {
            Some(*requested)
        } else {
            state
                .results
                .iter()
                .find(|result| result.key == key)
                .map(|result| result.requested)
        };
        if let Some(requested) = previous {
            return if requested == size {
                ConsoleIssue::Replayed
            } else {
                ConsoleIssue::Refused(CoreError::new(
                    INVALID_ARGUMENT,
                    "the resize identity has different geometry",
                ))
            };
        }
        if self.start_key.as_ref() == Some(&key)
            || state.close.as_ref().is_some_and(|close| close.key == key)
        {
            return ConsoleIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "the command identity belongs to another command",
            ));
        }
        if state.close.is_some() || state.shutdown {
            return ConsoleIssue::Refused(CoreError::new(REVOKED, "the console is closing"));
        }
        if state.attach != ConsoleAttachObservation::Launched {
            return ConsoleIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "the console client is not launched",
            ));
        }
        if state
            .active
            .as_ref()
            .is_some_and(|active| active.key == key)
        {
            return ConsoleIssue::Replayed;
        }
        if state
            .queued
            .as_ref()
            .is_some_and(|(queued, _)| *queued == key)
        {
            return ConsoleIssue::Replayed;
        }
        if state.results.iter().any(|result| result.key == key) {
            return ConsoleIssue::Replayed;
        }
        let outstanding = usize::from(state.active.is_some()) + usize::from(state.queued.is_some());
        if state.results.len() + outstanding + 1 > self.shared.reservation.max_completed_resizes() {
            return ConsoleIssue::Refused(CoreError::new(
                CAPACITY_EXCEEDED,
                "the completed resize cache is full",
            ));
        }
        let snapshot = ConsoleCommandSnapshot {
            key: key.clone(),
            phase: ConsoleCommandPhase::Resize,
        };
        if state.active.is_none() {
            state.active = Some(snapshot);
            state.active_size = Some(size);
            state.commands.push_back(ControlJob::Resize(key, size));
            drop(state);
            self.shared.wake.notify_all();
            ConsoleIssue::Issued
        } else if state.queued.is_none() {
            state.queued = Some((key, size));
            ConsoleIssue::Issued
        } else {
            ConsoleIssue::Refused(CoreError::new(
                CAPACITY_EXCEEDED,
                "one resize is already queued",
            ))
        }
    }

    /// Enqueue the one reserved whole close. It is never consumed by resize
    /// capacity, rejects an unstarted queued resize, and waits only for the
    /// active call before closing.
    pub fn close(&mut self, key: ConsoleCommandKey) -> ConsoleIssue {
        if key.len() > self.shared.reservation.max_key_bytes() {
            return ConsoleIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "the close key exceeds the reserved bound",
            ));
        }
        let mut state = self.shared.lock();
        if self.start_key.as_ref() == Some(&key)
            || state
                .active
                .as_ref()
                .is_some_and(|active| active.key == key)
            || state
                .queued
                .as_ref()
                .is_some_and(|(queued, _)| *queued == key)
            || state.results.iter().any(|result| result.key == key)
        {
            return ConsoleIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "the command identity belongs to another command",
            ));
        }
        if let Some(close) = state.close.as_ref() {
            return if close.key == key {
                ConsoleIssue::Replayed
            } else {
                ConsoleIssue::Refused(CoreError::new(
                    REVOKED,
                    "a different whole close is already retained",
                ))
            };
        }
        if state.create == ConsoleCreateObservation::NotStarted || state.shutdown {
            return ConsoleIssue::Refused(CoreError::new(REVOKED, "the console was never started"));
        }
        if let Some((queued_key, requested)) = state.queued.take() {
            push_result(
                &mut state,
                self.shared.reservation.max_completed_resizes(),
                ResizeResult {
                    key: queued_key,
                    requested,
                    applied: None,
                    hresult: None,
                    error: Some(CoreError::new(
                        CONSOLE_FAILED,
                        "the whole close rejected the unstarted queued resize",
                    )),
                    at_native_ms: monotonic_millis(),
                },
            );
        }
        state.close = Some(CloseFact {
            key: key.clone(),
            started: state.local_close_started,
            returned_at: state.local_close_returned_at,
            error: if (state.thread_done || state.create == ConsoleCreateObservation::Failed)
                && state.local_close_returned_at.is_none()
            {
                Some(state.first_error.clone().unwrap_or_else(|| {
                    CoreError::new(
                        CONSOLE_FAILED,
                        "the controller ended without a console close result",
                    )
                }))
            } else {
                None
            },
        });
        if !state.thread_done
            && state.create != ConsoleCreateObservation::Failed
            && state.local_close_returned_at.is_none()
        {
            state.commands.push_back(ControlJob::Close);
        }
        drop(state);
        self.shared.wake.notify_all();
        ConsoleIssue::Issued
    }

    /// Qualification-only seam: pretend a console was created and its client
    /// launched, so a test can exercise the real queue bookkeeping with no
    /// native console. Only the fault-injection feature compiles it.
    #[cfg(feature = "terminal-fault-injection")]
    pub fn simulate_launched(&mut self, size: ConsoleSize) {
        let mut state = self.shared.lock();
        state.create = ConsoleCreateObservation::Created;
        state.attach = ConsoleAttachObservation::Launched;
        state.geometry = Some(size);
    }

    /// Qualification-only seam: emulate the control job finishing the queued
    /// resize with a failure. The entry leaves the controller queue and gains
    /// the same retained failure result the real job pushes when
    /// `ResizePseudoConsole` fails or the whole close rejects the queue.
    #[cfg(feature = "terminal-fault-injection")]
    pub fn fail_queued_resize(&mut self, error: CoreError) -> bool {
        let mut state = self.shared.lock();
        let Some((key, requested)) = state.queued.take() else {
            return false;
        };
        push_result(
            &mut state,
            self.shared.reservation.max_completed_resizes(),
            ResizeResult {
                key,
                requested,
                applied: None,
                hresult: None,
                error: Some(error),
                at_native_ms: monotonic_millis(),
            },
        );
        true
    }

    /// Bounded snapshot. It performs no OS call and may report a pending
    /// native call as pending, never as absent.
    pub fn observation(&self) -> ConsoleObservation {
        let state = self.shared.lock();
        ConsoleObservation {
            create: state.create,
            attach: state.attach,
            geometry: state.geometry,
            active: state.active.clone(),
            queued: state
                .queued
                .as_ref()
                .map(|(key, _)| ConsoleCommandSnapshot {
                    key: key.clone(),
                    phase: ConsoleCommandPhase::Resize,
                }),
            close_key: state.close.as_ref().map(|close| close.key.clone()),
            close_started: state.local_close_started,
            close_returned: state.local_close_returned_at.is_some(),
            child_pending: state.child.is_some(),
            first_error: state.first_error.clone(),
        }
    }

    pub fn poll(&self, key: &ConsoleCommandKey) -> ConsoleCommandPoll {
        let state = self.shared.lock();
        if let Some(close) = state.close.as_ref() {
            if close.key == *key {
                if let Some(returned) = close.returned_at {
                    return ConsoleCommandPoll::Closed {
                        returned_at_native_ms: returned,
                    };
                }
                if let Some(error) = close.error.as_ref() {
                    return ConsoleCommandPoll::Failed {
                        hresult: error.win32_code(),
                        error: error.clone(),
                    };
                }
                return ConsoleCommandPoll::Pending;
            }
        }
        if state
            .active
            .as_ref()
            .is_some_and(|active| active.key == *key)
        {
            return ConsoleCommandPoll::Pending;
        }
        if state
            .queued
            .as_ref()
            .is_some_and(|(queued, _)| *queued == *key)
        {
            return ConsoleCommandPoll::Pending;
        }
        if let Some(result) = state.results.iter().find(|result| result.key == *key) {
            if let Some(error) = result.error.as_ref() {
                return ConsoleCommandPoll::Failed {
                    hresult: result.hresult,
                    error: error.clone(),
                };
            }
            if let Some(geometry) = result.applied {
                return ConsoleCommandPoll::Applied {
                    geometry,
                    at_native_ms: result.at_native_ms,
                };
            }
        }
        ConsoleCommandPoll::Unknown
    }

    /// Moves the retained child once. Losing an observer cannot drop it.
    pub fn take_child(&mut self) -> Option<ChildProcess> {
        self.shared.lock().child.take()
    }

    /// Retirement-only bounded join. It never runs on the dispatcher, the
    /// output reader or a publication path.
    pub fn join(&mut self, bound: Duration) -> ConsoleJoin {
        if self.thread.is_none() {
            return ConsoleJoin::Joined;
        }
        let deadline = Instant::now() + bound;
        {
            let mut state = self.shared.lock();
            while !state.thread_done {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return ConsoleJoin::Pending;
                }
                let (guard, _) = self
                    .shared
                    .wake
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|p| p.into_inner());
                state = guard;
            }
        }
        let handle = self.thread.take().expect("checked thread");
        let _ = handle.join();
        ConsoleJoin::Joined
    }
}

impl Drop for ConsoleController {
    fn drop(&mut self) {
        // Last-resort sender disconnect only. A blocked control thread may not
        // observe this, so Drop promises neither disposal nor closeReturned.
        {
            let mut state = self.shared.lock();
            state.shutdown = true;
        }
        self.shared.wake.notify_all();
    }
}

fn push_result(state: &mut ControlState, max_completed: usize, result: ResizeResult) {
    if state.results.len() < max_completed {
        state.results.push_back(result);
    }
}

fn fail_startup(shared: &Arc<ControlShared>, error: CoreError, create: ConsoleCreateObservation) {
    shared.first_error(&error);
    let mut state = shared.lock();
    state.create = create;
    state.attach = ConsoleAttachObservation::Skipped;
    if let Some(close) = state.close.as_mut() {
        if close.error.is_none() && close.returned_at.is_none() {
            close.error = Some(error);
        }
    }
}

/// Qualification-only marker. It exists only when the fault feature is enabled,
/// so its absence from a product worker is a measurable property.
#[cfg(feature = "terminal-fault-injection")]
const TERMINAL_FAULT_MARKER: &str = "node-repl-terminal-fault-injection";

/// Qualification-only selector read from the worker environment. A product
/// build compiles this away entirely, including the variable name.
#[cfg(feature = "terminal-fault-injection")]
fn terminal_fault() -> Option<String> {
    std::env::var("NODE_REPL_TERMINAL_FAULT").ok()
}

/// Holds console creation so the caller's attach wait expires while the process
/// has provably created nothing yet.
#[cfg(feature = "terminal-fault-injection")]
fn terminal_fault_hold() {
    if terminal_fault().as_deref() != Some("hold") {
        return;
    }
    let millis = std::env::var("NODE_REPL_TERMINAL_FAULT_HOLD_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(12_000);
    std::thread::sleep(std::time::Duration::from_millis(millis));
}

fn control_main(shared: Arc<ControlShared>) {
    let request = shared
        .startup
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    let Some(request) = request else {
        return;
    };
    let ConsoleStartRequest {
        size,
        spec,
        job,
        input_read,
        output_write,
        output_ready,
        launch_permit,
        ..
    } = request;
    if !output_ready.is_live() {
        fail_startup(
            &shared,
            CoreError::new(CONSOLE_FAILED, "the output lane is not live"),
            ConsoleCreateObservation::Failed,
        );
        return;
    }
    if !launch_permit.claim_issuance() {
        fail_startup(
            &shared,
            CoreError::new(REVOKED, "the launch decision revoked console creation"),
            ConsoleCreateObservation::NotStarted,
        );
        return;
    }
    #[cfg(feature = "terminal-fault-injection")]
    {
        terminal_fault_hold();
        if terminal_fault().as_deref() == Some("create-failure") {
            // The same shape the real `created < 0` branch reports, so the
            // production error builder and wire projection are both exercised.
            fail_startup(
                &shared,
                CoreError::win32(CONSOLE_FAILED, TERMINAL_FAULT_MARKER, 0x8007_0057),
                ConsoleCreateObservation::Failed,
            );
            return;
        }
    }
    let mut hpc: HPCON = 0;
    let created = unsafe {
        CreatePseudoConsole(
            size.coord(),
            input_read.as_raw(),
            output_write.as_raw(),
            0,
            &mut hpc,
        )
    };
    if created < 0 {
        fail_startup(
            &shared,
            CoreError::win32(CONSOLE_FAILED, "CreatePseudoConsole", created as u32),
            ConsoleCreateObservation::Failed,
        );
        return;
    }
    let mut guard = HpcGuard::new(hpc, Arc::clone(&shared));
    {
        let mut state = shared.lock();
        state.create = ConsoleCreateObservation::Created;
        state.geometry = Some(size);
    }
    let attach_allowed = launch_permit.claim_issuance();
    if !attach_allowed {
        let mut state = shared.lock();
        state.attach = ConsoleAttachObservation::Skipped;
        drop(state);
        drop(input_read);
        drop(output_write);
        close_console(&shared, &mut guard);
        return;
    }
    {
        let mut state = shared.lock();
        state.attach = ConsoleAttachObservation::Pending;
    }
    let launched = spawn_in_job_console(&job, spec.owned(), hpc);
    // The creation guide closes the caller's console-side copies after
    // CreateProcessW returns, never after acknowledgement.
    drop(input_read);
    drop(output_write);
    match launched {
        Ok(child) => {
            let mut state = shared.lock();
            state.attach = ConsoleAttachObservation::Launched;
            state.child = Some(child);
            drop(state);
        }
        Err(error) => {
            shared.first_error(&error);
            let mut state = shared.lock();
            state.attach = ConsoleAttachObservation::Failed;
            drop(state);
            close_console(&shared, &mut guard);
            return;
        }
    }
    serve_commands(shared, guard);
}

fn close_console(shared: &Arc<ControlShared>, guard: &mut HpcGuard) {
    if guard.raw().is_none() {
        return;
    }
    let mut state = shared.lock();
    state.local_close_started = true;
    if let Some(close) = state.close.as_mut() {
        close.started = true;
    }
    drop(state);
    let closed = guard.close();
    let mut state = shared.lock();
    if closed {
        state.local_close_returned_at = Some(monotonic_millis());
    }
    let returned_at = state.local_close_returned_at;
    if let Some(close) = state.close.as_mut() {
        if closed {
            close.returned_at = returned_at;
        }
    }
    drop(state);
    shared.wake.notify_all();
}

fn serve_commands(shared: Arc<ControlShared>, mut guard: HpcGuard) {
    loop {
        let job = {
            let mut state = shared.lock();
            loop {
                if state.shutdown {
                    break ControlJob::Close;
                }
                if let Some(job) = state.commands.pop_front() {
                    break job;
                }
                state = shared.wake.wait(state).unwrap_or_else(|p| p.into_inner());
            }
        };
        match job {
            ControlJob::Resize(key, size) => {
                let hresult = match guard.raw() {
                    Some(hpc) => unsafe { ResizePseudoConsole(hpc, size.coord()) },
                    None => -1,
                };
                let failed = hresult < 0;
                {
                    let mut state = shared.lock();
                    if state
                        .active
                        .as_ref()
                        .is_some_and(|active| active.key == key)
                    {
                        state.active = None;
                        state.active_size = None;
                    }
                    let result = if failed {
                        ResizeResult {
                            key: key.clone(),
                            requested: size,
                            applied: None,
                            hresult: Some(hresult as u32),
                            error: Some(CoreError::win32(
                                CONSOLE_FAILED,
                                "ResizePseudoConsole",
                                hresult as u32,
                            )),
                            at_native_ms: monotonic_millis(),
                        }
                    } else {
                        state.geometry = Some(size);
                        ResizeResult {
                            key: key.clone(),
                            requested: size,
                            applied: Some(size),
                            hresult: None,
                            error: None,
                            at_native_ms: monotonic_millis(),
                        }
                    };
                    push_result(
                        &mut state,
                        shared.reservation.max_completed_resizes(),
                        result,
                    );
                    if state.close.is_none() {
                        if let Some((queued_key, queued_size)) = state.queued.take() {
                            state.active = Some(ConsoleCommandSnapshot {
                                key: queued_key.clone(),
                                phase: ConsoleCommandPhase::Resize,
                            });
                            state.active_size = Some(queued_size);
                            state
                                .commands
                                .push_back(ControlJob::Resize(queued_key, queued_size));
                        }
                    }
                }
                shared.wake.notify_all();
            }
            ControlJob::Close => {
                close_console(&shared, &mut guard);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::win32::pipes::{create_input_pipe, create_output_pipe};
    use crate::win32::terminal_lane::{ConsoleOutputLane, OutputLimits, OutputPoll, OutputStart};

    struct AlwaysIssued;

    impl LaunchBarrier for AlwaysIssued {
        fn claim_issuance(&self) -> bool {
            true
        }
    }

    fn key(value: &str) -> ConsoleCommandKey {
        ConsoleCommandKey::new(value).expect("key")
    }

    fn size(columns: u16, rows: u16) -> ConsoleSize {
        ConsoleSize::new(columns, rows).expect("size")
    }

    fn launched() -> ConsoleController {
        let controller =
            ConsoleController::prepare(ConsoleControlReservation::new(8, 64).expect("reservation"))
                .expect("prepare");
        {
            let mut state = controller.shared.lock();
            state.create = ConsoleCreateObservation::Created;
            state.attach = ConsoleAttachObservation::Launched;
            state.geometry = Some(size(80, 25));
        }
        controller
    }

    fn bounded<F: FnMut() -> bool>(mut condition: F) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    #[test]
    fn correction_start_completion_cannot_be_overwritten_by_pending() {
        struct Revoked;
        impl LaunchBarrier for Revoked {
            fn claim_issuance(&self) -> bool {
                false
            }
        }
        let job = Arc::new(Job::create().unwrap());
        let (input_read, input_writer) = create_input_pipe(None).unwrap();
        let (output_write, output_reader) = create_output_pipe(None).unwrap();
        let mut output =
            match ConsoleOutputLane::start(output_reader, 1, OutputLimits::new(16, 8).unwrap()) {
                OutputStart::Started(lane) => lane,
                OutputStart::Refused { .. } => panic!("output start"),
            };
        let mut controller =
            ConsoleController::prepare(ConsoleControlReservation::new(8, 64).unwrap()).unwrap();
        controller.wait_startup_completion = true;
        let request = ConsoleStartRequest {
            key: key("revoked"),
            size: size(80, 25),
            job,
            input_read,
            output_write,
            output_ready: output.ready(),
            launch_permit: Arc::new(Revoked),
            spec: ConsoleLaunchSpec {
                executable: PathBuf::from("cmd.exe"),
                args: vec![],
                command_line: None,
                cwd: None,
                environment: Environment::Inherited,
            },
        };
        assert!(matches!(
            controller.start(request),
            ConsoleStartIssue::Issued
        ));
        assert_eq!(
            controller.observation().create,
            ConsoleCreateObservation::NotStarted
        );
        assert_eq!(
            controller.observation().attach,
            ConsoleAttachObservation::Skipped
        );
        assert!(controller.observation().first_error.is_some());
        assert_eq!(controller.join(Duration::from_secs(1)), ConsoleJoin::Joined);
        drop(input_writer);
        assert!(matches!(
            output.join(Duration::from_secs(1)),
            crate::win32::terminal_lane::OutputJoin::Joined(_)
        ));
    }

    #[test]
    fn correction_late_close_projects_implicit_close_without_new_command() {
        let mut controller = launched();
        {
            let mut state = controller.shared.lock();
            state.attach = ConsoleAttachObservation::Skipped;
            state.local_close_started = true;
            state.local_close_returned_at = Some(42);
            state.thread_done = true;
        }
        assert!(controller.observation().close_returned);
        assert_eq!(controller.close(key("late")), ConsoleIssue::Issued);
        assert!(matches!(
            controller.poll(&key("late")),
            ConsoleCommandPoll::Closed {
                returned_at_native_ms: 42
            }
        ));
        assert!(controller.shared.lock().commands.is_empty());
    }

    #[test]
    fn correction_failed_create_close_before_control_done_is_failed() {
        let mut controller = launched();
        fail_startup(
            &controller.shared,
            CoreError::win32(CONSOLE_FAILED, "CreatePseudoConsole", 0x80070057),
            ConsoleCreateObservation::Failed,
        );
        assert!(!controller.shared.lock().thread_done);
        assert_eq!(controller.close(key("late")), ConsoleIssue::Issued);
        drop(ControlDone {
            shared: Arc::clone(&controller.shared),
        });
        assert!(matches!(
            controller.poll(&key("late")),
            ConsoleCommandPoll::Failed {
                hresult: Some(0x80070057),
                ..
            }
        ));
        let observation = controller.observation();
        assert!(!observation.close_started);
        assert!(!observation.close_returned);
        assert!(controller.shared.lock().commands.is_empty());
    }

    #[test]
    fn correction_late_close_after_failed_create_has_error_without_fake_return() {
        let mut controller = launched();
        fail_startup(
            &controller.shared,
            CoreError::new(CONSOLE_FAILED, "create failed"),
            ConsoleCreateObservation::Failed,
        );
        controller.shared.lock().thread_done = true;
        assert_eq!(controller.close(key("late")), ConsoleIssue::Issued);
        assert!(matches!(
            controller.poll(&key("late")),
            ConsoleCommandPoll::Failed { .. }
        ));
        assert!(!controller.observation().close_started);
        assert!(!controller.observation().close_returned);
        assert!(controller.shared.lock().commands.is_empty());
    }

    #[test]
    fn correction_resize_changed_payload_is_not_replay() {
        let mut controller = launched();
        assert_eq!(
            controller.resize(key("a"), size(80, 25)),
            ConsoleIssue::Issued
        );
        assert!(matches!(
            controller.resize(key("a"), size(90, 25)),
            ConsoleIssue::Refused(_)
        ));
        assert_eq!(controller.close(key("close")), ConsoleIssue::Issued);
        assert_eq!(
            controller.resize(key("a"), size(80, 25)),
            ConsoleIssue::Replayed
        );
    }

    #[test]
    fn console_bounds_are_checked_before_any_effect() {
        assert_eq!(MAX_CONSOLE_DIMENSION, 1000);
        assert!(ConsoleSize::new(0, 24).is_err());
        assert!(ConsoleSize::new(80, 0).is_err());
        assert!(ConsoleSize::new(1001, 24).is_err());
        assert!(ConsoleSize::new(1000, 1000).is_ok());
        assert!(ConsoleCommandKey::new("").is_err());
        assert!(ConsoleCommandKey::new("k").is_ok());
        assert!(ConsoleControlReservation::new(0, 64).is_err());
        assert!(ConsoleControlReservation::new(65, 64).is_err());
        assert!(ConsoleControlReservation::new(64, 0).is_err());
        assert!(ConsoleControlReservation::new(64, 257).is_err());
        assert!(ConsoleControlReservation::new(64, 256).is_ok());
    }

    #[test]
    fn resize_identity_capacity_and_close_reservation_are_exact() {
        let mut controller = launched();
        let active = key("a80");
        let queued = key("b100");
        let fresh_same_size = key("c80");
        assert!(matches!(
            controller.resize(active.clone(), size(80, 25)),
            ConsoleIssue::Issued
        ));
        assert!(matches!(
            controller.resize(queued.clone(), size(100, 30)),
            ConsoleIssue::Issued
        ));
        assert!(matches!(
            controller.resize(fresh_same_size.clone(), size(80, 25)),
            ConsoleIssue::Refused(_)
        ));
        assert!(matches!(
            controller.resize(active.clone(), size(80, 25)),
            ConsoleIssue::Replayed
        ));
        assert!(matches!(
            controller.resize(queued.clone(), size(100, 30)),
            ConsoleIssue::Replayed
        ));
        assert!(matches!(
            controller.poll(&active),
            ConsoleCommandPoll::Pending
        ));
        assert!(matches!(
            controller.poll(&queued),
            ConsoleCommandPoll::Pending
        ));
        assert!(matches!(
            controller.poll(&key("unknown")),
            ConsoleCommandPoll::Unknown
        ));
        let close_key = key("close");
        assert!(matches!(
            controller.close(close_key.clone()),
            ConsoleIssue::Issued
        ));
        assert!(matches!(
            controller.poll(&queued),
            ConsoleCommandPoll::Failed { .. }
        ));
        assert!(matches!(
            controller.resize(key("late"), size(80, 25)),
            ConsoleIssue::Refused(_)
        ));
        assert!(matches!(
            controller.close(close_key.clone()),
            ConsoleIssue::Replayed
        ));
        assert!(matches!(
            controller.close(key("other")),
            ConsoleIssue::Refused(_)
        ));
        let observation = controller.observation();
        assert_eq!(observation.active.expect("active").key, active);
        assert!(observation.queued.is_none());
        assert_eq!(observation.close_key, Some(close_key));
        assert!(!observation.close_started);
    }

    #[test]
    fn a_full_resize_cache_still_reserves_the_whole_close() {
        let mut controller = launched();
        {
            let mut state = controller.shared.lock();
            for index in 0..8 {
                state.results.push_back(ResizeResult {
                    key: key(&format!("done-{index}")),
                    requested: size(80, 25),
                    applied: Some(size(80, 25)),
                    hresult: None,
                    error: None,
                    at_native_ms: 1,
                });
            }
        }
        assert!(matches!(
            controller.resize(key("new"), size(80, 25)),
            ConsoleIssue::Refused(_)
        ));
        assert!(matches!(
            controller.poll(&key("done-0")),
            ConsoleCommandPoll::Applied { .. }
        ));
        assert!(matches!(
            controller.close(key("close")),
            ConsoleIssue::Issued
        ));
    }

    #[test]
    fn a_latched_close_settles_a_failed_startup_as_failure() {
        let mut controller = launched();
        let close_key = key("close");
        assert!(matches!(
            controller.close(close_key.clone()),
            ConsoleIssue::Issued
        ));
        fail_startup(
            &controller.shared,
            CoreError::new(CONSOLE_FAILED, "creation failed"),
            ConsoleCreateObservation::Failed,
        );
        assert!(matches!(
            controller.poll(&close_key),
            ConsoleCommandPoll::Failed { .. }
        ));
        let observation = controller.observation();
        assert_eq!(observation.create, ConsoleCreateObservation::Failed);
        assert!(!observation.close_returned);
        assert!(observation.first_error.is_some());
    }

    #[test]
    fn a_real_console_round_trips_bytes_resize_and_close() {
        let job = Arc::new(Job::create().expect("job"));
        let (input_read, _input_writer) = create_input_pipe(None).expect("input pipe");
        let (output_write, output_reader) = create_output_pipe(None).expect("output pipe");
        let mut output = match ConsoleOutputLane::start(
            output_reader,
            1,
            OutputLimits::new(65_536, 8_192).expect("limits"),
        ) {
            OutputStart::Started(lane) => lane,
            OutputStart::Refused { error, .. } => panic!("output refusal: {error:?}"),
        };
        let ready = output.ready();
        let mut controller =
            ConsoleController::prepare(ConsoleControlReservation::new(8, 64).expect("reservation"))
                .expect("prepare");
        let executable = std::env::var_os("COMSPEC")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("cmd.exe"));
        let request = ConsoleStartRequest {
            key: key("start"),
            size: size(80, 25),
            spec: ConsoleLaunchSpec {
                executable,
                args: vec![
                    OsString::from("/d"),
                    OsString::from("/c"),
                    OsString::from("echo hello-conpty"),
                ],
                cwd: None,
                command_line: None,
                environment: Environment::Inherited,
            },
            job: Arc::clone(&job),
            input_read,
            output_write,
            output_ready: ready,
            launch_permit: Arc::new(AlwaysIssued),
        };
        assert!(matches!(
            controller.start(request),
            ConsoleStartIssue::Issued
        ));
        if !bounded(|| controller.observation().attach == ConsoleAttachObservation::Launched) {
            let observation = controller.observation();
            panic!(
                "attach did not launch: create={:?} attach={:?} error={:?}",
                observation.create, observation.attach, observation.first_error
            );
        }
        let child = controller.take_child().expect("retained child");
        assert!(job.contains_process(&child).expect("membership"));

        let mut collected = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !String::from_utf8_lossy(&collected).contains("hello-conpty") {
            match output.take_batch(8_192) {
                OutputPoll::Batch(batch) => {
                    collected.extend_from_slice(batch.bytes());
                    let id = batch.id();
                    let length = batch.len();
                    let _ = output.acknowledge(id, length);
                }
                OutputPoll::End(_) => break,
                OutputPoll::Failed(error) => panic!("output failure: {error:?}"),
                OutputPoll::Idle | OutputPoll::Outstanding { .. } => {
                    if Instant::now() >= deadline {
                        panic!(
                            "console produced no output: child={:?} settle={:?} collected={:?}",
                            child.observed_exit_code(),
                            output.settlement(),
                            String::from_utf8_lossy(&collected)
                        );
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        assert!(String::from_utf8_lossy(&collected).contains("hello-conpty"));

        let resize_key = key("resize-1");
        assert!(matches!(
            controller.resize(resize_key.clone(), size(100, 30)),
            ConsoleIssue::Issued
        ));
        assert!(bounded(|| matches!(
            controller.poll(&resize_key),
            ConsoleCommandPoll::Applied { .. }
        )));

        let close_key = key("close-1");
        assert!(matches!(
            controller.close(close_key.clone()),
            ConsoleIssue::Issued
        ));
        assert!(bounded(|| matches!(
            controller.poll(&close_key),
            ConsoleCommandPoll::Closed { .. }
        )));
        let observation = controller.observation();
        assert_eq!(observation.geometry, Some(size(100, 30)));
        assert!(observation.close_returned);
        let _ = job.terminate(0);
        let _ = output.join(Duration::from_secs(10));
        assert!(matches!(
            controller.join(Duration::from_secs(10)),
            ConsoleJoin::Joined
        ));
    }
}
