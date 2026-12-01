//! Independently owned terminal lanes.
//!
//! The output lane reads the console output pipe on its own thread with bounded
//! storage and hands immutable batches to the worker for exact acknowledgement.
//! The input lane is the sole writer of the console input pipe: it drains queued
//! offsets, applies one ordinary fence or abort, settles each native write
//! exactly, and performs one optional synthetic interrupt. Neither lane holds a
//! state lock across an OS call, and only the caller's retirement path joins.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use windows_sys::Win32::Storage::FileSystem::ReadFile;

use super::handle::{last_win32_error, OwnedHandle};
use super::pipeline_relay::{duplicate_current_thread, READ_POLL};
use super::pipes::{PipeReader, PipeWriteFault, PipeWriter, ReadIntoOutcome, WriteResult};
use super::time::monotonic_millis;
use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT, REVOKED};

/// Largest producer storage B the worker may report.
pub const MAX_OUTPUT_STORAGE_BYTES: usize = 16 * 1024 * 1024;
/// Largest single borrowed batch K the worker may report.
pub const MAX_OUTPUT_BATCH_BYTES: usize = 1024 * 1024;
/// Largest waiting input queue Q the worker may report.
pub const MAX_INPUT_QUEUE_BYTES: usize = 16 * 1024 * 1024;
/// Largest single active input buffer W the worker may report.
pub const MAX_INPUT_ACTIVE_BYTES: usize = 256 * 1024;
/// The protocol allows at most two exact discard fragments per input lane.
pub const MAX_INPUT_DISCARDS: usize = 2;
/// Synthetic interrupt byte. It is not user data and carries no offset.
const INTERRUPT_BYTE: u8 = 0x03;
/// The exact Win32 code a cancelled synchronous write reports.
const ERROR_OPERATION_ABORTED: u32 = 995;

/// One exact proved-unwritten range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneDiscardRange {
    pub from: u64,
    pub to: u64,
}

impl LaneDiscardRange {
    fn between(from: u64, to: u64) -> Option<Self> {
        (to > from).then_some(Self { from, to })
    }
}

// ---------------------------------------------------------------------------
// Output lane
// ---------------------------------------------------------------------------

/// Bounded producer storage B and one borrowed batch bound K. Read scratch R is
/// derived here and is included in B: `R = min(B / 2, K)`, `B >= 2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimits {
    producer_bytes: usize,
    batch_bytes: usize,
    scratch_bytes: usize,
    queue_bytes: usize,
}

impl OutputLimits {
    pub fn new(producer_bytes: usize, batch_bytes: usize) -> Result<Self> {
        if !(2..=MAX_OUTPUT_STORAGE_BYTES).contains(&producer_bytes) {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the output producer storage bound must be between 2 bytes and the maximum",
            ));
        }
        if batch_bytes == 0 || batch_bytes > MAX_OUTPUT_BATCH_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the output batch bound must be positive and bounded",
            ));
        }
        let scratch_bytes = (producer_bytes / 2).min(batch_bytes);
        Ok(Self {
            producer_bytes,
            batch_bytes,
            scratch_bytes,
            queue_bytes: producer_bytes - scratch_bytes,
        })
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

/// A live output-lane receipt for console startup. It is not console authority.
#[derive(Clone)]
pub struct OutputReady {
    live: Arc<AtomicBool>,
}

impl OutputReady {
    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::SeqCst)
    }
}

/// One borrowed output batch. The caller owns these bytes until it acknowledges
/// the exact accepted prefix once; the lane retains no second copy.
#[derive(Debug)]
pub struct OutputBatch {
    id: u64,
    from: u64,
    bytes: Vec<u8>,
    start: usize,
    end: usize,
    owner: Arc<()>,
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

#[derive(Default)]
struct OutputState {
    queue: VecDeque<u8>,
    read_prefix: u64,
    acknowledged_prefix: u64,
    next_batch: u64,
    outstanding: Option<BorrowedOutput>,
    returned: Option<OutputBatch>,
    end: Option<OutputEnd>,
    discarded: Option<LaneDiscardRange>,
    disposed: bool,
    dispose_requested: bool,
    close_key: Option<String>,
    close_deadline: Option<u64>,
    reader_closed: bool,
    error: Option<CoreError>,
    thread_done: bool,
}

#[derive(Clone, Copy)]
struct BorrowedOutput {
    id: u64,
    from: u64,
    length: usize,
    accepted: usize,
    backing: usize,
}

struct OutputShared {
    generation: u64,
    limits: OutputLimits,
    state: Mutex<OutputState>,
    wake: Condvar,
    live: Arc<AtomicBool>,
    owner: Arc<()>,
}
impl OutputShared {
    fn lock(&self) -> std::sync::MutexGuard<'_, OutputState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

pub struct ConsoleOutputLane {
    shared: Arc<OutputShared>,
    thread: Option<JoinHandle<()>>,
}

struct OutputDone {
    shared: Arc<OutputShared>,
}

impl Drop for OutputDone {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        state.thread_done = true;
        self.shared.live.store(false, Ordering::SeqCst);
        drop(state);
        self.shared.wake.notify_all();
    }
}

impl ConsoleOutputLane {
    /// Starts the independent reader. It must be live before the controller
    /// creates a console; a start failure returns the untouched reader.
    pub fn start(reader: PipeReader, generation: u64, limits: OutputLimits) -> OutputStart {
        let shared = Arc::new(OutputShared {
            generation,
            limits,
            state: Mutex::new(OutputState {
                queue: VecDeque::with_capacity(limits.queue_bytes()),
                ..OutputState::default()
            }),
            wake: Condvar::new(),
            live: Arc::new(AtomicBool::new(true)),
            owner: Arc::new(()),
        });
        let reader_slot = Arc::new(Mutex::new(Some(reader)));
        let thread_slot = Arc::clone(&reader_slot);
        let thread_shared = Arc::clone(&shared);
        let spawned = std::thread::Builder::new()
            .name(format!("terminal-output-{generation}"))
            .spawn(move || {
                let _done = OutputDone {
                    shared: Arc::clone(&thread_shared),
                };
                let reader = thread_slot
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take()
                    .expect("the reader is present before the thread starts");
                output_main(thread_shared, reader);
            });
        match spawned {
            Ok(thread) => OutputStart::Started(Self {
                shared,
                thread: Some(thread),
            }),
            Err(error) => OutputStart::Refused {
                error: CoreError::new(
                    HANDLE_OPERATION_FAILED,
                    format!("the output lane thread did not start: {error}"),
                ),
                reader: reader_slot
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take()
                    .expect("the reader is recovered on refusal"),
            },
        }
    }

    pub fn ready(&self) -> OutputReady {
        OutputReady {
            live: Arc::clone(&self.shared.live),
        }
    }

    pub fn generation(&self) -> u64 {
        self.shared.generation
    }

    /// Takes the oldest retained bytes as one immutable batch. Only one batch
    /// may be outstanding until its exact accepted prefix is acknowledged.
    pub fn take_batch(&mut self, max_bytes: usize) -> OutputPoll {
        let limit = max_bytes.min(self.shared.limits.batch_bytes());
        let mut state = self.shared.lock();
        if let Some(batch) = state.outstanding {
            return OutputPoll::Outstanding { batch_id: batch.id };
        }
        if state.dispose_requested || (state.queue.is_empty() && state.returned.is_none()) {
            if let Some(error) = state.error.clone() {
                return OutputPoll::Failed(error);
            }
            if let Some(end) = state.end.clone() {
                return OutputPoll::End(end);
            }
            return OutputPoll::Idle;
        }
        if limit == 0 {
            return OutputPoll::Idle;
        }
        let batch_id = state.next_batch;
        state.next_batch = state
            .next_batch
            .checked_add(1)
            .expect("output batch sequence exhausted");
        let mut batch = if let Some(batch) = state.returned.take() {
            batch
        } else {
            let take = limit.min(state.queue.len());
            let from = state.read_prefix - state.queue.len() as u64;
            let bytes: Vec<u8> = state.queue.drain(..take).collect();
            OutputBatch {
                id: batch_id,
                from,
                start: 0,
                end: bytes.len(),
                bytes,
                owner: Arc::clone(&self.shared.owner),
            }
        };
        batch.id = batch_id;
        batch.end = batch.bytes.len().min(batch.start + limit);
        state.outstanding = Some(BorrowedOutput {
            id: batch.id,
            from: batch.from,
            length: batch.len(),
            accepted: 0,
            backing: batch.bytes.len() - batch.start,
        });
        drop(state);
        self.shared.wake.notify_all();
        OutputPoll::Batch(batch)
    }

    /// Commits the exact accepted prefix of the outstanding batch once.
    pub fn acknowledge(&mut self, batch_id: u64, accepted: usize) -> OutputAck {
        let mut state = self.shared.lock();
        let Some(mut outstanding) = state.outstanding else {
            return OutputAck::UnknownBatch { batch_id };
        };
        if outstanding.id != batch_id || accepted < outstanding.accepted {
            return OutputAck::UnknownBatch { batch_id };
        }
        let length = outstanding.length;
        if accepted > length {
            return OutputAck::TooLarge {
                batch_id,
                accepted,
                length,
            };
        }
        outstanding.accepted = accepted;
        state.outstanding = if accepted == outstanding.backing {
            None
        } else {
            Some(outstanding)
        };
        state.acknowledged_prefix = outstanding.from + accepted as u64;
        finalize_disposal(&mut state);
        let acknowledged_prefix = state.acknowledged_prefix;
        drop(state);
        self.shared.wake.notify_all();
        OutputAck::Acknowledged {
            accepted,
            acknowledged_prefix,
        }
    }

    /// Returns the actual allocation after accepting a cumulative prefix of this
    /// offer. Rejection returns the unchanged batch; no bytes or ticket are lost.
    /// A retained suffix keeps the sole K-byte slot and precedes producer bytes.
    pub fn settle_batch(
        &mut self,
        mut batch: OutputBatch,
        accepted: usize,
    ) -> std::result::Result<OutputAck, (OutputAck, OutputBatch)> {
        let mut state = self.shared.lock();
        let Some(ticket) = state.outstanding else {
            return Err((OutputAck::UnknownBatch { batch_id: batch.id }, batch));
        };
        if !Arc::ptr_eq(&self.shared.owner, &batch.owner)
            || ticket.id != batch.id
            || ticket.from != batch.from
            || ticket.length != batch.len()
            || accepted < ticket.accepted
        {
            return Err((OutputAck::UnknownBatch { batch_id: batch.id }, batch));
        }
        if accepted > batch.len() {
            return Err((
                OutputAck::TooLarge {
                    batch_id: batch.id,
                    accepted,
                    length: batch.len(),
                },
                batch,
            ));
        }
        state.acknowledged_prefix = batch.from + accepted as u64;
        state.outstanding = None;
        batch.from += accepted as u64;
        batch.start += accepted;
        if batch.start < batch.bytes.len() {
            state.returned = Some(batch);
        }
        finalize_disposal(&mut state);
        let acknowledged_prefix = state.acknowledged_prefix;
        drop(state);
        self.shared.wake.notify_all();
        Ok(OutputAck::Acknowledged {
            accepted,
            acknowledged_prefix,
        })
    }

    /// Effectful retained local reader close. The lane keeps draining until the
    /// earliest retained deadline, then closes its own handle on its thread.
    pub fn request_close(
        &self,
        key: impl Into<String>,
        deadline_native_ms: u64,
    ) -> OutputCloseIssue {
        let key = key.into();
        if key.is_empty() || key.len() > 256 {
            return OutputCloseIssue::Refused(CoreError::new(
                INVALID_ARGUMENT,
                "an output close key must be non-empty and bounded",
            ));
        }
        let mut state = self.shared.lock();
        if let Some(existing) = state.close_key.clone() {
            if existing != key {
                return OutputCloseIssue::Refused(CoreError::new(
                    REVOKED,
                    "the output lane already retains a different close identity",
                ));
            }
            let deadline = state.close_deadline.map_or(deadline_native_ms, |current| {
                current.min(deadline_native_ms)
            });
            state.close_deadline = Some(deadline);
            drop(state);
            self.shared.wake.notify_all();
            return OutputCloseIssue::Replayed {
                key,
                deadline_native_ms: deadline,
            };
        }
        if state.disposed {
            return OutputCloseIssue::Refused(CoreError::new(
                REVOKED,
                "the output lane is already disposed",
            ));
        }
        state.close_key = Some(key.clone());
        state.close_deadline = Some(deadline_native_ms);
        drop(state);
        self.shared.wake.notify_all();
        OutputCloseIssue::Accepted {
            key,
            deadline_native_ms,
        }
    }

    pub fn close_observation(&self) -> Option<OutputCloseObservation> {
        let state = self.shared.lock();
        let key = state.close_key.clone()?;
        let deadline = state.close_deadline.unwrap_or(0);
        if state.reader_closed {
            Some(OutputCloseObservation::Returned {
                key,
                read_prefix: state.read_prefix,
                reader_closed: true,
            })
        } else {
            Some(OutputCloseObservation::Pending {
                key,
                deadline_native_ms: deadline,
                read_prefix: state.read_prefix,
            })
        }
    }

    /// Explicit disposal of retained, never-acknowledged bytes. Only the known
    /// suffix is recorded; an unsettled borrowed batch must be acknowledged
    /// first.
    pub fn dispose_retained(&self) -> OutputDisposal {
        let mut state = self.shared.lock();
        if state.disposed {
            return OutputDisposal::AlreadyDisposed {
                discarded: state.discarded,
            };
        }
        state.dispose_requested = true;
        finalize_disposal(&mut state);
        let result = if let Some(ticket) = state.outstanding {
            OutputDisposal::Outstanding {
                batch_id: ticket.id,
            }
        } else if state.disposed {
            OutputDisposal::Disposed {
                discarded: state.discarded,
            }
        } else {
            OutputDisposal::Pending
        };
        drop(state);
        self.shared.wake.notify_all();
        result
    }

    pub fn settlement(&self) -> OutputSettlement {
        let state = self.shared.lock();
        OutputSettlement {
            generation: self.shared.generation,
            read_prefix: state.read_prefix,
            acknowledged_prefix: state.acknowledged_prefix,
            outstanding_batch: state.outstanding.map(|ticket| ticket.id),
            end: state.end.clone(),
            discarded: state.discarded,
            close_requested: state.close_key.clone(),
            reader_closed: state.reader_closed,
            error: state.error.clone(),
            joined: self.thread.is_none(),
        }
    }

    pub fn join(&mut self, bound: Duration) -> OutputJoin {
        if self.thread.is_none() {
            return OutputJoin::Joined(self.settlement());
        }
        if !self.thread_done(bound) {
            return OutputJoin::Pending(self.settlement());
        }
        let handle = self.thread.take().expect("checked thread");
        let _ = handle.join();
        OutputJoin::Joined(self.settlement())
    }

    fn thread_done(&self, bound: Duration) -> bool {
        let deadline = Instant::now() + bound;
        let mut state = self.shared.lock();
        while !state.thread_done {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .shared
                .wake
                .wait_timeout(state, remaining)
                .unwrap_or_else(|p| p.into_inner());
            state = guard;
        }
        true
    }
}

fn output_main(shared: Arc<OutputShared>, mut reader: PipeReader) {
    let mut scratch = Vec::with_capacity(shared.limits.scratch_bytes());
    loop {
        let (available, close_due, disposed) = {
            let state = shared.lock();
            (
                shared
                    .limits
                    .queue_bytes()
                    .saturating_sub(state.queue.len()),
                state
                    .close_deadline
                    .is_some_and(|deadline| monotonic_millis() >= deadline),
                state.dispose_requested,
            )
        };
        if disposed || close_due {
            break;
        }
        if available == 0 {
            let state = shared.lock();
            let wait = state
                .close_deadline
                .map(|deadline| {
                    Duration::from_millis(deadline.saturating_sub(monotonic_millis()).max(1))
                })
                .unwrap_or(READ_POLL)
                .min(READ_POLL);
            let (guard, _) = shared
                .wake
                .wait_timeout(state, wait)
                .unwrap_or_else(|p| p.into_inner());
            drop(guard);
            continue;
        }
        let take = available.min(shared.limits.scratch_bytes());
        scratch.clear();
        match reader.read_into(&mut scratch, take, Instant::now() + READ_POLL) {
            Ok(ReadIntoOutcome::Filled) => {
                if scratch.is_empty() {
                    continue;
                }
                let mut state = shared.lock();
                state.queue.extend(scratch.iter().copied());
                state.read_prefix += scratch.len() as u64;
                drop(state);
                shared.wake.notify_all();
            }
            Ok(ReadIntoOutcome::Timeout) => {}
            Ok(ReadIntoOutcome::Eof) => {
                let read_prefix = shared.lock().read_prefix;
                drop(reader);
                finish_output(
                    &shared,
                    OutputEnd::Eof {
                        at_native_ms: monotonic_millis(),
                        read_prefix,
                    },
                );
                return;
            }
            Err(error) => {
                let read_prefix = shared.lock().read_prefix;
                {
                    let mut state = shared.lock();
                    state.error = Some(error);
                }
                drop(reader);
                finish_output(
                    &shared,
                    OutputEnd::Failed {
                        at_native_ms: monotonic_millis(),
                        read_prefix,
                    },
                );
                return;
            }
        }
    }
    let read_prefix = shared.lock().read_prefix;
    drop(reader);
    finish_output(
        &shared,
        OutputEnd::ForcedClose {
            at_native_ms: monotonic_millis(),
            read_prefix,
        },
    );
}

fn finish_output(shared: &Arc<OutputShared>, end: OutputEnd) {
    let mut state = shared.lock();
    if state.end.is_none() {
        state.end = Some(end);
    }
    state.reader_closed = true;
    finalize_disposal(&mut state);
    drop(state);
    shared.wake.notify_all();
}

fn finalize_disposal(state: &mut OutputState) {
    if state.dispose_requested
        && !state.disposed
        && state.reader_closed
        && state.outstanding.is_none()
    {
        state.discarded = LaneDiscardRange::between(state.acknowledged_prefix, state.read_prefix);
        state.queue.clear();
        state.returned = None;
        state.disposed = true;
    }
}

// ---------------------------------------------------------------------------
// Input lane
// ---------------------------------------------------------------------------

/// The waiting queue bound Q and the single active buffer W.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputLimits {
    queued_bytes: usize,
    active_bytes: usize,
}

impl InputLimits {
    pub fn new(queued_bytes: usize, active_bytes: usize) -> Result<Self> {
        if queued_bytes == 0 || queued_bytes > MAX_INPUT_QUEUE_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the input queue bound must be positive and bounded",
            ));
        }
        if active_bytes == 0 || active_bytes > MAX_INPUT_ACTIVE_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the active input buffer must be positive and bounded",
            ));
        }
        Ok(Self {
            queued_bytes,
            active_bytes,
        })
    }

    pub fn queued_bytes(self) -> usize {
        self.queued_bytes
    }

    pub fn active_bytes(self) -> usize {
        self.active_bytes
    }
}

pub enum InputFeed {
    /// Ordinary user bytes enqueued by offsets.
    User,
    /// One captured read-only file feeds the same sole writer.
    File(OwnedHandle),
}

impl InputFeed {
    /// Moves the captured file handle into the sole lane; no duplicate or feeder.
    pub fn file(file: std::fs::File) -> Result<Self> {
        use std::os::windows::io::IntoRawHandle;
        let handle = OwnedHandle::from_raw_checked(
            file.into_raw_handle(),
            HANDLE_OPERATION_FAILED,
            "input file handle",
        )?;
        handle.clear_inheritance()?;
        Ok(Self::File(handle))
    }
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
        file: Option<OwnedHandle>,
    },
}

#[derive(Default)]
struct InputState {
    file_mode: bool,
    activated: bool,
    aborted: bool,
    stop_file: bool,
    queue: VecDeque<u8>,
    queued_bytes: usize,
    accepted_offset: u64,
    written_prefix: u64,
    fence: Option<(u64, u64)>,
    fence_applied: bool,
    active: Option<u64>,
    discard_queued: Option<LaneDiscardRange>,
    discard_active: Option<LaneDiscardRange>,
    abort_tail_from: Option<u64>,
    abort_grace: Option<u64>,
    interrupt_requested_at: Option<u64>,
    interrupt_deadline: Option<u64>,
    interrupt: Option<InterruptObservation>,
    last_write: Option<InputWriteSettlement>,
    writer_closed: bool,
    error: Option<CoreError>,
    file_eof: bool,
    thread_done: bool,
}

struct InputShared {
    generation: u64,
    limits: InputLimits,
    state: Mutex<InputState>,
    wake: Condvar,
    issue: Mutex<IssueState>,
    write_issued: AtomicU64,
    write_settled: AtomicU64,
    file_issued: AtomicU64,
    file_settled: AtomicU64,
    synthetic_issued: AtomicU64,
    synthetic_settled: AtomicU64,
    thread_handle: Mutex<Option<OwnedHandle>>,
}

#[derive(Default)]
struct IssueState {
    // A claimed cancellation may run without this lock, but blocks replacement
    // issuance until its native attempt retires. Completion can still commit.
    cancelling: bool,
}

impl InputShared {
    fn lock(&self) -> std::sync::MutexGuard<'_, InputState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

pub struct ConsoleInputLane {
    shared: Arc<InputShared>,
    thread: Option<JoinHandle<()>>,
}

struct InputDone {
    shared: Arc<InputShared>,
}

impl Drop for InputDone {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        state.thread_done = true;
        drop(state);
        self.shared.wake.notify_all();
    }
}

impl ConsoleInputLane {
    /// Starts the sole input lane. Startup refusal returns the untouched writer
    /// and captured file; nothing is issued before `activate`.
    pub fn start(
        writer: PipeWriter,
        generation: u64,
        limits: InputLimits,
        feed: InputFeed,
    ) -> InputStart {
        let is_file = matches!(feed, InputFeed::File(_));
        let file = match feed {
            InputFeed::User => None,
            InputFeed::File(file) => Some(file),
        };
        let shared = Arc::new(InputShared {
            generation,
            limits,
            state: Mutex::new(InputState {
                file_mode: is_file,
                queue: VecDeque::with_capacity(limits.queued_bytes()),
                ..InputState::default()
            }),
            wake: Condvar::new(),
            issue: Mutex::new(IssueState::default()),
            write_issued: AtomicU64::new(0),
            write_settled: AtomicU64::new(0),
            file_issued: AtomicU64::new(0),
            file_settled: AtomicU64::new(0),
            synthetic_issued: AtomicU64::new(0),
            synthetic_settled: AtomicU64::new(0),
            thread_handle: Mutex::new(None),
        });
        let resource_slot = Arc::new(Mutex::new(Some((writer, file))));
        let thread_slot = Arc::clone(&resource_slot);
        let thread_shared = Arc::clone(&shared);
        let spawned = std::thread::Builder::new()
            .name(format!("terminal-input-{generation}"))
            .spawn(move || {
                let _done = InputDone {
                    shared: Arc::clone(&thread_shared),
                };
                let (writer, file) = thread_slot
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take()
                    .expect("resources are present before the thread starts");
                input_main(thread_shared, Some(writer), file, is_file);
            })
            .map_err(|error| {
                CoreError::new(
                    HANDLE_OPERATION_FAILED,
                    format!("the input lane thread did not start: {error}"),
                )
            });
        match spawned {
            Ok(thread) => InputStart::Started(Self {
                shared,
                thread: Some(thread),
            }),
            Err(error) => {
                let (writer, file) = resource_slot
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take()
                    .expect("resources are recovered on refusal");
                InputStart::Refused {
                    error,
                    writer,
                    file,
                }
            }
        }
    }

    pub fn generation(&self) -> u64 {
        self.shared.generation
    }

    /// Client attachment settled; the lane may now issue console input.
    pub fn activate(&self) -> Result<()> {
        let mut state = self.shared.lock();
        if state.aborted || state.writer_closed {
            return Err(CoreError::new(
                REVOKED,
                "the input lane cannot activate after an abort",
            ));
        }
        state.activated = true;
        drop(state);
        self.shared.wake.notify_all();
        Ok(())
    }

    pub fn enqueue(&self, offset: u64, bytes: Vec<u8>) -> InputEnqueue {
        let mut state = self.shared.lock();
        if state.writer_closed && !state.aborted {
            return InputEnqueue::Closed;
        }
        if state.file_mode {
            return InputEnqueue::FileOwned;
        }
        if offset != state.accepted_offset {
            return InputEnqueue::OffsetMismatch {
                expected: state.accepted_offset,
                requested: offset,
            };
        }
        let Some(end) = offset.checked_add(bytes.len() as u64) else {
            return InputEnqueue::Full;
        };
        if let Some((final_offset, _)) = state.fence {
            if end > final_offset {
                return InputEnqueue::FenceExceeded { final_offset };
            }
        }
        if state.aborted {
            state.accepted_offset = end;
            update_abort_tail(&mut state);
            update_input_fence(&mut state);
            drop(state);
            self.shared.wake.notify_all();
            return InputEnqueue::Queued {
                offset,
                length: bytes.len(),
            };
        }
        if state.queued_bytes + bytes.len() > self.shared.limits.queued_bytes() {
            return InputEnqueue::Full;
        }
        let length = bytes.len();
        state.queued_bytes += length;
        state.accepted_offset += length as u64;
        if length > 0 {
            state.queue.extend(bytes);
        }
        drop(state);
        self.shared.wake.notify_all();
        InputEnqueue::Queued { offset, length }
    }

    pub fn fence(&self, final_offset: u64, deadline_native_ms: u64) -> InputFence {
        let mut state = self.shared.lock();
        if state.file_mode {
            return InputFence::Closed;
        }
        if let Some((existing, deadline)) = state.fence {
            if existing == final_offset {
                let deadline = deadline.min(deadline_native_ms);
                state.fence = Some((existing, deadline));
                drop(state);
                self.shared.wake.notify_all();
                return InputFence::AlreadyFenced {
                    final_offset: existing,
                    deadline_native_ms: deadline,
                };
            }
            return InputFence::Conflict {
                final_offset: existing,
                requested: final_offset,
            };
        }
        if state.aborted || state.writer_closed {
            return InputFence::Closed;
        }
        if final_offset < state.accepted_offset {
            return InputFence::Conflict {
                final_offset: state.accepted_offset,
                requested: final_offset,
            };
        }
        state.fence = Some((final_offset, deadline_native_ms));
        drop(state);
        self.shared.wake.notify_all();
        InputFence::Fenced {
            final_offset,
            deadline_native_ms,
        }
    }

    /// Freezes intake, discards the known unissued queued tail immediately, and
    /// leaves any issued write owned until its actual result commits.
    pub fn abort(
        &self,
        target: InputFenceTarget,
        grace_native_ms: Option<u64>,
    ) -> Result<InputAbort> {
        let _issue = self.shared.issue.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = self.shared.lock();
        let final_offset = match target {
            InputFenceTarget::Accepted => state
                .fence
                .map_or(state.accepted_offset, |(offset, _)| offset),
            InputFenceTarget::Final(value) => value,
        };
        if final_offset < state.accepted_offset
            || (state.file_mode && final_offset != state.accepted_offset)
            || state
                .fence
                .is_some_and(|(offset, _)| offset != final_offset)
        {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the abort conflicts with the retained input fence",
            ));
        }
        begin_abort(&mut state, final_offset, grace_native_ms);
        let result = InputAbort {
            final_offset,
            discarded: state.discard_queued,
            grace_native_ms: state.abort_grace,
        };
        drop(state);
        self.shared.wake.notify_all();
        Ok(result)
    }

    /// Requests the one synthetic interrupt byte. It is never user data and is
    /// issued only after ordinary I/O settles.
    pub fn request_interrupt(&self, grace_native_ms: u64) -> InterruptObservation {
        let mut state = self.shared.lock();
        if let Some(existing) = state.interrupt_requested_at {
            return InterruptObservation::AlreadyRequested {
                at_native_ms: existing,
            };
        }
        let at_native_ms = monotonic_millis();
        state.interrupt_requested_at = Some(at_native_ms);
        state.interrupt_deadline = Some(
            state
                .abort_grace
                .map_or(grace_native_ms, |bound| bound.min(grace_native_ms)),
        );
        if !state.activated {
            let observation = InterruptObservation::NotIssued {
                reason: "the client is not activated",
            };
            state.interrupt = Some(observation.clone());
            return observation;
        }
        if state.thread_done || state.writer_closed {
            let observation = InterruptObservation::NotIssued {
                reason: "the lane already finished",
            };
            state.interrupt = Some(observation.clone());
            return observation;
        }
        if state
            .interrupt_deadline
            .is_some_and(|deadline| at_native_ms >= deadline)
        {
            let observation = InterruptObservation::NotIssued {
                reason: "the interrupt grace expired",
            };
            state.interrupt = Some(observation.clone());
            return observation;
        }
        drop(state);
        self.shared.wake.notify_all();
        InterruptObservation::Requested { at_native_ms }
    }

    /// One cancellation attempt per monitor tick. It never waits for I/O and
    /// never issues or replaces a write.
    pub fn cancel_tick(&self) -> InputCancelObservation {
        enum InFlight {
            Write(u64),
            File(u64),
            Synthetic(u64),
        }
        let in_flight = {
            let mut issue = self.shared.issue.lock().unwrap_or_else(|p| p.into_inner());
            if issue.cancelling {
                return InputCancelObservation::Idle;
            }
            {
                let mut state = self.shared.lock();
                expire_input_fence(&mut state);
                let synthetic_pending = self.shared.synthetic_issued.load(Ordering::SeqCst)
                    != self.shared.synthetic_settled.load(Ordering::SeqCst);
                if synthetic_pending {
                    if state
                        .interrupt_deadline
                        .is_none_or(|deadline| monotonic_millis() < deadline)
                    {
                        return InputCancelObservation::Idle;
                    }
                } else if !state.aborted {
                    return InputCancelObservation::Idle;
                }
            }
            let plain = self.shared.write_issued.load(Ordering::SeqCst)
                != self.shared.write_settled.load(Ordering::SeqCst);
            let file = self.shared.file_issued.load(Ordering::SeqCst)
                != self.shared.file_settled.load(Ordering::SeqCst);
            let synthetic = self.shared.synthetic_issued.load(Ordering::SeqCst)
                != self.shared.synthetic_settled.load(Ordering::SeqCst);
            let flight = if synthetic {
                InFlight::Synthetic(self.shared.synthetic_issued.load(Ordering::SeqCst))
            } else if file {
                InFlight::File(self.shared.file_issued.load(Ordering::SeqCst))
            } else if plain {
                InFlight::Write(self.shared.write_issued.load(Ordering::SeqCst))
            } else {
                return InputCancelObservation::Idle;
            };
            issue.cancelling = true;
            flight
        };
        let handle_guard = self
            .shared
            .thread_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(handle) = handle_guard.as_ref() else {
            drop(handle_guard);
            self.shared
                .issue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .cancelling = false;
            return InputCancelObservation::NoThreadHandle;
        };
        let raw = handle.as_raw();
        drop(handle_guard);
        let ok = unsafe { windows_sys::Win32::System::IO::CancelSynchronousIo(raw) };
        let failure = if ok == 0 {
            Some(unsafe { windows_sys::Win32::Foundation::GetLastError() })
        } else {
            None
        };
        self.shared
            .issue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .cancelling = false;
        self.shared.wake.notify_all();
        if let Some(win32_code) = failure {
            let generation = match in_flight {
                InFlight::Write(generation)
                | InFlight::File(generation)
                | InFlight::Synthetic(generation) => generation,
            };
            return InputCancelObservation::Failed {
                generation,
                win32_code,
            };
        }
        match in_flight {
            InFlight::Write(generation) => InputCancelObservation::Cancelled { generation },
            InFlight::File(generation) => InputCancelObservation::CancelledFileRead { generation },
            InFlight::Synthetic(generation) => {
                InputCancelObservation::CancelledSynthetic { generation }
            }
        }
    }

    pub fn settlement(&self) -> InputSettlement {
        let state = self.shared.lock();
        InputSettlement {
            generation: self.shared.generation,
            accepted_offset: state.accepted_offset,
            written_prefix: state.written_prefix,
            queued_bytes: state.queued_bytes,
            active_generation: state.active,
            fence: state.fence.map(|(offset, _)| offset),
            fence_applied: state.fence_applied,
            discard_queued: state.discard_queued,
            discard_active: state.discard_active,
            interrupt: state.interrupt.clone().or_else(|| {
                state
                    .interrupt_requested_at
                    .map(|at_native_ms| InterruptObservation::Requested { at_native_ms })
            }),
            last_write: state.last_write.clone(),
            writer_closed: state.writer_closed,
            aborted: state.aborted,
            error: state.error.clone(),
            joined: self.thread.is_none(),
        }
    }

    pub fn join(&mut self, bound: Duration) -> InputJoin {
        if self.thread.is_none() {
            return InputJoin::Joined(self.settlement());
        }
        if !self.thread_done(bound) {
            return InputJoin::Pending(self.settlement());
        }
        let handle = self.thread.take().expect("checked thread");
        let _ = handle.join();
        InputJoin::Joined(self.settlement())
    }

    fn thread_done(&self, bound: Duration) -> bool {
        let deadline = Instant::now() + bound;
        let mut state = self.shared.lock();
        while !state.thread_done {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .shared
                .wake
                .wait_timeout(state, remaining)
                .unwrap_or_else(|p| p.into_inner());
            state = guard;
        }
        true
    }
}

fn input_main(
    shared: Arc<InputShared>,
    mut writer: Option<PipeWriter>,
    file: Option<OwnedHandle>,
    file_mode: bool,
) {
    match duplicate_current_thread() {
        Ok(handle) => {
            *shared
                .thread_handle
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(handle);
        }
        Err(error) => {
            {
                let mut state = shared.lock();
                state.error = Some(error);
            }
            drop(file);
            close_input_writer(&shared, &mut writer);
            return;
        }
    }
    let file = file;
    loop {
        let step = {
            let mut state = shared.lock();
            expire_input_fence(&mut state);
            expire_interrupt(&mut state);
            if state.aborted || state.error.is_some() {
                if state.active.is_some() {
                    InputStep::Wait
                } else if state.queue.is_empty() && interrupt_due(&state) {
                    InputStep::Interrupt
                } else {
                    InputStep::Stop
                }
            } else if !state.activated {
                InputStep::Wait
            } else if let Some((final_offset, _)) = state.fence {
                if state.written_prefix >= final_offset && state.queue.is_empty() {
                    if interrupt_due(&state) {
                        InputStep::Interrupt
                    } else {
                        InputStep::Stop
                    }
                } else if state.queue.front().is_some() {
                    InputStep::Queue
                } else if file_mode && !state.stop_file && !state.file_eof {
                    InputStep::File
                } else {
                    InputStep::Wait
                }
            } else if state.queue.front().is_some() {
                InputStep::Queue
            } else if file_mode && !state.stop_file && !state.file_eof {
                InputStep::File
            } else {
                InputStep::Wait
            }
        };
        let keep_going = match step {
            InputStep::Stop => break,
            InputStep::Wait => {
                let state = shared.lock();
                let (guard, _) = shared
                    .wake
                    .wait_timeout(state, READ_POLL)
                    .unwrap_or_else(|p| p.into_inner());
                drop(guard);
                true
            }
            InputStep::Queue => issue_queued(&shared, &mut writer),
            InputStep::File => issue_file(&shared, &mut writer, file.as_ref()),
            InputStep::Interrupt => issue_interrupt(&shared, &mut writer),
        };
        if !keep_going {
            break;
        }
    }
    drop(file);
    close_input_writer(&shared, &mut writer);
}

enum InputStep {
    Wait,
    Queue,
    File,
    Interrupt,
    Stop,
}

fn interrupt_due(state: &InputState) -> bool {
    state.interrupt_requested_at.is_some() && state.interrupt.is_none()
}

fn close_input_writer(shared: &Arc<InputShared>, writer: &mut Option<PipeWriter>) {
    if let Some(writer) = writer.take() {
        writer.close();
    }
    let mut state = shared.lock();
    state.writer_closed = true;
    update_input_fence(&mut state);
    drop(state);
    shared.wake.notify_all();
}

fn update_abort_tail(state: &mut InputState) {
    if let (Some(from), Some((final_offset, _))) = (state.abort_tail_from, state.fence) {
        // The unpublished tail can grow while the promised DATA prefix arrives.
        // Publish one immutable range only when its final extent is known.
        if state.accepted_offset == final_offset {
            state.discard_queued = LaneDiscardRange::between(from, final_offset);
        }
    }
}

fn update_input_fence(state: &mut InputState) {
    let Some((final_offset, _)) = state.fence else {
        return;
    };
    let queued = state
        .discard_queued
        .map_or(0, |range| range.to - range.from);
    let active = state
        .discard_active
        .map_or(0, |range| range.to - range.from);
    state.fence_applied = state.writer_closed
        && state.active.is_none()
        && state.queue.is_empty()
        && state.accepted_offset == final_offset
        && state.written_prefix + queued + active == final_offset;
}

fn begin_abort(state: &mut InputState, final_offset: u64, grace: Option<u64>) {
    if state.aborted {
        return;
    }
    state.fence.get_or_insert((final_offset, u64::MAX));
    state.aborted = true;
    state.stop_file = true;
    state.abort_grace = grace;
    state.abort_tail_from = Some(state.accepted_offset - state.queued_bytes as u64);
    state.queue.clear();
    state.queued_bytes = 0;
    update_abort_tail(state);
    update_input_fence(state);
}

fn expire_input_fence(state: &mut InputState) {
    if let Some((final_offset, deadline)) = state.fence {
        if !state.aborted && !state.fence_applied && monotonic_millis() >= deadline {
            begin_abort(state, final_offset, None);
        }
    }
}

fn expire_interrupt(state: &mut InputState) {
    if interrupt_due(state)
        && state
            .interrupt_deadline
            .is_some_and(|deadline| monotonic_millis() >= deadline)
    {
        state.interrupt = Some(InterruptObservation::NotIssued {
            reason: "the interrupt grace expired",
        });
    }
}

fn issue_queued(shared: &Arc<InputShared>, writer: &mut Option<PipeWriter>) -> bool {
    // Drain only W bytes into one W allocation; Q remains fixed byte storage.
    let (from, bytes) = {
        let issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = shared.lock();
        expire_input_fence(&mut state);
        if issue.cancelling
            || state.aborted
            || state.writer_closed
            || state.active.is_some()
            || state.queue.is_empty()
        {
            return true;
        }
        let from = state.accepted_offset - state.queued_bytes as u64;
        let take = state.queued_bytes.min(shared.limits.active_bytes());
        let bytes: Vec<u8> = state.queue.drain(..take).collect();
        state.queued_bytes -= take;
        (from, bytes)
    };
    write_input_buffer(shared, writer, from, bytes)
}

fn record_pre_issue_discard(shared: &Arc<InputShared>, from: u64, length: usize) {
    let mut state = shared.lock();
    state.active = None;
    if let Some(range) = LaneDiscardRange::between(from, from + length as u64) {
        state.discard_active = Some(range);
    }
    update_input_fence(&mut state);
    drop(state);
    shared.wake.notify_all();
}

fn write_input_buffer(
    shared: &Arc<InputShared>,
    writer: &mut Option<PipeWriter>,
    from: u64,
    bytes: Vec<u8>,
) -> bool {
    let mut accepted = 0;
    while accepted < bytes.len() {
        let generation = {
            let issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
            let mut state = shared.lock();
            expire_input_fence(&mut state);
            if state.aborted || state.writer_closed {
                drop(state);
                drop(issue);
                record_pre_issue_discard(shared, from + accepted as u64, bytes.len() - accepted);
                return true;
            }
            if issue.cancelling {
                drop(issue);
                let (guard, _) = shared
                    .wake
                    .wait_timeout(state, READ_POLL)
                    .unwrap_or_else(|p| p.into_inner());
                drop(guard);
                continue;
            }
            let generation = shared.write_issued.fetch_add(1, Ordering::SeqCst) + 1;
            state.active = Some(generation);
            generation
        };
        let remaining = &bytes[accepted..];
        let result = match writer.as_mut() {
            Some(sink) => exact_input_write(sink, remaining),
            None => WriteResult {
                written: 0,
                error: Some(CoreError::new(REVOKED, "the input writer is absent")),
            },
        };
        let written = result.written.min(remaining.len());
        commit_write(
            shared,
            generation,
            from + accepted as u64,
            remaining,
            result,
        );
        accepted += written;
        // Partial success retries from this same W allocation, never into Q.
        if stop_after_input_write(shared, from + accepted as u64, bytes.len() - accepted) {
            return true;
        }
    }
    true
}

fn stop_after_input_write(shared: &Arc<InputShared>, from: u64, length: usize) -> bool {
    if !shared.lock().aborted {
        return false;
    }
    // Abort may win after commit_write observed partial success. The same W
    // allocation still owns this suffix until this return, even though no OS
    // write is outstanding. Reuse the exact pre-issue discard path; if abort
    // won before commit, this repeats the identical range without adding it.
    if length > 0 {
        record_pre_issue_discard(shared, from, length);
    }
    true
}

fn commit_write(
    shared: &Arc<InputShared>,
    generation: u64,
    from: u64,
    bytes: &[u8],
    mut result: WriteResult,
) {
    let accepted = result.written.min(bytes.len());
    if accepted == 0 && !bytes.is_empty() && result.error.is_none() {
        result.error = Some(CoreError::new(
            HANDLE_OPERATION_FAILED,
            "the input write made no progress",
        ));
    }
    let _issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
    let mut state = shared.lock();
    // This sole writer only advances a contiguous prefix; discarded bytes never
    // get skipped over to produce a stronger prefix.
    if state.written_prefix == from {
        state.written_prefix += accepted as u64;
    }
    state.last_write = Some(InputWriteSettlement {
        generation,
        from,
        length: bytes.len(),
        written: accepted,
        cancelled: result
            .error
            .as_ref()
            .is_some_and(|error| error.win32_code() == Some(ERROR_OPERATION_ABORTED)),
        win32_code: result.error.as_ref().and_then(CoreError::win32_code),
        error: result.error.clone(),
    });
    if let Some(error) = result.error {
        if state.error.is_none() {
            state.error = Some(error);
        }
        let final_offset = state
            .fence
            .map_or(state.accepted_offset, |(offset, _)| offset);
        begin_abort(&mut state, final_offset, None);
    }
    if state.aborted {
        state.discard_active =
            LaneDiscardRange::between(from + accepted as u64, from + bytes.len() as u64);
    }
    state.active = None;
    update_input_fence(&mut state);
    // The actual prefix/error is visible before this generation is settled.
    shared.write_settled.store(generation, Ordering::SeqCst);
    drop(state);
    shared.wake.notify_all();
}

fn issue_file(
    shared: &Arc<InputShared>,
    writer: &mut Option<PipeWriter>,
    file: Option<&OwnedHandle>,
) -> bool {
    let Some(file) = file else {
        return true;
    };
    let mut buffer = vec![0u8; shared.limits.active_bytes()];
    let generation = {
        let issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = shared.lock();
        expire_input_fence(&mut state);
        if issue.cancelling || state.aborted || state.stop_file || state.writer_closed {
            return true;
        }
        shared.file_issued.fetch_add(1, Ordering::SeqCst) + 1
    };
    let mut read = 0;
    let ok = unsafe {
        ReadFile(
            file.as_raw(),
            buffer.as_mut_ptr(),
            buffer.len() as u32,
            &mut read,
            std::ptr::null_mut(),
        )
    };
    let error = if ok == 0 {
        Some(last_win32_error(
            HANDLE_OPERATION_FAILED,
            "ReadFile(input file)",
        ))
    } else {
        None
    };
    buffer.truncate(read as usize);
    let from = {
        let _issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = shared.lock();
        let from = state.accepted_offset;
        if let Some(error) = error {
            if state.error.is_none() {
                state.error = Some(error);
            }
            state.stop_file = true;
            let final_offset = state.fence.map_or(from, |(offset, _)| offset);
            begin_abort(&mut state, final_offset, None);
            buffer.clear();
        } else if state.aborted || state.stop_file {
            buffer.clear(); // Late read is owned, but never accepted as input.
        } else if read == 0 {
            state.file_eof = true;
            state.fence.get_or_insert((from, u64::MAX));
        } else {
            if let Some((final_offset, _)) = state.fence {
                buffer.truncate(final_offset.saturating_sub(from) as usize);
            }
            state.accepted_offset += buffer.len() as u64;
            if buffer.is_empty() {
                state.stop_file = true;
            }
        }
        shared.file_settled.store(generation, Ordering::SeqCst);
        from
    };
    // Reuse this exact W allocation as the active write, with no queue copy.
    write_input_buffer(shared, writer, from, buffer)
}

fn issue_interrupt(shared: &Arc<InputShared>, writer: &mut Option<PipeWriter>) -> bool {
    let generation = {
        let issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
        let mut state = shared.lock();
        expire_interrupt(&mut state);
        if issue.cancelling
            || state.active.is_some()
            || state.writer_closed
            || !interrupt_due(&state)
        {
            return true;
        }
        shared.synthetic_issued.fetch_add(1, Ordering::SeqCst) + 1
    };
    let result = match writer.as_mut() {
        Some(sink) => exact_input_write(sink, &[INTERRUPT_BYTE]),
        None => WriteResult {
            written: 0,
            error: Some(CoreError::new(REVOKED, "the input writer is absent")),
        },
    };
    let _issue = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
    let mut state = shared.lock();
    if state.error.is_none() {
        state.error = result.error.clone();
    }
    state.interrupt = Some(if result.written == 1 {
        InterruptObservation::Written {
            at_native_ms: monotonic_millis(),
        }
    } else {
        InterruptObservation::NotIssued {
            reason: "the synthetic interrupt write did not complete",
        }
    });
    shared.synthetic_settled.store(generation, Ordering::SeqCst);
    drop(state);
    shared.wake.notify_all();
    true
}

fn exact_input_write(sink: &mut PipeWriter, bytes: &[u8]) -> WriteResult {
    let result = sink.write_typed(bytes);
    let error = result.fault.map(|fault| match fault {
        PipeWriteFault::PeerClosed { win32_code } | PipeWriteFault::Cancelled { win32_code } => {
            CoreError::win32(HANDLE_OPERATION_FAILED, "WriteFile(input)", win32_code)
        }
        PipeWriteFault::Os { error, .. } => error,
    });
    WriteResult {
        written: result.written,
        error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::win32::pipes::{create_input_pipe, create_output_pipe};
    use crate::ReadOutcome;

    fn start_input(writer: PipeWriter) -> ConsoleInputLane {
        match ConsoleInputLane::start(
            writer,
            1,
            InputLimits::new(1024, 4).expect("limits"),
            InputFeed::User,
        ) {
            InputStart::Started(lane) => lane,
            InputStart::Refused { error, .. } => panic!("input refusal: {error:?}"),
        }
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
    fn correction_owning_settlement_retains_allocation_order_and_errors() {
        let mut lane = memory_output();
        let OutputPoll::Batch(batch) = lane.take_batch(8) else {
            panic!("batch")
        };
        let allocation = batch.bytes.as_ptr();
        let (_, batch) = lane.settle_batch(batch, 9).expect_err("oversized prefix");
        assert_eq!(batch.bytes(), b"abcdefgh");
        let mut other = memory_output();
        let (_, batch) = other.settle_batch(batch, 2).expect_err("foreign lane");
        assert_eq!(lane.settlement().acknowledged_prefix, 0);
        lane.settle_batch(batch, 2).unwrap();
        {
            let mut state = lane.shared.lock();
            state.queue.extend(b"ijklmnop");
            state.read_prefix = 16;
        }
        for expected in [b"cd", b"ef", b"gh"] {
            let OutputPoll::Batch(batch) = lane.take_batch(2) else {
                panic!("suffix")
            };
            assert_eq!(batch.bytes(), expected);
            assert_eq!(batch.bytes.as_ptr(), allocation);
            lane.settle_batch(batch, 2).unwrap();
            assert_eq!(lane.shared.lock().queue.len(), 8);
        }
        assert_eq!(lane.settlement().acknowledged_prefix, 8);
        let OutputPoll::Batch(batch) = lane.take_batch(8) else {
            panic!("producer queue")
        };
        assert_eq!(batch.bytes(), b"ijklmnop");
        assert_eq!(batch.from(), 8);
        lane.settle_batch(batch, 8).unwrap();
        assert_eq!(lane.settlement().acknowledged_prefix, 16);
    }

    #[test]
    fn correction_disposal_includes_late_read_and_borrowed_suffix() {
        let mut lane = memory_output();
        let OutputPoll::Batch(batch) = lane.take_batch(8) else {
            panic!("batch")
        };
        assert!(matches!(
            lane.dispose_retained(),
            OutputDisposal::Outstanding { .. }
        ));
        {
            let mut state = lane.shared.lock();
            state.queue.extend(b"ijkl");
            state.read_prefix = 12;
        }
        finish_output(
            &lane.shared,
            OutputEnd::ForcedClose {
                at_native_ms: 1,
                read_prefix: 12,
            },
        );
        assert_eq!(lane.settlement().discarded, None);
        lane.settle_batch(batch, 3).unwrap();
        assert_eq!(
            lane.settlement().discarded,
            Some(LaneDiscardRange { from: 3, to: 12 })
        );
        assert!(matches!(
            lane.dispose_retained(),
            OutputDisposal::AlreadyDisposed { .. }
        ));
        assert!(matches!(lane.take_batch(8), OutputPoll::End(_)));
    }

    fn memory_input() -> ConsoleInputLane {
        ConsoleInputLane {
            shared: Arc::new(InputShared {
                generation: 1,
                limits: InputLimits::new(8, 4).unwrap(),
                state: Mutex::new(InputState {
                    queue: VecDeque::with_capacity(8),
                    ..InputState::default()
                }),
                wake: Condvar::new(),
                issue: Mutex::new(IssueState::default()),
                write_issued: AtomicU64::new(0),
                write_settled: AtomicU64::new(0),
                file_issued: AtomicU64::new(0),
                file_settled: AtomicU64::new(0),
                synthetic_issued: AtomicU64::new(0),
                synthetic_settled: AtomicU64::new(0),
                thread_handle: Mutex::new(None),
            }),
            thread: None,
        }
    }

    #[test]
    fn correction_abort_missing_prefix_is_exact_idempotent_and_conflicting() {
        let lane = memory_input();
        lane.enqueue(0, b"ab".to_vec());
        lane.abort(InputFenceTarget::Final(6), Some(40)).unwrap();
        assert!(lane.abort(InputFenceTarget::Final(1), None).is_err());
        assert!(lane.abort(InputFenceTarget::Final(7), None).is_err());
        assert_eq!(
            lane.abort(InputFenceTarget::Accepted, Some(90))
                .unwrap()
                .grace_native_ms,
            Some(40)
        );
        assert_eq!(lane.settlement().discard_queued, None);
        close_input_writer(&lane.shared, &mut None);
        assert!(!lane.settlement().fence_applied);
        assert!(matches!(
            lane.enqueue(2, b"cdef".to_vec()),
            InputEnqueue::Queued { length: 4, .. }
        ));
        let settled = lane.settlement();
        assert_eq!(settled.accepted_offset, 6);
        assert_eq!(
            settled.discard_queued,
            Some(LaneDiscardRange { from: 0, to: 6 })
        );
        assert!(settled.fence_applied);
        assert_eq!(
            lane.abort(InputFenceTarget::Final(6), None)
                .unwrap()
                .discarded,
            settled.discard_queued
        );
        assert!(matches!(
            lane.enqueue(6, vec![0]),
            InputEnqueue::FenceExceeded { .. }
        ));
    }

    #[test]
    fn correction_abort_after_partial_commit_accounts_retained_w_suffix() {
        let lane = memory_input();
        {
            let mut state = lane.shared.lock();
            state.accepted_offset = 8;
            state.queue.extend(b"efgh");
            state.queued_bytes = 4;
            state.active = Some(1);
        }
        lane.shared.write_issued.store(1, Ordering::SeqCst);
        commit_write(
            &lane.shared,
            1,
            0,
            b"abcd",
            WriteResult {
                written: 2,
                error: None,
            },
        );
        assert_eq!(lane.settlement().discard_active, None);
        lane.abort(InputFenceTarget::Accepted, None).unwrap();
        assert!(stop_after_input_write(&lane.shared, 2, 2));
        assert!(stop_after_input_write(&lane.shared, 2, 2));
        close_input_writer(&lane.shared, &mut None);
        let settled = lane.settlement();
        assert_eq!(settled.written_prefix, 2);
        assert_eq!(
            settled.discard_active,
            Some(LaneDiscardRange { from: 2, to: 4 })
        );
        assert_eq!(
            settled.discard_queued,
            Some(LaneDiscardRange { from: 4, to: 8 })
        );
        assert!(settled.fence_applied);
    }

    #[test]
    fn correction_partial_write_abort_keeps_exact_disjoint_ranges() {
        let lane = memory_input();
        {
            let mut state = lane.shared.lock();
            state.accepted_offset = 8;
            state.queue.extend(b"efgh");
            state.queued_bytes = 4;
            state.active = Some(1);
        }
        lane.shared.write_issued.store(1, Ordering::SeqCst);
        lane.abort(InputFenceTarget::Accepted, None).unwrap();
        commit_write(
            &lane.shared,
            1,
            0,
            b"abcd",
            WriteResult::failed(
                2,
                CoreError::win32(HANDLE_OPERATION_FAILED, "cancel", ERROR_OPERATION_ABORTED),
            ),
        );
        assert_eq!(lane.shared.write_settled.load(Ordering::SeqCst), 1);
        close_input_writer(&lane.shared, &mut None);
        let settled = lane.settlement();
        assert_eq!(settled.written_prefix, 2);
        assert_eq!(
            settled.discard_active,
            Some(LaneDiscardRange { from: 2, to: 4 })
        );
        assert_eq!(
            settled.discard_queued,
            Some(LaneDiscardRange { from: 4, to: 8 })
        );
        assert_eq!(settled.last_write.unwrap().win32_code, Some(995));
        assert!(settled.fence_applied);
    }

    #[test]
    fn correction_fence_deadline_and_interrupt_handoff_are_retained() {
        let lane = memory_input();
        lane.enqueue(0, b"abcd".to_vec());
        lane.fence(4, 0);
        expire_input_fence(&mut lane.shared.lock());
        assert!(lane.settlement().aborted);
        assert_eq!(
            lane.settlement().discard_queued,
            Some(LaneDiscardRange { from: 0, to: 4 })
        );
        lane.shared.lock().activated = true;
        assert!(matches!(
            lane.request_interrupt(0),
            InterruptObservation::NotIssued { .. }
        ));
        assert!(matches!(
            lane.request_interrupt(u64::MAX),
            InterruptObservation::AlreadyRequested { .. }
        ));
        let lane = memory_input();
        lane.shared.lock().activated = true;
        lane.request_interrupt(u64::MAX);
        lane.shared.issue.lock().unwrap().cancelling = true;
        assert!(issue_interrupt(&lane.shared, &mut None));
        assert_eq!(lane.shared.synthetic_issued.load(Ordering::SeqCst), 0);
        assert!(matches!(
            lane.settlement().interrupt,
            Some(InterruptObservation::Requested { .. })
        ));
        lane.shared.issue.lock().unwrap().cancelling = false;
        issue_interrupt(&lane.shared, &mut None);
        assert_eq!(lane.shared.synthetic_issued.load(Ordering::SeqCst), 1);
        assert_eq!(lane.shared.synthetic_settled.load(Ordering::SeqCst), 1);
        assert!(lane.settlement().interrupt.is_some());
    }

    #[test]
    fn correction_partial_success_does_not_requeue_into_full_q() {
        let lane = memory_input();
        lane.enqueue(0, vec![1; 8]);
        {
            let mut state = lane.shared.lock();
            state.accepted_offset = 12;
            state.active = Some(1);
        }
        commit_write(
            &lane.shared,
            1,
            0,
            b"abcd",
            WriteResult {
                written: 2,
                error: None,
            },
        );
        assert_eq!(lane.settlement().queued_bytes, 8);
        assert_eq!(lane.shared.lock().queue.capacity(), 8);
        assert_eq!(lane.settlement().written_prefix, 2);
        assert_eq!(lane.settlement().discard_active, None);
    }

    #[test]
    fn correction_partial_ack_retains_ticket() {
        let mut lane = memory_output();
        let OutputPoll::Batch(batch) = lane.take_batch(8) else {
            panic!("batch")
        };
        lane.acknowledge(batch.id(), 2);
        assert_eq!(lane.settlement().outstanding_batch, Some(batch.id()));
        assert!(matches!(lane.take_batch(8), OutputPoll::Outstanding { .. }));
        assert_eq!(lane.settlement().acknowledged_prefix, 2);
    }

    #[test]
    fn correction_disposal_waits_for_reader_return() {
        let lane = memory_output();
        let _ = lane.dispose_retained();
        assert!(!lane.shared.lock().disposed);
        assert_eq!(lane.settlement().discarded, None);
    }

    fn memory_output() -> ConsoleOutputLane {
        ConsoleOutputLane {
            shared: Arc::new(OutputShared {
                generation: 1,
                limits: OutputLimits::new(16, 8).unwrap(),
                state: Mutex::new(OutputState {
                    queue: VecDeque::from(b"abcdefgh".to_vec()),
                    read_prefix: 8,
                    ..OutputState::default()
                }),
                wake: Condvar::new(),
                live: Arc::new(AtomicBool::new(true)),
                owner: Arc::new(()),
            }),
            thread: None,
        }
    }

    #[test]
    fn enqueue_offsets_bounds_and_fences_are_exact() {
        let (read_end, writer) = create_input_pipe(None).expect("input pipe");
        let value = read_end.value();
        std::mem::forget(read_end);
        let mut reader = PipeReader::adopt(value).expect("reader");
        let lane = start_input(writer);
        assert!(matches!(
            lane.enqueue(4, b"xxxx".to_vec()),
            InputEnqueue::OffsetMismatch {
                expected: 0,
                requested: 4
            }
        ));
        let too_big = vec![0u8; 2048];
        assert_eq!(lane.enqueue(0, too_big), InputEnqueue::Full);
        assert!(matches!(
            lane.enqueue(0, b"abcd".to_vec()),
            InputEnqueue::Queued { offset: 0, .. }
        ));
        assert!(matches!(
            lane.fence(8, monotonic_millis() + 5_000),
            InputFence::Fenced {
                final_offset: 8,
                ..
            }
        ));
        assert!(matches!(
            lane.enqueue(4, b"efgh".to_vec()),
            InputEnqueue::Queued { offset: 4, .. }
        ));
        assert!(matches!(
            lane.enqueue(8, vec![0u8; 5]),
            InputEnqueue::FenceExceeded { final_offset: 8 }
        ));
        assert!(matches!(
            lane.fence(8, monotonic_millis() + 9_000),
            InputFence::AlreadyFenced {
                final_offset: 8,
                ..
            }
        ));
        assert!(matches!(
            lane.fence(9, monotonic_millis() + 9_000),
            InputFence::Conflict {
                final_offset: 8,
                requested: 9
            }
        ));
        lane.activate().expect("activate");
        assert!(bounded(|| {
            let settlement = lane.settlement();
            settlement.written_prefix == 8
        }));
        let mut got = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while got.len() < 8 {
            match reader
                .read(8 - got.len(), Instant::now() + Duration::from_millis(100))
                .expect("read")
            {
                ReadOutcome::Data(bytes) => got.extend_from_slice(&bytes),
                ReadOutcome::Timeout => {
                    assert!(Instant::now() < deadline, "input never arrived");
                }
                ReadOutcome::Eof => break,
            }
        }
        assert_eq!(got, b"abcdefgh");
        assert!(bounded(|| lane.settlement().fence_applied));
        let settlement = lane.settlement();
        assert_eq!(settlement.fence, Some(8));
        assert!(!settlement.writer_closed || settlement.fence_applied);
        drop(reader);
    }

    #[test]
    fn abort_discards_the_unissued_queue_and_refuses_activation() {
        let (read_end, writer) = create_input_pipe(None).expect("input pipe");
        let value = read_end.value();
        std::mem::forget(read_end);
        let reader = PipeReader::adopt(value).expect("reader");
        let lane = start_input(writer);
        assert!(matches!(
            lane.enqueue(0, b"abcd".to_vec()),
            InputEnqueue::Queued { .. }
        ));
        assert!(matches!(
            lane.enqueue(4, b"efgh".to_vec()),
            InputEnqueue::Queued { .. }
        ));
        let abort = lane
            .abort(InputFenceTarget::Accepted, Some(monotonic_millis() + 1_000))
            .expect("abort");
        assert_eq!(abort.final_offset, 8);
        assert_eq!(abort.discarded, Some(LaneDiscardRange { from: 0, to: 8 }));
        assert!(lane.activate().is_err());
        assert!(bounded(|| lane.settlement().writer_closed));
        let settlement = lane.settlement();
        assert_eq!(settlement.written_prefix, 0);
        assert_eq!(
            settlement.discard_queued,
            Some(LaneDiscardRange { from: 0, to: 8 })
        );
        drop(reader);
    }

    fn start_output(reader: PipeReader, limits: OutputLimits) -> ConsoleOutputLane {
        match ConsoleOutputLane::start(reader, 1, limits) {
            OutputStart::Started(lane) => lane,
            OutputStart::Refused { error, .. } => panic!("output refusal: {error:?}"),
        }
    }

    #[test]
    fn an_output_batch_settles_once_and_eof_is_actual() {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let mut writer = PipeWriter::adopt(value).expect("writer");
        let limits = OutputLimits::new(16, 8).expect("limits");
        assert_eq!(limits.scratch_bytes(), 8);
        assert_eq!(limits.queue_bytes(), 8);
        let mut lane = start_output(reader, limits);
        let result = writer.write(b"hello");
        assert!(result.error.is_none());
        assert!(bounded(|| lane.settlement().read_prefix == 5));
        match lane.take_batch(8) {
            OutputPoll::Batch(batch) => {
                assert_eq!(batch.bytes(), b"hello");
                let id = batch.id();
                let len = batch.len();
                assert!(matches!(
                    lane.acknowledge(id, len),
                    OutputAck::Acknowledged { accepted: 5, .. }
                ));
            }
            other => panic!("expected a batch, got {other:?}"),
        }
        drop(writer);
        assert!(bounded(|| matches!(
            lane.settlement().end,
            Some(OutputEnd::Eof { .. })
        )));
        let settlement = lane.settlement();
        assert!(settlement.reader_closed);
        assert_eq!(settlement.acknowledged_prefix, 5);
        assert!(matches!(
            lane.join(Duration::from_secs(10)),
            OutputJoin::Joined(_)
        ));
    }

    #[test]
    fn an_output_local_close_without_eof_is_forced_close() {
        let (write_end, reader) = create_output_pipe(None).expect("output pipe");
        let value = write_end.value();
        std::mem::forget(write_end);
        let mut writer = PipeWriter::adopt(value).expect("writer");
        let mut lane = start_output(reader, OutputLimits::new(16, 8).expect("limits"));
        let result = writer.write(b"abc");
        assert!(result.error.is_none());
        assert!(bounded(|| lane.settlement().read_prefix == 3));
        assert!(matches!(
            lane.request_close("close", monotonic_millis()),
            OutputCloseIssue::Accepted { .. }
        ));
        assert!(bounded(|| lane.settlement().reader_closed));
        let settlement = lane.settlement();
        assert!(matches!(
            settlement.end,
            Some(OutputEnd::ForcedClose { read_prefix: 3, .. })
        ));
        assert_eq!(settlement.read_prefix, 3);
        assert!(matches!(
            lane.dispose_retained(),
            OutputDisposal::Disposed {
                discarded: Some(LaneDiscardRange { from: 0, to: 3 })
            }
        ));
        drop(writer);
        assert!(matches!(
            lane.join(Duration::from_secs(10)),
            OutputJoin::Joined(_)
        ));
    }

    #[test]
    fn a_fence_before_the_framed_prefix_waits_and_then_applies() {
        let (read_end, writer) = create_input_pipe(None).expect("input pipe");
        let value = read_end.value();
        std::mem::forget(read_end);
        let reader = PipeReader::adopt(value).expect("reader");
        let lane = start_input(writer);
        assert!(matches!(
            lane.fence(4, monotonic_millis() + 5_000),
            InputFence::Fenced {
                final_offset: 4,
                ..
            }
        ));
        lane.activate().expect("activate");
        std::thread::sleep(Duration::from_millis(50));
        assert!(lane.settlement().fence.is_some());
        assert!(!lane.settlement().writer_closed);
        assert!(matches!(
            lane.enqueue(0, b"abcd".to_vec()),
            InputEnqueue::Queued { .. }
        ));
        assert!(bounded(|| lane.settlement().fence_applied));
        assert!(bounded(|| lane.settlement().writer_closed));
        drop(reader);
    }
}
