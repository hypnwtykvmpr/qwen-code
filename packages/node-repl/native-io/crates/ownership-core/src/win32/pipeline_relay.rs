//! One bounded consumer-mode relay lane.
//!
//! Each relay edge is `producer -> pipe A -> this lane -> pipe B -> consumer`.
//! The primitive creates both pipes and returns the inheritable producer write
//! end and consumer read end; the relay retains only read-A and write-B. It
//! owns no spare producer writer, no spare consumer reader and no retirement
//! policy. Starting the lane is explicit. A stop latch and repeated
//! `CancelSynchronousIo` settle a blocked write; a consumer closure retains
//! read-A until the caller authorizes its close, and storage is released only
//! after join.

use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{DuplicateHandle, HANDLE};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetCurrentThread, THREAD_TERMINATE,
};
use windows_sys::Win32::System::IO::CancelSynchronousIo;

use super::handle::{last_win32_error, OwnedHandle};
use super::pipes::{relay_pipe_ends, PipeReader, PipeWriteFault, PipeWriter, ReadIntoOutcome};
use super::time::monotonic_millis;
use crate::error::{CoreError, Result, ALREADY_STARTED, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT};

/// Defensive upper bound for one relay segment. The wire freeze uses
/// `min(bytes.dataChunk, bytes.queuedPerStream)` (64 KiB by default); this only
/// rejects an absurd caller value before allocating.
pub const MAX_RELAY_SEGMENT_BYTES: usize = 16 * 1024 * 1024;

pub(crate) const READ_POLL: Duration = Duration::from_millis(20);
const CANCEL_INTERVAL: Duration = Duration::from_millis(5);
const DROP_CANCEL_BOUND: Duration = Duration::from_millis(50);

/// A producer EOF observation. It is not a final settlement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayProducerEof {
    pub read_prefix: u64,
    pub retained_bytes: u64,
    pub at_native_ms: u64,
}

/// A typed consumer-closure observation. Read-A is retained after this fact
/// until an explicit close authorization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayConsumerClosure {
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub win32_code: u32,
    pub at_native_ms: u64,
}

/// One exact proved-unwritten suffix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayDiscardRange {
    pub from: u64,
    pub to: u64,
}

/// Final relay settlement. `retained_bytes` is zero because the retained
/// storage has been released; `discarded` names the proved unwritten suffix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelaySettlement {
    pub lane_generation: u64,
    pub read_prefix: u64,
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub discarded: Vec<RelayDiscardRange>,
    pub eof: Option<RelayProducerEof>,
    pub closure: Option<RelayConsumerClosure>,
    pub error: Option<CoreError>,
    pub closed_with_authorization: bool,
}

/// A diagnostic after a lane could not be joined into a final settlement.
/// Ownership and the exact partition are unproved; this is never final proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayUncertainty {
    pub lane_generation: u64,
    pub read_prefix: u64,
    pub written_prefix: u64,
    pub retained_bytes: u64,
    pub error: CoreError,
}

/// Bounded relay observation. A poll never joins an unfinished lane.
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
    /// A nonfinal lane failure with retained ownership. The original error is
    /// exposed so the graph can commit cleanup before authorizing the close;
    /// final storage release is not proved yet.
    FailedPending {
        read_prefix: u64,
        written_prefix: u64,
        retained_bytes: u64,
        error: CoreError,
    },
    Settled(RelaySettlement),
    Failed(RelaySettlement),
    Uncertain(RelayUncertainty),
}

/// The two child ends plus the retained relay.
pub struct RelayCreation {
    /// Write end of pipe A. Move it into the producer's stdout.
    pub producer_write: OwnedHandle,
    /// Read end of pipe B. Move it into the consumer's stdin.
    pub consumer_read: OwnedHandle,
    pub relay: PipelineRelay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Progress {
    read: u64,
    written: u64,
}

struct RelayShared {
    lane_generation: u64,
    started: AtomicBool,
    stop: AtomicBool,
    lane_done: AtomicBool,
    progress: Mutex<Progress>,
    write_issued: AtomicU64,
    write_settled: AtomicU64,
    issue: Mutex<()>,
    thread_handle: Mutex<Option<OwnedHandle>>,
    eof: Mutex<Option<RelayProducerEof>>,
    closure: Mutex<Option<RelayConsumerClosure>>,
    io_error: Mutex<Option<CoreError>>,
    /// Test-only: fail this relay's own lane thread-handle duplication. Held per
    /// relay so a concurrent lane can never consume another test's injection.
    #[cfg(test)]
    force_thread_duplicate_failure: AtomicBool,
    /// Test-only: make this relay's own lane panic at entry.
    #[cfg(test)]
    force_lane_panic: AtomicBool,
    /// Test-only: fail this relay's own lane spawn.
    #[cfg(test)]
    force_spawn_failure: AtomicBool,
}

impl RelayShared {
    fn new(lane_generation: u64) -> Self {
        Self {
            lane_generation,
            started: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            lane_done: AtomicBool::new(false),
            progress: Mutex::new(Progress {
                read: 0,
                written: 0,
            }),
            write_issued: AtomicU64::new(0),
            write_settled: AtomicU64::new(0),
            issue: Mutex::new(()),
            thread_handle: Mutex::new(None),
            eof: Mutex::new(None),
            closure: Mutex::new(None),
            io_error: Mutex::new(None),
            #[cfg(test)]
            force_thread_duplicate_failure: AtomicBool::new(false),
            #[cfg(test)]
            force_lane_panic: AtomicBool::new(false),
            #[cfg(test)]
            force_spawn_failure: AtomicBool::new(false),
        }
    }

    fn progress(&self) -> Progress {
        *self.progress.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn add_read(&self, bytes: u64) -> Progress {
        let mut progress = self.progress.lock().unwrap_or_else(|p| p.into_inner());
        progress.read = progress.read.saturating_add(bytes);
        *progress
    }

    fn add_written(&self, bytes: u64) -> Progress {
        let mut progress = self.progress.lock().unwrap_or_else(|p| p.into_inner());
        progress.written = progress.written.saturating_add(bytes);
        *progress
    }

    fn record_error(&self, error: CoreError) {
        let mut slot = self.io_error.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(error);
        }
    }
}

struct LaneBundle {
    read_a: PipeReader,
    write_b: PipeWriter,
    buffer: Vec<u8>,
}

struct RelayLaneReturn {
    read_a: PipeReader,
    buffer: Vec<u8>,
}

pub struct PipelineRelay {
    segment_bytes: usize,
    shared: Arc<RelayShared>,
    read_a: Option<PipeReader>,
    write_b: Option<PipeWriter>,
    buffer: Option<Vec<u8>>,
    lane: Option<JoinHandle<Option<RelayLaneReturn>>>,
    pending: Option<RelayLaneReturn>,
    settlement: Option<RelaySettlement>,
    uncertainty: Option<RelayUncertainty>,
    start_error: Option<CoreError>,
}

impl PipelineRelay {
    /// Creates both pipes and the retained relay. No lane thread starts here.
    pub fn create(
        buffer_bytes: Option<u32>,
        segment_bytes: usize,
        lane_generation: u64,
    ) -> Result<RelayCreation> {
        if segment_bytes == 0 || segment_bytes > MAX_RELAY_SEGMENT_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "a relay segment must be positive and bounded",
            ));
        }
        let ends = relay_pipe_ends(buffer_bytes)?;
        let mut buffer = Vec::new();
        buffer.reserve_exact(segment_bytes);
        Ok(RelayCreation {
            producer_write: ends.producer_write,
            consumer_read: ends.consumer_read,
            relay: Self {
                segment_bytes,
                shared: Arc::new(RelayShared::new(lane_generation)),
                read_a: Some(ends.relay_read),
                write_b: Some(ends.relay_write),
                buffer: Some(buffer),
                lane: None,
                pending: None,
                settlement: None,
                uncertainty: None,
                start_error: None,
            },
        })
    }

    /// Starts the one dedicated lane. A second start, or a start after an
    /// explicit unstarted closure, is refused; a failed spawn retains every
    /// owned resource in the relay.
    pub fn start_lane(&mut self) -> Result<()> {
        if self.settlement.is_some() {
            return Err(CoreError::new(
                ALREADY_STARTED,
                "the relay was already closed",
            ));
        }
        if self.shared.started.swap(true, Ordering::SeqCst) {
            return Err(CoreError::new(
                ALREADY_STARTED,
                "the relay lane was already started",
            ));
        }
        let Some(read_a) = self.read_a.take() else {
            self.shared.started.store(false, Ordering::SeqCst);
            return Err(CoreError::new(
                ALREADY_STARTED,
                "the relay has no retained read end",
            ));
        };
        let Some(write_b) = self.write_b.take() else {
            self.read_a = Some(read_a);
            self.shared.started.store(false, Ordering::SeqCst);
            return Err(CoreError::new(
                ALREADY_STARTED,
                "the relay has no retained write end",
            ));
        };
        let Some(buffer) = self.buffer.take() else {
            self.read_a = Some(read_a);
            self.write_b = Some(write_b);
            self.shared.started.store(false, Ordering::SeqCst);
            return Err(CoreError::new(
                ALREADY_STARTED,
                "the relay has no retained segment buffer",
            ));
        };
        let bundle = Arc::new(Mutex::new(Some(LaneBundle {
            read_a,
            write_b,
            buffer,
        })));
        let spawned = spawn_lane(
            Arc::clone(&self.shared),
            Arc::clone(&bundle),
            self.segment_bytes,
        );
        match spawned {
            Ok(join) => {
                self.lane = Some(join);
                Ok(())
            }
            Err(_) => {
                if let Some(bundle) = bundle.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    self.read_a = Some(bundle.read_a);
                    self.write_b = Some(bundle.write_b);
                    self.buffer = Some(bundle.buffer);
                }
                let error = CoreError::new("NATIVE_ERROR", "the relay lane thread could not start");
                self.start_error = Some(error.clone());
                Err(error)
            }
        }
    }

    /// Latches stop, then repeats `CancelSynchronousIo` while a write is
    /// unsettled. The bound limits this observation round; a later call may
    /// repeat it. Never joins or frees.
    pub fn stop(&self, bound: Duration) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if !self.shared.started.load(Ordering::SeqCst) || self.start_error.is_some() {
            return;
        }
        self.cancel_until(Instant::now() + bound);
    }

    /// Non-blocking observation. Joins only a finished lane.
    pub fn poll(&mut self) -> RelayPoll {
        if let Some(settlement) = self.settlement.as_ref() {
            return settlement_poll(settlement.clone());
        }
        if let Some(uncertainty) = self.uncertainty.as_ref() {
            return RelayPoll::Uncertain(uncertainty.clone());
        }
        if let Some(error) = self.start_error.as_ref() {
            // A failed start retains both ends and the buffer until an explicit
            // authorization. The error is exposed now; no close is implicit.
            let progress = self.shared.progress();
            return RelayPoll::FailedPending {
                read_prefix: progress.read,
                written_prefix: progress.written,
                retained_bytes: progress.read.saturating_sub(progress.written),
                error: error.clone(),
            };
        }
        if self.pending.is_some() {
            let progress = self.shared.progress();
            let read = progress.read;
            let written = progress.written;
            let retained = read.saturating_sub(written);
            if let Some(error) = self
                .shared
                .io_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
            {
                return RelayPoll::FailedPending {
                    read_prefix: read,
                    written_prefix: written,
                    retained_bytes: retained,
                    error,
                };
            }
            return RelayPoll::AwaitingClose {
                read_prefix: read,
                written_prefix: written,
                retained_bytes: retained,
            };
        }
        let Some(join) = self.lane.as_mut() else {
            return RelayPoll::Idle;
        };
        if !join.is_finished() {
            let progress = self.shared.progress();
            return RelayPoll::Pending {
                read_prefix: progress.read,
                written_prefix: progress.written,
                retained_bytes: progress.read.saturating_sub(progress.written),
            };
        }
        let join = self.lane.take().expect("finished lane");
        let joined = join.join();
        // The join proves the lane is gone, so the duplicated thread handle is
        // closed now instead of waiting for the whole relay object to drop.
        let thread_handle = self
            .shared
            .thread_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        drop(thread_handle);
        let returned = match joined {
            Ok(Some(returned)) => returned,
            Ok(None) => {
                let uncertainty = self.uncertainty(CoreError::new(
                    "NATIVE_ERROR",
                    "the relay lane started without retained resources",
                ));
                self.uncertainty = Some(uncertainty.clone());
                return RelayPoll::Uncertain(uncertainty);
            }
            Err(_) => {
                let uncertainty =
                    self.uncertainty(CoreError::new("NATIVE_ERROR", "the relay lane panicked"));
                self.uncertainty = Some(uncertainty.clone());
                return RelayPoll::Uncertain(uncertainty);
            }
        };
        let eof = self
            .shared
            .eof
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let closure = self
            .shared
            .closure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let error = self
            .shared
            .io_error
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let progress = self.shared.progress();
        let read = progress.read;
        let written = progress.written;
        if error.is_none() && eof.is_some() && returned.buffer.is_empty() && read == written {
            // Natural producer EOF after a full flush closes B and A without a
            // separate authorization; no upstream write can be manufactured.
            drop(returned.read_a);
            drop(returned.buffer);
            let settlement = RelaySettlement {
                lane_generation: self.shared.lane_generation,
                read_prefix: read,
                written_prefix: written,
                retained_bytes: 0,
                discarded: Vec::new(),
                eof,
                closure,
                error: None,
                closed_with_authorization: false,
            };
            self.settlement = Some(settlement.clone());
            return RelayPoll::Settled(settlement);
        }
        self.pending = Some(returned);
        let retained = read.saturating_sub(written);
        if let Some(error) = error {
            return RelayPoll::FailedPending {
                read_prefix: read,
                written_prefix: written,
                retained_bytes: retained,
                error,
            };
        }
        RelayPoll::AwaitingClose {
            read_prefix: read,
            written_prefix: written,
            retained_bytes: retained,
        }
    }

    /// Explicit graph authority to close the retained read-A and finish the
    /// settlement. False while the lane is unfinished or before a pending
    /// close exists; true once the settlement is final.
    pub fn authorize_close(&mut self) -> bool {
        if self.settlement.is_some() {
            return true;
        }
        if self.uncertainty.is_some() {
            return false;
        }
        if let Some(error) = self.start_error.take() {
            self.read_a.take();
            self.write_b.take();
            self.buffer.take();
            let progress = self.shared.progress();
            let settlement = RelaySettlement {
                lane_generation: self.shared.lane_generation,
                read_prefix: progress.read,
                written_prefix: progress.written,
                retained_bytes: 0,
                discarded: Vec::new(),
                eof: None,
                closure: None,
                error: Some(error),
                closed_with_authorization: true,
            };
            self.settlement = Some(settlement);
            return true;
        }
        let Some(pending) = self.pending.take() else {
            return false;
        };
        let progress = self.shared.progress();
        let read = progress.read;
        let written = progress.written;
        let retained = pending.buffer.len() as u64;
        let eof = self
            .shared
            .eof
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let closure = self
            .shared
            .closure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let error = self
            .shared
            .io_error
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let discarded = if read > written {
            vec![RelayDiscardRange {
                from: written,
                to: read,
            }]
        } else {
            Vec::new()
        };
        drop(pending.read_a);
        drop(pending.buffer);
        let settlement = RelaySettlement {
            lane_generation: self.shared.lane_generation,
            read_prefix: read,
            written_prefix: written,
            retained_bytes: 0,
            discarded,
            eof,
            closure,
            error,
            closed_with_authorization: true,
        };
        debug_assert!(retained == read.saturating_sub(written));
        self.settlement = Some(settlement);
        true
    }

    pub fn start_error(&self) -> Option<&CoreError> {
        self.start_error.as_ref()
    }

    /// Explicit terminal authority over a relay that was created but never
    /// started (partial launch, refused launch, failed acknowledgement or a
    /// terminal cleanup before the lane began). Releases read-A, write-B and
    /// the segment buffer and retains the exact zero-prefix settlement. It is
    /// idempotent and refuses a started, failed-start or uncertain lane; a
    /// later `start_lane` is refused because the settlement exists.
    pub fn close_unstarted(&mut self) -> bool {
        if self.settlement.is_some() {
            return true;
        }
        if self.uncertainty.is_some()
            || self.start_error.is_some()
            || self.shared.started.load(Ordering::SeqCst)
            || self.lane.is_some()
            || self.pending.is_some()
        {
            return false;
        }
        let (Some(read_a), Some(write_b), Some(buffer)) =
            (self.read_a.take(), self.write_b.take(), self.buffer.take())
        else {
            return false;
        };
        drop(read_a);
        drop(write_b);
        drop(buffer);
        let progress = self.shared.progress();
        debug_assert_eq!(progress.read, 0);
        debug_assert_eq!(progress.written, 0);
        self.settlement = Some(RelaySettlement {
            lane_generation: self.shared.lane_generation,
            read_prefix: progress.read,
            written_prefix: progress.written,
            retained_bytes: 0,
            discarded: Vec::new(),
            eof: self
                .shared
                .eof
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
            closure: self
                .shared
                .closure
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
            error: None,
            closed_with_authorization: true,
        });
        true
    }

    pub fn settlement(&self) -> Option<&RelaySettlement> {
        self.settlement.as_ref()
    }

    pub fn producer_eof(&self) -> Option<RelayProducerEof> {
        self.shared
            .eof
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn consumer_closure(&self) -> Option<RelayConsumerClosure> {
        self.shared
            .closure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn read_prefix(&self) -> u64 {
        self.shared.progress().read
    }

    pub fn written_prefix(&self) -> u64 {
        self.shared.progress().written
    }

    pub fn retained_bytes(&self) -> u64 {
        let progress = self.shared.progress();
        progress.read.saturating_sub(progress.written)
    }

    pub fn lane_generation(&self) -> u64 {
        self.shared.lane_generation
    }

    fn uncertainty(&self, error: CoreError) -> RelayUncertainty {
        let progress = self.shared.progress();
        RelayUncertainty {
            lane_generation: self.shared.lane_generation,
            read_prefix: progress.read,
            written_prefix: progress.written,
            retained_bytes: progress.read.saturating_sub(progress.written),
            error,
        }
    }

    fn cancel_until(&self, deadline: Instant) {
        loop {
            if self.shared.lane_done.load(Ordering::SeqCst) {
                return;
            }
            let in_flight = {
                let _guard = self.shared.issue.lock().unwrap_or_else(|p| p.into_inner());
                self.shared.write_issued.load(Ordering::SeqCst)
                    != self.shared.write_settled.load(Ordering::SeqCst)
            };
            if in_flight {
                let handle = self
                    .shared
                    .thread_handle
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if let Some(handle) = handle.as_ref() {
                    unsafe {
                        CancelSynchronousIo(handle.as_raw());
                    }
                }
            }
            if Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(CANCEL_INTERVAL);
        }
    }
}

/// Last-resort owned teardown only. Callers must retain an unfinished relay
/// until poll/authorize_close settles it; dropping a pending relay is not a
/// normal cleanup path and produces no settlement or proof. The destructor
/// never joins a running lane and never blocks beyond the bounded cancel round.
impl Drop for PipelineRelay {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if self.lane.is_some() {
            // Never join a running lane in Drop: a bounded cancellation round
            // only. The lane owns its ends and buffer and releases them itself.
            self.cancel_until(Instant::now() + DROP_CANCEL_BOUND);
        }
    }
}

impl PipelineRelay {
    #[cfg(test)]
    fn force_spawn_failure(&self) {
        self.shared
            .force_spawn_failure
            .store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn force_lane_panic(&self) {
        self.shared.force_lane_panic.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn force_thread_duplicate_failure(&self) {
        self.shared
            .force_thread_duplicate_failure
            .store(true, Ordering::SeqCst);
    }

    /// Test-only: whether this relay's lane owns a duplicated thread handle, so a
    /// test can prove the lane passed that point before arming another relay.
    #[cfg(test)]
    fn lane_thread_handle_ready(&self) -> bool {
        self.shared
            .thread_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }
}

fn settlement_poll(settlement: RelaySettlement) -> RelayPoll {
    if settlement.error.is_some() {
        RelayPoll::Failed(settlement)
    } else {
        RelayPoll::Settled(settlement)
    }
}

fn spawn_lane(
    shared: Arc<RelayShared>,
    bundle: Arc<Mutex<Option<LaneBundle>>>,
    segment_bytes: usize,
) -> std::io::Result<JoinHandle<Option<RelayLaneReturn>>> {
    #[cfg(test)]
    if shared.force_spawn_failure.swap(false, Ordering::SeqCst) {
        return Err(std::io::Error::other("forced relay lane spawn failure"));
    }
    std::thread::Builder::new()
        .name(format!("pipeline-relay-{}", shared.lane_generation))
        .spawn(move || {
            let bundle = bundle.lock().unwrap_or_else(|p| p.into_inner()).take();
            bundle.map(|bundle| lane_main(shared, bundle, segment_bytes))
        })
}

pub(crate) fn duplicate_current_thread() -> Result<OwnedHandle> {
    let process = unsafe { GetCurrentProcess() };
    let thread = unsafe { GetCurrentThread() };
    let mut duplicate: HANDLE = ptr::null_mut();
    let ok = unsafe {
        DuplicateHandle(
            process,
            thread,
            process,
            &mut duplicate,
            THREAD_TERMINATE,
            0,
            0,
        )
    };
    if ok == 0 {
        return Err(last_win32_error(
            HANDLE_OPERATION_FAILED,
            "DuplicateHandle(relay lane thread)",
        ));
    }
    OwnedHandle::from_raw_checked(
        duplicate,
        HANDLE_OPERATION_FAILED,
        "relay lane thread handle",
    )
}

fn lane_main(
    shared: Arc<RelayShared>,
    bundle: LaneBundle,
    segment_bytes: usize,
) -> RelayLaneReturn {
    #[cfg(test)]
    if shared.force_lane_panic.swap(false, Ordering::SeqCst) {
        panic!("forced relay lane panic");
    }
    let LaneBundle {
        mut read_a,
        mut write_b,
        mut buffer,
    } = bundle;
    #[cfg(test)]
    let forced = shared
        .force_thread_duplicate_failure
        .swap(false, Ordering::SeqCst);
    #[cfg(not(test))]
    let forced = false;
    let duplicate = if forced {
        Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            "forced relay thread-handle duplication failure",
        ))
    } else {
        duplicate_current_thread()
    };
    let handle = match duplicate {
        Ok(handle) => handle,
        Err(error) => {
            shared.record_error(error);
            shared.lane_done.store(true, Ordering::SeqCst);
            return RelayLaneReturn { read_a, buffer };
        }
    };
    *shared
        .thread_handle
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some(handle);

    'lane: loop {
        if shared.stop.load(Ordering::SeqCst) {
            break 'lane;
        }
        if buffer.is_empty() {
            if shared
                .eof
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
            {
                break 'lane;
            }
            let before = buffer.len();
            match read_a.read_into(
                &mut buffer,
                segment_bytes.saturating_sub(before),
                Instant::now() + READ_POLL,
            ) {
                Ok(ReadIntoOutcome::Filled) => {
                    let added = buffer.len().saturating_sub(before);
                    if added == 0 {
                        continue;
                    }
                    shared.add_read(added as u64);
                }
                Ok(ReadIntoOutcome::Eof) => {
                    let progress = shared.progress();
                    let observation = RelayProducerEof {
                        read_prefix: progress.read,
                        retained_bytes: progress.read.saturating_sub(progress.written),
                        at_native_ms: monotonic_millis(),
                    };
                    let mut slot = shared.eof.lock().unwrap_or_else(|p| p.into_inner());
                    if slot.is_none() {
                        *slot = Some(observation);
                    }
                }
                Ok(ReadIntoOutcome::Timeout) => {}
                Err(error) => {
                    shared.record_error(error);
                    break 'lane;
                }
            }
            continue;
        }

        // Issue one write with a fresh generation. The issue lock only closes
        // the stop-check-to-WriteFile gap; no I/O is performed while holding it.
        let generation = {
            let _guard = shared.issue.lock().unwrap_or_else(|p| p.into_inner());
            if shared.stop.load(Ordering::SeqCst) {
                break 'lane;
            }
            shared.write_issued.fetch_add(1, Ordering::SeqCst) + 1
        };
        let result = write_b.write_typed(&buffer);
        shared.write_settled.store(generation, Ordering::SeqCst);
        let accepted = result.written.min(buffer.len());
        let progress = if accepted > 0 {
            buffer.drain(..accepted);
            shared.add_written(accepted as u64)
        } else {
            shared.progress()
        };
        match result.fault {
            None => {}
            Some(PipeWriteFault::PeerClosed { win32_code }) => {
                let observation = RelayConsumerClosure {
                    written_prefix: progress.written,
                    retained_bytes: progress.read.saturating_sub(progress.written),
                    win32_code,
                    at_native_ms: monotonic_millis(),
                };
                let mut slot = shared.closure.lock().unwrap_or_else(|p| p.into_inner());
                if slot.is_none() {
                    *slot = Some(observation);
                }
                break 'lane;
            }
            Some(PipeWriteFault::Cancelled { .. }) => break 'lane,
            Some(PipeWriteFault::Os { error, .. }) => {
                shared.record_error(error);
                break 'lane;
            }
        }
    }

    shared.lane_done.store(true, Ordering::SeqCst);
    RelayLaneReturn { read_a, buffer }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::win32::pipes::{
        create_output_pipe, read_available, write_handle_typed, ReadOutcome,
    };
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    /// The test seams are process-wide statics; run the relay tests serially so
    /// one test's lane cannot consume another test's forced failure flag.
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn read_into_reuses_the_caller_buffer() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let (write_child, mut reader) = create_output_pipe(Some(4096)).expect("output pipe");
        let data = vec![0x5a_u8; 1024];
        let typed = write_handle_typed(write_child.as_raw(), &data);
        assert!(typed.fault.is_none(), "write failed: {:?}", typed.fault);
        let mut buffer = Vec::with_capacity(4096);
        let capacity = buffer.capacity();
        match reader
            .read_into(&mut buffer, 4096, Instant::now() + Duration::from_secs(5))
            .expect("read into")
        {
            ReadIntoOutcome::Filled => {}
            other => panic!("expected data, got {other:?}"),
        }
        assert_eq!(buffer, data);
        assert_eq!(
            buffer.capacity(),
            capacity,
            "the caller allocation is reused with no second segment buffer"
        );
    }

    #[test]
    fn a_failed_start_retains_both_ends_until_authorization() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 7).expect("create relay");
        relay.force_spawn_failure();
        let error = match relay.start_lane() {
            Err(error) => error,
            Ok(()) => panic!("the forced start failure did not fail"),
        };
        assert_eq!(error.code(), "NATIVE_ERROR");
        assert!(relay.start_error().is_some());
        let pending = match relay.poll() {
            RelayPoll::FailedPending {
                read_prefix,
                written_prefix,
                retained_bytes,
                error,
            } => {
                assert_eq!((read_prefix, written_prefix, retained_bytes), (0, 0, 0));
                error
            }
            other => panic!("expected a nonfinal failure, got {other:?}"),
        };
        assert_eq!(pending.code(), "NATIVE_ERROR");

        // Read-A is still owned: a small producer write succeeds.
        let typed = write_handle_typed(producer_write.as_raw(), b"live");
        assert!(
            typed.fault.is_none(),
            "the producer pipe must stay connected before authorization"
        );

        // Write-B is still owned: a bounded read on B times out, not EOF.
        match read_available(
            consumer_read.as_raw(),
            16,
            Instant::now() + Duration::from_millis(50),
        )
        .expect("peek")
        {
            ReadOutcome::Timeout => {}
            other => panic!("the consumer pipe must stay open before authorization: {other:?}"),
        }

        assert!(relay.authorize_close());
        let settlement = match relay.poll() {
            RelayPoll::Failed(settlement) => settlement,
            other => panic!("expected a failed settlement, got {other:?}"),
        };
        assert!(settlement.error.is_some());
        assert!(settlement.closed_with_authorization);
        assert_eq!(settlement.retained_bytes, 0);

        let typed = write_handle_typed(producer_write.as_raw(), b"after");
        assert!(
            matches!(
                typed.fault,
                Some(PipeWriteFault::PeerClosed { .. }) | Some(PipeWriteFault::Os { .. })
            ),
            "closing read-A must break the producer write after authorization"
        );
        match read_available(
            consumer_read.as_raw(),
            16,
            Instant::now() + Duration::from_millis(50),
        )
        .expect("peek")
        {
            ReadOutcome::Eof => {}
            other => {
                panic!("closing write-B must reach the consumer after authorization: {other:?}")
            }
        }
    }

    #[test]
    fn an_async_lane_failure_is_exposed_before_authorization() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 9).expect("create relay");
        relay.force_thread_duplicate_failure();
        relay.start_lane().expect("start lane");
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            match relay.poll() {
                RelayPoll::FailedPending {
                    read_prefix,
                    written_prefix,
                    retained_bytes,
                    error,
                } => {
                    assert_eq!((read_prefix, written_prefix, retained_bytes), (0, 0, 0));
                    break error;
                }
                RelayPoll::Pending { .. } => {
                    assert!(Instant::now() < deadline, "the lane did not stop");
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => panic!("expected a nonfinal lane failure, got {other:?}"),
            }
        };
        assert_eq!(error.code(), "NATIVE_HANDLE_OPERATION_FAILED");
        assert!(
            relay.settlement().is_none(),
            "a pending failure is not final proof"
        );
        assert!(relay.authorize_close());
        let settlement = match relay.poll() {
            RelayPoll::Failed(settlement) => settlement,
            other => panic!("expected a final failure, got {other:?}"),
        };
        assert_eq!(
            settlement.error.as_ref().map(CoreError::code),
            Some("NATIVE_HANDLE_OPERATION_FAILED")
        );
        assert!(settlement.closed_with_authorization);
        assert_eq!(settlement.retained_bytes, 0);
        drop(producer_write);
        drop(consumer_read);
    }

    #[test]
    fn a_joined_lane_closes_its_duplicated_thread_handle() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 10).expect("create relay");
        relay.start_lane().expect("start lane");
        drop(producer_write);
        let deadline = Instant::now() + Duration::from_secs(5);
        let settlement = loop {
            match relay.poll() {
                RelayPoll::Settled(settlement) => break settlement,
                RelayPoll::Pending { .. } => {
                    assert!(Instant::now() < deadline, "the lane did not settle");
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => panic!("expected a settled relay, got {other:?}"),
            }
        };
        assert!(settlement.eof.is_some());
        assert!(
            relay
                .shared
                .thread_handle
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none(),
            "the joined lane thread handle is closed at proof, not at relay drop"
        );
        drop(consumer_read);
    }

    #[test]
    fn a_forced_lane_failure_applies_only_to_the_relay_it_arms() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write: producer_b,
            consumer_read: consumer_b,
            relay: mut relay_b,
        } = PipelineRelay::create(None, 1024, 21).expect("create relay B");
        let RelayCreation {
            producer_write,
            consumer_read,
            relay: mut relay_a,
        } = PipelineRelay::create(None, 1024, 22).expect("create relay A");
        relay_a.force_thread_duplicate_failure();
        // B starts while A is armed: under a process-wide hook B's lane would
        // consume A's injection and A would never fail.
        relay_b.start_lane().expect("start B");
        let armed = Instant::now() + Duration::from_secs(5);
        while !relay_b.lane_thread_handle_ready() {
            assert!(Instant::now() < armed, "relay B's lane never started");
            std::thread::sleep(Duration::from_millis(1));
        }
        relay_a.start_lane().expect("start A");
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            match relay_a.poll() {
                RelayPoll::FailedPending { error, .. } => break error,
                RelayPoll::Pending { .. } => {
                    assert!(Instant::now() < deadline, "the lane did not stop");
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => panic!("expected a pending lane failure, got {other:?}"),
            }
        };
        assert_eq!(error.code(), "NATIVE_HANDLE_OPERATION_FAILED");
        // B kept running exactly as if A had never been armed.
        assert!(
            matches!(relay_b.poll(), RelayPoll::Pending { .. }),
            "an unrelated relay was disturbed by A's injection"
        );
        assert!(relay_a.authorize_close());
        drop(producer_write);
        drop(consumer_read);
        drop(producer_b);
        drop(consumer_b);
    }

    #[test]
    fn a_panicked_lane_never_claims_a_final_settlement() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 8).expect("create relay");
        relay.force_lane_panic();
        relay.start_lane().expect("start lane");
        let deadline = Instant::now() + Duration::from_secs(5);
        let uncertainty = loop {
            match relay.poll() {
                RelayPoll::Uncertain(uncertainty) => break uncertainty,
                RelayPoll::Pending { .. } => {
                    assert!(Instant::now() < deadline, "the lane did not stop");
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => panic!("expected an uncertain diagnostic, got {other:?}"),
            }
        };
        assert_eq!(uncertainty.read_prefix, 0);
        assert_eq!(uncertainty.written_prefix, 0, "no invented written prefix");
        assert!(
            relay.settlement().is_none(),
            "a diagnostic is never a final settlement"
        );
        assert!(
            !relay.authorize_close(),
            "authority cannot prove a panicked lane"
        );
        assert!(matches!(relay.poll(), RelayPoll::Uncertain(_)));
        drop(producer_write);
        drop(consumer_read);
    }

    #[test]
    fn terminal_authority_closes_a_never_started_relay_exactly() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 11).expect("create relay");
        assert!(matches!(relay.poll(), RelayPoll::Idle));
        assert!(
            relay.settlement().is_none(),
            "creation alone is not a settlement"
        );

        assert!(relay.close_unstarted());
        let settlement = match relay.poll() {
            RelayPoll::Settled(settlement) => settlement,
            other => panic!("expected the exact closure settlement, got {other:?}"),
        };
        assert_eq!(settlement.read_prefix, 0);
        assert_eq!(settlement.written_prefix, 0);
        assert_eq!(settlement.retained_bytes, 0);
        assert!(settlement.discarded.is_empty());
        assert!(settlement.eof.is_none());
        assert!(settlement.closure.is_none());
        assert!(settlement.error.is_none());
        assert!(settlement.closed_with_authorization);

        assert!(relay.close_unstarted(), "the closure is idempotent");
        assert_eq!(
            match relay.poll() {
                RelayPoll::Settled(settlement) => settlement,
                other => panic!("expected the same settlement, got {other:?}"),
            },
            settlement
        );
        assert!(
            relay.start_lane().is_err(),
            "a lane may not start after its charge was returned"
        );
        assert!(matches!(relay.poll(), RelayPoll::Settled(_)));

        let typed = write_handle_typed(producer_write.as_raw(), b"after");
        assert!(
            matches!(
                typed.fault,
                Some(PipeWriteFault::PeerClosed { .. }) | Some(PipeWriteFault::Os { .. })
            ),
            "closing read-A must break the producer write"
        );
        match read_available(
            consumer_read.as_raw(),
            16,
            Instant::now() + Duration::from_millis(50),
        )
        .expect("peek")
        {
            ReadOutcome::Eof => {}
            other => panic!("closing write-B must reach the consumer: {other:?}"),
        }
    }

    #[test]
    fn an_unstarted_closure_refuses_a_started_or_failed_lane() {
        let _serial = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let RelayCreation {
            producer_write,
            consumer_read,
            mut relay,
        } = PipelineRelay::create(None, 1024, 12).expect("create relay");
        relay.start_lane().expect("start lane");
        assert!(
            !relay.close_unstarted(),
            "a started lane is closed only through authorization"
        );
        relay.stop(Duration::from_millis(25));
        drop(producer_write);
        let deadline = Instant::now() + Duration::from_secs(5);
        while matches!(relay.poll(), RelayPoll::Pending { .. } | RelayPoll::Idle) {
            assert!(Instant::now() < deadline, "the lane did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(relay.authorize_close());
        assert!(matches!(
            relay.poll(),
            RelayPoll::Settled(_) | RelayPoll::Failed(_)
        ));
        drop(consumer_read);
    }
}
