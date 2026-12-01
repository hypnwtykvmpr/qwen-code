// SPDX-License-Identifier: Apache-2.0

//! Bounded poll/read/write pump over the Unix pipe primitives.
//!
//! One call performs one sink preflight, one source preflight, at most one
//! `read(2)` and at most [`MAX_WRITE_STEPS`] `write(2)` attempts, all against
//! the same absolute native-millisecond deadline. Every return, including a
//! failure after bytes were consumed, carries the exact number of bytes read and
//! written plus the stop reason, so a caller never has to guess what happened.
//!
//! The bounded-progress claim belongs to the pair created by
//! [`crate::unix::pipes::anonymous_pipe`], whose flags are set once at creation
//! and are never changed here. A borrowed descriptor with different flags, in
//! particular a blocking one, can block inside a single call and carries no
//! bound from this module.
//!
//! A sink preflight is not a reservation. At the instant it is taken, a sink
//! that cannot accept data must not pull bytes out of the source. A sink can
//! still refuse, close or fail after it looked writable, and the source can still
//! refuse or close after it looked readable; those outcomes are reported with the
//! counts observed so far, and a refusal can leave a retained tail. Because only
//! one read is performed per call, that tail stays in the caller's buffer: the
//! caller must write `buffer[written..read]` and must not call this seam again
//! with that buffer before the tail is consumed, since the next read would
//! overwrite it.
//!
//! A peer that is already gone is classified by the sink preflight itself: the
//! writable wait reports peer closure distinctly instead of readiness, so a dead
//! sink stops the call before the source wait and before any read.
//!
//! Interruption: [`crate::unix::poll`] retries `EINTR` internally and re-checks
//! the absolute deadline on every iteration, so a poll interruption is never
//! surfaced here and cannot extend the wait past the deadline indefinitely.
//! `Stop::Interrupted` comes only from a single `read(2)` or `write(2)` that
//! returned `EINTR`, and it carries the exact counts already moved.

use std::os::fd::BorrowedFd;

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT};
use crate::unix::pipes::{read_once, write_once, ReadOutcome, WriteOutcome};
use crate::unix::poll::{wait_readable, wait_writable, PollWait, WriteWait};
use crate::unix::time::monotonic_millis;

/// Fixed upper bound on write attempts in one call, in addition to the single
/// `read(2)` attempt.
const MAX_WRITE_STEPS: usize = 16;

/// Why a transfer call returned. Every variant is reported with exact counts.
#[derive(Debug)]
pub(crate) enum Stop {
    /// Every byte read in this call was accepted by the sink.
    Complete,
    /// The source reported end-of-file before any byte was read.
    SourceClosed,
    /// The sink reported peer closure, possibly after accepting a prefix.
    SinkClosed,
    /// The absolute deadline passed during a preflight, a wait or between writes.
    Deadline,
    /// A `read(2)` or `write(2)` reported `EAGAIN` without transferring bytes.
    /// Waits never produce this stop: a wait becomes ready, times out or fails.
    WouldBlock,
    /// A single `read(2)` or `write(2)` returned `EINTR`.
    Interrupted,
    /// [`MAX_WRITE_STEPS`] write attempts were used before the tail was drained.
    StepLimit,
    /// A real error. Counts still describe everything that happened before it.
    Failed(CoreError),
}

/// Exact accounting for one transfer call.
#[must_use = "a transfer report carries exact counts and any retained tail"]
#[derive(Debug)]
pub(crate) struct TransferReport {
    /// Bytes consumed from the source in this call.
    pub read: usize,
    /// Bytes accepted by the sink in this call.
    pub written: usize,
    /// Bytes read but not yet written: `read - written`, still in the caller's
    /// buffer at `buffer[written..read]`.
    pub remaining: usize,
    pub stop: Stop,
}

/// The four syscall-level steps plus the clock, so the arithmetic above the
/// syscalls can be exercised without a kernel.
trait Steps {
    fn now(&self) -> Result<u64>;
    fn wait_source_readable(&self, deadline_native_ms: u64) -> Result<PollWait>;
    fn wait_sink_writable(&self, deadline_native_ms: u64) -> Result<WriteWait>;
    fn read(&self, buffer: &mut [u8]) -> Result<ReadOutcome>;
    fn write(&self, bytes: &[u8]) -> Result<WriteOutcome>;
}

struct FdSteps<'a> {
    source: BorrowedFd<'a>,
    sink: BorrowedFd<'a>,
}

impl Steps for FdSteps<'_> {
    fn now(&self) -> Result<u64> {
        monotonic_millis()
    }

    fn wait_source_readable(&self, deadline_native_ms: u64) -> Result<PollWait> {
        wait_readable(self.source, deadline_native_ms)
    }

    fn wait_sink_writable(&self, deadline_native_ms: u64) -> Result<WriteWait> {
        wait_writable(self.sink, deadline_native_ms)
    }

    fn read(&self, buffer: &mut [u8]) -> Result<ReadOutcome> {
        read_once(self.source, buffer)
    }

    fn write(&self, bytes: &[u8]) -> Result<WriteOutcome> {
        write_once(self.sink, bytes)
    }
}

/// Moves at most one buffer of bytes from `source` to `sink`, bounded by
/// `deadline_native_ms` and [`MAX_WRITE_STEPS`].
///
/// Always returns exact accounting; there is no bare error path after a read.
/// When `report.remaining > 0`, `buffer[report.written..report.read]` still holds
/// unconsumed source bytes that the caller must write before reusing the buffer.
#[must_use = "the report carries exact counts and any retained tail"]
pub(crate) fn transfer(
    source: BorrowedFd<'_>,
    sink: BorrowedFd<'_>,
    buffer: &mut [u8],
    deadline_native_ms: u64,
) -> TransferReport {
    transfer_with(&FdSteps { source, sink }, buffer, deadline_native_ms)
}

fn transfer_with<S: Steps>(
    steps: &S,
    buffer: &mut [u8],
    deadline_native_ms: u64,
) -> TransferReport {
    if buffer.is_empty() {
        return stopped(
            0,
            0,
            Stop::Failed(CoreError::new(INVALID_ARGUMENT, "transfer buffer is empty")),
        );
    }

    // Sink first: at the instant of the preflight, a sink that cannot accept data
    // must not pull bytes out of the source, because those bytes would be
    // stranded in the caller's buffer. Peer closure is reported distinctly, so a
    // dead sink stops the call before the source wait and before any read.
    match steps.wait_sink_writable(deadline_native_ms) {
        Ok(WriteWait::Writable) => {}
        Ok(WriteWait::PeerClosed) => return stopped(0, 0, Stop::SinkClosed),
        Ok(WriteWait::Timeout) => return stopped(0, 0, Stop::Deadline),
        Ok(WriteWait::Failed(errno)) => {
            return stopped(0, 0, Stop::Failed(errno_error("wait_writable", errno)))
        }
        Err(error) => return stopped(0, 0, Stop::Failed(error)),
    }
    match steps.wait_source_readable(deadline_native_ms) {
        Ok(PollWait::Ready) => {}
        Ok(PollWait::Timeout) => return stopped(0, 0, Stop::Deadline),
        Ok(PollWait::Failed(errno)) => {
            return stopped(0, 0, Stop::Failed(errno_error("wait_readable", errno)))
        }
        Err(error) => return stopped(0, 0, Stop::Failed(error)),
    }

    let read = match steps.read(buffer) {
        Ok(ReadOutcome::Data(0)) => {
            return stopped(
                0,
                0,
                Stop::Failed(CoreError::new(
                    HANDLE_OPERATION_FAILED,
                    "read reported zero bytes into a non-empty buffer",
                )),
            )
        }
        Ok(ReadOutcome::Data(n)) if n > buffer.len() => {
            return stopped(
                0,
                0,
                Stop::Failed(CoreError::new(
                    HANDLE_OPERATION_FAILED,
                    format!(
                        "read reported {n} bytes into a {} byte buffer",
                        buffer.len()
                    ),
                )),
            )
        }
        Ok(ReadOutcome::Data(n)) => n,
        Ok(ReadOutcome::Closed) => return stopped(0, 0, Stop::SourceClosed),
        Ok(ReadOutcome::WouldBlock) => return stopped(0, 0, Stop::WouldBlock),
        Ok(ReadOutcome::Interrupted) => return stopped(0, 0, Stop::Interrupted),
        Err(error) => return stopped(0, 0, Stop::Failed(error)),
    };

    let mut written = 0usize;
    let mut attempts = 0usize;
    while written < read {
        if attempts >= MAX_WRITE_STEPS {
            return stopped(read, written, Stop::StepLimit);
        }
        match steps.now() {
            Ok(now) if now >= deadline_native_ms => return stopped(read, written, Stop::Deadline),
            Ok(_) => {}
            Err(error) => return stopped(read, written, Stop::Failed(error)),
        }
        match steps.wait_sink_writable(deadline_native_ms) {
            Ok(WriteWait::Writable) => {}
            Ok(WriteWait::PeerClosed) => return stopped(read, written, Stop::SinkClosed),
            Ok(WriteWait::Timeout) => return stopped(read, written, Stop::Deadline),
            Ok(WriteWait::Failed(errno)) => {
                return stopped(
                    read,
                    written,
                    Stop::Failed(errno_error("wait_writable", errno)),
                )
            }
            Err(error) => return stopped(read, written, Stop::Failed(error)),
        }
        match steps.write(&buffer[written..read]) {
            Ok(WriteOutcome::Written(n)) if n == 0 || n > read - written => {
                return stopped(
                    read,
                    written,
                    Stop::Failed(CoreError::new(
                        HANDLE_OPERATION_FAILED,
                        format!("write reported {n} of {} pending bytes", read - written),
                    )),
                )
            }
            Ok(WriteOutcome::Written(n)) => {
                written += n;
                attempts += 1;
            }
            Ok(WriteOutcome::WouldBlock) => return stopped(read, written, Stop::WouldBlock),
            Ok(WriteOutcome::Interrupted) => return stopped(read, written, Stop::Interrupted),
            Ok(WriteOutcome::Closed) => return stopped(read, written, Stop::SinkClosed),
            Err(error) => return stopped(read, written, Stop::Failed(error)),
        }
    }

    stopped(read, written, Stop::Complete)
}

fn stopped(read: usize, written: usize, stop: Stop) -> TransferReport {
    debug_assert!(written <= read, "written must not exceed read");
    TransferReport {
        read,
        written,
        remaining: read.saturating_sub(written),
        stop,
    }
}

fn errno_error(operation: &str, errno: i32) -> CoreError {
    CoreError::new(
        HANDLE_OPERATION_FAILED,
        format!("{operation} failed with errno {errno}"),
    )
}

// Pure arithmetic tests over the scripted step seam. They need no descriptors,
// but the module itself is cfg-selected for Linux and macOS only, so they run
// only on a native host and are unrun on this checkout.

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Call {
        Now,
        WaitSink,
        WaitSource,
        Read,
        Write(Vec<u8>),
    }

    struct Script {
        sink_waits: RefCell<Vec<Result<WriteWait>>>,
        source_waits: RefCell<Vec<Result<PollWait>>>,
        reads: RefCell<Vec<Result<ReadOutcome>>>,
        writes: RefCell<Vec<Result<WriteOutcome>>>,
        clock: RefCell<Vec<Result<u64>>>,
        calls: RefCell<Vec<Call>>,
    }

    impl Script {
        fn new() -> Self {
            Self {
                sink_waits: RefCell::new(Vec::new()),
                source_waits: RefCell::new(Vec::new()),
                reads: RefCell::new(Vec::new()),
                writes: RefCell::new(Vec::new()),
                clock: RefCell::new(Vec::new()),
                calls: RefCell::new(Vec::new()),
            }
        }

        fn sink_wait(mut self, outcome: Result<WriteWait>) -> Self {
            self.sink_waits.get_mut().push(outcome);
            self
        }

        fn source_wait(mut self, outcome: Result<PollWait>) -> Self {
            self.source_waits.get_mut().push(outcome);
            self
        }

        fn read_result(mut self, outcome: Result<ReadOutcome>) -> Self {
            self.reads.get_mut().push(outcome);
            self
        }

        fn write_result(mut self, outcome: Result<WriteOutcome>) -> Self {
            self.writes.get_mut().push(outcome);
            self
        }

        fn clock_value(mut self, value: Result<u64>) -> Self {
            self.clock.get_mut().push(value);
            self
        }

        fn calls(&self) -> Vec<Call> {
            self.calls.borrow().clone()
        }
    }

    fn pop<T>(queue: &RefCell<Vec<T>>, name: &str) -> T {
        let mut queue = queue.borrow_mut();
        assert!(!queue.is_empty(), "unscripted {name} call");
        queue.remove(0)
    }

    impl Steps for Script {
        fn now(&self) -> Result<u64> {
            self.calls.borrow_mut().push(Call::Now);
            pop(&self.clock, "now")
        }

        fn wait_source_readable(&self, _deadline_native_ms: u64) -> Result<PollWait> {
            self.calls.borrow_mut().push(Call::WaitSource);
            pop(&self.source_waits, "source wait")
        }

        fn wait_sink_writable(&self, _deadline_native_ms: u64) -> Result<WriteWait> {
            self.calls.borrow_mut().push(Call::WaitSink);
            pop(&self.sink_waits, "sink wait")
        }

        fn read(&self, buffer: &mut [u8]) -> Result<ReadOutcome> {
            self.calls.borrow_mut().push(Call::Read);
            let outcome = pop(&self.reads, "read");
            if let Ok(ReadOutcome::Data(n)) = outcome {
                // The seam, not the script, validates the count against the buffer.
                let end = n.min(buffer.len());
                buffer[..end].fill(0xAB);
            }
            outcome
        }

        fn write(&self, bytes: &[u8]) -> Result<WriteOutcome> {
            self.calls.borrow_mut().push(Call::Write(bytes.to_vec()));
            pop(&self.writes, "write")
        }
    }

    fn readable() -> Result<PollWait> {
        Ok(PollWait::Ready)
    }

    fn writable() -> Result<WriteWait> {
        Ok(WriteWait::Writable)
    }

    fn buffer(len: usize) -> Vec<u8> {
        vec![0u8; len]
    }

    // Every report, including a failure after a prefix, must satisfy the one
    // accounting invariant the seam promises.
    fn checked(report: TransferReport) -> TransferReport {
        assert_eq!(
            report.remaining,
            report.read - report.written,
            "remaining must equal read - written"
        );
        report
    }

    fn count(calls: &[Call], wanted: &Call) -> usize {
        calls.iter().filter(|call| *call == wanted).count()
    }

    #[test]
    fn empty_buffer_fails_before_any_step() {
        let script = Script::new();
        let report = checked(transfer_with(&script, &mut [], 100));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        match report.stop {
            Stop::Failed(error) => assert_eq!(error.code(), INVALID_ARGUMENT),
            other => panic!("unexpected stop: {other:?}"),
        }
        assert!(
            script.calls().is_empty(),
            "no step may run for an empty buffer"
        );
    }

    #[test]
    fn complete_transfer_reports_exact_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(2)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(1)));
        let mut buf = buffer(8);
        let report = checked(transfer_with(&script, &mut buf, 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 3);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::Complete));
        assert_eq!(
            script.calls(),
            vec![
                Call::WaitSink,
                Call::WaitSource,
                Call::Read,
                Call::Now,
                Call::WaitSink,
                Call::Write(vec![0xAB; 3]),
                Call::Now,
                Call::WaitSink,
                Call::Write(vec![0xAB; 1]),
            ]
        );
    }

    #[test]
    fn sink_refusal_after_read_retains_the_tail_once() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(4)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::WouldBlock));
        let mut buf = buffer(4);
        let report = checked(transfer_with(&script, &mut buf, 1_000));
        assert_eq!(report.read, 4);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 4);
        assert!(matches!(report.stop, Stop::WouldBlock));
        assert_eq!(buf, vec![0xAB; 4], "the tail must stay in the buffer");
        assert_eq!(count(&script.calls(), &Call::Read), 1, "one read per call");
    }

    #[test]
    fn error_after_prefix_keeps_accounting() {
        let failure = CoreError::new(HANDLE_OPERATION_FAILED, "sink broke");
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(4)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(1)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Err(failure));
        let mut buf = buffer(4);
        let report = checked(transfer_with(&script, &mut buf, 1_000));
        assert_eq!(report.read, 4);
        assert_eq!(report.written, 1);
        assert_eq!(report.remaining, 3);
        match report.stop {
            Stop::Failed(error) => assert_eq!(error.message(), "sink broke"),
            other => panic!("unexpected stop: {other:?}"),
        }
    }

    #[test]
    fn sink_closed_after_prefix_keeps_accounting() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(4)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(2)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Closed));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 4);
        assert_eq!(report.written, 2);
        assert_eq!(report.remaining, 2);
        assert!(matches!(report.stop, Stop::SinkClosed));
    }

    #[test]
    fn interrupted_write_after_prefix_keeps_accounting() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(4)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(2)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Interrupted));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 4);
        assert_eq!(report.written, 2);
        assert_eq!(report.remaining, 2);
        assert!(matches!(report.stop, Stop::Interrupted));
    }

    #[test]
    fn source_closed_reports_zero_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Closed));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::SourceClosed));
        assert_eq!(count(&script.calls(), &Call::Now), 0, "no write loop");
    }

    #[test]
    fn deadline_between_writes_stops_with_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(1_000))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(1)));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        assert!(matches!(report.stop, Stop::Deadline));
        assert_eq!(
            script
                .calls()
                .iter()
                .filter(|call| matches!(call, Call::Write(_)))
                .count(),
            0,
            "an expired deadline must not write"
        );
    }

    #[test]
    fn deadline_during_a_wait_stops_with_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(Ok(WriteWait::Timeout));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        assert!(matches!(report.stop, Stop::Deadline));
    }

    #[test]
    fn step_limit_stops_with_counts() {
        let mut script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(20)));
        for _ in 0..MAX_WRITE_STEPS {
            script = script
                .clock_value(Ok(0))
                .sink_wait(writable())
                .write_result(Ok(WriteOutcome::Written(1)));
        }
        let report = checked(transfer_with(&script, &mut buffer(20), 1_000));
        assert_eq!(report.read, 20);
        assert_eq!(report.written, MAX_WRITE_STEPS);
        assert_eq!(report.remaining, 20 - MAX_WRITE_STEPS);
        assert!(matches!(report.stop, Stop::StepLimit));
    }

    #[test]
    fn read_failure_reports_zero_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Err(CoreError::new(HANDLE_OPERATION_FAILED, "read broke")));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::Failed(_)));
    }

    #[test]
    fn source_preflight_failure_follows_the_sink_preflight() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(Err(CoreError::new(HANDLE_OPERATION_FAILED, "clock broke")));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert!(matches!(report.stop, Stop::Failed(_)));
        assert_eq!(script.calls(), vec![Call::WaitSink, Call::WaitSource]);
    }

    #[test]
    fn zero_byte_read_is_a_failure_not_a_closure() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(0)));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert!(matches!(report.stop, Stop::Failed(_)));
    }

    #[test]
    fn oversized_write_count_is_rejected() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(4)));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        assert!(matches!(report.stop, Stop::Failed(_)));
    }

    #[test]
    fn sink_preflight_timeout_stops_before_source_wait() {
        let script = Script::new().sink_wait(Ok(WriteWait::Timeout));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::Deadline));
        assert_eq!(script.calls(), vec![Call::WaitSink]);
    }

    #[test]
    fn sink_preflight_failure_stops_before_source_wait() {
        let script = Script::new().sink_wait(Ok(WriteWait::Failed(libc::EBADF)));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        match report.stop {
            Stop::Failed(error) => assert!(
                error.message().contains(&libc::EBADF.to_string()),
                "unexpected error: {error}"
            ),
            other => panic!("unexpected stop: {other:?}"),
        }
        assert_eq!(script.calls(), vec![Call::WaitSink]);
    }

    // F1: a sink whose readers are gone must stop the call during the preflight,
    // with no source wait and no read, even though Linux also sets POLLOUT.
    #[test]
    fn sink_preflight_peer_closure_stops_before_source_wait() {
        let script = Script::new().sink_wait(Ok(WriteWait::PeerClosed));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::SinkClosed));
        assert_eq!(
            script.calls(),
            vec![Call::WaitSink],
            "peer closure must stop before the source wait and before any read"
        );
    }

    #[test]
    fn source_preflight_timeout_reports_deadline_with_zero_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(Ok(PollWait::Timeout));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert!(matches!(report.stop, Stop::Deadline));
        assert_eq!(
            script.calls(),
            vec![Call::WaitSink, Call::WaitSource],
            "no read may follow a timed-out source preflight"
        );
    }

    #[test]
    fn clock_failure_after_read_keeps_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Err(CoreError::new(HANDLE_OPERATION_FAILED, "clock broke")));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        match report.stop {
            Stop::Failed(error) => assert_eq!(error.message(), "clock broke"),
            other => panic!("unexpected stop: {other:?}"),
        }
    }

    #[test]
    fn post_read_sink_wait_failure_keeps_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(Ok(WriteWait::Failed(libc::EPIPE)));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        match report.stop {
            Stop::Failed(error) => assert!(
                error.message().contains(&libc::EPIPE.to_string()),
                "unexpected error: {error}"
            ),
            other => panic!("unexpected stop: {other:?}"),
        }
    }

    #[test]
    fn post_read_sink_wait_error_keeps_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(Err(CoreError::new(HANDLE_OPERATION_FAILED, "wait broke")));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        match report.stop {
            Stop::Failed(error) => assert_eq!(error.message(), "wait broke"),
            other => panic!("unexpected stop: {other:?}"),
        }
    }

    #[test]
    fn read_would_block_reports_zero_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::WouldBlock));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::WouldBlock));
    }

    #[test]
    fn read_interrupted_reports_zero_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Interrupted));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 0);
        assert!(matches!(report.stop, Stop::Interrupted));
    }

    #[test]
    fn oversized_read_count_is_rejected() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(9)));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 0);
        assert_eq!(report.written, 0);
        match report.stop {
            Stop::Failed(error) => assert!(
                error.message().contains("read reported 9"),
                "unexpected error: {error}"
            ),
            other => panic!("unexpected stop: {other:?}"),
        }
    }

    #[test]
    fn write_zero_is_rejected_with_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(0)));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        assert!(matches!(report.stop, Stop::Failed(_)));
    }

    #[test]
    fn sink_closed_at_zero_keeps_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(3)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Closed));
        let report = checked(transfer_with(&script, &mut buffer(3), 1_000));
        assert_eq!(report.read, 3);
        assert_eq!(report.written, 0);
        assert_eq!(report.remaining, 3);
        assert!(matches!(report.stop, Stop::SinkClosed));
    }

    #[test]
    fn sixteen_writes_complete_exactly() {
        let mut script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(MAX_WRITE_STEPS)));
        for _ in 0..MAX_WRITE_STEPS {
            script = script
                .clock_value(Ok(0))
                .sink_wait(writable())
                .write_result(Ok(WriteOutcome::Written(1)));
        }
        let report = checked(transfer_with(&script, &mut buffer(MAX_WRITE_STEPS), 1_000));
        assert_eq!(report.read, MAX_WRITE_STEPS);
        assert_eq!(report.written, MAX_WRITE_STEPS);
        assert_eq!(report.remaining, 0);
        assert!(
            matches!(report.stop, Stop::Complete),
            "exactly the step bound must complete, not report a step limit"
        );
    }

    #[test]
    fn deadline_after_partial_writes_keeps_counts() {
        let script = Script::new()
            .sink_wait(writable())
            .source_wait(readable())
            .read_result(Ok(ReadOutcome::Data(4)))
            .clock_value(Ok(0))
            .sink_wait(writable())
            .write_result(Ok(WriteOutcome::Written(2)))
            .clock_value(Ok(1_000));
        let report = checked(transfer_with(&script, &mut buffer(4), 1_000));
        assert_eq!(report.read, 4);
        assert_eq!(report.written, 2);
        assert_eq!(report.remaining, 2);
        assert!(matches!(report.stop, Stop::Deadline));
    }
}
