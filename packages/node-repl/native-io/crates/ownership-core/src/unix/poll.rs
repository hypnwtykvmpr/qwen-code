// SPDX-License-Identifier: Apache-2.0

//! Bounded `poll(2)` over absolute native-millisecond deadlines.
//!
//! The deadline is produced by the same fallible sleep-inclusive clock as
//! `unix::time`; it is never derived from a monotonic `Instant`, which measures a
//! different domain. Two properties follow from that:
//!
//! - `poll`'s own relative kernel timeout does not count time spent suspended,
//!   so a single long slice can overrun a deadline that suspended time already
//!   consumed. Every relative slice is therefore capped at [`MAX_SLICE_MS`], and
//!   the sleep-inclusive deadline is re-evaluated before each syscall.
//! - A returned readiness does not extend the deadline. It is checked again
//!   after the syscall, so an expired-but-readable descriptor cannot start new
//!   work.
//!
//! The remaining time is recomputed after every `EINTR`, and a clock failure is
//! returned rather than replaced by zero. Because the deadline is checked before
//! each syscall, a storm of `EINTR` past the deadline terminates instead of
//! spinning.
//!
//! The two waits classify the same kernel result differently. The readable wait
//! treats `POLLHUP` and `POLLERR` as readiness so the caller's `read(2)` can
//! report end-of-file. The writable wait must not: Linux reports `POLLOUT`
//! together with `POLLERR` on a pipe whose readers are gone, so a writable wait
//! that only looked at `POLLOUT` would send a writer into a dead sink. It
//! reports [`WriteWait::PeerClosed`] for `POLLERR`/`POLLHUP` regardless of
//! `POLLOUT`.

use std::os::fd::{AsRawFd, BorrowedFd};

use crate::error::Result;
use crate::unix::fd::last_errno;
use crate::unix::time::monotonic_millis;

/// Upper bound on one relative `poll` slice, in milliseconds.
///
/// The slice exists only to bound how stale the sleep-inclusive deadline can be
/// when the process resumes; it is never a promise that the kernel timeout
/// includes suspend time.
const MAX_SLICE_MS: u64 = 100;

/// Outcome of one bounded readable wait. `Failed` carries the poll errno.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollWait {
    Ready,
    Timeout,
    Failed(i32),
}

/// Outcome of one bounded writable wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteWait {
    /// The descriptor accepts writes now.
    Writable,
    /// The peer is gone: `POLLERR` or `POLLHUP` was set, possibly together with
    /// `POLLOUT`. Never report this as `Writable`.
    PeerClosed,
    /// The absolute deadline passed.
    Timeout,
    /// The poll call itself failed. Carries its errno.
    Failed(i32),
}

/// One bounded wait until `fd` is readable or `deadline_native_ms` passes.
pub fn wait_readable(fd: BorrowedFd<'_>, deadline_native_ms: u64) -> Result<PollWait> {
    loop {
        match poll_round(fd, libc::POLLIN, deadline_native_ms)? {
            // A slice elapsed or the call was interrupted: the next round
            // re-checks the absolute deadline before it waits again.
            WaitRound::Retry => {}
            WaitRound::TimedOut | WaitRound::Expired => return Ok(PollWait::Timeout),
            WaitRound::Failed(errno) => return Ok(PollWait::Failed(errno)),
            WaitRound::Events(revents) => {
                if revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
                    return Ok(PollWait::Ready);
                }
            }
        }
    }
}

/// One bounded wait until `fd` is writable, the peer closes, or the deadline
/// passes.
pub fn wait_writable(fd: BorrowedFd<'_>, deadline_native_ms: u64) -> Result<WriteWait> {
    loop {
        match poll_round(fd, libc::POLLOUT, deadline_native_ms)? {
            // A slice elapsed or the call was interrupted: the next round
            // re-checks the absolute deadline before it waits again.
            WaitRound::Retry => {}
            WaitRound::TimedOut | WaitRound::Expired => return Ok(WriteWait::Timeout),
            WaitRound::Failed(errno) => return Ok(WriteWait::Failed(errno)),
            WaitRound::Events(revents) => {
                // Peer closure wins over POLLOUT: Linux sets both on a pipe whose
                // readers are gone, and such a descriptor must not look writable.
                if revents & (libc::POLLERR | libc::POLLHUP) != 0 {
                    return Ok(WriteWait::PeerClosed);
                }
                if revents & libc::POLLOUT != 0 {
                    return Ok(WriteWait::Writable);
                }
            }
        }
    }
}

/// One `poll` round. `Expired` means readiness was observed but the
/// sleep-inclusive deadline had already passed, so the caller must not start new
/// work.
enum WaitRound {
    Retry,
    TimedOut,
    Expired,
    Events(libc::c_short),
    Failed(i32),
}

/// Relative `poll` timeout for `now_native_ms`, or `None` once expired.
fn poll_slice(now_native_ms: u64, deadline_native_ms: u64) -> Option<libc::c_int> {
    if now_native_ms >= deadline_native_ms {
        return None;
    }
    Some(
        deadline_native_ms
            .saturating_sub(now_native_ms)
            .min(MAX_SLICE_MS) as libc::c_int,
    )
}

fn poll_round(
    fd: BorrowedFd<'_>,
    events: libc::c_short,
    deadline_native_ms: u64,
) -> Result<WaitRound> {
    let Some(slice) = poll_slice(monotonic_millis()?, deadline_native_ms) else {
        return Ok(WaitRound::TimedOut);
    };
    let mut descriptor = libc::pollfd {
        fd: fd.as_raw_fd(),
        events,
        revents: 0,
    };
    // SAFETY: one valid pollfd for the duration of the call.
    let ready = unsafe { libc::poll(&mut descriptor, 1, slice) };
    if ready < 0 {
        let errno = last_errno();
        if errno == libc::EINTR {
            // The next round re-checks the deadline before retrying, so repeated
            // interruption past expiry terminates.
            return Ok(WaitRound::Retry);
        }
        return Ok(WaitRound::Failed(errno));
    }
    if ready == 0 {
        // The relative slice elapsed; the next round decides whether the
        // sleep-inclusive deadline has also passed.
        return Ok(WaitRound::Retry);
    }
    if descriptor.revents & libc::POLLNVAL != 0 {
        return Ok(WaitRound::Failed(libc::EBADF));
    }
    // Readiness must be exercised before the deadline, not after it.
    if monotonic_millis()? >= deadline_native_ms {
        return Ok(WaitRound::Expired);
    }
    Ok(WaitRound::Events(descriptor.revents))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::unix::time::deadline_after;
    use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};

    fn pipe() -> (OwnedFd, OwnedFd) {
        let mut descriptors = [0 as libc::c_int; 2];
        // SAFETY: `descriptors` is a valid two-element array.
        let rc = unsafe { libc::pipe(descriptors.as_mut_ptr()) };
        assert_eq!(rc, 0, "pipe failed with errno {}", last_errno());
        // SAFETY: the pipe created two fresh descriptors this process owns.
        unsafe {
            (
                OwnedFd::from_raw_fd(descriptors[0]),
                OwnedFd::from_raw_fd(descriptors[1]),
            )
        }
    }

    #[test]
    fn poll_slice_is_bounded_and_expires_at_the_deadline() {
        assert_eq!(poll_slice(0, 5_000), Some(100));
        assert_eq!(poll_slice(4_900, 5_000), Some(100));
        assert_eq!(poll_slice(4_950, 5_000), Some(50));
        assert_eq!(poll_slice(4_999, 5_000), Some(1));
        assert_eq!(poll_slice(5_000, 5_000), None);
        assert_eq!(poll_slice(5_001, 5_000), None);
    }

    #[test]
    fn an_empty_pipe_times_out_at_its_absolute_deadline() {
        let (read, _write) = pipe();
        let started = monotonic_millis().expect("clock");
        let deadline = deadline_after(20).expect("deadline");
        let outcome = wait_readable(read.as_fd(), deadline).expect("poll");
        assert_eq!(outcome, PollWait::Timeout);
        let now = monotonic_millis().expect("clock");
        assert!(
            now >= started.saturating_add(20),
            "timeout returned before the deadline: {started} -> {now}"
        );
    }

    #[test]
    fn a_wait_longer_than_one_slice_waits_for_its_deadline() {
        let (read, _write) = pipe();
        let started = monotonic_millis().expect("clock");
        let budget = MAX_SLICE_MS * 3;
        let deadline = deadline_after(budget).expect("deadline");
        assert_eq!(
            wait_readable(read.as_fd(), deadline).expect("poll"),
            PollWait::Timeout
        );
        let now = monotonic_millis().expect("clock");
        assert!(
            now >= started.saturating_add(budget),
            "the wait returned after one slice: {started} -> {now}"
        );
    }

    #[test]
    fn a_byte_makes_the_pipe_ready_before_the_deadline() {
        let (read, write) = pipe();
        // SAFETY: one-byte write to a live pipe write end.
        let rc = unsafe { libc::write(write.as_raw_fd(), b"x".as_ptr() as *const _, 1) };
        assert_eq!(rc, 1, "errno {}", last_errno());
        let deadline = deadline_after(1_000).expect("deadline");
        assert_eq!(
            wait_readable(read.as_fd(), deadline).expect("poll"),
            PollWait::Ready
        );
    }

    #[test]
    fn peer_closure_is_ready_and_poll_never_fabricates_eof() {
        let (read, write) = pipe();
        drop(write);
        let deadline = deadline_after(1_000).expect("deadline");
        assert_eq!(
            wait_readable(read.as_fd(), deadline).expect("poll"),
            PollWait::Ready
        );
    }

    #[test]
    fn an_open_pipe_write_end_is_writable() {
        let (read, write) = pipe();
        let deadline = deadline_after(1_000).expect("deadline");
        assert_eq!(
            wait_writable(write.as_fd(), deadline).expect("poll"),
            WriteWait::Writable
        );
        drop(read);
    }

    // Linux reports POLLOUT together with POLLERR on a pipe whose readers are
    // gone. The writable wait must classify that as peer closure, never as
    // writable.
    #[test]
    fn write_wait_reports_peer_closure_not_readiness() {
        let (read, write) = pipe();
        drop(read);
        let deadline = deadline_after(1_000).expect("deadline");
        assert_eq!(
            wait_writable(write.as_fd(), deadline).expect("poll"),
            WriteWait::PeerClosed
        );
    }
}
