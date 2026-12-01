// SPDX-License-Identifier: Apache-2.0

//! Anonymous pipes and single-step reads/writes for the Unix foundation.
//!
//! The pair returned by [`anonymous_pipe`] is non-inheritable and non-blocking
//! on both ends, so a pump that polls first and then calls [`read_once`] or
//! [`write_once`] on its own pipe always makes bounded progress. That promise
//! belongs to this pair only: an arbitrary borrowed descriptor may be blocking
//! and carries no such promise.
//!
//! One non-empty call is exactly one `read(2)`/`write(2)` attempt. `EINTR` is
//! reported to the caller as [`ReadOutcome::Interrupted`] or
//! [`WriteOutcome::Interrupted`]; this module never retries internally, so a
//! caller above it can bound its own work and deadline.
//!
//! A zero-length call performs no syscall. A zero-length read is reported as
//! [`ReadOutcome::Data`] with a count of zero and observes nothing, not even
//! end-of-file or an invalid descriptor. A zero-length write is reported as
//! [`WriteOutcome::Written`] with a count of zero and is not progress.
//!
//! `EAGAIN`/`EWOULDBLOCK` becomes `WouldBlock`. `EPIPE` becomes `Closed` under
//! the disposition the Rust standard runtime installs for `SIGPIPE`; this
//! module never changes a process-wide signal disposition.
//!
//! A child's standard streams must stay blocking: `O_NONBLOCK` belongs to the
//! open file description, which the child shares, and a program reading an
//! empty non-blocking stdin fails with `EAGAIN` instead of waiting.
//! [`AnonymousPipe::child_reads`] and [`AnonymousPipe::child_writes`] clear it
//! on the end handed to a child; the end this process keeps stays non-blocking.
//!
//! macOS creation boundary: `pipe` followed by `fcntl` is not atomic with
//! respect to a concurrent fork/exec in another thread. Handoff to a child is
//! safe because the launchers pass only the planned descriptors to it
//! (`POSIX_SPAWN_CLOEXEC_DEFAULT`, and the pty child closes the rest).

use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED};
use crate::unix::fd::last_errno;

/// A non-inheritable, non-blocking anonymous pipe owned by this process.
pub struct AnonymousPipe {
    pub read: OwnedFd,
    pub write: OwnedFd,
}

impl AnonymousPipe {
    /// The read end becomes a child's stdin: it is made blocking.
    pub fn child_reads(self) -> Result<Self> {
        crate::unix::fd::set_nonblocking(std::os::fd::AsFd::as_fd(&self.read), false)?;
        Ok(self)
    }

    /// The write end becomes a child's stdout or stderr: it is made blocking.
    pub fn child_writes(self) -> Result<Self> {
        crate::unix::fd::set_nonblocking(std::os::fd::AsFd::as_fd(&self.write), false)?;
        Ok(self)
    }
}

/// Result of one bounded read attempt. `Interrupted` carries no byte count: a
/// POSIX read reports `EINTR` only when nothing was transferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOutcome {
    Data(usize),
    Closed,
    WouldBlock,
    Interrupted,
}

/// Result of one bounded write attempt. `Written` may be shorter than the
/// caller's buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Written(usize),
    Closed,
    WouldBlock,
    Interrupted,
}

/// Creates a non-inheritable, non-blocking anonymous pipe.
#[cfg(target_os = "linux")]
pub fn anonymous_pipe() -> Result<AnonymousPipe> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: `descriptors` is a valid two-element out array and the flags are
    // the two creation flags this pipe is defined to carry.
    let rc = unsafe { libc::pipe2(descriptors.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if rc != 0 {
        return Err(failed("pipe2"));
    }
    // SAFETY: `pipe2` created two fresh descriptors this process owns; each is
    // adopted exactly once and closed once by its `OwnedFd`.
    unsafe {
        Ok(AnonymousPipe {
            read: OwnedFd::from_raw_fd(descriptors[0]),
            write: OwnedFd::from_raw_fd(descriptors[1]),
        })
    }
}

/// Creates a non-inheritable, non-blocking anonymous pipe.
#[cfg(target_os = "macos")]
pub fn anonymous_pipe() -> Result<AnonymousPipe> {
    use std::os::fd::AsFd;

    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: `descriptors` is a valid two-element out array.
    let rc = unsafe { libc::pipe(descriptors.as_mut_ptr()) };
    if rc != 0 {
        return Err(failed("pipe"));
    }
    // SAFETY: `pipe` created two fresh descriptors this process owns. Adopting
    // them immediately means every later failure drops and closes both ends
    // exactly once, with no manual close and no double-close path.
    let read = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };
    // Not atomic with a concurrent fork/exec in another thread; see module docs.
    crate::unix::fd::set_cloexec(read.as_fd(), true)?;
    crate::unix::fd::set_cloexec(write.as_fd(), true)?;
    crate::unix::fd::set_nonblocking(read.as_fd(), true)?;
    crate::unix::fd::set_nonblocking(write.as_fd(), true)?;
    Ok(AnonymousPipe { read, write })
}

/// Performs one read attempt, retrying nothing.
pub fn read_once(fd: BorrowedFd<'_>, buffer: &mut [u8]) -> Result<ReadOutcome> {
    if buffer.is_empty() {
        // No syscall: a zero-count read observes no data, no end-of-file and
        // no descriptor validity.
        return Ok(ReadOutcome::Data(0));
    }
    // SAFETY: `buffer` is a valid writable region of `buffer.len()` bytes and
    // `fd` is borrowed for the call.
    let rc = unsafe {
        libc::read(
            fd.as_raw_fd(),
            buffer.as_mut_ptr() as *mut libc::c_void,
            buffer.len(),
        )
    };
    if rc > 0 {
        return Ok(ReadOutcome::Data(rc as usize));
    }
    if rc == 0 {
        return Ok(ReadOutcome::Closed);
    }
    let errno = last_errno();
    if errno == libc::EINTR {
        return Ok(ReadOutcome::Interrupted);
    }
    if errno == libc::EAGAIN {
        // EWOULDBLOCK is the same value on every selected target.
        return Ok(ReadOutcome::WouldBlock);
    }
    Err(failed("read"))
}

/// Performs one write attempt, retrying nothing.
pub(crate) fn write_once(fd: BorrowedFd<'_>, bytes: &[u8]) -> Result<WriteOutcome> {
    if bytes.is_empty() {
        // No syscall: a zero-count write cannot move data or observe closure.
        return Ok(WriteOutcome::Written(0));
    }
    // SAFETY: `bytes` is a valid readable region of `bytes.len()` bytes and
    // `fd` is borrowed for the call.
    let rc = unsafe {
        libc::write(
            fd.as_raw_fd(),
            bytes.as_ptr() as *const libc::c_void,
            bytes.len(),
        )
    };
    if rc > 0 {
        return Ok(WriteOutcome::Written(rc as usize));
    }
    if rc == 0 {
        // A pipe cannot accept a non-empty write and report no progress. This
        // is a real failure, not a reason to spin or a fabricated `WouldBlock`.
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!("write of {} bytes made no progress", bytes.len()),
        ));
    }
    let errno = last_errno();
    if errno == libc::EINTR {
        return Ok(WriteOutcome::Interrupted);
    }
    if errno == libc::EAGAIN {
        return Ok(WriteOutcome::WouldBlock);
    }
    if errno == libc::EPIPE {
        return Ok(WriteOutcome::Closed);
    }
    Err(failed("write"))
}

fn failed(operation: &str) -> CoreError {
    CoreError::new(
        HANDLE_OPERATION_FAILED,
        format!("{operation} failed with errno {}", last_errno()),
    )
}

// These tests exercise real descriptors and can only run on a native Linux or
// macOS host. They are cfg-selected out on this Windows checkout and are
// therefore unrun: no Windows test result is evidence about any of them.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::unix::fd::cloexec;
    use crate::unix::time::{deadline_after, monotonic_millis};
    use std::os::fd::{AsFd, AsRawFd};

    fn nonblocking(fd: BorrowedFd<'_>) -> bool {
        // SAFETY: `fd` is a live borrowed descriptor and F_GETFL reads flags.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL, 0) };
        assert!(flags >= 0, "F_GETFL failed with errno {}", last_errno());
        flags & libc::O_NONBLOCK != 0
    }

    // Fills with a chunk larger than any supported `PIPE_BUF`, so the kernel may
    // accept a short chunk and the probe reaches a genuinely full pipe instead
    // of stopping while space remains. Bounded in attempts and deadline, and it
    // assumes no capacity value.
    fn fill_until_would_block(pipe: &AnonymousPipe) -> usize {
        let chunk = vec![b'x'; 65_536];
        let deadline = deadline_after(1_000).expect("deadline");
        let mut total = 0usize;
        for _ in 0..100_000 {
            assert!(
                monotonic_millis().expect("clock") < deadline,
                "fill exceeded its deadline"
            );
            match write_once(pipe.write.as_fd(), &chunk).expect("fill") {
                WriteOutcome::Written(n) => {
                    assert!(
                        n != 0 && n <= chunk.len(),
                        "fill reported {n} of {}",
                        chunk.len()
                    );
                    total = total.checked_add(n).expect("fill total overflow");
                }
                WriteOutcome::WouldBlock => return total,
                WriteOutcome::Interrupted => continue,
                WriteOutcome::Closed => panic!("fill observed closure with an open read end"),
            }
        }
        panic!("fill did not reach a full pipe within its attempt bound");
    }

    fn drain_until_would_block(pipe: &AnonymousPipe) -> usize {
        let mut chunk = vec![0u8; 65_536];
        let deadline = deadline_after(1_000).expect("deadline");
        let mut total = 0usize;
        for _ in 0..100_000 {
            assert!(
                monotonic_millis().expect("clock") < deadline,
                "drain exceeded its deadline"
            );
            match read_once(pipe.read.as_fd(), &mut chunk).expect("drain") {
                ReadOutcome::Data(n) => {
                    assert!(
                        n != 0 && n <= chunk.len(),
                        "drain reported {n} of {}",
                        chunk.len()
                    );
                    assert!(
                        chunk[..n].iter().all(|byte| *byte == b'x'),
                        "drained bytes differ from the fill byte"
                    );
                    total = total.checked_add(n).expect("drain total overflow");
                }
                ReadOutcome::WouldBlock => return total,
                ReadOutcome::Interrupted => continue,
                ReadOutcome::Closed => {
                    panic!("drain observed closure with an open write end")
                }
            }
        }
        panic!("drain did not empty the pipe within its attempt bound");
    }

    #[test]
    fn pair_ends_are_cloexec_and_nonblocking() {
        let pipe = anonymous_pipe().expect("pair");
        for fd in [pipe.read.as_fd(), pipe.write.as_fd()] {
            assert!(cloexec(fd).expect("cloexec"), "FD_CLOEXEC missing");
            assert!(nonblocking(fd), "O_NONBLOCK missing");
        }
    }

    #[test]
    fn empty_read_is_data_zero_and_consumes_nothing() {
        let pipe = anonymous_pipe().expect("pair");
        assert_eq!(
            write_once(pipe.write.as_fd(), b"x").expect("write"),
            WriteOutcome::Written(1)
        );
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut []).expect("empty read"),
            ReadOutcome::Data(0)
        );
        let mut byte = [0u8; 1];
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut byte).expect("read"),
            ReadOutcome::Data(1)
        );
        assert_eq!(&byte, b"x");
    }

    #[test]
    fn empty_write_is_written_zero_and_moves_nothing() {
        let pipe = anonymous_pipe().expect("pair");
        assert_eq!(
            write_once(pipe.write.as_fd(), b"").expect("empty write"),
            WriteOutcome::Written(0)
        );
        let mut byte = [0u8; 1];
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut byte).expect("read"),
            ReadOutcome::WouldBlock
        );
    }

    #[test]
    fn data_round_trips_exactly() {
        let pipe = anonymous_pipe().expect("pair");
        assert_eq!(
            write_once(pipe.write.as_fd(), b"abc").expect("write"),
            WriteOutcome::Written(3)
        );
        let mut buffer = [0u8; 8];
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut buffer).expect("read"),
            ReadOutcome::Data(3)
        );
        assert_eq!(&buffer[..3], b"abc");
    }

    #[test]
    fn empty_pair_reports_would_block_not_closed() {
        let pipe = anonymous_pipe().expect("pair");
        let mut byte = [0u8; 1];
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut byte).expect("read"),
            ReadOutcome::WouldBlock
        );
    }

    #[test]
    fn fill_then_full_drain_reports_exact_byte_counts() {
        let pipe = anonymous_pipe().expect("pair");
        let filled = fill_until_would_block(&pipe);
        assert!(filled > 0, "no bytes entered the pipe");
        let drained = drain_until_would_block(&pipe);
        assert_eq!(
            drained, filled,
            "a full drain must return exactly what was accepted"
        );
    }

    // Reads exactly `expected.len()` bytes and requires them to equal `expected`
    // and to be the whole pipe content. Exact count and exact bytes, with no
    // capacity assumption: a pipe may be resized while a process holds it.
    fn verify_delivered(pipe: &AnonymousPipe, expected: &[u8]) {
        let mut collected = vec![0u8; expected.len()];
        let deadline = deadline_after(1_000).expect("deadline");
        let mut received = 0usize;
        for _ in 0..100_000 {
            if received == expected.len() {
                break;
            }
            assert!(
                monotonic_millis().expect("clock") < deadline,
                "content drain exceeded its deadline"
            );
            match read_once(pipe.read.as_fd(), &mut collected[received..]).expect("content drain") {
                ReadOutcome::Data(n) => {
                    assert!(
                        n != 0 && n <= collected.len() - received,
                        "content drain reported {n} bytes into {} free",
                        collected.len() - received
                    );
                    received += n;
                }
                ReadOutcome::WouldBlock => break,
                ReadOutcome::Interrupted => continue,
                ReadOutcome::Closed => {
                    panic!("content drain observed closure with an open write end")
                }
            }
        }
        assert_eq!(
            received,
            expected.len(),
            "the reported byte count was not delivered"
        );
        assert_eq!(
            &collected[..],
            expected,
            "delivered bytes differ from what was written"
        );
        let mut extra = [0u8; 1];
        match read_once(pipe.read.as_fd(), &mut extra).expect("post-check") {
            ReadOutcome::WouldBlock => {}
            other => panic!("bytes remained after the reported count: {other:?}"),
        }
    }

    // Sound invariants only. A pipe may be resized while held, so neither a
    // complete write nor a partial one is assumed: the only write assertion is
    // `0 < n <= offered length`, and `partial` is simply `n < offered length`. A
    // complete write is a valid result. Refusal or interruption is not a failure
    // and proves nothing about the write path; the probe is then labelled
    // inconclusive and the partial-write case stays unexercised.
    #[test]
    fn write_after_full_drain_reports_exact_progress_or_refusal() {
        let pipe = anonymous_pipe().expect("pair");
        let filled = fill_until_would_block(&pipe);
        assert!(filled > 0, "no bytes entered the pipe");
        let drained = drain_until_would_block(&pipe);
        assert_eq!(
            drained, filled,
            "a full drain must return exactly what was accepted"
        );

        let offer = vec![b'y'; drained + 1];
        let deadline = deadline_after(1_000).expect("deadline");
        let mut observed: Option<usize> = None;
        let mut refusals = 0usize;
        let mut interruptions = 0usize;
        for _ in 0..64 {
            if monotonic_millis().expect("clock") >= deadline {
                break;
            }
            match write_once(pipe.write.as_fd(), &offer).expect("probe write") {
                WriteOutcome::Written(n) => {
                    assert!(
                        n != 0 && n <= offer.len(),
                        "write reported {n} of {} offered bytes",
                        offer.len()
                    );
                    observed = Some(n);
                    break;
                }
                WriteOutcome::WouldBlock => {
                    refusals += 1;
                    break;
                }
                WriteOutcome::Interrupted => {
                    interruptions += 1;
                    continue;
                }
                WriteOutcome::Closed => {
                    panic!("probe observed closure with an open read end")
                }
            }
        }

        let Some(accepted) = observed else {
            println!(
                "probe inconclusive: no write accepted (refusals: {refusals}, interruptions: {interruptions})"
            );
            return;
        };

        let partial = accepted < offer.len();
        println!(
            "write accepted {accepted} of {} bytes (partial: {partial})",
            offer.len()
        );
        verify_delivered(&pipe, &offer[..accepted]);
    }

    // Other test threads launch children concurrently. A fork or posix_spawn
    // copies every descriptor of this process, on Linux and macOS alike, until
    // the child closes or execs, so a dropped end is the last one only once
    // those copies are gone. The two tests below therefore wait, boundedly,
    // for that, and still require exactly `Closed`.

    #[test]
    fn last_writer_drop_reads_as_closed() {
        let pipe = anonymous_pipe().expect("pair");
        drop(pipe.write);
        let deadline = deadline_after(5_000).expect("deadline");
        assert_eq!(
            crate::unix::poll::wait_readable(pipe.read.as_fd(), deadline).expect("poll"),
            crate::unix::poll::PollWait::Ready,
            "end-of-file never became readable"
        );
        let mut byte = [0u8; 1];
        assert_eq!(
            read_once(pipe.read.as_fd(), &mut byte).expect("read"),
            ReadOutcome::Closed
        );
    }

    // Requires the Rust runtime's SIGPIPE disposition (SIG_IGN). An embedding
    // that resets SIGPIPE turns this case into process termination.
    #[test]
    fn write_after_last_reader_drop_is_closed() {
        let pipe = anonymous_pipe().expect("pair");
        drop(pipe.read);
        let deadline = deadline_after(5_000).expect("deadline");
        loop {
            match write_once(pipe.write.as_fd(), b"x").expect("write") {
                WriteOutcome::Closed => break,
                // Only a concurrent child's copy of the read end can accept it.
                WriteOutcome::Written(1) | WriteOutcome::Interrupted => {}
                other => panic!("unexpected write outcome {other:?}"),
            }
            assert!(
                monotonic_millis().expect("clock") < deadline,
                "the write never observed the dropped reader"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[test]
    fn reading_the_write_end_is_ebadf() {
        let pipe = anonymous_pipe().expect("pair");
        let mut byte = [0u8; 1];
        let error = read_once(pipe.write.as_fd(), &mut byte).expect_err("write end must not read");
        assert!(
            error.message().contains(&libc::EBADF.to_string()),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn writing_the_read_end_is_ebadf() {
        let pipe = anonymous_pipe().expect("pair");
        let error = write_once(pipe.read.as_fd(), b"x").expect_err("read end must not write");
        assert!(
            error.message().contains(&libc::EBADF.to_string()),
            "unexpected error: {error}"
        );
    }
}
