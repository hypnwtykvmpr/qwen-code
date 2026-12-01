// SPDX-License-Identifier: Apache-2.0

//! Descriptor flag helpers for the Unix foundation.
//!
//! Ownership stays with `std::os::fd::OwnedFd`. This module deliberately offers
//! no raw ownership constructor and no manual close: POSIX leaves the descriptor
//! state unspecified after an interrupted `close(2)`, so retrying or doubling it
//! is not safe.
//!
//! macOS boundary: `pipe`/`socketpair` followed by `fcntl` is not atomic with a
//! concurrent fork/exec in another thread; Linux `pipe2` and `SOCK_CLOEXEC` are.
//! These helpers are safe for descriptors this process fully owns. Handoff to a
//! child must use spawn-time actions (`POSIX_SPAWN_CLOEXEC_DEFAULT`,
//! `posix_spawn_file_actions_addinherit_np`) or a serialized launch.
//!
//! The module is compiled only for Linux and macOS by root's supported-target
//! cfg, so every helper below is written for a target that has a real errno
//! accessor. There is no fabricated-errno fallback: an unsupported target keeps
//! the truthful `unsupported` surface instead of a silent zero.

use std::os::fd::{AsRawFd, BorrowedFd};

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED};

/// Returns the calling thread's current errno value.
#[cfg(target_os = "linux")]
pub(crate) fn last_errno() -> i32 {
    // SAFETY: libc thread-local errno accessor.
    unsafe { *libc::__errno_location() }
}

/// Returns the calling thread's current errno value.
#[cfg(target_os = "macos")]
pub(crate) fn last_errno() -> i32 {
    // SAFETY: libc thread-local errno accessor.
    unsafe { *libc::__error() }
}

fn failed(operation: &str) -> CoreError {
    CoreError::new(
        HANDLE_OPERATION_FAILED,
        format!("{operation} failed with errno {}", last_errno()),
    )
}

fn fcntl(fd: BorrowedFd<'_>, command: libc::c_int, argument: libc::c_int) -> Result<libc::c_int> {
    loop {
        // SAFETY: `fd` is a live borrowed descriptor and the variadic argument
        // matches the command used here (F_GETFD/F_SETFD/F_GETFL/F_SETFL).
        let result = unsafe { libc::fcntl(fd.as_raw_fd(), command, argument) };
        if result >= 0 {
            return Ok(result);
        }
        if last_errno() == libc::EINTR {
            continue;
        }
        return Err(failed("fcntl"));
    }
}

/// True when FD_CLOEXEC is set on `fd`.
pub(crate) fn cloexec(fd: BorrowedFd<'_>) -> Result<bool> {
    let flags = fcntl(fd, libc::F_GETFD, 0)?;
    Ok(flags & libc::FD_CLOEXEC != 0)
}

/// Sets or clears FD_CLOEXEC on `fd`.
pub(crate) fn set_cloexec(fd: BorrowedFd<'_>, enabled: bool) -> Result<()> {
    let current = fcntl(fd, libc::F_GETFD, 0)?;
    let next = if enabled {
        current | libc::FD_CLOEXEC
    } else {
        current & !libc::FD_CLOEXEC
    };
    fcntl(fd, libc::F_SETFD, next)?;
    Ok(())
}

/// Sets or clears O_NONBLOCK on `fd`.
pub(crate) fn set_nonblocking(fd: BorrowedFd<'_>, enabled: bool) -> Result<()> {
    let current = fcntl(fd, libc::F_GETFL, 0)?;
    let next = if enabled {
        current | libc::O_NONBLOCK
    } else {
        current & !libc::O_NONBLOCK
    };
    fcntl(fd, libc::F_SETFL, next)?;
    Ok(())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use std::os::fd::{AsFd, FromRawFd, OwnedFd};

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
    fn cloexec_is_reported_and_round_trips() {
        let (read, _write) = pipe();
        assert!(!cloexec(read.as_fd()).expect("read flags"));
        set_cloexec(read.as_fd(), true).expect("set cloexec");
        assert!(cloexec(read.as_fd()).expect("read flags"));
        set_cloexec(read.as_fd(), false).expect("clear cloexec");
        assert!(!cloexec(read.as_fd()).expect("read flags"));
    }

    #[test]
    fn nonblocking_empty_pipe_returns_eagain() {
        let (read, _write) = pipe();
        set_nonblocking(read.as_fd(), true).expect("nonblocking");
        let mut byte = 0u8;
        // SAFETY: one-byte buffer over a live pipe read end.
        let rc = unsafe {
            libc::read(
                read.as_raw_fd(),
                &mut byte as *mut u8 as *mut libc::c_void,
                1,
            )
        };
        assert_eq!(rc, -1, "an empty nonblocking pipe must not return data");
        assert_eq!(last_errno(), libc::EAGAIN);
    }
}
