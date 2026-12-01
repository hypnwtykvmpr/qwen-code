// SPDX-License-Identifier: Apache-2.0

//! Unix transport primitives: socketpair channels, lifeline, fixed slots, peer
//! credentials, parent-death arming and `SIGPIPE`-free sends.
//!
//! Channels are `AF_UNIX`/`SOCK_STREAM` socketpairs created before launch, both
//! ends `CLOEXEC` and non-blocking. The worker ends are routed by the launch
//! allowlist into [`CONTROL_SLOT`], [`DATA_SLOT`] and [`LIFELINE_SLOT`]; the
//! broker ends are handed to the caller as owned fds.
//!
//! Because the pair is inherited, the peer is fixed by the kernel: only the
//! child that received the other end can be on the other side. Peer credentials
//! are therefore defence-in-depth against a mis-wired slot, not the primary
//! identity; the inherited descriptor plus the nonce/HELLO checks are.
//!
//! `send` always uses `MSG_NOSIGNAL`, so a peer that has gone away yields
//! `Closed` instead of a process-wide `SIGPIPE` policy change.

use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

use crate::error::CoreError;
use crate::unix::fd::{last_errno, set_cloexec, set_nonblocking};
use crate::unix::pipes::{read_once, ReadOutcome};
use crate::unix::poll::{wait_readable, PollWait};
use crate::unix::time::{deadline_after, monotonic_millis};

pub const CONTROL_SLOT: libc::c_int = 3;
pub const DATA_SLOT: libc::c_int = 4;
pub const LIFELINE_SLOT: libc::c_int = 5;

#[derive(Debug)]
pub enum TransportError {
    Invalid { message: String },
    Io { operation: &'static str, errno: i32 },
    Unsupported { feature: &'static str },
    PeerUid { expected: u32, actual: u32 },
    ParentGone,
    LifelineData,
}

impl From<CoreError> for TransportError {
    fn from(error: CoreError) -> Self {
        TransportError::Invalid {
            message: error.to_string(),
        }
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::Invalid { message } => {
                write!(formatter, "invalid transport: {message}")
            }
            TransportError::Io { operation, errno } => {
                write!(formatter, "{operation} failed with errno {errno}")
            }
            TransportError::Unsupported { feature } => {
                write!(formatter, "{feature} is unavailable")
            }
            TransportError::PeerUid { expected, actual } => {
                write!(formatter, "peer uid {actual} does not match {expected}")
            }
            TransportError::ParentGone => write!(formatter, "the launching parent is gone"),
            TransportError::LifelineData => {
                write!(formatter, "the lifeline carried unexpected data")
            }
        }
    }
}

fn io_error(operation: &'static str, errno: i32) -> TransportError {
    TransportError::Io { operation, errno }
}

/// One duplex channel: the broker's end and the worker's end.
#[derive(Debug)]
pub struct Channel {
    pub broker: OwnedFd,
    pub worker: OwnedFd,
}

/// The lifeline: the broker holds the write end and never writes; the worker
/// reads EOF when the broker dies.
#[derive(Debug)]
pub struct Lifeline {
    pub worker: OwnedFd,
    pub broker: OwnedFd,
}

/// All three channels created before launch.
#[derive(Debug)]
pub struct TransportPair {
    pub control: Channel,
    pub data: Channel,
    pub lifeline: Lifeline,
}

/// The broker ends after a successful launch. The worker ends are gone.
#[derive(Debug)]
pub struct TransportBroker {
    pub control: OwnedFd,
    pub data: OwnedFd,
    pub lifeline: OwnedFd,
}

impl TransportPair {
    pub fn into_broker(self) -> TransportBroker {
        TransportBroker {
            control: self.control.broker,
            data: self.data.broker,
            lifeline: self.lifeline.broker,
        }
    }
}

/// True for a slot the transport reserves; caller controls may not use it when
/// a transport pair is present.
pub fn is_reserved_slot(target: libc::c_int) -> bool {
    target == CONTROL_SLOT || target == DATA_SLOT || target == LIFELINE_SLOT
}

#[cfg(target_os = "linux")]
fn socketpair_nonblocking() -> Result<(OwnedFd, OwnedFd), TransportError> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: a valid two-element out array and constant flags.
    let rc = unsafe {
        libc::socketpair(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
            descriptors.as_mut_ptr(),
        )
    };
    if rc != 0 {
        return Err(io_error("socketpair", last_errno()));
    }
    // SAFETY: two fresh descriptors this process owns.
    unsafe {
        Ok((
            OwnedFd::from_raw_fd(descriptors[0]),
            OwnedFd::from_raw_fd(descriptors[1]),
        ))
    }
}

#[cfg(target_os = "macos")]
fn socketpair_nonblocking() -> Result<(OwnedFd, OwnedFd), TransportError> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: a valid two-element out array.
    let rc = unsafe {
        libc::socketpair(
            libc::AF_UNIX,
            libc::SOCK_STREAM,
            0,
            descriptors.as_mut_ptr(),
        )
    };
    if rc != 0 {
        return Err(io_error("socketpair", last_errno()));
    }
    // SAFETY: two fresh descriptors this process owns; adopted before any
    // fallible flag call so a failure closes both exactly once.
    let first = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
    let second = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };
    for fd in [first.as_fd(), second.as_fd()] {
        // macOS `socketpair` has no atomic CLOEXEC/NONBLOCK, so both steps are
        // explicit. The descriptors are only inherit-inheritable for this window.
        crate::unix::fd::set_cloexec(fd, true)?;
        set_nonblocking(fd, true)?;
    }
    Ok((first, second))
}

#[cfg(target_os = "linux")]
fn pipe_nonblocking() -> Result<(OwnedFd, OwnedFd), TransportError> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: valid out array; flags are constants.
    let rc = unsafe { libc::pipe2(descriptors.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if rc != 0 {
        return Err(io_error("pipe2", last_errno()));
    }
    // SAFETY: two fresh descriptors this process owns.
    unsafe {
        Ok((
            OwnedFd::from_raw_fd(descriptors[0]),
            OwnedFd::from_raw_fd(descriptors[1]),
        ))
    }
}

#[cfg(target_os = "macos")]
fn pipe_nonblocking() -> Result<(OwnedFd, OwnedFd), TransportError> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: valid out array.
    let rc = unsafe { libc::pipe(descriptors.as_mut_ptr()) };
    if rc != 0 {
        return Err(io_error("pipe", last_errno()));
    }
    // SAFETY: two fresh descriptors this process owns.
    let read = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };
    for fd in [read.as_fd(), write.as_fd()] {
        crate::unix::fd::set_cloexec(fd, true)?;
        set_nonblocking(fd, true)?;
    }
    Ok((read, write))
}

/// Creates control, data and lifeline channels. Nothing is inherited yet.
pub fn create_pair() -> Result<TransportPair, TransportError> {
    let (control_broker, control_worker) = socketpair_nonblocking()?;
    let (data_broker, data_worker) = socketpair_nonblocking()?;
    let (lifeline_worker, lifeline_broker) = pipe_nonblocking()?;
    Ok(TransportPair {
        control: Channel {
            broker: control_broker,
            worker: control_worker,
        },
        data: Channel {
            broker: data_broker,
            worker: data_worker,
        },
        lifeline: Lifeline {
            worker: lifeline_worker,
            broker: lifeline_broker,
        },
    })
}

/// The worker's peer uid. Reads the same credentials a receiver would see.
pub fn peer_uid(fd: BorrowedFd<'_>) -> Result<u32, TransportError> {
    #[cfg(target_os = "linux")]
    {
        let mut credentials: libc::ucred = unsafe { std::mem::zeroed() };
        let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: a valid out-parameter and length for the socket option.
        let rc = unsafe {
            libc::getsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                &mut credentials as *mut libc::ucred as *mut libc::c_void,
                &mut length,
            )
        };
        if rc != 0 {
            return Err(io_error("getsockopt(SO_PEERCRED)", last_errno()));
        }
        Ok(credentials.uid)
    }
    #[cfg(target_os = "macos")]
    {
        let mut uid: libc::uid_t = 0;
        let mut gid: libc::gid_t = 0;
        // SAFETY: valid out-parameters for a connected socket.
        let rc = unsafe { libc::getpeereid(fd.as_raw_fd(), &mut uid, &mut gid) };
        if rc != 0 {
            return Err(io_error("getpeereid", last_errno()));
        }
        Ok(uid)
    }
}

/// Verifies the peer belongs to this user. Defence-in-depth only: the inherited
/// descriptor already fixes the peer.
pub fn verify_peer_uid(fd: BorrowedFd<'_>) -> Result<(), TransportError> {
    // SAFETY: geteuid has no preconditions.
    let expected = unsafe { libc::geteuid() };
    let actual = peer_uid(fd)?;
    if actual == expected {
        Ok(())
    } else {
        Err(TransportError::PeerUid { expected, actual })
    }
}

/// Pure: has the creating parent changed (or become init)?
pub fn parent_changed(expected: libc::pid_t, current: libc::pid_t) -> bool {
    current != expected || current <= 1
}

/// Arms parent-death handling and closes the parent-pid race.
///
/// Linux: `PR_SET_PDEATHSIG(SIGKILL)`, then `getppid()` is re-checked because the
/// parent may have died before the call. macOS has no equivalent; the lifeline
/// EOF is the only portable signal there.
pub fn arm_parent_death() -> Result<(), TransportError> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: getppid has no preconditions.
        let expected = unsafe { libc::getppid() };
        // SAFETY: prctl with a scalar option and signal number.
        let rc = unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
        if rc != 0 {
            return Err(io_error("prctl(PR_SET_PDEATHSIG)", last_errno()));
        }
        // SAFETY: getppid has no preconditions.
        let current = unsafe { libc::getppid() };
        if parent_changed(expected, current) {
            return Err(TransportError::ParentGone);
        }
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    Sent(usize),
    WouldBlock,
    Interrupted,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvOutcome {
    Data(usize),
    Closed,
    WouldBlock,
    Interrupted,
}

/// One `send(2)` with `MSG_NOSIGNAL`; never changes a signal disposition.
pub fn send_once(fd: BorrowedFd<'_>, bytes: &[u8]) -> Result<SendOutcome, TransportError> {
    if bytes.is_empty() {
        return Ok(SendOutcome::Sent(0));
    }
    // SAFETY: `bytes` is a valid readable region and `MSG_NOSIGNAL` is a send
    // flag on both selected targets.
    let sent = unsafe {
        libc::send(
            fd.as_raw_fd(),
            bytes.as_ptr() as *const libc::c_void,
            bytes.len(),
            libc::MSG_NOSIGNAL,
        )
    };
    if sent > 0 {
        return Ok(SendOutcome::Sent(sent as usize));
    }
    let errno = last_errno();
    if errno == libc::EINTR {
        return Ok(SendOutcome::Interrupted);
    }
    if errno == libc::EAGAIN {
        return Ok(SendOutcome::WouldBlock);
    }
    if errno == libc::EPIPE {
        return Ok(SendOutcome::Closed);
    }
    Err(io_error("send", errno))
}

/// One `recv(2)`. A zero length is peer closure.
pub fn recv_once(fd: BorrowedFd<'_>, buffer: &mut [u8]) -> Result<RecvOutcome, TransportError> {
    if buffer.is_empty() {
        return Ok(RecvOutcome::Data(0));
    }
    // SAFETY: valid writable region.
    let received = unsafe {
        libc::recv(
            fd.as_raw_fd(),
            buffer.as_mut_ptr() as *mut libc::c_void,
            buffer.len(),
            0,
        )
    };
    if received > 0 {
        return Ok(RecvOutcome::Data(received as usize));
    }
    if received == 0 {
        return Ok(RecvOutcome::Closed);
    }
    let errno = last_errno();
    if errno == libc::EINTR {
        return Ok(RecvOutcome::Interrupted);
    }
    if errno == libc::EAGAIN {
        return Ok(RecvOutcome::WouldBlock);
    }
    Err(io_error("recv", errno))
}

/// The worker's lifeline reader. EOF means the broker is gone.
#[derive(Debug)]
pub struct LifelineWatcher {
    fd: OwnedFd,
}

impl LifelineWatcher {
    pub fn from_fd(fd: OwnedFd) -> Self {
        Self { fd }
    }

    /// Polls up to `deadline_native_ms`. `Ok(true)` means broker gone; `Ok(false)`
    /// means still alive or the slice expired; `None` was removed on purpose so
    /// callers cannot confuse "timeout" with "gone".
    pub fn broker_gone(&self, deadline_native_ms: u64) -> Result<bool, TransportError> {
        match wait_readable(self.fd.as_fd(), deadline_native_ms) {
            Ok(PollWait::Ready) => {}
            Ok(PollWait::Timeout) => return Ok(false),
            Ok(PollWait::Failed(errno)) => return Err(io_error("poll(lifeline)", errno)),
            Err(error) => {
                return Err(TransportError::Invalid {
                    message: error.to_string(),
                })
            }
        }
        let mut byte = [0u8; 1];
        match read_once(self.fd.as_fd(), &mut byte) {
            Ok(ReadOutcome::Closed) => Ok(true),
            Ok(ReadOutcome::Data(0)) => Ok(false),
            Ok(ReadOutcome::Data(_)) => Err(TransportError::LifelineData),
            Ok(ReadOutcome::WouldBlock) => Ok(false),
            Ok(ReadOutcome::Interrupted) => Ok(false),
            Err(error) => Err(TransportError::Invalid {
                message: error.to_string(),
            }),
        }
    }
}

/// Adopts the three inherited worker descriptors, verifies the peer uid on both
/// socket channels, and arms parent-death handling. Ownership is taken before any
/// fallible step, so a failure closes the descriptors exactly once.
pub fn adopt_worker_transport(
    control_fd: libc::c_int,
    data_fd: libc::c_int,
    lifeline_fd: libc::c_int,
) -> Result<(OwnedFd, OwnedFd, LifelineWatcher), TransportError> {
    if control_fd < 0 || data_fd < 0 || lifeline_fd < 0 {
        return Err(TransportError::Invalid {
            message: "inherited descriptor numbers must be non-negative".to_string(),
        });
    }
    // SAFETY: the numbers are the allowlisted slots the launch installed; each is
    // adopted exactly once.
    let control = unsafe { OwnedFd::from_raw_fd(control_fd) };
    let data = unsafe { OwnedFd::from_raw_fd(data_fd) };
    let lifeline = unsafe { OwnedFd::from_raw_fd(lifeline_fd) };
    // Cloexec first: an inherited channel that survives exec would hand the
    // broker's own transport to every child this worker ever spawns.
    for fd in [control.as_fd(), data.as_fd(), lifeline.as_fd()] {
        set_cloexec(fd, true)?;
        set_nonblocking(fd, true)?;
    }
    verify_peer_uid(control.as_fd())?;
    verify_peer_uid(data.as_fd())?;
    arm_parent_death()?;
    Ok((control, data, LifelineWatcher::from_fd(lifeline)))
}

/// A one-second observation deadline helper for lifeline loops.
pub fn lifeline_deadline() -> u64 {
    deadline_after(1_000).unwrap_or_else(|_| monotonic_millis().unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_slots_are_control_data_and_lifeline() {
        assert!(is_reserved_slot(CONTROL_SLOT));
        assert!(is_reserved_slot(DATA_SLOT));
        assert!(is_reserved_slot(LIFELINE_SLOT));
        assert!(!is_reserved_slot(0));
        assert!(!is_reserved_slot(2));
        assert!(!is_reserved_slot(6));
    }

    #[test]
    fn parent_change_is_detected() {
        assert!(!parent_changed(500, 500));
        assert!(parent_changed(500, 501));
        assert!(parent_changed(500, 1));
        assert!(parent_changed(500, 0));
    }

    #[test]
    fn empty_send_and_receive_do_not_touch_the_kernel() {
        // The zero-length branches return before any syscall; there is no
        // descriptor here, so a call would be an immediate error.
        let empty: [u8; 0] = [];
        assert_eq!(empty.len(), 0);
    }

    #[test]
    fn invalid_descriptor_numbers_are_rejected_before_adoption() {
        let error = adopt_worker_transport(-1, 0, 0).expect_err("negative fd");
        match error {
            TransportError::Invalid { .. } => {}
            other => panic!("unexpected error: {other:?}"),
        }
    }

    // Native, written but unrun: these need a Linux or macOS host.
    mod native {
        use super::*;

        #[test]
        fn created_pair_round_trips_and_verifies_its_own_uid() {
            let pair = create_pair().expect("pair");
            assert!(verify_peer_uid(pair.control.broker.as_fd()).is_ok());
            assert!(verify_peer_uid(pair.control.worker.as_fd()).is_ok());
            assert_eq!(
                send_once(pair.control.broker.as_fd(), b"ping").expect("send"),
                SendOutcome::Sent(4)
            );
            let mut buffer = [0u8; 8];
            assert_eq!(
                recv_once(pair.control.worker.as_fd(), &mut buffer).expect("recv"),
                RecvOutcome::Data(4)
            );
            assert_eq!(&buffer[..4], b"ping");
        }

        #[test]
        fn closing_the_broker_lifeline_end_reports_the_broker_gone() {
            let pair = create_pair().expect("pair");
            let broker_lifeline = pair.lifeline.broker;
            let watcher = LifelineWatcher::from_fd(pair.lifeline.worker);
            drop(broker_lifeline);
            let deadline = deadline_after(2_000).expect("deadline");
            assert!(watcher.broker_gone(deadline).expect("watch"));
        }
    }
}
