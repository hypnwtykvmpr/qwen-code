// SPDX-License-Identifier: Apache-2.0

//! Exit observation for one launched child (slice 4).
//!
//! The handle owns exactly one child. It never calls `waitpid(-1)` and never
//! calls `wait`, so it cannot steal another subsystem's child. Observation is
//! bounded by an absolute deadline from `unix::time`, and `Pending` means only
//! "no exit was observed within the bound", never "still running" and never "no
//! effect".
//!
//! The raw exit is an exact union: exited with a code, or killed by a signal
//! with a core-dump flag. It is never folded into `128 + signal`. Stopped and
//! continued statuses cannot be produced with the flags this module passes, so
//! they are decode errors rather than facts.
//!
//! Identity across pid reuse: the pidfd is opened by the launch path immediately
//! after `posix_spawn` returns and travels in `Launched`, so no other code can
//! reap the child before identity exists. On Linux the fresh pidfd is used for
//! both readiness (`poll(POLLIN)`) and the reap (`waitid(P_PIDFD, ...)`), so the
//! reap cannot be answered by a reused pid. `waitpid(pid)` is used only when no
//! pidfd is held. macOS registers `EVFILT_PROC`/`NOTE_EXIT` on a kqueue with a
//! zero timeout (registration never waits for the exit), inspects `EV_ERROR`,
//! and falls back to bounded `WNOHANG` polling. On both platforms the reap is
//! only ever performed by `observe` or `Drop`, never by handle construction, so
//! a handle exposes the same unreaped child on every target.
//!
//! `Drop` never blocks. It reuses the same non-blocking reap step so its record
//! is truthful against an external reaper: a claimable exit is recorded as a
//! fact, an unclaimable one as retained native ownership, and an already reaped
//! child as nothing. `take_unobserved_exits` returns the records together with a
//! saturating overflow count, so a full record never hides ownership silently.
//!
//! No SIGCHLD handler is installed and no signal disposition is changed.
//!
//! Separate facts stay separate: an observed exit says nothing about output EOF,
//! about a terminal decision, or about cleanup.

use std::fmt;
#[cfg(target_os = "linux")]
use std::os::fd::AsFd;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Mutex;

use crate::error::CoreError;
use crate::unix::fd::last_errno;
use crate::unix::launch::{Launched, ProcessGroup};
#[cfg(target_os = "linux")]
use crate::unix::poll::{wait_readable, PollWait};
use crate::unix::time::monotonic_millis;

/// Raw exit fact. A signal death is not an exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitFact {
    /// Normal exit. `code` is the exit status, so it is always `0..=255`.
    Exited { code: i32 },
    /// Killed by a signal, with the core-dump bit reported separately.
    Signaled { signal: i32, core_dumped: bool },
}

/// The POSIX name of a terminating signal, taken from this target's own constants.
///
/// Linux and macOS number several signals differently (SIGBUS, SIGUSR1, the
/// realtime range), so the table is never written with literal numbers. A number
/// with no name here becomes `SIG<n>`.
pub fn signal_name(signal: i32) -> String {
    let mut names: Vec<(&'static str, i32)> = vec![
        ("SIGHUP", libc::SIGHUP),
        ("SIGINT", libc::SIGINT),
        ("SIGQUIT", libc::SIGQUIT),
        ("SIGILL", libc::SIGILL),
        ("SIGTRAP", libc::SIGTRAP),
        ("SIGABRT", libc::SIGABRT),
        ("SIGBUS", libc::SIGBUS),
        ("SIGFPE", libc::SIGFPE),
        ("SIGKILL", libc::SIGKILL),
        ("SIGUSR1", libc::SIGUSR1),
        ("SIGSEGV", libc::SIGSEGV),
        ("SIGUSR2", libc::SIGUSR2),
        ("SIGPIPE", libc::SIGPIPE),
        ("SIGALRM", libc::SIGALRM),
        ("SIGTERM", libc::SIGTERM),
        ("SIGCHLD", libc::SIGCHLD),
        ("SIGCONT", libc::SIGCONT),
        ("SIGSTOP", libc::SIGSTOP),
        ("SIGTSTP", libc::SIGTSTP),
        ("SIGTTIN", libc::SIGTTIN),
        ("SIGTTOU", libc::SIGTTOU),
        ("SIGURG", libc::SIGURG),
        ("SIGXCPU", libc::SIGXCPU),
        ("SIGXFSZ", libc::SIGXFSZ),
        ("SIGVTALRM", libc::SIGVTALRM),
        ("SIGPROF", libc::SIGPROF),
        ("SIGWINCH", libc::SIGWINCH),
        ("SIGIO", libc::SIGIO),
        ("SIGSYS", libc::SIGSYS),
    ];
    #[cfg(target_os = "linux")]
    {
        names.push(("SIGSTKFLT", libc::SIGSTKFLT));
        names.push(("SIGPWR", libc::SIGPWR));
    }
    #[cfg(target_os = "macos")]
    {
        names.push(("SIGEMT", libc::SIGEMT));
        names.push(("SIGINFO", libc::SIGINFO));
    }
    for (name, number) in names {
        if number == signal {
            return name.to_string();
        }
    }
    format!("SIG{signal}")
}

/// What one observation call established.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observed {
    /// This call reaped the child and owns the fact.
    Exited(ExitFact),
    /// The deadline passed without an exit. Not evidence about the process.
    Pending,
    /// Another reaper took the child (`ECHILD`), so the exit is unknown.
    ReapedElsewhere,
}

/// A status this module refuses to turn into an `ExitFact`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    StoppedWithoutWuntraced,
    ContinuedWithoutWcontinued,
    UnknownStatus,
}

#[derive(Debug)]
pub enum ObserveError {
    AlreadyReaped,
    Decode(DecodeError),
    Clock(CoreError),
    Poll {
        errno: i32,
    },
    Wait {
        errno: i32,
    },
    Kqueue {
        errno: i32,
    },
    UnexpectedPid {
        expected: libc::pid_t,
        actual: libc::pid_t,
    },
}

impl fmt::Display for ObserveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ObserveError::AlreadyReaped => write!(formatter, "child was already reaped"),
            ObserveError::Decode(error) => write!(formatter, "undecodable wait status: {error:?}"),
            ObserveError::Clock(error) => write!(formatter, "clock failed: {error}"),
            ObserveError::Poll { errno } => write!(formatter, "poll failed with errno {errno}"),
            ObserveError::Wait { errno } => write!(formatter, "wait failed with errno {errno}"),
            ObserveError::Kqueue { errno } => write!(formatter, "kevent failed with errno {errno}"),
            ObserveError::UnexpectedPid { expected, actual } => {
                write!(formatter, "wait reported pid {actual}, expected {expected}")
            }
        }
    }
}

/// What a handle dropped before observation leaves behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnobservedExit {
    /// The child was still ours and unclaimed at drop time.
    Retained { pid: libc::pid_t },
    /// `Drop` claimed the exit, so the fact is preserved rather than lost.
    Exited { pid: libc::pid_t, fact: ExitFact },
    /// `Drop` claimed a status the decoder rejects.
    Undecodable { pid: libc::pid_t },
}

/// Records plus a saturating count of records that no longer fit.
#[derive(Debug, Default)]
pub(crate) struct UnobservedExits {
    pub records: Vec<UnobservedExit>,
    pub overflowed: usize,
}

struct UnobservedBook {
    records: Vec<UnobservedExit>,
    overflowed: usize,
}

static UNOBSERVED: Mutex<UnobservedBook> = Mutex::new(UnobservedBook {
    records: Vec::new(),
    overflowed: 0,
});
const MAX_UNOBSERVED: usize = 64;

/// Drains the record. Overflow is reported, never hidden.
pub(crate) fn take_unobserved_exits() -> UnobservedExits {
    match UNOBSERVED.lock() {
        Ok(mut book) => UnobservedExits {
            records: std::mem::take(&mut book.records),
            overflowed: std::mem::take(&mut book.overflowed),
        },
        Err(poisoned) => {
            let mut book = poisoned.into_inner();
            UnobservedExits {
                records: std::mem::take(&mut book.records),
                overflowed: std::mem::take(&mut book.overflowed),
            }
        }
    }
}

fn record_into(book: &mut UnobservedBook, record: UnobservedExit) {
    if book.records.len() < MAX_UNOBSERVED {
        book.records.push(record);
    } else {
        book.overflowed = book.overflowed.saturating_add(1);
    }
}

fn record_unobserved(record: UnobservedExit) {
    match UNOBSERVED.lock() {
        Ok(mut book) => record_into(&mut book, record),
        Err(poisoned) => {
            let mut book = poisoned.into_inner();
            record_into(&mut book, record);
        }
    }
}

/// How much identity the launch path could establish for the child. A weaker
/// identity never means lost ownership: the child exists and is this process's.
#[derive(Debug)]
pub enum Identity {
    /// The launch owns a pidfd; readiness and reap both use it.
    Pidfd(OwnedFd),
    /// No pidfd: the unreaped child is the identity (macOS, or kernel < 5.3).
    ZombieFallback,
    /// A pidfd was attempted and failed with an errno that is not one of the
    /// documented fallbacks. Ownership is retained with a visibly weaker
    /// identity and the errno is preserved.
    Degraded { errno: i32 },
}

impl Identity {
    pub(crate) fn degraded_errno(&self) -> Option<i32> {
        match self {
            Identity::Degraded { errno } => Some(*errno),
            _ => None,
        }
    }
}

/// Whether a `pidfd_open` errno is a documented fallback or a degradation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PidfdFailure {
    Fallback,
    Degraded,
}

/// Only `ENOSYS`, `EINVAL` and `EPERM` are documented fallbacks. Every other
/// errno degrades identity explicitly instead of being swallowed.
pub(crate) fn classify_pidfd_failure(errno: i32) -> PidfdFailure {
    match errno {
        libc::ENOSYS | libc::EINVAL | libc::EPERM => PidfdFailure::Fallback,
        _ => PidfdFailure::Degraded,
    }
}

/// Identity for a freshly spawned child. It never fails: once `posix_spawn`
/// succeeds, ownership is retained no matter what the pidfd attempt did.
pub(crate) fn launch_identity(pid: libc::pid_t) -> Identity {
    #[cfg(target_os = "linux")]
    {
        match pidfd_open_raw(pid) {
            Ok(fd) => Identity::Pidfd(fd),
            Err(errno) => match classify_pidfd_failure(errno) {
                PidfdFailure::Fallback => Identity::ZombieFallback,
                PidfdFailure::Degraded => Identity::Degraded { errno },
            },
        }
    }
    #[cfg(target_os = "macos")]
    {
        let _ = pid;
        Identity::ZombieFallback
    }
}

/// One child owned by this process. `Drop` never blocks.
pub struct ChildHandle {
    pid: libc::pid_t,
    #[cfg(target_os = "linux")]
    pidfd: Option<OwnedFd>,
    #[cfg(target_os = "macos")]
    queue: Option<OwnedFd>,
    reaped: bool,
    reaped_elsewhere: bool,
    /// Set when waitid(P_PIDFD) is unavailable (kernel 5.3): readiness still
    /// uses the pidfd, and the reap falls back to waitpid(pid).
    pidfd_reap_unsupported: bool,
    /// macOS: the kqueue already delivered `NOTE_EXIT`, so a later wait must not
    /// block on a queue whose only event was consumed.
    #[cfg(target_os = "macos")]
    exit_noted: bool,
    /// macOS: a `NOTE_FORK` was delivered and not yet read by the caller, so a
    /// descendant this child created still needs to be attributed.
    #[cfg(target_os = "macos")]
    fork_noted: bool,
    /// The errno from a degraded pidfd attempt, preserved for the caller and
    /// cleanup.
    degraded: Option<i32>,
    /// The process group this launch created, when SETPGROUP was requested.
    group: Option<ProcessGroup>,
}

impl ChildHandle {
    /// Adopts a launched child. The identity chosen by the launch path is moved
    /// in, so a weaker identity is visible rather than lost.
    pub fn from_launched(launched: Launched) -> Self {
        let Launched {
            pid,
            identity,
            group,
            ..
        } = launched;
        let degraded = identity.degraded_errno();

        #[cfg(target_os = "linux")]
        let pidfd = match identity {
            Identity::Pidfd(pidfd) => Some(pidfd),
            Identity::ZombieFallback | Identity::Degraded { .. } => None,
        };

        #[cfg(target_os = "linux")]
        {
            Self {
                pid,
                pidfd,
                reaped: false,
                reaped_elsewhere: false,
                pidfd_reap_unsupported: false,
                degraded,
                group,
            }
        }
        #[cfg(target_os = "macos")]
        {
            let _ = identity;
            // Registration only arms readiness. The exit, if already delivered,
            // is claimed by the first reap in `observe` or `Drop`, exactly as on
            // Linux; a missing registration (`ESRCH`: already a zombie) or an
            // unavailable kqueue falls back to bounded polling.
            let (queue, exit_noted) = match register_process_exit(pid) {
                Registration::Queue { queue, exited } => (Some(queue), exited),
                Registration::Missing | Registration::Unavailable => (None, false),
            };
            Self {
                pid,
                queue,
                exit_noted,
                fork_noted: false,
                reaped: false,
                reaped_elsewhere: false,
                pidfd_reap_unsupported: false,
                degraded,
                group,
            }
        }
    }

    /// Test-only constructor with no kernel identity. Production always adopts a
    /// child through [`ChildHandle::from_launched`].
    #[cfg(test)]
    pub(crate) fn new(pid: libc::pid_t) -> Self {
        Self {
            pid,
            #[cfg(target_os = "linux")]
            pidfd: None,
            #[cfg(target_os = "macos")]
            queue: None,
            #[cfg(target_os = "macos")]
            exit_noted: false,
            #[cfg(target_os = "macos")]
            fork_noted: false,
            reaped: false,
            reaped_elsewhere: false,
            pidfd_reap_unsupported: false,
            degraded: None,
            group: None,
        }
    }

    pub(crate) fn pid(&self) -> libc::pid_t {
        self.pid
    }

    /// The process group this launch created, if any. The token cannot be minted
    /// by callers.
    pub(crate) fn group(&self) -> Option<&ProcessGroup> {
        self.group.as_ref()
    }

    /// True once this handle can no longer pin the pid/group: it was reaped here
    /// or elsewhere.
    pub(crate) fn leader_settled(&self) -> bool {
        self.reaped || self.reaped_elsewhere
    }

    /// The errno from a degraded pidfd attempt, if the launch could not
    /// establish the preferred identity.
    pub(crate) fn degraded_identity(&self) -> Option<i32> {
        self.degraded
    }

    pub(crate) fn is_reaped(&self) -> bool {
        self.reaped
    }

    /// Reads whatever process events are queued without waiting, so a fork or
    /// an exit the kernel reported is seen on this step instead of being missed
    /// by a non-blocking reap. Returns whether a fork was reported. Linux has no
    /// such delivery, so it answers `false` there.
    pub fn drain_notices(&mut self) -> bool {
        #[cfg(target_os = "macos")]
        {
            if let Some(raw) = self.queue.as_ref().map(|queue| queue.as_raw_fd()) {
                let zero = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                };
                // A bounded drain: one event per call, and a burst of forks is
                // far below this bound.
                for _ in 0..64 {
                    let mut event: libc::kevent = unsafe { std::mem::zeroed() };
                    // SAFETY: a live kqueue, no changes, one event slot, no wait.
                    let ready =
                        unsafe { libc::kevent(raw, std::ptr::null(), 0, &mut event, 1, &zero) };
                    if ready <= 0 {
                        break;
                    }
                    if event.fflags & libc::NOTE_FORK != 0 {
                        self.fork_noted = true;
                    }
                    if event.fflags & libc::NOTE_EXIT != 0 {
                        self.exit_noted = true;
                    }
                }
            }
        }
        #[cfg(target_os = "macos")]
        let forked = std::mem::take(&mut self.fork_noted);
        #[cfg(not(target_os = "macos"))]
        let forked = false;
        forked
    }

    /// The identity of this launch's own group while its leader is live and
    /// unreaped here, so the pid cannot have been recycled; see
    /// [`crate::unix::contain::group_identity`].
    pub fn group_identity(&self) -> Option<crate::unix::contain::GroupIdentity> {
        if self.group.is_none() || self.leader_settled() {
            return None;
        }
        crate::unix::contain::group_identity(self.pid)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn locally_reaped_pidfd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        self.pidfd.as_ref().filter(|_| self.reaped).map(AsFd::as_fd)
    }

    /// Whether this launch's own process group still has a member; see
    /// [`crate::unix::contain::process_group_emptiness`].
    pub fn process_group_emptiness(&self) -> crate::JobEmptiness {
        crate::unix::contain::process_group_emptiness(self)
    }

    /// True when dropping this handle would leave retained native ownership.
    pub(crate) fn records_unobserved_on_drop(&self) -> bool {
        !self.reaped && !self.reaped_elsewhere
    }

    /// Observes and, on an exit, reaps exactly this child.
    pub fn observe(&mut self, deadline_native_ms: u64) -> Result<Observed, ObserveError> {
        if self.reaped {
            return Err(ObserveError::AlreadyReaped);
        }
        if self.reaped_elsewhere {
            return Ok(Observed::ReapedElsewhere);
        }
        observe_with(self, deadline_native_ms)
    }

    /// Bounded wait for the kernel to make the exit observable. It is a hint
    /// only: the authoritative step is always the reap.
    fn wait_hint(
        &mut self,
        deadline_native_ms: u64,
        now_native_ms: u64,
    ) -> Result<(), ObserveError> {
        #[cfg(target_os = "linux")]
        if let Some(pidfd) = self.pidfd.as_ref() {
            return match wait_readable(pidfd.as_fd(), deadline_native_ms) {
                Ok(PollWait::Ready) => Ok(()),
                // A timed-out slice just re-enters the deadline check.
                Ok(PollWait::Timeout) => Ok(()),
                Ok(PollWait::Failed(errno)) => Err(ObserveError::Poll { errno }),
                Err(error) => Err(ObserveError::Clock(error)),
            };
        }

        #[cfg(target_os = "macos")]
        if let Some(queue) = self.queue.as_ref().filter(|_| !self.exit_noted) {
            let slice_ms = deadline_native_ms.saturating_sub(now_native_ms).min(100);
            let timeout = libc::timespec {
                tv_sec: 0,
                tv_nsec: (slice_ms as libc::c_long).saturating_mul(1_000_000),
            };
            let mut event: libc::kevent = unsafe { std::mem::zeroed() };
            // SAFETY: `queue` is a live kqueue; the timeout is a local timespec.
            let ready = unsafe {
                libc::kevent(
                    queue.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    &mut event,
                    1,
                    &timeout,
                )
            };
            if ready < 0 {
                let errno = last_errno();
                if errno == libc::EINTR {
                    return Ok(());
                }
                return Err(ObserveError::Kqueue { errno });
            }
            if ready > 0 && event.fflags & libc::NOTE_FORK != 0 {
                // A fork precedes any descendant that could leave the group, so
                // the caller attributes the new child while its link exists.
                self.fork_noted = true;
            }
            if ready > 0 && event.fflags & libc::NOTE_EXIT != 0 {
                // The only event this queue carries was consumed; any remaining
                // gap before the zombie is claimable is waited out by polling.
                self.exit_noted = true;
            }
            return Ok(());
        }

        // No kernel identity to wait on: bounded polling that never overshoots
        // the absolute deadline.
        if let Some(millis) = sleep_slice(deadline_native_ms, now_native_ms) {
            sleep_briefly(millis);
        }
        Ok(())
    }

    fn reap_inner(&mut self) -> Result<ReapOutcome, ObserveError> {
        #[cfg(target_os = "linux")]
        {
            if !self.pidfd_reap_unsupported {
                let raw = self.pidfd.as_ref().map(|pidfd| pidfd.as_raw_fd());
                if let Some(raw) = raw {
                    match self.reap_with_pidfd(raw) {
                        // Kernel 5.3 has pidfds but no P_PIDFD waitid: keep the
                        // pidfd for readiness and fall back for the reap, with
                        // the residual pid-reuse risk that implies.
                        Err(ObserveError::Wait { errno })
                            if errno == libc::ENOSYS || errno == libc::EINVAL =>
                        {
                            self.pidfd_reap_unsupported = true;
                        }
                        outcome => return outcome,
                    }
                }
            }
        }

        let mut status: libc::c_int = 0;
        // SAFETY: `status` is a valid out-parameter and the pid is this child.
        let reaped = unsafe { libc::waitpid(self.pid, &mut status, libc::WNOHANG) };
        if reaped == 0 {
            return Ok(ReapOutcome::Pending);
        }
        if reaped < 0 {
            let errno = last_errno();
            return match errno {
                libc::EINTR => Ok(ReapOutcome::Pending),
                libc::ECHILD => {
                    self.reaped_elsewhere = true;
                    Ok(ReapOutcome::ReapedElsewhere)
                }
                other => Err(ObserveError::Wait { errno: other }),
            };
        }
        if reaped != self.pid {
            return Err(ObserveError::UnexpectedPid {
                expected: self.pid,
                actual: reaped,
            });
        }
        self.reaped = true;
        let fact = decode_status(status).map_err(ObserveError::Decode)?;
        Ok(ReapOutcome::Exited(fact))
    }

    /// Reaps through the pidfd, so a reused pid cannot answer the call.
    #[cfg(target_os = "linux")]
    fn reap_with_pidfd(&mut self, pidfd: libc::c_int) -> Result<ReapOutcome, ObserveError> {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: `info` is a valid out-parameter, the id is a live pidfd, and
        // the options are non-blocking.
        let rc = unsafe {
            libc::waitid(
                libc::P_PIDFD,
                pidfd as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG,
            )
        };
        if rc < 0 {
            let errno = last_errno();
            return match errno {
                libc::EINTR => Ok(ReapOutcome::Pending),
                libc::ECHILD => {
                    self.reaped_elsewhere = true;
                    Ok(ReapOutcome::ReapedElsewhere)
                }
                other => Err(ObserveError::Wait { errno: other }),
            };
        }
        // SAFETY: waitid initialized `info` on success.
        let reported_pid = unsafe { info.si_pid() };
        if reported_pid == 0 {
            return Ok(ReapOutcome::Pending);
        }
        if reported_pid != self.pid {
            return Err(ObserveError::UnexpectedPid {
                expected: self.pid,
                actual: reported_pid,
            });
        }
        self.reaped = true;
        // SAFETY: the status belongs to the exit just reported.
        let status = unsafe { info.si_status() };
        let fact = match info.si_code {
            libc::CLD_EXITED => ExitFact::Exited { code: status },
            libc::CLD_KILLED => ExitFact::Signaled {
                signal: status,
                core_dumped: false,
            },
            libc::CLD_DUMPED => ExitFact::Signaled {
                signal: status,
                core_dumped: true,
            },
            libc::CLD_STOPPED => {
                return Err(ObserveError::Decode(DecodeError::StoppedWithoutWuntraced))
            }
            libc::CLD_CONTINUED => {
                return Err(ObserveError::Decode(
                    DecodeError::ContinuedWithoutWcontinued,
                ))
            }
            _ => return Err(ObserveError::Decode(DecodeError::UnknownStatus)),
        };
        Ok(ReapOutcome::Exited(fact))
    }
}

impl Drop for ChildHandle {
    fn drop(&mut self) {
        if !self.records_unobserved_on_drop() {
            return;
        }
        // The same non-blocking reap step used by observation, so a claimable
        // exit is preserved and an unclaimable one is retained, never hidden.
        let outcome = self.reap_inner();
        if let Some(record) = record_for_outcome(self.pid, outcome) {
            record_unobserved(record);
        }
    }
}

/// The pure decision table for what `Drop` records.
fn record_for_outcome(
    pid: libc::pid_t,
    outcome: Result<ReapOutcome, ObserveError>,
) -> Option<UnobservedExit> {
    match outcome {
        Ok(ReapOutcome::Exited(fact)) => Some(UnobservedExit::Exited { pid, fact }),
        Ok(ReapOutcome::ReapedElsewhere) => None,
        Ok(ReapOutcome::Pending) => Some(UnobservedExit::Retained { pid }),
        Err(ObserveError::Decode(_)) => Some(UnobservedExit::Undecodable { pid }),
        Err(_) => Some(UnobservedExit::Retained { pid }),
    }
}

/// One step of the observation loop, so the loop itself is testable without a
/// kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReapOutcome {
    Exited(ExitFact),
    Pending,
    ReapedElsewhere,
}

trait ExitSteps {
    fn now(&mut self) -> Result<u64, ObserveError>;
    fn wait_for_exit(
        &mut self,
        deadline_native_ms: u64,
        now_native_ms: u64,
    ) -> Result<(), ObserveError>;
    fn reap_once(&mut self) -> Result<ReapOutcome, ObserveError>;
}

/// Reap before the deadline check: a zombie that is already claimable must be
/// reported as `Exited` even when the deadline has already passed, and a reap
/// that succeeds never needs a wait. Only a pending reap consults the clock.
fn observe_with<S: ExitSteps>(
    steps: &mut S,
    deadline_native_ms: u64,
) -> Result<Observed, ObserveError> {
    loop {
        match steps.reap_once()? {
            ReapOutcome::Exited(fact) => return Ok(Observed::Exited(fact)),
            ReapOutcome::ReapedElsewhere => return Ok(Observed::ReapedElsewhere),
            ReapOutcome::Pending => {}
        }
        let now = steps.now()?;
        if now >= deadline_native_ms {
            return Ok(Observed::Pending);
        }
        steps.wait_for_exit(deadline_native_ms, now)?;
    }
}

impl ExitSteps for ChildHandle {
    fn now(&mut self) -> Result<u64, ObserveError> {
        monotonic_millis().map_err(ObserveError::Clock)
    }

    fn wait_for_exit(
        &mut self,
        deadline_native_ms: u64,
        now_native_ms: u64,
    ) -> Result<(), ObserveError> {
        self.wait_hint(deadline_native_ms, now_native_ms)
    }

    fn reap_once(&mut self) -> Result<ReapOutcome, ObserveError> {
        self.reap_inner()
    }
}

/// The decision table for a `waitpid` status. The `flags` structure exists so
/// the unreachable branch is testable: on both supported platforms the `W*`
/// macros classify every raw status, so `UnknownStatus` is a guard, not a fact.
struct StatusFlags {
    exited: bool,
    signaled: bool,
    stopped: bool,
    continued: bool,
}

fn decode_status(status: libc::c_int) -> Result<ExitFact, DecodeError> {
    decode_flags(
        StatusFlags {
            exited: libc::WIFEXITED(status),
            signaled: libc::WIFSIGNALED(status),
            stopped: libc::WIFSTOPPED(status),
            continued: libc::WIFCONTINUED(status),
        },
        status,
    )
}

fn decode_flags(flags: StatusFlags, status: libc::c_int) -> Result<ExitFact, DecodeError> {
    if flags.exited {
        return Ok(ExitFact::Exited {
            code: libc::WEXITSTATUS(status),
        });
    }
    if flags.signaled {
        return Ok(ExitFact::Signaled {
            signal: libc::WTERMSIG(status),
            core_dumped: libc::WCOREDUMP(status),
        });
    }
    if flags.stopped {
        return Err(DecodeError::StoppedWithoutWuntraced);
    }
    if flags.continued {
        return Err(DecodeError::ContinuedWithoutWcontinued);
    }
    Err(DecodeError::UnknownStatus)
}

/// Bounded sleep slice: `None` when the deadline has already been reached, so a
/// poll fallback never overshoots it.
fn sleep_slice(deadline_native_ms: u64, now_native_ms: u64) -> Option<u64> {
    let remaining = deadline_native_ms.checked_sub(now_native_ms)?;
    if remaining == 0 {
        return None;
    }
    Some(remaining.min(10))
}

fn sleep_briefly(millis: u64) {
    let request = libc::timespec {
        tv_sec: 0,
        tv_nsec: (millis as libc::c_long).saturating_mul(1_000_000),
    };
    let mut remaining = request;
    // SAFETY: both timespecs are valid for the call; interruption is harmless.
    unsafe {
        libc::nanosleep(&request, &mut remaining);
    }
}

#[cfg(target_os = "linux")]
fn pidfd_open_raw(pid: libc::pid_t) -> Result<OwnedFd, i32> {
    // SAFETY: `pidfd_open` takes a pid and flags; the returned descriptor is
    // adopted exactly once. There is no libc wrapper in 0.2.191, so the syscall
    // is issued directly.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(last_errno());
    }
    // SAFETY: the syscall returned a fresh descriptor this process owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) })
}

#[cfg(target_os = "macos")]
enum Registration {
    Queue { queue: OwnedFd, exited: bool },
    Missing,
    Unavailable,
}

/// Pure classification of one registration `kevent` result. With `nevents = 1`,
/// a failed `EV_ADD` comes back as an event with `EV_ERROR` and the errno in
/// `data` while the call returns 1.
#[cfg(target_os = "macos")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegistrationClass {
    Ready { exited: bool },
    Missing,
    Unavailable,
}

#[cfg(target_os = "macos")]
fn classify_registration(
    registered: libc::c_int,
    flags: u16,
    data: i64,
    fflags: u32,
) -> RegistrationClass {
    if registered < 0 {
        return RegistrationClass::Unavailable;
    }
    if flags & libc::EV_ERROR != 0 {
        if data as i32 == libc::ESRCH {
            return RegistrationClass::Missing;
        }
        return RegistrationClass::Unavailable;
    }
    RegistrationClass::Ready {
        exited: registered > 0 && fflags & libc::NOTE_EXIT != 0,
    }
}

#[cfg(target_os = "macos")]
fn register_process_exit(pid: libc::pid_t) -> Registration {
    // SAFETY: kqueue returns a fresh descriptor or -1.
    let raw = unsafe { libc::kqueue() };
    if raw < 0 {
        return Registration::Unavailable;
    }
    // SAFETY: the descriptor is fresh and adopted exactly once.
    let queue = unsafe { OwnedFd::from_raw_fd(raw) };

    let mut change: libc::kevent = unsafe { std::mem::zeroed() };
    change.ident = pid as libc::uintptr_t;
    change.filter = libc::EVFILT_PROC;
    change.flags = libc::EV_ADD | libc::EV_ENABLE;
    change.fflags = libc::NOTE_EXIT | libc::NOTE_FORK;
    let mut event: libc::kevent = unsafe { std::mem::zeroed() };
    // A zero timeout: registration applies the change and collects only an event
    // that is already pending. A null timeout would block until the child
    // exits, turning every launch into a wait for the child's whole lifetime.
    let zero = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: one change and one event slot, a local zero timeout.
    let registered = unsafe { libc::kevent(queue.as_raw_fd(), &change, 1, &mut event, 1, &zero) };
    match classify_registration(registered, event.flags, event.data as i64, event.fflags) {
        RegistrationClass::Ready { exited } => Registration::Queue { queue, exited },
        RegistrationClass::Missing => Registration::Missing,
        RegistrationClass::Unavailable => Registration::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Raw status layouts, documented per platform and built here rather than
    // produced by a kernel.
    #[cfg(target_os = "linux")]
    mod raw {
        pub fn exited(code: i32) -> libc::c_int {
            code << 8
        }

        pub fn signaled(signal: i32, core: bool) -> libc::c_int {
            signal | if core { 0x80 } else { 0 }
        }

        pub fn stopped(signal: i32) -> libc::c_int {
            (signal << 8) | 0x7f
        }

        pub fn continued() -> libc::c_int {
            0xffff
        }
    }

    #[cfg(target_os = "macos")]
    mod raw {
        pub fn exited(code: i32) -> libc::c_int {
            code << 8
        }

        pub fn signaled(signal: i32, core: bool) -> libc::c_int {
            signal | if core { 0x80 } else { 0 }
        }

        pub fn stopped(signal: i32) -> libc::c_int {
            (signal << 8) | 0x7f
        }

        pub fn continued() -> libc::c_int {
            (0x13 << 8) | 0x7f
        }
    }

    struct Script {
        clock: Vec<Result<u64, ObserveError>>,
        reaps: Vec<ReapOutcome>,
        waits: usize,
        reaps_taken: usize,
    }

    impl Script {
        fn new(clock: Vec<u64>, reaps: Vec<ReapOutcome>) -> Self {
            Self {
                clock: clock.into_iter().map(Ok).collect(),
                reaps,
                waits: 0,
                reaps_taken: 0,
            }
        }
    }

    impl ExitSteps for Script {
        fn now(&mut self) -> Result<u64, ObserveError> {
            assert!(!self.clock.is_empty(), "unscripted clock read");
            self.clock.remove(0)
        }

        fn wait_for_exit(
            &mut self,
            _deadline_native_ms: u64,
            _now_native_ms: u64,
        ) -> Result<(), ObserveError> {
            self.waits += 1;
            Ok(())
        }

        fn reap_once(&mut self) -> Result<ReapOutcome, ObserveError> {
            assert!(self.reaps_taken < self.reaps.len(), "unscripted reap");
            let outcome = self.reaps[self.reaps_taken];
            self.reaps_taken += 1;
            Ok(outcome)
        }
    }

    #[test]
    fn exited_codes_decode_exactly() {
        for code in [0, 1, 255] {
            assert_eq!(
                decode_status(raw::exited(code)).expect("normal exit"),
                ExitFact::Exited { code }
            );
        }
    }

    #[test]
    fn signaled_decodes_with_and_without_core() {
        assert_eq!(
            decode_status(raw::signaled(libc::SIGKILL, false)).expect("signal"),
            ExitFact::Signaled {
                signal: libc::SIGKILL,
                core_dumped: false
            }
        );
        assert_eq!(
            decode_status(raw::signaled(libc::SIGSEGV, true)).expect("signal with core"),
            ExitFact::Signaled {
                signal: libc::SIGSEGV,
                core_dumped: true
            }
        );
    }

    #[test]
    fn stopped_status_is_a_decode_error() {
        assert_eq!(
            decode_status(raw::stopped(libc::SIGSTOP)),
            Err(DecodeError::StoppedWithoutWuntraced)
        );
    }

    #[test]
    fn continued_status_is_a_decode_error() {
        assert_eq!(
            decode_status(raw::continued()),
            Err(DecodeError::ContinuedWithoutWcontinued)
        );
    }

    #[test]
    fn unknown_status_is_a_decode_error() {
        let flags = StatusFlags {
            exited: false,
            signaled: false,
            stopped: false,
            continued: false,
        };
        assert_eq!(decode_flags(flags, 0), Err(DecodeError::UnknownStatus));
    }

    #[test]
    fn decode_priority_never_mixes_facts() {
        let all = StatusFlags {
            exited: true,
            signaled: true,
            stopped: true,
            continued: true,
        };
        assert_eq!(
            decode_flags(all, raw::exited(7)),
            Ok(ExitFact::Exited { code: 7 })
        );
        let signaled_stopped = StatusFlags {
            exited: false,
            signaled: true,
            stopped: true,
            continued: true,
        };
        assert!(matches!(
            decode_flags(signaled_stopped, raw::signaled(libc::SIGKILL, false)),
            Ok(ExitFact::Signaled { .. })
        ));
        let stopped_continued = StatusFlags {
            exited: false,
            signaled: false,
            stopped: true,
            continued: true,
        };
        assert_eq!(
            decode_flags(stopped_continued, raw::stopped(libc::SIGSTOP)),
            Err(DecodeError::StoppedWithoutWuntraced)
        );
    }

    #[test]
    fn signaled_is_never_folded_into_a_code() {
        match decode_status(raw::signaled(libc::SIGKILL, false)).expect("signal") {
            ExitFact::Signaled { signal, .. } => {
                assert_eq!(signal, 9);
                assert_ne!(signal, 128 + 9);
            }
            other => panic!("unexpected fact: {other:?}"),
        }
    }

    #[test]
    fn pidfd_failure_classification_separates_fallback_from_degradation() {
        for errno in [libc::ENOSYS, libc::EINVAL, libc::EPERM] {
            assert_eq!(
                classify_pidfd_failure(errno),
                PidfdFailure::Fallback,
                "errno {errno} is a documented fallback"
            );
        }
        for errno in [libc::EMFILE, libc::ENFILE, libc::EBADF, libc::ESRCH] {
            assert_eq!(
                classify_pidfd_failure(errno),
                PidfdFailure::Degraded,
                "errno {errno} must degrade identity, not be swallowed"
            );
        }
    }

    #[test]
    fn ownership_predicate_matches_the_state() {
        let mut handle = ChildHandle::new(0x7fff_ff00);
        assert!(handle.records_unobserved_on_drop());
        handle.reaped_elsewhere = true;
        assert!(!handle.records_unobserved_on_drop());
        handle.reaped_elsewhere = false;
        handle.reaped = true;
    }

    #[test]
    fn a_zombie_with_a_past_deadline_is_still_reaped() {
        // The reap runs before the clock, so the empty script is never read.
        let mut script = Script::new(
            vec![],
            vec![ReapOutcome::Exited(ExitFact::Exited { code: 5 })],
        );
        assert_eq!(
            observe_with(&mut script, 0).expect("observe"),
            Observed::Exited(ExitFact::Exited { code: 5 })
        );
        assert_eq!(script.waits, 0, "a claimable exit needs no wait");
        assert_eq!(script.reaps_taken, 1);
    }

    #[test]
    fn a_pending_reap_with_a_past_deadline_returns_pending() {
        let mut script = Script::new(vec![10], vec![ReapOutcome::Pending]);
        assert_eq!(
            observe_with(&mut script, 10).expect("observe"),
            Observed::Pending
        );
        assert_eq!(script.reaps_taken, 1);
        assert_eq!(
            script.waits, 0,
            "one pending reap then the deadline decides"
        );
    }

    #[test]
    fn pending_then_exit_is_observed() {
        let mut script = Script::new(
            vec![0],
            vec![
                ReapOutcome::Pending,
                ReapOutcome::Exited(ExitFact::Exited { code: 7 }),
            ],
        );
        assert_eq!(
            observe_with(&mut script, 100).expect("observe"),
            Observed::Exited(ExitFact::Exited { code: 7 })
        );
        assert_eq!(script.waits, 1);
        assert_eq!(script.reaps_taken, 2);
    }

    #[test]
    fn reaped_elsewhere_ends_the_observation() {
        let mut script = Script::new(vec![], vec![ReapOutcome::ReapedElsewhere]);
        assert_eq!(
            observe_with(&mut script, 100).expect("observe"),
            Observed::ReapedElsewhere
        );
        assert_eq!(script.waits, 0);
        assert_eq!(script.reaps_taken, 1);
    }

    #[test]
    fn sleep_slice_is_clamped_and_never_negative() {
        assert_eq!(sleep_slice(100, 100), None);
        assert_eq!(sleep_slice(100, 95), Some(5));
        assert_eq!(sleep_slice(100, 0), Some(10));
        assert_eq!(sleep_slice(101, 95), Some(6));
    }

    #[test]
    fn overflow_is_counted_not_hidden() {
        let mut book = UnobservedBook {
            records: Vec::new(),
            overflowed: 0,
        };
        for _ in 0..MAX_UNOBSERVED {
            record_into(&mut book, UnobservedExit::Retained { pid: 1 });
        }
        record_into(&mut book, UnobservedExit::Retained { pid: 2 });
        record_into(&mut book, UnobservedExit::Retained { pid: 3 });
        assert_eq!(book.records.len(), MAX_UNOBSERVED);
        assert_eq!(book.overflowed, 2);
    }

    #[test]
    fn record_for_outcome_preserves_a_claimable_exit() {
        assert_eq!(
            record_for_outcome(42, Ok(ReapOutcome::Exited(ExitFact::Exited { code: 3 }))),
            Some(UnobservedExit::Exited {
                pid: 42,
                fact: ExitFact::Exited { code: 3 }
            })
        );
    }

    #[test]
    fn record_for_outcome_keeps_an_unclaimed_child() {
        assert_eq!(
            record_for_outcome(42, Ok(ReapOutcome::Pending)),
            Some(UnobservedExit::Retained { pid: 42 })
        );
    }

    #[test]
    fn record_for_outcome_keeps_nothing_when_another_reaper_settled_it() {
        assert_eq!(
            record_for_outcome(42, Ok(ReapOutcome::ReapedElsewhere)),
            None
        );
    }

    #[test]
    fn record_for_outcome_marks_an_undecodable_claim() {
        assert_eq!(
            record_for_outcome(42, Err(ObserveError::Decode(DecodeError::UnknownStatus))),
            Some(UnobservedExit::Undecodable { pid: 42 })
        );
    }

    #[test]
    fn record_for_outcome_retains_after_a_transient_error() {
        assert_eq!(
            record_for_outcome(42, Err(ObserveError::Wait { errno: libc::EIO })),
            Some(UnobservedExit::Retained { pid: 42 })
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn registration_classification_handles_ev_error() {
        assert_eq!(
            classify_registration(-1, 0, 0, 0),
            RegistrationClass::Unavailable
        );
        assert_eq!(
            classify_registration(1, libc::EV_ERROR, libc::ESRCH as i64, 0),
            RegistrationClass::Missing
        );
        assert_eq!(
            classify_registration(1, libc::EV_ERROR, libc::EPERM as i64, 0),
            RegistrationClass::Unavailable
        );
        assert_eq!(
            classify_registration(1, 0, 0, libc::NOTE_EXIT),
            RegistrationClass::Ready { exited: true }
        );
        assert_eq!(
            classify_registration(0, 0, 0, 0),
            RegistrationClass::Ready { exited: false }
        );
    }

    // Native, written but unrun: these need a real child and a Linux or macOS
    // host. They are the cases the seam requires to be proven externally.
    mod native {
        use super::*;
        use crate::unix::launch::{launch, LaunchSpec, Stdio};
        use crate::unix::pipes::{anonymous_pipe, AnonymousPipe};
        use crate::unix::time::deadline_after;
        use std::ffi::OsString;
        use std::os::fd::AsFd;
        use std::path::Path;
        use std::sync::{Mutex, MutexGuard};

        /// The unobserved book is process-global and draining it is destructive,
        /// so the tests that drain it run one at a time; otherwise one test's
        /// drain can take another test's record.
        static BOOK_DRAINERS: Mutex<()> = Mutex::new(());

        fn drain_lock() -> MutexGuard<'static, ()> {
            BOOK_DRAINERS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        }

        fn launch_shell(script: &str, pipe: &AnonymousPipe) -> ChildHandle {
            let environment = crate::Environment::Inherited;
            let args = [OsString::from("-c"), OsString::from(script)];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: Stdio {
                    stdin: pipe.read.as_fd(),
                    stdout: pipe.write.as_fd(),
                    stderr: pipe.write.as_fd(),
                },
                controls: &[],
                new_process_group: false,
                transport: None,
            };
            ChildHandle::from_launched(launch(spec).expect("launch shell"))
        }

        fn wait_until_exited_without_reaping(pid: libc::pid_t) {
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            // SAFETY: the pid is our child and `info` is a valid out-parameter.
            // WNOWAIT observes the exit without reaping it, which is exactly what
            // a later Drop must still be able to claim.
            let rc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as libc::id_t,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT,
                )
            };
            assert_eq!(rc, 0, "waitid failed with errno {}", last_errno());
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn a_fresh_child_keeps_its_pidfd_after_reap() {
            let pipe = anonymous_pipe().expect("pipe");
            let mut child = launch_shell("exit 0", &pipe);
            let probe = pidfd_open_raw(child.pid());
            assert_eq!(
                child
                    .observe(deadline_after(2_000).expect("deadline"))
                    .expect("observe child exit"),
                Observed::Exited(ExitFact::Exited { code: 0 })
            );
            probe.expect("pidfd_open succeeded for the fresh child");
            assert!(
                child.locally_reaped_pidfd().is_some(),
                "launch discarded a valid child pidfd"
            );
        }

        #[test]
        fn exited_child_reports_its_code() {
            let pipe = anonymous_pipe().expect("pair");
            let mut handle = launch_shell("exit 42", &pipe);
            let observed = handle
                .observe(deadline_after(5_000).expect("deadline"))
                .expect("observe");
            assert_eq!(observed, Observed::Exited(ExitFact::Exited { code: 42 }));
            assert!(handle.is_reaped());
        }

        #[test]
        fn killed_child_reports_the_signal() {
            let pipe = anonymous_pipe().expect("pair");
            let mut handle = launch_shell("kill -9 $$", &pipe);
            let observed = handle
                .observe(deadline_after(5_000).expect("deadline"))
                .expect("observe");
            assert_eq!(
                observed,
                Observed::Exited(ExitFact::Signaled {
                    signal: libc::SIGKILL,
                    core_dumped: false
                })
            );
        }

        #[test]
        fn deadline_returns_pending_then_a_later_observe_reaps() {
            let pipe = anonymous_pipe().expect("pair");
            let mut handle = launch_shell("exec sleep 5", &pipe);
            let pid = handle.pid();
            assert_eq!(
                handle
                    .observe(deadline_after(50).expect("deadline"))
                    .expect("observe"),
                Observed::Pending
            );
            assert!(
                handle.records_unobserved_on_drop(),
                "a pending observation must not settle the handle"
            );
            // SAFETY: the pid is our unreaped child.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            let observed = handle
                .observe(deadline_after(2_000).expect("deadline"))
                .expect("observe");
            assert_eq!(
                observed,
                Observed::Exited(ExitFact::Signaled {
                    signal: libc::SIGKILL,
                    core_dumped: false
                })
            );
        }

        #[test]
        fn foreign_reaper_is_reported_as_unknown() {
            let pipe = anonymous_pipe().expect("pair");
            let mut handle = launch_shell("exit 0", &pipe);
            let pid = handle.pid();
            let mut status: libc::c_int = 0;
            // SAFETY: the test deliberately reaps its own child by exact pid to
            // simulate a foreign reaper; it never uses waitpid(-1), so parallel
            // tests cannot lose their children.
            unsafe {
                libc::waitpid(pid, &mut status, 0);
            }
            assert_eq!(
                handle
                    .observe(deadline_after(1_000).expect("deadline"))
                    .expect("observe"),
                Observed::ReapedElsewhere
            );
        }

        #[test]
        fn child_exited_before_drop_is_recorded_as_exited() {
            let _book = drain_lock();
            let pipe = anonymous_pipe().expect("pair");
            // The child exits only after it reads a line, so the launch handle
            // is dropped while the child is certainly still running and its
            // Drop cannot claim the exit this test wants a later Drop to claim.
            let pid = {
                let handle = launch_shell("read line; exit 0", &pipe);
                handle.pid()
            };
            match crate::unix::pipes::write_once(pipe.write.as_fd(), b"go\n").expect("write") {
                crate::unix::pipes::WriteOutcome::Written(3) => {}
                other => panic!("the release line was not written whole: {other:?}"),
            }
            wait_until_exited_without_reaping(pid);
            {
                let handle = ChildHandle::new(pid);
                assert!(handle.records_unobserved_on_drop());
            }
            let book = take_unobserved_exits();
            assert!(
                book.records.contains(&UnobservedExit::Exited {
                    pid,
                    fact: ExitFact::Exited { code: 0 }
                }),
                "a claimable exit at drop must be preserved, not lost: {:?}",
                book.records
            );
        }

        #[test]
        fn running_child_dropped_is_recorded_as_retained() {
            let _book = drain_lock();
            let pipe = anonymous_pipe().expect("pair");
            let pid = {
                let handle = launch_shell("exec sleep 5", &pipe);
                handle.pid()
            };
            {
                let handle = ChildHandle::new(pid);
                assert!(handle.records_unobserved_on_drop());
            }
            let book = take_unobserved_exits();
            assert!(
                book.records.contains(&UnobservedExit::Retained { pid }),
                "a running child at drop is retained ownership: {:?}",
                book.records
            );
            // Clean up the retained child.
            // SAFETY: our own child, still unreaped.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            let mut status: libc::c_int = 0;
            // SAFETY: our own child.
            unsafe {
                libc::waitpid(pid, &mut status, 0);
            }
        }
    }
}

#[cfg(test)]
mod signal_name_tests {
    use super::signal_name;

    #[test]
    fn the_table_names_the_target_constants_and_falls_back() {
        for (name, number) in [
            ("SIGHUP", libc::SIGHUP),
            ("SIGINT", libc::SIGINT),
            ("SIGKILL", libc::SIGKILL),
            ("SIGSEGV", libc::SIGSEGV),
            ("SIGTERM", libc::SIGTERM),
            ("SIGPIPE", libc::SIGPIPE),
            ("SIGUSR1", libc::SIGUSR1),
            ("SIGUSR2", libc::SIGUSR2),
            ("SIGBUS", libc::SIGBUS),
        ] {
            assert_eq!(signal_name(number), name, "{name}");
        }
        // The numbers differ per target; the constants must, not literals.
        #[cfg(target_os = "linux")]
        {
            assert_eq!(signal_name(libc::SIGBUS), "SIGBUS");
            assert_eq!(signal_name(7), "SIGBUS");
            assert_eq!(signal_name(libc::SIGUSR1), "SIGUSR1");
            assert_eq!(signal_name(10), "SIGUSR1");
            assert_eq!(signal_name(libc::SIGSTKFLT), "SIGSTKFLT");
            assert_eq!(signal_name(libc::SIGPWR), "SIGPWR");
        }
        #[cfg(target_os = "macos")]
        {
            assert_eq!(signal_name(libc::SIGBUS), "SIGBUS");
            assert_eq!(signal_name(10), "SIGBUS");
            assert_eq!(signal_name(libc::SIGUSR1), "SIGUSR1");
            assert_eq!(signal_name(30), "SIGUSR1");
            assert_eq!(signal_name(libc::SIGEMT), "SIGEMT");
            assert_eq!(signal_name(libc::SIGINFO), "SIGINFO");
        }
        assert_eq!(signal_name(9999), "SIG9999");
    }
}
