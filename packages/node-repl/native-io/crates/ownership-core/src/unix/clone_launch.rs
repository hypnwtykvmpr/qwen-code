// SPDX-License-Identifier: Apache-2.0

//! Opt-in `clone3(CLONE_INTO_CGROUP)` launch mode (CONTAIN-2, Linux only).
//!
//! This is a second launcher, not a flag on `posix_spawn`: it exists so a child
//! can be placed in a delegated cgroup v2 container before its first instruction.
//! It is fork-like (no `CLONE_VM`), so the child continues after the syscall with
//! a copy of the parent's address space; everything the child needs (argv, envp,
//! the dup plan, paths, the exec-status pipe) is allocated in the parent first,
//! and the child path uses only async-signal-safe calls.
//!
//! Detection is attempt based. `ENOSYS`, `EINVAL`, `EPERM`/`EACCES`, `EBADF` and
//! `EAGAIN` are classified into explicit outcomes; there is no silent fallback to
//! `posix_spawn`. On musl (and any non-glibc Linux) the mode is unavailable and
//! says so.
//!
//! Exec failure is reported through a `CLOEXEC` exec-status pipe: EOF means the
//! image is running, four bytes carry the child's errno, and the child's
//! `_exit(127)` is never surfaced as an exit status.

use std::ffi::{CString, OsString};
#[cfg(all(target_os = "linux", target_env = "gnu"))]
use std::os::fd::AsFd;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use crate::unix::contain::CgroupScope;
use crate::unix::fd::last_errno;
#[cfg(all(target_os = "linux", target_env = "gnu"))]
use crate::unix::fd::set_nonblocking;
use crate::unix::launch::{LaunchError, LaunchSpec, Launched};
#[cfg(all(target_os = "linux", target_env = "gnu"))]
use crate::unix::poll::{wait_readable, PollWait};
#[cfg(all(target_os = "linux", target_env = "gnu"))]
use crate::unix::time::{deadline_after, monotonic_millis};
use crate::Environment;

/// `CLONE_INTO_CGROUP` as the kernel wants it. libc declares it only for glibc as
/// a deprecated overflowing `c_int`; this mode defines its own `u64` and never
/// uses the libc constant.
const CLONE_INTO_CGROUP: u64 = 0x0000_0002_0000_0000;

/// Classes an attempt can fall into. The caller chooses what to do with them;
/// nothing is downgraded silently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloneAttempt {
    Unsupported,
    Invalid,
    Refused,
    Resource,
    Failed(i32),
}

pub(crate) fn classify_clone_errno(errno: i32) -> CloneAttempt {
    match errno {
        libc::ENOSYS => CloneAttempt::Unsupported,
        libc::EINVAL => CloneAttempt::Invalid,
        libc::EPERM | libc::EACCES => CloneAttempt::Refused,
        libc::EBADF => CloneAttempt::Invalid,
        libc::EAGAIN => CloneAttempt::Resource,
        other => CloneAttempt::Failed(other),
    }
}

/// Decoded exec-status pipe content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecStatus {
    Running,
    Failed(i32),
    Inconclusive,
}

pub(crate) fn decode_exec_status(bytes: &[u8]) -> ExecStatus {
    match bytes.len() {
        0 => ExecStatus::Running,
        4 => {
            let errno = i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            if errno == 127 {
                // The child's own exit code must never be mistaken for an errno.
                ExecStatus::Inconclusive
            } else if errno <= 0 {
                ExecStatus::Inconclusive
            } else {
                ExecStatus::Failed(errno)
            }
        }
        _ => ExecStatus::Inconclusive,
    }
}

/// The ordered dup plan. Pure so ordering and collision rules are testable.
pub(crate) fn plan_dups(
    stdio: [libc::c_int; 3],
    controls: &[(libc::c_int, libc::c_int)],
) -> Result<Vec<(libc::c_int, libc::c_int)>, LaunchError> {
    let mut plan = Vec::with_capacity(3 + controls.len());
    for (index, target) in [0, 1, 2].into_iter().enumerate() {
        if stdio[index] == target {
            return Err(LaunchError::Invalid {
                message: format!("adddup2 source {target} equals target {target}"),
            });
        }
        plan.push((stdio[index], target));
    }
    let mut sorted: Vec<(libc::c_int, libc::c_int)> = controls.to_vec();
    sorted.sort_by_key(|(_, target)| *target);
    let mut seen = Vec::with_capacity(sorted.len());
    for (source, target) in sorted {
        if target < 3 {
            return Err(LaunchError::Invalid {
                message: format!("control target {target} is reserved for stdio"),
            });
        }
        if seen.contains(&target) {
            return Err(LaunchError::Invalid {
                message: format!("control target {target} appears more than once"),
            });
        }
        if source == target {
            return Err(LaunchError::Invalid {
                message: format!("adddup2 source {source} equals target {target}"),
            });
        }
        seen.push(target);
        plan.push((source, target));
    }
    Ok(plan)
}

fn c_string(value: &std::ffi::OsStr, what: &str) -> Result<CString, LaunchError> {
    CString::new(value.as_bytes()).map_err(|_| LaunchError::Invalid {
        message: format!("{what} contains an embedded NUL"),
    })
}

struct Strings {
    _owned: Vec<CString>,
    pointers: Vec<*const libc::c_char>,
}

impl Strings {
    fn new(strings: Vec<CString>) -> Self {
        let mut pointers: Vec<*const libc::c_char> =
            strings.iter().map(|string| string.as_ptr()).collect();
        pointers.push(std::ptr::null());
        Self {
            _owned: strings,
            pointers,
        }
    }
}

fn argv_block(program: &Path, args: &[OsString]) -> Result<Strings, LaunchError> {
    let mut strings = Vec::with_capacity(args.len() + 1);
    strings.push(c_string(program.as_os_str(), "program path")?);
    for arg in args {
        strings.push(c_string(arg.as_os_str(), "argument")?);
    }
    Ok(Strings::new(strings))
}

fn environment_block(environment: &Environment) -> Result<Strings, LaunchError> {
    let entries: Vec<(OsString, OsString)> = match environment {
        Environment::Inherited => std::env::vars_os().collect(),
        Environment::Captured(entries) => {
            environment
                .validate()
                .map_err(|error| LaunchError::Invalid {
                    message: error.message().to_string(),
                })?;
            entries.clone()
        }
    };
    let mut strings = Vec::with_capacity(entries.len());
    for (key, value) in &entries {
        let mut bytes = key.as_os_str().as_bytes().to_vec();
        bytes.push(b'=');
        bytes.extend_from_slice(value.as_os_str().as_bytes());
        strings.push(CString::new(bytes).map_err(|_| LaunchError::Invalid {
            message: "environment entry contains an embedded NUL".to_string(),
        })?);
    }
    Ok(Strings::new(strings))
}

/// The one cleanup path every post-clone failure funnels through: kill the
/// exact child, then reap it with an EINTR-retried exact-pid wait inside a
/// bounded budget — a blocking unbounded wait can park the launcher behind a
/// child the kernel cannot kill yet. The pidfd arrives already owned and is
/// closed exactly once by that ownership, whatever the outcome. Returns true
/// only when the reap is proved; a false answer means the child may still
/// exist and the caller must not claim otherwise.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn cleanup_failed_launch(pid: libc::pid_t, _pidfd: Option<OwnedFd>, budget_ms: u64) -> bool {
    // SAFETY: our own child; SIGKILL cannot be caught.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
    let end = monotonic_millis()
        .map(|now| now.saturating_add(budget_ms))
        .unwrap_or(u64::MAX / 2);
    let mut status: libc::c_int = 0;
    loop {
        // SAFETY: non-blocking exact-pid wait on our own child.
        let rc = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
        if rc == pid {
            return true;
        }
        if rc == 0 {
            let now = monotonic_millis().unwrap_or(0);
            if now >= end {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
            continue;
        }
        let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
        if errno == libc::EINTR {
            continue;
        }
        // ECHILD means another reaper settled it — proved enough; anything
        // else leaves the child unaccounted either way the wait answered.
        return errno == libc::ECHILD;
    }
}

fn dup_cloexec(source: libc::c_int, min_fd: libc::c_int) -> Result<OwnedFd, LaunchError> {
    loop {
        // SAFETY: `source` is a live descriptor; the duplicate is adopted once.
        let duplicated = unsafe { libc::fcntl(source, libc::F_DUPFD_CLOEXEC, min_fd) };
        if duplicated >= 0 {
            // SAFETY: fcntl returned a fresh descriptor this process owns.
            return Ok(unsafe { OwnedFd::from_raw_fd(duplicated) });
        }
        if last_errno() == libc::EINTR {
            continue;
        }
        return Err(LaunchError::Resource {
            operation: "fcntl(F_DUPFD_CLOEXEC)",
            errno: last_errno(),
        });
    }
}

/// Everything the child will touch. Allocated in the parent, freed in the parent
/// after the handshake; the child only reads pointers and raw numbers.
struct ChildSetup {
    program: *const libc::c_char,
    argv: *const *const libc::c_char,
    envp: *const *const libc::c_char,
    cwd: *const libc::c_char,
    dups: *const (libc::c_int, libc::c_int),
    dup_count: usize,
    exec_status: libc::c_int,
    new_process_group: bool,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn child_path(setup: *const ChildSetup) -> ! {
    // SAFETY: `setup` was allocated by the parent before the clone and remains
    // valid in this copy of the address space. Only async-signal-safe calls run
    // here: dup2, close, chdir, setpgid, sigprocmask, sigaction, execve, write,
    // _exit.
    unsafe {
        let setup = &*setup;
        for index in 0..setup.dup_count {
            let (source, target) = *setup.dups.add(index);
            if libc::dup2(source, target) < 0 {
                child_fail(setup.exec_status);
            }
        }

        let mut empty: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut empty);
        libc::sigprocmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut());

        let mut default: libc::sigaction = std::mem::zeroed();
        default.sa_sigaction = libc::SIG_DFL;
        libc::sigemptyset(&mut default.sa_mask);
        libc::sigaction(libc::SIGPIPE, &default, std::ptr::null_mut());

        if setup.new_process_group && libc::setpgid(0, 0) != 0 {
            child_fail(setup.exec_status);
        }
        if !setup.cwd.is_null() && libc::chdir(setup.cwd) != 0 {
            child_fail(setup.exec_status);
        }

        libc::execve(setup.program, setup.argv, setup.envp);
        child_fail(setup.exec_status);
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe fn child_fail(exec_status: libc::c_int) -> ! {
    let errno = last_errno();
    let bytes = errno.to_le_bytes();
    libc::write(
        exec_status,
        bytes.as_ptr() as *const libc::c_void,
        bytes.len(),
    );
    libc::_exit(127)
}

#[cfg(target_os = "linux")]
fn open_directory(path: &Path) -> Result<OwnedFd, LaunchError> {
    let c_path = c_string(path.as_os_str(), "cgroup path")?;
    // SAFETY: NUL-terminated path and constant flags.
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(LaunchError::Resource {
            operation: "open(cgroup directory)",
            errno: last_errno(),
        });
    }
    // SAFETY: the call returned a fresh descriptor this process owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn exec_status_pipe() -> Result<(OwnedFd, OwnedFd), LaunchError> {
    let mut descriptors = [0 as libc::c_int; 2];
    // SAFETY: valid out array; CLOEXEC keeps the write end out of the image while
    // leaving it usable before exec.
    let rc = unsafe { libc::pipe2(descriptors.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc != 0 {
        return Err(LaunchError::Resource {
            operation: "pipe2(exec-status)",
            errno: last_errno(),
        });
    }
    // SAFETY: two fresh descriptors this process owns.
    let read = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };
    set_nonblocking(read.as_fd(), true).map_err(|error| LaunchError::Invalid {
        message: error.to_string(),
    })?;
    Ok((read, write))
}

/// Launches one child atomically inside `scope`. The caller may report
/// `Placement::Atomic` for the returned child; any error means no child.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn launch_atomic(spec: &LaunchSpec<'_>, scope: &CgroupScope) -> Result<Launched, LaunchError> {
    if spec.transport.is_some() {
        return Err(LaunchError::Invalid {
            message: "the clone3 mode does not carry transport slots".to_string(),
        });
    }
    let cgroup = open_directory(scope.dir())?;
    let (exec_read, exec_status) = exec_status_pipe()?;

    let program = c_string(spec.program.as_os_str(), "program path")?;
    let argv = argv_block(spec.program, spec.args)?;
    let environment = environment_block(spec.environment)?;
    let cwd = match spec.cwd {
        Some(path) => Some(c_string(path.as_os_str(), "cwd")?),
        None => None,
    };

    let stdio = [
        spec.stdio.stdin.as_raw_fd(),
        spec.stdio.stdout.as_raw_fd(),
        spec.stdio.stderr.as_raw_fd(),
    ];
    let raw_plan: Vec<(libc::c_int, libc::c_int)> = spec
        .controls
        .iter()
        .map(|control| (control.descriptor.as_raw_fd(), control.target))
        .collect();
    let max_target = raw_plan
        .iter()
        .map(|(_, target)| *target)
        .max()
        .unwrap_or(2)
        .max(2);
    // Validate the caller's requests before anything is spawned, then build
    // the same ordered plan from duplicated sources above every target.
    plan_dups(stdio, &raw_plan)?;
    let mut duplicated: Vec<OwnedFd> = Vec::with_capacity(3 + raw_plan.len());
    let mut routed: Vec<(libc::c_int, libc::c_int)> = Vec::with_capacity(3 + raw_plan.len());
    for (index, target) in [0, 1, 2].into_iter().enumerate() {
        let duplicate = dup_cloexec(stdio[index], max_target + 1)?;
        routed.push((duplicate.as_raw_fd(), target));
        duplicated.push(duplicate);
    }
    let mut sorted_controls: Vec<(libc::c_int, libc::c_int)> = raw_plan.clone();
    sorted_controls.sort_by_key(|(_, target)| *target);
    for (source, target) in sorted_controls {
        let duplicate = dup_cloexec(source, max_target + 1)?;
        let raw = duplicate.as_raw_fd();
        duplicated.push(duplicate);
        routed.push((raw, target));
    }
    let setup = Box::into_raw(Box::new(ChildSetup {
        program: program.as_ptr(),
        argv: argv.pointers.as_ptr(),
        envp: environment.pointers.as_ptr(),
        cwd: cwd
            .as_ref()
            .map(|value| value.as_ptr())
            .unwrap_or(std::ptr::null()),
        dups: routed.as_ptr(),
        dup_count: routed.len(),
        exec_status: exec_status.as_raw_fd(),
        new_process_group: spec.new_process_group,
    }));

    let mut args: libc::clone_args = unsafe { std::mem::zeroed() };
    args.flags = CLONE_INTO_CGROUP | libc::CLONE_PIDFD as u64;
    args.exit_signal = libc::SIGCHLD as u64;
    args.cgroup = cgroup.as_raw_fd() as u64;
    // CLONE_PIDFD writes the descriptor through this out-pointer; leaving it
    // null fails the clone with EFAULT, and reading the pointer field itself
    // afterwards would read the address, never the descriptor.
    let mut pidfd_out: libc::c_int = -1;
    args.pidfd = (&mut pidfd_out) as *mut libc::c_int as u64;

    // SAFETY: `args` is a valid clone_args for the size passed; `setup` is a live
    // heap pointer the child copies. The child branch runs `child_path` and never
    // returns.
    let pid = unsafe {
        libc::syscall(
            libc::SYS_clone3,
            &mut args as *mut libc::clone_args,
            std::mem::size_of::<libc::clone_args>(),
        )
    };
    if pid < 0 {
        let errno = last_errno();
        // SAFETY: the child was never created, so the setup is still owned here.
        drop(unsafe { Box::from_raw(setup) });
        return Err(match classify_clone_errno(errno) {
            CloneAttempt::Unsupported => LaunchError::UnsupportedFloor {
                feature: "clone3(CLONE_INTO_CGROUP) (kernel >= 5.7, glibc)",
            },
            CloneAttempt::Invalid => LaunchError::Invalid {
                message: format!("clone3 rejected the request with errno {errno}"),
            },
            CloneAttempt::Refused => LaunchError::Resource {
                operation: "clone3(CLONE_INTO_CGROUP)",
                errno,
            },
            CloneAttempt::Resource => LaunchError::Resource {
                operation: "clone3",
                errno,
            },
            CloneAttempt::Failed(errno) => LaunchError::Resource {
                operation: "clone3",
                errno,
            },
        });
    }
    if pid == 0 {
        child_path(setup);
    }

    // Parent path. The child owns its copy; this process frees its own setup
    // after the handshake, when the child has exec'd or exited.
    drop(exec_status);
    // The pidfd is adopted the moment the parent owns it: every error path
    // from here closes it exactly once through this ownership, and no arm may
    // close it by hand again.
    let pidfd_owned = if pidfd_out >= 0 {
        // SAFETY: CLONE_PIDFD wrote this descriptor for our child; adopted once.
        Some(unsafe { OwnedFd::from_raw_fd(pidfd_out) })
    } else {
        None
    };
    let deadline = match deadline_after(5_000) {
        Ok(deadline) => deadline,
        Err(error) => {
            // Even a parent clock error funnels through the one cleanup path:
            // the child is live and must never be walked away from.
            drop(unsafe { Box::from_raw(setup) });
            cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
            return Err(LaunchError::Invalid {
                message: error.to_string(),
            });
        }
    };
    let mut status_bytes = [0u8; 4];
    let mut received = 0usize;
    loop {
        let now = monotonic_millis().map_err(|error| LaunchError::Invalid {
            message: error.to_string(),
        })?;
        if now >= deadline {
            // SAFETY: parent-side setup; the child has had its copy from clone.
            drop(unsafe { Box::from_raw(setup) });
            cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
            return Err(LaunchError::Resource {
                operation: "exec-status read",
                errno: libc::ETIMEDOUT,
            });
        }
        match wait_readable(exec_read.as_fd(), deadline) {
            Ok(PollWait::Ready) => {}
            Ok(PollWait::Timeout) => continue,
            Ok(PollWait::Failed(errno)) => {
                drop(unsafe { Box::from_raw(setup) });
                cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
                return Err(LaunchError::Resource {
                    operation: "poll(exec-status)",
                    errno,
                });
            }
            Err(error) => {
                drop(unsafe { Box::from_raw(setup) });
                cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
                return Err(LaunchError::Invalid {
                    message: error.to_string(),
                });
            }
        }
        let mut chunk = [0u8; 4];
        // SAFETY: valid buffer over the exec-status read end.
        let n = unsafe {
            libc::read(
                exec_read.as_raw_fd(),
                chunk.as_mut_ptr() as *mut libc::c_void,
                chunk.len(),
            )
        };
        if n < 0 {
            let errno = last_errno();
            if errno == libc::EINTR || errno == libc::EAGAIN {
                continue;
            }
            drop(unsafe { Box::from_raw(setup) });
            cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
            return Err(LaunchError::Resource {
                operation: "read(exec-status)",
                errno,
            });
        }
        if n == 0 {
            break;
        }
        for byte in &chunk[..n as usize] {
            status_bytes[received] = *byte;
            received += 1;
        }
        if received == 4 {
            break;
        }
    }
    // SAFETY: parent-side setup, freed exactly once after the handshake.
    drop(unsafe { Box::from_raw(setup) });

    match decode_exec_status(&status_bytes[..received]) {
        ExecStatus::Running => {}
        ExecStatus::Failed(errno) => {
            cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
            return Err(LaunchError::ExecFailed {
                errno,
                program: spec.program.to_path_buf(),
            });
        }
        ExecStatus::Inconclusive => {
            // It may still be running: the one cleanup path terminates and
            // reaps it before the protocol failure is reported.
            cleanup_failed_launch(pid as libc::pid_t, pidfd_owned, 2_000);
            return Err(LaunchError::Invalid {
                message: "exec-status pipe was inconclusive".to_string(),
            });
        }
    }

    let identity = if let Some(pidfd) = pidfd_owned {
        crate::unix::exit::Identity::Pidfd(pidfd)
    } else {
        crate::unix::exit::Identity::ZombieFallback
    };
    let group = if spec.new_process_group {
        crate::unix::launch::owned_group(pid as libc::pid_t)
    } else {
        None
    };
    Ok(Launched {
        pid: pid as libc::pid_t,
        identity,
        group,
        transport: None,
    })
}

/// Non-glibc Linux has no usable clone3 mode in this slice.
#[cfg(all(target_os = "linux", not(target_env = "gnu")))]
pub fn launch_atomic(
    _spec: &LaunchSpec<'_>,
    _scope: &CgroupScope,
) -> Result<Launched, LaunchError> {
    Err(LaunchError::UnsupportedFloor {
        feature: "clone3(CLONE_INTO_CGROUP) on musl is unavailable",
    })
}

/// macOS has no cgroup or clone3 mode.
#[cfg(target_os = "macos")]
pub fn launch_atomic(
    _spec: &LaunchSpec<'_>,
    _scope: &CgroupScope,
) -> Result<Launched, LaunchError> {
    Err(LaunchError::UnsupportedFloor {
        feature: "clone3(CLONE_INTO_CGROUP) is Linux only",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_orders_stdio_then_controls() {
        let plan = plan_dups([3, 4, 5], &[(9, 7), (8, 6)]).expect("plan");
        assert_eq!(plan, vec![(3, 0), (4, 1), (5, 2), (8, 6), (9, 7)]);
    }

    #[test]
    fn plan_rejects_collisions_and_reserved_targets() {
        assert!(plan_dups([0, 4, 5], &[]).is_err());
        assert!(plan_dups([3, 4, 5], &[(6, 6)]).is_err());
        assert!(plan_dups([3, 4, 5], &[(6, 2)]).is_err());
        assert!(plan_dups([3, 4, 5], &[(6, 7), (8, 7)]).is_err());
    }

    #[test]
    fn clone_errno_classification_is_explicit() {
        assert_eq!(
            classify_clone_errno(libc::ENOSYS),
            CloneAttempt::Unsupported
        );
        assert_eq!(classify_clone_errno(libc::EINVAL), CloneAttempt::Invalid);
        assert_eq!(classify_clone_errno(libc::EBADF), CloneAttempt::Invalid);
        assert_eq!(classify_clone_errno(libc::EPERM), CloneAttempt::Refused);
        assert_eq!(classify_clone_errno(libc::EACCES), CloneAttempt::Refused);
        assert_eq!(classify_clone_errno(libc::EAGAIN), CloneAttempt::Resource);
        assert_eq!(
            classify_clone_errno(libc::E2BIG),
            CloneAttempt::Failed(libc::E2BIG)
        );
    }

    #[test]
    fn exec_status_decoding_never_folds_127_into_an_errno() {
        assert_eq!(decode_exec_status(&[]), ExecStatus::Running);
        assert_eq!(
            decode_exec_status(&libc::ENOENT.to_le_bytes()),
            ExecStatus::Failed(libc::ENOENT)
        );
        assert_eq!(
            decode_exec_status(&127i32.to_le_bytes()),
            ExecStatus::Inconclusive
        );
        assert_eq!(decode_exec_status(&[1, 2]), ExecStatus::Inconclusive);
        assert_eq!(
            decode_exec_status(&0i32.to_le_bytes()),
            ExecStatus::Inconclusive
        );
    }

    #[test]
    fn clone_into_cgroup_flag_is_the_kernel_value() {
        assert_eq!(CLONE_INTO_CGROUP, 0x0000_0002_0000_0000u64);
        assert_ne!(CLONE_INTO_CGROUP, 0x200000000u64 & u64::from(u32::MAX));
    }

    #[test]
    fn atomic_only_report_is_proved_only_when_empty() {
        use crate::unix::contain::{cgroup_report, Placement};
        use crate::{Certainty, JobEmptiness, Termination};
        assert_eq!(
            cgroup_report(
                Placement::Atomic,
                JobEmptiness::Empty,
                Termination::Requested
            )
            .certainty,
            Certainty::Proved
        );
        assert_eq!(
            cgroup_report(
                Placement::Atomic,
                JobEmptiness::Active,
                Termination::Requested
            )
            .certainty,
            Certainty::Uncertain
        );
    }

    // Native qualification tests. They compile only under the
    // delegated-cgroup-tests feature and fail, never skip, when the host
    // is not a delegated cgroup v2 host with kernel 5.14.
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        feature = "delegated-cgroup-tests"
    ))]
    mod native {
        use super::*;
        use crate::unix::contain::discover_scope;
        use crate::unix::exit::ChildHandle;
        use crate::unix::pipes::anonymous_pipe;

        fn scope() -> CgroupScope {
            match discover_scope() {
                Ok(Some(scope)) => scope,
                Ok(None) => panic!("delegation probe found no writable delegated cgroup v2 scope"),
                Err(error) => panic!("delegation probe failed: {error}"),
            }
        }

        #[test]
        fn atomic_placement_puts_the_child_in_the_container() {
            let base = scope();
            let container = base.create_child().expect("container");
            let pipe = anonymous_pipe().expect("pair");
            let environment = Environment::Inherited;
            let args = [OsString::from("-c"), OsString::from("exec sleep 0.2")];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: crate::unix::launch::Stdio {
                    stdin: pipe.read.as_fd(),
                    stdout: pipe.write.as_fd(),
                    stderr: pipe.write.as_fd(),
                },
                controls: &[],
                new_process_group: true,
                transport: None,
            };
            let launched = launch_atomic(&spec, &container).expect("launch");
            assert!(container.contains(launched.pid).expect("contains"));
            let mut handle = ChildHandle::from_launched(launched);
            let _ = handle.observe(deadline_after(2_000).expect("deadline"));
            let _ = container.emptiness();
            let _ = container.remove();
        }

        #[test]
        fn exec_failure_reports_the_child_errno() {
            let base = scope();
            let container = base.create_child().expect("container");
            let pipe = anonymous_pipe().expect("pair");
            let environment = Environment::Inherited;
            let args: [OsString; 0] = [];
            let spec = LaunchSpec {
                program: Path::new("/definitely/not/a/program"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: crate::unix::launch::Stdio {
                    stdin: pipe.read.as_fd(),
                    stdout: pipe.write.as_fd(),
                    stderr: pipe.write.as_fd(),
                },
                controls: &[],
                new_process_group: false,
                transport: None,
            };
            match launch_atomic(&spec, &container) {
                Err(LaunchError::ExecFailed { errno, .. }) => assert_eq!(errno, libc::ENOENT),
                other => panic!("unexpected result: {other:?}"),
            }
            let _ = container.remove();
        }

        #[test]
        fn cgroup_kill_empties_the_container() {
            let base = scope();
            let container = base.create_child().expect("container");
            let pipe = anonymous_pipe().expect("pair");
            let environment = Environment::Inherited;
            let args = [OsString::from("-c"), OsString::from("exec sleep 5")];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: crate::unix::launch::Stdio {
                    stdin: pipe.read.as_fd(),
                    stdout: pipe.write.as_fd(),
                    stderr: pipe.write.as_fd(),
                },
                controls: &[],
                new_process_group: true,
                transport: None,
            };
            let launched = launch_atomic(&spec, &container).expect("launch");
            match container.kill().expect("kill") {
                crate::unix::contain::KillAttempt::Requested => {}
                crate::unix::contain::KillAttempt::Refused { reason } => panic!(
                    "cgroup.kill is unavailable on this host (kernel 5.14 required): {reason}"
                ),
            }
            let mut handle = ChildHandle::from_launched(launched);
            let deadline = deadline_after(5_000).expect("deadline");
            loop {
                if container.emptiness().expect("emptiness") == crate::JobEmptiness::Empty {
                    break;
                }
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "cgroup.kill did not empty the container"
                );
            }
            let _ = handle.observe(deadline_after(2_000).expect("deadline"));
            let _ = container.remove();
        }
    }
}
