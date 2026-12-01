// SPDX-License-Identifier: Apache-2.0

//! Pseudo-terminal core for the Unix foundation (M3-UNIX-PTY-1, sub-slice 1a).
//!
//! This slice opens a master/slave pair with `openpty(3)`, composes raw mode
//! explicitly, applies and reads geometry with `TIOCSWINSZ`/`TIOCGWINSZ`, and
//! performs single-step master reads and writes. It also validates the pure
//! child plan that sub-slice 1b will launch. Nothing here launches a child,
//! touches the worker wire, or changes the HELLO `terminal` capability.
//!
//! Raw mode: the flag composition is written out instead of calling
//! `cfmakeraw(3)`, so the exact set is a pure function with a unit test. It is
//! the glibc `cfmakeraw` set: input `IGNBRK BRKINT PARMRK ISTRIP INLCR IGNCR
//! ICRNL IXON` cleared, `OPOST` cleared, local `ECHO ECHONL ICANON ISIG IEXTEN`
//! cleared, `CSIZE PARENB` cleared and `CS8` set, `VMIN = 1`, `VTIME = 0`.
//!
//! Hang-up: a pty end whose peer is gone reports `EIO` on Linux instead of a
//! zero-byte read. [`pty_read_once`] maps that `EIO` to
//! [`ReadOutcome::Closed`]; every other errno stays an error.
//!
//! Descriptor flags: `openpty` creates both descriptors without `O_CLOEXEC`.
//! They are marked close-on-exec immediately after creation; like the macOS
//! pipe path this is not atomic with a concurrent fork/exec in another thread.
//! On macOS the forked pty child therefore closes every descriptor above the
//! standard slots except its exec-status pipe before `execve`, so a descriptor
//! another thread was still creating cannot leak into the session; Linux
//! creates this crate's descriptors with `O_CLOEXEC` atomically.
//!
//! macOS drains: a session leader cannot finish exiting while its controlling
//! pty still holds output nobody read, so a reap waits on the master's reader;
//! and the last close of a blocking slave description waits the same way.
//! Linux waits for neither. The parent's slave description is therefore
//! non-blocking on macOS (its last close, possibly by a process another thread
//! forked, never waits), and [`launch_pty`]'s own discard path flushes the
//! slave's queues while it reaps, so an error never blocks on a drain.
//!
//! macOS: libc 0.2.191 exports no `TIOCSCTTY`, `TIOCSWINSZ` or `TIOCGWINSZ` for
//! Apple targets. They are declared below from `<sys/ttycom.h>` and checked
//! against the `_IO`/`_IOR`/`_IOW` encoding in a unit test. Native verification
//! of every line in this file is still pending on a Linux and a macOS host.

use std::ffi::{CStr, CString, OsString};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT};
use crate::unix::exit::launch_identity;
use crate::unix::fd::{last_errno, set_cloexec, set_nonblocking};
use crate::unix::launch::{owned_group, LaunchError, Launched};
use crate::unix::pipes::{write_once, ReadOutcome, WriteOutcome};
use crate::unix::poll::{wait_readable, PollWait};
use crate::unix::time::deadline_after;
use crate::Environment;

/// Largest accepted column or row count, matching the TS terminal protocol
/// (`native-terminal-protocol.ts:199`) and the Windows terminal service.
pub const MAX_GEOMETRY: u16 = 1000;

/// Terminal request codes for `ioctl(2)`.
#[cfg(target_os = "linux")]
mod request {
    pub(crate) const TIOCSCTTY: libc::Ioctl = libc::TIOCSCTTY;
    pub(crate) const TIOCSWINSZ: libc::Ioctl = libc::TIOCSWINSZ;
    pub(crate) const TIOCGWINSZ: libc::Ioctl = libc::TIOCGWINSZ;
}

/// Terminal request codes for `ioctl(2)`, from `<sys/ttycom.h>`:
/// `TIOCSCTTY _IO('t', 97)`, `TIOCSWINSZ _IOW('t', 103, struct winsize)`,
/// `TIOCGWINSZ _IOR('t', 104, struct winsize)`.
#[cfg(target_os = "macos")]
mod request {
    pub(crate) const TIOCSCTTY: libc::c_ulong = 0x2000_7461;
    pub(crate) const TIOCSWINSZ: libc::c_ulong = 0x8008_7467;
    pub(crate) const TIOCGWINSZ: libc::c_ulong = 0x4008_7468;
}

pub(crate) use request::{TIOCGWINSZ, TIOCSCTTY, TIOCSWINSZ};

fn failed(operation: &str) -> CoreError {
    CoreError::new(
        HANDLE_OPERATION_FAILED,
        format!("{operation} failed with errno {}", last_errno()),
    )
}

fn invalid(message: &str) -> CoreError {
    CoreError::new(INVALID_ARGUMENT, message.to_owned())
}

/// Terminal geometry in character cells. Both dimensions are `1..=1000`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowSize {
    cols: u16,
    rows: u16,
}

impl WindowSize {
    /// Accepts geometry inside `1..=MAX_GEOMETRY` on both axes.
    pub fn new(cols: u16, rows: u16) -> Result<Self> {
        if !(1..=MAX_GEOMETRY).contains(&cols) || !(1..=MAX_GEOMETRY).contains(&rows) {
            return Err(invalid("terminal geometry is outside 1..=1000"));
        }
        Ok(Self { cols, rows })
    }

    pub fn cols(self) -> u16 {
        self.cols
    }

    pub fn rows(self) -> u16 {
        self.rows
    }

    fn to_winsize(self) -> libc::winsize {
        libc::winsize {
            ws_row: self.rows,
            ws_col: self.cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        }
    }

    /// Converts kernel geometry, rejecting a size this protocol cannot report.
    fn from_winsize(value: &libc::winsize) -> Result<Self> {
        Self::new(value.ws_col, value.ws_row)
    }
}

/// A freshly opened pseudo-terminal pair owned by this process.
///
/// Both descriptors are close-on-exec. The slave is handed to a child only by
/// [`launch_pty`]: on Linux it is duplicated onto the child's standard
/// descriptors; on macOS, where this description is non-blocking, the child
/// opens the same terminal by path for its own blocking standard streams.
pub struct PtyPair {
    pub master: PtyMaster,
    pub slave: OwnedFd,
    /// The slave device path reported by `ttyname_r(3)`.
    pub name: String,
}

/// The non-blocking master side of a pseudo-terminal.
pub struct PtyMaster {
    fd: OwnedFd,
}

impl PtyMaster {
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    /// One read attempt; a hung-up slave (`EIO`) is [`ReadOutcome::Closed`].
    pub fn read_once(&self, buffer: &mut [u8]) -> Result<ReadOutcome> {
        pty_read_once(self.fd.as_fd(), buffer)
    }

    /// One write attempt, retrying nothing.
    pub fn write_once(&self, bytes: &[u8]) -> Result<WriteOutcome> {
        write_once(self.fd.as_fd(), bytes)
    }

    /// Applies geometry to the terminal through the master.
    pub fn resize(&self, size: WindowSize) -> Result<()> {
        set_window_size(self.fd.as_fd(), size)
    }

    pub fn window_size(&self) -> Result<WindowSize> {
        window_size(self.fd.as_fd())
    }
}

/// Opens a pseudo-terminal pair with the given geometry. The master is
/// non-blocking (on macOS the slave too); both ends are close-on-exec.
pub fn open_pty(size: WindowSize) -> Result<PtyPair> {
    let mut master: libc::c_int = -1;
    let mut slave: libc::c_int = -1;
    let mut winsize = size.to_winsize();
    // SAFETY: both out pointers are valid, `name` is null so openpty writes no
    // unbounded path, `termp` is null (kernel default line discipline) and
    // `winp` points at a live winsize for the duration of the call.
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::addr_of_mut!(winsize),
        )
    };
    if rc != 0 {
        return Err(failed("openpty"));
    }
    // SAFETY: openpty returned two fresh descriptors this process owns; each is
    // adopted exactly once, so every later failure closes both exactly once.
    let master = unsafe { OwnedFd::from_raw_fd(master) };
    let slave = unsafe { OwnedFd::from_raw_fd(slave) };
    // Not atomic with a concurrent fork/exec in another thread; see module docs.
    set_cloexec(master.as_fd(), true)?;
    set_cloexec(slave.as_fd(), true)?;
    set_nonblocking(master.as_fd(), true)?;
    // macOS: the last close of a slave description whose terminal still holds
    // unread output waits for the master to drain it, unless that description
    // is non-blocking. A process forked by another thread inherits this
    // descriptor and may make that last close, so it is non-blocking; the
    // pty child opens its own blocking description by path.
    #[cfg(target_os = "macos")]
    set_nonblocking(slave.as_fd(), true)?;
    let name = slave_name(slave.as_fd())?;
    Ok(PtyPair {
        master: PtyMaster { fd: master },
        slave,
        name,
    })
}

fn slave_name(fd: BorrowedFd<'_>) -> Result<String> {
    let mut buffer = [0 as libc::c_char; 256];
    // SAFETY: `buffer` is writable for its full length, which is passed.
    let rc = unsafe { libc::ttyname_r(fd.as_raw_fd(), buffer.as_mut_ptr(), buffer.len()) };
    if rc != 0 {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!("ttyname_r failed with errno {rc}"),
        ));
    }
    // SAFETY: on success ttyname_r wrote a NUL-terminated string into `buffer`.
    let name = unsafe { CStr::from_ptr(buffer.as_ptr()) };
    Ok(name.to_string_lossy().into_owned())
}

/// The exact raw-mode transformation, as a pure function over a termios value.
pub(crate) fn compose_raw(mut value: libc::termios) -> libc::termios {
    value.c_iflag &= !(libc::IGNBRK
        | libc::BRKINT
        | libc::PARMRK
        | libc::ISTRIP
        | libc::INLCR
        | libc::IGNCR
        | libc::ICRNL
        | libc::IXON);
    value.c_oflag &= !libc::OPOST;
    value.c_lflag &= !(libc::ECHO | libc::ECHONL | libc::ICANON | libc::ISIG | libc::IEXTEN);
    value.c_cflag &= !(libc::CSIZE | libc::PARENB);
    value.c_cflag |= libc::CS8;
    value.c_cc[libc::VMIN] = 1;
    value.c_cc[libc::VTIME] = 0;
    value
}

/// Reads the terminal attributes of `fd`.
pub(crate) fn termios(fd: BorrowedFd<'_>) -> Result<libc::termios> {
    // SAFETY: an all-zero termios is a valid out buffer for tcgetattr.
    let mut value: libc::termios = unsafe { std::mem::zeroed() };
    // SAFETY: `value` is a valid writable termios and `fd` is borrowed.
    if unsafe { libc::tcgetattr(fd.as_raw_fd(), &mut value) } != 0 {
        return Err(failed("tcgetattr"));
    }
    Ok(value)
}

/// Puts the terminal behind `fd` into raw mode and returns the applied value.
pub fn raw_termios(fd: BorrowedFd<'_>) -> Result<libc::termios> {
    let raw = compose_raw(termios(fd)?);
    // SAFETY: `raw` is a fully initialized termios and `fd` is borrowed.
    if unsafe { libc::tcsetattr(fd.as_raw_fd(), libc::TCSANOW, &raw) } != 0 {
        return Err(failed("tcsetattr"));
    }
    Ok(raw)
}

/// Applies geometry with `TIOCSWINSZ`.
pub fn set_window_size(fd: BorrowedFd<'_>, size: WindowSize) -> Result<()> {
    let winsize = size.to_winsize();
    // SAFETY: TIOCSWINSZ reads one `struct winsize` from the pointer, which is
    // live for the call.
    if unsafe { libc::ioctl(fd.as_raw_fd(), TIOCSWINSZ, &winsize) } != 0 {
        return Err(failed("ioctl(TIOCSWINSZ)"));
    }
    Ok(())
}

/// Reads geometry with `TIOCGWINSZ`.
pub fn window_size(fd: BorrowedFd<'_>) -> Result<WindowSize> {
    let mut winsize = WindowSize { cols: 1, rows: 1 }.to_winsize();
    // SAFETY: TIOCGWINSZ writes one `struct winsize` through the pointer, which
    // is live and writable for the call.
    if unsafe { libc::ioctl(fd.as_raw_fd(), TIOCGWINSZ, &mut winsize) } != 0 {
        return Err(failed("ioctl(TIOCGWINSZ)"));
    }
    WindowSize::from_winsize(&winsize)
}

/// One read attempt on either pty end. `EIO` (peer hung up) is `Closed`.
pub fn pty_read_once(fd: BorrowedFd<'_>, buffer: &mut [u8]) -> Result<ReadOutcome> {
    if buffer.is_empty() {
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
    match last_errno() {
        libc::EINTR => Ok(ReadOutcome::Interrupted),
        libc::EAGAIN => Ok(ReadOutcome::WouldBlock),
        libc::EIO => Ok(ReadOutcome::Closed),
        _ => Err(failed("read")),
    }
}

/// Everything sub-slice 1b needs to start one program on a pty slave.
pub struct PtyChildPlan {
    pub program: PathBuf,
    pub argv: Vec<OsString>,
    pub environment: Environment,
    pub cwd: Option<PathBuf>,
    pub size: WindowSize,
    pub slave: OwnedFd,
}

impl PtyChildPlan {
    /// Rejects a plan that cannot be launched, before any native effect.
    pub fn validate(&self) -> Result<()> {
        validate_parts(
            &self.program,
            &self.argv,
            &self.environment,
            self.cwd.as_deref(),
            self.size,
        )
    }
}

fn validate_parts(
    program: &Path,
    argv: &[OsString],
    environment: &Environment,
    cwd: Option<&Path>,
    size: WindowSize,
) -> Result<()> {
    if program.as_os_str().is_empty() {
        return Err(invalid("terminal program is empty"));
    }
    if program.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(invalid("terminal program contains an embedded NUL"));
    }
    match argv.first() {
        None => return Err(invalid("terminal argv is empty")),
        Some(first) if first.is_empty() => return Err(invalid("terminal argv[0] is empty")),
        Some(_) => {}
    }
    if argv.iter().any(|arg| arg.as_encoded_bytes().contains(&0)) {
        return Err(invalid("terminal argument contains an embedded NUL"));
    }
    if let Some(cwd) = cwd {
        if !cwd.is_absolute() {
            return Err(invalid("terminal working directory is not absolute"));
        }
        if cwd.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(invalid(
                "terminal working directory contains an embedded NUL",
            ));
        }
    }
    // Re-validate geometry so a value built without `WindowSize::new` cannot pass.
    WindowSize::new(size.cols, size.rows)?;
    environment.validate()
}

/// Signals whose inherited disposition is reset to the default in the child.
/// Handlers reset at exec on their own; an inherited `SIG_IGN` does not.
const RESET_SIGNALS: [libc::c_int; 10] = [
    libc::SIGHUP,
    libc::SIGINT,
    libc::SIGQUIT,
    libc::SIGPIPE,
    libc::SIGTERM,
    libc::SIGCHLD,
    libc::SIGTSTP,
    libc::SIGTTIN,
    libc::SIGTTOU,
    libc::SIGWINCH,
];

fn c_string(value: &std::ffi::OsStr, what: &str) -> std::result::Result<CString, LaunchError> {
    CString::new(value.as_bytes()).map_err(|_| LaunchError::Invalid {
        message: format!("{what} contains an embedded NUL"),
    })
}

/// A NUL-terminated pointer array over owned C strings.
struct CStrings {
    _owned: Vec<CString>,
    pointers: Vec<*const libc::c_char>,
}

impl CStrings {
    fn new(owned: Vec<CString>) -> Self {
        let mut pointers: Vec<*const libc::c_char> = owned.iter().map(|s| s.as_ptr()).collect();
        pointers.push(std::ptr::null());
        Self {
            _owned: owned,
            pointers,
        }
    }
}

fn environment_strings(environment: &Environment) -> std::result::Result<CStrings, LaunchError> {
    let entries: Vec<(OsString, OsString)> = match environment {
        Environment::Inherited => std::env::vars_os().collect(),
        Environment::Captured(entries) => entries.clone(),
    };
    let mut owned = Vec::with_capacity(entries.len());
    for (key, value) in &entries {
        let mut bytes = key.as_bytes().to_vec();
        bytes.push(b'=');
        bytes.extend_from_slice(value.as_bytes());
        owned.push(CString::new(bytes).map_err(|_| LaunchError::Invalid {
            message: "environment entry contains an embedded NUL".to_string(),
        })?);
    }
    Ok(CStrings::new(owned))
}

/// Duplicates `source` close-on-exec at or above `min_fd`.
#[cfg(target_os = "linux")]
fn dup_above(
    source: libc::c_int,
    min_fd: libc::c_int,
) -> std::result::Result<OwnedFd, LaunchError> {
    loop {
        // SAFETY: `source` is a live descriptor; the duplicate is adopted once.
        let duplicated = unsafe { libc::fcntl(source, libc::F_DUPFD_CLOEXEC, min_fd) };
        if duplicated >= 0 {
            // SAFETY: fcntl returned a fresh descriptor this process owns.
            return Ok(unsafe { OwnedFd::from_raw_fd(duplicated) });
        }
        if last_errno() != libc::EINTR {
            return Err(LaunchError::Resource {
                operation: "fcntl(F_DUPFD_CLOEXEC)",
                errno: last_errno(),
            });
        }
    }
}

/// The close-on-exec exec-status pipe; the read end is non-blocking.
fn exec_status_pipe() -> std::result::Result<(OwnedFd, OwnedFd), LaunchError> {
    let resource = |operation| LaunchError::Resource {
        operation,
        errno: last_errno(),
    };
    let mut descriptors = [0 as libc::c_int; 2];
    #[cfg(target_os = "linux")]
    // SAFETY: valid two-element out array.
    let rc = unsafe { libc::pipe2(descriptors.as_mut_ptr(), libc::O_CLOEXEC) };
    #[cfg(target_os = "macos")]
    // SAFETY: valid two-element out array.
    let rc = unsafe { libc::pipe(descriptors.as_mut_ptr()) };
    if rc != 0 {
        return Err(resource("pipe(exec-status)"));
    }
    // SAFETY: two fresh descriptors this process owns, adopted once each.
    let read = unsafe { OwnedFd::from_raw_fd(descriptors[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(descriptors[1]) };
    let flags = |error: CoreError| LaunchError::Invalid {
        message: error.to_string(),
    };
    // macOS: not atomic with a concurrent fork in another thread (module docs).
    set_cloexec(read.as_fd(), true).map_err(flags)?;
    set_cloexec(write.as_fd(), true).map_err(flags)?;
    set_nonblocking(read.as_fd(), true).map_err(flags)?;
    Ok((read, write))
}

/// Everything the child touches, allocated in the parent before `fork`.
struct PtyChildSetup {
    program: *const libc::c_char,
    argv: *const *const libc::c_char,
    envp: *const *const libc::c_char,
    cwd: *const libc::c_char,
    #[cfg(target_os = "linux")]
    slave: libc::c_int,
    winsize: libc::winsize,
    exec_status: libc::c_int,
    /// macOS: one past the highest descriptor number the child may hold,
    /// measured in the parent so the child only calls `close`.
    #[cfg(target_os = "macos")]
    descriptor_limit: libc::c_int,
    /// macOS: the slave's device path. The child opens its own blocking
    /// description of the terminal, because the parent's is non-blocking.
    #[cfg(target_os = "macos")]
    slave_path: *const libc::c_char,
}

/// Child side of the fork. Only async-signal-safe calls: close, setsid, open,
/// fcntl, ioctl, dup2, sigprocmask, sigaction, chdir, execve, write, _exit. No
/// allocation.
///
/// SAFETY: the caller must be the child of a fresh `fork` and `setup` must stay
/// valid in this address space, which holds because the parent built it first.
unsafe fn pty_child(setup: &PtyChildSetup) -> ! {
    // macOS: release every inherited descriptor first. Until it does, this
    // child holds a copy of everything the parent had open, including other
    // launches' exec-status pipes, and nothing but the standard slots and its
    // own exec-status pipe may cross `execve` whatever another thread had not
    // yet marked close-on-exec. None of these closes waits on a drain: every
    // slave description `open_pty` creates on macOS is non-blocking.
    #[cfg(target_os = "macos")]
    for descriptor in 3..setup.descriptor_limit {
        if descriptor != setup.exec_status {
            libc::close(descriptor);
        }
    }
    if libc::setsid() < 0 {
        pty_child_fail(setup.exec_status);
    }
    // Linux: the parent's (blocking) slave, duplicated above every standard
    // slot. macOS: a fresh open of the same terminal, made blocking, so the
    // child's standard streams block as programs expect while the parent's
    // description stays non-blocking (see `open_pty`). `O_NONBLOCK` only keeps
    // the open itself from waiting for carrier.
    #[cfg(target_os = "linux")]
    let terminal = setup.slave;
    #[cfg(target_os = "macos")]
    let terminal = {
        let opened = libc::open(
            setup.slave_path,
            libc::O_RDWR | libc::O_NOCTTY | libc::O_NONBLOCK,
        );
        if opened < 0 {
            pty_child_fail(setup.exec_status);
        }
        let flags = libc::fcntl(opened, libc::F_GETFL);
        if flags < 0 || libc::fcntl(opened, libc::F_SETFL, flags & !libc::O_NONBLOCK) < 0 {
            pty_child_fail(setup.exec_status);
        }
        opened
    };
    if libc::ioctl(terminal, TIOCSCTTY, 0) != 0 {
        pty_child_fail(setup.exec_status);
    }
    if libc::ioctl(terminal, TIOCSWINSZ, &setup.winsize) != 0 {
        pty_child_fail(setup.exec_status);
    }
    // One source for all three slots: no dup2 here can overwrite a source that
    // a later dup2 still needs.
    for target in 0..3 {
        if libc::dup2(terminal, target) < 0 {
            pty_child_fail(setup.exec_status);
        }
    }
    // macOS: the fresh terminal descriptor itself does not cross `execve`.
    #[cfg(target_os = "macos")]
    if terminal > 2 {
        libc::close(terminal);
    }
    let mut empty: libc::sigset_t = std::mem::zeroed();
    libc::sigemptyset(&mut empty);
    libc::sigprocmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut());
    let mut default: libc::sigaction = std::mem::zeroed();
    default.sa_sigaction = libc::SIG_DFL;
    libc::sigemptyset(&mut default.sa_mask);
    for signal in RESET_SIGNALS {
        libc::sigaction(signal, &default, std::ptr::null_mut());
    }
    if !setup.cwd.is_null() && libc::chdir(setup.cwd) != 0 {
        pty_child_fail(setup.exec_status);
    }
    libc::execve(setup.program, setup.argv, setup.envp);
    pty_child_fail(setup.exec_status)
}

/// SAFETY: child side only; writes the errno to the exec-status pipe and exits.
unsafe fn pty_child_fail(exec_status: libc::c_int) -> ! {
    let bytes = last_errno().to_le_bytes();
    libc::write(
        exec_status,
        bytes.as_ptr() as *const libc::c_void,
        bytes.len(),
    );
    libc::_exit(127)
}

/// Exec-status pipe content after the child closed or wrote its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecReport {
    Running,
    Failed(i32),
    Inconclusive,
}

/// EOF means the image is running; four bytes carry the child's errno. The
/// child's `_exit(127)` is never read as an errno.
pub(crate) fn decode_exec_report(bytes: &[u8]) -> ExecReport {
    match bytes {
        [] => ExecReport::Running,
        [a, b, c, d] => match i32::from_le_bytes([*a, *b, *c, *d]) {
            errno if errno > 0 && errno != 127 => ExecReport::Failed(errno),
            _ => ExecReport::Inconclusive,
        },
        _ => ExecReport::Inconclusive,
    }
}

fn read_exec_report(read: BorrowedFd<'_>) -> std::result::Result<Vec<u8>, LaunchError> {
    let invalid = |error: CoreError| LaunchError::Invalid {
        message: error.to_string(),
    };
    let deadline = deadline_after(5_000).map_err(invalid)?;
    let mut bytes = Vec::with_capacity(4);
    loop {
        match wait_readable(read, deadline).map_err(invalid)? {
            PollWait::Ready => {}
            PollWait::Timeout => {
                return Err(LaunchError::Resource {
                    operation: "exec-status read",
                    errno: libc::ETIMEDOUT,
                })
            }
            PollWait::Failed(errno) => {
                return Err(LaunchError::Resource {
                    operation: "poll(exec-status)",
                    errno,
                })
            }
        }
        let mut chunk = [0u8; 4];
        // SAFETY: valid buffer over the borrowed exec-status read end.
        let n = unsafe {
            libc::read(
                read.as_raw_fd(),
                chunk.as_mut_ptr() as *mut libc::c_void,
                chunk.len(),
            )
        };
        if n == 0 {
            return Ok(bytes);
        }
        if n < 0 {
            let errno = last_errno();
            if errno == libc::EINTR || errno == libc::EAGAIN {
                continue;
            }
            return Err(LaunchError::Resource {
                operation: "read(exec-status)",
                errno,
            });
        }
        bytes.extend_from_slice(&chunk[..n as usize]);
        if bytes.len() >= 4 {
            return Ok(bytes);
        }
    }
}

/// Kills and reaps a child this function just forked and could not hand over.
///
/// The slave's queues are flushed while waiting: on macOS a session leader
/// cannot finish exiting while its controlling pty holds unread output, and the
/// master is the caller's, so nothing else would drain it.
fn discard_child(pid: libc::pid_t, slave: BorrowedFd<'_>) {
    // SAFETY: `pid` is our own unreaped child; signalling and reaping it touch
    // no other process, and `slave` is a live descriptor of its terminal.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
        let mut status: libc::c_int = 0;
        loop {
            libc::tcflush(slave.as_raw_fd(), libc::TCIOFLUSH);
            let reaped = libc::waitpid(pid, &mut status, libc::WNOHANG);
            if reaped == pid || (reaped < 0 && last_errno() != libc::EINTR) {
                break;
            }
            // Killed: only the kernel's exit path remains, so this is short.
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

/// Starts the plan's program as a session leader whose controlling terminal is
/// the plan's slave, with stdio on the slave and the plan's geometry applied.
///
/// The child is its own session and process group, so the returned group token
/// is one this launch created. The parent's copy of the slave is closed on
/// return, so the master reports hang-up once the child side is gone. Any error
/// means no child remains.
pub fn launch_pty(plan: PtyChildPlan) -> std::result::Result<Launched, LaunchError> {
    plan.validate().map_err(|error| LaunchError::Invalid {
        message: error.message().to_string(),
    })?;
    let program = c_string(plan.program.as_os_str(), "program path")?;
    let argv = CStrings::new(
        plan.argv
            .iter()
            .map(|arg| c_string(arg, "argument"))
            .collect::<std::result::Result<Vec<_>, _>>()?,
    );
    let envp = environment_strings(&plan.environment)?;
    let cwd = match &plan.cwd {
        Some(path) => Some(c_string(path.as_os_str(), "cwd")?),
        None => None,
    };
    #[cfg(target_os = "linux")]
    let slave = dup_above(plan.slave.as_raw_fd(), 3)?;
    #[cfg(target_os = "macos")]
    let slave_path = slave_name(plan.slave.as_fd())
        .map_err(|error| LaunchError::Invalid {
            message: error.message().to_string(),
        })
        .and_then(|name| c_string(std::ffi::OsStr::new(&name), "slave path"))?;
    let (exec_read, exec_write) = exec_status_pipe()?;
    let setup = PtyChildSetup {
        program: program.as_ptr(),
        argv: argv.pointers.as_ptr(),
        envp: envp.pointers.as_ptr(),
        cwd: cwd
            .as_ref()
            .map_or(std::ptr::null(), |value| value.as_ptr()),
        #[cfg(target_os = "linux")]
        slave: slave.as_raw_fd(),
        winsize: plan.size.to_winsize(),
        exec_status: exec_write.as_raw_fd(),
        // SAFETY: getdtablesize has no preconditions.
        #[cfg(target_os = "macos")]
        descriptor_limit: unsafe { libc::getdtablesize() },
        #[cfg(target_os = "macos")]
        slave_path: slave_path.as_ptr(),
    };

    // SAFETY: fork has no preconditions; the child branch runs only
    // async-signal-safe code over memory prepared above and never returns.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(LaunchError::Resource {
            operation: "fork",
            errno: last_errno(),
        });
    }
    if pid == 0 {
        // SAFETY: this is the fresh child and `setup` lives in its copy.
        unsafe { pty_child(&setup) }
    }

    drop(exec_write);
    #[cfg(target_os = "linux")]
    drop(slave);
    let report = match read_exec_report(exec_read.as_fd()) {
        Ok(bytes) => decode_exec_report(&bytes),
        Err(error) => {
            discard_child(pid, plan.slave.as_fd());
            return Err(error);
        }
    };
    match report {
        ExecReport::Running => {}
        ExecReport::Failed(errno) => {
            discard_child(pid, plan.slave.as_fd());
            return Err(LaunchError::ExecFailed {
                errno,
                program: plan.program.clone(),
            });
        }
        ExecReport::Inconclusive => {
            discard_child(pid, plan.slave.as_fd());
            return Err(LaunchError::Invalid {
                message: "exec-status pipe was inconclusive".to_string(),
            });
        }
    }
    // `plan.slave` drops here, closing the parent's last slave descriptor.
    Ok(Launched {
        pid,
        identity: launch_identity(pid),
        group: owned_group(pid),
        transport: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zeroed_termios() -> libc::termios {
        // SAFETY: termios is plain old data; all-zero is a valid value.
        unsafe { std::mem::zeroed() }
    }

    #[test]
    fn raw_termios_flags_are_exact() {
        let mut cooked = zeroed_termios();
        cooked.c_iflag = libc::IGNBRK
            | libc::BRKINT
            | libc::PARMRK
            | libc::ISTRIP
            | libc::INLCR
            | libc::IGNCR
            | libc::ICRNL
            | libc::IXON
            | libc::IXANY;
        cooked.c_oflag = libc::OPOST | libc::ONLCR;
        cooked.c_lflag =
            libc::ECHO | libc::ECHONL | libc::ICANON | libc::ISIG | libc::IEXTEN | libc::ECHOE;
        cooked.c_cflag = libc::CS7 | libc::PARENB | libc::CREAD;
        cooked.c_cc[libc::VMIN] = 0;
        cooked.c_cc[libc::VTIME] = 5;

        let raw = compose_raw(cooked);

        // Only IXANY survives on input; ONLCR survives on output (OPOST off
        // disables it); ECHOE survives locally; CREAD survives on control.
        assert_eq!(raw.c_iflag, libc::IXANY);
        assert_eq!(raw.c_oflag, libc::ONLCR);
        assert_eq!(raw.c_lflag, libc::ECHOE);
        assert_eq!(raw.c_cflag, libc::CS8 | libc::CREAD);
        assert_eq!(raw.c_cc[libc::VMIN], 1);
        assert_eq!(raw.c_cc[libc::VTIME], 0);
        // Idempotent.
        let twice = compose_raw(raw);
        assert_eq!(twice.c_iflag, raw.c_iflag);
        assert_eq!(twice.c_oflag, raw.c_oflag);
        assert_eq!(twice.c_lflag, raw.c_lflag);
        assert_eq!(twice.c_cflag, raw.c_cflag);
    }

    #[test]
    fn window_size_round_trips() {
        for (cols, rows) in [(1, 1), (80, 24), (1000, 1000), (132, 43)] {
            let size = WindowSize::new(cols, rows).unwrap();
            let kernel = size.to_winsize();
            assert_eq!((kernel.ws_col, kernel.ws_row), (cols, rows));
            assert_eq!((kernel.ws_xpixel, kernel.ws_ypixel), (0, 0));
            assert_eq!(WindowSize::from_winsize(&kernel).unwrap(), size);
        }
        for (cols, rows) in [(0, 24), (80, 0), (1001, 24), (80, 1001), (0, 0)] {
            assert!(WindowSize::new(cols, rows).is_err(), "{cols}x{rows}");
        }
        let oversized = libc::winsize {
            ws_row: 2000,
            ws_col: 80,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert!(WindowSize::from_winsize(&oversized).is_err());
    }

    #[test]
    fn child_plan_rejects_invalid_input() {
        let size = WindowSize::new(80, 24).unwrap();
        let env = Environment::Captured(vec![]);
        let root = Path::new("/");
        let argv = |items: &[&str]| items.iter().map(OsString::from).collect::<Vec<_>>();
        let ok = validate_parts(Path::new("/bin/sh"), &argv(&["sh"]), &env, Some(root), size);
        assert!(ok.is_ok());
        assert!(validate_parts(Path::new("/bin/sh"), &argv(&["sh"]), &env, None, size).is_ok());

        let cases: Vec<(&str, Result<()>)> = vec![
            (
                "empty program",
                validate_parts(Path::new(""), &argv(&["sh"]), &env, None, size),
            ),
            (
                "empty argv",
                validate_parts(Path::new("/bin/sh"), &[], &env, None, size),
            ),
            (
                "empty argv0",
                validate_parts(Path::new("/bin/sh"), &argv(&[""]), &env, None, size),
            ),
            (
                "nul argument",
                validate_parts(
                    Path::new("/bin/sh"),
                    &argv(&["sh", "a\0b"]),
                    &env,
                    None,
                    size,
                ),
            ),
            (
                "relative cwd",
                validate_parts(
                    Path::new("/bin/sh"),
                    &argv(&["sh"]),
                    &env,
                    Some(Path::new("tmp")),
                    size,
                ),
            ),
            (
                "out-of-range geometry",
                validate_parts(
                    Path::new("/bin/sh"),
                    &argv(&["sh"]),
                    &env,
                    None,
                    WindowSize { cols: 0, rows: 24 },
                ),
            ),
            (
                "empty environment key",
                validate_parts(
                    Path::new("/bin/sh"),
                    &argv(&["sh"]),
                    &Environment::Captured(vec![(OsString::new(), OsString::from("v"))]),
                    None,
                    size,
                ),
            ),
        ];
        for (label, result) in cases {
            let error = result.expect_err(label);
            assert_eq!(error.code(), INVALID_ARGUMENT, "{label}");
        }
    }

    /// The local Apple constants match the `<sys/ioccom.h>` encoding:
    /// `_IOC(inout, group, num, len) = inout | ((len & 0x1fff) << 16) | (group << 8) | num`.
    #[cfg(target_os = "macos")]
    #[test]
    fn apple_ioctl_requests_match_ioccom_encoding() {
        const IOC_VOID: libc::c_ulong = 0x2000_0000;
        const IOC_OUT: libc::c_ulong = 0x4000_0000;
        const IOC_IN: libc::c_ulong = 0x8000_0000;
        let ioc = |inout: libc::c_ulong, num: libc::c_ulong, len: usize| {
            inout | (((len as libc::c_ulong) & 0x1fff) << 16) | ((b't' as libc::c_ulong) << 8) | num
        };
        let winsize = std::mem::size_of::<libc::winsize>();
        assert_eq!(winsize, 8);
        assert_eq!(TIOCSCTTY, ioc(IOC_VOID, 97, 0));
        assert_eq!(TIOCSWINSZ, ioc(IOC_IN, 103, winsize));
        assert_eq!(TIOCGWINSZ, ioc(IOC_OUT, 104, winsize));
    }

    // Native tests: real pseudo-terminals. Compiled for Linux and macOS, run on
    // the native qualification hosts named in the M3 packet.
    mod native {
        use super::*;
        use crate::unix::poll::{wait_readable, PollWait};
        use crate::unix::time::deadline_after;

        fn pair() -> PtyPair {
            open_pty(WindowSize::new(80, 24).unwrap()).unwrap()
        }

        fn read_until(fd: BorrowedFd<'_>, want: usize) -> Vec<u8> {
            let deadline = deadline_after(5_000).unwrap();
            let mut out = Vec::new();
            let mut buffer = [0u8; 256];
            while out.len() < want {
                match wait_readable(fd, deadline).unwrap() {
                    PollWait::Ready => {}
                    other => panic!("not readable before deadline: {other:?}"),
                }
                match pty_read_once(fd, &mut buffer).unwrap() {
                    ReadOutcome::Data(n) => out.extend_from_slice(&buffer[..n]),
                    ReadOutcome::WouldBlock | ReadOutcome::Interrupted => {}
                    ReadOutcome::Closed => panic!("closed after {out:?}"),
                }
            }
            out
        }

        fn write_all(master: &PtyMaster, bytes: &[u8]) {
            let mut sent = 0;
            while sent < bytes.len() {
                match master.write_once(&bytes[sent..]).unwrap() {
                    WriteOutcome::Written(n) => sent += n,
                    WriteOutcome::WouldBlock | WriteOutcome::Interrupted => {}
                    WriteOutcome::Closed => panic!("master closed"),
                }
            }
        }

        #[test]
        fn openpty_pair_is_live() {
            let pair = pair();
            assert!(pair.name.starts_with("/dev/"), "{}", pair.name);
            assert!(crate::unix::fd::cloexec(pair.master.as_fd()).unwrap());
            assert!(crate::unix::fd::cloexec(pair.slave.as_fd()).unwrap());
            // SAFETY: isatty only inspects the borrowed descriptor.
            assert_eq!(unsafe { libc::isatty(pair.slave.as_raw_fd()) }, 1);
            assert_eq!(
                pair.master.window_size().unwrap(),
                WindowSize::new(80, 24).unwrap()
            );
            // Nothing written yet: the non-blocking master would block.
            let mut buffer = [0u8; 16];
            assert_eq!(
                pair.master.read_once(&mut buffer).unwrap(),
                ReadOutcome::WouldBlock
            );
        }

        #[test]
        fn raw_mode_disables_echo_and_canonical() {
            let pair = pair();
            let applied = raw_termios(pair.slave.as_fd()).unwrap();
            let live = termios(pair.slave.as_fd()).unwrap();
            assert_eq!(live.c_lflag & (libc::ECHO | libc::ICANON), 0);
            assert_eq!(live.c_lflag, applied.c_lflag);
            // No newline: canonical mode would hold these bytes; raw mode
            // delivers them at once.
            write_all(&pair.master, b"abc");
            assert_eq!(read_until(pair.slave.as_fd(), 3), b"abc");
            // Echo is off, so nothing comes back on the master.
            let deadline = deadline_after(200).unwrap();
            assert_eq!(
                wait_readable(pair.master.as_fd(), deadline).unwrap(),
                PollWait::Timeout
            );
        }

        #[test]
        fn resize_is_visible_on_the_slave() {
            // SIGWINCH needs a session leader with this controlling terminal;
            // that arrives with the child launch in 1b. Here the applied size
            // is read back through the slave.
            let pair = pair();
            let size = WindowSize::new(132, 43).unwrap();
            pair.master.resize(size).unwrap();
            assert_eq!(window_size(pair.slave.as_fd()).unwrap(), size);
            assert_eq!(pair.master.window_size().unwrap(), size);
        }

        #[test]
        fn master_write_reaches_slave_read() {
            let pair = pair();
            write_all(&pair.master, b"ping\n");
            let got = read_until(pair.slave.as_fd(), 5);
            assert_eq!(got, b"ping\n");
        }

        #[test]
        fn closing_the_master_hangs_up_the_slave() {
            let PtyPair { master, slave, .. } = pair();
            set_nonblocking(slave.as_fd(), true).unwrap();
            drop(master);
            let deadline = deadline_after(5_000).unwrap();
            assert_eq!(
                wait_readable(slave.as_fd(), deadline).unwrap(),
                PollWait::Ready
            );
            let mut buffer = [0u8; 16];
            assert_eq!(
                pty_read_once(slave.as_fd(), &mut buffer).unwrap(),
                ReadOutcome::Closed
            );
        }

        #[test]
        fn closing_the_slave_hangs_up_the_master() {
            let PtyPair { master, slave, .. } = pair();
            drop(slave);
            let deadline = deadline_after(5_000).unwrap();
            assert_eq!(
                wait_readable(master.as_fd(), deadline).unwrap(),
                PollWait::Ready
            );
            let mut buffer = [0u8; 16];
            assert_eq!(master.read_once(&mut buffer).unwrap(), ReadOutcome::Closed);
        }

        use crate::unix::exit::{ChildHandle, ExitFact, Observed};

        fn sh_plan(pair: PtyPair, script: &str) -> (PtyMaster, PtyChildPlan) {
            let PtyPair { master, slave, .. } = pair;
            let plan = PtyChildPlan {
                program: PathBuf::from("/bin/sh"),
                argv: vec!["sh".into(), "-c".into(), script.into()],
                environment: Environment::Inherited,
                cwd: Some(PathBuf::from("/")),
                size: WindowSize::new(80, 24).unwrap(),
                slave,
            };
            (master, plan)
        }

        /// Reads the master until `needle` appears or the child side hangs up.
        fn read_master_until(master: &PtyMaster, needle: &str) -> String {
            let deadline = deadline_after(10_000).unwrap();
            let mut out = Vec::new();
            let mut buffer = [0u8; 512];
            while !String::from_utf8_lossy(&out).contains(needle) {
                match wait_readable(master.as_fd(), deadline).unwrap() {
                    PollWait::Ready => {}
                    other => panic!("no {needle:?} before deadline: {other:?}, got {out:?}"),
                }
                match master.read_once(&mut buffer).unwrap() {
                    ReadOutcome::Data(n) => out.extend_from_slice(&buffer[..n]),
                    ReadOutcome::WouldBlock | ReadOutcome::Interrupted => {}
                    ReadOutcome::Closed => break,
                }
            }
            String::from_utf8_lossy(&out).into_owned()
        }

        fn exit_code(launched: Launched) -> ExitFact {
            let mut child = ChildHandle::from_launched(launched);
            match child.observe(deadline_after(10_000).unwrap()).unwrap() {
                Observed::Exited(fact) => fact,
                other => panic!("child did not exit: {other:?}"),
            }
        }

        #[test]
        fn launch_pty_runs_the_child_on_its_controlling_terminal() {
            let (master, plan) = sh_plan(pair(), "tty; stty size; pwd; echo done");
            let launched = launch_pty(plan).unwrap();
            assert!(launched.group.is_some());
            // Read through the final line ending: on macOS the session leader's
            // exit waits for every queued byte to be read.
            let text = read_master_until(&master, "done\r\n");
            assert!(text.contains("/dev/"), "{text}");
            assert!(text.contains("24 80"), "{text}");
            assert!(text.contains("\r\n/\r\n"), "{text}");
            assert_eq!(exit_code(launched), ExitFact::Exited { code: 0 });
        }

        #[test]
        fn launch_pty_reports_exec_failure_without_a_child() {
            // Keep the master open so Linux does not hang up the slave before exec.
            let PtyPair {
                master: _master,
                slave,
                ..
            } = pair();
            let plan = PtyChildPlan {
                program: PathBuf::from("/nonexistent/node-repl-pty-probe"),
                argv: vec!["probe".into()],
                environment: Environment::Captured(vec![]),
                cwd: None,
                size: WindowSize::new(80, 24).unwrap(),
                slave,
            };
            match launch_pty(plan) {
                Err(LaunchError::ExecFailed { errno, .. }) => assert_eq!(errno, libc::ENOENT),
                other => panic!("expected ExecFailed, got {other:?}"),
            }
        }

        #[test]
        fn resize_raises_sigwinch_in_the_session_leader() {
            let (master, plan) = sh_plan(
                pair(),
                "trap 'stty size; exit 0' WINCH; echo ready; while :; do sleep 0.05; done",
            );
            let launched = launch_pty(plan).unwrap();
            let pid = launched.pid;
            // SAFETY: getsid/getpgid only query our own live child.
            assert_eq!(unsafe { libc::getsid(pid) }, pid);
            assert_eq!(unsafe { libc::getpgid(pid) }, pid);
            read_master_until(&master, "ready");
            master.resize(WindowSize::new(132, 43).unwrap()).unwrap();
            let text = read_master_until(&master, "43 132\r\n");
            assert!(text.contains("43 132"), "{text}");
            assert_eq!(exit_code(launched), ExitFact::Exited { code: 0 });
        }

        #[test]
        fn child_exit_hangs_up_the_master() {
            let (master, plan) = sh_plan(pair(), "exit 7");
            let launched = launch_pty(plan).unwrap();
            assert_eq!(exit_code(launched), ExitFact::Exited { code: 7 });
            let deadline = deadline_after(5_000).unwrap();
            assert_eq!(
                wait_readable(master.as_fd(), deadline).unwrap(),
                PollWait::Ready
            );
            let mut buffer = [0u8; 64];
            loop {
                match master.read_once(&mut buffer).unwrap() {
                    ReadOutcome::Closed => break,
                    ReadOutcome::Data(_) | ReadOutcome::Interrupted => {}
                    ReadOutcome::WouldBlock => panic!("master not hung up"),
                }
            }
        }
    }

    #[test]
    fn exec_report_decodes_exactly() {
        assert_eq!(decode_exec_report(&[]), ExecReport::Running);
        assert_eq!(
            decode_exec_report(&libc::ENOENT.to_le_bytes()),
            ExecReport::Failed(libc::ENOENT)
        );
        assert_eq!(
            decode_exec_report(&127i32.to_le_bytes()),
            ExecReport::Inconclusive
        );
        assert_eq!(
            decode_exec_report(&0i32.to_le_bytes()),
            ExecReport::Inconclusive
        );
        assert_eq!(
            decode_exec_report(&(-1i32).to_le_bytes()),
            ExecReport::Inconclusive
        );
        assert_eq!(decode_exec_report(&[1, 2]), ExecReport::Inconclusive);
    }
}
