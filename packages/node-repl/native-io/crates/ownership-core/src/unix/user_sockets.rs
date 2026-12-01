// SPDX-License-Identifier: Apache-2.0

//! Duplex Unix-domain endpoints for the Unix foundation.
//!
//! This is the Unix counterpart of the Windows user-pipe surface: a listener
//! that owns one path, non-blocking accept and connect, and a connected socket
//! that carries the existing frame, credit and close rules. FIFO (one-way) and
//! message framing are deliberately absent; both stay unsupported.
//!
//! Every descriptor this module creates is close-on-exec and non-blocking. The
//! listener removes only the path it bound; a failed bind never unlinks
//! anything. Peer credentials are reported where the platform supplies them and
//! stay absent otherwise.
//!
//! Error codes reuse the Windows pipe code strings so the worker's existing map
//! applies unchanged: missing, busy, broken, name-in-use, deadline and a path
//! bound refusal.

use std::mem::{offset_of, size_of};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use crate::error::{CoreError, Result, INVALID_ARGUMENT};
use crate::unix::fd::last_errno;
use crate::unix::pipes::{read_once, ReadOutcome};

pub const PIPE_NAME_IN_USE: &str = "NATIVE_PIPE_NAME_IN_USE";
pub const PIPE_ENDPOINT_MISSING: &str = "NATIVE_PIPE_ENDPOINT_MISSING";
pub const PIPE_ENDPOINT_BUSY: &str = "NATIVE_PIPE_ENDPOINT_BUSY";
pub const PIPE_ENDPOINT_BROKEN: &str = "NATIVE_PIPE_ENDPOINT_BROKEN";
pub const PIPE_DEADLINE_EXPIRED: &str = "NATIVE_PIPE_DEADLINE_EXPIRED";
pub const PIPE_PATH_LIMIT: &str = "NATIVE_PIPE_PATH_LIMIT";
pub const PIPE_PEER_MISMATCH: &str = "NATIVE_PIPE_PEER_MISMATCH";

/// Largest byte sequence a path may occupy in `sun_path`, excluding the NUL.
pub fn max_path_bytes() -> usize {
    size_of::<libc::sockaddr_un>() - offset_of!(libc::sockaddr_un, sun_path) - 1
}

/// Facts the private-directory check needs. The production probe reads them
/// with `lstat`; a scripted probe supplies them in tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryFacts {
    pub is_dir: bool,
    pub is_symlink: bool,
    pub uid: u32,
    /// Permission and special bits, `st_mode & 0o7777`.
    pub mode: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreateError {
    /// The path already exists; the caller validates it instead.
    Exists,
    Other,
}

pub(crate) trait DirectoryProbe {
    fn lstat(&self, path: &Path) -> Option<DirectoryFacts>;
    fn create(&self, path: &Path) -> std::result::Result<(), CreateError>;
}

pub(crate) struct SystemProbe;

impl DirectoryProbe for SystemProbe {
    fn lstat(&self, path: &Path) -> Option<DirectoryFacts> {
        let bytes = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut facts: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `bytes` is a valid NUL-terminated path and `facts` is a valid
        // out buffer for `lstat`. `lstat` never follows a symlink.
        if unsafe { libc::lstat(bytes.as_ptr(), &mut facts) } != 0 {
            return None;
        }
        let format = facts.st_mode & libc::S_IFMT;
        Some(DirectoryFacts {
            is_dir: format == libc::S_IFDIR,
            is_symlink: format == libc::S_IFLNK,
            uid: facts.st_uid as u32,
            mode: (facts.st_mode & 0o7777) as u32,
        })
    }

    fn create(&self, path: &Path) -> std::result::Result<(), CreateError> {
        let Ok(bytes) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
            return Err(CreateError::Other);
        };
        // SAFETY: `bytes` is a valid NUL-terminated path.
        if unsafe { libc::mkdir(bytes.as_ptr(), 0o700) } == 0 {
            return Ok(());
        }
        if last_errno() == libc::EEXIST {
            Err(CreateError::Exists)
        } else {
            Err(CreateError::Other)
        }
    }
}

fn current_uid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    unsafe { libc::geteuid() as u32 }
}

/// A directory used for `local` endpoint paths must be a real directory owned
/// by this user with exactly mode 0700. Any deviation is refused with a message
/// naming the failed check; nothing is chmodded and no symlink is followed.
pub(crate) fn validate_private_directory(
    path: &Path,
    user: u32,
    probe: &dyn DirectoryProbe,
) -> std::result::Result<(), String> {
    let Some(facts) = probe.lstat(path) else {
        return Err(format!("{} does not exist", path.display()));
    };
    if facts.is_symlink {
        return Err(format!("{} is a symlink", path.display()));
    }
    if !facts.is_dir {
        return Err(format!("{} is not a directory", path.display()));
    }
    if facts.uid != user {
        return Err(format!(
            "{} is owned by uid {}, not this process uid {}",
            path.display(),
            facts.uid,
            user
        ));
    }
    if facts.mode != 0o700 {
        return Err(format!(
            "{} has mode {:04o}, expected 0700",
            path.display(),
            facts.mode
        ));
    }
    Ok(())
}

/// Chooses the directory for `local` endpoint paths. `XDG_RUNTIME_DIR` is used
/// only when it already validates; otherwise a per-user directory is created
/// with 0700 and then validated the same way.
pub(crate) fn resolve_private_directory(
    xdg: Option<&Path>,
    fallback_root: &Path,
    user: u32,
    probe: &dyn DirectoryProbe,
) -> std::result::Result<PathBuf, String> {
    if let Some(xdg) = xdg {
        if validate_private_directory(xdg, user, probe).is_ok() {
            return Ok(xdg.to_path_buf());
        }
    }
    let fallback = fallback_root.join(format!("node-repl-{user}"));
    match probe.create(&fallback) {
        Ok(()) | Err(CreateError::Exists) => {}
        Err(CreateError::Other) => {
            return Err(format!(
                "could not create the private directory {}",
                fallback.display()
            ));
        }
    }
    validate_private_directory(&fallback, user, probe)?;
    Ok(fallback)
}

/// The production entry point for the worker.
pub fn private_endpoint_directory() -> Result<PathBuf> {
    let xdg = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    resolve_private_directory(
        xdg.as_deref(),
        &std::env::temp_dir(),
        current_uid(),
        &SystemProbe,
    )
    .map_err(|message| CoreError::new(PIPE_ENDPOINT_BROKEN, message))
}

/// What `lstat` found at a bind target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExistingEntry {
    Absent,
    /// A socket entry together with its owner.
    Socket {
        uid: u32,
    },
    /// A regular file, directory, symlink or anything else.
    Other,
}

/// Whether a stale socket path still has a listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListenerProbe {
    Live,
    Refused,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindDecision {
    Bind,
    ClearAndBind,
    Refuse,
}

/// A path may be cleared only when it is a socket this user owns and a connect
/// attempt is refused. Everything else is a refusal, including a live listener,
/// another owner, another file type and an inconclusive probe.
pub(crate) fn bind_decision(entry: ExistingEntry, probe: ListenerProbe, user: u32) -> BindDecision {
    match (entry, probe) {
        (ExistingEntry::Absent, _) => BindDecision::Bind,
        (ExistingEntry::Socket { uid }, ListenerProbe::Refused) if uid == user => {
            BindDecision::ClearAndBind
        }
        _ => BindDecision::Refuse,
    }
}

/// Refuses a peer that is not this user. Missing credentials are a refusal too:
/// both selected targets can report them, so absence is not proof of ownership.
pub(crate) fn verify_peer_uid(
    peer: Option<SocketPeer>,
    user: u32,
) -> std::result::Result<(), String> {
    match peer {
        Some(peer) if peer.uid == user => Ok(()),
        Some(peer) => Err(format!(
            "endpoint peer uid {} is not this process uid {}",
            peer.uid, user
        )),
        None => Err("endpoint peer credentials are unavailable".to_string()),
    }
}

fn classify_existing(path: &Path) -> ExistingEntry {
    let bytes = match std::ffi::CString::new(path.as_os_str().as_bytes()) {
        Ok(bytes) => bytes,
        Err(_) => return ExistingEntry::Other,
    };
    let mut facts: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `bytes` is a valid path and `facts` is a valid out buffer.
    if unsafe { libc::lstat(bytes.as_ptr(), &mut facts) } != 0 {
        return if last_errno() == libc::ENOENT {
            ExistingEntry::Absent
        } else {
            ExistingEntry::Other
        };
    }
    if facts.st_mode & libc::S_IFMT == libc::S_IFSOCK {
        ExistingEntry::Socket {
            uid: facts.st_uid as u32,
        }
    } else {
        ExistingEntry::Other
    }
}

fn socket_is_live(path: &Path) -> ListenerProbe {
    let bytes = match validate_path(path) {
        Ok(bytes) => bytes,
        Err(_) => return ListenerProbe::Unknown,
    };
    let fd = match new_socket() {
        Ok(fd) => fd,
        Err(_) => return ListenerProbe::Unknown,
    };
    let (address, length) = address(&bytes);
    // SAFETY: `address` is a valid sockaddr_un of `length` bytes.
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            &address as *const libc::sockaddr_un as *const libc::sockaddr,
            length,
        )
    };
    if rc == 0 {
        return ListenerProbe::Live;
    }
    match last_errno() {
        libc::EINPROGRESS | libc::EALREADY | libc::EAGAIN => ListenerProbe::Live,
        libc::ECONNREFUSED => ListenerProbe::Refused,
        _ => ListenerProbe::Unknown,
    }
}

/// One write attempt against a connected socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketWrite {
    Written(usize),
    Closed,
    WouldBlock,
    Interrupted,
}

/// Who is on the other end, as far as the platform reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketPeer {
    pub pid: Option<u32>,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug)]
pub enum AcceptPoll {
    Connected(Box<UserSocketConnection>),
    Pending,
}

#[derive(Debug)]
pub enum ConnectPoll {
    Connected(Box<UserSocketConnection>),
    Pending,
}

fn error(code: &'static str, operation: &str, detail: &str) -> CoreError {
    CoreError::new(
        code,
        format!("{operation} failed with errno {}: {detail}", last_errno()),
    )
}

fn validate_path(path: &Path) -> Result<Vec<u8>> {
    let bytes = path.as_os_str().as_bytes().to_vec();
    if bytes.is_empty() {
        return Err(CoreError::new(INVALID_ARGUMENT, "the socket path is empty"));
    }
    if bytes.contains(&0) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the socket path contains a NUL byte",
        ));
    }
    if bytes.len() > max_path_bytes() {
        return Err(CoreError::new(
            PIPE_PATH_LIMIT,
            format!(
                "the socket path is {} bytes; this target allows at most {}",
                bytes.len(),
                max_path_bytes()
            ),
        ));
    }
    Ok(bytes)
}

#[cfg(target_os = "linux")]
fn new_socket() -> Result<OwnedFd> {
    // SAFETY: the arguments are the fixed stream-socket pair used below.
    let fd = unsafe {
        libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
    };
    if fd < 0 {
        return Err(error(PIPE_ENDPOINT_BROKEN, "socket", ""));
    }
    // SAFETY: `socket` returned a fresh descriptor this process owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "macos")]
fn new_socket() -> Result<OwnedFd> {
    use std::os::fd::OwnedFd as _OwnedFd;
    // SAFETY: the arguments are the fixed stream-socket pair used below.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(error(PIPE_ENDPOINT_BROKEN, "socket", ""));
    }
    // SAFETY: `socket` returned a fresh descriptor this process owns.
    let owned = unsafe { _OwnedFd::from_raw_fd(fd) };
    // Not atomic with a concurrent fork/exec; see `unix::fd` module docs.
    crate::unix::fd::set_cloexec(owned.as_fd(), true)?;
    crate::unix::fd::set_nonblocking(owned.as_fd(), true)?;
    Ok(owned)
}

fn address(bytes: &[u8]) -> (libc::sockaddr_un, libc::socklen_t) {
    let mut address: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    let path_offset = offset_of!(libc::sockaddr_un, sun_path);
    #[cfg(target_os = "macos")]
    {
        address.sun_len = (path_offset + bytes.len() + 1) as u8;
        address.sun_family = libc::AF_UNIX as u8;
    }
    #[cfg(target_os = "linux")]
    {
        address.sun_family = libc::AF_UNIX as u16;
    }
    address.sun_path[..bytes.len()]
        .iter_mut()
        .zip(bytes)
        .for_each(|(slot, byte)| *slot = *byte as libc::c_char);
    (address, (path_offset + bytes.len() + 1) as libc::socklen_t)
}

/// One owned listening socket and the path it bound.
#[derive(Debug)]
pub struct UserSocketListener {
    fd: OwnedFd,
    path: PathBuf,
}

impl UserSocketListener {
    /// Binds `path` and starts listening. An absent path is bound directly. A
    /// socket this user owns is cleared only when a connect probe is refused;
    /// any other entry, a live listener, another owner or an inconclusive probe
    /// is refused. Only a path this call successfully bound is ever unlinked.
    pub fn bind(path: &Path, backlog: i32) -> Result<Self> {
        let bytes = validate_path(path)?;
        let entry = classify_existing(path);
        let probe = match entry {
            ExistingEntry::Socket { .. } => socket_is_live(path),
            _ => ListenerProbe::Unknown,
        };
        match bind_decision(entry, probe, current_uid()) {
            BindDecision::Bind => {}
            BindDecision::ClearAndBind => {
                let stale = std::ffi::CString::new(bytes.clone())
                    .map_err(|_| CoreError::new(INVALID_ARGUMENT, "socket path"))?;
                // SAFETY: the exact stale socket this user owns inside its own
                // private directory.
                unsafe {
                    libc::unlink(stale.as_ptr());
                }
            }
            BindDecision::Refuse => {
                return Err(CoreError::new(
                    PIPE_NAME_IN_USE,
                    format!(
                        "{} already exists and is not a stale socket of this user",
                        path.display()
                    ),
                ));
            }
        }
        let fd = new_socket()?;
        let (address, length) = address(&bytes);
        // SAFETY: `address` is a valid sockaddr_un of `length` bytes.
        let bound = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                &address as *const libc::sockaddr_un as *const libc::sockaddr,
                length,
            )
        };
        if bound != 0 {
            let code = match last_errno() {
                libc::EADDRINUSE => PIPE_NAME_IN_USE,
                libc::ENOENT | libc::ENOTDIR => INVALID_ARGUMENT,
                _ => PIPE_ENDPOINT_BROKEN,
            };
            return Err(error(code, "bind", &path.display().to_string()));
        }
        // SAFETY: the socket is bound and owned here.
        let listening = unsafe { libc::listen(fd.as_raw_fd(), backlog.clamp(1, 254)) };
        if listening != 0 {
            // SAFETY: `unlink` on the exact path this call bound.
            unsafe {
                libc::unlink(
                    std::ffi::CString::new(bytes)
                        .map_err(|_| CoreError::new(INVALID_ARGUMENT, "socket path"))?
                        .as_ptr(),
                );
            }
            return Err(error(PIPE_ENDPOINT_BROKEN, "listen", ""));
        }
        Ok(Self {
            fd,
            path: path.to_path_buf(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// One non-blocking accept attempt.
    pub fn accept(&self) -> Result<AcceptPoll> {
        #[cfg(target_os = "linux")]
        // SAFETY: null addresses are allowed for accept and the flags close the
        // returned descriptor and make it non-blocking.
        let fd = unsafe {
            libc::accept4(
                self.fd.as_raw_fd(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            )
        };
        #[cfg(target_os = "macos")]
        // SAFETY: null addresses are allowed for accept.
        let fd = unsafe {
            libc::accept(
                self.fd.as_raw_fd(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        if fd >= 0 {
            #[cfg(target_os = "macos")]
            {
                // SAFETY: `accept` returned a fresh descriptor this process owns.
                let owned = unsafe { OwnedFd::from_raw_fd(fd) };
                crate::unix::fd::set_cloexec(owned.as_fd(), true)?;
                crate::unix::fd::set_nonblocking(owned.as_fd(), true)?;
                return Ok(AcceptPoll::Connected(Box::new(UserSocketConnection {
                    fd: owned,
                })));
            }
            #[cfg(target_os = "linux")]
            {
                // SAFETY: `accept4` returned a fresh descriptor this process owns.
                let owned = unsafe { OwnedFd::from_raw_fd(fd) };
                return Ok(AcceptPoll::Connected(Box::new(UserSocketConnection {
                    fd: owned,
                })));
            }
        }
        match last_errno() {
            libc::EAGAIN | libc::EINTR | libc::ECONNABORTED => Ok(AcceptPoll::Pending),
            _ => Err(error(PIPE_ENDPOINT_BROKEN, "accept", "")),
        }
    }

    /// Removes the path this listener bound. Idempotent.
    pub fn unlink(&mut self) {
        if self.path.as_os_str().is_empty() {
            return;
        }
        if let Ok(bytes) = validate_path(&self.path) {
            if let Ok(path) = std::ffi::CString::new(bytes) {
                // SAFETY: `unlink` on the exact path this listener bound.
                unsafe {
                    libc::unlink(path.as_ptr());
                }
            }
        }
        self.path = PathBuf::new();
    }
}

impl Drop for UserSocketListener {
    fn drop(&mut self) {
        self.unlink();
    }
}

/// A connect request that may still be in progress.
#[derive(Debug)]
pub struct UserSocketConnector {
    fd: Option<OwnedFd>,
    path: PathBuf,
}

impl UserSocketConnector {
    /// Starts a non-blocking connect.
    pub fn start(path: &Path) -> Result<Self> {
        let bytes = validate_path(path)?;
        let fd = new_socket()?;
        let connector = Self {
            fd: Some(fd),
            path: path.to_path_buf(),
        };
        let (address, length) = address(&bytes);
        // SAFETY: `address` is a valid sockaddr_un of `length` bytes.
        let connected = unsafe {
            libc::connect(
                connector.fd.as_ref().expect("fd").as_raw_fd(),
                &address as *const libc::sockaddr_un as *const libc::sockaddr,
                length,
            )
        };
        if connected == 0 {
            return Ok(connector);
        }
        match last_errno() {
            libc::EINPROGRESS | libc::EALREADY | libc::EAGAIN | libc::EINTR => Ok(connector),
            libc::ENOENT | libc::ENOTDIR => Err(error(PIPE_ENDPOINT_MISSING, "connect", "")),
            libc::ECONNREFUSED => Err(error(PIPE_ENDPOINT_BUSY, "connect", "")),
            _ => Err(error(PIPE_ENDPOINT_BROKEN, "connect", "")),
        }
    }

    /// One non-blocking connect completion attempt.
    pub fn poll(&mut self) -> Result<ConnectPoll> {
        let Some(fd) = self.fd.as_ref() else {
            return Ok(ConnectPoll::Pending);
        };
        let bytes = validate_path(&self.path)?;
        let (address, length) = address(&bytes);
        // SAFETY: `address` is a valid sockaddr_un of `length` bytes.
        let rc = unsafe {
            libc::connect(
                fd.as_raw_fd(),
                &address as *const libc::sockaddr_un as *const libc::sockaddr,
                length,
            )
        };
        if rc == 0 {
            let owned = self.fd.take().expect("fd");
            return connected(owned);
        }
        match last_errno() {
            libc::EISCONN => {
                let owned = self.fd.take().expect("fd");
                connected(owned)
            }
            libc::EALREADY | libc::EINPROGRESS | libc::EAGAIN | libc::EINTR => {
                Ok(ConnectPoll::Pending)
            }
            libc::ENOENT | libc::ENOTDIR => Err(error(PIPE_ENDPOINT_MISSING, "connect", "")),
            libc::ECONNREFUSED => Err(error(PIPE_ENDPOINT_BUSY, "connect", "")),
            _ => Err(error(PIPE_ENDPOINT_BROKEN, "connect", "")),
        }
    }
}

fn connected(fd: OwnedFd) -> Result<ConnectPoll> {
    let connection = UserSocketConnection { fd };
    verify_peer_uid(connection.peer(), current_uid())
        .map_err(|message| CoreError::new(PIPE_PEER_MISMATCH, message))?;
    Ok(ConnectPoll::Connected(Box::new(connection)))
}

/// A connected duplex socket.
#[derive(Debug)]
pub struct UserSocketConnection {
    fd: OwnedFd,
}

impl UserSocketConnection {
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    /// One bounded read attempt, exactly the pipe read semantics.
    pub fn read_once(&self, buffer: &mut [u8]) -> Result<ReadOutcome> {
        read_once(self.fd.as_fd(), buffer)
    }

    /// One bounded write attempt.
    pub fn write_once(&self, bytes: &[u8]) -> Result<SocketWrite> {
        let outcome = crate::unix::pipes::write_once(self.fd.as_fd(), bytes)?;
        Ok(match outcome {
            crate::unix::pipes::WriteOutcome::Written(written) => SocketWrite::Written(written),
            crate::unix::pipes::WriteOutcome::Closed => SocketWrite::Closed,
            crate::unix::pipes::WriteOutcome::WouldBlock => SocketWrite::WouldBlock,
            crate::unix::pipes::WriteOutcome::Interrupted => SocketWrite::Interrupted,
        })
    }

    /// Best-effort half-close of the writing direction.
    pub fn shutdown_write(&self) {
        // SAFETY: the descriptor is owned and live; a refused shutdown is
        // reported by the next write, not fabricated here.
        unsafe {
            libc::shutdown(self.fd.as_raw_fd(), libc::SHUT_WR);
        }
    }

    /// Whatever the platform reports about the peer.
    pub fn peer(&self) -> Option<SocketPeer> {
        #[cfg(target_os = "linux")]
        {
            let mut credential: libc::ucred = unsafe { std::mem::zeroed() };
            let mut length = size_of::<libc::ucred>() as libc::socklen_t;
            // SAFETY: `credential` is a valid output buffer of `length` bytes.
            let rc = unsafe {
                libc::getsockopt(
                    self.fd.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_PEERCRED,
                    &mut credential as *mut libc::ucred as *mut libc::c_void,
                    &mut length,
                )
            };
            if rc != 0 || length as usize != size_of::<libc::ucred>() {
                return None;
            }
            return Some(SocketPeer {
                pid: Some(credential.pid as u32),
                uid: credential.uid,
                gid: credential.gid,
            });
        }
        #[cfg(target_os = "macos")]
        {
            let mut uid: libc::uid_t = 0;
            let mut gid: libc::gid_t = 0;
            // SAFETY: both outputs are valid for the call.
            let rc = unsafe { libc::getpeereid(self.fd.as_raw_fd(), &mut uid, &mut gid) };
            if rc != 0 {
                return None;
            }
            return Some(SocketPeer {
                pid: None,
                uid,
                gid,
            });
        }
        #[allow(unreachable_code)]
        None
    }
}

/// The path a worker-chosen `local` label resolves to. The token is derived
/// from the label so two workers of the same user agree on the path, and it is
/// short enough for the smallest `sun_path` bound.
pub fn local_path(directory: &Path, label: &str) -> PathBuf {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    label.hash(&mut hasher);
    let tag = hasher.finish();
    directory.join(format!("nr-{tag:016x}.sock"))
}

/// True when `path` fits this target's `sun_path` bound.
pub fn path_fits(path: &Path) -> bool {
    let bytes = path.as_os_str().as_bytes();
    !bytes.is_empty() && !bytes.contains(&0) && bytes.len() <= max_path_bytes()
}

// Pure tests: no descriptor is opened.
#[cfg(test)]
mod tests {
    use super::*;

    struct ScriptedProbe {
        facts: std::collections::HashMap<PathBuf, DirectoryFacts>,
        created: std::cell::RefCell<Vec<PathBuf>>,
        create: std::cell::Cell<CreateBehaviour>,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum CreateBehaviour {
        Created,
        Exists,
        Fail,
    }

    impl ScriptedProbe {
        fn new(create: CreateBehaviour) -> Self {
            Self {
                facts: std::collections::HashMap::new(),
                created: std::cell::RefCell::new(Vec::new()),
                create: std::cell::Cell::new(create),
            }
        }

        fn with(mut self, path: &Path, facts: DirectoryFacts) -> Self {
            self.facts.insert(path.to_path_buf(), facts);
            self
        }
    }

    impl DirectoryProbe for ScriptedProbe {
        fn lstat(&self, path: &Path) -> Option<DirectoryFacts> {
            self.facts.get(path).copied()
        }

        fn create(&self, path: &Path) -> std::result::Result<(), CreateError> {
            self.created.borrow_mut().push(path.to_path_buf());
            match self.create.get() {
                CreateBehaviour::Created => Ok(()),
                CreateBehaviour::Exists => Err(CreateError::Exists),
                CreateBehaviour::Fail => Err(CreateError::Other),
            }
        }
    }

    fn private_dir(uid: u32, mode: u32) -> DirectoryFacts {
        DirectoryFacts {
            is_dir: true,
            is_symlink: false,
            uid,
            mode,
        }
    }

    #[test]
    fn an_xdg_directory_is_used_only_when_it_validates() {
        let user = 1000;
        let xdg = Path::new("/run/user/1000");
        let good = ScriptedProbe::new(CreateBehaviour::Created).with(xdg, private_dir(user, 0o700));
        assert_eq!(
            resolve_private_directory(Some(xdg), Path::new("/tmp"), user, &good),
            Ok(xdg.to_path_buf())
        );
        assert!(good.created.borrow().is_empty());

        let fallback = Path::new("/tmp/node-repl-1000");
        let bad = ScriptedProbe::new(CreateBehaviour::Created)
            .with(xdg, private_dir(user, 0o755))
            .with(fallback, private_dir(user, 0o700));
        assert_eq!(
            resolve_private_directory(Some(xdg), Path::new("/tmp"), user, &bad),
            Ok(fallback.to_path_buf())
        );
        assert_eq!(bad.created.borrow().as_slice(), [fallback.to_path_buf()]);
    }

    #[test]
    fn a_fallback_directory_is_created_then_validated() {
        let fallback = Path::new("/tmp/node-repl-1000");
        let probe =
            ScriptedProbe::new(CreateBehaviour::Exists).with(fallback, private_dir(1000, 0o700));
        assert_eq!(
            resolve_private_directory(None, Path::new("/tmp"), 1000, &probe),
            Ok(fallback.to_path_buf())
        );
    }

    #[test]
    fn a_fallback_directory_with_the_wrong_owner_is_refused() {
        let fallback = Path::new("/tmp/node-repl-1000");
        let probe =
            ScriptedProbe::new(CreateBehaviour::Exists).with(fallback, private_dir(2000, 0o700));
        let error = resolve_private_directory(None, Path::new("/tmp"), 1000, &probe)
            .expect_err("owner mismatch");
        assert!(error.contains("owned by uid 2000"), "{error}");
    }

    #[test]
    fn a_fallback_directory_with_the_wrong_mode_is_refused() {
        let fallback = Path::new("/tmp/node-repl-1000");
        let probe =
            ScriptedProbe::new(CreateBehaviour::Exists).with(fallback, private_dir(1000, 0o750));
        let error = resolve_private_directory(None, Path::new("/tmp"), 1000, &probe)
            .expect_err("mode mismatch");
        assert!(error.contains("expected 0700"), "{error}");
    }

    #[test]
    fn a_fallback_directory_that_is_a_symlink_is_refused() {
        let fallback = Path::new("/tmp/node-repl-1000");
        let probe = ScriptedProbe::new(CreateBehaviour::Exists).with(
            fallback,
            DirectoryFacts {
                is_dir: true,
                is_symlink: true,
                uid: 1000,
                mode: 0o700,
            },
        );
        let error =
            resolve_private_directory(None, Path::new("/tmp"), 1000, &probe).expect_err("symlink");
        assert!(error.contains("is a symlink"), "{error}");
    }

    #[test]
    fn a_fallback_directory_that_is_not_a_directory_is_refused() {
        let fallback = Path::new("/tmp/node-repl-1000");
        let probe = ScriptedProbe::new(CreateBehaviour::Exists).with(
            fallback,
            DirectoryFacts {
                is_dir: false,
                is_symlink: false,
                uid: 1000,
                mode: 0o700,
            },
        );
        let error = resolve_private_directory(None, Path::new("/tmp"), 1000, &probe)
            .expect_err("not a directory");
        assert!(error.contains("is not a directory"), "{error}");
    }

    #[test]
    fn a_creation_failure_is_refused() {
        let probe = ScriptedProbe::new(CreateBehaviour::Fail);
        let error = resolve_private_directory(None, Path::new("/tmp"), 1000, &probe)
            .expect_err("create failure");
        assert!(error.contains("could not create"), "{error}");
    }

    #[test]
    fn an_existing_socket_is_cleared_only_when_this_user_owns_it_and_no_listener_answers() {
        let user = 1000;
        let cases = [
            (
                ExistingEntry::Absent,
                ListenerProbe::Unknown,
                BindDecision::Bind,
            ),
            (
                ExistingEntry::Absent,
                ListenerProbe::Live,
                BindDecision::Bind,
            ),
            (
                ExistingEntry::Socket { uid: user },
                ListenerProbe::Refused,
                BindDecision::ClearAndBind,
            ),
            (
                ExistingEntry::Socket { uid: user },
                ListenerProbe::Live,
                BindDecision::Refuse,
            ),
            (
                ExistingEntry::Socket { uid: user },
                ListenerProbe::Unknown,
                BindDecision::Refuse,
            ),
            (
                ExistingEntry::Socket { uid: 2000 },
                ListenerProbe::Refused,
                BindDecision::Refuse,
            ),
            (
                ExistingEntry::Other,
                ListenerProbe::Refused,
                BindDecision::Refuse,
            ),
            (
                ExistingEntry::Other,
                ListenerProbe::Live,
                BindDecision::Refuse,
            ),
        ];
        for (entry, probe, expected) in cases {
            assert_eq!(
                bind_decision(entry, probe, user),
                expected,
                "{entry:?} {probe:?}"
            );
        }
    }

    #[test]
    fn a_peer_must_be_this_user() {
        let ours = SocketPeer {
            pid: Some(1),
            uid: 1000,
            gid: 1000,
        };
        assert!(verify_peer_uid(Some(ours), 1000).is_ok());
        let error = verify_peer_uid(Some(ours), 2000).expect_err("mismatch");
        assert!(error.contains("peer uid 1000"), "{error}");
        let error = verify_peer_uid(None, 1000).expect_err("missing");
        assert!(error.contains("unavailable"), "{error}");
    }

    #[test]
    fn the_path_bound_matches_the_platform_sun_path() {
        let bound = max_path_bytes();
        assert!(bound >= 100, "unexpected sun_path bound {bound}");
        assert_eq!(
            bound,
            size_of::<libc::sockaddr_un>() - offset_of!(libc::sockaddr_un, sun_path) - 1
        );
        assert!(path_fits(Path::new("/tmp/nr-x.sock")));
        assert!(!path_fits(Path::new("")));
    }

    #[test]
    fn an_over_long_path_is_refused_before_any_socket() {
        let long = "a".repeat(max_path_bytes() + 1);
        let error = validate_path(Path::new(&long)).expect_err("over-long");
        assert_eq!(error.code(), PIPE_PATH_LIMIT);
        let exact = "a".repeat(max_path_bytes());
        assert!(validate_path(Path::new(&exact)).is_ok());
    }

    #[test]
    fn a_nul_or_empty_path_is_refused() {
        assert_eq!(
            validate_path(Path::new("")).expect_err("empty").code(),
            INVALID_ARGUMENT
        );
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::ffi::OsStrExt;
            let with_nul = std::ffi::OsStr::from_bytes(b"/tmp/a\0b");
            assert_eq!(
                validate_path(Path::new(with_nul)).expect_err("nul").code(),
                INVALID_ARGUMENT
            );
        }
    }

    #[test]
    fn the_shared_error_codes_match_the_windows_surface() {
        assert_eq!(PIPE_NAME_IN_USE, "NATIVE_PIPE_NAME_IN_USE");
        assert_eq!(PIPE_ENDPOINT_MISSING, "NATIVE_PIPE_ENDPOINT_MISSING");
        assert_eq!(PIPE_ENDPOINT_BUSY, "NATIVE_PIPE_ENDPOINT_BUSY");
        assert_eq!(PIPE_ENDPOINT_BROKEN, "NATIVE_PIPE_ENDPOINT_BROKEN");
        assert_eq!(PIPE_DEADLINE_EXPIRED, "NATIVE_PIPE_DEADLINE_EXPIRED");
    }

    #[test]
    fn a_local_label_is_stable_and_path_safe() {
        let first = local_path(Path::new("/tmp"), "demo");
        let second = local_path(Path::new("/tmp"), "demo");
        assert_eq!(first, second);
        assert_ne!(first, local_path(Path::new("/tmp"), "other"));
        let name = first.file_name().expect("name").to_string_lossy();
        assert!(name.starts_with("nr-") && name.ends_with(".sock"));
        assert!(path_fits(&first));
    }
}

// Native tests: real descriptors, Linux or macOS only. They are compiled by the
// cross-target check and not run on a Windows checkout.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod native_tests {
    use super::*;
    use crate::unix::fd::cloexec;

    fn unique(directory: &Path, tag: &str) -> PathBuf {
        directory.join(format!("nr-{tag}-{}.sock", std::process::id()))
    }

    #[test]
    fn the_private_directory_is_0700_and_owned_by_this_user() {
        let directory = private_endpoint_directory().expect("private directory");
        let facts = SystemProbe.lstat(&directory).expect("lstat");
        assert!(facts.is_dir && !facts.is_symlink);
        assert_eq!(facts.uid, current_uid());
        assert_eq!(facts.mode, 0o700);
    }

    fn raw_bound_socket(path: &Path) {
        let bytes = validate_path(path).expect("path");
        let fd = new_socket().expect("socket");
        let (address, length) = address(&bytes);
        // SAFETY: valid address of `length` bytes.
        let rc = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                &address as *const libc::sockaddr_un as *const libc::sockaddr,
                length,
            )
        };
        assert_eq!(rc, 0);
        // Dropping the descriptor leaves the socket file behind, exactly like
        // a worker that crashed after binding.
    }

    #[test]
    fn stale_sockets_are_cleared_while_live_sockets_and_files_are_refused() {
        let directory = private_endpoint_directory().expect("private directory");
        let stale = directory.join(format!("nr-stale-{}.sock", std::process::id()));
        raw_bound_socket(&stale);
        assert!(stale.exists());
        let listener = UserSocketListener::bind(&stale, 1).expect("stale clear");
        assert!(stale.exists());
        let live = UserSocketListener::bind(&stale, 1).expect_err("live refusal");
        assert_eq!(live.code(), PIPE_NAME_IN_USE);
        drop(listener);

        let file_path = directory.join(format!("nr-file-{}.sock", std::process::id()));
        std::fs::write(&file_path, b"not a socket").expect("file");
        let refused = UserSocketListener::bind(&file_path, 1).expect_err("file refusal");
        assert_eq!(refused.code(), PIPE_NAME_IN_USE);
        let _ = std::fs::remove_file(&file_path);
    }

    #[test]
    fn a_listener_accepts_a_connect_and_carries_bytes_both_ways() {
        let directory = std::env::temp_dir();
        let path = unique(&directory, "roundtrip");
        let listener = UserSocketListener::bind(&path, 4).expect("bind");
        assert!(cloexec(listener.fd.as_fd()).expect("cloexec"));
        let mut connector = UserSocketConnector::start(&path).expect("connect start");
        let client = loop {
            match connector.poll().expect("poll") {
                ConnectPoll::Connected(connection) => break connection,
                ConnectPoll::Pending => std::thread::yield_now(),
            }
        };
        let server = loop {
            match listener.accept().expect("accept") {
                AcceptPoll::Connected(connection) => break connection,
                AcceptPoll::Pending => std::thread::yield_now(),
            }
        };
        assert!(cloexec(server.as_fd()).expect("cloexec"));
        client.write_once(b"hello").expect("write");
        let mut buffer = [0u8; 16];
        loop {
            match server.read_once(&mut buffer).expect("read") {
                ReadOutcome::Data(n) => {
                    assert_eq!(&buffer[..n], b"hello");
                    break;
                }
                ReadOutcome::WouldBlock | ReadOutcome::Interrupted => std::thread::yield_now(),
                ReadOutcome::Closed => panic!("unexpected close"),
            }
        }
        let peer = server.peer().expect("peer credentials");
        assert_eq!(peer.uid, unsafe { libc::getuid() });
    }

    #[test]
    fn a_second_bind_reports_the_name_in_use() {
        let directory = std::env::temp_dir();
        let path = unique(&directory, "inuse");
        let _first = UserSocketListener::bind(&path, 1).expect("first bind");
        let second = UserSocketListener::bind(&path, 1).expect_err("second bind");
        assert_eq!(second.code(), PIPE_NAME_IN_USE);
    }

    #[test]
    fn a_missing_path_maps_to_endpoint_missing() {
        let path = std::env::temp_dir()
            .join("nr-absent-directory")
            .join("x.sock");
        let error = UserSocketConnector::start(&path).expect_err("missing");
        assert!(matches!(
            error.code(),
            PIPE_ENDPOINT_MISSING | PIPE_ENDPOINT_BROKEN
        ));
    }

    #[test]
    fn the_listener_removes_only_the_path_it_bound() {
        let directory = std::env::temp_dir();
        let path = unique(&directory, "unlink");
        {
            let _listener = UserSocketListener::bind(&path, 1).expect("bind");
            assert!(path.exists());
        }
        assert!(!path.exists());
    }
}
