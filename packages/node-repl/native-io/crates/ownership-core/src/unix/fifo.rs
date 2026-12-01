// SPDX-License-Identifier: Apache-2.0

//! One-way FIFO endpoints for the Unix foundation.
//!
//! A FIFO is created with mode 0600 inside a caller-validated private
//! directory, reused only when `lstat` reports a FIFO owned by this user, and
//! refused otherwise. Opening is explicit about `O_NONBLOCK`: a reader open
//! succeeds immediately, a writer open without a reader reports `ENXIO` and is
//! returned as `None` (pending), never as success. Only a FIFO this endpoint
//! created is unlinked, and only while it is still the FIFO it created.
//!
//! One-way semantics are never widened into a duplex surface.

use std::os::fd::{AsFd, BorrowedFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};

use crate::error::{CoreError, Result, INVALID_ARGUMENT};
use crate::unix::fd::last_errno;
use crate::unix::pipes::{read_once, write_once, ReadOutcome, WriteOutcome};
use crate::unix::user_sockets::{
    SocketWrite, PIPE_ENDPOINT_BROKEN, PIPE_ENDPOINT_MISSING, PIPE_NAME_IN_USE,
};

/// What `lstat` found at a FIFO target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FifoEntry {
    Absent,
    /// A FIFO together with its owner.
    Fifo {
        uid: u32,
    },
    /// A regular file, directory, socket, symlink or anything else.
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FifoDecision {
    Create,
    Reuse,
    Refuse,
}

/// A FIFO is created only when nothing exists, reused only when it is a FIFO of
/// this user, and refused for every other entry. A connect never creates one.
pub(crate) fn fifo_decision(entry: FifoEntry, user: u32, create: bool) -> FifoDecision {
    match entry {
        FifoEntry::Absent if create => FifoDecision::Create,
        FifoEntry::Fifo { uid } if uid == user => FifoDecision::Reuse,
        _ => FifoDecision::Refuse,
    }
}

fn current_uid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    unsafe { libc::geteuid() as u32 }
}

fn classify(path: &Path) -> FifoEntry {
    use std::os::unix::ffi::OsStrExt;
    let Ok(bytes) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return FifoEntry::Other;
    };
    let mut facts: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: a valid path and a valid out buffer; `lstat` never follows a link.
    if unsafe { libc::lstat(bytes.as_ptr(), &mut facts) } != 0 {
        return if last_errno() == libc::ENOENT {
            FifoEntry::Absent
        } else {
            FifoEntry::Other
        };
    }
    if facts.st_mode & libc::S_IFMT == libc::S_IFIFO {
        FifoEntry::Fifo {
            uid: facts.st_uid as u32,
        }
    } else {
        FifoEntry::Other
    }
}

/// The device and inode of a FIFO of this user at `path`, without following a
/// link. A FIFO replaced at the same path has a different identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FifoIdentity {
    device: u64,
    inode: u64,
}

// `st_dev` is `i32` on macOS and `u64` on Linux; the cast is needed on one.
#[allow(clippy::unnecessary_cast)]
fn fifo_identity(path: &Path) -> Option<FifoIdentity> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut facts: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: a valid path and a valid out buffer; `lstat` never follows a link.
    if unsafe { libc::lstat(bytes.as_ptr(), &mut facts) } != 0 {
        return None;
    }
    if facts.st_mode & libc::S_IFMT != libc::S_IFIFO || facts.st_uid as u32 != current_uid() {
        return None;
    }
    Some(FifoIdentity {
        device: facts.st_dev as u64,
        inode: facts.st_ino as u64,
    })
}

fn create(path: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| CoreError::new(INVALID_ARGUMENT, "the FIFO path contains a NUL byte"))?;
    // SAFETY: a valid path; mode 0600 keeps the FIFO owner-only.
    if unsafe { libc::mkfifo(bytes.as_ptr(), 0o600) } == 0 {
        return Ok(());
    }
    Err(CoreError::new(
        PIPE_ENDPOINT_BROKEN,
        format!("mkfifo failed with errno {}", last_errno()),
    ))
}

fn open_with(path: &Path, flags: libc::c_int) -> std::result::Result<OwnedFd, i32> {
    use std::os::unix::ffi::OsStrExt;
    let Ok(bytes) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return Err(libc::EINVAL);
    };
    loop {
        // SAFETY: a valid path and the caller's flags.
        let fd = unsafe { libc::open(bytes.as_ptr(), flags | libc::O_CLOEXEC) };
        if fd >= 0 {
            // SAFETY: `open` returned a fresh descriptor this process owns.
            return Ok(unsafe { OwnedFd::from_raw_fd(fd) });
        }
        let errno = last_errno();
        if errno == libc::EINTR {
            continue;
        }
        return Err(errno);
    }
}

/// A FIFO path this process may use. Owns the path only when it created it.
pub struct FifoEndpoint {
    path: PathBuf,
    created: bool,
    /// The identity of the FIFO this endpoint created; unlinking requires the
    /// path to still name exactly this FIFO.
    identity: Option<FifoIdentity>,
}

impl std::fmt::Debug for FifoEndpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FifoEndpoint")
            .field("path", &self.path)
            .field("created", &self.created)
            .finish()
    }
}

impl FifoEndpoint {
    /// Creates the FIFO when `create` is true, or attaches to an existing one.
    pub fn open(path: &Path, create_fifo: bool) -> Result<Self> {
        let user = current_uid();
        let mut entry = classify(path);
        match fifo_decision(entry, user, create_fifo) {
            FifoDecision::Create => {
                create(path)?;
                entry = classify(path);
                let identity = fifo_identity(path);
                if !matches!(entry, FifoEntry::Fifo { uid } if uid == user) || identity.is_none() {
                    return Err(CoreError::new(
                        PIPE_ENDPOINT_BROKEN,
                        "the created path is not a FIFO of this user",
                    ));
                }
                Ok(Self {
                    path: path.to_path_buf(),
                    created: true,
                    identity,
                })
            }
            FifoDecision::Reuse => Ok(Self {
                path: path.to_path_buf(),
                created: false,
                identity: None,
            }),
            FifoDecision::Refuse => {
                let code = if matches!(entry, FifoEntry::Absent) {
                    PIPE_ENDPOINT_MISSING
                } else {
                    PIPE_NAME_IN_USE
                };
                Err(CoreError::new(
                    code,
                    format!(
                        "{} is not a FIFO of this user and was not created",
                        path.display()
                    ),
                ))
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Opens the read side. `O_NONBLOCK` makes this succeed before a writer.
    pub fn open_reader(&self) -> Result<FifoReader> {
        let fd = open_with(&self.path, libc::O_RDONLY | libc::O_NONBLOCK).map_err(|errno| {
            CoreError::new(
                PIPE_ENDPOINT_BROKEN,
                format!("opening the FIFO for reading failed with errno {errno}"),
            )
        })?;
        Ok(FifoReader { fd })
    }

    /// Opens the write side. `None` means no reader exists yet (`ENXIO`), which
    /// the caller retries to its deadline; it is never reported as success.
    pub fn open_writer(&self) -> Result<Option<FifoWriter>> {
        match open_with(&self.path, libc::O_WRONLY | libc::O_NONBLOCK) {
            Ok(fd) => Ok(Some(FifoWriter { fd })),
            Err(errno) if errno == libc::ENXIO => Ok(None),
            Err(errno) => Err(CoreError::new(
                PIPE_ENDPOINT_BROKEN,
                format!("opening the FIFO for writing failed with errno {errno}"),
            )),
        }
    }
}

impl Drop for FifoEndpoint {
    fn drop(&mut self) {
        if !self.created {
            return;
        }
        // Re-check before unlinking: a replacement at the same path, even a FIFO
        // of this user, is not ours to remove.
        if self.identity.is_some() && fifo_identity(&self.path) == self.identity {
            use std::os::unix::ffi::OsStrExt;
            if let Ok(bytes) = std::ffi::CString::new(self.path.as_os_str().as_bytes()) {
                // SAFETY: the exact FIFO this endpoint created and still owns.
                unsafe {
                    libc::unlink(bytes.as_ptr());
                }
            }
        }
        self.created = false;
    }
}

/// The read side of a FIFO.
#[derive(Debug)]
pub struct FifoReader {
    fd: OwnedFd,
}

impl FifoReader {
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    pub fn read_once(&self, buffer: &mut [u8]) -> Result<ReadOutcome> {
        read_once(self.fd.as_fd(), buffer)
    }
}

/// The write side of a FIFO.
#[derive(Debug)]
pub struct FifoWriter {
    fd: OwnedFd,
}

impl FifoWriter {
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    pub fn write_once(&self, bytes: &[u8]) -> Result<SocketWrite> {
        Ok(match write_once(self.fd.as_fd(), bytes)? {
            WriteOutcome::Written(written) => SocketWrite::Written(written),
            WriteOutcome::Closed => SocketWrite::Closed,
            WriteOutcome::WouldBlock => SocketWrite::WouldBlock,
            WriteOutcome::Interrupted => SocketWrite::Interrupted,
        })
    }
}

// Pure tests: classification decisions only.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fifo_is_created_only_when_absent_and_reused_only_when_ours() {
        let user = 1000;
        assert_eq!(
            fifo_decision(FifoEntry::Absent, user, true),
            FifoDecision::Create
        );
        assert_eq!(
            fifo_decision(FifoEntry::Fifo { uid: user }, user, false),
            FifoDecision::Reuse
        );
        assert_eq!(
            fifo_decision(FifoEntry::Fifo { uid: user }, user, true),
            FifoDecision::Reuse
        );
    }

    #[test]
    fn a_connect_never_creates_and_never_reuses_a_foreign_fifo() {
        let user = 1000;
        assert_eq!(
            fifo_decision(FifoEntry::Absent, user, false),
            FifoDecision::Refuse
        );
        assert_eq!(
            fifo_decision(FifoEntry::Fifo { uid: 2000 }, user, true),
            FifoDecision::Refuse
        );
        assert_eq!(
            fifo_decision(FifoEntry::Other, user, true),
            FifoDecision::Refuse
        );
        assert_eq!(
            fifo_decision(FifoEntry::Other, user, false),
            FifoDecision::Refuse
        );
    }
}

// Native tests: real FIFOs, Linux or macOS only, compiled and unrun here.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod native_tests {
    use super::*;
    use std::os::unix::fs::FileTypeExt;

    fn path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("nr-fifo-{tag}-{}", std::process::id()))
    }

    #[test]
    fn a_writer_reports_pending_until_a_reader_exists_then_bytes_flow() {
        let path = path("flow");
        let endpoint = FifoEndpoint::open(&path, true).expect("create");
        assert!(endpoint.open_writer().expect("probe").is_none());
        let reader = endpoint.open_reader().expect("reader");
        let writer = loop {
            if let Some(writer) = endpoint.open_writer().expect("writer") {
                break writer;
            }
            std::thread::yield_now();
        };
        writer.write_once(b"one").expect("write");
        let deadline = crate::unix::time::deadline_after(2_000).expect("deadline");
        let mut buffer = [0u8; 8];
        loop {
            match reader.read_once(&mut buffer).expect("read") {
                ReadOutcome::Data(n) => {
                    assert_eq!(&buffer[..n], b"one");
                    break;
                }
                ReadOutcome::WouldBlock | ReadOutcome::Interrupted => {
                    crate::unix::poll::wait_readable(reader.as_fd(), deadline).expect("poll");
                }
                ReadOutcome::Closed => panic!("unexpected close"),
            }
        }
        assert!(std::fs::symlink_metadata(&path)
            .expect("exists")
            .file_type()
            .is_fifo());
    }

    #[test]
    fn only_a_created_fifo_is_unlinked() {
        let created = path("created");
        {
            let _endpoint = FifoEndpoint::open(&created, true).expect("create");
            assert!(created.exists());
        }
        assert!(!created.exists());

        // A second endpoint that attaches to the live FIFO did not create it,
        // so dropping it must not remove it; the creator still does.
        let foreign = path("foreign");
        let creator = FifoEndpoint::open(&foreign, true).expect("create");
        let reused = FifoEndpoint::open(&foreign, true).expect("reuse");
        assert!(!reused.created);
        drop(reused);
        assert!(foreign.exists());
        drop(creator);
        assert!(!foreign.exists());
    }

    #[test]
    fn a_replaced_fifo_is_not_unlinked_by_its_original_creator() {
        let replaced = path("replaced");
        let creator = FifoEndpoint::open(&replaced, true).expect("create");
        // An open reader keeps the original inode allocated, so the replacement
        // cannot reuse its number and the identities are distinct.
        let _original = creator.open_reader().expect("hold the original");
        std::fs::remove_file(&replaced).expect("remove the created FIFO");
        // Another FIFO of the same user now holds the path.
        let replacement = FifoEndpoint::open(&replaced, true).expect("replacement");
        drop(creator);
        assert!(std::fs::symlink_metadata(&replaced)
            .expect("the replacement survives")
            .file_type()
            .is_fifo());
        drop(replacement);
        assert!(!replaced.exists());
    }

    #[test]
    fn a_regular_file_at_the_path_is_refused() {
        let path = path("file");
        std::fs::write(&path, b"not a fifo").expect("file");
        let error = FifoEndpoint::open(&path, true).expect_err("refused");
        assert_eq!(error.code(), PIPE_NAME_IN_USE);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn connecting_to_an_absent_fifo_reports_missing() {
        let path = path("absent");
        let error = FifoEndpoint::open(&path, false).expect_err("missing");
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
    }
}
