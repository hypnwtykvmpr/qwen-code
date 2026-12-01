// SPDX-License-Identifier: Apache-2.0

//! Unix desktop lease lock: `flock` on a per-user runtime file plus the sidecar.
//!
//! The kernel releases the lock when the last descriptor closes, including on
//! process death, so an abandoned claim needs no signal: the next holder simply
//! acquires it. The record in the same file is what tells that holder the
//! previous process never released.
//!
//! Written and cross-target checked; it ships when the Unix addon qualifies.
#![allow(dead_code)]

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::desktop_lock::{
    boot_token, same_boot, AcquireOutcome, DesktopLock, HolderRecord, LeftAs, LockError,
    LockRequest, PriorState, ProbeOutcome, RecordState, MAX_RECORD_BYTES,
};
use crate::unix::time::monotonic_millis;

const RECORD_READ_RETRY_MS: u64 = 5;
const STATE_DIR: &str = "node-repl";
const DEFAULT_DISPLAY: &str = "headless";

#[derive(Debug)]
pub(crate) struct PlatformLock {
    file: OwnedFd,
    path: PathBuf,
}

pub(crate) fn supported() -> bool {
    true
}

/// The login session comes from the session manager when it publishes one; the
/// display is the same sanitized name the lock path uses.
#[cfg(not(target_os = "macos"))]
fn login_session() -> String {
    std::env::var("XDG_SESSION_ID")
        .ok()
        .map(|value| value.trim().chars().take(48).collect::<String>())
        .unwrap_or_default()
}

/// On macOS the login session is the kernel audit session: every process of
/// one login (console, Screen Sharing or SSH) carries the same audit session
/// id, and a different login carries another.
#[cfg(target_os = "macos")]
fn login_session() -> String {
    audit_session_id().map_or_else(String::new, |asid| asid.to_string())
}

/// `struct auditinfo_addr` from `<bsm/audit.h>`.
#[cfg(target_os = "macos")]
#[repr(C)]
struct AuditInfoAddr {
    auid: u32,
    mask_success: u32,
    mask_failure: u32,
    termid_port: i32,
    termid_type: u32,
    termid_addr: [u32; 4],
    asid: i32,
    flags: u64,
}

#[cfg(target_os = "macos")]
extern "C" {
    fn getaudit_addr(info: *mut AuditInfoAddr, length: libc::c_int) -> libc::c_int;
}

#[cfg(target_os = "macos")]
fn audit_session_id() -> Option<i32> {
    // SAFETY: an all-zero auditinfo_addr is a valid value of the plain struct.
    let mut info: AuditInfoAddr = unsafe { std::mem::zeroed() };
    let length = std::mem::size_of::<AuditInfoAddr>() as libc::c_int;
    // SAFETY: `info` is writable and exactly `length` bytes.
    let rc = unsafe { getaudit_addr(&mut info, length) };
    (rc == 0 && info.asid > 0).then_some(info.asid)
}

pub(crate) fn identity(display: &str) -> Result<(String, String), LockError> {
    Ok((login_session(), display_name(display)))
}

/// A display name must be safe in a file name and stable per display session.
fn display_name(display: &str) -> String {
    let cleaned: String = display
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .take(48)
        .collect();
    if cleaned.is_empty() {
        DEFAULT_DISPLAY.to_string()
    } else {
        cleaned
    }
}

fn scope_dir() -> PathBuf {
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join(STATE_DIR);
    }
    match std::env::var_os("HOME") {
        Some(home) => PathBuf::from(home)
            .join(".local")
            .join("state")
            .join(STATE_DIR),
        None => std::env::temp_dir().join(STATE_DIR),
    }
}

fn lock_path(scope: &str, display: &str) -> PathBuf {
    scope_dir().join(format!("{scope}-{}.lock", display_name(display)))
}

/// The directory is per-user and must not be world-writable.
fn ensure_scope_dir(path: &Path) -> Result<(), LockError> {
    let Some(parent) = path.parent() else {
        return Err(LockError::InvalidScope {
            scope: path.display().to_string(),
        });
    };
    if let Err(error) = std::fs::create_dir_all(parent) {
        return Err(LockError::Os {
            operation: "create lock directory",
            code: error.raw_os_error().unwrap_or(0) as i64,
        });
    }
    let mode = std::fs::metadata(parent)
        .map(|meta| {
            use std::os::unix::fs::PermissionsExt;
            meta.permissions().mode() & 0o777
        })
        .unwrap_or(0o700);
    if mode & 0o077 != 0 {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn open_lock(path: &Path) -> Result<OwnedFd, LockError> {
    ensure_scope_dir(path)?;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|error| LockError::Os {
            operation: "open lock file",
            code: error.raw_os_error().unwrap_or(0) as i64,
        })?;
    Ok(OwnedFd::from(file))
}

fn try_lock(fd: BorrowedFd<'_>) -> Result<bool, LockError> {
    // SAFETY: the descriptor is valid for the call and the lock is advisory.
    let rc = unsafe { libc::flock(fd.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EWOULDBLOCK) => Ok(false),
        Some(code) => Err(LockError::Os {
            operation: "flock",
            code: code as i64,
        }),
        None => Err(LockError::Os {
            operation: "flock",
            code: 0,
        }),
    }
}

fn unlock(fd: BorrowedFd<'_>) -> Result<(), LockError> {
    // SAFETY: the descriptor is valid for the call.
    let rc = unsafe { libc::flock(fd.as_raw_fd(), libc::LOCK_UN) };
    if rc == 0 {
        return Ok(());
    }
    Err(LockError::Os {
        operation: "flock unlock",
        code: io::Error::last_os_error().raw_os_error().unwrap_or(0) as i64,
    })
}

enum RecordRead {
    Absent,
    Unreadable,
    Record(HolderRecord),
}

fn read_once(fd: BorrowedFd<'_>) -> RecordRead {
    // One byte past the record ceiling: a valid full-length prefix must never
    // hide trailing data, so oversize is observed rather than truncated away.
    let mut buffer = vec![0u8; MAX_RECORD_BYTES + 1];
    // SAFETY: the buffer is writable for its length and the descriptor is valid.
    let read = unsafe {
        libc::pread(
            fd.as_raw_fd(),
            buffer.as_mut_ptr() as *mut libc::c_void,
            buffer.len(),
            0,
        )
    };
    if read < 0 {
        return RecordRead::Unreadable;
    }
    if read == 0 {
        return RecordRead::Absent;
    }
    if read as usize > MAX_RECORD_BYTES {
        return RecordRead::Unreadable;
    }
    buffer.truncate(read as usize);
    match HolderRecord::decode(&buffer) {
        Some(record) => RecordRead::Record(record),
        None => RecordRead::Unreadable,
    }
}

/// A torn write is allowed exactly one retry; the second answer stands.
fn read_record(fd: BorrowedFd<'_>) -> RecordRead {
    match read_once(fd) {
        RecordRead::Unreadable => {
            std::thread::sleep(Duration::from_millis(RECORD_READ_RETRY_MS));
            read_once(fd)
        }
        other => other,
    }
}

fn write_record(fd: BorrowedFd<'_>, record: &HolderRecord) -> Result<(), LockError> {
    let bytes = record.encode();
    // SAFETY: the buffer is readable for its length and the descriptor is valid.
    let written = unsafe {
        libc::pwrite(
            fd.as_raw_fd(),
            bytes.as_ptr() as *const libc::c_void,
            bytes.len(),
            0,
        )
    };
    if written != bytes.len() as isize {
        return Err(LockError::Os {
            operation: "write holder record",
            code: io::Error::last_os_error().raw_os_error().unwrap_or(0) as i64,
        });
    }
    // A shorter record must not leave the previous tail readable.
    unsafe {
        libc::ftruncate(fd.as_raw_fd(), bytes.len() as libc::off_t);
    }
    Ok(())
}

fn prior_from(read: RecordRead, current_boot: i64) -> (PriorState, u64) {
    match read {
        RecordRead::Absent => (PriorState::Absent, 1),
        RecordRead::Unreadable => (PriorState::Unreadable, 1),
        RecordRead::Record(record) if !same_boot(record.boot_token, current_boot) => {
            (PriorState::Absent, 1)
        }
        RecordRead::Record(record) => {
            let left = if record.state == RecordState::Held {
                LeftAs::Abandoned
            } else {
                LeftAs::Released
            };
            let epoch = record.epoch.saturating_add(1);
            (
                PriorState::Known {
                    record: Box::new(record),
                    left,
                },
                epoch,
            )
        }
    }
}

/// Whether a record already on disk must refuse this acquire. Only a HELD
/// record from this same process is a second handle; a released one is history
/// (the file is unlocked by then) and an abandoned one from another pid is not
/// this process's to adopt.
fn blocks_reacquire(record_pid: u32, state: RecordState, own_pid: u32) -> bool {
    record_pid == own_pid && state == RecordState::Held
}

pub(crate) fn acquire(request: &LockRequest) -> Result<AcquireOutcome, LockError> {
    let path = lock_path(&request.scope, &request.display);
    let file = open_lock(&path)?;
    if !try_lock(file.as_fd())? {
        let holder = match read_record(file.as_fd()) {
            RecordRead::Record(record) => Some(record),
            _ => None,
        };
        return Ok(AcquireOutcome::Busy { holder });
    }
    let monotonic_ms = monotonic_millis().map_err(|_| LockError::Os {
        operation: "monotonic clock",
        code: 0,
    })?;
    let current_boot = boot_token(request.wall_now_ms, monotonic_ms);
    let (prior, epoch) = prior_from(read_record(file.as_fd()), current_boot);
    // A record left by this same process is only a second handle when it is
    // still HELD. A released record is history: the file is unlocked by then,
    // and refusing it would make every later acquire in this process busy for
    // the rest of its life (D50-H-5). An abandoned record from our own pid
    // stays refusable, which is what the  path expects.
    if let PriorState::Known { record, .. } = &prior {
        if blocks_reacquire(record.pid, record.state, std::process::id()) {
            let _ = unlock(file.as_fd());
            return Ok(AcquireOutcome::Busy {
                holder: Some(record.as_ref().clone()),
            });
        }
    }
    let record = HolderRecord {
        schema: 1,
        state: RecordState::Held,
        pid: std::process::id(),
        thread: 0,
        generation: request.identity.generation,
        epoch,
        wall_ms: request.wall_now_ms,
        monotonic_ms,
        boot_token: current_boot,
        session_id: request.identity.session_id.clone(),
        host_id: request.identity.host_id.clone(),
        broker_instance: request.identity.broker_instance.clone(),
        lease_id: request.lease_id.clone(),
        login_session: login_session(),
        display: display_name(&request.display),
    };
    if let Err(error) = write_record(file.as_fd(), &record) {
        let _ = unlock(file.as_fd());
        return Err(error);
    }
    Ok(AcquireOutcome::Acquired {
        lock: Box::new(DesktopLock {
            platform: PlatformLock { file, path },
            record,
        }),
        prior,
        epoch,
    })
}

pub(crate) fn release(lock: DesktopLock) -> crate::desktop_lock::ReleaseOutcome {
    let DesktopLock { platform, record } = lock;
    {
        let mut released = record;
        released.state = RecordState::Released;
        let _ = write_record(platform.file.as_fd(), &released);
        let _ = unlock(platform.file.as_fd());
    }
    // Closing the descriptor is the kernel release; it happens when the value
    // drops here.
    drop(platform);
    crate::desktop_lock::ReleaseOutcome::Released
}

/// Replace the held record in place. The descriptor that carries the `flock` is
/// also the record file, so the file cannot be swapped by rename without losing
/// the lock; the exclusive lock keeps other processes from writing it.
pub(crate) fn rewrite(platform: &PlatformLock, record: &HolderRecord) -> Result<(), LockError> {
    write_record(platform.file.as_fd(), record)
}

pub(crate) fn probe(scope: &str, display: &str) -> Result<ProbeOutcome, LockError> {
    let path = lock_path(scope, display);
    if !path.exists() {
        return Ok(ProbeOutcome::Free);
    }
    let file = open_lock(&path)?;
    if try_lock(file.as_fd())? {
        let outcome = match read_record(file.as_fd()) {
            RecordRead::Record(record) if record.state == RecordState::Held => {
                ProbeOutcome::Abandoned {
                    holder: Some(record),
                }
            }
            _ => ProbeOutcome::Free,
        };
        let _ = unlock(file.as_fd());
        return Ok(outcome);
    }
    Ok(ProbeOutcome::Held {
        holder: match read_record(file.as_fd()) {
            RecordRead::Record(record) => Some(record),
            _ => None,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::{display_name, lock_path};
    use crate::desktop_lock::MAX_SCOPE_BYTES;

    #[cfg(target_os = "macos")]
    #[test]
    fn a_macos_login_session_is_the_audit_session_number() {
        let session = super::login_session();
        assert!(
            session.parse::<u32>().is_ok_and(|asid| asid > 0),
            "the audit session id is a positive number, got {session:?}"
        );
        assert_eq!(super::login_session(), session, "stable within a process");
    }

    #[test]
    fn only_a_held_record_from_this_process_refuses_reacquire() {
        let own = 4_242;
        assert!(super::blocks_reacquire(own, super::RecordState::Held, own));
        assert!(!super::blocks_reacquire(
            own,
            super::RecordState::Released,
            own
        ));
        assert!(!super::blocks_reacquire(
            own + 1,
            super::RecordState::Held,
            own
        ));
    }

    #[test]
    fn display_names_are_sanitized_and_defaulted() {
        assert_eq!(display_name(":0"), "0");
        assert_eq!(display_name("wayland-0"), "wayland-0");
        assert_eq!(display_name(""), "headless");
        assert_eq!(display_name("../etc/passwd"), "etcpasswd");
    }

    #[test]
    fn a_lock_path_stays_inside_its_directory() {
        let path = lock_path("desktop-lease", ":1");
        let name = path.file_name().expect("name").to_string_lossy();
        assert_eq!(name, "desktop-lease-1.lock");
        assert!(!name.contains('/') && !name.contains(".."));
        assert!(MAX_SCOPE_BYTES >= "desktop-lease".len());
    }
}
