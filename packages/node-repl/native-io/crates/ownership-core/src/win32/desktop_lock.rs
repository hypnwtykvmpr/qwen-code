// SPDX-License-Identifier: Apache-2.0

//! Win32 desktop lease lock: one named mutex per login plus a sidecar record.
//!
//! The mutex is the authority for held/free. Its namespace is `Local\`, which is
//! per logon session, so separate logins never share a lease. Ownership is
//! thread-affine, so the acquiring thread id is recorded and a release from any
//! other thread is refused instead of leaving a mutex nobody can release.
//!
//! A mutex object dies with its last handle, so a crashed holder is not always
//! visible as `WAIT_ABANDONED`: the sidecar record is what lets the next holder
//! report "the previous holder died" rather than "clean" or, worse, no prior
//! holder at all.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use windows_sys::Win32::Foundation::{
    CloseHandle, HANDLE, WAIT_ABANDONED, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::System::RemoteDesktop::ProcessIdToSessionId;
use windows_sys::Win32::System::Threading::{
    CreateMutexW, GetCurrentProcessId, GetCurrentThreadId, OpenMutexW, ReleaseMutex,
    WaitForSingleObject, MUTEX_ALL_ACCESS,
};

use crate::desktop_lock::{
    boot_token, same_boot, AcquireOutcome, DesktopLock, HolderRecord, LeftAs, LockError,
    LockRequest, PriorState, ProbeOutcome, RecordState, MAX_RECORD_BYTES,
};
use crate::win32::time::monotonic_millis;

/// Per-logon namespace: separate logons do not share the object.
const MUTEX_PREFIX: &str = "Local\\qwen-node-repl-";
const RECORD_READ_RETRY_MS: u64 = 5;
const MAX_NAME_UNITS: usize = 160;

#[derive(Debug)]
pub(crate) struct PlatformLock {
    handle: HANDLE,
    owner_thread: u32,
    record_path: PathBuf,
}

// The handle value is a process-wide kernel object; only *ownership* is
// thread-affine, and `release` enforces that with the recorded thread id.
unsafe impl Send for PlatformLock {}

pub(crate) fn supported() -> bool {
    true
}

/// The login session is the Windows display boundary; no separate display name
/// exists, and inventing one would claim an isolation this call cannot observe.
pub(crate) fn identity(_display: &str) -> Result<(String, String), LockError> {
    Ok((session_id().to_string(), String::new()))
}

fn wide(text: &str) -> Vec<u16> {
    let mut units: Vec<u16> = text.encode_utf16().take(MAX_NAME_UNITS).collect();
    units.push(0);
    units
}

fn mutex_name(scope: &str) -> String {
    format!("{MUTEX_PREFIX}{scope}")
}

fn last_error() -> i64 {
    io::Error::last_os_error().raw_os_error().unwrap_or(0) as i64
}

fn session_id() -> u32 {
    let mut session: u32 = 0;
    // SAFETY: both the process id and the out pointer are valid for the call.
    let ok = unsafe { ProcessIdToSessionId(GetCurrentProcessId(), &mut session) };
    if ok == 0 {
        // A failed query is not a session: fall back to 0, which is the
        // documented services/console session and keeps the path bounded.
        return 0;
    }
    session
}

fn record_root() -> PathBuf {
    // The record root is deployment configuration, exactly like XDG state
    // directories: a launcher chooses where its children keep lock records.
    // Whatever root is chosen, it is protected and verified before use, so a
    // redirected path can never be trusted while foreign or loose.
    if let Some(root) = std::env::var_os("NODE_REPL_DESKTOP_LOCK_ROOT") {
        return PathBuf::from(root);
    }
    match std::env::var_os("LOCALAPPDATA") {
        Some(root) => PathBuf::from(root).join("node-repl"),
        None => std::env::temp_dir().join("node-repl"),
    }
}

fn record_path(scope: &str, session: u32) -> PathBuf {
    record_root()
        .join(scope)
        .join(format!("session-{session}.holder"))
}

enum RecordRead {
    /// No file: no previous holder from this boot.
    Absent,
    /// A file that does not decode: nothing may be claimed about it.
    Unreadable,
    Record(HolderRecord),
}

fn read_once(path: &Path) -> RecordRead {
    use std::io::Read;
    // The common bound applies at the read itself: one byte past the record
    // ceiling, so trailing data behind a valid prefix is detected rather than
    // either trusted (unbounded read) or truncated away (exact-size read).
    let bytes = match std::fs::File::open(path) {
        Ok(file) => {
            let mut buffer = Vec::with_capacity(MAX_RECORD_BYTES + 1);
            match file
                .take((MAX_RECORD_BYTES + 1) as u64)
                .read_to_end(&mut buffer)
            {
                Ok(_) => buffer,
                Err(_) => return RecordRead::Unreadable,
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return RecordRead::Absent,
        Err(_) => return RecordRead::Unreadable,
    };
    if bytes.len() > MAX_RECORD_BYTES {
        return RecordRead::Unreadable;
    }
    match HolderRecord::decode(&bytes) {
        Some(record) => RecordRead::Record(record),
        None => RecordRead::Unreadable,
    }
}

/// A torn write is allowed exactly one retry; the second answer stands.
fn read_record(path: &Path) -> RecordRead {
    match read_once(path) {
        RecordRead::Unreadable => {
            std::thread::sleep(Duration::from_millis(RECORD_READ_RETRY_MS));
            read_once(path)
        }
        other => other,
    }
}

fn write_record(path: &Path, record: &HolderRecord) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, record.encode())
}

fn prior_from(read: RecordRead, current_boot: i64, wait: u32) -> (PriorState, u64) {
    match read {
        RecordRead::Absent => (PriorState::Absent, 1),
        RecordRead::Unreadable => (PriorState::Unreadable, 1),
        RecordRead::Record(record) if !same_boot(record.boot_token, current_boot) => {
            // A record from another boot cannot describe this desktop.
            (PriorState::Absent, 1)
        }
        RecordRead::Record(record) => {
            let left = if wait == WAIT_ABANDONED || record.state == RecordState::Held {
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

fn close(handle: HANDLE) {
    // SAFETY: the handle is owned by this call site and closed exactly once.
    unsafe {
        CloseHandle(handle);
    }
}

/// Take the mutex with a zero-timeout wait; never blocks the JS thread.
pub(crate) fn acquire(request: &LockRequest) -> Result<AcquireOutcome, LockError> {
    // The sidecar root is protected before any record in it is read or
    // written: a loose, linked or foreign tree is never trusted with holder
    // state. The mutex remains the authority; the records are evidence.
    super::secure_directory::secure_directory(&record_root()).map_err(|error| {
        LockError::ProtectedRootRefused {
            detail: error.message().to_owned(),
        }
    })?;
    let name = wide(&mutex_name(&request.scope));
    // bInitialOwner = FALSE: the object may already exist with a live owner.
    // SAFETY: the name is NUL terminated and the attributes are default.
    let handle = unsafe { CreateMutexW(std::ptr::null(), 0, name.as_ptr()) };
    if handle.is_null() {
        return Err(LockError::Os {
            operation: "CreateMutexW",
            code: last_error(),
        });
    }

    // SAFETY: the handle is valid for the duration of the call.
    let wait = unsafe { WaitForSingleObject(handle, 0) };
    if wait == WAIT_TIMEOUT {
        let path = record_path(&request.scope, session_id());
        let holder = match read_record(&path) {
            RecordRead::Record(record) => Some(record),
            _ => None,
        };
        close(handle);
        return Ok(AcquireOutcome::Busy { holder });
    }
    if wait == WAIT_FAILED || (wait != WAIT_OBJECT_0 && wait != WAIT_ABANDONED) {
        let code = if wait == WAIT_FAILED {
            last_error()
        } else {
            wait as i64
        };
        close(handle);
        return Err(LockError::Os {
            operation: "WaitForSingleObject",
            code,
        });
    }

    let monotonic_ms = monotonic_millis();
    let current_boot = boot_token(request.wall_now_ms, monotonic_ms);
    let path = record_path(&request.scope, session_id());
    let (prior, epoch) = prior_from(read_record(&path), current_boot, wait);
    if let PriorState::Known { record, .. } = &prior {
        if record.state == RecordState::Held && record.pid == std::process::id() {
            // This process already owns the mutex on another thread; taking it
            // again would be a recursive claim, which the contract does not have.
            // A *released* record from this process is a clean hand-back. The
            // wait above succeeded, so this thread owns the mutex now: release
            // it before closing, or the object stays owned â€” and is abandoned
            // again when this thread exits.
            unsafe {
                ReleaseMutex(handle);
            }
            close(handle);
            return Ok(AcquireOutcome::Busy {
                holder: Some(record.as_ref().clone()),
            });
        }
    }

    let thread = unsafe { GetCurrentThreadId() };
    let record = HolderRecord {
        schema: 1,
        state: RecordState::Held,
        pid: std::process::id(),
        thread,
        generation: request.identity.generation,
        epoch,
        wall_ms: request.wall_now_ms,
        monotonic_ms,
        boot_token: current_boot,
        session_id: request.identity.session_id.clone(),
        host_id: request.identity.host_id.clone(),
        broker_instance: request.identity.broker_instance.clone(),
        lease_id: request.lease_id.clone(),
        login_session: session_id().to_string(),
        display: String::new(),
    };
    if let Err(error) = write_record(&path, &record) {
        // A claim we cannot describe is released immediately rather than kept.
        unsafe {
            ReleaseMutex(handle);
        }
        close(handle);
        return Err(LockError::Os {
            operation: "write holder record",
            code: error.raw_os_error().unwrap_or(0) as i64,
        });
    }
    Ok(AcquireOutcome::Acquired {
        lock: Box::new(DesktopLock {
            platform: PlatformLock {
                handle,
                owner_thread: thread,
                record_path: path,
            },
            record,
        }),
        prior,
        epoch,
    })
}

pub(crate) fn release(lock: DesktopLock) -> crate::desktop_lock::ReleaseOutcome {
    let DesktopLock { platform, record } = lock;
    let current = unsafe { GetCurrentThreadId() };
    if current != platform.owner_thread {
        // The claim stays with the acquiring thread: handing the value back
        // keeps the handle open, so the owning thread can still release it.
        let owner_thread = platform.owner_thread;
        return crate::desktop_lock::ReleaseOutcome::ForeignThread {
            lock: Box::new(DesktopLock { platform, record }),
            owner_thread,
            current_thread: current,
        };
    }
    let mut released = record.clone();
    released.state = RecordState::Released;
    let _ = write_record(&platform.record_path, &released);
    // SAFETY: the calling thread owns the mutex, so this release is valid.
    unsafe {
        ReleaseMutex(platform.handle);
    }
    close(platform.handle);
    crate::desktop_lock::ReleaseOutcome::Released
}

/// Replace the held record atomically: a concurrent reader sees either the old
/// bytes or the new ones, never a torn file.
pub(crate) fn rewrite(platform: &PlatformLock, record: &HolderRecord) -> Result<(), LockError> {
    let path = &platform.record_path;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| LockError::Os {
            operation: "create record directory",
            code: error.raw_os_error().unwrap_or(0) as i64,
        })?;
    }
    // SAFETY: the thread id is informational and used only in the temp name.
    let thread = unsafe { GetCurrentThreadId() };
    let staging = path.with_extension(format!("{}.{}.tmp", std::process::id(), thread));
    std::fs::write(&staging, record.encode()).map_err(|error| LockError::Os {
        operation: "write holder record",
        code: error.raw_os_error().unwrap_or(0) as i64,
    })?;
    if let Err(error) = std::fs::rename(&staging, path) {
        let _ = std::fs::remove_file(&staging);
        return Err(LockError::Os {
            operation: "replace holder record",
            code: error.raw_os_error().unwrap_or(0) as i64,
        });
    }
    Ok(())
}

/// Observe the lock and give it straight back: a probe never keeps ownership.
pub(crate) fn probe(scope: &str, _display: &str) -> Result<ProbeOutcome, LockError> {
    let name = wide(&mutex_name(scope));
    // SAFETY: the name is NUL terminated; SYNCHRONIZE is enough to wait.
    let handle = unsafe { OpenMutexW(MUTEX_ALL_ACCESS, 0, name.as_ptr()) };
    if handle.is_null() {
        let code = last_error();
        if code == 2 {
            // ERROR_FILE_NOT_FOUND: no object exists, so nobody holds it.
            return Ok(ProbeOutcome::Free);
        }
        return Err(LockError::Os {
            operation: "OpenMutexW",
            code,
        });
    }
    let path = record_path(scope, session_id());
    // SAFETY: the handle is valid for the duration of the call.
    let wait = unsafe { WaitForSingleObject(handle, 0) };
    let outcome = match wait {
        WAIT_TIMEOUT => ProbeOutcome::Held {
            holder: match read_record(&path) {
                RecordRead::Record(record) => Some(record),
                _ => None,
            },
        },
        WAIT_OBJECT_0 | WAIT_ABANDONED => {
            // The probe took ownership; give it back before answering.
            unsafe {
                ReleaseMutex(handle);
            }
            let record = match read_record(&path) {
                RecordRead::Record(record) => Some(record),
                _ => None,
            };
            if wait == WAIT_ABANDONED {
                ProbeOutcome::Abandoned { holder: record }
            } else if record.as_ref().is_some_and(|held| {
                // A mutex owned by the *calling* thread is re-entered by
                // WaitForSingleObject, so a successful wait does not by itself
                // mean the desktop is free.
                held.state == RecordState::Held
                    && held.pid == std::process::id()
                    && held.thread == unsafe { GetCurrentThreadId() }
            }) {
                ProbeOutcome::Held { holder: record }
            } else {
                ProbeOutcome::Free
            }
        }
        _ => ProbeOutcome::Unknown,
    };
    close(handle);
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::{record_path, session_id};
    use crate::desktop_lock::{
        acquire, handoff, probe, release, AcquireOutcome, DesktopLock, HolderRecord, LeftAs,
        LockIdentity, LockRequest, PriorState, ProbeOutcome, RecordState, ReleaseOutcome,
    };
    use std::sync::mpsc;
    use std::sync::{Mutex, OnceLock};

    /// Real mutexes and sidecar files are process-global; the tests that take
    /// them serialize here and use a unique scope each.
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn request(scope: &str) -> LockRequest {
        LockRequest {
            scope: scope.to_string(),
            display: String::new(),
            identity: LockIdentity {
                session_id: "s-test".to_string(),
                host_id: "host-test".to_string(),
                broker_instance: "broker-test".to_string(),
                generation: 7,
            },
            wall_now_ms: 1_700_000_000_000,
            lease_id: "lease.test".to_string(),
        }
    }

    fn cleanup(scope: &str) {
        let path = record_path(scope, session_id());
        if let Some(parent) = path.parent() {
            let _ = std::fs::remove_dir_all(parent);
        }
    }

    fn acquired(scope: &str) -> DesktopLock {
        cleanup(scope);
        match acquire(&request(scope)).expect("acquire") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(epoch, 1, "a fresh scope starts at epoch 1");
                assert_eq!(prior, PriorState::Absent);
                *lock
            }
            AcquireOutcome::Busy { .. } => panic!("a fresh scope must be free"),
        }
    }

    #[test]
    fn a_maximum_size_record_round_trips_inside_the_bound() {
        // Every bounded field at its ceiling: the encoding must fit the
        // derived record bound exactly and decode back to the same record.
        let wide = "x".repeat(crate::desktop_lock::MAX_ID_BYTES);
        let lease = "l".repeat(crate::desktop_lock::MAX_LEASE_BYTES);
        let record = HolderRecord {
            schema: 1,
            state: RecordState::Held,
            pid: 4242,
            thread: 7,
            generation: 3,
            epoch: 9,
            wall_ms: 1_700_000_000_000,
            monotonic_ms: 55_000,
            boot_token: 1_700_000_000_000 - 55_000,
            session_id: wide.clone(),
            host_id: wide.clone(),
            broker_instance: wide.clone(),
            lease_id: lease,
            login_session: wide.clone(),
            display: wide.clone(),
        };
        let encoded = record.encode();
        assert!(
            encoded.len() <= crate::desktop_lock::MAX_RECORD_BYTES,
            "maximum-size record encoded to {} bytes, bound {}",
            encoded.len(),
            crate::desktop_lock::MAX_RECORD_BYTES
        );
        let decoded = HolderRecord::decode(&encoded).expect("maximum record decodes");
        assert_eq!(decoded.session_id, wide);
        assert_eq!(decoded.pid, 4242);
        assert_eq!(decoded.epoch, 9);
    }

    #[test]
    fn a_recursive_claim_is_refused_and_a_second_process_acquires_after_release() {
        let _serial = serial();
        let scope = "test-recursive";
        let lock = acquired(scope);

        // Recursive: this process already holds the scope, so the same claim
        // again is refused — and the refusal must not strand the mutex owned.
        let second = acquire(&request(scope)).expect("recursive attempt");
        assert!(
            matches!(second, AcquireOutcome::Busy { .. }),
            "a recursive claim must be refused"
        );

        // The legitimate release frees the scope completely.
        match release(lock) {
            ReleaseOutcome::Released => {}
            other => panic!("legitimate release failed: {other:?}"),
        }

        // A different identity — the second process — acquires cleanly.
        let mut foreign = request(scope);
        foreign.identity.broker_instance = "broker-other".to_string();
        foreign.identity.session_id = "s-other".to_string();
        match acquire(&foreign).expect("second process acquire") {
            AcquireOutcome::Acquired { lock, .. } => match release(*lock) {
                ReleaseOutcome::Released => {}
                other => panic!("second process release failed: {other:?}"),
            },
            AcquireOutcome::Busy { .. } => {
                panic!("the scope stayed owned after the legitimate release")
            }
        }
        cleanup(scope);
    }

    #[test]
    fn a_second_thread_sees_busy_with_the_holder_identity() {
        let _serial = serial();
        let scope = "test-busy";
        let lock = acquired(scope);
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let outcome = acquire(&request("test-busy")).expect("second acquire");
            sender.send(outcome).expect("send");
        });
        let busy = receiver.recv().expect("outcome");
        match busy {
            AcquireOutcome::Busy { holder } => {
                let holder = holder.expect("the holder record is readable");
                assert_eq!(holder.session_id, "s-test");
                assert_eq!(holder.state, RecordState::Held);
            }
            AcquireOutcome::Acquired { .. } => panic!("a held mutex must be busy"),
        }
        assert!(release(lock).released());
        cleanup(scope);
    }

    #[test]
    fn release_from_a_foreign_thread_is_refused() {
        let _serial = serial();
        let scope = "test-foreign";
        let lock = acquired(scope);
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            sender.send(release(lock)).expect("send");
        });
        match receiver.recv().expect("outcome") {
            ReleaseOutcome::ForeignThread {
                lock,
                owner_thread,
                current_thread,
            } => {
                assert_ne!(owner_thread, 0, "the refusal names the owner thread");
                assert_ne!(current_thread, owner_thread);
                // The claim comes back with the refusal, so the owning thread
                // still holds it.
                assert_ne!(lock.epoch(), 0);
            }
            ReleaseOutcome::Released => panic!("a foreign thread must not release"),
        }
        // The claim is still held by the acquiring thread, which ends with the
        // process; the sidecar still says `held`, so the next acquire reports an
        // abandonment, which the next test observes.
        cleanup(scope);
    }

    #[test]
    fn release_marks_the_record_released_and_the_next_holder_is_clean() {
        let _serial = serial();
        let scope = "test-release";
        let lock = acquired(scope);
        assert_eq!(lock.epoch(), 1);
        assert!(release(lock).released());
        match acquire(&request(scope)).expect("reacquire") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(epoch, 2, "the epoch advances under the lock");
                match prior {
                    PriorState::Known { record, left } => {
                        assert_eq!(left, LeftAs::Released);
                        assert_eq!(record.epoch, 1);
                    }
                    other => panic!("expected a readable prior record, got {other:?}"),
                }
                assert!(release(*lock).released());
            }
            AcquireOutcome::Busy { .. } => panic!("a released lock must be free"),
        }
        cleanup(scope);
    }

    #[test]
    fn a_handoff_rewrites_the_record_under_the_same_lock() {
        let _serial = serial();
        let scope = "test-handoff";
        let mut lock = acquired(scope);
        let epoch = lock.epoch();
        let identity = (
            lock.record().login_session.clone(),
            lock.record().display.clone(),
        );
        let monotonic = crate::win32::monotonic_millis();
        let wall = 1_700_000_010_000u64;
        let successor = LockIdentity {
            session_id: "s-next".to_string(),
            host_id: "host-next".to_string(),
            broker_instance: "broker-next".to_string(),
            generation: 8,
        };
        let handed = handoff(&mut lock, successor, "lease.next", wall, monotonic).expect("handoff");
        assert_eq!(handed, epoch, "the lock epoch does not advance in-process");
        assert_eq!(lock.record().session_id, "s-next");
        assert_eq!(lock.record().lease_id, "lease.next");
        assert_eq!(lock.record().state, RecordState::Held);
        assert_eq!(
            (
                lock.record().login_session.clone(),
                lock.record().display.clone()
            ),
            identity,
            "a handoff cannot move the lease to another login or display"
        );
        match probe(scope, "").expect("probe") {
            ProbeOutcome::Held { holder } => {
                let holder = holder.expect("the successor record is readable");
                assert_eq!(holder.session_id, "s-next");
                assert_eq!(holder.generation, 8);
                assert_eq!(holder.epoch, epoch);
                assert_eq!(holder.pid, std::process::id());
                assert_eq!(holder.wall_ms, wall);
            }
            other => panic!("expected held, got {other:?}"),
        }
        assert!(release(lock).released());
        cleanup(scope);
    }

    /// Child mode for the handoff abandonment test: take the lock, rewrite the
    /// record to a successor, then exit without releasing.
    #[test]
    fn desktop_lock_child_hands_off_and_exits() {
        if std::env::var_os("NODE_REPL_DESKTOP_LOCK_HANDOFF_CHILD").is_none() {
            return;
        }
        let scope = std::env::var("NODE_REPL_DESKTOP_LOCK_SCOPE").expect("scope");
        let mut lock = match acquire(&request(&scope)).expect("child acquire") {
            AcquireOutcome::Acquired { lock, .. } => lock,
            AcquireOutcome::Busy { .. } => panic!("the child must start on a free scope"),
        };
        let successor = LockIdentity {
            session_id: "s-successor".to_string(),
            host_id: "host-successor".to_string(),
            broker_instance: "broker-successor".to_string(),
            generation: 11,
        };
        handoff(
            &mut lock,
            successor,
            "lease.successor",
            // The same wall sample as the acquire keeps the boot token inside
            // the tolerance the next acquire applies.
            1_700_000_000_000,
            crate::win32::monotonic_millis(),
        )
        .expect("child handoff");
        std::mem::forget(lock);
        std::process::exit(0);
    }

    #[test]
    fn a_child_that_hands_off_and_dies_names_the_successor_as_abandoned() {
        let _serial = serial();
        let scope = "test-handoff-abandoned";
        cleanup(scope);
        let exe = std::env::current_exe().expect("current exe");
        let status = std::process::Command::new(exe)
            .args(["desktop_lock_child_hands_off_and_exits", "--nocapture"])
            .env("NODE_REPL_DESKTOP_LOCK_HANDOFF_CHILD", "1")
            .env("NODE_REPL_DESKTOP_LOCK_SCOPE", scope)
            .status()
            .expect("spawn the child");
        assert!(
            status.success(),
            "the child must acquire, hand off and exit"
        );
        match acquire(&request(scope)).expect("acquire after the child died") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(epoch, 2, "the dead successor owned the first lock epoch");
                match prior {
                    PriorState::Known { record, left } => {
                        assert_eq!(left, LeftAs::Abandoned);
                        assert_eq!(record.state, RecordState::Held);
                        assert_eq!(record.session_id, "s-successor");
                        assert_eq!(record.lease_id, "lease.successor");
                    }
                    other => panic!("expected an abandoned successor, got {other:?}"),
                }
                assert!(release(*lock).released());
            }
            AcquireOutcome::Busy { .. } => panic!("a dead holder is not busy"),
        }
        cleanup(scope);
    }

    #[test]
    fn a_torn_record_reads_as_unreadable_and_is_never_invented() {
        let _serial = serial();
        let scope = "test-torn";
        let lock = acquired(scope);
        assert!(release(lock).released());
        let path = record_path(scope, session_id());
        std::fs::write(&path, b"not a record").expect("torn write");
        match acquire(&request(scope)).expect("acquire") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(prior, PriorState::Unreadable);
                assert_eq!(epoch, 1, "an unreadable record does not advance the epoch");
                assert!(release(*lock).released());
            }
            AcquireOutcome::Busy { .. } => panic!("a released lock must be free"),
        }
        cleanup(scope);
    }

    #[test]
    fn a_record_from_another_boot_is_discarded() {
        let _serial = serial();
        let scope = "test-boot";
        let lock = acquired(scope);
        let record = lock.record().clone();
        assert!(release(lock).released());
        let stale = HolderRecord {
            // A wall clock far beyond the tolerance of this boot.
            boot_token: record.boot_token + 60 * 60 * 1000,
            ..record
        };
        std::fs::write(record_path(scope, session_id()), stale.encode()).expect("stale write");
        match acquire(&request(scope)).expect("acquire") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(prior, PriorState::Absent);
                assert_eq!(epoch, 1);
                assert!(release(*lock).released());
            }
            AcquireOutcome::Busy { .. } => panic!("a released lock must be free"),
        }
        cleanup(scope);
    }

    #[test]
    fn the_probe_reports_free_held_and_gives_the_lock_back() {
        let _serial = serial();
        let scope = "test-probe";
        assert_eq!(probe(scope, "").expect("probe"), ProbeOutcome::Free);
        let lock = acquired(scope);
        match probe(scope, "").expect("probe") {
            ProbeOutcome::Held { holder } => {
                assert_eq!(holder.expect("holder").session_id, "s-test");
            }
            other => panic!("expected held, got {other:?}"),
        }
        assert!(release(lock).released());
        // The probe took and returned the mutex, so the scope is free again and
        // a fresh acquire still succeeds.
        assert_eq!(probe(scope, "").expect("probe"), ProbeOutcome::Free);
        let lock = acquired(scope);
        assert!(release(lock).released());
        cleanup(scope);
    }

    /// Child mode for the abandonment test: take the lock, then exit while
    /// holding it so the kernel marks the mutex abandoned.
    #[test]
    fn desktop_lock_child_holds_and_exits() {
        if std::env::var_os("NODE_REPL_DESKTOP_LOCK_CHILD").is_none() {
            return;
        }
        let scope = std::env::var("NODE_REPL_DESKTOP_LOCK_SCOPE").expect("scope");
        let lock = match acquire(&request(&scope)).expect("child acquire") {
            AcquireOutcome::Acquired { lock, .. } => lock,
            AcquireOutcome::Busy { .. } => panic!("the child must start on a free scope"),
        };
        // Exit without releasing: the record stays `held` and the mutex becomes
        // abandoned when the kernel closes the last handle.
        std::mem::forget(lock);
        std::process::exit(0);
    }

    #[test]
    fn a_child_that_dies_holding_the_lock_is_reported_as_abandoned() {
        let _serial = serial();
        let scope = "test-abandoned";
        cleanup(scope);
        let exe = std::env::current_exe().expect("current exe");
        let status = std::process::Command::new(exe)
            .args(["desktop_lock_child_holds_and_exits", "--nocapture"])
            .env("NODE_REPL_DESKTOP_LOCK_CHILD", "1")
            .env("NODE_REPL_DESKTOP_LOCK_SCOPE", scope)
            .status()
            .expect("spawn the child");
        assert!(status.success(), "the child must acquire and exit");
        match acquire(&request(scope)).expect("acquire after the child died") {
            AcquireOutcome::Acquired { lock, prior, epoch } => {
                assert_eq!(epoch, 2, "the dead holder owned epoch 1");
                match prior {
                    PriorState::Known { record, left } => {
                        assert_eq!(left, LeftAs::Abandoned);
                        assert_eq!(record.state, RecordState::Held);
                    }
                    other => panic!("expected an abandoned prior holder, got {other:?}"),
                }
                assert!(release(*lock).released());
            }
            AcquireOutcome::Busy { .. } => panic!("a dead holder is not busy"),
        }
        cleanup(scope);
    }
}
