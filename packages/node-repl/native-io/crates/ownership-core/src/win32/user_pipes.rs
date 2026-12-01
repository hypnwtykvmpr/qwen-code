//! User-facing private named-pipe listener, connector and duplex connection.
//!
//! This is the transport primitive behind `pipe.listen`, `pipe.accept` and
//! `pipe.connect` on Windows. It is deliberately separate from
//! `reference_pipes`, which creates one single-quota instance per child stdio
//! direction and never reads or writes a byte: a user listener is a multi
//! instance server that owns real client bytes.
//!
//! Publication rules:
//!
//! * Every instance is created with an explicit DACL granting the current user
//!   and `LocalSystem` only, and in local byte mode. The first instance uses
//!   `FILE_FLAG_FIRST_PIPE_INSTANCE`, so a squatter is detected, never adopted.
//! * `PipeListenerOptions::max_instances` is the exact OS instance quota and
//!   the concurrent connection cap. A delivered connection whose operations are
//!   proved settled returns its own server handle to a listener-owned recycle
//!   queue instead of closing it, so the last name owner never disappears
//!   between a connection close and the next recycle.
//! * Every operation on a handle created here is overlapped. Its `OVERLAPPED`
//!   and owned buffer live in the pending object until `GetOverlappedResult`
//!   proves completion. `CancelIoEx` requests cancellation only; the object is
//!   reaped before it is freed, and an observer deadline never frees it.
//! * A completed read or write is retained as a fact until the caller observes
//!   it through `read`/`write`, or until `close` reports the late outcome. A
//!   settlement pass never discards a proved payload or accepted prefix.
//! * There is no thread per call and no internal thread pool. Accept, read,
//!   write and connect are polled by the caller, and cancellation is a shared
//!   token the caller sets independently.
//! * Closing a listener stops listening and settles pending accepts; unsettled
//!   instances are retained for a retry. Connections already delivered stay
//!   alive and independent.
//! * Native half-close is not implemented here. A logical directional fence is
//!   a worker-level contract; this module only proves whole-endpoint close.

use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_ACCESS_DENIED, ERROR_ALREADY_EXISTS, ERROR_BROKEN_PIPE,
    ERROR_FILE_NOT_FOUND, ERROR_IO_INCOMPLETE, ERROR_IO_PENDING, ERROR_NO_DATA,
    ERROR_OPERATION_ABORTED, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED, ERROR_PIPE_NOT_CONNECTED,
    GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, GetFileType, ReadFile, WriteFile, FILE_FLAG_FIRST_PIPE_INSTANCE,
    FILE_FLAG_OVERLAPPED, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TYPE_PIPE, OPEN_EXISTING,
    PIPE_ACCESS_DUPLEX, PIPE_ACCESS_INBOUND, PIPE_ACCESS_OUTBOUND,
};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
    GetNamedPipeInfo, GetNamedPipeServerProcessId, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_TYPE_MESSAGE, PIPE_WAIT,
};
use windows_sys::Win32::System::Threading::{CreateEventW, ResetEvent};
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};

use super::handle::{OwnedHandle, WaitOutcome};
use super::reference_pipes::PipeSecurity;
use super::time::monotonic_millis;
use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT};

/// The documented Windows pipe-name limit: the entire `\\.\pipe\<name>` string
/// is at most 256 characters (UTF-16 code units).
pub const USER_PIPE_NAME_MAX: usize = 256;
/// Frozen chunk ceiling for one overlapped write.
pub const USER_PIPE_MAX_WRITE_BYTES: usize = 256 * 1024;
/// Frozen chunk ceiling for one overlapped read.
pub const USER_PIPE_MAX_READ_BYTES: usize = 256 * 1024;
/// Largest instance quota a listener may request; `CreateNamedPipeW` accepts
/// at most 254 instances.
pub const USER_PIPE_MAX_INSTANCES: u32 = 254;

/// The requested name is owned by another pipe instance.
pub const PIPE_NAME_IN_USE: &str = "NATIVE_PIPE_NAME_IN_USE";
/// The operation was cancelled and reaped; no completion is claimed.
pub const PIPE_CANCELLED: &str = "NATIVE_PIPE_CANCELLED";
/// The bounded observation deadline elapsed.
pub const PIPE_DEADLINE_EXPIRED: &str = "NATIVE_PIPE_DEADLINE_EXPIRED";
/// `pipe.connect` saw no name before its deadline.
pub const PIPE_ENDPOINT_MISSING: &str = "NATIVE_PIPE_ENDPOINT_MISSING";
/// `pipe.connect` saw a name with no free instance before its deadline.
pub const PIPE_ENDPOINT_BUSY: &str = "NATIVE_PIPE_ENDPOINT_BUSY";
/// An established target failed with an unexpected OS error.
pub const PIPE_ENDPOINT_BROKEN: &str = "NATIVE_PIPE_ENDPOINT_BROKEN";
/// The target is a message-mode pipe; byte transport is not substituted.
pub const PIPE_MESSAGE_MODE_UNSUPPORTED: &str = "NATIVE_PIPE_MESSAGE_UNSUPPORTED";

const PIPE_PREFIX: &str = r"\\.\pipe\";
const ADVISORY_BUFFER_BYTES: u32 = 64 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(2);
const CONNECT_BACKOFF_INITIAL_MS: u64 = 10;
/// Cap on each missing-endpoint exponential delay (independent of the aggregate window).
const CONNECT_BACKOFF_CAP_MS: u64 = 250;
/// Aggregate Windows connector retry window shared by missing and busy (CONNECT-SPEC).
const CONNECT_RETRY_WINDOW_MS: u64 = 250;

/// Bounded cleanup observation. `complete` is true only after every pending
/// overlapped operation has been reaped and the handle closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeCleanupObservation {
    pub complete: bool,
    pub certainty: crate::Certainty,
    pub pending: Vec<String>,
}

impl PipeCleanupObservation {
    fn proved() -> Self {
        Self {
            complete: true,
            certainty: crate::Certainty::Proved,
            pending: Vec::new(),
        }
    }

    fn pending(items: Vec<String>) -> Self {
        Self {
            complete: false,
            certainty: crate::Certainty::Uncertain,
            pending: items,
        }
    }
}

/// Shared cancellation intent. The adapter sets it independently of the call
/// that is blocked; every poll loop checks it between native operations.
#[derive(Clone, Default)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

/// The access one listener instance or one client end requests.
///
/// A one-way user pipe is a real Windows direction: an `Inbound` server
/// instance reads what its client writes, and an `Outbound` instance writes
/// what its client reads. The connector asks for the opposite access, so the
/// two ends always agree and a wrong-direction handle is refused by the OS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipeAccess {
    Duplex,
    Inbound,
    Outbound,
}

impl PipeAccess {
    /// The `CreateNamedPipeW` access mode for a server instance.
    fn listener_mode(self) -> u32 {
        match self {
            Self::Duplex => PIPE_ACCESS_DUPLEX,
            Self::Inbound => PIPE_ACCESS_INBOUND,
            Self::Outbound => PIPE_ACCESS_OUTBOUND,
        }
    }

    /// The `CreateFileW` access a client must ask for to join this instance.
    fn client_access(self) -> u32 {
        match self {
            Self::Duplex => GENERIC_READ | GENERIC_WRITE,
            Self::Inbound => GENERIC_WRITE,
            Self::Outbound => GENERIC_READ,
        }
    }
}

/// Structure of one listener pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipeListenerOptions {
    /// Concurrent accepted connections. The OS instance quota is this plus the
    /// always-listening anchor.
    pub max_instances: u32,
    /// Which direction this listener serves. Uniform across the pool.
    pub access: PipeAccess,
    pub inbound_buffer_bytes: u32,
    pub outbound_buffer_bytes: u32,
}

impl Default for PipeListenerOptions {
    fn default() -> Self {
        Self {
            max_instances: 1,
            access: PipeAccess::Duplex,
            inbound_buffer_bytes: ADVISORY_BUFFER_BYTES,
            outbound_buffer_bytes: ADVISORY_BUFFER_BYTES,
        }
    }
}

/// Validates a local named-pipe name before any native effect.
///
/// Microsoft documents the `PipeName` component as any character except a
/// backslash, with the entire `\\.\pipe\<name>` string at most 256 characters.
/// Characters such as `.` or `..` are ordinary name text and are not rejected.
pub fn validate_user_pipe_name(name: &str) -> Result<()> {
    if !name.starts_with(PIPE_PREFIX) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name is not a local pipe name",
        ));
    }
    let units = name.encode_utf16().collect::<Vec<_>>();
    if units.len() > USER_PIPE_NAME_MAX || units.len() <= PIPE_PREFIX.len() {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name is out of the documented length bound",
        ));
    }
    if units.contains(&0) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name contains an embedded NUL",
        ));
    }
    let segment = &name[PIPE_PREFIX.len()..];
    if segment.contains('\\') {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name contains a second path separator",
        ));
    }
    // The tail must stay inside the pipe namespace: a forward slash is a
    // separator the pipe API does not document but the object manager can
    // fold, and a dot segment is traversal material the moment any separator
    // form survives. Neither is a pipe name.
    if segment.contains('/') {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name contains a forward slash",
        ));
    }
    if segment == "." || segment == ".." || segment.contains("..") {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the pipe name contains a dot segment",
        ));
    }
    Ok(())
}

/// True when every OS instance of the pipe is accounted for. A caller reports
/// `CAPACITY_EXCEEDED` from this without touching native state. The exact
/// invariant is `instances + delivered + queued + retired <= cap`.
pub fn pool_saturated(
    listening_instances: u32,
    delivered_connections: u32,
    queued_instances: u32,
    retired_instances: u32,
    ceiling: u32,
) -> bool {
    listening_instances
        .saturating_add(delivered_connections)
        .saturating_add(queued_instances)
        .saturating_add(retired_instances)
        >= ceiling
}

enum Reap {
    Pending,
    Completed(u32),
    Failed { transferred: u32, error: CoreError },
}

// Test-only fault injection: makes the next N reaps report Pending so the
// bounded retention path is exercised deterministically.
#[cfg(test)]
thread_local! {
    static FORCE_PENDING_REAPS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

fn forced_pending_reap() -> bool {
    #[cfg(test)]
    {
        FORCE_PENDING_REAPS.with(|count| {
            let remaining = count.get();
            if remaining == 0 {
                false
            } else {
                count.set(remaining - 1);
                true
            }
        })
    }
    #[cfg(not(test))]
    {
        false
    }
}

#[cfg(test)]
fn force_pending_reaps(count: u32) {
    FORCE_PENDING_REAPS.with(|value| value.set(count));
}

const FAULT_DISCONNECT: u8 = 1;
const FAULT_ARM: u8 = 2;

// Test seam over the `ConnectNamedPipe` invocation itself: the fault hook
// fires before the call, so it can never exercise the post-call
// classification. Tests substitute the kernel answer — synchronous success,
// a synchronous error, or a genuine pend — and observe what the instance
// does with it.
#[cfg(test)]
thread_local! {
    static CONNECT_OVERRIDE: std::cell::Cell<Option<(i32, u32)>> = const { std::cell::Cell::new(None) };
    /// Queued `CreateFileW` failures for connector witnesses. `Some(error)` skips
    /// the real open and reports that Win32 code; the queue is drained FIFO.
    static CREATE_FILE_ERRORS: std::cell::RefCell<std::collections::VecDeque<u32>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
}

#[cfg(test)]
fn set_connect_override(answer: Option<(i32, u32)>) {
    CONNECT_OVERRIDE.with(|slot| slot.set(answer));
}

#[cfg(test)]
fn push_create_file_errors(errors: impl IntoIterator<Item = u32>) {
    CREATE_FILE_ERRORS.with(|queue| queue.borrow_mut().extend(errors));
}

#[cfg(test)]
fn clear_create_file_errors() {
    CREATE_FILE_ERRORS.with(|queue| queue.borrow_mut().clear());
}

fn connect_named_pipe(handle: HANDLE, overlapped: *mut OVERLAPPED) -> (i32, u32) {
    #[cfg(test)]
    if let Some(answer) = CONNECT_OVERRIDE.with(|slot| slot.get()) {
        return answer;
    }
    let ok = unsafe { ConnectNamedPipe(handle, overlapped) };
    let error = unsafe { GetLastError() };
    (ok, error)
}

fn create_file_user_pipe(open_wide: &[u16], access: u32) -> (HANDLE, u32) {
    #[cfg(test)]
    if let Some(error) = CREATE_FILE_ERRORS.with(|queue| queue.borrow_mut().pop_front()) {
        return (INVALID_HANDLE_VALUE, error);
    }
    let raw = unsafe {
        CreateFileW(
            open_wide.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED | super::ipc::pipe_client_sqos_flags(),
            ptr::null_mut(),
        )
    };
    let error = if raw == INVALID_HANDLE_VALUE || raw.is_null() {
        unsafe { GetLastError() }
    } else {
        0
    };
    (raw, error)
}
const FAULT_ADOPT: u8 = 4;

// Test-only one-shot fault injection for the last-owner ownership paths.
#[cfg(test)]
thread_local! {
    static PIPE_FAULTS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    static PIPE_FAULT_SKIP: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

fn injected_fault(flag: u8) -> bool {
    #[cfg(test)]
    {
        let _ = flag;
        PIPE_FAULTS.with(|value| {
            let current = value.get();
            if current & flag == 0 {
                return false;
            }
            let skip = PIPE_FAULT_SKIP.with(|counter| counter.get());
            if skip > 0 {
                PIPE_FAULT_SKIP.with(|counter| counter.set(skip - 1));
                return false;
            }
            value.set(current & !flag);
            true
        })
    }
    #[cfg(not(test))]
    {
        let _ = flag;
        false
    }
}

#[cfg(test)]
fn force_fault(flag: u8) {
    PIPE_FAULTS.with(|value| value.set(value.get() | flag));
}

#[cfg(test)]
fn force_fault_after(flag: u8, skip: u8) {
    force_fault(flag);
    PIPE_FAULT_SKIP.with(|value| value.set(skip));
}

#[cfg(test)]
fn clear_faults() {
    PIPE_FAULTS.with(|value| value.set(0));
    PIPE_FAULT_SKIP.with(|value| value.set(0));
}

/// One stable overlapped operation slot.
///
/// The `OVERLAPPED` is boxed so its address never moves while the kernel owns
/// it, and the event is a manual-reset object owned for the same lifetime.
struct PendingOverlapped {
    overlapped: Box<OVERLAPPED>,
    event: OwnedHandle,
}

// The slot is moved between threads but never polled concurrently: every access
// goes through `&mut`. The kernel owns the pointed-to memory until completion,
// which is why the value must be reaped before it is dropped.
unsafe impl Send for PendingOverlapped {}
unsafe impl Sync for PendingOverlapped {}

impl PendingOverlapped {
    fn new(what: &'static str) -> Result<Self> {
        let raw = unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) };
        let event = OwnedHandle::from_raw_checked(raw, HANDLE_OPERATION_FAILED, what)?;
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = event.as_raw();
        Ok(Self {
            overlapped: Box::new(overlapped),
            event,
        })
    }

    fn reset(&mut self) {
        unsafe { ResetEvent(self.event.as_raw()) };
    }

    fn ptr(&mut self) -> *mut OVERLAPPED {
        &mut *self.overlapped
    }

    fn result_ptr(&self) -> *const OVERLAPPED {
        &*self.overlapped
    }

    /// Non-blocking completion observation. The event is signalled only when
    /// the kernel owns a completed result, so a timed-out wait proves nothing.
    fn try_reap(&mut self, handle: HANDLE) -> Reap {
        if forced_pending_reap() {
            return Reap::Pending;
        }
        if self.event.wait(0) != WaitOutcome::Signaled {
            return Reap::Pending;
        }
        let mut transferred: u32 = 0;
        let ok = unsafe { GetOverlappedResult(handle, self.result_ptr(), &mut transferred, 0) };
        if ok != 0 {
            return Reap::Completed(transferred);
        }
        let error = unsafe { GetLastError() };
        if error == ERROR_IO_INCOMPLETE {
            return Reap::Pending;
        }
        Reap::Failed {
            transferred,
            error: CoreError::win32(HANDLE_OPERATION_FAILED, "GetOverlappedResult", error),
        }
    }

    /// Blocking reap used only after `CancelIoEx` or in `Drop`, where the
    /// kernel memory must be released safely.
    fn reap_blocking(&mut self, handle: HANDLE) {
        let mut transferred: u32 = 0;
        unsafe { GetOverlappedResult(handle, self.result_ptr(), &mut transferred, 1) };
    }

    fn cancel(&self, handle: HANDLE) {
        unsafe { CancelIoEx(handle, self.result_ptr()) };
    }
}

/// What a bounded accept observed.
#[derive(Debug)]
pub enum AcceptPoll {
    /// No client yet; the pending accept stays owned and reapable.
    Pending,
    Connected(Box<UserPipeConnection>),
    /// A completed peer is ready but must stay owned (listener or worker
    /// capacity). The instance is not detached.
    AtCapacity,
    /// Cancellation was requested and every pending accept was reaped.
    Cancelled,
    Closed,
}

/// Pre-detach publication decision for `accept_with_publish`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishDecision {
    /// Detach and deliver the completed peer.
    Deliver,
    /// Keep the peer owned; caller should treat the accept as Pending.
    KeepPending,
    /// Keep the peer owned; caller should surface CAPACITY_EXCEEDED.
    AtCapacity,
}

/// Outcome of one bounded read.
#[derive(Debug, PartialEq, Eq)]
pub enum ReadPoll {
    Data(Vec<u8>),
    Eof,
    /// The retained read did not complete before the observer deadline.
    Pending,
    Cancelled,
    Failed(CoreError),
}

/// Outcome of one bounded write. `Failed` still carries the exact prefix the OS
/// accepted before the failure.
#[derive(Debug)]
pub enum WritePoll {
    Written {
        accepted: usize,
    },
    Pending,
    /// Cancellation proves no completion;  is the exact prefix the
    /// kernel reported (zero for an aborted overlapped operation).
    Cancelled {
        accepted: usize,
    },
    Failed {
        accepted: usize,
        error: CoreError,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReapOutcome {
    Clean,
    Pending,
}

/// Close accounting for one connection. A completed read or write is reported
/// here instead of being discarded, even when it completed during shutdown.
#[derive(Debug)]
pub struct PipeConnectionClose {
    pub cleanup: PipeCleanupObservation,
    pub late_read: Option<ReadPoll>,
    pub late_write: Option<WritePoll>,
}

/// What a listener close observed.
pub struct PipeListenerClose {
    pub closed: bool,
    /// Already-connected instances that no `accept` had delivered yet. They are
    /// returned, never silently dropped.
    pub pending_connections: Vec<UserPipeConnection>,
    pub cleanup: PipeCleanupObservation,
}

/// One armed server instance.
struct ServerInstance {
    handle: Option<OwnedHandle>,
    pending: PendingOverlapped,
    armed: bool,
    completed: bool,
    vanished: bool,
    cancel_requested: bool,
}

impl ServerInstance {
    fn create(
        security: &mut PipeSecurity,
        name: &str,
        options: &PipeListenerOptions,
    ) -> Result<Self> {
        Self::open(security, name, options, false)
    }

    /// The first instance detects an existing name. `ERROR_ACCESS_DENIED`,
    /// `ERROR_ALREADY_EXISTS` and `ERROR_PIPE_BUSY` all mean the name is
    /// already owned (the last because the owner's instance quota is full).
    fn create_first(
        security: &mut PipeSecurity,
        name: &str,
        options: &PipeListenerOptions,
    ) -> Result<Self> {
        Self::open(security, name, options, true)
    }

    fn open(
        security: &mut PipeSecurity,
        name: &str,
        options: &PipeListenerOptions,
        first: bool,
    ) -> Result<Self> {
        let name_wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
        // bInheritHandle is 0: a user connection handle never enters a child.
        let attributes = security.attributes_exclusive();
        let instance_quota = options.max_instances;
        let mut mode = options.access.listener_mode() | FILE_FLAG_OVERLAPPED;
        if first {
            mode |= FILE_FLAG_FIRST_PIPE_INSTANCE;
        }
        let raw = unsafe {
            CreateNamedPipeW(
                name_wide.as_ptr(),
                mode,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                instance_quota,
                options.outbound_buffer_bytes,
                options.inbound_buffer_bytes,
                0,
                &attributes,
            )
        };
        if raw == INVALID_HANDLE_VALUE || raw.is_null() {
            let error = unsafe { GetLastError() };
            if first
                && (error == ERROR_ACCESS_DENIED
                    || error == ERROR_ALREADY_EXISTS
                    || error == ERROR_PIPE_BUSY)
            {
                return Err(CoreError::new(
                    PIPE_NAME_IN_USE,
                    "the pipe name is already owned by another server",
                ));
            }
            return Err(CoreError::win32(
                HANDLE_OPERATION_FAILED,
                "CreateNamedPipeW(user pipe)",
                error,
            ));
        }
        let handle = OwnedHandle::from_raw_checked(
            raw,
            HANDLE_OPERATION_FAILED,
            "CreateNamedPipeW(user pipe)",
        )?;
        let pending = PendingOverlapped::new("CreateEventW(pipe accept)")?;
        Ok(Self {
            handle: Some(handle),
            pending,
            armed: false,
            completed: false,
            vanished: false,
            cancel_requested: false,
        })
    }

    /// Adopts an existing server handle whose connection is finished but whose
    /// instance is still owned. The handle keeps the name alive. On failure the
    /// exact handle is returned so the caller can retain it instead of closing
    /// the last name owner.
    fn adopt(handle: OwnedHandle) -> std::result::Result<Self, (OwnedHandle, CoreError)> {
        if injected_fault(FAULT_ADOPT) {
            return Err((
                handle,
                CoreError::new(HANDLE_OPERATION_FAILED, "injected pipe adopt failure"),
            ));
        }
        match PendingOverlapped::new("CreateEventW(pipe accept)") {
            Ok(pending) => Ok(Self {
                handle: Some(handle),
                pending,
                armed: false,
                completed: false,
                vanished: false,
                cancel_requested: false,
            }),
            Err(error) => Err((handle, error)),
        }
    }

    /// Disconnects the current client and re-arms this same instance. Used when
    /// a pending accept was cancelled or its client vanished: the exact handle
    /// is never dropped, so the last name owner cannot disappear.
    fn reset_for_reuse(&mut self) -> Result<()> {
        if let Err(error) = self.disconnect() {
            // The instance cannot be trusted to listen again. Keep the handle
            // owned and make it terminal for this listener; cleanup closes it.
            self.armed = false;
            self.completed = false;
            self.vanished = true;
            self.cancel_requested = false;
            return Err(error);
        }
        self.armed = false;
        self.completed = false;
        self.vanished = false;
        self.cancel_requested = false;
        self.pending.reset();
        self.arm()
    }

    /// Terminates the current client so the instance can listen again. A
    /// disconnected or already-vanished instance is a proved disconnect.
    fn disconnect(&self) -> Result<()> {
        if injected_fault(FAULT_DISCONNECT) {
            return Err(CoreError::new(
                HANDLE_OPERATION_FAILED,
                "injected pipe disconnect failure",
            ));
        }
        let handle = self.raw()?;
        if unsafe { DisconnectNamedPipe(handle) } != 0 {
            return Ok(());
        }
        let error = unsafe { GetLastError() };
        if error == ERROR_PIPE_NOT_CONNECTED || error == ERROR_NO_DATA {
            return Ok(());
        }
        Err(CoreError::win32(
            HANDLE_OPERATION_FAILED,
            "DisconnectNamedPipe(user pipe)",
            error,
        ))
    }

    fn raw(&self) -> Result<HANDLE> {
        self.handle
            .as_ref()
            .map(OwnedHandle::as_raw)
            .ok_or_else(|| CoreError::new(PIPE_CANCELLED, "the pipe instance is closed"))
    }

    /// Issues one overlapped `ConnectNamedPipe` when not already armed.
    fn arm(&mut self) -> Result<()> {
        if self.armed || self.completed || self.vanished || self.cancel_requested {
            return Ok(());
        }
        if injected_fault(FAULT_ARM) {
            return Err(CoreError::new(
                HANDLE_OPERATION_FAILED,
                "injected pipe arm failure",
            ));
        }
        let handle = self.raw()?;
        self.pending.reset();
        let overlapped = self.pending.ptr();
        let (ok, last_error) = connect_named_pipe(handle, overlapped);
        if ok != 0 {
            self.completed = true;
            return Ok(());
        }
        match last_error {
            // Only a genuinely pending overlapped arms the instance: anything
            // else already has its answer, and a phantom arm would wait on â€”
            // or try to cancel â€” an operation that never existed.
            ERROR_IO_PENDING => {
                self.armed = true;
                Ok(())
            }
            // A client connected before the call: a valid early connection.
            ERROR_PIPE_CONNECTED => {
                self.completed = true;
                Ok(())
            }
            ERROR_NO_DATA | ERROR_PIPE_NOT_CONNECTED | ERROR_BROKEN_PIPE => {
                self.vanished = true;
                Ok(())
            }
            error => Err(CoreError::win32(
                HANDLE_OPERATION_FAILED,
                "ConnectNamedPipe(user pipe)",
                error,
            )),
        }
    }

    /// Non-blocking completion observation.
    fn poll(&mut self) -> Result<InstancePoll> {
        if self.completed {
            return Ok(InstancePoll::Connected);
        }
        if self.vanished {
            return Ok(InstancePoll::Vanished);
        }
        if !self.armed {
            return Ok(InstancePoll::NotArmed);
        }
        let handle = self.raw()?;
        match self.pending.try_reap(handle) {
            Reap::Completed(_) => {
                self.armed = false;
                self.completed = true;
                Ok(InstancePoll::Connected)
            }
            Reap::Pending => Ok(InstancePoll::Pending),
            Reap::Failed { error, .. } => {
                self.armed = false;
                if error.win32_code() == Some(ERROR_OPERATION_ABORTED) {
                    return Ok(InstancePoll::Cancelled);
                }
                if is_pipe_closed_error(&error) {
                    return Ok(InstancePoll::Vanished);
                }
                Err(error)
            }
        }
    }

    fn request_cancel(&mut self) {
        if self.armed && !self.completed && !self.cancel_requested {
            if let Some(handle) = self.handle.as_ref() {
                self.pending.cancel(handle.as_raw());
            }
            self.cancel_requested = true;
        }
    }

    fn client_pid(&self) -> Option<u32> {
        let handle = self.handle.as_ref()?;
        let mut pid: u32 = 0;
        let ok = unsafe { GetNamedPipeClientProcessId(handle.as_raw(), &mut pid) };
        (ok != 0).then_some(pid)
    }

    fn take_handle(&mut self) -> Option<OwnedHandle> {
        self.armed = false;
        self.handle.take()
    }
}

impl Drop for ServerInstance {
    fn drop(&mut self) {
        if self.armed {
            // Cancellation is a request; the operation must still be reaped
            // before the OVERLAPPED, event and handle memory go away.
            if let Some(handle) = self.handle.as_ref() {
                let raw = handle.as_raw();
                self.pending.cancel(raw);
                self.pending.reap_blocking(raw);
            }
            self.armed = false;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InstancePoll {
    NotArmed,
    Pending,
    Connected,
    Cancelled,
    Vanished,
}

/// Handles returned by settled connections, waiting for the listener to
/// disconnect and re-arm them. The closed flag is the single transition that
/// admits or refuses a cross-thread hand-back.
struct RecycleQueue {
    handles: Vec<OwnedHandle>,
    capacity: u32,
    closed: bool,
}

type RecycleLantern = Arc<Mutex<RecycleQueue>>;

/// A private multi-instance listener. It never reads or writes bytes itself:
/// each delivered connection owns its own handle and byte operations.
pub struct UserPipeListener {
    name: String,
    options: PipeListenerOptions,
    security: PipeSecurity,
    /// Armed listening instances not yet delivered.
    instances: Vec<ServerInstance>,
    /// Instances whose pending accept could not be settled within a close
    /// deadline. They are retried as the exact same objects.
    retired: Vec<ServerInstance>,
    /// Exact-handle recycling shared with delivered connections.
    lantern: RecycleLantern,
    delivered: Arc<AtomicU32>,
    /// A last-owner reset/arm failure. Intake stops and every owned handle is
    /// retained until explicit cleanup.
    failed: Option<CoreError>,
    closing: bool,
    closed: bool,
}

// The listener is moved, never shared: every method takes `&mut self`, so the
// non-Sync descriptor storage cannot be aliased across threads.
unsafe impl Send for UserPipeListener {}

impl std::fmt::Debug for UserPipeListener {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("UserPipeListener")
            .field("name", &self.name)
            .field("listening", &self.instances.len())
            .field("delivered", &self.delivered_connections())
            .field("queued", &self.queued_instances())
            .field("closing", &self.closing)
            .field("closed", &self.closed)
            .finish()
    }
}

impl UserPipeListener {
    pub fn create(name: &str, options: PipeListenerOptions) -> Result<Self> {
        validate_user_pipe_name(name)?;
        if options.max_instances == 0 || options.max_instances > USER_PIPE_MAX_INSTANCES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the pipe connection cap is out of bounds",
            ));
        }
        let mut security = PipeSecurity::create()?;
        let first = ServerInstance::create_first(&mut security, name, &options)?;
        let mut listener = Self {
            name: name.to_owned(),
            options,
            security,
            instances: vec![first],
            retired: Vec::new(),
            lantern: Arc::new(Mutex::new(RecycleQueue {
                handles: Vec::new(),
                capacity: options.max_instances,
                closed: false,
            })),
            delivered: Arc::new(AtomicU32::new(0)),
            failed: None,
            closing: false,
            closed: false,
        };
        listener.recycle_and_arm()?;
        Ok(listener)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Concurrent connection cap; also the exact OS instance quota.
    pub fn max_instances(&self) -> u32 {
        self.options.max_instances
    }

    /// Settled connection handles waiting to be disconnected and re-armed.
    pub fn queued_instances(&self) -> u32 {
        let queue = self.lantern.lock().expect("recycle queue");
        queue.handles.len() as u32
    }

    /// Instances currently offering the name to a new client.
    pub fn listening_instances(&self) -> u32 {
        self.instances.len() as u32
    }

    /// Instances retained after an unsettled close; retry `close`.
    pub fn pending_accepts(&self) -> u32 {
        self.retired.len() as u32
    }

    /// Accepted connections not yet proved closed.
    pub fn delivered_connections(&self) -> u32 {
        self.delivered.load(Ordering::SeqCst)
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Reuses settled connection handles first, then creates instances only
    /// while `instances + delivered + queued + retired < cap`. The OS instance
    /// quota is never exceeded and no extra anchor is invented.
    pub fn recycle(&mut self) -> Result<u32> {
        if let Some(error) = self.failed.as_ref() {
            return Err(error.clone());
        }
        if self.closing || self.closed {
            return Ok(0);
        }
        let cap = self.options.max_instances;
        // Claim one queued handle at a time. Untouched handles stay in the
        // listener-owned queue, so an early error can never drop them.
        let mut reused = 0;
        loop {
            let claimed = {
                let mut queue = self.lantern.lock().expect("recycle queue");
                if queue.closed || queue.handles.is_empty() {
                    None
                } else {
                    Some(queue.handles.remove(0))
                }
            };
            let Some(handle) = claimed else {
                break;
            };
            let mut instance = match ServerInstance::adopt(handle) {
                Ok(instance) => instance,
                Err((handle, error)) => {
                    // Re-queue exactly this handle; every untouched handle is
                    // still owned by the shared queue.
                    let mut queue = self.lantern.lock().expect("recycle queue");
                    if !queue.closed && (queue.handles.len() as u32) < queue.capacity {
                        queue.handles.insert(0, handle);
                    } else {
                        drop(handle);
                    }
                    drop(queue);
                    self.failed = Some(error.clone());
                    return Err(error);
                }
            };
            if let Err(error) = instance.reset_for_reuse() {
                // Keep the exact instance owned; cleanup closes it later.
                self.retired.push(instance);
                self.failed = Some(error.clone());
                return Err(error);
            }
            self.instances.push(instance);
            reused += 1;
        }
        let (queued, delivered) = {
            let queue = self.lantern.lock().expect("recycle queue");
            (
                queue.handles.len() as u32,
                self.delivered.load(Ordering::SeqCst),
            )
        };
        let retired = self.retired.len() as u32;
        let mut listening = self.instances.len() as u32;
        let mut created = 0;
        while !pool_saturated(listening, delivered, queued, retired, cap) {
            let instance =
                match ServerInstance::create(&mut self.security, &self.name, &self.options) {
                    Ok(instance) => instance,
                    Err(error) => {
                        self.failed = Some(error.clone());
                        return Err(error);
                    }
                };
            self.instances.push(instance);
            listening += 1;
            created += 1;
        }
        // Arm any freshly created instance (reused ones were already armed).
        for index in 0..self.instances.len() {
            if let Err(error) = self.instances[index].arm() {
                // The instance stays owned in the pool.
                self.failed = Some(error.clone());
                return Err(error);
            }
        }
        Ok(reused + created)
    }

    fn recycle_and_arm(&mut self) -> Result<u32> {
        let created = self.recycle()?;
        for instance in &mut self.instances {
            instance.arm()?;
        }
        Ok(created)
    }

    /// Bounded, pollable accept.
    ///
    /// Publication intent is checked at entry and again immediately before a
    /// connection is returned. An already-cancelled or expired accept never
    /// publishes a connection; a connection that completed earlier stays owned
    /// and is delivered by a later accept.
    pub fn accept(&mut self, deadline_ms: u64, cancel: &CancelToken) -> Result<AcceptPoll> {
        self.accept_with_publish(deadline_ms, cancel, || PublishDecision::Deliver)
    }

    /// Like `accept`, but detaches a completed peer only when `may_publish`
    /// returns `Deliver`. `KeepPending` / `AtCapacity` leave the exact
    /// connected instance owned for a later accept.
    pub fn accept_with_publish(
        &mut self,
        deadline_ms: u64,
        cancel: &CancelToken,
        mut may_publish: impl FnMut() -> PublishDecision,
    ) -> Result<AcceptPoll> {
        if self.closed || self.closing {
            return Ok(AcceptPoll::Closed);
        }
        if let Some(error) = self.failed.as_ref() {
            return Err(error.clone());
        }
        if cancel.is_cancelled() {
            return Ok(if self.cancel_pending(deadline_ms)? {
                AcceptPoll::Cancelled
            } else {
                AcceptPoll::Pending
            });
        }
        if monotonic_millis() >= deadline_ms {
            return Ok(AcceptPoll::Pending);
        }
        self.recycle()?;
        loop {
            for index in 0..self.instances.len() {
                match self.instances[index].poll()? {
                    InstancePoll::Connected => {
                        // Re-check publication intent immediately before the
                        // only successful return.
                        if cancel.is_cancelled() {
                            return Ok(if self.cancel_pending(deadline_ms)? {
                                AcceptPoll::Cancelled
                            } else {
                                AcceptPoll::Pending
                            });
                        }
                        if monotonic_millis() >= deadline_ms {
                            // Keep the completed connection owned for a later
                            // accept; nothing is dropped.
                            return Ok(AcceptPoll::Pending);
                        }
                        match may_publish() {
                            PublishDecision::KeepPending => {
                                return Ok(AcceptPoll::Pending);
                            }
                            PublishDecision::AtCapacity => {
                                return Ok(AcceptPoll::AtCapacity);
                            }
                            PublishDecision::Deliver => {}
                        }
                        if self.delivered.load(Ordering::SeqCst) >= self.options.max_instances {
                            // The completed connection stays owned; no client is
                            // accepted beyond the exact instance quota.
                            return Ok(AcceptPoll::AtCapacity);
                        }
                        let instance = self.instances.remove(index);
                        return Ok(AcceptPoll::Connected(Box::new(self.deliver(instance))));
                    }
                    InstancePoll::Cancelled | InstancePoll::Vanished => {
                        // Reuse the exact handle: dropping the last instance
                        // here would reopen the name with first=false.
                        if let Err(error) = self.instances[index].reset_for_reuse() {
                            self.failed = Some(error.clone());
                            return Err(error);
                        }
                    }
                    InstancePoll::NotArmed => {
                        if let Err(error) = self.instances[index].arm() {
                            self.failed = Some(error.clone());
                            return Err(error);
                        }
                    }
                    InstancePoll::Pending => {}
                }
            }
            if self.instances.is_empty() {
                // Every owned instance is delivered, queued, or retired; the
                // next recycle restores one. No handle is fabricated.
                return Ok(AcceptPoll::AtCapacity);
            }
            if cancel.is_cancelled() {
                return Ok(if self.cancel_pending(deadline_ms)? {
                    AcceptPoll::Cancelled
                } else {
                    AcceptPoll::Pending
                });
            }
            if monotonic_millis() >= deadline_ms {
                return Ok(AcceptPoll::Pending);
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Cancels only in-flight accepts. Completed connections are retained and
    /// remain owned; unrelated clients are never cleared by a cancellation.
    /// Returns true only when every in-flight accept was reaped.
    fn cancel_pending(&mut self, deadline_ms: u64) -> Result<bool> {
        for instance in &mut self.instances {
            if !instance.completed {
                instance.request_cancel();
            }
        }
        let mut settled = true;
        let mut keep = Vec::new();
        for mut instance in std::mem::take(&mut self.instances) {
            if instance.completed || !instance.armed {
                keep.push(instance);
                continue;
            }
            loop {
                match instance.poll() {
                    Ok(InstancePoll::Connected) => {
                        // A late connection is retained, never dropped.
                        keep.push(instance);
                        break;
                    }
                    Ok(InstancePoll::Pending) => {
                        if monotonic_millis() >= deadline_ms {
                            settled = false;
                            keep.push(instance);
                            break;
                        }
                        std::thread::sleep(POLL_INTERVAL);
                    }
                    Ok(_) | Err(_) => {
                        // Cancelled or vanished: keep and reuse the exact
                        // handle. A failed reset makes the listener terminal
                        // while the handle stays owned for cleanup.
                        if let Err(error) = instance.reset_for_reuse() {
                            keep.push(instance);
                            self.instances = keep;
                            self.failed = Some(error.clone());
                            return Err(error);
                        }
                        keep.push(instance);
                        break;
                    }
                }
            }
        }
        self.instances = keep;
        if settled {
            self.recycle_and_arm()?;
        }
        Ok(settled)
    }

    fn deliver(&self, mut instance: ServerInstance) -> UserPipeConnection {
        let peer = instance.client_pid();
        let handle = instance.take_handle();
        drop(instance);
        self.delivered.fetch_add(1, Ordering::SeqCst);
        UserPipeConnection::from_server(
            handle,
            peer,
            Some(self.delivered.clone()),
            Some(self.lantern.clone()),
        )
    }

    /// Stops intake and settles pending accepts. Delivered connections are
    /// untouched. Unsettled accepts are retained for another `close` call.
    pub fn close(&mut self, deadline_ms: u64) -> PipeListenerClose {
        if self.closed {
            return PipeListenerClose {
                closed: true,
                pending_connections: Vec::new(),
                cleanup: PipeCleanupObservation::proved(),
            };
        }
        self.closing = true;
        // One synchronized transition: after this lock, a delivered connection
        // either already handed its handle to the queue (and it is taken here)
        // or sees the closed flag and closes the handle itself.
        let queued = {
            let mut queue = self.lantern.lock().expect("recycle queue");
            queue.closed = true;
            std::mem::take(&mut queue.handles)
        };
        let mut pending_connections = Vec::new();
        let mut pending = Vec::new();
        let mut retained = Vec::new();
        for handle in queued {
            // A queued handle is a finished connection whose instance is still
            // owned; settle it like any other non-listening instance.
            if let Ok(instance) = ServerInstance::adopt(handle).map_err(|(handle, error)| {
                drop(handle);
                error
            }) {
                if let Some(rest) = self.settle_for_close(
                    instance,
                    deadline_ms,
                    &mut pending_connections,
                    &mut pending,
                ) {
                    retained.push(rest);
                }
            }
        }
        for instance in std::mem::take(&mut self.retired) {
            if let Some(rest) = self.settle_for_close(
                instance,
                deadline_ms,
                &mut pending_connections,
                &mut pending,
            ) {
                retained.push(rest);
            }
        }
        for instance in std::mem::take(&mut self.instances) {
            if let Some(rest) = self.settle_for_close(
                instance,
                deadline_ms,
                &mut pending_connections,
                &mut pending,
            ) {
                retained.push(rest);
            }
        }
        self.retired = retained;
        self.closed = self.retired.is_empty();
        let cleanup = if pending.is_empty() && self.retired.is_empty() {
            PipeCleanupObservation::proved()
        } else {
            PipeCleanupObservation::pending(pending)
        };
        PipeListenerClose {
            closed: self.closed,
            pending_connections,
            cleanup,
        }
    }

    /// Returns `Some(instance)` only when it could not be settled and must be
    /// retained; unsettled instances are never dropped on this bounded path.
    fn settle_for_close(
        &self,
        mut instance: ServerInstance,
        deadline_ms: u64,
        pending_connections: &mut Vec<UserPipeConnection>,
        pending: &mut Vec<String>,
    ) -> Option<ServerInstance> {
        match instance.poll() {
            Ok(InstancePoll::Connected) => {
                pending_connections.push(self.deliver(instance));
                None
            }
            _ => {
                instance.request_cancel();
                let settled = self.reap_instance(&mut instance, deadline_ms);
                if settled {
                    // A client may have connected during the cancel window.
                    if matches!(instance.poll(), Ok(InstancePoll::Connected)) {
                        pending_connections.push(self.deliver(instance));
                    }
                    None
                } else {
                    pending.push("listener".to_owned());
                    Some(instance)
                }
            }
        }
    }

    fn reap_instance(&self, instance: &mut ServerInstance, deadline_ms: u64) -> bool {
        if !instance.armed {
            return true;
        }
        loop {
            match instance.poll() {
                Ok(InstancePoll::Pending) => {
                    if monotonic_millis() >= deadline_ms {
                        return false;
                    }
                    std::thread::sleep(POLL_INTERVAL);
                }
                Ok(InstancePoll::Connected) => {
                    instance.armed = false;
                    return true;
                }
                Ok(_) | Err(_) => {
                    instance.armed = false;
                    return true;
                }
            }
        }
    }
}

/// One accepted or connected duplex pipe. All operations are overlapped and
/// pollable; nothing is freed until the kernel proves completion.
pub struct UserPipeConnection {
    handle: Option<OwnedHandle>,
    delivered: Option<Arc<AtomicU32>>,
    /// Server-side only: the listener's exact-handle recycle queue.
    lantern: Option<RecycleLantern>,
    closing: bool,
    closed: bool,
    peer_pid: Option<u32>,
    read: Option<ReadOp>,
    write: Option<WriteOp>,
}

// The connection is moved, never shared: every method takes `&mut self`.
unsafe impl Send for UserPipeConnection {}

impl std::fmt::Debug for UserPipeConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("UserPipeConnection")
            .field("closed", &self.closed)
            .field("closing", &self.closing)
            .field("peer_pid", &self.peer_pid)
            .field("reading", &self.read.is_some())
            .field("writing", &self.write.is_some())
            .finish()
    }
}

struct ReadOp {
    pending: PendingOverlapped,
    buffer: Vec<u8>,
    state: ReadState,
}

enum ReadState {
    InFlight,
    Complete(usize),
    Eof,
    Cancelled,
    Failed(CoreError),
}

struct WriteOp {
    pending: PendingOverlapped,
    buffer: Vec<u8>,
    state: WriteState,
}

enum WriteState {
    InFlight,
    Done(usize),
    Cancelled { accepted: usize },
    Failed { accepted: usize, error: CoreError },
}

impl UserPipeConnection {
    fn from_server(
        handle: Option<OwnedHandle>,
        peer_pid: Option<u32>,
        delivered: Option<Arc<AtomicU32>>,
        lantern: Option<RecycleLantern>,
    ) -> Self {
        Self {
            handle,
            delivered,
            lantern,
            closing: false,
            closed: false,
            peer_pid,
            read: None,
            write: None,
        }
    }

    fn raw(&self) -> Result<HANDLE> {
        self.handle
            .as_ref()
            .map(OwnedHandle::as_raw)
            .ok_or_else(|| CoreError::new(PIPE_CANCELLED, "the pipe connection is closed"))
    }

    pub fn peer_pid(&self) -> Option<u32> {
        self.peer_pid
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Bounded read. A read that does not finish before the deadline is retained
    /// and observed by the next call; the first call's `max_bytes` window stays
    /// in force.
    pub fn read(
        &mut self,
        max_bytes: usize,
        deadline_ms: u64,
        cancel: &CancelToken,
    ) -> Result<ReadPoll> {
        if self.closed || self.closing {
            return Ok(ReadPoll::Cancelled);
        }
        if max_bytes == 0 || max_bytes > USER_PIPE_MAX_READ_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the pipe read window is out of bounds",
            ));
        }
        if self.read.is_none() {
            self.begin_read(max_bytes)?;
        } else if self.read.as_ref().is_some_and(|op| {
            matches!(op.state, ReadState::InFlight) && op.buffer.len() != max_bytes
        }) {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "a retained pipe read must be retried with the same window",
            ));
        }
        loop {
            match self.poll_read()? {
                Some(state) => return Ok(state),
                None => {
                    if cancel.is_cancelled() {
                        self.cancel_ops();
                        if self.observe_ops(deadline_ms) {
                            return Ok(ReadPoll::Cancelled);
                        }
                        return Ok(ReadPoll::Pending);
                    }
                    if monotonic_millis() >= deadline_ms {
                        return Ok(ReadPoll::Pending);
                    }
                    std::thread::sleep(POLL_INTERVAL);
                }
            }
        }
    }

    /// Bounded write. The bytes are copied into an owned buffer and stay valid
    /// until the kernel proves completion. A retained write must be retried with
    /// the same bytes; its accepted prefix is exact.
    pub fn write(
        &mut self,
        bytes: &[u8],
        deadline_ms: u64,
        cancel: &CancelToken,
    ) -> Result<WritePoll> {
        if self.closed || self.closing {
            return Ok(WritePoll::Cancelled { accepted: 0 });
        }
        if bytes.is_empty() || bytes.len() > USER_PIPE_MAX_WRITE_BYTES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the pipe write window is out of bounds",
            ));
        }
        match &self.write {
            None => self.begin_write(bytes)?,
            Some(op)
                if matches!(op.state, WriteState::InFlight)
                    && (op.buffer.len() != bytes.len() || op.buffer.as_slice() != bytes) =>
            {
                return Err(CoreError::new(
                    INVALID_ARGUMENT,
                    "a retained pipe write must be retried with the same bytes",
                ));
            }
            Some(_) => {}
        }
        loop {
            match self.poll_write()? {
                Some(outcome) => return Ok(outcome),
                None => {
                    if cancel.is_cancelled() {
                        self.cancel_ops();
                        if self.observe_ops(deadline_ms) {
                            return Ok(WritePoll::Cancelled { accepted: 0 });
                        }
                        return Ok(WritePoll::Pending);
                    }
                    if monotonic_millis() >= deadline_ms {
                        return Ok(WritePoll::Pending);
                    }
                    std::thread::sleep(POLL_INTERVAL);
                }
            }
        }
    }

    fn begin_read(&mut self, max_bytes: usize) -> Result<()> {
        let handle = self.raw()?;
        let mut pending = PendingOverlapped::new("CreateEventW(pipe read)")?;
        let mut buffer = vec![0u8; max_bytes];
        pending.reset();
        let mut immediate: u32 = 0;
        let ok = unsafe {
            ReadFile(
                handle,
                buffer.as_mut_ptr(),
                buffer.len() as u32,
                &mut immediate,
                pending.ptr(),
            )
        };
        let state = if ok != 0 {
            if immediate == 0 {
                buffer.clear();
                ReadState::Eof
            } else {
                buffer.truncate(immediate as usize);
                ReadState::Complete(immediate as usize)
            }
        } else {
            let error = unsafe { GetLastError() };
            if error == ERROR_IO_PENDING {
                ReadState::InFlight
            } else if is_pipe_closed_error_code(error) {
                ReadState::Eof
            } else {
                ReadState::Failed(CoreError::win32(
                    HANDLE_OPERATION_FAILED,
                    "ReadFile(user pipe)",
                    error,
                ))
            }
        };
        self.read = Some(ReadOp {
            pending,
            buffer,
            state,
        });
        Ok(())
    }

    fn begin_write(&mut self, bytes: &[u8]) -> Result<()> {
        let handle = self.raw()?;
        let mut pending = PendingOverlapped::new("CreateEventW(pipe write)")?;
        let buffer = bytes.to_vec();
        pending.reset();
        let mut immediate: u32 = 0;
        let ok = unsafe {
            WriteFile(
                handle,
                buffer.as_ptr(),
                buffer.len() as u32,
                &mut immediate,
                pending.ptr(),
            )
        };
        let state = if ok != 0 {
            WriteState::Done(immediate as usize)
        } else {
            let error = unsafe { GetLastError() };
            if error == ERROR_IO_PENDING {
                WriteState::InFlight
            } else {
                WriteState::Failed {
                    accepted: immediate as usize,
                    error: CoreError::win32(HANDLE_OPERATION_FAILED, "WriteFile(user pipe)", error),
                }
            }
        };
        self.write = Some(WriteOp {
            pending,
            buffer,
            state,
        });
        Ok(())
    }

    /// `Ok(None)` keeps the read pending.
    pub fn poll_read(&mut self) -> Result<Option<ReadPoll>> {
        let handle = self.raw()?;
        let Some(op) = self.read.as_mut() else {
            return Ok(Some(ReadPoll::Pending));
        };
        if !matches!(op.state, ReadState::InFlight) {
            let op = self.read.take().expect("read op");
            return Ok(Some(match op.state {
                ReadState::Complete(0) | ReadState::Eof => ReadPoll::Eof,
                ReadState::Complete(count) => {
                    debug_assert_eq!(count, op.buffer.len());
                    ReadPoll::Data(op.buffer)
                }
                ReadState::Cancelled => ReadPoll::Cancelled,
                ReadState::Failed(error) => ReadPoll::Failed(error),
                ReadState::InFlight => ReadPoll::Pending,
            }));
        }
        match op.pending.try_reap(handle) {
            Reap::Pending => Ok(None),
            Reap::Completed(transferred) => {
                let mut op = self.read.take().expect("read op");
                op.buffer.truncate(transferred as usize);
                if transferred == 0 {
                    Ok(Some(ReadPoll::Eof))
                } else {
                    Ok(Some(ReadPoll::Data(op.buffer)))
                }
            }
            Reap::Failed { error, .. } => {
                self.read = None;
                if error.win32_code() == Some(ERROR_OPERATION_ABORTED) {
                    return Ok(Some(ReadPoll::Cancelled));
                }
                if is_pipe_closed_error(&error) {
                    return Ok(Some(ReadPoll::Eof));
                }
                Ok(Some(ReadPoll::Failed(error)))
            }
        }
    }

    /// `Ok(None)` keeps the write pending.
    pub fn poll_write(&mut self) -> Result<Option<WritePoll>> {
        let handle = self.raw()?;
        let Some(op) = self.write.as_mut() else {
            return Ok(Some(WritePoll::Pending));
        };
        if !matches!(op.state, WriteState::InFlight) {
            let op = self.write.take().expect("write op");
            return Ok(Some(match op.state {
                WriteState::Done(accepted) => WritePoll::Written { accepted },
                WriteState::Cancelled { accepted } => WritePoll::Cancelled { accepted },
                WriteState::Failed { accepted, error } => WritePoll::Failed { accepted, error },
                WriteState::InFlight => WritePoll::Pending,
            }));
        }
        match op.pending.try_reap(handle) {
            Reap::Pending => Ok(None),
            Reap::Completed(transferred) => {
                self.write = None;
                Ok(Some(WritePoll::Written {
                    accepted: transferred as usize,
                }))
            }
            Reap::Failed { transferred, error } => {
                self.write = None;
                if error.win32_code() == Some(ERROR_OPERATION_ABORTED) {
                    return Ok(Some(WritePoll::Cancelled {
                        accepted: transferred as usize,
                    }));
                }
                Ok(Some(WritePoll::Failed {
                    accepted: transferred as usize,
                    error,
                }))
            }
        }
    }

    /// Cancels every in-flight operation. Cancellation is a request; it never
    /// proves completion.
    pub fn cancel(&mut self) {
        self.cancel_ops();
    }

    /// Cancels only the readable operation, leaving a pending write owned.
    pub fn cancel_read(&mut self) {
        let Ok(handle) = self.raw() else {
            return;
        };
        if let Some(read) = self.read.as_ref() {
            if matches!(read.state, ReadState::InFlight) {
                read.pending.cancel(handle);
            }
        }
    }

    /// Cancels only the writable operation, leaving a pending read owned.
    pub fn cancel_write(&mut self) {
        let Ok(handle) = self.raw() else {
            return;
        };
        if let Some(write) = self.write.as_ref() {
            if matches!(write.state, WriteState::InFlight) {
                write.pending.cancel(handle);
            }
        }
    }

    fn cancel_ops(&mut self) {
        let Ok(handle) = self.raw() else {
            return;
        };
        if let Some(read) = self.read.as_ref() {
            if matches!(read.state, ReadState::InFlight) {
                read.pending.cancel(handle);
            }
        }
        if let Some(write) = self.write.as_ref() {
            if matches!(write.state, WriteState::InFlight) {
                write.pending.cancel(handle);
            }
        }
    }

    /// Observes in-flight operations within the deadline without discarding a
    /// completed outcome. Returns true only when none remains in flight.
    pub fn reap(&mut self, deadline_ms: u64) -> ReapOutcome {
        if self.observe_ops(deadline_ms) {
            ReapOutcome::Clean
        } else {
            ReapOutcome::Pending
        }
    }

    /// Records every proved completion into its operation state. The state is
    /// what the next `read`/`write` or `close` reports; nothing is dropped.
    fn observe_ops(&mut self, deadline_ms: u64) -> bool {
        let Ok(handle) = self.raw() else {
            return true;
        };
        loop {
            let mut settled = true;
            if let Some(read) = self.read.as_mut() {
                if matches!(read.state, ReadState::InFlight) {
                    match read.pending.try_reap(handle) {
                        Reap::Pending => settled = false,
                        Reap::Completed(transferred) => {
                            read.buffer.truncate(transferred as usize);
                            read.state = if transferred == 0 {
                                ReadState::Eof
                            } else {
                                ReadState::Complete(transferred as usize)
                            };
                        }
                        Reap::Failed { error, .. } => {
                            read.state = if error.win32_code() == Some(ERROR_OPERATION_ABORTED) {
                                ReadState::Cancelled
                            } else if is_pipe_closed_error(&error) {
                                ReadState::Eof
                            } else {
                                ReadState::Failed(error)
                            };
                        }
                    }
                }
            }
            if let Some(write) = self.write.as_mut() {
                if matches!(write.state, WriteState::InFlight) {
                    match write.pending.try_reap(handle) {
                        Reap::Pending => settled = false,
                        Reap::Completed(transferred) => {
                            write.state = WriteState::Done(transferred as usize);
                        }
                        Reap::Failed { transferred, error } => {
                            write.state = if error.win32_code() == Some(ERROR_OPERATION_ABORTED) {
                                WriteState::Cancelled {
                                    accepted: transferred as usize,
                                }
                            } else {
                                WriteState::Failed {
                                    accepted: transferred as usize,
                                    error,
                                }
                            };
                        }
                    }
                }
            }
            if settled {
                return true;
            }
            if monotonic_millis() >= deadline_ms {
                return false;
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Bounded whole-endpoint close. A completed read or write is reported in
    /// `late_read`/`late_write`; an unproved teardown returns `complete:false`
    /// and keeps the handle and the in-flight operation owned for a retry.
    pub fn close(&mut self, deadline_ms: u64) -> PipeConnectionClose {
        if self.closed {
            return PipeConnectionClose {
                cleanup: PipeCleanupObservation::proved(),
                late_read: None,
                late_write: None,
            };
        }
        self.closing = true;
        self.cancel_ops();
        let settled = self.observe_ops(deadline_ms);
        let late_read = self.take_read_outcome();
        let late_write = self.take_write_outcome();
        if !settled {
            let mut pending = Vec::new();
            if self
                .read
                .as_ref()
                .is_some_and(|read| matches!(read.state, ReadState::InFlight))
            {
                pending.push("read".to_owned());
            }
            if self
                .write
                .as_ref()
                .is_some_and(|write| matches!(write.state, WriteState::InFlight))
            {
                pending.push("write".to_owned());
            }
            return PipeConnectionClose {
                cleanup: PipeCleanupObservation::pending(pending),
                late_read,
                late_write,
            };
        }
        self.finish_closed();
        PipeConnectionClose {
            cleanup: PipeCleanupObservation::proved(),
            late_read,
            late_write,
        }
    }

    fn take_read_outcome(&mut self) -> Option<ReadPoll> {
        let op = self.read.take()?;
        match op.state {
            ReadState::InFlight => {
                self.read = Some(op);
                None
            }
            ReadState::Complete(0) | ReadState::Eof => Some(ReadPoll::Eof),
            ReadState::Complete(count) => {
                debug_assert_eq!(count, op.buffer.len());
                Some(ReadPoll::Data(op.buffer))
            }
            ReadState::Cancelled => Some(ReadPoll::Cancelled),
            ReadState::Failed(error) => Some(ReadPoll::Failed(error)),
        }
    }

    fn take_write_outcome(&mut self) -> Option<WritePoll> {
        let op = self.write.take()?;
        match op.state {
            WriteState::InFlight => {
                self.write = Some(op);
                None
            }
            WriteState::Done(accepted) => Some(WritePoll::Written { accepted }),
            WriteState::Cancelled { accepted } => Some(WritePoll::Cancelled { accepted }),
            WriteState::Failed { accepted, error } => Some(WritePoll::Failed { accepted, error }),
        }
    }

    /// The single synchronized hand-back. A proved-settled server connection
    /// moves its own handle into the listener's recycle queue before the
    /// delivered count drops. If the listener already closed, the handle is
    /// closed here instead; the queue and the close flag are read under one
    /// lock, so the two paths cannot race into a double owner.
    fn finish_closed(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        let handle = self.handle.take();
        let Some(delivered) = self.delivered.take() else {
            // Client-side connection: nothing is shared with a listener.
            drop(handle);
            return;
        };
        match (self.lantern.take(), handle) {
            (Some(lantern), Some(handle)) => {
                let mut queue = lantern.lock().expect("recycle queue");
                if !queue.closed && (queue.handles.len() as u32) < queue.capacity {
                    queue.handles.push(handle);
                } else {
                    drop(handle);
                }
                drop(queue);
            }
            (_, other) => drop(other),
        }
        let _ = delivered.try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
            Some(value.saturating_sub(1))
        });
    }
}

impl Drop for UserPipeConnection {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        if let Some(handle) = self.handle.as_ref() {
            let raw = handle.as_raw();
            if let Some(read) = self.read.as_mut() {
                if matches!(read.state, ReadState::InFlight) {
                    read.pending.cancel(raw);
                    read.pending.reap_blocking(raw);
                }
            }
            if let Some(write) = self.write.as_mut() {
                if matches!(write.state, WriteState::InFlight) {
                    write.pending.cancel(raw);
                    write.pending.reap_blocking(raw);
                }
            }
        }
        // Hand the exact settled handle back (or close it if the listener is
        // already closed); only then do the pending slots and buffers drop.
        self.finish_closed();
    }
}

fn is_pipe_closed_error(error: &CoreError) -> bool {
    matches!(
        error.win32_code(),
        Some(ERROR_BROKEN_PIPE) | Some(ERROR_PIPE_NOT_CONNECTED) | Some(ERROR_NO_DATA)
    )
}

fn is_pipe_closed_error_code(error: u32) -> bool {
    matches!(
        error,
        ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED | ERROR_NO_DATA
    )
}

/// What one connector step observed. Every call performs at most one attempt;
/// a caller keeps the connector and polls it again.
#[derive(Debug)]
pub enum ConnectPoll {
    /// Nothing to observe yet; poll again no earlier than `next_attempt_ms`.
    Pending,
    Connected(Box<UserPipeConnection>),
}

/// Retained, pollable explicit local Windows-pipe connector.
///
/// The client end is opened overlapped so read/write are pollable. A handle
/// created after cancellation is closed and never published. An observer
/// deadline may stop further attempts, but a handle already obtained from
/// `CreateFileW` is kept and returned; the caller decides publication against
/// its own real deadline (the same retention rule accept already follows).
pub struct UserPipeConnector {
    /// The name in the `\\?\pipe\` form: the object manager is told not to
    /// normalize, so nothing in the tail can be reinterpreted at open time
    /// even if a separator form ever survived validation.
    open_wide: Vec<u16>,
    access: PipeAccess,
    next_attempt_ms: u64,
    backoff_ms: u64,
    /// Fixed on the first live poll before any OS attempt:
    /// `min(requestDeadline, start + CONNECT_RETRY_WINDOW_MS)`.
    retry_until_ms: Option<u64>,
    last_error: Option<u32>,
}

impl UserPipeConnector {
    pub fn new(name: &str) -> Result<Self> {
        Self::new_with_access(name, PipeAccess::Duplex)
    }

    /// Joins a listener with the access that listener serves.
    pub fn new_with_access(name: &str, access: PipeAccess) -> Result<Self> {
        validate_user_pipe_name(name)?;
        let open_form = name.replacen(PIPE_PREFIX, r"\\?\pipe\", 1);
        Ok(Self {
            open_wide: open_form.encode_utf16().chain(std::iter::once(0)).collect(),
            access,
            next_attempt_ms: 0,
            backoff_ms: CONNECT_BACKOFF_INITIAL_MS,
            retry_until_ms: None,
            last_error: None,
        })
    }

    /// Earliest monotonic instant at which `poll` may attempt again.
    pub fn next_attempt_ms(&self) -> u64 {
        self.next_attempt_ms
    }

    /// Absolute retry cutoff for this request, once the first live poll ran.
    #[cfg(test)]
    fn retry_until_ms(&self) -> Option<u64> {
        self.retry_until_ms
    }

    fn ensure_retry_until(&mut self, request_deadline_ms: u64, now: u64) -> u64 {
        match self.retry_until_ms {
            Some(until) => until,
            None => {
                let until = now
                    .saturating_add(CONNECT_RETRY_WINDOW_MS)
                    .min(request_deadline_ms);
                self.retry_until_ms = Some(until);
                until
            }
        }
    }

    /// Performs at most one connect attempt or schedules the next retry.
    ///
    /// `deadline_ms` is the caller's real absolute request deadline. Missing and
    /// busy share one aggregate retry window (`CONNECT_RETRY_WINDOW_MS`) anchored
    /// at the first live poll before any OS open. A successful open started
    /// before the cutoff keeps its handle for the caller's publication gate.
    pub fn poll(&mut self, deadline_ms: u64, cancel: &CancelToken) -> Result<ConnectPoll> {
        self.poll_with_clock(deadline_ms, cancel, monotonic_millis)
    }

    /// Testable connect step: `clock` supplies every monotonic sample so a
    /// witness can force the post-`CreateFileW` observation across a deadline.
    fn poll_with_clock(
        &mut self,
        deadline_ms: u64,
        cancel: &CancelToken,
        mut clock: impl FnMut() -> u64,
    ) -> Result<ConnectPoll> {
        // CONNECT-SPEC order: cancel, expiry, scheduled wake, then one CreateFileW.
        if cancel.is_cancelled() {
            return Err(CoreError::new(
                PIPE_CANCELLED,
                "the pipe connect was cancelled",
            ));
        }
        let now = clock();
        let retry_until = self.ensure_retry_until(deadline_ms, now);
        if now >= retry_until {
            return Err(self.retry_exhausted_error());
        }
        if now < self.next_attempt_ms {
            return Ok(ConnectPoll::Pending);
        }
        let (raw, open_error) =
            create_file_user_pipe(&self.open_wide, self.access.client_access());
        if raw != INVALID_HANDLE_VALUE && !raw.is_null() {
            let handle = OwnedHandle::from_raw_checked(
                raw,
                HANDLE_OPERATION_FAILED,
                "CreateFileW(user pipe)",
            )?;
            // Cancellation alone refuses publication. An elapsed observer
            // sample (including crossing the retry window after the open
            // started) must not drop a handle CreateFileW already produced;
            // the caller applies its real request deadline at publication.
            if cancel.is_cancelled() {
                drop(handle);
                return Err(CoreError::new(
                    PIPE_CANCELLED,
                    "the pipe connection was not published",
                ));
            }
            let _crossed = clock();
            if !is_byte_mode(&handle) {
                drop(handle);
                return Err(CoreError::new(
                    PIPE_MESSAGE_MODE_UNSUPPORTED,
                    "the target uses message-mode framing",
                ));
            }
            let mut peer: u32 = 0;
            let has_peer = unsafe { GetNamedPipeServerProcessId(handle.as_raw(), &mut peer) } != 0;
            return Ok(ConnectPoll::Connected(Box::new(
                UserPipeConnection::from_server(Some(handle), has_peer.then_some(peer), None, None),
            )));
        }
        let error = open_error;
        self.last_error = Some(error);
        match error {
            ERROR_PIPE_BUSY => {
                let now = clock();
                if now >= retry_until {
                    return Err(self.retry_exhausted_error());
                }
                // Schedule the next CreateFileW attempt. Do not wait inline.
                self.next_attempt_ms = now.saturating_add(1).min(retry_until);
                Ok(ConnectPoll::Pending)
            }
            ERROR_FILE_NOT_FOUND => {
                let now = clock();
                if now >= retry_until {
                    return Err(self.retry_exhausted_error());
                }
                let wait = self
                    .backoff_ms
                    .min(retry_until.saturating_sub(now))
                    .max(1);
                self.next_attempt_ms = now.saturating_add(wait).min(retry_until);
                self.backoff_ms = (self.backoff_ms.saturating_mul(2)).min(CONNECT_BACKOFF_CAP_MS);
                Ok(ConnectPoll::Pending)
            }
            _ => Err(CoreError::win32(
                PIPE_ENDPOINT_BROKEN,
                "the pipe connect failed",
                error,
            )),
        }
    }

    fn retry_exhausted_error(&self) -> CoreError {
        match self.last_error {
            Some(ERROR_PIPE_BUSY) => CoreError::win32(
                PIPE_ENDPOINT_BUSY,
                "the pipe stayed busy until the deadline",
                ERROR_PIPE_BUSY,
            ),
            Some(ERROR_FILE_NOT_FOUND) => CoreError::win32(
                PIPE_ENDPOINT_MISSING,
                "the pipe did not appear before the deadline",
                ERROR_FILE_NOT_FOUND,
            ),
            None => CoreError::new(
                PIPE_DEADLINE_EXPIRED,
                "the pipe request deadline elapsed before a connect attempt",
            ),
            Some(error) => CoreError::win32(PIPE_ENDPOINT_BROKEN, "the pipe connect failed", error),
        }
    }
}

/// True when a connected handle is a byte-mode pipe. A message-mode target is
/// reported as unsupported instead of being reinterpreted as bytes.
fn is_byte_mode(handle: &OwnedHandle) -> bool {
    // Fail closed: a handle whose type cannot be proved is never treated as a
    // byte pipe. The file type check comes first — a traversal that landed on
    // a regular file must not pass, whatever the pipe query then says.
    let file_type = unsafe { GetFileType(handle.as_raw()) };
    if file_type != FILE_TYPE_PIPE {
        return false;
    }
    let mut flags: u32 = 0;
    let ok = unsafe {
        GetNamedPipeInfo(
            handle.as_raw(),
            &mut flags,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        )
    };
    ok != 0 && (flags & PIPE_TYPE_MESSAGE) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::HANDLE_OPERATION_FAILED;
    use std::process;
    use std::sync::atomic::AtomicU32;
    use std::thread;
    use std::time::Instant;
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::{ReadFile, PIPE_ACCESS_DUPLEX};
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, PIPE_READMODE_MESSAGE, PIPE_TYPE_MESSAGE, PIPE_WAIT,
    };

    static NEXT_NAME: AtomicU32 = AtomicU32::new(1);

    fn unique_name(tag: &str) -> String {
        format!(
            r"\\.\pipe\node-repl-user-{}-{}-{}",
            process::id(),
            tag,
            NEXT_NAME.fetch_add(1, Ordering::SeqCst)
        )
    }

    fn soon(milliseconds: u64) -> u64 {
        monotonic_millis() + milliseconds
    }

    fn options(max_instances: u32) -> PipeListenerOptions {
        PipeListenerOptions {
            max_instances,
            ..PipeListenerOptions::default()
        }
    }

    fn access_options(max_instances: u32, access: PipeAccess) -> PipeListenerOptions {
        PipeListenerOptions {
            max_instances,
            access,
            ..PipeListenerOptions::default()
        }
    }

    fn connect_with(name: &str, budget_ms: u64, cancel: &CancelToken) -> UserPipeConnection {
        let mut connector = UserPipeConnector::new(name).expect("connector");
        let deadline = soon(budget_ms);
        loop {
            match connector.poll(deadline, cancel) {
                Ok(ConnectPoll::Connected(connection)) => return *connection,
                Ok(ConnectPoll::Pending) => {}
                Err(error) => panic!("connect failed: {error:?}"),
            }
            let now = monotonic_millis();
            if now >= deadline {
                panic!("connect convenience deadline");
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, deadline);
            thread::sleep(Duration::from_millis(wake - now));
        }
    }

    fn connect(name: &str) -> UserPipeConnection {
        connect_with(name, 2_000, &CancelToken::new())
    }

    fn connect_access_with(
        name: &str,
        access: PipeAccess,
        budget_ms: u64,
        cancel: &CancelToken,
    ) -> Result<UserPipeConnection> {
        let mut connector = UserPipeConnector::new_with_access(name, access)?;
        let deadline = soon(budget_ms);
        loop {
            match connector.poll(deadline, cancel)? {
                ConnectPoll::Connected(connection) => return Ok(*connection),
                ConnectPoll::Pending => {}
            }
            let now = monotonic_millis();
            if now >= deadline {
                panic!("connect convenience deadline");
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, deadline);
            thread::sleep(Duration::from_millis(wake - now));
        }
    }

    fn accept_one(listener: &mut UserPipeListener) -> UserPipeConnection {
        match listener.accept(soon(2_000), &CancelToken::new()) {
            Ok(AcceptPoll::Connected(connection)) => *connection,
            other => panic!("expected a connection, observed {other:?}"),
        }
    }

    fn message_mode_server(name: &str) -> thread::JoinHandle<()> {
        let wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
        let raw = unsafe {
            CreateNamedPipeW(
                wide.as_ptr(),
                PIPE_ACCESS_DUPLEX,
                PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT,
                1,
                4096,
                4096,
                0,
                ptr::null(),
            )
        };
        assert!(raw != INVALID_HANDLE_VALUE && !raw.is_null());
        let handle = OwnedHandle::from_raw_checked(raw, HANDLE_OPERATION_FAILED, "message server")
            .expect("message instance");
        thread::spawn(move || {
            unsafe { ConnectNamedPipe(handle.as_raw(), ptr::null_mut()) };
            let mut buffer = [0u8; 16];
            let mut read: u32 = 0;
            unsafe {
                ReadFile(
                    handle.as_raw(),
                    buffer.as_mut_ptr(),
                    buffer.len() as u32,
                    &mut read,
                    ptr::null_mut(),
                )
            };
        })
    }

    #[test]
    fn validates_the_documented_name_rules() {
        assert!(validate_user_pipe_name(r"\\.\pipe\node-repl-user-a").is_ok());
        assert!(validate_user_pipe_name(r"\\.\pipe\a b.c-d").is_ok());
        for bad in [
            "",
            r"relative",
            r"\\.\pipe\",
            r"\\.\pipe\a\b",
            // A dot segment is traversal material even with no separator
            // beside it: the audit repro.
            r"\\.\pipe\../C:/Windows/win.ini",
            r"\\.\pipe\..",
            r"\\.\pipe\.",
            r"\\.\pipe\a/../b",
            r"\\.\pipe\a/b",
            // The UNC form never enters: only the documented prefix is
            // admitted, so a `\\?\pipe\` (or forward-slash) spelling is
            // refused before any object-manager normalization can apply.
            r"\\?\pipe\node-repl-user-a",
            "//./pipe/node-repl-user-a",
        ] {
            assert!(validate_user_pipe_name(bad).is_err(), "accepted {bad:?}");
        }
        let long = format!(r"\\.\pipe\{}", "x".repeat(USER_PIPE_NAME_MAX));
        assert!(validate_user_pipe_name(&long).is_err());
        let exact = format!(
            r"\\.\pipe\{}",
            "x".repeat(USER_PIPE_NAME_MAX - PIPE_PREFIX.len())
        );
        assert!(validate_user_pipe_name(&exact).is_ok());
    }

    #[test]
    fn detects_a_name_owned_by_another_listener() {
        let name = unique_name("collision");
        let listener = UserPipeListener::create(&name, options(2)).expect("first listener");
        let error = UserPipeListener::create(&name, options(2)).expect_err("collision");
        assert_eq!(error.code(), PIPE_NAME_IN_USE, "{error:?}");
        drop(listener);
    }

    #[test]
    fn accepts_an_early_connection_and_exchanges_bytes() {
        let name = unique_name("early");
        let mut listener = UserPipeListener::create(&name, options(2)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        assert_eq!(server.peer_pid(), Some(process::id()));

        let cancel = CancelToken::new();
        let payload = b"early connection";
        match client
            .write(payload, soon(1_000), &cancel)
            .expect("client write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("write did not complete: {other:?}"),
        }
        match server.read(64, soon(1_000), &cancel).expect("server read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, payload),
            other => panic!("read did not return data: {other:?}"),
        }
    }

    #[test]
    fn inbound_listener_serves_a_writing_client_only() {
        let name = unique_name("inbound");
        let mut listener = UserPipeListener::create(&name, access_options(2, PipeAccess::Inbound))
            .expect("listener");
        let mut client =
            connect_access_with(&name, PipeAccess::Inbound, 2_000, &CancelToken::new())
                .expect("inbound client");
        let mut server = accept_one(&mut listener);

        let cancel = CancelToken::new();
        let payload = b"one way inbound";
        match client
            .write(payload, soon(1_000), &cancel)
            .expect("client write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("write did not complete: {other:?}"),
        }
        match server.read(64, soon(1_000), &cancel).expect("server read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, payload),
            other => panic!("read did not return data: {other:?}"),
        }
    }

    #[test]
    fn outbound_listener_serves_a_reading_client_only() {
        let name = unique_name("outbound");
        let mut listener = UserPipeListener::create(&name, access_options(2, PipeAccess::Outbound))
            .expect("listener");
        let mut client =
            connect_access_with(&name, PipeAccess::Outbound, 2_000, &CancelToken::new())
                .expect("outbound client");
        let mut server = accept_one(&mut listener);

        let cancel = CancelToken::new();
        let payload = b"one way outbound";
        match server
            .write(payload, soon(1_000), &cancel)
            .expect("server write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("write did not complete: {other:?}"),
        }
        match client.read(64, soon(1_000), &cancel).expect("client read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, payload),
            other => panic!("read did not return data: {other:?}"),
        }
    }

    #[test]
    fn one_way_instance_refuses_the_opposite_client_access() {
        let name = unique_name("wrong-access");
        let listener = UserPipeListener::create(&name, access_options(2, PipeAccess::Inbound))
            .expect("listener");
        let error = connect_access_with(&name, PipeAccess::Outbound, 1_000, &CancelToken::new())
            .expect_err("a reading client must not join an inbound instance");
        assert_eq!(error.code(), PIPE_ENDPOINT_BROKEN, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_ACCESS_DENIED), "{error:?}");
        drop(listener);
    }

    #[test]
    fn bounded_accept_reports_pending_then_reaps_cancellation() {
        let name = unique_name("accept-cancel");
        let mut listener = UserPipeListener::create(&name, options(2)).expect("listener");
        let cancel = CancelToken::new();
        match listener.accept(soon(30), &cancel).expect("accept pending") {
            AcceptPoll::Pending => {}
            other => panic!("expected pending, observed {other:?}"),
        }
        cancel.cancel();
        match listener
            .accept(soon(1_000), &cancel)
            .expect("accept cancel")
        {
            AcceptPoll::Cancelled => {}
            other => panic!("expected cancellation, observed {other:?}"),
        }
        assert_eq!(listener.listening_instances(), 2);
        assert_eq!(listener.delivered_connections(), 0);
    }

    #[test]
    fn expired_or_cancelled_accept_never_publishes_a_connection() {
        let name = unique_name("intent");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let _client = connect(&name);
        thread::sleep(Duration::from_millis(20));

        // Expired intent: the completed connection must stay owned.
        match listener
            .accept(monotonic_millis(), &CancelToken::new())
            .expect("expired accept")
        {
            AcceptPoll::Pending => {}
            other => panic!("expired accept published: {other:?}"),
        }
        assert_eq!(listener.delivered_connections(), 0);

        // Pre-cancelled intent: same rule, and the connection survives.
        let cancelled = CancelToken::new();
        cancelled.cancel();
        match listener
            .accept(soon(1_000), &cancelled)
            .expect("cancelled accept")
        {
            AcceptPoll::Cancelled => {}
            other => panic!("cancelled accept published: {other:?}"),
        }
        assert_eq!(listener.delivered_connections(), 0);

        let mut server = accept_one(&mut listener);
        assert_eq!(listener.delivered_connections(), 1);
        let cancel = CancelToken::new();
        match server.read(16, soon(10), &cancel).expect("read") {
            ReadPoll::Pending => {}
            other => panic!("retained connection was not live: {other:?}"),
        }
    }

    #[test]
    fn blocked_read_is_retained_and_completes_later() {
        let name = unique_name("read-blocked");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();

        match server.read(64, soon(30), &cancel).expect("pending read") {
            ReadPoll::Pending => {}
            other => panic!("expected a retained read, observed {other:?}"),
        }
        let mismatch = server
            .read(32, soon(10), &cancel)
            .expect_err("changed window");
        assert_eq!(mismatch.code(), INVALID_ARGUMENT);
        let payload = b"after the deadline";
        match client
            .write(payload, soon(1_000), &cancel)
            .expect("client write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("client write did not complete: {other:?}"),
        }
        match server
            .read(64, soon(1_000), &cancel)
            .expect("retained read")
        {
            ReadPoll::Data(bytes) => assert_eq!(bytes, payload),
            other => panic!("expected retained data, observed {other:?}"),
        }
    }

    #[test]
    fn held_read_completion_survives_a_settlement_pass() {
        let name = unique_name("read-held");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();

        match server.read(64, soon(20), &cancel).expect("pending read") {
            ReadPoll::Pending => {}
            other => panic!("expected pending, observed {other:?}"),
        }
        let payload = b"retained completion";
        match client.write(payload, soon(1_000), &cancel).expect("write") {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("write failed: {other:?}"),
        }
        thread::sleep(Duration::from_millis(30));
        assert_eq!(server.reap(soon(100)), ReapOutcome::Clean);
        match server.read(64, soon(100), &cancel).expect("held read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, payload),
            other => panic!("settlement discarded the payload: {other:?}"),
        }
    }

    #[test]
    fn blocked_write_is_bounded_and_preserves_the_exact_prefix() {
        let name = unique_name("write-blocked");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();

        let payload = vec![7u8; USER_PIPE_MAX_WRITE_BYTES];
        match server
            .write(&payload, soon(30), &cancel)
            .expect("pending write")
        {
            WritePoll::Pending => {}
            other => panic!("expected a retained write, observed {other:?}"),
        }
        let substituted = vec![9u8; payload.len()];
        let mismatch = server
            .write(&substituted, soon(10), &cancel)
            .expect_err("changed bytes");
        assert_eq!(mismatch.code(), INVALID_ARGUMENT);

        let mut received = 0usize;
        while received < payload.len() {
            let window = (payload.len() - received).min(64 * 1024);
            match client
                .read(window, soon(2_000), &cancel)
                .expect("client read")
            {
                ReadPoll::Data(bytes) => received += bytes.len(),
                other => panic!("client read did not advance: {other:?}"),
            }
        }
        assert_eq!(received, payload.len());

        match server
            .write(&payload, soon(2_000), &cancel)
            .expect("retained write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("retained write did not complete: {other:?}"),
        }
        // No duplicate publication: the client sees no second copy.
        match client.read(64, soon(20), &cancel).expect("post-write read") {
            ReadPoll::Pending => {}
            other => panic!("retained write was replayed: {other:?}"),
        }
    }

    #[test]
    fn held_write_completion_survives_a_settlement_pass() {
        let name = unique_name("write-held");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();

        let payload = vec![3u8; USER_PIPE_MAX_WRITE_BYTES];
        match server
            .write(&payload, soon(20), &cancel)
            .expect("pending write")
        {
            WritePoll::Pending => {}
            other => panic!("expected pending, observed {other:?}"),
        }
        let mut received = 0usize;
        while received < payload.len() {
            let window = (payload.len() - received).min(64 * 1024);
            match client.read(window, soon(2_000), &cancel).expect("read") {
                ReadPoll::Data(bytes) => received += bytes.len(),
                other => panic!("read did not advance: {other:?}"),
            }
        }
        thread::sleep(Duration::from_millis(30));
        assert_eq!(server.reap(soon(100)), ReapOutcome::Clean);
        match server
            .write(&payload, soon(100), &cancel)
            .expect("held write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("settlement discarded the prefix: {other:?}"),
        }
        match client.read(64, soon(20), &cancel).expect("no replay") {
            ReadPoll::Pending => {}
            other => panic!("held write was replayed: {other:?}"),
        }
    }

    #[test]
    fn close_reports_a_late_read_payload_instead_of_discarding_it() {
        let name = unique_name("close-late-read");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();

        match server.read(64, soon(20), &cancel).expect("pending read") {
            ReadPoll::Pending => {}
            other => panic!("expected pending, observed {other:?}"),
        }
        let payload = b"late read";
        match client.write(payload, soon(1_000), &cancel).expect("write") {
            WritePoll::Written { accepted } => assert_eq!(accepted, payload.len()),
            other => panic!("write failed: {other:?}"),
        }
        thread::sleep(Duration::from_millis(30));
        let closed = server.close(soon(1_000));
        assert!(closed.cleanup.complete);
        match closed.late_read {
            Some(ReadPoll::Data(bytes)) => assert_eq!(bytes, payload),
            other => panic!("late read payload was discarded: {other:?}"),
        }
        assert!(closed.late_write.is_none());
    }

    #[test]
    fn pending_connection_close_is_retained_and_retried() {
        let name = unique_name("close-pending");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let _client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();
        let payload = vec![5u8; USER_PIPE_MAX_WRITE_BYTES];
        match server.write(&payload, soon(20), &cancel).expect("write") {
            WritePoll::Pending => {}
            other => panic!("expected pending, observed {other:?}"),
        }

        force_pending_reaps(1);
        let started = Instant::now();
        let first = server.close(monotonic_millis());
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded close blocked in a drop"
        );
        assert!(
            !first.cleanup.complete,
            "zero-budget close claimed completion"
        );
        assert_eq!(first.cleanup.pending, vec!["write".to_owned()]);
        assert!(!server.is_closed());

        let second = server.close(soon(1_000));
        assert!(second.cleanup.complete, "{:?}", second.cleanup.pending);
        match second.late_write {
            Some(WritePoll::Cancelled { accepted }) => assert_eq!(accepted, 0),
            other => panic!("cancelled write outcome was lost: {other:?}"),
        }
        let third = server.close(soon(1_000));
        assert!(third.cleanup.complete);
    }

    #[test]
    fn pending_listener_close_retains_the_exact_instances() {
        let name = unique_name("listener-pending");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        force_pending_reaps(1_000);
        let started = Instant::now();
        let first = listener.close(monotonic_millis());
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded listener close blocked in a drop"
        );
        assert!(!first.closed);
        assert!(listener.pending_accepts() >= 1);

        // The retained instances still own the name while the listener is open.
        let hostile = UserPipeListener::create(&name, options(1));
        assert_eq!(
            hostile.expect_err("hostile create").code(),
            PIPE_NAME_IN_USE
        );

        force_pending_reaps(0);
        let second = listener.close(soon(1_000));
        assert!(second.closed);
        assert_eq!(listener.pending_accepts(), 0);
        let third = listener.close(soon(1_000));
        assert!(third.closed);
    }

    #[test]
    fn name_stays_owned_between_connection_close_and_recycle() {
        let name = unique_name("continuity");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let client = connect(&name);
        let mut server = accept_one(&mut listener);
        // The delivered connection is the only owned instance now.
        assert_eq!(listener.listening_instances(), 0);
        assert_eq!(listener.queued_instances(), 0);

        let closed = server.close(soon(1_000));
        assert!(closed.cleanup.complete);
        drop(server);
        drop(client);
        assert_eq!(listener.delivered_connections(), 0);
        // The exact settled handle is queued, so the name never disappears.
        assert_eq!(listener.queued_instances(), 1);

        let hostile = UserPipeListener::create(&name, options(1));
        assert_eq!(
            hostile.expect_err("hostile create").code(),
            PIPE_NAME_IN_USE
        );

        assert_eq!(listener.recycle().expect("recycle"), 1);
        assert_eq!(listener.queued_instances(), 0);
        assert_eq!(listener.listening_instances(), 1);
        let _second = connect(&name);
    }

    #[test]
    fn exact_instance_cap_recycles_handles_without_an_extra_anchor() {
        let name = unique_name("cap");
        let mut listener = UserPipeListener::create(&name, options(2)).expect("listener");
        let client_one = connect(&name);
        let client_two = connect(&name);
        let mut first = accept_one(&mut listener);
        let second = accept_one(&mut listener);
        assert_eq!(listener.delivered_connections(), 2);
        assert_eq!(listener.listening_instances(), 0);
        assert_eq!(listener.queued_instances(), 0);

        // No instance is listening, so no third client can connect at all.
        let busy_deadline = soon(80);
        let mut third = UserPipeConnector::new(&name).expect("connector");
        let error = loop {
            match third.poll(busy_deadline, &CancelToken::new()) {
                Ok(ConnectPoll::Pending) => {}
                Ok(ConnectPoll::Connected(_)) => panic!("client accepted beyond the cap"),
                Err(error) => break error,
            }
            let now = monotonic_millis();
            if now >= busy_deadline {
                continue;
            }
            let wake = third.next_attempt_ms().clamp(now + 1, busy_deadline);
            thread::sleep(Duration::from_millis(wake - now));
        };
        assert_eq!(error.code(), PIPE_ENDPOINT_BUSY, "{error:?}");

        match listener
            .accept(soon(30), &CancelToken::new())
            .expect("capped accept")
        {
            AcceptPoll::AtCapacity => {}
            other => panic!("expected capacity, observed {other:?}"),
        }

        // A settled delivery hands its exact handle back before the delivered
        // count drops, so the name is never unowned.
        let closed = first.close(soon(1_000));
        assert!(closed.cleanup.complete);
        drop(first);
        drop(client_one);
        assert_eq!(listener.delivered_connections(), 1);
        assert_eq!(listener.queued_instances(), 1);
        let hostile = UserPipeListener::create(&name, options(2));
        assert_eq!(
            hostile.expect_err("hostile create").code(),
            PIPE_NAME_IN_USE
        );

        assert_eq!(listener.recycle().expect("recycle"), 1);
        assert_eq!(listener.queued_instances(), 0);
        assert_eq!(listener.listening_instances(), 1);

        let mut fourth = connect(&name);
        let mut accepted = accept_one(&mut listener);
        let cancel = CancelToken::new();
        match fourth
            .write(b"reused handle", soon(1_000), &cancel)
            .expect("write over recycled handle")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, 13),
            other => panic!("recycled handle was not usable: {other:?}"),
        }
        match accepted.read(32, soon(1_000), &cancel).expect("read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, b"reused handle"),
            other => panic!("recycled read failed: {other:?}"),
        }
        drop((client_two, second, accepted, fourth));
    }

    #[test]
    fn listener_close_and_connection_close_share_one_transition() {
        for _ in 0..20 {
            let name = unique_name("race");
            let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
            let client = connect(&name);
            let mut server = accept_one(&mut listener);
            let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
            let thread_gate = gate.clone();
            let closer = thread::spawn(move || {
                thread_gate.wait();
                let closed = server.close(soon(1_000));
                assert!(closed.cleanup.complete);
            });
            gate.wait();
            let closed = listener.close(soon(1_000));
            closer.join().expect("connection closer");
            assert!(closed.closed);
            assert_eq!(listener.queued_instances(), 0);
            drop(client);
        }
    }

    #[test]
    fn listener_close_leaves_delivered_connections_alive() {
        let name = unique_name("independent");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);

        let closed = listener.close(soon(1_000));
        assert!(closed.closed);
        assert!(closed.pending_connections.is_empty());
        assert_eq!(listener.listening_instances(), 0);

        let cancel = CancelToken::new();
        match client
            .write(b"alive", soon(1_000), &cancel)
            .expect("write after close")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, 5),
            other => panic!("delivered connection died with the listener: {other:?}"),
        }
        match server
            .read(16, soon(1_000), &cancel)
            .expect("read after close")
        {
            ReadPoll::Data(bytes) => assert_eq!(bytes, b"alive"),
            other => panic!("delivered read died with the listener: {other:?}"),
        }
    }

    #[test]
    fn listener_close_returns_an_undelivered_connection() {
        let name = unique_name("close-undelivered");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let mut client = connect(&name);
        thread::sleep(Duration::from_millis(20));

        let closed = listener.close(soon(1_000));
        assert!(closed.closed);
        assert_eq!(closed.pending_connections.len(), 1);
        let mut server = closed
            .pending_connections
            .into_iter()
            .next()
            .expect("connection");

        let cancel = CancelToken::new();
        match client
            .write(b"pending but returned", soon(1_000), &cancel)
            .expect("write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, 20),
            other => panic!("client write failed: {other:?}"),
        }
        match server.read(64, soon(1_000), &cancel).expect("read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, b"pending but returned"),
            other => panic!("returned connection was not usable: {other:?}"),
        }
    }

    #[test]
    fn connect_distinguishes_missing_and_busy_targets() {
        let missing = unique_name("missing");
        let started = Instant::now();
        let deadline = soon(40);
        let mut connector = UserPipeConnector::new(&missing).expect("connector");
        let error = loop {
            match connector.poll(deadline, &CancelToken::new()) {
                Ok(ConnectPoll::Pending) => {}
                Ok(ConnectPoll::Connected(_)) => panic!("unexpected connection"),
                Err(error) => break error,
            }
            let now = monotonic_millis();
            if now >= deadline {
                continue;
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, deadline);
            thread::sleep(Duration::from_millis(wake - now));
        };
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_FILE_NOT_FOUND));
        assert!(started.elapsed() < Duration::from_millis(1_500));

        let name = unique_name("busy");
        let listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let _first = connect(&name);
        let busy_deadline = soon(80);
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let error = loop {
            match connector.poll(busy_deadline, &CancelToken::new()) {
                Ok(ConnectPoll::Pending) => {}
                Ok(ConnectPoll::Connected(_)) => panic!("unexpected connection"),
                Err(error) => break error,
            }
            let now = monotonic_millis();
            if now >= busy_deadline {
                continue;
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, busy_deadline);
            thread::sleep(Duration::from_millis(wake - now));
        };
        assert_eq!(error.code(), PIPE_ENDPOINT_BUSY, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_PIPE_BUSY));
        drop(listener);
    }

    #[test]
    fn connect_refuses_a_message_mode_target() {
        let name = unique_name("message");
        let server = message_mode_server(&name);
        thread::sleep(Duration::from_millis(20));
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let error = match connector.poll(soon(500), &CancelToken::new()) {
            Err(error) => error,
            Ok(other) => panic!("message-mode target was accepted: {other:?}"),
        };
        assert_eq!(error.code(), PIPE_MESSAGE_MODE_UNSUPPORTED);
        let _ = server.join();
    }

    #[test]
    fn connector_is_a_bounded_pollable_step() {
        let name = unique_name("pollable");
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let deadline = soon(120);
        let mut longest = Duration::ZERO;
        loop {
            let started = Instant::now();
            match connector.poll(deadline, &CancelToken::new()) {
                Ok(ConnectPoll::Pending) => {}
                Ok(ConnectPoll::Connected(_)) => panic!("unexpected connection"),
                Err(error) => {
                    assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
                    break;
                }
            }
            longest = longest.max(started.elapsed());
            assert!(connector.next_attempt_ms() > monotonic_millis() - 1);
            let now = monotonic_millis();
            if now >= deadline {
                panic!("pollable connector passed its deadline without a terminal result");
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, deadline);
            thread::sleep(Duration::from_millis(wake - now));
        }
        assert!(
            longest < Duration::from_millis(150),
            "one connect step blocked for {longest:?}"
        );
    }

    #[test]
    fn cancelled_connect_is_terminal() {
        let name = unique_name("connect-cancel");
        let cancel = CancelToken::new();
        let token = cancel.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            token.cancel();
        });
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let error = loop {
            match connector.poll(soon(2_000), &cancel) {
                Ok(ConnectPoll::Pending) => {}
                Ok(ConnectPoll::Connected(_)) => panic!("unexpected connection"),
                Err(error) => break error,
            }
            thread::sleep(Duration::from_millis(2));
        };
        assert_eq!(error.code(), PIPE_CANCELLED);
    }

    #[test]
    fn cap02b_forced_create_straddles_observer_deadline() {
        // Clock-seam witness: script the two connector clock reads so the
        // post-CreateFileW sample lands on the deadline. Before keep-handle,
        // that discarded a ready pipe as ENDPOINT_MISSING.
        let name = unique_name("forced-cap02b-straddle");
        let _listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let deadline = monotonic_millis().saturating_add(100);
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let mut samples = 0u32;
        let result = connector.poll_with_clock(deadline, &CancelToken::new(), || {
            samples += 1;
            if samples == 1 {
                deadline - 1
            } else {
                deadline
            }
        });
        match result {
            Ok(ConnectPoll::Connected(_)) => {}
            Ok(ConnectPoll::Pending) => panic!("ready pipe unexpectedly pending"),
            Err(error) => panic!(
                "ready connection discarded: {} ({error:?})",
                error.code()
            ),
        }
        assert!(samples >= 2, "CreateFileW path must sample the clock twice");
    }

    /// CONNECT-SPEC pins the aggregate window at 250 independently of the const name.
    const PINNED_RETRY_WINDOW_MS: u64 = 250;

    fn advance_to_wake(connector: &UserPipeConnector, now: u64) -> u64 {
        connector.next_attempt_ms().max(now.saturating_add(1))
    }

    #[test]
    fn cap02_missing_refuses_at_pinned_retry_window() {
        assert_eq!(CONNECT_RETRY_WINDOW_MS, PINNED_RETRY_WINDOW_MS);
        let missing = unique_name("cap02-r7-missing");
        let start = 1_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&missing).expect("connector");
        let mut now = start;
        let mut saw_pending_before = false;
        let error = loop {
            let sample = now;
            match connector.poll_with_clock(request_deadline, &CancelToken::new(), || sample) {
                Ok(ConnectPoll::Pending) => {
                    assert!(sample < cutoff, "pending after cutoff");
                    saw_pending_before = true;
                    now = advance_to_wake(&connector, sample);
                }
                Ok(ConnectPoll::Connected(_)) => panic!("missing name connected"),
                Err(error) => break error,
            }
        };
        assert!(saw_pending_before, "expected Pending before the cutoff");
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_FILE_NOT_FOUND));
        assert_eq!(now, cutoff);
    }

    #[test]
    fn cap02_busy_refuses_at_pinned_retry_window() {
        assert_eq!(CONNECT_RETRY_WINDOW_MS, PINNED_RETRY_WINDOW_MS);
        let name = unique_name("cap02-r7-busy");
        let listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let _held = connect(&name);
        let start = 2_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        let mut now = start;
        let mut saw_pending_before = false;
        let error = loop {
            let sample = now;
            match connector.poll_with_clock(request_deadline, &CancelToken::new(), || sample) {
                Ok(ConnectPoll::Pending) => {
                    assert!(sample < cutoff, "pending after cutoff");
                    saw_pending_before = true;
                    now = advance_to_wake(&connector, sample);
                }
                Ok(ConnectPoll::Connected(_)) => panic!("busy name connected"),
                Err(error) => break error,
            }
        };
        assert!(saw_pending_before);
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        assert_eq!(error.code(), PIPE_ENDPOINT_BUSY, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_PIPE_BUSY));
        assert_eq!(now, cutoff);
        drop(listener);
    }

    #[test]
    fn cap02_retry_window_anchors_before_a_delayed_first_open() {
        // First clock sample anchors start; a delayed post-open sample must not
        // slide the window.
        let missing = unique_name("cap02-r7-anchor");
        let start = 10_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&missing).expect("connector");
        let mut phase = 0u32;
        let first = connector.poll_with_clock(request_deadline, &CancelToken::new(), || {
            phase += 1;
            if phase == 1 {
                start
            } else {
                start + 80
            }
        });
        assert!(matches!(first, Ok(ConnectPoll::Pending)), "{first:?}");
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        let error = connector
            .poll_with_clock(request_deadline, &CancelToken::new(), || cutoff)
            .expect_err("cutoff refusal");
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
        assert_eq!(error.win32_code(), Some(ERROR_FILE_NOT_FOUND));
    }

    #[test]
    fn cap02_shorter_caller_deadline_caps_the_retry_window() {
        let missing = unique_name("cap02-r7-short");
        let start = 3_000u64;
        let request_deadline = start + 100;
        let mut connector = UserPipeConnector::new(&missing).expect("connector");
        let mut now = start;
        let error = loop {
            let sample = now;
            match connector.poll_with_clock(request_deadline, &CancelToken::new(), || sample) {
                Ok(ConnectPoll::Pending) => now = advance_to_wake(&connector, sample),
                Ok(ConnectPoll::Connected(_)) => panic!("unexpected connect"),
                Err(error) => break error,
            }
        };
        assert_eq!(connector.retry_until_ms(), Some(request_deadline));
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
        assert_eq!(now, request_deadline);
    }

    #[test]
    fn cap02_no_attempt_before_deadline_is_deadline_expired() {
        let missing = unique_name("cap02-r7-no-attempt");
        let start = 4_000u64;
        let request_deadline = start; // already elapsed at first poll
        let mut connector = UserPipeConnector::new(&missing).expect("connector");
        let error = connector
            .poll_with_clock(request_deadline, &CancelToken::new(), || start)
            .expect_err("must not invent a peer state");
        assert_eq!(error.code(), PIPE_DEADLINE_EXPIRED, "{error:?}");
        assert!(error.win32_code().is_none());
    }

    #[test]
    fn cap02_classification_change_keeps_the_same_cutoff() {
        // Missing → busy across the same anchored cutoff; refuse at equality as busy.
        clear_create_file_errors();
        push_create_file_errors([
            ERROR_FILE_NOT_FOUND,
            ERROR_FILE_NOT_FOUND,
            ERROR_PIPE_BUSY,
        ]);
        let name = unique_name("cap02-r7-class");
        let start = 5_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || start),
            Ok(ConnectPoll::Pending)
        ));
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        let second = connector.next_attempt_ms();
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || second),
            Ok(ConnectPoll::Pending)
        ));
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        let third = connector.next_attempt_ms();
        assert!(third < cutoff);
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || third),
            Ok(ConnectPoll::Pending)
        ));
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
        let error = connector
            .poll_with_clock(request_deadline, &CancelToken::new(), || cutoff)
            .expect_err("cutoff refusal");
        clear_create_file_errors();
        assert_eq!(error.code(), PIPE_ENDPOINT_BUSY, "{error:?}");
        assert_eq!(error.win32_code(), Some(ERROR_PIPE_BUSY));
        assert_eq!(connector.retry_until_ms(), Some(cutoff));
    }

    #[test]
    fn cap02_peer_ready_before_cutoff_connects() {
        let name = unique_name("cap02-r7-early-peer");
        let start = 6_000u64;
        let request_deadline = start + 5_000;
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        // First attempt: missing.
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || start),
            Ok(ConnectPoll::Pending)
        ));
        let listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let wake = connector.next_attempt_ms();
        assert!(wake < start + PINNED_RETRY_WINDOW_MS);
        match connector.poll_with_clock(request_deadline, &CancelToken::new(), || wake) {
            Ok(ConnectPoll::Connected(_)) => {}
            other => panic!("expected connect before cutoff: {other:?}"),
        }
        drop(listener);
    }

    #[test]
    fn cap02_late_peer_at_start_plus_251_is_missing_without_a_client_handle() {
        let name = unique_name("cap02-r7-late-251");
        let start = 7_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || start),
            Ok(ConnectPoll::Pending)
        ));
        let listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let late = start + PINNED_RETRY_WINDOW_MS + 1;
        assert_eq!(late, cutoff + 1);
        let error = connector
            .poll_with_clock(request_deadline, &CancelToken::new(), || late)
            .expect_err("late peer must not revive the request");
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
        assert_eq!(error.win32_code(), Some(ERROR_FILE_NOT_FOUND));
        // No client handle was taken: a fresh connector still sees the free instance.
        let mut fresh = UserPipeConnector::new(&name).expect("fresh");
        match fresh.poll(soon(500), &CancelToken::new()) {
            Ok(ConnectPoll::Connected(_)) => {}
            other => panic!("listener instance still free for a fresh request: {other:?}"),
        }
        drop(listener);
    }

    #[test]
    fn cap02_peer_ready_at_equality_is_refused() {
        let name = unique_name("cap02-r7-eq");
        let start = 8_000u64;
        let request_deadline = start + 5_000;
        let cutoff = start + PINNED_RETRY_WINDOW_MS;
        let mut connector = UserPipeConnector::new(&name).expect("connector");
        assert!(matches!(
            connector.poll_with_clock(request_deadline, &CancelToken::new(), || start),
            Ok(ConnectPoll::Pending)
        ));
        let _listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let error = connector
            .poll_with_clock(request_deadline, &CancelToken::new(), || cutoff)
            .expect_err("equality is past the open gate");
        assert_eq!(error.code(), PIPE_ENDPOINT_MISSING);
        assert_eq!(error.win32_code(), Some(ERROR_FILE_NOT_FOUND));
    }
}

#[cfg(test)]
mod last_owner_tests {
    use super::*;
    use crate::error::HANDLE_OPERATION_FAILED;
    use std::process;
    use std::sync::atomic::AtomicU32;
    use std::thread;
    use std::time::Instant;

    static NEXT: AtomicU32 = AtomicU32::new(1);

    fn name(tag: &str) -> String {
        format!(
            r"\\.\pipe\node-repl-user-last-{}-{}-{}",
            process::id(),
            tag,
            NEXT.fetch_add(1, Ordering::SeqCst)
        )
    }

    fn soon(milliseconds: u64) -> u64 {
        monotonic_millis() + milliseconds
    }

    fn options(cap: u32) -> PipeListenerOptions {
        PipeListenerOptions {
            max_instances: cap,
            ..PipeListenerOptions::default()
        }
    }

    fn connect(name: &str) -> UserPipeConnection {
        let mut connector = UserPipeConnector::new(name).expect("connector");
        let deadline = soon(2_000);
        loop {
            match connector.poll(deadline, &CancelToken::new()) {
                Ok(ConnectPoll::Connected(connection)) => return *connection,
                Ok(ConnectPoll::Pending) => {}
                Err(error) => panic!("connect failed: {error:?}"),
            }
            let now = monotonic_millis();
            if now >= deadline {
                panic!("connect deadline");
            }
            let wake = connector.next_attempt_ms().clamp(now + 1, deadline);
            thread::sleep(Duration::from_millis(wake - now));
        }
    }

    fn accept_one(listener: &mut UserPipeListener) -> UserPipeConnection {
        match listener.accept(soon(2_000), &CancelToken::new()) {
            Ok(AcceptPoll::Connected(connection)) => *connection,
            other => panic!("expected a connection, observed {other:?}"),
        }
    }

    fn delivered_then_queued(name: &str) -> UserPipeListener {
        let mut listener = UserPipeListener::create(name, options(1)).expect("listener");
        let client = connect(name);
        let mut server = accept_one(&mut listener);
        let closed = server.close(soon(1_000));
        assert!(closed.cleanup.complete);
        drop(server);
        drop(client);
        assert_eq!(listener.queued_instances(), 1);
        listener
    }

    fn hostile_create(name: &str) {
        let hostile = UserPipeListener::create(name, options(1));
        assert_eq!(
            hostile.expect_err("hostile create").code(),
            PIPE_NAME_IN_USE
        );
    }

    #[test]
    fn cancelled_accept_reuses_the_same_handle_and_keeps_the_name() {
        let name = name("cancel-reuse");
        let mut listener = UserPipeListener::create(&name, options(1)).expect("listener");
        let cancel = CancelToken::new();
        let token = cancel.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            token.cancel();
        });
        match listener
            .accept(soon(1_000), &cancel)
            .expect("accept cancel")
        {
            AcceptPoll::Cancelled => {}
            other => panic!("expected cancellation, observed {other:?}"),
        }
        assert_eq!(listener.listening_instances(), 1);
        assert_eq!(listener.queued_instances(), 0);
        hostile_create(&name);

        // The reused handle really listens: a fresh client and duplex exchange
        // both work without a new first=false instance.
        let mut client = connect(&name);
        let mut server = accept_one(&mut listener);
        let cancel = CancelToken::new();
        match client
            .write(b"after cancel", soon(1_000), &cancel)
            .expect("write")
        {
            WritePoll::Written { accepted } => assert_eq!(accepted, 12),
            other => panic!("reused handle write failed: {other:?}"),
        }
        match server.read(32, soon(1_000), &cancel).expect("read") {
            ReadPoll::Data(bytes) => assert_eq!(bytes, b"after cancel"),
            other => panic!("reused handle read failed: {other:?}"),
        }
    }

    #[test]
    fn recycle_retains_the_last_handle_when_disconnect_fails() {
        let name = name("disconnect-fault");
        let mut listener = delivered_then_queued(&name);
        force_fault(FAULT_DISCONNECT);
        let error = listener.recycle().expect_err("injected disconnect");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(listener.queued_instances(), 0);
        assert_eq!(listener.pending_accepts(), 1);
        hostile_create(&name);
        assert!(listener.accept(soon(10), &CancelToken::new()).is_err());
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded close blocked in a drop"
        );
        assert!(closed.closed);
        assert_eq!(listener.pending_accepts(), 0);
    }

    #[test]
    fn recycle_requeues_the_last_handle_when_adopt_fails() {
        let name = name("adopt-fault");
        let mut listener = delivered_then_queued(&name);
        force_fault(FAULT_ADOPT);
        let error = listener.recycle().expect_err("injected adopt");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(listener.queued_instances(), 1);
        assert_eq!(listener.pending_accepts(), 0);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded close blocked in a drop"
        );
        assert!(closed.closed);
    }

    fn listener_with_queued(name: &str, cap: u32) -> UserPipeListener {
        let mut listener = UserPipeListener::create(name, options(cap)).expect("listener");
        let mut clients = Vec::new();
        for _ in 0..cap {
            clients.push(connect(name));
        }
        let mut servers = Vec::new();
        for _ in 0..cap {
            servers.push(accept_one(&mut listener));
        }
        for mut server in servers {
            let closed = server.close(soon(1_000));
            assert!(closed.cleanup.complete);
        }
        for client in clients {
            drop(client);
        }
        assert_eq!(listener.queued_instances(), cap);
        assert_eq!(listener.delivered_connections(), 0);
        listener
    }

    fn owned_total(listener: &UserPipeListener) -> u32 {
        listener.listening_instances()
            + listener.delivered_connections()
            + listener.queued_instances()
            + listener.pending_accepts()
    }

    #[test]
    fn recycle_keeps_every_queued_handle_when_the_first_adopt_fails() {
        let name = name("adopt-first");
        let mut listener = listener_with_queued(&name, 3);
        force_fault(FAULT_ADOPT);
        let error = listener.recycle().expect_err("injected adopt");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(owned_total(&listener), 3);
        assert_eq!(listener.queued_instances(), 3);
        assert_eq!(listener.listening_instances(), 0);
        assert_eq!(listener.pending_accepts(), 0);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(closed.closed);
    }

    #[test]
    fn recycle_keeps_every_queued_handle_when_the_middle_adopt_fails() {
        let name = name("adopt-middle");
        let mut listener = listener_with_queued(&name, 3);
        force_fault_after(FAULT_ADOPT, 1);
        let error = listener.recycle().expect_err("injected adopt");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(owned_total(&listener), 3);
        assert_eq!(listener.listening_instances(), 1);
        assert_eq!(listener.queued_instances(), 2);
        assert_eq!(listener.pending_accepts(), 0);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(closed.closed);
    }

    #[test]
    fn recycle_keeps_every_queued_handle_when_the_middle_disconnect_fails() {
        let name = name("disconnect-middle");
        let mut listener = listener_with_queued(&name, 3);
        force_fault_after(FAULT_DISCONNECT, 1);
        let error = listener.recycle().expect_err("injected disconnect");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(owned_total(&listener), 3);
        assert_eq!(listener.listening_instances(), 1);
        assert_eq!(listener.queued_instances(), 1);
        assert_eq!(listener.pending_accepts(), 1);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(closed.closed);
    }

    #[test]
    fn synchronous_connect_outcomes_never_enter_cancel_or_reap() {
        // Only a genuinely pending overlapped may arm the instance: every
        // synchronous classification already has its answer, so cancel/reap
        // must observe nothing in flight. The override substitutes the kernel
        // answer the fault hook could never produce.
        let answers: [(i32, u32, &str); 4] = [
            (1, 0, "synchronous success"),
            (0, ERROR_PIPE_CONNECTED, "already-connected client"),
            (0, ERROR_NO_DATA, "vanished client"),
            (0, ERROR_PIPE_NOT_CONNECTED, "not-connected client"),
        ];
        for (ok, error, what) in answers {
            let pipe_name = name("sync-outcome");
            let mut security = PipeSecurity::create().expect("security");
            let mut instance = ServerInstance::create_first(&mut security, &pipe_name, &options(1))
                .expect("instance");
            set_connect_override(Some((ok, error)));
            instance.arm().expect("arm classifies");
            set_connect_override(None);
            assert!(
                !instance.armed,
                "{what}: a synchronous answer armed the pipe"
            );
            assert!(
                instance.completed || instance.vanished,
                "{what}: a synchronous answer left the instance undecided"
            );
            instance.request_cancel();
            assert!(
                !instance.cancel_requested,
                "{what}: cancel engaged for an operation that never pended"
            );
            match instance.poll().expect("poll") {
                InstancePoll::Connected | InstancePoll::Vanished => {}
                other => panic!("{what}: unexpected poll outcome {other:?}"),
            }
        }
    }

    #[test]
    fn a_genuine_pend_is_the_only_state_cancel_engages() {
        let pipe_name = name("true-pend");
        let mut security = PipeSecurity::create().expect("security");
        let mut instance =
            ServerInstance::create_first(&mut security, &pipe_name, &options(1)).expect("instance");
        set_connect_override(Some((0, ERROR_IO_PENDING)));
        instance.arm().expect("arm pends");
        set_connect_override(None);
        assert!(instance.armed, "a genuine pend did not arm the instance");
        assert!(!instance.completed && !instance.vanished);
        instance.request_cancel();
        assert!(
            instance.cancel_requested,
            "cancel did not engage for a genuinely pending operation"
        );
    }

    #[test]
    fn recycle_keeps_every_queued_handle_when_the_middle_arm_fails() {
        let name = name("arm-middle");
        let mut listener = listener_with_queued(&name, 3);
        force_fault_after(FAULT_ARM, 1);
        let error = listener.recycle().expect_err("injected arm");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(owned_total(&listener), 3);
        assert_eq!(listener.listening_instances(), 1);
        assert_eq!(listener.queued_instances(), 1);
        assert_eq!(listener.pending_accepts(), 1);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(closed.closed);
    }

    #[test]
    fn recycle_retains_the_last_handle_when_arm_fails() {
        let name = name("arm-fault");
        let mut listener = delivered_then_queued(&name);
        force_fault(FAULT_ARM);
        let error = listener.recycle().expect_err("injected arm");
        clear_faults();
        assert_eq!(error.code(), HANDLE_OPERATION_FAILED);
        assert_eq!(listener.queued_instances(), 0);
        assert_eq!(listener.pending_accepts(), 1);
        hostile_create(&name);
        let started = Instant::now();
        let closed = listener.close(soon(1_000));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "bounded close blocked in a drop"
        );
        assert!(closed.closed);
    }
}
