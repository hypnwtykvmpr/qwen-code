use std::collections::{BTreeSet, HashMap};
use std::ffi::c_void;
use std::ffi::OsString;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use ownership_core::error::{CoreError, Result, CAPACITY_EXCEEDED, ENVIRONMENT_CLOSED};
use ownership_core::handshake::WorkerHello;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use ownership_core::worker_transport::{CgroupScope, ChildHandle, ExitFact, GroupIdentity};
#[cfg(windows)]
use ownership_core::{ChildProcess, ControlEndpoints, Job};
use ownership_core::{CleanupReport, Environment};

use crate::ffi::{Napi, NapiDeferred, NapiTsfn, NAPI_CLOSING, NAPI_TSFN_NONBLOCKING};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::ClaimTransport;

/// Bounded launch and registry budgets. They are deliberately small: a stalled
/// launch must never be able to grow the broker's native thread count without
/// limit, and a churned session must not retain an unbounded entry table.
pub const MAX_PENDING_LAUNCHES: usize = 16;
pub const MAX_ACTIVE_ENTRIES: usize = 32;
pub const MAX_ENTRIES: usize = 256;
pub const HANDSHAKE_DEADLINE_MS: u64 = 10_000;
pub const CLOSE_DEADLINE_MS: u64 = 10_000;
pub const TSFN_QUEUE: usize = 8;
/// Upper bound on coalesced dirty tokens; the live entry budget is smaller.
const MAX_DIRTY_TOKENS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Claimed,
    Launching,
    Running,
    Closing,
    Closed,
    Failed,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Claimed => "claimed",
            Phase::Launching => "launching",
            Phase::Running => "running",
            Phase::Closing => "closing",
            Phase::Closed => "closed",
            Phase::Failed => "failed",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Phase::Closed | Phase::Failed)
    }
}

/// A one-shot promise settlement handle.
///
/// Only the JavaScript thread creates or resolves it; background threads only
/// observe that a close is pending, always under the entry mutex.
#[derive(Clone, Copy)]
pub struct Deferred(pub NapiDeferred);

unsafe impl Send for Deferred {}
unsafe impl Sync for Deferred {}

/// Everything captured at claim time. No JavaScript value is read after the
/// claim returns, and no raw handle or pid is ever accepted as authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerCapture {
    pub host_id: String,
    pub broker_instance: String,
    pub session_id: String,
    pub generation: u64,
}

/// The broker's handle on the launched worker.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub struct UnixWorker {
    pid: u32,
    pub handle: Mutex<ChildHandle>,
    /// The worker's own exit, once observed here.
    pub exit: Mutex<Option<ExitFact>>,
    /// The operation groups the worker reported launching, when the launch
    /// gave it a ledger; a survivor ends them after the worker dies.
    pub ledger: Mutex<Option<GroupLedger>>,
}

/// The read end of a worker's group ledger and what it has reported so far.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub struct GroupLedger {
    pub reader: OwnedFd,
    pub pending: Vec<u8>,
    pub groups: Vec<GroupIdentity>,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl UnixWorker {
    pub fn new(pid: u32, handle: ChildHandle, ledger: Option<OwnedFd>) -> Self {
        Self {
            pid,
            handle: Mutex::new(handle),
            exit: Mutex::new(None),
            ledger: Mutex::new(ledger.map(|reader| GroupLedger {
                reader,
                pending: Vec::new(),
                groups: Vec::new(),
            })),
        }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }
}

/// The containment a snapshot may query outside the entry lock. Windows
/// queries the Job; there is no outer container on Unix, so the snapshot
/// reports `outerJobActiveProcesses: null` and never invents a count.
#[cfg(windows)]
pub type OuterContainer = Job;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub struct OuterContainer;

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl OuterContainer {
    pub fn active_processes(&self) -> Result<u32> {
        Err(CoreError::new(
            ownership_core::error::UNSUPPORTED_PLATFORM,
            "there is no outer containment on this platform",
        ))
    }
}

pub struct Entry {
    pub token: u64,
    pub owner: OwnerCapture,
    pub incarnation: String,
    pub epoch: u64,
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
    /// The connection nonce the claim carried. Windows never reads it: the
    /// backend creates the named pipes and the addon only forwards identity.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub nonce: Option<String>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub transport: ClaimTransport,
    pub state: Mutex<EntryState>,
    pub revoked: AtomicBool,
    pub closing: AtomicBool,
    pub busy: AtomicUsize,
    pub version: AtomicU64,
}

pub struct EntryState {
    pub phase: Phase,
    #[cfg(windows)]
    pub job: Option<Arc<Job>>,
    #[cfg(windows)]
    pub worker: Option<Arc<ChildProcess>>,
    #[cfg(windows)]
    pub endpoints: Option<ControlEndpoints>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub worker: Option<Arc<UnixWorker>>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub container: Option<CgroupScope>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub lifeline: Option<OwnedFd>,
    pub hello: Option<WorkerHello>,
    pub operation_child_pid: Option<u32>,
    pub error: Option<CoreError>,
    pub cleanup: Option<CleanupReport>,
    pub deferred: Option<Deferred>,
    pub transition: &'static str,
}

impl EntryState {
    pub fn new() -> Self {
        Self {
            phase: Phase::Claimed,
            #[cfg(windows)]
            job: None,
            #[cfg(windows)]
            worker: None,
            #[cfg(windows)]
            endpoints: None,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            worker: None,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            container: None,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            lifeline: None,
            hello: None,
            operation_child_pid: None,
            error: None,
            cleanup: None,
            deferred: None,
            transition: "claimed",
        }
    }
}

impl Entry {
    pub fn lock(&self) -> MutexGuard<'_, EntryState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub fn bump(&self) -> u64 {
        self.version.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Marks a launch, monitor or reconcile thread as active on this entry.
    /// Pruning refuses entries with active native users.
    pub fn busy(&self) -> BusyGuard<'_> {
        self.busy.fetch_add(1, Ordering::SeqCst);
        BusyGuard(self)
    }

    /// True when the entry holds no resources and no native thread can still use
    /// it, so pruning cannot drop state under an active call.
    pub fn is_prunable(&self) -> bool {
        if self.busy.load(Ordering::SeqCst) != 0 {
            return false;
        }
        let state = self.lock();
        state.phase.is_terminal()
            && state.deferred.is_none()
            && state
                .cleanup
                .is_some_and(|cleanup| cleanup.certainty() == ownership_core::Certainty::Proved)
    }

    /// A bounded, owned copy of the entry state. The caller queries the Job
    /// outside this lock so a slower kernel query never blocks `revoke`.
    pub fn snapshot(&self) -> (SnapshotData, Option<Arc<OuterContainer>>) {
        let state = self.lock();
        let data = SnapshotData {
            token: format!("{:016x}", self.token),
            version: self.version.load(Ordering::SeqCst),
            phase: state.phase,
            revoked: self.revoked.load(Ordering::SeqCst),
            closing: self.closing.load(Ordering::SeqCst),
            owner: self.owner.clone(),
            incarnation: self.incarnation.clone(),
            epoch: self.epoch,
            worker_pid: state.worker.as_ref().map(|worker| worker.pid()),
            operation_child_pid: state.operation_child_pid,
            hello: state.hello.clone(),
            error: state.error.clone(),
            cleanup: state.cleanup,
            transition: state.transition,
        };
        let containment = {
            #[cfg(windows)]
            {
                state.job.clone()
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                None
            }
        };
        (data, containment)
    }
}

pub struct SnapshotData {
    pub token: String,
    pub version: u64,
    pub phase: Phase,
    pub revoked: bool,
    pub closing: bool,
    pub owner: OwnerCapture,
    pub incarnation: String,
    pub epoch: u64,
    pub worker_pid: Option<u32>,
    pub operation_child_pid: Option<u32>,
    pub hello: Option<WorkerHello>,
    pub error: Option<CoreError>,
    pub cleanup: Option<CleanupReport>,
    pub transition: &'static str,
}

pub struct EnvState {
    pub intake: AtomicBool,
    pub entries: Mutex<HashMap<u64, Arc<Entry>>>,
    pub next_token: AtomicU64,
    pub next_subscription: AtomicU64,
    pub tsfn: Mutex<Option<(u64, NapiTsfn)>>,
    pub tsfn_closing: AtomicBool,
    pub dirty: Mutex<BTreeSet<u64>>,
    pub native_users: Mutex<usize>,
    pub users_cv: Condvar,
    pub active_launches: AtomicUsize,
    pub wake: Mutex<Option<Arc<TeardownWake>>>,
    /// The desktop lock this environment holds, if any.
    pub desktop_lock: Mutex<Option<ownership_core::desktop_lock::DesktopLock>>,
}

// The only non-Send member is the thread-safe function handle. Node documents
// it as callable from any thread, and every access goes through the slot mutex.
unsafe impl Send for EnvState {}
unsafe impl Sync for EnvState {}

impl EnvState {
    pub fn new() -> Self {
        Self {
            intake: AtomicBool::new(true),
            entries: Mutex::new(HashMap::new()),
            next_token: AtomicU64::new(1),
            next_subscription: AtomicU64::new(1),
            tsfn: Mutex::new(None),
            tsfn_closing: AtomicBool::new(false),
            dirty: Mutex::new(BTreeSet::new()),
            native_users: Mutex::new(0),
            users_cv: Condvar::new(),
            active_launches: AtomicUsize::new(0),
            wake: Mutex::new(None),
            desktop_lock: Mutex::new(None),
        }
    }

    /// Registers one native user of this environment. Cleanup completion waits
    /// for the count to return to zero.
    pub fn user(state: Arc<Self>) -> NativeUser {
        *state
            .native_users
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) += 1;
        NativeUser { state }
    }

    fn leave_native_user(&self) {
        let mut users = self
            .native_users
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *users > 0 {
            *users -= 1;
        }
        drop(users);
        self.users_cv.notify_all();
    }

    pub fn active_launches(&self) -> usize {
        self.active_launches.load(Ordering::SeqCst)
    }

    pub fn reserve_launch(&self) -> Result<()> {
        let previous = self.active_launches.fetch_add(1, Ordering::SeqCst);
        if previous >= MAX_PENDING_LAUNCHES {
            self.active_launches.fetch_sub(1, Ordering::SeqCst);
            return Err(CoreError::new(
                CAPACITY_EXCEEDED,
                "too many pending worker launches",
            ));
        }
        Ok(())
    }

    pub fn release_launch(&self) {
        self.active_launches.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn lookup(&self, token: u64) -> Option<Arc<Entry>> {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        entries.get(&token).cloned()
    }

    pub fn active_entry_count(&self) -> usize {
        self.take_entries()
            .iter()
            .filter(|entry| !entry.lock().phase.is_terminal())
            .count()
    }

    /// Inserts a claim, pruning terminal entries first so the table stays bounded.
    pub fn insert(&self, entry: Arc<Entry>) -> Result<()> {
        if self.active_entry_count() >= MAX_ACTIVE_ENTRIES {
            return Err(CoreError::new(
                CAPACITY_EXCEEDED,
                "too many live ownership entries",
            ));
        }
        if self.prune_terminal() {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            entries.insert(entry.token, entry);
            return Ok(());
        }
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if entries.len() >= MAX_ENTRIES {
            return Err(CoreError::new(
                CAPACITY_EXCEEDED,
                "ownership entry table is full",
            ));
        }
        entries.insert(entry.token, entry);
        Ok(())
    }

    /// Drops terminal entries without a pending deferred. Returns true when at
    /// least one slot was freed.
    fn prune_terminal(&self) -> bool {
        let candidates = self.take_entries();
        let stale: Vec<u64> = candidates
            .iter()
            .filter(|entry| entry.is_prunable())
            .map(|entry| entry.token)
            .take(MAX_ENTRIES)
            .collect();
        if stale.is_empty() {
            return false;
        }
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        for token in stale {
            entries.remove(&token);
        }
        true
    }

    pub fn take_entries(&self) -> Vec<Arc<Entry>> {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        entries.values().cloned().collect()
    }

    pub fn require_open(&self) -> Result<()> {
        if self.intake.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(CoreError::new(
                ENVIRONMENT_CLOSED,
                "the Node environment is shutting down",
            ))
        }
    }
}

/// Borrowed environment pointer handed to exported Node-API functions.
///
/// The environment cleanup hook holds one strong reference for the whole
/// environment lifetime, so the pointed-to state is valid in every callback.
#[derive(Clone, Copy)]
pub struct EnvHandle(pub *const EnvState);

impl EnvHandle {
    pub fn get(&self) -> &EnvState {
        unsafe { &*self.0 }
    }

    pub fn arc(&self) -> Arc<EnvState> {
        unsafe {
            Arc::increment_strong_count(self.0);
            Arc::from_raw(self.0)
        }
    }
}

/// Marks one active native thread for an entry.
pub struct BusyGuard<'a>(&'a Entry);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.busy.fetch_sub(1, Ordering::SeqCst);
    }
}

/// RAII marker for one native user of an environment.
pub struct NativeUser {
    state: Arc<EnvState>,
}

impl Drop for NativeUser {
    fn drop(&mut self) {
        self.state.leave_native_user();
    }
}

/// Coalesced state notification.
///
/// The token is retained in a bounded dirty set before the wake is attempted,
/// and one delivered wake drains every dirty token. A wake dropped because the
/// queue is full therefore cannot lose a state change or a deferred settlement:
/// queue-full means an item is already queued, and that item's callback drains
/// the set.
pub(crate) fn notify(state: &EnvState, token: u64) {
    {
        let mut dirty = state
            .dirty
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if dirty.len() < MAX_DIRTY_TOKENS {
            dirty.insert(token);
        }
    }
    deliver(state);
}

/// True when a JavaScript listener exists and can still be called.
pub(crate) fn has_listener(state: &EnvState) -> bool {
    let guard = state
        .tsfn
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    guard.is_some() && !state.tsfn_closing.load(Ordering::SeqCst)
}

fn deliver(state: &EnvState) {
    let mut guard = state
        .tsfn
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let Some((_, tsfn)) = *guard else {
        return;
    };
    if state.tsfn_closing.load(Ordering::SeqCst) {
        return;
    }
    let Ok(napi) = Napi::load() else {
        return;
    };
    let status = unsafe {
        (napi.call_threadsafe_function)(tsfn, std::ptr::null_mut(), NAPI_TSFN_NONBLOCKING)
    };
    if status == NAPI_CLOSING {
        // Node consumes an acquisition and may delete the function once the
        // count reaches zero. Retire the slot under the lock so nothing can
        // release or use this pointer again.
        state.tsfn_closing.store(true, Ordering::SeqCst);
        *guard = None;
    }
}

/// Pre-initialized native teardown wake.
///
/// A libuv async handle is created during module initialization on the loop
/// thread. The asynchronous cleanup hook revokes work and signals a dedicated
/// drain thread; that thread waits for every native user and then wakes the loop,
/// where the cleanup hook is removed. Nothing blocks the loop, and the hook is
/// never removed while a native user can still execute addon code.
pub struct TeardownWake {
    async_handle: *mut c_void,
    storage: *mut u128,
    units: usize,
    hook: Mutex<Option<usize>>,
    requested: Mutex<bool>,
    cancelled: Mutex<bool>,
    ready: Condvar,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

unsafe impl Send for TeardownWake {}
unsafe impl Sync for TeardownWake {}

/// `uv_handle_type` value for `UV_ASYNC` in libuv.
const UV_ASYNC_HANDLE_TYPE: i32 = 1;
const MAX_WAKES: usize = 64;

static WAKES: Mutex<Vec<(usize, Arc<TeardownWake>)>> = Mutex::new(Vec::new());

impl TeardownWake {
    /// Creates and registers the wake. Returns None when the loop or the libuv
    /// async handle cannot be created, in which case initialization must fail.
    pub fn start(env: Arc<EnvState>, napi_env: crate::ffi::NapiEnv) -> Option<Arc<Self>> {
        let napi = crate::ffi::Napi::load().ok()?;
        let uv = crate::ffi::Uv::load()?;
        let mut loop_ptr: *mut c_void = std::ptr::null_mut();
        unsafe {
            (napi.get_uv_event_loop)(napi_env, &mut loop_ptr);
        }
        if loop_ptr.is_null() {
            return None;
        }
        let handle_size = unsafe { (uv.handle_size)(UV_ASYNC_HANDLE_TYPE) };
        if handle_size == 0 || handle_size > 4096 {
            return None;
        }
        {
            let wakes = WAKES.lock().unwrap_or_else(|p| p.into_inner());
            if wakes.len() >= MAX_WAKES {
                return None;
            }
        }
        let units = handle_size.div_ceil(16);
        let buffer = vec![0u128; units];
        let storage = Box::into_raw(buffer.into_boxed_slice()) as *mut u128;
        let wake = Arc::new(Self {
            async_handle: storage as *mut c_void,
            storage,
            units,
            hook: Mutex::new(None),
            requested: Mutex::new(false),
            cancelled: Mutex::new(false),
            ready: Condvar::new(),
            thread: Mutex::new(None),
        });
        let status = unsafe { (uv.async_init)(loop_ptr, wake.async_handle, wake_callback) };
        if status != 0 {
            unsafe { drop(Box::from_raw(wake.storage_slice())) };
            return None;
        }
        // The wake must never keep an otherwise idle broker alive.
        unsafe { (uv.unref)(wake.async_handle) };
        {
            let mut wakes = WAKES.lock().unwrap_or_else(|p| p.into_inner());
            wakes.push((wake.async_handle as usize, Arc::clone(&wake)));
            if wakes.len() > MAX_WAKES {
                // Transient overflow: register then close so the close callback
                // can find and free the handle.
                drop(wakes);
                unsafe { (uv.close)(wake.async_handle, Some(close_callback)) };
                return None;
            }
        }
        let thread_wake = Arc::clone(&wake);
        match std::thread::Builder::new()
            .name("node-repl-ownership-teardown".to_string())
            .spawn(move || drain_loop(thread_wake, env))
        {
            Ok(join) => {
                *wake.thread.lock().unwrap_or_else(|p| p.into_inner()) = Some(join);
                Some(wake)
            }
            Err(_) => {
                unsafe { (uv.close)(wake.async_handle, Some(close_callback)) };
                None
            }
        }
    }

    fn storage_slice(&self) -> *mut [u128] {
        std::ptr::slice_from_raw_parts_mut(self.storage, self.units)
    }

    pub fn request(&self, hook: usize) {
        // Referenced only from the loop thread at teardown, so an otherwise idle
        // loop still services this wake.
        if let Some(uv) = crate::ffi::Uv::load() {
            unsafe { (uv.ref_)(self.async_handle) };
        }
        let mut requested = self.requested.lock().unwrap_or_else(|p| p.into_inner());
        *requested = true;
        *self.hook.lock().unwrap_or_else(|p| p.into_inner()) = Some(hook);
        drop(requested);
        self.ready.notify_all();
    }

    /// Cancels an initialization that will not publish exports. The wake is closed
    /// on the loop thread by a scheduled close.
    pub fn abort(&self) {
        {
            let mut requested = self.requested.lock().unwrap_or_else(|p| p.into_inner());
            *requested = true;
            *self.cancelled.lock().unwrap_or_else(|p| p.into_inner()) = true;
            drop(requested);
            self.ready.notify_all();
        }
        self.join_drain_thread();
        if let Some(uv) = crate::ffi::Uv::load() {
            unsafe { (uv.close)(self.async_handle, Some(close_callback)) };
        }
    }

    fn join_drain_thread(&self) {
        let join = self.thread.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(join) = join {
            let _ = join.join();
        }
    }
}

fn drain_loop(wake: Arc<TeardownWake>, env: Arc<EnvState>) {
    {
        let mut requested = wake.requested.lock().unwrap_or_else(|p| p.into_inner());
        while !*requested {
            let (guard, _) = wake
                .ready
                .wait_timeout(requested, std::time::Duration::from_millis(50))
                .unwrap_or_else(|p| p.into_inner());
            requested = guard;
        }
    }
    if *wake.cancelled.lock().unwrap_or_else(|p| p.into_inner()) {
        return;
    }
    crate::bootstrap::drain_native_users(&env);
    if *wake.cancelled.lock().unwrap_or_else(|p| p.into_inner()) {
        return;
    }
    if let Some(uv) = crate::ffi::Uv::load() {
        unsafe { (uv.async_send)(wake.async_handle) };
    }
}

unsafe extern "C" fn wake_callback(handle: *mut c_void) {
    let wake = {
        let wakes = WAKES.lock().unwrap_or_else(|p| p.into_inner());
        wakes
            .iter()
            .find(|(key, _)| *key == handle as usize)
            .map(|(_, wake)| Arc::clone(wake))
    };
    let Some(_wake) = wake else {
        return;
    };
    if let Some(uv) = crate::ffi::Uv::load() {
        unsafe { (uv.close)(handle, Some(close_callback)) };
    }
}

unsafe extern "C" fn close_callback(handle: *mut c_void) {
    let removed = {
        let mut wakes = WAKES.lock().unwrap_or_else(|p| p.into_inner());
        let index = wakes.iter().position(|(key, _)| *key == handle as usize);
        index.map(|index| wakes.remove(index))
    };
    if let Some((_, wake)) = removed {
        // Join the drain thread before removing the hook: the wake may have won
        // the race with the thread's return, and no addon code may run after the
        // hook is removed.
        wake.join_drain_thread();
        if let Some(hook) = wake.hook.lock().unwrap_or_else(|p| p.into_inner()).take() {
            if let Ok(napi) = crate::ffi::Napi::load() {
                unsafe {
                    (napi.remove_async_cleanup_hook)(
                        hook as crate::ffi::NapiAsyncCleanupHookHandle,
                    );
                }
            }
        }
        unsafe { drop(Box::from_raw(wake.storage_slice())) };
    }
}
