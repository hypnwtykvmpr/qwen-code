//! Node-API entry point and exported control surface.
//!
//! The exported surface is deliberately small and handle-free. A claim captures
//! owner/incarnation/config/environment inputs and returns an opaque
//! environment-local token. Every later operation addresses that token; no raw
//! HANDLE and no pid is ever accepted as authority.

use std::ffi::{c_void, OsString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ownership_core::error::{
    CoreError, Result, ALREADY_STARTED, ENVIRONMENT_CLOSED, HANDLE_OPERATION_FAILED,
    INVALID_ARGUMENT, LAUNCH_FAILED, REVOKED, UNKNOWN_TOKEN, UNSUPPORTED_PLATFORM,
};
use ownership_core::Environment;

use crate::ffi::{
    Napi, NapiAsyncCleanupHookHandle, NapiCallbackInfo, NapiDeferred, NapiEnv, NapiHandleScope,
    NapiTsfn, NapiValue, NAPI_ABI_FLOOR, NAPI_OBJECT, NAPI_OK, NAPI_TSFN_ABORT,
};
use crate::js::{is_function, snapshot_object, Js};
use crate::runtime;
use crate::state::{
    Deferred, Entry, EntryState, EnvHandle, EnvState, OwnerCapture, Phase, TeardownWake, TSFN_QUEUE,
};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::ClaimTransport;
use crate::LaunchHandoff;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use ownership_core::handshake::MAX_HANDSHAKE_BYTES;

const MAX_OWNER_FIELD: usize = 512;
const MAX_EXECUTABLE: usize = 4096;
const MAX_CWD: usize = 4096;
const MAX_ARGS: u32 = 64;
const MAX_ARG_BYTES: usize = 32768;
const MAX_ENV_VARS: u32 = 512;
const MAX_ENV_KEY: usize = 256;
const MAX_ENV_VALUE: usize = 32768;
// Wide enough for the widest export (`desktopLockAcquire` takes seven
// positionals); a smaller buffer silently dropped every later argument.
const MAX_ARGC: usize = 8;
/// A process-tree spec is a handful of fields; anything larger is malformed.
const MAX_PROCESS_TREE_SPEC: usize = 4096;

struct ClaimInput {
    owner: OwnerCapture,
    incarnation: String,
    epoch: u64,
    executable: PathBuf,
    args: Vec<OsString>,
    cwd: Option<PathBuf>,
    environment: Environment,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    nonce: Option<String>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    transport: ClaimTransport,
}

/// Node-API module entry point. Windows-only: the non-Windows build deliberately
/// exports nothing, and the loader reports an unsupported platform first.
#[no_mangle]
pub extern "C" fn napi_register_module_v1(env: NapiEnv, exports: NapiValue) -> NapiValue {
    match catch_unwind(AssertUnwindSafe(|| unsafe { init(env, exports) })) {
        Ok(value) => value,
        Err(_) => {
            if let Ok(napi) = Napi::load() {
                let js = Js { napi, env };
                let _ = js.throw("NATIVE_PANIC", "ownership bootstrap init panicked");
            }
            exports
        }
    }
}

unsafe fn init(env: NapiEnv, exports: NapiValue) -> NapiValue {
    let Ok(napi) = Napi::load() else {
        return exports;
    };
    let js = Js { napi, env };

    let Some(abi) = napi.abi_version(env) else {
        let _ = js.throw(
            "NATIVE_NODE_API_UNRESOLVED",
            "the loading executable does not export the Node-API entry points",
        );
        return exports;
    };
    if abi < NAPI_ABI_FLOOR {
        let _ = js.throw(
            "NATIVE_NODE_API_TOO_OLD",
            "Node-API 8 is required for asynchronous environment cleanup hooks",
        );
        return exports;
    }

    let state = Arc::new(EnvState::new());
    let handle = EnvHandle(Arc::as_ptr(&state));

    let Some(wake) = TeardownWake::start(Arc::clone(&state), env) else {
        let _ = js.throw(
            "NATIVE_TEARDOWN_UNAVAILABLE",
            "the native teardown wake could not be created",
        );
        return exports;
    };
    {
        let mut slot = state
            .wake
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *slot = Some(Arc::clone(&wake));
    }

    // The asynchronous cleanup hook is registered before any export becomes
    // callable. It stays installed until every native user has drained, so no
    // environment or callback lifetime is released early.
    let cleanup_arg = Arc::into_raw(Arc::clone(&state)) as *mut c_void;
    let mut remove_handle: NapiAsyncCleanupHookHandle = ptr::null_mut();
    if (napi.add_async_cleanup_hook)(env, async_cleanup, cleanup_arg, &mut remove_handle) != NAPI_OK
        || remove_handle.is_null()
    {
        // No export was published, so no native user exists yet.
        wake.abort();
        drop(Arc::from_raw(cleanup_arg as *const EnvState));
        let _ = js.throw(
            "NATIVE_CLEANUP_HOOK_FAILED",
            "asynchronous environment cleanup hook could not be registered",
        );
        return exports;
    }
    drop(state);

    let data = handle.0 as *mut c_void;
    #[cfg(windows)]
    let functions: [(
        &str,
        unsafe extern "C" fn(NapiEnv, NapiCallbackInfo) -> NapiValue,
    ); 18] = [
        ("claimWorker", claim_worker),
        ("startWorker", start_worker),
        ("revoke", revoke_entry),
        ("snapshot", snapshot_entry),
        ("close", close_entry),
        ("subscribe", subscribe),
        ("unsubscribe", unsubscribe),
        ("stats", stats),
        ("monotonicMillis", monotonic_millis_export),
        ("desktopLockAcquire", desktop_lock_acquire),
        ("desktopLockStatus", desktop_lock_status),
        ("desktopLockRelease", desktop_lock_release),
        ("desktopLockHandoff", desktop_lock_handoff),
        ("desktopLockIdentity", desktop_lock_identity),
        ("processTreeSnapshot", process_tree_snapshot),
        ("processHandleCount", process_handle_count),
        ("secureDirectory", secure_directory_export),
        ("verifyPrivatePath", verify_private_path_export),
    ];
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let functions: [(
        &str,
        unsafe extern "C" fn(NapiEnv, NapiCallbackInfo) -> NapiValue,
    ); 17] = [
        ("claimWorker", claim_worker),
        ("startWorker", start_worker),
        ("revoke", revoke_entry),
        ("snapshot", snapshot_entry),
        ("close", close_entry),
        ("subscribe", subscribe),
        ("unsubscribe", unsubscribe),
        ("stats", stats),
        ("monotonicMillis", monotonic_millis_export),
        ("confirmHello", confirm_hello),
        ("desktopLockAcquire", desktop_lock_acquire),
        ("desktopLockStatus", desktop_lock_status),
        ("desktopLockRelease", desktop_lock_release),
        ("desktopLockHandoff", desktop_lock_handoff),
        ("desktopLockIdentity", desktop_lock_identity),
        ("processTreeSnapshot", process_tree_snapshot),
        ("processHandleCount", process_handle_count),
    ];
    for (name, callback) in functions {
        let Some(value) = js.function(name, callback, data) else {
            let _ = js.throw("NATIVE_INIT_FAILED", "could not create an export");
            return exports;
        };
        if js.set(exports, name, value).is_none() {
            let _ = js.throw("NATIVE_INIT_FAILED", "could not publish an export");
            return exports;
        }
    }

    if let Some(build) = build_object(&js) {
        if js.set(exports, "build", build).is_none() {
            let _ = js.throw("NATIVE_INIT_FAILED", "could not publish build metadata");
            return exports;
        }
    }

    exports
}

fn build_object(js: &Js<'_>) -> Option<NapiValue> {
    let build = js.object()?;
    js.set_string(build, "version", ownership_core::BUILD_VERSION)?;
    js.set_string(build, "target", ownership_core::NATIVE_TARGET)?;
    js.set_string(build, "arch", ownership_core::NATIVE_ARCH)?;
    js.set_string(build, "targetTriple", ownership_core::TARGET_TRIPLE)?;
    js.set(build, "nodeApiFloor", js.u32_value(NAPI_ABI_FLOOR)?)?;
    Some(build)
}

// ---------------------------------------------------------------------------
// Exported callbacks
// ---------------------------------------------------------------------------

unsafe extern "C" fn claim_worker(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, claim_inner)
}

unsafe extern "C" fn start_worker(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, start_inner)
}

unsafe extern "C" fn revoke_entry(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, revoke_inner)
}

unsafe extern "C" fn snapshot_entry(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, snapshot_inner)
}

unsafe extern "C" fn close_entry(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, close_inner)
}

unsafe extern "C" fn subscribe(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, subscribe_inner)
}

unsafe extern "C" fn stats(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, stats_inner)
}

unsafe extern "C" fn unsubscribe(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, unsubscribe_inner)
}

unsafe extern "C" fn monotonic_millis_export(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, monotonic_millis_inner)
}

/// One read-only snapshot, served synchronously from this addon.
unsafe extern "C" fn process_tree_snapshot(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, process_tree_snapshot_inner)
}

fn process_tree_snapshot_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let spec = argv
        .first()
        .copied()
        .and_then(|value| js.string_value(value, MAX_PROCESS_TREE_SPEC))
        .unwrap_or_default();
    js.string(&ownership_core::process_tree::query_json(&spec))
        .unwrap_or_else(|| never(js))
}

unsafe extern "C" fn process_handle_count(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, process_handle_count_inner)
}

/// `processHandleCount({ pid, createdAt })`: the open-handle count of the
/// process with exactly that identity (`createdAt` in Unix milliseconds, as a
/// process snapshot reports it), or `null` when it cannot be opened, the
/// identity does not match, or the platform has no owned observation yet.
fn process_handle_count_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let field = |name: &str| {
        argv.first()
            .copied()
            .and_then(|query| js.get(query, name))
            .and_then(|value| js.safe_u64(value))
    };
    let pid = field("pid").and_then(|pid| u32::try_from(pid).ok());
    let (Some(pid), Some(created_at)) = (pid, field("createdAt")) else {
        return js.throw(
            INVALID_ARGUMENT,
            "processHandleCount needs an exact pid and createdAt",
        );
    };
    match ownership_core::process_tree::handle_count(pid, created_at) {
        Some(count) => js.u32_value(count),
        None => js.null(),
    }
    .unwrap_or_else(|| never(js))
}

#[cfg(windows)]
unsafe extern "C" fn verify_private_path_export(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, verify_private_path_inner)
}

#[cfg(windows)]
fn verify_private_path_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(path) = argv
        .first()
        .copied()
        .and_then(|value| js.string_value(value, 4100))
    else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "verifyPrivatePath requires a path string",
        );
    };
    match ownership_core::verify_private_path_text(&path) {
        Ok(()) => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "verifyPrivatePath result could not be built",
                );
            };
            if js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .is_some()
            {
                object
            } else {
                failure(
                    js,
                    INVALID_ARGUMENT,
                    "verifyPrivatePath result could not be built",
                )
            }
        }
        Err(error) => failure(js, error.code(), error.message()),
    }
}

#[cfg(windows)]
unsafe extern "C" fn secure_directory_export(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, secure_directory_inner)
}

#[cfg(windows)]
fn secure_directory_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(path) = argv
        .first()
        .copied()
        .and_then(|value| js.string_value(value, 4100))
    else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "secureDirectory requires a path string",
        );
    };
    match ownership_core::secure_directory_path(&path) {
        Ok(entries) => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "secureDirectory result could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| {
                    js.set(
                        object,
                        "entries",
                        js.u32_value(entries).unwrap_or(ptr::null_mut()),
                    )
                });
            if built.is_some() {
                object
            } else {
                failure(
                    js,
                    INVALID_ARGUMENT,
                    "secureDirectory result could not be built",
                )
            }
        }
        Err(error) => failure(js, error.code(), error.message()),
    }
}

fn monotonic_millis_inner(js: &Js<'_>, _state: &EnvState, _argv: &[NapiValue]) -> NapiValue {
    js.i64_value(ownership_core::monotonic_millis() as i64)
        .unwrap_or_else(|| never(js))
}

type Inner = fn(&Js<'_>, &EnvState, &[NapiValue]) -> NapiValue;

fn guard(env: NapiEnv, info: NapiCallbackInfo, inner: Inner) -> NapiValue {
    let result = catch_unwind(AssertUnwindSafe(|| {
        let Ok(napi) = Napi::load() else {
            return ptr::null_mut();
        };
        let js = Js { napi, env };
        let mut argc: usize = MAX_ARGC;
        let mut argv = [ptr::null_mut::<c_void>(); MAX_ARGC];
        let mut data: *mut c_void = ptr::null_mut();
        let status = unsafe {
            (napi.get_cb_info)(
                env,
                info,
                &mut argc,
                argv.as_mut_ptr(),
                ptr::null_mut(),
                &mut data,
            )
        };
        if status != NAPI_OK || data.is_null() {
            return ptr::null_mut();
        }
        let handle = EnvHandle(data as *const EnvState);
        let argc = argc.min(MAX_ARGC);
        inner(&js, handle.get(), &argv[..argc])
    }));
    match result {
        Ok(value) => value,
        Err(_) => {
            if let Ok(napi) = Napi::load() {
                let js = Js { napi, env };
                return js.throw("NATIVE_PANIC", "native ownership call panicked");
            }
            ptr::null_mut()
        }
    }
}

fn claim_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(options) = argv.first().copied() else {
        return failure(js, INVALID_ARGUMENT, "claim options are required");
    };
    if state.require_open().is_err() {
        return failure(
            js,
            ENVIRONMENT_CLOSED,
            "the Node environment is shutting down",
        );
    }
    match parse_claim(js, options).and_then(|input| new_entry(state, input)) {
        Ok(token) => match js.object() {
            Some(object) => {
                let built = js
                    .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                    .and_then(|_| js.set_string(object, "token", &token));
                if built.is_some() {
                    object
                } else {
                    failure(js, INVALID_ARGUMENT, "claim result could not be built")
                }
            }
            None => failure(js, INVALID_ARGUMENT, "claim result could not be built"),
        },
        Err(error) => failure(js, error.code(), error.message()),
    }
}

fn new_entry(state: &EnvState, input: ClaimInput) -> Result<String> {
    let token = state.next_token.fetch_add(1, Ordering::SeqCst);
    let entry = Arc::new(Entry {
        token,
        owner: input.owner,
        incarnation: input.incarnation,
        epoch: input.epoch,
        executable: input.executable,
        args: input.args,
        cwd: input.cwd,
        environment: input.environment,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        nonce: input.nonce,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        transport: input.transport,
        state: Mutex::new(EntryState::new()),
        revoked: AtomicBool::new(false),
        closing: AtomicBool::new(false),
        busy: AtomicUsize::new(0),
        version: AtomicU64::new(1),
    });
    state.insert(entry)?;
    Ok(format!("{token:016x}"))
}

fn parse_claim(js: &Js<'_>, options: NapiValue) -> Result<ClaimInput> {
    if !js.is_type(options, NAPI_OBJECT) {
        return Err(invalid("claim options must be an object"));
    }
    let owner_value = js
        .get(options, "owner")
        .ok_or_else(|| invalid("claim options require an owner object"))?;
    let host_id = required_string(js, owner_value, "hostId", MAX_OWNER_FIELD)?;
    let broker_instance = required_string(js, owner_value, "brokerInstance", MAX_OWNER_FIELD)?;
    let session_id = required_string(js, owner_value, "sessionId", MAX_OWNER_FIELD)?;
    let generation = js
        .get(owner_value, "generation")
        .and_then(|value| js.safe_u64(value))
        .filter(|value| *value >= 1)
        .ok_or_else(|| {
            invalid("owner.generation must be a positive exact integer within the safe range")
        })?;

    let incarnation = required_string(js, options, "workerIncarnation", MAX_OWNER_FIELD)?;
    let epoch = match js.get(options, "incarnationEpoch") {
        Some(value) => js.safe_u64(value).ok_or_else(|| {
            invalid("incarnationEpoch must be an exact non-negative integer within the safe range")
        })?,
        None => 1,
    };

    let executable = required_string(js, options, "executable", MAX_EXECUTABLE)?;
    let cwd = match js.get(options, "cwd") {
        Some(value) => Some(
            js.string_value(value, MAX_CWD)
                .ok_or_else(|| invalid("claim options cwd must be a bounded string"))?,
        ),
        None => None,
    };

    let mut args = Vec::new();
    if let Some(value) = js.get(options, "args") {
        let length = js
            .array_length(value)
            .ok_or_else(|| invalid("claim options args must be an array"))?;
        if length > MAX_ARGS {
            return Err(invalid("claim options carry too many arguments"));
        }
        for index in 0..length {
            let element = js
                .element(value, index)
                .ok_or_else(|| invalid("claim options arg is missing"))?;
            let text = js
                .string_value(element, MAX_ARG_BYTES)
                .ok_or_else(|| invalid("claim options arg must be a bounded string"))?;
            args.push(OsString::from(text));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let nonce = match js.get(options, "nonce") {
        Some(value) => Some(
            js.string_value(value, 128)
                .filter(|text| !text.is_empty())
                .ok_or_else(|| invalid("claim options nonce must be a bounded string"))?,
        ),
        None => None,
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let transport = match js.get(options, "transport") {
        Some(value) => match js.string_value(value, 32).as_deref() {
            Some("socketpair") => ClaimTransport::Socketpair,
            _ => {
                return Err(invalid("claim options transport must be `socketpair`"));
            }
        },
        None => ClaimTransport::Socketpair,
    };

    Ok(ClaimInput {
        owner: OwnerCapture {
            host_id,
            broker_instance,
            session_id,
            generation,
        },
        incarnation,
        epoch,
        executable: PathBuf::from(executable),
        args,
        cwd: cwd.map(PathBuf::from),
        environment: parse_environment(js, options)?,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        nonce,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        transport,
    })
}

fn parse_environment(js: &Js<'_>, options: NapiValue) -> Result<Environment> {
    let Some(environment) = js.get(options, "environment") else {
        return Ok(Environment::Inherited);
    };
    if !js.is_type(environment, NAPI_OBJECT) {
        return Err(invalid("environment must be an object"));
    }
    let kind = js
        .get(environment, "kind")
        .and_then(|value| js.string_value(value, 32))
        .ok_or_else(|| invalid("environment.kind must be a string"))?;
    match kind.as_str() {
        "inherited" => Ok(Environment::Inherited),
        "captured" => {
            let vars = js
                .get(environment, "vars")
                .ok_or_else(|| invalid("a captured environment requires vars"))?;
            let names = js
                .property_names(vars)
                .ok_or_else(|| invalid("environment.vars must be an object"))?;
            let length = js
                .array_length(names)
                .ok_or_else(|| invalid("environment.vars must be an object"))?;
            if length > MAX_ENV_VARS {
                return Err(invalid("too many environment variables"));
            }
            let mut entries = Vec::with_capacity(length as usize);
            for index in 0..length {
                let name_value = js
                    .element(names, index)
                    .ok_or_else(|| invalid("environment.vars name is missing"))?;
                let name = js
                    .string_value(name_value, MAX_ENV_KEY)
                    .ok_or_else(|| invalid("environment variable name is not a bounded string"))?;
                let value_value = js
                    .get(vars, &name)
                    .ok_or_else(|| invalid("environment variable value is missing"))?;
                let value = js
                    .string_value(value_value, MAX_ENV_VALUE)
                    .ok_or_else(|| invalid("environment variable value is not a bounded string"))?;
                entries.push((OsString::from(name), OsString::from(value)));
            }
            let captured = Environment::Captured(entries);
            captured.validate()?;
            Ok(captured)
        }
        other => Err(invalid(format!("unsupported environment kind {other}"))),
    }
}

fn start_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(entry) = lookup_arg(js, state, argv) else {
        return failure(js, UNKNOWN_TOKEN, "unknown ownership token");
    };
    if state.require_open().is_err() {
        return failure(
            js,
            ENVIRONMENT_CLOSED,
            "the Node environment is shutting down",
        );
    }
    if entry.revoked.load(Ordering::SeqCst) {
        return failure(js, REVOKED, "the claim was revoked");
    }
    if let Err(error) = state.reserve_launch() {
        return failure(js, error.code(), error.message());
    }
    {
        let mut entry_state = entry.lock();
        if entry_state.phase != Phase::Claimed {
            drop(entry_state);
            state.release_launch();
            return failure(js, ALREADY_STARTED, "the claim was already started");
        }
        entry_state.phase = Phase::Launching;
        entry_state.transition = "launch-reserved";
    }
    entry.bump();

    let handoff = match runtime::prepare_launch(&entry) {
        Ok(handoff) => handoff,
        Err(error) => {
            state.release_launch();
            let mut entry_state = entry.lock();
            // Only a launch that never produced a child returns to `claimed`.
            // A concurrent revoke already decided this entry's fate.
            if entry_state.phase == Phase::Launching {
                entry_state.phase = Phase::Claimed;
                entry_state.transition = "launch-prepare-failed";
            }
            drop(entry_state);
            entry.bump();
            return failure(js, error.code(), error.message());
        }
    };

    let thread_env = EnvHandle(state as *const EnvState).arc();
    // The native-user guard is reserved on this thread before the new thread can
    // run, so cleanup cannot observe zero users between scheduling and the
    // thread's first instruction.
    let user = EnvState::user(Arc::clone(&thread_env));
    let entry_for_thread = Arc::clone(&entry);
    let spawn = if spawn_refusal_forced() {
        Err(std::io::Error::other(
            "injected launch-thread spawn refusal",
        ))
    } else {
        thread::Builder::new()
            .name("node-repl-ownership-launch".to_string())
            .spawn(move || runtime::run_launch(thread_env, entry_for_thread, user))
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    match finish_launch_spawn(handoff, spawn.map(|_| ())) {
        Ok(handoff) => start_result(js, handoff),
        Err(_) => {
            state.release_launch();
            runtime::launch_thread_failed(&entry);
            failure(js, LAUNCH_FAILED, "the launch thread could not be started")
        }
    }
    #[cfg(windows)]
    match spawn {
        Ok(_) => start_result(js, handoff),
        Err(_) => {
            let _ = handoff;
            state.release_launch();
            runtime::launch_thread_failed(&entry);
            failure(js, LAUNCH_FAILED, "the launch thread could not be started")
        }
    }
}

fn revoke_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(entry) = lookup_arg(js, state, argv) else {
        return never(js);
    };
    entry.revoked.store(true, Ordering::SeqCst);
    {
        let mut entry_state = entry.lock();
        if entry_state.phase == Phase::Claimed {
            entry_state.phase = Phase::Closed;
            entry_state.cleanup = Some(runtime::cleanup_before_launch());
            entry_state.transition = "closed-before-launch";
        } else if !entry_state.phase.is_terminal() {
            entry_state.transition = "revocation-requested";
        }
    }
    entry.bump();
    runtime::notify(state, entry.token);
    snapshot_value(js, state, &entry)
}

fn snapshot_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    match lookup_arg(js, state, argv) {
        Some(entry) => snapshot_value(js, state, &entry),
        None => never(js),
    }
}

fn close_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(entry) = lookup_arg(js, state, argv) else {
        return never(js);
    };

    let mut deferred: NapiDeferred = ptr::null_mut();
    let mut promise: NapiValue = ptr::null_mut();
    let created = unsafe { (js.napi.create_promise)(js.env, &mut deferred, &mut promise) };
    if js.ok(created).is_none() {
        return never(js);
    }

    // Without a listener no JavaScript callback can settle the promise, so the
    // outcome is reported through the snapshot instead of being stranded.
    let listener = runtime::has_listener(state);
    let mut immediate: Option<NapiDeferred> = None;
    let mut reconcile = false;
    {
        let mut entry_state = entry.lock();
        if entry_state.phase.is_terminal() {
            immediate = Some(deferred);
        } else if entry_state.deferred.is_some() {
            // A close is already pending: settle this promise with the current
            // state rather than leaving a second deferred unresolved.
            immediate = Some(deferred);
        } else {
            entry_state.deferred = Some(Deferred(deferred));
            entry.revoked.store(true, Ordering::SeqCst);
            match entry_state.phase {
                Phase::Claimed => {
                    entry_state.phase = Phase::Closed;
                    entry_state.cleanup = Some(runtime::cleanup_before_launch());
                    entry_state.transition = "closed-before-launch";
                    immediate = entry_state.deferred.take().map(|pending| pending.0);
                }
                Phase::Closing => {
                    reconcile = !entry.closing.swap(true, Ordering::SeqCst);
                    entry_state.transition = "reconcile-requested";
                }
                _ => {
                    entry.closing.store(true, Ordering::SeqCst);
                    entry_state.transition = "close-requested";
                }
            }
            if immediate.is_none() && !listener {
                immediate = entry_state.deferred.take().map(|pending| pending.0);
            }
        }
    }
    entry.bump();

    match immediate {
        Some(deferred) => resolve_snapshot(js, state, &entry, deferred),
        None => {
            if reconcile {
                let thread_env = EnvHandle(state as *const EnvState).arc();
                let user = EnvState::user(Arc::clone(&thread_env));
                let entry_for_thread = Arc::clone(&entry);
                let _ = thread::Builder::new()
                    .name("node-repl-ownership-reconcile".to_string())
                    .spawn(move || runtime::run_reconcile(thread_env, entry_for_thread, user));
            }
            runtime::notify(state, entry.token);
        }
    }
    promise
}

/// Registers the state listener and returns its subscription id. An older id
/// can never unsubscribe a newer subscription.
fn subscribe_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(callback) = argv.first().copied() else {
        return never(js);
    };
    if !is_function(js, callback) {
        return never(js);
    }
    let Some(resource_name) = js.string("node-repl-ownership") else {
        return never(js);
    };

    // Replace an existing subscription: the previous listener stops receiving
    // state, and its thread-safe function is released with abort.
    let previous = take_subscription(state);
    if let Some((_, previous)) = previous {
        let _ = unsafe { (js.napi.release_threadsafe_function)(previous, NAPI_TSFN_ABORT) };
        // A listener that disappears must not strand a pending close promise.
        settle_pending_deferreds(js, state);
    }

    let subscription = state.next_subscription.fetch_add(1, Ordering::SeqCst);
    let context = state as *const EnvState as *mut c_void;
    let finalize_data = Arc::into_raw(EnvHandle(state as *const EnvState).arc()) as *mut c_void;
    let mut tsfn: NapiTsfn = ptr::null_mut();
    let status = unsafe {
        (js.napi.create_threadsafe_function)(
            js.env,
            callback,
            ptr::null_mut(),
            resource_name,
            TSFN_QUEUE,
            1,
            finalize_data,
            tsfn_finalize,
            context,
            tsfn_call_js,
            &mut tsfn,
        )
    };
    if status != NAPI_OK {
        drop(unsafe { Arc::from_raw(finalize_data as *const EnvState) });
        return never(js);
    }
    state.tsfn_closing.store(false, Ordering::SeqCst);
    // Unreferenced so an idle broker can still exit.
    let _ = unsafe { (js.napi.unref_threadsafe_function)(js.env, tsfn) };
    {
        let mut slot = state
            .tsfn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *slot = Some((subscription, tsfn));
    }
    js.u32_value(subscription as u32)
        .unwrap_or_else(|| never(js))
}

/// Removes exactly the subscription named by the id, if it is still current.
fn unsubscribe_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(id) = argv.first().copied().and_then(|value| js.safe_u64(value)) else {
        return js.undefined().unwrap_or_else(|| never(js));
    };
    let removed = {
        let mut slot = state
            .tsfn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match *slot {
            Some((current, _)) if current == id => slot.take(),
            _ => None,
        }
    };
    if let Some((_, tsfn)) = removed {
        state.tsfn_closing.store(true, Ordering::SeqCst);
        let _ = unsafe { (js.napi.release_threadsafe_function)(tsfn, NAPI_TSFN_ABORT) };
        settle_pending_deferreds(js, state);
    }
    js.undefined().unwrap_or_else(|| never(js))
}

fn take_subscription(state: &EnvState) -> Option<(u64, NapiTsfn)> {
    let mut slot = state
        .tsfn
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    slot.take()
}

fn stats_inner(js: &Js<'_>, state: &EnvState, _argv: &[NapiValue]) -> NapiValue {
    let Some(object) = js.object() else {
        return never(js);
    };
    let active_entries = state.active_entry_count() as u32;
    let pending_launches = state.active_launches() as u32;
    let native_users = *state
        .native_users
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) as u32;
    let _ = js.set(
        object,
        "activeEntries",
        js.u32_value(active_entries).unwrap_or(ptr::null_mut()),
    );
    let _ = js.set(
        object,
        "pendingLaunches",
        js.u32_value(pending_launches).unwrap_or(ptr::null_mut()),
    );
    let _ = js.set(
        object,
        "nativeUsers",
        js.u32_value(native_users).unwrap_or(ptr::null_mut()),
    );
    let _ = js.set(
        object,
        "intake",
        js.bool_value(state.intake.load(Ordering::SeqCst))
            .unwrap_or(ptr::null_mut()),
    );
    object
}

// ---------------------------------------------------------------------------
// Async notifications and cleanup
// ---------------------------------------------------------------------------

unsafe extern "C" fn tsfn_call_js(
    env: NapiEnv,
    js_cb: NapiValue,
    context: *mut c_void,
    _data: *mut c_void,
) {
    // A null environment means the runtime is delivering a queued item it now
    // owns. Nothing is allocated per notification, so there is nothing to free.
    if env.is_null() || context.is_null() || js_cb.is_null() {
        return;
    }
    let Ok(napi) = Napi::load() else {
        return;
    };
    let js = Js { napi, env };
    let mut scope: NapiHandleScope = ptr::null_mut();
    if js
        .ok(unsafe { (napi.open_handle_scope)(env, &mut scope) })
        .is_none()
    {
        return;
    }

    let state = EnvHandle(context as *const EnvState);
    // One wake drains every dirty token, so dropping a wake on a full queue can
    // never lose a state change or a deferred settlement.
    let tokens: Vec<u64> = {
        let mut dirty = state
            .get()
            .dirty
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        std::mem::take(&mut *dirty).into_iter().collect()
    };

    for token in tokens {
        let Some(entry) = state.get().lookup(token) else {
            continue;
        };
        let (snapshot, job) = entry.snapshot();
        let active = job.and_then(|job| job.active_processes().ok());
        let mut receiver: NapiValue = ptr::null_mut();
        let _ = unsafe { (napi.get_undefined)(env, &mut receiver) };
        if let (Some(token_value), Some(snapshot_value)) = (
            js.string(&format!("{token:016x}")),
            snapshot_object(&js, &snapshot, active),
        ) {
            let argv = [token_value, snapshot_value];
            let _ = unsafe {
                (napi.call_function)(env, receiver, js_cb, 2, argv.as_ptr(), ptr::null_mut())
            };
        }
        resolve_settleable_deferred(&js, state.get(), token);
    }

    let _ = unsafe { (napi.close_handle_scope)(env, scope) };
}

unsafe extern "C" fn tsfn_finalize(_env: NapiEnv, data: *mut c_void, _hint: *mut c_void) {
    if data.is_null() {
        return;
    }
    drop(Arc::from_raw(data as *const EnvState));
}

unsafe extern "C" fn async_cleanup(handle: NapiAsyncCleanupHookHandle, arg: *mut c_void) {
    let state = Arc::from_raw(arg as *const EnvState);
    // 1. Stop accepting new work.
    state.intake.store(false, Ordering::SeqCst);
    // 2. Revoke every entry so launch and monitor threads tear down on their own.
    for entry in state.take_entries() {
        entry.revoked.store(true, Ordering::SeqCst);
        entry.closing.store(true, Ordering::SeqCst);
    }
    // 3. Stop notifications, then release the thread-safe function exactly once.
    state.tsfn_closing.store(true, Ordering::SeqCst);
    let tsfn = take_subscription(&state).map(|(_, tsfn)| tsfn);
    if let Some(tsfn) = tsfn {
        if let Ok(napi) = Napi::load() {
            let _ = unsafe { (napi.release_threadsafe_function)(tsfn, NAPI_TSFN_ABORT) };
        }
    }
    // 4. Hand the barrier to the pre-created wake. It is never completed on a
    // timeout: the drain thread waits for every native user, then wakes the loop,
    // where the hook is removed on the loop thread.
    let wake = state
        .wake
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone();
    if let Some(wake) = wake {
        wake.request(handle as usize);
    }
    drop(state);
}

/// Waits for every native user to finish. Each user is bounded by the launch
/// handshake deadline plus the cleanup deadline, so the wait is finite by
/// construction rather than by an arbitrary cap.
pub(crate) fn drain_native_users(state: &EnvState) {
    let mut users = state
        .native_users
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    while *users > 0 {
        let (guard, _) = state
            .users_cv
            .wait_timeout(users, Duration::from_millis(50))
            .unwrap_or_else(|poison| poison.into_inner());
        users = guard;
    }
}

// ---------------------------------------------------------------------------
// Desktop lock exports
// ---------------------------------------------------------------------------

/// Reads one bounded string argument.
fn lock_arg_text(js: &Js<'_>, argv: &[NapiValue], index: usize) -> Option<String> {
    js.string_value(argv.get(index).copied()?, MAX_OWNER_FIELD)
}

fn holder_object(
    js: &Js<'_>,
    holder: &ownership_core::desktop_lock::HolderRecord,
) -> Option<NapiValue> {
    let object = js.object()?;
    js.set(object, "pid", js.u32_value(holder.pid)?)?;
    js.set(object, "thread", js.u32_value(holder.thread)?)?;
    js.set_string(object, "sessionId", &holder.session_id)?;
    js.set_string(object, "hostId", &holder.host_id)?;
    js.set_string(object, "brokerInstance", &holder.broker_instance)?;
    js.set(
        object,
        "generation",
        js.i64_value(holder.generation as i64)?,
    )?;
    js.set(object, "epoch", js.i64_value(holder.epoch as i64)?)?;
    js.set_string(object, "state", holder.state.as_str())?;
    js.set(
        object,
        "acquiredAtWallMs",
        js.i64_value(holder.wall_ms as i64)?,
    )?;
    js.set(
        object,
        "monotonicMs",
        js.i64_value(holder.monotonic_ms as i64)?,
    )?;
    js.set_string(object, "leaseId", &holder.lease_id)?;
    js.set_string(object, "loginSession", &holder.login_session)?;
    js.set_string(object, "display", &holder.display)?;
    Some(object)
}

fn prior_object(
    js: &Js<'_>,
    prior: &ownership_core::desktop_lock::PriorState,
) -> Option<NapiValue> {
    let object = js.object()?;
    match prior {
        ownership_core::desktop_lock::PriorState::Absent => {
            js.set_string(object, "state", "absent")?;
        }
        ownership_core::desktop_lock::PriorState::Unreadable => {
            js.set_string(object, "state", "unreadable")?;
        }
        ownership_core::desktop_lock::PriorState::Known { record, left } => {
            let record = record.as_ref();
            js.set_string(object, "state", "known")?;
            js.set_string(object, "left", left.as_str())?;
            js.set(object, "holder", holder_object(js, record)?)?;
        }
    }
    Some(object)
}

fn lock_failure(js: &Js<'_>, error: ownership_core::desktop_lock::LockError) -> NapiValue {
    use ownership_core::desktop_lock::LockError;
    let code = match error {
        LockError::InvalidScope { .. } | LockError::InvalidField { .. } => INVALID_ARGUMENT,
        LockError::UnsupportedPlatform => UNSUPPORTED_PLATFORM,
        LockError::Os { .. } | LockError::ProtectedRootRefused { .. } => HANDLE_OPERATION_FAILED,
    };
    failure(js, code, &error.to_string())
}

unsafe extern "C" fn desktop_lock_acquire(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, desktop_lock_acquire_inner)
}

fn desktop_lock_acquire_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(scope) = lock_arg_text(js, argv, 0) else {
        return failure(js, INVALID_ARGUMENT, "desktopLockAcquire requires a scope");
    };
    let Some(session_id) = lock_arg_text(js, argv, 1) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockAcquire requires a session id",
        );
    };
    let Some(host_id) = lock_arg_text(js, argv, 2) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockAcquire requires a host id",
        );
    };
    let Some(broker_instance) = lock_arg_text(js, argv, 3) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockAcquire requires a broker instance",
        );
    };
    let Some(generation) = argv.get(4).copied().and_then(|value| js.safe_u64(value)) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockAcquire requires a generation",
        );
    };
    let Some(wall_now_ms) = argv.get(5).copied().and_then(|value| js.safe_u64(value)) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockAcquire requires the caller wall clock",
        );
    };
    let lease_id = lock_arg_text(js, argv, 6).unwrap_or_default();
    let request = ownership_core::desktop_lock::LockRequest {
        scope,
        display: String::new(),
        identity: ownership_core::desktop_lock::LockIdentity {
            session_id,
            host_id,
            broker_instance,
            generation,
        },
        wall_now_ms,
        lease_id,
    };
    match ownership_core::desktop_lock::acquire(&request) {
        Ok(ownership_core::desktop_lock::AcquireOutcome::Busy { holder }) => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            };
            let built =
                js.set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                    .and_then(|_| js.set(object, "acquired", js.bool_value(false)?))
                    .and_then(|_| match holder.as_ref() {
                        Some(holder) => holder_object(js, holder)
                            .and_then(|value| js.set(object, "holder", value)),
                        None => js.set(object, "holder", js.null()?),
                    });
            if built.is_none() {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            }
            object
        }
        Ok(ownership_core::desktop_lock::AcquireOutcome::Acquired { lock, prior, epoch }) => {
            let login_session = lock.record().login_session.clone();
            let display = lock.record().display.clone();
            {
                let mut slot = state
                    .desktop_lock
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if slot.is_some() {
                    drop(slot);
                    let outcome = ownership_core::desktop_lock::release(*lock);
                    drop(outcome);
                    return failure(
                        js,
                        ALREADY_STARTED,
                        "this environment already holds a desktop lock",
                    );
                }
                *slot = Some(*lock);
            }
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.set(object, "acquired", js.bool_value(true)?))
                .and_then(|_| js.set(object, "epoch", js.i64_value(epoch as i64)?))
                .and_then(|_| js.set_string(object, "loginSession", &login_session))
                .and_then(|_| js.set_string(object, "display", &display))
                .and_then(|_| {
                    prior_object(js, &prior).and_then(|value| js.set(object, "prior", value))
                });
            if built.is_none() {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            }
            object
        }
        Err(error) => lock_failure(js, error),
    }
}

unsafe extern "C" fn desktop_lock_status(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, desktop_lock_status_inner)
}

fn desktop_lock_status_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(scope) = lock_arg_text(js, argv, 0) else {
        return failure(js, INVALID_ARGUMENT, "desktopLockStatus requires a scope");
    };
    let display = lock_arg_text(js, argv, 1).unwrap_or_default();
    match ownership_core::desktop_lock::probe(&scope, &display) {
        Ok(outcome) => {
            use ownership_core::desktop_lock::ProbeOutcome;
            let (state_label, holder) = match outcome {
                ProbeOutcome::Free => ("free", None),
                ProbeOutcome::Abandoned { holder } => ("abandoned", holder),
                ProbeOutcome::Held { holder } => ("held", holder),
                ProbeOutcome::Unknown => ("unknown", None),
            };
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock status could not be built",
                );
            };
            let built =
                js.set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                    .and_then(|_| js.set_string(object, "state", state_label))
                    .and_then(|_| match holder.as_ref() {
                        Some(holder) => holder_object(js, holder)
                            .and_then(|value| js.set(object, "holder", value)),
                        None => js.set(object, "holder", js.null()?),
                    });
            if built.is_none() {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock status could not be built",
                );
            }
            object
        }
        Err(error) => lock_failure(js, error),
    }
}

unsafe extern "C" fn desktop_lock_release(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, desktop_lock_release_inner)
}

fn desktop_lock_release_inner(js: &Js<'_>, state: &EnvState, _argv: &[NapiValue]) -> NapiValue {
    let held = state
        .desktop_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .take();
    let Some(lock) = held else {
        let Some(object) = js.object() else {
            return failure(
                js,
                INVALID_ARGUMENT,
                "desktop lock result could not be built",
            );
        };
        let built = js
            .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
            .and_then(|_| js.set(object, "released", js.bool_value(false)?))
            .and_then(|_| js.set_string(object, "reason", "not-held"));
        return match built {
            Some(()) => object,
            None => failure(
                js,
                INVALID_ARGUMENT,
                "desktop lock result could not be built",
            ),
        };
    };
    match ownership_core::desktop_lock::release(lock) {
        ownership_core::desktop_lock::ReleaseOutcome::Released => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.set(object, "released", js.bool_value(true)?));
            match built {
                Some(()) => object,
                None => failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                ),
            }
        }
        ownership_core::desktop_lock::ReleaseOutcome::ForeignThread {
            lock,
            owner_thread,
            current_thread,
        } => {
            // The refusal comes with the claim, which stays held here.
            *state
                .desktop_lock
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) = Some(*lock);
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.set(object, "released", js.bool_value(false)?))
                .and_then(|_| js.set_string(object, "reason", "foreign-thread"))
                .and_then(|_| js.set(object, "ownerThread", js.u32_value(owner_thread)?))
                .and_then(|_| js.set(object, "currentThread", js.u32_value(current_thread)?));
            match built {
                Some(()) => object,
                None => failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                ),
            }
        }
    }
}

unsafe extern "C" fn desktop_lock_handoff(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, desktop_lock_handoff_inner)
}

/// Rewrites the held record to the successor while the lock stays held by this
/// environment. The slot stays locked across the rewrite so a concurrent export
/// cannot observe a half-updated claim.
fn desktop_lock_handoff_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(session_id) = lock_arg_text(js, argv, 0) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires a session id",
        );
    };
    let Some(host_id) = lock_arg_text(js, argv, 1) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires a host id",
        );
    };
    let Some(broker_instance) = lock_arg_text(js, argv, 2) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires a broker instance",
        );
    };
    let Some(generation) = argv.get(3).copied().and_then(|value| js.safe_u64(value)) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires a generation",
        );
    };
    let Some(lease_id) = lock_arg_text(js, argv, 4) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires a lease id",
        );
    };
    let Some(wall_now_ms) = argv.get(5).copied().and_then(|value| js.safe_u64(value)) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "desktopLockHandoff requires the caller wall clock",
        );
    };
    let identity = ownership_core::desktop_lock::LockIdentity {
        session_id,
        host_id,
        broker_instance,
        generation,
    };
    let mut slot = state
        .desktop_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let Some(lock) = slot.as_mut() else {
        let Some(object) = js.object() else {
            return failure(
                js,
                INVALID_ARGUMENT,
                "desktop lock result could not be built",
            );
        };
        let built = js
            .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
            .and_then(|_| js.set(object, "handedOff", js.bool_value(false)?))
            .and_then(|_| js.set_string(object, "reason", "not-held"));
        return match built {
            Some(()) => object,
            None => failure(
                js,
                INVALID_ARGUMENT,
                "desktop lock result could not be built",
            ),
        };
    };
    match ownership_core::desktop_lock::handoff(
        lock,
        identity,
        &lease_id,
        wall_now_ms,
        ownership_core::monotonic_millis(),
    ) {
        Ok(epoch) => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.set(object, "handedOff", js.bool_value(true)?))
                .and_then(|_| js.set(object, "epoch", js.i64_value(epoch as i64)?))
                .and_then(|_| {
                    holder_object(js, lock.record())
                        .and_then(|value| js.set(object, "holder", value))
                });
            match built {
                Some(()) => object,
                None => failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock result could not be built",
                ),
            }
        }
        Err(error) => lock_failure(js, error),
    }
}

unsafe extern "C" fn desktop_lock_identity(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, desktop_lock_identity_inner)
}

/// The login session and display this process drives. Compared against the
/// record of a held lease before a handoff moves it.
fn desktop_lock_identity_inner(js: &Js<'_>, _state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let display = lock_arg_text(js, argv, 0).unwrap_or_default();
    match ownership_core::desktop_lock::identity(&display) {
        Ok((login_session, current_display)) => {
            let Some(object) = js.object() else {
                return failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock identity could not be built",
                );
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.set_string(object, "loginSession", &login_session))
                .and_then(|_| js.set_string(object, "display", &current_display));
            match built {
                Some(()) => object,
                None => failure(
                    js,
                    INVALID_ARGUMENT,
                    "desktop lock identity could not be built",
                ),
            }
        }
        Err(error) => lock_failure(js, error),
    }
}

// ---------------------------------------------------------------------------
// Launch handoff and Unix hello confirmation
// ---------------------------------------------------------------------------

/// Builds the start result. Windows hands nothing back because the backend
/// created the channel names itself; Unix hands over the two broker descriptors,
/// which belong to the caller from this point on.
fn start_result(js: &Js<'_>, handoff: LaunchHandoff) -> NapiValue {
    match handoff {
        #[cfg(windows)]
        LaunchHandoff::InThread => result_ok(js),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        LaunchHandoff::Descriptors { control, data } => {
            let Some(object) = js.object() else {
                close_unpublished(control);
                close_unpublished(data);
                return failure(js, INVALID_ARGUMENT, "start result could not be built");
            };
            let built = js
                .set(object, "ok", js.bool_value(true).unwrap_or(ptr::null_mut()))
                .and_then(|_| js.u32_value(control as u32))
                .and_then(|value| js.set(object, "controlFd", value))
                .and_then(|_| js.u32_value(data as u32))
                .and_then(|value| js.set(object, "dataFd", value));
            if built.is_none() {
                close_unpublished(control);
                close_unpublished(data);
                return failure(js, INVALID_ARGUMENT, "start result could not be built");
            }
            object
        }
    }
}

/// Disposes of a launch handoff whose thread never started: both unpublished
/// descriptors close exactly once, in one place, so no arm of the launch
/// failure path can leak or double-close them.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn discard_failed_launch(handoff: LaunchHandoff) {
    // On unix the handoff is always the descriptor pair, so the destructure is
    // total: both unpublished descriptors close exactly once, in one place.
    let LaunchHandoff::Descriptors { control, data } = handoff;
    close_unpublished(control);
    close_unpublished(data);
}

// Test seam: forces the launch-thread spawn refusal so the disposal above is
// exercisable on demand.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
thread_local! {
    static FORCE_SPAWN_REFUSAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
fn spawn_refusal_forced() -> bool {
    FORCE_SPAWN_REFUSAL.with(|flag| flag.replace(false))
}

#[cfg(any(not(test), windows))]
fn spawn_refusal_forced() -> bool {
    false
}

/// The shared launch branch's spawn decision in one place: when the launch
/// thread cannot start, the never-published handoff is disposed exactly here â€”
/// neither the caller nor any other error arm owns that close. A started
/// thread returns the handoff for publication.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn finish_launch_spawn(
    handoff: LaunchHandoff,
    spawn: std::io::Result<()>,
) -> std::result::Result<LaunchHandoff, std::io::Error> {
    match spawn {
        Ok(()) => Ok(handoff),
        Err(error) => {
            discard_failed_launch(handoff);
            Err(error)
        }
    }
}

/// Closes a descriptor that was never published to JavaScript, so a failed
/// result cannot leak it. A published descriptor is never closed here.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn close_unpublished(fd: i32) {
    if fd >= 0 {
        // SAFETY: the descriptor was created for this call and never published.
        unsafe { libc::close(fd) };
    }
}

/// Records the hello the backend read first on the control socket. The same
/// `parse_worker_hello` and cleanup expectation run here, so the snapshot carries
/// the same handshake view as it does on Windows.
#[cfg(any(target_os = "linux", target_os = "macos"))]
unsafe extern "C" fn confirm_hello(env: NapiEnv, info: NapiCallbackInfo) -> NapiValue {
    guard(env, info, confirm_inner)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn confirm_inner(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> NapiValue {
    let Some(entry) = lookup_arg(js, state, argv) else {
        return failure(js, UNKNOWN_TOKEN, "unknown ownership token");
    };
    let Some(line_value) = argv.get(1).copied() else {
        return failure(js, INVALID_ARGUMENT, "a worker hello line is required");
    };
    let Some(line) = js.string_value(line_value, MAX_HANDSHAKE_BYTES) else {
        return failure(
            js,
            INVALID_ARGUMENT,
            "the worker hello line must be a bounded string",
        );
    };
    match runtime::confirm_hello(state, &entry, &line) {
        Ok(()) => result_ok(js),
        Err(error) => failure(js, error.code(), error.message()),
    }
}

// ---------------------------------------------------------------------------
// Snapshot and result helpers
// ---------------------------------------------------------------------------

fn snapshot_value(js: &Js<'_>, _state: &EnvState, entry: &Arc<Entry>) -> NapiValue {
    let (data, job) = entry.snapshot();
    let active = job.and_then(|job| job.active_processes().ok());
    snapshot_object(js, &data, active).unwrap_or_else(|| never(js))
}

fn resolve_snapshot(js: &Js<'_>, state: &EnvState, entry: &Arc<Entry>, deferred: NapiDeferred) {
    let value = snapshot_value(js, state, entry);
    if value.is_null() {
        return;
    }
    let _ = unsafe { (js.napi.resolve_deferred)(js.env, deferred, value) };
}

/// Settles every pending promise with the current snapshot. Called when the last
/// listener disappears, because no later JavaScript callback could settle them.
fn settle_pending_deferreds(js: &Js<'_>, state: &EnvState) {
    for entry in state.take_entries() {
        let deferred = entry.lock().deferred.take().map(|pending| pending.0);
        if let Some(deferred) = deferred {
            resolve_snapshot(js, state, &entry, deferred);
        }
    }
}

/// Settles a close promise once the entry can report an outcome.
///
/// A retained cleanup is a bounded, reportable outcome: the snapshot carries the
/// pending state, and a later close() can retry against the retained ownership.
fn resolve_settleable_deferred(js: &Js<'_>, state: &EnvState, token: u64) {
    let Some(entry) = state.lookup(token) else {
        return;
    };
    let deferred = {
        let mut entry_state = entry.lock();
        if entry_state.phase.is_terminal() || entry_state.phase == Phase::Closing {
            entry_state.deferred.take().map(|pending| pending.0)
        } else {
            None
        }
    };
    if let Some(deferred) = deferred {
        resolve_snapshot(js, state, &entry, deferred);
    }
}

fn lookup_arg(js: &Js<'_>, state: &EnvState, argv: &[NapiValue]) -> Option<Arc<Entry>> {
    let token = argv.first().copied().and_then(|value| {
        js.string_value(value, 32)
            .and_then(|text| u64::from_str_radix(&text, 16).ok())
    })?;
    state.lookup(token)
}

fn failure(js: &Js<'_>, code: &str, message: &str) -> NapiValue {
    match js.object().and_then(|object| {
        js.set(object, "ok", js.bool_value(false)?)?;
        js.set_string(object, "code", code)?;
        js.set_string(object, "message", message)?;
        Some(object)
    }) {
        Some(object) => object,
        None => never(js),
    }
}

fn result_ok(js: &Js<'_>) -> NapiValue {
    js.object()
        .and_then(|object| {
            js.set(object, "ok", js.bool_value(true)?)?;
            Some(object)
        })
        .unwrap_or_else(|| never(js))
}

fn never(js: &Js<'_>) -> NapiValue {
    js.null().unwrap_or(ptr::null_mut())
}

fn required_string(js: &Js<'_>, object: NapiValue, name: &str, max: usize) -> Result<String> {
    let value = js
        .get(object, name)
        .ok_or_else(|| invalid(format!("missing required string {name}")))?;
    js.string_value(value, max)
        .ok_or_else(|| invalid(format!("{name} must be a bounded string")))
}

fn invalid(message: impl Into<String>) -> CoreError {
    CoreError::new(INVALID_ARGUMENT, message)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    fn socketpair() -> (i32, i32) {
        let mut fds = [0i32; 2];
        let rc = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
        assert_eq!(rc, 0, "socketpair");
        (fds[0], fds[1])
    }

    fn is_open(fd: i32) -> bool {
        (unsafe { libc::fcntl(fd, libc::F_GETFD) }) != -1
    }

    #[test]
    fn a_refused_launch_thread_closes_both_unpublished_descriptors_exactly_once() {
        // Driven through the shared launch branch itself: the refusal reaches
        // finish_launch_spawn exactly as a real thread-create failure does. One end
        // of each pair is the handoff a refused spawn would have carried.
        // pair. After disposal both must be closed — never leaked, and the
        // surviving peer ends prove the closes were the handoff's own.
        let (control, control_peer) = socketpair();
        let (data, data_peer) = socketpair();
        let outcome = finish_launch_spawn(
            LaunchHandoff::Descriptors { control, data },
            Err(std::io::Error::other(
                "injected launch-thread spawn refusal",
            )),
        );
        assert!(outcome.is_err(), "a refused spawn never publishes");
        assert!(!is_open(control), "control descriptor leaked");
        assert!(!is_open(data), "data descriptor leaked");
        assert!(is_open(control_peer), "peer descriptor wrongly closed");
        assert!(is_open(data_peer), "peer descriptor wrongly closed");
        unsafe {
            libc::close(control_peer);
            libc::close(data_peer);
        }
    }

    #[test]
    fn a_started_launch_thread_returns_the_handoff_untouched() {
        // The other half of the branch: a successful spawn publishes â€” the
        // descriptors come back open and unowned by the branch.
        let (control, control_peer) = socketpair();
        let (data, data_peer) = socketpair();
        let outcome = finish_launch_spawn(LaunchHandoff::Descriptors { control, data }, Ok(()));
        assert!(outcome.is_ok(), "a started thread keeps its handoff");
        assert!(is_open(control), "a started handoff is never closed");
        assert!(is_open(data), "a started handoff is never closed");
        drop(outcome);
        unsafe {
            libc::close(control);
            libc::close(data);
            libc::close(control_peer);
            libc::close(data_peer);
        }
    }
}
