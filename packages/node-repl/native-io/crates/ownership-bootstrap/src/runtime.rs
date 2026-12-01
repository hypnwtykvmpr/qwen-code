//! Launch, monitor and reconcile threads.
//!
//! A launch thread performs the creation-time launch and the bounded handshake.
//! A monitor thread owns the worker handle afterwards and reacts to revoke,
//! worker exit and the close deadline. When containment cannot be observed, the
//! attempt *retains* every handle and reports pending, so a later reconcile
//! retries against the same ownership instead of claiming a cleanup it cannot
//! prove.
//!
//! No thread holds an ownership registry lock across a blocking call and no
//! thread waits for a JavaScript acknowledgement. Every thread receives a
//! native-user guard reserved by its creator before it starts.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ownership_core::error::{CoreError, Result, LAUNCH_FAILED};
use ownership_core::handshake::{
    parse_dev_child_launched, parse_worker_hello, HelloExpectation, MAX_HANDSHAKE_BYTES,
};
use ownership_core::{
    spawn_in_job, ChildProcess, CleanupReport, ControlEndpoints, Finalization, Job, JobEmptiness,
    LaunchRequest, PendingIo, Termination,
};

use crate::state::{Entry, EnvState, NativeUser, Phase, CLOSE_DEADLINE_MS, HANDSHAKE_DEADLINE_MS};
use crate::LaunchHandoff;

enum FinalizeOutcome {
    Finalized,
    Retained,
}

pub(crate) use crate::state::{has_listener, notify};

/// Windows launches inside the launch thread, so `startWorker` hands nothing
/// back: the backend already owns the named pipes it created.
pub(crate) fn prepare_launch(_entry: &Arc<Entry>) -> Result<LaunchHandoff> {
    Ok(LaunchHandoff::InThread)
}

/// Nothing has been launched yet when the launch thread cannot start, so the
/// entry returns to `claimed` exactly as before.
pub(crate) fn launch_thread_failed(entry: &Entry) {
    let mut state = entry.lock();
    state.phase = Phase::Claimed;
    state.transition = "launch-reserve-failed";
    drop(state);
    entry.bump();
}

pub(crate) fn cleanup_before_launch() -> CleanupReport {
    CleanupReport {
        termination: Termination::NotRequested,
        // No Job exists on this path, so no process could be contained in one.
        job_emptiness: JobEmptiness::Empty,
        pending_io: PendingIo::None,
        finalization: Finalization::Complete,
    }
}

pub(crate) fn mark_closed_before_launch(entry: &Entry) {
    let mut state = entry.lock();
    state.phase = Phase::Closed;
    state.cleanup = Some(cleanup_before_launch());
    state.transition = "closed-before-launch";
    drop(state);
    entry.bump();
}

pub(crate) fn mark_failed(entry: &Entry, error: CoreError) {
    let mut state = entry.lock();
    state.error = Some(error);
    state.cleanup = Some(CleanupReport {
        termination: Termination::NotRequested,
        job_emptiness: JobEmptiness::Unknown,
        pending_io: PendingIo::None,
        finalization: Finalization::Complete,
    });
    state.phase = Phase::Failed;
    state.transition = "launch-failed";
    drop(state);
    entry.bump();
}

pub(crate) fn run_launch(env: Arc<EnvState>, entry: Arc<Entry>, _user: NativeUser) {
    let _busy = entry.busy();
    let outcome = launch_worker(&env, &entry);
    env.release_launch();
    if let Err(error) = outcome {
        mark_failed(&entry, error);
    }
    notify(&env, entry.token);
}

fn launch_worker(env: &Arc<EnvState>, entry: &Arc<Entry>) -> Result<()> {
    if entry.revoked.load(Ordering::SeqCst) {
        mark_closed_before_launch(entry);
        return Ok(());
    }

    let job = Arc::new(Job::create()?);
    let (mut endpoints, inheritance) = ControlEndpoints::create()?;
    let values = inheritance.values();

    let mut args = entry.args.clone();
    push_flag(
        &mut args,
        "--ownership-hello-handle",
        &values.hello_write.to_string(),
    );
    push_flag(
        &mut args,
        "--ownership-control-handle",
        &values.control_read.to_string(),
    );
    push_flag(
        &mut args,
        "--ownership-broker-liveness-handle",
        &values.broker_liveness.to_string(),
    );
    push_flag(&mut args, "--ownership-host", &entry.owner.host_id);
    push_flag(
        &mut args,
        "--ownership-broker",
        &entry.owner.broker_instance,
    );
    push_flag(&mut args, "--ownership-session", &entry.owner.session_id);
    push_flag(
        &mut args,
        "--ownership-generation",
        &entry.owner.generation.to_string(),
    );
    push_flag(&mut args, "--ownership-incarnation", &entry.incarnation);
    push_flag(&mut args, "--ownership-epoch", &entry.epoch.to_string());

    let worker = match spawn_in_job(
        &job,
        LaunchRequest {
            executable: entry.executable.clone(),
            args,
            command_line: None,
            cwd: entry.cwd.clone(),
            environment: entry.environment.clone(),
            stdio: ownership_core::Stdio::Null,
            reference: None,
            inheritance: Some(inheritance),
            console_code_page: None,
        },
    ) {
        Ok(launched) => Arc::new(launched.process),
        Err(error) => {
            drop(job);
            return Err(error);
        }
    };

    {
        let mut state = entry.lock();
        state.job = Some(Arc::clone(&job));
        state.worker = Some(Arc::clone(&worker));
        state.transition = "worker-created";
    }
    entry.bump();
    notify(env, entry.token);

    let deadline = Instant::now() + Duration::from_millis(HANDSHAKE_DEADLINE_MS);
    loop {
        if entry.revoked.load(Ordering::SeqCst) {
            // A revoked launch that created a worker is a completed cleanup, not
            // a launch error: the snapshot keeps the revoked flag set and the
            // cleanup report carries the observed outcome.
            if let FinalizeOutcome::Retained =
                attempt_finalize(entry, job, worker, Some(endpoints), true, None)
            {
                entry.closing.store(false, Ordering::SeqCst);
            }
            return Ok(());
        }
        let slice = (Instant::now() + Duration::from_millis(50)).min(deadline);
        match endpoints.read_line(MAX_HANDSHAKE_BYTES, slice) {
            Ok(Some(line)) => {
                let expectation = HelloExpectation {
                    host_id: &entry.owner.host_id,
                    broker_instance: &entry.owner.broker_instance,
                    session_id: &entry.owner.session_id,
                    generation: entry.owner.generation,
                    worker_incarnation: &entry.incarnation,
                    incarnation_epoch: entry.epoch,
                };
                match parse_worker_hello(&line, &expectation) {
                    Ok(hello) => {
                        let mut state = entry.lock();
                        state.hello = Some(hello);
                        state.phase = Phase::Running;
                        state.transition = "worker-ready";
                        drop(state);
                        entry.bump();
                        notify(env, entry.token);
                        break;
                    }
                    Err(error) => {
                        if let FinalizeOutcome::Retained =
                            attempt_finalize(entry, job, worker, Some(endpoints), true, Some(error))
                        {
                            entry.closing.store(false, Ordering::SeqCst);
                        }
                        return Ok(());
                    }
                }
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let error = ownership_core::handshake::handshake_timeout();
                    if let FinalizeOutcome::Retained =
                        attempt_finalize(entry, job, worker, Some(endpoints), true, Some(error))
                    {
                        entry.closing.store(false, Ordering::SeqCst);
                    }
                    return Ok(());
                }
            }
            Err(error) => {
                if let FinalizeOutcome::Retained =
                    attempt_finalize(entry, job, worker, Some(endpoints), true, Some(error))
                {
                    entry.closing.store(false, Ordering::SeqCst);
                }
                return Ok(());
            }
        }
    }

    let job_for_monitor = Arc::clone(&job);
    let worker_for_monitor = Arc::clone(&worker);
    // Reserve the monitor's native-user guard before it can run, so cleanup can
    // never observe zero users between scheduling and the first instruction.
    let monitor_user = EnvState::user(Arc::clone(env));
    let spawn_result = thread::Builder::new()
        .name("node-repl-ownership-monitor".to_string())
        .spawn({
            let env = Arc::clone(env);
            let entry = Arc::clone(entry);
            move || {
                run_monitor(
                    env,
                    entry,
                    job_for_monitor,
                    worker_for_monitor,
                    Some(endpoints),
                    monitor_user,
                )
            }
        });
    if spawn_result.is_err() {
        // A worker that exists without a monitor must not stay alive. The launch
        // thread still owns every handle here, so it finalizes synchronously.
        let error = CoreError::new(
            LAUNCH_FAILED,
            "ownership monitor thread could not be started",
        );
        if let FinalizeOutcome::Retained =
            attempt_finalize(entry, job, worker, None, true, Some(error))
        {
            entry.closing.store(false, Ordering::SeqCst);
        }
    }
    Ok(())
}

fn run_monitor(
    env: Arc<EnvState>,
    entry: Arc<Entry>,
    job: Arc<Job>,
    worker: Arc<ChildProcess>,
    mut endpoints: Option<ControlEndpoints>,
    _user: NativeUser,
) {
    let _busy = entry.busy();
    let mut termination_requested = false;
    let mut deadline: Option<Instant> = None;

    loop {
        if !termination_requested && entry.revoked.load(Ordering::SeqCst) {
            termination_requested = true;
            let _ = job.terminate(0);
            deadline = Some(Instant::now() + Duration::from_millis(CLOSE_DEADLINE_MS));
            {
                let mut state = entry.lock();
                state.transition = "termination-requested";
            }
            entry.bump();
            notify(&env, entry.token);
        }

        if let Some(channel) = endpoints.as_mut() {
            if let Ok(Some(line)) = channel.read_line(MAX_HANDSHAKE_BYTES, Instant::now()) {
                if let Ok(report) = parse_dev_child_launched(&line) {
                    let mut state = entry.lock();
                    state.operation_child_pid = Some(report.pid);
                    state.transition = "operation-child-observed";
                    drop(state);
                    entry.bump();
                    notify(&env, entry.token);
                }
            }
        }

        if worker.has_exited() {
            break;
        }
        if deadline.is_some_and(|value| Instant::now() >= value) {
            break;
        }
        let _ = worker.wait(25);
    }

    if let FinalizeOutcome::Retained =
        attempt_finalize(&entry, job, worker, endpoints, termination_requested, None)
    {
        entry.closing.store(false, Ordering::SeqCst);
    }
    notify(&env, entry.token);
}

/// Retries cleanup against the resources a previous attempt retained.
pub(crate) fn run_reconcile(env: Arc<EnvState>, entry: Arc<Entry>, _user: NativeUser) {
    let _busy = entry.busy();
    let retained = {
        let mut state = entry.lock();
        (
            state.job.take(),
            state.worker.take(),
            state.endpoints.take(),
        )
    };
    match (retained.0, retained.1) {
        (Some(job), Some(worker)) => {
            if let FinalizeOutcome::Retained =
                attempt_finalize(&entry, job, worker, retained.2, true, None)
            {
                entry.closing.store(false, Ordering::SeqCst);
            }
        }
        _ => {
            let mut state = entry.lock();
            if state.phase == Phase::Closing {
                state.phase = Phase::Closed;
                state.transition = "closed";
            }
            drop(state);
            entry.bump();
        }
    }
    notify(&env, entry.token);
}

/// Terminates if requested, observes the separate completion facts, then either
/// releases every handle or retains them and reports pending.
fn attempt_finalize(
    entry: &Arc<Entry>,
    job: Arc<Job>,
    worker: Arc<ChildProcess>,
    endpoints: Option<ControlEndpoints>,
    termination_requested: bool,
    error: Option<CoreError>,
) -> FinalizeOutcome {
    if termination_requested {
        let _ = job.terminate(0);
    }
    let emptiness = observe_emptiness(&job);
    let exited = worker.has_exited();

    if emptiness != JobEmptiness::Empty {
        // Containment is not observed. Keep the Job, the process handle and the
        // control channel, and report pending instead of a cleanup we cannot
        // prove. A later reconcile retries against these exact resources.
        let cleanup = CleanupReport {
            termination: termination_label(termination_requested, exited),
            job_emptiness: emptiness,
            pending_io: if endpoints.is_some() {
                PendingIo::Pending
            } else {
                PendingIo::None
            },
            finalization: Finalization::Pending,
        };
        let mut state = entry.lock();
        state.job = Some(job);
        state.worker = Some(worker);
        if endpoints.is_some() {
            state.endpoints = endpoints;
        }
        state.cleanup = Some(cleanup);
        if state.error.is_none() {
            state.error = error;
        }
        state.phase = Phase::Closing;
        state.transition = "cleanup-pending";
        drop(state);
        entry.bump();
        return FinalizeOutcome::Retained;
    }

    {
        let mut state = entry.lock();
        state.job = None;
        state.worker = None;
        state.endpoints = None;
    }
    drop(worker);
    drop(job);
    if let Some(endpoints) = endpoints {
        drop(endpoints);
    }

    let cleanup = CleanupReport {
        termination: termination_label(termination_requested, exited),
        job_emptiness: emptiness,
        pending_io: PendingIo::None,
        finalization: Finalization::Complete,
    };

    let mut state = entry.lock();
    state.cleanup = Some(cleanup);
    if state.error.is_none() {
        state.error = error;
    }
    state.phase = if state.error.is_some() {
        Phase::Failed
    } else {
        Phase::Closed
    };
    state.transition = if state.phase == Phase::Failed {
        "launch-failed"
    } else if termination_requested {
        "terminated"
    } else {
        "closed"
    };
    drop(state);
    entry.bump();
    FinalizeOutcome::Finalized
}

fn termination_label(requested: bool, exited: bool) -> Termination {
    if !requested {
        Termination::NotRequested
    } else if exited {
        Termination::Observed
    } else {
        Termination::Requested
    }
}

/// A bounded emptiness observation. `TerminateJobObject` returning success is not
/// proof; the active-process count is.
fn observe_emptiness(job: &Job) -> JobEmptiness {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match job.active_processes() {
            Ok(0) => return JobEmptiness::Empty,
            Ok(_) => {}
            Err(_) => return JobEmptiness::Unknown,
        }
        if Instant::now() >= deadline {
            return JobEmptiness::Active;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn push_flag(args: &mut Vec<std::ffi::OsString>, name: &str, value: &str) {
    args.push(name.into());
    args.push(value.into());
}
