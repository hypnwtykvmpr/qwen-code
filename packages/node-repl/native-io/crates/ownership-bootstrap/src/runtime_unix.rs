// SPDX-License-Identifier: Apache-2.0

//! Unix launch, confirmation and monitor threads.
//!
//! The broker descriptors are created and the child is launched on the
//! JavaScript thread, because `startWorker` must hand the two socket numbers
//! back to the caller. This module owns everything after that: the bounded wait
//! for `confirmHello`, the monitor that reacts to revoke and worker exit, and
//! the finalize that reports exactly the cleanup the host can prove.
//!
//! There is no Job on this platform. When the host delegates a writable cgroup
//! v2 subtree, the worker is placed into a fresh child cgroup before it runs and
//! the finalize reports that child's emptiness. Without a placement the report
//! stays `jobEmptiness: unknown` and the certainty stays `uncertain`.

use std::os::fd::{AsFd, BorrowedFd, IntoRawFd};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ownership_core::error::{
    CoreError, Result, ALREADY_STARTED, HANDSHAKE_MISMATCH, INVALID_ARGUMENT, LAUNCH_FAILED,
    REVOKED,
};
use ownership_core::handshake::{parse_worker_hello, HelloExpectation};
use ownership_core::worker_transport::{
    anonymous_pipe, create_pair, deadline_after, discover_scope, end_recorded_group, launch,
    launch_atomic, monotonic_millis, read_once, request_group_termination, AnonymousPipe,
    CgroupScope, ChildHandle, Control, ExitFact, GroupIdentity, LaunchSpec, Launched, ObserveError,
    Observed, ReadOutcome, RecordedGroup, Stdio, CONTROL_SLOT, DATA_SLOT, LIFELINE_SLOT,
};
use ownership_core::{
    CleanupReport, Environment, Finalization, JobEmptiness, PendingIo, Termination,
};

use crate::state::{
    Entry, EnvState, GroupLedger, NativeUser, Phase, UnixWorker, CLOSE_DEADLINE_MS,
    HANDSHAKE_DEADLINE_MS,
};
use crate::{ClaimTransport, LaunchHandoff};

pub(crate) use crate::state::{has_listener, notify};

/// Poll interval for the confirmation wait and the monitor loop.
const POLL: Duration = Duration::from_millis(10);
/// How long a closed worker may take to settle its operations and exit on its
/// own before its group is terminated.
const CLOSE_GRACE_MS: u64 = 3_000;
/// The descriptor a process-group worker writes its group ledger to.
const LEDGER_SLOT: i32 = 6;
/// How long the survivor waits for each recorded group to empty after it
/// signalled it.
const RECORDED_GROUP_MS: u64 = 2_000;

/// The only two `--outer-scope` words the worker parses. A missing or unknown
/// value is the process-group floor, so no other value is ever written here.
const OUTER_SCOPE_CGROUP: &str = "cgroup";
const OUTER_SCOPE_PROCESS_GROUP: &str = "process-group";

/// The scope a worker must declare for the placement it was given.
fn placement_scope(placed: bool) -> &'static str {
    if placed {
        OUTER_SCOPE_CGROUP
    } else {
        OUTER_SCOPE_PROCESS_GROUP
    }
}

/// Whether the worker process has been observed to exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExitState {
    Alive,
    Exited,
}

/// Creates the socketpairs, launches the worker and transfers the two broker
/// descriptors to the caller.
///
/// This runs on the JavaScript thread so that a failed launch transfers nothing
/// and a successful one has exactly the two descriptor numbers the contract
/// promises. The worker ends are inherited through the fixed transport slots and
/// are closed in this process when the launch returns; the lifeline write end
/// stays here and is closed exactly once at finalize.
pub(crate) fn prepare_launch(entry: &Arc<Entry>) -> Result<LaunchHandoff> {
    if entry.revoked.load(Ordering::SeqCst) {
        return Err(CoreError::new(
            REVOKED,
            "the claim was revoked before the worker was launched",
        ));
    }
    if entry.transport != ClaimTransport::Socketpair {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "unsupported worker transport",
        ));
    }

    let pair = create_pair().map_err(|error| {
        CoreError::new(
            LAUNCH_FAILED,
            format!("the worker transport could not be created: {error}"),
        )
    })?;
    let null = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")
        .map_err(|error| {
            CoreError::new(
                LAUNCH_FAILED,
                format!("/dev/null could not be opened: {error}"),
            )
        })?;

    let mut args = entry.args.clone();
    push_flag(&mut args, "--ipc-control-fd", "3");
    push_flag(&mut args, "--ipc-data-fd", "4");
    push_flag(&mut args, "--ipc-lifeline-fd", "5");
    if let Some(nonce) = entry.nonce.as_deref() {
        push_flag(&mut args, "--ipc-nonce", nonce);
    }
    push_flag(&mut args, "--host-id", &entry.owner.host_id);
    push_flag(&mut args, "--broker-instance", &entry.owner.broker_instance);
    push_flag(&mut args, "--session-id", &entry.owner.session_id);
    push_flag(
        &mut args,
        "--generation",
        &entry.owner.generation.to_string(),
    );
    push_flag(&mut args, "--worker-incarnation", &entry.incarnation);
    push_flag(&mut args, "--incarnation-epoch", &entry.epoch.to_string());

    let environment = entry.environment.clone();
    let cwd = entry.cwd.as_deref();
    // Atomic placement runs first. A delegated host can still refuse it (no
    // clone3, no writable child), and a refusal must degrade to the
    // process-group floor instead of failing the launch. The worker learns which
    // placement it got from `--outer-scope`, so its hello cannot claim the other.
    let placement = place_atomically(
        &entry.executable,
        &args,
        &environment,
        cwd,
        null.as_fd(),
        [
            pair.control.worker.as_fd(),
            pair.data.worker.as_fd(),
            pair.lifeline.worker.as_fd(),
        ],
    );
    let (launched, broker, container, ledger) = match placement {
        // The placed container holds every descendant, so it needs no ledger.
        Some((launched, child)) => (launched, pair.into_broker(), Some(child), None),
        None => {
            // On the process-group floor an operation leads its own group, which
            // the worker's group does not contain. The worker records each group
            // it launches in this ledger so that this process, which outlives a
            // killed worker, can end them.
            let ledger = anonymous_pipe()
                .and_then(AnonymousPipe::child_writes)
                .map_err(|error| {
                    CoreError::new(
                        LAUNCH_FAILED,
                        format!("the group ledger could not be created: {error}"),
                    )
                })?;
            let ledger_slot = LEDGER_SLOT.to_string();
            let mut floor_args = args;
            push_flag(&mut floor_args, "--outer-scope", placement_scope(false));
            push_flag(&mut floor_args, "--ipc-groups-fd", &ledger_slot);
            let ledger_controls = [Control {
                descriptor: ledger.write.as_fd(),
                target: LEDGER_SLOT,
            }];
            let spec = LaunchSpec {
                program: &entry.executable,
                args: &floor_args,
                environment: &environment,
                cwd,
                stdio: Stdio {
                    stdin: null.as_fd(),
                    stdout: null.as_fd(),
                    stderr: null.as_fd(),
                },
                controls: &ledger_controls,
                new_process_group: true,
                transport: Some(pair),
            };
            let mut launched: Launched = launch(spec).map_err(|error| {
                CoreError::new(
                    LAUNCH_FAILED,
                    format!("the worker could not be launched: {error}"),
                )
            })?;
            let Some(broker) = launched.transport.take() else {
                // The launch succeeded but returned no broker ends, so the child
                // exists and must not be orphaned: terminate it, reap it, then
                // report.
                let mut handle = ChildHandle::from_launched(launched);
                let _ = request_group_termination(&handle);
                if let Ok(deadline) = deadline_after(1_000) {
                    let _ = handle.observe(deadline);
                }
                return Err(CoreError::new(
                    LAUNCH_FAILED,
                    "the launch returned no broker transport",
                ));
            };
            // Only the worker keeps a write end, so its death ends the ledger.
            let AnonymousPipe { read, write } = ledger;
            drop(write);
            (launched, broker, None, Some(read))
        }
    };

    let worker = Arc::new(UnixWorker::new(
        launched.pid as u32,
        ChildHandle::from_launched(launched),
        ledger,
    ));
    let control = broker.control.into_raw_fd();
    let data = broker.data.into_raw_fd();
    {
        let mut state = entry.lock();
        state.worker = Some(worker);
        state.container = container;
        state.lifeline = Some(broker.lifeline);
        state.transition = "worker-created";
    }
    entry.bump();
    Ok(LaunchHandoff::Descriptors { control, data })
}

/// Places the worker atomically into a fresh child of the delegated cgroup and
/// launches it with the three worker transport ends at slots 3, 4 and 5. Returns
/// `None` when the host is not delegated or the placement was refused, after
/// removing the child it created so the fallback leaves no directory behind.
fn place_atomically(
    program: &std::path::Path,
    args: &[std::ffi::OsString],
    environment: &Environment,
    cwd: Option<&std::path::Path>,
    null: BorrowedFd<'_>,
    worker_ends: [BorrowedFd<'_>; 3],
) -> Option<(Launched, CgroupScope)> {
    let base = discover_scope().ok().flatten()?;
    let child = base.create_child().ok()?;
    let mut placed_args = args.to_vec();
    push_flag(&mut placed_args, "--outer-scope", OUTER_SCOPE_CGROUP);
    let controls = [
        Control {
            descriptor: worker_ends[0],
            target: CONTROL_SLOT,
        },
        Control {
            descriptor: worker_ends[1],
            target: DATA_SLOT,
        },
        Control {
            descriptor: worker_ends[2],
            target: LIFELINE_SLOT,
        },
    ];
    let spec = LaunchSpec {
        program,
        args: &placed_args,
        environment,
        cwd,
        stdio: Stdio {
            stdin: null,
            stdout: null,
            stderr: null,
        },
        controls: &controls,
        new_process_group: true,
        transport: None,
    };
    match launch_atomic(&spec, &child) {
        Ok(launched) => Some((launched, child)),
        Err(_) => {
            // `launch_atomic` reports an error only when no child survives, so
            // the directory it created can be removed before the fallback.
            let _ = child.remove();
            None
        }
    }
}

/// Waits for the JavaScript-confirmed hello, then monitors the worker.
pub(crate) fn run_launch(env: Arc<EnvState>, entry: Arc<Entry>, _user: NativeUser) {
    let _busy = entry.busy();
    notify(&env, entry.token);
    let deadline = Instant::now() + Duration::from_millis(HANDSHAKE_DEADLINE_MS);
    loop {
        // A revoke or a close before the hello still owns a live worker: the
        // monitor terminates its group and finalizes once the exit is observed,
        // as the Windows finalize terminates the Job.
        if entry.revoked.load(Ordering::SeqCst) || entry.closing.load(Ordering::SeqCst) {
            break;
        }
        if entry.lock().hello.is_some() {
            break;
        }
        if exit_state(&entry) == ExitState::Exited {
            mark_failure(
                &entry,
                CoreError::new(LAUNCH_FAILED, "the worker exited before the handshake"),
            );
            let _ = attempt_finalize(&entry, false);
            env.release_launch();
            notify(&env, entry.token);
            return;
        }
        if Instant::now() >= deadline {
            // A worker that never confirmed is still a live worker: the monitor
            // terminates it and finalizes once its exit is observed, so a timed
            // out launch leaves nothing running.
            mark_failure(&entry, ownership_core::handshake::handshake_timeout());
            env.release_launch();
            notify(&env, entry.token);
            run_monitor(env, Arc::clone(&entry), true);
            return;
        }
        thread::sleep(POLL);
    }
    // The launch phase is over: its slot is returned, as the Windows launch
    // returns it once `launch_worker` does, and the monitor owns the worker.
    env.release_launch();
    run_monitor(env, Arc::clone(&entry), false);
}

/// Records the validated hello the JavaScript side received first.
pub(crate) fn confirm_hello(env: &EnvState, entry: &Entry, line: &str) -> Result<()> {
    let expectation = HelloExpectation {
        host_id: &entry.owner.host_id,
        broker_instance: &entry.owner.broker_instance,
        session_id: &entry.owner.session_id,
        generation: entry.owner.generation,
        worker_incarnation: &entry.incarnation,
        incarnation_epoch: entry.epoch,
    };
    let hello = parse_worker_hello(line, &expectation)?;
    {
        let mut state = entry.lock();
        match state.phase {
            Phase::Launching => {}
            Phase::Running => {
                return Err(CoreError::new(
                    ALREADY_STARTED,
                    "the worker hello was already confirmed",
                ))
            }
            _ => return Err(CoreError::new(REVOKED, "the claim is no longer launching")),
        }
        // The declared scope must be the placement this launch actually gave the
        // worker. A mismatch is never confirmed: confirming it would publish a
        // cleanup promise the launcher did not make.
        let expected = placement_scope(state.container.is_some());
        if hello.cleanup_scope != expected {
            return Err(CoreError::new(
                HANDSHAKE_MISMATCH,
                format!(
                    "worker reported cleanup scope `{}` but the launcher placed it as `{expected}`",
                    hello.cleanup_scope
                ),
            ));
        }
        state.hello = Some(hello);
        state.phase = Phase::Running;
        state.transition = "worker-ready";
    }
    entry.bump();
    notify(env, entry.token);
    Ok(())
}

/// A launch thread that could not be started must not orphan the worker that
/// the caller has already launched.
pub(crate) fn launch_thread_failed(entry: &Entry) {
    request_termination(entry);
    let _ = attempt_finalize(entry, true);
}

/// Retries a finalize that previously could not prove anything.
pub(crate) fn run_reconcile(env: Arc<EnvState>, entry: Arc<Entry>, _user: NativeUser) {
    let _busy = entry.busy();
    request_termination(&entry);
    let _ = attempt_finalize(&entry, true);
    notify(&env, entry.token);
}

pub(crate) fn cleanup_before_launch() -> CleanupReport {
    CleanupReport {
        termination: Termination::NotRequested,
        // No worker was ever created on this path, so there is nothing to contain.
        job_emptiness: JobEmptiness::Empty,
        pending_io: PendingIo::None,
        finalization: Finalization::Complete,
    }
}

fn run_monitor(env: Arc<EnvState>, entry: Arc<Entry>, terminate_now: bool) {
    let _busy = entry.busy();
    let mut termination_requested = false;
    let mut deadline: Option<Instant> = None;
    let mut grace: Option<Instant> = None;
    loop {
        // A revoke and a close both end the worker, as the Windows monitor does
        // for a revoke (runtime.rs `run_monitor`).
        // A close first lets the worker see its connections close and settle its
        // operations; a revoke without a close ends it at once.
        let closing = entry.closing.load(Ordering::SeqCst);
        let revoked = entry.revoked.load(Ordering::SeqCst);
        if closing && grace.is_none() {
            grace = Some(Instant::now() + Duration::from_millis(CLOSE_GRACE_MS));
        }
        let grace_over = grace.is_some_and(|limit| Instant::now() >= limit);
        let ending = terminate_now || (revoked && !closing) || grace_over;
        if ending && !termination_requested {
            termination_requested = true;
            request_termination(&entry);
            deadline = Some(Instant::now() + Duration::from_millis(CLOSE_DEADLINE_MS));
            notify(&env, entry.token);
        }
        drain_ledger(&entry);
        if exit_state(&entry) == ExitState::Exited {
            let _ = attempt_finalize(&entry, termination_requested);
            notify(&env, entry.token);
            return;
        }
        if deadline.is_some_and(|limit| Instant::now() >= limit) {
            let _ = attempt_finalize(&entry, termination_requested);
            notify(&env, entry.token);
            return;
        }
        thread::sleep(POLL);
    }
}

/// Terminates the worker's own process group. A refusal or error is not treated
/// as termination: the cleanup report says so.
fn request_termination(entry: &Entry) {
    let worker = entry.lock().worker.clone();
    if let Some(worker) = worker {
        let handle = worker
            .handle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let _ = request_group_termination(&handle);
    }
}

fn exit_state(entry: &Entry) -> ExitState {
    let worker = entry.lock().worker.clone();
    let Some(worker) = worker else {
        return ExitState::Exited;
    };
    let Ok(now) = monotonic_millis() else {
        return ExitState::Alive;
    };
    let mut handle = worker
        .handle
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    match handle.observe(now) {
        Ok(Observed::Exited(fact)) => {
            *worker
                .exit
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) = Some(fact);
            ExitState::Exited
        }
        Ok(Observed::ReapedElsewhere) => ExitState::Exited,
        // An earlier observation already reaped the worker here; asking again
        // must not turn that exit back into a live worker.
        Err(ObserveError::AlreadyReaped) => ExitState::Exited,
        Ok(Observed::Pending) => ExitState::Alive,
        // Any other observation error is not an exit; the caller retries with a
        // deadline.
        Err(_) => ExitState::Alive,
    }
}

/// Finalizes when the worker has exited, and otherwise reports pending without
/// releasing anything. Returns true only when the entry reached a terminal phase.
fn attempt_finalize(entry: &Entry, termination_requested: bool) -> bool {
    if exit_state(entry) != ExitState::Exited {
        let mut state = entry.lock();
        state.cleanup = Some(CleanupReport {
            termination: termination_label(termination_requested, false),
            job_emptiness: JobEmptiness::Unknown,
            pending_io: PendingIo::None,
            finalization: Finalization::Pending,
        });
        state.phase = Phase::Closing;
        state.transition = "cleanup-pending";
        drop(state);
        entry.bump();
        return false;
    }

    // The container observation reads the filesystem, so it runs outside the
    // entry lock; only the scope that still needs a retry goes back in.
    let container = entry.lock().container.take();
    let placed = container.is_some();
    let (mut job_emptiness, retained) = observe_container(container);
    if !placed {
        job_emptiness = worker_group_emptiness(entry);
    }

    let mut state = entry.lock();
    state.worker = None;
    state.container = retained;
    // Closing the broker's lifeline write end is the worker's liveness signal.
    // It is closed exactly once, here.
    state.lifeline = None;
    state.cleanup = Some(CleanupReport {
        termination: termination_label(termination_requested, true),
        // A placed container reports what it observed. Without one, the
        // worker's own group must be observed empty and every operation group
        // it recorded must have been ended and observed empty here; a worker
        // without a ledger may report `Empty` only after a clean exit (code 0),
        // which it makes only once every operation it launched settled.
        job_emptiness,
        pending_io: PendingIo::None,
        finalization: Finalization::Complete,
    });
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
    true
}

/// The worker's process-group scope after its exit. Every operation group the
/// worker recorded is ended first, whatever the exit: a killed or revoked
/// worker must leave no operation running. The scope is `Empty` only when each
/// recorded group was observed empty and the worker's own group then is too; a
/// worker launched without a ledger must also have exited cleanly (code 0).
fn worker_group_emptiness(entry: &Entry) -> JobEmptiness {
    let Some(worker) = entry.lock().worker.clone() else {
        return JobEmptiness::Unknown;
    };
    let recorded = match read_ledger(&worker) {
        Some(groups) => end_recorded_groups(&groups),
        None => matches!(
            *worker
                .exit
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
            Some(ExitFact::Exited { code: 0 })
        ),
    };
    if !recorded {
        return JobEmptiness::Unknown;
    }
    let handle = worker
        .handle
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    handle.process_group_emptiness()
}

/// Ends every recorded group, each under its own identity check, and reports
/// whether all of them were observed empty. No group is skipped because an
/// earlier one stayed populated.
fn end_recorded_groups(groups: &[GroupIdentity]) -> bool {
    let Ok(deadline) = deadline_after(RECORDED_GROUP_MS) else {
        return false;
    };
    groups.iter().fold(true, |all_empty, identity| {
        let outcome = end_recorded_group(*identity, deadline);
        all_empty && outcome == RecordedGroup::Empty
    })
}

/// Reads what the worker has written to its group ledger so far, without
/// blocking, so records do not wait in the pipe until the worker dies.
fn drain_ledger(entry: &Entry) {
    let worker = entry.lock().worker.clone();
    if let Some(worker) = worker {
        let _ = read_ledger(&worker);
    }
}

/// Drains the ledger pipe until it would block or has ended and returns every
/// group recorded so far, or `None` for a worker launched without a ledger. The
/// worker writes each record before it continues, so once its exit is observed
/// every record is already in the pipe.
fn read_ledger(worker: &UnixWorker) -> Option<Vec<GroupIdentity>> {
    let mut guard = worker
        .ledger
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let ledger = guard.as_mut()?;
    absorb_ledger(ledger);
    Some(ledger.groups.clone())
}

/// Reads the ledger pipe until it would block or has ended, adding each newly
/// completed record once. A partial last line waits for the rest.
fn absorb_ledger(ledger: &mut GroupLedger) {
    let mut buffer = [0u8; 4096];
    loop {
        match read_once(ledger.reader.as_fd(), &mut buffer) {
            Ok(ReadOutcome::Data(0)) | Ok(ReadOutcome::Closed) => break,
            Ok(ReadOutcome::Data(count)) => ledger.pending.extend_from_slice(&buffer[..count]),
            Ok(ReadOutcome::Interrupted) => continue,
            Ok(ReadOutcome::WouldBlock) | Err(_) => break,
        }
    }
    while let Some(end) = ledger.pending.iter().position(|byte| *byte == b'\n') {
        let line: Vec<u8> = ledger.pending.drain(..=end).collect();
        if let Some(identity) = parse_ledger_line(&line[..end]) {
            if !ledger.groups.contains(&identity) {
                ledger.groups.push(identity);
            }
        }
    }
}

/// One ledger record: `group <leader pid> <leader start time>`.
fn parse_ledger_line(line: &[u8]) -> Option<GroupIdentity> {
    let text = std::str::from_utf8(line).ok()?;
    let mut words = text.split(' ');
    if words.next()? != "group" {
        return None;
    }
    let leader = words.next()?.parse().ok()?;
    let started = words.next()?.parse().ok()?;
    if words.next().is_some() {
        return None;
    }
    Some(GroupIdentity { leader, started })
}

/// Reports what the placed container proves. An unreadable or still-populated
/// container stays recorded so a later reconcile can retry; the scope is cleared
/// only after it was proved empty and removed.
fn observe_container(container: Option<CgroupScope>) -> (JobEmptiness, Option<CgroupScope>) {
    let Some(scope) = container else {
        return (JobEmptiness::Unknown, None);
    };
    match scope.emptiness() {
        Ok(JobEmptiness::Empty) => match scope.remove() {
            Ok(()) => (JobEmptiness::Empty, None),
            Err(_) => (JobEmptiness::Empty, Some(scope)),
        },
        Ok(observed) => (observed, Some(scope)),
        Err(_) => (JobEmptiness::Unknown, Some(scope)),
    }
}

fn mark_failure(entry: &Entry, error: CoreError) {
    let mut state = entry.lock();
    if state.error.is_none() {
        state.error = Some(error);
    }
    drop(state);
    entry.bump();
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

fn push_flag(args: &mut Vec<std::ffi::OsString>, name: &str, value: &str) {
    args.push(name.into());
    args.push(value.into());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_never_requested_termination_is_not_observed() {
        assert_eq!(termination_label(false, true), Termination::NotRequested);
        assert_eq!(termination_label(true, true), Termination::Observed);
        assert_eq!(termination_label(true, false), Termination::Requested);
    }

    #[test]
    fn a_launch_that_never_happened_is_complete_and_empty() {
        let cleanup = cleanup_before_launch();
        assert_eq!(cleanup.job_emptiness, JobEmptiness::Empty);
        assert_eq!(cleanup.finalization, Finalization::Complete);
        assert_eq!(
            cleanup.certainty(),
            ownership_core::Certainty::Proved,
            "no worker was created, so there is nothing left to contain"
        );
    }

    #[test]
    fn a_reaped_worker_is_still_uncertain_without_a_job() {
        let cleanup = CleanupReport {
            termination: Termination::Observed,
            job_emptiness: JobEmptiness::Unknown,
            pending_io: PendingIo::None,
            finalization: Finalization::Complete,
        };
        assert_eq!(
            cleanup.certainty(),
            ownership_core::Certainty::Uncertain,
            "a process group is not proof of emptiness"
        );
    }

    #[test]
    fn an_unplaced_launch_never_claims_container_emptiness() {
        let (emptiness, retained) = observe_container(None);
        assert_eq!(emptiness, JobEmptiness::Unknown);
        assert!(
            retained.is_none(),
            "there is no container to retry without a placement"
        );
    }

    #[test]
    fn a_ledger_record_is_exactly_group_leader_and_start_time() {
        assert_eq!(
            parse_ledger_line(b"group 4242 1700000000123456"),
            Some(GroupIdentity {
                leader: 4242,
                started: 1_700_000_000_123_456
            })
        );
        for malformed in [
            &b"group 4242"[..],
            b"group 4242 1 extra",
            b"groups 4242 1",
            b"group -x 1",
            b"",
        ] {
            assert_eq!(parse_ledger_line(malformed), None);
        }
    }

    #[test]
    fn a_ledger_yields_each_recorded_group_once_across_partial_writes() {
        use std::io::Write;
        let pipe = anonymous_pipe().expect("pipe");
        let mut writer = std::fs::File::from(pipe.write);
        let mut ledger = GroupLedger {
            reader: pipe.read,
            pending: Vec::new(),
            groups: Vec::new(),
        };
        writer
            .write_all(b"group 10 1\ngroup 11 2\ngro")
            .expect("write");
        absorb_ledger(&mut ledger);
        assert_eq!(ledger.groups.len(), 2, "the partial record waits");
        writer.write_all(b"up 12 3\ngroup 10 1\n").expect("write");
        drop(writer);
        absorb_ledger(&mut ledger);
        assert_eq!(
            ledger.groups,
            vec![
                GroupIdentity {
                    leader: 10,
                    started: 1
                },
                GroupIdentity {
                    leader: 11,
                    started: 2
                },
                GroupIdentity {
                    leader: 12,
                    started: 3
                },
            ],
            "a repeated record is kept once"
        );
    }

    #[test]
    fn the_declared_scope_is_the_exact_word_the_worker_parses() {
        assert_eq!(placement_scope(true), "cgroup");
        assert_eq!(placement_scope(false), "process-group");
    }

    // Native qualification tests. They compile only under the
    // delegated-cgroup-tests feature and fail, never skip, when the host is not
    // a delegated cgroup v2 host with a writable child.
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        feature = "delegated-cgroup-tests"
    ))]
    mod native {
        use super::*;
        use ownership_core::worker_transport::{recv_once, RecvOutcome};
        use std::ffi::OsString;
        use std::fs::OpenOptions;
        use std::path::Path;

        fn base_scope() -> CgroupScope {
            match discover_scope() {
                Ok(Some(scope)) => scope,
                Ok(None) => panic!("delegation probe found no writable delegated cgroup v2 scope"),
                Err(error) => panic!("delegation probe failed: {error}"),
            }
        }

        fn null() -> std::fs::File {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/null")
                .expect("/dev/null")
        }

        #[test]
        fn an_empty_child_is_reported_empty_and_removed() {
            let child = base_scope().create_child().expect("child");
            let directory = child.dir().to_path_buf();
            let (emptiness, retained) = observe_container(Some(child));
            assert_eq!(emptiness, JobEmptiness::Empty);
            assert!(retained.is_none(), "an empty child needs no retry");
            assert!(!directory.exists(), "the child directory must be gone");
        }

        #[test]
        fn a_populated_child_stays_active_and_retained() {
            let child = base_scope().create_child().expect("child");
            let null = null();
            let environment = Environment::Inherited;
            let args = [OsString::from("-c"), OsString::from("exec sleep 30")];
            let no_controls: [Control<'_>; 0] = [];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: Stdio {
                    stdin: null.as_fd(),
                    stdout: null.as_fd(),
                    stderr: null.as_fd(),
                },
                controls: &no_controls,
                new_process_group: true,
                transport: None,
            };
            let launched = launch_atomic(&spec, &child).expect("launch");
            let (emptiness, retained) = observe_container(Some(child));
            assert_eq!(emptiness, JobEmptiness::Active);
            let retained = retained.expect("a populated child stays recorded");
            assert!(
                retained.remove().is_err(),
                "a populated cgroup cannot be removed"
            );
            retained.kill().expect("cgroup kill");
            let mut handle = ChildHandle::from_launched(launched);
            let _ = handle.observe(deadline_after(5_000).expect("deadline"));
            let deadline = deadline_after(5_000).expect("deadline");
            loop {
                if retained.remove().is_ok() {
                    break;
                }
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the killed child never emptied"
                );
                thread::sleep(POLL);
            }
        }

        #[test]
        fn the_atomic_path_delivers_the_worker_control_end_at_slot_three() {
            let child = base_scope().create_child().expect("child");
            let pair = create_pair().expect("pair");
            let null = null();
            let environment = Environment::Inherited;
            let args = [
                OsString::from("-c"),
                OsString::from("exec printf hello >&3"),
            ];
            let controls = [
                Control {
                    descriptor: pair.control.worker.as_fd(),
                    target: CONTROL_SLOT,
                },
                Control {
                    descriptor: pair.data.worker.as_fd(),
                    target: DATA_SLOT,
                },
                Control {
                    descriptor: pair.lifeline.worker.as_fd(),
                    target: LIFELINE_SLOT,
                },
            ];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: Stdio {
                    stdin: null.as_fd(),
                    stdout: null.as_fd(),
                    stderr: null.as_fd(),
                },
                controls: &controls,
                new_process_group: true,
                transport: None,
            };
            let launched = launch_atomic(&spec, &child).expect("launch");
            let broker = pair.into_broker();
            let mut buffer = [0u8; 5];
            let mut received = 0;
            let deadline = deadline_after(5_000).expect("deadline");
            while received < buffer.len() {
                match recv_once(broker.control.as_fd(), &mut buffer[received..]).expect("recv") {
                    RecvOutcome::Data(count) => received += count,
                    RecvOutcome::WouldBlock | RecvOutcome::Interrupted => thread::sleep(POLL),
                    RecvOutcome::Closed => panic!("the child closed the control end"),
                }
                assert!(
                    monotonic_millis().expect("clock") < deadline,
                    "the child never wrote the control slot"
                );
            }
            assert_eq!(&buffer, b"hello");
            let mut handle = ChildHandle::from_launched(launched);
            let _ = handle.observe(deadline_after(5_000).expect("deadline"));
            let _ = child.remove();
        }
    }
}
