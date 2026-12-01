#![cfg(windows)]

//! Owned-process checks for creation-time containment, nested operation Jobs and
//! sentinel survival.
//!
//! Cleanup is scoped and RAII-based: the Job handle is owned here and closes on
//! every path, including a panic, and the sentinel is killed through its own
//! retained child handle. Nothing identifies a process by name or pid.

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use ownership_core::handshake::{parse_dev_child_launched, parse_worker_hello, HelloExpectation};
use ownership_core::{
    spawn_in_job, ChildProcess, ControlEndpoints, Environment, Job, LaunchRequest,
};

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

/// Owned sentinel. `Child::kill` uses the retained process handle, and `Drop`
/// runs on panic, so the test never leaks or hunts for a process by name.
struct Sentinel(Option<Child>);

impl Sentinel {
    fn spawn() -> Self {
        let child = Command::new(fixture())
            .arg("sentinel")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sentinel");
        Self(Some(child))
    }

    fn alive(&mut self) -> bool {
        self.0
            .as_mut()
            .map(|child| {
                child
                    .try_wait()
                    .map(|status| status.is_none())
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }
}

impl Drop for Sentinel {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Owns the outer Job. Dropping the Job closes its handle, which terminates the
/// contained tree through kill-on-close even when a test panics.
struct OwnedJob(Job);

impl OwnedJob {
    fn new() -> Self {
        Self(Job::create().expect("create outer Job"))
    }

    fn empty(&self) -> bool {
        self.0.is_empty().unwrap_or(false)
    }

    fn terminate(&self) {
        self.0.terminate(0).expect("request termination");
    }
}

impl Drop for OwnedJob {
    fn drop(&mut self) {
        let _ = self.0.terminate(0);
    }
}

fn worker_args(
    values: ownership_core::ChildEndpointValues,
    nested: bool,
) -> Vec<std::ffi::OsString> {
    let mut args: Vec<std::ffi::OsString> = vec![
        "worker".into(),
        "--ownership-hello-handle".into(),
        values.hello_write.to_string().into(),
        "--ownership-control-handle".into(),
        values.control_read.to_string().into(),
        "--ownership-broker-liveness-handle".into(),
        values.broker_liveness.to_string().into(),
        "--ownership-host".into(),
        "fixture-host".into(),
        "--ownership-broker".into(),
        "fixture-broker".into(),
        "--ownership-session".into(),
        "fixture-session".into(),
        "--ownership-generation".into(),
        "4".into(),
        "--ownership-incarnation".into(),
        "fixture-incarnation".into(),
        "--ownership-epoch".into(),
        "9".into(),
    ];
    if nested {
        args.push("--fixture-launch".into());
        args.push(fixture().into_os_string());
        args.push("--fixture-launch-arg".into());
        args.push("child".into());
        args.push("--fixture-launch-arg".into());
        args.push("--spawn-grandchild".into());
    }
    args
}

fn expectation() -> HelloExpectation<'static> {
    HelloExpectation {
        host_id: "fixture-host",
        broker_instance: "fixture-broker",
        session_id: "fixture-session",
        generation: 4,
        worker_incarnation: "fixture-incarnation",
        incarnation_epoch: 9,
    }
}

fn observe_until(mut predicate: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

fn launch(job: &OwnedJob, nested: bool) -> (ChildProcess, ControlEndpoints) {
    let (endpoints, inheritance) = ControlEndpoints::create().expect("control endpoints");
    let values = inheritance.values();
    let launched = spawn_in_job(
        &job.0,
        LaunchRequest {
            executable: fixture(),
            args: worker_args(values, nested),
            command_line: None,
            cwd: None,
            environment: Environment::Inherited,
            stdio: ownership_core::Stdio::Null,
            reference: None,
            inheritance: Some(inheritance),
            console_code_page: None,
        },
    )
    .expect("launch worker inside the Job at creation time");
    (launched.process, endpoints)
}

fn read_hello(endpoints: &mut ControlEndpoints) -> String {
    endpoints
        .read_line(8192, Instant::now() + Duration::from_secs(10))
        .expect("read hello")
        .expect("hello line before the deadline")
}

#[test]
fn launches_a_contained_worker_with_a_nested_operation_job() {
    let job = OwnedJob::new();
    let (worker, mut endpoints) = launch(&job, true);

    let hello =
        parse_worker_hello(&read_hello(&mut endpoints), &expectation()).expect("validated hello");
    assert!(
        hello.contained,
        "worker must report creation-time Job membership"
    );
    assert_eq!(hello.cleanup_scope, "job");
    assert_eq!(hello.session_id, "fixture-session");

    // The worker launches its operation child through its own Job, and the child
    // spawns a grandchild. Both are counted in the outer Job's nested hierarchy.
    let nested = observe_until(
        || {
            job.0
                .active_processes()
                .map(|count| count >= 2)
                .unwrap_or(false)
        },
        Duration::from_secs(10),
    );
    assert!(
        nested,
        "outer Job should account for the worker and its operation tree, saw {:?}",
        job.0.active_processes()
    );

    let child = parse_dev_child_launched(
        &endpoints
            .read_line(8192, Instant::now() + Duration::from_secs(10))
            .expect("read child report")
            .expect("child report before the deadline"),
    )
    .expect("fixture child report");
    assert!(child.pid > 0);

    job.terminate();
    assert!(
        observe_until(|| job.empty(), Duration::from_secs(10)),
        "Job must be observed empty after termination"
    );
    assert_eq!(job.0.active_processes().expect("query"), 0);
    assert!(
        observe_until(|| worker.has_exited(), Duration::from_secs(10)),
        "worker exit must be observable on the owned handle"
    );
    assert!(worker.observed_exit_code().expect("exit code").is_some());
}

#[test]
fn an_unrelated_sentinel_survives_owned_cleanup() {
    let mut sentinel = Sentinel::spawn();
    std::thread::sleep(Duration::from_millis(100));
    assert!(sentinel.alive(), "sentinel starts outside every owned Job");

    let job = OwnedJob::new();
    let (worker, mut endpoints) = launch(&job, false);
    parse_worker_hello(&read_hello(&mut endpoints), &expectation()).expect("validated hello");

    job.terminate();
    assert!(
        observe_until(|| job.empty(), Duration::from_secs(10)),
        "owned Job must empty"
    );
    assert!(
        observe_until(|| worker.has_exited(), Duration::from_secs(10)),
        "owned worker must exit"
    );
    assert!(
        sentinel.alive(),
        "an unrelated process must survive owned cleanup"
    );
}
