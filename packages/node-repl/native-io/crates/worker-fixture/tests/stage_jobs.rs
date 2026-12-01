#![cfg(windows)]

//! Creation-time nested stage-Job checks for the additive chain helper.
//!
//! Every graph and stage Job is owned here. `Scopes::drop` terminates the stage
//! scopes and then the graph on every path, including an assertion panic, and
//! the child handles close with their `LaunchedStage` owners. Nothing is found
//! by name or pid.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use ownership_core::{
    create_output_pipe, spawn_in_job, spawn_in_job_chain_with_stdio, spawn_in_job_with_stdio,
    ChildProcess, ChildStdio, ChildStdioEnd, Environment, Job, LaunchRequest, LaunchSpec,
    ReadOutcome, Stdio,
};

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

fn missing_program() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let mut path = fixture();
    path.set_file_name(format!(
        "node-repl-io-stage-job-missing-{}-{nanos}.exe",
        std::process::id()
    ));
    assert!(!path.exists(), "the missing path must not exist");
    path
}

fn spec(args: &[&str]) -> LaunchSpec {
    LaunchSpec {
        executable: fixture(),
        args: args.iter().map(OsString::from).collect(),
        command_line: None,
        cwd: None,
        environment: Environment::Inherited,
    }
}

fn null_stdio() -> ChildStdio {
    ChildStdio {
        stdin: ChildStdioEnd::null().expect("null stdin"),
        stdout: ChildStdioEnd::null().expect("null stdout"),
        stderr: ChildStdioEnd::null().expect("null stderr"),
    }
}

/// Owned graph and stage scopes. Stage scopes settle first, then the graph
/// cascade, so a failed assertion never leaves a live owned subtree.
struct Scopes {
    graph: Job,
    stages: Vec<Job>,
}

impl Scopes {
    fn new(stages: usize) -> Self {
        Self {
            graph: Job::create().expect("graph Job"),
            stages: (0..stages)
                .map(|_| Job::create().expect("stage Job"))
                .collect(),
        }
    }
}

impl Drop for Scopes {
    fn drop(&mut self) {
        for stage in &self.stages {
            let _ = stage.terminate(0);
        }
        let _ = self.graph.terminate(0);
    }
}

fn wait_empty(job: &Job, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if job.is_empty().expect("job query") {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_active(job: &Job, minimum: u32, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if job.active_processes().expect("job query") >= minimum {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_exited(process: &ChildProcess, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if process.has_exited() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

#[test]
fn a_chain_child_is_in_both_jobs_and_not_the_sibling() {
    let scopes = Scopes::new(2);
    let launched = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[0],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("chain launch");
    let process = launched.process;

    assert!(
        scopes
            .graph
            .contains_process(&process)
            .expect("graph membership"),
        "the child must be in the graph Job"
    );
    assert!(
        scopes.stages[0]
            .contains_process(&process)
            .expect("stage membership"),
        "the child must be in its exact stage Job"
    );
    assert!(
        !scopes.stages[1]
            .contains_process(&process)
            .expect("sibling membership"),
        "the child must not be in a sibling stage Job"
    );
    assert!(wait_active(&scopes.stages[0], 1, Duration::from_secs(10)));
}

#[test]
fn a_root_exit_leaves_its_descendant_in_the_stage_scope() {
    let scopes = Scopes::new(1);
    let launched = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[0],
        spec(&["spawn-exit"]),
        null_stdio(),
    )
    .expect("chain launch");
    let root = launched.process;

    assert!(
        wait_exited(&root, Duration::from_secs(10)),
        "the spawn-exit root must exit"
    );
    assert!(
        wait_active(&scopes.stages[0], 1, Duration::from_secs(10)),
        "the stage Job must still own the root-exited descendant"
    );
    assert!(
        wait_active(&scopes.graph, 1, Duration::from_secs(10)),
        "the graph Job must aggregate the descendant"
    );

    scopes.stages[0].terminate(0).expect("stop the stage scope");
    assert!(
        wait_empty(&scopes.stages[0], Duration::from_secs(10)),
        "the stage scope must settle after its stop"
    );
    assert!(
        wait_empty(&scopes.graph, Duration::from_secs(10)),
        "the graph must settle once the only stage scope is empty"
    );
}

#[test]
fn stopping_one_stage_scope_leaves_its_sibling_alive() {
    let scopes = Scopes::new(2);
    let first = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[0],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("first stage launch");
    let second = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[1],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("second stage launch");

    assert!(wait_active(&scopes.stages[0], 1, Duration::from_secs(10)));
    assert!(wait_active(&scopes.stages[1], 1, Duration::from_secs(10)));

    scopes.stages[0].terminate(0).expect("stop stage zero");
    assert!(
        wait_empty(&scopes.stages[0], Duration::from_secs(10)),
        "the stopped stage scope must settle"
    );
    assert!(
        wait_active(&scopes.stages[1], 1, Duration::from_secs(10)),
        "the sibling stage subtree must survive"
    );
    assert!(
        wait_active(&scopes.graph, 1, Duration::from_secs(10)),
        "the graph must still account for the sibling"
    );
    let _ = (first, second);
}

#[test]
fn whole_graph_cleanup_empties_every_stage_scope() {
    let scopes = Scopes::new(2);
    let first = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[0],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("first stage launch");
    let second = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[1],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("second stage launch");
    assert!(wait_active(&scopes.graph, 2, Duration::from_secs(10)));

    scopes.graph.terminate(0).expect("terminate the graph");
    assert!(
        wait_empty(&scopes.stages[0], Duration::from_secs(10)),
        "the graph cascade must empty stage zero"
    );
    assert!(
        wait_empty(&scopes.stages[1], Duration::from_secs(10)),
        "the graph cascade must empty stage one"
    );
    assert!(
        wait_empty(&scopes.graph, Duration::from_secs(10)),
        "the graph must be observed empty"
    );
    let _ = (first, second);
}

#[test]
fn the_same_job_handle_is_rejected_before_creation() {
    let job = Job::create().expect("job");
    match spawn_in_job_chain_with_stdio(&job, &job, spec(&["grandchild"]), null_stdio()) {
        Err(error) => {
            assert_eq!(error.code(), "NATIVE_INVALID_ARGUMENT");
            assert_eq!(
                error.win32_code(),
                None,
                "the rejection is a local argument error, not an OS call"
            );
        }
        Ok(_) => panic!("the same graph and stage handle must be rejected"),
    }
    assert!(
        job.is_empty().expect("job query"),
        "no process may be created for a rejected chain"
    );
}

#[test]
fn the_one_job_explicit_stdio_path_is_unchanged() {
    let job = Job::create().expect("job");
    let launched =
        spawn_in_job_with_stdio(&job, spec(&["grandchild"]), null_stdio()).expect("one-job launch");
    let process = launched.process;
    assert!(
        job.contains_process(&process).expect("membership"),
        "the one-Job path still contains its child at creation"
    );
    assert!(wait_active(&job, 1, Duration::from_secs(10)));
    job.terminate(0).expect("terminate");
    assert!(wait_empty(&job, Duration::from_secs(10)));
}

#[test]
fn the_captured_one_job_path_is_unchanged() {
    let job = Job::create().expect("job");
    let launched = spawn_in_job(
        &job,
        LaunchRequest {
            executable: fixture(),
            args: vec![OsString::from("grandchild")],
            command_line: None,
            cwd: None,
            environment: Environment::Inherited,
            stdio: Stdio::Null,
            reference: None,
            inheritance: None,
            console_code_page: None,
        },
    )
    .expect("captured one-job launch");
    let process = launched.process;
    assert!(
        job.contains_process(&process).expect("membership"),
        "the captured path still contains its child at creation"
    );
    assert!(wait_active(&job, 1, Duration::from_secs(10)));
    job.terminate(0).expect("terminate");
    assert!(wait_empty(&job, Duration::from_secs(10)));
}

#[test]
fn a_failed_chain_launch_closes_its_stdio_and_leaves_the_sibling() {
    let scopes = Scopes::new(2);
    let sibling = spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[0],
        spec(&["grandchild"]),
        null_stdio(),
    )
    .expect("sibling launch");
    assert!(wait_active(&scopes.stages[0], 1, Duration::from_secs(10)));

    let (child_write, mut parent_read) = create_output_pipe(Some(65_536)).expect("output pipe");
    let stdio = ChildStdio {
        stdin: ChildStdioEnd::null().expect("null stdin"),
        stdout: ChildStdioEnd::handle(child_write),
        stderr: ChildStdioEnd::null().expect("null stderr"),
    };
    match spawn_in_job_chain_with_stdio(
        &scopes.graph,
        &scopes.stages[1],
        LaunchSpec {
            executable: missing_program(),
            ..spec(&[])
        },
        stdio,
    ) {
        Err(error) => {
            assert_eq!(error.code(), "NATIVE_LAUNCH_FAILED");
            assert_eq!(
                error.win32_code(),
                Some(2),
                "the failing CreateProcessW error survives attribute teardown"
            );
        }
        Ok(_) => panic!("a missing executable must fail before creation"),
    }

    // The helper owns and closes the supplied stdio on failure, so the parent
    // read end sees EOF instead of a leaked child-side write handle.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match parent_read
            .read(64, Instant::now() + Duration::from_millis(200))
            .expect("read")
        {
            ReadOutcome::Eof => break,
            ReadOutcome::Timeout => assert!(
                Instant::now() < deadline,
                "the failed launch left its stdio open"
            ),
            ReadOutcome::Data(_) => {}
        }
    }

    assert_eq!(
        scopes.stages[1].active_processes().expect("stage query"),
        0,
        "a failed chain launch creates no process in the stage scope"
    );
    assert!(
        wait_active(&scopes.stages[0], 1, Duration::from_secs(10)),
        "the sibling subtree is unaffected by the failed launch"
    );
    assert!(
        wait_active(&scopes.graph, 1, Duration::from_secs(10)),
        "the graph still accounts for the sibling"
    );
    let _ = sibling;
}
