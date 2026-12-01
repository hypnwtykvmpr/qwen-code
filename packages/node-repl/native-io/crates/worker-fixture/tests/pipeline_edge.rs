#![cfg(windows)]

//! Real two-child checks for the explicit-stdio launch seam.
//!
//! Both children are the owned fixture, launched into the same creation-time
//! Job. One edge pipe connects stage A's stdout to stage B's stdin; no worker
//! or broker is involved.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ownership_core::{
    create_edge_pipe, create_output_pipe, ChildStdio, ChildStdioEnd, Environment, Job, LaunchSpec,
    PipeReader, ReadOutcome,
};

const PATTERN_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const PATTERN_BYTES: usize = 200_000;
static MISSING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

/// A collision-resistant missing sibling of the runtime fixture binary. The
/// path is derived from the fixture location, never a fixed drive, and its
/// absence is proved before it is used as a launch failure.
fn missing_program() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let sequence = MISSING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut path = fixture();
    path.set_file_name(format!(
        "node-repl-io-missing-{}-{nanos}-{sequence}.exe",
        std::process::id()
    ));
    assert!(
        path.parent().is_some_and(|parent| parent.is_dir()),
        "the missing sibling must live in the fixture directory"
    );
    assert!(
        !path.exists(),
        "the missing-program path must not exist: {}",
        path.display()
    );
    path
}

/// Mirrors the fixture's `pattern` mode exactly, so the comparison checks byte
/// order and values rather than only length.
fn pattern_bytes(count: usize) -> Vec<u8> {
    let mut state = PATTERN_SEED;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        out.push((state >> 33) as u8);
    }
    out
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

fn read_to_eof(reader: &mut PipeReader, max: usize) -> Vec<u8> {
    let mut collected = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match reader
            .read(max, Instant::now() + Duration::from_millis(200))
            .expect("read")
        {
            ReadOutcome::Data(bytes) => collected.extend_from_slice(&bytes),
            ReadOutcome::Eof => return collected,
            ReadOutcome::Timeout => {
                assert!(Instant::now() < deadline, "the pipe never reached EOF")
            }
        }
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

#[test]
fn two_children_exchange_exact_bytes_through_one_edge_in_one_job() {
    let job = Job::create().expect("job");
    assert!(
        !job.contains_current_process().expect("creator membership"),
        "the creating process must not be in a newly created Job"
    );
    let (edge_read, edge_write) = create_edge_pipe(Some(65_536)).expect("edge pipe");
    let (final_write, mut final_read) = create_output_pipe(Some(65_536)).expect("final stdout");

    // Stage A: write a deterministic pattern, including zero bytes and spanning
    // more than three pipe buffers, to the edge write end.
    let first = ownership_core::spawn_in_job_with_stdio(
        &job,
        spec(&["pattern", "--bytes", "200000"]),
        ChildStdio {
            stdin: ChildStdioEnd::null().expect("a stdin"),
            stdout: ChildStdioEnd::handle(edge_write),
            stderr: ChildStdioEnd::null().expect("a stderr"),
        },
    )
    .expect("launch stage A");

    // Stage B: copy its stdin to stdout, which is the final capture.
    let second = ownership_core::spawn_in_job_with_stdio(
        &job,
        spec(&["echo", "--exit", "0"]),
        ChildStdio {
            stdin: ChildStdioEnd::handle(edge_read),
            stdout: ChildStdioEnd::handle(final_write),
            stderr: ChildStdioEnd::null().expect("b stderr"),
        },
    )
    .expect("launch stage B");

    // Membership is proved with the retained process handles, not a pid and
    // not a job-wide count assertion.
    assert!(
        job.contains_process(&first.process).expect("A membership"),
        "stage A's retained handle must be in this exact Job"
    );
    assert!(
        job.contains_process(&second.process).expect("B membership"),
        "stage B's retained handle must be in this exact Job"
    );

    let bytes = read_to_eof(&mut final_read, 65_536);
    let expected = pattern_bytes(PATTERN_BYTES);
    assert_eq!(bytes.len(), expected.len());
    assert_eq!(bytes, expected, "edge bytes must keep order and value");
    assert!(expected.contains(&0), "the pattern must contain zero bytes");
    let distinct: BTreeSet<u8> = expected.iter().copied().collect();
    assert!(
        distinct.len() > 64,
        "the pattern must be varied enough to expose substitution"
    );

    assert!(wait_empty(&job, Duration::from_secs(15)), "Job must empty");
    assert_eq!(first.process.observed_exit_code().expect("A exit"), Some(0));
    assert_eq!(
        second.process.observed_exit_code().expect("B exit"),
        Some(0)
    );
}

#[test]
fn an_unlisted_inheritable_handle_is_not_inherited() {
    let job = Job::create().expect("job");
    // This write end is inheritable but is never passed to a launch. If the
    // handle list were ignored, the sentinel would inherit it and the parent
    // reader would not see EOF while the sentinel lives.
    let (unlisted_write, mut unlisted_read) = create_output_pipe(None).expect("unlisted pipe");

    let sentinel = ownership_core::spawn_in_job_with_stdio(
        &job,
        spec(&["sentinel"]),
        ChildStdio {
            stdin: ChildStdioEnd::null().expect("stdin"),
            stdout: ChildStdioEnd::null().expect("stdout"),
            stderr: ChildStdioEnd::null().expect("stderr"),
        },
    )
    .expect("launch sentinel");
    assert!(
        job.contains_process(&sentinel.process).expect("membership"),
        "the sentinel must be in this exact Job"
    );

    drop(unlisted_write);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match unlisted_read
            .read(1, Instant::now() + Duration::from_millis(100))
            .expect("read unlisted")
        {
            ReadOutcome::Eof => break,
            ReadOutcome::Timeout => assert!(
                Instant::now() < deadline,
                "an unlisted inheritable handle reached the child"
            ),
            ReadOutcome::Data(_) => panic!("no byte was written to the unlisted pipe"),
        }
    }

    job.terminate(0).expect("terminate sentinel");
    assert!(wait_empty(&job, Duration::from_secs(10)));
}

#[test]
fn a_failed_consumer_launch_closes_the_edge_and_unblocks_the_producer() {
    let job = Job::create().expect("job");
    let (edge_read, edge_write) = create_edge_pipe(Some(65_536)).expect("edge pipe");

    // A writes far more than one pipe buffer and therefore blocks until a
    // reader exists.
    let producer = ownership_core::spawn_in_job_with_stdio(
        &job,
        spec(&["pattern", "--bytes", "1000000"]),
        ChildStdio {
            stdin: ChildStdioEnd::null().expect("a stdin"),
            stdout: ChildStdioEnd::handle(edge_write),
            stderr: ChildStdioEnd::null().expect("a stderr"),
        },
    )
    .expect("launch producer");
    assert!(
        job.contains_process(&producer.process).expect("membership"),
        "the producer must be in this exact Job"
    );

    let bad = LaunchSpec {
        executable: missing_program(),
        ..spec(&[])
    };
    let failure = ownership_core::spawn_in_job_with_stdio(
        &job,
        bad,
        ChildStdio {
            stdin: ChildStdioEnd::handle(edge_read),
            stdout: ChildStdioEnd::null().expect("b stdout"),
            stderr: ChildStdioEnd::null().expect("b stderr"),
        },
    )
    .err()
    .expect("the second launch must fail");
    assert_eq!(failure.code(), "NATIVE_LAUNCH_FAILED");

    // The failed launch must have closed the edge read end. The producer then
    // gets a broken pipe and exits on its own; if the handle had leaked, it
    // would stay blocked forever.
    assert!(
        wait_empty(&job, Duration::from_secs(15)),
        "the blocked producer must be released by closing the edge"
    );
    assert_eq!(
        producer.process.observed_exit_code().expect("A exit"),
        Some(70)
    );
}

#[test]
fn a_failed_launch_closes_its_own_output_handle() {
    let job = Job::create().expect("job");
    let (stdout_write, mut stdout_read) = create_output_pipe(None).expect("stdout pipe");

    let bad = LaunchSpec {
        executable: missing_program(),
        ..spec(&[])
    };
    ownership_core::spawn_in_job_with_stdio(
        &job,
        bad,
        ChildStdio {
            stdin: ChildStdioEnd::null().expect("stdin"),
            stdout: ChildStdioEnd::handle(stdout_write),
            stderr: ChildStdioEnd::null().expect("stderr"),
        },
    )
    .err()
    .expect("the launch must fail");

    // The only write end was the one passed to the failed launch. EOF proves
    // the launch closed it rather than leaking it.
    let bytes = read_to_eof(&mut stdout_read, 1);
    assert!(bytes.is_empty());
    assert!(job.is_empty().expect("job"));
}
