#![cfg(windows)]

//! Owned-process checks for the product worker containment core.
//!
//! Every child here is an owned fixture process launched into its own Job. No
//! process is signalled by name or by a historical pid.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use ownership_core::{
    Environment, PipeDirection, PipeInstance, ReadOutcome, ReferenceEnd, ReferenceEnds,
};
use ownership_worker::{Operation, OperationSpec, StdinMode};

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

fn spec(args: Vec<&str>, stdin: StdinMode) -> OperationSpec {
    OperationSpec {
        executable: fixture(),
        args: args.into_iter().map(OsString::from).collect(),
        command_line: None,
        cwd: None,
        environment: Environment::Inherited,
        stdin,
        reference: None,
        deadline_ms: None,
        console_code_page: None,
    }
}

fn read_all(reader: &mut ownership_core::PipeReader, max: usize) -> Vec<u8> {
    let mut collected = Vec::new();
    loop {
        match Operation::read(reader, max, Duration::from_millis(200)).expect("read") {
            ReadOutcome::Data(bytes) => collected.extend_from_slice(&bytes),
            ReadOutcome::Eof => return collected,
            ReadOutcome::Timeout => {}
        }
    }
}

#[test]
fn captures_exact_stdout_bytes_and_observes_eof_before_exit_facts() {
    let mut operation = Operation::spawn(spec(
        vec!["emit", "--bytes", "100000", "--exit", "7"],
        StdinMode::Closed,
    ))
    .expect("spawn");
    let mut stdout = operation.stdout.take().expect("stdout pipe");
    let mut stderr = operation.stderr.take().expect("stderr pipe");
    let bytes = read_all(&mut stdout, 65_536);
    assert_eq!(bytes.len(), 100_000);
    assert!(bytes.iter().all(|byte| *byte == b'x'));
    assert_eq!(read_all(&mut stderr, 65_536).len(), 0);
    assert!(operation.observe_empty(Duration::from_secs(10)));
    assert_eq!(operation.exit_code().expect("exit code"), Some(7));
}

#[test]
fn pipes_stdin_to_stdout_and_closes_with_eof() {
    let mut operation =
        Operation::spawn(spec(vec!["echo", "--exit", "0"], StdinMode::Pipe)).expect("spawn");
    let mut stdout = operation.stdout.take().expect("stdout pipe");
    let payload = b"bounded stdin payload".repeat(64);
    let mut written = 0;
    while written < payload.len() {
        let result = operation.write_stdin(&payload[written..]);
        assert!(result.error.is_none(), "{:?}", result.error);
        assert!(result.written > 0);
        written += result.written;
    }
    operation.close_stdin();
    let echoed = read_all(&mut stdout, 65_536);
    assert_eq!(echoed, payload);
    assert!(operation.observe_empty(Duration::from_secs(10)));
    assert_eq!(operation.exit_code().expect("exit"), Some(0));
}

#[test]
fn file_stdin_is_exact_and_closed_for_the_child() {
    let path = std::env::temp_dir().join(format!(
        "node-repl-i10-stdin-{}-{:?}.bin",
        std::process::id(),
        std::thread::current().id()
    ));
    let payload = b"file stdin bytes\n".repeat(128);
    std::fs::write(&path, &payload).expect("write stdin file");
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(path.clone());

    let mut operation = Operation::spawn(OperationSpec {
        executable: fixture(),
        args: vec![OsString::from("echo"), OsString::from("--exit")]
            .into_iter()
            .chain(std::iter::once(OsString::from("0")))
            .collect(),
        command_line: None,
        cwd: None,
        environment: Environment::Inherited,
        stdin: StdinMode::File(path),
        reference: None,
        deadline_ms: None,
        console_code_page: None,
    })
    .expect("spawn");
    assert!(operation.stdin.is_none(), "file stdin keeps no writer");
    let mut stdout = operation.stdout.take().expect("stdout pipe");
    let echoed = read_all(&mut stdout, 65_536);
    assert_eq!(echoed, payload);
    assert!(operation.observe_empty(Duration::from_secs(10)));
}

#[test]
fn cancellation_terminates_the_owned_tree_and_observes_emptiness() {
    let operation = Operation::spawn(spec(vec!["sentinel"], StdinMode::Closed)).expect("spawn");
    std::thread::sleep(Duration::from_millis(100));
    assert!(!operation.has_exited());
    operation.terminate().expect("terminate owned Job");
    assert!(
        operation.observe_empty(Duration::from_secs(10)),
        "owned Job must be observed empty"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !operation.has_exited() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(operation.has_exited());
    assert!(operation.exit_code().expect("exit").is_some());
}

#[test]
fn deadline_uses_the_sleep_inclusive_monotonic_clock() {
    let mut spawn = spec(vec!["sentinel"], StdinMode::Closed);
    spawn.deadline_ms = Some(150);
    let operation = Operation::spawn(spawn).expect("spawn");
    let started = Instant::now();
    while !operation.deadline_expired() {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "deadline must expire"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    operation.terminate().expect("terminate after deadline");
    assert!(operation.observe_empty(Duration::from_secs(10)));
}

#[test]
fn a_write_to_a_closed_reader_reports_the_exact_prefix_and_an_error() {
    // The child exits immediately after consuming nothing, so the pipe reader
    // disappears while the parent still offers bytes.
    let mut operation = Operation::spawn(spec(
        vec!["emit", "--bytes", "0", "--exit", "0"],
        StdinMode::Pipe,
    ))
    .expect("spawn");
    assert!(operation.observe_empty(Duration::from_secs(10)));
    std::thread::sleep(Duration::from_millis(100));

    let payload = vec![b'z'; 1 << 20];
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut accepted = 0usize;
    let mut error_seen = false;
    while Instant::now() < deadline {
        let result = operation.write_stdin(&payload);
        accepted += result.written;
        assert!(
            result.written <= payload.len(),
            "a write cannot report more bytes than offered"
        );
        if result.error.is_some() {
            error_seen = true;
            break;
        }
        if result.written == 0 {
            break;
        }
    }
    assert!(
        error_seen,
        "writing past the closed reader must report a pipe error"
    );
    assert!(
        accepted < payload.len(),
        "the accepted prefix must be smaller than the offered payload"
    );
}

#[test]
fn reference_file_stdin_is_read_by_the_child_and_delivered_on_reference_stdout() {
    let path = std::env::temp_dir().join(format!(
        "node-repl-i25-reference-{}-{:?}.bin",
        std::process::id(),
        std::thread::current().id()
    ));
    let payload = b"reference file stdin bytes\n".repeat(64);
    std::fs::write(&path, &payload).expect("write stdin file");
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(path.clone());

    let stdout = PipeInstance::create(PipeDirection::Stdout).expect("stdout instance");
    let stderr = PipeInstance::create(PipeDirection::Stderr).expect("stderr instance");
    let mut reader = std::fs::File::open(stdout.name()).expect("stdout client");
    let file_end = ReferenceEnd::from_file(&path).expect("file stdin end");
    let reference = ReferenceEnds::new(Some(file_end), stdout.into_end(), stderr.into_end());

    let operation = Operation::spawn(OperationSpec {
        executable: fixture(),
        args: vec![
            OsString::from("echo"),
            OsString::from("--exit"),
            OsString::from("0"),
        ],
        command_line: None,
        cwd: None,
        environment: Environment::Inherited,
        stdin: StdinMode::Closed,
        reference: Some(reference),
        deadline_ms: None,
        console_code_page: None,
    })
    .expect("spawn");

    assert!(operation.reference, "reference transport");
    assert!(
        operation.stdin.is_none() && operation.stdout.is_none() && operation.stderr.is_none(),
        "reference ends belong to the child, not the worker"
    );

    use std::io::Read;
    let mut received = Vec::new();
    reader
        .read_to_end(&mut received)
        .expect("read reference stdout");
    assert_eq!(received, payload);
    assert!(operation.observe_empty(Duration::from_secs(10)));
    assert_eq!(operation.exit_code().expect("exit"), Some(0));
}
