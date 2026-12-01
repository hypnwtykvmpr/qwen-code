#![cfg(windows)]

//! Real Windows probes for the consumer relay primitive.
//!
//! Every Job and child is owned here. `OwnedJob::drop` terminates the graph on
//! every path, including an assertion panic; the relay's Drop latches stop and
//! never blocks on a running lane. Assertions use only retained handles and
//! exact prefixes, never a process lookup.

use std::ffi::OsString;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use ownership_core::{
    create_output_pipe, spawn_in_job_with_stdio, ChildProcess, ChildStdio, ChildStdioEnd,
    Environment, Job, LaunchSpec, PipeReader, PipelineRelay, ReadOutcome, RelayPoll,
    RelaySettlement,
};

const PATTERN_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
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

fn null_end() -> ChildStdioEnd {
    ChildStdioEnd::null().expect("null handle")
}

fn stdio(stdin: ChildStdioEnd, stdout: ChildStdioEnd) -> ChildStdio {
    ChildStdio {
        stdin,
        stdout,
        stderr: null_end(),
    }
}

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

struct OwnedJob(Job);

impl OwnedJob {
    fn new() -> Self {
        Self(Job::create().expect("create Job"))
    }
}

impl Drop for OwnedJob {
    fn drop(&mut self) {
        let _ = self.0.terminate(0);
    }
}

fn launch(job: &Job, args: &[&str], stdin: ChildStdioEnd, stdout: ChildStdioEnd) -> ChildProcess {
    spawn_in_job_with_stdio(job, spec(args), stdio(stdin, stdout))
        .expect("launch fixture")
        .process
}

fn wait_exited(process: &ChildProcess, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if process.has_exited() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    false
}

fn read_all(mut reader: PipeReader, limit: Duration) -> Vec<u8> {
    let mut out = Vec::new();
    let deadline = Instant::now() + limit;
    loop {
        match reader
            .read(65_536, Instant::now() + Duration::from_millis(200))
            .expect("capture read")
        {
            ReadOutcome::Data(bytes) => out.extend_from_slice(&bytes),
            ReadOutcome::Eof => return out,
            ReadOutcome::Timeout => assert!(Instant::now() < deadline, "capture never reached EOF"),
        }
    }
}

fn wait_settled(relay: &mut PipelineRelay, limit: Duration) -> RelaySettlement {
    let deadline = Instant::now() + limit;
    loop {
        match relay.poll() {
            RelayPoll::Settled(settlement) => return settlement,
            RelayPoll::Failed(settlement) => panic!("relay failed: {settlement:?}"),
            RelayPoll::FailedPending { error, .. } => {
                panic!("relay failed before authorization: {error:?}")
            }
            RelayPoll::Uncertain(uncertainty) => {
                panic!("relay ownership is uncertain: {uncertainty:?}")
            }
            RelayPoll::AwaitingClose { .. } => assert!(relay.authorize_close()),
            RelayPoll::Pending { .. } | RelayPoll::Idle => {
                assert!(Instant::now() < deadline, "relay did not settle");
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

#[test]
fn a_bounded_segment_transfers_every_byte_through_the_returned_ends() {
    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 1).expect("create relay");
    let (capture_write, capture_read) = create_output_pipe(Some(65_536)).expect("capture pipe");
    let producer = launch(
        &job.0,
        &["pattern", "--bytes", "131072"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let consumer = launch(
        &job.0,
        &["echo", "--exit", "0"],
        ChildStdioEnd::handle(consumer_read),
        ChildStdioEnd::handle(capture_write),
    );
    relay.start_lane().expect("start lane");

    let reader = thread::spawn(move || read_all(capture_read, Duration::from_secs(20)));
    let settlement = wait_settled(&mut relay, Duration::from_secs(20));

    assert_eq!(settlement.read_prefix, 131_072);
    assert_eq!(settlement.written_prefix, 131_072);
    assert_eq!(settlement.retained_bytes, 0);
    assert!(settlement.discarded.is_empty());
    assert!(
        settlement.eof.is_some(),
        "a natural producer EOF is retained"
    );
    assert!(settlement.closure.is_none());
    assert!(settlement.error.is_none());
    assert!(
        !settlement.closed_with_authorization,
        "a full-flush EOF closes without a separate authorization"
    );
    assert!(wait_exited(&producer, Duration::from_secs(10)));
    assert!(wait_exited(&consumer, Duration::from_secs(10)));
    assert_eq!(reader.join().expect("reader"), pattern_bytes(131_072));
}

#[test]
fn a_consumer_closure_retains_read_a_until_authorized() {
    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 2).expect("create relay");
    let _producer = launch(
        &job.0,
        &["pattern", "--bytes", "262144"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let _consumer = launch(
        &job.0,
        &["read-exit", "--bytes", "1024"],
        ChildStdioEnd::handle(consumer_read),
        null_end(),
    );
    relay.start_lane().expect("start lane");

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match relay.poll() {
            RelayPoll::AwaitingClose { .. } => break,
            RelayPoll::Pending { .. } | RelayPoll::Idle => {
                assert!(!relay.authorize_close(), "authorization waits for the join");
                assert!(Instant::now() < deadline, "no consumer closure observed");
                thread::sleep(Duration::from_millis(5));
            }
            RelayPoll::Settled(settlement) | RelayPoll::Failed(settlement) => {
                panic!("settled before authorization: {settlement:?}")
            }
            RelayPoll::FailedPending { error, .. } => {
                panic!("failed before authorization: {error:?}")
            }
            RelayPoll::Uncertain(uncertainty) => {
                panic!("ownership is uncertain: {uncertainty:?}")
            }
        }
    }
    let closure = relay.consumer_closure().expect("typed closure");
    assert!(
        matches!(closure.win32_code, 109 | 232 | 233),
        "exact peer-closed code, got {}",
        closure.win32_code
    );
    assert!(
        matches!(relay.poll(), RelayPoll::AwaitingClose { .. }),
        "read-A stays retained before the authorization"
    );
    assert!(relay.authorize_close());
    let settlement = match relay.poll() {
        RelayPoll::Settled(settlement) => settlement,
        other => panic!("expected a settled relay, got {other:?}"),
    };
    assert!(settlement.closed_with_authorization);
    assert!(settlement.closure.is_some());
    assert!(settlement.error.is_none());
    assert_eq!(settlement.retained_bytes, 0);
    assert!(
        settlement.read_prefix > settlement.written_prefix,
        "the closure leaves a proved unwritten suffix"
    );
    assert!(settlement.written_prefix <= settlement.read_prefix);
    assert_eq!(settlement.discarded.len(), 1);
    assert_eq!(settlement.discarded[0].from, settlement.written_prefix);
    assert_eq!(settlement.discarded[0].to, settlement.read_prefix);
    assert!(relay.authorize_close(), "authorization is idempotent");
    assert_eq!(
        match relay.poll() {
            RelayPoll::Settled(settlement) => settlement,
            other => panic!("expected a settled relay, got {other:?}"),
        },
        settlement
    );
}

#[test]
fn a_blocked_write_is_cancelled_and_its_exact_suffix_discarded() {
    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 3).expect("create relay");
    let _producer = launch(
        &job.0,
        &["pattern", "--bytes", "400000"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let _consumer = launch(
        &job.0,
        &["sentinel"],
        ChildStdioEnd::handle(consumer_read),
        null_end(),
    );
    relay.start_lane().expect("start lane");

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match relay.poll() {
            RelayPoll::Pending { retained_bytes, .. } if retained_bytes > 0 => {
                // A non-empty retained segment while the consumer never reads
                // means the lane is in (or about to enter) its blocked write.
                thread::sleep(Duration::from_millis(200));
                break;
            }
            RelayPoll::Pending { .. } | RelayPoll::Idle => {
                assert!(Instant::now() < deadline, "the relay never buffered");
                thread::sleep(Duration::from_millis(5));
            }
            other => panic!("unexpected relay state before stop: {other:?}"),
        }
    }
    assert!(!relay.authorize_close(), "authorization waits for the join");
    relay.stop(Duration::from_secs(2));

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match relay.poll() {
            RelayPoll::AwaitingClose {
                read_prefix,
                written_prefix,
                retained_bytes,
            } => {
                assert_eq!(retained_bytes, read_prefix.saturating_sub(written_prefix));
                break;
            }
            RelayPoll::Pending { .. } => {
                assert!(Instant::now() < deadline, "the stop never settled");
                relay.stop(Duration::from_secs(1));
                thread::sleep(Duration::from_millis(5));
            }
            other => panic!("unexpected relay state after stop: {other:?}"),
        }
    }
    assert!(relay.authorize_close());
    let settlement = match relay.poll() {
        RelayPoll::Settled(settlement) => settlement,
        other => panic!("expected a settled relay, got {other:?}"),
    };
    assert!(settlement.closed_with_authorization);
    assert!(settlement.error.is_none());
    assert!(settlement.closure.is_none());
    assert!(settlement.retained_bytes == 0);
    assert!(
        settlement.read_prefix > settlement.written_prefix,
        "the cancelled write leaves a proved unwritten suffix"
    );
    assert!(settlement.written_prefix <= settlement.read_prefix);
    assert_eq!(settlement.discarded.len(), 1);
    assert_eq!(settlement.discarded[0].from, settlement.written_prefix);
    assert_eq!(settlement.discarded[0].to, settlement.read_prefix);
    relay.stop(Duration::from_secs(1));
    assert!(relay.authorize_close());
}

#[test]
fn an_empty_producer_eof_settles_without_discard_or_authorization() {
    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 4).expect("create relay");
    let producer = launch(
        &job.0,
        &["pattern", "--bytes", "0"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let consumer = launch(
        &job.0,
        &["echo", "--exit", "0"],
        ChildStdioEnd::handle(consumer_read),
        null_end(),
    );
    relay.start_lane().expect("start lane");
    let settlement = wait_settled(&mut relay, Duration::from_secs(20));
    assert!(settlement.eof.is_some());
    assert_eq!(settlement.read_prefix, 0);
    assert_eq!(settlement.written_prefix, 0);
    assert_eq!(settlement.retained_bytes, 0);
    assert!(settlement.discarded.is_empty());
    assert!(settlement.closure.is_none());
    assert!(settlement.error.is_none());
    assert!(!settlement.closed_with_authorization);
    assert!(wait_exited(&producer, Duration::from_secs(10)));
    assert!(wait_exited(&consumer, Duration::from_secs(10)));
}

#[test]
fn live_progress_samples_are_coherent_and_bounded() {
    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 11).expect("create relay");
    let segment = 65_536_u64;
    let _producer = launch(
        &job.0,
        &["pattern", "--bytes", "196608"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let _consumer = launch(
        &job.0,
        &["sentinel"],
        ChildStdioEnd::handle(consumer_read),
        null_end(),
    );
    relay.start_lane().expect("start lane");

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut samples = 0;
    while samples < 200 {
        match relay.poll() {
            RelayPoll::Pending {
                read_prefix,
                written_prefix,
                retained_bytes,
            }
            | RelayPoll::AwaitingClose {
                read_prefix,
                written_prefix,
                retained_bytes,
            } => {
                assert!(
                    written_prefix <= read_prefix,
                    "written {written_prefix} exceeded read {read_prefix}"
                );
                assert_eq!(retained_bytes, read_prefix - written_prefix);
                assert!(
                    retained_bytes <= segment,
                    "retained {retained_bytes} exceeds one segment"
                );
                samples += 1;
            }
            RelayPoll::FailedPending { error, .. } => {
                panic!("unexpected lane failure: {error:?}")
            }
            RelayPoll::Uncertain(uncertainty) => {
                panic!("ownership is uncertain: {uncertainty:?}")
            }
            RelayPoll::Settled(_) | RelayPoll::Failed(_) => {
                panic!("the relay settled before the bounded sample window")
            }
            RelayPoll::Idle => panic!("the lane is idle after start"),
        }
        assert!(
            Instant::now() < deadline,
            "the lane stopped making progress"
        );
        thread::sleep(Duration::from_millis(1));
    }

    relay.stop(Duration::from_secs(2));
    let settlement = wait_settled(&mut relay, Duration::from_secs(20));
    assert!(settlement.written_prefix <= settlement.read_prefix);
    assert_eq!(settlement.retained_bytes, 0);
    if settlement.read_prefix > settlement.written_prefix {
        assert_eq!(settlement.discarded.len(), 1);
        assert_eq!(settlement.discarded[0].from, settlement.written_prefix);
        assert_eq!(settlement.discarded[0].to, settlement.read_prefix);
    }
}

#[test]
fn startup_lifecycle_is_one_lane_and_authorization_waits_for_the_join() {
    let invalid = match PipelineRelay::create(None, 0, 5) {
        Err(error) => error,
        Ok(_) => panic!("a zero segment must be refused"),
    };
    assert_eq!(invalid.code(), "NATIVE_INVALID_ARGUMENT");

    let job = OwnedJob::new();
    let ownership_core::RelayCreation {
        producer_write,
        consumer_read,
        mut relay,
    } = PipelineRelay::create(Some(65_536), 65_536, 6).expect("create relay");
    assert!(matches!(relay.poll(), RelayPoll::Idle));
    assert!(
        !relay.authorize_close(),
        "nothing to authorize before start"
    );
    let _producer = launch(
        &job.0,
        &["sentinel"],
        null_end(),
        ChildStdioEnd::handle(producer_write),
    );
    let _consumer = launch(
        &job.0,
        &["sentinel"],
        ChildStdioEnd::handle(consumer_read),
        null_end(),
    );
    relay.start_lane().expect("start lane");
    let already = match relay.start_lane() {
        Err(error) => error,
        Ok(()) => panic!("a second lane must be refused"),
    };
    assert_eq!(already.code(), "NATIVE_ALREADY_STARTED");
    assert!(matches!(relay.poll(), RelayPoll::Pending { .. }));
    assert!(!relay.authorize_close(), "the lane is still running");

    relay.stop(Duration::from_secs(2));
    let settlement = wait_settled(&mut relay, Duration::from_secs(20));
    assert!(settlement.closed_with_authorization);
    assert!(settlement.error.is_none());
    assert_eq!(settlement.read_prefix, 0);
    assert_eq!(settlement.written_prefix, 0);
    assert!(settlement.discarded.is_empty());
    assert!(settlement.eof.is_none());
    assert!(settlement.closure.is_none());
    relay.stop(Duration::from_secs(1));
    assert!(relay.authorize_close());
}
