#![cfg(windows)]

//! Real pipeline graph checks in the owned fixture Job.
//!
//! Every child is the owned fixture. The pipeline module owns the Job, the
//! indexed process slots, every edge, the final stdout, each stderr reader and
//! the optional graph stdin writer.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ownership_core::{monotonic_millis, Environment, Job, PipeReader, PipeWriter, ReadOutcome};
use ownership_worker::{
    AbortReason, CompletionMode, DeadlineSource, Pipeline, PipelineInput, PipelineIntent,
    PipelineParts, PipelinePoll, PipelineSpec, PipelineStageRecord, PipelineStageSpec,
    PipelineStageState, PipelineTermination,
};

const PATTERN_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const PATTERN_BYTES: usize = 200_000;
static MISSING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

fn missing_program() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let sequence = MISSING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut path = fixture();
    path.set_file_name(format!(
        "node-repl-io-pipeline-missing-{}-{nanos}-{sequence}.exe",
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

fn stage(args: &[&str]) -> PipelineStageSpec {
    PipelineStageSpec {
        executable: fixture(),
        args: args.iter().map(OsString::from).collect(),
        cwd: None,
        environment: Environment::Inherited,
        deadline_native_ms: None,
    }
}

fn stage_capped(args: &[&str], deadline_native_ms: Option<u64>) -> PipelineStageSpec {
    PipelineStageSpec {
        deadline_native_ms,
        ..stage(args)
    }
}

fn intent(deadline_native_ms: u64) -> PipelineIntent {
    PipelineIntent {
        deadline_native_ms,
        cancel: Arc::new(AtomicBool::new(false)),
        shutdown: Arc::new(AtomicBool::new(false)),
    }
}

fn future_deadline() -> u64 {
    monotonic_millis().saturating_add(60_000)
}

fn graph(
    stages: Vec<PipelineStageSpec>,
    stdin: PipelineInput,
    intent: PipelineIntent,
) -> PipelineSpec {
    PipelineSpec {
        stages,
        stdin,
        intent,
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: None,
    }
}

fn read_to_eof(reader: &mut PipeReader, max: usize) -> Vec<u8> {
    let mut collected = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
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

fn poll_until_exited(pipeline: &Pipeline, limit: Duration) -> PipelinePoll {
    let deadline = Instant::now() + limit;
    loop {
        let poll = pipeline.poll().expect("poll");
        if poll.all_exited {
            return poll;
        }
        assert!(Instant::now() < deadline, "stages did not all exit in time");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_empty_pipeline(pipeline: &Pipeline, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if pipeline.is_empty().expect("job query") {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_empty_job(job: &Job, limit: Duration) -> bool {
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

fn stage_exit(poll: &PipelinePoll, index: usize) -> Option<u32> {
    poll.stages
        .iter()
        .find(|stage| stage.index == index)
        .and_then(|stage| stage.exit_code)
}

fn wait_stage_exit(pipeline: &Pipeline, index: usize, limit: Duration) -> Option<u32> {
    let deadline = Instant::now() + limit;
    loop {
        let poll = pipeline.poll().expect("poll");
        if let Some(code) = stage_exit(&poll, index) {
            return Some(code);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn close_stdin(stdin: &mut Option<PipeWriter>) {
    stdin
        .take()
        .expect("the graph stdin gate must still be open")
        .close();
}

/// Bounded wait on the exact retained child, from inside the spawn hook. A
/// different observed code fails immediately: it can never become the expected
/// one.
fn wait_retained_exit(records: &[PipelineStageRecord], index: usize, code: u32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let observed = records[index]
            .process()
            .expect("the gated stage must already be launched")
            .observed_exit_code()
            .expect("exit query");
        if observed == Some(code) {
            return;
        }
        assert!(
            observed.is_none(),
            "stage {index} exited with {observed:?}, not {code}"
        );
        assert!(
            Instant::now() < deadline,
            "stage {index} never reported exit {code}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Bounded wait for the clock to reach `target`, so a due bound has elapsed.
fn wait_until_monotonic(target: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while monotonic_millis() < target {
        assert!(
            Instant::now() < deadline,
            "the clock never reached {target}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn assert_pattern(bytes: &[u8]) {
    let expected = pattern_bytes(PATTERN_BYTES);
    assert_eq!(bytes.len(), expected.len());
    assert_eq!(bytes, expected.as_slice());
    assert!(expected.contains(&0));
    let distinct: BTreeSet<u8> = expected.iter().copied().collect();
    assert!(distinct.len() > 64);
}

fn write_all(writer: &mut PipeWriter, bytes: &[u8]) {
    let mut written = 0;
    while written < bytes.len() {
        let result = writer.write(&bytes[written..]);
        assert!(result.error.is_none(), "{:?}", result.error);
        assert!(result.written > 0, "a write must make progress");
        written += result.written;
    }
}

#[test]
fn one_stage_pipeline_captures_patterned_stdout() {
    let mut pipeline = Pipeline::spawn(graph(
        vec![stage(&["pattern", "--bytes", "200000"])],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");

    let bytes = read_to_eof(pipeline.stdout_mut(), 65_536);
    assert_pattern(&bytes);
    assert!(read_to_eof(pipeline.stderr_mut(0).expect("stderr"), 65_536).is_empty());

    let poll = poll_until_exited(&pipeline, Duration::from_secs(30));
    assert_eq!(stage_exit(&poll, 0), Some(0));
    assert!(poll.empty);
    assert!(pipeline.failure().is_none());
    assert!(pipeline.abort_reason().is_none());
}

#[test]
fn two_stage_pipeline_preserves_pattern_and_separates_stderr() {
    let mut pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["pattern", "--bytes", "200000"]),
            stage(&["echo", "--exit", "0"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");

    let bytes = read_to_eof(pipeline.stdout_mut(), 65_536);
    assert_pattern(&bytes);
    assert!(read_to_eof(pipeline.stderr_mut(0).expect("a stderr"), 65_536).is_empty());
    assert!(read_to_eof(pipeline.stderr_mut(1).expect("b stderr"), 65_536).is_empty());

    let poll = poll_until_exited(&pipeline, Duration::from_secs(30));
    assert_eq!(stage_exit(&poll, 0), Some(0));
    assert_eq!(stage_exit(&poll, 1), Some(0));
    assert!(pipeline.failure().is_none());
}

#[test]
fn a_stage_stderr_is_captured_independently_from_its_stdout() {
    let mut pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["emit", "--stream", "err", "--bytes", "4096"]),
            stage(&["echo", "--exit", "0"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");

    let a_stderr = read_to_eof(pipeline.stderr_mut(0).expect("a stderr"), 65_536);
    assert_eq!(a_stderr.len(), 4096);
    assert!(a_stderr.iter().all(|byte| *byte == b'x'));
    let final_stdout = read_to_eof(pipeline.stdout_mut(), 65_536);
    assert!(final_stdout.is_empty(), "the edge carried no stdout bytes");
    assert!(read_to_eof(pipeline.stderr_mut(1).expect("b stderr"), 65_536).is_empty());

    let poll = poll_until_exited(&pipeline, Duration::from_secs(30));
    assert_eq!(stage_exit(&poll, 0), Some(0));
    assert_eq!(stage_exit(&poll, 1), Some(0));
}

#[test]
fn three_stage_pipeline_preserves_pattern() {
    let mut pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["pattern", "--bytes", "200000"]),
            stage(&["echo", "--exit", "0"]),
            stage(&["echo", "--exit", "0"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");

    let bytes = read_to_eof(pipeline.stdout_mut(), 65_536);
    assert_pattern(&bytes);
    for index in 0..3 {
        assert!(read_to_eof(pipeline.stderr_mut(index).expect("stderr"), 65_536).is_empty());
    }

    let poll = poll_until_exited(&pipeline, Duration::from_secs(30));
    for index in 0..3 {
        assert_eq!(stage_exit(&poll, index), Some(0));
    }
    assert!(pipeline.failure().is_none());
}

#[test]
fn sixteen_stage_graph_with_pipe_stdin_preserves_pattern() {
    let payload = pattern_bytes(PATTERN_BYTES);
    let stages: Vec<PipelineStageSpec> = (0..16).map(|_| stage(&["echo", "--exit", "0"])).collect();
    let mut pipeline = Pipeline::spawn(graph(
        stages,
        PipelineInput::Pipe,
        intent(future_deadline()),
    ))
    .expect("spawn");

    write_all(pipeline.stdin_mut().expect("graph stdin"), &payload);
    pipeline.close_stdin();

    let bytes = read_to_eof(pipeline.stdout_mut(), 65_536);
    assert_pattern(&bytes);
    for index in 0..16 {
        assert!(read_to_eof(pipeline.stderr_mut(index).expect("stderr"), 65_536).is_empty());
    }

    let poll = poll_until_exited(&pipeline, Duration::from_secs(60));
    for index in 0..16 {
        assert_eq!(stage_exit(&poll, index), Some(0));
    }
    assert!(pipeline.failure().is_none());
}

#[test]
fn graph_stdin_closed_and_file_reach_stage_zero() {
    let mut closed = Pipeline::spawn(graph(
        vec![stage(&["echo", "--exit", "0"])],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn closed");
    assert!(read_to_eof(closed.stdout_mut(), 65_536).is_empty());
    let poll = poll_until_exited(&closed, Duration::from_secs(30));
    assert_eq!(stage_exit(&poll, 0), Some(0));

    let payload = pattern_bytes(PATTERN_BYTES);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "node-repl-io-pipeline-{}-{nanos}.bin",
        std::process::id()
    ));
    std::fs::write(&path, &payload).expect("write file stdin");
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(path.clone());

    let mut filed = Pipeline::spawn(graph(
        vec![stage(&["echo", "--exit", "0"])],
        PipelineInput::File(path),
        intent(future_deadline()),
    ))
    .expect("spawn file");
    let bytes = read_to_eof(filed.stdout_mut(), 65_536);
    assert_pattern(&bytes);
    let poll = poll_until_exited(&filed, Duration::from_secs(30));
    assert_eq!(stage_exit(&poll, 0), Some(0));
}

#[test]
fn a_middle_launch_failure_launches_nothing_later_and_retains_ownership() {
    let pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["sentinel"]),
            PipelineStageSpec {
                executable: missing_program(),
                ..stage(&[])
            },
            stage(&["sentinel"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn returns retained facts");

    assert!(matches!(
        &pipeline.stage(0).expect("stage 0").state,
        PipelineStageState::Launched(_)
    ));
    assert!(matches!(
        &pipeline.stage(1).expect("stage 1").state,
        PipelineStageState::Failed(_)
    ));
    assert!(matches!(
        &pipeline.stage(2).expect("stage 2").state,
        PipelineStageState::NotLaunched
    ));
    assert_eq!(
        pipeline.failure().expect("launch failure").code(),
        "NATIVE_LAUNCH_FAILED"
    );
    assert!(pipeline.abort_reason().is_none());
    assert!(pipeline.stage(2).expect("stage 2").process().is_none());

    let PipelineParts {
        job,
        stages,
        mut stdout,
        mut stderr,
        stdin,
        failure,
        abort,
        termination,
        stage_deadlines,
        decision,
        completion: _,
        relays: _,
    } = pipeline.into_parts();
    assert_eq!(stages.len(), 3);
    assert_eq!(stage_deadlines.len(), 3);
    assert!(decision.lock().expect("decision").deadline.is_none());
    assert_eq!(stderr.len(), 3);
    assert!(stdin.is_none());
    assert!(failure.is_some());
    assert!(abort.is_none());
    assert_eq!(
        termination,
        ownership_worker::PipelineTermination::Succeeded
    );
    assert!(
        wait_empty_job(&job, Duration::from_secs(10)),
        "the partial launch must terminate the retained Job"
    );
    // Every writer that was never handed to a child was closed. All exposed
    // readers are at EOF, including stages that never launched.
    assert!(read_to_eof(&mut stdout, 1).is_empty());
    for reader in stderr.iter_mut() {
        assert!(read_to_eof(reader, 1).is_empty());
    }
}

#[test]
fn cancel_before_the_first_stage_launches_nothing() {
    let cancel = Arc::new(AtomicBool::new(true));
    let spec = PipelineSpec {
        stages: vec![stage(&["sentinel"]), stage(&["sentinel"])],
        stdin: PipelineInput::Closed,
        intent: PipelineIntent {
            deadline_native_ms: future_deadline(),
            cancel,
            shutdown: Arc::new(AtomicBool::new(false)),
        },
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: None,
    };
    let mut pipeline = Pipeline::spawn(spec).expect("spawn");
    assert_eq!(
        pipeline.abort_reason(),
        Some(ownership_worker::AbortReason::Cancelled)
    );
    assert!(pipeline.failure().is_none());
    for index in 0..2 {
        let record: &PipelineStageRecord = pipeline.stage(index).expect("stage");
        assert!(matches!(&record.state, PipelineStageState::NotLaunched));
        assert!(record.process().is_none());
        assert!(read_to_eof(pipeline.stderr_mut(index).expect("stderr"), 1).is_empty());
    }
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn cancel_between_stages_terminates_retained_children() {
    let cancel = Arc::new(AtomicBool::new(false));
    let hook_flag = Arc::clone(&cancel);
    let spec = PipelineSpec {
        stages: vec![
            stage(&["sentinel"]),
            stage(&["sentinel"]),
            stage(&["sentinel"]),
        ],
        stdin: PipelineInput::Closed,
        intent: PipelineIntent {
            deadline_native_ms: future_deadline(),
            cancel,
            shutdown: Arc::new(AtomicBool::new(false)),
        },
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(move |index, _, _| {
            if index == 1 {
                hook_flag.store(true, Ordering::SeqCst);
            }
        })),
    };
    let pipeline = Pipeline::spawn(spec).expect("spawn");
    assert_eq!(
        pipeline.abort_reason(),
        Some(ownership_worker::AbortReason::Cancelled)
    );
    assert!(matches!(
        &pipeline.stage(0).expect("stage 0").state,
        PipelineStageState::Launched(_)
    ));
    for index in 1..3 {
        assert!(matches!(
            &pipeline.stage(index).expect("stage").state,
            PipelineStageState::NotLaunched
        ));
    }
    assert_eq!(
        pipeline.termination(),
        &ownership_worker::PipelineTermination::Succeeded
    );
    assert!(
        pipeline.stage(0).expect("stage 0").terminated,
        "the live stage must carry the termination observation"
    );
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
    assert!(
        wait_stage_exit(&pipeline, 0, Duration::from_secs(10)).is_some(),
        "the retained stage 0 process handle must eventually report an exit fact"
    );
}

#[test]
fn deadline_between_stages_terminates_retained_children() {
    let deadline = monotonic_millis().saturating_add(2_000);
    let spec = PipelineSpec {
        stages: vec![
            stage(&["sentinel"]),
            stage(&["sentinel"]),
            stage(&["sentinel"]),
        ],
        stdin: PipelineInput::Closed,
        intent: intent(deadline),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(move |index, _, _| {
            if index == 1 {
                std::thread::sleep(Duration::from_millis(2_100));
            }
        })),
    };
    let pipeline = Pipeline::spawn(spec).expect("spawn");
    assert_eq!(
        pipeline.abort_reason(),
        Some(ownership_worker::AbortReason::Deadline)
    );
    assert!(matches!(
        &pipeline.stage(0).expect("stage 0").state,
        PipelineStageState::Launched(_)
    ));
    for index in 1..3 {
        assert!(matches!(
            &pipeline.stage(index).expect("stage").state,
            PipelineStageState::NotLaunched
        ));
    }
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn deadline_before_the_first_stage_launches_nothing() {
    let pipeline = Pipeline::spawn(graph(
        vec![stage(&["sentinel"]), stage(&["sentinel"])],
        PipelineInput::Closed,
        intent(monotonic_millis()),
    ))
    .expect("spawn");
    assert_eq!(
        pipeline.abort_reason(),
        Some(ownership_worker::AbortReason::Deadline)
    );
    for index in 0..2 {
        let record: &PipelineStageRecord = pipeline.stage(index).expect("stage");
        assert!(matches!(&record.state, PipelineStageState::NotLaunched));
        assert!(record.process().is_none());
    }
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn preflight_refuses_bad_shapes_before_any_child() {
    let too_many: Vec<PipelineStageSpec> = (0..17).map(|_| stage(&["sentinel"])).collect();
    assert!(Pipeline::spawn(graph(
        too_many,
        PipelineInput::Closed,
        intent(future_deadline())
    ))
    .is_err());
    assert!(Pipeline::spawn(graph(
        vec![],
        PipelineInput::Closed,
        intent(future_deadline())
    ))
    .is_err());

    let mut empty_executable = stage(&["sentinel"]);
    empty_executable.executable = PathBuf::new();
    assert!(Pipeline::spawn(graph(
        vec![empty_executable],
        PipelineInput::Closed,
        intent(future_deadline())
    ))
    .is_err());

    let mut nul_arg = stage(&[]);
    nul_arg.args.push(OsString::from("a\0b"));
    assert!(Pipeline::spawn(graph(
        vec![nul_arg],
        PipelineInput::Closed,
        intent(future_deadline())
    ))
    .is_err());
}

#[test]
fn demand_reconciles_the_wire_formula_and_capacity_before_launch() {
    use ownership_worker::{pipeline_demand, PipelineCapacity};

    let closed =
        pipeline_demand(1, &PipelineInput::Closed, CompletionMode::Strict).expect("demand");
    assert_eq!(
        (
            closed.processes,
            closed.stream_numbers,
            closed.edges,
            closed.io_threads,
            closed.child_handles
        ),
        (1, 2, 0, 2, 3)
    );
    let pipe_three =
        pipeline_demand(3, &PipelineInput::Pipe, CompletionMode::Strict).expect("demand");
    assert_eq!(
        (
            pipe_three.processes,
            pipe_three.stream_numbers,
            pipe_three.edges,
            pipe_three.io_threads
        ),
        (3, 9, 2, 5)
    );
    let sixteen =
        pipeline_demand(16, &PipelineInput::Pipe, CompletionMode::Strict).expect("demand");
    assert_eq!(
        (
            sixteen.processes,
            sixteen.stream_numbers,
            sixteen.io_threads,
            sixteen.child_handles
        ),
        (16, 48, 18, 48)
    );

    let ample = PipelineCapacity {
        processes: 128,
        stream_numbers: 512,
        io_threads: 64,
    };
    sixteen
        .check(&ample)
        .expect("16 stages fit the advertised budget");
    let tight = PipelineCapacity {
        processes: 2,
        stream_numbers: 512,
        io_threads: 64,
    };
    assert_eq!(
        pipe_three.check(&tight).expect_err("refused").code(),
        "NATIVE_CAPACITY_EXCEEDED"
    );

    // The same refusal happens before any Job or child exists.
    let stages: Vec<PipelineStageSpec> = (0..3).map(|_| stage(&["sentinel"])).collect();
    let mut spec = graph(stages, PipelineInput::Closed, intent(future_deadline()));
    spec.capacity = Some(tight);
    assert_eq!(
        Pipeline::spawn(spec).err().expect("refused").code(),
        "NATIVE_CAPACITY_EXCEEDED"
    );
}

#[test]
fn final_exit_reports_the_final_stages_actual_code() {
    let pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["pattern", "--bytes", "1000"]),
            stage(&["echo", "--exit", "7"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(final_exit) = pipeline.final_exit().expect("final exit") {
            assert_eq!(final_exit.final_stage, 1);
            assert_eq!(final_exit.exit_code, 7);
            assert_eq!(final_exit.stages.len(), 2);
            assert!(final_exit
                .stages
                .iter()
                .all(|stage| stage.launched && stage.exit_code.is_some()));
            return;
        }
        assert!(Instant::now() < deadline, "final exit was never delivered");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn final_exit_waits_for_every_launched_stage() {
    let mut pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["emit", "--bytes", "0", "--exit", "0"]),
            stage(&["sentinel"]),
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        pipeline.final_exit().expect("final exit").is_none(),
        "a live final stage must not yield a graph exit"
    );
    pipeline.terminate().expect("terminate");
    assert_eq!(
        pipeline.termination(),
        &ownership_worker::PipelineTermination::Succeeded
    );
    assert!(
        pipeline.stage(1).expect("stage 1").terminated,
        "the live final stage must carry the termination observation"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(final_exit) = pipeline.final_exit().expect("final exit") {
            assert_eq!(final_exit.final_stage, 1);
            assert_eq!(final_exit.exit_code, 0, "the observed termination code");
            return;
        }
        assert!(Instant::now() < deadline, "final exit was never delivered");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn final_exit_is_absent_for_a_partial_launch() {
    let pipeline = Pipeline::spawn(graph(
        vec![
            stage(&["sentinel"]),
            PipelineStageSpec {
                executable: missing_program(),
                ..stage(&[])
            },
        ],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");
    assert!(pipeline.final_exit().expect("final exit").is_none());
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
    assert!(pipeline.final_exit().expect("final exit").is_none());
}

#[test]
fn malformed_later_stage_refuses_the_whole_graph_before_stage_zero() {
    let long_arg = "x".repeat(32_768);
    let spec = PipelineSpec {
        stages: vec![
            stage(&["sentinel"]),
            stage(&["echo"]),
            PipelineStageSpec {
                args: vec![OsString::from(long_arg)],
                ..stage(&[])
            },
        ],
        stdin: PipelineInput::Closed,
        intent: intent(future_deadline()),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(|_, _, _| {
            panic!("no stage may be considered after a preflight refusal")
        })),
    };
    let error = Pipeline::spawn(spec).err().expect("refused");
    assert_eq!(error.code(), "NATIVE_CAPACITY_EXCEEDED");

    let mut nul_cwd = stage(&["sentinel"]);
    nul_cwd.cwd = Some(PathBuf::from(OsString::from("a\0b")));
    let error = Pipeline::spawn(graph(
        vec![stage(&["sentinel"]), nul_cwd],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .err()
    .expect("refused");
    assert_eq!(error.code(), "NATIVE_INVALID_ARGUMENT");

    let mut nul_executable = stage(&["sentinel"]);
    nul_executable.executable = PathBuf::from(OsString::from("a\0b"));
    let error = Pipeline::spawn(graph(
        vec![stage(&["sentinel"]), nul_executable],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .err()
    .expect("refused");
    assert_eq!(error.code(), "NATIVE_INVALID_ARGUMENT");
}

#[test]
fn termination_keeps_a_failure_and_allows_retry() {
    use ownership_core::error::{CoreError, JOB_TERMINATE_FAILED};
    use ownership_worker::PipelineTermination;
    use std::sync::atomic::AtomicUsize;

    let calls = Arc::new(AtomicUsize::new(0));
    let hook_calls = Arc::clone(&calls);
    let fail_first = Arc::new(AtomicBool::new(true));
    let hook_fail = Arc::clone(&fail_first);
    let spec = PipelineSpec {
        stages: vec![stage(&["sentinel"])],
        stdin: PipelineInput::Closed,
        intent: intent(future_deadline()),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        before_stage: None,
        terminate_hook: Some(Arc::new(move || {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            if hook_fail.swap(false, Ordering::SeqCst) {
                Err(CoreError::new(JOB_TERMINATE_FAILED, "injected failure"))
            } else {
                Ok(())
            }
        })),
    };
    let mut pipeline = Pipeline::spawn(spec).expect("spawn");
    assert!(pipeline.terminate().is_err());
    assert!(matches!(
        pipeline.termination(),
        PipelineTermination::Failed(_)
    ));
    assert!(!pipeline.stage(0).expect("stage 0").terminated);

    pipeline.terminate().expect("retry succeeds");
    assert_eq!(pipeline.termination(), &PipelineTermination::Succeeded);
    assert!(pipeline.stage(0).expect("stage 0").terminated);
    let calls_after_success = calls.load(Ordering::SeqCst);
    pipeline.terminate().expect("successful duplicate");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        calls_after_success,
        "a successful request must not be repeated"
    );

    let parts = pipeline.into_parts();
    assert!(matches!(parts.termination, PipelineTermination::Succeeded));
}

#[test]
fn a_held_gate_observes_a_later_stage_cap_after_the_bound() {
    let start = monotonic_millis();
    let cap = start + 250;
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![stage(&["sentinel"]), stage_capped(&["sentinel"], Some(cap))],
        stdin: PipelineInput::Closed,
        intent: intent(start + 60_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(|index, _, _| {
            if index == 1 {
                std::thread::sleep(Duration::from_millis(400));
            }
        })),
    })
    .expect("spawn");

    assert_eq!(pipeline.abort_reason(), Some(AbortReason::Deadline));
    let fact = pipeline.deadline_fact().expect("decision");
    assert_eq!(fact.source, DeadlineSource::Stage);
    assert_eq!(fact.stage_indices, vec![1]);
    assert_eq!(fact.deadline_native_ms, cap);
    assert!(
        fact.at_native_ms > fact.deadline_native_ms,
        "the observed time is later than the scheduled bound, never rebased"
    );

    let poll = pipeline.poll().expect("poll");
    assert!(poll.stages[0].launched);
    assert_eq!(poll.stages[0].exit_code, None);
    assert!(!poll.stages[0].timed_out);
    assert!(!poll.stages[1].launched);
    assert!(poll.stages[1].timed_out);
    assert_eq!(poll.stages[1].exit_code, None);
    assert!(pipeline.final_exit().expect("final exit").is_none());
    assert!(matches!(
        pipeline.termination(),
        PipelineTermination::Succeeded
    ));
    assert!(
        pipeline.poll().expect("poll").stages[0].terminated,
        "the launched child was live inside the owned Job when termination was requested"
    );

    pipeline.terminate().expect("terminate");
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn tied_caps_mark_launched_and_unlaunched_members_without_invented_exits() {
    let start = monotonic_millis();
    let tied = start + 250;
    let later = start + 600;
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![
            stage_capped(&["sentinel"], Some(tied)),
            stage_capped(&["sentinel"], Some(tied)),
            stage_capped(&["sentinel"], Some(later)),
        ],
        stdin: PipelineInput::Closed,
        intent: intent(start + 60_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(|index, _, _| {
            if index == 1 {
                std::thread::sleep(Duration::from_millis(400));
            }
        })),
    })
    .expect("spawn");

    let fact = pipeline.deadline_fact().expect("decision");
    assert_eq!(fact.source, DeadlineSource::Stage);
    assert_eq!(fact.stage_indices, vec![0, 1]);
    assert_eq!(fact.deadline_native_ms, tied);

    let poll = pipeline.poll().expect("poll");
    assert!(poll.stages[0].launched);
    assert!(poll.stages[0].timed_out);
    assert_eq!(poll.stages[0].exit_code, None);
    assert!(!poll.stages[1].launched);
    assert!(poll.stages[1].timed_out);
    assert_eq!(poll.stages[1].exit_code, None);
    assert!(
        !poll.stages[2].launched && !poll.stages[2].timed_out,
        "a later unequal cap is collateral, never part of the due set"
    );
    assert!(pipeline.final_exit().expect("final exit").is_none());

    pipeline.terminate().expect("terminate");
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn an_exit_harvested_before_the_decision_is_excluded_from_the_due_set() {
    let start = monotonic_millis();
    let cap = start + 250;
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![
            stage_capped(&["echo", "--exit", "0"], Some(cap)),
            stage_capped(&["sentinel"], Some(cap)),
        ],
        stdin: PipelineInput::Pipe,
        intent: intent(start + 60_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(move |index, records, stdin| {
            if index == 1 {
                close_stdin(stdin);
                wait_retained_exit(records, 0, 0);
                wait_until_monotonic(cap);
            }
        })),
    })
    .expect("spawn");

    let poll = pipeline.poll().expect("poll");
    assert_eq!(
        poll.stages[0].exit_code,
        Some(0),
        "stage zero exited before the decision"
    );
    let fact = pipeline.deadline_fact().expect("decision");
    assert_eq!(fact.stage_indices, vec![1]);
    let poll = pipeline.poll().expect("poll");
    assert!(!poll.stages[0].timed_out);
    assert!(poll.stages[1].timed_out);
    assert_eq!(poll.stages[1].exit_code, None);

    pipeline.terminate().expect("terminate");
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn a_failed_termination_request_keeps_attribution_and_stays_retryable() {
    let start = monotonic_millis();
    let cap = start + 150;
    let calls = Arc::new(AtomicUsize::new(0));
    let hook_calls = Arc::clone(&calls);
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![stage_capped(&["sentinel"], Some(cap))],
        stdin: PipelineInput::Closed,
        intent: intent(start + 60_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        before_stage: Some(Arc::new(|_, _, _| {
            std::thread::sleep(Duration::from_millis(250));
        })),
        terminate_hook: Some(Arc::new(move || {
            if hook_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(ownership_core::error::CoreError::new(
                    "NATIVE_ERROR",
                    "injected termination failure",
                ))
            } else {
                Ok(())
            }
        })),
    })
    .expect("spawn");

    assert_eq!(pipeline.abort_reason(), Some(AbortReason::Deadline));
    assert!(matches!(
        pipeline.termination(),
        PipelineTermination::Failed(_)
    ));
    assert!(pipeline.is_empty().expect("job"), "nothing was launched");
    let fact = pipeline.deadline_fact().expect("decision");
    assert_eq!(fact.stage_indices, vec![0]);
    assert!(pipeline.poll().expect("poll").stages[0].timed_out);

    pipeline.terminate().expect("retry succeeds");
    assert_eq!(pipeline.termination(), &PipelineTermination::Succeeded);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        pipeline.deadline_fact().expect("decision").stage_indices,
        vec![0],
        "the retried request never changes the retained due set"
    );
}

#[test]
fn omitted_stage_caps_inherit_and_never_time_out_locally() {
    let pipeline = Pipeline::spawn(graph(
        vec![stage(&["echo", "--exit", "7"])],
        PipelineInput::Closed,
        intent(future_deadline()),
    ))
    .expect("spawn");
    assert!(pipeline.deadline_fact().is_none());
    let poll = poll_until_exited(&pipeline, Duration::from_secs(10));
    assert_eq!(poll.stages[0].exit_code, Some(7));
    assert!(!poll.stages[0].timed_out);
    assert!(pipeline.deadline_fact().is_none());
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
}

#[test]
fn an_explicit_cap_tied_with_the_graph_keeps_the_graph_source() {
    let start = monotonic_millis();
    let bound = start + 150;
    let pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![stage_capped(&["sentinel"], Some(bound))],
        stdin: PipelineInput::Closed,
        intent: intent(bound),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(|_, _, _| {
            std::thread::sleep(Duration::from_millis(300));
        })),
    })
    .expect("spawn");

    let fact = pipeline.deadline_fact().expect("decision");
    assert_eq!(fact.source, DeadlineSource::Graph);
    assert!(fact.stage_indices.is_empty());
    assert_eq!(fact.deadline_native_ms, bound);
    let poll = pipeline.poll().expect("poll");
    assert!(!poll.stages[0].launched);
    assert!(
        !poll.stages[0].timed_out,
        "a graph-source timeout attributes no local due set"
    );
    assert!(pipeline.final_exit().expect("final exit").is_none());
}

#[test]
fn a_cap_outside_the_graph_refuses_before_any_child() {
    let graph_deadline = monotonic_millis() + 10_000;
    for cap in [0_u64, graph_deadline + 1] {
        let spec = PipelineSpec {
            stages: vec![stage_capped(&["sentinel"], Some(cap))],
            stdin: PipelineInput::Closed,
            intent: intent(graph_deadline),
            capacity: None,
            completion: CompletionMode::Strict,
            relay_segment_bytes: None,
            terminate_hook: None,
            before_stage: Some(Arc::new(|_, _, _| {
                panic!("no stage may be considered after a cap refusal")
            })),
        };
        match Pipeline::spawn(spec) {
            Err(error) => assert_eq!(error.code(), "NATIVE_INVALID_ARGUMENT"),
            Ok(_) => panic!("cap {cap} must be refused"),
        }
    }
}

#[test]
fn a_future_stage_cap_launches_every_stage() {
    let start = monotonic_millis();
    let pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![
            stage_capped(&["echo", "--exit", "0"], Some(start + 60_000)),
            stage_capped(&["echo", "--exit", "0"], Some(start + 60_000)),
        ],
        stdin: PipelineInput::Closed,
        intent: intent(start + 120_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: None,
    })
    .expect("spawn");

    assert!(pipeline.deadline_fact().is_none());
    assert!(pipeline
        .stages()
        .iter()
        .all(|record| matches!(record.state, PipelineStageState::Launched(_))));
    let poll = poll_until_exited(&pipeline, Duration::from_secs(10));
    assert!(poll.stages.iter().all(|stage| !stage.timed_out));
}

#[test]
fn a_harvested_nonzero_exit_stops_the_graph_and_its_survivors() {
    let start = monotonic_millis();
    let cap = start + 60_000;
    let released = Arc::new(AtomicBool::new(false));
    let hook_released = Arc::clone(&released);
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![
            stage_capped(&["echo", "--exit", "3"], None),
            stage_capped(&["sentinel"], None),
            stage_capped(&["sentinel"], Some(cap)),
        ],
        stdin: PipelineInput::Pipe,
        intent: intent(start + 120_000),
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(move |index, records, stdin| {
            if index == 2 {
                assert!(
                    records[1].process().is_some(),
                    "the survivor must be launched before the gate releases"
                );
                close_stdin(stdin);
                wait_retained_exit(records, 0, 3);
                hook_released.store(true, Ordering::SeqCst);
            }
        })),
    })
    .expect("spawn");

    assert!(
        released.load(Ordering::SeqCst),
        "the release hook never ran, so the survivor ordering is unproved"
    );
    assert_eq!(
        pipeline.cause(),
        ownership_worker::PipelineCause::Failed,
        "the harvested failure is claimed before any due bound"
    );
    assert!(pipeline.deadline_fact().is_none());
    assert!(pipeline.abort_reason().is_none());
    assert_eq!(
        pipeline.termination(),
        &PipelineTermination::Succeeded,
        "a committed failure requests whole-Job termination immediately"
    );
    let poll = pipeline.poll().expect("poll");
    assert!(poll.stages[0].launched);
    assert_eq!(poll.stages[0].exit_code, Some(3));
    assert!(!poll.stages[0].timed_out);
    assert!(poll.stages[1].launched);
    assert!(
        poll.stages[1].terminated,
        "the idle survivor was live when the failure stop was requested"
    );
    assert!(!poll.stages[1].timed_out);
    assert!(!poll.stages[2].launched);
    assert!(!poll.stages[2].timed_out);
    assert!(pipeline.final_exit().expect("final exit").is_none());

    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
    pipeline.terminate().expect("idempotent retry");
}

#[test]
fn a_harvested_failure_beats_a_same_cycle_cancel_flag() {
    let start = monotonic_millis();
    let cancel = Arc::new(AtomicBool::new(false));
    let hook_cancel = Arc::clone(&cancel);
    let released = Arc::new(AtomicBool::new(false));
    let hook_released = Arc::clone(&released);
    let mut pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![stage(&["echo", "--exit", "7"]), stage(&["sentinel"])],
        stdin: PipelineInput::Pipe,
        intent: PipelineIntent {
            deadline_native_ms: start + 60_000,
            cancel: Arc::clone(&cancel),
            shutdown: Arc::new(AtomicBool::new(false)),
        },
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: Some(Arc::new(move |index, records, stdin| {
            if index == 1 {
                close_stdin(stdin);
                wait_retained_exit(records, 0, 7);
                hook_cancel.store(true, Ordering::SeqCst);
                hook_released.store(true, Ordering::SeqCst);
            }
        })),
    })
    .expect("spawn");

    assert!(
        released.load(Ordering::SeqCst),
        "the hook never observed the exit, so the same-cycle race is unproved"
    );
    assert!(
        cancel.load(Ordering::SeqCst),
        "the cancel flag must be set in the decision's cycle"
    );
    assert_eq!(
        pipeline.cause(),
        ownership_worker::PipelineCause::Failed,
        "the harvested failure is claimed before the same-cycle cancel flag"
    );
    assert!(
        pipeline.abort_reason().is_none(),
        "the failure decision is not rewritten as a cancel"
    );
    assert!(pipeline.deadline_fact().is_none());
    let poll = pipeline.poll().expect("poll");
    assert_eq!(poll.stages[0].exit_code, Some(7));
    assert!(!poll.stages[1].launched);
    assert!(wait_empty_pipeline(&pipeline, Duration::from_secs(10)));
    pipeline.terminate().expect("idempotent retry");
}

#[test]
fn an_already_committed_cancel_prevents_launch_and_the_failure() {
    let start = monotonic_millis();
    let pipeline = Pipeline::spawn(PipelineSpec {
        stages: vec![stage(&["sleep-exit", "--ms", "0", "--exit", "7"])],
        stdin: PipelineInput::Closed,
        intent: PipelineIntent {
            deadline_native_ms: start + 60_000,
            cancel: Arc::new(AtomicBool::new(true)),
            shutdown: Arc::new(AtomicBool::new(false)),
        },
        capacity: None,
        completion: CompletionMode::Strict,
        relay_segment_bytes: None,
        terminate_hook: None,
        before_stage: None,
    })
    .expect("spawn");

    assert_eq!(pipeline.cause(), ownership_worker::PipelineCause::Cancelled);
    assert_eq!(pipeline.abort_reason(), Some(AbortReason::Cancelled));
    assert!(pipeline.deadline_fact().is_none());
    let poll = pipeline.poll().expect("poll");
    assert!(!poll.stages[0].launched);
    assert_eq!(poll.stages[0].exit_code, None);
}

#[test]
fn an_unsafe_graph_bound_is_refused_before_any_child() {
    let ceiling = ownership_worker::MAX_SAFE_NATIVE_MS;
    for (graph, cap) in [(ceiling + 1, None), (ceiling, Some(ceiling + 1))] {
        let spec = PipelineSpec {
            stages: vec![stage_capped(&["sentinel"], cap)],
            stdin: PipelineInput::Closed,
            intent: intent(graph),
            capacity: None,
            completion: CompletionMode::Strict,
            relay_segment_bytes: None,
            terminate_hook: None,
            before_stage: Some(Arc::new(|_, _, _| {
                panic!("no stage may be considered after an inexact bound")
            })),
        };
        match Pipeline::spawn(spec) {
            Err(error) => assert_eq!(error.code(), "NATIVE_INVALID_ARGUMENT"),
            Ok(_) => panic!("graph {graph} cap {cap:?} must be refused"),
        }
    }
}
