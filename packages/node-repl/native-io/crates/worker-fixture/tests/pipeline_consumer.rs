#![cfg(windows)]

//! Consumer graph creation: per-stage Jobs, relay edges, explicit lane start
//! and bounded settlement. Strict remains covered by `pipeline_graph.rs`.

use std::ffi::OsString;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use ownership_core::{Environment, PipeReader, ReadOutcome, RelayPoll};
use ownership_worker::{
    pipeline_demand, CompletionMode, Pipeline, PipelineInput, PipelineIntent, PipelineSpec,
    PipelineStageSpec,
};

const PATTERN_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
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

fn intent(deadline_native_ms: u64) -> PipelineIntent {
    PipelineIntent {
        deadline_native_ms,
        cancel: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        shutdown: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    }
}

fn consumer_spec(stages: Vec<PipelineStageSpec>) -> PipelineSpec {
    PipelineSpec {
        stages,
        stdin: PipelineInput::Closed,
        intent: intent(ownership_core::monotonic_millis().saturating_add(60_000)),
        completion: CompletionMode::Consumer,
        relay_segment_bytes: Some(65_536),
        capacity: None,
        before_stage: None,
        terminate_hook: None,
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

fn read_all(mut reader: PipeReader, limit: Duration) -> Vec<u8> {
    let mut out = Vec::new();
    let deadline = Instant::now() + limit;
    loop {
        match reader
            .read(65_536, Instant::now() + Duration::from_millis(200))
            .expect("read")
        {
            ReadOutcome::Data(bytes) => out.extend_from_slice(&bytes),
            ReadOutcome::Eof => return out,
            ReadOutcome::Timeout => assert!(Instant::now() < deadline, "capture never reached EOF"),
        }
    }
}

#[test]
fn a_consumer_graph_creates_stage_jobs_and_one_relay_per_edge() {
    let pipeline = Pipeline::spawn(consumer_spec(vec![
        stage(&["sentinel"]),
        stage(&["sentinel"]),
    ]))
    .expect("consumer spawn");
    let parts = pipeline.into_parts();
    assert_eq!(parts.stages.len(), 2);
    assert_eq!(parts.relays.len(), 1, "E=N-1 relay edges");
    for index in 0..2 {
        let record = &parts.stages[index];
        let job = record.job.as_ref().expect("consumer stage Job");
        let process = record.process().expect("launched root");
        assert!(
            job.contains_process(process).expect("stage membership"),
            "stage {index} root belongs to its exact stage Job"
        );
        assert!(
            parts
                .job
                .contains_process(process)
                .expect("graph membership"),
            "stage {index} root still belongs to the graph Job"
        );
    }
    drop(parts);
}

#[test]
fn a_consumer_graph_transfers_bytes_through_the_relay_and_settles() {
    let pipeline = Pipeline::spawn(consumer_spec(vec![
        stage(&["pattern", "--bytes", "131072"]),
        stage(&["echo", "--exit", "0"]),
    ]))
    .expect("consumer spawn");
    let ownership_worker::PipelineParts {
        job: graph_job,
        stages,
        stdout,
        stderr: _,
        stdin: _,
        failure: _,
        abort: _,
        termination: _,
        completion: _,
        stage_deadlines: _,
        decision: _,
        relays,
    } = pipeline.into_parts();
    let mut relays = relays;
    assert_eq!(relays.len(), 1);
    relays[0].start_lane().expect("start relay lane");

    let reader = thread::spawn(move || read_all(stdout, Duration::from_secs(20)));

    let deadline = Instant::now() + Duration::from_secs(20);
    let settlement = loop {
        match relays[0].poll() {
            RelayPoll::Settled(settlement) => break settlement,
            RelayPoll::AwaitingClose { .. } => assert!(relays[0].authorize_close()),
            RelayPoll::Pending { .. } | RelayPoll::Idle => {
                assert!(Instant::now() < deadline, "the relay did not settle");
                thread::sleep(Duration::from_millis(5));
            }
            other => panic!("unexpected relay state: {other:?}"),
        }
    };
    assert_eq!(settlement.read_prefix, 131_072);
    assert_eq!(settlement.written_prefix, 131_072);
    assert_eq!(settlement.retained_bytes, 0);
    assert!(settlement.discarded.is_empty());
    assert!(settlement.eof.is_some());
    assert!(settlement.error.is_none());
    assert_eq!(reader.join().expect("capture"), pattern_bytes(131_072));

    for record in &stages {
        let process = record.process().expect("launched root");
        let exit_deadline = Instant::now() + Duration::from_secs(10);
        while !process.has_exited() {
            assert!(Instant::now() < exit_deadline, "stage root did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
    drop(graph_job);
}

#[test]
fn consumer_demand_adds_lanes_endpoints_and_stage_jobs() {
    let strict =
        pipeline_demand(3, &PipelineInput::Closed, CompletionMode::Strict).expect("strict demand");
    assert_eq!(strict.relay_lanes, 0);
    assert_eq!(strict.io_threads, 4);
    let consumer = pipeline_demand(3, &PipelineInput::Closed, CompletionMode::Consumer)
        .expect("consumer demand");
    assert_eq!(consumer.relay_lanes, 2);
    assert_eq!(consumer.relay_endpoints, 4);
    assert_eq!(consumer.stage_jobs, 3);
    assert_eq!(consumer.io_threads, 6);
    assert_eq!(consumer.io_threads + 2, 8, "2N+2 with N=3");
}
