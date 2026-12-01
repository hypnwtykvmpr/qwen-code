#![cfg_attr(not(windows), allow(dead_code))]

//! Product native worker.
//!
//! The addon launches this process inside the broker-held outer Job and passes
//! the I9 bootstrap handles plus the IPC connection names. The worker owns one
//! kill-on-close Job per operation and every process handle it creates.
//!
//! Transport: a framed duplex control connection and a framed duplex data
//! connection to the broker. The 40-byte header, frame classes, epoch equality
//! and credit rules come from `contracts/transport.md`. The exact command
//! records are frozen in the reviewed I10 proposal.

#[cfg(not(windows))]
fn main() {
    match unix_body::run() {
        unix_body::Outcome::WindowsOnly => {
            eprintln!("node-repl-io-worker: Windows only");
            std::process::exit(3);
        }
        unix_body::Outcome::Finished => std::process::exit(0),
        unix_body::Outcome::Failed(message) => {
            eprintln!("node-repl-io-worker: {message}");
            std::process::exit(70);
        }
    }
}

mod dispatch_timing;

mod unix_frames;

#[cfg(not(windows))]
mod unix_body;

/// Test-only process seams, compiled in only by the staged `test-seams` fixture.
///
/// A product build contains neither this module nor these variable names, and
/// no MCP tool or production configuration can reach them: the values are read
/// once at worker start from the environment the fixture provisions. The clock
/// half lives in `ownership-core`, because the addon and the worker must share
/// exactly one clock. Both hosts seed the stream allocator; the stdin seed is
/// consumed by the Windows worker only.
#[cfg(feature = "test-seams")]
mod test_seams {
    /// First stream number this worker incarnation hands out (BYT-10.1).
    pub const STREAM_ALLOCATOR_START: &str = "NODE_REPL_TEST_STREAM_ALLOCATOR_START";
    /// Accepted stdin bytes an operation starts with, for the finalOffset fence
    /// at the exact ceiling (BYT-11.1). The host ledger must be seeded with the
    /// same value.
    #[cfg(windows)]
    pub const STDIN_ACCEPTED_SEED: &str = "NODE_REPL_TEST_STDIN_ACCEPTED_SEED";

    fn value(name: &str) -> Option<u64> {
        std::env::var(name).ok().and_then(|text| text.parse().ok())
    }

    pub fn stream_allocator_start() -> u64 {
        value(STREAM_ALLOCATOR_START).unwrap_or(1)
    }

    #[cfg(windows)]
    pub fn stdin_accepted_seed() -> u64 {
        value(STDIN_ACCEPTED_SEED).unwrap_or(0)
    }
}

#[cfg(windows)]
fn main() {
    match worker::run() {
        Ok(()) => std::process::exit(0),
        Err(error) => {
            eprintln!("node-repl-io-worker: {error}");
            std::process::exit(70);
        }
    }
}

#[cfg(windows)]
mod worker {
    // The services live one level up, and `#[path]` resolves against this inline
    // module's directory, so `src/worker/README.md` keeps that directory present
    // for rustfmt on every host.
    #[path = "../pipe_service.rs"]
    mod pipe_service;
    #[path = "../pipeline_service.rs"]
    mod pipeline_service;
    #[path = "../terminal_service.rs"]
    mod terminal_service;
    use std::collections::{HashMap, VecDeque};
    use std::ffi::OsString;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    use ownership_core::frame::{frame_type, Direction, FrameBuffer, FrameHeader, HEADER_LEN};
    use ownership_core::handshake::{encode_worker_hello, HelloIdentity};
    use ownership_core::{
        monotonic_millis, process_is_in_job, validate_name, AttachCheck, DuplexPipe, Environment,
        InheritedChannel, LivenessHandle, PipeDirection, PipeInstance, ReadOutcome, ReferenceEnd,
        ReferenceEnds,
    };
    use serde_json::{json, Map, Value};

    use crate::dispatch_timing::DispatchTiming;

    pub type Result<T> = std::result::Result<T, String>;

    const CONTACT_TIMEOUT_MS: u64 = 15_000;
    /// Bounded read-ahead per output direction. It decouples reading the
    /// child's pipe from the broker's acceptance, so a blocked sink cannot
    /// backpressure the producer into never exiting; a full buffer blocks.
    const OUTPUT_STAGING_BYTES: usize = 1_048_576;
    const OUTPUT_CREDIT_INITIAL: u64 = 65_536;
    const STDIN_CREDIT_INITIAL: u64 = 65_536;
    const MAX_OUT_CREDIT: u64 = 262_144;
    const MAX_RESERVATIONS: usize = 256;
    /// Same exact-JSON ceiling the broker accepts for every exact integer.
    const MAX_STREAM_NUMBER: u64 = 9_007_199_254_740_991;
    const MAX_ENDPOINT_BINDINGS: usize = 256;
    const MAX_ARGV: usize = 4096;
    const MAX_ARG: usize = 32_768;
    const MAX_ENV_KEYS: usize = 512;

    pub(crate) enum LaunchLine {
        Args(Vec<OsString>),
        Raw(OsString),
    }

    #[derive(Clone)]
    struct OwnerIdentity {
        host_id: String,
        broker_instance: String,
        session_id: String,
        generation: u64,
        incarnation: String,
    }

    struct Args {
        control_path: OsString,
        data_path: OsString,
        nonce: String,
        host: String,
        broker: String,
        session: String,
        generation: u64,
        incarnation: String,
        epoch: u64,
        hello_handle: u64,
        control_handle: u64,
        liveness_handle: u64,
    }

    fn flag(args: &[OsString], name: &str) -> Option<String> {
        args.windows(2)
            .find(|pair| pair[0].to_string_lossy() == name)
            .map(|pair| pair[1].to_string_lossy().into_owned())
    }

    fn flag_u64(args: &[OsString], name: &str) -> Option<u64> {
        flag(args, name).and_then(|value| value.parse().ok())
    }

    fn parse_args() -> Result<Args> {
        let args: Vec<OsString> = std::env::args_os().skip(1).collect();
        let required = |name: &str| flag(&args, name).ok_or_else(|| format!("missing {name}"));
        Ok(Args {
            control_path: required("--ipc-control")?.into(),
            data_path: required("--ipc-data")?.into(),
            nonce: required("--ipc-nonce")?,
            host: required("--ownership-host")?,
            broker: required("--ownership-broker")?,
            session: required("--ownership-session")?,
            generation: flag_u64(&args, "--ownership-generation").unwrap_or(1),
            incarnation: required("--ownership-incarnation")?,
            epoch: flag_u64(&args, "--ownership-epoch").unwrap_or(1),
            hello_handle: flag_u64(&args, "--ownership-hello-handle")
                .ok_or("missing --ownership-hello-handle")?,
            control_handle: flag_u64(&args, "--ownership-control-handle")
                .ok_or("missing --ownership-control-handle")?,
            liveness_handle: flag_u64(&args, "--ownership-broker-liveness-handle")
                .ok_or("missing --ownership-broker-liveness-handle")?,
        })
    }

    /// Reservation-owned synchronous instances for the reference byte transport.
    /// Dropping this value closes every instance created for the reservation.
    struct ReferenceStdio {
        stdin: Option<PipeInstance>,
        stdout: PipeInstance,
        stderr: PipeInstance,
        attached: bool,
        expected_pid: Option<u32>,
        blocked: Option<&'static str>,
    }

    impl ReferenceStdio {
        fn create(wants_stdin: bool) -> Result<Self> {
            let stdin = if wants_stdin {
                Some(PipeInstance::create(PipeDirection::Stdin).map_err(|e| e.to_string())?)
            } else {
                None
            };
            let stdout = PipeInstance::create(PipeDirection::Stdout).map_err(|e| e.to_string())?;
            let stderr = PipeInstance::create(PipeDirection::Stderr).map_err(|e| e.to_string())?;
            for name in [
                stdin.as_ref().map(PipeInstance::name),
                Some(stdout.name()),
                Some(stderr.name()),
            ]
            .into_iter()
            .flatten()
            {
                validate_name(name).map_err(|e| e.to_string())?;
            }
            Ok(Self {
                stdin,
                stdout,
                stderr,
                attached: false,
                expected_pid: None,
                blocked: None,
            })
        }

        fn directions(&self) -> Vec<&'static str> {
            let mut directions = Vec::with_capacity(3);
            if self.stdin.is_some() {
                directions.push("stdin");
            }
            directions.push("stdout");
            directions.push("stderr");
            directions
        }

        fn matches_directions(&self, requested: &[String]) -> bool {
            let expected = self.directions();
            if expected.len() != requested.len() {
                return false;
            }
            expected
                .iter()
                .all(|direction| requested.iter().any(|value| value == direction))
        }

        /// Verifies every instance and completes its connection. Idempotent for a
        /// direction that is already connected.
        fn attach(&mut self, expected_pid: u32) -> std::result::Result<(), (&'static str, String)> {
            let mut failure: Option<(&'static str, String)> = None;
            for instance in [&self.stdout, &self.stderr]
                .into_iter()
                .chain(self.stdin.iter())
            {
                let check = match instance.verify_and_connect(expected_pid) {
                    Ok(check) => check,
                    Err(error) => {
                        failure = Some(("NATIVE_ERROR", error.to_string()));
                        break;
                    }
                };
                match check {
                    AttachCheck::Connected | AttachCheck::AlreadyConnected => {}
                    AttachCheck::NotAttached => {
                        failure = Some((
                            "ENDPOINT_BUSY",
                            "the reference stdio client has not attached".to_string(),
                        ));
                        break;
                    }
                    AttachCheck::WrongClient(actual) => {
                        failure = Some((
                            "PROTOCOL_VIOLATION",
                            format!("attached client {actual} is not the expected process"),
                        ));
                        break;
                    }
                    AttachCheck::Vanished => {
                        failure = Some((
                            "ENDPOINT_CLOSED",
                            "the reference stdio client vanished".to_string(),
                        ));
                        break;
                    }
                }
            }
            if let Some((code, message)) = failure {
                // A wrong or vanished client makes this instance unusable; a
                // missing client or a native failure stays retryable.
                if code == "PROTOCOL_VIOLATION" || code == "ENDPOINT_CLOSED" {
                    self.blocked = Some(code);
                }
                return Err((code, message));
            }
            self.attached = true;
            self.expected_pid = Some(expected_pid);
            Ok(())
        }

        /// Re-checks that every instance is still held by the expected client.
        /// Attach proves a client existed; this narrows the window before the
        /// child inherits the ends.
        fn still_attached(&self) -> bool {
            let Some(expected) = self.expected_pid else {
                return false;
            };
            [&self.stdout, &self.stderr]
                .into_iter()
                .chain(self.stdin.iter())
                .all(|instance| instance.client_pid() == Some(expected))
        }

        fn into_ends(self, file_stdin: Option<ReferenceEnd>) -> ReferenceEnds {
            ReferenceEnds::new(
                file_stdin.or_else(|| self.stdin.map(PipeInstance::into_end)),
                self.stdout.into_end(),
                self.stderr.into_end(),
            )
        }
    }

    /// Allocates one stream number from the same counter process streams use.
    ///
    /// The compare-exchange loop makes the exact-JSON ceiling atomic across every
    /// caller (reserve and endpoint-open), so no number is ever wrapped or reused.
    fn allocate_stream_number(next: &AtomicU64) -> Option<u64> {
        let mut current = next.load(Ordering::SeqCst);
        loop {
            let candidate = current.max(1);
            if candidate > MAX_STREAM_NUMBER {
                return None;
            }
            match next.compare_exchange_weak(
                current,
                candidate + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Some(candidate),
                Err(observed) => current = observed,
            }
        }
    }

    /// What an absent stream number means. The allocator never reuses, so a
    /// number below the high-water mark was handed out once and its stream has
    /// since retired with its operation; a number at or past it was never
    /// allocated at all.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum AbsentStream {
        Retired,
        NeverAllocated,
    }

    fn classify_absent_stream(number: u64, high_water: u64) -> AbsentStream {
        if number < high_water {
            AbsentStream::Retired
        } else {
            AbsentStream::NeverAllocated
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct EndpointDirections {
        out: bool,
        sink: bool,
    }

    impl EndpointDirections {
        fn parse(values: &[String]) -> Option<Self> {
            let mut directions = Self {
                out: false,
                sink: false,
            };
            for value in values {
                match value.as_str() {
                    "out" if !directions.out => directions.out = true,
                    "in" if !directions.sink => directions.sink = true,
                    _ => return None,
                }
            }
            (directions.out || directions.sink).then_some(directions)
        }

        fn directions(self) -> Vec<Direction> {
            let mut directions = Vec::with_capacity(2);
            if self.out {
                directions.push(Direction::Out);
            }
            if self.sink {
                directions.push(Direction::In);
            }
            directions
        }
    }

    #[derive(Clone)]
    struct EndpointBinding {
        endpoint_id: String,
        directions: EndpointDirections,
        number: u64,
    }

    enum EndpointOpenOutcome {
        Fresh(EndpointBinding),
        Replay(EndpointBinding),
    }

    /// Bounded endpoint binding registry. Numbers are never recycled, so a
    /// release removes only the identity mapping.
    #[derive(Default)]
    struct EndpointBindings {
        by_request: HashMap<String, EndpointBinding>,
        by_endpoint: HashMap<String, String>,
    }

    impl EndpointBindings {
        fn open(
            &mut self,
            request_id: &str,
            endpoint_id: &str,
            directions: EndpointDirections,
            allocate: impl FnOnce() -> Option<u64>,
        ) -> std::result::Result<EndpointOpenOutcome, (&'static str, String)> {
            if let Some(existing) = self.by_request.get(request_id) {
                if existing.endpoint_id == endpoint_id && existing.directions == directions {
                    return Ok(EndpointOpenOutcome::Replay(existing.clone()));
                }
                return Err((
                    "REQUEST_CONFLICT",
                    "the requestId was used with a different endpoint or directions".to_string(),
                ));
            }
            if self.by_endpoint.contains_key(endpoint_id) {
                return Err((
                    "REQUEST_CONFLICT",
                    "the endpointId is already bound to another request".to_string(),
                ));
            }
            if self.by_request.len() >= MAX_ENDPOINT_BINDINGS {
                return Err((
                    "CAPACITY_EXCEEDED",
                    "the endpoint binding table is full".to_string(),
                ));
            }
            let Some(number) = allocate() else {
                return Err((
                    "STREAM_NUMBER_EXHAUSTED",
                    "the exact stream-number ceiling was reached".to_string(),
                ));
            };
            let binding = EndpointBinding {
                endpoint_id: endpoint_id.to_string(),
                directions,
                number,
            };
            self.by_request
                .insert(request_id.to_string(), binding.clone());
            self.by_endpoint
                .insert(endpoint_id.to_string(), request_id.to_string());
            Ok(EndpointOpenOutcome::Fresh(binding))
        }

        fn release(&mut self, request_id: &str, endpoint_id: &str) -> bool {
            let Some(binding) = self.by_request.get(request_id) else {
                return false;
            };
            if binding.endpoint_id != endpoint_id {
                return false;
            }
            self.by_request.remove(request_id);
            self.by_endpoint.remove(endpoint_id);
            true
        }

        fn clear(&mut self) {
            self.by_request.clear();
            self.by_endpoint.clear();
        }
    }

    struct EndpointRequest {
        request_id: String,
        endpoint_id: String,
        directions: EndpointDirections,
    }

    fn bounded_request_id(value: Option<&Value>) -> Option<String> {
        let text = value?.as_str()?;
        if text.is_empty() || text.len() > 256 || text.contains('\0') {
            return None;
        }
        Some(text.to_string())
    }

    fn parse_endpoint_request(
        value: &Value,
    ) -> std::result::Result<EndpointRequest, (&'static str, String)> {
        let Some(request_id) = bounded_request_id(value.get("requestId")) else {
            return Err((
                "ARGUMENT_INVALID",
                "endpoint-open requires a bounded requestId".to_string(),
            ));
        };
        let Some(endpoint_id) = bounded_request_id(value.get("endpointId")) else {
            return Err((
                "ARGUMENT_INVALID",
                "endpoint-open requires a bounded endpointId".to_string(),
            ));
        };
        let Some(items) = value.get("directions").and_then(Value::as_array) else {
            return Err((
                "ARGUMENT_INVALID",
                "endpoint-open requires a directions array".to_string(),
            ));
        };
        let mut directions = Vec::with_capacity(items.len());
        for item in items {
            let Some(text) = item.as_str() else {
                return Err((
                    "ARGUMENT_INVALID",
                    "directions entries must be strings".to_string(),
                ));
            };
            directions.push(text.to_string());
        }
        let Some(directions) = EndpointDirections::parse(&directions) else {
            return Err((
                "ARGUMENT_INVALID",
                "directions must be a non-empty ordered set of out/in".to_string(),
            ));
        };
        Ok(EndpointRequest {
            request_id,
            endpoint_id,
            directions,
        })
    }

    fn parse_endpoint_release(
        value: &Value,
    ) -> std::result::Result<(String, String), (&'static str, String)> {
        let Some(request_id) = bounded_request_id(value.get("requestId")) else {
            return Err((
                "ARGUMENT_INVALID",
                "endpoint-release requires a bounded requestId".to_string(),
            ));
        };
        let Some(endpoint_id) = bounded_request_id(value.get("endpointId")) else {
            return Err((
                "ARGUMENT_INVALID",
                "endpoint-release requires a bounded endpointId".to_string(),
            ));
        };
        Ok((request_id, endpoint_id))
    }

    fn send_endpoint_open(
        shared: &Arc<Shared>,
        endpoint_id: &str,
        number: u64,
        direction: Direction,
    ) -> Result<()> {
        shared.send_control(
            frame_type::OPEN,
            number,
            &json!({
                "v": 1,
                "epoch": shared.epoch,
                "kind": "open",
                "streamNumber": number,
                "operationId": Value::Null,
                "endpointId": endpoint_id,
                "direction": direction_name(direction),
                "media": "bytes",
                "owner": {
                    "hostId": shared.owner.host_id,
                    "brokerInstance": shared.owner.broker_instance,
                    "sessionId": shared.owner.session_id,
                    "generation": shared.owner.generation,
                },
                "workerIncarnation": shared.owner.incarnation,
                "kindName": if direction == Direction::In {
                    "endpoint-sink"
                } else {
                    "endpoint-source"
                },
                "halfClose": "unsupported",
                "finalOffset": Value::Null,
            }),
        )
    }

    fn endpoint_open_ack(
        shared: &Arc<Shared>,
        value: &Value,
        accepted: bool,
        binding: Option<&EndpointBinding>,
        error: Option<(&'static str, String)>,
    ) -> Result<()> {
        let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let endpoint_id = value
            .get("endpointId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let streams = match binding {
            Some(binding) => {
                let mut streams = Map::new();
                if binding.directions.out {
                    streams.insert("out".to_string(), json!(binding.number));
                }
                if binding.directions.sink {
                    streams.insert("in".to_string(), json!(binding.number));
                }
                Value::Object(streams)
            }
            None => Value::Null,
        };
        shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "endpoint-open-ack",
            "requestId": request_id,
            "endpointId": endpoint_id,
            "accepted": accepted,
            "streams": streams,
            "error": match error {
                Some((code, message)) => json!({ "code": code, "message": message }),
                None => Value::Null,
            },
        }))
    }

    fn handle_endpoint_open(shared: &Arc<Shared>, value: &Value) -> Result<()> {
        let request = match parse_endpoint_request(value) {
            Ok(request) => request,
            Err((code, message)) => {
                return endpoint_open_ack(shared, value, false, None, Some((code, message)));
            }
        };
        let outcome = {
            let mut bindings = shared
                .endpoint_bindings
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            bindings.open(
                &request.request_id,
                &request.endpoint_id,
                request.directions,
                || allocate_stream_number(&shared.next_stream),
            )
        };
        match outcome {
            Ok(EndpointOpenOutcome::Fresh(binding)) | Ok(EndpointOpenOutcome::Replay(binding)) => {
                for direction in binding.directions.directions() {
                    send_endpoint_open(shared, &binding.endpoint_id, binding.number, direction)?;
                }
                endpoint_open_ack(shared, value, true, Some(&binding), None)
            }
            Err((code, message)) => {
                endpoint_open_ack(shared, value, false, None, Some((code, message)))
            }
        }
    }

    fn handle_endpoint_release(shared: &Arc<Shared>, value: &Value) -> Result<()> {
        let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let endpoint_id = value
            .get("endpointId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let (released, error) = match parse_endpoint_release(value) {
            Ok((request_id, endpoint_id)) => {
                let released = shared
                    .endpoint_bindings
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .release(&request_id, &endpoint_id);
                (released, None)
            }
            Err((code, message)) => (false, Some((code, message))),
        };
        shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "endpoint-release-ack",
            "requestId": request_id,
            "endpointId": endpoint_id,
            "released": released,
            "error": match error {
                Some((code, message)) => json!({ "code": code, "message": message }),
                None => Value::Null,
            },
        }))
    }

    pub(crate) struct StreamState {
        operation: String,
        direction: Direction,
        number: u64,
        out_credit: AtomicU64,
        in_credit: AtomicU64,
        ack: Mutex<Option<u64>>,
        ack_cv: Condvar,
        opened: AtomicBool,
        sent_offset: AtomicU64,
    }

    pub(crate) struct OperationState {
        operation_id: String,
        job: Arc<ownership_core::Job>,
        process: Arc<ownership_core::ChildProcess>,
        stdin: Mutex<Option<ownership_core::PipeWriter>>,
        stdout: Mutex<Option<ownership_core::PipeReader>>,
        stderr: Mutex<Option<ownership_core::PipeReader>>,
        reference: bool,
        threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
        releasing: AtomicBool,
        released: AtomicBool,
        io_workers: AtomicUsize,
        streams: StreamIds,
        cancel: AtomicBool,
        terminal_sent: AtomicBool,
        output_open: AtomicUsize,
        output_done: Mutex<bool>,
        output_cv: Condvar,
        stdin_queue: Mutex<VecDeque<(u64, Vec<u8>)>>,
        stdin_cv: Condvar,
        stdin_closed: AtomicBool,
        /// When intake stopped; 0 until it does.
        stdin_closed_at: AtomicU64,
        stdin_done: AtomicBool,
        close_request: Mutex<Option<String>>,
        close_final: Mutex<Option<(String, u64)>>,
        /// The final offset a reconciled close applied, retained so a retry is
        /// answered with the same final state after the writer thread is gone.
        close_applied: Mutex<Option<u64>>,
        close_failed: Mutex<Option<FailedFenceOutcome>>,
        stdin_accepted: AtomicU64,
        stdin_written: AtomicU64,
        deadline_ms: Mutex<u64>,
        cause: Mutex<&'static str>,
        /// When `Operation::spawn` returned: the start of the first-byte
        /// interval.
        spawn_returned_at: u64,
        /// First host `open-ack` for an output stream; 0 until then.
        output_opened_at: AtomicU64,
        /// One-shot latch: the first output byte is reported once.
        first_byte_sent: AtomicBool,
        /// An output direction a cancellation interrupted: the exact bytes it
        /// read but never sent, plus the remainder drained after the tree exit.
        abandoned_stdout: AtomicU64,
        abandoned_stderr: AtomicU64,
        abort_stdout: AtomicBool,
        abort_stderr: AtomicBool,
        /// An output direction whose reads failed natively: its end is a fault,
        /// never an EOF, and the range it reports names the failure.
        fault_stdout: AtomicBool,
        fault_stderr: AtomicBool,
        /// When the broker asked to cancel; 0 until the first request.
        cancel_requested_at: AtomicU64,
        /// When forced native cleanup began; 0 while no force was needed.
        forced_at: AtomicU64,
    }

    /// Counts one live stdio worker and decrements on every exit path.
    struct IoGuard {
        state: Arc<OperationState>,
        budget: Arc<Mutex<IoBudget>>,
    }

    impl Drop for IoGuard {
        fn drop(&mut self) {
            self.state.io_workers.fetch_sub(1, Ordering::SeqCst);
            let mut budget = self.budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.live = budget.live.saturating_sub(1);
        }
    }

    fn io_guard(shared: &Arc<Shared>, state: &Arc<OperationState>) -> IoGuard {
        {
            let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.live += 1;
        }
        IoGuard {
            state: Arc::clone(state),
            budget: Arc::clone(&shared.io_budget),
        }
    }

    #[derive(Clone, Copy)]
    struct StreamIds {
        stdin: Option<u64>,
        stdout: u64,
        stderr: u64,
    }

    /// One outstanding reservation. Dropping it closes any reference instances
    /// it still owns, which is the only cleanup path for a reservation that never
    /// becomes an operation.
    struct Reservation {
        operation: String,
        streams: StreamIds,
        reference: Option<ReferenceStdio>,
        pipeline: Option<pipeline_service::PipelineReservation>,
        /// Consumed by the spawn/cleanup increments; reservation ownership exists now.
        #[allow(dead_code)]
        terminal: Option<terminal_service::TerminalReservation>,
    }

    fn open_payload(
        epoch: u64,
        owner: &OwnerIdentity,
        operation: &str,
        number: u64,
        direction: Direction,
        kind_name: &str,
    ) -> Value {
        // Terminal streams are combined, not byte-exact; every process,
        // pipeline and endpoint stream keeps byte media.
        let media = if kind_name.starts_with("terminal-") {
            "terminal"
        } else {
            "bytes"
        };
        json!({
            "v": 1,
            "epoch": epoch,
            "kind": "open",
            "streamNumber": number,
            "operationId": operation,
            "direction": direction_name(direction),
            "media": media,
            "owner": {
                "hostId": owner.host_id,
                "brokerInstance": owner.broker_instance,
                "sessionId": owner.session_id,
                "generation": owner.generation,
            },
            "workerIncarnation": owner.incarnation,
            "endpointId": null,
            "kindName": kind_name,
            "halfClose": "unsupported",
            "finalOffset": null,
        })
    }

    struct Outbox {
        priority: VecDeque<Vec<u8>>,
        ordinary: VecDeque<Vec<u8>>,
        priority_bytes: usize,
        ordinary_bytes: usize,
        /// The negotiated writer bound. Until a reserve or spawn names
        /// `limits.control` these are this worker's own constants, so an old
        /// broker that sends none keeps exactly the previous behaviour.
        ordinary_cap: usize,
        priority_cap: usize,
        negotiated: bool,
        /// Length and class of the frame the writer has popped but not yet
        /// written. Its charge stays on the budget until `complete` or
        /// `requeue`, so the bound covers queued plus in-flight frames.
        inflight: Option<(usize, bool)>,
        accepting: bool,
    }

    /// Bounded control writer queue.
    ///
    /// Native timers, cancellation and cleanup enqueue and return; the dedicated
    /// writer thread alone touches the control pipe. Priority records reserve
    /// their header and payload budget and may displace ordinary records, so a
    /// stalled JavaScript reader can never delay a deadline or cancel.
    struct ControlOutbox {
        state: Mutex<Outbox>,
        ready: Condvar,
    }

    const CONTROL_PRIORITY_BUDGET: usize = 64 * 1024;
    const CONTROL_ORDINARY_BUDGET: usize = 512 * 1024;

    impl ControlOutbox {
        fn new() -> Self {
            Self {
                state: Mutex::new(Outbox {
                    priority: VecDeque::new(),
                    ordinary: VecDeque::new(),
                    priority_bytes: 0,
                    ordinary_bytes: 0,
                    ordinary_cap: CONTROL_ORDINARY_BUDGET,
                    priority_cap: CONTROL_PRIORITY_BUDGET,
                    negotiated: false,
                    inflight: None,
                    accepting: true,
                }),
                ready: Condvar::new(),
            }
        }

        /// Applies the control bounds a reserve or spawn payload negotiated.
        ///
        /// `queueMaxBytes` bounds the whole writer queue and
        /// `priorityReserveBytes` is the priority-class share of it, so the two
        /// class caps are `queueMaxBytes - priorityReserveBytes` and
        /// `priorityReserveBytes`. The first well-formed pair replaces this
        /// worker's constants; later pairs may only narrow, because one
        /// operation must never widen a bound another operation negotiated.
        /// An absent, malformed or non-narrowing pair changes nothing.
        fn negotiate(&self, queue_max_bytes: Option<u64>, priority_reserve_bytes: Option<u64>) {
            let (Some(queue_max), Some(reserve)) = (queue_max_bytes, priority_reserve_bytes) else {
                return;
            };
            if reserve == 0 || queue_max <= reserve {
                return;
            }
            let (Ok(queue_max), Ok(reserve)) =
                (usize::try_from(queue_max), usize::try_from(reserve))
            else {
                return;
            };
            let ordinary = queue_max - reserve;
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.negotiated {
                state.ordinary_cap = state.ordinary_cap.min(ordinary);
                state.priority_cap = state.priority_cap.min(reserve);
            } else {
                state.ordinary_cap = ordinary;
                state.priority_cap = reserve;
                state.negotiated = true;
            }
        }

        /// The bounds this writer enforces, as the `limits.control` pair.
        fn effective(&self) -> (u64, u64) {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            (
                (state.ordinary_cap + state.priority_cap) as u64,
                state.priority_cap as u64,
            )
        }

        /// Queues one record or reports saturation. Frames are never dropped:
        /// every protocol fact is mandatory on this internal connection.
        fn enqueue(&self, priority: bool, frame: Vec<u8>) -> std::result::Result<(), ()> {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if !state.accepting {
                return Err(());
            }
            if priority {
                if state.priority_bytes + frame.len() > state.priority_cap {
                    return Err(());
                }
                state.priority_bytes += frame.len();
                state.priority.push_back(frame);
            } else {
                if state.ordinary_bytes + frame.len() > state.ordinary_cap {
                    return Err(());
                }
                state.ordinary_bytes += frame.len();
                state.ordinary.push_back(frame);
            }
            drop(state);
            self.ready.notify_all();
            Ok(())
        }

        fn next(&self) -> Option<(Vec<u8>, bool)> {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            loop {
                if let Some(frame) = state.priority.pop_front() {
                    debug_assert!(state.inflight.is_none(), "control frame already in flight");
                    state.inflight = Some((frame.len(), true));
                    return Some((frame, true));
                }
                if let Some(frame) = state.ordinary.pop_front() {
                    debug_assert!(state.inflight.is_none(), "control frame already in flight");
                    state.inflight = Some((frame.len(), false));
                    return Some((frame, false));
                }
                if !state.accepting {
                    return None;
                }
                let (guard, _) = self
                    .ready
                    .wait_timeout(state, Duration::from_millis(50))
                    .unwrap_or_else(|p| p.into_inner());
                state = guard;
            }
        }

        /// Releases the charge held by the frame `next` returned once its write
        /// has actually finished.
        fn complete(&self) {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((length, priority)) = state.inflight.take() {
                if priority {
                    state.priority_bytes = state.priority_bytes.saturating_sub(length);
                } else {
                    state.ordinary_bytes = state.ordinary_bytes.saturating_sub(length);
                }
            }
        }

        /// Puts an already-admitted frame back at the front after a failed
        /// write. It keeps its admission; nothing is silently discarded.
        fn requeue(&self, frame: Vec<u8>, priority: bool) {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            match state.inflight.take() {
                Some((length, held_priority)) => {
                    // The charge never left the budget; it stays with this frame.
                    debug_assert_eq!(length, frame.len(), "requeued frame changed length");
                    debug_assert_eq!(held_priority, priority, "requeued frame changed class");
                }
                None => {
                    // A frame that was never popped takes its charge now.
                    if priority {
                        state.priority_bytes += frame.len();
                    } else {
                        state.ordinary_bytes += frame.len();
                    }
                }
            }
            if priority {
                state.priority.push_front(frame);
            } else {
                state.ordinary.push_front(frame);
            }
        }

        fn pending(&self) -> usize {
            let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.priority.len() + state.ordinary.len() + usize::from(state.inflight.is_some())
        }

        /// Stops intake. Already-admitted frames are still drained by next.
        fn close(&self) {
            self.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .accepting = false;
            self.ready.notify_all();
        }
    }

    #[derive(Clone)]
    pub struct ReleaseJob {
        pub operation: String,
        pub request_id: String,
    }

    const RELEASE_QUEUE_CAPACITY: usize = 8;
    const RELEASE_ID_MAX: usize = 256;

    #[derive(Debug, PartialEq, Eq)]
    pub enum ReleaseEnqueue {
        Enqueued,
        Duplicate,
        Full,
        Invalid,
    }

    pub struct ReleaseQueue {
        jobs: VecDeque<ReleaseJob>,
        in_flight: Option<ReleaseJob>,
    }

    impl ReleaseQueue {
        fn new() -> Self {
            Self {
                jobs: VecDeque::new(),
                in_flight: None,
            }
        }

        fn enqueue(&mut self, job: ReleaseJob) -> ReleaseEnqueue {
            if job.operation.is_empty()
                || job.operation.len() > RELEASE_ID_MAX
                || job.request_id.len() > RELEASE_ID_MAX
            {
                return ReleaseEnqueue::Invalid;
            }
            let duplicate = self
                .in_flight
                .as_ref()
                .is_some_and(|entry| entry.operation == job.operation)
                || self
                    .jobs
                    .iter()
                    .any(|entry| entry.operation == job.operation);
            if duplicate {
                return ReleaseEnqueue::Duplicate;
            }
            if self.jobs.len() + usize::from(self.in_flight.is_some()) >= RELEASE_QUEUE_CAPACITY {
                return ReleaseEnqueue::Full;
            }
            self.jobs.push_back(job);
            ReleaseEnqueue::Enqueued
        }

        fn take(&mut self) -> Option<ReleaseJob> {
            if self.in_flight.is_some() {
                return None;
            }
            let job = self.jobs.pop_front()?;
            self.in_flight = Some(job.clone());
            Some(job)
        }

        fn complete(&mut self) {
            self.in_flight = None;
        }
    }

    pub struct ReleaseLane {
        queue: Mutex<ReleaseQueue>,
        cv: Condvar,
    }

    impl ReleaseLane {
        fn new() -> Self {
            Self {
                queue: Mutex::new(ReleaseQueue::new()),
                cv: Condvar::new(),
            }
        }
    }

    pub struct IoBudget {
        pub live: usize,
        pub pending: usize,
    }

    pub(crate) struct Shared {
        epoch: u64,
        owner: OwnerIdentity,
        control_reader: Mutex<DuplexPipe>,
        outbox: Arc<ControlOutbox>,
        /// The pipeline service publication boundary. Every maintenance frame
        /// goes through it, so a test driver can substitute a deterministic
        /// sink without changing production sequencing.
        publication: pipeline_service::ServiceLink,
        data_reader: Mutex<DuplexPipe>,
        data_writer: Mutex<DuplexPipe>,
        ops: Mutex<HashMap<String, Arc<OperationState>>>,
        pub pipelines: Mutex<HashMap<String, Arc<pipeline_service::PipelineState>>>,
        pub terminals: Mutex<HashMap<String, Arc<terminal_service::TerminalState>>>,
        pub launching: Mutex<HashMap<String, Arc<AtomicBool>>>,
        /// Accepted extension for an operation whose pipeline state does not exist yet.
        pub pending_deadline_extensions: Mutex<HashMap<String, u64>>,
        pub release_lane: Arc<ReleaseLane>,
        pub release_available: AtomicBool,
        streams: Mutex<HashMap<u64, Arc<StreamState>>>,
        next_stream: Arc<AtomicU64>,
        next_reservation: AtomicU64,
        reservations: Mutex<HashMap<u64, Reservation>>,
        endpoint_bindings: Mutex<EndpointBindings>,
        /// User-pipe transport state shared with the control/data loops.
        pipe: Arc<pipe_service::PipeShared>,
        /// Blocking I/O thread budget: live readers plus reserved-but-unstarted.
        pub io_budget: Arc<Mutex<IoBudget>>,
        /// Trusted broker process derived from the inherited liveness handle.
        broker_pid: Option<u32>,
        shutdown: Arc<AtomicBool>,
    }

    /// The one control-frame builder. It owns the shutdown transition so both
    /// the direct worker paths and the pipeline publication boundary refuse
    /// identically when a mandatory frame cannot be reserved.
    struct ControlSink {
        outbox: Arc<ControlOutbox>,
        epoch: u64,
        shutdown: Arc<AtomicBool>,
    }

    impl pipeline_service::StatusSink for ControlSink {
        fn control(&self, frame_type: u8, stream: u64, payload: &Value) -> bool {
            self.frame(frame_type, stream, 0, payload)
        }

        fn control_at(
            &self,
            frame_type: u8,
            stream: u64,
            byte_offset: u64,
            payload: &Value,
        ) -> bool {
            self.frame(frame_type, stream, byte_offset, payload)
        }
    }

    impl ControlSink {
        fn frame(&self, frame_type: u8, stream: u64, byte_offset: u64, payload: &Value) -> bool {
            let Ok(bytes) = serde_json::to_vec(payload) else {
                return false;
            };
            let header = FrameHeader {
                frame_type,
                direction: Direction::Out,
                stream_number: stream,
                byte_offset,
                payload_length: bytes.len() as u32,
                incarnation_epoch: self.epoch,
            };
            if header.validate_outgoing().is_err() {
                return false;
            }
            let mut buffer = Vec::with_capacity(HEADER_LEN + bytes.len());
            buffer.extend_from_slice(&header.encode());
            buffer.extend_from_slice(&bytes);
            // Priority-class frames get the reserved budget; everything else is
            // ordinary control and may be dropped when the queue is full.
            let priority = matches!(
                ownership_core::frame::class_of(frame_type),
                Some(ownership_core::frame::FrameClass::Priority)
            );
            if self.outbox.enqueue(priority, buffer).is_err() {
                // A mandatory record could not be reserved. Fail this owned
                // connection instead of losing a fact: stop intake and tear
                // down every operation.
                self.shutdown.store(true, Ordering::SeqCst);
                return false;
            }
            true
        }
    }

    impl Shared {
        fn send_control(&self, frame_type: u8, stream: u64, payload: &Value) -> Result<()> {
            if self.publication.control(frame_type, stream, payload) {
                Ok(())
            } else {
                Err("control output saturated".to_string())
            }
        }

        fn send_status(&self, payload: &Value) -> Result<()> {
            self.send_control(frame_type::STATUS, 0, payload)
        }

        fn send_data(&self, stream: &Arc<StreamState>, offset: u64, bytes: &[u8]) -> Result<()> {
            let header = FrameHeader {
                frame_type: frame_type::DATA,
                direction: stream.direction,
                stream_number: stream.number,
                byte_offset: offset,
                payload_length: bytes.len() as u32,
                incarnation_epoch: self.epoch,
            };
            header.validate_outgoing().map_err(|e| e.to_string())?;
            let mut data = self.data_writer.lock().unwrap_or_else(|p| p.into_inner());
            let mut buffer = Vec::with_capacity(HEADER_LEN + bytes.len());
            buffer.extend_from_slice(&header.encode());
            buffer.extend_from_slice(bytes);
            write_all(&mut data, &buffer)
        }

        fn send_credit(&self, stream: &Arc<StreamState>, bytes: u64) -> Result<()> {
            self.send_status(&json!({
                "v": 1,
                "epoch": self.epoch,
                "kind": "credit",
                "streamNumber": stream.number,
                "direction": direction_name(stream.direction),
                "bytes": bytes,
            }))
        }

        fn send_open(&self, stream: &Arc<StreamState>) -> Result<()> {
            let kind = if stream.direction == Direction::In {
                "process-stdin"
            } else {
                "process-output"
            };
            self.send_open_kind(stream, kind)
        }

        fn send_open_kind(&self, stream: &Arc<StreamState>, kind_name: &str) -> Result<()> {
            self.send_control(
                frame_type::OPEN,
                stream.number,
                &open_payload(
                    self.epoch,
                    &self.owner,
                    &stream.operation,
                    stream.number,
                    stream.direction,
                    kind_name,
                ),
            )
        }

        fn send_eof(&self, stream: &Arc<StreamState>, final_offset: u64) -> Result<()> {
            let header = FrameHeader {
                frame_type: frame_type::EOF,
                direction: stream.direction,
                stream_number: stream.number,
                byte_offset: final_offset,
                payload_length: 0,
                incarnation_epoch: self.epoch,
            };
            self.outbox
                .enqueue(true, header.encode().to_vec())
                .map_err(|_| {
                    self.shutdown.store(true, Ordering::SeqCst);
                    "control output saturated".to_string()
                })
        }

        fn send_error(&self, code: &str, message: &str, stream: Option<u64>) -> Result<()> {
            let mut payload = json!({
                "v": 1,
                "epoch": self.epoch,
                "kind": "error",
                "code": code,
                "message": message,
            });
            if let Some(stream) = stream {
                payload["streamNumber"] = json!(stream);
            }
            self.send_control(frame_type::ERROR, 0, &payload)
        }
    }

    fn write_all(pipe: &mut DuplexPipe, bytes: &[u8]) -> Result<()> {
        let result = pipe.write(bytes);
        match result.error {
            Some(error) => Err(error.to_string()),
            None if result.written == bytes.len() => Ok(()),
            None => Err("short pipe write".to_string()),
        }
    }

    fn direction_name(direction: Direction) -> &'static str {
        match direction {
            Direction::In => "in",
            Direction::Out => "out",
        }
    }

    fn owner_json(owner: &OwnerIdentity) -> Value {
        json!({
            "hostId": owner.host_id,
            "brokerInstance": owner.broker_instance,
            "sessionId": owner.session_id,
            "generation": owner.generation,
        })
    }

    pub fn run() -> Result<()> {
        let args = parse_args()?;
        let hello = InheritedChannel::adopt(args.hello_handle).map_err(|e| e.to_string())?;
        let _owner_control =
            InheritedChannel::adopt(args.control_handle).map_err(|e| e.to_string())?;
        let liveness = LivenessHandle::adopt(args.liveness_handle).map_err(|e| e.to_string())?;

        let identity = HelloIdentity {
            host_id: &args.host,
            broker_instance: &args.broker,
            session_id: &args.session,
            generation: args.generation,
            worker_incarnation: &args.incarnation,
            incarnation_epoch: args.epoch,
        };
        hello
            .send_line(&encode_worker_hello(&identity, process_is_in_job()))
            .map_err(|e| e.to_string())?;

        let deadline = Instant::now() + Duration::from_millis(CONTACT_TIMEOUT_MS);
        let control =
            DuplexPipe::connect(&args.control_path, deadline).map_err(|e| e.to_string())?;
        let control_writer = control.duplicate().map_err(|e| e.to_string())?;
        let data = DuplexPipe::connect(&args.data_path, deadline).map_err(|e| e.to_string())?;
        let data_reader = data.duplicate().map_err(|e| e.to_string())?;
        let outbox = Arc::new(ControlOutbox::new());
        let shutdown = Arc::new(AtomicBool::new(false));
        let pipe = Arc::new(pipe_service::PipeShared::new());
        let publication = pipeline_service::ServiceLink::new(
            args.epoch,
            Arc::clone(&shutdown),
            Arc::new(ControlSink {
                outbox: Arc::clone(&outbox),
                epoch: args.epoch,
                shutdown: Arc::clone(&shutdown),
            }),
        );

        let shared = Arc::new(Shared {
            terminals: Mutex::new(HashMap::new()),
            epoch: args.epoch,
            owner: OwnerIdentity {
                host_id: args.host.clone(),
                broker_instance: args.broker.clone(),
                session_id: args.session.clone(),
                generation: args.generation,
                incarnation: args.incarnation.clone(),
            },
            control_reader: Mutex::new(control),
            outbox: Arc::clone(&outbox),
            publication,
            data_reader: Mutex::new(data_reader),
            data_writer: Mutex::new(data),
            ops: Mutex::new(HashMap::new()),
            pipelines: Mutex::new(HashMap::new()),
            launching: Mutex::new(HashMap::new()),
            pending_deadline_extensions: Mutex::new(HashMap::new()),
            release_lane: Arc::new(ReleaseLane::new()),
            release_available: AtomicBool::new(false),
            streams: Mutex::new(HashMap::new()),
            next_stream: Arc::new(AtomicU64::new({
                #[cfg(feature = "test-seams")]
                {
                    crate::test_seams::stream_allocator_start()
                }
                #[cfg(not(feature = "test-seams"))]
                {
                    1
                }
            })),
            next_reservation: AtomicU64::new(1),
            reservations: Mutex::new(HashMap::new()),
            endpoint_bindings: Mutex::new(EndpointBindings::default()),
            pipe,
            io_budget: Arc::new(Mutex::new(IoBudget {
                live: 0,
                pending: 0,
            })),
            broker_pid: liveness.broker_pid(),
            shutdown,
        });
        start_release_lane(&shared);

        // The bounds this writer enforces until a reserve negotiates narrower
        // ones. The broker reads them from HELLO and never sends above them.
        let control_limits = outbox.effective();
        shared.send_control(
            frame_type::HELLO,
            0,
            &json!({
                "v": 1,
                "epoch": args.epoch,
                "kind": "hello",
                "protocolVersion": "1.0",
                "nonce": args.nonce,
                "hostId": args.host,
                "brokerInstance": args.broker,
                "sessionId": args.session,
                "generation": args.generation,
                "workerIncarnation": args.incarnation,
                "incarnationEpoch": args.epoch,
                "platform": { "os": "windows", "arch": if cfg!(target_arch = "aarch64") { "arm64" } else { "x64" }, "osBuild": "" },
                "capabilities": { "byteSpawn": true, "ownership": "job", "deadlineEnforcedNatively": true, "userPipes": true, "oneWayPipes": true, "pipelineStageDeadlines": 1, "pipelineConsumerRelay": 1 },
                "limits": {
                    "control": {
                        "queueMaxBytes": control_limits.0,
                        "priorityReserveBytes": control_limits.1,
                    }
                },
                "cleanup": { "scope": "job", "certainty": "supported" },
                "build": { "version": ownership_core::BUILD_VERSION, "commit": null, "targetTriple": ownership_core::TARGET_TRIPLE },
                "workerPid": ownership_core::current_pid(),
                "contained": process_is_in_job(),
            }),
        )?;

        // The data connection is bound by its own hello carrying the same nonce,
        // then carries DATA only.
        {
            let payload =
                serde_json::to_vec(&json!({ "v": 1, "epoch": args.epoch, "kind": "hello", "nonce": args.nonce, "workerIncarnation": args.incarnation, "incarnationEpoch": args.epoch }))
                    .map_err(|e| e.to_string())?;
            let header = FrameHeader {
                frame_type: frame_type::HELLO,
                direction: Direction::Out,
                stream_number: 0,
                byte_offset: 0,
                payload_length: payload.len() as u32,
                incarnation_epoch: args.epoch,
            };
            let mut data = shared.data_writer.lock().unwrap_or_else(|p| p.into_inner());
            let mut buffer = Vec::with_capacity(HEADER_LEN + payload.len());
            buffer.extend_from_slice(&header.encode());
            buffer.extend_from_slice(&payload);
            write_all(&mut data, &buffer)?;
        }

        {
            let shared = Arc::clone(&shared);
            std::thread::Builder::new()
                .name("node-repl-worker-data".to_string())
                .spawn(move || data_loop(shared))
                .map_err(|e| e.to_string())?;
        }

        pipe_service::spawn(&shared).map_err(|e| e.to_string())?;

        {
            let shared = Arc::clone(&shared);
            std::thread::Builder::new()
                .name("node-repl-worker-liveness".to_string())
                .spawn(move || loop {
                    if liveness.is_broker_gone() || shared.shutdown.load(Ordering::SeqCst) {
                        shared.shutdown.store(true, Ordering::SeqCst);
                        terminate_all(&shared);
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                })
                .map_err(|e| e.to_string())?;
        }

        {
            let outbox = Arc::clone(&outbox);
            let mut writer = control_writer;
            std::thread::Builder::new()
                .name("node-repl-worker-control-writer".to_string())
                .spawn(move || {
                    while let Some((frame, priority)) = outbox.next() {
                        if write_all(&mut writer, &frame).is_err() {
                            outbox.requeue(frame, priority);
                            break;
                        }
                        outbox.complete();
                    }
                })
                .map_err(|e| e.to_string())?;
        }

        control_loop(&shared)?;
        shared.outbox.close();
        // Give admitted control facts a bounded chance to reach the broker.
        // A failed write requeues its frame, so pending() remains honest.
        let flush_deadline = Instant::now() + Duration::from_millis(100);
        while shared.outbox.pending() > 0 && Instant::now() < flush_deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        shared.shutdown.store(true, Ordering::SeqCst);
        terminate_all(&shared);
        Ok(())
    }

    /// Reads stdin DATA frames from the data connection. Offsets must continue
    /// exactly and the payload may not exceed the credit granted to the broker.
    fn data_loop(shared: Arc<Shared>) {
        let mut buffer = FrameBuffer::new();
        loop {
            if shared.shutdown.load(Ordering::SeqCst) {
                return;
            }
            let outcome = {
                let mut data = shared.data_reader.lock().unwrap_or_else(|p| p.into_inner());
                data.read(256 * 1024, Instant::now() + Duration::from_millis(50))
            };
            match outcome {
                Ok(ReadOutcome::Timeout) => continue,
                Ok(ReadOutcome::Eof) => return,
                Ok(ReadOutcome::Data(bytes)) => {
                    if buffer.push(&bytes).is_err() {
                        shared.shutdown.store(true, Ordering::SeqCst);
                        return;
                    }
                    loop {
                        match buffer.parse_next() {
                            Ok(Some((header, payload))) => {
                                if header.incarnation_epoch != shared.epoch
                                    || header.frame_type != frame_type::DATA
                                    || header.direction != Direction::In
                                {
                                    shared.shutdown.store(true, Ordering::SeqCst);
                                    return;
                                }
                                if let Some(pair) = shared.pipe.stream(header.stream_number) {
                                    match shared.pipe.record_inbound(&pair, payload) {
                                        Ok(()) => continue,
                                        Err(code) => {
                                            pair.inbound.rejected.store(true, Ordering::SeqCst);
                                            let _ = shared.send_error(
                                                code,
                                                "inbound pipe data was rejected",
                                                Some(header.stream_number),
                                            );
                                            shared.pipe.notify_service();
                                            continue;
                                        }
                                    }
                                }
                                let Some(stream) = stream_of(&shared, header.stream_number) else {
                                    // A number the allocator once handed out
                                    // but the table no longer holds is retired:
                                    // its operation is gone, so its input is
                                    // closed â€” the worker itself is never the
                                    // price of late data. A number at or past
                                    // the high-water mark was never allocated
                                    // at all, which is the original protocol
                                    // violation.
                                    let high_water = shared.next_stream.load(Ordering::SeqCst);
                                    match classify_absent_stream(header.stream_number, high_water) {
                                        AbsentStream::Retired => {
                                            let _ = shared.send_error(
                                                "STREAM_CLOSED",
                                                "the stream is retired",
                                                Some(header.stream_number),
                                            );
                                            continue;
                                        }
                                        AbsentStream::NeverAllocated => {
                                            let _ = shared.send_error(
                                                "PROTOCOL_VIOLATION",
                                                "the stream number was never allocated",
                                                Some(header.stream_number),
                                            );
                                            shared.shutdown.store(true, Ordering::SeqCst);
                                            return;
                                        }
                                    }
                                };
                                let Some(state) = operation_of(&shared, &stream.operation) else {
                                    if let Some(pipeline) =
                                        pipeline_service::state_of(&shared, &stream.operation)
                                    {
                                        if let Err(code) = pipeline_service::accept_stdin(
                                            &shared.publication,
                                            &pipeline,
                                            &stream,
                                            header.byte_offset,
                                            &payload,
                                        ) {
                                            let _ = shared.send_error(
                                                code,
                                                "graph stdin data was rejected",
                                                Some(header.stream_number),
                                            );
                                            shared.shutdown.store(true, Ordering::SeqCst);
                                            return;
                                        }
                                    } else if let Some(terminal) =
                                        terminal_service::state_of(&shared, &stream.operation)
                                    {
                                        if let Err(code) = terminal_service::accept_stdin(
                                            &shared,
                                            &terminal,
                                            header.byte_offset,
                                            &payload,
                                        ) {
                                            let _ = shared.send_error(
                                                code,
                                                "terminal input data was rejected",
                                                Some(header.stream_number),
                                            );
                                            let _ = terminal_service::cancel(
                                                &shared,
                                                &stream.operation,
                                            );
                                        }
                                    } else {
                                        // The release race: the owner went
                                        // first and this stream entry is
                                        // moments from removal. The answer is
                                        // the same one a table miss gives â€”
                                        // never silence.
                                        let _ = shared.send_error(
                                            "STREAM_CLOSED",
                                            "the stream is retired",
                                            Some(header.stream_number),
                                        );
                                    }
                                    continue;
                                };
                                if state.reference {
                                    let _ = shared.send_error(
                                        "PROTOCOL_VIOLATION",
                                        "no stdin byte credit exists for the reference transport",
                                        Some(header.stream_number),
                                    );
                                    shared.shutdown.store(true, Ordering::SeqCst);
                                    return;
                                }
                                let expected = state.stdin_accepted.load(Ordering::SeqCst);
                                let available = stream.in_credit.load(Ordering::SeqCst);
                                if header.byte_offset != expected
                                    || payload.len() as u64 > available
                                {
                                    shared.shutdown.store(true, Ordering::SeqCst);
                                    return;
                                }
                                // Over-fence bytes are never admitted: once
                                // the close fence exists â€” pending or settled â€”
                                // input past it is refused without advancing
                                // any count.
                                let fence = state
                                    .close_final
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .as_ref()
                                    .map(|(_, offset)| *offset)
                                    .or(*state
                                        .close_applied
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner()));
                                if let Some(final_offset) = fence {
                                    if header.byte_offset.saturating_add(payload.len() as u64)
                                        > final_offset
                                    {
                                        let _ = shared.send_error(
                                            "STREAM_OFFSET_MISMATCH",
                                            "input past the close fence is refused",
                                            Some(header.stream_number),
                                        );
                                        continue;
                                    }
                                }
                                stream
                                    .in_credit
                                    .fetch_sub(payload.len() as u64, Ordering::SeqCst);
                                state
                                    .stdin_accepted
                                    .fetch_add(payload.len() as u64, Ordering::SeqCst);
                                admit_stdin_bytes(&shared, &state, header.byte_offset, payload);
                            }
                            Ok(None) => break,
                            Err(_) => {
                                shared.shutdown.store(true, Ordering::SeqCst);
                                return;
                            }
                        }
                    }
                }
                Err(_) => return,
            }
        }
    }

    /// What one stdin admission became, decided entirely inside the queue
    /// lock the writer closes and drains under.
    enum StdinAdmission {
        Queued,
        Discarded,
    }

    /// The settled check and the insertion run under the one queue lock the
    /// writer uses to close and drain: a writer finishing between the check
    /// and the insertion can no longer strand admitted bytes behind a drain
    /// that already ran. Bytes admitted after the writer is gone are accepted-
    /// discarded and named exactly, never queued: the range is the cumulative
    /// discard width the broker accounts, as the release gap names it.
    fn admit_stdin_bytes(
        shared: &Arc<Shared>,
        state: &Arc<OperationState>,
        offset: u64,
        payload: Vec<u8>,
    ) -> StdinAdmission {
        let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
        if state.stdin_done.load(Ordering::SeqCst) {
            let written = state.stdin_written.load(Ordering::SeqCst);
            let accepted_now = state.stdin_accepted.load(Ordering::SeqCst);
            drop(queue);
            let _ = shared.send_control(
                frame_type::GAP,
                0,
                &json!({
                    "v": 1, "epoch": shared.epoch, "kind": "gap",
                    "operationId": state.operation_id,
                    "streamNumber": state.streams.stdin,
                    "direction": "in",
                    "from": written,
                    "to": accepted_now,
                    "cause": "cancel-discard",
                }),
            );
            StdinAdmission::Discarded
        } else {
            queue.push_back((offset, payload));
            drop(queue);
            state.stdin_cv.notify_all();
            StdinAdmission::Queued
        }
    }

    fn control_loop(shared: &Arc<Shared>) -> Result<()> {
        let mut buffer = FrameBuffer::new();
        loop {
            if shared.shutdown.load(Ordering::SeqCst) {
                return Ok(());
            }
            let outcome = {
                let mut control = shared
                    .control_reader
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                control.read(64 * 1024, Instant::now() + Duration::from_millis(50))
            };
            match outcome {
                Ok(ReadOutcome::Timeout) => continue,
                Ok(ReadOutcome::Eof) => return Ok(()),
                Ok(ReadOutcome::Data(bytes)) => {
                    // The receipt instant for every frame this read delivered.
                    // A frame buffered from an earlier read is stamped here too,
                    // so its interval under-states receipt-to-spawn and never
                    // over-states it.
                    let received_at = monotonic_millis();
                    buffer.push(&bytes).map_err(|e| e.to_string())?;
                    while let Some((header, payload)) =
                        buffer.parse_next().map_err(|e| e.to_string())?
                    {
                        if header.incarnation_epoch != shared.epoch {
                            return Err("stale incarnation epoch".to_string());
                        }
                        if header.frame_type == frame_type::DATA {
                            let _ = shared.send_error(
                                "PROTOCOL_VIOLATION",
                                "DATA must travel on the data connection",
                                Some(header.stream_number),
                            );
                            return Err("DATA is not allowed on the control connection".to_string());
                        }
                        dispatch(shared, header, &payload, received_at)?;
                    }
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }

    /// Parse one control payload. A refusal is a string the peer can attribute
    /// to the frame it sent: an unpaired surrogate escape or any other malformed
    /// JSON is that request's failure, never the connection's.
    fn payload_json(payload: &[u8]) -> std::result::Result<Value, String> {
        serde_json::from_slice(payload)
            .map_err(|error| format!("the frame payload is not valid JSON: {error}"))
    }

    fn dispatch(
        shared: &Arc<Shared>,
        header: FrameHeader,
        payload: &[u8],
        received_at: u64,
    ) -> Result<()> {
        let value: Value = match payload_json(payload) {
            Ok(value) => value,
            // A malformed payload is one request's failure, not the
            // connection's. The frame header is intact, so the refusal names
            // the stream it addressed and the peer keeps the connection and
            // every process it still owns.
            Err(message) => {
                let _ = shared.send_error(
                    "PROTOCOL_VIOLATION",
                    &message,
                    (header.stream_number != 0).then_some(header.stream_number),
                );
                return Ok(());
            }
        };
        match header.frame_type {
            frame_type::STATUS => handle_status(shared, &value, received_at),
            frame_type::CREDIT => {
                if let Some(number) = value.get("streamNumber").and_then(Value::as_u64) {
                    if let Some(pair) = shared.pipe.stream(number) {
                        let bytes = value.get("bytes").and_then(Value::as_u64).unwrap_or(0);
                        let _ = pair.out.out_credit.try_update(
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                            |current| Some((current + bytes).min(MAX_OUT_CREDIT)),
                        );
                        pair.out.ack_cv.notify_all();
                        return Ok(());
                    }
                    if let Some(stream) = stream_of(shared, number) {
                        let bytes = value.get("bytes").and_then(Value::as_u64).unwrap_or(0);
                        let current = stream.out_credit.load(Ordering::SeqCst);
                        let granted = (current + bytes).min(MAX_OUT_CREDIT);
                        stream.out_credit.store(granted, Ordering::SeqCst);
                        stream.ack_cv.notify_all();
                    }
                }
                Ok(())
            }
            frame_type::CANCEL => {
                if let Some(operation) = value.get("operationId").and_then(Value::as_str) {
                    cancel_operation(shared, operation);
                }
                Ok(())
            }
            frame_type::CLOSE => {
                if let Some(number) = value.get("streamNumber").and_then(Value::as_u64) {
                    if let Some(stream) = stream_of(shared, number) {
                        if let Some(state) = operation_of(shared, &stream.operation) {
                            if state.reference {
                                let _ = shared.send_error(
                                    "PROTOCOL_VIOLATION",
                                    "the worker owns no stdin fence for the reference transport",
                                    Some(number),
                                );
                                return Ok(());
                            }
                            let request = value
                                .get("requestId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let final_offset = value
                                .get("finalOffset")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            let queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                            let accepted = state.stdin_accepted.load(Ordering::SeqCst);
                            let done = state.stdin_done.load(Ordering::SeqCst);
                            let pending_conflict = !done
                                && state
                                    .close_final
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .as_ref()
                                    .is_some_and(|(_, pending)| *pending != final_offset);
                            if final_offset < accepted || pending_conflict {
                                drop(queue);
                                let _ = shared.send_error(
                                    "STREAM_OFFSET_MISMATCH",
                                    "close final offset conflicts with accepted bytes or the pending fence",
                                    Some(number),
                                );
                            } else if done {
                                drop(queue);
                                // The writer thread is gone: every answer
                                // comes from the retained outcome. Queueing a
                                // new close here could never be answered and
                                // would leave the broker retransmitting
                                // forever.
                                let written = state.stdin_written.load(Ordering::SeqCst);
                                let applied = *state
                                    .close_applied
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner());
                                let failed_outcome =
                                    *state.close_failed.lock().unwrap_or_else(|p| p.into_inner());
                                let answer = done_close_answer(
                                    true,
                                    applied,
                                    failed_outcome.map(|outcome| outcome.final_offset),
                                    final_offset,
                                );
                                if matches!(answer, DoneCloseAnswer::Applied) {
                                    // The matching retry replays the applied
                                    // outcome exactly.
                                    let _ = shared.send_status(&json!({
                                        "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                                        "requestId": request,
                                        "streamNumber": number, "direction": "in",
                                        "finalOffset": final_offset,
                                        "acceptedBytes": accepted,
                                        "writtenBytes": written,
                                        "discarded": [],
                                        "fence": "applied",
                                    }));
                                } else if matches!(answer, DoneCloseAnswer::Failed) {
                                    // The failed outcome replays exactly what
                                    // it settled at: the original final offset
                                    // and its acknowledgement counters, never
                                    // the live ones and never an upgrade.
                                    let outcome = failed_outcome
                                        .expect("the failed answer implies the outcome");
                                    let _ = shared.send_status(&json!({
                                        "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                                        "requestId": request,
                                        "streamNumber": number, "direction": "in",
                                        "finalOffset": outcome.final_offset,
                                        "acceptedBytes": outcome.accepted,
                                        "writtenBytes": outcome.written,
                                        "discarded": [{ "start": outcome.written, "end": outcome.accepted }],
                                        "fence": "failed",
                                    }));
                                } else if matches!(answer, DoneCloseAnswer::Conflict) {
                                    // A different offset than the applied fence:
                                    // the established conflict.
                                    let _ = shared.send_error(
                                        "STREAM_OFFSET_MISMATCH",
                                        "close final offset conflicts with the applied fence",
                                        Some(number),
                                    );
                                } else {
                                    // No fence ever applied and the writer is
                                    // gone: the stream is closed, not queuable.
                                    let _ = shared.send_error(
                                        "STREAM_CLOSED",
                                        "the stdin stream is already closed",
                                        Some(number),
                                    );
                                }
                            } else {
                                *state
                                    .close_request
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner()) = Some(request);
                                *state.close_final.lock().unwrap_or_else(|p| p.into_inner()) =
                                    Some((String::new(), final_offset));
                                drop(queue);
                                state.stdin_cv.notify_all();
                            }
                        } else if let Some(pipeline) =
                            pipeline_service::state_of(shared, &stream.operation)
                        {
                            let request = value
                                .get("requestId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let final_offset = value
                                .get("finalOffset")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            if let Err(code) = pipeline_service::apply_close(
                                shared,
                                &pipeline,
                                number,
                                request,
                                final_offset,
                            ) {
                                let _ = shared.send_error(
                                    code,
                                    "close is not valid for this graph stream",
                                    Some(number),
                                );
                            }
                        } else if let Some(terminal) =
                            terminal_service::state_of(shared, &stream.operation)
                        {
                            let request = value
                                .get("requestId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let final_offset = value
                                .get("finalOffset")
                                .and_then(Value::as_u64)
                                .unwrap_or(0);
                            let deadline = value
                                .get("drainDeadlineNativeMs")
                                .and_then(Value::as_u64)
                                .unwrap_or_else(|| monotonic_millis() + 1_000);
                            if value.get("reservationId").and_then(Value::as_u64)
                                != Some(terminal.reservation_id)
                            {
                                let _ = shared.send_error(
                                    "REQUEST_CONFLICT",
                                    "reservationId does not match this terminal",
                                    Some(number),
                                );
                            } else if let Err(code) = terminal_service::close_stdin_frame(
                                shared,
                                &terminal,
                                &request,
                                final_offset,
                                deadline,
                            ) {
                                terminal_service::close_refusal_ack(
                                    shared,
                                    &terminal,
                                    &request,
                                    final_offset,
                                    code,
                                );
                            }
                        }
                    }
                }
                Ok(())
            }
            frame_type::DRAIN => Ok(()),
            frame_type::ERROR => {
                if let Some(operation) = value.get("operationId").and_then(Value::as_str) {
                    cancel_operation(shared, operation);
                }
                Ok(())
            }
            other => {
                let _ = shared.send_error(
                    "PROTOCOL_VIOLATION",
                    &format!("unexpected control frame type {other}"),
                    None,
                );
                Err(format!("unexpected control frame type {other}"))
            }
        }
    }

    fn stream_of(shared: &Arc<Shared>, number: u64) -> Option<Arc<StreamState>> {
        shared
            .streams
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&number)
            .cloned()
    }

    fn operation_of(shared: &Arc<Shared>, operation: &str) -> Option<Arc<OperationState>> {
        shared
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(operation)
            .cloned()
    }

    /// Carries the negotiated control-queue bounds from a reserve or spawn
    /// payload into the control writer. Absent means this worker's own
    /// constants; a later payload may only narrow what an earlier one set.
    fn apply_control_limits(shared: &Arc<Shared>, value: &Value) {
        let Some(control) = value.get("limits").and_then(|limits| limits.get("control")) else {
            return;
        };
        shared.outbox.negotiate(
            control.get("queueMaxBytes").and_then(Value::as_u64),
            control.get("priorityReserveBytes").and_then(Value::as_u64),
        );
    }

    fn handle_status(shared: &Arc<Shared>, value: &Value, received_at: u64) -> Result<()> {
        let kind = value.get("kind").and_then(Value::as_str).unwrap_or("");
        match kind {
            "reserve" => {
                apply_control_limits(shared, value);
                if value.get("terminal").is_some() {
                    terminal_service::reserve(shared, value)
                } else if value.get("graph").is_some() {
                    pipeline_service::reserve(shared, value)
                } else {
                    reserve(shared, value)
                }
            }
            "pipe-listen"
            | "pipe-accept"
            | "pipe-connect"
            | "pipe-connection-close"
            | "pipe-listener-close"
            | "pipe-cancel" => pipe_service::dispatch(shared, value),
            "endpoint-open" => handle_endpoint_open(shared, value),
            "endpoint-release" => handle_endpoint_release(shared, value),
            "stdio-attached" => handle_stdio_attached(shared, value),
            "spawn" => {
                apply_control_limits(shared, value);
                spawn(shared, value, received_at)
            }
            "spawn-pipeline" => {
                apply_control_limits(shared, value);
                pipeline_service::spawn(shared, value)
            }
            "spawn-terminal" => {
                apply_control_limits(shared, value);
                terminal_service::spawn(shared, value)
            }
            "terminal-resize" => terminal_service::terminal_resize(shared, value),
            "terminal-close" => terminal_service::terminal_close(shared, value),
            "open-ack" => {
                if let Some(number) = value.get("streamNumber").and_then(Value::as_u64) {
                    if let Some(pair) = shared.pipe.stream(number) {
                        pair.out.opened.store(true, Ordering::SeqCst);
                        pair.out.ack_cv.notify_all();
                        return Ok(());
                    }
                    if let Some(stream) = stream_of(shared, number) {
                        stream.opened.store(true, Ordering::SeqCst);
                        if let Some(state) = operation_of(shared, &stream.operation) {
                            let _ = state.output_opened_at.compare_exchange(
                                0,
                                monotonic_millis(),
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            );
                        }
                    }
                }
                Ok(())
            }
            "output-ack" => {
                if let Some(number) = value.get("streamNumber").and_then(Value::as_u64) {
                    if let Some(pair) = shared.pipe.stream(number) {
                        let accepted = value
                            .get("acceptedBytes")
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        let _ = pair.out.out_credit.try_update(
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                            |current| Some((current + accepted).min(MAX_OUT_CREDIT)),
                        );
                        *pair.out.ack.lock().unwrap_or_else(|p| p.into_inner()) = Some(accepted);
                        pair.out.ack_cv.notify_all();
                        return Ok(());
                    }
                    if let Some(stream) = stream_of(shared, number) {
                        let accepted = value
                            .get("acceptedBytes")
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        if let Some(terminal) =
                            terminal_service::state_of(shared, &stream.operation)
                        {
                            terminal_service::ack_output(&terminal, number, accepted);
                        }
                        stream.out_credit.fetch_add(accepted, Ordering::SeqCst);
                        let mut ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
                        *ack = Some(accepted);
                        drop(ack);
                        stream.ack_cv.notify_all();
                    }
                }
                Ok(())
            }
            "close-ack" => Ok(()),
            "extend-deadline" => {
                // Every extend-deadline request is answered with its requestId,
                // including malformed and absent-operation cases: the host
                // settles the request by that id, so a silent refusal is a hang.
                let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
                let operation = value.get("operationId").and_then(Value::as_str);
                let deadline = value.get("deadlineNativeMs").and_then(Value::as_u64);
                let Some(state) = operation.and_then(|operation| operation_of(shared, operation))
                else {
                    if let (Some(operation), Some(deadline)) = (operation, deadline) {
                        if let Some((accepted, now, effective, _limiting)) =
                            terminal_service::extend_deadline(shared, operation, deadline)
                        {
                            shared.send_status(&deadline_ack(
                                shared.epoch,
                                request_id,
                                operation,
                                accepted,
                                now,
                                None,
                            ))?;
                            let _ = effective;
                            return Ok(());
                        }
                        if let Some((accepted, now, effective, limiting)) =
                            pipeline_service::extend_deadline(shared, operation, deadline)
                        {
                            shared.send_status(&deadline_ack(
                                shared.epoch,
                                request_id,
                                operation,
                                accepted,
                                now,
                                Some((effective, &limiting)),
                            ))?;
                            return Ok(());
                        }
                    }
                    if let (Some(operation), Some(deadline)) = (operation, deadline) {
                        let launching = shared
                            .launching
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .contains_key(operation);
                        if launching {
                            // The pipeline state is registered only after the
                            // stages launch, so the bound is either recorded for the
                            // launch or given to a decision that already exists.
                            match pipeline_service::extend_launching(shared, operation, deadline) {
                                pipeline_service::LaunchExtension::Applied((
                                    accepted,
                                    now,
                                    effective,
                                    limiting,
                                )) => {
                                    shared.send_status(&deadline_ack(
                                        shared.epoch,
                                        request_id,
                                        operation,
                                        accepted,
                                        now,
                                        Some((effective, &limiting)),
                                    ))?;
                                }
                                pipeline_service::LaunchExtension::Recorded => {
                                    shared.send_status(&deadline_ack(
                                        shared.epoch,
                                        request_id,
                                        operation,
                                        true,
                                        deadline,
                                        None,
                                    ))?;
                                }
                            }
                            return Ok(());
                        }
                    }
                    shared.send_status(&deadline_ack(
                        shared.epoch,
                        request_id,
                        operation.unwrap_or(""),
                        false,
                        deadline.unwrap_or(0),
                        None,
                    ))?;
                    return Ok(());
                };
                let Some(deadline) = deadline else {
                    shared.send_status(&deadline_ack(
                        shared.epoch,
                        request_id,
                        &state.operation_id,
                        false,
                        0,
                        None,
                    ))?;
                    return Ok(());
                };
                let mut stored = state.deadline_ms.lock().unwrap_or_else(|p| p.into_inner());
                let accepted = one_process_extension_accepted(
                    *stored,
                    monotonic_millis(),
                    deadline,
                    state.terminal_sent.load(Ordering::SeqCst),
                );
                if accepted {
                    *stored = deadline;
                }
                let now = *stored;
                drop(stored);
                shared.send_status(&deadline_ack(
                    shared.epoch,
                    request_id,
                    &state.operation_id,
                    accepted,
                    now,
                    None,
                ))?;
                Ok(())
            }
            "cleanup-query" => {
                if let Some(operation) = value.get("operationId").and_then(Value::as_str) {
                    if let Some(reply) = terminal_service::cleanup_reply(shared, operation) {
                        reply?;
                        return Ok(());
                    }
                    shared.send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                        "operationId": operation,
                        "cleanup": cleanup_facts(shared, operation),
                    }))?;
                }
                Ok(())
            }
            "release" => {
                let Some(operation) = value.get("operationId").and_then(Value::as_str) else {
                    return Ok(());
                };
                let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
                if operation.is_empty()
                    || operation.len() > RELEASE_ID_MAX
                    || request_id.len() > RELEASE_ID_MAX
                {
                    release_uncertain(
                        shared,
                        request_id,
                        operation,
                        Some((
                            "ARGUMENT_INVALID",
                            "the release identifiers are invalid",
                            false,
                        )),
                        "release-invalid",
                    )?;
                    return Ok(());
                }
                if !shared.release_available.load(Ordering::SeqCst) {
                    release_uncertain(
                        shared,
                        request_id,
                        operation,
                        Some(("NATIVE_ERROR", "the release lane is unavailable", false)),
                        "release-lane-unavailable",
                    )?;
                    return Ok(());
                }
                let outcome = shared
                    .release_lane
                    .queue
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .enqueue(ReleaseJob {
                        operation: operation.to_string(),
                        request_id: request_id.to_string(),
                    });
                match outcome {
                    ReleaseEnqueue::Enqueued => {
                        shared.release_lane.cv.notify_one();
                    }
                    ReleaseEnqueue::Duplicate => {
                        release_uncertain(shared, request_id, operation, None, "release-in-flight")?
                    }
                    ReleaseEnqueue::Full => release_uncertain(
                        shared,
                        request_id,
                        operation,
                        Some(("CAPACITY_EXCEEDED", "the release queue is full", true)),
                        "release-queue-full",
                    )?,
                    ReleaseEnqueue::Invalid => release_uncertain(
                        shared,
                        request_id,
                        operation,
                        Some((
                            "ARGUMENT_INVALID",
                            "the release identifiers are invalid",
                            false,
                        )),
                        "release-invalid",
                    )?,
                }
                Ok(())
            }
            "terminal-interrupt" => {
                let Some(operation) = value.get("operationId").and_then(Value::as_str) else {
                    return Ok(());
                };
                let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
                if !terminal_service::interrupt(shared, operation, request_id) {
                    let _ = shared.send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "terminal-interrupt-ack",
                        "requestId": request_id, "operationId": operation,
                        "requested": false, "interrupt": "not-requested",
                        "error": {
                            "code": "OPERATION_UNKNOWN", "phase": "running",
                            "message": "no live terminal has this identity",
                            "retryable": false,
                        },
                    }));
                }
                Ok(())
            }
            "shutdown" => {
                shared.shutdown.store(true, Ordering::SeqCst);
                Ok(())
            }
            _ => {
                let _ = shared.send_error("PROTOCOL_VIOLATION", "unknown status kind", None);
                Err(format!("unknown status kind {kind}"))
            }
        }
    }

    /// True only for a broker-writable pipe. A file or a closed stdin owns no
    /// stream, no credit and no counters, so it must not be reserved as one.
    fn stdin_requested(value: &Value) -> bool {
        match value.get("stdin") {
            Some(Value::String(mode)) => mode == "pipe",
            Some(Value::Object(object)) => {
                object.get("mode").and_then(Value::as_str) == Some("pipe")
            }
            _ => false,
        }
    }

    /// Exactly one launch input is accepted: an argv array or a raw command
    /// line. Key presence decides, so a malformed raw line can never fall back
    /// to argv. Only native facts are validated here; cmd quoting is not this
    /// layer's business.
    pub(crate) fn parse_launch_line(
        value: &Value,
    ) -> std::result::Result<LaunchLine, (&'static str, &'static str)> {
        match (value.get("argv"), value.get("commandLine")) {
            (Some(_), Some(_)) => Err((
                "ARGUMENT_INVALID",
                "argv and commandLine are mutually exclusive",
            )),
            (None, None) => Err(("ARGUMENT_INVALID", "missing argv or commandLine")),
            (Some(items), None) => {
                let Some(items) = items.as_array() else {
                    return Err(("ARGUMENT_INVALID", "argv must be an array of strings"));
                };
                if items.len() > MAX_ARGV {
                    return Err(("ARGUMENT_INVALID", "argv must be an array of strings"));
                }
                let mut parsed = Vec::with_capacity(items.len());
                for item in items {
                    match item.as_str() {
                        Some(text) if text.len() <= MAX_ARG && !text.contains('\0') => {
                            parsed.push(OsString::from(text));
                        }
                        _ => {
                            return Err((
                                "ARGUMENT_INVALID",
                                "argv entries must be bounded strings without NUL",
                            ));
                        }
                    }
                }
                Ok(LaunchLine::Args(parsed))
            }
            (None, Some(line)) => {
                let Some(text) = line.as_str() else {
                    return Err(("ARGUMENT_INVALID", "commandLine must be a string"));
                };
                if text.is_empty() {
                    return Err(("ARGUMENT_INVALID", "commandLine must not be empty"));
                }
                if text.contains('\0') {
                    return Err(("ARGUMENT_NUL", "commandLine must not contain NUL"));
                }
                if text.encode_utf16().count() > ownership_worker::MAX_COMMAND_LINE_UNITS {
                    return Err((
                        "ARGUMENT_TOO_LONG",
                        "commandLine exceeds the UTF-16 capacity",
                    ));
                }
                Ok(LaunchLine::Raw(OsString::from(text)))
            }
        }
    }

    /// Pure reservation/binding check, so the identity rules are unit-testable.
    pub(crate) fn reservation_binding_ok(
        reserved_operation: &str,
        operation: &str,
        reserved_stdin: bool,
        wants_stdin: bool,
        duplicate_operation: bool,
    ) -> std::result::Result<(), &'static str> {
        if reserved_operation != operation {
            return Err("reservation belongs to another operation");
        }
        if reserved_stdin != wants_stdin {
            return Err("stdin does not match the reservation");
        }
        if duplicate_operation {
            return Err("operation already spawned");
        }
        Ok(())
    }

    /// The one-process extension rule, including the exact-JSON ceiling. The
    /// pipeline path applies the same ceiling inside its own transaction.
    fn one_process_extension_accepted(
        stored: u64,
        now: u64,
        requested: u64,
        terminal_sent: bool,
    ) -> bool {
        !terminal_sent
            && now < stored
            && requested > stored
            && requested <= ownership_worker::MAX_SAFE_NATIVE_MS
    }

    /// A deadline answer always carries the request it settles; a refusal
    /// without its id would leave the host waiting for a reply that never comes.
    fn deadline_ack(
        epoch: u64,
        request_id: &str,
        operation: &str,
        accepted: bool,
        native_deadline_ms: u64,
        effective: Option<(u64, &[usize])>,
    ) -> Value {
        let mut ack = json!({
            "v": 1, "epoch": epoch, "kind": "deadline-ack",
            "requestId": request_id,
            "operationId": operation,
            "accepted": accepted,
            "nativeDeadlineMs": native_deadline_ms,
        });
        if let Some((effective_ms, limiting)) = effective {
            ack["effectiveDeadlineNativeMs"] = json!(effective_ms);
            ack["limitingStageIndices"] = json!(limiting);
        }
        ack
    }

    fn attach_reply(
        shared: &Arc<Shared>,
        request_id: &str,
        operation: &str,
        reservation_id: Option<u64>,
        accepted: bool,
        code: &'static str,
        message: &str,
    ) -> Result<()> {
        shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "stdio-attach-ack",
            "requestId": request_id,
            "operationId": operation,
            "reservationId": reservation_id,
            "transport": "named-pipe",
            "accepted": accepted,
            "error": if accepted {
                Value::Null
            } else {
                json!({ "code": code, "message": message })
            },
        }))
    }

    /// Drops every reservation owned by an operation, closing its instances.
    fn drop_reservation_for_operation(shared: &Arc<Shared>, operation: &str) -> bool {
        let mut reservations = shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let ids: Vec<u64> = reservations
            .iter()
            .filter(|(_, entry)| entry.operation == operation)
            .map(|(id, _)| *id)
            .collect();
        let mut dropped = false;
        for id in ids {
            dropped |= reservations.remove(&id).is_some();
        }
        dropped
    }

    fn handle_stdio_attached(shared: &Arc<Shared>, value: &Value) -> Result<()> {
        let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let reservation_id = value.get("reservationId").and_then(Value::as_u64);
        let claimed_pid = value
            .get("clientPid")
            .and_then(Value::as_u64)
            .and_then(|pid| u32::try_from(pid).ok());
        let directions: Vec<String> = value
            .get("directions")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let Some(reservation_id) = reservation_id else {
            return attach_reply(
                shared,
                request_id,
                operation,
                None,
                false,
                "ARGUMENT_INVALID",
                "stdio attached requires a reservation id",
            );
        };
        // No claimed PID fallback: without the trusted broker identity the
        // reference transport is unavailable rather than weakly tied.
        let Some(expected) = shared.broker_pid else {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "CAPABILITY_UNAVAILABLE",
                "the broker process identity is not available; the reference transport is refused",
            );
        };
        if claimed_pid.is_some_and(|pid| pid != expected) {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "PROTOCOL_VIOLATION",
                "the attached client is not the broker",
            );
        }
        let mut reservations = shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(entry) = reservations.get_mut(&reservation_id) else {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "REQUEST_CONFLICT",
                "unknown reservation",
            );
        };
        if entry.operation != operation {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "REQUEST_CONFLICT",
                "reservation belongs to another operation",
            );
        }
        let Some(reference) = entry.reference.as_mut() else {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "REQUEST_CONFLICT",
                "reservation does not use the reference transport",
            );
        };
        if let Some(code) = reference.blocked {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                code,
                "the reference stdio reservation is unusable",
            );
        }
        if !reference.matches_directions(&directions) {
            return attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                "ARGUMENT_INVALID",
                "directions do not match the reservation",
            );
        }
        match reference.attach(expected) {
            Ok(()) => attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                true,
                "NONE",
                "",
            ),
            Err((code, message)) => attach_reply(
                shared,
                request_id,
                operation,
                Some(reservation_id),
                false,
                code,
                &message,
            ),
        }
    }

    fn reject_reserve(
        shared: &Arc<Shared>,
        request_id: &str,
        code: &str,
        message: &str,
    ) -> Result<()> {
        shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
            "requestId": request_id, "accepted": false,
            "error": { "code": code, "message": message },
        }))
    }

    fn reject_spawn(
        shared: &Arc<Shared>,
        request_id: &str,
        operation: &str,
        code: &str,
        message: &str,
    ) -> Result<()> {
        shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "spawn-ack",
            "requestId": request_id, "operationId": operation, "accepted": false,
            "error": { "code": code, "message": message },
        }))
    }

    fn reserve(shared: &Arc<Shared>, value: &Value) -> Result<()> {
        let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        if operation.is_empty() {
            return shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
                "requestId": request_id, "accepted": false,
                "error": { "code": "ARGUMENT_INVALID", "message": "operationId is required" },
            }));
        }
        {
            let operations = shared.ops.lock().unwrap_or_else(|p| p.into_inner());
            let pipelines = shared.pipelines.lock().unwrap_or_else(|p| p.into_inner());
            let launching = shared.launching.lock().unwrap_or_else(|p| p.into_inner());
            let reservations = shared
                .reservations
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let duplicate = operations.contains_key(operation)
                || pipelines.contains_key(operation)
                || launching.contains_key(operation)
                || reservations
                    .values()
                    .any(|entry| entry.operation == operation);
            if duplicate {
                drop(reservations);
                drop(launching);
                drop(pipelines);
                drop(operations);
                return shared.send_status(&json!({
                    "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
                    "requestId": request_id, "accepted": false,
                    "error": { "code": "REQUEST_CONFLICT", "message": "operation already reserved" },
                }));
            }
            if reservations.len() >= MAX_RESERVATIONS {
                drop(reservations);
                drop(launching);
                drop(pipelines);
                drop(operations);
                return shared.send_status(&json!({
                    "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
                    "requestId": request_id, "accepted": false,
                    "error": { "code": "CAPACITY_EXCEEDED", "message": "reservation table is full" },
                }));
            }
        }
        let wants_stdin = value
            .get("streams")
            .and_then(|s| s.get("stdin"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // The reference transport creates its private instances before it spends
        // stream numbers: a failed creation must not consume an allocation.
        let reference_bytes = value
            .get("referenceBytes")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if reference_bytes && shared.broker_pid.is_none() {
            return shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
                "requestId": request_id, "accepted": false,
                "error": {
                    "code": "CAPABILITY_UNAVAILABLE",
                    "message": "the broker process identity is not available; the reference transport is refused",
                },
            }));
        }
        let reference = if reference_bytes {
            match ReferenceStdio::create(wants_stdin) {
                Ok(reference) => Some(reference),
                Err(message) => {
                    return shared.send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
                        "requestId": request_id, "accepted": false,
                        "error": { "code": "NATIVE_ERROR", "message": message },
                    }));
                }
            }
        } else {
            None
        };
        let stdio_names = reference.as_ref().map(|reference| {
            (
                reference.stdout.name().to_string(),
                reference.stderr.name().to_string(),
                reference
                    .stdin
                    .as_ref()
                    .map(|stdin| stdin.name().to_string()),
            )
        });
        let allocate = || allocate_stream_number(&shared.next_stream);
        let stdin = if wants_stdin {
            match allocate() {
                Some(number) => Some(number),
                None => {
                    return reject_reserve(
                        shared,
                        request_id,
                        "STREAM_NUMBER_EXHAUSTED",
                        "the exact stream-number ceiling was reached",
                    );
                }
            }
        } else {
            None
        };
        let stdout = match allocate() {
            Some(number) => number,
            None => {
                return reject_reserve(
                    shared,
                    request_id,
                    "STREAM_NUMBER_EXHAUSTED",
                    "the exact stream-number ceiling was reached",
                );
            }
        };
        let stderr = match allocate() {
            Some(number) => number,
            None => {
                return reject_reserve(
                    shared,
                    request_id,
                    "STREAM_NUMBER_EXHAUSTED",
                    "the exact stream-number ceiling was reached",
                );
            }
        };
        let reservation = shared.next_reservation.fetch_add(1, Ordering::SeqCst);
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                reservation,
                Reservation {
                    operation: operation.to_string(),
                    streams: StreamIds {
                        stdin,
                        stdout,
                        stderr,
                    },
                    reference,
                    pipeline: None,
                    terminal: None,
                },
            );
        let mut ack = json!({
            "v": 1, "epoch": shared.epoch, "kind": "reserve-ack",
            "requestId": request_id, "reservationId": reservation,
            "operationId": operation,
            "streams": { "stdin": stdin, "stdout": stdout, "stderr": stderr },
            "outputCredit": {
                "stdout": { "producerBufferedBytes": OUTPUT_CREDIT_INITIAL, "maxBatchBytes": 65_536 },
                "stderr": { "producerBufferedBytes": OUTPUT_CREDIT_INITIAL, "maxBatchBytes": 65_536 }
            },
        });
        if let Some((stdout_name, stderr_name, stdin_name)) = stdio_names {
            ack["transport"] = json!("named-pipe");
            ack["stdio"] = json!({ "stdout": stdout_name, "stderr": stderr_name });
            if let Some(stdin_name) = stdin_name {
                ack["stdio"]["stdin"] = json!(stdin_name);
            }
        }
        // Test-only (BYT-11.1): the accepted prefix this input starts at, so the
        // host ledger can be seeded with the same value. Absent in a product
        // build, and the host treats an absent field as a zero prefix.
        #[cfg(feature = "test-seams")]
        if wants_stdin {
            let seed = crate::test_seams::stdin_accepted_seed();
            if seed > 0 {
                ack["stdinSeed"] = json!(seed);
            }
        }
        shared.send_status(&ack)
    }

    /// The success acknowledgement of a real spawn. The reference transport
    /// must be named in the same frame the host settles by requestId; without
    /// it the host cannot tie the ack to the reservation it belongs to.
    fn spawn_ack_ok(
        epoch: u64,
        request_id: &str,
        operation: &str,
        pid: u32,
        streams: StreamIds,
        reference: bool,
        dispatch: Option<DispatchTiming>,
    ) -> Value {
        let mut ack = json!({
            "v": 1, "epoch": epoch, "kind": "spawn-ack",
            "requestId": request_id, "operationId": operation, "accepted": true,
            "processPid": pid,
            "streams": { "stdin": streams.stdin, "stdout": streams.stdout, "stderr": streams.stderr },
        });
        if reference {
            ack["transport"] = json!("named-pipe");
        }
        if let Some(dispatch) = dispatch {
            dispatch.attach(&mut ack);
        }
        ack
    }

    fn spawn(shared: &Arc<Shared>, value: &Value, received_at: u64) -> Result<()> {
        let request_id = value.get("requestId").and_then(Value::as_str).unwrap_or("");
        let operation = value
            .get("operationId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some(reservation_id) = value.get("reservationId").and_then(Value::as_u64) else {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "missing reservationId",
            );
        };
        // Validate the exact reservation binding before removing it or touching
        // anything: same operation id, compatible stdin shape, no live operation.
        let wants_stdin = stdin_requested(value);
        let reservation = {
            let mut reservations = shared
                .reservations
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if !reservations.contains_key(&reservation_id) {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "STREAM_UNBOUND",
                    "unknown reservation",
                );
            }
            let duplicate = shared
                .ops
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(operation)
                || shared
                    .launching
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .contains_key(operation);
            let binding = {
                let entry = &reservations[&reservation_id];
                reservation_binding_ok(
                    &entry.operation,
                    operation,
                    entry.streams.stdin.is_some(),
                    wants_stdin,
                    duplicate,
                )
            };
            // A refused spawn also ends the reservation: its instances must not
            // stay listening for an operation that will never launch.
            let Some(entry) = reservations.remove(&reservation_id) else {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "STREAM_UNBOUND",
                    "unknown reservation",
                );
            };
            if let Err(message) = binding {
                drop(entry);
                let code = if message == "stdin does not match the reservation" {
                    "ARGUMENT_INVALID"
                } else {
                    "REQUEST_CONFLICT"
                };
                return reject_spawn(shared, request_id, operation, code, message);
            }
            entry
        };
        if reservation.pipeline.is_some() {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "the reservation is a graph; use spawn-pipeline",
            );
        }
        let streams = reservation.streams;
        let is_reference = reservation.reference.is_some();
        if let Some(reference) = reservation.reference.as_ref() {
            if let Some(code) = reference.blocked {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    code,
                    "the reference stdio reservation is unusable",
                );
            }
            if !reference.attached {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "ENDPOINT_BUSY",
                    "the reference stdio client has not attached",
                );
            }
            if !reference.still_attached() {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "ENDPOINT_CLOSED",
                    "the reference stdio client is no longer attached",
                );
            }
        }

        let Some(executable) = value.get("executable").and_then(Value::as_str) else {
            return reject_spawn(
                shared,
                request_id,
                operation,
                "ARGUMENT_INVALID",
                "missing executable",
            );
        };
        let (argv, command_line) = match parse_launch_line(value) {
            Ok(LaunchLine::Args(argv)) => (argv, None),
            Ok(LaunchLine::Raw(line)) => (Vec::new(), Some(line)),
            Err((code, message)) => {
                return reject_spawn(shared, request_id, operation, code, message);
            }
        };
        let cwd = value
            .get("cwd")
            .and_then(Value::as_str)
            .map(std::path::PathBuf::from);
        let environment = match value.get("env") {
            Some(Value::Object(vars)) if vars.len() <= MAX_ENV_KEYS => {
                let mut entries = Vec::with_capacity(vars.len());
                for (key, entry) in vars {
                    let Some(text) = entry.as_str() else {
                        return reject_spawn(
                            shared,
                            request_id,
                            operation,
                            "ENVIRONMENT_INVALID",
                            "environment values must be strings",
                        );
                    };
                    if key.is_empty() || key.len() > 256 || text.len() > MAX_ARG {
                        return reject_spawn(
                            shared,
                            request_id,
                            operation,
                            "ENVIRONMENT_INVALID",
                            "environment entry is out of bounds",
                        );
                    }
                    entries.push((OsString::from(key), OsString::from(text)));
                }
                let captured = Environment::Captured(entries);
                if captured.validate().is_err() {
                    return reject_spawn(
                        shared,
                        request_id,
                        operation,
                        "ENVIRONMENT_INVALID",
                        "environment entry contains NUL",
                    );
                }
                captured
            }
            _ => {
                // A captured environment is required; never silently inherit.
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "ENVIRONMENT_INVALID",
                    "a captured environment is required",
                );
            }
        };
        let stdin = match value.get("stdin") {
            // Accept both the object form and the bare contract string.
            Some(Value::String(mode)) => match mode.as_str() {
                "pipe" => ownership_worker::StdinMode::Pipe,
                _ => ownership_worker::StdinMode::Closed,
            },
            Some(Value::Object(object)) => match object.get("mode").and_then(Value::as_str) {
                Some("pipe") => ownership_worker::StdinMode::Pipe,
                Some("file") => {
                    let Some(path) = object
                        .get("path")
                        .or_else(|| object.get("file"))
                        .and_then(Value::as_str)
                    else {
                        return reject_spawn(
                            shared,
                            request_id,
                            operation,
                            "ARGUMENT_INVALID",
                            "file stdin requires path",
                        );
                    };
                    ownership_worker::StdinMode::File(std::path::PathBuf::from(path))
                }
                _ => ownership_worker::StdinMode::Closed,
            },
            _ => ownership_worker::StdinMode::Closed,
        };
        // Absent keeps the system-created console; UTF-8 is the only page a
        // caller may request.
        let console_code_page = match value.get("consoleCodePage") {
            None => None,
            Some(page) if page.as_u64() == Some(65001) => Some(65001),
            Some(_) => {
                return reject_spawn(
                    shared,
                    request_id,
                    operation,
                    "ARGUMENT_INVALID",
                    "consoleCodePage must be 65001",
                );
            }
        };
        let deadline_ms = value
            .get("deadlineNativeMs")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let now = monotonic_millis();
        if deadline_ms <= now {
            shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "spawn-ack",
                "requestId": request_id, "operationId": operation, "accepted": false,
                "error": { "code": "DEADLINE_ELAPSED", "message": "deadline already elapsed" },
            }))?;
            return Ok(());
        }

        // A file stdin is a child-owned read-only handle: opened before launch,
        // never a writable stream. On the reference transport it joins the same
        // HANDLE_LIST as the Node-owned outputs.
        let file_stdin = if is_reference {
            match &stdin {
                ownership_worker::StdinMode::File(path) => match ReferenceEnd::from_file(path) {
                    Ok(end) => Some(end),
                    Err(error) => {
                        return reject_spawn(
                            shared,
                            request_id,
                            operation,
                            error.code(),
                            error.message(),
                        );
                    }
                },
                _ => None,
            }
        } else {
            None
        };
        let launched = ownership_worker::Operation::spawn(ownership_worker::OperationSpec {
            executable: std::path::PathBuf::from(executable),
            args: argv,
            command_line,
            cwd,
            environment,
            stdin,
            reference: reservation
                .reference
                .map(|reference| reference.into_ends(file_stdin)),
            deadline_ms: Some(deadline_ms.saturating_sub(now)),
            console_code_page,
        });
        let spawn_returned_at = monotonic_millis();
        let launched = match launched {
            Ok(launched) => launched,
            Err(error) => {
                let mut ack = json!({
                    "v": 1, "epoch": shared.epoch, "kind": "spawn-ack",
                    "requestId": request_id, "operationId": operation, "accepted": false,
                    "error": { "code": error.code(), "message": error.message() },
                });
                if let Some(dispatch) =
                    DispatchTiming::measured(received_at, spawn_returned_at, "failure")
                {
                    dispatch.attach(&mut ack);
                }
                shared.send_status(&ack)?;
                return Ok(());
            }
        };
        let pid = launched.pid();

        let parts = launched.into_parts();
        let state = Arc::new(OperationState {
            operation_id: operation.to_string(),
            job: Arc::new(parts.job),
            process: Arc::new(parts.process),
            stdin: Mutex::new(parts.stdin),
            stdout: Mutex::new(parts.stdout),
            stderr: Mutex::new(parts.stderr),
            reference: parts.reference,
            threads: Mutex::new(Vec::new()),
            releasing: AtomicBool::new(false),
            released: AtomicBool::new(false),
            io_workers: AtomicUsize::new(0),
            streams,
            cancel: AtomicBool::new(false),
            terminal_sent: AtomicBool::new(false),
            output_open: AtomicUsize::new(if parts.reference { 0 } else { 2 }),
            output_done: Mutex::new(false),
            output_cv: Condvar::new(),
            stdin_queue: Mutex::new(VecDeque::new()),
            stdin_cv: Condvar::new(),
            stdin_closed: AtomicBool::new(false),
            stdin_closed_at: AtomicU64::new(0),
            stdin_done: AtomicBool::new(false),
            close_request: Mutex::new(None),
            close_final: Mutex::new(None),
            close_applied: Mutex::new(None),
            close_failed: Mutex::new(None),
            stdin_accepted: AtomicU64::new({
                #[cfg(feature = "test-seams")]
                {
                    crate::test_seams::stdin_accepted_seed()
                }
                #[cfg(not(feature = "test-seams"))]
                {
                    0
                }
            }),
            stdin_written: AtomicU64::new(0),
            deadline_ms: Mutex::new(deadline_ms),
            cause: Mutex::new("exited"),
            spawn_returned_at,
            output_opened_at: AtomicU64::new(0),
            first_byte_sent: AtomicBool::new(false),
            abandoned_stdout: AtomicU64::new(0),
            abandoned_stderr: AtomicU64::new(0),
            abort_stdout: AtomicBool::new(false),
            abort_stderr: AtomicBool::new(false),
            fault_stdout: AtomicBool::new(false),
            fault_stderr: AtomicBool::new(false),
            cancel_requested_at: AtomicU64::new(0),
            forced_at: AtomicU64::new(0),
        });
        shared
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(operation.to_string(), Arc::clone(&state));

        for (number, direction) in [
            (streams.stdout, Direction::Out),
            (streams.stderr, Direction::Out),
        ] {
            let stream = Arc::new(StreamState {
                operation: operation.to_string(),
                direction,
                number,
                out_credit: AtomicU64::new(OUTPUT_CREDIT_INITIAL),
                in_credit: AtomicU64::new(0),
                ack: Mutex::new(None),
                ack_cv: Condvar::new(),
                opened: AtomicBool::new(false),
                sent_offset: AtomicU64::new(0),
            });
            shared
                .streams
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(number, Arc::clone(&stream));
            shared.send_open(&stream)?;
        }
        if let Some(number) = streams.stdin {
            let stream = Arc::new(StreamState {
                operation: operation.to_string(),
                direction: Direction::In,
                number,
                out_credit: AtomicU64::new(0),
                in_credit: AtomicU64::new(STDIN_CREDIT_INITIAL),
                ack: Mutex::new(None),
                ack_cv: Condvar::new(),
                opened: AtomicBool::new(false),
                sent_offset: AtomicU64::new(0),
            });
            shared
                .streams
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(number, Arc::clone(&stream));
            shared.send_open(&stream)?;
            // The worker owns no stdin byte for the reference transport, so it
            // must not advertise a credit it cannot honour.
            if !is_reference {
                shared.send_credit(&stream, STDIN_CREDIT_INITIAL)?;
            }
        }

        shared.send_status(&spawn_ack_ok(
            shared.epoch,
            request_id,
            operation,
            pid,
            streams,
            is_reference,
            DispatchTiming::measured(received_at, spawn_returned_at, "success"),
        ))?;

        start_threads(shared, &state);
        Ok(())
    }

    fn start_threads(shared: &Arc<Shared>, state: &Arc<OperationState>) {
        let stdin_writer = state.stdin.lock().unwrap_or_else(|p| p.into_inner()).take();
        let stdout = state
            .stdout
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        let stderr = state
            .stderr
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        for (number, reader) in [
            (state.streams.stdout, stdout),
            (state.streams.stderr, stderr),
        ] {
            let Some(reader) = reader else {
                continue;
            };
            state.io_workers.fetch_add(1, Ordering::SeqCst);
            let guard = io_guard(shared, state);
            let shared_thread = Arc::clone(shared);
            let state_thread = Arc::clone(state);
            let handle = std::thread::Builder::new()
                .name("node-repl-worker-output".to_string())
                .spawn(move || {
                    let _guard = guard;
                    output_loop(shared_thread, state_thread, number, reader);
                });
            if let Ok(handle) = handle {
                state
                    .threads
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(handle);
            }
        }
        match stdin_writer {
            Some(writer) => {
                state.io_workers.fetch_add(1, Ordering::SeqCst);
                let guard = io_guard(shared, state);
                let shared_thread = Arc::clone(shared);
                let state_thread = Arc::clone(state);
                if let Ok(handle) = std::thread::Builder::new()
                    .name("node-repl-worker-stdin".to_string())
                    .spawn(move || {
                        let _guard = guard;
                        stdin_loop(shared_thread, state_thread, writer);
                    })
                {
                    state
                        .threads
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .push(handle);
                }
            }
            None => {
                // No writer means stdin is closed by the launch mode. There is no
                // native I/O to own or join, so the fact is already proved.
                state.stdin_done.store(true, Ordering::SeqCst);
            }
        }
        let shared_thread = Arc::clone(shared);
        let state_thread = Arc::clone(state);
        if let Ok(handle) = std::thread::Builder::new()
            .name("node-repl-worker-waiter".to_string())
            .spawn(move || waiter_loop(shared_thread, state_thread))
        {
            state
                .threads
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(handle);
        }
    }

    /// True when a read is a usable first output byte: non-empty, and stamped
    /// no earlier than the spawn return it is measured from.
    pub(crate) fn first_byte_candidate(
        bytes: &[u8],
        spawn_returned_at: u64,
        first_byte_at: u64,
    ) -> bool {
        !bytes.is_empty() && first_byte_at >= spawn_returned_at
    }

    /// Publishes the one-shot `native-first-byte` fact. No byte means no fact,
    /// and a fact that would be unordered is dropped rather than clamped.
    fn report_first_byte(
        shared: &Arc<Shared>,
        state: &Arc<OperationState>,
        number: u64,
        bytes: &[u8],
    ) {
        let first_byte_at = monotonic_millis();
        if !first_byte_candidate(bytes, state.spawn_returned_at, first_byte_at) {
            return;
        }
        if state.first_byte_sent.swap(true, Ordering::SeqCst) {
            return;
        }
        let opened_at = state.output_opened_at.load(Ordering::SeqCst);
        // One shared fact builder, so the two transports cannot drift apart.
        let Some(fact) = crate::dispatch_timing::first_byte_fact(
            &state.operation_id,
            shared.epoch,
            number,
            state.spawn_returned_at,
            opened_at,
            first_byte_at,
            false,
        ) else {
            return;
        };
        let _ = shared.send_status(&fact);
    }

    fn output_loop(
        shared: Arc<Shared>,
        state: Arc<OperationState>,
        number: u64,
        mut reader: ownership_core::PipeReader,
    ) {
        let Some(stream) = stream_of(&shared, number) else {
            return;
        };
        // Bounded read-ahead: reading the child's pipe is decoupled from the
        // broker's acceptance, so a sink that stops accepting cannot backpressure
        // the producer into never exiting. Nothing is dropped; only a full buffer
        // waits for credit.
        let limit = OUTPUT_STAGING_BYTES;
        let mut staged: Vec<u8> = Vec::new();
        let mut staged_from = stream.sent_offset.load(Ordering::SeqCst);
        let mut awaiting: Option<(usize, Instant)> = None;
        let mut seen_eof = false;
        // The broker cannot see bytes this loop holds. Report the whole staging
        // occupancy on change, throttled so a fast reader does not turn every
        // read into a frame, and once more as zero when the loop ends.
        let mut reported: Option<(usize, Instant)> = None;
        loop {
            if shared.shutdown.load(Ordering::SeqCst) {
                break;
            }
            if !stream.opened.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
            // Settle the one frame on the wire. While the broker does not answer,
            // keep draining the child so its writes still complete.
            if let Some((take, deadline)) = awaiting {
                let mut ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
                while ack.is_none() && Instant::now() < deadline {
                    if staged.len() >= limit {
                        let (guard, _) = stream
                            .ack_cv
                            .wait_timeout(ack, Duration::from_millis(50))
                            .unwrap_or_else(|p| p.into_inner());
                        ack = guard;
                        continue;
                    }
                    drop(ack);
                    match read_staged(&mut reader, limit - staged.len()) {
                        StagedRead::Data(bytes) => staged.extend_from_slice(&bytes),
                        StagedRead::Eof => seen_eof = true,
                        StagedRead::Idle => {}
                        StagedRead::Fault => {
                            // A read fault is never an EOF: the direction ends
                            // at its exact transport prefix, undeclared. The
                            // frame still on the wire is not counted: those
                            // bytes are framed and sent, neither discardable
                            // staging nor proved delivered â€” counting them
                            // would double the range past the framed prefix.
                            fault_output(
                                &state,
                                number,
                                reader,
                                fault_discard_width(staged.len(), take),
                            );
                            return;
                        }
                    }
                    ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
                }
                let accepted = ack.take();
                drop(ack);
                let Some(accepted) = accepted else {
                    abandon_output(&state, number, reader, staged.len());
                    return;
                };
                if accepted == 0 {
                    abandon_output(&state, number, reader, staged.len());
                    return;
                }
                if accepted as usize > take {
                    finish_output(&state);
                    return;
                }
                staged.drain(..accepted as usize);
                staged_from += accepted;
                stream.sent_offset.store(staged_from, Ordering::SeqCst);
                awaiting = None;
                continue;
            }
            // Send the next frame when staging and credit both allow it.
            let credit = stream.out_credit.load(Ordering::SeqCst);
            if !staged.is_empty() && credit > 0 {
                let take = staged.len().min(credit as usize);
                if shared
                    .send_data(&stream, staged_from, &staged[..take])
                    .is_err()
                {
                    finish_output(&state);
                    return;
                }
                stream.out_credit.fetch_sub(take as u64, Ordering::SeqCst);
                stream
                    .sent_offset
                    .store(staged_from + take as u64, Ordering::SeqCst);
                awaiting = Some((take, Instant::now() + Duration::from_secs(10)));
                continue;
            }
            // Room for more input, or nothing staged that can move.
            if staged.len() < limit {
                match read_staged(&mut reader, limit - staged.len()) {
                    StagedRead::Data(bytes) => {
                        report_first_byte(&shared, &state, number, &bytes);
                        staged.extend_from_slice(&bytes);
                        continue;
                    }
                    StagedRead::Eof => seen_eof = true,
                    StagedRead::Idle => {}
                    StagedRead::Fault => {
                        fault_output(&state, number, reader, staged.len());
                        return;
                    }
                }
            }
            if seen_eof && staged.is_empty() {
                report_staged(&shared, &state, number, 0, &mut reported);
                // The producer end is the exact prefix that crossed the
                // transport, so it never fences bytes the broker cannot receive.
                let _ = shared.send_eof(&stream, staged_from);
                finish_output(&state);
                return;
            }
            let ack = stream.ack.lock().unwrap_or_else(|p| p.into_inner());
            let _ = stream.ack_cv.wait_timeout(ack, Duration::from_millis(50));
            report_staged(&shared, &state, number, staged.len(), &mut reported);
        }
        report_staged(&shared, &state, number, 0, &mut reported);
        finish_output(&state);
    }

    // Diagnostics cadence: often enough to see a held buffer, rare enough that a
    // saturated control path is not asked to carry a report every few frames.
    const STAGED_REPORT_MS: u64 = 250;

    /// Reports the output bytes this loop is holding, so the broker's layer
    /// accounting can see the worker's own copy. Throttled unless the occupancy
    /// grows, and silent while nothing is held.
    fn report_staged(
        shared: &Arc<Shared>,
        state: &Arc<OperationState>,
        number: u64,
        staged: usize,
        reported: &mut Option<(usize, Instant)>,
    ) {
        let now = Instant::now();
        if let Some((last, at)) = *reported {
            if last == staged && now.duration_since(at) < Duration::from_millis(STAGED_REPORT_MS) {
                return;
            }
            if last == 0 && staged == 0 {
                return;
            }
        }
        let error = shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "worker-stats",
            "operationId": state.operation_id,
            "streamNumber": number,
            "bufferedBytes": staged,
        }));
        if error.is_err() {
            // A saturated control queue is a lost observation, not a reason to
            // abandon bytes the transport may still accept.
            return;
        }
        *reported = Some((staged, now));
    }

    enum StagedRead {
        Data(Vec<u8>),
        Eof,
        Idle,
        /// A native read failure: not an end of stream, never reported as one.
        Fault,
    }

    /// One bounded read for the staging buffer. A pipe EOF is the orderly end
    /// of the direction; a read fault is a failure, never an EOF.
    fn read_staged(reader: &mut ownership_core::PipeReader, room: usize) -> StagedRead {
        read_staged_reading(reader, room, |reader, want, timeout| {
            ownership_worker::Operation::read(reader, want, timeout)
        })
    }

    /// The staging read with its reader injectable, so a test can answer a
    /// native fault where the operating system would answer one.
    fn read_staged_reading(
        reader: &mut ownership_core::PipeReader,
        room: usize,
        read: impl FnOnce(
            &mut ownership_core::PipeReader,
            usize,
            Duration,
        ) -> ownership_core::error::Result<ReadOutcome>,
    ) -> StagedRead {
        let want = room.clamp(1, 65_536);
        match read(reader, want, Duration::from_millis(50)) {
            Ok(ReadOutcome::Data(bytes)) => StagedRead::Data(bytes),
            Ok(ReadOutcome::Timeout) => StagedRead::Idle,
            Ok(ReadOutcome::Eof) => StagedRead::Eof,
            Err(_) => StagedRead::Fault,
        }
    }

    /// Ends an output direction that a cancellation interrupted. Whatever the
    /// pipe already holds is counted before the read end closes: the direction
    /// never claims a clean end at an offset the transport never received, and
    /// closing the read end lets the child observe the broken pipe and exit.
    fn abandon_output(
        state: &Arc<OperationState>,
        number: u64,
        mut reader: ownership_core::PipeReader,
        unsent: usize,
    ) {
        let counter = if state.streams.stdout == number {
            state.abort_stdout.store(true, Ordering::SeqCst);
            &state.abandoned_stdout
        } else {
            state.abort_stderr.store(true, Ordering::SeqCst);
            &state.abandoned_stderr
        };
        counter.fetch_add(unsent as u64, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            match ownership_worker::Operation::read(&mut reader, 65_536, Duration::from_millis(50))
            {
                Ok(ReadOutcome::Data(bytes)) => {
                    counter.fetch_add(bytes.len() as u64, Ordering::SeqCst);
                }
                _ => break,
            }
        }
        drop(reader);
        finish_output(state);
    }

    /// Ends an output direction whose reads failed natively. The exact
    /// transport prefix stands; the unread tail is uncertain, so the direction
    /// is abandoned without an EOF and its record never claims complete output.
    /// The width a read fault discards: only the staged bytes never framed.
    /// The in-flight frame's bytes are inside the sent offset already â€” they
    /// are neither discardable staging nor proved delivered, and counting
    /// them again would publish a discard range reaching past the bytes the
    /// child ever wrote.
    fn fault_discard_width(staged_len: usize, in_flight: usize) -> usize {
        staged_len.saturating_sub(in_flight)
    }

    fn fault_output(
        state: &Arc<OperationState>,
        number: u64,
        reader: ownership_core::PipeReader,
        unsent: usize,
    ) {
        if state.streams.stdout == number {
            state.fault_stdout.store(true, Ordering::SeqCst);
        } else {
            state.fault_stderr.store(true, Ordering::SeqCst);
        }
        abandon_output(state, number, reader, unsent);
    }

    /// A cancellation with nothing discarded reports nothing; a read fault
    /// always publishes, zero-width at the exact prefix when nothing was
    /// counted, because the broker can only end the faulted reader at its
    /// delivered prefix when the fence arrives.
    fn abandoned_range_publishable(total: u64, faulted: bool) -> bool {
        faulted || total > 0
    }

    /// The terminal record's output completeness: an abandoned or aborted
    /// direction always forces incomplete, because bytes the consumer never
    /// saw cannot be reported as fully delivered. The reference transport owns
    /// no output direction and stays null either way.
    fn terminal_output_complete(base: &Value, aborted: bool) -> Value {
        match base {
            Value::Null => Value::Null,
            Value::Bool(true) if aborted => json!(false),
            other => other.clone(),
        }
    }

    /// Reports the exact discarded range of one abandoned output direction. Only
    /// counted bytes are named; a remainder nobody could count stays unreported
    /// rather than being guessed.
    fn abandoned_range(
        shared: &Arc<Shared>,
        state: &Arc<OperationState>,
        number: u64,
        direction: &str,
        counter: &AtomicU64,
        flag: &AtomicBool,
        fault: &AtomicBool,
    ) -> Option<Value> {
        if !flag.load(Ordering::SeqCst) {
            return None;
        }
        let total = counter.load(Ordering::SeqCst);
        let faulted = fault.load(Ordering::SeqCst);
        if !abandoned_range_publishable(total, faulted) {
            return None;
        }
        let from = stream_of(shared, number)
            .map(|stream| stream.sent_offset.load(Ordering::SeqCst))
            .unwrap_or(0);
        let range = json!({
            "streamNumber": number,
            "direction": direction,
            "from": from,
            "to": from.saturating_add(total),
            "cause": if faulted { "read-failure" } else { "cancel-discard" },
        });
        let _ = shared.send_control(frame_type::GAP, 0, &{
            let mut gap = range.clone();
            if let Value::Object(object) = &mut gap {
                object.insert("direction".to_string(), json!("out"));
                object.insert("v".to_string(), json!(1));
                object.insert("epoch".to_string(), json!(shared.epoch));
                object.insert("kind".to_string(), json!("gap"));
                object.insert("operationId".to_string(), json!(state.operation_id.clone()));
            }
            gap
        });
        Some(range)
    }

    fn abandoned_output(shared: &Arc<Shared>, state: &Arc<OperationState>) -> Vec<Value> {
        let mut ranges = Vec::new();
        for (number, direction, counter, flag, fault) in [
            (
                state.streams.stdout,
                "stdout",
                &state.abandoned_stdout,
                &state.abort_stdout,
                &state.fault_stdout,
            ),
            (
                state.streams.stderr,
                "stderr",
                &state.abandoned_stderr,
                &state.abort_stderr,
                &state.fault_stderr,
            ),
        ] {
            if let Some(range) =
                abandoned_range(shared, state, number, direction, counter, flag, fault)
            {
                ranges.push(range);
            }
        }
        ranges
    }

    fn finish_output(state: &Arc<OperationState>) {
        if state.output_open.fetch_sub(1, Ordering::SeqCst) == 1 {
            let mut done = state.output_done.lock().unwrap_or_else(|p| p.into_inner());
            *done = true;
            drop(done);
            state.output_cv.notify_all();
        }
    }

    fn stdin_loop(
        shared: Arc<Shared>,
        state: Arc<OperationState>,
        writer: ownership_core::PipeWriter,
    ) {
        let stream = state
            .streams
            .stdin
            .and_then(|number| stream_of(&shared, number));
        let mut writer = Some(writer);
        loop {
            let chunk = {
                let mut queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                loop {
                    // Close readiness is part of the wait predicate: an empty
                    // queue with a satisfied final offset must leave the wait and
                    // reach the close branch. No busy polling.
                    let close_ready = {
                        let pending = state.close_final.lock().unwrap_or_else(|p| p.into_inner());
                        match *pending {
                            Some((_, final_offset)) => {
                                state.stdin_accepted.load(Ordering::SeqCst) >= final_offset
                            }
                            None => false,
                        }
                    };
                    if !queue.is_empty()
                        || close_ready
                        || state.stdin_closed.load(Ordering::SeqCst)
                        || shared.shutdown.load(Ordering::SeqCst)
                        || state.cancel.load(Ordering::SeqCst)
                        || state.released.load(Ordering::SeqCst)
                    {
                        break;
                    }
                    let (guard, _) = state
                        .stdin_cv
                        .wait_timeout(queue, Duration::from_millis(50))
                        .unwrap_or_else(|p| p.into_inner());
                    queue = guard;
                }
                queue.pop_front()
            };
            match chunk {
                Some((offset, bytes)) => {
                    let Some(writer_ref) = writer.as_mut() else {
                        state.stdin_done.store(true, Ordering::SeqCst);
                        return;
                    };
                    let result = writer_ref.write(&bytes);
                    state
                        .stdin_written
                        .fetch_add(result.written as u64, Ordering::SeqCst);
                    if result.written > 0 {
                        if let Some(stream) = stream.as_ref() {
                            let written_total = state.stdin_written.load(Ordering::SeqCst);
                            let _ = shared.send_status(&json!({
                                "v": 1, "epoch": shared.epoch, "kind": "stdin-written",
                                "operationId": state.operation_id,
                                "streamNumber": stream.number,
                                "from": offset,
                                "to": offset + result.written as u64,
                                "writtenBytes": written_total,
                            }));
                            stream
                                .in_credit
                                .fetch_add(result.written as u64, Ordering::SeqCst);
                            let _ = shared.send_credit(stream, result.written as u64);
                        }
                    }
                    if let Some(error) = result.error {
                        // Report the exact unwritten suffix as a discarded range.
                        let discarded_from = offset + result.written as u64;
                        let discarded_to = offset + bytes.len() as u64;
                        let _ = shared.send_control(
                            frame_type::GAP,
                            0,
                            &json!({
                                "v": 1, "epoch": shared.epoch, "kind": "gap",
                                "operationId": state.operation_id,
                                "streamNumber": state.streams.stdin,
                                "direction": "in",
                                "from": discarded_from,
                                "to": discarded_to,
                                "cause": "cancel-discard",
                            }),
                        );
                        *state.cause.lock().unwrap_or_else(|p| p.into_inner()) = "failed";
                        let _ = state.job.terminate(0);
                        let _ = shared.send_error(
                            "NATIVE_ERROR",
                            &error.to_string(),
                            state.streams.stdin,
                        );
                        // Reconcile the queued tail now so cleanup cannot stay
                        // permanently queued behind a failed writer.
                        {
                            // The final clear and the done transition are one
                            // critical section: intake checks done under this
                            // same lock, so no DATA can land in the interval
                            // and queue behind a drain that already finished.
                            let mut queue =
                                state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                            queue.clear();
                            state.stdin_done.store(true, Ordering::SeqCst);
                        }
                        return;
                    }
                }
                None => {
                    // A close is applied only after every byte through its
                    // advertised final offset has been accepted and written.
                    let pending = state
                        .close_final
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone();
                    let accepted = state.stdin_accepted.load(Ordering::SeqCst);
                    if let Some((_, final_offset)) = pending {
                        if accepted < final_offset
                            && !state.stdin_closed.load(Ordering::SeqCst)
                            && !shared.shutdown.load(Ordering::SeqCst)
                            && !state.cancel.load(Ordering::SeqCst)
                        {
                            let queue = state.stdin_queue.lock().unwrap_or_else(|p| p.into_inner());
                            let _ = state
                                .stdin_cv
                                .wait_timeout(queue, Duration::from_millis(50));
                            continue;
                        }
                    }
                    let fence_satisfied = pending
                        .as_ref()
                        .map(|(_, final_offset)| accepted >= *final_offset)
                        .unwrap_or(false);
                    let stop = fence_satisfied
                        || state.stdin_closed.load(Ordering::SeqCst)
                        || shared.shutdown.load(Ordering::SeqCst)
                        || state.cancel.load(Ordering::SeqCst)
                        || state.released.load(Ordering::SeqCst);
                    if !stop {
                        continue;
                    }
                    // Only a genuinely pending close leaves a retryable fence:
                    // a writer that ended on its own never applied one.
                    let retained = pending.as_ref().map(|(_, offset)| *offset);
                    // An applied outcome exists only after exact
                    // reconciliation: every accepted byte was written and the
                    // fence is exactly its final offset. A stop satisfied by
                    // cancellation or writer closure with an unwritten suffix
                    // is a failed fence with its exact discarded range —
                    // never an applied lie.
                    let written_now = state.stdin_written.load(Ordering::SeqCst);
                    let had_pending = pending.is_some();
                    let final_offset = pending.map(|(_, offset)| offset).unwrap_or(accepted);
                    let reconciled =
                        fence_satisfied && accepted == final_offset && written_now == final_offset;
                    // The empty-queue observation, the outcome publication and
                    // the done transition are one critical section under the
                    // intake lock. A credited frame that lands after the pop
                    // is seen here and written by the loop instead of
                    // surviving the writer's exit; a retry can never observe
                    // done before its outcome exists, because the outcome is
                    // stored first and done last, inside the lock intake holds
                    // for its own settled check.
                    if !finalize_stdin_stop(
                        &state.stdin_queue,
                        &state.close_applied,
                        &state.close_failed,
                        &state.close_final,
                        &state.stdin_done,
                        reconciled,
                        retained,
                        had_pending,
                        FailedFenceOutcome {
                            final_offset,
                            accepted,
                            written: written_now,
                        },
                    ) {
                        // A frame landed after the pop: write it instead of
                        // letting it survive the writer's exit.
                        continue;
                    }
                    if let Some(writer) = writer.take() {
                        writer.close();
                    }
                    if let Some(stream) = stream.as_ref() {
                        let request = state
                            .close_request
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .clone()
                            .unwrap_or_default();
                        let _ = shared.send_status(&json!({
                            "v": 1, "epoch": shared.epoch, "kind": "close-ack",
                            "requestId": request,
                            "streamNumber": stream.number, "direction": "in",
                            "finalOffset": final_offset,
                            "acceptedBytes": accepted,
                            "writtenBytes": written_now,
                            "discarded": if reconciled { json!([]) } else { json!([{ "start": written_now, "end": accepted }]) },
                            "fence": if reconciled { "applied" } else { "failed" },
                        }));
                    }
                    return;
                }
            }
        }
    }

    /// The deadline acts only when it wins the synchronized cause transition:
    /// a cancel that landed first already owns the termination, and a second
    /// terminate plus a contradiction in the STATUS stream would misreport who
    /// ended the operation. First cause wins; the loser acts never.
    /// The stop finalization critical section, extracted for direct testing:
    /// the empty-queue observation, the outcome publication and the done
    /// transition happen under the one intake lock, in that order. A retry
    /// observing done therefore always finds its outcome already stored, and
    /// a frame that arrived after the writer's pop is reported (false) so the
    /// loop writes it instead of abandoning it.
    #[allow(clippy::too_many_arguments)]
    fn finalize_stdin_stop(
        queue: &Mutex<VecDeque<(u64, Vec<u8>)>>,
        close_applied: &Mutex<Option<u64>>,
        close_failed: &Mutex<Option<FailedFenceOutcome>>,
        close_final: &Mutex<Option<(String, u64)>>,
        done: &AtomicBool,
        reconciled: bool,
        retained: Option<u64>,
        had_pending: bool,
        failure: FailedFenceOutcome,
    ) -> bool {
        let guard = queue.lock().unwrap_or_else(|p| p.into_inner());
        if !guard.is_empty() {
            return false;
        }
        let mut pending = close_final.lock().unwrap_or_else(|p| p.into_inner());
        if pending.as_ref().map(|(_, offset)| *offset) != retained {
            return false;
        }
        if reconciled {
            *close_applied.lock().unwrap_or_else(|p| p.into_inner()) = retained;
        } else if had_pending {
            *close_failed.lock().unwrap_or_else(|p| p.into_inner()) = Some(failure);
        }
        *pending = None;
        done.store(true, Ordering::SeqCst);
        true
    }

    /// The done-stream close answer, decided in one pure place: a matching
    /// retry replays the retained outcome exactly, a mismatched offset is the
    /// established conflict, a failed fence replays with its exact discarded
    /// range, and a done stream that never held a fence is closed â€” never
    /// silently swallowed and never queueable.
    /// What a failed fence settled at: the original final offset with the
    /// accepted and written counts of its acknowledgement. Retries replay
    /// exactly this; nothing about it is recomputed from the live counters.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct FailedFenceOutcome {
        final_offset: u64,
        accepted: u64,
        written: u64,
    }

    enum DoneCloseAnswer {
        Applied,
        Failed,
        Conflict,
        Closed,
        Queuable,
    }
    fn done_close_answer(
        done: bool,
        applied: Option<u64>,
        failed: Option<u64>,
        final_offset: u64,
    ) -> DoneCloseAnswer {
        if !done {
            return DoneCloseAnswer::Queuable;
        }
        if applied == Some(final_offset) {
            DoneCloseAnswer::Applied
        } else if failed == Some(final_offset) {
            DoneCloseAnswer::Failed
        } else if applied.is_some() || failed.is_some() {
            // A changed offset after either outcome is the conflict, never a
            // replay of counters that belong to a different fence.
            DoneCloseAnswer::Conflict
        } else {
            DoneCloseAnswer::Closed
        }
    }

    fn claim_deadline_cause(cause: &Mutex<&'static str>) -> bool {
        let mut guard = cause.lock().unwrap_or_else(|p| p.into_inner());
        if *guard == "exited" {
            *guard = "deadline";
            true
        } else {
            false
        }
    }

    fn waiter_loop(shared: Arc<Shared>, state: Arc<OperationState>) {
        // Descendants this operation has ever held live, excluding the direct
        // child once it is the only remaining one. Counted from the same job
        // observations the wait itself makes; never inferred.
        let mut descendants_seen: u64 = 0;
        let mut seen_descendants = |state: &Arc<OperationState>, root_alive: bool| {
            let live = state.job.active_processes().unwrap_or(0) as u64;
            let descendants = if root_alive {
                live.saturating_sub(1)
            } else {
                live
            };
            descendants_seen = descendants_seen.max(descendants);
            descendants
        };
        let mut deadline_fired = false;
        loop {
            if state.released.load(Ordering::SeqCst) {
                return;
            }
            if shared.shutdown.load(Ordering::SeqCst) {
                *state.cause.lock().unwrap_or_else(|p| p.into_inner()) = "lost";
            }
            let deadline = *state.deadline_ms.lock().unwrap_or_else(|p| p.into_inner());
            if !deadline_fired
                && monotonic_millis() >= deadline
                && !state.terminal_sent.load(Ordering::SeqCst)
            {
                // One shot: the deadline fires once, never every poll until the
                // terminal. Native ownership is revoked first; the notification
                // is queued afterwards and can never delay the deadline. The
                // cause is claimed only while it still names a plain exit, so a
                // cancel that landed first is never overwritten â€” and this
                // deadline is never overwritten by a later cancel either.
                deadline_fired = true;
                if claim_deadline_cause(&state.cause) {
                    let _ = state.job.terminate(0);
                    let _ = shared.send_status(&json!({
                        "v": 1, "epoch": shared.epoch, "kind": "deadline",
                        "operationId": state.operation_id,
                        "atNativeMs": monotonic_millis(),
                    }));
                }
            }
            let exited = state.process.observed_exit_code().ok().flatten();
            // Sample every poll so the peak is observed, not inferred at the end.
            let _ = seen_descendants(&state, exited.is_none());
            if let Some(code) = exited {
                // The direct child has exited, so its stdin read end is gone.
                // Wake the writer and close it; descendants that inherited the
                // read end still see EOF only after this writer closes.
                close_byte_stdin(&state);
                let cause = *state.cause.lock().unwrap_or_else(|p| p.into_inner());
                let _ = shared.send_status(&json!({
                    "v": 1, "epoch": shared.epoch, "kind": "exit",
                    "operationId": state.operation_id,
                    "exitCode": code,
                    "terminated": cause == "cancelled" || cause == "deadline",
                    "atNativeMs": monotonic_millis(),
                }));
                // The worker owns no output direction for the reference
                // transport, so it reports no completeness fact and does not wait
                // for a reader it never started.
                let output_complete = if state.reference {
                    Value::Null
                } else {
                    let done = state.output_done.lock().unwrap_or_else(|p| p.into_inner());
                    let (done, _) = state
                        .output_cv
                        .wait_timeout(done, Duration::from_secs(2))
                        .unwrap_or_else(|p| p.into_inner());
                    let complete = *done;
                    drop(done);
                    json!(complete)
                };
                let _ = shared.send_control(
                    frame_type::TERMINAL,
                    0,
                    &json!({
                        "v": 1, "epoch": shared.epoch, "kind": "terminal",
                        "operationId": state.operation_id,
                    }),
                );
                // A cancelled direction ends at the exact prefix it handed to the
                // transport. The tail it never read is drained and named, so the
                // record never reports complete output over abandoned bytes.
                // The record also carries the exact discarded input range, so
                // give the writer a bounded chance to settle after the close.
                if state.cancel.load(Ordering::SeqCst)
                    && !state.reference
                    && state.streams.stdin.is_some()
                {
                    let settle = Instant::now() + Duration::from_millis(500);
                    while !state.stdin_done.load(Ordering::SeqCst) && Instant::now() < settle {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
                let descendants_live = seen_descendants(&state, false);
                let discards = abandoned_output(&shared, &state);
                let aborted = !discards.is_empty()
                    || state.abort_stdout.load(Ordering::SeqCst)
                    || state.abort_stderr.load(Ordering::SeqCst);
                let cleanup = terminal_cleanup(&state);
                let cleanup_completed_at = if cleanup["jobEmptiness"] == json!("empty")
                    && cleanup["pendingIo"] == json!("none")
                {
                    monotonic_millis()
                } else {
                    0
                };
                let mut record = json!({
                    "v": 1, "epoch": shared.epoch, "kind": "terminal-record",
                    "operationId": state.operation_id,
                    "cause": cause,
                    "cleanup": cleanup,
                    "outputComplete": terminal_output_complete(&output_complete, aborted),
                    "stdin": if state.reference || state.streams.stdin.is_none() {
                        Value::Null
                    } else if state.stdin_done.load(Ordering::SeqCst) {
                        json!({
                            "acceptedBytes": state.stdin_accepted.load(Ordering::SeqCst),
                            "writtenBytes": state.stdin_written.load(Ordering::SeqCst),
                            "discardedBytes": state.stdin_accepted.load(Ordering::SeqCst)
                                .saturating_sub(state.stdin_written.load(Ordering::SeqCst)),
                        })
                    } else {
                        Value::Null
                    },
                    "discarded": discards,
                    "descendants": descendant_facts(&state, descendants_live, descendants_seen),
                    "escalation": escalation_facts(&state, cleanup_completed_at),
                });
                if state.reference {
                    record["transport"] = json!("named-pipe");
                    record["stdioOwner"] = json!("node");
                }
                let _ = shared.send_control(frame_type::TERMINAL_RECORD, 0, &record);
                state.terminal_sent.store(true, Ordering::SeqCst);
                return;
            }
            if state.cancel_requested_at.load(Ordering::SeqCst) != 0
                && state.forced_at.load(Ordering::SeqCst) == 0
            {
                terminate_byte_job(&state);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The terminal record's descendant facts.
    ///
    /// `ownedLive` and `ownedReaped` come from the job observations the wait
    /// itself makes. The two counts a Job cannot answer need the bounded,
    /// identity-checked process-tree snapshot rather than a guess:
    ///
    /// * `detachedUncertain` counts descendants the tree still shows that the
    ///   job does not own. A descendant can leave a job or exit between the two
    ///   observations, so the count is named uncertain instead of proved.
    /// * `zombies` is zero because Windows has no zombie state and the worker
    ///   holds no descendant handle. Both are null when the observation did not
    ///   succeed or was truncated.
    fn descendant_facts(state: &Arc<OperationState>, live: u64, seen: u64) -> Value {
        let reaped = seen.saturating_sub(live);
        if seen == 0 {
            return json!({
                "ownedLive": live,
                "ownedReaped": reaped,
                "zombies": 0,
                "detachedUncertain": 0,
            });
        }
        let unknown = || {
            json!({
                "ownedLive": live,
                "ownedReaped": reaped,
                "zombies": Value::Null,
                "detachedUncertain": Value::Null,
            })
        };
        let root = state.process.pid();
        let spec = ownership_core::process_tree::ProcessTreeSpec {
            root_pid: Some(root),
            root_created_at: None,
            image_name: None,
            include_image_path: false,
            include_command_line: false,
            max_nodes: 1024,
        };
        let Ok(snapshot) = ownership_core::process_tree::query(&spec) else {
            return unknown();
        };
        if snapshot.truncated {
            return unknown();
        }
        let observed = snapshot.nodes.iter().filter(|node| node.depth >= 1).count() as u64;
        json!({
            "ownedLive": live,
            "ownedReaped": reaped,
            "zombies": 0,
            "detachedUncertain": observed.saturating_sub(live),
        })
    }

    fn terminal_cleanup(state: &Arc<OperationState>) -> Value {
        let empty = state
            .job
            .active_processes()
            .map(|count| count == 0)
            .unwrap_or(false);
        let queued = !state
            .stdin_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty();
        let stdin_open = state
            .stdin
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        let pending_io = state.io_workers.load(Ordering::SeqCst) > 0 || queued || stdin_open;
        json!({
            "termination": if state.cancel.load(Ordering::SeqCst) { "requested" } else { "not-requested" },
            "jobEmptiness": if empty { "empty" } else { "active" },
            "pendingIo": if pending_io { "pending" } else { "none" },
            "finalization": if empty && !pending_io { "complete" } else { "pending" },
        })
    }

    /// The cancellation escalation behind a termination predicate.
    ///
    /// Bytes mode has no platform graceful action: the interrupt a terminal
    /// gets does not exist for a pipe, so the step is reported unavailable with
    /// its reason and forced cleanup is invoked at once within the owned scope.
    /// A release that ends the operation before the waiter can record it still
    /// reports the same steps, so the escalation is never lost.
    fn escalation_facts(state: &Arc<OperationState>, cleanup_completed_at: u64) -> Value {
        let requested = state.cancel_requested_at.load(Ordering::SeqCst);
        if requested == 0 {
            return Value::Null;
        }
        let accepted = state.stdin_accepted.load(Ordering::SeqCst);
        let written = state.stdin_written.load(Ordering::SeqCst);
        json!({
            "gracefulAction": "unavailable",
            "gracefulDetail": "no platform graceful action for bytes mode",
            "requestedAtNativeMs": requested,
            "inputClosedAtNativeMs": state.stdin_closed_at.load(Ordering::SeqCst),
            "discardedBytes": accepted.saturating_sub(written),
            "forcedAtNativeMs": state.forced_at.load(Ordering::SeqCst),
            "forcedScope": "job",
            "cleanupCompletedAtNativeMs": cleanup_completed_at,
        })
    }

    fn cleanup_facts(shared: &Arc<Shared>, operation: &str) -> Value {
        match operation_of(shared, operation) {
            Some(state) => terminal_cleanup(&state),
            None => pipeline_service::cleanup_facts(shared, operation).unwrap_or_else(|| {
                json!({
                    "found": false,
                    "cleanup": null,
                })
            }),
        }
    }

    fn start_release_lane(shared: &Arc<Shared>) {
        {
            let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.live += 1;
        }
        let lane_shared = Arc::clone(shared);
        let started = std::thread::Builder::new()
            .name("node-repl-worker-release".to_string())
            .spawn(move || {
                struct Guard(Arc<Mutex<IoBudget>>);
                impl Drop for Guard {
                    fn drop(&mut self) {
                        let mut budget = self.0.lock().unwrap_or_else(|p| p.into_inner());
                        budget.live = budget.live.saturating_sub(1);
                    }
                }
                let _guard = Guard(Arc::clone(&lane_shared.io_budget));
                lane_shared.release_available.store(true, Ordering::SeqCst);
                loop {
                    let job = {
                        let mut queue = lane_shared
                            .release_lane
                            .queue
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        loop {
                            if lane_shared.shutdown.load(Ordering::SeqCst) {
                                break None;
                            }
                            if let Some(job) = queue.take() {
                                break Some(job);
                            }
                            let (guard, _) = lane_shared
                                .release_lane
                                .cv
                                .wait_timeout(queue, Duration::from_millis(100))
                                .unwrap_or_else(|p| p.into_inner());
                            queue = guard;
                        }
                    };
                    let Some(job) = job else {
                        break;
                    };
                    release_any(&lane_shared, &job.operation, &job.request_id);
                    lane_shared
                        .release_lane
                        .queue
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .complete();
                    lane_shared.release_lane.cv.notify_all();
                }
                lane_shared.release_available.store(false, Ordering::SeqCst);
            });
        if started.is_err() {
            let mut budget = shared.io_budget.lock().unwrap_or_else(|p| p.into_inner());
            budget.live = budget.live.saturating_sub(1);
        }
    }

    fn release_uncertain(
        shared: &Arc<Shared>,
        request_id: &str,
        operation: &str,
        error: Option<(&str, &str, bool)>,
        pending: &str,
    ) -> Result<()> {
        let mut payload = json!({
            "v": 1, "epoch": shared.epoch, "kind": "cleanup",
            "requestId": request_id, "operationId": operation,
            "found": true, "cleanup": null, "pending": [pending],
        });
        if let Some(answer) = terminal_service::cleanup_answer(shared, operation) {
            payload["cleanup"] = answer["cleanup"].clone();
            payload["terminal"] = answer["terminal"].clone();
        }
        if let Some((code, message, retryable)) = error {
            payload["error"] = json!({
                "code": code, "phase": "cleanup", "message": message,
                "retryable": retryable,
            });
        }
        shared.send_status(&payload)
    }

    fn release_any(shared: &Arc<Shared>, operation: &str, request_id: &str) {
        if operation_of(shared, operation).is_some() {
            release_operation(shared, operation, request_id);
            return;
        }
        if terminal_service::release(shared, operation, request_id) {
            return;
        }
        if pipeline_service::release(shared, operation, request_id) {
            return;
        }
        drop_reservation_for_operation(shared, operation);
        let _ = shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "cleanup",
            "requestId": request_id, "operationId": operation,
            "found": false, "cleanup": null,
        }));
    }

    fn close_byte_stdin(state: &OperationState) {
        let _ = state.stdin_closed_at.compare_exchange(
            0,
            monotonic_millis(),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        state.stdin_closed.store(true, Ordering::SeqCst);
        state.stdin_cv.notify_all();
    }

    fn terminate_byte_job(state: &OperationState) {
        // Serialize with cancellation publication and the other Job callers.
        let _cause = state.cause.lock().unwrap_or_else(|p| p.into_inner());
        if state.cancel_requested_at.load(Ordering::SeqCst) != 0 {
            close_byte_stdin(state);
            if matches!(state.job.active_processes(), Ok(0)) {
                return;
            }
            let _ = state.forced_at.compare_exchange(
                0,
                monotonic_millis(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        let _ = state.job.terminate(0);
    }

    fn cancel_operation(shared: &Arc<Shared>, operation: &str) {
        // A cancel before launch ends the reservation and closes its instances.
        drop_reservation_for_operation(shared, operation);
        if let Some(state) = operation_of(shared, operation) {
            {
                let mut cause = state.cause.lock().unwrap_or_else(|p| p.into_inner());
                if *cause == "exited" {
                    *cause = "cancelled";
                }
                let _ = state.cancel_requested_at.compare_exchange(
                    0,
                    monotonic_millis(),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                state.cancel.store(true, Ordering::SeqCst);
            }
            // The waiter owns the live cancellation. It may have exited while
            // descendants still own the Job, so cover that case here as well.
            if state.terminal_sent.load(Ordering::SeqCst) {
                terminate_byte_job(&state);
            }
        }
        let _ = terminal_service::cancel(shared, operation);
        let _ = pipeline_service::cancel(shared, operation);
    }

    fn release_operation(shared: &Arc<Shared>, operation: &str, request_id: &str) {
        if terminal_service::release(shared, operation, request_id) {
            return;
        }
        if operation_of(shared, operation).is_none()
            && pipeline_service::release(shared, operation, request_id)
        {
            return;
        }
        let Some(state) = operation_of(shared, operation) else {
            // A release before spawn ends the reservation and closes its instances.
            drop_reservation_for_operation(shared, operation);
            let _ = shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                "requestId": request_id,
                "operationId": operation, "found": false, "cleanup": null,
            }));
            return;
        };
        state.cancel.store(true, Ordering::SeqCst);
        terminate_byte_job(&state);
        // Stop intake and let the stdin writer settle before computing the exact
        // discarded range; in-flight bytes may still reach the child.
        close_byte_stdin(&state);
        let settle_deadline = Instant::now() + Duration::from_secs(2);
        while !state.stdin_done.load(Ordering::SeqCst) && Instant::now() < settle_deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let accepted = state.stdin_accepted.load(Ordering::SeqCst);
        let written = state.stdin_written.load(Ordering::SeqCst);
        let discarded = accepted.saturating_sub(written);
        if discarded > 0 {
            let _ = shared.send_control(
                frame_type::GAP,
                0,
                &json!({
                    "v": 1, "epoch": shared.epoch, "kind": "gap",
                    "operationId": state.operation_id,
                    "streamNumber": state.streams.stdin,
                    "direction": "in",
                    "from": written, "to": accepted,
                    "cause": "cancel-discard",
                }),
            );
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut empty = false;
        while Instant::now() < deadline {
            empty = state
                .job
                .active_processes()
                .map(|c| c == 0)
                .unwrap_or(false);
            let queued = !state
                .stdin_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty();
            if empty && state.io_workers.load(Ordering::SeqCst) == 0 && !queued {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let queued = !state
            .stdin_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty();
        let mut cleanup = terminal_cleanup(&state);
        let proven =
            cleanup["jobEmptiness"] == json!("empty") && cleanup["pendingIo"] == json!("none");
        if !empty || state.io_workers.load(Ordering::SeqCst) != 0 || queued || !proven {
            state.releasing.store(false, Ordering::SeqCst);
            let _ = shared.send_status(&json!({
                "v": 1, "epoch": shared.epoch, "kind": "cleanup",
                "requestId": request_id,
                "operationId": operation, "found": true,
                "cleanup": cleanup,
                "pending": ["io"],
                "facts": {
                    "jobEmpty": empty,
                    "ioWorkers": state.io_workers.load(Ordering::SeqCst),
                    "queued": queued,
                    "stdinDone": state.stdin_done.load(Ordering::SeqCst),
                    "threads": state.threads.lock().unwrap_or_else(|p| p.into_inner()).len(),
                },
            }));
            return;
        }
        cleanup["certainty"] = json!("proved");
        state.released.store(true, Ordering::SeqCst);
        state.stdin_cv.notify_all();
        // Answer as soon as the release is provable. Every fact below is already
        // observed here: the job is empty, every guarded I/O worker exited
        // (ioWorkers == 0), and nothing is queued. The handles only have to
        // unwind afterwards; joining them first made the peer wait for the
        // slowest thread's last native poll (measured up to ~1.6 s) and held
        // the session launch claim for that whole time.
        shared
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(operation);
        // The operation's stream numbers retire with it: late data for one of
        // them finds no entry and is answered STREAM_CLOSED rather than ending
        // up attributed to nothing â€” or killing the worker.
        {
            let mut streams = shared.streams.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(stdin) = state.streams.stdin {
                streams.remove(&stdin);
            }
            streams.remove(&state.streams.stdout);
            streams.remove(&state.streams.stderr);
        }
        let _ = shared.send_status(&json!({
            "v": 1, "epoch": shared.epoch, "kind": "cleanup",
            "requestId": request_id,
            "operationId": operation, "found": true,
            "facts": { "jobEmpty": true,
                       "ioWorkers": state.io_workers.load(Ordering::SeqCst),
                       "queued": false,
                       "stdinDone": state.stdin_done.load(Ordering::SeqCst),
                       "threads": state.threads.lock().unwrap_or_else(|p| p.into_inner()).len() },
            "stdin": if state.reference || state.streams.stdin.is_none() {
                Value::Null
            } else {
                json!({ "acceptedBytes": accepted, "writtenBytes": written, "discardedBytes": discarded })
            },
            "cleanup": cleanup,
            "escalation": escalation_facts(&state, monotonic_millis()),
        }));
        let threads = std::mem::take(&mut *state.threads.lock().unwrap_or_else(|p| p.into_inner()));
        for thread in threads {
            let _ = thread.join();
        }
        state.releasing.store(false, Ordering::SeqCst);
    }

    fn terminate_all(shared: &Arc<Shared>) {
        shared
            .endpoint_bindings
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        shared
            .reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let states: Vec<Arc<OperationState>> = shared
            .ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect();
        for state in states {
            state.cancel.store(true, Ordering::SeqCst);
            let _ = state.job.terminate(0);
        }
        let terminals: Vec<String> = shared
            .terminals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        for operation in terminals {
            let _ = terminal_service::cancel(shared, &operation);
        }
    }

    /// The dispatch-path fixture: a fully constructed `Shared` whose
    /// publication boundary is a recording sink, plus real pipe connections
    /// the close path never touches but the struct requires. Tests driving
    /// `dispatch` or `pipeline_service::apply_close` observe exactly what the
    /// wire would carry.
    #[cfg(test)]
    pub(crate) mod dispatch_fixture {
        use super::*;
        use serde_json::Value;

        static PIPE_SEQ: AtomicU64 = AtomicU64::new(0);

        pub(crate) fn settle_with_retry_waiting(
            queue: &Mutex<VecDeque<(u64, Vec<u8>)>>,
            retry: impl FnOnce() + Send,
            settle: impl FnOnce(),
        ) {
            let writer = queue.lock().unwrap();
            std::thread::scope(|scope| {
                let (started, start) = std::sync::mpsc::sync_channel(0);
                let (finished, finish) = std::sync::mpsc::channel();
                let caller = scope.spawn(move || {
                    started.send(()).unwrap();
                    retry();
                    finished.send(()).unwrap();
                });
                start.recv().unwrap();
                let waited = matches!(
                    finish.recv_timeout(Duration::from_millis(250)),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                );
                settle();
                drop(writer);
                caller.join().unwrap();
                assert!(
                    waited,
                    "the CLOSE must wait for the writer's settlement lock"
                );
            });
        }

        struct ServerHandle(windows_sys::Win32::Foundation::HANDLE);
        unsafe impl Send for ServerHandle {}
        impl Drop for ServerHandle {
            fn drop(&mut self) {
                unsafe {
                    windows_sys::Win32::Foundation::CloseHandle(self.0);
                }
            }
        }

        fn pipe_server(name: &str) -> ServerHandle {
            let wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
            let handle = unsafe {
                windows_sys::Win32::System::Pipes::CreateNamedPipeW(
                    wide.as_ptr(),
                    windows_sys::Win32::Storage::FileSystem::PIPE_ACCESS_DUPLEX,
                    windows_sys::Win32::System::Pipes::PIPE_TYPE_BYTE
                        | windows_sys::Win32::System::Pipes::PIPE_READMODE_BYTE
                        | windows_sys::Win32::System::Pipes::PIPE_WAIT,
                    8,
                    65_536,
                    65_536,
                    0,
                    std::ptr::null(),
                )
            };
            assert!(
                handle != windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE,
                "pipe server creation must succeed in tests"
            );
            ServerHandle(handle)
        }

        /// Records every published payload exactly as the wire would carry it.
        pub(crate) struct CaptureSink {
            pub frames: Mutex<Vec<Value>>,
        }

        impl pipeline_service::StatusSink for CaptureSink {
            fn control(&self, _frame_type: u8, _stream: u64, payload: &Value) -> bool {
                self.frames
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(payload.clone());
                true
            }
        }

        pub(crate) struct DispatchFixture {
            pub shared: Arc<Shared>,
            pub sink: Arc<CaptureSink>,
            #[allow(dead_code)]
            servers: Vec<ServerHandle>,
        }

        pub(crate) fn shared_for_tests() -> DispatchFixture {
            let seq = PIPE_SEQ.fetch_add(1, Ordering::SeqCst);
            let name = format!(
                "\\\\.\\pipe\\nrio-dispatch-test-{}-{}",
                std::process::id(),
                seq
            );
            let servers = vec![pipe_server(&name), pipe_server(&name), pipe_server(&name)];
            let deadline = Instant::now() + Duration::from_secs(10);
            let control = DuplexPipe::connect(std::ffi::OsStr::new(&name), deadline)
                .expect("control pipe connects to the test server");
            let data_reader = DuplexPipe::connect(std::ffi::OsStr::new(&name), deadline)
                .expect("data reader connects");
            let data_writer = DuplexPipe::connect(std::ffi::OsStr::new(&name), deadline)
                .expect("data writer connects");
            let sink = Arc::new(CaptureSink {
                frames: Mutex::new(Vec::new()),
            });
            let shutdown = Arc::new(AtomicBool::new(false));
            let publication =
                pipeline_service::ServiceLink::new(1, Arc::clone(&shutdown), sink.clone());
            let shared = Arc::new(Shared {
                epoch: 1,
                owner: OwnerIdentity {
                    host_id: "dispatch-test".to_string(),
                    broker_instance: "dispatch-test".to_string(),
                    session_id: "dispatch-test".to_string(),
                    generation: 1,
                    incarnation: "dispatch-test".to_string(),
                },
                control_reader: Mutex::new(control),
                outbox: Arc::new(ControlOutbox::new()),
                publication,
                data_reader: Mutex::new(data_reader),
                data_writer: Mutex::new(data_writer),
                ops: Mutex::new(HashMap::new()),
                pipelines: Mutex::new(HashMap::new()),
                terminals: Mutex::new(HashMap::new()),
                launching: Mutex::new(HashMap::new()),
                pending_deadline_extensions: Mutex::new(HashMap::new()),
                release_lane: Arc::new(ReleaseLane::new()),
                release_available: AtomicBool::new(false),
                streams: Mutex::new(HashMap::new()),
                next_stream: Arc::new(AtomicU64::new(1)),
                next_reservation: AtomicU64::new(1),
                reservations: Mutex::new(HashMap::new()),
                endpoint_bindings: Mutex::new(EndpointBindings::default()),
                pipe: Arc::new(pipe_service::PipeShared::new()),
                io_budget: Arc::new(Mutex::new(IoBudget {
                    live: 0,
                    pending: 0,
                })),
                broker_pid: None,
                shutdown,
            });
            DispatchFixture {
                shared,
                sink,
                servers,
            }
        }

        /// A real operation whose process exits immediately; the close dispatch
        /// reads only the stdin settlement fields, but the struct owns genuine
        /// resources exactly as production builds them.
        pub(crate) fn operation_for_tests() -> Arc<OperationState> {
            spawn_test_operation(
                std::path::PathBuf::from(r"C:\Windows\System32\cmd.exe"),
                vec![OsString::from("/c"), OsString::from("exit")],
            )
        }

        fn spawn_test_operation(
            executable: std::path::PathBuf,
            args: Vec<OsString>,
        ) -> Arc<OperationState> {
            let launched = ownership_worker::Operation::spawn(ownership_worker::OperationSpec {
                executable,
                args,
                command_line: None,
                cwd: None,
                environment: Environment::Inherited,
                stdin: ownership_worker::StdinMode::Pipe,
                reference: None,
                deadline_ms: Some(30_000),
                console_code_page: None,
            })
            .expect("the fixture operation spawns");
            let parts = launched.into_parts();
            Arc::new(OperationState {
                operation_id: "fixture-operation".to_string(),
                job: Arc::new(parts.job),
                process: Arc::new(parts.process),
                stdin: Mutex::new(parts.stdin),
                stdout: Mutex::new(parts.stdout),
                stderr: Mutex::new(parts.stderr),
                reference: parts.reference,
                threads: Mutex::new(Vec::new()),
                releasing: AtomicBool::new(false),
                released: AtomicBool::new(false),
                io_workers: AtomicUsize::new(0),
                streams: StreamIds {
                    stdin: Some(1),
                    stdout: 2,
                    stderr: 3,
                },
                cancel: AtomicBool::new(false),
                terminal_sent: AtomicBool::new(false),
                output_open: AtomicUsize::new(2),
                output_done: Mutex::new(false),
                output_cv: Condvar::new(),
                stdin_queue: Mutex::new(VecDeque::new()),
                stdin_cv: Condvar::new(),
                stdin_closed: AtomicBool::new(false),
                stdin_closed_at: AtomicU64::new(0),
                stdin_done: AtomicBool::new(false),
                close_request: Mutex::new(None),
                close_final: Mutex::new(None),
                close_applied: Mutex::new(None),
                close_failed: Mutex::new(None),
                stdin_accepted: AtomicU64::new(0),
                stdin_written: AtomicU64::new(0),
                deadline_ms: Mutex::new(30_000),
                cause: Mutex::new("fixture"),
                spawn_returned_at: 0,
                output_opened_at: AtomicU64::new(0),
                first_byte_sent: AtomicBool::new(false),
                abandoned_stdout: AtomicU64::new(0),
                abandoned_stderr: AtomicU64::new(0),
                abort_stdout: AtomicBool::new(false),
                abort_stderr: AtomicBool::new(false),
                fault_stdout: AtomicBool::new(false),
                fault_stderr: AtomicBool::new(false),
                cancel_requested_at: AtomicU64::new(0),
                forced_at: AtomicU64::new(0),
            })
        }

        #[test]
        fn release_records_force_when_it_beats_the_cancel_waiter() {
            let fixture = shared_for_tests();
            let shell = std::path::PathBuf::from(std::env::var_os("SystemRoot").unwrap())
                .join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
            let state = spawn_test_operation(
                shell,
                [
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "while ($true) { Start-Sleep -Seconds 1 }",
                ]
                .into_iter()
                .map(OsString::from)
                .collect(),
            );
            *state.cause.lock().unwrap() = "exited";
            *state.deadline_ms.lock().unwrap() = monotonic_millis() + 30_000;
            fixture
                .shared
                .ops
                .lock()
                .unwrap()
                .insert(state.operation_id.clone(), Arc::clone(&state));
            std::thread::scope(|scope| {
                let (parked, waiting) = std::sync::mpsc::sync_channel(0);
                let (resume, gate) = std::sync::mpsc::channel();
                let shared = Arc::clone(&fixture.shared);
                let wait_state = Arc::clone(&state);
                scope.spawn(move || {
                    parked.send(()).unwrap();
                    if gate.recv().is_ok() {
                        waiter_loop(shared, wait_state);
                    }
                });
                waiting.recv().unwrap();

                cancel_operation(&fixture.shared, &state.operation_id);
                assert_eq!(state.process.observed_exit_code().unwrap(), None);
                assert!(
                    state.job.active_processes().unwrap() > 0,
                    "the Job must still be live before RELEASE"
                );
                assert_eq!(state.forced_at.load(Ordering::SeqCst), 0);
                // Settle the idle fixture's pipe as the stdin writer would.
                state.stdin.lock().unwrap().take();
                state.stdin_done.store(true, Ordering::SeqCst);
                release_operation(&fixture.shared, &state.operation_id, "release-first");
                assert!(state.released.load(Ordering::SeqCst));
                resume.send(()).unwrap();
            });

            let frames = fixture.sink.frames.lock().unwrap();
            let reply = frames
                .iter()
                .find(|f| f["requestId"] == "release-first")
                .unwrap();
            assert_eq!(reply["cleanup"]["certainty"], "proved");
            let escalation = &reply["escalation"];
            let requested = escalation["requestedAtNativeMs"].as_u64().unwrap();
            let closed = escalation["inputClosedAtNativeMs"].as_u64().unwrap();
            let forced = escalation["forcedAtNativeMs"].as_u64().unwrap();
            let cleaned = escalation["cleanupCompletedAtNativeMs"].as_u64().unwrap();
            assert!(
                requested > 0 && requested <= closed && closed <= forced && forced <= cleaned,
                "bad release escalation: {escalation}"
            );
            assert_eq!(forced, state.forced_at.load(Ordering::SeqCst));
            for record in frames.iter().filter(|f| f["kind"] == "terminal-record") {
                assert_eq!(record["escalation"]["forcedAtNativeMs"], forced);
            }
        }

        #[test]
        fn releasing_an_empty_cancelled_job_does_not_invent_force() {
            let fixture = shared_for_tests();
            let state = operation_for_tests();
            *state.cause.lock().unwrap() = "exited";
            let deadline = Instant::now() + Duration::from_secs(5);
            while state.job.active_processes().unwrap() != 0 {
                assert!(Instant::now() < deadline, "fixture did not exit");
                std::thread::sleep(Duration::from_millis(10));
            }
            fixture
                .shared
                .ops
                .lock()
                .unwrap()
                .insert(state.operation_id.clone(), Arc::clone(&state));
            cancel_operation(&fixture.shared, &state.operation_id);
            state.stdin.lock().unwrap().take();
            state.stdin_done.store(true, Ordering::SeqCst);
            release_operation(&fixture.shared, &state.operation_id, "empty-release");

            let frames = fixture.sink.frames.lock().unwrap();
            let reply = frames
                .iter()
                .find(|f| f["requestId"] == "empty-release")
                .unwrap();
            assert_eq!(reply["cleanup"]["certainty"], "proved");
            assert!(reply["escalation"]["requestedAtNativeMs"].as_u64().unwrap() > 0);
            assert_eq!(reply["escalation"]["forcedAtNativeMs"], 0);
        }

        pub(crate) fn stdin_stream(operation: &str, number: u64) -> Arc<StreamState> {
            Arc::new(StreamState {
                operation: operation.to_string(),
                direction: Direction::In,
                number,
                out_credit: AtomicU64::new(0),
                in_credit: AtomicU64::new(0),
                ack: Mutex::new(None),
                ack_cv: Condvar::new(),
                opened: AtomicBool::new(false),
                sent_offset: AtomicU64::new(0),
            })
        }
    }

    #[cfg(test)]
    mod close_retry_dispatch_tests {
        use super::dispatch_fixture::{
            operation_for_tests, settle_with_retry_waiting, shared_for_tests, stdin_stream,
        };
        use super::{dispatch, frame_type, Direction, FailedFenceOutcome, FrameHeader};
        use serde_json::json;
        use std::sync::atomic::Ordering;

        fn close_frame(request: &str, final_offset: u64) -> (FrameHeader, Vec<u8>) {
            let payload =
                json!({"requestId": request, "streamNumber": 1, "finalOffset": final_offset});
            let bytes = serde_json::to_vec(&payload).expect("close payload encodes");
            let header = FrameHeader {
                frame_type: frame_type::CLOSE,
                direction: Direction::In,
                stream_number: 1,
                byte_offset: 0,
                payload_length: bytes.len() as u32,
                incarnation_epoch: 1,
            };
            (header, bytes)
        }

        #[test]
        fn a_matching_retry_close_through_dispatch_carries_the_retained_outcome_on_the_wire() {
            // The settlement boundary: the fence failed and settled, the writer
            // is gone, and a retry arrives afterwards through the real dispatch
            // path carrying a request id the fence never saw. The wire answer
            // must be the retained outcome — its original offset and counters —
            // never a live read and never the empty STREAM_CLOSED.
            let fixture = shared_for_tests();
            let state = operation_for_tests();
            state.stdin_accepted.store(8, Ordering::SeqCst);
            state.stdin_written.store(6, Ordering::SeqCst);
            fixture
                .shared
                .ops
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert("fixture-operation".to_string(), state.clone());
            fixture
                .shared
                .streams
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(1, stdin_stream("fixture-operation", 1));

            let (header, bytes) = close_frame("retry-new-request-id", 8);
            settle_with_retry_waiting(
                &state.stdin_queue,
                || dispatch(&fixture.shared, header, &bytes, 1).expect("close dispatches"),
                || {
                    *state.close_failed.lock().unwrap() = Some(FailedFenceOutcome {
                        final_offset: 8,
                        accepted: 8,
                        written: 6,
                    });
                    state.stdin_done.store(true, Ordering::SeqCst);
                },
            );

            let acks: Vec<_> = fixture
                .sink
                .frames
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .filter(|frame| frame["kind"] == "close-ack")
                .cloned()
                .collect();
            assert_eq!(acks.len(), 1, "exactly one close-ack on the wire");
            let ack = &acks[0];
            assert_eq!(
                ack["requestId"], "retry-new-request-id",
                "the ACK answers the retry's own new request id"
            );
            assert_eq!(ack["fence"], "failed");
            assert_eq!(ack["finalOffset"], 8, "the fence's original offset");
            assert_eq!(ack["acceptedBytes"], 8, "the settled accepted count");
            assert_eq!(ack["writtenBytes"], 6, "the settled written count");
            assert_eq!(
                ack["discarded"][0]["start"], 6,
                "the settled discard range replays exactly"
            );
            assert_eq!(ack["discarded"][0]["end"], 8);

            // A changed offset through the same dispatch path is the conflict,
            // never a replay of counters belonging to a different fence.
            let before = fixture
                .sink
                .frames
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .len();
            let (header, bytes) = close_frame("retry-changed-offset", 12);
            dispatch(&fixture.shared, header, &bytes, 1).expect("close dispatches");
            let frames = fixture
                .sink
                .frames
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let conflicts: Vec<_> = frames[before..]
                .iter()
                .filter(|frame| {
                    frame["kind"] == "error" && frame["code"] == "STREAM_OFFSET_MISMATCH"
                })
                .collect();
            assert_eq!(
                conflicts.len(),
                1,
                "a changed offset is exactly one conflict error on the wire"
            );
            let new_acks: Vec<_> = frames[before..]
                .iter()
                .filter(|frame| frame["kind"] == "close-ack")
                .collect();
            assert!(
                new_acks.is_empty(),
                "the conflict never carries a replayed outcome"
            );
        }
    }

    #[cfg(test)]
    mod abandoned_range_tests {
        use super::abandoned_range_publishable;

        #[test]
        fn a_zero_width_read_fault_still_publishes() {
            assert!(
                abandoned_range_publishable(0, true),
                "the fence must arrive even when nothing was discarded"
            );
        }

        #[test]
        fn a_counted_discard_publishes_with_or_without_a_fault() {
            assert!(abandoned_range_publishable(7, true));
            assert!(abandoned_range_publishable(7, false));
        }

        #[test]
        fn an_empty_cancellation_reports_nothing() {
            assert!(
                !abandoned_range_publishable(0, false),
                "a cancel that discarded nothing has no range to name"
            );
        }
    }

    #[cfg(test)]
    mod terminal_output_complete_tests {
        use super::terminal_output_complete;
        use serde_json::{json, Value};

        #[test]
        fn an_abandoned_direction_forces_incomplete_output() {
            assert_eq!(
                terminal_output_complete(&json!(true), true),
                json!(false),
                "bytes never handed to the consumer are never complete output"
            );
        }

        #[test]
        fn an_orderly_end_keeps_its_completeness() {
            assert_eq!(terminal_output_complete(&json!(true), false), json!(true));
            assert_eq!(terminal_output_complete(&json!(false), false), json!(false));
        }

        #[test]
        fn the_reference_transport_reports_no_completeness_fact() {
            assert_eq!(terminal_output_complete(&Value::Null, true), Value::Null);
            assert_eq!(terminal_output_complete(&Value::Null, false), Value::Null);
        }
    }

    #[cfg(test)]
    mod absent_stream_tests {
        use super::{classify_absent_stream, AbsentStream};

        #[test]
        fn a_number_below_the_high_water_is_retired() {
            assert_eq!(
                classify_absent_stream(3, 5),
                AbsentStream::Retired,
                "handed out once, gone from the table: retired"
            );
        }

        #[test]
        fn a_number_at_or_past_the_high_water_was_never_allocated() {
            assert_eq!(
                classify_absent_stream(5, 5),
                AbsentStream::NeverAllocated,
                "the high-water mark itself is the next allocation"
            );
            assert_eq!(
                classify_absent_stream(9, 5),
                AbsentStream::NeverAllocated,
                "past the mark never existed"
            );
        }
    }

    #[cfg(test)]
    mod done_close_answer_tests {
        // A close retry on a done stream is answered from the retained outcome in
        // every case â€” the writer is gone, so nothing may ever be queued or
        // swallowed.
        use super::{done_close_answer, DoneCloseAnswer};

        #[test]
        fn a_matching_retry_replays_the_applied_fence() {
            assert!(matches!(
                done_close_answer(true, Some(8), None, 8),
                DoneCloseAnswer::Applied
            ));
        }

        #[test]
        fn a_failed_fence_replays_even_at_a_matching_offset() {
            assert!(matches!(
                done_close_answer(true, None, Some(8), 8),
                DoneCloseAnswer::Failed
            ));
        }

        #[test]
        fn a_changed_offset_after_a_failed_close_is_the_conflict() {
            // The failed fence settled at 8: a retry at any other offset is
            // never answered with counters that belong to a different fence.
            assert!(matches!(
                done_close_answer(true, None, Some(8), 12),
                DoneCloseAnswer::Conflict
            ));
            assert!(matches!(
                done_close_answer(true, None, Some(8), 4),
                DoneCloseAnswer::Conflict
            ));
        }

        #[test]
        fn a_mismatched_offset_against_an_applied_fence_conflicts() {
            assert!(matches!(
                done_close_answer(true, Some(8), None, 12),
                DoneCloseAnswer::Conflict
            ));
        }

        #[test]
        fn a_done_stream_without_any_fence_is_closed_not_queuable() {
            assert!(matches!(
                done_close_answer(true, None, None, 8),
                DoneCloseAnswer::Closed
            ));
        }

        #[test]
        fn a_live_writer_still_accepts_the_queued_close() {
            assert!(matches!(
                done_close_answer(false, None, None, 8),
                DoneCloseAnswer::Queuable
            ));
        }
    }

    #[cfg(test)]
    mod finalize_stdin_stop_tests {
        use super::{finalize_stdin_stop, FailedFenceOutcome};
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Mutex;

        #[test]
        fn finalize_stdin_stop_refuses_done_when_a_frame_landed() {
            // The frame-between-observation-and-publication interleaving: the
            // queue holds a frame, so finalization reports false and neither done
            // nor any outcome is published â€” the loop writes the frame instead.
            let queue = Mutex::new(VecDeque::from([(6u64, b"xy".to_vec())]));
            let applied = Mutex::new(None);
            let failed = Mutex::new(None);
            let final_close: Mutex<Option<(String, u64)>> = Mutex::new(Some(("r".into(), 8)));
            let done = AtomicBool::new(false);
            let published = finalize_stdin_stop(
                &queue,
                &applied,
                &failed,
                &final_close,
                &done,
                false,
                Some(8),
                true,
                FailedFenceOutcome {
                    final_offset: 8,
                    accepted: 8,
                    written: 6,
                },
            );
            assert!(!published);
            assert!(!done.load(Ordering::SeqCst));
            assert!(applied.lock().unwrap().is_none());
            assert!(failed.lock().unwrap().is_none());
            assert!(final_close.lock().unwrap().is_some());
        }

        #[test]
        fn finalize_stdin_stop_publishes_outcome_before_done() {
            // Empty queue with an unreconciled pending close: the failed outcome
            // is retained exactly, the fence cleared, and done published â€” all in
            // one critical section, so any retry observing done finds the outcome.
            let queue = Mutex::new(VecDeque::new());
            let applied = Mutex::new(None);
            let failed = Mutex::new(None);
            let final_close: Mutex<Option<(String, u64)>> = Mutex::new(Some(("r".into(), 8)));
            let done = AtomicBool::new(false);
            let published = finalize_stdin_stop(
                &queue,
                &applied,
                &failed,
                &final_close,
                &done,
                false,
                Some(8),
                true,
                FailedFenceOutcome {
                    final_offset: 8,
                    accepted: 8,
                    written: 6,
                },
            );
            assert!(published);
            assert!(done.load(Ordering::SeqCst));
            let retained = (*failed.lock().unwrap()).expect("failed outcome retained");
            assert_eq!(retained.final_offset, 8);
            assert_eq!(retained.accepted, 8);
            assert_eq!(retained.written, 6);
            assert!(final_close.lock().unwrap().is_none());
            assert!(applied.lock().unwrap().is_none());
        }

        #[test]
        fn finalize_stdin_stop_applied_reconciled_fence() {
            let queue = Mutex::new(VecDeque::new());
            let applied = Mutex::new(None);
            let failed = Mutex::new(None);
            let final_close: Mutex<Option<(String, u64)>> = Mutex::new(Some(("r".into(), 8)));
            let done = AtomicBool::new(false);
            let published = finalize_stdin_stop(
                &queue,
                &applied,
                &failed,
                &final_close,
                &done,
                true,
                Some(8),
                true,
                FailedFenceOutcome {
                    final_offset: 8,
                    accepted: 8,
                    written: 8,
                },
            );
            assert!(published);
            assert!(done.load(Ordering::SeqCst));
            assert_eq!(*applied.lock().unwrap(), Some(8));
            assert!(failed.lock().unwrap().is_none());
        }
    }

    #[cfg(test)]
    mod deadline_arbitration_tests {
        use super::claim_deadline_cause;
        use std::sync::Mutex;

        #[test]
        fn the_deadline_wins_an_uncontended_claim() {
            let cause = Mutex::new("exited");
            assert!(claim_deadline_cause(&cause), "first claimant must win");
            assert_eq!(*cause.lock().unwrap(), "deadline");
        }

        #[test]
        fn a_cancel_that_landed_first_is_never_overwritten() {
            // The other order: cancellation owns the cause before the deadline
            // poll runs. The deadline must neither terminate nor report.
            let cause = Mutex::new("cancelled");
            assert!(!claim_deadline_cause(&cause), "a lost race must not act");
            assert_eq!(
                *cause.lock().unwrap(),
                "cancelled",
                "the winner's cause is never overwritten"
            );
        }

        #[test]
        fn a_lost_claim_stays_lost_across_monitor_ticks() {
            // The delayed-exit shape: the deadline loses its race on one tick
            // and the operation outlives the poll. Later ticks re-ask the same
            // question and the answer must never change.
            let cause = Mutex::new("cancelled");
            assert!(!claim_deadline_cause(&cause));
            assert!(!claim_deadline_cause(&cause), "tick two flips nothing");
            assert!(!claim_deadline_cause(&cause), "tick three flips nothing");
            assert_eq!(*cause.lock().unwrap(), "cancelled");
        }
    }

    #[cfg(test)]
    mod fault_discard_width_tests {
        use super::fault_discard_width;

        #[test]
        fn the_framed_prefix_in_flight_is_never_counted_again() {
            // The exact audit scenario: the pump framed 40 bytes onto the wire
            // â€” they are still in staging because only the acknowledgement
            // drains them â€” and 35 further bytes arrived behind them. A read
            // fault now discards exactly the 35 never-framed bytes: the
            // in-flight frame is inside the sent offset, and counting it
            // again would publish a discard range 40 bytes past what the
            // child ever wrote.
            assert_eq!(fault_discard_width(75, 40), 35);
        }

        #[test]
        fn a_fault_with_nothing_in_flight_discards_the_whole_staging() {
            // The non-awaiting fault site's shape: no frame on the wire, so
            // every staged byte is discardable.
            assert_eq!(fault_discard_width(75, 0), 75);
        }

        #[test]
        fn a_fault_exactly_at_the_frame_boundary_discards_nothing() {
            // The frame consumed every staged byte: nothing unframed exists.
            assert_eq!(fault_discard_width(40, 40), 0);
        }
    }

    #[cfg(test)]
    mod staged_read_tests {
        use super::{read_staged, read_staged_reading, StagedRead};

        #[test]
        fn a_read_fault_is_never_an_end_of_stream() {
            let (_write, mut reader) = ownership_core::create_output_pipe(None).expect("pipe");
            let outcome = read_staged_reading(&mut reader, 65_536, |_, _, _| {
                Err(ownership_core::error::CoreError::new(
                    "injected-fault",
                    "the injected reader fault",
                ))
            });
            assert!(
                matches!(outcome, StagedRead::Fault),
                "a native read failure is a fault, never an EOF"
            );
        }

        #[test]
        fn an_orderly_writer_close_is_the_normal_end_of_stream() {
            let (write, mut reader) = ownership_core::create_output_pipe(None).expect("pipe");
            drop(write);
            let outcome = read_staged(&mut reader, 65_536);
            assert!(
                matches!(outcome, StagedRead::Eof),
                "the orderly close stays the clean end of stream: {:?}",
                match &outcome {
                    StagedRead::Data(bytes) => format!("Data({})", bytes.len()),
                    StagedRead::Eof => "Eof".to_string(),
                    StagedRead::Idle => "Idle".to_string(),
                    StagedRead::Fault => "Fault".to_string(),
                }
            );
        }
    }

    #[cfg(test)]
    mod payload_json_tests {
        use super::payload_json;

        #[test]
        fn accepts_a_well_formed_frame() {
            assert!(payload_json(br#"{"kind":"status","operationId":"op"}"#).is_ok());
        }

        // D5: JSON.stringify writes an unpaired surrogate as its own escape.
        // serde_json refuses it because Rust strings are UTF-8, so before this
        // split the refusal escaped dispatch and dropped the whole connection.
        #[test]
        fn refuses_an_unpaired_surrogate_escape_with_a_message() {
            let refused = payload_json(br#"{"argv":["a\ud800b"]}"#);
            let message = refused.expect_err("a lone surrogate escape must be refused");
            assert!(message.starts_with("the frame payload is not valid JSON: "));
        }

        #[test]
        fn refuses_a_payload_that_is_not_json() {
            assert!(payload_json(b"not json").is_err());
            assert!(payload_json(b"").is_err());
        }
    }

    #[cfg(test)]
    mod release_queue_tests {
        use super::{
            ReleaseEnqueue, ReleaseJob, ReleaseQueue, RELEASE_ID_MAX, RELEASE_QUEUE_CAPACITY,
        };

        fn job(operation: &str, request: &str) -> ReleaseJob {
            ReleaseJob {
                operation: operation.to_string(),
                request_id: request.to_string(),
            }
        }

        #[test]
        fn queue_caps_queued_and_in_flight_entries() {
            let mut queue = ReleaseQueue::new();
            for index in 0..RELEASE_QUEUE_CAPACITY {
                assert_eq!(
                    queue.enqueue(job(&format!("op-{index}"), "r")),
                    ReleaseEnqueue::Enqueued
                );
            }
            assert_eq!(queue.enqueue(job("extra", "r")), ReleaseEnqueue::Full);
            let first = queue.take().expect("first");
            assert_eq!(first.operation, "op-0");
            assert_eq!(queue.enqueue(job("extra", "r")), ReleaseEnqueue::Full);
            queue.complete();
            assert_eq!(queue.enqueue(job("extra", "r")), ReleaseEnqueue::Enqueued);
        }

        #[test]
        fn duplicate_operations_do_not_multiply_work() {
            let mut queue = ReleaseQueue::new();
            assert_eq!(queue.enqueue(job("op", "r1")), ReleaseEnqueue::Enqueued);
            assert_eq!(queue.enqueue(job("op", "r2")), ReleaseEnqueue::Duplicate);
            let taken = queue.take().expect("job");
            assert_eq!(taken.request_id, "r1");
            assert_eq!(queue.enqueue(job("op", "r3")), ReleaseEnqueue::Duplicate);
            queue.complete();
            assert_eq!(queue.enqueue(job("op", "r4")), ReleaseEnqueue::Enqueued);
        }

        #[test]
        fn identifiers_are_bounded_before_storage() {
            let mut queue = ReleaseQueue::new();
            assert_eq!(queue.enqueue(job("", "r")), ReleaseEnqueue::Invalid);
            let long = "x".repeat(RELEASE_ID_MAX + 1);
            assert_eq!(queue.enqueue(job(&long, "r")), ReleaseEnqueue::Invalid);
            assert_eq!(queue.enqueue(job("op", &long)), ReleaseEnqueue::Invalid);
            assert_eq!(queue.enqueue(job("op", "r")), ReleaseEnqueue::Enqueued);
        }

        #[test]
        fn drain_is_fifo_and_frees_capacity() {
            let mut queue = ReleaseQueue::new();
            assert_eq!(queue.enqueue(job("a", "1")), ReleaseEnqueue::Enqueued);
            assert_eq!(queue.enqueue(job("b", "2")), ReleaseEnqueue::Enqueued);
            assert_eq!(queue.take().expect("a").operation, "a");
            assert!(queue.take().is_none(), "only one in flight");
            queue.complete();
            assert_eq!(queue.take().expect("b").operation, "b");
            queue.complete();
            assert!(queue.take().is_none());
        }
    }

    #[cfg(test)]
    mod pipeline_binding_tests {
        use super::{open_payload, OwnerIdentity};
        use ownership_core::frame::Direction;

        #[test]
        fn open_payload_carries_exact_kind_and_identity() {
            let owner = OwnerIdentity {
                host_id: "host".to_string(),
                broker_instance: "broker".to_string(),
                session_id: "session".to_string(),
                generation: 4,
                incarnation: "worker-7".to_string(),
            };
            let payload = open_payload(9, &owner, "op-1", 11, Direction::Out, "process-stdout");
            assert_eq!(payload["kindName"], "process-stdout");
            assert_eq!(payload["streamNumber"], 11);
            assert_eq!(payload["operationId"], "op-1");
            assert_eq!(payload["direction"], "out");
            assert_eq!(payload["owner"]["hostId"], "host");
            assert_eq!(payload["owner"]["brokerInstance"], "broker");
            assert_eq!(payload["owner"]["sessionId"], "session");
            assert_eq!(payload["owner"]["generation"], 4);
            assert_eq!(payload["workerIncarnation"], "worker-7");
            assert!(payload["endpointId"].is_null());
            let stdin = open_payload(9, &owner, "op-1", 10, Direction::In, "process-stdin");
            assert_eq!(stdin["kindName"], "process-stdin");
            assert_eq!(stdin["direction"], "in");
            assert_eq!(payload["media"], "bytes");
            assert_eq!(stdin["media"], "bytes");
            let terminal_in = open_payload(9, &owner, "op-1", 20, Direction::In, "terminal-input");
            let terminal_out =
                open_payload(9, &owner, "op-1", 21, Direction::Out, "terminal-output");
            for (stream, direction, kind) in [
                (&terminal_in, "in", "terminal-input"),
                (&terminal_out, "out", "terminal-output"),
            ] {
                assert_eq!(stream["media"], "terminal");
                assert_eq!(stream["direction"], direction);
                assert_eq!(stream["kindName"], kind);
                assert!(stream["endpointId"].is_null());
                assert_eq!(stream["operationId"], "op-1");
                assert_eq!(stream["owner"]["hostId"], "host");
                assert_eq!(stream["workerIncarnation"].as_str(), Some("worker-7"));
            }
        }
    }

    #[cfg(all(test, windows))]
    mod outbox_tests {
        use super::*;

        #[test]
        fn close_drains_admitted_frames_before_returning_none() {
            let outbox = ControlOutbox::new();
            assert!(outbox.enqueue(false, vec![1, 2, 3]).is_ok());
            assert!(outbox.enqueue(true, vec![9]).is_ok());
            outbox.close();
            let first = outbox.next().expect("priority first");
            assert_eq!(first.0, vec![9]);
            assert!(first.1);
            assert_eq!(outbox.pending(), 2, "the popped frame is still pending");
            outbox.complete();
            let second = outbox.next().expect("ordinary second");
            assert_eq!(second.0, vec![1, 2, 3]);
            assert!(!second.1);
            assert_eq!(outbox.pending(), 1, "the popped frame is still pending");
            outbox.complete();
            assert_eq!(outbox.pending(), 0);
            assert!(outbox.next().is_none());
            assert!(outbox.enqueue(false, vec![4]).is_err());
        }

        #[test]
        fn failed_write_requeues_the_admitted_frame() {
            let outbox = ControlOutbox::new();
            assert!(outbox.enqueue(false, vec![7, 8]).is_ok());
            let (frame, priority) = outbox.next().expect("frame");
            outbox.requeue(frame, priority);
            assert_eq!(outbox.pending(), 1);
            let (again, _) = outbox.next().expect("requeued frame");
            assert_eq!(again, vec![7, 8]);
        }

        #[test]
        fn popped_frame_keeps_its_charge_until_complete() {
            let outbox = ControlOutbox::new();
            let large = vec![0u8; CONTROL_ORDINARY_BUDGET - 4];
            assert!(outbox.enqueue(false, large).is_ok());
            let (frame, priority) = outbox.next().expect("frame");
            assert!(!priority);
            assert_eq!(outbox.pending(), 1);
            assert!(
                outbox.enqueue(false, vec![0u8; 8]).is_err(),
                "the in-flight frame still bounds the ordinary budget"
            );
            assert!(outbox.enqueue(false, vec![0u8; 4]).is_ok());
            drop(frame);
            outbox.complete();
            assert_eq!(outbox.pending(), 1, "only the newly enqueued frame remains");
            assert!(outbox
                .enqueue(false, vec![0u8; CONTROL_ORDINARY_BUDGET - 4])
                .is_ok());
            assert!(outbox.enqueue(false, vec![0u8; 1]).is_err());
            outbox.close();
            assert!(outbox.enqueue(false, vec![0u8; 1]).is_err());
        }

        #[test]
        fn requeue_keeps_exactly_one_charge() {
            let outbox = ControlOutbox::new();
            let payload = vec![0u8; 1024];
            assert!(outbox.enqueue(false, payload).is_ok());
            let (frame, priority) = outbox.next().expect("frame");
            outbox.requeue(frame, priority);
            assert_eq!(outbox.pending(), 1);
            assert!(
                outbox
                    .enqueue(false, vec![0u8; CONTROL_ORDINARY_BUDGET - 1024])
                    .is_ok(),
                "a requeued frame must not be charged twice"
            );
            assert!(outbox.enqueue(false, vec![0u8; 1]).is_err());
        }

        #[test]
        fn pending_counts_the_popped_frame_through_close_and_requeue() {
            let outbox = ControlOutbox::new();
            assert!(outbox.enqueue(true, vec![9, 9, 9]).is_ok());
            assert!(outbox.enqueue(false, vec![7, 7]).is_ok());
            let (frame, priority) = outbox.next().expect("priority");
            assert!(priority);
            assert_eq!(
                outbox.pending(),
                2,
                "one queued ordinary plus one in flight"
            );
            outbox.close();
            assert_eq!(outbox.pending(), 2);
            outbox.requeue(frame, priority);
            assert_eq!(outbox.pending(), 2, "the requeued frame is still one fact");
            let (again, again_priority) = outbox.next().expect("requeued priority");
            assert_eq!(again, vec![9, 9, 9]);
            assert!(again_priority);
            outbox.complete();
            assert_eq!(outbox.pending(), 1);
            let (ordinary, ordinary_priority) = outbox.next().expect("ordinary");
            assert_eq!(ordinary, vec![7, 7]);
            assert!(!ordinary_priority);
            assert_eq!(outbox.pending(), 1, "the ordinary frame is in flight");
            outbox.complete();
            assert_eq!(outbox.pending(), 0);
            assert!(outbox.next().is_none());
        }

        #[test]
        fn in_flight_priority_frame_reserves_its_budget() {
            let outbox = ControlOutbox::new();
            assert!(outbox
                .enqueue(true, vec![0u8; CONTROL_PRIORITY_BUDGET - 4])
                .is_ok());
            let (frame, priority) = outbox.next().expect("priority");
            assert!(priority);
            assert!(
                outbox.enqueue(true, vec![0u8; 8]).is_err(),
                "the in-flight priority frame still counts against its budget"
            );
            assert!(outbox.enqueue(true, vec![0u8; 4]).is_ok());
            drop(frame);
            outbox.complete();
            assert!(outbox.enqueue(true, vec![0u8; 4]).is_ok());
        }

        #[test]
        fn absent_control_limits_keep_the_worker_constants() {
            let outbox = ControlOutbox::new();
            assert_eq!(
                outbox.effective(),
                (
                    (CONTROL_ORDINARY_BUDGET + CONTROL_PRIORITY_BUDGET) as u64,
                    CONTROL_PRIORITY_BUDGET as u64
                )
            );
            // A malformed or impossible pair is ignored, not applied.
            outbox.negotiate(Some(1024), Some(0));
            outbox.negotiate(Some(1024), Some(1024));
            outbox.negotiate(None, Some(64));
            assert!(outbox
                .enqueue(false, vec![0u8; CONTROL_ORDINARY_BUDGET])
                .is_ok());
            let (frame, _) = outbox.next().expect("ordinary");
            outbox.complete();
            drop(frame);
            assert_eq!(
                outbox.effective(),
                (
                    (CONTROL_ORDINARY_BUDGET + CONTROL_PRIORITY_BUDGET) as u64,
                    CONTROL_PRIORITY_BUDGET as u64
                )
            );
        }

        #[test]
        fn negotiated_control_limits_bound_both_classes_by_class() {
            let outbox = ControlOutbox::new();
            outbox.negotiate(Some(4096), Some(1024));
            assert_eq!(outbox.effective(), (4096, 1024));
            assert!(outbox.enqueue(false, vec![0u8; 3073]).is_err());
            assert!(outbox.enqueue(false, vec![0u8; 3072]).is_ok());
            assert!(outbox.enqueue(true, vec![0u8; 1025]).is_err());
            assert!(outbox.enqueue(true, vec![0u8; 1024]).is_ok());
        }

        #[test]
        fn a_later_control_pair_may_only_narrow() {
            let outbox = ControlOutbox::new();
            outbox.negotiate(Some(4096), Some(1024));
            outbox.negotiate(Some(65536), Some(32768));
            assert_eq!(
                outbox.effective(),
                (4096, 1024),
                "a wider pair never replaces a negotiated bound"
            );
            outbox.negotiate(Some(2048), Some(512));
            assert_eq!(outbox.effective(), (2048, 512));
        }
    }

    #[cfg(all(test, windows))]
    mod reference_tests {
        use super::{PipeDirection, PipeInstance, ReferenceStdio};
        use ownership_core::AttachCheck;
        use std::ptr;
        use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
        };

        const GENERIC_READ: u32 = 0x8000_0000;
        const GENERIC_WRITE: u32 = 0x4000_0000;

        fn connect(name: &str) -> windows_sys::Win32::Foundation::HANDLE {
            let wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
            unsafe {
                CreateFileW(
                    wide.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE,
                    ptr::null(),
                    OPEN_EXISTING,
                    0,
                    ptr::null_mut(),
                )
            }
        }

        #[test]
        fn stdin_requested_accepts_only_a_writable_pipe() {
            use serde_json::json;
            assert!(super::stdin_requested(&json!({"stdin": "pipe"})));
            assert!(super::stdin_requested(&json!({"stdin": {"mode": "pipe"}})));
            assert!(!super::stdin_requested(
                &json!({"stdin": {"mode": "file", "path": "x"}})
            ));
            assert!(!super::stdin_requested(&json!({"stdin": "closed"})));
            assert!(!super::stdin_requested(&json!({})));
        }

        #[test]
        fn spawn_ack_carries_the_reference_transport() {
            let streams = super::StreamIds {
                stdin: Some(1),
                stdout: 2,
                stderr: 3,
            };
            let reference = super::spawn_ack_ok(7, "spawn-1", "op-a", 4242, streams, true, None);
            assert_eq!(reference["kind"], "spawn-ack");
            assert_eq!(reference["requestId"], "spawn-1");
            assert_eq!(reference["accepted"], true);
            assert_eq!(reference["transport"], "named-pipe");
            let captured = super::spawn_ack_ok(7, "spawn-2", "op-b", 4242, streams, false, None);
            assert!(
                captured.get("transport").is_none(),
                "the captured path keeps its exact acknowledgement"
            );
        }

        #[test]
        fn deadline_ack_always_carries_its_request_id() {
            let ack = super::deadline_ack(7, "deadline-3", "op-a", false, 5000, None);
            assert_eq!(ack["kind"], "deadline-ack");
            assert_eq!(ack["requestId"], "deadline-3");
            assert_eq!(ack["operationId"], "op-a");
            assert_eq!(ack["accepted"], false);
            assert_eq!(ack["nativeDeadlineMs"], 5000);
            assert!(ack.get("effectiveDeadlineNativeMs").is_none());
        }

        #[test]
        fn one_process_extension_refuses_an_inexact_count() {
            let ceiling = ownership_worker::MAX_SAFE_NATIVE_MS;
            assert!(super::one_process_extension_accepted(
                5_000, 1, 6_000, false
            ));
            assert!(!super::one_process_extension_accepted(
                5_000,
                1,
                ceiling + 1,
                false
            ));
            assert!(!super::one_process_extension_accepted(
                ceiling,
                1,
                ceiling + 1,
                false
            ));
            assert!(!super::one_process_extension_accepted(
                5_000, 1, 5_000, false
            ));
            assert!(!super::one_process_extension_accepted(
                5_000, 5_000, 6_000, false
            ));
            assert!(!super::one_process_extension_accepted(
                5_000, 1, 6_000, true
            ));
        }

        #[test]
        fn pipeline_deadline_ack_carries_the_effective_limit() {
            use serde_json::json;
            let ack = super::deadline_ack(7, "deadline-4", "op-b", true, 20_000, Some((100, &[1])));
            assert_eq!(ack["accepted"], true);
            assert_eq!(ack["effectiveDeadlineNativeMs"], 100);
            assert_eq!(ack["limitingStageIndices"], json!([1]));
        }

        #[test]
        fn names_are_unique_and_local() {
            let first = PipeInstance::create(PipeDirection::Stdout).expect("first");
            let second = PipeInstance::create(PipeDirection::Stdout).expect("second");
            assert_ne!(first.name(), second.name());
            assert!(first.name().starts_with(r"\\.\pipe\node-repl-ref-"));
        }

        #[test]
        fn creates_the_reserved_direction_set() {
            let full = ReferenceStdio::create(true).expect("instances");
            assert_eq!(full.directions(), vec!["stdin", "stdout", "stderr"]);
            assert!(full.matches_directions(&[
                "stderr".to_string(),
                "stdin".to_string(),
                "stdout".to_string()
            ]));
            assert!(!full.matches_directions(&["stdout".to_string(), "stderr".to_string()]));
            assert!(!full.still_attached());
            drop(full);

            let outputs = ReferenceStdio::create(false).expect("instances");
            assert_eq!(outputs.directions(), vec!["stdout", "stderr"]);
            assert!(!outputs.matches_directions(&["stdin".to_string()]));
        }

        #[test]
        fn verifies_an_attached_client_and_refuses_another() {
            let instance = PipeInstance::create(PipeDirection::Stdout).expect("instance");
            let own_pid = std::process::id();
            assert_eq!(
                instance.verify_and_connect(own_pid).expect("check"),
                AttachCheck::NotAttached
            );
            let client = connect(instance.name());
            assert!(!client.is_null() && client != INVALID_HANDLE_VALUE);
            assert_eq!(instance.client_pid(), Some(own_pid));
            assert!(matches!(
                instance.verify_and_connect(own_pid).expect("check"),
                AttachCheck::Connected | AttachCheck::AlreadyConnected
            ));
            assert_eq!(
                instance
                    .verify_and_connect(own_pid.wrapping_add(1))
                    .expect("check"),
                AttachCheck::WrongClient(own_pid)
            );
            unsafe { CloseHandle(client) };
        }
    }

    #[cfg(test)]
    mod launch_line_tests {
        use super::{parse_launch_line, LaunchLine};
        use ownership_worker::MAX_COMMAND_LINE_UNITS;
        use serde_json::json;

        #[test]
        fn argv_and_command_line_are_mutually_exclusive() {
            let error = parse_launch_line(&json!({
                "argv": ["a"], "commandLine": "\"x\" a"
            }))
            .err()
            .expect("both");
            assert_eq!(error.0, "ARGUMENT_INVALID");
        }

        #[test]
        fn neither_launch_input_is_refused_without_a_fallback() {
            let error = parse_launch_line(&json!({})).err().expect("neither");
            assert_eq!(error.0, "ARGUMENT_INVALID");
        }

        #[test]
        fn the_raw_line_is_returned_verbatim() {
            let line = "\"C:\\Windows\\System32\\cmd.exe\" /d /s /v:off /c \"\"t.cmd\" a\"";
            match parse_launch_line(&json!({"commandLine": line})).expect("raw") {
                LaunchLine::Raw(parsed) => assert_eq!(parsed.to_string_lossy(), line),
                LaunchLine::Args(_) => panic!("raw line must not become argv"),
            }
        }

        #[test]
        fn a_malformed_raw_line_never_falls_back_to_argv() {
            for (value, code) in [
                (json!({"commandLine": ""}), "ARGUMENT_INVALID"),
                (json!({"commandLine": "a\u{0}b"}), "ARGUMENT_NUL"),
                (json!({"commandLine": 7}), "ARGUMENT_INVALID"),
                (json!({"commandLine": null}), "ARGUMENT_INVALID"),
                (json!({"argv": "not-a-list"}), "ARGUMENT_INVALID"),
            ] {
                assert_eq!(parse_launch_line(&value).err().expect("error").0, code);
            }
        }

        #[test]
        fn the_raw_line_capacity_is_exact_in_utf16_units() {
            let at_limit = "x".repeat(MAX_COMMAND_LINE_UNITS);
            assert!(parse_launch_line(&json!({"commandLine": at_limit})).is_ok());
            let over = "x".repeat(MAX_COMMAND_LINE_UNITS + 1);
            let error = parse_launch_line(&json!({"commandLine": over}))
                .err()
                .expect("over");
            assert_eq!(error.0, "ARGUMENT_TOO_LONG");
            let astral = "\u{1F600}".repeat(MAX_COMMAND_LINE_UNITS / 2);
            assert!(parse_launch_line(&json!({"commandLine": astral})).is_ok());
            let astral_over = "\u{1F600}".repeat(MAX_COMMAND_LINE_UNITS / 2 + 1);
            let error = parse_launch_line(&json!({"commandLine": astral_over}))
                .err()
                .expect("astral over");
            assert_eq!(error.0, "ARGUMENT_TOO_LONG");
        }

        #[test]
        fn the_argv_path_keeps_its_bounds() {
            let args = vec!["a"; 4];
            match parse_launch_line(&json!({"argv": args})).expect("argv") {
                LaunchLine::Args(parsed) => assert_eq!(parsed.len(), 4),
                LaunchLine::Raw(_) => panic!("argv must stay argv"),
            }
            let too_long = "x".repeat(super::MAX_ARG + 1);
            assert_eq!(
                parse_launch_line(&json!({"argv": [too_long]}))
                    .err()
                    .expect("too long")
                    .0,
                "ARGUMENT_INVALID"
            );
        }
    }

    #[cfg(all(test, windows))]
    mod endpoint_tests {
        use super::{
            allocate_stream_number, parse_endpoint_release, parse_endpoint_request,
            EndpointBindings, EndpointDirections, EndpointOpenOutcome, MAX_ENDPOINT_BINDINGS,
            MAX_STREAM_NUMBER,
        };
        use serde_json::json;
        use std::sync::atomic::{AtomicU64, Ordering};

        fn out() -> EndpointDirections {
            EndpointDirections {
                out: true,
                sink: false,
            }
        }

        fn sink() -> EndpointDirections {
            EndpointDirections {
                out: false,
                sink: true,
            }
        }

        fn duplex() -> EndpointDirections {
            EndpointDirections {
                out: true,
                sink: true,
            }
        }

        #[test]
        fn allocator_reaches_the_exact_json_ceiling_without_wrapping() {
            let next = AtomicU64::new(MAX_STREAM_NUMBER - 1);
            assert_eq!(allocate_stream_number(&next), Some(MAX_STREAM_NUMBER - 1));
            assert_eq!(allocate_stream_number(&next), Some(MAX_STREAM_NUMBER));
            assert_eq!(allocate_stream_number(&next), None);
            assert_eq!(next.load(Ordering::SeqCst), MAX_STREAM_NUMBER + 1);
            assert_eq!(
                allocate_stream_number(&AtomicU64::new(MAX_STREAM_NUMBER + 1)),
                None
            );
        }

        #[test]
        fn allocator_starts_at_one() {
            let next = AtomicU64::new(0);
            assert_eq!(allocate_stream_number(&next), Some(1));
            assert_eq!(allocate_stream_number(&next), Some(2));
        }

        #[test]
        fn process_and_endpoint_allocations_share_one_sequence() {
            let next = AtomicU64::new(1);
            let process: Vec<u64> = (0..3)
                .map(|_| allocate_stream_number(&next).expect("process number"))
                .collect();
            let endpoint = allocate_stream_number(&next).expect("endpoint number");
            let mut all = process.clone();
            all.push(endpoint);
            all.sort_unstable();
            all.dedup();
            assert_eq!(all.len(), 4, "numbers must never collide or repeat");
        }

        #[test]
        fn directions_parse_only_a_bounded_set() {
            assert_eq!(EndpointDirections::parse(&["out".to_string()]), Some(out()));
            assert_eq!(EndpointDirections::parse(&["in".to_string()]), Some(sink()));
            assert_eq!(
                EndpointDirections::parse(&["out".to_string(), "in".to_string()]),
                Some(duplex())
            );
            assert_eq!(EndpointDirections::parse(&[]), None);
            assert_eq!(
                EndpointDirections::parse(&["out".to_string(), "out".to_string()]),
                None
            );
            assert_eq!(EndpointDirections::parse(&["sideways".to_string()]), None);
        }

        #[test]
        fn registry_replays_without_a_second_allocation() {
            let mut bindings = EndpointBindings::default();
            let next = AtomicU64::new(1);
            let first = bindings
                .open("req-a", "ep-a", out(), || allocate_stream_number(&next))
                .expect("fresh");
            match first {
                EndpointOpenOutcome::Fresh(binding) => assert_eq!(binding.number, 1),
                EndpointOpenOutcome::Replay(_) => panic!("first open must be fresh"),
            }
            let replay = bindings
                .open("req-a", "ep-a", out(), || panic!("must not allocate"))
                .expect("replay");
            match replay {
                EndpointOpenOutcome::Replay(binding) => assert_eq!(binding.number, 1),
                EndpointOpenOutcome::Fresh(_) => panic!("retry must replay"),
            }
            assert_eq!(next.load(Ordering::SeqCst), 2);
        }

        #[test]
        fn registry_conflicts_without_allocating() {
            let mut bindings = EndpointBindings::default();
            let next = AtomicU64::new(1);
            bindings
                .open("req-a", "ep-a", out(), || allocate_stream_number(&next))
                .expect("fresh");
            let changed_endpoint = bindings
                .open("req-a", "ep-b", out(), || panic!("must not allocate"))
                .map(|_| ())
                .unwrap_err();
            assert_eq!(changed_endpoint.0, "REQUEST_CONFLICT");
            let changed_directions = bindings
                .open("req-a", "ep-a", sink(), || panic!("must not allocate"))
                .map(|_| ())
                .unwrap_err();
            assert_eq!(changed_directions.0, "REQUEST_CONFLICT");
            let second_request = bindings
                .open("req-b", "ep-a", out(), || panic!("must not allocate"))
                .map(|_| ())
                .unwrap_err();
            assert_eq!(second_request.0, "REQUEST_CONFLICT");
            assert_eq!(next.load(Ordering::SeqCst), 2);
        }

        #[test]
        fn registry_capacity_refuses_before_allocating() {
            let mut bindings = EndpointBindings::default();
            let next = AtomicU64::new(1);
            for index in 0..MAX_ENDPOINT_BINDINGS {
                bindings
                    .open(
                        &format!("req-{index}"),
                        &format!("ep-{index}"),
                        out(),
                        || allocate_stream_number(&next),
                    )
                    .expect("fresh");
            }
            let calls = AtomicU64::new(0);
            let error = bindings
                .open("req-extra", "ep-extra", out(), || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Some(1)
                })
                .map(|_| ())
                .unwrap_err();
            assert_eq!(error.0, "CAPACITY_EXCEEDED");
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }

        #[test]
        fn release_is_idempotent_and_never_recycles() {
            let mut bindings = EndpointBindings::default();
            let next = AtomicU64::new(1);
            match bindings
                .open("req-a", "ep-a", out(), || allocate_stream_number(&next))
                .expect("fresh")
            {
                EndpointOpenOutcome::Fresh(binding) => assert_eq!(binding.number, 1),
                EndpointOpenOutcome::Replay(_) => panic!("first open must be fresh"),
            }
            assert!(bindings.release("req-a", "ep-a"));
            assert!(!bindings.release("req-a", "ep-a"));
            assert!(!bindings.release("req-a", "ep-other"));
            match bindings
                .open("req-b", "ep-a", out(), || allocate_stream_number(&next))
                .expect("fresh after release")
            {
                EndpointOpenOutcome::Fresh(binding) => assert_eq!(binding.number, 2),
                EndpointOpenOutcome::Replay(_) => panic!("released endpoint must open fresh"),
            }
            assert_eq!(next.load(Ordering::SeqCst), 3);
        }

        #[test]
        fn parse_rejects_malformed_open_requests() {
            assert!(parse_endpoint_request(&json!({})).is_err());
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": "ep-a"
            }))
            .is_err());
            assert!(parse_endpoint_request(&json!({
                "requestId": "", "endpointId": "ep-a", "directions": ["out"]
            }))
            .is_err());
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": "ep-a",
                "directions": ["out", "out"]
            }))
            .is_err());
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": "ep-a", "directions": []
            }))
            .is_err());
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": "ep-a", "directions": [1]
            }))
            .is_err());
            let long = "x".repeat(257);
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": long, "directions": ["out"]
            }))
            .is_err());
            let nul = "ep-a\0b";
            assert!(parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": nul, "directions": ["out"]
            }))
            .is_err());
            let parsed = parse_endpoint_request(&json!({
                "requestId": "req-a", "endpointId": "ep-a",
                "directions": ["out", "in"]
            }))
            .expect("valid");
            assert_eq!(parsed.directions, duplex());
        }

        #[test]
        fn parse_requires_both_release_ids() {
            assert!(parse_endpoint_release(&json!({"requestId": "req-a"})).is_err());
            assert!(parse_endpoint_release(&json!({"endpointId": "ep-a"})).is_err());
            let (request_id, endpoint_id) =
                parse_endpoint_release(&json!({"requestId": "req-a", "endpointId": "ep-a"}))
                    .expect("valid");
            assert_eq!(request_id, "req-a");
            assert_eq!(endpoint_id, "ep-a");
        }
    }
}

#[cfg(all(test, windows))]
mod binding_tests {
    use super::worker::reservation_binding_ok;

    #[test]
    fn rejects_a_reservation_for_another_operation() {
        assert!(reservation_binding_ok("op-a", "op-b", true, true, false).is_err());
        assert!(reservation_binding_ok("op-a", "op-a", true, true, false).is_ok());
    }

    #[test]
    fn rejects_a_stdin_shape_mismatch() {
        assert!(reservation_binding_ok("op-a", "op-a", true, false, false).is_err());
        assert!(reservation_binding_ok("op-a", "op-a", false, true, false).is_err());
    }

    #[test]
    fn rejects_a_duplicate_operation() {
        assert!(reservation_binding_ok("op-a", "op-a", true, true, true).is_err());
    }
}

#[cfg(all(test, windows))]
mod native_timing_tests {
    use super::worker::first_byte_candidate;

    #[test]
    fn only_a_non_empty_ordered_read_is_a_first_byte() {
        assert!(!first_byte_candidate(&[], 10, 11));
        assert!(!first_byte_candidate(b"x", 12, 11));
        assert!(first_byte_candidate(b"x", 10, 10));
        assert!(first_byte_candidate(b"x", 10, 11));
    }
}
