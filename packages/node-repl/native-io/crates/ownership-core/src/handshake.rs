//! Bounded worker startup handshake.
//!
//! `WorkerHello` mirrors `contracts/transport.md` section 4. The bootstrap only
//! consumes the fields it must validate before publishing a running worker:
//! contract version, session identity, incarnation, platform, cleanup scope and
//! build target. Capability and limit negotiation stays with the broker.
//!
//! A second, fixture-only line reports the development worker's operation child.
//! It is not a managed command protocol; the real operation protocol is still an
//! open seam.

use serde_json::Value;

use crate::error::{CoreError, Result, HANDSHAKE_INVALID, HANDSHAKE_MISMATCH, HANDSHAKE_TIMEOUT};

pub const MAX_HANDSHAKE_BYTES: usize = 8192;
pub const WORKER_HELLO_KIND: &str = "worker-hello";
pub const DEV_CHILD_KIND: &str = "dev-child-launched";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerHello {
    pub protocol_version: String,
    pub host_id: String,
    pub broker_instance: String,
    pub session_id: String,
    pub generation: u64,
    pub worker_incarnation: String,
    pub incarnation_epoch: u64,
    pub os: String,
    pub arch: String,
    pub os_build: String,
    pub cleanup_scope: String,
    pub cleanup_certainty: String,
    pub build_version: String,
    pub target_triple: String,
    pub contained: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DevChildLaunch {
    pub pid: u32,
    pub job_active_processes: u32,
}

/// Protocol major version accepted by this bootstrap.
pub const PROTOCOL_MAJOR: u32 = 1;

pub fn major_matches(version: &str) -> bool {
    version
        .split('.')
        .next()
        .and_then(|major| major.parse::<u32>().ok())
        .is_some_and(|major| major == PROTOCOL_MAJOR)
}

pub fn encoded_kind(line: &str) -> Option<&str> {
    // Key order is not guaranteed (serde_json sorts object keys), so locate the
    // kind member instead of assuming it comes first. The input is bounded by the
    // caller before this runs.
    let marker = "\"kind\"";
    let start = line.find(marker)? + marker.len();
    let rest = line[start..].trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let end = rest.find('"')?;
    Some(&rest[..end])
}

fn expect_object(value: &Value) -> Result<&serde_json::Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| CoreError::new(HANDSHAKE_INVALID, "handshake line is not a JSON object"))
}

fn expect_str<'a>(object: &'a serde_json::Map<String, Value>, key: &str) -> Result<&'a str> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::new(HANDSHAKE_INVALID, format!("missing string field `{key}`")))
}

fn expect_u64(object: &serde_json::Map<String, Value>, key: &str) -> Result<u64> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| CoreError::new(HANDSHAKE_INVALID, format!("missing integer field `{key}`")))
}

fn expect_object_field<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a serde_json::Map<String, Value>> {
    object
        .get(key)
        .ok_or_else(|| CoreError::new(HANDSHAKE_INVALID, format!("missing object field `{key}`")))
        .and_then(expect_object)
}

/// Identity the broker captured when the launch claim was created.
///
/// Every field is compared exactly before a worker may be reported running. A
/// newer or older incarnation epoch is not adopted, and no comparison is skipped
/// for convenience.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HelloExpectation<'a> {
    pub host_id: &'a str,
    pub broker_instance: &'a str,
    pub session_id: &'a str,
    pub generation: u64,
    pub worker_incarnation: &'a str,
    pub incarnation_epoch: u64,
}

/// What this host can guarantee about worker cleanup.
///
/// Windows keeps the exact `job` requirement it has always enforced. On Linux
/// `process-group` with `uncertain` remains the floor for every worker, and
/// `cgroup` with `supported` is accepted because a worker may place a child
/// atomically in a delegated cgroup it owns and observes; `cgroup` with any
/// other certainty is an overclaim. macOS accepts `process-group` with
/// `uncertain` only, because a cgroup cannot exist there.
#[cfg(windows)]
fn cleanup_expectation(scope: &str, _certainty: &str) -> bool {
    scope == "job"
}

#[cfg(target_os = "linux")]
fn cleanup_expectation(scope: &str, certainty: &str) -> bool {
    (scope == "process-group" && certainty == "uncertain")
        || (scope == "cgroup" && certainty == "supported")
}

#[cfg(target_os = "macos")]
fn cleanup_expectation(scope: &str, certainty: &str) -> bool {
    scope == "process-group" && certainty == "uncertain"
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
fn cleanup_expectation(_scope: &str, _certainty: &str) -> bool {
    false
}

/// Parses and validates one `WorkerHello` line against the captured claim.
pub fn parse_worker_hello(line: &str, expected: &HelloExpectation<'_>) -> Result<WorkerHello> {
    if line.len() > MAX_HANDSHAKE_BYTES {
        return Err(CoreError::new(
            HANDSHAKE_INVALID,
            format!("handshake line exceeds {MAX_HANDSHAKE_BYTES} bytes"),
        ));
    }
    if encoded_kind(line) != Some(WORKER_HELLO_KIND) {
        return Err(CoreError::new(
            HANDSHAKE_INVALID,
            "handshake line is not a worker-hello frame",
        ));
    }
    let value: Value = serde_json::from_str(line).map_err(|error| {
        CoreError::new(HANDSHAKE_INVALID, format!("unparsable handshake: {error}"))
    })?;
    let object = expect_object(&value)?;

    let protocol_version = expect_str(object, "protocolVersion")?.to_string();
    if !major_matches(&protocol_version) {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            format!("unsupported worker protocolVersion `{protocol_version}`"),
        ));
    }

    let worker_incarnation = expect_str(object, "workerIncarnation")?.to_string();
    if worker_incarnation != expected.worker_incarnation {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker incarnation does not match the launch claim",
        ));
    }

    let session_id = expect_str(object, "sessionId")?.to_string();
    if session_id != expected.session_id {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker sessionId does not match the launch claim",
        ));
    }

    let host_id = expect_str(object, "hostId")?;
    if host_id != expected.host_id {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker hostId does not match the launch claim",
        ));
    }

    let broker_instance = expect_str(object, "brokerInstance")?;
    if broker_instance != expected.broker_instance {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker brokerInstance does not match the launch claim",
        ));
    }

    let generation = expect_u64(object, "generation")?;
    if generation != expected.generation {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker generation does not match the launch claim",
        ));
    }

    let incarnation_epoch = expect_u64(object, "incarnationEpoch")?;
    if incarnation_epoch != expected.incarnation_epoch {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            "worker incarnation epoch does not match the launch claim",
        ));
    }

    let platform = expect_object_field(object, "platform")?;
    let os = expect_str(platform, "os")?.to_string();
    let arch = expect_str(platform, "arch")?.to_string();
    let os_build = expect_str(platform, "osBuild").unwrap_or("").to_string();
    if cfg!(windows) && os != "windows" {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            format!("worker reported platform `{os}`"),
        ));
    }
    if !arch_matches_host(&arch) {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            format!("worker reported architecture `{arch}`"),
        ));
    }

    let cleanup = expect_object_field(object, "cleanup")?;
    let cleanup_scope = expect_str(cleanup, "scope")?.to_string();
    let cleanup_certainty = expect_str(cleanup, "certainty")?.to_string();
    if !cleanup_expectation(&cleanup_scope, &cleanup_certainty) {
        return Err(CoreError::new(
            HANDSHAKE_MISMATCH,
            format!(
                "worker reported cleanup scope `{cleanup_scope}` with certainty `{cleanup_certainty}`"
            ),
        ));
    }

    let build = expect_object_field(object, "build")?;
    let build_version = expect_str(build, "version").unwrap_or("").to_string();
    let target_triple = expect_str(build, "targetTriple").unwrap_or("").to_string();

    let contained = object
        .get("fixture")
        .and_then(Value::as_object)
        .and_then(|fixture| fixture.get("contained"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Ok(WorkerHello {
        protocol_version,
        host_id: host_id.to_string(),
        broker_instance: broker_instance.to_string(),
        session_id,
        generation,
        worker_incarnation,
        incarnation_epoch,
        os,
        arch,
        os_build,
        cleanup_scope,
        cleanup_certainty,
        build_version,
        target_triple,
        contained,
    })
}

pub fn parse_dev_child_launched(line: &str) -> Result<DevChildLaunch> {
    if line.len() > MAX_HANDSHAKE_BYTES {
        return Err(CoreError::new(
            HANDSHAKE_INVALID,
            "fixture status line exceeds the bounded size",
        ));
    }
    if encoded_kind(line) != Some(DEV_CHILD_KIND) {
        return Err(CoreError::new(
            HANDSHAKE_INVALID,
            "fixture status line has an unexpected kind",
        ));
    }
    let value: Value = serde_json::from_str(line).map_err(|error| {
        CoreError::new(
            HANDSHAKE_INVALID,
            format!("unparsable fixture status: {error}"),
        )
    })?;
    let object = expect_object(&value)?;
    let pid = expect_u64(object, "pid")?;
    let job_active = expect_u64(object, "jobActiveProcesses").unwrap_or(0);
    Ok(DevChildLaunch {
        pid: u32::try_from(pid)
            .map_err(|_| CoreError::new(HANDSHAKE_INVALID, "fixture pid is out of range"))?,
        job_active_processes: u32::try_from(job_active).unwrap_or(u32::MAX),
    })
}

/// Identity captured by the launch claim and echoed by the worker.
pub struct HelloIdentity<'a> {
    pub host_id: &'a str,
    pub broker_instance: &'a str,
    pub session_id: &'a str,
    pub generation: u64,
    pub worker_incarnation: &'a str,
    pub incarnation_epoch: u64,
}

/// Emits a contract-shaped  line. The fixture-only
/// member reports the worker's own creation-time Job membership.
pub fn encode_worker_hello(identity: &HelloIdentity<'_>, contained: bool) -> String {
    serde_json::json!({
        "kind": WORKER_HELLO_KIND,
        "protocolVersion": "1.0",
        "hostId": identity.host_id,
        "brokerInstance": identity.broker_instance,
        "sessionId": identity.session_id,
        "generation": identity.generation,
        "workerIncarnation": identity.worker_incarnation,
        "incarnationEpoch": identity.incarnation_epoch,
        "platform": {
            "os": crate::NATIVE_TARGET,
            "arch": crate::NATIVE_ARCH,
            "osBuild": ""
        },
        "capabilities": {},
        "limits": {},
        "cleanup": { "scope": "job", "certainty": "supported" },
        "build": {
            "version": crate::BUILD_VERSION,
            "commit": serde_json::Value::Null,
            "targetTriple": crate::TARGET_TRIPLE
        },
        "fixture": { "contained": contained }
    })
    .to_string()
}

pub fn encode_dev_child_launched(pid: u32, job_active_processes: u32) -> String {
    serde_json::json!({
        "kind": DEV_CHILD_KIND,
        "pid": pid,
        "jobActiveProcesses": job_active_processes
    })
    .to_string()
}

pub fn handshake_timeout() -> CoreError {
    CoreError::new(
        HANDSHAKE_TIMEOUT,
        "worker did not complete the startup handshake before the deadline",
    )
}

fn arch_matches_host(arch: &str) -> bool {
    let host = if cfg!(target_arch = "x86_64") {
        "x64"
    } else if cfg!(target_arch = "aarch64") {
        "arm64"
    } else {
        "unknown"
    };
    arch == host
}

#[cfg(test)]
mod tests {

    use super::*;

    #[cfg(windows)]
    #[test]
    fn cleanup_expectation_keeps_the_job_requirement_on_windows() {
        assert!(cleanup_expectation("job", "supported"));
        assert!(cleanup_expectation("job", "uncertain"));
        assert!(!cleanup_expectation("process-group", "uncertain"));
        assert!(!cleanup_expectation("cgroup", "uncertain"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cleanup_expectation_accepts_cgroup_supported_on_linux() {
        assert!(cleanup_expectation("process-group", "uncertain"));
        assert!(cleanup_expectation("cgroup", "supported"));
        assert!(!cleanup_expectation("process-group", "supported"));
        assert!(!cleanup_expectation("cgroup", "uncertain"));
        assert!(!cleanup_expectation("job", "supported"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn cleanup_expectation_never_accepts_cgroup_on_macos() {
        assert!(cleanup_expectation("process-group", "uncertain"));
        assert!(!cleanup_expectation("process-group", "supported"));
        assert!(!cleanup_expectation("cgroup", "supported"));
        assert!(!cleanup_expectation("cgroup", "uncertain"));
        assert!(!cleanup_expectation("job", "supported"));
    }

    fn hello_line(incarnation: &str, session: &str, protocol: &str) -> String {
        serde_json::json!({
            "kind": WORKER_HELLO_KIND,
            "protocolVersion": protocol,
            "hostId": "host",
            "brokerInstance": "broker",
            "sessionId": session,
            "generation": 3,
            "workerIncarnation": incarnation,
            "incarnationEpoch": 7,
            "platform": { "os": "windows", "arch": if cfg!(target_arch = "aarch64") { "arm64" } else { "x64" }, "osBuild": "test" },
            "capabilities": {},
            "limits": {},
            "cleanup": if cfg!(windows) {
                serde_json::json!({ "scope": "job", "certainty": "supported" })
            } else {
                serde_json::json!({ "scope": "process-group", "certainty": "uncertain" })
            },
            "build": { "version": "0.0.0", "commit": null, "targetTriple": "test-triple" },
            "fixture": { "contained": true }
        })
        .to_string()
    }

    fn expectation<'a>(incarnation: &'a str, session: &'a str) -> HelloExpectation<'a> {
        HelloExpectation {
            host_id: "host",
            broker_instance: "broker",
            session_id: session,
            generation: 3,
            worker_incarnation: incarnation,
            incarnation_epoch: 7,
        }
    }

    #[test]
    fn parses_a_matching_hello() {
        let line = hello_line("worker-1", "session-1", "1.0");
        let parsed =
            parse_worker_hello(&line, &expectation("worker-1", "session-1")).expect("parse");
        assert_eq!(parsed.worker_incarnation, "worker-1");
        assert_eq!(parsed.session_id, "session-1");
        assert!(parsed.contained);
        assert_eq!(
            parsed.cleanup_scope,
            if cfg!(windows) {
                "job"
            } else {
                "process-group"
            }
        );
    }

    #[test]
    fn rejects_a_mismatched_incarnation() {
        let line = hello_line("worker-1", "session-1", "1.0");
        let error =
            parse_worker_hello(&line, &expectation("worker-2", "session-1")).expect_err("mismatch");
        assert_eq!(error.code(), HANDSHAKE_MISMATCH);
    }

    #[test]
    fn rejects_a_mismatched_session() {
        let line = hello_line("worker-1", "session-1", "1.0");
        let error =
            parse_worker_hello(&line, &expectation("worker-1", "session-2")).expect_err("mismatch");
        assert_eq!(error.code(), HANDSHAKE_MISMATCH);
    }

    #[test]
    fn rejects_a_mismatched_epoch_without_adopting_it() {
        let line = hello_line("worker-1", "session-1", "1.0");
        let mut expected = expectation("worker-1", "session-1");
        expected.incarnation_epoch = 6;
        let error = parse_worker_hello(&line, &expected).expect_err("older epoch");
        assert_eq!(error.code(), HANDSHAKE_MISMATCH);
        expected.incarnation_epoch = 8;
        let error = parse_worker_hello(&line, &expected).expect_err("newer epoch");
        assert_eq!(error.code(), HANDSHAKE_MISMATCH);
    }

    #[test]
    fn rejects_a_mismatched_host_or_broker() {
        let line = hello_line("worker-1", "session-1", "1.0");
        let mut expected = expectation("worker-1", "session-1");
        expected.host_id = "other-host";
        assert_eq!(
            parse_worker_hello(&line, &expected)
                .expect_err("host")
                .code(),
            HANDSHAKE_MISMATCH
        );
        let mut expected = expectation("worker-1", "session-1");
        expected.broker_instance = "other-broker";
        assert_eq!(
            parse_worker_hello(&line, &expected)
                .expect_err("broker")
                .code(),
            HANDSHAKE_MISMATCH
        );
    }

    #[test]
    fn rejects_a_major_protocol_change() {
        let line = hello_line("worker-1", "session-1", "2.0");
        let error =
            parse_worker_hello(&line, &expectation("worker-1", "session-1")).expect_err("mismatch");
        assert_eq!(error.code(), HANDSHAKE_MISMATCH);
    }

    #[test]
    fn rejects_an_oversized_line_without_parsing() {
        let line = "x".repeat(MAX_HANDSHAKE_BYTES + 1);
        let error = parse_worker_hello(&line, &expectation("worker-1", "session-1"))
            .expect_err("oversized");
        assert_eq!(error.code(), HANDSHAKE_INVALID);
    }

    #[test]
    fn parses_a_fixture_child_report() {
        let line = serde_json::json!({
            "kind": DEV_CHILD_KIND,
            "pid": 42,
            "jobActiveProcesses": 1
        })
        .to_string();
        let parsed = parse_dev_child_launched(&line).expect("parse");
        assert_eq!(parsed.pid, 42);
        assert_eq!(parsed.job_active_processes, 1);
    }
}
