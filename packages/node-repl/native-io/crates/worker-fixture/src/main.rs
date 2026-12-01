//! Owned development fixture for the Windows ownership bootstrap.
//!
//! The `worker` mode stands in for the future native worker: it validates its
//! creation-time Job membership, emits the reviewed `WorkerHello` line, may
//! launch one operation child through its own per-operation Job, and shuts down
//! when the broker process dies or the broker sends the bounded `shutdown`
//! control word. It is not the managed command protocol.
//!
//! The `child`, `grandchild` and `sentinel` modes exist only so containment can
//! be observed: a grandchild inside the nested Job must die with the worker,
//! while an unrelated sentinel outside every Job must survive.

use std::ffi::OsString;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use ownership_core::handshake::{encode_dev_child_launched, encode_worker_hello, HelloIdentity};
use ownership_core::{
    process_is_in_job, spawn_in_job, Environment, InheritedChannel, Job, LaunchRequest,
    LivenessHandle,
};

#[cfg(windows)]
mod job_probe;
#[cfg(windows)]
mod native_close;
#[cfg(unix)]
#[path = "native_close_unix.rs"]
mod native_close;

const MAX_CONTROL_LINE: usize = 4096;
const POLL_INTERVAL: Duration = Duration::from_millis(25);

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let mode = args
        .first()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_default();
    let rest: &[OsString] = if args.is_empty() { &args } else { &args[1..] };

    let outcome = match mode.as_str() {
        "worker" => run_worker(rest),
        "child" => run_child(rest),
        "emit" => run_emit(rest),
        "pattern" => run_pattern(rest),
        "echo" => run_echo(rest),
        "sleep-exit" => run_sleep_exit(rest),
        "spawn-exit" => run_spawn_exit(rest),
        "read-exit" => run_read_exit(rest),
        "argv" => run_argv(rest),
        #[cfg(windows)]
        "job-probe" => job_probe::run_job_probe(rest),
        #[cfg(windows)]
        "job-launch" => job_probe::run_job_launch(rest),
        #[cfg(any(windows, unix))]
        "consumer-prefix" | "consumer-close-gated" | "consumer-eof-idle" => {
            native_close::run(&mode, rest)
        }
        "grandchild" | "sentinel" => {
            sleep_for(Duration::from_secs(180));
            Ok(())
        }
        _ => {
            usage();
            return ExitCode::from(2);
        }
    };

    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::from(70),
    }
}

fn run_worker(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    let hello_value = required_u64(args, "--ownership-hello-handle")?;
    let control_value = required_u64(args, "--ownership-control-handle")?;
    let liveness_value = required_u64(args, "--ownership-broker-liveness-handle")?;

    let hello = InheritedChannel::adopt(hello_value)?;
    let mut control = InheritedChannel::adopt(control_value)?;
    let liveness = LivenessHandle::adopt(liveness_value)?;

    let host = flag(args, "--ownership-host").unwrap_or_default();
    let broker = flag(args, "--ownership-broker").unwrap_or_default();
    let session = flag(args, "--ownership-session").unwrap_or_default();
    let incarnation = flag(args, "--ownership-incarnation").unwrap_or_default();
    let identity = HelloIdentity {
        host_id: &host,
        broker_instance: &broker,
        session_id: &session,
        generation: flag_u64(args, "--ownership-generation").unwrap_or(1),
        worker_incarnation: &incarnation,
        incarnation_epoch: flag_u64(args, "--ownership-epoch").unwrap_or(1),
    };

    hello.send_line(&encode_worker_hello(&identity, process_is_in_job()))?;

    let mut operation = match flag(args, "--fixture-launch") {
        Some(executable) => {
            let job = Job::create()?;
            let child_args: Vec<OsString> = repeated(args, "--fixture-launch-arg")
                .into_iter()
                .map(OsString::from)
                .collect();
            let launched = spawn_in_job(
                &job,
                LaunchRequest {
                    executable: executable.into(),
                    args: child_args,
                    command_line: None,
                    cwd: None,
                    environment: Environment::Inherited,
                    stdio: ownership_core::Stdio::Null,
                    reference: None,
                    inheritance: None,
                    console_code_page: None,
                },
            )?;
            let active = job.active_processes().unwrap_or(0);
            hello.send_line(&encode_dev_child_launched(launched.process.pid(), active))?;
            Some((job, launched.process))
        }
        None => None,
    };

    loop {
        if liveness.is_broker_gone() {
            break;
        }
        if let Some(line) = control.read_line(MAX_CONTROL_LINE, Instant::now())? {
            if line.trim() == "shutdown" {
                break;
            }
        }
        std::thread::sleep(POLL_INTERVAL);
    }

    // Controlled teardown: request termination, then observe emptiness instead of
    // trusting the request's return value. Dropping the Job would also kill the
    // tree through kill-on-close, but the explicit observation is the point.
    if let Some((job, _child)) = operation.take() {
        let _ = job.terminate(0);
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if job.is_empty().unwrap_or(false) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    Ok(())
}

fn run_emit(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    use std::io::Write;
    let bytes = flag_u64(args, "--bytes").unwrap_or(0) as usize;
    let to_stderr = flag(args, "--stream").as_deref() == Some("err");
    let exit = flag_u64(args, "--exit").unwrap_or(0) as i32;
    let chunk = vec![b'x'; 4096];
    let mut remaining = bytes;
    while remaining > 0 {
        let take = remaining.min(chunk.len());
        if to_stderr {
            let mut out = std::io::stderr();
            out.write_all(&chunk[..take])?;
            out.flush()?;
        } else {
            let mut out = std::io::stdout();
            out.write_all(&chunk[..take])?;
            out.flush()?;
        }
        remaining -= take;
    }
    std::process::exit(exit);
}

/// Writes a deterministic byte pattern, including zero bytes, so a transport
/// test can detect reordering or substitution across several buffer boundaries.
fn run_pattern(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    use std::io::Write;
    let bytes = flag_u64(args, "--bytes").unwrap_or(0) as usize;
    let mut state = flag_u64(args, "--seed").unwrap_or(0x9e37_79b9_7f4a_7c15);
    let mut out = std::io::BufWriter::new(std::io::stdout());
    let mut chunk = Vec::with_capacity(4096);
    for _ in 0..bytes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        chunk.push((state >> 33) as u8);
        if chunk.len() == 4096 {
            out.write_all(&chunk)?;
            chunk.clear();
        }
    }
    out.write_all(&chunk)?;
    out.flush()?;
    Ok(())
}

fn run_sleep_exit(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    let ms = flag_u64(args, "--ms").unwrap_or(0);
    let exit = flag_u64(args, "--exit").unwrap_or(0) as i32;
    sleep_for(Duration::from_millis(ms));
    std::process::exit(exit);
}

fn run_echo(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    use std::io::{Read, Write};
    let exit = flag_u64(args, "--exit").unwrap_or(0) as i32;
    let mut input = Vec::new();
    std::io::stdin().read_to_end(&mut input)?;
    let mut out = std::io::stdout();
    out.write_all(&input)?;
    out.flush()?;
    std::process::exit(exit);
}

/// Prints each received argument as `units:hex`, one per line, so a test can
/// compare the exact argument units the child received: UTF-16 code units on
/// Windows (four hex digits each), bytes on Unix (two hex digits each).
fn run_argv(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    use std::io::Write;
    let mut out = std::io::stdout();
    for arg in args {
        out.write_all(argv_line(arg).as_bytes())?;
    }
    out.flush()?;
    Ok(())
}

#[cfg(windows)]
fn argv_line(arg: &OsString) -> String {
    use std::os::windows::ffi::OsStrExt;
    let units: Vec<u16> = arg.encode_wide().collect();
    let mut line = format!("{}:", units.len());
    for unit in units {
        line.push_str(&format!("{unit:04x}"));
    }
    line.push('\n');
    line
}

#[cfg(unix)]
fn argv_line(arg: &OsString) -> String {
    use std::os::unix::ffi::OsStrExt;
    let bytes = arg.as_bytes();
    let mut line = format!("{}:", bytes.len());
    for byte in bytes {
        line.push_str(&format!("{byte:02x}"));
    }
    line.push('\n');
    line
}

/// Spawns one grandchild with inherited standard handles and exits zero
/// immediately, so a test can prove descendant ownership after the root exits.
fn run_spawn_exit(_args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    let executable = std::env::current_exe().map_err(|error| {
        ownership_core::error::CoreError::new(
            ownership_core::error::LAUNCH_FAILED,
            error.to_string(),
        )
    })?;
    let mut command = std::process::Command::new(executable);
    command.arg("grandchild");
    command
        .stdin(std::process::Stdio::inherit())
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit());
    command.spawn().map_err(|error| {
        ownership_core::error::CoreError::new(
            ownership_core::error::LAUNCH_FAILED,
            error.to_string(),
        )
    })?;
    Ok(())
}

/// Reads a bounded prefix from stdin, then exits zero. Used as a consumer that
/// closes its input while the producer may still be writing.
fn run_read_exit(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    use std::io::Read;
    let bytes = flag_u64(args, "--bytes").unwrap_or(0) as usize;
    let mut stdin = std::io::stdin();
    let mut buffer = [0u8; 4096];
    let mut read = 0usize;
    while read < bytes {
        let take = (bytes - read).min(buffer.len());
        let n = stdin.read(&mut buffer[..take])?;
        if n == 0 {
            break;
        }
        read += n;
    }
    Ok(())
}

fn run_child(args: &[OsString]) -> Result<(), ownership_core::error::CoreError> {
    if flag(args, "--spawn-grandchild").is_some() {
        let executable = std::env::current_exe().map_err(|error| {
            ownership_core::error::CoreError::new(
                ownership_core::error::LAUNCH_FAILED,
                error.to_string(),
            )
        })?;
        let mut command = std::process::Command::new(executable);
        command.arg("grandchild");
        command.spawn().map_err(|error| {
            ownership_core::error::CoreError::new(
                ownership_core::error::LAUNCH_FAILED,
                error.to_string(),
            )
        })?;
    }
    sleep_for(Duration::from_secs(180));
    Ok(())
}

fn sleep_for(duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn usage() {
    // stderr is an explicit NUL device for every launch, so usage text is only a
    // developer aid when the fixture runs standalone.
    eprintln!(
        "usage: node-repl-io-worker-fixture <worker|child|echo|read-exit|sleep-exit|spawn-exit|emit|pattern|argv|job-probe|job-launch|consumer-prefix|consumer-close-gated|consumer-eof-idle|grandchild|sentinel> [args]"
    );
}

fn flag(args: &[OsString], name: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0].to_string_lossy() == name)
        .map(|pair| pair[1].to_string_lossy().into_owned())
}

fn flag_u64(args: &[OsString], name: &str) -> Option<u64> {
    flag(args, name).and_then(|value| value.parse().ok())
}

fn repeated(args: &[OsString], name: &str) -> Vec<String> {
    let mut values = Vec::new();
    for pair in args.windows(2) {
        if pair[0].to_string_lossy() == name {
            values.push(pair[1].to_string_lossy().into_owned());
        }
    }
    values
}

fn required_u64(args: &[OsString], name: &str) -> Result<u64, ownership_core::error::CoreError> {
    flag_u64(args, name).ok_or_else(|| {
        ownership_core::error::CoreError::new(
            ownership_core::error::INVALID_ARGUMENT,
            format!("missing required {name}"),
        )
    })
}
