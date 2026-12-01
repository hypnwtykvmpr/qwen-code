//! Development-only close-sensitive fixture modes, Unix form.
//!
//! The same positional CLI and the same observable sequence as the Windows
//! modes (`native_close.rs`): bounded reads and writes on the inherited standard
//! descriptors, one checked close of the selected descriptor itself, the ready
//! marker, then the gate or an idle wait for owned cleanup. The descriptors are
//! used directly, never through the buffered `std::io` wrappers, and never
//! duplicated, so the close really ends the endpoint the parent observes.

use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Write};
use std::mem::ManuallyDrop;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::time::{Duration, Instant};

use ownership_core::error::{
    CoreError, CONTROL_ENDPOINT_FAILED, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT,
};

const STDIN: RawFd = 0;
const STDOUT: RawFd = 1;
const STDERR: RawFd = 2;
const GATE_LIMIT: Duration = Duration::from_secs(15);
const GATE_POLL: Duration = Duration::from_millis(5);

/// Positional CLI mirrors the Node stage fixture:
/// `<mode> <index> <amount> <marker> <gate>`.
pub fn run(mode: &str, args: &[OsString]) -> Result<(), CoreError> {
    let index = positional(args, 0).unwrap_or_default();
    let amount = positional(args, 1).unwrap_or_else(|| "0".to_string());
    let marker = positional(args, 2).unwrap_or_default();
    let gate = positional(args, 3).unwrap_or_default();

    write_all(STDERR, format!("stderr-{index}").as_bytes())?;
    match mode {
        "consumer-close-gated" => {
            close_standard(STDIN);
            write_ready(&marker)?;
            wait_gate(&gate)
        }
        "consumer-prefix" => {
            let mut bytes = vec![0u8; parse_amount(&amount)?];
            read_prefix(STDIN, &mut bytes)?;
            write_all(STDOUT, &bytes)?;
            close_standard(STDIN);
            write_ready(&marker)?;
            wait_gate(&gate)
        }
        "consumer-eof-idle" => {
            write_all(STDOUT, &pattern(parse_amount(&amount)?))?;
            close_standard(STDOUT);
            write_ready(&marker)?;
            hold_for_owned_cleanup()
        }
        _ => Err(CoreError::new(
            INVALID_ARGUMENT,
            format!("unknown close-sensitive fixture mode: {mode}"),
        )),
    }
}

fn positional(args: &[OsString], index: usize) -> Option<String> {
    args.get(index)
        .map(|value| value.to_string_lossy().into_owned())
}

fn parse_amount(value: &str) -> Result<usize, CoreError> {
    if value.is_empty() {
        return Ok(0);
    }
    value.parse::<usize>().map_err(|_| {
        CoreError::new(
            INVALID_ARGUMENT,
            format!("the amount must be a byte count: {value}"),
        )
    })
}

/// The inherited descriptor itself, borrowed: dropping the wrapper never closes
/// it, so only `close_standard` ends the endpoint.
fn standard(fd: RawFd) -> ManuallyDrop<File> {
    // SAFETY: the standard descriptors are open for the fixture's lifetime until
    // `close_standard`, and the wrapper is never dropped, so it closes nothing.
    ManuallyDrop::new(unsafe { File::from_raw_fd(fd) })
}

fn write_all(fd: RawFd, bytes: &[u8]) -> Result<(), CoreError> {
    standard(fd).write_all(bytes).map_err(|error| {
        CoreError::new(
            CONTROL_ENDPOINT_FAILED,
            format!("the standard descriptor {fd} refused the write: {error}"),
        )
    })
}

fn read_prefix(fd: RawFd, out: &mut [u8]) -> Result<(), CoreError> {
    standard(fd).read_exact(out).map_err(|error| {
        CoreError::new(
            CONTROL_ENDPOINT_FAILED,
            format!("source ended before the requested prefix: {error}"),
        )
    })
}

/// One close of the inherited descriptor itself, as the Windows mode closes the
/// inherited handle.
fn close_standard(fd: RawFd) {
    // SAFETY: the descriptor is the inherited standard slot, still open, and no
    // other owner exists in this process; dropping the owner closes it once.
    drop(unsafe { OwnedFd::from_raw_fd(fd) });
}

fn write_ready(marker: &str) -> Result<(), CoreError> {
    if marker.is_empty() {
        return Ok(());
    }
    std::fs::write(marker, "ready").map_err(|error| {
        CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!("the ready marker could not be written: {error}"),
        )
    })
}

fn wait_gate(gate: &str) -> Result<(), CoreError> {
    if gate.is_empty() {
        return Ok(());
    }
    let deadline = Instant::now() + GATE_LIMIT;
    while !Path::new(gate).exists() {
        if Instant::now() >= deadline {
            return Err(CoreError::new(
                HANDLE_OPERATION_FAILED,
                "the fixture gate did not open",
            ));
        }
        std::thread::sleep(GATE_POLL);
    }
    Ok(())
}

fn pattern(count: usize) -> Vec<u8> {
    (0..count).map(|index| (index % 251) as u8).collect()
}

fn hold_for_owned_cleanup() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}
