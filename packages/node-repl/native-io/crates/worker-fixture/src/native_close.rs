//! Development-only close-sensitive fixture modes.
//!
//! Node's Windows `uv_fs_close` returns success without closing `fd <= 2`, so a
//! Node fixture cannot prove that a standard endpoint was closed while its root
//! stays live. These modes operate on the inherited standard handles directly:
//! bounded `ReadFile`/`WriteFile`, one checked `CloseHandle`, then
//! `SetStdHandle(NULL)` for that slot. They never duplicate the selected handle
//! and never build a cached stdio wrapper.

use std::ffi::OsString;
use std::path::Path;
use std::time::{Duration, Instant};

use ownership_core::error::{
    CoreError, CONTROL_ENDPOINT_FAILED, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT, LAUNCH_FAILED,
};

const STD_INPUT_HANDLE: u32 = -10i32 as u32;
const STD_OUTPUT_HANDLE: u32 = -11i32 as u32;
const STD_ERROR_HANDLE: u32 = -12i32 as u32;
const CHUNK_BYTES: usize = 65_536;
const GATE_LIMIT: Duration = Duration::from_secs(15);
const GATE_POLL: Duration = Duration::from_millis(5);
const ERROR_BROKEN_PIPE: u32 = 109;
const ERROR_PIPE_NOT_CONNECTED: u32 = 233;

type Handle = *mut std::ffi::c_void;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetStdHandle(nstdhandle: u32) -> Handle;
    fn SetStdHandle(nstdhandle: u32, hhandle: Handle) -> i32;
    fn ReadFile(
        hfile: Handle,
        lpbuffer: *mut u8,
        nnumberofbytestoread: u32,
        lpnumberofbytesread: *mut u32,
        lpoverlapped: *mut std::ffi::c_void,
    ) -> i32;
    fn WriteFile(
        hfile: Handle,
        lpbuffer: *const u8,
        nnumberofbytestowrite: u32,
        lpnumberofbyteswritten: *mut u32,
        lpoverlapped: *mut std::ffi::c_void,
    ) -> i32;
    fn CloseHandle(hobject: Handle) -> i32;
    fn GetLastError() -> u32;
}

/// Positional CLI mirrors the Node stage fixture:
/// `<mode> <index> <amount> <marker> <gate>`.
pub fn run(mode: &str, args: &[OsString]) -> Result<(), CoreError> {
    let index = positional(args, 0).unwrap_or_default();
    let amount = positional(args, 1).unwrap_or_else(|| "0".to_string());
    let marker = positional(args, 2).unwrap_or_default();
    let gate = positional(args, 3).unwrap_or_default();

    write_stderr_marker(&index)?;
    match mode {
        "consumer-close-gated" => {
            let input = standard(STD_INPUT_HANDLE, "standard input")?;
            close_standard(STD_INPUT_HANDLE, input)?;
            write_ready(&marker)?;
            wait_gate(&gate)?;
            Ok(())
        }
        "consumer-prefix" => {
            let count = parse_amount(&amount)?;
            let mut bytes = vec![0u8; count];
            let input = standard(STD_INPUT_HANDLE, "standard input")?;
            read_prefix(input, &mut bytes)?;
            let output = standard(STD_OUTPUT_HANDLE, "standard output")?;
            write_all(output, &bytes)?;
            close_standard(STD_INPUT_HANDLE, input)?;
            write_ready(&marker)?;
            wait_gate(&gate)?;
            Ok(())
        }
        "consumer-eof-idle" => {
            let count = parse_amount(&amount)?;
            let output = standard(STD_OUTPUT_HANDLE, "standard output")?;
            write_all(output, &pattern(count))?;
            close_standard(STD_OUTPUT_HANDLE, output)?;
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

/// The inherited handle itself, never a duplicate. `GetStdHandle` returns the
/// existing process-table value, so one `CloseHandle` closes it process-wide.
fn standard(slot: u32, name: &str) -> Result<Handle, CoreError> {
    let handle = unsafe { GetStdHandle(slot) };
    if handle.is_null() || handle == (-1isize as Handle) {
        return Err(last_error(LAUNCH_FAILED, name));
    }
    Ok(handle)
}

fn write_stderr_marker(index: &str) -> Result<(), CoreError> {
    let error = standard(STD_ERROR_HANDLE, "standard error")?;
    write_all(error, format!("stderr-{index}").as_bytes())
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

fn read_prefix(handle: Handle, out: &mut [u8]) -> Result<(), CoreError> {
    let mut at = 0usize;
    while at < out.len() {
        let take = (out.len() - at).min(CHUNK_BYTES) as u32;
        let mut read: u32 = 0;
        let ok = unsafe {
            ReadFile(
                handle,
                out[at..].as_mut_ptr(),
                take,
                &mut read,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            let error = unsafe { GetLastError() };
            if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
                return Err(CoreError::new(
                    CONTROL_ENDPOINT_FAILED,
                    "source ended before the requested prefix",
                ));
            }
            return Err(CoreError::win32(CONTROL_ENDPOINT_FAILED, "ReadFile", error));
        }
        if read == 0 {
            return Err(CoreError::new(
                CONTROL_ENDPOINT_FAILED,
                "source ended before the requested prefix",
            ));
        }
        at += read as usize;
    }
    Ok(())
}

fn write_all(handle: Handle, bytes: &[u8]) -> Result<(), CoreError> {
    let mut at = 0usize;
    while at < bytes.len() {
        let take = (bytes.len() - at).min(CHUNK_BYTES) as u32;
        let mut written: u32 = 0;
        let ok = unsafe {
            WriteFile(
                handle,
                bytes[at..].as_ptr(),
                take,
                &mut written,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(last_error(CONTROL_ENDPOINT_FAILED, "WriteFile"));
        }
        if written == 0 {
            return Err(CoreError::new(
                CONTROL_ENDPOINT_FAILED,
                "WriteFile accepted no bytes",
            ));
        }
        at += written as usize;
    }
    Ok(())
}

/// One checked close, then the slot is cleared so later fixture work cannot
/// reuse a closed value. A failed close never publishes the ready marker.
fn close_standard(slot: u32, handle: Handle) -> Result<(), CoreError> {
    let closed = unsafe { CloseHandle(handle) };
    if closed == 0 {
        return Err(last_error(HANDLE_OPERATION_FAILED, "CloseHandle"));
    }
    let cleared = unsafe { SetStdHandle(slot, std::ptr::null_mut()) };
    if cleared == 0 {
        return Err(last_error(HANDLE_OPERATION_FAILED, "SetStdHandle"));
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

fn last_error(code: &'static str, what: &str) -> CoreError {
    CoreError::win32(code, what, unsafe { GetLastError() })
}
