use std::ptr;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_OPERATION_ABORTED,
    ERROR_PIPE_NOT_CONNECTED, HANDLE,
};
use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};
use windows_sys::Win32::System::Pipes::{CreatePipe, PeekNamedPipe};

use super::handle::{last_win32_error, OwnedHandle};
use crate::error::{CoreError, Result, CONTROL_ENDPOINT_FAILED};

/// One read from a byte-mode pipe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutcome {
    Data(Vec<u8>),
    Eof,
    Timeout,
}

/// Outcome of one bounded read that appends directly into caller-owned storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadIntoOutcome {
    Filled,
    Eof,
    Timeout,
}

/// Outcome of one bounded write, including the exact prefix the OS accepted
/// before any failure. A caller must report `written` even when `error` is set.
#[derive(Debug)]
pub struct WriteResult {
    pub written: usize,
    pub error: Option<CoreError>,
}

impl WriteResult {
    pub fn complete(written: usize) -> Self {
        Self {
            written,
            error: None,
        }
    }

    pub fn failed(written: usize, error: CoreError) -> Self {
        Self {
            written,
            error: Some(error),
        }
    }
}

/// Parent-side read end.
pub struct PipeReader {
    handle: OwnedHandle,
}

/// Parent-side write end.
pub struct PipeWriter {
    handle: OwnedHandle,
}

/// Child ends created with the parent's ends. Dropping an unlaunched set closes
/// both sides, so a failed launch cannot leak a pipe.
pub struct ChildPipes {
    pub stdin_child: OwnedHandle,
    pub stdout_child: OwnedHandle,
    pub stderr_child: OwnedHandle,
    pub stdin_parent: PipeWriter,
    pub stdout_parent: PipeReader,
    pub stderr_parent: PipeReader,
}

impl ChildPipes {
    pub fn create() -> Result<Self> {
        // stdin: the child reads, the parent writes.
        let (stdin_child, stdin_parent) = create_pipe()?;
        // stdout/stderr: the child writes, the parent reads.
        let (stdout_parent, stdout_child) = create_pipe()?;
        let (stderr_parent, stderr_child) = create_pipe()?;

        stdin_child.set_inheritable()?;
        stdout_child.set_inheritable()?;
        stderr_child.set_inheritable()?;

        Ok(Self {
            stdin_child,
            stdout_child,
            stderr_child,
            stdin_parent: PipeWriter {
                handle: stdin_parent,
            },
            stdout_parent: PipeReader {
                handle: stdout_parent,
            },
            stderr_parent: PipeReader {
                handle: stderr_parent,
            },
        })
    }
}

/// One stdin pipe: the child reads the inheritable end, the worker writes.
///
/// `buffer_bytes` is a request to `CreatePipe`; `None` keeps the system default.
/// The value is advisory on Windows, never a guarantee.
pub fn create_input_pipe(buffer_bytes: Option<u32>) -> Result<(OwnedHandle, PipeWriter)> {
    let (read, write) = create_pipe_sized(buffer_bytes)?;
    read.set_inheritable()?;
    Ok((read, PipeWriter { handle: write }))
}

/// One captured output pipe: the child writes the inheritable end, the worker
/// reads. `buffer_bytes` has the same advisory meaning as `create_input_pipe`.
pub fn create_output_pipe(buffer_bytes: Option<u32>) -> Result<(OwnedHandle, PipeReader)> {
    let (read, write) = create_pipe_sized(buffer_bytes)?;
    write.set_inheritable()?;
    Ok((write, PipeReader { handle: read }))
}

/// One interstage edge. Both ends are inherited by different children and each
/// end is used by exactly one child; the caller owns both until it moves each
/// into its launch.
pub fn create_edge_pipe(buffer_bytes: Option<u32>) -> Result<(OwnedHandle, OwnedHandle)> {
    let (read, write) = create_pipe_sized(buffer_bytes)?;
    read.set_inheritable()?;
    write.set_inheritable()?;
    Ok((read, write))
}

impl PipeReader {
    /// Adopts an inherited handle and clears its inheritance flag immediately.
    pub fn adopt(value: u64) -> Result<Self> {
        Ok(Self {
            handle: super::worker::adopt_inherited(value)?,
        })
    }

    /// Bounded read. The pipe is polled, so a read never blocks past the deadline.
    pub fn read(&mut self, max_bytes: usize, deadline: Instant) -> Result<ReadOutcome> {
        read_available(self.handle.as_raw(), max_bytes, deadline)
    }

    /// Bounded read that appends directly into `out` using its existing
    /// allocation. No second segment-sized buffer is created. The caller
    /// reserves enough capacity for `max_bytes`.
    pub(crate) fn read_into(
        &mut self,
        out: &mut Vec<u8>,
        max_bytes: usize,
        deadline: Instant,
    ) -> Result<ReadIntoOutcome> {
        read_available_into(self.handle.as_raw(), out, max_bytes, deadline)
    }

    /// True when the writer has closed and no buffered byte remains.
    pub fn is_eof(&self) -> bool {
        let mut available: u32 = 0;
        let ok = unsafe {
            PeekNamedPipe(
                self.handle.as_raw(),
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                &mut available,
                ptr::null_mut(),
            )
        };
        ok == 0
    }
}

impl PipeWriter {
    /// Adopts an inherited handle and clears its inheritance flag immediately.
    pub fn adopt(value: u64) -> Result<Self> {
        Ok(Self {
            handle: super::worker::adopt_inherited(value)?,
        })
    }

    /// One bounded write. Returns the exact accepted prefix; a short count is
    /// reported, never hidden.
    pub fn write(&mut self, bytes: &[u8]) -> WriteResult {
        write_handle(self.handle.as_raw(), bytes)
    }

    /// One typed write used by the consumer relay lane. The exact accepted
    /// prefix and the typed closure/cancellation/error classification are
    /// retained; no message text is parsed.
    pub(crate) fn write_typed(&mut self, bytes: &[u8]) -> TypedWriteResult {
        write_handle_typed(self.handle.as_raw(), bytes)
    }

    /// Closes the writer, which gives the child a clean stdin EOF.
    pub fn close(self) {
        drop(self);
    }
}

pub(crate) fn read_available(
    handle: HANDLE,
    max_bytes: usize,
    deadline: Instant,
) -> Result<ReadOutcome> {
    loop {
        let mut available: u32 = 0;
        let ok = unsafe {
            PeekNamedPipe(
                handle,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                &mut available,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            let error = unsafe { GetLastError() };
            if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
                return Ok(ReadOutcome::Eof);
            }
            return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "PeekNamedPipe"));
        }
        if available > 0 {
            let length = (available as usize).min(max_bytes.max(1));
            let mut buffer = vec![0u8; length];
            let mut read: u32 = 0;
            let ok = unsafe {
                ReadFile(
                    handle,
                    buffer.as_mut_ptr(),
                    buffer.len() as u32,
                    &mut read,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                let error = unsafe { GetLastError() };
                if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
                    return Ok(ReadOutcome::Eof);
                }
                return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "ReadFile"));
            }
            if read == 0 {
                return Ok(ReadOutcome::Eof);
            }
            buffer.truncate(read as usize);
            return Ok(ReadOutcome::Data(buffer));
        }
        if Instant::now() >= deadline {
            return Ok(ReadOutcome::Timeout);
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

pub(crate) fn read_available_into(
    handle: HANDLE,
    out: &mut Vec<u8>,
    max_bytes: usize,
    deadline: Instant,
) -> Result<ReadIntoOutcome> {
    loop {
        let mut available: u32 = 0;
        let ok = unsafe {
            PeekNamedPipe(
                handle,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                &mut available,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            let error = unsafe { GetLastError() };
            if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
                return Ok(ReadIntoOutcome::Eof);
            }
            return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "PeekNamedPipe"));
        }
        if available > 0 {
            let space = (available as usize).min(max_bytes);
            if space == 0 {
                return Ok(ReadIntoOutcome::Filled);
            }
            let start = out.len();
            out.reserve(space);
            let mut read: u32 = 0;
            let ok = unsafe {
                ReadFile(
                    handle,
                    out.as_mut_ptr().add(start),
                    space as u32,
                    &mut read,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                let error = unsafe { GetLastError() };
                if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
                    return Ok(ReadIntoOutcome::Eof);
                }
                return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "ReadFile"));
            }
            if read == 0 {
                return Ok(ReadIntoOutcome::Eof);
            }
            // The read initialized exactly `read` bytes in the spare capacity.
            unsafe { out.set_len(start + read as usize) };
            return Ok(ReadIntoOutcome::Filled);
        }
        if Instant::now() >= deadline {
            return Ok(ReadIntoOutcome::Timeout);
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

pub(crate) fn write_handle(handle: HANDLE, bytes: &[u8]) -> WriteResult {
    if bytes.is_empty() {
        return WriteResult::complete(0);
    }
    let mut written: u32 = 0;
    let ok = unsafe {
        WriteFile(
            handle,
            bytes.as_ptr(),
            bytes.len() as u32,
            &mut written,
            ptr::null_mut(),
        )
    };
    if ok == 0 {
        let error = unsafe { GetLastError() };
        if error == ERROR_BROKEN_PIPE || error == ERROR_PIPE_NOT_CONNECTED {
            return WriteResult::failed(
                written as usize,
                CoreError::new(CONTROL_ENDPOINT_FAILED, "the peer closed the pipe"),
            );
        }
        return WriteResult::failed(
            written as usize,
            last_win32_error(CONTROL_ENDPOINT_FAILED, "WriteFile"),
        );
    }
    WriteResult::complete(written as usize)
}

/// Typed failure of one pipe write. The exact Win32 code is retained instead of
/// being reconstructed from a human-readable message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PipeWriteFault {
    /// The peer closed or disconnected the pipe.
    PeerClosed { win32_code: u32 },
    /// The blocked write was cancelled through `CancelSynchronousIo`.
    Cancelled { win32_code: u32 },
    /// Any other native write error, with its exact code.
    Os { win32_code: u32, error: CoreError },
}

/// One typed bounded write, including the exact accepted prefix.
#[derive(Debug)]
pub(crate) struct TypedWriteResult {
    pub written: usize,
    pub fault: Option<PipeWriteFault>,
}

pub(crate) fn write_handle_typed(handle: HANDLE, bytes: &[u8]) -> TypedWriteResult {
    if bytes.is_empty() {
        return TypedWriteResult {
            written: 0,
            fault: None,
        };
    }
    let mut written: u32 = 0;
    let ok = unsafe {
        WriteFile(
            handle,
            bytes.as_ptr(),
            bytes.len() as u32,
            &mut written,
            ptr::null_mut(),
        )
    };
    if ok == 0 {
        let win32_code = unsafe { GetLastError() };
        let fault = match win32_code {
            ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED | ERROR_NO_DATA => {
                PipeWriteFault::PeerClosed { win32_code }
            }
            ERROR_OPERATION_ABORTED => PipeWriteFault::Cancelled { win32_code },
            _ => PipeWriteFault::Os {
                win32_code,
                error: CoreError::win32(CONTROL_ENDPOINT_FAILED, "WriteFile failed", win32_code),
            },
        };
        return TypedWriteResult {
            written: written as usize,
            fault: Some(fault),
        };
    }
    TypedWriteResult {
        written: written as usize,
        fault: None,
    }
}

/// The four ends of one relay edge. Both child ends are inheritable; the relay
/// retains only read-A and write-B.
pub(crate) struct RelayPipeEnds {
    pub producer_write: OwnedHandle,
    pub consumer_read: OwnedHandle,
    pub relay_read: PipeReader,
    pub relay_write: PipeWriter,
}

/// Creates pipe A and pipe B for one consumer relay edge.
pub(crate) fn relay_pipe_ends(buffer_bytes: Option<u32>) -> Result<RelayPipeEnds> {
    let (read_a, write_a) = create_pipe_sized(buffer_bytes)?;
    write_a.set_inheritable()?;
    let (read_b, write_b) = create_pipe_sized(buffer_bytes)?;
    read_b.set_inheritable()?;
    Ok(RelayPipeEnds {
        producer_write: write_a,
        consumer_read: read_b,
        relay_read: PipeReader { handle: read_a },
        relay_write: PipeWriter { handle: write_b },
    })
}

fn create_pipe() -> Result<(OwnedHandle, OwnedHandle)> {
    create_pipe_sized(None)
}

fn create_pipe_sized(buffer_bytes: Option<u32>) -> Result<(OwnedHandle, OwnedHandle)> {
    let mut read: HANDLE = ptr::null_mut();
    let mut write: HANDLE = ptr::null_mut();
    let ok = unsafe {
        CreatePipe(
            &mut read,
            &mut write,
            ptr::null(),
            buffer_bytes.unwrap_or(0),
        )
    };
    if ok == 0 {
        return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "CreatePipe"));
    }
    let read = OwnedHandle::from_raw_checked(read, CONTROL_ENDPOINT_FAILED, "pipe read end")?;
    let write = OwnedHandle::from_raw_checked(write, CONTROL_ENDPOINT_FAILED, "pipe write end")?;
    Ok((read, write))
}
