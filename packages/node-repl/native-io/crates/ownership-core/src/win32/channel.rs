use std::ptr;
use std::time::Instant;

use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_BROKEN_PIPE, ERROR_PIPE_NOT_CONNECTED, HANDLE,
};
use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};
use windows_sys::Win32::System::Pipes::PeekNamedPipe;

use super::handle::last_win32_error;
use crate::error::{CoreError, Result, CONTROL_ENDPOINT_FAILED, HANDSHAKE_INVALID};

/// Extracts one complete buffered line, if any.
///
/// This runs before any pipe peek so two lines delivered by one read are both
/// returned: the first immediately, the rest on subsequent calls even when the
/// peer writes nothing further.
pub(crate) fn take_line(buffer: &mut Vec<u8>, max_bytes: usize) -> Result<Option<String>> {
    let Some(position) = buffer.iter().position(|byte| *byte == b'\n') else {
        if buffer.len() > max_bytes {
            return Err(CoreError::new(
                HANDSHAKE_INVALID,
                "control line exceeds the bounded size",
            ));
        }
        return Ok(None);
    };
    let mut line: Vec<u8> = buffer.drain(..=position).collect();
    line.pop();
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    if line.len() > max_bytes {
        return Err(CoreError::new(
            HANDSHAKE_INVALID,
            "control line exceeds the bounded size",
        ));
    }
    String::from_utf8(line)
        .map(Some)
        .map_err(|_| CoreError::new(HANDSHAKE_INVALID, "control line is not valid UTF-8"))
}

/// Bounded, non-blocking line read from a byte-mode pipe.
///
/// `buffer` keeps partial data between calls. `None` means no complete line is
/// available before the deadline, or the peer closed after any buffered line was
/// drained. The bound applies to the accumulated line, so a peer that never sends
/// a newline cannot grow memory without limit.
pub(crate) fn read_line(
    handle: HANDLE,
    buffer: &mut Vec<u8>,
    max_bytes: usize,
    deadline: Instant,
) -> Result<Option<String>> {
    loop {
        if let Some(line) = take_line(buffer, max_bytes)? {
            return Ok(Some(line));
        }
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
                // Peer EOF: any complete line was already returned above, and a
                // trailing partial line is not a line.
                return Ok(None);
            }
            return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "PeekNamedPipe"));
        }
        if available > 0 {
            let mut chunk = [0u8; 1024];
            let mut read: u32 = 0;
            let ok = unsafe {
                ReadFile(
                    handle,
                    chunk.as_mut_ptr(),
                    chunk.len() as u32,
                    &mut read,
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "ReadFile"));
            }
            buffer.extend_from_slice(&chunk[..read as usize]);
            continue;
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Writes one line. The channel owns LF framing, so encoders emit pure payloads
/// and no writer can produce two lines glued together.
pub(crate) fn write_line(handle: HANDLE, text: &str) -> Result<()> {
    let mut framed: Vec<u8> = Vec::with_capacity(text.len() + 1);
    framed.extend_from_slice(text.as_bytes());
    if !framed.ends_with(b"\n") {
        framed.push(b'\n');
    }
    let bytes = framed.as_slice();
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
        return Err(last_win32_error(CONTROL_ENDPOINT_FAILED, "WriteFile"));
    }
    if written as usize != bytes.len() {
        return Err(CoreError::new(
            CONTROL_ENDPOINT_FAILED,
            "control write was truncated",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_two_lines_delivered_by_one_read() {
        let mut buffer = b"first\nsecond\n".to_vec();
        assert_eq!(
            take_line(&mut buffer, 64).expect("line"),
            Some("first".to_string())
        );
        assert_eq!(
            take_line(&mut buffer, 64).expect("line"),
            Some("second".to_string())
        );
        assert_eq!(take_line(&mut buffer, 64).expect("line"), None);
        assert!(buffer.is_empty());
    }

    #[test]
    fn keeps_the_second_line_buffered_until_requested() {
        let mut buffer =
            b"{\"kind\":\"worker-hello\"}\n{\"kind\":\"dev-child-launched\"}\n".to_vec();
        assert_eq!(
            take_line(&mut buffer, 4096).expect("line"),
            Some("{\"kind\":\"worker-hello\"}".to_string())
        );
        assert_eq!(
            take_line(&mut buffer, 4096).expect("line"),
            Some("{\"kind\":\"dev-child-launched\"}".to_string())
        );
    }

    #[test]
    fn strips_a_carriage_return() {
        let mut buffer = b"value\r\n".to_vec();
        assert_eq!(
            take_line(&mut buffer, 64).expect("line"),
            Some("value".to_string())
        );
    }

    #[test]
    fn holds_a_partial_line_without_error() {
        let mut buffer = b"partial".to_vec();
        assert_eq!(take_line(&mut buffer, 64).expect("line"), None);
        assert_eq!(buffer, b"partial");
    }

    #[test]
    fn rejects_an_oversized_line() {
        let mut buffer = b"toolong\n".to_vec();
        assert!(take_line(&mut buffer, 3).is_err());
    }
}
