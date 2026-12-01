use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;
use std::ptr;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_FILE_NOT_FOUND, ERROR_PIPE_BUSY, GENERIC_READ, GENERIC_WRITE,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows_sys::Win32::Storage::FileSystem::{SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT};
use windows_sys::Win32::System::Pipes::WaitNamedPipeW;

use super::handle::{last_win32_error, OwnedHandle};
use super::pipes::{read_available, write_handle, ReadOutcome, WriteResult};
use crate::error::{Result, CONTROL_ENDPOINT_FAILED};

/// Client end of a private duplex IPC connection (byte-mode named pipe).
///
/// The worker only connects; it never creates a public listener. Reads are
/// bounded and polled, and writes report the exact accepted prefix.
/// The one SQOS flags constructor both pipe-client open sites use. A client
/// that connects to a server it did not create must never hand over a token
/// the server can act with: identification-only impersonation, always. One
/// constructor exists so neither open site can drift from the other â€” a
/// regression that drops the flags here fails the constructors' agreement
/// test instead of silently shipping.
pub(crate) fn pipe_client_sqos_flags() -> u32 {
    SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION
}

pub struct DuplexPipe {
    handle: OwnedHandle,
}

impl DuplexPipe {
    /// Connects to a named-pipe server, retrying a busy or not-yet-created pipe
    /// until the deadline. The name comes from the launch argv.
    pub fn connect(path: &OsStr, deadline: Instant) -> Result<Self> {
        let name = wide_null(path);
        loop {
            let raw = unsafe {
                CreateFileW(
                    name.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE,
                    ptr::null(),
                    OPEN_EXISTING,
                    // SQOS with identification-only impersonation: the server
                    // never receives a token it can act with.
                    pipe_client_sqos_flags(),
                    ptr::null_mut(),
                )
            };
            if let Some(handle) = OwnedHandle::from_raw(raw) {
                return Ok(Self { handle });
            }
            let error = unsafe { GetLastError() };
            if error == ERROR_PIPE_BUSY {
                let remaining = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(u32::MAX as u128) as u32;
                if remaining == 0 {
                    return Err(last_win32_error(
                        CONTROL_ENDPOINT_FAILED,
                        "WaitNamedPipe(deadline)",
                    ));
                }
                unsafe { WaitNamedPipeW(name.as_ptr(), remaining) };
                continue;
            }
            if error == ERROR_FILE_NOT_FOUND {
                if Instant::now() >= deadline {
                    return Err(last_win32_error(
                        CONTROL_ENDPOINT_FAILED,
                        "CreateFileW(ipc connect)",
                    ));
                }
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
            return Err(last_win32_error(
                CONTROL_ENDPOINT_FAILED,
                "CreateFileW(ipc connect)",
            ));
        }
    }

    /// Duplicates the handle so a reader and a writer can operate without a
    /// shared lock. Both ends refer to the same pipe instance.
    pub fn duplicate(&self) -> Result<Self> {
        use windows_sys::Win32::Foundation::DuplicateHandle;
        use windows_sys::Win32::System::Threading::GetCurrentProcess;
        let process = unsafe { GetCurrentProcess() };
        let mut duplicate: windows_sys::Win32::Foundation::HANDLE = ptr::null_mut();
        let ok = unsafe {
            DuplicateHandle(
                process,
                self.handle_value(),
                process,
                &mut duplicate,
                0,
                0,
                windows_sys::Win32::Foundation::DUPLICATE_SAME_ACCESS,
            )
        };
        if ok == 0 {
            return Err(last_win32_error(
                CONTROL_ENDPOINT_FAILED,
                "DuplicateHandle(ipc)",
            ));
        }
        OwnedHandle::from_raw_checked(duplicate, CONTROL_ENDPOINT_FAILED, "duplicated ipc handle")
            .map(|handle| Self { handle })
    }

    pub fn read(&mut self, max_bytes: usize, deadline: Instant) -> Result<ReadOutcome> {
        read_available(self.handle_value(), max_bytes, deadline)
    }

    pub fn write(&mut self, bytes: &[u8]) -> WriteResult {
        write_handle(self.handle_value(), bytes)
    }

    fn handle_value(&self) -> windows_sys::Win32::Foundation::HANDLE {
        self.handle.as_raw()
    }
}

impl std::fmt::Debug for DuplexPipe {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DuplexPipe(..)")
    }
}

fn wide_null(value: &OsStr) -> Vec<u16> {
    let mut wide: Vec<u16> = value.encode_wide().collect();
    wide.push(0);
    wide
}

#[cfg(test)]
mod sqos_tests {
    use super::pipe_client_sqos_flags;
    use windows_sys::Win32::Storage::FileSystem::{SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT};

    #[test]
    fn the_shared_constructor_always_requests_identification_only_sqos() {
        // Both open sites use this one constructor: dropping either flag here
        // is the regression the audit named â€” a server the worker connects to
        // would receive a token it can act with. Asserting the constructor's
        // bits is asserting what both connectors pass.
        let flags = pipe_client_sqos_flags();
        assert_ne!(
            flags & SECURITY_SQOS_PRESENT,
            0,
            "the SQOS-present bit is what makes the impersonation level apply"
        );
        assert_ne!(
            flags & SECURITY_IDENTIFICATION,
            0,
            "identification-only: the server never receives a delegable token"
        );
    }
}
