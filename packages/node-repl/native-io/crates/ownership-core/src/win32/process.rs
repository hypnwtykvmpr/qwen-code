use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::System::Threading::GetExitCodeProcess;

use super::handle::{last_win32_error, OwnedHandle, WaitOutcome};
use crate::error::{Result, HANDLE_OPERATION_FAILED};

/// A launched child. The process handle is the only completion authority; the
/// pid is diagnostic and is never used to signal anything.
pub struct ChildProcess {
    process: OwnedHandle,
    pid: u32,
}

impl ChildProcess {
    pub(crate) fn new(process: OwnedHandle, pid: u32) -> Self {
        Self { process, pid }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The retained process handle, never a pid-based lookup.
    pub(super) fn raw_handle(&self) -> HANDLE {
        self.process.as_raw()
    }

    pub fn wait(&self, milliseconds: u32) -> WaitOutcome {
        self.process.wait(milliseconds)
    }

    pub fn has_exited(&self) -> bool {
        matches!(self.process.wait(0), WaitOutcome::Signaled)
    }

    pub fn exit_code(&self) -> Result<u32> {
        let mut code: u32 = 0;
        let ok = unsafe { GetExitCodeProcess(self.process.as_raw(), &mut code) };
        if ok == 0 {
            return Err(last_win32_error(
                HANDLE_OPERATION_FAILED,
                "GetExitCodeProcess",
            ));
        }
        Ok(code)
    }

    /// `Some(code)` once the process handle is signaled, `None` while the
    /// process is still live. A signaled handle means the process exited, so 259
    /// is reported as the real exit status it is, not as a live-process sentinel.
    pub fn observed_exit_code(&self) -> Result<Option<u32>> {
        if !self.has_exited() {
            return Ok(None);
        }
        self.exit_code().map(Some)
    }
}
