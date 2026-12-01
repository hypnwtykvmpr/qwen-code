use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, SetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT,
    INVALID_HANDLE_VALUE, WAIT_ABANDONED, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::System::Threading::WaitForSingleObject;

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED};

/// Outcome of a bounded wait on an owned kernel handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitOutcome {
    Signaled,
    TimedOut,
    Abandoned,
    Failed,
}

/// A single-owner close-on-drop wrapper.
///
/// `HANDLE` values are process-wide and the operations used here (wait, query,
/// duplicate, close) are safe from any thread of the owning process, so the
/// wrapper is `Send`/`Sync` while remaining non-cloneable.
pub struct OwnedHandle {
    raw: HANDLE,
}

unsafe impl Send for OwnedHandle {}
unsafe impl Sync for OwnedHandle {}

impl OwnedHandle {
    /// Takes ownership of a raw handle. Null and `INVALID_HANDLE_VALUE` are
    /// treated as "no handle" without closing them.
    pub(crate) fn from_raw(raw: HANDLE) -> Option<Self> {
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            None
        } else {
            Some(Self { raw })
        }
    }

    pub(crate) fn from_raw_checked(raw: HANDLE, code: &'static str, what: &str) -> Result<Self> {
        Self::from_raw(raw).ok_or_else(|| last_win32_error(code, what))
    }

    pub(crate) fn as_raw(&self) -> HANDLE {
        self.raw
    }

    /// Numeric handle value as a child process sees it after inheritance.
    pub fn value(&self) -> u64 {
        self.raw as usize as u64
    }

    pub(crate) fn set_inheritable(&self) -> Result<()> {
        let ok =
            unsafe { SetHandleInformation(self.raw, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) };
        if ok == 0 {
            return Err(last_win32_error(
                HANDLE_OPERATION_FAILED,
                "SetHandleInformation(inheritable)",
            ));
        }
        Ok(())
    }

    pub(crate) fn clear_inheritance(&self) -> Result<()> {
        let ok = unsafe { SetHandleInformation(self.raw, HANDLE_FLAG_INHERIT, 0) };
        if ok == 0 {
            return Err(last_win32_error(
                HANDLE_OPERATION_FAILED,
                "SetHandleInformation(non-inheritable)",
            ));
        }
        Ok(())
    }

    pub fn wait(&self, milliseconds: u32) -> WaitOutcome {
        match unsafe { WaitForSingleObject(self.raw, milliseconds) } {
            WAIT_OBJECT_0 => WaitOutcome::Signaled,
            WAIT_TIMEOUT => WaitOutcome::TimedOut,
            WAIT_ABANDONED => WaitOutcome::Abandoned,
            WAIT_FAILED => WaitOutcome::Failed,
            _ => WaitOutcome::Failed,
        }
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // Closing an owned handle is the only cleanup that is always safe, even
        // during loader-lock teardown: it does not wait or join.
        unsafe {
            CloseHandle(self.raw);
        }
    }
}

pub(crate) fn last_win32_error(code: &'static str, what: &str) -> CoreError {
    let error = unsafe { GetLastError() };
    CoreError::win32(code, format!("{what} failed"), error)
}
