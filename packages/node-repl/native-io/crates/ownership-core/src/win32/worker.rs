use std::time::Instant;

use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::System::Threading::{GetCurrentProcessId, GetProcessId};

use super::channel;
use super::handle::{OwnedHandle, WaitOutcome};
use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED};

/// Adopts a handle value the broker passed by inheritance.
///
/// The handle is cleared of `HANDLE_FLAG_INHERIT` immediately, before any
/// descendant launch, so a control or liveness handle can never leak into a
/// managed process tree.
pub(crate) fn adopt_inherited(value: u64) -> Result<OwnedHandle> {
    if value == 0 || value > usize::MAX as u64 {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            "inherited handle value is out of range",
        ));
    }
    let raw = value as usize as HANDLE;
    let handle = OwnedHandle::from_raw_checked(raw, HANDLE_OPERATION_FAILED, "inherited handle")?;
    handle.clear_inheritance()?;
    Ok(handle)
}

/// Worker-side broker lifetime observation. Waiting on this handle signals
/// broker death without any JavaScript involvement.
pub struct LivenessHandle {
    handle: OwnedHandle,
}

impl LivenessHandle {
    pub fn adopt(value: u64) -> Result<Self> {
        Ok(Self {
            handle: adopt_inherited(value)?,
        })
    }

    pub fn wait(&self, milliseconds: u32) -> WaitOutcome {
        self.handle.wait(milliseconds)
    }

    pub fn is_broker_gone(&self) -> bool {
        matches!(self.handle.wait(0), WaitOutcome::Signaled)
    }

    /// The broker process this handle refers to.
    ///
    /// The handle was opened by the broker on itself and passed at creation, so
    /// this is the trusted bootstrap identity, not a value the worker was told.
    /// It returns `None` when the granted access cannot answer the query.
    pub fn broker_pid(&self) -> Option<u32> {
        let pid = unsafe { GetProcessId(self.handle.as_raw()) };
        (pid != 0).then_some(pid)
    }
}

/// Worker-side bounded byte channel: writes startup/state lines toward the
/// broker or reads bounded control commands from it.
pub struct InheritedChannel {
    handle: OwnedHandle,
    read_buffer: Vec<u8>,
}

impl InheritedChannel {
    pub fn adopt(value: u64) -> Result<Self> {
        Ok(Self {
            handle: adopt_inherited(value)?,
            read_buffer: Vec::with_capacity(256),
        })
    }

    pub fn send_line(&self, text: &str) -> Result<()> {
        channel::write_line(self.handle.as_raw(), text)
    }

    pub fn read_line(&mut self, max_bytes: usize, deadline: Instant) -> Result<Option<String>> {
        channel::read_line(
            self.handle.as_raw(),
            &mut self.read_buffer,
            max_bytes,
            deadline,
        )
    }
}

pub fn current_pid() -> u32 {
    unsafe { GetCurrentProcessId() }
}
