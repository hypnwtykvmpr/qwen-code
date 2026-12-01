use std::ptr;
use std::time::Instant;

use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::System::Pipes::CreatePipe;
use windows_sys::Win32::System::Threading::{
    GetCurrentProcessId, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
};

use super::channel;
use super::handle::{last_win32_error, OwnedHandle};
use crate::error::{Result, CONTROL_ENDPOINT_FAILED};

/// Parent-side control endpoints: the worker writes startup/state lines here and
/// reads bounded control lines from here. No workload byte ever crosses them.
pub struct ControlEndpoints {
    hello_read: OwnedHandle,
    control_write: OwnedHandle,
    read_buffer: Vec<u8>,
}

/// Child-side ends plus the broker liveness handle. Holding this value keeps the
/// inheritable copies alive; dropping it closes every parent copy, which is the
/// required close point after creation, on failure and after late cancellation.
pub struct ChildInheritance {
    hello_write: OwnedHandle,
    control_read: OwnedHandle,
    broker_liveness: OwnedHandle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildEndpointValues {
    pub hello_write: u64,
    pub control_read: u64,
    pub broker_liveness: u64,
}

impl ControlEndpoints {
    pub fn create() -> Result<(Self, ChildInheritance)> {
        let (hello_read, hello_write) = create_pipe()?;
        let (control_read, control_write) = create_pipe()?;

        hello_write.set_inheritable()?;
        control_read.set_inheritable()?;
        let broker_liveness = open_broker_liveness()?;

        Ok((
            Self {
                hello_read,
                control_write,
                read_buffer: Vec::with_capacity(512),
            },
            ChildInheritance {
                hello_write,
                control_read,
                broker_liveness,
            },
        ))
    }

    /// Bounded read of at most one line. `None` means the deadline passed without
    /// a complete line.
    pub fn read_line(&mut self, max_bytes: usize, deadline: Instant) -> Result<Option<String>> {
        channel::read_line(
            self.hello_read.as_raw(),
            &mut self.read_buffer,
            max_bytes,
            deadline,
        )
    }

    pub fn send_line(&self, text: &str) -> Result<()> {
        channel::write_line(self.control_write.as_raw(), text)
    }
}

impl ChildInheritance {
    pub fn values(&self) -> ChildEndpointValues {
        ChildEndpointValues {
            hello_write: self.hello_write.value(),
            control_read: self.control_read.value(),
            broker_liveness: self.broker_liveness.value(),
        }
    }

    /// Inheritable handles in the fixed order the launch code expects. The outer
    /// Job handle is never part of this list.
    pub(crate) fn handles(&self) -> [HANDLE; 3] {
        [
            self.hello_write.as_raw(),
            self.control_read.as_raw(),
            self.broker_liveness.as_raw(),
        ]
    }
}

fn create_pipe() -> Result<(OwnedHandle, OwnedHandle)> {
    let mut read: HANDLE = ptr::null_mut();
    let mut write: HANDLE = ptr::null_mut();
    let ok = unsafe { CreatePipe(&mut read, &mut write, ptr::null(), 0) };
    if ok == 0 {
        return Err(last_win32_error(
            CONTROL_ENDPOINT_FAILED,
            "CreatePipe(worker control)",
        ));
    }
    let read = OwnedHandle::from_raw_checked(read, CONTROL_ENDPOINT_FAILED, "pipe read end")?;
    let write = OwnedHandle::from_raw_checked(write, CONTROL_ENDPOINT_FAILED, "pipe write end")?;
    Ok((read, write))
}

/// Opens the calling broker's own process with `SYNCHRONIZE` plus the query
/// access needed to derive the trusted broker PID, and makes the handle
/// inheritable so it can be the worker's death signal. The worker clears the
/// inheritance flag before launching any descendant.
fn open_broker_liveness() -> Result<OwnedHandle> {
    let raw = unsafe {
        OpenProcess(
            PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
            0,
            GetCurrentProcessId(),
        )
    };
    let handle =
        OwnedHandle::from_raw_checked(raw, CONTROL_ENDPOINT_FAILED, "OpenProcess(SYNCHRONIZE)")?;
    handle.set_inheritable()?;
    Ok(handle)
}
