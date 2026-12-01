use std::mem::size_of;
use std::ptr;

use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, IsProcessInJob, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
    TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::GetCurrentProcess;

use super::handle::{last_win32_error, OwnedHandle};
use super::process::ChildProcess;
use crate::error::{
    Result, JOB_CONFIGURE_FAILED, JOB_CREATE_FAILED, JOB_QUERY_FAILED, JOB_TERMINATE_FAILED,
};

/// An unnamed, non-inheritable, kill-on-close Job.
///
/// The handle is never named, never duplicated into another process and never
/// placed in an inherited-handle list. Closing the last reference terminates the
/// contained tree in the kernel.
pub struct Job {
    handle: OwnedHandle,
}

impl Job {
    /// Creates an empty Job and applies kill-on-close before anything is
    /// launched into it. Breakaway and silent breakaway stay disabled.
    pub fn create() -> Result<Self> {
        let raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        let mut job = Self {
            handle: OwnedHandle::from_raw_checked(raw, JOB_CREATE_FAILED, "CreateJobObjectW")?,
        };
        // CreateJobObjectW(NULL, NULL) already yields a non-inheritable handle;
        // assert it explicitly so a future change cannot leak the boundary.
        job.handle.clear_inheritance()?;
        job.configure_kill_on_close()?;
        Ok(job)
    }

    fn configure_kill_on_close(&mut self) -> Result<()> {
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            SetInformationJobObject(
                self.handle.as_raw(),
                JobObjectExtendedLimitInformation,
                &limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION as *const std::ffi::c_void,
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            return Err(last_win32_error(
                JOB_CONFIGURE_FAILED,
                "SetInformationJobObject(kill-on-close)",
            ));
        }
        Ok(())
    }

    /// Number of processes the kernel still accounts to this Job's hierarchy.
    pub fn active_processes(&self) -> Result<u32> {
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        let mut returned: u32 = 0;
        let ok = unsafe {
            QueryInformationJobObject(
                self.handle.as_raw(),
                JobObjectBasicAccountingInformation,
                &mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION
                    as *mut std::ffi::c_void,
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                &mut returned,
            )
        };
        if ok == 0 {
            return Err(last_win32_error(
                JOB_QUERY_FAILED,
                "QueryInformationJobObject(active processes)",
            ));
        }
        Ok(accounting.ActiveProcesses)
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.active_processes()? == 0)
    }

    /// Requests termination of the whole hierarchy. A success return only means
    /// the request was accepted; emptiness must still be observed separately.
    pub fn terminate(&self, exit_code: u32) -> Result<()> {
        let ok = unsafe { TerminateJobObject(self.handle.as_raw(), exit_code) };
        if ok == 0 {
            return Err(last_win32_error(JOB_TERMINATE_FAILED, "TerminateJobObject"));
        }
        Ok(())
    }

    pub(crate) fn raw(&self) -> windows_sys::Win32::Foundation::HANDLE {
        self.handle.as_raw()
    }

    /// True when the retained handle's process belongs to this exact Job.
    ///
    /// Read-only: it queries the kernel with the process handle returned by
    /// `CreateProcessW` and never resolves or opens a process by pid.
    pub fn contains_process(&self, process: &ChildProcess) -> Result<bool> {
        self.contains_handle(process.raw_handle())
    }

    /// True when the calling process belongs to this Job. Used to prove a newly
    /// created Job contains the launch and not the creator; no process is
    /// opened and no pid is involved.
    pub fn contains_current_process(&self) -> Result<bool> {
        self.contains_handle(unsafe { GetCurrentProcess() })
    }

    fn contains_handle(&self, process: windows_sys::Win32::Foundation::HANDLE) -> Result<bool> {
        let mut inside: i32 = 0;
        let ok = unsafe { IsProcessInJob(process, self.handle.as_raw(), &mut inside) };
        if ok == 0 {
            return Err(last_win32_error(JOB_QUERY_FAILED, "IsProcessInJob"));
        }
        Ok(inside != 0)
    }
}

/// Whether the calling process is already a member of any Job, typically
/// because a harness or supervisor put it there.
pub fn process_is_in_job() -> bool {
    let mut in_job: i32 = 0;
    let ok = unsafe { IsProcessInJob(GetCurrentProcess(), ptr::null_mut(), &mut in_job) };
    if ok == 0 {
        return false;
    }
    in_job != 0
}
