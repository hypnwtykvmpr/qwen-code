//! Development-only PRC-02.1 modes: `job-probe` and `job-launch`.
//!
//! `job-probe` reports the Job facts of its own process as one JSON line on
//! stdout: `IsProcessInJob`, the kill-on-close flag of its immediate Job read
//! through `QueryInformationJobObject(NULL, JobObjectExtendedLimitInformation)`,
//! a nested-Job transcript, and the Job-handle census described on
//! [`job_handles`]. It only reads its own process and its own handles, plus one
//! read-only system handle snapshot; it opens no other process.
//!
//! `job-launch` creates one kill-on-close Job and launches the fixture's
//! `child` mode into it through `spawn_in_job`. It is the driver for the
//! test-only creation-boundary fault seam in ownership-core
//! (`src/win32/job_fault.rs`, compiled into this fixture only): with
//! `NODE_REPL_JOB_FAULT` set, the launch dies at that boundary and reports the
//! child pid itself. Without it, the launch completes, prints
//! `{"jobFault":null,"childPid":<pid>}`, and tears the Job down observably.

use std::ffi::{c_void, OsString};
use std::time::{Duration, Instant};

use ownership_core::error::{CoreError, LAUNCH_FAILED};
use ownership_core::{spawn_in_job, Environment, Job, LaunchRequest, LaunchedProcess, Stdio};

type Handle = *mut c_void;

const JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION: i32 = 1;
const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: i32 = 9;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x2000;
const PROCESS_BASIC_INFORMATION_CLASS: u32 = 0;
const SYSTEM_EXTENDED_HANDLE_INFORMATION: u32 = 64;
const STATUS_INFO_LENGTH_MISMATCH: i32 = 0xC000_0004_u32 as i32;
const OBJ_INHERIT: u32 = 0x2;
const SNAPSHOT_MAX_BYTES: usize = 512 * 1024 * 1024;

#[repr(C)]
#[derive(Default)]
struct BasicLimitInformation {
    per_process_user_time_limit: i64,
    per_job_user_time_limit: i64,
    limit_flags: u32,
    minimum_working_set_size: usize,
    maximum_working_set_size: usize,
    active_process_limit: u32,
    affinity: usize,
    priority_class: u32,
    scheduling_class: u32,
}

#[repr(C)]
#[derive(Default)]
struct IoCounters {
    read_operation_count: u64,
    write_operation_count: u64,
    other_operation_count: u64,
    read_transfer_count: u64,
    write_transfer_count: u64,
    other_transfer_count: u64,
}

#[repr(C)]
#[derive(Default)]
struct ExtendedLimitInformation {
    basic: BasicLimitInformation,
    io: IoCounters,
    process_memory_limit: usize,
    job_memory_limit: usize,
    peak_process_memory_used: usize,
    peak_job_memory_used: usize,
}

#[repr(C)]
#[derive(Default)]
struct BasicAccountingInformation {
    total_user_time: i64,
    total_kernel_time: i64,
    this_period_total_user_time: i64,
    this_period_total_kernel_time: i64,
    total_page_fault_count: u32,
    total_processes: u32,
    active_processes: u32,
    total_terminated_processes: u32,
}

#[repr(C)]
struct ProcessBasicInformation {
    exit_status: i32,
    peb_base_address: *mut c_void,
    affinity_mask: usize,
    base_priority: i32,
    unique_process_id: usize,
    inherited_from_unique_process_id: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct HandleEntry {
    object: *mut c_void,
    unique_process_id: usize,
    handle_value: usize,
    granted_access: u32,
    creator_back_trace_index: u16,
    object_type_index: u16,
    handle_attributes: u32,
    reserved: u32,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> Handle;
    fn GetCurrentProcessId() -> u32;
    fn GetLastError() -> u32;
    fn CloseHandle(handle: Handle) -> i32;
    fn CreateJobObjectW(attributes: *const c_void, name: *const u16) -> Handle;
    fn IsProcessInJob(process: Handle, job: Handle, result: *mut i32) -> i32;
    fn QueryInformationJobObject(
        job: Handle,
        class: i32,
        information: *mut c_void,
        length: u32,
        returned: *mut u32,
    ) -> i32;
}

#[link(name = "ntdll", kind = "raw-dylib")]
unsafe extern "system" {
    fn NtQuerySystemInformation(
        class: u32,
        information: *mut c_void,
        length: u32,
        returned: *mut u32,
    ) -> i32;
    fn NtQueryInformationProcess(
        process: Handle,
        class: u32,
        information: *mut c_void,
        length: u32,
        returned: *mut u32,
    ) -> i32;
}

pub fn run_job_probe(_args: &[OsString]) -> Result<(), CoreError> {
    use std::io::Write;
    let mut in_job: i32 = 0;
    let in_job_ok =
        unsafe { IsProcessInJob(GetCurrentProcess(), std::ptr::null_mut(), &mut in_job) };
    let in_job = if in_job_ok == 0 {
        format!("{{\"error\":{}}}", unsafe { GetLastError() })
    } else {
        (in_job != 0).to_string()
    };
    let limits =
        match query_own_job::<ExtendedLimitInformation>(JOB_OBJECT_EXTENDED_LIMIT_INFORMATION) {
            Ok(limits) => format!(
                "{{\"limitFlags\":{},\"killOnJobClose\":{}}}",
                limits.basic.limit_flags,
                limits.basic.limit_flags & JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE != 0
            ),
            Err(error) => format!("{{\"error\":{error}}}"),
        };
    // The census runs before the nested launch so the only Job handle this
    // process has created by then is the census's own type marker.
    let handles = job_handles();
    let nested = nested_transcript()?;
    let line = format!(
        "{{\"pid\":{},\"isProcessInJob\":{in_job},\"immediateJob\":{limits},\"nested\":{nested},\"jobHandles\":{handles}}}",
        unsafe { GetCurrentProcessId() }
    );
    let mut out = std::io::stdout();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

pub fn run_job_launch(_args: &[OsString]) -> Result<(), CoreError> {
    use std::io::Write;
    let job = Job::create()?;
    let launched = launch_self(&job, "child")?;
    let mut out = std::io::stdout();
    writeln!(
        out,
        "{{\"jobFault\":null,\"childPid\":{}}}",
        launched.process.pid()
    )?;
    out.flush()?;
    terminate_observed(&job);
    Ok(())
}

fn launch_self(job: &Job, mode: &str) -> Result<LaunchedProcess, CoreError> {
    let executable = std::env::current_exe()
        .map_err(|error| CoreError::new(LAUNCH_FAILED, error.to_string()))?;
    spawn_in_job(
        job,
        LaunchRequest {
            executable,
            args: vec![OsString::from(mode)],
            command_line: None,
            cwd: None,
            environment: Environment::Inherited,
            stdio: Stdio::Null,
            reference: None,
            inheritance: None,
            console_code_page: None,
        },
    )
}

/// Requests termination, then observes emptiness instead of trusting the
/// request's return value. Returns whether the Job was observed empty.
fn terminate_observed(job: &Job) -> bool {
    let _ = job.terminate(0);
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if job.is_empty().unwrap_or(false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

/// Queries one information class of this process's immediate Job.
fn query_own_job<T: Default>(class: i32) -> Result<T, u32> {
    let mut value = T::default();
    let mut returned: u32 = 0;
    let ok = unsafe {
        QueryInformationJobObject(
            std::ptr::null_mut(),
            class,
            &mut value as *mut T as *mut c_void,
            size_of::<T>() as u32,
            &mut returned,
        )
    };
    if ok == 0 {
        return Err(unsafe { GetLastError() });
    }
    Ok(value)
}

fn own_active_processes() -> String {
    match query_own_job::<BasicAccountingInformation>(JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION) {
        Ok(accounting) => accounting.active_processes.to_string(),
        Err(_) => "null".to_owned(),
    }
}

/// Nested-Job transcript. A Job is nested inside this process's immediate Job
/// exactly when a process launched into it is also counted by the immediate
/// Job, because a parent Job's accounting includes all of its child Jobs.
fn nested_transcript() -> Result<String, CoreError> {
    let before = own_active_processes();
    let job = Job::create()?;
    let self_in_new_job = job.contains_current_process()?;
    let launched = launch_self(&job, "grandchild")?;
    let grandchild_in_new_job = job.contains_process(&launched.process)?;
    let new_job_active = job.active_processes()?;
    let during = own_active_processes();
    let emptied = terminate_observed(&job);
    let after = own_active_processes();
    Ok(format!(
        "{{\"grandchildPid\":{},\"selfInNewJob\":{self_in_new_job},\"grandchildInNewJob\":{grandchild_in_new_job},\"newJobActiveProcesses\":{new_job_active},\"immediateActiveBefore\":{before},\"immediateActiveDuring\":{during},\"newJobEmptied\":{emptied},\"immediateActiveAfter\":{after}}}",
        launched.process.pid()
    ))
}

/// Job-handle census from one read-only system handle snapshot.
///
/// `ownJobHandles` counts the Job handles this process holds besides the
/// census's own marker: a launch must not have handed it any Job handle.
/// `parent*` covers the process that launched this one (the worker for a
/// managed child): how many Job handles it holds and how many of them carry
/// the inherit attribute. The parent's handle table cannot be read any other
/// way without opening the parent, which this probe never does.
fn job_handles() -> String {
    let marker = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if marker.is_null() {
        return undetermined(&format!("CreateJobObjectW failed with {}", unsafe {
            GetLastError()
        }));
    }
    let census = census(marker as usize);
    unsafe { CloseHandle(marker) };
    census.unwrap_or_else(|reason| undetermined(&reason))
}

fn census(marker: usize) -> Result<String, String> {
    let own_pid = unsafe { GetCurrentProcessId() } as usize;
    let parent_pid = parent_pid()?;
    let snapshot = handle_snapshot()?;
    let job_type = snapshot
        .iter()
        .find(|entry| entry.unique_process_id == own_pid && entry.handle_value == marker)
        .map(|entry| entry.object_type_index)
        .ok_or_else(|| "the marker Job handle is absent from the snapshot".to_owned())?;
    let jobs = |pid: usize| {
        snapshot.iter().filter(move |entry| {
            entry.unique_process_id == pid && entry.object_type_index == job_type
        })
    };
    let own = jobs(own_pid)
        .filter(|entry| entry.handle_value != marker)
        .count();
    let own_inheritable = jobs(own_pid)
        .filter(|entry| entry.handle_value != marker && entry.handle_attributes & OBJ_INHERIT != 0)
        .count();
    let parent = jobs(parent_pid).count();
    let parent_inheritable = jobs(parent_pid)
        .filter(|entry| entry.handle_attributes & OBJ_INHERIT != 0)
        .count();
    Ok(format!(
        "{{\"determined\":true,\"ownJobHandles\":{own},\"ownInheritableJobHandles\":{own_inheritable},\"parentPid\":{parent_pid},\"parentJobHandles\":{parent},\"parentInheritableJobHandles\":{parent_inheritable}}}"
    ))
}

fn undetermined(reason: &str) -> String {
    format!(
        "{{\"determined\":false,\"reason\":\"{}\"}}",
        reason.replace('\\', "\\\\").replace('"', "\\\"")
    )
}

fn parent_pid() -> Result<usize, String> {
    let mut info = ProcessBasicInformation {
        exit_status: 0,
        peb_base_address: std::ptr::null_mut(),
        affinity_mask: 0,
        base_priority: 0,
        unique_process_id: 0,
        inherited_from_unique_process_id: 0,
    };
    let mut returned: u32 = 0;
    let status = unsafe {
        NtQueryInformationProcess(
            GetCurrentProcess(),
            PROCESS_BASIC_INFORMATION_CLASS,
            &mut info as *mut ProcessBasicInformation as *mut c_void,
            size_of::<ProcessBasicInformation>() as u32,
            &mut returned,
        )
    };
    if status < 0 {
        return Err(format!(
            "NtQueryInformationProcess failed with 0x{:08x}",
            status as u32
        ));
    }
    Ok(info.inherited_from_unique_process_id)
}

fn handle_snapshot() -> Result<Vec<HandleEntry>, String> {
    let header = 2 * size_of::<usize>();
    let mut length = 1024 * 1024;
    loop {
        // usize storage keeps the entries suitably aligned.
        let mut buffer = vec![0usize; length / size_of::<usize>()];
        let mut returned: u32 = 0;
        let status = unsafe {
            NtQuerySystemInformation(
                SYSTEM_EXTENDED_HANDLE_INFORMATION,
                buffer.as_mut_ptr() as *mut c_void,
                length as u32,
                &mut returned,
            )
        };
        if status == STATUS_INFO_LENGTH_MISMATCH {
            length = (returned as usize).max(length) * 2;
            if length > SNAPSHOT_MAX_BYTES {
                return Err("the system handle snapshot exceeds its bound".to_owned());
            }
            continue;
        }
        if status < 0 {
            return Err(format!(
                "NtQuerySystemInformation failed with 0x{:08x}",
                status as u32
            ));
        }
        let count = buffer[0];
        let available = (length - header) / size_of::<HandleEntry>();
        if count > available {
            return Err("the system handle snapshot is truncated".to_owned());
        }
        let first = unsafe { (buffer.as_ptr() as *const u8).add(header) } as *const HandleEntry;
        let entries = unsafe { std::slice::from_raw_parts(first, count) };
        return Ok(entries.to_vec());
    }
}
