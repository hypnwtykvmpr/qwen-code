use std::ffi::{c_void, OsStr, OsString};
use std::mem::{size_of, size_of_val};
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;

use windows_sys::Win32::Foundation::{GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows_sys::Win32::System::Console::HPCON;
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, InitializeProcThreadAttributeList, ResumeThread,
    TerminateProcess, UpdateProcThreadAttribute, CREATE_NO_WINDOW, CREATE_SUSPENDED,
    CREATE_UNICODE_ENVIRONMENT, EXTENDED_STARTUPINFO_PRESENT, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_JOB_LIST,
    PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW,
};

use super::console_section::ConsoleSection;
use super::endpoints::ChildInheritance;
use super::handle::{last_win32_error, OwnedHandle};
use super::job::Job;
use super::job_fault::{self, Point};
use super::pipes::{ChildPipes, PipeReader, PipeWriter};
use super::process::ChildProcess;
use super::reference_pipes::ReferenceEnds;
use crate::error::{
    CoreError, Result, ATTRIBUTE_LIST_FAILED, CAPACITY_EXCEEDED, INVALID_ARGUMENT, LAUNCH_FAILED,
    STANDARD_HANDLE_FAILED,
};
use crate::Environment;

/// One creation-time launch description.
///
/// `inheritance` holds the only handles the child may inherit besides its three
/// `NUL` standard handles. The outer Job handle is passed through the Job-list
/// attribute instead and is never inheritable. A worker launching an operation
/// passes `None`: no control or liveness handle may reach a workload.
pub struct LaunchRequest {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    /// Full mutable command line, including the executable token, used verbatim.
    /// Mutually exclusive with `args`; `executable` remains `lpApplicationName`.
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
    pub stdio: Stdio,
    /// Reservation-owned synchronous server ends for the reference transport.
    /// Mutually exclusive with `Stdio::Captured`; the same handles are inherited
    /// and closed here, never reopened by path.
    pub reference: Option<ReferenceEnds>,
    pub inheritance: Option<ChildInheritance>,
    /// `None` keeps the hidden console the system creates for a console child,
    /// at the system OEM code page. `Some(page)` gives the child a fresh
    /// windowless console whose input and output code pages are `page` before
    /// the child runs; .NET programs such as pwsh derive their console encoding
    /// from it.
    pub console_code_page: Option<u32>,
}

/// `CreateProcessW` accepts at most 32,767 UTF-16 units including the
/// terminating NUL, so a supplied line may hold at most 32,766.
const MAX_COMMAND_LINE_UNITS: usize = 32_766;

/// One child-side standard handle, allocated before the launch.
///
/// Every variant owns exactly one `OwnedHandle`; there is no shared or raw
/// value variant. `null` and `file` allocate eagerly so a caller can build every
/// stage's stdio before any child starts.
pub enum ChildStdioEnd {
    Null(OwnedHandle),
    File(OwnedHandle),
    Handle(OwnedHandle),
}

impl ChildStdioEnd {
    /// A private NUL device. Each direction needs its own handle because a
    /// handle list may not contain duplicates.
    pub fn null() -> Result<Self> {
        Ok(Self::Null(create_null_handle()?))
    }

    /// A read-only inheritable stdin file, opened now.
    pub fn file(path: &Path) -> Result<Self> {
        Ok(Self::File(open_stdin_file(path)?))
    }

    /// An already-created pipe end or equivalent inheritable handle.
    pub fn handle(handle: OwnedHandle) -> Self {
        Self::Handle(handle)
    }

    fn into_handle(self) -> OwnedHandle {
        match self {
            Self::Null(handle) | Self::File(handle) | Self::Handle(handle) => handle,
        }
    }
}

/// Child-side stdio for one launch.
pub struct ChildStdio {
    pub stdin: ChildStdioEnd,
    pub stdout: ChildStdioEnd,
    pub stderr: ChildStdioEnd,
}

/// Launch facts without stdio. Pipeline stages use captured stdio only, so this
/// spec carries no reference transport and no extra inheritance.
pub struct LaunchSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub command_line: Option<OsString>,
    pub cwd: Option<PathBuf>,
    pub environment: Environment,
}

pub struct LaunchedStage {
    pub process: ChildProcess,
}

/// Launches one child with caller-supplied stdio into the caller's existing Job.
///
/// The inherited handle list is exactly the three standard handles. The supplied
/// handles are closed on success and on every failure, including validation
/// failures before `CreateProcessW`.
pub fn spawn_in_job_with_stdio(
    job: &Job,
    spec: LaunchSpec,
    stdio: ChildStdio,
) -> Result<LaunchedStage> {
    let job_handles = [job.raw()];
    spawn_with_stdio(&job_handles, spec, stdio)
}

/// Launches one child into a fixed root-first nested job chain
/// `[graph, stage]` with caller-supplied stdio.
///
/// The caller owns and retains both Jobs; this helper never creates, closes,
/// terminates or adopts them. The stage Job must be distinct from the graph
/// Job and should be a dedicated stage scope, so creation-time membership is
/// fixed before the child runs. The order is explicit: graph first, stage
/// second (the immediate job). The same three standard handles and the same
/// close-on-return stdio ownership as the one-Job path apply.
pub fn spawn_in_job_chain_with_stdio(
    graph: &Job,
    stage: &Job,
    spec: LaunchSpec,
    stdio: ChildStdio,
) -> Result<LaunchedStage> {
    if graph.raw() == stage.raw() {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a stage Job must be distinct from the graph Job",
        ));
    }
    let job_handles = [graph.raw(), stage.raw()];
    spawn_with_stdio(&job_handles, spec, stdio)
}

fn spawn_with_stdio(
    job_handles: &[HANDLE],
    spec: LaunchSpec,
    stdio: ChildStdio,
) -> Result<LaunchedStage> {
    let ChildStdio {
        stdin,
        stdout,
        stderr,
    } = stdio;
    let handles = [
        stdin.into_handle(),
        stdout.into_handle(),
        stderr.into_handle(),
    ];
    let std_handles = [
        handles[0].as_raw(),
        handles[1].as_raw(),
        handles[2].as_raw(),
    ];
    let outcome = create_in_job(
        job_handles,
        spec,
        CreationMode::ByteStdio {
            std_handles,
            extra_inherited: &[],
            console_code_page: None,
        },
    );
    drop(handles);
    outcome.map(|process| LaunchedStage { process })
}

/// One console-attached client launched at creation time into `job`.
///
/// This is the private attachment phase of the retained console controller and
/// is never a public raw-HPCON entry point. No byte stdio is inherited, no
/// handle list is supplied, and the pseudoconsole attribute carries the HPCON
/// value itself.
pub(crate) fn spawn_in_job_console(
    job: &Job,
    spec: LaunchSpec,
    hpc: HPCON,
) -> Result<ChildProcess> {
    create_in_job(&[job.raw()], spec, CreationMode::Console { hpc })
}

/// Where the child's stdin comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StdinSource {
    Pipe,
    File(PathBuf),
}

/// Standard I/O for a launched child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stdio {
    /// All three streams are private NUL devices.
    Null,
    /// stdout and stderr are anonymous pipes; stdin is a pipe or a file.
    Captured { stdin: StdinSource },
}

/// A launched child plus the parent ends of any captured pipes.
pub struct LaunchedProcess {
    pub process: ChildProcess,
    pub stdin: Option<PipeWriter>,
    pub stdout: Option<PipeReader>,
    pub stderr: Option<PipeReader>,
}

/// Creates the child inside `job` at creation time.
///
/// The attribute list is built from exactly two attributes: `JOB_LIST` carrying
/// the Job handle, and `HANDLE_LIST` carrying the three standard handles plus the
/// caller's explicitly inherited handles. No other inheritable handle of the
/// broker reaches the child, so the broker's MCP stdio endpoints cannot leak.
pub fn spawn_in_job(job: &Job, request: LaunchRequest) -> Result<LaunchedProcess> {
    let LaunchRequest {
        executable,
        args,
        command_line,
        cwd,
        environment,
        stdio,
        reference,
        inheritance,
        console_code_page,
    } = request;
    let spec = LaunchSpec {
        executable,
        args,
        command_line,
        cwd,
        environment,
    };
    validate_launch_spec(&spec)?;
    let stdio_capture = stdio.clone();
    let is_reference = reference.is_some();
    if is_reference && !matches!(stdio, Stdio::Null) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "reference stdio cannot be combined with captured stdio",
        ));
    }

    let mut pipes = match (&stdio, is_reference) {
        (_, true) => None,
        (Stdio::Null, false) => None,
        (Stdio::Captured { .. }, false) => Some(ChildPipes::create()?),
    };
    let mut created_nulls: Vec<OwnedHandle> = Vec::new();
    let mut stdin_file: Option<OwnedHandle> = None;
    let std_handles: [HANDLE; 3] = if let Some(ends) = reference.as_ref() {
        let (stdin, stdout, stderr) = ends.handles();
        let stdin_handle = match stdin {
            Some(handle) => handle,
            None => {
                let nulls = create_null_standard_handles(1)?;
                let raw = nulls[0].as_raw();
                created_nulls = nulls;
                raw
            }
        };
        [stdin_handle, stdout, stderr]
    } else {
        match pipes.as_mut() {
            Some(pipes) => {
                let stdin_handle = match &stdio {
                    Stdio::Captured {
                        stdin: StdinSource::File(path),
                    } => {
                        let handle = open_stdin_file(path)?;
                        let raw = handle.as_raw();
                        stdin_file = Some(handle);
                        raw
                    }
                    _ => pipes.stdin_child.as_raw(),
                };
                [
                    stdin_handle,
                    pipes.stdout_child.as_raw(),
                    pipes.stderr_child.as_raw(),
                ]
            }
            None => {
                let nulls = create_null_standard_handles(3)?;
                let handles = [nulls[0].as_raw(), nulls[1].as_raw(), nulls[2].as_raw()];
                created_nulls = nulls;
                handles
            }
        }
    };
    let extra_inherited: Vec<HANDLE> = inheritance
        .as_ref()
        .map(|inheritance| inheritance.handles().to_vec())
        .unwrap_or_default();
    let job_handles = [job.raw()];
    let outcome = create_in_job(
        &job_handles,
        spec,
        CreationMode::ByteStdio {
            std_handles,
            extra_inherited: &extra_inherited,
            console_code_page,
        },
    );

    // Child-only handles are closed here in every outcome: success, creation
    // failure and late cancellation all leave this function with the parent
    // copies released, so no inherited EOF is suppressed.
    drop(inheritance);
    drop(created_nulls);
    drop(stdin_file);
    drop(reference);
    let parent_ends = pipes.take();

    let process = outcome?;
    if is_reference {
        return Ok(LaunchedProcess {
            process,
            stdin: None,
            stdout: None,
            stderr: None,
        });
    }
    Ok(match parent_ends {
        Some(pipes) => {
            let ChildPipes {
                stdin_parent,
                stdout_parent,
                stderr_parent,
                ..
            } = pipes;
            let keep_stdin = matches!(
                stdio_capture,
                Stdio::Captured {
                    stdin: StdinSource::Pipe
                }
            );
            LaunchedProcess {
                process,
                stdin: keep_stdin.then_some(stdin_parent),
                stdout: Some(stdout_parent),
                stderr: Some(stderr_parent),
            }
        }
        None => LaunchedProcess {
            process,
            stdin: None,
            stdout: None,
            stderr: None,
        },
    })
}

/// Validates a launch spec with the same serializer and validators used by the
/// real launch, without any native effect and without probing the executable.
pub fn validate_launch_spec(spec: &LaunchSpec) -> Result<()> {
    prepare_launch(spec).map(|_| ())
}

struct PreparedLaunch {
    application_name: Vec<u16>,
    command_line: Vec<u16>,
    environment_block: Option<Vec<u16>>,
    current_directory: Option<Vec<u16>>,
}

fn prepare_launch(spec: &LaunchSpec) -> Result<PreparedLaunch> {
    let executable = spec.executable.as_os_str();
    if executable.is_empty() {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a launch executable must not be empty",
        ));
    }
    if executable.as_encoded_bytes().contains(&0) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "the executable path must not contain NUL",
        ));
    }
    if let Some(cwd) = spec.cwd.as_ref() {
        if cwd.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "the working directory must not contain NUL",
            ));
        }
    }
    let raw_line = launch_command_line(spec.command_line.as_deref(), &spec.args)?;
    let command_line = match raw_line {
        Some(line) => line,
        None => {
            for arg in &spec.args {
                if arg.as_encoded_bytes().contains(&0) {
                    return Err(CoreError::new(
                        INVALID_ARGUMENT,
                        "an argument must not contain NUL",
                    ));
                }
            }
            build_command_line(executable, &spec.args)
        }
    };
    // `build_command_line` and `launch_command_line` both append the
    // terminating NUL; the API limit includes it.
    if command_line.len() > MAX_COMMAND_LINE_UNITS + 1 {
        return Err(CoreError::new(
            CAPACITY_EXCEEDED,
            "the command line exceeds the UTF-16 capacity",
        ));
    }
    let environment_block = environment_block(&spec.environment)?;
    Ok(PreparedLaunch {
        application_name: wide_null(executable),
        command_line,
        environment_block,
        current_directory: spec.cwd.as_ref().map(|path| wide_null(path.as_os_str())),
    })
}

/// How the single creation path supplies the child's endpoints.
enum CreationMode<'a> {
    /// Three inherited standard handles plus any explicit inheritance.
    ByteStdio {
        std_handles: [HANDLE; 3],
        extra_inherited: &'a [HANDLE],
        console_code_page: Option<u32>,
    },
    /// The client attaches to this pseudoconsole; no handles are inherited.
    Console { hpc: HPCON },
}

/// The one creation path shared by every public spawn function.
///
/// Validates the raw line and environment before any native effect, builds the
/// Job-list attribute and the mode's own attributes, and closes the initial
/// thread handle. Byte stdio additionally supplies the handle list; the console
/// mode inherits nothing and passes the HPCON value as the pseudoconsole
/// attribute. The caller owns every handle backing the attribute values.
fn create_in_job(
    job_handles: &[HANDLE],
    spec: LaunchSpec,
    mode: CreationMode<'_>,
) -> Result<ChildProcess> {
    if !(job_handles.len() == 1 || job_handles.len() == 2) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a launch uses exactly one or two Jobs",
        ));
    }
    if job_handles.len() == 2 && job_handles[0] == job_handles[1] {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a stage Job must be distinct from the graph Job",
        ));
    }
    let PreparedLaunch {
        application_name,
        mut command_line,
        environment_block,
        current_directory,
    } = prepare_launch(&spec)?;

    let mut attributes = AttributeList::new(2)?;
    attributes.update(
        PROC_THREAD_ATTRIBUTE_JOB_LIST as usize,
        job_handles.as_ptr() as *const c_void,
        size_of_val(job_handles),
    )?;
    let inherited: Vec<HANDLE> = match &mode {
        CreationMode::ByteStdio {
            std_handles,
            extra_inherited,
            ..
        } => {
            let mut inherited = std_handles.to_vec();
            inherited.extend_from_slice(extra_inherited);
            attributes.update(
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                inherited.as_ptr() as *const c_void,
                inherited.len() * size_of::<HANDLE>(),
            )?;
            inherited
        }
        CreationMode::Console { hpc } => {
            // The guide passes the HPCON value itself as the pointer-shaped
            // attribute argument, never the address of a local HPCON.
            attributes.update(
                PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize,
                *hpc as *const c_void,
                size_of::<HPCON>(),
            )?;
            Vec::new()
        }
    };

    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    let inherit_handles = match &mode {
        CreationMode::ByteStdio { std_handles, .. } => {
            startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
            startup.StartupInfo.hStdInput = std_handles[0];
            startup.StartupInfo.hStdOutput = std_handles[1];
            startup.StartupInfo.hStdError = std_handles[2];
            1
        }
        CreationMode::Console { .. } => {
            // A ConPTY client must not duplicate the host's redirected
            // standard handles. Explicit NULL standard handles with
            // STARTF_USESTDHANDLES and bInheritHandles=FALSE keep the child on
            // the console device only.
            startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
            startup.StartupInfo.hStdInput = ptr::null_mut();
            startup.StartupInfo.hStdOutput = ptr::null_mut();
            startup.StartupInfo.hStdError = ptr::null_mut();
            0
        }
    };
    startup.lpAttributeList = attributes.ptr();
    let console_code_page = match &mode {
        CreationMode::ByteStdio {
            console_code_page, ..
        } => *console_code_page,
        CreationMode::Console { .. } => None,
    };
    // A requested code page cannot be applied to the console the system
    // creates for a CREATE_NO_WINDOW child: that console only exists once the
    // child initializes. Instead the worker attaches to a fresh windowless
    // console, sets its code pages, and the child inherits it. The child stays
    // suspended until the worker has left that console again.
    let mut console = match console_code_page {
        Some(code_page) => {
            let mut section = ConsoleSection::enter()?;
            section.allocate_windowless()?;
            section.set_code_page(code_page)?;
            Some(section)
        }
        None => None,
    };
    let mut creation_flags = match (&mode, console.is_some()) {
        (CreationMode::ByteStdio { .. }, true) => {
            EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_SUSPENDED
        }
        (CreationMode::ByteStdio { .. }, false) => {
            EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_NO_WINDOW
        }
        (CreationMode::Console { .. }, _) => {
            EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT
        }
    };
    // Always `None` unless the test-only `job-fault-injection` feature is
    // compiled in and armed; see `job_fault.rs`.
    let fault = job_fault::armed();
    if fault.is_some() {
        creation_flags |= CREATE_SUSPENDED;
    }
    job_fault::hit(fault, Point::Create, None);

    let mut process_information = PROCESS_INFORMATION::default();
    let created = unsafe {
        CreateProcessW(
            application_name.as_ptr(),
            command_line.as_mut_ptr(),
            ptr::null(),
            ptr::null(),
            inherit_handles,
            creation_flags,
            environment_block
                .as_ref()
                .map_or(ptr::null(), |block| block.as_ptr() as *const c_void),
            current_directory
                .as_ref()
                .map_or(ptr::null(), |directory| directory.as_ptr()),
            &startup as *const STARTUPINFOEXW as *const STARTUPINFOW,
            &mut process_information,
        )
    };
    // Read the failing call's last error while it is still current; the
    // attribute-list destructor below may overwrite it.
    let creation_failure = if created == 0 {
        Some(last_win32_error(LAUNCH_FAILED, "CreateProcessW"))
    } else {
        None
    };
    drop(attributes);
    drop(inherited);
    // The worker leaves the child's console and gets its own state back in
    // every outcome, before the child runs.
    let console_outcome = console.take().map(ConsoleSection::finish);

    if let Some(error) = creation_failure {
        return Err(error);
    }

    // The initial thread handle is only needed to resume a suspended launch.
    let thread = OwnedHandle::from_raw(process_information.hThread);
    let process = OwnedHandle::from_raw_checked(
        process_information.hProcess,
        LAUNCH_FAILED,
        "CreateProcessW process handle",
    )?;
    let child = ChildProcess::new(process, process_information.dwProcessId);
    job_fault::hit(fault, Point::Assign, Some(child.pid()));
    if console_outcome.is_some() || fault.is_some() {
        let resumed = console_outcome
            .unwrap_or(Ok(()))
            .and_then(|()| resume(thread.as_ref()));
        if let Err(error) = resumed {
            terminate_suspended(&child);
            return Err(error);
        }
        job_fault::hit(fault, Point::Resume, Some(child.pid()));
    }
    Ok(child)
}

fn resume(thread: Option<&OwnedHandle>) -> Result<()> {
    let Some(thread) = thread else {
        return Err(CoreError::new(
            LAUNCH_FAILED,
            "CreateProcessW returned no thread handle for a suspended launch",
        ));
    };
    if unsafe { ResumeThread(thread.as_raw()) } == u32::MAX {
        return Err(last_win32_error(LAUNCH_FAILED, "ResumeThread"));
    }
    Ok(())
}

/// Ends a child that never ran, through its owned process handle. The
/// caller's kill-on-close Job remains the backstop if this call fails.
fn terminate_suspended(child: &ChildProcess) {
    unsafe {
        TerminateProcess(child.raw_handle(), 1);
    }
}

struct AttributeList {
    storage: Vec<u128>,
    list: LPPROC_THREAD_ATTRIBUTE_LIST,
}

impl AttributeList {
    fn new(attribute_count: u32) -> Result<Self> {
        let mut required: usize = 0;
        unsafe {
            InitializeProcThreadAttributeList(ptr::null_mut(), attribute_count, 0, &mut required);
        }
        if required == 0 {
            return Err(last_win32_error(
                ATTRIBUTE_LIST_FAILED,
                "InitializeProcThreadAttributeList(size probe)",
            ));
        }
        let units = required.div_ceil(size_of::<u128>());
        let mut storage = vec![0u128; units];
        let list = storage.as_mut_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST;
        let ok =
            unsafe { InitializeProcThreadAttributeList(list, attribute_count, 0, &mut required) };
        if ok == 0 {
            return Err(last_win32_error(
                ATTRIBUTE_LIST_FAILED,
                "InitializeProcThreadAttributeList",
            ));
        }
        Ok(Self { storage, list })
    }

    fn update(&mut self, attribute: usize, value: *const c_void, size: usize) -> Result<()> {
        // Keep the backing storage provably alive across the call; the list only
        // records the attribute values supplied here.
        debug_assert!(!self.storage.is_empty());
        let ok = unsafe {
            UpdateProcThreadAttribute(
                self.list,
                0,
                attribute,
                value,
                size,
                ptr::null_mut(),
                ptr::null(),
            )
        };
        if ok == 0 {
            return Err(last_win32_error(
                ATTRIBUTE_LIST_FAILED,
                "UpdateProcThreadAttribute",
            ));
        }
        Ok(())
    }

    fn ptr(&self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.list
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.list) };
    }
}

/// Three separate inheritable `NUL` handles, one per standard stream.
///
/// The worker therefore cannot write to the broker's MCP stdout and cannot hold
/// a broker pipe end open. Duplicate handles in a handle list are not allowed,
/// so each stream gets its own handle.
fn create_null_standard_handles(count: usize) -> Result<Vec<OwnedHandle>> {
    let mut handles = Vec::with_capacity(count);
    for _ in 0..count {
        handles.push(create_null_handle()?);
    }
    Ok(handles)
}

fn create_null_handle() -> Result<OwnedHandle> {
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    let name = wide_null(OsStr::new("NUL"));
    let raw = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &attributes,
            OPEN_EXISTING,
            0,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE || raw.is_null() {
        return Err(last_win32_error(STANDARD_HANDLE_FAILED, "CreateFileW(NUL)"));
    }
    OwnedHandle::from_raw_checked(raw, STANDARD_HANDLE_FAILED, "NUL standard handle")
}

/// Opens a read-only stdin file. The handle is inheritable and appears only in
/// the same `HANDLE_LIST` as the pipe ends, so it cannot leak anywhere else.
pub(super) fn open_stdin_file(path: &Path) -> Result<OwnedHandle> {
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    let name = wide_null(path.as_os_str());
    let raw = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ,
            FILE_SHARE_READ,
            &attributes,
            OPEN_EXISTING,
            0,
            ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE || raw.is_null() {
        return Err(last_win32_error(
            STANDARD_HANDLE_FAILED,
            "CreateFileW(stdin file)",
        ));
    }
    OwnedHandle::from_raw_checked(raw, STANDARD_HANDLE_FAILED, "stdin file handle")
}

fn wide_null(value: &OsStr) -> Vec<u16> {
    let mut wide: Vec<u16> = value.encode_wide().collect();
    wide.push(0);
    wide
}

/// Validates a supplied full command line and returns it NUL-terminated.
///
/// Only the two native facts are refused here: an embedded NUL cannot be
/// represented, and the wide buffer must fit `CreateProcessW`. Nothing else is
/// interpreted, so no undocumented control-character or quoting rule is
/// invented at this seam.
fn launch_command_line(
    command_line: Option<&OsStr>,
    args: &[OsString],
) -> Result<Option<Vec<u16>>> {
    let Some(line) = command_line else {
        return Ok(None);
    };
    if !args.is_empty() {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a raw command line is mutually exclusive with args",
        ));
    }
    let units: Vec<u16> = line.encode_wide().collect();
    if units.is_empty() {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a raw command line must not be empty",
        ));
    }
    if units.contains(&0) {
        return Err(CoreError::new(
            INVALID_ARGUMENT,
            "a raw command line must not contain NUL",
        ));
    }
    if units.len() > MAX_COMMAND_LINE_UNITS {
        return Err(CoreError::new(
            CAPACITY_EXCEEDED,
            "a raw command line exceeds the UTF-16 capacity",
        ));
    }
    let mut wide = units;
    wide.push(0);
    Ok(Some(wide))
}

fn build_command_line(executable: &OsStr, args: &[OsString]) -> Vec<u16> {
    let mut line: Vec<u16> = Vec::new();
    let executable_units: Vec<u16> = executable.encode_wide().collect();
    append_quoted(&mut line, &executable_units);
    for arg in args {
        line.push(b' ' as u16);
        let units: Vec<u16> = arg.encode_wide().collect();
        append_quoted(&mut line, &units);
    }
    line.push(0);
    line
}

/// MSVCRT argument quoting over UTF-16 code units, so arbitrary non-UTF-8 paths
/// survive unchanged.
fn append_quoted(out: &mut Vec<u16>, arg: &[u16]) {
    let needs_quotes = arg.is_empty()
        || arg
            .iter()
            .any(|unit| *unit == b' ' as u16 || *unit == b'\t' as u16 || *unit == b'"' as u16);
    if !needs_quotes {
        out.extend_from_slice(arg);
        return;
    }
    out.push(b'"' as u16);
    let mut backslashes = 0usize;
    for unit in arg {
        if *unit == b'\\' as u16 {
            backslashes += 1;
            continue;
        }
        if *unit == b'"' as u16 {
            out.extend(std::iter::repeat_n(b'\\' as u16, backslashes * 2 + 1));
            out.push(*unit);
        } else {
            out.extend(std::iter::repeat_n(b'\\' as u16, backslashes));
            out.push(*unit);
        }
        backslashes = 0;
    }
    out.extend(std::iter::repeat_n(b'\\' as u16, backslashes * 2));
    out.push(b'"' as u16);
}

/// Builds the requested environment block.
///
/// Environment::Inherited returns None so the child receives the creator block. A
/// captured list is emitted exactly, including the empty case, and entries are
/// sorted case-insensitively as CreateProcessW requires. The parent process
/// environment is never reread here.
fn environment_block(environment: &Environment) -> Result<Option<Vec<u16>>> {
    environment.validate()?;
    let Environment::Captured(entries) = environment else {
        return Ok(None);
    };
    let mut sorted: Vec<&(OsString, OsString)> = entries.iter().collect();
    sorted.sort_by_key(|(key, _)| key.to_string_lossy().to_ascii_uppercase());
    let mut block: Vec<u16> = Vec::new();
    for (key, value) in sorted {
        block.extend(key.encode_wide());
        block.push('=' as u16);
        block.extend(value.encode_wide());
        block.push(0);
    }
    block.push(0);
    if entries.is_empty() {
        // An intentionally empty environment is a double-NUL block, never
        // inheritance.
        block.push(0);
    }
    Ok(Some(block))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quoted(arg: &str) -> String {
        let mut units: Vec<u16> = Vec::new();
        append_quoted(&mut units, &arg.encode_utf16().collect::<Vec<u16>>());
        String::from_utf16(&units).expect("utf16")
    }

    #[test]
    fn leaves_plain_arguments_unquoted() {
        assert_eq!(quoted("plain"), "plain");
    }

    #[test]
    fn quotes_arguments_with_spaces() {
        assert_eq!(quoted("a b"), "\"a b\"");
    }

    #[test]
    fn doubles_backslashes_before_a_quote() {
        assert_eq!(quoted("a\\\"b"), "\"a\\\\\\\"b\"");
    }

    #[test]
    fn doubles_trailing_backslashes() {
        assert_eq!(quoted("a b\\"), "\"a b\\\\\"");
    }

    #[test]
    fn quotes_an_empty_argument() {
        assert_eq!(quoted(""), "\"\"");
    }

    #[test]
    fn accepts_a_raw_line_verbatim_with_its_terminator() {
        let line = launch_command_line(Some(OsStr::new("\"C:\\x\\cmd.exe\" /c x")), &[])
            .expect("raw")
            .expect("line");
        let text = String::from_utf16(&line[..line.len() - 1]).expect("utf16");
        assert_eq!(text, "\"C:\\x\\cmd.exe\" /c x");
        assert_eq!(line.last(), Some(&0));
    }

    #[test]
    fn a_raw_line_is_mutually_exclusive_with_args() {
        let args = vec![OsString::from("a")];
        let error = launch_command_line(Some(OsStr::new("line")), &args).expect_err("conflict");
        assert_eq!(error.code(), INVALID_ARGUMENT);
    }

    #[test]
    fn a_raw_line_refuses_empty_and_nul() {
        assert_eq!(
            launch_command_line(Some(OsStr::new("")), &[])
                .expect_err("empty")
                .code(),
            INVALID_ARGUMENT
        );
        assert_eq!(
            launch_command_line(Some(OsStr::new("a\0b")), &[])
                .expect_err("nul")
                .code(),
            INVALID_ARGUMENT
        );
    }

    #[test]
    fn a_raw_line_capacity_is_exact() {
        let at_limit = "x".repeat(MAX_COMMAND_LINE_UNITS);
        assert!(launch_command_line(Some(OsStr::new(&at_limit)), &[]).is_ok());
        let over = "x".repeat(MAX_COMMAND_LINE_UNITS + 1);
        assert_eq!(
            launch_command_line(Some(OsStr::new(&over)), &[])
                .expect_err("over")
                .code(),
            CAPACITY_EXCEEDED
        );
    }

    #[test]
    fn an_absent_raw_line_keeps_the_argv_path() {
        assert!(launch_command_line(None, &[]).expect("none").is_none());
        assert!(launch_command_line(None, &[OsString::from("a")])
            .expect("none")
            .is_none());
    }

    fn spec_for_validation(
        executable: &str,
        args: Vec<OsString>,
        command_line: Option<OsString>,
        cwd: Option<PathBuf>,
    ) -> LaunchSpec {
        LaunchSpec {
            executable: PathBuf::from(executable),
            args,
            command_line,
            cwd,
            environment: Environment::Inherited,
        }
    }

    #[test]
    fn validation_rejects_nul_paths_and_arguments_without_effects() {
        assert_eq!(
            validate_launch_spec(&spec_for_validation("a", vec![], None, None)).err(),
            None
        );
        for spec in [
            spec_for_validation("a\0b", vec![], None, None),
            spec_for_validation("a.exe", vec![OsString::from("x\0y")], None, None),
            spec_for_validation("a.exe", vec![], None, Some(PathBuf::from("c\0d"))),
            spec_for_validation("", vec![], None, None),
        ] {
            assert_eq!(
                validate_launch_spec(&spec).expect_err("invalid").code(),
                INVALID_ARGUMENT
            );
        }
    }

    #[test]
    fn validation_caps_the_serialized_argv_line() {
        let over = "x".repeat(MAX_COMMAND_LINE_UNITS);
        let spec = spec_for_validation("a.exe", vec![OsString::from(over)], None, None);
        assert_eq!(
            validate_launch_spec(&spec).expect_err("over").code(),
            CAPACITY_EXCEEDED
        );
    }

    #[test]
    fn validation_never_probes_executable_existence() {
        // A missing name passes validation; only CreateProcessW can prove
        // absence, so preflight must not stat the path.
        let spec = spec_for_validation("node-repl-io-validate-missing.exe", vec![], None, None);
        assert!(validate_launch_spec(&spec).is_ok());
    }

    #[test]
    fn inherited_environment_publishes_no_block() {
        assert!(environment_block(&Environment::Inherited)
            .expect("inherited")
            .is_none());
    }

    #[test]
    fn captured_empty_environment_is_a_double_nul_block() {
        let block = environment_block(&Environment::Captured(Vec::new()))
            .expect("captured")
            .expect("block");
        assert_eq!(block, vec![0, 0]);
    }

    #[test]
    fn captured_environment_is_sorted_and_double_terminated() {
        let environment = Environment::Captured(vec![
            (OsString::from("b"), OsString::from("2")),
            (OsString::from("A"), OsString::from("1")),
        ]);
        let block = environment_block(&environment)
            .expect("captured")
            .expect("block");
        let units: String = String::from_utf16(&block[..block.len() - 2]).expect("utf16");
        assert_eq!(units, "A=1\u{0}b=2");
        assert_eq!(&block[block.len() - 2..], &[0, 0]);
    }

    #[test]
    fn rejects_an_embedded_nul() {
        let environment =
            Environment::Captured(vec![(OsString::from("A"), OsString::from("x\u{0}y"))]);
        assert!(environment_block(&environment).is_err());
    }
}
