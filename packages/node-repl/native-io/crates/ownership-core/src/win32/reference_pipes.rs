//! Reservation-owned synchronous named-pipe instances for the reference byte
//! transport.
//!
//! The worker creates one instance per direction, returns its name to the
//! broker, verifies the attached client, and hands the server end to the child
//! in the explicit `HANDLE_LIST`. The worker never reads or writes a workload
//! byte, and the handle is never reopened by path.
//!
//! Instances are deliberately created without `FILE_FLAG_OVERLAPPED`: the
//! instance's mode is fixed at creation and applies to the inherited handle, and
//! a normal child issues `ReadFile`/`WriteFile` with a null `OVERLAPPED`, which
//! is only valid on a synchronous handle. The client's own overlapped flag is
//! independent of ours.

use std::ffi::c_void;
use std::mem::size_of;
use std::path::Path;
use std::ptr;

use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, ERROR_NO_DATA, ERROR_PIPE_CONNECTED, GENERIC_ALL, HANDLE,
};
use windows_sys::Win32::Security::Cryptography::{
    BCryptGenRandom, BCRYPT_USE_SYSTEM_PREFERRED_RNG,
};
use windows_sys::Win32::Security::{
    AddAccessAllowedAce, CreateWellKnownSid, GetLengthSid, GetTokenInformation, InitializeAcl,
    InitializeSecurityDescriptor, SetSecurityDescriptorDacl, TokenUser, WinLocalSystemSid,
    ACCESS_ALLOWED_ACE, ACL, ACL_REVISION, PSID, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
    SECURITY_MAX_SID_SIZE, TOKEN_QUERY, TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, GetNamedPipeClientProcessId, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
};
use windows_sys::Win32::System::SystemServices::SECURITY_DESCRIPTOR_REVISION;
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

use super::handle::{last_win32_error, OwnedHandle};
use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, STANDARD_HANDLE_FAILED};

/// Advisory kernel buffer hint. `CreateNamedPipeW` documents these sizes as
/// advisory: the system may round them or grow the buffers under write
/// pressure, so they are never a byte bound.
const ADVISORY_BUFFER_BYTES: u32 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipeDirection {
    Stdin,
    Stdout,
    Stderr,
}

impl PipeDirection {
    fn tag(self) -> &'static str {
        match self {
            PipeDirection::Stdin => "in",
            PipeDirection::Stdout => "out",
            PipeDirection::Stderr => "err",
        }
    }
}

/// Outcome of the attach check. Only an unexpected native failure is an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachCheck {
    /// `ConnectNamedPipe` completed the connection.
    Connected,
    /// The client connected before the call; `ERROR_PIPE_CONNECTED`.
    AlreadyConnected,
    /// No client is attached yet; the caller may retry while its window is open.
    NotAttached,
    /// A different process is attached. Terminal for this instance.
    WrongClient(u32),
    /// A previous client connected and closed; `ERROR_NO_DATA`. Terminal for
    /// this instance, which is never disconnected or reset for reuse.
    Vanished,
}

/// One random token per instance. A name that cannot be predicted is the
/// practical authorization for the endpoint, and a CSPRNG token also means two
/// instances never share a name.
pub fn random_token() -> Result<String> {
    let mut bytes = [0u8; 16];
    let status = unsafe {
        BCryptGenRandom(
            ptr::null_mut(),
            bytes.as_mut_ptr(),
            bytes.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status < 0 {
        return Err(CoreError::new(
            STANDARD_HANDLE_FAILED,
            format!("BCryptGenRandom failed with status 0x{status:08X}"),
        ));
    }
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Explicit DACL: the current user and LocalSystem, nothing wider.
///
/// The descriptor and the ACL storage must outlive `CreateNamedPipeW`; the
/// kernel copies them while the instance is created.
pub(crate) struct PipeSecurity {
    descriptor: SECURITY_DESCRIPTOR,
    /// Storage the descriptor's DACL pointer refers to; kept alive together.
    _acl: Vec<u32>,
}

impl PipeSecurity {
    pub(crate) fn create() -> Result<Self> {
        let user = current_user_sid()?;
        let user_sid = unsafe { (*(user.as_ptr() as *const TOKEN_USER)).User.Sid };
        // A SID contains DWORDs; keep the storage DWORD-aligned instead of a
        // byte array, whose alignment is only 1.
        let mut system_sid = [0u32; (SECURITY_MAX_SID_SIZE as usize).div_ceil(size_of::<u32>())];
        let mut system_len = (system_sid.len() * size_of::<u32>()) as u32;
        let created = unsafe {
            CreateWellKnownSid(
                WinLocalSystemSid,
                ptr::null_mut(),
                system_sid.as_mut_ptr() as PSID,
                &mut system_len,
            )
        };
        if created == 0 {
            return Err(last_win32_error(
                STANDARD_HANDLE_FAILED,
                "CreateWellKnownSid(LocalSystem)",
            ));
        }

        let ace_len = |sid: PSID| {
            size_of::<ACCESS_ALLOWED_ACE>() - size_of::<u32>()
                + unsafe { GetLengthSid(sid) } as usize
        };
        let system_sid_ptr = system_sid.as_mut_ptr() as PSID;
        let acl_len = size_of::<ACL>() + ace_len(user_sid) + ace_len(system_sid_ptr);
        let mut acl = vec![0u32; acl_len.div_ceil(size_of::<u32>())];
        let acl_ptr = acl.as_mut_ptr() as *mut ACL;
        if unsafe { InitializeAcl(acl_ptr, acl_len as u32, ACL_REVISION) } == 0 {
            return Err(last_win32_error(STANDARD_HANDLE_FAILED, "InitializeAcl"));
        }
        for sid in [user_sid, system_sid_ptr] {
            if unsafe { AddAccessAllowedAce(acl_ptr, ACL_REVISION, GENERIC_ALL, sid) } == 0 {
                return Err(last_win32_error(
                    STANDARD_HANDLE_FAILED,
                    "AddAccessAllowedAce",
                ));
            }
        }

        let mut descriptor: SECURITY_DESCRIPTOR = unsafe { std::mem::zeroed() };
        let descriptor_ptr = &mut descriptor as *mut SECURITY_DESCRIPTOR as *mut c_void;
        if unsafe { InitializeSecurityDescriptor(descriptor_ptr, SECURITY_DESCRIPTOR_REVISION) }
            == 0
        {
            return Err(last_win32_error(
                STANDARD_HANDLE_FAILED,
                "InitializeSecurityDescriptor",
            ));
        }
        if unsafe { SetSecurityDescriptorDacl(descriptor_ptr, 1, acl_ptr, 0) } == 0 {
            return Err(last_win32_error(
                STANDARD_HANDLE_FAILED,
                "SetSecurityDescriptorDacl",
            ));
        }
        Ok(Self {
            descriptor,
            _acl: acl,
        })
    }

    /// Child-side attributes: inheritable, used only by the reference stdio
    /// transport whose ends are placed in the launch `HANDLE_LIST`.
    pub(crate) fn attributes(&mut self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: &mut self.descriptor as *mut SECURITY_DESCRIPTOR as *mut c_void,
            bInheritHandle: 1,
        }
    }

    /// Exclusive attributes for a worker-owned user listener: the same
    /// creation-time DACL, but no handle inheritance into any child.
    pub(crate) fn attributes_exclusive(&mut self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: &mut self.descriptor as *mut SECURITY_DESCRIPTOR as *mut c_void,
            bInheritHandle: 0,
        }
    }
}

/// The caller's user SID, held in one pointer-aligned buffer that also holds the
/// `TOKEN_USER` header whose `Sid` points into it.
pub(crate) fn current_user_sid() -> Result<Vec<usize>> {
    let mut token: HANDLE = ptr::null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(last_win32_error(
            STANDARD_HANDLE_FAILED,
            "OpenProcessToken(TOKEN_QUERY)",
        ));
    }
    let mut size: u32 = 0;
    unsafe { GetTokenInformation(token, TokenUser, ptr::null_mut(), 0, &mut size) };
    if size == 0 {
        unsafe { CloseHandle(token) };
        return Err(CoreError::new(
            STANDARD_HANDLE_FAILED,
            "GetTokenInformation(TokenUser) returned no size",
        ));
    }
    let mut buffer = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
    let filled = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buffer.as_mut_ptr() as *mut c_void,
            size,
            &mut size,
        )
    };
    unsafe { CloseHandle(token) };
    if filled == 0 {
        return Err(last_win32_error(
            STANDARD_HANDLE_FAILED,
            "GetTokenInformation",
        ));
    }
    Ok(buffer)
}

/// One private instance and its child end. Dropping it closes the handle, which
/// is the only cleanup.
pub struct PipeInstance {
    handle: OwnedHandle,
    name: String,
}

impl PipeInstance {
    pub fn create(direction: PipeDirection) -> Result<Self> {
        let name = format!(
            r"\\.\pipe\node-repl-ref-{}-{}",
            random_token()?,
            direction.tag()
        );
        let name_wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
        // The handle must be inheritable at creation or `HANDLE_LIST` would name
        // an invalid standard handle. The explicit DACL admits the current user
        // and LocalSystem only; the remote-client mode refuses a remote client
        // outright, and FIRST_PIPE_INSTANCE refuses to adopt an existing name.
        let mut security = PipeSecurity::create()?;
        let attributes = security.attributes();
        let raw = unsafe {
            CreateNamedPipeW(
                name_wide.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                ADVISORY_BUFFER_BYTES,
                ADVISORY_BUFFER_BYTES,
                0,
                &attributes,
            )
        };
        let handle = OwnedHandle::from_raw_checked(
            raw,
            STANDARD_HANDLE_FAILED,
            "CreateNamedPipeW(reference stdio)",
        )?;
        handle.set_inheritable()?;
        Ok(Self { handle, name })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The process currently attached to this instance, if any.
    pub fn client_pid(&self) -> Option<u32> {
        let mut pid: u32 = 0;
        let ok = unsafe { GetNamedPipeClientProcessId(self.handle.as_raw(), &mut pid) };
        (ok != 0).then_some(pid)
    }

    /// Verifies the attached client and completes the connection.
    ///
    /// Only called once the client state is known, so only the documented
    /// immediate outcomes are reachable. A missing or different client is an
    /// outcome, not an error; only an unexpected native failure is an error.
    pub fn verify_and_connect(&self, expected_pid: u32) -> Result<AttachCheck> {
        let Some(actual) = self.client_pid() else {
            return Ok(AttachCheck::NotAttached);
        };
        if actual != expected_pid {
            return Ok(AttachCheck::WrongClient(actual));
        }
        let ok = unsafe { ConnectNamedPipe(self.handle.as_raw(), ptr::null_mut()) };
        if ok != 0 {
            return Ok(AttachCheck::Connected);
        }
        let error = unsafe { GetLastError() };
        match error {
            ERROR_PIPE_CONNECTED => Ok(AttachCheck::AlreadyConnected),
            ERROR_NO_DATA => Ok(AttachCheck::Vanished),
            error => Err(CoreError::win32(
                HANDLE_OPERATION_FAILED,
                "ConnectNamedPipe(reference stdio)",
                error,
            )),
        }
    }

    /// Consumes the instance into the child-end set passed to launch. The handle
    /// is not reopened; the same kernel object moves into the launch unwind.
    pub fn into_end(self) -> ReferenceEnd {
        ReferenceEnd {
            handle: self.handle,
        }
    }
}

/// Opaque child end. Only the launch code reads its handle.
pub struct ReferenceEnd {
    handle: OwnedHandle,
}

impl ReferenceEnd {
    /// A child stdin file, opened read-only and inheritable before launch.
    ///
    /// The same open/close contract as a captured file stdin is reused: no
    /// broker-writable stream exists for this direction and no byte passes
    /// through the caller.
    pub fn from_file(path: &Path) -> Result<Self> {
        Ok(Self {
            handle: super::launch::open_stdin_file(path)?,
        })
    }
}

/// The three child ends for a reference operation.
pub struct ReferenceEnds {
    stdin: Option<ReferenceEnd>,
    stdout: ReferenceEnd,
    stderr: ReferenceEnd,
}

impl ReferenceEnds {
    pub fn new(stdin: Option<ReferenceEnd>, stdout: ReferenceEnd, stderr: ReferenceEnd) -> Self {
        Self {
            stdin,
            stdout,
            stderr,
        }
    }

    /// Child standard handles in the fixed order the launch code expects.
    pub(crate) fn handles(&self) -> (Option<HANDLE>, HANDLE, HANDLE) {
        (
            self.stdin.as_ref().map(|end| end.handle.as_raw()),
            self.stdout.handle.as_raw(),
            self.stderr.handle.as_raw(),
        )
    }
}

/// Validation used by the caller before it reports a name to the broker.
pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 512 {
        return Err(CoreError::new(
            crate::error::INVALID_ARGUMENT,
            "reference stdio name is out of bounds",
        ));
    }
    if name.encode_utf16().any(|unit| unit == 0) || !name.starts_with(r"\\.\pipe\") {
        return Err(CoreError::new(
            crate::error::INVALID_ARGUMENT,
            "reference stdio name is not a local pipe name",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_name;

    #[test]
    fn accepts_a_local_pipe_name() {
        assert!(validate_name(r"\\.\pipe\node-repl-ref-1-1-out").is_ok());
    }

    #[test]
    fn opens_a_file_stdin_end_and_rejects_a_missing_path() {
        let path = std::env::temp_dir().join(format!(
            "node-repl-i25-ref-{}-{:?}.bin",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&path, b"reference file stdin\n").expect("write file");
        let end = super::ReferenceEnd::from_file(&path).expect("open file end");
        drop(end);
        let missing = std::env::temp_dir().join("node-repl-i25-missing-file-does-not-exist.bin");
        let _ = std::fs::remove_file(&missing);
        assert!(super::ReferenceEnd::from_file(&missing).is_err());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rejects_other_names() {
        assert!(validate_name(r"relative\out").is_err());
        assert!(validate_name("").is_err());
        assert!(validate_name(&format!("{}\u{0}", r"\\.\pipe\bad")).is_err());
    }
}
