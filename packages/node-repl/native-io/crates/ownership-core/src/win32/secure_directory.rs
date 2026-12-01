//! Verified private directory protection for state, lock and install roots.

use std::ffi::c_void;
use std::fs;
use std::mem::size_of;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;

use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, LocalFree, ERROR_SUCCESS, GENERIC_ALL, HANDLE, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Security::Authorization::{
    GetSecurityInfo, TreeResetNamedSecurityInfoW, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    AddAccessAllowedAceEx, CreateWellKnownSid, EqualSid, GetAce, GetLengthSid, InitializeAcl,
    WinLocalSystemSid, ACCESS_ALLOWED_ACE, ACL, ACL_REVISION, CONTAINER_INHERIT_ACE,
    DACL_SECURITY_INFORMATION, OBJECT_INHERIT_ACE, OWNER_SECURITY_INFORMATION,
    PROTECTED_DACL_SECURITY_INFORMATION, PSID, SECURITY_MAX_SID_SIZE, TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, GetFileInformationByHandle, DELETE, FILE_APPEND_DATA,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_DELETE_CHILD, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_WRITE, FILE_SHARE_DELETE, FILE_SHARE_READ,
    FILE_SHARE_WRITE, FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, FILE_WRITE_EA, OPEN_EXISTING,
    READ_CONTROL, WRITE_DAC, WRITE_OWNER,
};

use super::reference_pipes::current_user_sid;
use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED, INVALID_ARGUMENT};

const ACCESS_ALLOWED: u8 = 0;
const ACCESS_DENIED: u8 = 1;
const WRITE_LIKE: u32 = FILE_GENERIC_WRITE
    | FILE_WRITE_DATA
    | FILE_APPEND_DATA
    | FILE_WRITE_EA
    | FILE_WRITE_ATTRIBUTES
    | FILE_DELETE_CHILD
    | DELETE
    | WRITE_DAC
    | WRITE_OWNER;

fn error(operation: &'static str) -> CoreError {
    let code = unsafe { GetLastError() };
    CoreError::new(
        HANDLE_OPERATION_FAILED,
        format!("{operation} failed with Windows error {code}"),
    )
}

fn refuse(message: impl Into<String>) -> CoreError {
    CoreError::new(INVALID_ARGUMENT, message.into())
}

fn wide(path: &Path) -> Vec<u16> {
    path.as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

struct OwnedHandle(HANDLE);

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        unsafe {
            CloseHandle(self.0);
        }
    }
}

fn open_no_reparse(path: &Path, write_dac: bool) -> Result<OwnedHandle> {
    let name = wide(path);
    let access = READ_CONTROL | if write_dac { WRITE_DAC } else { 0 };
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(error("CreateFileW"));
    }
    let owned = OwnedHandle(handle);
    let mut information = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(handle, &mut information) } == 0 {
        return Err(error("GetFileInformationByHandle"));
    }
    if (information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(refuse(format!(
            "{} is a link or reparse point",
            path.display()
        )));
    }
    Ok(owned)
}

/// The token-information copy is self-referential: `TOKEN_USER.Sid` points
/// into the same buffer, exactly as the reference-pipe ACL builder relies on.
fn token_user_sid(user: &[usize]) -> PSID {
    unsafe { (*(user.as_ptr() as *const TOKEN_USER)).User.Sid }
}

fn system_sid() -> Result<[u32; (SECURITY_MAX_SID_SIZE as usize).div_ceil(4)]> {
    let mut sid = [0u32; (SECURITY_MAX_SID_SIZE as usize).div_ceil(4)];
    let mut length = SECURITY_MAX_SID_SIZE;
    if unsafe {
        CreateWellKnownSid(
            WinLocalSystemSid,
            ptr::null_mut(),
            sid.as_mut_ptr() as PSID,
            &mut length,
        )
    } == 0
    {
        return Err(error("CreateWellKnownSid(LocalSystem)"));
    }
    Ok(sid)
}

fn private_acl(user: &[usize], system: &mut [u32]) -> Result<Vec<u32>> {
    let user_sid = token_user_sid(user);
    let system_sid = system.as_mut_ptr() as PSID;
    let ace_len = |sid: PSID| {
        size_of::<ACCESS_ALLOWED_ACE>() - size_of::<u32>() + unsafe { GetLengthSid(sid) } as usize
    };
    let length = size_of::<ACL>() + ace_len(user_sid) + ace_len(system_sid);
    let mut storage = vec![0u32; length.div_ceil(size_of::<u32>())];
    let acl = storage.as_mut_ptr() as *mut ACL;
    if unsafe { InitializeAcl(acl, length as u32, ACL_REVISION) } == 0 {
        return Err(error("InitializeAcl"));
    }
    for sid in [user_sid, system_sid] {
        if unsafe {
            AddAccessAllowedAceEx(
                acl,
                ACL_REVISION,
                OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE,
                GENERIC_ALL,
                sid,
            )
        } == 0
        {
            return Err(error("AddAccessAllowedAceEx"));
        }
    }
    Ok(storage)
}

struct SecurityDescriptorGuard(*mut c_void);

impl Drop for SecurityDescriptorGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
}

fn validate_security(handle: HANDLE, user: &[usize], path: &Path, check_acl: bool) -> Result<()> {
    let user_sid = token_user_sid(user);
    let mut system = system_sid()?;
    let system_sid = system.as_mut_ptr() as PSID;
    let mut owner: PSID = ptr::null_mut();
    let mut dacl: *mut ACL = ptr::null_mut();
    let mut descriptor: *mut c_void = ptr::null_mut();
    let status = unsafe {
        GetSecurityInfo(
            handle,
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            ptr::null_mut(),
            &mut dacl,
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    let _guard = SecurityDescriptorGuard(descriptor);
    if status != ERROR_SUCCESS {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!(
                "GetSecurityInfo failed for {} with Windows error {status}",
                path.display()
            ),
        ));
    }
    if owner.is_null() || unsafe { EqualSid(owner, user_sid) } == 0 {
        return Err(refuse(format!(
            "{} is not owned by the current user",
            path.display()
        )));
    }
    if !check_acl {
        return Ok(());
    }
    if dacl.is_null() {
        return Err(refuse(format!("{} has a null DACL", path.display())));
    }
    let count = unsafe { (*dacl).AceCount } as u32;
    for index in 0..count {
        let mut entry: *mut c_void = ptr::null_mut();
        if unsafe { GetAce(dacl, index, &mut entry) } == 0 || entry.is_null() {
            return Err(error("GetAce"));
        }
        let header = unsafe { &*(entry as *const windows_sys::Win32::Security::ACE_HEADER) };
        if header.AceType != ACCESS_ALLOWED && header.AceType != ACCESS_DENIED {
            continue;
        }
        let ace = unsafe { &*(entry as *const ACCESS_ALLOWED_ACE) };
        let sid = &ace.SidStart as *const u32 as PSID;
        if (ace.Mask & WRITE_LIKE) == 0 {
            continue;
        }
        let allowed =
            unsafe { EqualSid(sid, user_sid) } != 0 || unsafe { EqualSid(sid, system_sid) } != 0;
        if !allowed {
            return Err(refuse(format!(
                "{} grants write access outside the current user and SYSTEM",
                path.display()
            )));
        }
    }
    Ok(())
}

fn scan(path: &Path, user: &[usize], count: &mut u32, check_acl: bool) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|_| error("read child metadata"))?;
    if metadata.file_type().is_symlink() {
        return Err(refuse(format!(
            "{} is a link or reparse point",
            path.display()
        )));
    }
    let opened = open_no_reparse(path, false)?;
    validate_security(opened.0, user, path, check_acl)?;
    *count = count.saturating_add(1);
    if metadata.is_dir() {
        for child in fs::read_dir(path).map_err(|_| error("read directory"))? {
            let child = child.map_err(|_| error("read directory entry"))?;
            scan(&child.path(), user, count, check_acl)?;
        }
    }
    Ok(())
}

/// Applies and verifies the private root DACL. Existing children are reset to
/// the root's inherited policy; links, reparse points and foreign writers are
/// refused rather than silently trusted.
pub fn secure_directory(path: &Path) -> Result<u32> {
    if path.as_os_str().is_empty() {
        return Err(refuse("secureDirectory requires a nonempty path"));
    }
    fs::create_dir_all(path).map_err(|io| {
        CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!("create directory failed: {io}"),
        )
    })?;
    let metadata = fs::symlink_metadata(path).map_err(|_| error("read root metadata"))?;
    if !metadata.is_dir() {
        return Err(refuse(format!("{} is not a directory", path.display())));
    }
    let root = open_no_reparse(path, true)?;
    let user = current_user_sid()?;
    validate_security(root.0, &user, path, false)?;
    // Refuse links, reparse points and foreign ownership before any mutation:
    // the reset below must never "repair" a tree we have no right to trust.
    let mut pre_count = 0;
    scan(path, &user, &mut pre_count, false)?;
    let mut system = system_sid()?;
    let acl = private_acl(&user, &mut system)?;
    let wide_root = wide(path);
    let status = unsafe {
        TreeResetNamedSecurityInfoW(
            wide_root.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            acl.as_ptr() as *const ACL,
            ptr::null_mut(),
            0,
            None,
            0,
            ptr::null_mut(),
        )
    };
    if status != ERROR_SUCCESS {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            format!(
                "TreeResetNamedSecurityInfoW failed for {} with Windows error {status}",
                path.display()
            ),
        ));
    }
    validate_security(root.0, &user, path, true)?;
    let mut count = 0;
    scan(path, &user, &mut count, true)?;
    Ok(count)
}

pub fn secure_directory_path(text: &str) -> Result<u32> {
    if text.is_empty() || text.len() > 4096 {
        return Err(refuse("secureDirectory path must be 1..4096 UTF-8 bytes"));
    }
    secure_directory(&PathBuf::from(text))
}

/// Read-only owner/DACL writer-policy verification for one existing file or
/// directory. Nothing is created or modified; links and reparse points refuse
/// at the open, exactly as the protecting scan refuses them.
pub fn verify_private_path(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Err(refuse("verifyPrivatePath requires a nonempty path"));
    }
    let opened = open_no_reparse(path, false)?;
    let user = current_user_sid()?;
    validate_security(opened.0, &user, path, true)
}

pub fn verify_private_path_text(text: &str) -> Result<()> {
    if text.is_empty() || text.len() > 4096 {
        return Err(refuse("verifyPrivatePath path must be 1..4096 UTF-8 bytes"));
    }
    verify_private_path(&PathBuf::from(text))
}
