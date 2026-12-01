//! Win32 process snapshot: one `NtQuerySystemInformation` call for identity,
//! then `OpenProcess` only for the extras a selected node asked about.

use std::cell::RefCell;
use std::ffi::c_void;
use std::mem::size_of;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use windows_sys::Wdk::System::SystemInformation::{
    NtQuerySystemInformation, SystemProcessInformation,
};
use windows_sys::Wdk::System::Threading::{
    NtQueryInformationProcess, ProcessCommandLineInformation,
};
use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, UNICODE_STRING};
use windows_sys::Win32::System::Threading::{
    GetProcessHandleCount, GetProcessTimes, OpenProcess, QueryFullProcessImageNameW,
    PROCESS_QUERY_LIMITED_INFORMATION,
};

use crate::error::{CoreError, Result, NATIVE_ERROR};
use crate::process_tree::{Field, RawProcess};

/// First buffer size on a cold call. The last successful length is cached so
/// the steady state is one call, and the buffer is reused so a repeat query
/// neither re-zeroes nor re-allocates.
const INITIAL_BYTES: usize = 256 * 1024;
static SNAPSHOT_BYTES: AtomicU32 = AtomicU32::new(0);
thread_local! {
    static SNAPSHOT_BUFFER: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}
const MAX_BYTES: usize = 64 * 1024 * 1024;
const STATUS_INFO_LENGTH_MISMATCH: u32 = 0xC000_0004;
const FILETIME_UNIX_EPOCH: u64 = 116_444_736_000_000_000;
const MAX_PATH_CHARS: usize = 32_768;

#[repr(C)]
struct SystemProcessInformationEntry {
    next_entry_offset: u32,
    number_of_threads: u32,
    working_set_private_size: u64,
    hard_fault_count: u32,
    number_of_threads_high_watermark: u32,
    cycle_time: u64,
    create_time: i64,
    user_time: i64,
    kernel_time: i64,
    image_name: UNICODE_STRING,
    base_priority: i32,
    unique_process_id: usize,
    inherited_from_unique_process_id: usize,
}

fn unix_millis(create_time: i64) -> u64 {
    if create_time <= 0 {
        return 0;
    }
    let ticks = create_time as u64;
    ticks.saturating_sub(FILETIME_UNIX_EPOCH) / 10_000
}

fn image_name(entry: &SystemProcessInformationEntry) -> String {
    let name = &entry.image_name;
    if name.Buffer.is_null() || name.Length == 0 {
        return String::new();
    }
    let units = name.Length as usize / 2;
    // SAFETY: ntdll points ImageName at a buffer it owns for the duration of
    // the snapshot call, and `Length` bounds the read.
    let slice = unsafe { std::slice::from_raw_parts(name.Buffer, units) };
    String::from_utf16_lossy(slice)
}

pub(crate) fn snapshot_raw() -> Result<(Vec<RawProcess>, u64)> {
    let snapshot_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or(0);
    let cached = SNAPSHOT_BYTES.load(Ordering::Relaxed);
    let mut wanted = if cached > 0 {
        cached
    } else {
        INITIAL_BYTES as u32
    };
    let mut used = 0usize;
    SNAPSHOT_BUFFER.with(|slot| -> Result<()> {
        let mut buffer = slot.borrow_mut();
        loop {
            if buffer.len() < wanted as usize {
                buffer.resize(wanted as usize, 0);
            }
            let mut needed: u32 = 0;
            // SAFETY: the buffer is writable for its whole declared length and
            // the out pointer is valid.
            let status = unsafe {
                NtQuerySystemInformation(
                    SystemProcessInformation,
                    buffer.as_mut_ptr().cast::<c_void>(),
                    wanted,
                    &mut needed,
                )
            };
            if status == 0 {
                used = wanted as usize;
                SNAPSHOT_BYTES.store(wanted, Ordering::Relaxed);
                return Ok(());
            }
            if status as u32 != STATUS_INFO_LENGTH_MISMATCH {
                return Err(CoreError::new(
                    NATIVE_ERROR,
                    "the system process snapshot failed",
                ));
            }
            // Grow toward the reported need, with a quarter of headroom so a
            // steady process table stops paying for the retry.
            let target = needed.max(wanted);
            let next = target.saturating_add(target / 4).max(wanted + 1);
            if next as usize > MAX_BYTES {
                return Err(CoreError::new(
                    NATIVE_ERROR,
                    "the system process snapshot exceeds its bound",
                ));
            }
            wanted = next;
        }
    })?;

    let mut processes = Vec::with_capacity(256);
    let (base, length) = SNAPSHOT_BUFFER.with(|slot| {
        let buffer = slot.borrow();
        (buffer.as_ptr(), used)
    });
    let mut offset = 0usize;
    loop {
        if offset + size_of::<SystemProcessInformationEntry>() > length {
            return Err(CoreError::new(
                NATIVE_ERROR,
                "the system process snapshot is truncated",
            ));
        }
        // SAFETY: the offset was produced by ntdll's own entry chain and the
        // full prefix of the entry is inside the buffer.
        let entry = unsafe { &*(base.add(offset).cast::<SystemProcessInformationEntry>()) };
        processes.push(RawProcess {
            pid: entry.unique_process_id as u32,
            parent_pid: entry.inherited_from_unique_process_id as u32,
            created_at_ms: unix_millis(entry.create_time),
            image_name: image_name(entry),
        });
        if entry.next_entry_offset == 0 {
            break;
        }
        offset += entry.next_entry_offset as usize;
    }
    Ok((processes, snapshot_at))
}

fn last_error() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

/// `GetProcessHandleCount` for the process `pid`, only after its creation
/// time proves it is the process named by `created_at`.
pub(crate) fn handle_count(pid: u32, created_at: u64) -> Option<u32> {
    // SAFETY: no attributes are passed and a null result is checked below.
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return None;
    }
    let count = identified_handle_count(handle, created_at);
    // SAFETY: the handle came from OpenProcess and is closed exactly once.
    unsafe {
        CloseHandle(handle);
    }
    count
}

fn identified_handle_count(
    handle: windows_sys::Win32::Foundation::HANDLE,
    created_at: u64,
) -> Option<u32> {
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: every out pointer is a valid FILETIME.
    if unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) } == 0 {
        return None;
    }
    let ticks = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
    if unix_millis(ticks as i64) != created_at {
        return None;
    }
    let mut count: u32 = 0;
    // SAFETY: the out pointer is a valid u32.
    if unsafe { GetProcessHandleCount(handle, &mut count) } == 0 {
        return None;
    }
    Some(count)
}

pub(crate) fn extras(pid: u32, created_at: u64) -> (Field<String>, Field<String>) {
    // SAFETY: no attributes are passed and a null result is checked below.
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return (Field::denied(), Field::denied());
    }
    // A pid answers for whichever process holds it now: without the creation
    // time match the path and command could be attributed to a reuser, so an
    // unproved identity reports nothing rather than the wrong process.
    let identified = identified_creation_matches(handle, created_at);
    let result = if identified {
        (image_path(handle), command_line(handle))
    } else {
        (Field::missing(), Field::missing())
    };
    // SAFETY: the handle came from OpenProcess and is closed exactly once.
    unsafe {
        CloseHandle(handle);
    }
    result
}

fn identified_creation_matches(
    handle: windows_sys::Win32::Foundation::HANDLE,
    created_at: u64,
) -> bool {
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: every out pointer is a valid FILETIME.
    if unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) } == 0 {
        return false;
    }
    let ticks = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
    unix_millis(ticks as i64) == created_at
}

fn image_path(handle: windows_sys::Win32::Foundation::HANDLE) -> Field<String> {
    let mut buffer = vec![0u16; MAX_PATH_CHARS];
    let mut length = buffer.len() as u32;
    // SAFETY: the buffer is writable for `length` UTF-16 units.
    let ok = unsafe { QueryFullProcessImageNameW(handle, 0, buffer.as_mut_ptr(), &mut length) };
    if ok == 0 {
        return match last_error() {
            5 => Field::denied(),
            _ => Field::missing(),
        };
    }
    Field::Value(String::from_utf16_lossy(&buffer[..length as usize]))
}

fn command_line(handle: windows_sys::Win32::Foundation::HANDLE) -> Field<String> {
    // Two calls: the first reports the exact buffer size, the second fills a
    // UNICODE_STRING at the head of that buffer with the text copied after it.
    let mut length: u32 = size_of::<UNICODE_STRING>() as u32;
    // SAFETY: the out pointer and length are valid for this class.
    let first = unsafe {
        NtQueryInformationProcess(
            handle,
            ProcessCommandLineInformation,
            std::ptr::null_mut(),
            0,
            &mut length,
        )
    };
    if first != 0 && first as u32 != STATUS_INFO_LENGTH_MISMATCH {
        return Field::missing();
    }
    if length as usize <= size_of::<UNICODE_STRING>() {
        return Field::missing();
    }
    let mut buffer = vec![0u8; length as usize];
    let mut returned: u32 = 0;
    // SAFETY: the buffer is writable for `length` bytes.
    let status = unsafe {
        NtQueryInformationProcess(
            handle,
            ProcessCommandLineInformation,
            buffer.as_mut_ptr().cast::<c_void>(),
            length,
            &mut returned,
        )
    };
    if status != 0 {
        return Field::missing();
    }
    // SAFETY: ntdll wrote a UNICODE_STRING at the head of the buffer.
    let text = unsafe { &*(buffer.as_ptr().cast::<UNICODE_STRING>()) };
    let start = buffer.as_ptr() as usize;
    let text_pointer = text.Buffer as usize;
    if text.Buffer.is_null()
        || text_pointer < start
        || text_pointer + text.Length as usize > start + buffer.len()
    {
        // The text is not inside the buffer we own, so claiming it would mean
        // reading another process without the right to do so.
        return Field::missing();
    }
    let units = text.Length as usize / 2;
    // SAFETY: the range was proved to be inside `buffer` above.
    let slice = unsafe { std::slice::from_raw_parts(text.Buffer, units) };
    Field::Value(String::from_utf16_lossy(slice))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own_creation_millis() -> u64 {
        let handle =
            unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, std::process::id()) };
        assert!(!handle.is_null(), "own process handle");
        let mut creation = FILETIME::default();
        let mut exit = FILETIME::default();
        let mut kernel = FILETIME::default();
        let mut user = FILETIME::default();
        let ok =
            unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) };
        unsafe {
            CloseHandle(handle);
        }
        assert!(ok != 0, "own process times");
        let ticks = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
        unix_millis(ticks as i64)
    }

    #[test]
    fn a_mismatched_creation_time_attributes_nothing() {
        // pid reuse means the same number can answer for a stranger: with a
        // creation time that is not this process's own, both extras must be
        // missing rather than attributed to whoever holds the pid now.
        let pid = std::process::id();
        let correct = own_creation_millis();
        for wrong in [0u64, correct + 60_000, correct.saturating_sub(60_000)] {
            if wrong == correct {
                continue;
            }
            let (image, command) = extras(pid, wrong);
            assert!(
                matches!(image, Field::Unavailable { .. }),
                "image path attributed with wrong creation time {wrong}"
            );
            assert!(
                matches!(command, Field::Unavailable { .. }),
                "command line attributed with wrong creation time {wrong}"
            );
        }
        // Control: the exact creation time does identify the process.
        let (image, _command) = extras(pid, correct);
        assert!(
            matches!(image, Field::Value(_)),
            "exact creation time failed to identify the owned process"
        );
    }
}
