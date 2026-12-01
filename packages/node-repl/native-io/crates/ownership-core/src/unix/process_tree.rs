//! Unix process snapshot.
//!
//! Linux reads `/proc`; macOS asks libproc. Both are compiled by the three-triple
//! gate and exercised by the same core logic, but the macOS run is external
//! qualification: only the Windows path is measured on this host.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{CoreError, Result, NATIVE_ERROR};

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{now_millis, CoreError, Result, NATIVE_ERROR};
    use crate::process_tree::{Field, RawProcess};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    fn ticks_per_second() -> u64 {
        // SAFETY: sysconf has no failure mode that matters here; a zero answer
        // is replaced by the Linux default.
        let value = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        if value > 0 {
            value as u64
        } else {
            100
        }
    }

    fn boot_seconds() -> u64 {
        let Ok(stat) = std::fs::read_to_string("/proc/stat") else {
            return 0;
        };
        for line in stat.lines() {
            if let Some(value) = line.strip_prefix("btime ") {
                return value.trim().parse().unwrap_or(0);
            }
        }
        0
    }

    /// `pid (comm) state ppid … ` with a comm that may contain spaces or
    /// parentheses, so the parse starts after the last `)`.
    fn parse_stat(content: &str) -> Option<(u32, u64)> {
        let close = content.rfind(')')?;
        let rest = content.get(close + 1..)?.trim_start();
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let parent = fields.get(1)?.parse().ok()?;
        let starttime: u64 = fields.get(19)?.parse().ok()?;
        Some((parent, starttime))
    }

    fn image_name(pid: u32) -> String {
        if let Ok(name) = std::fs::read_to_string(format!("/proc/{pid}/comm")) {
            let trimmed = name.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
        let exe = std::fs::read_link(format!("/proc/{pid}/exe")).ok();
        exe.as_deref()
            .and_then(Path::file_name)
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default()
    }

    pub(crate) fn snapshot_raw() -> Result<(Vec<RawProcess>, u64)> {
        let snapshot_at = now_millis();
        let boot = boot_seconds().saturating_mul(1000);
        let ticks = ticks_per_second();
        let entries = std::fs::read_dir("/proc")
            .map_err(|_| CoreError::new(NATIVE_ERROR, "the /proc mount is unavailable"))?;
        let mut processes = Vec::with_capacity(256);
        for entry in entries.flatten() {
            let name = entry.file_name();
            let text = name.to_string_lossy();
            let Ok(pid) = text.parse::<u32>() else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let Some((parent_pid, starttime)) = parse_stat(&stat) else {
                continue;
            };
            processes.push(RawProcess {
                pid,
                parent_pid,
                created_at_ms: boot + starttime.saturating_mul(1000) / ticks,
                image_name: image_name(pid),
            });
        }
        Ok((processes, snapshot_at))
    }

    pub(crate) fn extras(pid: u32, _created_at: u64) -> (Field<String>, Field<String>) {
        let path = match std::fs::read_link(format!("/proc/{pid}/exe")) {
            Ok(target) => {
                Field::Value(String::from_utf8_lossy(target.as_os_str().as_bytes()).into_owned())
            }
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Field::denied(),
            Err(_) => Field::missing(),
        };
        let command = match std::fs::read(format!("/proc/{pid}/cmdline")) {
            Ok(bytes) => {
                let text = String::from_utf8_lossy(&bytes).replace('\0', " ");
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    Field::missing()
                } else {
                    Field::Value(trimmed.to_string())
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Field::denied(),
            Err(_) => Field::missing(),
        };
        (path, command)
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use super::super::{Field, RawProcess};
    use super::{now_millis, CoreError, Result, NATIVE_ERROR};
    use std::ffi::c_int;

    const MAXCOM: usize = 16;
    const MAXCOMLEN: usize = 16;
    const PROC_PIDPATHINFO_MAXSIZE: usize = 4096;

    /// `proc_bsdinfo` prefix as declared by `sys/proc_info.h`.
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ProcBsdInfo {
        pbi_flags: u32,
        pbi_status: u32,
        pbi_xstatus: u32,
        pbi_pid: u32,
        pbi_ppid: u32,
        pbi_uid: u32,
        pbi_gid: u32,
        pbi_ruid: u32,
        pbi_rgid: u32,
        pbi_svuid: u32,
        pbi_svgid: u32,
        rfu_1: u32,
        pbi_comm: [u8; MAXCOM],
        pbi_name: [u8; MAXCOMLEN * 2],
        pbi_nfiles: u32,
        pbi_pgid: u32,
        pbi_pjobc: u32,
        e_tdev: u32,
        e_tpgid: u32,
        pbi_nice: i32,
        pbi_start_tvsec: u64,
        pbi_start_tvusec: u64,
    }

    extern "C" {
        fn proc_pidpath(pid: c_int, buffer: *mut u8, size: u32) -> c_int;
    }

    fn text(bytes: &[u8]) -> String {
        let end = bytes
            .iter()
            .position(|value| *value == 0)
            .unwrap_or(bytes.len());
        String::from_utf8_lossy(&bytes[..end]).into_owned()
    }

    pub(crate) fn snapshot_raw() -> Result<(Vec<RawProcess>, u64)> {
        let snapshot_at = now_millis();
        // SAFETY: a null buffer asks libproc for the number of processes.
        let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
        if count <= 0 {
            return Err(CoreError::new(
                NATIVE_ERROR,
                "the process list is unavailable",
            ));
        }
        let capacity = count as usize + 64;
        let mut pids = vec![0 as c_int; capacity];
        // SAFETY: the vector is writable for the declared byte length.
        let listed = unsafe {
            libc::proc_listallpids(
                pids.as_mut_ptr().cast(),
                (capacity * std::mem::size_of::<c_int>()) as c_int,
            )
        };
        if listed <= 0 {
            return Err(CoreError::new(
                NATIVE_ERROR,
                "the process list is unavailable",
            ));
        }
        pids.truncate(listed as usize);
        let mut processes = Vec::with_capacity(pids.len());
        for pid in pids {
            if pid <= 0 {
                continue;
            }
            let mut info = ProcBsdInfo {
                pbi_flags: 0,
                pbi_status: 0,
                pbi_xstatus: 0,
                pbi_pid: 0,
                pbi_ppid: 0,
                pbi_uid: 0,
                pbi_gid: 0,
                pbi_ruid: 0,
                pbi_rgid: 0,
                pbi_svuid: 0,
                pbi_svgid: 0,
                rfu_1: 0,
                pbi_comm: [0; MAXCOM],
                pbi_name: [0; MAXCOMLEN * 2],
                pbi_nfiles: 0,
                pbi_pgid: 0,
                pbi_pjobc: 0,
                e_tdev: 0,
                e_tpgid: 0,
                pbi_nice: 0,
                pbi_start_tvsec: 0,
                pbi_start_tvusec: 0,
            };
            // SAFETY: the out buffer is the exact size of the structure.
            let read = unsafe {
                libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTBSDINFO,
                    0,
                    (&mut info as *mut ProcBsdInfo).cast(),
                    std::mem::size_of::<ProcBsdInfo>() as c_int,
                )
            };
            if read <= 0 {
                continue;
            }
            let name = text(&info.pbi_name);
            processes.push(RawProcess {
                pid: pid as u32,
                parent_pid: info.pbi_ppid,
                created_at_ms: info
                    .pbi_start_tvsec
                    .saturating_mul(1000)
                    .saturating_add(info.pbi_start_tvusec / 1000),
                image_name: if name.is_empty() {
                    text(&info.pbi_comm)
                } else {
                    name
                },
            });
        }
        Ok((processes, snapshot_at))
    }

    pub(crate) fn extras(pid: u32, _created_at: u64) -> (Field<String>, Field<String>) {
        let mut buffer = vec![0u8; PROC_PIDPATHINFO_MAXSIZE];
        // SAFETY: the buffer is writable for its declared length.
        let written =
            unsafe { proc_pidpath(pid as c_int, buffer.as_mut_ptr(), buffer.len() as u32) };
        let path = if written <= 0 {
            // A process owned by another user refuses the path query; keep that
            // distinct from a process that simply has nothing to report.
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EPERM) {
                Field::denied()
            } else {
                Field::missing()
            }
        } else {
            Field::Value(text(&buffer[..written as usize]))
        };
        // Command lines need a sysctl argument walk; the field stays explicitly
        // unavailable rather than guessed from the path.
        (path, Field::missing())
    }
}

#[cfg(target_os = "linux")]
pub(crate) use linux::{extras, snapshot_raw};
#[cfg(target_os = "macos")]
pub(crate) use macos::{extras, snapshot_raw};
