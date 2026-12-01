// SPDX-License-Identifier: Apache-2.0

//! Sleep-inclusive monotonic milliseconds for the Unix foundation.
//!
//! The clock carries the Windows `GetTickCount64` property: it advances while
//! the machine sleeps. Failures are returned; this module never fabricates 0 and
//! never silently substitutes a different clock. The module is compiled only for
//! Linux and macOS by root's supported-target cfg, so other Unix targets keep
//! the truthful `unsupported` surface instead of a degraded clock.

use crate::error::{CoreError, Result, HANDLE_OPERATION_FAILED};

/// Test-only offset applied to every read under the `test-seams` feature, so
/// the seam is the same one the Windows clock exposes and a product build
/// compiles it out. See `win32/time.rs` for the contract.
#[cfg(feature = "test-seams")]
fn test_seam_offset_millis() -> u64 {
    use std::sync::OnceLock;
    static OFFSET: OnceLock<u64> = OnceLock::new();
    *OFFSET.get_or_init(|| {
        std::env::var("NODE_REPL_TEST_MONOTONIC_OFFSET_MS")
            .ok()
            .and_then(|text| text.parse().ok())
            .unwrap_or(0)
    })
}

/// Monotonic, sleep-inclusive milliseconds.
pub fn monotonic_millis() -> Result<u64> {
    let millis = platform_millis()?;
    #[cfg(feature = "test-seams")]
    let millis = millis.saturating_add(test_seam_offset_millis());
    Ok(millis)
}

/// Absolute native-millisecond deadline `ms` from now.
pub fn deadline_after(ms: u64) -> Result<u64> {
    Ok(monotonic_millis()?.saturating_add(ms))
}

#[cfg(target_os = "linux")]
fn platform_millis() -> Result<u64> {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `value` is a valid timespec for the duration of the call.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut value) };
    if rc != 0 {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            "clock_gettime(CLOCK_BOOTTIME) failed",
        ));
    }
    let seconds = u64::try_from(value.tv_sec).map_err(|_| {
        CoreError::new(
            HANDLE_OPERATION_FAILED,
            "CLOCK_BOOTTIME seconds out of range",
        )
    })?;
    let nanos = u64::try_from(value.tv_nsec).map_err(|_| {
        CoreError::new(
            HANDLE_OPERATION_FAILED,
            "CLOCK_BOOTTIME nanoseconds out of range",
        )
    })?;
    Ok(seconds
        .saturating_mul(1000)
        .saturating_add(nanos / 1_000_000))
}

#[cfg(target_os = "macos")]
mod mach {
    #[repr(C)]
    pub struct MachTimebaseInfo {
        pub numer: u32,
        pub denom: u32,
    }

    extern "C" {
        pub fn mach_continuous_time() -> u64;
        pub fn mach_timebase_info(info: *mut MachTimebaseInfo) -> libc::c_int;
    }
}

#[cfg(target_os = "macos")]
fn platform_millis() -> Result<u64> {
    use std::sync::OnceLock;

    static TIMEBASE: OnceLock<Option<(u128, u128)>> = OnceLock::new();
    let timebase = *TIMEBASE.get_or_init(|| {
        let mut info = mach::MachTimebaseInfo { numer: 0, denom: 0 };
        // SAFETY: `info` is a valid out-parameter for the duration of the call.
        let rc = unsafe { mach::mach_timebase_info(&mut info) };
        if rc != 0 || info.numer == 0 || info.denom == 0 {
            None
        } else {
            Some((u128::from(info.numer), u128::from(info.denom)))
        }
    });
    let Some((numer, denom)) = timebase else {
        return Err(CoreError::new(
            HANDLE_OPERATION_FAILED,
            "mach_timebase_info is unavailable",
        ));
    };
    // SAFETY: no arguments, no aliasing, and the call has no failure return.
    let ticks = u128::from(unsafe { mach::mach_continuous_time() });
    let nanos = ticks.saturating_mul(numer) / denom;
    u64::try_from(nanos / 1_000_000)
        .map_err(|_| CoreError::new(HANDLE_OPERATION_FAILED, "mach continuous time out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn monotonic_millis_is_non_decreasing_between_calls() {
        // A thread sleep only lets wall time pass; it is not evidence about
        // OS-suspend behavior. Suspend verification stays on a native host.
        let first = monotonic_millis().expect("clock");
        std::thread::sleep(Duration::from_millis(5));
        let second = monotonic_millis().expect("clock");
        assert!(second >= first, "clock regressed: {first} -> {second}");
        assert!(first > 0, "a monotonic clock is not zero");
    }

    #[test]
    fn deadline_after_is_absolute_and_saturates() {
        let now = monotonic_millis().expect("clock");
        let deadline = deadline_after(25).expect("deadline");
        assert!(deadline >= now.saturating_add(25));
        assert_eq!(deadline_after(u64::MAX).expect("saturating"), u64::MAX);
    }
}
