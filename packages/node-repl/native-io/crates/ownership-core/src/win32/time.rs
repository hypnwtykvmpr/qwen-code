use windows_sys::Win32::System::WindowsProgramming::QueryInterruptTimePrecise;

/// Test-only offset applied to every read under the `test-seams` feature.
///
/// The addon and the worker both link this module, so one staged offset moves
/// both clocks together and a test can place admission, deadline and native
/// instants in a shifted frame without waiting. A product build compiles the
/// function, its variable name and its state out entirely.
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

/// Monotonic, sleep-inclusive millisecond clock.
///
/// The biased interrupt clock includes system sleep. The addon and worker
/// use the same boot-wide source. Observations round down so an integer
/// deadline can only compare as reached after that boundary has elapsed.
pub fn monotonic_millis() -> u64 {
    let mut precise = 0;
    // SAFETY: the API writes one u64 to the provided pointer.
    unsafe { QueryInterruptTimePrecise(&mut precise) };
    let ticks = precise / 10_000;
    #[cfg(feature = "test-seams")]
    let ticks = ticks.saturating_add(test_seam_offset_millis());
    ticks
}

#[cfg(test)]
mod tests {
    use super::{monotonic_millis, QueryInterruptTimePrecise};
    use std::time::{Duration, Instant};

    #[test]
    fn monotonic_millis_tracks_the_precise_interrupt_clock() {
        #[cfg(feature = "test-seams")]
        let offset = super::test_seam_offset_millis();
        #[cfg(not(feature = "test-seams"))]
        let offset = 0;
        let end = Instant::now() + Duration::from_millis(25);
        loop {
            let mut before = 0;
            let mut after = 0;
            unsafe { QueryInterruptTimePrecise(&mut before) };
            let observed = monotonic_millis();
            unsafe { QueryInterruptTimePrecise(&mut after) };
            let first_ms = (before / 10_000).saturating_add(offset);
            let last_ms = (after / 10_000).saturating_add(offset);
            assert!((first_ms..=last_ms).contains(&observed));
            if Instant::now() >= end {
                break;
            }
        }
    }
}
