//! PRC-02.1 creation-boundary fault points for `spawn_in_job` and every other
//! creation-time Job launch.
//!
//! TEST-ONLY SEAM, OFF BY DEFAULT. The hook exists only when ownership-core is
//! compiled with the `job-fault-injection` cargo feature. No product crate
//! enables or forwards that feature: the product worker and the Node-API
//! bootstrap are built from the workspace without it, so they contain neither
//! this code nor its switch, and no MCP request or production configuration can
//! turn it on. Only the out-of-workspace worker fixture (`crates/worker-fixture`,
//! published by `provision-native-io.mjs --test-fixtures` as a separate test
//! program) enables it.
//!
//! Even in that fixture the hook stays inert unless `NODE_REPL_JOB_FAULT` names
//! one point in the launching process's own environment:
//!
//! - `create`: the launcher dies immediately before `CreateProcessW`; the Job
//!   exists and is configured, and no child exists.
//! - `assign`: the launcher dies immediately after `CreateProcessW` returned a
//!   child whose Job membership was fixed at creation (`JOB_LIST`), while that
//!   child is still suspended and has run no instruction.
//! - `resume`: the launcher dies immediately after `ResumeThread` on that child.
//!
//! An armed launch is always created suspended so the `assign` and `resume`
//! boundaries are distinct. Death is `TerminateProcess` on the launcher itself:
//! abrupt, with no unwinding, no destructors and no crash dialog. Immediately
//! before dying the hook writes one JSON line to the launcher's stdout,
//! `{"jobFault":"<point>","childPid":<pid or null>}`, so a test can check that
//! the kill-on-close Job left no orphan behind. When
//! `NODE_REPL_JOB_FAULT_REPORT` names a file, the same line is also written
//! there, so the evidence does not depend on how the launcher's output is
//! captured.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Point {
    Create,
    Assign,
    Resume,
}

#[cfg(feature = "job-fault-injection")]
mod armed {
    use super::Point;

    /// Exit code of a launcher the hook ended.
    const FAULT_EXIT_CODE: u32 = 197;

    pub(crate) fn armed() -> Option<Point> {
        match std::env::var("NODE_REPL_JOB_FAULT").ok()?.as_str() {
            "create" => Some(Point::Create),
            "assign" => Some(Point::Assign),
            "resume" => Some(Point::Resume),
            _ => None,
        }
    }

    pub(crate) fn hit(armed: Option<Point>, point: Point, child_pid: Option<u32>) {
        use std::io::Write;
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};
        if armed != Some(point) {
            return;
        }
        let name = match point {
            Point::Create => "create",
            Point::Assign => "assign",
            Point::Resume => "resume",
        };
        let pid = child_pid.map_or_else(|| "null".to_owned(), |pid| pid.to_string());
        let line = format!("{{\"jobFault\":\"{name}\",\"childPid\":{pid}}}\n");
        let mut out = std::io::stdout();
        let _ = out.write_all(line.as_bytes());
        let _ = out.flush();
        if let Some(path) = std::env::var_os("NODE_REPL_JOB_FAULT_REPORT") {
            let _ = std::fs::write(path, &line);
        }
        unsafe {
            TerminateProcess(GetCurrentProcess(), FAULT_EXIT_CODE);
        }
    }
}

#[cfg(not(feature = "job-fault-injection"))]
mod armed {
    use super::Point;

    pub(crate) fn armed() -> Option<Point> {
        None
    }

    #[inline(always)]
    pub(crate) fn hit(_armed: Option<Point>, _point: Point, _child_pid: Option<u32>) {}
}

pub(crate) use armed::{armed, hit};
