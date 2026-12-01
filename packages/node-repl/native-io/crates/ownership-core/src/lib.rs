//! Shared Windows ownership core for the node-repl native I/O foundation.
//!
//! The core owns the primitives that must not diverge between the broker's
//! outer session Job, the native worker's per-operation Jobs and the owned
//! development fixture:
//!
//! * an unnamed, non-inheritable, kill-on-close Job created before any launch;
//! * `CreateProcessW` with one `STARTUPINFOEXW` attribute list that carries
//!   `PROC_THREAD_ATTRIBUTE_JOB_LIST` plus a minimal inherited-handle list
//!   (creation-time membership, never suspended-then-assign);
//! * explicit `NUL` standard handles so a worker can never inherit a broker's
//!   MCP stdio endpoints;
//! * bounded, explicitly inherited control endpoints and a broker liveness
//!   handle that the worker makes non-inheritable before launching descendants.
//!
//! The core never moves workload bytes. It compiles on every platform; the
//! non-Windows implementation reports `NATIVE_UNSUPPORTED_PLATFORM` instead of
//! pretending to own a process tree.

pub mod desktop_lock;
pub mod error;
pub mod frame;
pub mod handshake;
pub mod process_tree;

#[cfg(windows)]
mod win32;
#[cfg(windows)]
pub use win32::*;

#[cfg(not(windows))]
mod unsupported;
#[cfg(not(windows))]
pub use unsupported::*;

// Unix transport, launch and containment surface shared by the worker and the
// addon. Compiled only for the selected targets; it is not part of the Windows
// surface and does not change native support.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod worker_transport {
    pub use crate::unix::clone_launch::launch_atomic;
    pub use crate::unix::contain::{
        adopt_group_ledger, cgroup_report, detached_descendants, discover_scope,
        end_recorded_group, group_census, group_identity, kill_remembered, process_group_report,
        process_identity, remembered_alive, request_group_termination, CgroupScope, CleanupScope,
        ContainmentReport, DescendantLedger, GroupCensus, GroupIdentity, GroupRefusal,
        GroupTermination, KillAttempt, OwnedDescendant, Placement, RecordedGroup,
    };
    pub use crate::unix::exit::{signal_name, ChildHandle, ExitFact, ObserveError, Observed};
    pub use crate::unix::fifo::{FifoEndpoint, FifoReader, FifoWriter};
    pub use crate::unix::launch::{launch, Control, LaunchError, LaunchSpec, Launched, Stdio};
    pub use crate::unix::pipeline::{
        Pipeline, PipelineChunk, PipelineError, PipelineSpec, PipelineStage, PipelineStdin,
        PipelineStep, PipelineStream,
    };
    pub use crate::unix::pipeline_relay::{
        RelayClosed, RelayClosure, RelayDiscard, RelayEof, RelayLane, RelaySettled, RelayUpdate,
        MAX_RELAY_CHUNK,
    };
    pub use crate::unix::pipes::{
        anonymous_pipe, read_once, AnonymousPipe, ReadOutcome, WriteOutcome,
    };
    pub use crate::unix::poll::{wait_readable, wait_writable, PollWait, WriteWait};
    pub use crate::unix::pty::{
        launch_pty, open_pty, pty_read_once, raw_termios, set_window_size, window_size,
        PtyChildPlan, PtyMaster, PtyPair, WindowSize as PtyWindowSize,
        MAX_GEOMETRY as PTY_MAX_GEOMETRY,
    };
    pub use crate::unix::time::{deadline_after, monotonic_millis};
    pub use crate::unix::transport::{
        adopt_worker_transport, create_pair, lifeline_deadline, recv_once, send_once,
        LifelineWatcher, RecvOutcome, SendOutcome, TransportError, CONTROL_SLOT, DATA_SLOT,
        LIFELINE_SLOT,
    };
    pub use crate::unix::user_sockets::{
        local_path, private_endpoint_directory, AcceptPoll, ConnectPoll, SocketPeer, SocketWrite,
        UserSocketConnection, UserSocketConnector, UserSocketListener,
    };
}

// Additive Unix foundation. Compiled only for the targets selected for it;
// native-host verification is still pending, and every other Unix target keeps
// the `unsupported` surface above. Private: no name here is exported or
// replaces the platform API.
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod unix;

/// True only where the ownership core can actually create and observe a Job.
pub const fn native_supported() -> bool {
    cfg!(windows)
}

/// Separate ownership observations. None of these implies another: a
/// termination request is not an observed exit, an observed exit is not an empty
/// Job, and an empty Job is not completed output finalization.
/// The environment a launched process receives.
///
/// The choice is explicit so a managed operation can never silently inherit the
/// broker process environment, and a deliberately empty captured environment is
/// distinguishable from inheritance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Environment {
    /// Inherit the creator's environment.
    ///
    /// Windows passes a null environment block here. On Unix a null `envp` would
    /// mean an empty environment instead, so the Unix launch materializes std's
    /// environment (`std::env::vars_os()`) into an explicit block; the observable
    /// result is inheritance either way.
    Inherited,
    /// Publish exactly these variables. An empty list is an empty block.
    Captured(Vec<(std::ffi::OsString, std::ffi::OsString)>),
}

impl Environment {
    /// Rejects structurally invalid entries before any native effect.
    pub fn validate(&self) -> error::Result<()> {
        let Environment::Captured(entries) = self else {
            return Ok(());
        };
        for (key, value) in entries {
            if key.is_empty() {
                return Err(error::CoreError::new(
                    error::INVALID_ARGUMENT,
                    "environment variable name is empty",
                ));
            }
            if key.as_encoded_bytes().contains(&0) || value.as_encoded_bytes().contains(&0) {
                return Err(error::CoreError::new(
                    error::INVALID_ARGUMENT,
                    "environment entry contains an embedded NUL",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Termination {
    NotRequested,
    Requested,
    Observed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobEmptiness {
    Unknown,
    Active,
    Empty,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingIo {
    None,
    Pending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finalization {
    Pending,
    Complete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Certainty {
    Pending,
    Uncertain,
    Proved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CleanupReport {
    pub termination: Termination,
    pub job_emptiness: JobEmptiness,
    pub pending_io: PendingIo,
    pub finalization: Finalization,
}

impl CleanupReport {
    pub fn pending() -> Self {
        Self {
            termination: Termination::NotRequested,
            job_emptiness: JobEmptiness::Unknown,
            pending_io: PendingIo::Pending,
            finalization: Finalization::Pending,
        }
    }

    pub fn certainty(&self) -> Certainty {
        if self.finalization == Finalization::Pending || self.pending_io == PendingIo::Pending {
            return Certainty::Pending;
        }
        // An observed empty Job is the stronger containment fact: it counts every
        // process still in the hierarchy, not just the direct worker.
        if self.job_emptiness == JobEmptiness::Empty {
            Certainty::Proved
        } else {
            Certainty::Uncertain
        }
    }
}

impl Default for CleanupReport {
    fn default() -> Self {
        Self::pending()
    }
}

pub fn unsupported_error() -> error::CoreError {
    error::unsupported()
}

/// Build inputs pinned by the workspace manifest and toolchain file.
pub const BUILD_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const TARGET_TRIPLE: &str = env!("OWNERSHIP_TARGET_TRIPLE");

pub const NATIVE_TARGET: &str = if cfg!(windows) {
    "windows"
} else if cfg!(target_os = "macos") {
    "macos"
} else {
    "linux"
};

pub const NATIVE_ARCH: &str = if cfg!(target_arch = "x86_64") {
    "x64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};
