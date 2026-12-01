//! Errors and the closed error-code set shared by the ownership core, the
//! Node-API bootstrap and the development worker fixture.
//!
//! Codes are stable strings because they cross the Node-API boundary and end up
//! in snapshots and diagnostics. They are never used as success/failure
//! substitutes for an observed Windows state.

use std::fmt;

pub const UNSUPPORTED_PLATFORM: &str = "NATIVE_UNSUPPORTED_PLATFORM";
pub const INVALID_ARGUMENT: &str = "NATIVE_INVALID_ARGUMENT";
pub const CAPACITY_EXCEEDED: &str = "NATIVE_CAPACITY_EXCEEDED";
pub const ENVIRONMENT_CLOSED: &str = "NATIVE_ENVIRONMENT_CLOSED";
pub const UNKNOWN_TOKEN: &str = "NATIVE_UNKNOWN_TOKEN";
pub const HANDLE_OPERATION_FAILED: &str = "NATIVE_HANDLE_OPERATION_FAILED";
pub const JOB_CREATE_FAILED: &str = "NATIVE_JOB_CREATE_FAILED";
pub const JOB_CONFIGURE_FAILED: &str = "NATIVE_JOB_CONFIGURE_FAILED";
pub const JOB_QUERY_FAILED: &str = "NATIVE_JOB_QUERY_FAILED";
pub const JOB_TERMINATE_FAILED: &str = "NATIVE_JOB_TERMINATE_FAILED";
pub const ATTRIBUTE_LIST_FAILED: &str = "NATIVE_ATTRIBUTE_LIST_FAILED";
pub const STANDARD_HANDLE_FAILED: &str = "NATIVE_STANDARD_HANDLE_FAILED";
pub const CONTROL_ENDPOINT_FAILED: &str = "NATIVE_CONTROL_ENDPOINT_FAILED";
pub const LAUNCH_FAILED: &str = "NATIVE_LAUNCH_FAILED";
pub const PROTOCOL_VIOLATION: &str = "NATIVE_PROTOCOL_VIOLATION";
pub const FRAME_TOO_LARGE: &str = "NATIVE_FRAME_TOO_LARGE";
pub const STREAM_STALE_INCARNATION: &str = "NATIVE_STREAM_STALE_INCARNATION";
pub const STREAM_OFFSET_MISMATCH: &str = "NATIVE_STREAM_OFFSET_MISMATCH";
pub const STREAM_OFFSET_OVERFLOW: &str = "NATIVE_STREAM_OFFSET_OVERFLOW";
pub const HANDSHAKE_TIMEOUT: &str = "NATIVE_HANDSHAKE_TIMEOUT";
pub const HANDSHAKE_INVALID: &str = "NATIVE_HANDSHAKE_INVALID";
pub const HANDSHAKE_MISMATCH: &str = "NATIVE_HANDSHAKE_MISMATCH";
pub const ALREADY_STARTED: &str = "NATIVE_ALREADY_STARTED";
pub const REVOKED: &str = "NATIVE_REVOKED";
pub const CONSOLE_FAILED: &str = "NATIVE_CONSOLE_FAILED";
/// A process observation that named a pid the snapshot does not contain.
pub const NATIVE_ERROR: &str = "NATIVE_ERROR";
pub const PROCESS_NOT_FOUND: &str = "PROCESS_NOT_FOUND";
/// The pid exists but names a different process than the caller's identity.
pub const PROCESS_IDENTITY_STALE: &str = "PROCESS_IDENTITY_STALE";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreError {
    code: &'static str,
    message: String,
    win32_code: Option<u32>,
}

impl CoreError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            win32_code: None,
        }
    }

    pub fn win32(code: &'static str, message: impl Into<String>, error: u32) -> Self {
        Self {
            code,
            message: message.into(),
            win32_code: Some(error),
        }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn win32_code(&self) -> Option<u32> {
        self.win32_code
    }
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.win32_code {
            Some(error) => write!(f, "{}: {} (win32 {})", self.code, self.message, error),
            None => write!(f, "{}: {}", self.code, self.message),
        }
    }
}

impl std::error::Error for CoreError {}

impl From<std::io::Error> for CoreError {
    fn from(error: std::io::Error) -> Self {
        CoreError::new(HANDLE_OPERATION_FAILED, error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, CoreError>;

pub fn unsupported() -> CoreError {
    CoreError::new(
        UNSUPPORTED_PLATFORM,
        "native process ownership is implemented for Windows only",
    )
}
