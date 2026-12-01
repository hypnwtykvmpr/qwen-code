// SPDX-License-Identifier: Apache-2.0

//! Cross-process desktop lease lock: shared record format and public surface.
//!
//! One logged-in desktop may be driven by one broker at a time. The kernel
//! object (a `Local\` named mutex on Windows, `flock` on Unix) is the authority
//! for "held or free". A small sidecar record answers "who holds it" and "how did
//! the previous holder leave", which is what a restart needs in order to report
//! uncertainty instead of an invented clean state.
//!
//! This module owns the record codec on every target and re-exports the platform
//! implementation. Nothing here invents a capability: a target without a lock
//! primitive reports `UnsupportedPlatform`.

use std::fmt;

/// A record from a different boot is discarded rather than trusted.
pub const BOOT_TOKEN_TOLERANCE_MS: i64 = 5_000;
/// Every bounded identity field is capped so the record has a fixed ceiling.
pub const MAX_ID_BYTES: usize = 128;
/// A lease id is opaque and bounded.
pub const MAX_LEASE_BYTES: usize = 64;
/// An encoded record never exceeds this, so a reader allocates a fixed buffer.
/// Derived from the format: 64 fixed bytes (magic, schema, lengths and the
/// numeric fields), five bounded identity fields and one lease field.
pub const MAX_RECORD_BYTES: usize = 64 + 5 * MAX_ID_BYTES + MAX_LEASE_BYTES;
/// Scope names reach a kernel object name and a file name.
pub const MAX_SCOPE_BYTES: usize = 48;

const RECORD_MAGIC: u16 = 0x4E52;
const RECORD_SCHEMA: u16 = 2;

/// Whether the sidecar describes a live claim or a completed release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordState {
    Released,
    Held,
}

impl RecordState {
    fn as_byte(self) -> u8 {
        match self {
            RecordState::Released => 0,
            RecordState::Held => 1,
        }
    }

    fn from_byte(value: u8) -> Option<Self> {
        match value {
            0 => Some(RecordState::Released),
            1 => Some(RecordState::Held),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RecordState::Released => "released",
            RecordState::Held => "held",
        }
    }
}

/// The bounded identity of the desktop claim at one instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderRecord {
    pub schema: u16,
    pub state: RecordState,
    pub pid: u32,
    pub thread: u32,
    pub generation: u64,
    /// Lock-scoped epoch: advances under the lock, so two processes can never
    /// report the same epoch for one desktop.
    pub epoch: u64,
    pub wall_ms: u64,
    pub monotonic_ms: u64,
    /// `wall_ms - monotonic_ms`: the boot identity of the writer.
    pub boot_token: i64,
    pub session_id: String,
    pub host_id: String,
    pub broker_instance: String,
    pub lease_id: String,
    /// The OS login session this desktop belongs to. A record from another
    /// login is a different desktop, never a prior holder of this one.
    pub login_session: String,
    /// The display identity inside the login. Empty on Windows, where the
    /// session is the display boundary.
    pub display: String,
}

impl HolderRecord {
    /// A record is only decoded when its schema, magic and checksum all hold.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(MAX_RECORD_BYTES);
        bytes.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
        bytes.extend_from_slice(&RECORD_SCHEMA.to_le_bytes());
        bytes.push(self.state.as_byte());
        bytes.push(0);
        bytes.extend_from_slice(&self.pid.to_le_bytes());
        bytes.extend_from_slice(&self.thread.to_le_bytes());
        bytes.extend_from_slice(&self.generation.to_le_bytes());
        bytes.extend_from_slice(&self.epoch.to_le_bytes());
        bytes.extend_from_slice(&self.wall_ms.to_le_bytes());
        bytes.extend_from_slice(&self.monotonic_ms.to_le_bytes());
        bytes.extend_from_slice(&self.boot_token.to_le_bytes());
        for (text, limit) in [
            (&self.session_id, MAX_ID_BYTES),
            (&self.host_id, MAX_ID_BYTES),
            (&self.broker_instance, MAX_ID_BYTES),
            (&self.lease_id, MAX_LEASE_BYTES),
            (&self.login_session, MAX_ID_BYTES),
            (&self.display, MAX_ID_BYTES),
        ] {
            let truncated = truncate(text, limit);
            bytes.push(truncated.len() as u8);
            bytes.extend_from_slice(truncated.as_bytes());
        }
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// `None` for any malformed, foreign, torn or over-bound record.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 58 || bytes.len() > MAX_RECORD_BYTES {
            return None;
        }
        let body = bytes.len() - 4;
        let expected = u32::from_le_bytes(bytes[body..].try_into().ok()?);
        if crc32(&bytes[..body]) != expected {
            return None;
        }
        let magic = u16::from_le_bytes(bytes[0..2].try_into().ok()?);
        if magic != RECORD_MAGIC {
            return None;
        }
        let schema = u16::from_le_bytes(bytes[2..4].try_into().ok()?);
        if schema != RECORD_SCHEMA {
            return None;
        }
        let state = RecordState::from_byte(bytes[4])?;
        if bytes[5] != 0 {
            return None;
        }
        let pid = u32::from_le_bytes(bytes[6..10].try_into().ok()?);
        let thread = u32::from_le_bytes(bytes[10..14].try_into().ok()?);
        let generation = u64::from_le_bytes(bytes[14..22].try_into().ok()?);
        let epoch = u64::from_le_bytes(bytes[22..30].try_into().ok()?);
        let wall_ms = u64::from_le_bytes(bytes[30..38].try_into().ok()?);
        let monotonic_ms = u64::from_le_bytes(bytes[38..46].try_into().ok()?);
        let boot_token = i64::from_le_bytes(bytes[46..54].try_into().ok()?);
        let mut cursor = 54;
        let mut fields = [
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ];
        let limits = [
            MAX_ID_BYTES,
            MAX_ID_BYTES,
            MAX_ID_BYTES,
            MAX_LEASE_BYTES,
            MAX_ID_BYTES,
            MAX_ID_BYTES,
        ];
        for (index, limit) in limits.iter().enumerate() {
            let length = *bytes.get(cursor)? as usize;
            cursor += 1;
            if length > *limit || cursor + length > body {
                return None;
            }
            let text = std::str::from_utf8(bytes.get(cursor..cursor + length)?).ok()?;
            fields[index] = text.to_string();
            cursor += length;
        }
        if cursor != body {
            return None;
        }
        let [session_id, host_id, broker_instance, lease_id, login_session, display] = fields;
        Some(Self {
            schema,
            state,
            pid,
            thread,
            generation,
            epoch,
            wall_ms,
            monotonic_ms,
            boot_token,
            session_id,
            host_id,
            broker_instance,
            lease_id,
            login_session,
            display,
        })
    }
}

/// Truncates on a UTF-8 boundary so an encoded record is always valid UTF-8.
fn truncate(text: &str, limit: usize) -> &str {
    if text.len() <= limit {
        return text;
    }
    let mut end = limit;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// IEEE CRC-32, the checksum every reader validates before trusting a record.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for byte in bytes {
        crc ^= *byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// The boot identity of a writer, derived from its wall and monotonic clocks.
pub fn boot_token(wall_ms: u64, monotonic_ms: u64) -> i64 {
    (wall_ms as i64).wrapping_sub(monotonic_ms as i64)
}

/// Two samples describe the same boot when their tokens agree within tolerance.
pub fn same_boot(left: i64, right: i64) -> bool {
    (left as i128 - right as i128).abs() <= BOOT_TOKEN_TOLERANCE_MS as i128
}

/// How the previous holder left the desktop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeftAs {
    Released,
    Abandoned,
}

impl LeftAs {
    pub fn as_str(self) -> &'static str {
        match self {
            LeftAs::Released => "released",
            LeftAs::Abandoned => "abandoned",
        }
    }
}

/// What one acquire can say about the holder before it, without inventing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PriorState {
    /// No record from this boot: there is no previous holder to report.
    Absent,
    /// A record existed but was unreadable (torn, foreign or over-bound).
    /// Nothing is claimed about the previous holder.
    Unreadable,
    /// A readable record from this boot, and how that holder left.
    Known {
        record: Box<HolderRecord>,
        left: LeftAs,
    },
}

/// What one acquire attempt observed.
#[derive(Debug)]
pub enum AcquireOutcome {
    Acquired {
        lock: Box<DesktopLock>,
        /// What the lock could say about the holder before it.
        prior: PriorState,
        /// The lock-scoped epoch this holder owns.
        epoch: u64,
    },
    /// A live holder exists elsewhere; its identity is present when the record
    /// could be read and absent when it could not (never invented).
    Busy { holder: Option<HolderRecord> },
}

/// What a release attempt observed.
#[derive(Debug)]
pub enum ReleaseOutcome {
    Released,
    /// Windows mutex ownership is thread-affine; a foreign thread is refused and
    /// the claim is handed back so the caller keeps holding it.
    ForeignThread {
        lock: Box<DesktopLock>,
        owner_thread: u32,
        current_thread: u32,
    },
}

impl ReleaseOutcome {
    /// True only when the owning thread actually released the claim.
    pub fn released(&self) -> bool {
        matches!(self, ReleaseOutcome::Released)
    }
}

/// What a status probe observed. A probe never leaves the lock taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeOutcome {
    Free,
    Abandoned { holder: Option<HolderRecord> },
    Held { holder: Option<HolderRecord> },
    Unknown,
}

/// The bounded identity a caller hands to the lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockIdentity {
    pub session_id: String,
    pub host_id: String,
    pub broker_instance: String,
    pub generation: u64,
}

/// One acquire request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRequest {
    /// Kernel/file scope; the product uses `desktop-lease`.
    pub scope: String,
    /// Display identity; only the Unix implementation uses it.
    pub display: String,
    pub identity: LockIdentity,
    /// Wall clock from the caller; the native clock is read here.
    pub wall_now_ms: u64,
    /// The lease id this holder will expose once the coordinator grants one.
    pub lease_id: String,
}

/// Errors a lock operation can report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockError {
    InvalidScope {
        scope: String,
    },
    InvalidField {
        field: &'static str,
    },
    UnsupportedPlatform,
    Os {
        operation: &'static str,
        code: i64,
    },
    /// The sidecar record root failed its same-owner protection check.
    ProtectedRootRefused {
        detail: String,
    },
}

impl fmt::Display for LockError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LockError::InvalidScope { scope } => write!(formatter, "invalid lock scope `{scope}`"),
            LockError::InvalidField { field } => write!(formatter, "invalid lock field `{field}`"),
            LockError::UnsupportedPlatform => {
                write!(formatter, "a desktop lock is unavailable on this platform")
            }
            LockError::Os { operation, code } => {
                write!(formatter, "{operation} failed with code {code}")
            }
            LockError::ProtectedRootRefused { detail } => {
                write!(
                    formatter,
                    "the lock record root is not a protected same-owner tree: {detail}"
                )
            }
        }
    }
}

impl std::error::Error for LockError {}

/// A held claim. Dropping it without releasing leaves the record saying `held`,
/// which is exactly what the next acquire reports as abandoned.
#[derive(Debug)]
pub struct DesktopLock {
    pub(crate) platform: platform::PlatformLock,
    pub(crate) record: HolderRecord,
}

impl DesktopLock {
    /// The lock-scoped epoch this holder owns.
    pub fn epoch(&self) -> u64 {
        self.record.epoch
    }

    pub fn record(&self) -> &HolderRecord {
        &self.record
    }
}

/// Scope names must be safe in a kernel object name and a file name.
pub fn validate_scope(scope: &str) -> Result<(), LockError> {
    if scope.is_empty() || scope.len() > MAX_SCOPE_BYTES {
        return Err(LockError::InvalidScope {
            scope: scope.to_string(),
        });
    }
    if !scope
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(LockError::InvalidScope {
            scope: scope.to_string(),
        });
    }
    Ok(())
}

/// A bounded identity field, rejected rather than truncated when it must be
/// exact (session ids arrive from callers).
pub(crate) fn validate_identity(identity: &LockIdentity) -> Result<(), LockError> {
    for (value, limit, field) in [
        (&identity.session_id, MAX_ID_BYTES, "sessionId"),
        (&identity.host_id, MAX_ID_BYTES, "hostId"),
        (&identity.broker_instance, MAX_ID_BYTES, "brokerInstance"),
    ] {
        if value.is_empty() || value.len() > limit {
            return Err(LockError::InvalidField { field });
        }
    }
    Ok(())
}

#[cfg(windows)]
mod platform {
    pub(crate) use crate::win32::desktop_lock::PlatformLock;
    pub(crate) use crate::win32::desktop_lock::{
        acquire, identity, probe, release, rewrite, supported,
    };
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod platform {
    pub(crate) use crate::unix::desktop_lock::PlatformLock;
    pub(crate) use crate::unix::desktop_lock::{
        acquire, identity, probe, release, rewrite, supported,
    };
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
mod platform {
    use super::{
        AcquireOutcome, DesktopLock, LockError, LockRequest, ProbeOutcome, ReleaseOutcome,
    };

    #[derive(Debug)]
    pub(crate) struct PlatformLock;

    pub(crate) fn supported() -> bool {
        false
    }

    pub(crate) fn acquire(_request: &LockRequest) -> Result<AcquireOutcome, LockError> {
        Err(LockError::UnsupportedPlatform)
    }

    pub(crate) fn release(_lock: DesktopLock) -> ReleaseOutcome {
        ReleaseOutcome::Released
    }

    pub(crate) fn probe(_scope: &str, _display: &str) -> Result<ProbeOutcome, LockError> {
        Err(LockError::UnsupportedPlatform)
    }

    pub(crate) fn rewrite(
        _platform: &PlatformLock,
        _record: &super::HolderRecord,
    ) -> Result<(), LockError> {
        Err(LockError::UnsupportedPlatform)
    }

    pub(crate) fn identity(_display: &str) -> Result<(String, String), LockError> {
        Err(LockError::UnsupportedPlatform)
    }
}

/// True only where a real cross-process desktop lock exists.
pub fn supported() -> bool {
    platform::supported()
}

/// The login session and display this process drives. A lease acquired here
/// belongs to exactly this identity; a handoff cannot move it to another.
pub fn identity(display: &str) -> Result<(String, String), LockError> {
    platform::identity(display)
}

/// Take the per-login desktop lock or report the live holder.
pub fn acquire(request: &LockRequest) -> Result<AcquireOutcome, LockError> {
    validate_scope(&request.scope)?;
    validate_identity(&request.identity)?;
    platform::acquire(request)
}

/// Release a lock from its owning thread. A record left `held` by a crash is
/// what the next acquire reports as abandoned.
pub fn release(lock: DesktopLock) -> ReleaseOutcome {
    platform::release(lock)
}

/// Rewrite the held record to a successor holder inside the same process.
///
/// The kernel claim does not move: the calling thread keeps it, so no other
/// process can acquire between the rewrite and the caller's next decision. The
/// lock-scoped epoch is unchanged because the lock itself did not change hands;
/// a bridge keeps its own handoff counter on top of it.
pub fn handoff(
    lock: &mut DesktopLock,
    identity: LockIdentity,
    lease_id: &str,
    wall_now_ms: u64,
    monotonic_ms: u64,
) -> Result<u64, LockError> {
    validate_identity(&identity)?;
    if lease_id.is_empty() || lease_id.len() > MAX_LEASE_BYTES {
        return Err(LockError::InvalidField { field: "leaseId" });
    }
    let record = HolderRecord {
        schema: RECORD_SCHEMA,
        state: RecordState::Held,
        pid: lock.record.pid,
        thread: lock.record.thread,
        generation: identity.generation,
        epoch: lock.record.epoch,
        wall_ms: wall_now_ms,
        monotonic_ms,
        boot_token: boot_token(wall_now_ms, monotonic_ms),
        session_id: identity.session_id,
        host_id: identity.host_id,
        broker_instance: identity.broker_instance,
        lease_id: lease_id.to_string(),
        login_session: lock.record.login_session.clone(),
        display: lock.record.display.clone(),
    };
    platform::rewrite(&lock.platform, &record)?;
    lock.record = record;
    Ok(lock.record.epoch)
}

/// Observe the lock without keeping it.
pub fn probe(scope: &str, display: &str) -> Result<ProbeOutcome, LockError> {
    validate_scope(scope)?;
    platform::probe(scope, display)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(state: RecordState, epoch: u64) -> HolderRecord {
        HolderRecord {
            schema: RECORD_SCHEMA,
            state,
            pid: 42,
            thread: 7,
            generation: 3,
            epoch,
            wall_ms: 1_700_000_000_000,
            monotonic_ms: 1_699_999_000_000,
            boot_token: 1_000_000,
            session_id: "s-abc".to_string(),
            host_id: "host".to_string(),
            broker_instance: "broker".to_string(),
            lease_id: "lease.1".to_string(),
            login_session: "3".to_string(),
            display: "wayland-0".to_string(),
        }
    }

    #[test]
    fn crc32_matches_the_reference_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn a_record_round_trips_with_every_field() {
        let original = record(RecordState::Held, 9);
        let decoded = HolderRecord::decode(&original.encode()).expect("decode");
        assert_eq!(decoded, original);
    }

    #[test]
    fn a_torn_record_is_refused() {
        let mut bytes = record(RecordState::Held, 9).encode();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xFF;
        assert!(HolderRecord::decode(&bytes).is_none());
    }

    #[test]
    fn a_truncated_or_oversized_record_is_refused() {
        let bytes = record(RecordState::Held, 9).encode();
        assert!(HolderRecord::decode(&bytes[..bytes.len() - 1]).is_none());
        assert!(HolderRecord::decode(&bytes[..10]).is_none());
        assert!(HolderRecord::decode(&vec![0u8; MAX_RECORD_BYTES + 1]).is_none());
    }

    #[test]
    fn an_over_bound_identity_is_rejected_not_truncated() {
        let identity = LockIdentity {
            session_id: "s".repeat(MAX_ID_BYTES + 1),
            host_id: "host".to_string(),
            broker_instance: "broker".to_string(),
            generation: 1,
        };
        assert_eq!(
            validate_identity(&identity),
            Err(LockError::InvalidField { field: "sessionId" })
        );
    }

    #[test]
    fn scope_names_are_bounded_and_printable() {
        assert!(validate_scope("desktop-lease").is_ok());
        assert!(validate_scope("").is_err());
        assert!(validate_scope("has space").is_err());
        assert!(validate_scope("has/slash").is_err());
        assert!(validate_scope(&"a".repeat(MAX_SCOPE_BYTES + 1)).is_err());
    }

    #[test]
    fn an_encoded_identity_is_truncated_on_a_char_boundary() {
        let mut original = record(RecordState::Held, 9);
        original.session_id = "é".repeat(MAX_ID_BYTES);
        let decoded = HolderRecord::decode(&original.encode()).expect("decode");
        assert!(decoded.session_id.len() <= MAX_ID_BYTES);
        assert!(decoded.session_id.chars().all(|ch| ch == 'é'));
    }

    #[test]
    fn boot_tokens_tolerate_drift_and_reject_another_boot() {
        assert_eq!(boot_token(10_000, 4_000), 6_000);
        assert!(same_boot(6_000, 6_001));
        assert!(same_boot(6_000, 6_000 + BOOT_TOKEN_TOLERANCE_MS));
        assert!(!same_boot(6_000, 6_000 + BOOT_TOKEN_TOLERANCE_MS + 1));
    }

    #[test]
    fn a_schema_one_record_from_an_older_addon_is_refused() {
        let mut bytes = record(RecordState::Held, 9).encode();
        bytes[2..4].copy_from_slice(&1u16.to_le_bytes());
        let body = bytes.len() - 4;
        let checksum = crc32(&bytes[..body]);
        bytes[body..].copy_from_slice(&checksum.to_le_bytes());
        assert!(HolderRecord::decode(&bytes).is_none());
    }

    #[test]
    fn an_unknown_state_byte_is_refused() {
        let mut bytes = record(RecordState::Held, 9).encode();
        bytes[4] = 9;
        let checksum = crc32(&bytes[..bytes.len() - 4]);
        let length = bytes.len();
        bytes[length - 4..].copy_from_slice(&checksum.to_le_bytes());
        assert!(HolderRecord::decode(&bytes).is_none());
    }
}
