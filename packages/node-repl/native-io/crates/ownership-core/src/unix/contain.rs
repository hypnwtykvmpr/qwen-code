// SPDX-License-Identifier: Apache-2.0

//! Containment for the Unix foundation, slice CONTAIN-1.
//!
//! Two channels, kept separate on purpose:
//!
//! - The **process group** is the mandatory baseline. Launch already creates a
//!   new group atomically with `POSIX_SPAWN_SETPGROUP`, so termination is
//!   `killpg` on that group and membership is a `getpgid` label check. Once the
//!   leader was reaped here, a signal-0 probe of the group that answers `ESRCH`
//!   proves the original group has no member left, which is exactly what the
//!   `process-group` scope claims (lifecycle 6.4). It proves nothing beyond the
//!   group: a descendant that called `setsid`/`setpgid` left it, and on macOS
//!   an orphan reparents to `launchd`. Every other answer stays `Uncertain`.
//! - A **cgroup v2 delegated subtree** is an optional proof provider. Discovery
//!   is a runtime probe of `/proc/self/cgroup`, a `cgroup2` mount, and a
//!   `mkdir`/`rmdir` inside the process's own delegated directory. Observation
//!   reads `cgroup.procs`, `cgroup.events` `populated`, and `cgroup.kill`
//!   (5.14+). Nothing outside that directory is ever written.
//!
//! Placement honesty: `posix_spawn` cannot place a child into a cgroup, so with
//! the current launcher nothing is placed atomically and every cgroup report is
//! `NotPlaced`. A cgroup proof is only produced for [`Placement::Atomic`], which
//! cannot exist until the clone3 mode (CONTAIN-2).
//!
//! No SIGCHLD handler is installed; no signal disposition is changed.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::unix::exit::ChildHandle;
use crate::unix::fd::last_errno;
use crate::{Certainty, JobEmptiness, Termination};

#[derive(Debug)]
pub enum ContainError {
    Invalid { message: String },
    Io { operation: &'static str, errno: i32 },
    Parse { what: &'static str },
}

impl std::fmt::Display for ContainError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ContainError::Invalid { message } => {
                write!(formatter, "invalid containment request: {message}")
            }
            ContainError::Io { operation, errno } => {
                write!(formatter, "{operation} failed with errno {errno}")
            }
            ContainError::Parse { what } => write!(formatter, "could not parse {what}"),
        }
    }
}

/// Which scope a cleanup decision applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupScope {
    ProcessGroup,
    Cgroup,
}

/// Whether the child was placed in the cgroup before it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// No atomic placement; cgroup facts are not attributable to the child.
    NotPlaced,
    /// The child was placed by the kernel before its first instruction.
    Atomic,
}

/// The worker-contract fields this slice can honestly fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContainmentReport {
    pub emptiness: JobEmptiness,
    pub termination: Termination,
    pub certainty: Certainty,
    pub scope: CleanupScope,
    pub placement: Placement,
}

/// Outcome of a cgroup kill request. A refusal never writes anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillAttempt {
    Requested,
    Refused { reason: &'static str },
}

/// The launcher is `posix_spawn`, which cannot place into a cgroup.
pub(crate) fn placement_for_posix_spawn() -> Placement {
    Placement::NotPlaced
}

fn io_error(operation: &'static str, error: io::Error) -> ContainError {
    ContainError::Io {
        operation,
        errno: error.raw_os_error().unwrap_or(0),
    }
}

/// Why an owned-group operation was refused without signalling anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupRefusal {
    NoLaunchGroup,
    LeaderSettled,
    OwnProcessGroup,
    InitGroup,
    LeaderMismatch,
    LeaderGone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupTermination {
    Requested,
    Refused(GroupRefusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupMembership {
    Member,
    NotMember,
    Refused(GroupRefusal),
}

/// The kernel calls a group operation needs, behind a trait so every refusal is
/// testable without signalling a real process.
trait GroupProbe {
    fn own_group(&self) -> libc::pid_t;
    fn leader_group(&self, leader: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError>;
    fn pid_group(&self, pid: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError>;
    fn signal_group(&self, pgid: libc::pid_t) -> Result<(), i32>;
}

/// Validates that the group really is the owned launch's SETPGROUP group and is
/// safe to signal. Refusals never reach the kernel.
fn checked_group<P: GroupProbe>(
    probe: &P,
    group: Option<libc::pid_t>,
    leader: libc::pid_t,
    leader_settled: bool,
) -> Result<Result<libc::pid_t, GroupRefusal>, ContainError> {
    let Some(pgid) = group else {
        return Ok(Err(GroupRefusal::NoLaunchGroup));
    };
    if pgid <= 0 || leader <= 0 || pgid != leader {
        return Ok(Err(GroupRefusal::NoLaunchGroup));
    }
    if leader_settled {
        return Ok(Err(GroupRefusal::LeaderSettled));
    }
    if pgid == probe.own_group() {
        return Ok(Err(GroupRefusal::OwnProcessGroup));
    }
    if pgid == 1 {
        return Ok(Err(GroupRefusal::InitGroup));
    }
    match probe.leader_group(leader)? {
        Some(found) if found == pgid => Ok(Ok(pgid)),
        Some(_) => Ok(Err(GroupRefusal::LeaderMismatch)),
        None => Ok(Err(GroupRefusal::LeaderGone)),
    }
}

fn plan_termination<P: GroupProbe>(
    probe: &P,
    group: Option<libc::pid_t>,
    leader: libc::pid_t,
    leader_settled: bool,
) -> Result<GroupTermination, ContainError> {
    let pgid = match checked_group(probe, group, leader, leader_settled)? {
        Ok(pgid) => pgid,
        Err(refusal) => return Ok(GroupTermination::Refused(refusal)),
    };
    match probe.signal_group(pgid) {
        Ok(()) => Ok(GroupTermination::Requested),
        Err(errno) if errno == libc::ESRCH => {
            Ok(GroupTermination::Refused(GroupRefusal::LeaderGone))
        }
        Err(errno) => Err(ContainError::Io {
            operation: "killpg",
            errno,
        }),
    }
}

fn plan_membership<P: GroupProbe>(
    probe: &P,
    group: Option<libc::pid_t>,
    leader: libc::pid_t,
    leader_settled: bool,
    pid: libc::pid_t,
) -> Result<GroupMembership, ContainError> {
    if pid <= 0 {
        return Err(ContainError::Invalid {
            message: format!("pid {pid} is not a positive id"),
        });
    }
    let pgid = match checked_group(probe, group, leader, leader_settled)? {
        Ok(pgid) => pgid,
        Err(refusal) => return Ok(GroupMembership::Refused(refusal)),
    };
    Ok(match probe.pid_group(pid)? {
        Some(found) if found == pgid => GroupMembership::Member,
        _ => GroupMembership::NotMember,
    })
}

struct RealGroupProbe;

impl GroupProbe for RealGroupProbe {
    fn own_group(&self) -> libc::pid_t {
        // SAFETY: getpgrp has no preconditions or memory effects.
        unsafe { libc::getpgrp() }
    }

    fn leader_group(&self, leader: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError> {
        group_of(leader)
    }

    fn pid_group(&self, pid: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError> {
        group_of(pid)
    }

    fn signal_group(&self, pgid: libc::pid_t) -> Result<(), i32> {
        // SAFETY: a validated positive group id owned by this launch.
        let rc = unsafe { libc::killpg(pgid, libc::SIGKILL) };
        if rc == 0 {
            Ok(())
        } else {
            Err(last_errno())
        }
    }
}

fn group_of(pid: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError> {
    // SAFETY: getpgid has no memory effects.
    let found = unsafe { libc::getpgid(pid) };
    if found >= 0 {
        return Ok(Some(found));
    }
    let errno = last_errno();
    if errno == libc::ESRCH {
        return Ok(None);
    }
    Err(ContainError::Io {
        operation: "getpgid",
        errno,
    })
}

/// Requests `SIGKILL` for the group created by this exact launch. The handle
/// owns the group; a raw pid or a caller-chosen group is never accepted.
pub fn request_group_termination(handle: &ChildHandle) -> Result<GroupTermination, ContainError> {
    let leader = handle.pid();
    let group = handle.group().map(|group| group.leader());
    plan_termination(&RealGroupProbe, group, leader, handle.leader_settled())
}

#[cfg(target_os = "linux")]
impl ChildHandle {
    /// Signals this launch's group after the leader was reaped here.
    pub fn request_reaped_group_termination(&self) -> Result<GroupTermination, ContainError> {
        use std::os::fd::AsRawFd;

        let Some(group) = self.group() else {
            return Ok(GroupTermination::Refused(GroupRefusal::NoLaunchGroup));
        };
        let pgid = group.leader();
        if pgid <= 0 || pgid != self.pid() {
            return Ok(GroupTermination::Refused(GroupRefusal::NoLaunchGroup));
        }
        if pgid == RealGroupProbe.own_group() {
            return Ok(GroupTermination::Refused(GroupRefusal::OwnProcessGroup));
        }
        if pgid == 1 {
            return Ok(GroupTermination::Refused(GroupRefusal::InitGroup));
        }
        let Some(pidfd) = self.locally_reaped_pidfd() else {
            return Ok(GroupTermination::Refused(GroupRefusal::LeaderSettled));
        };

        // Linux 6.9+ uses the original pidfd identity for the group lookup.
        // A recycled numeric PGID must never be used as a fallback here.
        const PIDFD_SIGNAL_PROCESS_GROUP: libc::c_uint = 1 << 2;
        // SAFETY: the descriptor is borrowed from this launch; null requests default siginfo.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                pidfd.as_raw_fd(),
                libc::SIGKILL,
                std::ptr::null::<libc::siginfo_t>(),
                PIDFD_SIGNAL_PROCESS_GROUP,
            )
        };
        if rc == 0 {
            return Ok(GroupTermination::Requested);
        }
        match last_errno() {
            libc::ESRCH => Ok(GroupTermination::Refused(GroupRefusal::LeaderGone)),
            errno => Err(ContainError::Io {
                operation: "pidfd_send_signal(PIDFD_SIGNAL_PROCESS_GROUP)",
                errno,
            }),
        }
    }
}

/// A `pgid` label check for a live pid, bounded to this launch's owned group.
pub(crate) fn group_contains(
    handle: &ChildHandle,
    pid: libc::pid_t,
) -> Result<GroupMembership, ContainError> {
    let leader = handle.pid();
    let group = handle.group().map(|group| group.leader());
    plan_membership(&RealGroupProbe, group, leader, handle.leader_settled(), pid)
}

/// Whether this launch's own process group still has a member.
///
/// Only a group the launch created qualifies, and only after its leader was
/// reaped here: until then the leader (or its zombie) is a member, and a leader
/// reaped elsewhere means live ownership is lost, so the historical id is never
/// probed. The probe is signal 0, so nothing is delivered. `ESRCH` is the only
/// answer that yields `Empty`; a live member, `EPERM` or a recycled id reads as
/// `Active`, and nothing can turn into a false `Empty`.
pub fn process_group_emptiness(handle: &ChildHandle) -> JobEmptiness {
    let group = handle.group().map(|group| group.leader());
    let reaped_elsewhere = handle.leader_settled() && !handle.is_reaped();
    emptiness_from(group, handle.is_reaped(), reaped_elsewhere, |pgid| {
        // SAFETY: signal 0 delivers nothing; the id is this launch's own group.
        if unsafe { libc::kill(-pgid, 0) } == 0 {
            Ok(())
        } else {
            Err(last_errno())
        }
    })
}

/// The decision table behind [`process_group_emptiness`].
fn emptiness_from(
    group: Option<libc::pid_t>,
    reaped_here: bool,
    reaped_elsewhere: bool,
    probe: impl FnOnce(libc::pid_t) -> Result<(), i32>,
) -> JobEmptiness {
    let Some(pgid) = group.filter(|pgid| *pgid > 1) else {
        return JobEmptiness::Unknown;
    };
    if reaped_elsewhere {
        return JobEmptiness::Unknown;
    }
    if !reaped_here {
        return JobEmptiness::Active;
    }
    match probe(pgid) {
        Err(errno) if errno == libc::ESRCH => JobEmptiness::Empty,
        Ok(()) => JobEmptiness::Active,
        Err(errno) if errno == libc::EPERM => JobEmptiness::Active,
        Err(_) => JobEmptiness::Unknown,
    }
}

/// The process-group report for an observed emptiness: only an observed empty
/// group is `Proved`, and only for the `process-group` scope.
pub fn observed_process_group_report(
    requested: bool,
    emptiness: JobEmptiness,
) -> ContainmentReport {
    ContainmentReport {
        emptiness,
        certainty: if emptiness == JobEmptiness::Empty {
            Certainty::Proved
        } else {
            Certainty::Uncertain
        },
        ..process_group_report(requested)
    }
}

/// The identity of an operation group recorded when it is spawned: the leader's
/// pid, which is also the group id, and the leader's start time. A survivor
/// signals the group only while the live leader still has both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupIdentity {
    pub leader: libc::pid_t,
    pub started: u64,
}

/// The group id and start time of a live process, or `None` when it cannot be
/// read (gone, or not this user's to inspect).
#[cfg(target_os = "linux")]
fn leader_facts(pid: libc::pid_t) -> Option<(libc::pid_t, u64)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name may hold spaces and parentheses; fields resume after the
    // last `)`: state, ppid, pgrp, ... starttime (the twentieth).
    let rest = stat.get(stat.rfind(')')? + 1..)?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let pgid = fields.get(2)?.parse().ok()?;
    let started = fields.get(19)?.parse().ok()?;
    Some((pgid, started))
}

#[cfg(target_os = "macos")]
fn leader_facts(pid: libc::pid_t) -> Option<(libc::pid_t, u64)> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: `info` is a writable proc_bsdinfo of exactly `size` bytes.
    let written = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if written != size {
        return None;
    }
    let started = uniq::started_micros(&info);
    Some((info.pbi_pgid as libc::pid_t, started))
}

/// darwin's private unique-identifier flavor, from xnu
/// `bsd/sys/proc_info_private.h`: not in the public header, so the number and
/// the layout are declared here. `p_uniqueid` is the process's own identity and
/// survives `setsid` and exec. `p_puniqueid` is the *live* parent's identity:
/// when the parent exits the kernel rewrites it to launchd's, so the parent link
/// only attributes a descendant while that parent still lives.
#[cfg(target_os = "macos")]
mod uniq {
    pub const PROC_PIDUNIQIDENTIFIERINFO: libc::c_int = 17;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub struct ProcUniqIdentifierInfo {
        pub p_uuid: [u8; 16],
        pub p_uniqueid: u64,
        pub p_puniqueid: u64,
        pub p_idversion: i32,
        pub reserved_a: u32,
        pub reserved_b: u64,
        pub reserved_c: u64,
    }

    /// The process's own and its parent's unique ids, or `None` when the flavor
    /// is unreadable: a short read is never an identity.
    pub fn read(pid: libc::pid_t) -> Option<(u64, u64)> {
        let mut info = ProcUniqIdentifierInfo::default();
        let size = std::mem::size_of::<ProcUniqIdentifierInfo>() as libc::c_int;
        // SAFETY: `info` is a writable struct of exactly `size` bytes.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                PROC_PIDUNIQIDENTIFIERINFO,
                0,
                (&mut info as *mut ProcUniqIdentifierInfo).cast(),
                size,
            )
        };
        if written != size {
            return None;
        }
        Some((info.p_uniqueid, info.p_puniqueid))
    }

    /// A process's start instant in wall-clock microseconds.
    pub fn started_micros(info: &libc::proc_bsdinfo) -> u64 {
        info.pbi_start_tvsec
            .saturating_mul(1_000_000)
            .saturating_add(info.pbi_start_tvusec)
    }

    /// Every live pid, in one bounded call.
    pub fn all_pids() -> Vec<libc::pid_t> {
        let mut capacity = 1_024usize;
        for _ in 0..3 {
            let bytes = capacity * std::mem::size_of::<libc::pid_t>();
            let mut buffer: Vec<libc::pid_t> = vec![0; capacity];
            // SAFETY: the buffer holds exactly `bytes` writable bytes.
            let count =
                unsafe { libc::proc_listallpids(buffer.as_mut_ptr().cast(), bytes as libc::c_int) };
            if count <= 0 {
                return Vec::new();
            }
            let count = count as usize;
            if count < capacity {
                buffer.truncate(count);
                buffer.retain(|pid| *pid > 0);
                return buffer;
            }
            capacity = count.saturating_add(256);
        }
        Vec::new()
    }
}

/// One process's unique id and its parent's, where the platform keeps them
/// across reparenting. `None` elsewhere or when unreadable.
pub fn process_unique_identity(pid: i64) -> Option<(u64, u64)> {
    #[cfg(target_os = "macos")]
    {
        let raw: libc::pid_t = pid.try_into().ok()?;
        uniq::read(raw)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = pid;
        None
    }
}

/// The process's own unique id where the platform keeps one. `None` elsewhere
/// or when unreadable.
pub fn process_own_unique(pid: i64) -> Option<u64> {
    process_unique_identity(pid).map(|(own, _)| own)
}

/// One descendant attributed to an operation outside its own group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnedDescendant {
    pub pid: i64,
    /// darwin's `p_uniqueid`: the identity that survives `setsid`, reparenting
    /// and pid reuse.
    pub unique_id: Option<u64>,
    /// The start-time token used where no unique id exists.
    pub started: u64,
}

impl OwnedDescendant {
    /// True while this exact process still holds the remembered identity.
    pub fn live(&self) -> bool {
        match self.unique_id {
            Some(unique) => process_own_unique(self.pid) == Some(unique),
            None => remembered_alive(self.pid, self.started),
        }
    }
}

/// Attribution for the descendants an operation created outside its group.
///
/// darwin keeps each process's own unique id across `setsid` and exec, so the
/// ledger seeds with the leader's own id and grows a set of owned ids while the
/// links still exist: a group sample or a fork notice names a child, and its
/// own id then outlives the parent. The parent link itself does
/// not: the kernel rewrites `p_puniqueid` to launchd's when the parent exits, so
/// a process is only adopted through its parent while that parent lives. Linux
/// has no such id, so its parent-chain walk only exists while the intermediate
/// does: a delegated cgroup is the Linux answer, and this walk is its fallback.
#[derive(Debug, Default, Clone)]
pub struct DescendantLedger {
    /// darwin: unique ids known to belong to the operation.
    seeds: Vec<u64>,
    /// Descendants attributed so far, kept across observations.
    known: Vec<OwnedDescendant>,
    /// The groups this ledger covers. A member still inside one of them is
    /// counted by that group's census, not as an escape.
    leaders: Vec<i64>,
}

impl DescendantLedger {
    pub fn new(leader: i64) -> Self {
        DescendantLedger::for_leaders(&[leader])
    }

    /// One ledger for every group leader of a graph. Each leader's own identity
    /// is seeded here, so it must be built while the leaders are alive.
    pub fn for_leaders(leaders: &[i64]) -> Self {
        let mut ledger = DescendantLedger {
            leaders: leaders.to_vec(),
            ..DescendantLedger::default()
        };
        for leader in leaders {
            if let Some((unique, _)) = process_unique_identity(*leader) {
                if !ledger.seeds.contains(&unique) {
                    ledger.seeds.push(unique);
                }
            }
        }
        ledger
    }

    /// One attribution pass over the platform process table. Cheap enough to
    /// repeat, and the result is remembered so a later answer can check it.
    pub fn observe(&mut self, leader: i64) -> Vec<OwnedDescendant> {
        self.observe_all(&[leader])
    }

    /// One attribution pass over every leader of a graph, then the live set.
    /// A process reachable from any leader is owned once, not once per leader.
    pub fn observe_all(&mut self, leaders: &[i64]) -> Vec<OwnedDescendant> {
        if !leaders.is_empty() && self.leaders.as_slice() != leaders {
            self.leaders = leaders.to_vec();
        }
        for leader in leaders {
            if let Some((unique, _)) = process_unique_identity(*leader) {
                if !self.seeds.contains(&unique) {
                    self.seeds.push(unique);
                }
            }
        }
        #[cfg(target_os = "macos")]
        self.observe_unique(leaders);
        #[cfg(not(target_os = "macos"))]
        for leader in leaders {
            self.observe_chain(*leader);
        }
        self.live()
    }

    /// Remembers every member of the covered groups, by its own unique id, with
    /// one libproc call per group. Cheap enough to run on every step, and it
    /// attributes a child while it is still inside its group.
    pub fn sample_groups(&mut self, leaders: &[i64]) -> usize {
        #[cfg(target_os = "macos")]
        {
            let before = self.known.len();
            for leader in leaders {
                for pid in group_pids(*leader) {
                    if i64::from(pid) == *leader {
                        continue;
                    }
                    self.remember_child(i64::from(pid));
                }
            }
            self.known.len() - before
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = leaders;
            0
        }
    }

    /// Remembers one child the kernel named at its fork, by pid and identity.
    /// The identity is the child's own unique id, which survives `setsid`,
    /// reparenting and exec, so nothing here depends on the parent link or on
    /// catching the child inside its group. False when the platform has no
    /// unique id or the child is already gone.
    pub fn remember_child(&mut self, pid: i64) -> bool {
        let Some((unique, _)) = process_unique_identity(pid) else {
            return false;
        };
        let before = self.known.len();
        self.remember(OwnedDescendant {
            pid,
            unique_id: Some(unique),
            started: 0,
        });
        self.known.len() != before
    }

    /// Diagnostics: one process's `(own, parent)` unique id as the identity pass
    /// reads it. Never used by an ownership decision.
    pub fn identity_of(&self, pid: i64) -> Option<(u64, u64)> {
        process_unique_identity(pid)
    }

    /// Diagnostics: the seeded identities and the remembered `(pid, identity)`
    /// pairs, so a failed adoption can say exactly what it had to work with.
    pub fn identity_state(&self) -> (Vec<u64>, Vec<(i64, Option<u64>)>) {
        (
            self.seeds.clone(),
            self.known
                .iter()
                .map(|entry| (entry.pid, entry.unique_id))
                .collect(),
        )
    }

    /// Every remembered descendant that is still the same live process and no
    /// longer sits in one of the covered groups: one still inside a group is
    /// that group's member, counted by its census rather than as an escape.
    pub fn live(&self) -> Vec<OwnedDescendant> {
        self.known
            .iter()
            .filter(|entry| entry.live() && !self.in_owned_group(entry.pid))
            .copied()
            .collect()
    }

    /// Diagnostics: the pids the live set names, so a stale count can name the
    /// entry that stayed live. Never used by an ownership decision.
    pub fn live_pids(&self) -> Vec<i64> {
        self.live().into_iter().map(|entry| entry.pid).collect()
    }

    /// True while `pid` still belongs to one of the groups this ledger covers.
    /// An unreadable or gone pid is not a member; `OwnedDescendant::live` has
    /// already ruled on whether it still exists.
    fn in_owned_group(&self, pid: i64) -> bool {
        let Ok(raw) = libc::pid_t::try_from(pid) else {
            return false;
        };
        // SAFETY: getpgid has no memory effects.
        let group = unsafe { libc::getpgid(raw) };
        if group < 0 {
            return false;
        }
        self.leaders
            .iter()
            .any(|leader| libc::pid_t::try_from(*leader).ok() == Some(group))
    }

    /// SIGKILL exactly the remembered descendants that still hold their
    /// identity. A reused pid or unique id belongs to a stranger.
    pub fn kill_live(&mut self) -> usize {
        let mut killed = 0;
        for entry in self.live() {
            if remembered_kill(entry.pid, entry.unique_id, entry.started) {
                killed += 1;
            }
        }
        killed
    }

    fn remember(&mut self, entry: OwnedDescendant) {
        let duplicate = self.known.iter().any(|known| {
            known.pid == entry.pid
                && known.unique_id == entry.unique_id
                && known.started == entry.started
        });
        if !duplicate {
            self.known.push(entry);
        }
    }

    #[cfg(target_os = "macos")]
    fn observe_unique(&mut self, leader_pids: &[i64]) {
        let leaders: Vec<libc::pid_t> = leader_pids
            .iter()
            .filter_map(|pid| libc::pid_t::try_from(*pid).ok())
            .collect();
        if leaders.is_empty() {
            return;
        }
        let leader = leaders[0];
        // A table failure must not disable the identity path: the group rows and
        // the zombie marks are extra facts, not the key the answer is built on.
        let table = process_table().unwrap_or_default();
        let mut ids: std::collections::HashMap<libc::pid_t, (u64, u64)> =
            std::collections::HashMap::new();
        for pid in uniq::all_pids() {
            if let Some(pair) = uniq::read(pid) {
                ids.insert(pid, pair);
            }
        }
        if ids.is_empty() {
            // The private flavor is unreadable: fall back to the chain walk.
            for leader in &leaders {
                self.observe_chain(i64::from(*leader));
            }
            return;
        }
        // Seeds: every leader and every member of their groups still here.
        for leader in &leaders {
            if let Some((unique, _)) = ids.get(leader).copied() {
                if !self.seeds.contains(&unique) {
                    self.seeds.push(unique);
                }
            }
        }
        let _ = leader;
        for (pid, _, pgid, _) in &table {
            if leaders.contains(pgid) {
                if let Some((unique, _)) = ids.get(pid).copied() {
                    if !self.seeds.contains(&unique) {
                        self.seeds.push(unique);
                    }
                    // A member that later leaves this group is only findable
                    // through the identity kept here, so remember it now.
                    self.remember(OwnedDescendant {
                        pid: i64::from(*pid),
                        unique_id: Some(unique),
                        started: 0,
                    });
                }
            }
        }
        // A remembered identity is a seed too: a chain keeps growing across
        // passes. Everything below is keyed on `p_uniqueid`, so the answer never
        // depends on a group id or a parent pid that the kernel may have moved.
        for entry in &self.known {
            if let Some(unique) = entry.unique_id {
                if !self.seeds.contains(&unique) {
                    self.seeds.push(unique);
                }
            }
        }
        let zombies: std::collections::HashSet<libc::pid_t> = table
            .iter()
            .filter(|(_, _, _, zombie)| *zombie)
            .map(|(pid, _, _, _)| *pid)
            .collect();
        // Fixpoint over every process the platform can identify: a process whose
        // parent's unique id is already owned is owned, whatever its group or
        // its current parent pid says.
        let mut changed = true;
        while changed {
            changed = false;
            for (pid, (unique, parent_unique)) in &ids {
                if zombies.contains(pid)
                    || self.seeds.contains(unique)
                    || !self.seeds.contains(parent_unique)
                {
                    continue;
                }
                self.seeds.push(*unique);
                self.remember(OwnedDescendant {
                    pid: i64::from(*pid),
                    unique_id: Some(*unique),
                    started: 0,
                });
                changed = true;
            }
        }
    }

    fn observe_chain(&mut self, leader: i64) {
        let Some(found) = detached_descendants(leader) else {
            return;
        };
        for (pid, started) in found {
            self.remember(OwnedDescendant {
                pid,
                unique_id: None,
                started,
            });
        }
    }
}

/// Signal one remembered process only while it still holds its identity.
fn remembered_kill(pid: i64, unique_id: Option<u64>, started: u64) -> bool {
    let Ok(raw) = libc::pid_t::try_from(pid) else {
        return false;
    };
    let matches = match unique_id {
        Some(unique) => process_own_unique(pid) == Some(unique),
        None => process_identity(raw) == Some(started),
    };
    if raw <= 1 || !matches {
        return false;
    }
    // SAFETY: the pid still holds the identity observed for this descendant.
    unsafe { libc::kill(raw, libc::SIGKILL) == 0 }
}

/// The identity of any live process: its start time, so a remembered pid is
/// only ever matched while the same process still holds it. `None` when the
/// pid is gone or unreadable, which is never proof of anything.
pub fn process_identity(pid: libc::pid_t) -> Option<u64> {
    if pid <= 1 {
        return None;
    }
    leader_facts(pid).map(|(_, started)| started)
}

/// The detached descendants of one group, with the identity that makes each
/// safe to remember and later signal: the parent chain only exists while the
/// member they descend from does, so this has to be sampled while it lives.
/// Pids cross the boundary as integers so the worker needs no platform types.
pub fn detached_descendants(leader: i64) -> Option<Vec<(i64, u64)>> {
    let leader: libc::pid_t = leader.try_into().ok()?;
    if leader <= 1 {
        return None;
    }
    let table = process_table()?;
    use std::collections::HashMap;
    let parents: HashMap<libc::pid_t, libc::pid_t> = table
        .iter()
        .map(|(pid, ppid, _, _)| (*pid, *ppid))
        .collect();
    let group: Vec<libc::pid_t> = table
        .iter()
        .filter(|(_, _, pgid, _)| *pgid == leader)
        .map(|(pid, _, _, _)| *pid)
        .collect();
    Some(
        detached_pids(&table, &group, &parents)
            .into_iter()
            .filter_map(|pid| process_identity(pid).map(|started| (i64::from(pid), started)))
            .collect(),
    )
}

/// Whether one remembered descendant is still the same live process. A pid
/// alone is not an identity, so a reused one reads as gone.
pub fn remembered_alive(pid: i64, started: u64) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    pid > 1 && process_identity(pid) == Some(started)
}

/// SIGKILL exactly one remembered descendant, only while its pid still holds
/// the process identity that was observed. A reused pid is a stranger and is
/// never signalled; false means nothing was sent.
pub fn kill_remembered(pid: i64, started: u64) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if pid <= 1 || process_identity(pid) != Some(started) {
        return false;
    }
    // SAFETY: the pid still holds the identity observed for this descendant.
    unsafe { libc::kill(pid, libc::SIGKILL) == 0 }
}

/// The identity of a live group leader: present only when it leads its own
/// group and its start time is readable.
pub fn group_identity(leader: libc::pid_t) -> Option<GroupIdentity> {
    match leader_facts(leader) {
        Some((pgid, started)) if leader > 1 && pgid == leader => {
            Some(GroupIdentity { leader, started })
        }
        _ => None,
    }
}

/// One bounded census of an owned process group, for the terminal record's
/// descendant facts.
///
/// POSIX has no Job to ask, so the numbers come from one read of the platform
/// process table: which processes still carry the group id, which of those are
/// zombies, and which live processes descend from a group member but no longer
/// carry the group id (a descendant that called `setsid`, for example).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupCensus {
    /// Processes whose pgid is this group.
    pub members: u32,
    /// Of those, the ones not in the zombie state.
    pub live: u32,
    /// Of those, the ones already exited and not yet reaped by their parent.
    pub zombies: u32,
    /// Live processes outside the group whose parent chain reaches a member.
    /// Named uncertain: the group cannot prove whether such a process escaped
    /// on purpose or is simply between two observations.
    pub detached_uncertain: u32,
}

const MAX_TABLE: usize = 8_192;
const MAX_CHAIN: usize = 16;

/// The decision logic behind [`group_census`], over one process table of
/// `(pid, ppid, pgid, zombie)` rows.
fn census_from(
    table: &[(libc::pid_t, libc::pid_t, libc::pid_t, bool)],
    leader: libc::pid_t,
) -> GroupCensus {
    use std::collections::HashMap;

    let mut census = GroupCensus::default();
    let mut parents: HashMap<libc::pid_t, libc::pid_t> = HashMap::with_capacity(table.len());
    let mut group: Vec<libc::pid_t> = Vec::new();
    for (pid, ppid, pgid, zombie) in table {
        parents.insert(*pid, *ppid);
        if *pgid == leader {
            census.members += 1;
            if *zombie {
                census.zombies += 1;
            } else {
                census.live += 1;
            }
            group.push(*pid);
        }
    }
    census.detached_uncertain = detached_pids(table, &group, &parents).len() as u32;
    census
}

/// The live processes outside the group whose parent chain reaches a member:
/// one that called `setsid` left live ownership of the group, so it is reported
/// as uncertain rather than claimed gone. The chain breaks once the member it
/// descends from is reaped, which is why a caller that needs to prove one of
/// these gone has to remember it while the chain still exists.
fn detached_pids(
    table: &[(libc::pid_t, libc::pid_t, libc::pid_t, bool)],
    group: &[libc::pid_t],
    parents: &std::collections::HashMap<libc::pid_t, libc::pid_t>,
) -> Vec<libc::pid_t> {
    let mut found = Vec::new();
    for (pid, _ppid, _pgid, zombie) in table {
        if *zombie || group.contains(pid) {
            continue;
        }
        let mut cursor = *pid;
        for _ in 0..MAX_CHAIN {
            let Some(parent) = parents.get(&cursor).copied() else {
                break;
            };
            if parent == cursor || parent <= 1 {
                break;
            }
            if group.contains(&parent) {
                found.push(*pid);
                break;
            }
            cursor = parent;
        }
    }
    found
}

/// The live pids in one process group, read with one libproc call. Empty when
/// the group is gone or the listing fails: an unreadable group is never a proof
/// that it was empty, and its callers only ever add identities.
#[cfg(target_os = "macos")]
fn group_pids(leader: i64) -> Vec<libc::pid_t> {
    let Ok(leader) = libc::pid_t::try_from(leader) else {
        return Vec::new();
    };
    if leader <= 1 {
        return Vec::new();
    }
    let mut capacity = 16usize;
    for _ in 0..3 {
        let bytes = capacity * std::mem::size_of::<libc::pid_t>();
        let mut buffer: Vec<libc::pid_t> = vec![0; capacity];
        // SAFETY: the buffer holds exactly `bytes` writable bytes.
        let count = unsafe {
            libc::proc_listpgrppids(leader, buffer.as_mut_ptr().cast(), bytes as libc::c_int)
        };
        if count <= 0 {
            return Vec::new();
        }
        let count = count as usize;
        if count < capacity {
            buffer.truncate(count);
            buffer.retain(|pid| *pid > 1);
            return buffer;
        }
        capacity = count.saturating_add(8);
    }
    Vec::new()
}

#[cfg(target_os = "linux")]
fn process_table() -> Option<Vec<(libc::pid_t, libc::pid_t, libc::pid_t, bool)>> {
    let entries = fs::read_dir("/proc").ok()?;
    let mut table = Vec::with_capacity(256);
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<libc::pid_t>() else {
            continue;
        };
        let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // Fields resume after the last `)`: state, ppid, pgrp.
        let Some(rest) = stat.get(stat.rfind(')')? + 1..) else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let Some(state) = fields.first() else {
            continue;
        };
        let (Some(ppid), Some(pgid)) = (
            fields.get(1).and_then(|value| value.parse().ok()),
            fields.get(2).and_then(|value| value.parse().ok()),
        ) else {
            continue;
        };
        table.push((pid, ppid, pgid, state.starts_with('Z')));
        if table.len() >= MAX_TABLE {
            break;
        }
    }
    Some(table)
}

#[cfg(target_os = "macos")]
fn process_table() -> Option<Vec<(libc::pid_t, libc::pid_t, libc::pid_t, bool)>> {
    // The short BSD info carries ppid, pgid and the process state, so one pid
    // listing plus one call per pid builds the table in this process instead of
    // forking `ps`. A pid that vanished between the two calls is skipped: only
    // an unreadable listing makes the whole table unavailable.
    let pids = uniq::all_pids();
    if pids.is_empty() {
        return None;
    }
    let size = std::mem::size_of::<libc::proc_bsdshortinfo>() as libc::c_int;
    let mut table = Vec::with_capacity(pids.len());
    for pid in pids {
        let mut info: libc::proc_bsdshortinfo = unsafe { std::mem::zeroed() };
        // SAFETY: `info` is a writable struct of exactly `size` bytes.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDT_SHORTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdshortinfo).cast(),
                size,
            )
        };
        if written != size {
            continue;
        }
        table.push((
            info.pbsi_pid as libc::pid_t,
            info.pbsi_ppid as libc::pid_t,
            info.pbsi_pgid as libc::pid_t,
            info.pbsi_status == libc::SZOMB,
        ));
        if table.len() >= MAX_TABLE {
            break;
        }
    }
    if table.is_empty() {
        return None;
    }
    Some(table)
}

/// One census of `leader`'s group, or `None` when the process table cannot be
/// read. Never invents a count: an unreadable table is unavailable, not zero.
pub fn group_census(leader: libc::pid_t) -> Option<GroupCensus> {
    if leader <= 1 {
        return None;
    }
    let table = process_table()?;
    Some(census_from(&table, leader))
}

#[cfg(test)]
mod census_tests {
    use super::{
        census_from, detached_pids, group_census, kill_remembered, process_identity,
        remembered_alive, DescendantLedger, GroupCensus, OwnedDescendant,
    };
    #[cfg(target_os = "macos")]
    use super::{process_own_unique, process_unique_identity};

    #[test]
    fn counts_members_live_and_zombies_in_one_pass() {
        let table = [
            (100, 1, 100, false),
            (101, 100, 100, false),
            (102, 101, 100, true),
            (200, 1, 200, false),
        ];
        let census = census_from(&table, 100);
        assert_eq!(census.members, 3);
        assert_eq!(census.live, 2);
        assert_eq!(census.zombies, 1);
        assert_eq!(census.detached_uncertain, 0);
    }

    #[test]
    fn counts_a_descendant_that_left_the_group_as_uncertain() {
        let table = [
            (100, 1, 100, false),
            (101, 100, 100, false),
            // Moved to its own group but still rooted in ours.
            (102, 101, 555, false),
            // A stranger with no chain into the group is not counted.
            (300, 1, 300, false),
        ];
        let census = census_from(&table, 100);
        assert_eq!(census.live, 2);
        assert_eq!(census.detached_uncertain, 1);
    }

    #[test]
    fn an_empty_or_unrelated_table_is_zero() {
        assert_eq!(census_from(&[], 100), GroupCensus::default());
        let table = [(300, 1, 300, false), (301, 300, 300, true)];
        assert_eq!(census_from(&table, 100), GroupCensus::default());
    }

    #[test]
    fn the_process_table_reads_the_calling_group() {
        // The one case that reads the platform table rather than a fixture.
        // SAFETY: getpgrp has no memory effects.
        let leader = unsafe { libc::getpgrp() };
        let census = group_census(leader).expect("the process table reads");
        assert!(census.members >= 1, "the calling process is a member");
        assert!(census.live >= 1, "the calling process is live");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_childs_parent_unique_id_names_the_caller() {
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("0.2")
            .spawn()
            .expect("spawn a child");
        let me = i64::from(std::process::id());
        let mine = process_own_unique(me).expect("the caller's unique id");
        let (theirs, parent) =
            process_unique_identity(i64::from(child.id())).expect("the child's unique id");
        assert_ne!(theirs, mine, "the child has its own identity");
        assert_eq!(parent, mine, "the child's parent unique id is the caller's");
        let _ = child.wait();
    }

    #[test]
    fn the_remembered_pids_are_the_ones_that_left_the_group() {
        use std::collections::HashMap;
        let table = [
            (100, 1, 100, false),
            (101, 100, 100, false),
            // Escaped: its own group, still rooted in ours.
            (102, 101, 555, false),
            // A zombie behind the same parent is not a live escape.
            (103, 101, 556, true),
            (300, 1, 300, false),
        ];
        let parents: HashMap<_, _> = table
            .iter()
            .map(|(pid, ppid, _, _)| (*pid, *ppid))
            .collect();
        let group = [100, 101];
        assert_eq!(detached_pids(&table, &group, &parents), vec![102]);
        assert_eq!(census_from(&table, 100).detached_uncertain, 1);
    }

    #[test]
    fn a_remembered_pid_only_matches_its_own_identity() {
        let me = i64::from(std::process::id());
        // A live pid with a token that was never observed is not it.
        assert!(!remembered_alive(me, 0));
        assert!(!remembered_alive(0, 0));
        assert!(!remembered_alive(-5, 0));
        // Nothing is ever signalled without an identity match.
        assert!(!kill_remembered(1, 0));
        assert!(!kill_remembered(me, 0));
    }

    #[test]
    fn a_remembered_descendant_matches_only_its_own_identity() {
        let me = i64::from(std::process::id());
        let started = process_identity(me as libc::pid_t).expect("own start token");
        let mine = OwnedDescendant {
            pid: me,
            unique_id: None,
            started,
        };
        assert!(mine.live());
        // Same pid, different process: never live, and never signalled.
        let stranger = OwnedDescendant {
            pid: me,
            unique_id: None,
            started: started ^ 1,
        };
        assert!(!stranger.live());
        let mut ledger = DescendantLedger::default();
        ledger.known.push(stranger);
        assert_eq!(ledger.kill_live(), 0);
    }

    #[test]
    fn a_cycle_cannot_loop_the_chain_walk() {
        let table = [
            (100, 1, 100, false),
            (400, 401, 400, false),
            (401, 400, 401, false),
        ];
        // Detached walk from 400 reaches 401 and back, bounded by MAX_CHAIN.
        let census = census_from(&table, 100);
        assert_eq!(census.detached_uncertain, 0);
    }
}

/// What a survivor established about one recorded group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedGroup {
    /// The group has no member left.
    Empty,
    /// The recorded group was terminated but still had a member at the bound.
    Active,
    /// The group id is in use but no longer provably the recorded group, so it
    /// was never signalled.
    Unverified,
}

fn group_absent(pgid: libc::pid_t) -> bool {
    // SAFETY: signal 0 delivers nothing.
    unsafe { libc::kill(-pgid, 0) != 0 && last_errno() == libc::ESRCH }
}

/// Survivor-side cleanup of one recorded group after its worker died. The group
/// is signalled only when its live leader still matches the recorded identity,
/// so a recycled group id is never signalled; emptiness is then awaited up to
/// `deadline`. Only an observed `ESRCH` is `Empty`.
pub fn end_recorded_group(identity: GroupIdentity, deadline: u64) -> RecordedGroup {
    let decision = decide_recorded_group(
        identity,
        leader_facts(identity.leader),
        group_absent(identity.leader),
    );
    match decision {
        RecordedDecision::Terminate => {
            // SAFETY: the live leader still has the recorded pid, group and start
            // time, so this is the recorded group.
            unsafe {
                libc::kill(-identity.leader, libc::SIGKILL);
            }
        }
        RecordedDecision::Settled(outcome) => return outcome,
    }
    loop {
        if group_absent(identity.leader) {
            return RecordedGroup::Empty;
        }
        if crate::unix::time::monotonic_millis().map_or(true, |now| now >= deadline) {
            return RecordedGroup::Active;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Adopts the inherited write end of a group ledger. It is made close-on-exec
/// so no operation inherits it: the survivor reads the ledger until the worker
/// is gone, and an inherited copy would keep it open past that. Returns `None`
/// for a descriptor that is not open.
pub fn adopt_group_ledger(fd: libc::c_int) -> Option<fs::File> {
    use std::os::fd::FromRawFd;
    if fd < 0 {
        return None;
    }
    // SAFETY: fcntl on a descriptor number reads or sets only its flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
        return None;
    }
    // SAFETY: the descriptor is open and the caller adopts it exactly once.
    Some(unsafe { fs::File::from_raw_fd(fd) })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedDecision {
    Terminate,
    Settled(RecordedGroup),
}

/// The decision table behind [`end_recorded_group`].
fn decide_recorded_group(
    identity: GroupIdentity,
    leader: Option<(libc::pid_t, u64)>,
    absent: bool,
) -> RecordedDecision {
    if identity.leader <= 1 {
        return RecordedDecision::Settled(RecordedGroup::Unverified);
    }
    match leader {
        Some((pgid, started)) if pgid == identity.leader && started == identity.started => {
            RecordedDecision::Terminate
        }
        _ if absent => RecordedDecision::Settled(RecordedGroup::Empty),
        _ => RecordedDecision::Settled(RecordedGroup::Unverified),
    }
}

/// The process-group report when nothing was observed: emptiness unknown and
/// certainty `Uncertain`.
pub fn process_group_report(requested: bool) -> ContainmentReport {
    ContainmentReport {
        emptiness: JobEmptiness::Unknown,
        termination: if requested {
            Termination::Requested
        } else {
            Termination::NotRequested
        },
        certainty: Certainty::Uncertain,
        scope: CleanupScope::ProcessGroup,
        placement: Placement::NotPlaced,
    }
}

/// The report for a cgroup observation. Only `Atomic` placement may carry cgroup
/// facts; anything else degrades to the process-group report untouched.
pub fn cgroup_report(
    placement: Placement,
    emptiness: JobEmptiness,
    termination: Termination,
) -> ContainmentReport {
    if placement == Placement::NotPlaced {
        return process_group_report(termination == Termination::Requested);
    }
    let certainty = if emptiness == JobEmptiness::Empty {
        Certainty::Proved
    } else {
        Certainty::Uncertain
    };
    ContainmentReport {
        emptiness,
        termination,
        certainty,
        scope: CleanupScope::Cgroup,
        placement,
    }
}

/// A discovered, writable cgroup v2 delegated directory.
#[derive(Debug)]
pub struct CgroupScope {
    dir: PathBuf,
    relative: String,
    /// True only for a directory this process created inside the delegated tree.
    created: bool,
}

impl CgroupScope {
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// `cgroup.events` `populated`: recursive over the subtree.
    pub fn emptiness(&self) -> Result<JobEmptiness, ContainError> {
        let contents = fs::read_to_string(self.dir.join("cgroup.events"))
            .map_err(|error| io_error("read cgroup.events", error))?;
        let populated = parse_populated(&contents).ok_or(ContainError::Parse {
            what: "cgroup.events",
        })?;
        Ok(if populated {
            JobEmptiness::Active
        } else {
            JobEmptiness::Empty
        })
    }

    /// Pids in this cgroup only (`cgroup.procs` is not recursive).
    pub fn procs(&self) -> Result<Vec<libc::pid_t>, ContainError> {
        let contents = fs::read_to_string(self.dir.join("cgroup.procs"))
            .map_err(|error| io_error("read cgroup.procs", error))?;
        Ok(parse_pids(&contents))
    }

    /// Union of `cgroup.procs` over the subtree, bounded in depth.
    pub fn members(&self) -> Result<Vec<libc::pid_t>, ContainError> {
        let mut members = Vec::new();
        collect_members(&self.dir, 0, &mut members)?;
        members.sort_unstable();
        members.dedup();
        Ok(members)
    }

    /// Exact membership of a pid in this cgroup subtree, at the read instant.
    pub fn contains(&self, pid: libc::pid_t) -> Result<bool, ContainError> {
        if pid <= 0 {
            return Err(ContainError::Invalid {
                message: format!("pid {pid} is not a positive id"),
            });
        }
        let path = format!("/proc/{pid}/cgroup");
        let contents = match fs::read_to_string(&path) {
            Ok(contents) => contents,
            Err(error) if error.raw_os_error() == Some(libc::ENOENT) => return Ok(false),
            Err(error) => return Err(io_error("read /proc/<pid>/cgroup", error)),
        };
        let Some(found) = parse_own_cgroup_path(&contents) else {
            return Ok(false);
        };
        let prefix = self.relative.trim_end_matches('/');
        Ok(found == prefix || found.starts_with(&format!("{prefix}/")))
    }

    /// Creates a child cgroup owned by this process. Only such a child may be
    /// killed; the delegated directory itself and its ancestors never are.
    pub fn create_child(&self) -> Result<CgroupScope, ContainError> {
        if self.created {
            return Err(ContainError::Invalid {
                message: "scope is already a created child".to_string(),
            });
        }
        let name = format!("node-repl-owned-{}", probe_suffix());
        let dir = self.dir.join(&name);
        fs::create_dir(&dir).map_err(|error| io_error("create child cgroup", error))?;
        Ok(CgroupScope {
            dir,
            relative: format!("{}/{name}", self.relative.trim_end_matches('/')),
            created: true,
        })
    }

    /// Removes a child cgroup this process created.
    pub fn remove(&self) -> Result<(), ContainError> {
        if !self.created {
            return Err(ContainError::Invalid {
                message: "scope was not created by this process".to_string(),
            });
        }
        fs::remove_dir(&self.dir).map_err(|error| io_error("remove child cgroup", error))
    }

    /// `cgroup.kill` (kernel 5.14+). Only a child this process created may be
    /// killed: the delegated directory or an ancestor would include the worker.
    pub fn kill(&self) -> Result<KillAttempt, ContainError> {
        if !self.created {
            return Ok(KillAttempt::Refused {
                reason: "scope was not created by this process",
            });
        }
        match fs::write(self.dir.join("cgroup.kill"), "1") {
            Ok(()) => Ok(KillAttempt::Requested),
            Err(error) if error.raw_os_error() == Some(libc::ENOENT) => Ok(KillAttempt::Refused {
                reason: "cgroup.kill requires kernel 5.14",
            }),
            Err(error) => Err(io_error("write cgroup.kill", error)),
        }
    }
}

fn collect_members(
    dir: &Path,
    depth: usize,
    members: &mut Vec<libc::pid_t>,
) -> Result<(), ContainError> {
    const MAX_DEPTH: usize = 16;
    if depth > MAX_DEPTH {
        return Ok(());
    }
    let contents = match fs::read_to_string(dir.join("cgroup.procs")) {
        Ok(contents) => contents,
        Err(error) if error.raw_os_error() == Some(libc::ENOENT) => return Ok(()),
        Err(error) => return Err(io_error("read cgroup.procs", error)),
    };
    members.extend(parse_pids(&contents));
    let Ok(entries) = fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_members(&path, depth + 1, members)?;
        }
    }
    Ok(())
}

/// Probes for a writable delegated cgroup v2 directory. Returns `Ok(None)` when
/// any prerequisite is absent; never writes outside the process's own cgroup
/// directory, and its only write is a temporary child directory that it removes.
pub fn discover_scope() -> Result<Option<CgroupScope>, ContainError> {
    let own_contents = match fs::read_to_string("/proc/self/cgroup") {
        Ok(contents) => contents,
        Err(error) if error.raw_os_error() == Some(libc::ENOENT) => return Ok(None),
        Err(error) => return Err(io_error("read /proc/self/cgroup", error)),
    };
    let Some(relative) = parse_own_cgroup_path(&own_contents) else {
        return Ok(None);
    };

    let mount_contents = match fs::read_to_string("/proc/self/mountinfo") {
        Ok(contents) => contents,
        Err(error) if error.raw_os_error() == Some(libc::ENOENT) => return Ok(None),
        Err(error) => return Err(io_error("read /proc/self/mountinfo", error)),
    };
    let Some(mount) = parse_cgroup2_mount(&mount_contents) else {
        return Ok(None);
    };

    let Some(dir) = compose_scope(Path::new(mount), relative) else {
        return Ok(None);
    };
    let probe = dir.join(format!("node-repl-probe-{}", probe_suffix()));
    match fs::create_dir(&probe) {
        Ok(()) => {
            let _ = fs::remove_dir(&probe);
            Ok(Some(CgroupScope {
                dir,
                relative: relative.to_string(),
                created: false,
            }))
        }
        // Any failure means the subtree is not delegated to us.
        Err(_) => Ok(None),
    }
}

fn probe_suffix() -> u64 {
    // SAFETY: getpid has no preconditions.
    let pid = unsafe { libc::getpid() } as u64;
    pid.saturating_mul(1_000_000)
        .saturating_add(monotonic_nanos_fragment())
}

fn monotonic_nanos_fragment() -> u64 {
    crate::unix::time::monotonic_millis().unwrap_or(0) % 1_000_000
}

fn parse_own_cgroup_path(contents: &str) -> Option<&str> {
    for line in contents.lines() {
        let mut fields = line.split(':');
        let hierarchy = fields.next()?;
        let controllers = fields.next()?;
        let path = fields.next()?;
        if hierarchy == "0" && controllers.is_empty() && path.starts_with('/') {
            return Some(path);
        }
    }
    None
}

fn parse_cgroup2_mount(contents: &str) -> Option<&str> {
    for line in contents.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        if fields.len() < 7 {
            continue;
        }
        let mount_point = fields[4];
        if let Some(index) = fields.iter().position(|field| *field == "-") {
            if fields.get(index + 1) == Some(&"cgroup2") {
                return Some(mount_point);
            }
        }
    }
    None
}

fn parse_populated(contents: &str) -> Option<bool> {
    for line in contents.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() != Some("populated") {
            continue;
        }
        return match fields.next() {
            Some("0") => Some(false),
            Some("1") => Some(true),
            _ => None,
        };
    }
    None
}

fn parse_pids(contents: &str) -> Vec<libc::pid_t> {
    contents
        .lines()
        .filter_map(|line| line.trim().parse::<libc::pid_t>().ok())
        .filter(|pid| *pid > 0)
        .collect()
}

fn compose_scope(mount: &Path, relative: &str) -> Option<PathBuf> {
    if !relative.starts_with('/') {
        return None;
    }
    let trimmed = relative.trim_start_matches('/');
    if trimmed.split('/').any(|component| component == "..") {
        return None;
    }
    let composed = mount.join(trimmed);
    if composed.starts_with(mount) {
        Some(composed)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn group_emptiness_is_proved_only_by_esrch_after_a_reap_here() {
        let never = |_: libc::pid_t| -> Result<(), i32> { panic!("must not probe") };
        assert_eq!(
            emptiness_from(None, true, false, never),
            JobEmptiness::Unknown
        );
        assert_eq!(
            emptiness_from(Some(1), true, false, never),
            JobEmptiness::Unknown
        );
        assert_eq!(
            emptiness_from(Some(42), false, true, never),
            JobEmptiness::Unknown
        );
        assert_eq!(
            emptiness_from(Some(42), false, false, never),
            JobEmptiness::Active
        );
        let answer = |result: Result<(), i32>| {
            move |pgid: libc::pid_t| {
                assert_eq!(pgid, 42);
                result
            }
        };
        assert_eq!(
            emptiness_from(Some(42), true, false, answer(Err(libc::ESRCH))),
            JobEmptiness::Empty
        );
        assert_eq!(
            emptiness_from(Some(42), true, false, answer(Ok(()))),
            JobEmptiness::Active
        );
        assert_eq!(
            emptiness_from(Some(42), true, false, answer(Err(libc::EPERM))),
            JobEmptiness::Active
        );
        assert_eq!(
            emptiness_from(Some(42), true, false, answer(Err(libc::EINVAL))),
            JobEmptiness::Unknown
        );
    }

    #[test]
    fn a_recorded_group_is_signalled_only_while_its_identity_matches() {
        let id = GroupIdentity {
            leader: 42,
            started: 7,
        };
        assert_eq!(
            decide_recorded_group(id, Some((42, 7)), false),
            RecordedDecision::Terminate
        );
        // A recycled pid (other start time) or a leader that left its group is
        // never signalled; only an absent group is empty.
        for leader in [Some((42, 8)), Some((41, 7)), None] {
            assert_eq!(
                decide_recorded_group(id, leader, false),
                RecordedDecision::Settled(RecordedGroup::Unverified)
            );
            assert_eq!(
                decide_recorded_group(id, leader, true),
                RecordedDecision::Settled(RecordedGroup::Empty)
            );
        }
        let init = GroupIdentity {
            leader: 1,
            started: 7,
        };
        assert_eq!(
            decide_recorded_group(init, Some((1, 7)), false),
            RecordedDecision::Settled(RecordedGroup::Unverified)
        );
    }

    #[test]
    fn only_an_observed_empty_group_is_proved() {
        let proved = observed_process_group_report(false, JobEmptiness::Empty);
        assert_eq!(proved.certainty, Certainty::Proved);
        assert_eq!(proved.scope, CleanupScope::ProcessGroup);
        assert_eq!(proved.placement, Placement::NotPlaced);
        for emptiness in [JobEmptiness::Active, JobEmptiness::Unknown] {
            let report = observed_process_group_report(true, emptiness);
            assert_eq!(report.certainty, Certainty::Uncertain);
            assert_eq!(report.emptiness, emptiness);
            assert_eq!(report.termination, Termination::Requested);
        }
    }

    fn scope(dir: &str, relative: &str, created: bool) -> CgroupScope {
        CgroupScope {
            dir: PathBuf::from(dir),
            relative: relative.to_string(),
            created,
        }
    }

    struct ScriptProbe {
        own: libc::pid_t,
        leader: Option<libc::pid_t>,
        groups: Vec<(libc::pid_t, libc::pid_t)>,
        signals: Cell<usize>,
    }

    impl ScriptProbe {
        fn new(own: libc::pid_t, leader: Option<libc::pid_t>) -> Self {
            Self {
                own,
                leader,
                groups: Vec::new(),
                signals: Cell::new(0),
            }
        }
    }

    impl GroupProbe for ScriptProbe {
        fn own_group(&self) -> libc::pid_t {
            self.own
        }

        fn leader_group(&self, _leader: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError> {
            Ok(self.leader)
        }

        fn pid_group(&self, pid: libc::pid_t) -> Result<Option<libc::pid_t>, ContainError> {
            Ok(self
                .groups
                .iter()
                .find(|(known, _)| *known == pid)
                .map(|(_, group)| *group))
        }

        fn signal_group(&self, _pgid: libc::pid_t) -> Result<(), i32> {
            self.signals.set(self.signals.get() + 1);
            Ok(())
        }
    }

    fn terminate(
        probe: &ScriptProbe,
        group: Option<libc::pid_t>,
        leader: libc::pid_t,
        settled: bool,
    ) -> GroupTermination {
        plan_termination(probe, group, leader, settled).expect("plan")
    }

    #[test]
    fn own_cgroup_path_reads_the_unified_line() {
        let contents = "12:memory:/legacy\n0::/user.slice/app\n";
        assert_eq!(parse_own_cgroup_path(contents), Some("/user.slice/app"));
        assert_eq!(parse_own_cgroup_path("2:cpu:/x\n"), None);
        assert_eq!(parse_own_cgroup_path(""), None);
    }

    #[test]
    fn cgroup2_mount_is_found_by_its_filesystem_type() {
        let contents = "36 25 0:32 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw\n\
                        99 25 0:5 / /proc rw - proc proc rw\n";
        assert_eq!(parse_cgroup2_mount(contents), Some("/sys/fs/cgroup"));
        assert_eq!(
            parse_cgroup2_mount("99 25 0:5 / /proc rw - proc proc rw\n"),
            None
        );
        assert_eq!(parse_cgroup2_mount("short line\n"), None);
    }

    #[test]
    fn populated_is_parsed_for_both_values() {
        assert_eq!(parse_populated("populated 0\nfrozen 0\n"), Some(false));
        assert_eq!(parse_populated("populated 1\nfrozen 0\n"), Some(true));
        assert_eq!(parse_populated("populated maybe\n"), None);
        assert_eq!(parse_populated("frozen 0\n"), None);
    }

    #[test]
    fn pids_ignore_garbage_and_non_positive_values() {
        assert_eq!(parse_pids("100\n200\nnot-a-pid\n-5\n"), vec![100, 200]);
        assert!(parse_pids("").is_empty());
    }

    #[test]
    fn scope_composition_stays_inside_the_mount() {
        assert_eq!(
            compose_scope(Path::new("/sys/fs/cgroup"), "/a/b"),
            Some(PathBuf::from("/sys/fs/cgroup/a/b"))
        );
        assert_eq!(compose_scope(Path::new("/sys/fs/cgroup"), "a/b"), None);
        assert_eq!(compose_scope(Path::new("/sys/fs/cgroup"), "/a/../b"), None);
    }

    #[test]
    fn a_handle_without_a_launch_group_is_refused() {
        let probe = ScriptProbe::new(100, Some(200));
        assert_eq!(
            terminate(&probe, None, 200, false),
            GroupTermination::Refused(GroupRefusal::NoLaunchGroup)
        );
        assert_eq!(probe.signals.get(), 0);
    }

    #[test]
    fn the_workers_own_group_is_refused() {
        let probe = ScriptProbe::new(100, Some(100));
        assert_eq!(
            terminate(&probe, Some(100), 100, false),
            GroupTermination::Refused(GroupRefusal::OwnProcessGroup)
        );
        assert_eq!(probe.signals.get(), 0, "nothing may be signalled");
    }

    #[test]
    fn group_one_is_refused() {
        let probe = ScriptProbe::new(100, Some(1));
        assert_eq!(
            terminate(&probe, Some(1), 1, false),
            GroupTermination::Refused(GroupRefusal::InitGroup)
        );
        assert_eq!(probe.signals.get(), 0);
    }

    #[test]
    fn a_settled_leader_is_refused() {
        let probe = ScriptProbe::new(100, Some(200));
        assert_eq!(
            terminate(&probe, Some(200), 200, true),
            GroupTermination::Refused(GroupRefusal::LeaderSettled)
        );
        assert_eq!(probe.signals.get(), 0);
    }

    #[test]
    fn a_pgid_mismatch_is_refused() {
        let probe = ScriptProbe::new(100, Some(300));
        assert_eq!(
            terminate(&probe, Some(200), 200, false),
            GroupTermination::Refused(GroupRefusal::LeaderMismatch)
        );
        assert_eq!(probe.signals.get(), 0);
    }

    #[test]
    fn a_gone_leader_is_refused() {
        let probe = ScriptProbe::new(100, None);
        assert_eq!(
            terminate(&probe, Some(200), 200, false),
            GroupTermination::Refused(GroupRefusal::LeaderGone)
        );
        assert_eq!(probe.signals.get(), 0);
    }

    #[test]
    fn an_owned_live_group_is_requested_once() {
        let probe = ScriptProbe::new(100, Some(200));
        assert_eq!(
            terminate(&probe, Some(200), 200, false),
            GroupTermination::Requested
        );
        assert_eq!(probe.signals.get(), 1);
    }

    #[test]
    fn membership_is_bounded_to_the_owned_group() {
        let mut probe = ScriptProbe::new(100, Some(200));
        probe.groups = vec![(200, 200), (999, 777)];
        assert_eq!(
            plan_membership(&probe, Some(200), 200, false, 200).expect("membership"),
            GroupMembership::Member
        );
        assert_eq!(
            plan_membership(&probe, Some(200), 200, false, 999).expect("membership"),
            GroupMembership::NotMember
        );
        assert_eq!(
            plan_membership(&probe, None, 200, false, 200).expect("membership"),
            GroupMembership::Refused(GroupRefusal::NoLaunchGroup)
        );
    }

    #[test]
    fn not_placed_declines_every_cgroup_claim() {
        let report = cgroup_report(
            Placement::NotPlaced,
            JobEmptiness::Empty,
            Termination::Requested,
        );
        assert_eq!(report.scope, CleanupScope::ProcessGroup);
        assert_eq!(report.placement, Placement::NotPlaced);
        assert_eq!(report.emptiness, JobEmptiness::Unknown);
        assert_eq!(report.certainty, Certainty::Uncertain);
        assert_eq!(report.termination, Termination::Requested);
    }

    #[test]
    fn atomic_empty_is_proved_and_atomic_active_stays_uncertain() {
        let empty = cgroup_report(
            Placement::Atomic,
            JobEmptiness::Empty,
            Termination::Requested,
        );
        assert_eq!(empty.scope, CleanupScope::Cgroup);
        assert_eq!(empty.placement, Placement::Atomic);
        assert_eq!(empty.certainty, Certainty::Proved);

        let active = cgroup_report(
            Placement::Atomic,
            JobEmptiness::Active,
            Termination::NotRequested,
        );
        assert_eq!(active.emptiness, JobEmptiness::Active);
        assert_eq!(active.certainty, Certainty::Uncertain);
    }

    #[test]
    fn process_group_report_is_always_uncertain() {
        let report = process_group_report(true);
        assert_eq!(report.scope, CleanupScope::ProcessGroup);
        assert_eq!(report.emptiness, JobEmptiness::Unknown);
        assert_eq!(report.certainty, Certainty::Uncertain);
        assert_eq!(report.termination, Termination::Requested);
        assert_eq!(
            process_group_report(false).termination,
            Termination::NotRequested
        );
    }

    #[test]
    fn posix_spawn_never_claims_atomic_placement() {
        assert_eq!(placement_for_posix_spawn(), Placement::NotPlaced);
    }

    #[test]
    fn scope_reports_its_directory() {
        let scope = scope("/sys/fs/cgroup/x", "/x", false);
        assert_eq!(scope.dir(), Path::new("/sys/fs/cgroup/x"));
    }

    #[test]
    fn kill_refuses_a_scope_this_process_did_not_create() {
        // No file is touched: the refusal is decided before any write.
        let scope = scope("/definitely/not/a/cgroup", "/x", false);
        assert_eq!(
            scope.kill().expect("kill"),
            KillAttempt::Refused {
                reason: "scope was not created by this process"
            }
        );
    }

    // Native, written but unrun: these need a Linux or macOS host.
    mod native {
        use super::*;
        use crate::unix::exit::{ChildHandle, ExitFact, Observed};
        use crate::unix::launch::{launch, LaunchSpec, Stdio};
        use crate::unix::pipes::anonymous_pipe;
        use crate::unix::time::deadline_after;
        use std::ffi::OsString;
        use std::os::fd::AsFd;
        use std::path::Path;

        fn launch_owned_group(
            pipe: &crate::unix::pipes::AnonymousPipe,
        ) -> (ChildHandle, libc::pid_t) {
            let environment = crate::Environment::Inherited;
            let args = [OsString::from("-c"), OsString::from("exec sleep 5")];
            let spec = LaunchSpec {
                program: Path::new("/bin/sh"),
                args: &args,
                environment: &environment,
                cwd: None,
                stdio: Stdio {
                    stdin: pipe.read.as_fd(),
                    stdout: pipe.write.as_fd(),
                    stderr: pipe.write.as_fd(),
                },
                controls: &[],
                new_process_group: true,
                transport: None,
            };
            let launched = launch(spec).expect("launch shell");
            let pid = launched.pid;
            (ChildHandle::from_launched(launched), pid)
        }

        #[test]
        fn delegation_probe_is_available_or_declines() {
            let scope = discover_scope().expect("probe");
            if let Some(scope) = scope {
                assert!(scope.dir().exists());
            }
        }

        #[test]
        fn process_group_termination_reaches_the_child() {
            let pipe = anonymous_pipe().expect("pair");
            let (mut handle, _pid) = launch_owned_group(&pipe);
            assert_eq!(
                request_group_termination(&handle).expect("terminate"),
                GroupTermination::Requested
            );
            let observed = handle
                .observe(deadline_after(5_000).expect("deadline"))
                .expect("observe");
            assert_eq!(
                observed,
                Observed::Exited(ExitFact::Signaled {
                    signal: libc::SIGKILL,
                    core_dumped: false
                })
            );
        }

        #[test]
        fn a_survivor_ends_a_recorded_group_and_spares_a_mismatched_one() {
            let pipe = anonymous_pipe().expect("pair");
            let (mut handle, pid) = launch_owned_group(&pipe);
            let identity = group_identity(pid).expect("a live leader has an identity");
            assert_eq!(identity.leader, pid);
            // A different start time is another process: never signalled.
            let other = GroupIdentity {
                leader: pid,
                started: identity.started.wrapping_add(1),
            };
            let deadline = deadline_after(2_000).expect("deadline");
            assert_eq!(
                end_recorded_group(other, deadline),
                RecordedGroup::Unverified
            );
            assert!(matches!(
                handle.observe(deadline_after(50).expect("deadline")),
                Ok(Observed::Pending)
            ));
            // The recorded identity is ended; once the leader is reaped the
            // group is observed empty.
            let killer = std::thread::spawn(move || {
                end_recorded_group(identity, deadline_after(5_000).expect("deadline"))
            });
            let observed = handle
                .observe(deadline_after(5_000).expect("deadline"))
                .expect("observe");
            assert_eq!(
                observed,
                Observed::Exited(ExitFact::Signaled {
                    signal: libc::SIGKILL,
                    core_dumped: false
                })
            );
            assert_eq!(killer.join().expect("join"), RecordedGroup::Empty);
        }

        #[test]
        fn a_reaped_group_with_no_member_left_is_observed_empty() {
            let pipe = anonymous_pipe().expect("pair");
            let (mut handle, _pid) = launch_owned_group(&pipe);
            assert_eq!(process_group_emptiness(&handle), JobEmptiness::Active);
            assert_eq!(
                request_group_termination(&handle).expect("terminate"),
                GroupTermination::Requested
            );
            let observed = handle
                .observe(deadline_after(5_000).expect("deadline"))
                .expect("observe");
            assert!(matches!(observed, Observed::Exited(_)));
            assert_eq!(process_group_emptiness(&handle), JobEmptiness::Empty);
        }

        #[test]
        fn group_membership_is_a_label_check() {
            let pipe = anonymous_pipe().expect("pair");
            let (mut handle, pid) = launch_owned_group(&pipe);
            assert_eq!(
                group_contains(&handle, pid).expect("contains child"),
                GroupMembership::Member
            );
            // SAFETY: getpid has no preconditions.
            let own = unsafe { libc::getpid() };
            assert_eq!(
                group_contains(&handle, own).expect("contains worker"),
                GroupMembership::NotMember
            );
            assert_eq!(
                request_group_termination(&handle).expect("terminate"),
                GroupTermination::Requested
            );
            let _ = handle.observe(deadline_after(5_000).expect("deadline"));
        }
    }
}
