// SPDX-License-Identifier: Apache-2.0

//! Process launch for the Unix foundation, slice 1.
//!
//! One launch starts exactly one program with an explicit environment, an
//! explicit working directory when the runtime exposes the symbol, an explicit
//! descriptor allowlist, a cleared signal mask, `SIGPIPE` reset to its default
//! disposition, and an optional new process group.
//!
//! Mechanism: `posix_spawn` and nothing else. On glibc the floor for a
//! synchronous spawn failure is **2.24**, because before that `posix_spawn`
//! returns 0 even when the exec fails and the child exits 127, which would fold a
//! spawn failure into an exit status. Below the floor this module refuses the
//! launch; it never falls back silently.
//!
//! Environment: `posix_spawn` passes `envp` straight to `execve`, and a NULL
//! `envp` is an **empty** environment, not inheritance. `Environment::Inherited`
//! therefore builds an explicit block from `std::env::vars_os()`, which takes
//! std's environment lock instead of reading `environ` directly.
//!
//! cwd: `posix_spawn_file_actions_addchdir_np` is looked up at run time with
//! `dlsym(RTLD_DEFAULT, ...)`. A plain link would add a `GLIBC_2.29` version
//! need to the binary and make it unloadable on 2.24-2.28; a version string is
//! never treated as proof that a symbol exists. When the symbol is null the
//! launch is refused, and the child never silently inherits the parent's cwd.
//!
//! Descriptor routing: before planning, every source descriptor (the three
//! stdio sources and every control source) is duplicated in the parent with
//! `fcntl(F_DUPFD_CLOEXEC, max_target + 1)`. Every planned source is therefore
//! above every target, so no action can read a slot another action already
//! overwrote, no source ever equals its target, and the parent's own stdio can
//! be inherited. The duplicates are `CLOEXEC` by construction and are closed by
//! RAII after `posix_spawn` returns, on every path.
//!
//! Not in this slice: containment, cgroup placement, exit-status decoding,
//! signal policy beyond the reset above, and any public export.

use std::ffi::{CString, OsStr, OsString};
use std::fmt;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use crate::unix::exit::Identity;
use crate::unix::transport::{
    is_reserved_slot, TransportBroker, TransportPair, CONTROL_SLOT, DATA_SLOT, LIFELINE_SLOT,
};

use crate::unix::fd::last_errno;
use crate::Environment;

/// The three standard descriptor sources handed to the child.
pub struct Stdio<'a> {
    pub stdin: BorrowedFd<'a>,
    pub stdout: BorrowedFd<'a>,
    pub stderr: BorrowedFd<'a>,
}

/// One additional descriptor installed in the child at `target >= 3`.
pub struct Control<'a> {
    pub descriptor: BorrowedFd<'a>,
    pub target: libc::c_int,
}

/// Everything one launch needs. `program` is both the executable path and
/// `argv[0]`; `args` is `argv[1..]`.
pub struct LaunchSpec<'a> {
    pub program: &'a Path,
    pub args: &'a [OsString],
    pub environment: &'a Environment,
    pub cwd: Option<&'a Path>,
    pub stdio: Stdio<'a>,
    pub controls: &'a [Control<'a>],
    pub new_process_group: bool,
    /// Unix transport channels created by the caller. Worker ends are routed into
    /// fixed slots; broker ends are returned in `Launched`.
    pub transport: Option<TransportPair>,
}

/// A launched child. Nothing is waited for here. The identity is chosen
/// immediately after `posix_spawn` returns, so the child is never returned
/// without an owner; a weaker identity is carried explicitly rather than turned
/// into an error that would lose the pid.
#[derive(Debug)]
pub struct Launched {
    pub pid: libc::pid_t,
    pub identity: Identity,
    /// Present only when this launch requested `POSIX_SPAWN_SETPGROUP`, so the
    /// group is one this process created and `leader == pid`.
    pub group: Option<ProcessGroup>,
    /// Broker ends of the transport channels, moved out of the pair on success.
    pub transport: Option<TransportBroker>,
}

/// A process group created by this launch. The field and constructor are private
/// to this module, so no other code can mint a token for an unrelated group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessGroup {
    leader: libc::pid_t,
}

impl ProcessGroup {
    pub(crate) fn leader(&self) -> libc::pid_t {
        self.leader
    }
}

/// Mints the token for a group this launch path just created (clone3 uses the
/// same `pgid == leader` rule as `POSIX_SPAWN_SETPGROUP`).
pub(crate) fn owned_group(leader: libc::pid_t) -> Option<ProcessGroup> {
    if leader <= 0 {
        return None;
    }
    Some(ProcessGroup { leader })
}

/// Structured launch results. There is no stringly error path.
#[derive(Debug)]
pub enum LaunchError {
    /// The request is structurally invalid; nothing native was attempted.
    Invalid { message: String },
    /// The platform capability needed for this request is not available at run
    /// time; nothing ran.
    UnsupportedFloor { feature: &'static str },
    /// `posix_spawn` itself returned a nonzero value. That value may come from a
    /// file action (a bad descriptor or working directory) or from the exec, so
    /// it is named after the call rather than after the exec. It is never an
    /// exit status.
    Spawn { errno: i32, program: PathBuf },
    /// A spawn helper failed. `errno` is either its return value or `errno`
    /// where the helper reports through it.
    Resource { operation: &'static str, errno: i32 },
    /// The clone3 child reported a setup or exec failure through its
    /// exec-status pipe. This is the child's errno, never an exit status.
    ExecFailed { errno: i32, program: PathBuf },
}

impl fmt::Display for LaunchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LaunchError::Invalid { message } => write!(formatter, "invalid launch: {message}"),
            LaunchError::UnsupportedFloor { feature } => {
                write!(formatter, "unsupported platform floor for {feature}")
            }
            LaunchError::Spawn { errno, program } => write!(
                formatter,
                "posix_spawn failed with errno {errno} for {}; the failure may come from a file action or the exec, and it is not an exit status",
                program.display()
            ),
            LaunchError::Resource { operation, errno } => {
                write!(formatter, "{operation} failed with errno {errno}")
            }
            LaunchError::ExecFailed { errno, program } => write!(
                formatter,
                "the child failed before exec with errno {errno} for {}",
                program.display()
            ),
        }
    }
}

/// A validated descriptor plan. Pure, so ordering and routing rules are testable
/// without a kernel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FileAction {
    Dup2 {
        source: libc::c_int,
        target: libc::c_int,
    },
    Chdir {
        path: PathBuf,
    },
}

/// Starts one child. No containment claim and no exit observation.
pub fn launch(spec: LaunchSpec<'_>) -> Result<Launched, LaunchError> {
    if spec.program.as_os_str().is_empty() {
        return Err(LaunchError::Invalid {
            message: "program path is empty".to_string(),
        });
    }
    if !spawn_floor_ok() {
        return Err(LaunchError::UnsupportedFloor {
            feature: "posix_spawn with a synchronous spawn failure (glibc >= 2.24)",
        });
    }
    let add_chdir = match spec.cwd {
        Some(_) => Some(add_chdir_symbol().ok_or(LaunchError::UnsupportedFloor {
            feature: "posix_spawn_file_actions_addchdir_np (runtime symbol unavailable)",
        })?),
        None => None,
    };

    let stdio = [
        spec.stdio.stdin.as_raw_fd(),
        spec.stdio.stdout.as_raw_fd(),
        spec.stdio.stderr.as_raw_fd(),
    ];
    let controls: Vec<(libc::c_int, libc::c_int)> = spec
        .controls
        .iter()
        .map(|control| (control.descriptor.as_raw_fd(), control.target))
        .collect();
    let transport = spec.transport;
    if transport.is_some() {
        if let Some(control) = spec
            .controls
            .iter()
            .find(|control| is_reserved_slot(control.target))
        {
            return Err(LaunchError::Invalid {
                message: format!(
                    "control target {} is reserved for the transport slots",
                    control.target
                ),
            });
        }
    }
    let mut controls = controls;
    if let Some(pair) = transport.as_ref() {
        controls.push((pair.control.worker.as_raw_fd(), CONTROL_SLOT));
        controls.push((pair.data.worker.as_raw_fd(), DATA_SLOT));
        controls.push((pair.lifeline.worker.as_raw_fd(), LIFELINE_SLOT));
    }
    let max_target = validate_control_targets(&controls)?;

    // Every duplicated source stays alive until after the spawn call, on every
    // return path, because `OwnedFd` closes it exactly once on drop.
    let mut temporaries: Vec<OwnedFd> = Vec::new();
    let actions = {
        let mut duplicate = |source: libc::c_int| -> Result<libc::c_int, LaunchError> {
            let duplicated = dup_cloexec(source, max_target + 1)?;
            let raw = duplicated.as_raw_fd();
            temporaries.push(duplicated);
            Ok(raw)
        };
        plan_file_actions(stdio, &controls, max_target, spec.cwd, &mut duplicate)?
    };

    let program = c_string(spec.program.as_os_str(), "program path")?;
    let argv = argv_block(spec.program, spec.args)?;
    let environment = environment_block(spec.environment)?;

    let mut file_actions = SpawnFileActions::new()?;
    for action in &actions {
        match action {
            FileAction::Dup2 { source, target } => {
                // SAFETY: `file_actions` is initialized and the numbers are plain
                // descriptor numbers; libc copies them into its own list.
                let rc = unsafe {
                    libc::posix_spawn_file_actions_adddup2(file_actions.as_mut(), *source, *target)
                };
                if rc != 0 {
                    return Err(LaunchError::Resource {
                        operation: "posix_spawn_file_actions_adddup2",
                        errno: rc,
                    });
                }
            }
            FileAction::Chdir { path } => {
                let add_chdir = add_chdir.ok_or(LaunchError::UnsupportedFloor {
                    feature: "posix_spawn_file_actions_addchdir_np (runtime symbol unavailable)",
                })?;
                apply_chdir(&mut file_actions, path, add_chdir)?;
            }
        }
    }

    let mut attributes = SpawnAttributes::new()?;
    attributes.clear_signal_mask()?;
    attributes.reset_sigpipe()?;
    if spec.new_process_group {
        attributes.new_process_group()?;
    }
    attributes.inherit_only_the_planned_descriptors();
    attributes.apply_flags()?;

    let mut pid: libc::pid_t = 0;
    // SAFETY: every argument is a live pointer for the duration of the call; the
    // actions and attributes were initialized above and are destroyed by their
    // guards afterwards, and the duplicated sources outlive the call. libc copies
    // what it needs before returning.
    let rc = unsafe {
        libc::posix_spawn(
            &mut pid,
            program.as_ptr(),
            file_actions.as_const(),
            attributes.as_const(),
            argv.pointers.as_ptr(),
            environment.pointers.as_ptr(),
        )
    };
    if rc != 0 {
        return Err(LaunchError::Spawn {
            errno: rc,
            program: spec.program.to_path_buf(),
        });
    }
    // The child exists from here on. Identity is chosen, never failed: a weaker
    // identity must not turn into an error that loses the pid.
    let group = if spec.new_process_group {
        Some(ProcessGroup { leader: pid })
    } else {
        None
    };
    // Broker ends transfer to the caller; the worker ends were duplicated into
    // the slots and are now closed in this process by dropping the pair.
    let transport = transport.map(TransportPair::into_broker);
    Ok(Launched {
        pid,
        identity: crate::unix::exit::launch_identity(pid),
        group,
        transport,
    })
}

/// Validates the control allowlist and returns the highest target number.
fn validate_control_targets(
    controls: &[(libc::c_int, libc::c_int)],
) -> Result<libc::c_int, LaunchError> {
    let mut targets: Vec<libc::c_int> = Vec::with_capacity(controls.len());
    for (_, target) in controls {
        if *target < 3 {
            return Err(LaunchError::Invalid {
                message: format!("control target {target} is reserved for stdio"),
            });
        }
        if targets.contains(target) {
            return Err(LaunchError::Invalid {
                message: format!("control target {target} appears more than once"),
            });
        }
        targets.push(*target);
    }
    Ok(targets.iter().copied().max().unwrap_or(2).max(2))
}

/// Plans the file actions. Every source is duplicated first, so the planned
/// source of every action is above every target.
fn plan_file_actions(
    stdio: [libc::c_int; 3],
    controls: &[(libc::c_int, libc::c_int)],
    max_target: libc::c_int,
    cwd: Option<&Path>,
    duplicate: &mut dyn FnMut(libc::c_int) -> Result<libc::c_int, LaunchError>,
) -> Result<Vec<FileAction>, LaunchError> {
    let mut plan = Vec::with_capacity(3 + controls.len() + usize::from(cwd.is_some()));
    for (index, target) in [0, 1, 2].into_iter().enumerate() {
        let source = route_source(duplicate(stdio[index])?, max_target)?;
        plan.push(FileAction::Dup2 { source, target });
    }

    let mut sorted: Vec<(libc::c_int, libc::c_int)> = controls.to_vec();
    sorted.sort_by_key(|(_, target)| *target);
    for (source, target) in sorted {
        let source = route_source(duplicate(source)?, max_target)?;
        plan.push(FileAction::Dup2 { source, target });
    }

    if let Some(path) = cwd {
        plan.push(FileAction::Chdir {
            path: path.to_path_buf(),
        });
    }
    Ok(plan)
}

fn route_source(source: libc::c_int, max_target: libc::c_int) -> Result<libc::c_int, LaunchError> {
    if source <= max_target {
        return Err(LaunchError::Invalid {
            message: format!(
                "duplicated source {source} is not above every target (highest {max_target})"
            ),
        });
    }
    Ok(source)
}

fn dup_cloexec(source: libc::c_int, min_fd: libc::c_int) -> Result<OwnedFd, LaunchError> {
    loop {
        // SAFETY: `source` is a live borrowed descriptor; fcntl duplicates it and
        // the returned descriptor is adopted exactly once below.
        let duplicated = unsafe { libc::fcntl(source, libc::F_DUPFD_CLOEXEC, min_fd) };
        if duplicated >= 0 {
            // SAFETY: fcntl returned a fresh descriptor this process owns.
            return Ok(unsafe { OwnedFd::from_raw_fd(duplicated) });
        }
        if last_errno() == libc::EINTR {
            continue;
        }
        return Err(LaunchError::Resource {
            operation: "fcntl(F_DUPFD_CLOEXEC)",
            errno: last_errno(),
        });
    }
}

fn c_string(value: &OsStr, what: &str) -> Result<CString, LaunchError> {
    CString::new(value.as_bytes()).map_err(|_| LaunchError::Invalid {
        message: format!("{what} contains an embedded NUL"),
    })
}

/// Owned C strings plus the null-terminated pointer array that borrows them.
struct CBlock {
    _strings: Vec<CString>,
    pointers: Vec<*mut libc::c_char>,
}

impl CBlock {
    fn new(strings: Vec<CString>) -> Self {
        let mut pointers: Vec<*mut libc::c_char> = strings
            .iter()
            .map(|string| string.as_ptr() as *mut libc::c_char)
            .collect();
        pointers.push(std::ptr::null_mut());
        Self {
            _strings: strings,
            pointers,
        }
    }
}

fn argv_block(program: &Path, args: &[OsString]) -> Result<CBlock, LaunchError> {
    let mut strings = Vec::with_capacity(args.len() + 1);
    strings.push(c_string(program.as_os_str(), "program path")?);
    for arg in args {
        strings.push(c_string(arg.as_os_str(), "argument")?);
    }
    Ok(CBlock::new(strings))
}

/// Builds the child's `envp`. Inheritance is materialized here: `posix_spawn`
/// passes `envp` to `execve`, and a null `envp` would be an empty environment.
/// `std::env::vars_os()` takes std's environment lock, unlike reading `environ`
/// directly.
fn environment_block(environment: &Environment) -> Result<CBlock, LaunchError> {
    let entries: Vec<(OsString, OsString)> = match environment {
        Environment::Inherited => std::env::vars_os().collect(),
        Environment::Captured(entries) => {
            environment
                .validate()
                .map_err(|error| LaunchError::Invalid {
                    message: error.message().to_string(),
                })?;
            entries.clone()
        }
    };

    let mut strings = Vec::with_capacity(entries.len());
    for (key, value) in &entries {
        let mut bytes = key.as_os_str().as_bytes().to_vec();
        bytes.push(b'=');
        bytes.extend_from_slice(value.as_os_str().as_bytes());
        strings.push(CString::new(bytes).map_err(|_| LaunchError::Invalid {
            message: "environment entry contains an embedded NUL".to_string(),
        })?);
    }
    Ok(CBlock::new(strings))
}

/// The exact signature of `posix_spawn_file_actions_addchdir_np`, resolved at run
/// time so the binary carries no version need for a symbol that may be absent.
type AddChdir =
    unsafe extern "C" fn(*mut libc::posix_spawn_file_actions_t, *const libc::c_char) -> libc::c_int;

fn add_chdir_symbol() -> Option<AddChdir> {
    const SYMBOL: &[u8] = b"posix_spawn_file_actions_addchdir_np\0";
    // SAFETY: the symbol name is NUL-terminated and `RTLD_DEFAULT` searches the
    // global scope. A null result simply means the symbol is absent.
    let pointer = unsafe { libc::dlsym(rtld_default(), SYMBOL.as_ptr() as *const libc::c_char) };
    if pointer.is_null() {
        return None;
    }
    // SAFETY: the symbol, when present, is this exact C function.
    Some(unsafe { std::mem::transmute::<*mut libc::c_void, AddChdir>(pointer) })
}

#[cfg(target_os = "macos")]
fn rtld_default() -> *mut libc::c_void {
    libc::RTLD_DEFAULT
}

#[cfg(target_os = "linux")]
fn rtld_default() -> *mut libc::c_void {
    // glibc and musl define `RTLD_DEFAULT` as the null handle, which is what
    // `dlsym` expects for a global-scope search; libc does not export the name
    // for Linux targets.
    std::ptr::null_mut()
}

fn apply_chdir(
    actions: &mut SpawnFileActions,
    path: &Path,
    add_chdir: AddChdir,
) -> Result<(), LaunchError> {
    let c_path = c_string(path.as_os_str(), "cwd")?;
    // SAFETY: `actions` is initialized, `c_path` is NUL-terminated and alive for
    // the call, and `add_chdir` is the run-time-resolved function.
    let rc = unsafe { add_chdir(actions.as_mut(), c_path.as_ptr()) };
    if rc != 0 {
        return Err(LaunchError::Resource {
            operation: "posix_spawn_file_actions_addchdir_np",
            errno: rc,
        });
    }
    Ok(())
}

struct SpawnFileActions {
    inner: libc::posix_spawn_file_actions_t,
}

impl SpawnFileActions {
    fn new() -> Result<Self, LaunchError> {
        let mut inner = std::mem::MaybeUninit::<libc::posix_spawn_file_actions_t>::uninit();
        // SAFETY: `inner` is a valid out-parameter for initialization.
        let rc = unsafe { libc::posix_spawn_file_actions_init(inner.as_mut_ptr()) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawn_file_actions_init",
                errno: rc,
            });
        }
        // SAFETY: the call succeeded, so the value is initialized.
        Ok(Self {
            inner: unsafe { inner.assume_init() },
        })
    }

    fn as_mut(&mut self) -> *mut libc::posix_spawn_file_actions_t {
        &mut self.inner
    }

    fn as_const(&self) -> *const libc::posix_spawn_file_actions_t {
        &self.inner
    }
}

impl Drop for SpawnFileActions {
    fn drop(&mut self) {
        // SAFETY: `inner` was initialized and is destroyed exactly once here.
        unsafe {
            libc::posix_spawn_file_actions_destroy(&mut self.inner);
        }
    }
}

struct SpawnAttributes {
    inner: libc::posix_spawnattr_t,
    flags: libc::c_short,
}

impl SpawnAttributes {
    fn new() -> Result<Self, LaunchError> {
        let mut inner = std::mem::MaybeUninit::<libc::posix_spawnattr_t>::uninit();
        // SAFETY: `inner` is a valid out-parameter for initialization.
        let rc = unsafe { libc::posix_spawnattr_init(inner.as_mut_ptr()) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawnattr_init",
                errno: rc,
            });
        }
        // SAFETY: the call succeeded, so the value is initialized.
        Ok(Self {
            inner: unsafe { inner.assume_init() },
            flags: 0,
        })
    }

    /// The child starts with no signal blocked, instead of inheriting whatever
    /// the parent runtime left in the mask.
    fn clear_signal_mask(&mut self) -> Result<(), LaunchError> {
        let mut mask = empty_sigset();
        // SAFETY: local sigset; sigemptyset only initializes it.
        if unsafe { libc::sigemptyset(&mut mask) } != 0 {
            return Err(resource_error("sigemptyset"));
        }
        // SAFETY: `self.inner` is initialized; libc copies the set.
        let rc = unsafe { libc::posix_spawnattr_setsigmask(&mut self.inner, &mask) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawnattr_setsigmask",
                errno: rc,
            });
        }
        self.flags |= libc::POSIX_SPAWN_SETSIGMASK as libc::c_short;
        Ok(())
    }

    /// `SIGPIPE` returns to its default disposition in the child. The Rust
    /// runtime ignores `SIGPIPE`, and children inherit ignored dispositions.
    fn reset_sigpipe(&mut self) -> Result<(), LaunchError> {
        let defaults = sigpipe_defaults()?;
        // SAFETY: `self.inner` is initialized; libc copies the set.
        let rc = unsafe { libc::posix_spawnattr_setsigdefault(&mut self.inner, &defaults) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawnattr_setsigdefault",
                errno: rc,
            });
        }
        self.flags |= libc::POSIX_SPAWN_SETSIGDEF as libc::c_short;
        Ok(())
    }

    /// `pgroup` 0 with `POSIX_SPAWN_SETPGROUP` makes the child a new process
    /// group whose id is its pid. This is portable and atomic at spawn.
    fn new_process_group(&mut self) -> Result<(), LaunchError> {
        // SAFETY: `self.inner` is initialized and `0` is the documented value.
        let rc = unsafe { libc::posix_spawnattr_setpgroup(&mut self.inner, 0) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawnattr_setpgroup",
                errno: rc,
            });
        }
        self.flags |= libc::POSIX_SPAWN_SETPGROUP as libc::c_short;
        Ok(())
    }

    /// macOS: `pipe`, `socketpair` and `openpty` cannot set close-on-exec
    /// atomically, so a descriptor another thread is still creating would leak
    /// into this child. `POSIX_SPAWN_CLOEXEC_DEFAULT` gives the child exactly the
    /// planned `dup2` targets and nothing else. Linux creates every descriptor
    /// of this crate with `O_CLOEXEC`/`SOCK_CLOEXEC` atomically and needs no flag.
    fn inherit_only_the_planned_descriptors(&mut self) {
        #[cfg(target_os = "macos")]
        {
            self.flags |= libc::POSIX_SPAWN_CLOEXEC_DEFAULT as libc::c_short;
        }
    }

    fn apply_flags(&mut self) -> Result<(), LaunchError> {
        // SAFETY: `self.inner` is initialized.
        let rc = unsafe { libc::posix_spawnattr_setflags(&mut self.inner, self.flags) };
        if rc != 0 {
            return Err(LaunchError::Resource {
                operation: "posix_spawnattr_setflags",
                errno: rc,
            });
        }
        Ok(())
    }

    fn as_const(&self) -> *const libc::posix_spawnattr_t {
        &self.inner
    }
}

impl Drop for SpawnAttributes {
    fn drop(&mut self) {
        // SAFETY: `inner` was initialized and is destroyed exactly once here.
        unsafe {
            libc::posix_spawnattr_destroy(&mut self.inner);
        }
    }
}

fn empty_sigset() -> libc::sigset_t {
    // SAFETY: sigset_t is a plain integer or byte array; all-zero is a valid
    // initial state, and every caller re-initializes it with sigemptyset.
    unsafe { std::mem::zeroed() }
}

fn sigpipe_defaults() -> Result<libc::sigset_t, LaunchError> {
    let mut defaults = empty_sigset();
    // SAFETY: local sigset; both calls only write it.
    if unsafe { libc::sigemptyset(&mut defaults) } != 0 {
        return Err(resource_error("sigemptyset"));
    }
    // SAFETY: local sigset.
    if unsafe { libc::sigaddset(&mut defaults, libc::SIGPIPE) } != 0 {
        return Err(resource_error("sigaddset"));
    }
    Ok(defaults)
}

fn resource_error(operation: &'static str) -> LaunchError {
    LaunchError::Resource {
        operation,
        errno: last_errno(),
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn spawn_floor_ok() -> bool {
    glibc_version_at_least(2, 24)
}

#[cfg(any(all(target_os = "linux", target_env = "musl"), target_os = "macos"))]
fn spawn_floor_ok() -> bool {
    true
}

#[cfg(all(target_os = "linux", not(target_env = "gnu"), not(target_env = "musl")))]
fn spawn_floor_ok() -> bool {
    false
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn glibc_version_at_least(major: u32, minor: u32) -> bool {
    use std::ffi::CStr;
    // SAFETY: the call returns a pointer to a static NUL-terminated version
    // string, or null.
    let raw = unsafe { libc::gnu_get_libc_version() };
    if raw.is_null() {
        return false;
    }
    // SAFETY: a non-null return is NUL-terminated and static.
    let version = unsafe { CStr::from_ptr(raw) };
    version_at_least(&version.to_string_lossy(), major, minor)
}

fn version_at_least(version: &str, major: u32, minor: u32) -> bool {
    let mut parts = version.split('.');
    let Some(found_major) = parts.next().and_then(|part| part.parse::<u32>().ok()) else {
        return false;
    };
    let found_minor = parts
        .next()
        .and_then(|part| part.parse::<u32>().ok())
        .unwrap_or(0);
    (found_major, found_minor) >= (major, minor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsFd;

    // A deterministic stand-in for `dup_cloexec` that hands out increasing
    // numbers above every target.
    fn routing_duplicate(
        max_target: libc::c_int,
    ) -> impl FnMut(libc::c_int) -> Result<libc::c_int, LaunchError> {
        let mut next = max_target + 1;
        move |_source| {
            let duplicated = next;
            next += 1;
            Ok(duplicated)
        }
    }

    fn plan(
        stdio: [libc::c_int; 3],
        controls: &[(libc::c_int, libc::c_int)],
        cwd: Option<&Path>,
    ) -> Result<Vec<FileAction>, LaunchError> {
        let max_target = validate_control_targets(controls)?;
        plan_file_actions(
            stdio,
            controls,
            max_target,
            cwd,
            &mut routing_duplicate(max_target),
        )
    }

    #[test]
    fn stdio_permutation_is_routed_above_every_target() {
        // The parent's stdout is source 1 and its stdin is source 0, so a naive
        // plan would overwrite fd 1 before reading source 1.
        let plan = plan([1, 0, 2], &[], None).expect("plan");
        assert_eq!(
            plan,
            vec![
                FileAction::Dup2 {
                    source: 3,
                    target: 0
                },
                FileAction::Dup2 {
                    source: 4,
                    target: 1
                },
                FileAction::Dup2 {
                    source: 5,
                    target: 2
                },
            ]
        );
    }

    #[test]
    fn control_swap_is_routed_without_read_after_overwrite() {
        // 8 -> 6 and 6 -> 7 would give target 7 the wrong file if sources were
        // used directly. The highest target is 7, so every routed source,
        // stdio included, is a duplicate numbered 8 or above.
        let plan = plan([0, 1, 2], &[(8, 6), (6, 7)], None).expect("plan");
        assert_eq!(
            plan,
            vec![
                FileAction::Dup2 {
                    source: 8,
                    target: 0
                },
                FileAction::Dup2 {
                    source: 9,
                    target: 1
                },
                FileAction::Dup2 {
                    source: 10,
                    target: 2
                },
                FileAction::Dup2 {
                    source: 11,
                    target: 6
                },
                FileAction::Dup2 {
                    source: 12,
                    target: 7
                },
            ]
        );
    }

    #[test]
    fn control_chain_is_routed_without_read_after_overwrite() {
        // The highest target is 8, so every routed source is 9 or above.
        let plan = plan([0, 1, 2], &[(6, 7), (7, 8)], None).expect("plan");
        assert_eq!(
            plan,
            vec![
                FileAction::Dup2 {
                    source: 9,
                    target: 0
                },
                FileAction::Dup2 {
                    source: 10,
                    target: 1
                },
                FileAction::Dup2 {
                    source: 11,
                    target: 2
                },
                FileAction::Dup2 {
                    source: 12,
                    target: 7
                },
                FileAction::Dup2 {
                    source: 13,
                    target: 8
                },
            ]
        );
    }

    #[test]
    fn plan_rejects_a_duplicate_below_the_targets() {
        let mut bad = |_source: libc::c_int| Ok(2);
        let error = plan_file_actions([0, 1, 2], &[], 2, None, &mut bad)
            .expect_err("source 2 collides with a target");
        match error {
            LaunchError::Invalid { message } => assert!(message.contains("above every target")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn reserved_control_target_is_rejected() {
        let error = validate_control_targets(&[(6, 2)]).expect_err("target 2 is stdio");
        match error {
            LaunchError::Invalid { message } => assert!(message.contains("reserved")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn duplicate_control_target_is_rejected() {
        let error = validate_control_targets(&[(6, 7), (8, 7)]).expect_err("duplicate target");
        match error {
            LaunchError::Invalid { message } => assert!(message.contains("more than once")),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn plan_appends_chdir_last() {
        let plan = plan([0, 1, 2], &[(6, 7)], Some(Path::new("/tmp"))).expect("plan");
        assert_eq!(
            plan.last(),
            Some(&FileAction::Chdir {
                path: PathBuf::from("/tmp")
            })
        );
    }

    #[test]
    fn argv_block_rejects_embedded_nul() {
        let args = [OsString::from("ok")];
        assert!(argv_block(Path::new("/bin/echo"), &args).is_ok());
        let bad = [OsString::from("bad\0arg")];
        assert!(matches!(
            argv_block(Path::new("/bin/echo"), &bad),
            Err(LaunchError::Invalid { .. })
        ));
    }

    #[test]
    fn inherited_environment_is_materialized_from_the_parent() {
        let block = environment_block(&Environment::Inherited).expect("block");
        assert_eq!(
            block.pointers.len(),
            std::env::vars_os().count() + 1,
            "the inherited block must carry one entry per parent variable"
        );
        assert!(block.pointers.len() > 1, "the test process has variables");

        let mut actual: Vec<String> = block.pointers[..block.pointers.len() - 1]
            .iter()
            .map(|pointer| {
                // SAFETY: every pointer in the block was built from a live CString.
                unsafe { std::ffi::CStr::from_ptr(*pointer) }
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let mut expected: Vec<String> = std::env::vars_os()
            .map(|(key, value)| format!("{}={}", key.to_string_lossy(), value.to_string_lossy()))
            .collect();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
    }

    #[test]
    fn captured_empty_environment_is_only_the_null_entry() {
        let empty = Environment::Captured(Vec::new());
        let block = environment_block(&empty).expect("empty block");
        assert_eq!(block.pointers.len(), 1);
        assert!(block.pointers[0].is_null());
    }

    #[test]
    fn captured_environment_publishes_key_value_pairs() {
        let captured = Environment::Captured(vec![(OsString::from("A"), OsString::from("b"))]);
        let block = environment_block(&captured).expect("block");
        assert_eq!(block.pointers.len(), 2);
        assert!(!block.pointers[0].is_null());
    }

    #[test]
    fn version_at_least_parses_glibc_versions() {
        assert!(!version_at_least("2.23", 2, 24));
        assert!(version_at_least("2.24", 2, 24));
        assert!(version_at_least("2.31", 2, 24));
        assert!(version_at_least("3.0", 2, 24));
        assert!(!version_at_least("2", 2, 24));
        assert!(!version_at_least("not-a-version", 2, 24));
    }

    #[test]
    fn signal_defaults_include_sigpipe() {
        let defaults = sigpipe_defaults().expect("sigset");
        // SAFETY: local sigset.
        let member = unsafe { libc::sigismember(&defaults, libc::SIGPIPE) };
        assert_eq!(
            member, 1,
            "SIGPIPE must be reset to its default disposition"
        );
    }

    // The tests below use real descriptors and need a native host. They are
    // written but unrun on this checkout.
    #[test]
    fn missing_program_reports_a_spawn_error() {
        use crate::unix::pipes::anonymous_pipe;

        let pipe = anonymous_pipe().expect("pair");
        let args: [OsString; 0] = [];
        let controls: [Control<'_>; 0] = [];
        let spec = LaunchSpec {
            program: Path::new("/definitely/not/a/program"),
            args: &args,
            environment: &Environment::Inherited,
            cwd: None,
            stdio: Stdio {
                stdin: pipe.read.as_fd(),
                stdout: pipe.write.as_fd(),
                stderr: pipe.write.as_fd(),
            },
            controls: &controls,
            new_process_group: false,
            transport: None,
        };
        match launch(spec) {
            Err(LaunchError::Spawn { errno, .. }) => assert_eq!(errno, libc::ENOENT),
            other => panic!("unexpected launch result: {other:?}"),
        }
    }

    #[test]
    fn inherited_environment_reaches_the_child() {
        use crate::unix::pipes::{anonymous_pipe, read_once, ReadOutcome};
        use crate::unix::poll::{wait_readable, PollWait};
        use crate::unix::time::deadline_after;

        // printenv with no arguments prints every variable the child received,
        // so inheritance can be compared without mutating this process
        // environment, which a parallel test could observe.
        let pipe = anonymous_pipe().expect("pair");
        let args: [OsString; 0] = [];
        let controls: [Control<'_>; 0] = [];
        let spec = LaunchSpec {
            program: Path::new("/usr/bin/printenv"),
            args: &args,
            environment: &Environment::Inherited,
            cwd: None,
            stdio: Stdio {
                stdin: pipe.read.as_fd(),
                stdout: pipe.write.as_fd(),
                stderr: pipe.write.as_fd(),
            },
            controls: &controls,
            new_process_group: false,
            transport: None,
        };
        launch(spec).expect("launch printenv");
        drop(pipe.write);

        let deadline = deadline_after(2_000).expect("deadline");
        let mut collected = Vec::new();
        let mut chunk = [0u8; 64];
        loop {
            match wait_readable(pipe.read.as_fd(), deadline).expect("poll") {
                PollWait::Ready => {}
                PollWait::Timeout => panic!("printenv did not finish before the deadline"),
                PollWait::Failed(errno) => panic!("poll failed with errno {errno}"),
            }
            match read_once(pipe.read.as_fd(), &mut chunk).expect("read") {
                ReadOutcome::Data(0) => panic!("read reported zero bytes"),
                ReadOutcome::Data(n) => collected.extend_from_slice(&chunk[..n]),
                ReadOutcome::Closed => break,
                ReadOutcome::WouldBlock | ReadOutcome::Interrupted => continue,
            }
        }

        let mut child_lines: Vec<String> = String::from_utf8_lossy(&collected)
            .lines()
            .filter(|line| {
                !cfg!(target_os = "macos")
                    || !line.split('=').next().unwrap_or_default().starts_with("DYLD_")
            })
            .map(str::to_string)
            .collect();
        // macOS: the kernel and dyld drop every `DYLD_*` variable when they exec
        // a protected platform binary such as /usr/bin/printenv, whatever block
        // the parent passed. That the launcher passes them is proved exactly by
        // `inherited_environment_is_materialized_from_the_parent`; here only the
        // variables the OS lets a protected child see are compared.
        let reaches_a_protected_child =
            |key: &OsStr| !cfg!(target_os = "macos") || !key.as_bytes().starts_with(b"DYLD_");
        let mut parent_lines: Vec<String> = std::env::vars_os()
            .filter(|(key, _)| reaches_a_protected_child(key))
            .map(|(key, value)| format!("{}={}", key.to_string_lossy(), value.to_string_lossy()))
            .collect();
        child_lines.sort();
        parent_lines.sort();
        assert_eq!(child_lines, parent_lines);
    }

    #[test]
    fn echo_writes_into_the_captured_pipe() {
        use crate::unix::pipes::{anonymous_pipe, read_once, ReadOutcome};
        use crate::unix::poll::{wait_readable, PollWait};
        use crate::unix::time::deadline_after;

        let pipe = anonymous_pipe().expect("pair");
        let args = [OsString::from("hello")];
        let controls: [Control<'_>; 0] = [];
        let spec = LaunchSpec {
            program: Path::new("/bin/echo"),
            args: &args,
            environment: &Environment::Inherited,
            cwd: None,
            stdio: Stdio {
                stdin: pipe.read.as_fd(),
                stdout: pipe.write.as_fd(),
                stderr: pipe.write.as_fd(),
            },
            controls: &controls,
            new_process_group: false,
            transport: None,
        };
        launch(spec).expect("launch echo");
        // The parent's copy of the write end must close before EOF can arrive.
        drop(pipe.write);

        let deadline = deadline_after(2_000).expect("deadline");
        let mut collected = Vec::new();
        let mut chunk = [0u8; 64];
        loop {
            match wait_readable(pipe.read.as_fd(), deadline).expect("poll") {
                PollWait::Ready => {}
                PollWait::Timeout => panic!("echo did not finish before the deadline"),
                PollWait::Failed(errno) => panic!("poll failed with errno {errno}"),
            }
            match read_once(pipe.read.as_fd(), &mut chunk).expect("read") {
                ReadOutcome::Data(0) => panic!("read reported zero bytes"),
                ReadOutcome::Data(n) => collected.extend_from_slice(&chunk[..n]),
                ReadOutcome::Closed => break,
                ReadOutcome::WouldBlock | ReadOutcome::Interrupted => continue,
            }
        }
        assert_eq!(String::from_utf8_lossy(&collected), "hello\n");
    }
}
