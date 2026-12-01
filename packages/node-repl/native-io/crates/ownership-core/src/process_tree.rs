//! Read-only process tree snapshot shared by the addon, the MCP tool and the
//! JavaScript bridge.
//!
//! One platform snapshot supplies every identity fact; parent links are only
//! claimed when the parent exists in the same snapshot and its creation time
//! does not follow the child's. Per-process extras are collected strictly after
//! selection, so an expensive `OpenProcess` never runs for a node the caller
//! did not ask for. Nothing here terminates, suspends or keeps a handle open.
//!
//! Wire names (camelCase over the JSON boundary): pid, parentPid, parentLink,
//! createdAt, imageName, depth, imagePath, commandLine, snapshotAt, truncated,
//! rootPid, rootCreatedAt, imageName, include, maxNodes, unavailable.

#[cfg(windows)]
#[path = "win32/process_tree.rs"]
pub(crate) mod platform;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "unix/process_tree.rs"]
pub(crate) mod platform;
#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
pub(crate) mod platform {
    use super::RawProcess;
    use crate::error::{CoreError, Result, UNSUPPORTED_PLATFORM};

    pub(crate) fn snapshot_raw() -> Result<(Vec<RawProcess>, u64)> {
        Err(CoreError::new(
            UNSUPPORTED_PLATFORM,
            "process observation is not implemented on this platform",
        ))
    }

    pub(crate) fn extras(
        _pid: u32,
        _created_at: u64,
    ) -> (super::Field<String>, super::Field<String>) {
        (
            super::Field::Unavailable {
                unavailable: "unavailable",
            },
            super::Field::Unavailable {
                unavailable: "unavailable",
            },
        )
    }
}

use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::error::{
    CoreError, Result, INVALID_ARGUMENT, PROCESS_IDENTITY_STALE, PROCESS_NOT_FOUND,
};

/// Hard bound on a returned page. A larger request is an argument error rather
/// than a silently clamped answer.
pub const MAX_NODES: u32 = 8192;
const MAX_IMAGE_NAME: usize = 260;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct ProcessTreeSpec {
    pub root_pid: Option<u32>,
    pub root_created_at: Option<u64>,
    pub image_name: Option<String>,
    /// Extras are collected only when requested.
    pub include_image_path: bool,
    pub include_command_line: bool,
    pub max_nodes: u32,
}

impl Default for ProcessTreeSpec {
    fn default() -> Self {
        Self {
            root_pid: None,
            root_created_at: None,
            image_name: None,
            include_image_path: false,
            include_command_line: false,
            max_nodes: MAX_NODES.min(1024),
        }
    }
}

impl ProcessTreeSpec {
    fn validate(&self) -> Result<()> {
        if self.max_nodes == 0 || self.max_nodes > MAX_NODES {
            return Err(CoreError::new(
                INVALID_ARGUMENT,
                "maxNodes must be an exact count from 1 through 8192",
            ));
        }
        if let Some(root) = self.root_pid {
            if root == 0 {
                return Err(CoreError::new(
                    INVALID_ARGUMENT,
                    "rootPid must be a real process id",
                ));
            }
        }
        if let Some(name) = &self.image_name {
            if name.is_empty() || name.len() > MAX_IMAGE_NAME {
                return Err(CoreError::new(
                    INVALID_ARGUMENT,
                    "imageName must be a bounded non-empty file name",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParentLink {
    Root,
    Verified,
    ParentExitedOrReused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Field<T> {
    Value(T),
    Unavailable { unavailable: &'static str },
}

impl Field<String> {
    pub(crate) fn denied() -> Self {
        Field::Unavailable {
            unavailable: "access-denied",
        }
    }

    pub(crate) fn missing() -> Self {
        Field::Unavailable {
            unavailable: "unavailable",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessNode {
    pub pid: u32,
    pub parent_pid: u32,
    pub parent_link: ParentLink,
    pub created_at: u64,
    pub image_name: String,
    pub depth: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_path: Option<Field<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_line: Option<Field<String>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessSnapshot {
    pub nodes: Vec<ProcessNode>,
    pub snapshot_at: u64,
    pub truncated: bool,
}

pub(crate) struct RawProcess {
    pub pid: u32,
    pub parent_pid: u32,
    pub created_at_ms: u64,
    pub image_name: String,
}

/// Verification, selection, depth and truncation over one snapshot.
///
/// `extras` runs only for a node that survives selection and is called at most
/// once per node.
pub(crate) fn build(
    raw: &[RawProcess],
    spec: &ProcessTreeSpec,
    snapshot_at: u64,
    mut extras: impl FnMut(u32, u64) -> (Field<String>, Field<String>),
) -> Result<ProcessSnapshot> {
    spec.validate()?;
    let mut by_pid: HashMap<u32, &RawProcess> = HashMap::with_capacity(raw.len());
    for process in raw {
        by_pid.insert(process.pid, process);
    }

    let link_of = |process: &RawProcess| -> ParentLink {
        if process.parent_pid == process.pid {
            return ParentLink::ParentExitedOrReused;
        }
        match by_pid.get(&process.parent_pid) {
            Some(parent) if parent.created_at_ms <= process.created_at_ms => ParentLink::Verified,
            _ => ParentLink::ParentExitedOrReused,
        }
    };

    let matched = |process: &RawProcess| match &spec.image_name {
        None => true,
        Some(wanted) => process.image_name.eq_ignore_ascii_case(wanted),
    };

    let mut selected: Vec<(u32, u32)> = Vec::new(); // (pid, depth)
    match spec.root_pid {
        Some(root) => {
            let found = match by_pid.get(&root) {
                Some(found) => *found,
                None => {
                    return Err(CoreError::new(
                        PROCESS_NOT_FOUND,
                        "no process currently has that rootPid",
                    ))
                }
            };
            if let Some(expected) = spec.root_created_at {
                if expected != found.created_at_ms {
                    return Err(CoreError::new(
                        PROCESS_IDENTITY_STALE,
                        "that rootPid now names a different process",
                    ));
                }
            }
            let mut children: HashMap<u32, Vec<&RawProcess>> = HashMap::new();
            for process in raw {
                if link_of(process) == ParentLink::Verified {
                    children
                        .entry(process.parent_pid)
                        .or_default()
                        .push(process);
                }
            }
            let mut queue: VecDeque<(&RawProcess, u32)> = VecDeque::new();
            queue.push_back((found, 0));
            while let Some((process, depth)) = queue.pop_front() {
                if matched(process) {
                    selected.push((process.pid, depth));
                }
                for child in children.get(&process.pid).into_iter().flatten() {
                    queue.push_back((child, depth + 1));
                }
            }
        }
        None => {
            // Parents precede children in this order because a verified link
            // requires parent.createdAt <= child.createdAt.
            let mut ordered: Vec<&RawProcess> = raw.iter().collect();
            ordered.sort_by_key(|process| (process.created_at_ms, process.pid));
            let mut depths: HashMap<u32, u32> = HashMap::with_capacity(raw.len());
            for process in &ordered {
                let depth = if link_of(process) == ParentLink::Verified {
                    depths
                        .get(&process.parent_pid)
                        .map(|parent| parent + 1)
                        .unwrap_or(0)
                } else {
                    0
                };
                depths.insert(process.pid, depth);
                if matched(process) {
                    selected.push((process.pid, depth));
                }
            }
        }
    }

    let truncated = selected.len() > spec.max_nodes as usize;
    selected.truncate(spec.max_nodes as usize);
    let mut nodes: Vec<ProcessNode> = Vec::with_capacity(selected.len());
    for (pid, depth) in selected {
        let process = by_pid[&pid];
        let (image_path, command_line) = if spec.include_image_path || spec.include_command_line {
            extras(pid, process.created_at_ms)
        } else {
            (Field::missing(), Field::missing())
        };
        let parent_link = if spec.root_pid == Some(pid) {
            ParentLink::Root
        } else {
            link_of(process)
        };
        nodes.push(ProcessNode {
            pid: process.pid,
            parent_pid: process.parent_pid,
            parent_link,
            created_at: process.created_at_ms,
            image_name: process.image_name.clone(),
            depth,
            image_path: spec.include_image_path.then_some(image_path),
            command_line: spec.include_command_line.then_some(command_line),
        });
    }
    Ok(ProcessSnapshot {
        nodes,
        snapshot_at,
        truncated,
    })
}

/// One snapshot through the platform implementation.
pub fn query(spec: &ProcessTreeSpec) -> Result<ProcessSnapshot> {
    spec.validate()?;
    let (raw, snapshot_at) = platform::snapshot_raw()?;
    build(&raw, spec, snapshot_at, platform::extras)
}

/// JSON envelope for the Node-API boundary. `{"ok":true,"value":…}` or
/// `{"ok":false,"error":{"code":…,"message":…}}`.
pub fn query_json(spec_json: &str) -> String {
    let fail = |code: &str, message: &str| {
        serde_json::json!({ "ok": false, "error": { "code": code, "message": message } })
            .to_string()
    };
    let spec: ProcessTreeSpec = match serde_json::from_str(spec_json) {
        Ok(spec) => spec,
        Err(_) => return fail(INVALID_ARGUMENT, "processTree arguments are not valid JSON"),
    };
    match query(&spec) {
        Ok(snapshot) => serde_json::json!({ "ok": true, "value": snapshot }).to_string(),
        Err(error) => fail(error.code(), error.message()),
    }
}

/// Open-handle count of the process `pid` whose creation time is exactly
/// `created_at` (Unix milliseconds, the snapshot's `createdAt`).
///
/// `None` when the process cannot be opened, when its creation time names a
/// different process (a reused pid), or on a platform without an owned
/// observation yet. Read-only: the process is opened for limited query access
/// and the handle is closed before returning.
pub fn handle_count(pid: u32, created_at: u64) -> Option<u32> {
    #[cfg(windows)]
    return platform::handle_count(pid, created_at);
    #[cfg(not(windows))]
    {
        let _ = (pid, created_at);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn counts_the_handles_of_an_exactly_identified_process_only() {
        let pid = std::process::id();
        let snapshot = query(&ProcessTreeSpec {
            root_pid: Some(pid),
            max_nodes: 1,
            ..ProcessTreeSpec::default()
        })
        .expect("own snapshot");
        let created_at = snapshot.nodes[0].created_at;
        assert!(handle_count(pid, created_at).expect("own handle count") > 0);
        assert_eq!(handle_count(pid, created_at + 1), None);
        assert_eq!(handle_count(0, created_at), None);
    }

    fn raw(pid: u32, parent: u32, created: u64, name: &str) -> RawProcess {
        RawProcess {
            pid,
            parent_pid: parent,
            created_at_ms: created,
            image_name: name.to_string(),
        }
    }

    fn snapshot() -> Vec<RawProcess> {
        vec![
            raw(4, 0, 100, "System"),
            raw(100, 4, 200, "shell.exe"),
            raw(200, 100, 300, "child.exe"),
            raw(300, 200, 400, "grandchild.exe"),
            // A child whose parent pid was reused by a younger process.
            raw(400, 900, 500, "orphan.exe"),
            raw(900, 4, 600, "reused-pid.exe"),
            raw(500, 100, 700, "sibling.exe"),
        ]
    }

    fn spec() -> ProcessTreeSpec {
        ProcessTreeSpec {
            max_nodes: 64,
            ..ProcessTreeSpec::default()
        }
    }

    #[test]
    fn verifies_links_and_measures_depth_from_the_root() {
        let mut spec = spec();
        spec.root_pid = Some(100);
        let built = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect("a valid tree");
        let rows: Vec<(u32, &ParentLink, u32)> = built
            .nodes
            .iter()
            .map(|node| (node.pid, &node.parent_link, node.depth))
            .collect();
        assert_eq!(
            rows,
            vec![
                (100, &ParentLink::Root, 0),
                (200, &ParentLink::Verified, 1),
                (500, &ParentLink::Verified, 1),
                (300, &ParentLink::Verified, 2),
            ]
        );
    }

    #[test]
    fn never_claims_a_parent_that_is_younger_or_absent() {
        let built = build(&snapshot(), &spec(), 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect("a valid snapshot");
        let orphan = built.nodes.iter().find(|node| node.pid == 400).unwrap();
        assert_eq!(orphan.parent_link, ParentLink::ParentExitedOrReused);
        assert_eq!(orphan.parent_pid, 900);
        assert_eq!(orphan.depth, 0);
        let system = built.nodes.iter().find(|node| node.pid == 4).unwrap();
        assert_eq!(system.parent_link, ParentLink::ParentExitedOrReused);
    }

    #[test]
    fn refuses_a_reused_root_identity_instead_of_returning_a_different_process() {
        let mut spec = spec();
        spec.root_pid = Some(900);
        spec.root_created_at = Some(1);
        let refused = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect_err("the identity does not match");
        assert_eq!(refused.code(), PROCESS_IDENTITY_STALE);
        spec.root_created_at = Some(600);
        assert!(build(&snapshot(), &spec, 1_000, |_, _| (
            Field::missing(),
            Field::missing()
        ))
        .is_ok());
        spec.root_pid = Some(4242);
        let absent = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect_err("no such process");
        assert_eq!(absent.code(), PROCESS_NOT_FOUND);
    }

    #[test]
    fn filters_by_image_name_without_dropping_descendants() {
        let mut spec = spec();
        spec.root_pid = Some(100);
        spec.image_name = Some("GRANDCHILD.EXE".to_string());
        let built = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect("a valid tree");
        assert_eq!(built.nodes.len(), 1);
        assert_eq!(built.nodes[0].pid, 300);
        assert_eq!(built.nodes[0].depth, 2);
    }

    #[test]
    fn bounds_the_page_and_reports_truncation() {
        let mut spec = spec();
        spec.root_pid = Some(100);
        spec.max_nodes = 2;
        let built = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::missing(), Field::missing())
        })
        .expect("a valid tree");
        assert_eq!(built.nodes.len(), 2);
        assert!(built.truncated);
        spec.max_nodes = 0;
        assert_eq!(
            build(&snapshot(), &spec, 1_000, |_, _| (
                Field::missing(),
                Field::missing()
            ))
            .expect_err("zero is not a page")
            .code(),
            INVALID_ARGUMENT
        );
    }

    #[test]
    fn collects_extras_only_for_selected_nodes() {
        let mut spec = spec();
        spec.root_pid = Some(200);
        spec.include_image_path = true;
        spec.include_command_line = true;
        let mut seen = Vec::new();
        let built = build(&snapshot(), &spec, 1_000, |pid, _created_at| {
            seen.push(pid);
            (Field::Value(format!("C:/{pid}.exe")), Field::denied())
        })
        .expect("a valid tree");
        assert_eq!(seen, vec![200, 300]);
        assert_eq!(
            built.nodes[0].image_path,
            Some(Field::Value("C:/200.exe".to_string()))
        );
        assert!(matches!(
            built.nodes[1].command_line,
            Some(Field::Unavailable {
                unavailable: "access-denied"
            })
        ));
        spec.include_command_line = false;
        spec.include_image_path = false;
        let plain = build(&snapshot(), &spec, 1_000, |_, _| {
            panic!("extras must not be collected")
        })
        .expect("a valid tree");
        assert!(plain.nodes.iter().all(|node| node.image_path.is_none()));
    }

    /// The Unix mirror of the Windows runtime snapshot. Linux reads `/proc`
    /// and macOS asks libproc, so this is the only test that executes either
    /// platform reader; it asserts the invariants both can prove.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn snapshots_this_process_on_unix() {
        let spec = ProcessTreeSpec {
            root_pid: Some(std::process::id()),
            include_image_path: true,
            include_command_line: true,
            max_nodes: 64,
            ..ProcessTreeSpec::default()
        };
        let built = query(&spec).expect("this process must be observable");
        assert!(built.snapshot_at > 0);
        let root = built
            .nodes
            .iter()
            .find(|node| node.pid == std::process::id())
            .expect("the selected root must be present");
        assert_eq!(root.parent_link, ParentLink::Root);
        assert_eq!(root.depth, 0);
        assert!(root.created_at > 0);
        assert!(!root.image_name.is_empty());
        // `/proc/<pid>/exe` and `proc_pidpath` both answer for this process.
        assert!(root.image_path.is_some());
        if cfg!(target_os = "linux") {
            // macOS reports the command line as unavailable by design.
            assert!(root.command_line.is_some());
        }

        let by_pid: std::collections::HashMap<u32, &ProcessNode> =
            built.nodes.iter().map(|node| (node.pid, node)).collect();
        for node in &built.nodes {
            if node.pid == std::process::id() {
                continue;
            }
            assert!(matches!(
                node.parent_link,
                ParentLink::Verified | ParentLink::ParentExitedOrReused
            ));
            if node.parent_link != ParentLink::Verified {
                continue;
            }
            let parent = by_pid
                .get(&node.parent_pid)
                .expect("a verified parent is selected");
            assert_eq!(node.depth, parent.depth + 1);
            assert!(parent.created_at <= node.created_at);
        }
    }

    #[test]
    #[cfg(windows)]
    fn snapshots_this_process_with_a_measurable_identity() {
        let spec = ProcessTreeSpec {
            root_pid: Some(std::process::id()),
            include_image_path: true,
            include_command_line: true,
            max_nodes: 16,
            ..ProcessTreeSpec::default()
        };
        let built = query(&spec).expect("this process must be observable");
        assert!(built.snapshot_at > 0);
        assert!(!built.truncated);
        // Other tests in this binary spawn children concurrently, so the
        // selected set is never a fixed size. Assert the invariants instead.
        let root = built
            .nodes
            .iter()
            .find(|node| node.pid == std::process::id())
            .expect("the selected root must be present");
        assert_eq!(root.parent_link, ParentLink::Root);
        assert_eq!(root.depth, 0);
        assert!(root.created_at > 0);
        assert!(!root.image_name.is_empty());
        assert!(root.image_path.is_some());
        assert!(root.command_line.is_some());

        let by_pid: std::collections::HashMap<u32, &ProcessNode> =
            built.nodes.iter().map(|node| (node.pid, node)).collect();
        for node in &built.nodes {
            if node.pid == std::process::id() {
                continue;
            }
            assert!(matches!(
                node.parent_link,
                ParentLink::Verified | ParentLink::ParentExitedOrReused
            ));
            if node.parent_link != ParentLink::Verified {
                continue;
            }
            let parent = by_pid
                .get(&node.parent_pid)
                .expect("a verified parent is selected");
            assert_eq!(node.parent_pid, parent.pid);
            assert_eq!(node.depth, parent.depth + 1);
            assert!(parent.created_at <= node.created_at);
        }
    }

    #[test]
    fn serializes_the_declared_wire_shape() {
        let mut spec = spec();
        spec.root_pid = Some(4);
        spec.include_image_path = true;
        let built = build(&snapshot(), &spec, 1_000, |_, _| {
            (Field::denied(), Field::missing())
        })
        .expect("a valid tree");
        let json = serde_json::to_value(&built).expect("serializable");
        assert_eq!(json["snapshotAt"], 1_000);
        assert_eq!(json["truncated"], false);
        assert_eq!(json["nodes"][0]["parentLink"], "root");
        assert_eq!(json["nodes"][0]["createdAt"], 100);
        assert_eq!(
            json["nodes"][0]["imagePath"]["unavailable"],
            "access-denied"
        );
        assert!(json["nodes"][0].get("commandLine").is_none());
    }
}
