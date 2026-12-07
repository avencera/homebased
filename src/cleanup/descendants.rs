//! Descendants of a run's workload child, recorded while the run is alive
//!
//! A process that leaves the child's process group and drops the run marker is
//! tied to the run only by ancestry. Codex, for one, starts each MCP server in
//! its own process group with a scrubbed environment. Ancestry is lost once a
//! parent exits and its children are reparented, so the worker records the tree
//! while it is intact and hands the record to [`super::sweep_run`]
//!
//! A process running a homebased executable bounds the tree. A run may start
//! a daemon (`homebased daemon start` from a task), and that daemon, its
//! workers, and their workloads must outlive the run. Executables are compared
//! by file name, so a development build or a binary an update replaced still
//! bounds the tree, and a process whose executable cannot be read is treated as
//! a boundary

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use nix::unistd::Pid;
use tracing::warn;

use super::{ProcessIdentity, ProcessInfo, Read, os};

/// Process inspection needed by [`DescendantTracker`], injectable for unit tests
trait DescendantSource {
    fn direct_children(&mut self, pid: Pid) -> io::Result<Option<Vec<Pid>>>;
    fn list_pids(&mut self) -> io::Result<Vec<Pid>>;
    fn process_info(&mut self, pid: Pid) -> Read<ProcessInfo>;
    fn executable_path(&mut self, pid: Pid) -> Option<PathBuf>;
}

struct OsDescendantSource;

impl DescendantSource for OsDescendantSource {
    fn direct_children(&mut self, pid: Pid) -> io::Result<Option<Vec<Pid>>> {
        os::direct_children(pid)
    }

    fn list_pids(&mut self) -> io::Result<Vec<Pid>> {
        os::list_pids()
    }

    fn process_info(&mut self, pid: Pid) -> Read<ProcessInfo> {
        os::process_info(pid)
    }

    fn executable_path(&mut self, pid: Pid) -> Option<PathBuf> {
        os::executable_path(pid)
    }
}

/// Running processes that descended from one workload child
#[derive(Debug)]
pub struct DescendantTracker {
    root: ProcessIdentity,
    /// Executable file name whose processes, and their descendants, are never
    /// recorded; `None` when it is unknown, which records nothing
    boundary: Option<OsString>,
    recorded: BTreeSet<ProcessIdentity>,
}

impl DescendantTracker {
    /// Track the descendants of `root`, the workload child, up to any process
    /// running an executable with this one's file name
    #[must_use]
    pub fn new(root: ProcessIdentity) -> Self {
        let own = std::env::current_exe();
        let boundary = own.as_deref().ok().and_then(executable_name);
        if boundary.is_none() {
            warn!(%root, ?own, "own executable name unknown; run descendants are not recorded");
        }
        Self::with_boundary(root, boundary)
    }

    pub(crate) fn with_boundary(root: ProcessIdentity, boundary: Option<OsString>) -> Self {
        Self {
            root,
            boundary,
            recorded: BTreeSet::new(),
        }
    }

    /// Descendants that were still running at the last observation
    #[must_use]
    pub fn recorded(&self) -> &BTreeSet<ProcessIdentity> {
        &self.recorded
    }

    /// The recorded descendants for [`super::sweep_run`], each checked against
    /// the boundary again, since a process recorded between fork and exec may
    /// have become a homebased process since
    #[must_use]
    pub fn into_adopted(self) -> BTreeSet<ProcessIdentity> {
        let mut source = OsDescendantSource;
        self.recorded
            .iter()
            .copied()
            .filter(|identity| !self.is_boundary_with(identity.pid, &mut source))
            .collect()
    }

    /// Record the current descendants and forget recorded ones that exited
    ///
    /// A failed read keeps the previous record, and the next observation retries
    pub fn observe(&mut self) {
        if let Err(error) = self.try_observe() {
            warn!(root = %self.root, "record run descendants: {error}");
        }
    }

    /// Final pre-cleanup observation using a full process-table pass
    ///
    /// Runs once right before group teardown so a child skipped by a concurrent
    /// sibling exit during Linux `/proc/<tid>/children` iteration cannot escape
    /// cleanup while its tree is still intact
    pub fn observe_final(&mut self) {
        let mut source = OsDescendantSource;
        if let Err(error) = self.try_observe_full_with(&mut source) {
            warn!(root = %self.root, "record final run descendants: {error}");
        }
    }

    fn try_observe(&mut self) -> io::Result<()> {
        let mut source = OsDescendantSource;
        self.try_observe_with(&mut source)
    }

    fn try_observe_with(&mut self, source: &mut impl DescendantSource) -> io::Result<()> {
        if self.try_observe_tree_with(source)? {
            return Ok(());
        }
        self.try_observe_full_with(source)
    }

    /// Walk only `root` and `recorded` via direct-child listings, avoiding a
    /// host-wide process table scan
    fn try_observe_tree_with(&mut self, source: &mut impl DescendantSource) -> io::Result<bool> {
        let mut next_recorded = BTreeSet::new();
        for &identity in &self.recorded {
            if matches!(source.process_info(identity.pid), Read::Found(info) if info.start == identity.start)
            {
                next_recorded.insert(identity);
            }
        }
        let root_alive = matches!(
            source.process_info(self.root.pid),
            Read::Found(info) if info.start == self.root.start
        );

        // expanding recorded processes too catches what an orphaned descendant starts
        let mut parents: Vec<ProcessIdentity> = next_recorded.iter().copied().collect();
        if root_alive {
            parents.push(self.root);
        }
        let mut expanded: BTreeSet<Pid> = parents.iter().map(|parent| parent.pid).collect();

        while let Some(parent) = parents.pop() {
            let Some(children) = source.direct_children(parent.pid)? else {
                return Ok(false);
            };
            // skip children if the parent PID was reused by a different process;
            // an exited parent (`Gone`/`Exited`) still keeps children just observed
            if matches!(source.process_info(parent.pid), Read::Found(info) if info.start != parent.start)
            {
                continue;
            }
            for child_pid in children {
                if child_pid == self.root.pid {
                    continue;
                }
                let Read::Found(info) = source.process_info(child_pid) else {
                    continue;
                };
                // confirm the PID still belongs to a child of `parent`, so a
                // reused PID from an unrelated tree is never recorded
                if info.ppid != parent.pid {
                    continue;
                }
                let child = ProcessIdentity {
                    pid: child_pid,
                    start: info.start,
                };
                // a child cannot start before its parent, so an older process
                // under a reused parent PID was read from a different tree
                if child.start < parent.start
                    || next_recorded.contains(&child)
                    || self.is_boundary_with(child.pid, source)
                {
                    continue;
                }
                next_recorded.insert(child);
                if expanded.insert(child.pid) {
                    parents.push(child);
                }
            }
        }
        self.recorded = next_recorded;
        Ok(true)
    }

    /// Fallback host-wide process table scan when the kernel lacks direct-child
    /// listing
    fn try_observe_full_with(&mut self, source: &mut impl DescendantSource) -> io::Result<()> {
        let mut live = BTreeMap::new();
        for pid in source.list_pids()? {
            if let Read::Found(info) = source.process_info(pid) {
                live.insert(pid, info);
            }
        }
        let running = |identity: &ProcessIdentity| {
            live.get(&identity.pid)
                .is_some_and(|info| info.start == identity.start)
        };

        // a recorded process stays recorded after its parent exits and it is
        // reparented, which is exactly when only this record ties it to the run
        self.recorded.retain(running);

        let mut children: BTreeMap<Pid, Vec<ProcessIdentity>> = BTreeMap::new();
        for (pid, info) in &live {
            children
                .entry(info.ppid)
                .or_default()
                .push(ProcessIdentity {
                    pid: *pid,
                    start: info.start,
                });
        }

        // expanding recorded processes too catches what an orphaned descendant starts
        let mut parents: Vec<ProcessIdentity> = self.recorded.iter().copied().collect();
        if running(&self.root) {
            parents.push(self.root);
        }
        while let Some(parent) = parents.pop() {
            for child in children.remove(&parent.pid).unwrap_or_default() {
                // a child cannot start before its parent, so an older process
                // under a reused parent PID was read from a different tree
                if child.start < parent.start
                    || self.recorded.contains(&child)
                    || self.is_boundary_with(child.pid, source)
                {
                    continue;
                }
                self.recorded.insert(child);
                parents.push(child);
            }
        }
        Ok(())
    }

    fn is_boundary_with(&self, pid: Pid, source: &mut impl DescendantSource) -> bool {
        let Some(boundary) = &self.boundary else {
            return true;
        };
        source
            .executable_path(pid)
            .as_deref()
            .and_then(executable_name)
            .is_none_or(|name| name == *boundary)
    }
}

/// File name of an executable, without the ` (deleted)` that Linux appends
/// once an update replaces the file
fn executable_name(path: &Path) -> Option<OsString> {
    let name = path.file_name()?.as_bytes();
    let name = name.strip_suffix(b" (deleted)").unwrap_or(name);
    Some(OsStr::from_bytes(name).to_os_string())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io;
    use std::path::PathBuf;

    use nix::unistd::Pid;

    use super::{DescendantSource, DescendantTracker};
    use crate::cleanup::{ProcessIdentity, ProcessInfo, ProcessName, ProcessStartTime, Read};

    struct FakeTree {
        procs: BTreeMap<Pid, (ProcessInfo, PathBuf)>,
        children: BTreeMap<Pid, Vec<Pid>>,
        list_calls: usize,
        inspected: BTreeSet<Pid>,
    }

    impl FakeTree {
        fn new() -> Self {
            Self {
                procs: BTreeMap::new(),
                children: BTreeMap::new(),
                list_calls: 0,
                inspected: BTreeSet::new(),
            }
        }

        fn add(&mut self, pid: i32, ppid: i32, start: u64, exe: &str) -> ProcessIdentity {
            let pid = Pid::from_raw(pid);
            let ppid = Pid::from_raw(ppid);
            let info = ProcessInfo {
                start: ProcessStartTime::from_raw(start),
                ppid,
                pgid: pid,
                uid: 1000,
                name: ProcessName::new(b"proc"),
            };
            self.procs.insert(pid, (info, PathBuf::from(exe)));
            self.children.entry(ppid).or_default().push(pid);
            ProcessIdentity {
                pid,
                start: info.start,
            }
        }
    }

    impl DescendantSource for FakeTree {
        fn direct_children(&mut self, pid: Pid) -> io::Result<Option<Vec<Pid>>> {
            Ok(Some(self.children.get(&pid).cloned().unwrap_or_default()))
        }

        fn list_pids(&mut self) -> io::Result<Vec<Pid>> {
            self.list_calls += 1;
            Ok(self.procs.keys().copied().collect())
        }

        fn process_info(&mut self, pid: Pid) -> Read<ProcessInfo> {
            self.inspected.insert(pid);
            match self.procs.get(&pid) {
                Some((info, _)) => Read::Found(*info),
                None => Read::Gone,
            }
        }

        fn executable_path(&mut self, pid: Pid) -> Option<PathBuf> {
            self.procs.get(&pid).map(|(_, path)| path.clone())
        }
    }

    #[test]
    fn tree_walk_tracks_nested_descendants_without_listing_or_inspecting_unrelated_pids() {
        let mut tree = FakeTree::new();
        let root = tree.add(100, 1, 10, "/usr/bin/agent");
        let child = tree.add(101, 100, 11, "/usr/bin/node");
        let grandchild = tree.add(102, 101, 12, "/usr/bin/mcp");
        let boundary = tree.add(103, 100, 13, "/usr/local/bin/homebased");
        let under_boundary = tree.add(104, 103, 14, "/usr/bin/worker");
        let unrelated = tree.add(999, 1, 5, "/usr/bin/other");

        let mut tracker = DescendantTracker::with_boundary(root, Some("homebased".into()));
        tracker.try_observe_with(&mut tree).unwrap();

        assert_eq!(tree.list_calls, 0, "must not scan the full process table");
        assert!(!tree.inspected.contains(&unrelated.pid));
        assert!(!tree.inspected.contains(&under_boundary.pid));
        assert!(tracker.recorded().contains(&child));
        assert!(tracker.recorded().contains(&grandchild));
        assert!(!tracker.recorded().contains(&boundary));
        assert!(!tracker.recorded().contains(&under_boundary));
        assert!(!tracker.recorded().contains(&unrelated));
    }

    #[test]
    fn tree_walk_skips_reused_child_pid_from_another_parent() {
        let mut tree = FakeTree::new();
        let root = tree.add(100, 1, 10, "/usr/bin/agent");
        // simulate PID 200 being returned by direct_children(100) before reuse
        // by an unrelated process under parent 500 with a newer start time
        let reused = tree.add(200, 500, 20, "/usr/bin/unrelated");
        tree.children.entry(root.pid).or_default().push(reused.pid);

        let mut tracker = DescendantTracker::with_boundary(root, Some("homebased".into()));
        tracker.try_observe_with(&mut tree).unwrap();

        assert!(
            !tracker.recorded().contains(&reused),
            "reused child PID under a different parent must never be recorded"
        );
    }
}
