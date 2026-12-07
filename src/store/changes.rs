//! Commit detection for the daemon's store connection
//!
//! The daemon's poll loops sleep until the database changes. The store actor
//! learns of its own writes from [`Store::total_changes`], and of every other
//! connection's commits, such as a task worker's exit, from a [`CommitWatch`]

use std::path::PathBuf;
use std::time::SystemTime;

use crate::error::AppError;

use super::Store;

/// Commits other connections made, as far as this connection has seen
///
/// SQLite's `data_version` moves only when another connection commits, so an
/// unchanged value means every change since the last read came from this
/// connection, which [`Store::total_changes`] counts
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DataVersion(i64);

/// The WAL file's modification time and length
///
/// Every commit appends frames to the WAL, so a commit by any connection
/// changes this. Reading it takes no SQLite lock, unlike `data_version`,
/// which starts a read transaction
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalStamp {
    modified: SystemTime,
    len: u64,
}

/// How closely a [`CommitWatch`] looks
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Look {
    /// Read `data_version` only when the WAL changed since the last read
    ///
    /// A commit whose frames reached the WAL before that read but which
    /// SQLite published after it leaves the WAL as read, so this can miss
    /// it until the next [`Look::Version`]
    WalChange,
    /// Always read `data_version`, which sees every published commit
    Version,
}

/// Tells whether another connection committed since the last look
///
/// A [`Look::WalChange`] costs one `stat` while the database is idle, and a
/// [`Look::Version`] one read transaction
pub(crate) struct CommitWatch {
    /// The WAL of the watched database; `None` for an in-memory one
    wal: Option<PathBuf>,
    /// The WAL as of the last `data_version` read
    stamp: Option<WalStamp>,
    /// `None` until a read succeeds
    seen: Option<DataVersion>,
}

impl CommitWatch {
    /// Start watching `store`'s database from its current state
    pub(crate) fn new(store: &Store) -> Self {
        let wal = store
            .conn
            .path()
            .filter(|path| !path.is_empty())
            .map(|path| PathBuf::from(format!("{path}-wal")));
        let mut watch = Self {
            wal,
            stamp: None,
            seen: None,
        };
        // a failed first read leaves `seen` empty, so the next look starts over
        let _ = watch.foreign_commit(store, Look::Version);
        watch
    }

    /// Whether another connection committed since the last call, as far as
    /// `look` can tell
    ///
    /// The stamp is read before `data_version`, so a commit landing between
    /// the two moves `data_version` now or the stamp at the next look
    pub(crate) fn foreign_commit(&mut self, store: &Store, look: Look) -> Result<bool, AppError> {
        let stamp = self.wal.as_deref().and_then(|wal| {
            let metadata = std::fs::metadata(wal).ok()?;
            Some(WalStamp {
                modified: metadata.modified().ok()?,
                len: metadata.len(),
            })
        });
        if look == Look::WalChange && self.seen.is_some() && stamp.is_some() && stamp == self.stamp
        {
            return Ok(false);
        }
        let version = store.data_version()?;
        self.stamp = stamp;
        Ok(self
            .seen
            .replace(version)
            .is_some_and(|seen| seen != version))
    }
}

impl Store {
    /// Rows this connection has inserted, updated or deleted since it opened,
    /// including rows a later rollback undid
    pub(crate) fn total_changes(&self) -> u64 {
        self.conn.total_changes()
    }

    /// The version other connections' commits move
    fn data_version(&self) -> Result<DataVersion, AppError> {
        Ok(DataVersion(self.conn.pragma_query_value(
            None,
            "data_version",
            |row| row.get(0),
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::{CommitWatch, Look};
    use crate::store::Store;

    #[test]
    fn a_watch_reports_only_another_connections_commits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let watcher = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        let mut watch = CommitWatch::new(&watcher);
        let changes = watcher.total_changes();
        let insert = |store: &Store, id: &str| {
            store
                .conn
                .execute(
                    "INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason)
                     VALUES ('task', ?1, 'x', 0, 'age')",
                    [id],
                )
                .unwrap();
        };
        assert!(!watch.foreign_commit(&watcher, Look::WalChange).unwrap());

        insert(&watcher, "a");
        assert!(!watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        assert_eq!(watcher.total_changes(), changes + 1);

        insert(&other, "b");
        assert!(watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        assert!(!watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        assert_eq!(watcher.total_changes(), changes + 1);

        // an own commit right after a foreign one hides neither
        insert(&other, "c");
        insert(&watcher, "d");
        assert!(watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        assert!(!watch.foreign_commit(&watcher, Look::WalChange).unwrap());
    }

    #[test]
    fn a_version_look_sees_a_commit_published_after_its_wal_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let watcher = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        let mut watch = CommitWatch::new(&watcher);
        let seen = watch.seen;
        other
            .conn
            .execute(
                "INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason)
                 VALUES ('task', 'a', 'x', 0, 'age')",
                [],
            )
            .unwrap();
        // as when a look reads the WAL after the commit's frames land but
        // reads `data_version` before SQLite publishes the commit
        assert!(watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        watch.seen = seen;

        assert!(!watch.foreign_commit(&watcher, Look::WalChange).unwrap());
        assert!(watch.foreign_commit(&watcher, Look::Version).unwrap());
        assert!(!watch.foreign_commit(&watcher, Look::Version).unwrap());
    }
}
