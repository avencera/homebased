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

/// Tells whether another connection committed since the last look
///
/// It rereads `data_version` only when the WAL file changed, so an idle
/// database costs one `stat` per look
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
        let _ = watch.foreign_commit(store);
        watch
    }

    /// Whether another connection committed since the last call
    ///
    /// The stamp is read before `data_version`, so a commit landing between
    /// the two moves `data_version` now or the stamp at the next look
    pub(crate) fn foreign_commit(&mut self, store: &Store) -> Result<bool, AppError> {
        let stamp = self.wal.as_deref().and_then(|wal| {
            let metadata = std::fs::metadata(wal).ok()?;
            Some(WalStamp {
                modified: metadata.modified().ok()?,
                len: metadata.len(),
            })
        });
        if self.seen.is_some() && stamp.is_some() && stamp == self.stamp {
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
    use super::CommitWatch;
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
        assert!(!watch.foreign_commit(&watcher).unwrap());

        insert(&watcher, "a");
        assert!(!watch.foreign_commit(&watcher).unwrap());
        assert_eq!(watcher.total_changes(), changes + 1);

        insert(&other, "b");
        assert!(watch.foreign_commit(&watcher).unwrap());
        assert!(!watch.foreign_commit(&watcher).unwrap());
        assert_eq!(watcher.total_changes(), changes + 1);

        // an own commit right after a foreign one hides neither
        insert(&other, "c");
        insert(&watcher, "d");
        assert!(watch.foreign_commit(&watcher).unwrap());
        assert!(!watch.foreign_commit(&watcher).unwrap());
    }
}
