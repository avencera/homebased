//! Commit detection for the daemon's store connection
//!
//! The daemon's poll loops sleep until the database changes. The store actor
//! learns of its own writes from [`Store::total_changes`], and of every other
//! connection's commits, such as a task worker's exit, from
//! [`Store::data_version`]

use crate::error::AppError;

use super::Store;

/// Commits other connections made, as far as this connection has seen
///
/// SQLite's `data_version` moves only when another connection commits, so an
/// unchanged value means every change since the last read came from this
/// connection, which [`Store::total_changes`] counts
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DataVersion(i64);

impl Store {
    /// Rows this connection has inserted, updated or deleted since it opened,
    /// including rows a later rollback undid
    pub(crate) fn total_changes(&self) -> u64 {
        self.conn.total_changes()
    }

    /// The version other connections' commits move
    ///
    /// It reads the WAL index header from shared memory, so it costs a few
    /// lock syscalls and no page reads
    pub(crate) fn data_version(&self) -> Result<DataVersion, AppError> {
        Ok(DataVersion(self.conn.pragma_query_value(
            None,
            "data_version",
            |row| row.get(0),
        )?))
    }
}

#[cfg(test)]
mod tests {
    use crate::store::Store;

    #[test]
    fn data_version_moves_only_for_another_connections_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let watcher = Store::open(&path).unwrap();
        let other = Store::open(&path).unwrap();
        let start = watcher.data_version().unwrap();
        let changes = watcher.total_changes();

        watcher
            .conn
            .execute("INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason) VALUES ('task', 'a', 'x', 0, 'age')", [])
            .unwrap();
        assert_eq!(watcher.data_version().unwrap(), start);
        assert_eq!(watcher.total_changes(), changes + 1);

        other
            .conn
            .execute("INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason) VALUES ('task', 'b', 'x', 0, 'age')", [])
            .unwrap();
        assert_ne!(watcher.data_version().unwrap(), start);
        assert_eq!(watcher.total_changes(), changes + 1);
    }
}
