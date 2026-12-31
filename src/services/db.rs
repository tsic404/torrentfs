//! State-database boundary for the service and FUSE layers.
//!
//! `TorrentDb` is the full database surface those layers depend on: the
//! domain repository traits plus the transactional and aggregate operations
//! that have no repository counterpart. The SQLite implementation lives in
//! `infrastructure::db`; nothing above the boundary names it.

use std::sync::{Arc, Mutex};

use crate::domain::repository::{FileRepository, TorrentRepository};
use crate::domain::types::{
    DbError, FileEntry, InsertTorrentOutcome, MoveOverwriteResult, Torrent,
};

/// Shared handle to the state database behind the [`TorrentDb`] boundary.
pub type DbHandle = Arc<Mutex<dyn TorrentDb>>;

pub trait TorrentDb: TorrentRepository + FileRepository + Send {
    fn total_changes(&self) -> u64;

    #[allow(clippy::too_many_arguments)]
    fn insert_torrent_with_files_and_data(
        &mut self,
        source_path: &str,
        name: &str,
        filename: &str,
        total_size: i64,
        info_hash: &str,
        file_count: i64,
        files: &[FileEntry],
        data: &[u8],
    ) -> Result<InsertTorrentOutcome, DbError>;

    fn move_torrent_replacing(
        &mut self,
        source_filename: &str,
        source_path: &str,
        dest_filename: &str,
        dest_path: &str,
    ) -> Result<MoveOverwriteResult, DbError>;

    fn count_unique_info_hashes(&self) -> Result<i64, DbError>;

    fn get_torrents_by_source_path_prefix(
        &self,
        source_path: &str,
    ) -> Result<Vec<Torrent>, DbError>;

    /// `(file row id, info_hash, content id)` of one source row's files in
    /// file order. The position in the returned rows is the metadata ordinal
    /// the read path uses as `file_index`.
    fn file_identities_for_source(
        &self,
        source_id: i64,
    ) -> Result<Vec<(i64, String, i64)>, DbError>;
}
