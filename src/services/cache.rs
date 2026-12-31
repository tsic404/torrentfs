//! Piece-cache boundary for the service and FUSE layers.
//!
//! `PieceCache` is the cache surface those layers use: piece I/O, metadata,
//! statistics and purge hooks. The disk-backed implementation lives in
//! `infrastructure::cache`; callers depend only on this trait.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::error::TorrentResult;
use crate::infrastructure::cache::InfohashCacheStats;

/// Shared handle to the piece cache behind the [`PieceCache`] boundary.
pub type CacheHandle = Arc<Mutex<dyn PieceCache>>;

pub trait PieceCache: Send {
    fn record_access(&mut self, piece_key: &str) -> TorrentResult<()>;
    fn add_piece(&mut self, piece_key: &str, size: u64) -> TorrentResult<()>;
    fn register_incomplete_piece(&mut self, piece_key: &str, size: u64) -> TorrentResult<()>;
    fn piece_path(&self, piece_key: &str) -> Option<PathBuf>;
    fn ensure_piece_dir(&self, piece_key: &str) -> TorrentResult<PathBuf>;
    fn read_piece_range(&self, piece_key: &str, offset: u64, size: usize)
        -> TorrentResult<Vec<u8>>;
    fn has_piece(&self, piece_key: &str) -> bool;
    fn piece_metadata_size(&self, piece_key: &str) -> Option<u64>;
    fn piece_hit_count(&self, piece_key: &str) -> u64;
    fn is_piece_verified(&self, piece_key: &str) -> bool;
    fn is_piece_available(&self, piece_key: &str) -> bool;
    fn is_piece_incomplete(&self, piece_key: &str) -> bool;
    fn unverified_pieces(&self) -> Vec<String>;
    fn mark_verified(&mut self, piece_key: &str);
    fn delete_piece(&mut self, piece_key: &str) -> TorrentResult<()>;
    fn pieces_dir_for(&self, info_hash: &str) -> Option<PathBuf>;
    fn drop_infohash_state_if_absent(&mut self, info_hash: &str) -> bool;
    fn has_piece_on_disk(&self, piece_key: &str) -> bool;
    fn piece_on_disk_at_least(&self, piece_key: &str, expected: u64) -> bool;
    fn current_size(&self) -> u64;
    fn max_cache_size(&self) -> u64;
    fn get_all_infohashes(&self) -> Vec<String>;
    fn get_cache_stats_by_infohash(&self, info_hash: &str) -> InfohashCacheStats;
    fn flush(&mut self) -> TorrentResult<()>;
    fn hit_count(&self) -> u64;
    fn miss_count(&self) -> u64;
    fn eviction_count(&self) -> u64;
}
