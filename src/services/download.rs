//! DownloadService — orchestrates download operations through the DownloadEngine.
//!
//! Wraps the [`DownloadEngine`] actor and exposes a clean API for the FUSE
//! layer.  There is no big `Arc<Mutex<DownloadManager>>` lock and no
//! `try_lock` hack: blocking reads go through the engine's command channel,
//! and non-blocking `.stats` reads use the engine's shared snapshot.

use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::error::{TorrentError, TorrentResult};
use crate::infrastructure::cache::CacheManager;
use crate::infrastructure::config::TorrentfsConfig;
use crate::infrastructure::download::{
    DownloadEngine, PieceStatus, PieceStore, SessionStats, TorrentStatus, WaitingReads,
};
use crate::infrastructure::metadata::TorrentInfo;
use crate::infrastructure::metrics::Metrics;

pub struct DownloadService {
    engine: Arc<DownloadEngine>,
    cache_manager: Arc<Mutex<CacheManager>>,
    metrics: Arc<Metrics>,
}

impl DownloadService {
    pub fn new(cache_dir: &Path, config: &TorrentfsConfig) -> TorrentResult<Self> {
        Self::new_with_metrics(cache_dir, config, Arc::new(Metrics::new()))
    }

    pub fn new_with_metrics(
        cache_dir: &Path,
        config: &TorrentfsConfig,
        metrics: Arc<Metrics>,
    ) -> TorrentResult<Self> {
        let engine = DownloadEngine::new_with_metrics(cache_dir, config, metrics.clone())?;
        let cache_manager = engine.cache_manager();
        Ok(Self {
            engine: Arc::new(engine),
            cache_manager,
            metrics,
        })
    }

    /// Shared observability counters.
    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }
    /// Ensure a lightweight handle exists for the given torrent info.
    ///
    /// Fire-and-forget: the handle is created on the engine thread eventually
    /// (in upload_mode, so no pieces are requested), but this call returns
    /// immediately.  The FUSE release path depends on this — a torrent write
    /// must never block the single-threaded FUSE dispatch loop on a busy
    /// download, and the handle is re-created lazily on first read anyway.
    pub fn ensure_handle_lightweight(&self, info: Arc<TorrentInfo>) -> TorrentResult<()> {
        self.engine.ensure_handle_async(info)
    }

    /// Remove a torrent handle from the download engine session and clear
    /// its scheduler state.  Call only when the last DB reference to the
    /// info_hash is deleted.
    pub fn remove_handle(&self, info_hash: &str) -> TorrentResult<()> {
        self.engine.remove_handle(info_hash)
    }

    /// Merge trackers from a duplicate-info_hash torrent into the existing
    /// handle. Fire-and-forget: the engine checks the
    /// private flag and skips the merge for private torrents (PT isolation).
    /// Call this from `add_torrent` when a duplicate info_hash is detected.
    pub fn merge_trackers(&self, info: Arc<TorrentInfo>) -> TorrentResult<()> {
        self.engine.merge_trackers(info)
    }

    /// Non-blocking private-flag check for `.stats`.
    pub fn try_is_private(&self, info_hash: &str) -> Option<bool> {
        self.engine.try_is_private(info_hash)
    }

    /// Non-blocking tracker list (`url` + `tier`) for `.stats`.
    pub fn try_trackers(&self, info_hash: &str) -> Option<Vec<crate::TrackerEntry>> {
        self.engine.try_trackers(info_hash)
    }

    /// Non-blocking "swarm empty for N seconds" check for `.stats`.
    pub fn try_empty_swarm_secs(&self, info_hash: &str) -> Option<u64> {
        self.engine.try_empty_swarm_secs(info_hash)
    }

    /// Non-blocking parked-read state for `.stats`: how long the oldest read of
    /// this torrent has been waiting and how many are parked, from one engine
    /// snapshot entry (or `None` when no read is parked).
    pub fn try_waiting_reads(&self, info_hash: &str) -> Option<WaitingReads> {
        self.engine.try_waiting_reads(info_hash)
    }

    /// Non-blocking "a connected seeder has delivered nothing for N seconds
    /// while a read waited" check for `.stats`.
    pub fn try_slow_swarm_secs(&self, info_hash: &str) -> Option<u64> {
        self.engine.try_slow_swarm_secs(info_hash)
    }

    /// Query the current tracker list on a torrent handle.
    /// Synchronous. Used by tests to verify PT isolation.
    #[cfg(test)]
    pub fn get_trackers(&self, info_hash: &str) -> TorrentResult<Vec<crate::TrackerEntry>> {
        self.engine.get_trackers(info_hash)
    }

    /// Park the torrent's handle in libtorrent's paused state.  Regression
    /// carriers use it to stage the state a late disk-error pause leaves
    /// behind; no product path pauses a torrent.
    #[doc(hidden)]
    pub fn pause_torrent_for_test(&self, info_hash: &str) -> TorrentResult<()> {
        self.engine.pause_torrent_for_test(info_hash)
    }

    /// Clear the torrent's paused state without replacing the handle.
    /// Regression carriers use it to reach what a resumed disk-error pause
    /// leaves behind; no product path pauses a torrent.
    #[doc(hidden)]
    pub fn resume_torrent_for_test(&self, info_hash: &str) -> TorrentResult<()> {
        self.engine.resume_torrent_for_test(info_hash)
    }

    /// Read a range of bytes from a specific file within a torrent.
    pub fn read_file_range(
        &self,
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<Vec<u8>> {
        self.engine.read_file_range(info, file_index, offset, size)
    }

    /// Snapshot cached session stats — safe to call from FUSE handlers
    /// without blocking on the libtorrent session FFI.
    pub fn snapshot_stats(&self) -> SessionStats {
        self.engine.snapshot_stats()
    }

    /// Worst-case seconds a single blocking read may block its caller before
    /// returning.  The FUSE deferred-read deadline derives from this budget.
    pub fn read_wait_budget_secs(&self) -> u64 {
        self.engine.read_wait_budget_secs()
    }

    /// Configured no-seeder piece-wait window (seconds).  `.stats` sizes its
    /// empty-swarm health grace from this.
    pub fn no_seeder_read_timeout_secs(&self) -> u64 {
        self.engine.no_seeder_read_timeout_secs()
    }

    /// Get the CacheManager shared with the download session.
    pub fn get_cache_manager(&self) -> Option<Arc<Mutex<CacheManager>>> {
        Some(self.cache_manager.clone())
    }

    /// Non-blocking torrent status for `.stats`.
    pub fn try_query_torrent_status(&self, info_hash: &str) -> Option<TorrentStatus> {
        self.engine.try_torrent_status(info_hash)
    }

    /// Non-blocking piece status for `.stats`: returns `(piece_length, statuses)`.
    pub fn try_get_pieces_status(&self, info_hash: &str) -> Option<(u64, Vec<PieceStatus>)> {
        self.engine.try_pieces_status(info_hash)
    }

    /// Check whether all piece files needed for a file range exist on disk.
    ///
    /// Uses only the CacheManager (no engine round-trip), so it's safe to call
    /// from the FUSE thread while a background download is running.
    pub fn pieces_on_disk(
        &self,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<bool> {
        let cache = self
            .cache_manager
            .lock()
            .map_err(|_| TorrentError::Unknown {
                code: -1,
                message: "Cache lock poisoned".to_string(),
            })?;
        PieceStore::pieces_on_disk(&cache, info, file_index, offset, size)
    }

    /// Serve a range from the L2 disk piece cache on the caller's thread.
    ///
    /// This is the C-4.1.2 precheck plus synchronous cache read: it consults
    /// only the cache and the piece files, never the engine or the network.
    /// `Miss` means the caller must take the deferred download path.
    pub fn read_cached_range(
        &self,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<crate::infrastructure::download::CachedRangeRead> {
        let store = PieceStore::new(self.cache_manager.clone());
        store.read_cached_range(info, file_index, offset, size)
    }

    /// Blocking read of a file range, driving the piece download if needed.
    ///
    /// The download happens on the engine thread (which owns the session and
    /// handles); this call blocks until the pieces are downloaded and the data
    /// is returned.  Call this from a dedicated worker thread, NOT the FUSE
    /// dispatch loop.
    pub fn read_file_range_blocking(
        &self,
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<Vec<u8>> {
        self.engine.read_file_range(info, file_index, offset, size)
    }

    /// Stop the download engine (aborts in-flight reads and joins the thread).
    pub fn shutdown(&self) {
        self.engine.shutdown();
    }

    /// Stop the download engine, waiting at most `grace` for its thread.
    ///
    /// Returns `false` when the engine thread did not exit in time and was
    /// abandoned — the process teardown must finish even if a libtorrent call
    /// is not interruptible.
    pub fn shutdown_within(&self, grace: std::time::Duration) -> bool {
        self.engine.shutdown_within(grace)
    }
}
