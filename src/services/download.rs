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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::download::CachedRangeRead;
    use std::time::Duration;

    const PIECE_LENGTH: usize = 16_384;
    const FILE_LENGTH: usize = PIECE_LENGTH;

    fn quiet_config() -> TorrentfsConfig {
        let mut config = TorrentfsConfig::default_config();
        config.dht.enabled = Some(false);
        config.local_discovery.lsd_enabled = Some(false);
        config.local_discovery.upnp_enabled = Some(false);
        config.local_discovery.natpmp_enabled = Some(false);
        config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
        config.connections.allow_multiple_connections_per_ip = Some(true);
        config.performance.aio_threads = Some(2);
        config.timeouts.read_timeout_secs = Some(7);
        config.timeouts.peer_discovery_wait_secs = Some(3);
        config.timeouts.peer_wait_cap_secs = Some(4);
        config.timeouts.no_seeder_read_timeout_secs = Some(2);
        config
    }

    fn content_bytes() -> Vec<u8> {
        (0..FILE_LENGTH)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
            .collect()
    }

    fn single_piece_torrent(content: &[u8]) -> TorrentInfo {
        let mut hasher = sha1_smol::Sha1::new();
        hasher.update(content);
        let hash = hasher.digest().bytes();
        let announce = "http://127.0.0.1:0/announce";
        let mut torrent = Vec::new();
        torrent.push(b'd');
        torrent.extend_from_slice(b"8:announce");
        torrent.extend_from_slice(announce.len().to_string().as_bytes());
        torrent.push(b':');
        torrent.extend_from_slice(announce.as_bytes());
        torrent.extend_from_slice(b"4:infod");
        torrent.extend_from_slice(b"6:lengthi");
        torrent.extend_from_slice(content.len().to_string().as_bytes());
        torrent.push(b'e');
        torrent.extend_from_slice(b"4:name12:coverage.bin");
        torrent.extend_from_slice(b"12:piece lengthi");
        torrent.extend_from_slice(PIECE_LENGTH.to_string().as_bytes());
        torrent.push(b'e');
        torrent.extend_from_slice(b"6:pieces20:");
        torrent.extend_from_slice(&hash);
        torrent.extend_from_slice(b"ee");
        TorrentInfo::from_bytes(torrent).expect("parse torrent")
    }

    fn assert_engine_shutdown_error<T: std::fmt::Debug>(result: TorrentResult<T>) {
        match result {
            Err(TorrentError::Unknown { code, message }) => {
                assert_eq!(code, -1);
                assert_eq!(message, "Download engine has shut down");
            }
            other => panic!("expected engine-shutdown error, got {other:?}"),
        }
    }

    #[test]
    fn new_with_metrics__shares_the_injected_metrics_and_reports_config_budgets() {
        let dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(Metrics::new());
        let service =
            DownloadService::new_with_metrics(dir.path(), &quiet_config(), metrics.clone())
                .expect("create download service");

        assert!(
            Arc::ptr_eq(&service.metrics(), &metrics),
            "service must hand back the same metrics handle it was given"
        );
        // The configured budgets (7s read, 3s discovery capped at 4s, 2s
        // no-seeder) must reach the engine: 7 + min(7,10) + 3 + min(7,2) + 7.
        assert_eq!(service.no_seeder_read_timeout_secs(), 2);
        assert_eq!(service.read_wait_budget_secs(), 26);

        let stats = service.snapshot_stats();
        assert_eq!(stats.download_rate, 0);
        assert_eq!(stats.upload_rate, 0);
        assert_eq!(stats.total_downloaded, 0);
        assert_eq!(stats.total_uploaded, 0);
        assert_eq!(stats.dht_nodes, 0);
        assert_eq!(stats.peers_connected, 0);
        assert_eq!(stats.half_open_connections, 0);

        service.shutdown();
    }

    #[test]
    fn unknown_info_hash__snapshot_queries_return_none() {
        let dir = tempfile::tempdir().unwrap();
        let service = DownloadService::new(dir.path(), &quiet_config()).expect("create service");
        let unknown = "0000000000000000000000000000000000000000";

        assert_eq!(service.try_is_private(unknown), None);
        assert_eq!(service.try_trackers(unknown), None);
        assert_eq!(service.try_empty_swarm_secs(unknown), None);
        assert_eq!(service.try_waiting_reads(unknown), None);
        assert_eq!(service.try_slow_swarm_secs(unknown), None);
        assert!(service.try_query_torrent_status(unknown).is_none());
        assert!(service.try_get_pieces_status(unknown).is_none());
        assert!(service.get_cache_manager().is_some());

        service.shutdown();
    }

    #[test]
    fn pieces_on_disk_and_read_cached_range__require_a_registered_complete_piece() {
        let dir = tempfile::tempdir().unwrap();
        let service = DownloadService::new(dir.path(), &quiet_config()).expect("create service");
        let content = content_bytes();
        let info = single_piece_torrent(&content);
        let info_hash = hex::encode(info.info_hash().unwrap());

        assert!(!service.pieces_on_disk(&info, 0, 0, 128).unwrap());
        assert!(matches!(
            service.read_cached_range(&info, 0, 0, 128).unwrap(),
            CachedRangeRead::Miss
        ));

        // A piece file that exists but was never registered is still a miss:
        // the custom storage creates the file on the first block write, so an
        // in-flight partial piece must not be served as cached.
        let cache = service.get_cache_manager().unwrap();
        let key = PieceStore::piece_key(&info_hash, 0);
        let path = cache.lock().unwrap().ensure_piece_dir(&key).unwrap();
        std::fs::write(&path, &content).unwrap();
        assert!(!service.pieces_on_disk(&info, 0, 0, 128).unwrap());
        assert!(matches!(
            service.read_cached_range(&info, 0, 0, 128).unwrap(),
            CachedRangeRead::Miss
        ));

        PieceStore::new(cache)
            .register_piece(&info_hash, 0, PIECE_LENGTH as u64)
            .unwrap();

        assert!(service.pieces_on_disk(&info, 0, 0, 128).unwrap());
        assert!(service
            .pieces_on_disk(&info, 0, 0, FILE_LENGTH as u32)
            .unwrap());
        // An empty range needs no piece at all.
        assert!(service.pieces_on_disk(&info, 0, 0, 0).unwrap());
        assert!(matches!(
            service.read_cached_range(&info, 0, 0, 0).unwrap(),
            CachedRangeRead::Empty
        ));

        match service.read_cached_range(&info, 0, 10, 50).unwrap() {
            CachedRangeRead::Ready(data) => assert_eq!(data, &content[10..60]),
            other => panic!("expected Ready for a cached range, got {other:?}"),
        }

        service.shutdown();
    }

    #[test]
    fn pieces_on_disk__reports_a_poisoned_cache_lock_as_unknown_error() {
        let dir = tempfile::tempdir().unwrap();
        let service = DownloadService::new(dir.path(), &quiet_config()).expect("create service");
        let info = single_piece_torrent(&content_bytes());
        service.shutdown();

        let cache = service.get_cache_manager().unwrap();
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = cache.lock().unwrap();
            panic!("poison the cache lock");
        }));
        assert!(poisoned.is_err(), "the cache lock must be poisoned");

        match service.pieces_on_disk(&info, 0, 0, 128) {
            Err(TorrentError::Unknown { code, message }) => {
                assert_eq!(code, -1);
                assert_eq!(message, "Cache lock poisoned");
            }
            other => panic!("expected poisoned-lock error, got {other:?}"),
        }
    }

    #[test]
    fn after_shutdown__every_engine_delegation_fails_with_shutdown_error() {
        let dir = tempfile::tempdir().unwrap();
        let service = DownloadService::new(dir.path(), &quiet_config()).expect("create service");
        let info = Arc::new(single_piece_torrent(&content_bytes()));

        service.shutdown();
        // Idempotent shutdown: a second bounded stop finds no engine thread
        // and reports a clean join.
        assert!(service.shutdown_within(Duration::from_secs(1)));
        service.shutdown();

        assert_engine_shutdown_error(service.ensure_handle_lightweight(info.clone()));
        assert_engine_shutdown_error(service.remove_handle("abc"));
        assert_engine_shutdown_error(service.merge_trackers(info.clone()));
        assert_engine_shutdown_error(service.pause_torrent_for_test("abc"));
        assert_engine_shutdown_error(service.resume_torrent_for_test("abc"));
        assert_engine_shutdown_error(service.get_trackers("abc"));
        assert_engine_shutdown_error(service.read_file_range(info.clone(), 0, 0, 16));
        assert_engine_shutdown_error(service.read_file_range_blocking(info, 0, 0, 16));
    }
}
