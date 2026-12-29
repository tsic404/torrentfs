//! `PieceStore` — the piece data plane.
//!
//! Owns all access to the on-disk piece cache ([`CacheManager`]) and exposes
//! the data operations the download engine needs: piece presence checks,
//! byte-range reads, and piece registration (metadata + verification).  It is
//! deliberately free of any *control* logic (priority, scheduling); that lives
//! in [`super::piece_scheduler::PieceScheduler`].
//!
//! `PieceStore` is owned by the download engine actor thread and is the only
//! writer of piece data during a download.  The underlying [`CacheManager`]
//! remains a shared `Arc<Mutex<_>>` so the FUSE layer can still read cache
//! summary / on-disk presence non-blockingly (`.stats`, `pieces_on_disk`).

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::error::{TorrentError, TorrentResult};
use crate::infrastructure::cache::CacheManager;
use crate::infrastructure::metadata::{TorrentInfo, TorrentLayout};

/// Result of a synchronous L2 (disk piece cache) read on the FUSE dispatch
/// thread.
#[derive(Debug)]
pub enum CachedRangeRead {
    /// The requested range is empty (starts at or past the file end).
    Empty,
    /// Every piece in the range was complete on disk and the requested bytes
    /// were copied into the buffer.
    Ready(Vec<u8>),
    /// A piece in the range is missing, truncated or not verified; the caller
    /// must take the deferred download path.
    Miss,
}

/// Geometry of a file byte range mapped onto the torrent's piece grid.
struct RangePieceSpan {
    absolute_offset: u64,
    end_offset: u64,
    start_piece: i32,
    end_piece: i32,
}

/// Map a file range to its absolute torrent byte range and piece span.
/// Returns `None` when the range holds no bytes to read: the file index is
/// unknown, the offset is at or past the file end, the size is zero, or the
/// span falls outside the piece grid.
fn span_for_read(
    layout: &TorrentLayout,
    file_index: i32,
    offset: u64,
    size: u32,
) -> Option<RangePieceSpan> {
    let (file_start, file_end) = layout.file_range(file_index)?;
    let absolute_offset = file_start.checked_add(offset)?;
    if absolute_offset >= file_end || size == 0 {
        return None;
    }
    let read_size = std::cmp::min(size as u64, file_end - absolute_offset);
    let end_offset = absolute_offset + read_size;
    let start_piece = (absolute_offset / layout.piece_length) as i32;
    let end_piece = std::cmp::min(
        ((end_offset - 1) / layout.piece_length) as i32,
        layout.num_pieces - 1,
    );
    if start_piece > end_piece || start_piece >= layout.num_pieces {
        return None;
    }
    Some(RangePieceSpan {
        absolute_offset,
        end_offset,
        start_piece,
        end_piece,
    })
}

/// The info hash and the piece indices whose bytes cover the `size` bytes at
/// `offset` of `file_index`, clipped to the file end.  Empty when the range
/// holds no bytes (or the layout is unavailable).
pub(crate) fn pieces_for_range(
    info: &TorrentInfo,
    file_index: i32,
    offset: u64,
    size: u32,
) -> (String, Vec<i32>) {
    let Ok(layout) = info.layout() else {
        return (String::new(), Vec::new());
    };
    let pieces = match span_for_read(&layout, file_index, offset, size) {
        Some(span) => (span.start_piece..=span.end_piece).collect(),
        None => Vec::new(),
    };
    (layout.info_hash_hex.clone(), pieces)
}

#[derive(Clone)]
pub struct PieceStore {
    cache: Arc<Mutex<CacheManager>>,
}

impl PieceStore {
    pub fn new(cache: Arc<Mutex<CacheManager>>) -> Self {
        Self { cache }
    }

    /// The shared cache handle, for non-blocking `.stats` / on-disk checks.
    pub fn cache_manager(&self) -> Arc<Mutex<CacheManager>> {
        self.cache.clone()
    }

    /// Canonical piece key: `"{info_hash}:piece:{index}"`.
    pub fn piece_key(info_hash: &str, piece_index: i32) -> String {
        format!("{}:piece:{}", info_hash, piece_index)
    }

    /// Whether the piece is registered in the cache metadata.
    pub fn has_piece(&self, info_hash: &str, piece_index: i32) -> bool {
        let key = Self::piece_key(info_hash, piece_index);
        self.cache
            .lock()
            .map(|c| c.has_piece(&key))
            .unwrap_or(false)
    }

    /// Whether a piece file physically exists on disk (independent of metadata).
    pub fn has_piece_on_disk(&self, piece_key: &str) -> bool {
        self.cache
            .lock()
            .map(|c| c.has_piece_on_disk(piece_key))
            .unwrap_or(false)
    }

    /// Whether the piece is registered in the cache as a completed download:
    /// its metadata entry exists and it is not tagged incomplete.
    ///
    /// On-disk existence is not evidence either way — the custom storage
    /// creates the piece file at the first 16 KiB block write, while the
    /// metadata entry appears only once the piece completes.  Scheduling uses
    /// [`Self::is_piece_complete_on_disk`] so a truncated file is not a hit.
    pub fn is_piece_complete(&self, info_hash: &str, piece_index: i32) -> bool {
        let key = Self::piece_key(info_hash, piece_index);
        self.cache
            .lock()
            .map(|c| c.has_piece(&key) && !c.is_piece_incomplete(&key))
            .unwrap_or(false)
    }

    /// Whether scheduling may treat the piece as a cache hit: registered
    /// complete *and* its file still holds a full piece of data.
    ///
    /// Registration alone is not enough.  A registered piece whose file was
    /// truncated or removed is what the read path's stale-bit recheck clears
    /// and re-downloads; zeroing its priority would cancel that request and
    /// leave the read waiting on a piece nothing wants.
    pub fn is_piece_complete_on_disk(
        &self,
        info_hash: &str,
        piece_index: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> bool {
        let key = Self::piece_key(info_hash, piece_index);
        self.cache
            .lock()
            .map(|c| {
                Self::is_piece_complete_in_cache(
                    &c,
                    &key,
                    piece_index,
                    piece_length,
                    num_pieces,
                    total_size,
                )
            })
            .unwrap_or(false)
    }

    /// Whether the piece file exists on disk with a real length reaching
    /// `expected` — a truncated file passes `Path::exists` but is not usable.
    pub fn has_piece_on_disk_at_least(&self, piece_key: &str, expected: u64) -> bool {
        self.cache
            .lock()
            .map(|c| c.piece_on_disk_at_least(piece_key, expected))
            .unwrap_or(false)
    }

    /// whether a piece is stale — libtorrent's `have_piece` says true
    /// but the on-disk piece is missing or shorter than `expected`: the cache
    /// no longer holds data it once held (evicted under cache pressure, purged
    /// after a failed check, or removed / truncated outside the cache), so the
    /// piece must be re-downloaded.  This is the unified stale-detection
    /// primitive used by the engine's `stale_pieces_in_range`, `all_pieces_local`,
    /// and the piece-wait loop.  `Path::exists` alone would pass a truncated
    /// file, leaving the same EIO, so the real length is compared instead.
    pub fn has_stale_piece(&self, piece_key: &str, expected: u64) -> bool {
        !self.has_piece_on_disk_at_least(piece_key, expected)
    }

    /// Expected on-disk size of piece `piece_idx`: the full `piece_length`,
    /// except the final piece, which is shorter when `total_size` is not a
    /// multiple of `piece_length`.
    pub fn expected_piece_size(
        piece_idx: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> u64 {
        if piece_idx == num_pieces - 1 {
            let remainder = total_size.saturating_sub(((num_pieces - 1) as u64) * piece_length);
            if remainder > 0 {
                remainder
            } else {
                piece_length
            }
        } else {
            piece_length
        }
    }

    /// Read a whole piece from the on-disk cache, recording an access. Takes
    /// a per-info-hash shared read lock (C++ `lt_lock_piece_read`) before
    /// reading, so a concurrent `PieceStorage::write_piece` on the disk thread
    /// can't expose a partially-written file — without it, concurrent readers
    /// during an active download saw inconsistent (partial) data.
    /// Read a registered piece's bytes without touching the access counters.
    /// Whether a read counts as a hit is the caller's call: a read that
    /// triggered this piece's download did not use the record it created
    /// (C-5.3.3 keeps that record's count starting at zero).
    pub fn read_piece(&self, piece_key: &str) -> TorrentResult<Vec<u8>> {
        let path = {
            let cache = self.cache.lock().map_err(|_| Self::poisoned())?;
            cache.piece_path(piece_key).ok_or_else(|| {
                TorrentError::IoError(format!("Invalid cache piece key: {}", piece_key))
            })?
        };
        // Extract info_hash from the piece_key ("{info_hash}:piece:{index}")
        // to acquire the per-info-hash shared read lock.
        let info_hash_hex = piece_key.split(':').next().unwrap_or("");
        let lock_guard = PieceReadLockGuard::new(info_hash_hex);
        let data = std::fs::read(&path).map_err(|e| {
            TorrentError::IoError(format!(
                "Failed to read cached piece {} from {}: {}",
                piece_key,
                path.display(),
                e
            ))
        })?;
        drop(lock_guard);
        Ok(data)
    }

    /// Count one access to a piece record (the per-record hit count).
    pub fn record_piece_access(&self, piece_key: &str) {
        if let Ok(mut cache) = self.cache.lock() {
            let _ = cache.record_access(piece_key);
        }
    }

    /// Read a byte range from a piece file without loading the whole piece.
    ///
    /// same shared read lock as `read_piece` to prevent reading
    /// a partially-written piece file during active download.
    pub fn read_piece_range(
        &self,
        piece_key: &str,
        offset: u64,
        size: usize,
    ) -> TorrentResult<Vec<u8>> {
        // Extract info_hash for the per-info-hash shared read lock.
        let info_hash_hex = piece_key.split(':').next().unwrap_or("");
        let _lock_guard = PieceReadLockGuard::new(info_hash_hex);
        let cache = self.cache.lock().map_err(|_| Self::poisoned())?;
        cache.read_piece_range(piece_key, offset, size)
    }

    /// Read a byte range from complete disk-cache pieces on the caller's
    /// thread (C-4.1.2): the L2 precheck and the disk read both happen here,
    /// with no engine command round-trip and no network access.
    ///
    /// Only the requested bytes are read, even when the range spans several
    /// pieces. A missing/truncated piece file or an incomplete record returns
    /// [`CachedRangeRead::Miss`], so the caller falls back to the deferred
    /// path that can download or recheck the piece.
    pub fn read_cached_range(
        &self,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<CachedRangeRead> {
        let layout = info.layout()?;
        if layout.num_pieces <= 0 || layout.piece_length == 0 {
            return Ok(CachedRangeRead::Miss);
        }
        let Some(span) = span_for_read(&layout, file_index, offset, size) else {
            return Ok(CachedRangeRead::Empty);
        };

        struct CachedPiece {
            piece_idx: i32,
            piece_key: String,
            path: PathBuf,
            expected: u64,
        }

        let piece_count = (span.end_piece - span.start_piece + 1) as usize;
        let mut pieces = Vec::with_capacity(piece_count);
        {
            let cache = self.cache.lock().map_err(|_| Self::poisoned())?;
            for piece_idx in span.start_piece..=span.end_piece {
                let piece_key = Self::piece_key(&layout.info_hash_hex, piece_idx);
                let expected = Self::expected_piece_size(
                    piece_idx,
                    layout.piece_length,
                    layout.num_pieces,
                    layout.total_size,
                );
                if !cache.is_piece_verified(&piece_key)
                    || !cache
                        .piece_metadata_size(&piece_key)
                        .is_some_and(|size| size >= expected)
                {
                    return Ok(CachedRangeRead::Miss);
                }
                let Some(path) = cache.piece_path(&piece_key) else {
                    return Ok(CachedRangeRead::Miss);
                };
                pieces.push(CachedPiece {
                    piece_idx,
                    piece_key,
                    path,
                    expected,
                });
            }
        }

        // Same per-info-hash shared lock as `read_piece`, so a concurrent
        // `write_piece` on libtorrent's disk thread cannot expose a
        // partially written piece file while we read it.
        let _lock_guard = PieceReadLockGuard::new(&layout.info_hash_hex);
        let request_len = (span.end_offset - span.absolute_offset) as usize;
        let mut data = vec![0u8; request_len];
        let mut filled = 0usize;
        let mut cursor = span.absolute_offset;
        for piece in &pieces {
            let piece_start = piece.piece_idx as u64 * layout.piece_length;
            let piece_end = piece_start + piece.expected;
            let chunk_start = cursor.max(piece_start);
            let chunk_end = span.end_offset.min(piece_end);
            if chunk_end <= chunk_start {
                continue;
            }
            let chunk_len = (chunk_end - chunk_start) as usize;
            let Ok(file) = File::open(&piece.path) else {
                return Ok(CachedRangeRead::Miss);
            };
            let Ok(metadata) = file.metadata() else {
                return Ok(CachedRangeRead::Miss);
            };
            if metadata.len() < piece.expected {
                return Ok(CachedRangeRead::Miss);
            }
            let piece_offset = chunk_start - piece_start;
            if file
                .read_exact_at(&mut data[filled..filled + chunk_len], piece_offset)
                .is_err()
            {
                return Ok(CachedRangeRead::Miss);
            }
            filled += chunk_len;
            cursor = chunk_end;
        }
        if filled != request_len {
            return Ok(CachedRangeRead::Miss);
        }

        // A successful L2 hit refreshes each read piece's access record
        // (C-5.1.4), including the hit count `.stats` reports.
        if let Ok(mut cache) = self.cache.lock() {
            for piece in &pieces {
                let _ = cache.record_access(&piece.piece_key);
            }
        }
        Ok(CachedRangeRead::Ready(data))
    }

    /// Register a newly-downloaded piece in the cache: records its size in
    /// metadata and marks it verified.  libtorrent's custom storage has
    /// already written the piece bytes to disk; this only makes the cache
    /// aware of them.
    pub fn register_piece(
        &self,
        info_hash: &str,
        piece_index: i32,
        size: u64,
    ) -> TorrentResult<()> {
        let key = Self::piece_key(info_hash, piece_index);
        let mut cache = self.cache.lock().map_err(|_| Self::poisoned())?;
        cache.add_piece(&key, size)
    }

    /// Register a piece reported complete by the `piece_finished` alert at its
    /// actual on-disk size, marking it verified.  Used for background/prefetch
    /// downloads that complete outside any read's piece-wait loop.  Returns
    /// `Ok(false)` when the piece file has vanished or is empty — nothing to
    /// register.
    pub fn register_finished_piece(
        &self,
        info_hash: &str,
        piece_index: i32,
    ) -> TorrentResult<bool> {
        let key = Self::piece_key(info_hash, piece_index);
        let path = {
            let cache = self.cache.lock().map_err(|_| Self::poisoned())?;
            cache.piece_path(&key)
        };
        let Some(path) = path else {
            return Ok(false);
        };
        let size = match std::fs::metadata(&path) {
            Ok(m) => m.len(),
            Err(_) => return Ok(false),
        };
        if size == 0 {
            return Ok(false);
        }
        let mut cache = self.cache.lock().map_err(|_| Self::poisoned())?;
        cache.add_piece(&key, size)?;
        Ok(true)
    }

    /// Register a piece that is on disk but incomplete (partial
    /// download) in the cache metadata, at its *actual* on-disk size, without
    /// marking it verified.  Used after a read's piece-wait times out so the
    /// partially-downloaded bytes still show up in `.stats` instead of
    /// vanishing.  Returns `Ok(false)` when the path holds no piece bytes.
    ///
    /// A directory left where the final publish was blocked is a failed
    /// publish, not a partial piece (C-5.5.3): registering it would invent
    /// cache content and leave an `.incomplete` marker the failed write never
    /// created.
    pub fn register_incomplete_piece(
        &self,
        info_hash: &str,
        piece_index: i32,
    ) -> TorrentResult<bool> {
        let key = Self::piece_key(info_hash, piece_index);
        let path = {
            let cache = self.cache.lock().map_err(|_| Self::poisoned())?;
            cache.piece_path(&key)
        };
        let Some(path) = path else {
            return Ok(false);
        };
        let size = match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => metadata.len(),
            _ => return Ok(false),
        };
        if size == 0 {
            return Ok(false);
        }
        let mut cache = self.cache.lock().map_err(|_| Self::poisoned())?;
        cache.register_incomplete_piece(&key, size)?;
        Ok(true)
    }

    /// Whether the piece's final file exists as a regular file of exactly its
    /// expected size — the state a successful publish leaves behind.
    ///
    /// The write path stages blocks under a separate name and publishes with
    /// one rename, so the final path only ever holds a complete piece; the
    /// size check keeps a truncated file (an outside actor, a crash) from
    /// passing for one.
    pub fn is_published_piece(
        &self,
        info_hash: &str,
        piece_index: i32,
        expected_size: u64,
    ) -> bool {
        let key = Self::piece_key(info_hash, piece_index);
        let path = {
            let Ok(cache) = self.cache.lock() else {
                return false;
            };
            cache.piece_path(&key)
        };
        let Some(path) = path else {
            return false;
        };
        matches!(std::fs::metadata(&path), Ok(m) if m.is_file() && m.len() == expected_size)
    }

    /// Whether a piece is marked verified (a complete, hash-checked download).
    pub fn is_piece_verified(&self, info_hash: &str, piece_index: i32) -> bool {
        let key = Self::piece_key(info_hash, piece_index);
        self.cache
            .lock()
            .map(|c| c.is_piece_verified(&key))
            .unwrap_or(false)
    }

    /// Record the on-disk partial-download state for every piece in
    /// a piece-index range, the way the engine does after a read's piece-wait
    /// times out.
    ///
    /// For each piece in the range that has on-disk bytes: verified (complete)
    /// pieces are left untouched; everything else — already-registered
    /// incomplete pieces (re-stat'd so their metadata size tracks continued
    /// download progress) and unregistered partials — is (re)registered as
    /// incomplete at its current on-disk size.
    pub fn register_incomplete_pieces_in_range(
        &self,
        info_hash: &str,
        start_piece: i32,
        end_piece: i32,
    ) {
        for piece_index in start_piece..=end_piece {
            let piece_key = Self::piece_key(info_hash, piece_index);
            if !self.has_piece_on_disk(&piece_key) {
                continue;
            }
            if self.is_piece_verified(info_hash, piece_index) {
                continue;
            }
            if let Err(e) = self.register_incomplete_piece(info_hash, piece_index) {
                tracing::warn!(
                    "register_incomplete_pieces_in_range: failed for {}:piece:{}: {:?}",
                    info_hash,
                    piece_index,
                    e
                );
            }
        }
    }

    fn poisoned() -> TorrentError {
        TorrentError::Unknown {
            code: -1,
            message: "Cache lock poisoned".to_string(),
        }
    }

    /// whether a piece is genuinely complete in cache.  The two cheap
    /// in-memory checks (verified flag, registered size) gate the single
    /// filesystem stat: only when both pass do we stat the piece file and
    /// require its actual on-disk length to reach the expected size.  That
    /// one `metadata` call catches both a missing file (external `rm -rf`)
    /// and a truncated file — either would otherwise surface EIO downstream.
    pub fn is_piece_complete_in_cache(
        cache: &CacheManager,
        piece_key: &str,
        piece_idx: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> bool {
        if !cache.is_piece_verified(piece_key) {
            return false;
        }
        let expected = Self::expected_piece_size(piece_idx, piece_length, num_pieces, total_size);
        if !cache
            .piece_metadata_size(piece_key)
            .is_some_and(|size| size >= expected)
        {
            return false;
        }
        // Last, and only on a metadata hit: `Path::exists` would pass a
        // truncated file (which then EIOs in `read_piece_range`'s
        // `read_exact`); `fs::metadata` reports the real length, so a missing
        // or truncated file both fall through to the slow download path.
        cache.piece_on_disk_at_least(piece_key, expected)
    }

    /// Non-blocking pre-check used by the FUSE read path: are all pieces
    /// needed for a file range already on disk (verified + complete)?
    ///
    /// Uses only the shared cache — no engine round-trip — so it stays fast
    /// and never blocks on an active download.
    pub fn pieces_on_disk(
        cache: &CacheManager,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<bool> {
        let layout = info.layout()?;

        if layout.num_pieces <= 0 || layout.piece_length == 0 {
            return Ok(false);
        }

        let Some(span) = span_for_read(&layout, file_index, offset, size) else {
            return Ok(true); // empty range, nothing to check
        };
        for piece_idx in span.start_piece..=span.end_piece {
            let piece_key = Self::piece_key(&layout.info_hash_hex, piece_idx);
            if !Self::is_piece_complete_in_cache(
                cache,
                &piece_key,
                piece_idx,
                layout.piece_length,
                layout.num_pieces,
                layout.total_size,
            ) {
                return Ok(false);
            }
        }

        Ok(true)
    }
}

/// RAII guard for the C++ per-info-hash shared read lock: acquires on
/// construction, releases on drop, so `PieceStorage::write_piece` (exclusive
/// lock) can't write blocks while the Rust side reads. The lock is a no-op
/// when `info_hash_hex` is empty, which a caller with a key outside the cache
/// key space can produce.
struct PieceReadLockGuard {
    info_hash_hex: String,
    locked: bool,
}

impl PieceReadLockGuard {
    fn new(info_hash_hex: &str) -> Self {
        if info_hash_hex.is_empty() {
            return Self {
                info_hash_hex: String::new(),
                locked: false,
            };
        }
        let c_str = std::ffi::CString::new(info_hash_hex).unwrap_or_default();
        // SAFETY: `lt_lock_piece_read` acquires a shared lock on a global
        // per-info-hash shared_mutex. The info_hash_hex string is a valid
        // C string. The lock is released in `Drop`.
        unsafe {
            libtorrent_sys::lt_lock_piece_read(c_str.as_ptr());
        }
        Self {
            info_hash_hex: info_hash_hex.to_string(),
            locked: true,
        }
    }
}

impl Drop for PieceReadLockGuard {
    fn drop(&mut self) {
        if self.locked {
            let c_str = std::ffi::CString::new(self.info_hash_hex.as_str()).unwrap_or_default();
            // SAFETY: paired with the `lt_lock_piece_read` call in `new`.
            unsafe {
                libtorrent_sys::lt_unlock_piece_read(c_str.as_ptr());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    /// The piece scheduler's "already cached" test must not be satisfied by a
    /// piece file that merely exists: the custom storage creates the file at
    /// the first 16 KiB block write, so an in-flight (or timed-out partial)
    /// piece would otherwise be forced to priority 0 and never finish.
    #[test]
    fn is_piece_complete_requires_registration_not_file_existence() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        // The cache accepts only `{40|64 lowercase hex}:piece:{index}` keys, so
        // the fixture carries a real-shaped hash instead of a descriptive label.
        let info_hash = "3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d";
        let piece_idx = 4;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };

        // Mid-download: the file exists (first block written) but nothing is
        // registered — not a cache hit.
        std::fs::write(&path, vec![0xDDu8; 16_384])?;
        assert!(!store.is_piece_complete(info_hash, piece_idx));

        // A read timed out and the partial piece was registered incomplete:
        // still not a cache hit, its download must continue.
        store.register_incomplete_piece(info_hash, piece_idx)?;
        assert!(!store.is_piece_complete(info_hash, piece_idx));

        // The piece finished: registered and verified → a cache hit.
        store.register_piece(info_hash, piece_idx, 16_384)?;
        assert!(store.is_piece_complete(info_hash, piece_idx));

        Ok(())
    }

    /// after `delete_piece` purges a piece (file + metadata), the
    /// `has_piece_on_disk` check must return `false` — this is the signal the
    /// engine's stale-bitmask detection uses to decide that `have_piece == true`
    /// is stale and a `force_recheck` is needed before the read proceeds.
    #[test]
    fn has_piece_on_disk_false_after_delete_piece() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "6367c48dd193d56ea7b0baad25b19455e529f5ee";
        let piece_idx = 0;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let piece_content = vec![0xAAu8; 16_384];

        // Write the piece file to disk (libtorrent's custom storage does
        // this in production) and register it in cache metadata.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, &piece_content)?;
        store.register_piece(info_hash, piece_idx, 16_384)?;

        assert!(
            store.has_piece_on_disk(&piece_key),
            "piece should be on disk after registration"
        );

        // Purge the piece (simulates cache verification or manual delete).
        {
            let cache = store.cache_manager();
            let mut c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.delete_piece(&piece_key)?;
        }

        assert!(
            !store.has_piece_on_disk(&piece_key),
            "piece must NOT be on disk after delete_piece — \
             this false result is the stale-bitmask trigger"
        );
        assert!(
            !store.has_piece(info_hash, piece_idx),
            "metadata also cleared"
        );

        Ok(())
    }

    /// `has_stale_piece` is the unified stale-detection primitive
    /// used by the engine's `stale_pieces_in_range`, `all_pieces_local`, the
    /// piece-wait loop, and the deadline-setting section.  After a purge,
    /// it must return `true` (piece file gone) so the engine knows the
    /// libtorrent bitmask is stale.
    #[test]
    fn has_stale_piece_true_after_purge() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "ffcb2deee9131e6cda4faa78bb40423c9b847ff0";
        let piece_idx = 0;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let expected = 16_384u64;

        // No file on disk yet → stale (no piece to serve).
        assert!(
            store.has_stale_piece(&piece_key, expected),
            "piece not on disk → stale detection returns true"
        );

        // Write the piece file to disk → not stale.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, vec![0xCCu8; 16_384])?;
        store.register_piece(info_hash, piece_idx, 16_384)?;
        assert!(
            !store.has_stale_piece(&piece_key, expected),
            "piece on disk → not stale"
        );

        // Purge → stale again.
        {
            let cache = store.cache_manager();
            let mut c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.delete_piece(&piece_key)?;
        }
        assert!(
            store.has_stale_piece(&piece_key, expected),
            "piece purged → stale detection returns true"
        );

        Ok(())
    }

    /// A *truncated* piece (file present but shorter than `expected`) must
    /// also read as stale: `Path::exists` would pass it, so the stale check
    /// compares the real length — a truncated piece is as unusable as a
    /// missing one and must be re-downloaded.
    #[test]
    fn has_stale_piece_true_after_truncate() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "c4f6cc809764938998ceae7a3fc30681097fef58";
        let piece_idx = 0;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let expected = 16_384u64;

        // Write a full piece, then truncate it externally.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, vec![0xCCu8; 16_384])?;
        store.register_piece(info_hash, piece_idx, 16_384)?;
        assert!(
            !store.has_stale_piece(&piece_key, expected),
            "full piece on disk → not stale"
        );

        std::fs::write(&path, vec![0xCCu8; 4096])?;
        assert!(
            store.has_stale_piece(&piece_key, expected),
            "truncated piece (4096 < expected 16384) → stale"
        );

        Ok(())
    }

    /// `read_piece` must fail (Err) when the piece file was purged.
    /// The engine's `read_from_disk` uses this Err to return `PieceNotReady`
    /// instead of silently skipping, which would produce a short-read EIO.
    #[test]
    fn read_piece_fails_after_delete_piece() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "0b3d8b29493059afd7f9912106279c4643ac4939";
        let piece_idx = 1;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let piece_content = vec![0xBBu8; 16_384];

        // Write the piece file to disk and register in metadata.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, &piece_content)?;
        store.register_piece(info_hash, piece_idx, 16_384)?;

        // Sanity: reading before purge works.
        let data = store.read_piece(&piece_key)?;
        assert_eq!(data.len(), 16_384);

        // Purge.
        {
            let cache = store.cache_manager();
            let mut c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.delete_piece(&piece_key)?;
        }

        // After purge, read_piece must Err — the engine maps this to
        // PieceNotReady, not a silent skip.
        let result = store.read_piece(&piece_key);
        assert!(
            result.is_err(),
            "read_piece must fail after delete_piece so read_from_disk \
             returns PieceNotReady instead of silently skipping"
        );

        Ok(())
    }

    /// The timeout→registration glue — partial on-disk
    /// pieces are registered incomplete, verified pieces are left untouched,
    /// and re-running the scan refreshes a growing partial's size.
    #[test]
    fn register_incomplete_pieces_in_range_records_partial_skips_verified() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "d2d4b24080d54b14614e9d2b0eb78bc0cbfc6c78";
        let verified_idx = 0;
        let partial_idx = 1;

        // Piece 0: verified / complete.
        let v_path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&PieceStore::piece_key(info_hash, verified_idx))?
        };
        std::fs::write(&v_path, vec![0xAAu8; 16_384])?;
        store.register_piece(info_hash, verified_idx, 16_384)?;

        // Piece 1: partial file on disk, not yet registered.
        let p_path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&PieceStore::piece_key(info_hash, partial_idx))?
        };
        std::fs::write(&p_path, vec![0xBBu8; 4096])?;

        store.register_incomplete_pieces_in_range(info_hash, 0, 1);

        // Partial piece → registered incomplete.
        assert!(store.has_piece(info_hash, partial_idx));
        assert!(!store.is_piece_verified(info_hash, partial_idx));

        // Verified piece → untouched (still verified, not downgraded).
        assert!(store.is_piece_verified(info_hash, verified_idx));

        // Grow the partial on disk and re-run — the
        // metadata size must track the new download progress.
        std::fs::write(&p_path, vec![0xBBu8; 8192])?;
        store.register_incomplete_pieces_in_range(info_hash, 0, 1);
        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert_eq!(
                c.piece_metadata_size(&PieceStore::piece_key(info_hash, partial_idx)),
                Some(8192),
                "incomplete piece size must refresh on re-scan"
            );
        }

        Ok(())
    }

    /// `is_piece_complete_in_cache` must return `false` after an *external*
    /// file deletion (e.g. `rm -rf` on the cache directory): the on-disk file
    /// is gone but the in-memory verified flag + size metadata survive.  The
    /// metadata alone must not count as complete, or the engine's fast path
    /// (`all_pieces_local`) and the FUSE pre-check (`pieces_on_disk`) treat
    /// the deleted piece as local and `read_from_disk` surfaces EIO.
    #[test]
    fn is_piece_complete_in_cache_false_after_external_delete() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "297168d955a8e9a843d21ebbc75fa773c260a530";
        let piece_idx = 0;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let piece_length = 16_384u64;
        let num_pieces = 1i32;
        let total_size = 16_384u64;

        // Write the piece file and register it as verified/complete.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, vec![0xAAu8; 16_384])?;
        store.register_piece(info_hash, piece_idx, 16_384)?;

        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert!(
                PieceStore::is_piece_complete_in_cache(
                    &c,
                    &piece_key,
                    piece_idx,
                    piece_length,
                    num_pieces,
                    total_size
                ),
                "piece on disk + verified + correct size → complete"
            );
        }

        // Delete the file externally — the same effect as `rm -rf` on the
        // cache directory: the file vanishes, the metadata stays.
        std::fs::remove_file(&path)?;

        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert!(
                !PieceStore::is_piece_complete_in_cache(
                    &c,
                    &piece_key,
                    piece_idx,
                    piece_length,
                    num_pieces,
                    total_size
                ),
                "piece file deleted externally but metadata intact → NOT complete"
            );
        }

        Ok(())
    }

    /// A *truncated* piece file (shorter than `expected`, but still present
    /// on disk) must also read as NOT complete: `Path::exists` would report
    /// it as present, so the completeness check must use `fs::metadata` and
    /// compare the real on-disk length against the expected size.
    #[test]
    fn is_piece_complete_in_cache_false_after_external_truncate() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "649ebee0031dea6bd3cb9bb80631aecb858f65c8";
        let piece_idx = 0;
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let piece_length = 16_384u64;
        let num_pieces = 1i32;
        let total_size = 16_384u64;

        // Write the piece file and register it as verified/complete.
        let path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.ensure_piece_dir(&piece_key)?
        };
        std::fs::write(&path, vec![0xAAu8; 16_384])?;
        store.register_piece(info_hash, piece_idx, 16_384)?;

        // Truncate the file externally (e.g. a partial write / torn file):
        // the file still exists, but its on-disk length no longer reaches
        // the expected piece size.
        std::fs::write(&path, vec![0xAAu8; 4096])?;

        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert!(
                !PieceStore::is_piece_complete_in_cache(
                    &c,
                    &piece_key,
                    piece_idx,
                    piece_length,
                    num_pieces,
                    total_size
                ),
                "truncated piece file (shorter than expected) → NOT complete"
            );
        }

        Ok(())
    }

    /// C-5.5.4 / AC-37 (data plane): a piece whose publication did not finish
    /// is not a cache hit, while the published prefix before it stays
    /// readable.  The engine must answer the failed piece with `EIO` and clip
    /// the read to this prefix, never splice the partial piece in.
    #[test]
    fn published_prefix__stays_readable_when_the_next_piece_failed() -> TorrentResult<()> {
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        let info_hash = "5d41402abc4b2a76b9719d911017c592a1b2c3d4";
        let published = vec![0x11u8; 4096];
        let failed = vec![0x22u8; 1024];
        for (index, data) in [(0, &published), (1, &failed)] {
            let key = PieceStore::piece_key(info_hash, index);
            let path = {
                let cache = store.cache_manager();
                let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
                c.ensure_piece_dir(&key)?
            };
            std::fs::write(&path, data)?;
        }
        store.register_piece(info_hash, 0, 4096)?;
        store.register_incomplete_piece(info_hash, 1)?;

        assert!(
            store.is_piece_complete(info_hash, 0),
            "the published prefix piece must remain a cache hit"
        );
        assert!(
            !store.is_piece_complete(info_hash, 1),
            "a piece whose publish failed must not be reported complete"
        );
        assert_eq!(
            store.read_piece_range(&PieceStore::piece_key(info_hash, 0), 0, 4096)?,
            published,
            "the published prefix must be served byte for byte"
        );
        let partial = store.read_piece(&PieceStore::piece_key(info_hash, 1))?;
        assert!(
            partial.len() < 4096,
            "the failed piece is short and must not be served as a full piece"
        );
        Ok(())
    }

    /// Build a single-file torrent (`range.bin`) whose piece hashes match the
    /// deterministic content this helper returns alongside the bencode bytes.
    fn range_torrent(piece_length: usize, num_pieces: usize) -> (Vec<u8>, Vec<u8>) {
        let total = piece_length * num_pieces;
        let content: Vec<u8> = (0..total)
            .map(|i| {
                // Mix the piece index into every byte so adjacent pieces
                // differ; with a purely periodic pattern a wrong-piece read
                // would still match the expected bytes.
                let piece = (i / piece_length) as u8;
                (i as u8)
                    .wrapping_mul(31)
                    .wrapping_add(7)
                    .wrapping_add(piece.wrapping_mul(97))
            })
            .collect();
        let mut hashes = Vec::with_capacity(20 * num_pieces);
        for piece in 0..num_pieces {
            let mut hasher = sha1_smol::Sha1::new();
            hasher.update(&content[piece * piece_length..(piece + 1) * piece_length]);
            hashes.extend_from_slice(&hasher.digest().bytes());
        }
        let announce = "http://127.0.0.1:0/announce";
        let mut torrent = Vec::new();
        torrent.push(b'd');
        torrent.extend_from_slice(b"8:announce");
        torrent.extend_from_slice(announce.len().to_string().as_bytes());
        torrent.push(b':');
        torrent.extend_from_slice(announce.as_bytes());
        torrent.extend_from_slice(b"4:infod");
        torrent.extend_from_slice(b"6:lengthi");
        torrent.extend_from_slice(total.to_string().as_bytes());
        torrent.push(b'e');
        torrent.extend_from_slice(b"4:name9:range.bin");
        torrent.extend_from_slice(b"12:piece lengthi");
        torrent.extend_from_slice(piece_length.to_string().as_bytes());
        torrent.push(b'e');
        torrent.extend_from_slice(b"6:pieces");
        torrent.extend_from_slice(hashes.len().to_string().as_bytes());
        torrent.push(b':');
        torrent.extend_from_slice(&hashes);
        torrent.extend_from_slice(b"ee");
        (torrent, content)
    }

    fn store_two_cached_pieces(
        store: &PieceStore,
        info: &TorrentInfo,
        content: &[u8],
        piece_length: usize,
    ) -> TorrentResult<String> {
        let info_hash = hex::encode(info.info_hash()?);
        for piece_idx in 0..2i32 {
            let key = PieceStore::piece_key(&info_hash, piece_idx);
            let path = {
                let cache = store.cache_manager();
                let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
                c.ensure_piece_dir(&key)?
            };
            let start = piece_idx as usize * piece_length;
            std::fs::write(&path, &content[start..start + piece_length])?;
            store.register_piece(&info_hash, piece_idx, piece_length as u64)?;
        }
        Ok(info_hash)
    }

    /// C-4.1.2: a complete L2 range is served on the calling thread with only
    /// the requested bytes read, even when the range crosses a piece boundary,
    /// and each piece's access record is refreshed (C-5.1.4).
    #[test]
    fn read_cached_range_serves_cross_piece_range_and_refreshes_hits() -> TorrentResult<()> {
        let piece_length = 16_384usize;
        let (torrent, content) = range_torrent(piece_length, 2);
        assert_ne!(
            &content[..piece_length],
            &content[piece_length..piece_length * 2],
            "adjacent pieces must differ so a wrong-piece read cannot match"
        );
        let info = TorrentInfo::from_bytes(torrent)?;
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);
        let info_hash = store_two_cached_pieces(&store, &info, &content, piece_length)?;

        let offset = (piece_length - 100) as u64;
        match store.read_cached_range(&info, 0, offset, 300)? {
            CachedRangeRead::Ready(data) => {
                assert_eq!(data, &content[offset as usize..offset as usize + 300]);
            }
            other => panic!("expected Ready for a complete range, got {other:?}"),
        }

        let first_key = PieceStore::piece_key(&info_hash, 0);
        let second_key = PieceStore::piece_key(&info_hash, 1);
        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert_eq!(c.piece_hit_count(&first_key), 1);
            assert_eq!(c.piece_hit_count(&second_key), 1);
        }

        // A second hit refreshes both records again.
        assert!(matches!(
            store.read_cached_range(&info, 0, offset, 300)?,
            CachedRangeRead::Ready(_)
        ));
        let cache = store.cache_manager();
        let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
        assert_eq!(c.piece_hit_count(&first_key), 2);
        assert_eq!(c.piece_hit_count(&second_key), 2);
        Ok(())
    }

    /// A missing, unregistered or truncated piece turns the range into a
    /// `Miss` so the caller falls back to the deferred download path.
    #[test]
    fn read_cached_range_misses_when_a_piece_is_missing_or_truncated() -> TorrentResult<()> {
        let piece_length = 16_384usize;
        let (torrent, content) = range_torrent(piece_length, 2);
        let info = TorrentInfo::from_bytes(torrent)?;
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        // Nothing cached yet → miss.
        assert!(matches!(
            store.read_cached_range(&info, 0, 0, 128)?,
            CachedRangeRead::Miss
        ));

        let info_hash = store_two_cached_pieces(&store, &info, &content, piece_length)?;
        assert!(matches!(
            store.read_cached_range(&info, 0, 0, 128)?,
            CachedRangeRead::Ready(_)
        ));

        // Truncate the second piece: a range touching it must miss, while a
        // range wholly inside piece 0 still hits.
        let second_key = PieceStore::piece_key(&info_hash, 1);
        let second_path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.piece_path(&second_key).expect("valid piece key")
        };
        std::fs::write(&second_path, b"short")?;
        assert!(matches!(
            store.read_cached_range(&info, 0, 0, 128)?,
            CachedRangeRead::Ready(_)
        ));
        assert!(matches!(
            store.read_cached_range(&info, 0, piece_length as u64, 128)?,
            CachedRangeRead::Miss
        ));

        // Removing a registered piece must also miss rather than serve stale
        // metadata.
        std::fs::remove_file(&second_path)?;
        assert!(matches!(
            store.read_cached_range(&info, 0, piece_length as u64, 128)?,
            CachedRangeRead::Miss
        ));
        Ok(())
    }

    /// Offset at or past the file end is an empty range (`Empty`), distinct
    /// from a cache miss.
    #[test]
    fn read_cached_range_reports_empty_past_eof() -> TorrentResult<()> {
        let piece_length = 16_384usize;
        let (torrent, _content) = range_torrent(piece_length, 2);
        let info = TorrentInfo::from_bytes(torrent)?;
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);

        assert!(matches!(
            store.read_cached_range(&info, 0, (piece_length * 2) as u64, 1)?,
            CachedRangeRead::Empty
        ));
        assert!(matches!(
            store.read_cached_range(&info, 0, 0, 0)?,
            CachedRangeRead::Empty
        ));
        Ok(())
    }

    /// The geometry cache must not change the L2 precheck's answer: all
    /// pieces registered and on disk → true; a missing file → false; an empty
    /// range → true.
    #[test]
    fn pieces_on_disk_matches_cached_layout() -> TorrentResult<()> {
        let piece_length = 16_384usize;
        let (torrent, content) = range_torrent(piece_length, 2);
        let info = TorrentInfo::from_bytes(torrent)?;
        let temp_dir = TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(temp_dir.path(), 1024 * 1024)?));
        let store = PieceStore::new(cache);
        let info_hash = store_two_cached_pieces(&store, &info, &content, piece_length)?;

        {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            assert!(PieceStore::pieces_on_disk(&c, &info, 0, 0, 128)?);
            assert!(PieceStore::pieces_on_disk(
                &c,
                &info,
                0,
                (piece_length - 100) as u64,
                300
            )?);
            assert!(PieceStore::pieces_on_disk(
                &c,
                &info,
                0,
                (piece_length * 2) as u64,
                1
            )?);
        }

        let second_key = PieceStore::piece_key(&info_hash, 1);
        let second_path = {
            let cache = store.cache_manager();
            let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
            c.piece_path(&second_key).expect("valid piece key")
        };
        std::fs::remove_file(&second_path)?;
        let cache = store.cache_manager();
        let c = cache.lock().map_err(|_| PieceStore::poisoned())?;
        assert!(!PieceStore::pieces_on_disk(
            &c,
            &info,
            0,
            (piece_length - 100) as u64,
            300
        )?);
        Ok(())
    }
}
