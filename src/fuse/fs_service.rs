//! `FsService` — the filesystem application service layer.
//!
//! This is where the domain logic lives: inode resolution, `.torrent`
//! lifecycle persistence, data reads (local vs. remote), and `.stats`
//! rendering. `FsService` imports **neither** `fuser` **nor** `libc`; it
//! returns domain results (`FsError`, `Attr`, `ReadOutcome`, …) and leaves all
//! protocol/errno adaptation to `TorrentFs` (the thin adapter in `super::mod`).
//!
//! See the architecture design doc §5.2 for the namespace × operation table.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tracing::{debug, error, info, warn};

use sha1_smol::Sha1;

use crate::config::TorrentfsConfig;
use crate::db::MoveOverwriteResult;
use crate::domain::fs_error::{FsError, FsResult};
use crate::infrastructure::download::{pieces_for_range, CachedRangeRead, PieceStore};
use crate::infrastructure::metrics::Metrics;
use crate::metadata::TorrentInfo;
use crate::services::boundaries::{EntryInvalidator, ReadCancelSink};
use crate::services::cache::CacheHandle;
use crate::services::db::{DbHandle, TorrentDb};
use crate::services::download::DownloadService;
use crate::services::torrent::{ContentVersion, FileIdentity, TorrentService};

use super::fs_types::{
    Attr, Created, DirEntry, Entry, FileKind, OpenMode, OpenOutcome, ReadOutcome, StatsKind,
};
use super::inodes::{
    DataInode, InodeData, InodeManager, NamespaceRevision, DATA_DIR_INO_BASE, DATA_INO,
    DATA_TORRENT_INO_BASE, INVALID_INO, MAX_TORRENT_SIZE, METADATA_INO, NEXT_FH, NEXT_INO,
    ROOT_INO, STATS_INO,
};
#[cfg(test)]
use super::inodes::{DATA_FILE_INO_BASE, SOURCE_PATH_DIR_INO_BASE};
use super::lookup::{DataResolver, PendingIndexCache};
use super::stats::{generate_directory_stats, generate_global_stats};

/// maximum number of entries in the L1 range cache.  Each entry
/// caches a `(offset, size)` slice read from a torrent file.  When the
/// cache is full, inserting a new entry clears all existing entries —
/// coarse but bounded: the L1 cache is a hot-zone optimization, and
/// clearing it only causes a few L2 disk re-reads.
const MAX_L1_ENTRIES: usize = 256;

/// One L1 range cache entry: the bytes a read returned plus the pieces that
/// served them.  The attribution lets an L1 hit apply per-piece access
/// accounting (C-5.1.4) and the publication-failure rules (C-5.5.4/C-5.5.7)
/// without re-reading metadata or the state database.
#[derive(Clone)]
pub(crate) struct L1RangeEntry {
    pub(crate) data: Vec<u8>,
    info_hash: String,
    pieces: Vec<i32>,
}

impl L1RangeEntry {
    fn for_range(info: &TorrentInfo, file_index: i32, offset: u64, data: Vec<u8>) -> Self {
        let size = u32::try_from(data.len()).unwrap_or(u32::MAX);
        let (info_hash, pieces) = pieces_for_range(info, file_index, offset, size);
        Self {
            data,
            info_hash,
            pieces,
        }
    }

    /// Whether any piece that served this range has an uncleared publication
    /// failure.  C-4.1.8 forbids an L1 hit from skipping C-5.5.4/C-5.5.7.
    fn has_publish_failure(&self) -> bool {
        !self.pieces.is_empty()
            && self
                .pieces
                .iter()
                .any(|&piece| libtorrent_sys::fault::piece_publish_failed(&self.info_hash, piece))
    }
}

#[cfg(test)]
impl From<Vec<u8>> for L1RangeEntry {
    fn from(data: Vec<u8>) -> Self {
        Self {
            data,
            info_hash: String::new(),
            pieces: Vec::new(),
        }
    }
}

/// Insert a non-empty range into the L1 cache under its actual returned byte
/// length (C-4.1.8): a short read prefix must not answer a longer request.
/// Shared by the L2 synchronous path and the deferred settlement path, which
/// each insert at most once per request group.
pub(crate) fn insert_l1_range(
    cache: &Mutex<HashMap<String, L1RangeEntry>>,
    file_id: i64,
    offset: u64,
    data: &[u8],
    info: &TorrentInfo,
    file_index: i32,
) {
    if data.is_empty() {
        return;
    }
    let Ok(mut cache) = cache.lock() else {
        return;
    };
    if cache.len() >= MAX_L1_ENTRIES {
        cache.clear();
    }
    cache.insert(
        format!("{}:{}:{}", file_id, offset, data.len()),
        L1RangeEntry::for_range(info, file_index, offset, data.to_vec()),
    );
}

/// Refresh the per-piece access records for a range answered from L1
/// (C-5.1.4): the read was served by those pieces, so their cache records
/// must count the hit even though L2 was bypassed.  Records that are no
/// longer available are skipped because `record_access` would count them as
/// misses.
fn record_l1_hit_access(cache_manager: Option<CacheHandle>, entry: &L1RangeEntry) {
    let Some(cache) = cache_manager else {
        return;
    };
    let Ok(mut cache) = cache.lock() else {
        return;
    };
    for &piece in &entry.pieces {
        let piece_key = PieceStore::piece_key(&entry.info_hash, piece);
        if cache.is_piece_available(&piece_key) {
            let _ = cache.record_access(&piece_key);
        }
    }
}

/// how long `rename` waits for a concurrently in-flight
/// `add_torrent` (spawned detached by `release`) to settle its DB
/// insert before giving up and failing the rename.
const PENDING_ADD_TIMEOUT: Duration = Duration::from_secs(5);

/// `(source row id, landed content id)` whose in-flight reads are queued for
/// the adapter's drain; `None` marks a removed row.
type CancelledRead = (i64, Option<i64>);

/// Guard against a silent 0-byte EOF: when `read_file_range` returns empty
/// data for a non-zero `size`, translate it into `Err(FsError::NoPeers)` (→
/// ENODATA). An empty result can happen when `pieces_on_disk` and the
/// engine's `file_offset` FFI disagree on `file_start_offset`; returning it
/// as EOF would make the kernel (and `dd`) see a clean end-of-file and the
/// user never learn the download failed. `read` guarantees `size > 0`
/// whenever data is expected.
#[cfg(test)]
fn guard_empty_read(data: &[u8], size: u32) -> Result<(), FsError> {
    if data.is_empty() && size > 0 {
        Err(FsError::NoPeers(format!(
            "Read returned 0 bytes for size {} \
             (possible file_offset mismatch)",
            size
        )))
    } else {
        Ok(())
    }
}

/// Cached listing of one `data/` directory.
///
/// The kernel reads a directory a few hundred entries at a time, so one `ls` of
/// a 14 000-file torrent issues ~25 `readdir` calls; rebuilding the listing — a
/// full SQL pass over the directory — for each of them burned ~1.2 s of
/// dispatch CPU per `ls`. The listing is keyed by the state it was derived from
/// (`data_readdir_state`), so any write or in-flight add invalidates it: there
/// is no TTL, and a directory whose contents changed is never served stale.
///
/// Only the most recently listed directory is kept — the cache exists for the
/// consecutive pages of one listing — which bounds its memory to one listing.
struct DataReaddirCache {
    ino: u64,
    state: (u64, u64),
    entries: Vec<DirEntry>,
}

/// Snapshot of the metadata-namespace inode table.
///
/// `by_parent` keeps each directory's children in inode order, the order
/// `readdir` assigns offsets in; `by_name` answers a by-name lookup for one
/// parent. Both are rebuilt only after the table changed, so a directory
/// listing and a by-name resolution cost O(page) / O(1) instead of a scan of
/// every inode (C-11.6 / F2).
struct MetadataIndex {
    generation: u64,
    inode_count: usize,
    by_parent: HashMap<u64, Vec<(u64, FileKind, String)>>,
    by_name: HashMap<u64, HashMap<String, u64>>,
}

/// Metadata-namespace caches and identities that must stay coherent with
/// `inode_mgr.inodes`.
///
/// The inode table stays on `InodeManager`, but the cached index, the
/// pending-torrent index cache, the projection eviction queue and the read
/// identities all describe that table. The table's write interface
/// (`InodeTable`) advances the shared [`NamespaceRevision`] held here on
/// every mutation, so the caches below rebuild on the next access no matter
/// which operation wrote the table; [`Self::invalidate`] covers the remaining
/// namespace inputs that live outside the table ([`FsService::open_rejected`]).
struct NamespaceState {
    /// `(source_path, filename)` keys whose background persist has landed and
    /// whose cached `data/` projection therefore has to be evicted.
    ///
    /// A background thread cannot touch the inode tables (FUSE dispatch is
    /// single-threaded), so it queues the key here and the dispatch side drains
    /// the queue before answering the next request. See
    /// [`FsService::drain_projection_evictions`].
    pending_projection_evictions: Arc<Mutex<Vec<(String, String)>>>,
    /// Snapshot of the metadata-namespace inode table: children per parent in
    /// inode order (the order readdir offsets are assigned in) plus a
    /// name->inode map. Rebuilt only when the table changed, so name
    /// resolution and directory paging never scan the whole table per request
    /// (C-11.6 / F2).
    metadata_index: Option<MetadataIndex>,
    /// Revision of the metadata inode table shared with `InodeTable`. A
    /// cached [`MetadataIndex`] whose generation differs is rebuilt before
    /// use, so it can never outlive its snapshot.
    revision: NamespaceRevision,
    /// Read identity per live data-file inode (see [`FileIdentity`]).
    ///
    /// Filled by `lookup`/`readdir` from the identities the write and
    /// projection already prepared for the source, so a read of an open file
    /// never resolves identity from the database — evicting the prepared
    /// source cache cannot turn a read into a whole-table load. Entries live
    /// exactly as long as the inode they describe.
    read_identities: HashMap<u64, Arc<FileIdentity>>,
    /// Built pending-torrent lookups, invalidated whenever metadata content or
    /// inode structure changes (see [`PendingIndexCache`]).
    pending_index_cache: Arc<Mutex<PendingIndexCache>>,
    /// Table revision [`Self::pending_index_cache`] last dropped the pending
    /// cache at. Table writes advance the revision directly, so the check
    /// happens lazily when the cache is handed out.
    pending_index_generation: AtomicU64,
}

impl NamespaceState {
    fn new(revision: NamespaceRevision) -> Self {
        Self {
            pending_projection_evictions: Arc::new(Mutex::new(Vec::new())),
            metadata_index: None,
            pending_index_generation: AtomicU64::new(revision.current()),
            revision,
            read_identities: HashMap::new(),
            pending_index_cache: Arc::new(Mutex::new(PendingIndexCache::new())),
        }
    }

    /// Mark the cached metadata index and pending-torrent lookups stale.
    /// Table writes already advance the shared revision; this covers namespace
    /// changes that are not table writes (a rejected inode entering or leaving
    /// `open_rejected`).
    fn invalidate(&mut self) {
        self.revision.bump();
        self.invalidate_pending_index();
    }

    /// Drop every built pending-torrent index. A pending `.torrent` can be
    /// rewritten while its persist is in flight, so any structural or content
    /// change must not leave a lookup serving the old tree.
    fn invalidate_pending_index(&mut self) {
        if let Ok(mut cache) = self.pending_index_cache.lock() {
            cache.invalidate();
            self.pending_index_generation
                .store(self.revision.current(), Ordering::SeqCst);
        }
    }

    fn pending_index_cache(&self) -> &Arc<Mutex<PendingIndexCache>> {
        let current = self.revision.current();
        if self.pending_index_generation.load(Ordering::SeqCst) != current {
            if let Ok(mut cache) = self.pending_index_cache.lock() {
                cache.invalidate();
                self.pending_index_generation
                    .store(current, Ordering::SeqCst);
            }
        }
        &self.pending_index_cache
    }

    fn projection_eviction_queue(&self) -> Arc<Mutex<Vec<(String, String)>>> {
        Arc::clone(&self.pending_projection_evictions)
    }

    #[cfg(test)]
    fn queue_projection_eviction(&self, key: (String, String)) {
        if let Ok(mut guard) = self.pending_projection_evictions.lock() {
            guard.push(key);
        }
    }

    fn take_projection_evictions(&mut self) -> Vec<(String, String)> {
        match self.pending_projection_evictions.lock() {
            Ok(mut guard) => std::mem::take(&mut *guard),
            Err(e) => {
                error!("Mutex poisoned in drain_projection_evictions(): {}", e);
                Vec::new()
            }
        }
    }

    fn read_identity(&self, ino: u64) -> Option<Arc<FileIdentity>> {
        self.read_identities.get(&ino).cloned()
    }

    fn has_read_identity(&self, ino: u64) -> bool {
        self.read_identities.contains_key(&ino)
    }

    fn bind_read_identity(&mut self, ino: u64, identity: Arc<FileIdentity>) {
        self.read_identities.insert(ino, identity);
    }

    fn retain_read_identities(&mut self, live_inodes: &HashMap<u64, DataInode>) {
        self.read_identities
            .retain(|ino, _| live_inodes.contains_key(ino));
    }

    /// The metadata-namespace child index, rebuilt when the inode table
    /// changed since the snapshot was taken.
    fn metadata_index(
        &mut self,
        inodes: &HashMap<u64, InodeData>,
        open_rejected: &HashSet<u64>,
    ) -> &MetadataIndex {
        let revision = self.revision.current();
        let stale = match &self.metadata_index {
            Some(index) => index.generation != revision || index.inode_count != inodes.len(),
            None => true,
        };
        if stale {
            let mut by_parent: HashMap<u64, Vec<(u64, FileKind, String)>> = HashMap::new();
            let mut by_name: HashMap<u64, HashMap<String, u64>> = HashMap::new();
            for (ino, data) in inodes {
                // A rejection deferred by an open rewrite is not in the
                // namespace: only that handle still names the inode.
                if open_rejected.contains(ino) {
                    continue;
                }
                let (parent, name, kind) = match data {
                    InodeData::Directory { parent, name } if !name.is_empty() => {
                        (*parent, name, FileKind::Directory)
                    }
                    InodeData::File {
                        parent,
                        name,
                        unlinked,
                        ..
                    } if !*unlinked => (*parent, name, FileKind::RegularFile),
                    // Root ("") and unlinked-but-open files are invisible.
                    _ => continue,
                };
                by_parent
                    .entry(parent)
                    .or_default()
                    .push((*ino, kind, name.clone()));
                by_name
                    .entry(parent)
                    .or_default()
                    .insert(name.clone(), *ino);
            }
            // Entry order fixes the paging offsets, so it must not depend on
            // the map's iteration order.
            for children in by_parent.values_mut() {
                children.sort_unstable_by_key(|(ino, ..)| *ino);
            }
            self.metadata_index = Some(MetadataIndex {
                generation: revision,
                inode_count: inodes.len(),
                by_parent,
                by_name,
            });
        }
        self.metadata_index
            .as_ref()
            .expect("metadata index was just built")
    }
}

/// Entries kept in the L3 (parsed metadata) cache. The contract only requires
/// a bound (C-4.1.3), so the size is ours to choose: matching
/// `MAX_PREPARED_SOURCES` keeps every source row the read path can be serving
/// resident, so a library-wide burst does not clear the table and pay a DB
/// read plus bencode parse on every request. Clearing on overflow stays; a
/// cold entry costs one extra parse.
const MAX_L3_ENTRIES: usize = 256;

/// Most entries one `readdir` call returns.
///
/// A kernel readdir reply holds roughly a hundred entries, so a page this size
/// never forces an extra round trip.  The cap is what keeps one call's cost
/// independent of the directory size: returning the whole remainder made a
/// walk at one-entry granularity quadratic — every call filtered the listing
/// and cloned its tail.
const READDIR_PAGE_ENTRIES: usize = 128;

/// At most one page of the entries after `offset`, the last one the kernel
/// accepted.
///
/// `entries` carry strictly increasing offsets, so the resume point is found by
/// binary search and only the returned page is cloned.
fn page_after_offset(entries: &[DirEntry], offset: i64) -> Vec<DirEntry> {
    let start = entries.partition_point(|entry| entry.offset <= offset);
    let end = start
        .saturating_add(READDIR_PAGE_ENTRIES)
        .min(entries.len());
    entries[start..end].to_vec()
}

/// Send one `inval_entry` and log a failure.
///
/// The persist thread invalidates a superset of what the kernel may hold, so
/// the sink is expected to treat a missing parent/entry as success
/// (`Notifier` maps `ENOENT` that way). Anything it does surface is a real
/// failure worth a warning.
fn notify_inval_entry(sink: &Arc<dyn EntryInvalidator>, parent: u64, name: &str) {
    if let Err(error) = sink.inval_entry(parent, OsStr::new(name)) {
        warn!(
            "inval_entry(parent={}, name={}) failed: {}",
            parent, name, error
        );
    }
}

pub struct FsService {
    pub inode_mgr: InodeManager,
    pub db: Option<DbHandle>,
    pub torrent_service: Option<TorrentService>,
    pub processing_torrents: Arc<Mutex<HashMap<(String, String), ()>>>,
    /// signalled whenever an entry is removed from
    /// `processing_torrents`, so a `rename` blocked on an in-flight
    /// `add_torrent` wakes immediately instead of polling.
    pub processing_torrents_cv: Arc<Condvar>,
    /// `(source_path, filename) -> error message` for `.torrent`
    /// files whose async DB persistence failed.  `lookup`/`readdir` on the
    /// `data/` mirror consult this to surface the failure as EIO instead of
    /// silently omitting the torrent (FUSE_RELEASE errors are ignored by the
    /// kernel, so the failure cannot propagate through `release` itself).
    pub persist_errors: Arc<Mutex<HashMap<(String, String), String>>>,
    pub download_service: Option<Arc<DownloadService>>,
    pub torrent_data_cache: Arc<Mutex<HashMap<String, L1RangeEntry>>>,
    pub torrent_info_cache: Arc<Mutex<HashMap<String, Arc<TorrentInfo>>>>,
    pub listen_addr: String,
    pub metrics: Arc<Metrics>,
    /// kernel cache invalidation handle.  Set once after
    /// `fuser::spawn_mount2` returns (main wires `bg.notifier()` into
    /// here).  When set, `unlink`/`rmdir`/`rename` call
    /// [`EntryInvalidator::inval_entry`] to immediately purge the kernel dentry
    /// cache for removed `data/` entries, so the stale mirror vanishes
    /// at once instead of lingering for the 1s FUSE TTL.
    pub notifier: Arc<OnceLock<Option<Arc<dyn EntryInvalidator>>>>,
    /// most recent `data/` listing, so the kernel's per-page `readdir` calls do
    /// not each rebuild it. See [`DataReaddirCache`].
    data_readdir_cache: Option<DataReaddirCache>,
    /// Metadata-namespace caches and identities kept coherent with
    /// `inode_mgr.inodes`: every table write advances the revision held by
    /// [`NamespaceState`], and `open_rejected` changes go through its
    /// invalidate.
    namespace: NamespaceState,
    /// Source row ids whose in-flight reads must be resolved with `EIO`
    /// because the row was removed or repointed, paired with the landed
    /// content id (`None` for a removal) that superseded them (C-4.5.3).
    /// Filled by the removal paths and by the persist thread; the adapter
    /// drains this after the operation that produced it returns, and the
    /// persist thread also settles its entry immediately through
    /// [`Self::read_cancel_sink`].
    pub(crate) cancelled_reads: Arc<Mutex<Vec<CancelledRead>>>,
    /// Authoritative content pointer per source row, shared with
    /// [`TorrentService`]: the write that moves the pointer publishes the new
    /// content id here before its identities become observable. A deferred
    /// read registers the content id from its own identity snapshot, so a
    /// read of the landed content can never be mistaken for the old one.
    pub(crate) content_versions: Arc<Mutex<HashMap<i64, ContentVersion>>>,
    /// Immediate cancellation sink for the background persist thread. Wired by
    /// the FUSE adapter once the pending table exists; a service used without
    /// an adapter (unit tests) leaves it unset and relies on the queue.
    pub read_cancel_sink: Arc<OnceLock<Arc<dyn ReadCancelSink>>>,
    /// Last persisted bytes of a metadata `.torrent` inode, shared with the
    /// persist thread instead of copied: `release` moves the buffer here as an
    /// `Arc` and the thread takes another handle. Reads/writes adopt it back
    /// (zero-copy once the thread is done) when the inode's own buffer is
    /// empty.
    buffered_torrents: HashMap<u64, Arc<Vec<u8>>>,
    /// Rejected `.torrent` writes a same-name retry may still name through the
    /// kernel's cached dentry, oldest first (see
    /// [`Self::restore_rejected_metadata`]).
    rejected_metadata: Vec<RejectedMetadata>,
    /// Rejected `.torrent` inodes a rewrite still holds open. They stay out of
    /// the metadata namespace until that handle closes (see
    /// [`Self::retire_rejected_torrent`]).
    open_rejected: HashSet<u64>,
}

/// What one close has to do with the bytes it took out of its inode.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseVerdict {
    Empty,
    Oversized,
    Invalid,
    Valid,
}

/// One rejected `.torrent` write remembered until its kernel dentry expires.
///
/// The kernel keeps the dentry its CREATE reply installed. `release` deletes
/// the inode and asks for that dentry to be invalidated, but the notification
/// is best-effort and FUSE `RELEASE` runs in the background, so the first
/// `O_TRUNC` retry can still resolve to the deleted inode. Answering `ENOENT`
/// there would let the cache decide the retry instead of its content
/// (C-2.4.4).
struct RejectedMetadata {
    /// The inode the rejection deleted, which the stale dentry still names.
    ino: u64,
    /// Directory the rejected file lived in.
    parent: u64,
    /// The rejected file's name.
    name: String,
    /// When the rejection happened; entries expire with the kernel entry.
    at: Instant,
}

/// How long a rejection stays recognizable by the inode it deleted: the FUSE
/// entry TTL (1 s) plus margin, since the kernel may keep serving the dentry
/// until then.
const REJECTED_METADATA_TTL: Duration = Duration::from_secs(2);

// ── Kernel cache invalidation ─────────────────────────────────
// `EntryInvalidator::inval_entry` sends `FUSE_NOTIFY_INVAL_ENTRY`, purging the
// kernel's cached dentry immediately — otherwise the kernel serves a stale
// `data/` entry for the full 1s TTL after `rm metadata/foo.torrent`. The
// production sink is the `fuser::Notifier` extracted from `BackgroundSession`
// before `TorrentFs` is moved into the session and set once it is live; all
// calls are best-effort (a failure is swallowed by `Notifier::send_inval`).
impl FsService {
    /// Invalidate the kernel's cached dentry for `name` under `parent` in the
    /// `data/` subtree.  No-op when no sink is wired.
    fn inval_data_entry(&self, parent: u64, name: &str) {
        if let Some(Some(notifier)) = self.notifier.get() {
            if let Err(e) = notifier.inval_entry(parent, OsStr::new(name)) {
                warn!(
                    "inval_entry(parent={}, name={}) failed: {}",
                    parent, name, e
                );
            }
        }
    }

    /// Invalidate the kernel's cached dentry for a rejected `metadata/` entry.
    ///
    /// Sent from a detached thread: `FUSE_NOTIFY_INVAL_ENTRY` takes the parent
    /// directory's inode lock, and the kernel already holds it for the request
    /// whose rejection we are answering, so notifying from the dispatch thread
    /// deadlocks the mount. The persist thread notifies detached for the same
    /// reason. `data/` parents have no such lock held, which is why
    /// [`Self::inval_data_entry`] can stay synchronous.
    fn inval_metadata_entry_detached(&self, parent: u64, name: &str) {
        let Some(Some(sink)) = self.notifier.get() else {
            return;
        };
        let sink = Arc::clone(sink);
        let name = name.to_string();
        std::thread::spawn(move || notify_inval_entry(&sink, parent, &name));
    }

    /// Split a `data/` source-path directory into its `(parent_ino, name)`
    /// for `inval_entry`.  A top-level path like `"cat-a"` has parent
    /// `DATA_INO` and name `"cat-a"`.  A nested path like `"cat-a/sub"`
    /// has parent `make_source_path_dir_ino("cat-a")` and name `"sub"`.
    fn split_data_dir_parent(path: &str) -> (u64, String) {
        match path.rsplit_once('/') {
            Some((parent_path, name)) => (
                InodeManager::make_source_path_dir_ino(parent_path),
                name.to_string(),
            ),
            None => (DATA_INO, path.to_string()),
        }
    }

    /// Drop the cached `data/` inodes an overwrite superseded, promote a
    /// pending-window root to the landed row, and refresh the root's display
    /// name.
    ///
    /// Runs on the dispatch thread; the kernel is told by the persist thread
    /// instead (see `release`), because a notification from here would take the
    /// lock an in-flight lookup already holds. A row-backed root is refreshed
    /// in place: its inode is derived from the source row, which survives the
    /// overwrite. A pending-window root is promoted in place for the same
    /// reason one step earlier — the kernel may already hold its hash-derived
    /// inode, and the contract wants the temporary projection gone, not the
    /// walk broken. Pending children are dropped: the promoted root resolves
    /// children from the row, so no reader is left for the bencode entries.
    fn evict_projection(&mut self, source_path: &str, filename: &str) {
        // Cached children carry their root's source id; once the source was
        // repointed, every cached child under that id is replaced content.
        let superseded_ids: Vec<i64> = self
            .inode_mgr
            .data_inodes
            .values()
            .filter_map(|data_inode| match data_inode {
                DataInode::TorrentRoot {
                    torrent_id,
                    source_path: cached_source_path,
                    filename: cached_filename,
                    ..
                } if *torrent_id != 0
                    && cached_source_path.as_str() == source_path
                    && cached_filename.as_str() == filename =>
                {
                    Some(*torrent_id)
                }
                _ => None,
            })
            .collect();

        // The row is the post-overwrite truth. Read it before touching the
        // tables so the promotion below can carry its id and display name.
        let landed = self.db.as_ref().and_then(|db| {
            let guard = db.lock().ok()?;
            guard
                .get_torrent_by_filename_and_source_path(filename, source_path)
                .ok()
                .flatten()
        });

        self.inode_mgr
            .data_inodes
            .retain(|_, data_inode| match data_inode {
                DataInode::TorrentRoot { .. } | DataInode::SourcePathDir { .. } => true,
                DataInode::TorrentDir {
                    torrent_id: 0,
                    torrent_source_path,
                    torrent_filename,
                    ..
                }
                | DataInode::TorrentFile {
                    torrent_id: 0,
                    torrent_source_path,
                    torrent_filename,
                    ..
                } => {
                    torrent_source_path.as_str() != source_path
                        || torrent_filename.as_str() != filename
                }
                DataInode::TorrentDir { torrent_id, .. }
                | DataInode::TorrentFile { torrent_id, .. } => !superseded_ids.contains(torrent_id),
            });
        self.retain_live_read_identities();

        let Some(torrent) = landed else {
            return;
        };
        let pending_ino = InodeManager::make_pending_torrent_ino(source_path, filename);
        for (ino, data_inode) in self.inode_mgr.data_inodes.iter_mut() {
            if let DataInode::TorrentRoot {
                torrent_id, name, ..
            } = data_inode
            {
                if *torrent_id == torrent.id || (*torrent_id == 0 && *ino == pending_ino) {
                    *torrent_id = torrent.id;
                    name.clone_from(&torrent.name);
                }
            }
        }
    }

    /// Apply every projection eviction a background persist queued.
    ///
    /// Runs on the dispatch thread before a request is answered: superseded
    /// cached inodes are dropped, so the request resolves against the row the
    /// persist wrote. No kernel notification is issued here — the persist
    /// thread owns that (see `release`), because a notification from this
    /// context would take the lock the in-flight lookup already holds.
    fn drain_projection_evictions(&mut self) {
        for (source_path, filename) in self.namespace.take_projection_evictions() {
            self.evict_projection(&source_path, &filename);
        }
    }

    /// Authoritative content state of one source row, if this process has
    /// published one. `None` means the row predates this mount; a read of it
    /// is live because no replacement could have been observed.
    pub(crate) fn content_version(&self, torrent_id: i64) -> Option<ContentVersion> {
        self.content_versions
            .lock()
            .ok()
            .and_then(|versions| versions.get(&torrent_id).copied())
    }

    /// Read identity captured for a live data-file inode.
    pub(crate) fn read_identity(&self, ino: u64) -> Option<Arc<FileIdentity>> {
        self.namespace.read_identity(ino)
    }

    /// Bind the identity prepared for `ino`'s file to the inode.
    ///
    /// Runs on the projection path (lookup/readdir), never on `read`. A miss
    /// means the inode belongs to content the source has already left behind;
    /// the read then fails with `EIO` rather than materializing the new
    /// content's file table under an old inode.
    fn cache_read_identity(&mut self, ino: u64) {
        if self.namespace.has_read_identity(ino) {
            return;
        }
        let (source_id, file_id) = match self.inode_mgr.data_inodes.get(&ino) {
            Some(DataInode::TorrentFile {
                torrent_id,
                file_id,
                ..
            }) if *torrent_id != 0 => (*torrent_id, *file_id),
            _ => return,
        };
        let Some(ts) = &self.torrent_service else {
            return;
        };
        if let Some(identity) = ts.prepared_file_identity(source_id, file_id) {
            self.namespace.bind_read_identity(ino, identity);
        }
    }

    /// Drop identities whose inode no longer exists. Called after the
    /// projection removes data inodes so the map tracks inode lifetime.
    fn retain_live_read_identities(&mut self) {
        self.namespace
            .retain_read_identities(&self.inode_mgr.data_inodes);
    }

    /// Publish the content pointer a write just landed and settle every
    /// in-flight read of another content id immediately (C-4.5.3).
    ///
    /// The queue lets the adapter drain after the operation that produced it;
    /// the sink settles now so the background persist thread does not wait
    /// for another FUSE request.
    #[cfg(test)]
    pub(crate) fn record_content_published(&self, torrent_id: i64, content_id: i64) -> usize {
        Self::record_content_published_shared(
            &self.content_versions,
            &self.read_cancel_sink,
            &self.cancelled_reads,
            &self.metrics,
            torrent_id,
            Some(content_id),
        )
    }

    /// Mark a source row as removed and settle every in-flight read of it.
    pub(crate) fn record_source_removed(&self, torrent_id: i64) -> usize {
        Self::record_content_published_shared(
            &self.content_versions,
            &self.read_cancel_sink,
            &self.cancelled_reads,
            &self.metrics,
            torrent_id,
            None,
        )
    }

    /// Body of the two methods above, callable from the background persist
    /// thread, which cannot borrow the service.
    fn record_content_published_shared(
        versions: &Arc<Mutex<HashMap<i64, ContentVersion>>>,
        cancel_sink: &Arc<OnceLock<Arc<dyn ReadCancelSink>>>,
        cancelled: &Arc<Mutex<Vec<CancelledRead>>>,
        metrics: &Arc<Metrics>,
        torrent_id: i64,
        content_id: Option<i64>,
    ) -> usize {
        let version = match content_id {
            Some(id) => ContentVersion::Current(id),
            None => ContentVersion::Removed,
        };
        if let Ok(mut versions) = versions.lock() {
            versions.insert(torrent_id, version);
        }
        let settled = if let Some(sink) = cancel_sink.get() {
            let settled = sink.cancel_reads_not_for_content(torrent_id, content_id);
            metrics.pending_reads_dec_n(settled);
            settled
        } else {
            0
        };
        if let Ok(mut queue) = cancelled.lock() {
            if !queue.contains(&(torrent_id, content_id)) {
                queue.push((torrent_id, content_id));
            }
        }
        settled
    }

    /// Move the buffered bytes of one metadata `.torrent` inode out of the
    /// inode, returning `(name, parent, data)`.
    ///
    /// `None` when the inode is absent or not a regular file. The caller owns
    /// the buffer: either the persist thread takes it, or it is parked in
    /// [`Self::buffered_torrents`] as a shared handle so reads still work.
    fn take_buffered_file(&mut self, ino: u64) -> Option<(String, u64, Vec<u8>)> {
        let (name, parent, data) = match self.inode_mgr.inodes.get_mut(&ino) {
            Some(InodeData::File {
                name, parent, data, ..
            }) => (name.clone(), *parent, std::mem::take(data)),
            _ => return None,
        };
        if !data.is_empty() {
            return Some((name, parent, data));
        }
        // The inode's own buffer is empty because `release` already moved it
        // into `buffered_torrents`. A read-only open/close must hand back the
        // same bytes, not an empty buffer — otherwise the close would read as
        // a zero-byte overwrite and delete the row.
        let data = match self.buffered_torrents.remove(&ino) {
            Some(shared) => match Arc::try_unwrap(shared) {
                Ok(bytes) => bytes,
                Err(shared) => shared.as_slice().to_vec(),
            },
            None => Vec::new(),
        };
        Some((name, parent, data))
    }

    /// Put a buffer `take_buffered_file` moved out back when a recoverable
    /// step fails, so the close can be retried without losing the bytes.
    /// Prefers the inode's own slot (what `write`/`flush` expect) and parks a
    /// shared handle if the inode is already gone or occupied.
    fn restore_buffered_file(&mut self, ino: u64, data: Vec<u8>) {
        if let Some(InodeData::File { data: slot, .. }) = self.inode_mgr.inodes.get_mut(&ino) {
            if slot.is_empty() {
                *slot = data;
                return;
            }
        }
        self.buffered_torrents.insert(ino, Arc::new(data));
    }

    /// Bytes buffered for one metadata `.torrent` inode.
    ///
    /// The inode's own buffer is authoritative while it is non-empty; after
    /// `release` moved the bytes into [`Self::buffered_torrents`] the shared
    /// handle serves reads until a write adopts it back.
    fn buffered_torrent_bytes(&self, ino: u64) -> Option<&[u8]> {
        match self.inode_mgr.inodes.get(&ino) {
            Some(InodeData::File { data, .. }) if !data.is_empty() => Some(data.as_slice()),
            Some(InodeData::File { .. }) => Some(
                self.buffered_torrents
                    .get(&ino)
                    .map_or(&[], |bytes| bytes.as_slice()),
            ),
            _ => None,
        }
    }

    /// Move a shared buffer parked by `release` back into the inode before a
    /// write mutates it. The move is zero-copy once the persist thread dropped
    /// its handle; only a write that races the in-flight persist copies.
    fn adopt_buffered_torrent(&mut self, ino: u64) {
        let Some(shared) = self.buffered_torrents.remove(&ino) else {
            return;
        };
        let Some(InodeData::File { data, .. }) = self.inode_mgr.inodes.get_mut(&ino) else {
            return;
        };
        if !data.is_empty() {
            return;
        }
        match Arc::try_unwrap(shared) {
            Ok(bytes) => *data = bytes,
            Err(shared) => *data = shared.as_slice().to_vec(),
        }
    }

    /// The metadata-namespace child index, rebuilt when the inode table
    /// changed since the snapshot was taken.
    fn metadata_index(&mut self) -> &MetadataIndex {
        self.namespace
            .metadata_index(&self.inode_mgr.inodes, &self.open_rejected)
    }

    /// Whether a live metadata inode other than `ino` already owns
    /// `(parent, name)` — a create that ran while `ino` was hidden behind
    /// [`Self::open_rejected`]. Scans the table because the name index hides
    /// `ino` and would answer with whichever duplicate it happens to insert
    /// last.
    fn name_owned_by_other(&self, ino: u64, parent: u64, name: &str) -> bool {
        self.inode_mgr.inodes.iter().any(|(other, data)| {
            if *other == ino {
                return false;
            }
            match data {
                InodeData::File {
                    parent: other_parent,
                    name: other_name,
                    unlinked: false,
                    ..
                } => *other_parent == parent && other_name == name,
                // A same-name directory owns the name just as a file does.
                InodeData::Directory {
                    parent: other_parent,
                    name: other_name,
                } => !other_name.is_empty() && *other_parent == parent && other_name == name,
                _ => false,
            }
        })
    }

    /// Resolve one child of a metadata directory by name.
    fn metadata_child(&mut self, parent: u64, name: &str) -> Option<u64> {
        self.metadata_index()
            .by_name
            .get(&parent)?
            .get(name)
            .copied()
    }
}

impl FsService {
    // ── Construction ────────────────────────────────────────────────────────

    pub fn new_with_cache_path(cache_path: PathBuf, config: &TorrentfsConfig) -> Self {
        if !cache_path.exists() {
            if let Err(e) = std::fs::create_dir_all(&cache_path) {
                warn!("Failed to create cache directory {:?}: {:?}", cache_path, e);
            }
        }
        let metrics = Arc::new(Metrics::new());
        let download_service = match DownloadService::new_with_metrics(
            cache_path.as_path(),
            config,
            metrics.clone(),
        ) {
            Ok(ds) => Some(Arc::new(ds)),
            Err(e) => {
                error!(
                    "Failed to initialize download engine (piece cache {:?}): {:?}. \
                         File content reads and seeding will be unavailable. \
                         Ensure the cache directory is writable by the current user — \
                         a state directory left over from a previous container run \
                         under a different user is the usual cause.",
                    cache_path, e
                );
                None
            }
        };

        let creation_time = Duration::from_secs(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        );

        let listen_addr = config
            .connections
            .listen_interfaces
            .clone()
            .unwrap_or_else(|| "0.0.0.0:6881".to_string());
        let inode_mgr = InodeManager::new(creation_time);
        let namespace = NamespaceState::new(inode_mgr.inodes.revision());
        Self {
            inode_mgr,
            db: None,
            processing_torrents_cv: Arc::new(Condvar::new()),
            torrent_service: None,
            processing_torrents: Arc::new(Mutex::new(HashMap::new())),
            persist_errors: Arc::new(Mutex::new(HashMap::new())),
            download_service,
            torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
            torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
            listen_addr,
            metrics,
            notifier: Arc::new(OnceLock::new()),
            data_readdir_cache: None,
            namespace,
            cancelled_reads: Arc::new(Mutex::new(Vec::new())),
            content_versions: Arc::new(Mutex::new(HashMap::new())),
            read_cancel_sink: Arc::new(OnceLock::new()),
            buffered_torrents: HashMap::new(),
            open_rejected: HashSet::new(),
            rejected_metadata: Vec::new(),
        }
    }

    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::new_with_cache_path(
            PathBuf::from("/tmp/torrentfs-cache"),
            &TorrentfsConfig::default_config(),
        )
    }

    pub fn new_with_db_and_cache<D: TorrentDb + 'static>(
        db: D,
        cache_path: PathBuf,
        config: &TorrentfsConfig,
    ) -> Self {
        let mut svc = Self::new_with_cache_path(cache_path, config);

        // Collect data from database before moving it.
        let (dirs, torrents, torrent_datas) = {
            let dirs = db.get_all_metadata_directories().unwrap_or_default();
            let torrents = db.get_all_torrents().unwrap_or_default();
            let torrent_datas: Vec<Vec<u8>> = torrents
                .iter()
                .filter_map(|t| t.torrent_data.clone())
                .collect();
            (dirs, torrents, torrent_datas)
        };

        let db_arc: DbHandle = Arc::new(Mutex::new(db));
        let torrent_service = TorrentService::new(db_arc.clone(), svc.download_service.clone());
        // Reads validate against the same publish map the write path updates.
        svc.content_versions = torrent_service.content_versions();
        svc.torrent_service = Some(torrent_service);
        svc.db = Some(db_arc);
        svc.inode_mgr.restore_metadata_inodes(dirs, torrents);

        // Recreate lightweight libtorrent handles for all persisted torrents so
        // peer/seed information and `.stats` piece status are visible without a
        // read.
        let mut infos_by_hash: HashMap<String, Arc<TorrentInfo>> = HashMap::new();
        if let Some(ds) = &svc.download_service {
            for data in torrent_datas {
                match TorrentInfo::from_bytes(data) {
                    Ok(info) => {
                        let name = info.name();
                        let info = Arc::new(info);
                        if let Ok(ih) = info.info_hash() {
                            infos_by_hash.insert(hex::encode(ih), info.clone());
                        }
                        if let Err(e) = ds.ensure_handle_lightweight(info) {
                            warn!(
                                "Failed to restore lightweight handle for torrent '{}': {:?}",
                                name, e
                            );
                        }
                    }
                    Err(e) => {
                        warn!("Failed to parse stored torrent data on startup: {:?}", e);
                    }
                }
            }
        }

        // background SHA-1 verification of on-disk cached pieces that
        // the startup scan re-registered as unverified. Runs asynchronously so
        // FUSE mount readiness is never blocked.
        if !infos_by_hash.is_empty() {
            if let Some(cache) = svc.get_cache_manager() {
                spawn_cache_verification(cache, infos_by_hash);
            }
        }

        svc
    }

    /// Get the piece cache shared with DownloadService.
    pub fn get_cache_manager(&self) -> Option<CacheHandle> {
        self.download_service
            .as_ref()
            .and_then(|ds| ds.get_cache_manager())
    }

    // ── Namespace-agnostic queries ──────────────────────────────────────────

    /// map a `data/` torrent-root lookup `(parent, name)` to its
    /// `(source_path, filename)` persist-error key, or `None` when `parent`
    /// is not a torrent-root parent (DATA_INO or a SourcePathDir).
    fn torrent_root_lookup_key(&self, parent: u64, name: &str) -> Option<(String, String)> {
        let source_path = if parent == DATA_INO {
            String::new()
        } else {
            match self.inode_mgr.data_inodes.get(&parent) {
                Some(DataInode::SourcePathDir { path }) => path.clone(),
                _ => return None,
            }
        };
        Some((source_path, name.to_string()))
    }

    /// the `source_path` a `data/` directory inode lists, or `None`
    /// when `ino` is not a directory whose children are torrent roots (i.e.
    /// DATA_INO or a SourcePathDir).
    fn data_dir_source_path(&self, ino: u64) -> Option<String> {
        if ino == DATA_INO {
            Some(String::new())
        } else {
            match self.inode_mgr.data_inodes.get(&ino) {
                Some(DataInode::SourcePathDir { path }) => Some(path.clone()),
                _ => None,
            }
        }
    }

    pub fn lookup(&mut self, parent: u64, name: &str) -> FsResult<Option<Entry>> {
        self.drain_projection_evictions();
        if parent == ROOT_INO {
            return Ok(match name {
                "metadata" => Some(Entry {
                    ino: METADATA_INO,
                    attr: self.inode_mgr.attr_for_dir(METADATA_INO, true),
                }),
                "data" => Some(Entry {
                    ino: DATA_INO,
                    attr: self.inode_mgr.attr_for_dir(DATA_INO, false),
                }),
                ".stats" => {
                    let stats_size = self.read_stats(StatsKind::Global).len() as u64;
                    Some(Entry {
                        ino: STATS_INO,
                        attr: self.inode_mgr.attr_for_file(STATS_INO, stats_size),
                    })
                }
                _ => None,
            });
        }

        // Handle .stats virtual file for data/ subtree directories.
        if name == ".stats" {
            if parent == DATA_INO {
                let stats_ino = InodeManager::make_stats_ino(parent);
                let content = self.generate_dir_stats_content("");
                return Ok(Some(Entry {
                    ino: stats_ino,
                    attr: self
                        .inode_mgr
                        .attr_for_file(stats_ino, content.len() as u64),
                }));
            }

            if let Some(data_inode) = self.inode_mgr.data_inodes.get(&parent) {
                match data_inode {
                    DataInode::SourcePathDir { path } => {
                        let stats_ino = InodeManager::make_stats_ino(parent);
                        let content = self.generate_dir_stats_content(path);
                        return Ok(Some(Entry {
                            ino: stats_ino,
                            attr: self
                                .inode_mgr
                                .attr_for_file(stats_ino, content.len() as u64),
                        }));
                    }
                    DataInode::TorrentRoot { torrent_id, .. } => {
                        let stats_ino = InodeManager::make_stats_ino(parent);
                        let content = self.generate_torrent_stats_for_id(*torrent_id);
                        return Ok(Some(Entry {
                            ino: stats_ino,
                            attr: self
                                .inode_mgr
                                .attr_for_file(stats_ino, content.len() as u64),
                        }));
                    }
                    _ => return Ok(None),
                }
            }
            // Parent not yet cached in data_inodes — fall through to the normal
            // data/ lookup below.
        }

        if parent == DATA_INO || InodeManager::is_data_ino(parent) {
            // surface a previously-failed async persist as EIO
            // (FUSE_RELEASE errors are dropped by the kernel, so `release`
            // cannot propagate the DB failure itself).
            if let Some(key) = self.torrent_root_lookup_key(parent, name) {
                if let Some(msg) = self
                    .persist_errors
                    .lock()
                    .ok()
                    .and_then(|g| g.get(&key).cloned())
                {
                    return Err(FsError::Database(msg));
                }
            }
            if let Some(db) = &self.db {
                // Warm the cached `(info_hash, file_index)` identities for the
                // torrent this lookup descends into, outside the read path: a
                // later `read` must not resolve them from the database.
                if let Some(DataInode::TorrentRoot { torrent_id, .. })
                | Some(DataInode::TorrentDir { torrent_id, .. }) =
                    self.inode_mgr.data_inodes.get(&parent)
                {
                    if *torrent_id != 0 {
                        self.ensure_file_identities(*torrent_id);
                    }
                }
                if let Some((ino, kind, size)) = DataResolver::lookup_data_inode_with_buffers(
                    &mut self.inode_mgr,
                    db,
                    &self.processing_torrents,
                    self.namespace.pending_index_cache(),
                    &self.buffered_torrents,
                    parent,
                    name,
                ) {
                    if ino == INVALID_INO {
                        // The row id cannot be encoded (see
                        // `InodeManager::make_torrent_root_ino`). Never hand
                        // the kernel a node id that aliases another inode.
                        self.inode_mgr.data_inodes.remove(&ino);
                        return Err(FsError::Internal(format!(
                            "torrent '{}' has a database row id outside the addressable inode range",
                            name
                        )));
                    }
                    // Bind the identity to the inode here, on the projection
                    // path, so `read` never resolves it from the database.
                    self.cache_read_identity(ino);
                    let attr = match kind {
                        FileKind::Directory => self.inode_mgr.attr_for_dir(ino, false),
                        FileKind::RegularFile => self.inode_mgr.attr_for_file(ino, size),
                    };
                    return Ok(Some(Entry { ino, attr }));
                }
            }
            return Ok(None);
        }

        if let Some(child_ino) = self.metadata_child(parent, name) {
            if let Some(data) = self.inode_mgr.inodes.get(&child_ino) {
                let attr = match data {
                    InodeData::Directory { .. } => self.inode_mgr.attr_for_dir(child_ino, true),
                    InodeData::File { .. } => {
                        // The inode's own buffer is empty after `release`
                        // moved it into `buffered_torrents`; attributes must
                        // report the authoritative bytes, not zero.
                        let size = self
                            .buffered_torrent_bytes(child_ino)
                            .map_or(0, |bytes| bytes.len() as u64);
                        self.inode_mgr.attr_for_file(child_ino, size)
                    }
                };
                return Ok(Some(Entry {
                    ino: child_ino,
                    attr,
                }));
            }
        }

        Ok(None)
    }

    pub fn getattr(&mut self, ino: u64) -> FsResult<Attr> {
        self.drain_projection_evictions();
        match ino {
            ROOT_INO => Ok(self.inode_mgr.attr_for_dir(ino, false)),
            METADATA_INO => Ok(self.inode_mgr.attr_for_dir(ino, true)),
            DATA_INO => Ok(self.inode_mgr.attr_for_dir(ino, false)),
            STATS_INO => {
                let stats_size = self.generate_global_stats_content().len() as u64;
                Ok(self.inode_mgr.attr_for_file(ino, stats_size))
            }
            _ => {
                if InodeManager::is_stats_ino(ino) {
                    let content = self.generate_data_stats_for_ino(ino);
                    return Ok(self.inode_mgr.attr_for_file(ino, content.len() as u64));
                }

                if InodeManager::is_data_ino(ino) {
                    if let Some(data_inode) = self.inode_mgr.data_inodes.get(&ino) {
                        return Ok(match data_inode {
                            DataInode::SourcePathDir { .. }
                            | DataInode::TorrentRoot { .. }
                            | DataInode::TorrentDir { .. } => {
                                self.inode_mgr.attr_for_dir(ino, false)
                            }
                            DataInode::TorrentFile { size, .. } => {
                                self.inode_mgr.attr_for_file(ino, *size as u64)
                            }
                        });
                    }

                    let torrent_id = (ino - DATA_TORRENT_INO_BASE) as i64;
                    if (DATA_TORRENT_INO_BASE..DATA_DIR_INO_BASE).contains(&ino) {
                        if self
                            .torrent_service
                            .as_ref()
                            .map(|ts| ts.torrent_exists_by_id(torrent_id))
                            .unwrap_or(false)
                        {
                            return Ok(self.inode_mgr.attr_for_dir(ino, false));
                        } else {
                            return Err(FsError::NotFound);
                        }
                    }

                    return Err(FsError::NotFound);
                }

                if let Some(data) = &self.inode_mgr.inodes.get(&ino) {
                    match data {
                        InodeData::Directory { .. } => Ok(self
                            .inode_mgr
                            .attr_for_dir(ino, self.inode_mgr.is_metadata_child(ino))),
                        InodeData::File { .. } => {
                            let size = self
                                .buffered_torrent_bytes(ino)
                                .map_or(0, |bytes| bytes.len() as u64);
                            Ok(self.inode_mgr.attr_for_file(ino, size))
                        }
                    }
                } else {
                    Err(FsError::NotFound)
                }
            }
        }
    }

    /// `setattr` on a virtual/immutable namespace must not silently succeed
    /// for an attribute change (chmod/chown/utimens) — those return `EPERM`.
    /// A *truncate* (size change) is different: `cp` overwriting a `.torrent`
    /// opens with `O_TRUNC`, so the kernel sends `open` → `SETATTR(size=0)`;
    /// rejecting it broke the overwrite path (new files worked, overwrites
    /// failed). A pure truncate on `metadata/` therefore resizes the in-memory
    /// buffer and returns updated attributes; `data/` stays `EROFS`, `.stats`
    /// and root stay `EPERM`. `size` is `Some(n)` only for a pure truncate.
    pub fn setattr(&mut self, ino: u64, size: Option<u64>) -> FsResult<Attr> {
        // `.stats` files belong to the stats namespace, not to the read-only
        // `data/` projection, and must be classified first: a write/attribute
        // change returns EPERM, never EROFS. (`is_data_ino` excludes the stats
        // window; the ordering keeps the classification explicit.)
        if ino == STATS_INO || InodeManager::is_stats_ino(ino) {
            return Err(FsError::NotPermitted);
        }
        if InodeManager::is_data_namespace(ino) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if self.inode_mgr.is_metadata_child(ino) || ino == ROOT_INO {
            if let Some(target) = size {
                // A truncate on a `metadata/` `.torrent` buffer (the
                // `O_TRUNC` overwrite path). Only a `File` inode carries
                // resizable data; a directory has no size to set.
                self.namespace.invalidate_pending_index();
                self.adopt_buffered_torrent(ino);
                return match self.inode_mgr.inodes.get_mut(&ino) {
                    Some(InodeData::File { data, name, .. }) => {
                        if target > MAX_TORRENT_SIZE as u64 {
                            return Err(FsError::FileTooLarge(format!(
                                "truncate {} to {} bytes exceeds limit {}",
                                name, target, MAX_TORRENT_SIZE
                            )));
                        }
                        let target = target as usize;
                        if target > data.len() {
                            data.resize(target, 0);
                        } else {
                            data.truncate(target);
                        }
                        Ok(self.inode_mgr.attr_for_file(ino, target as u64))
                    }
                    _ => Err(FsError::NotPermitted),
                };
            }
            return Err(FsError::NotPermitted);
        }
        self.getattr(ino)
    }

    /// `symlink` is never supported: torrentfs exposes only directories and
    /// regular files.  The read-only `data/` namespace must return `EROFS`
    /// (`ReadOnlyFileSystem`) to match `write`/`chmod`/`rmdir`/`unlink`/`rename`;
    /// every other namespace returns `EPERM` (`NotPermitted`) because the
    /// operation is unsupported, not a permissions question.
    pub fn symlink(&mut self, parent: u64) -> FsError {
        if InodeManager::is_data_namespace(parent) {
            FsError::ReadOnlyFileSystem
        } else {
            FsError::NotPermitted
        }
    }

    pub fn readdir(&mut self, ino: u64, offset: i64) -> FsResult<Vec<DirEntry>> {
        self.drain_projection_evictions();
        if ino == DATA_INO || InodeManager::is_data_ino(ino) {
            // surface failed persists in this directory as EIO.
            if let Some(sp) = self.data_dir_source_path(ino) {
                let failed = self
                    .persist_errors
                    .lock()
                    .ok()
                    .map(|g| g.keys().any(|(p, _)| p == &sp))
                    .unwrap_or(false);
                if failed {
                    let label = if sp.is_empty() { "data/" } else { &sp };
                    return Err(FsError::Database(format!(
                        "a torrent under '{}' failed to persist; see daemon log",
                        label
                    )));
                }
            }
            if let Some(db) = &self.db {
                let state = DataResolver::current_state(db, &self.processing_torrents);
                if let Some(cache) = &self.data_readdir_cache {
                    if cache.ino == ino && cache.state == state {
                        return Ok(page_after_offset(&cache.entries, offset));
                    }
                }
                if let Some(DataInode::TorrentRoot { torrent_id, .. })
                | Some(DataInode::TorrentDir { torrent_id, .. }) =
                    self.inode_mgr.data_inodes.get(&ino)
                {
                    if *torrent_id != 0 {
                        self.ensure_file_identities(*torrent_id);
                    }
                }
                // The listing carries the state it was built from, so the cache
                // key can never describe a different snapshot than the entries.
                if let Some(listing) = DataResolver::readdir_data_with_buffers(
                    &mut self.inode_mgr,
                    db,
                    &self.processing_torrents,
                    self.namespace.pending_index_cache(),
                    &self.buffered_torrents,
                    ino,
                ) {
                    for (entry_ino, _, kind, _) in &listing.entries {
                        if *kind == FileKind::RegularFile {
                            self.cache_read_identity(*entry_ino);
                        }
                    }
                    let entries: Vec<DirEntry> = listing
                        .entries
                        .into_iter()
                        .map(|(entry_ino, entry_offset, kind, name)| DirEntry {
                            ino: entry_ino,
                            offset: entry_offset,
                            kind,
                            name,
                        })
                        .collect();
                    if entries.iter().any(|entry| entry.ino == INVALID_INO) {
                        // An unaddressable row id must fail loudly instead of
                        // listing an entry that can never be opened.
                        self.inode_mgr.data_inodes.remove(&INVALID_INO);
                        return Err(FsError::Internal(
                            "a torrent in this directory has a database row id outside \
                             the addressable inode range"
                                .to_string(),
                        ));
                    }
                    let page = page_after_offset(&entries, offset);
                    self.data_readdir_cache = Some(DataReaddirCache {
                        ino,
                        state: listing.state,
                        entries,
                    });
                    return Ok(page);
                }
            }
            return Err(FsError::NotFound);
        }

        let mut entries: Vec<DirEntry> = Vec::new();

        if ino == ROOT_INO {
            entries.push(DirEntry {
                ino,
                offset: 1,
                kind: FileKind::Directory,
                name: ".".to_string(),
            });
            entries.push(DirEntry {
                ino: ROOT_INO,
                offset: 2,
                kind: FileKind::Directory,
                name: "..".to_string(),
            });
            entries.push(DirEntry {
                ino: METADATA_INO,
                offset: 3,
                kind: FileKind::Directory,
                name: "metadata".to_string(),
            });
            entries.push(DirEntry {
                ino: DATA_INO,
                offset: 4,
                kind: FileKind::Directory,
                name: "data".to_string(),
            });
            entries.push(DirEntry {
                ino: STATS_INO,
                offset: 5,
                kind: FileKind::RegularFile,
                name: ".stats".to_string(),
            });
        } else if let Some(InodeData::Directory { parent, .. }) = self.inode_mgr.inodes.get(&ino) {
            let parent = *parent;
            // Page straight out of the index: child `i` keeps offset `3 + i`,
            // so a page costs O(page) regardless of the directory size. The
            // order is inode order and therefore stable between calls.
            let first = (offset + 1).max(1);
            let last = first.saturating_add(READDIR_PAGE_ENTRIES as i64);
            let index = self.metadata_index();
            let children = index.by_parent.get(&ino).map(Vec::as_slice).unwrap_or(&[]);
            for entry_offset in first..last {
                let entry = match entry_offset {
                    1 => DirEntry {
                        ino,
                        offset: 1,
                        kind: FileKind::Directory,
                        name: ".".to_string(),
                    },
                    2 => DirEntry {
                        ino: parent,
                        offset: 2,
                        kind: FileKind::Directory,
                        name: "..".to_string(),
                    },
                    child_offset => {
                        let Some((child_ino, kind, name)) =
                            children.get((child_offset - 3) as usize)
                        else {
                            break;
                        };
                        DirEntry {
                            ino: *child_ino,
                            offset: child_offset,
                            kind: *kind,
                            name: name.clone(),
                        }
                    }
                };
                entries.push(entry);
            }
            return Ok(entries);
        } else {
            // C-2.2.6: a directory listing aimed at a file (or an unknown
            // inode, C-2.5.8) is reported as `ENOENT`, never `ENOTDIR`.
            return Err(FsError::NotFound);
        }

        Ok(page_after_offset(&entries, offset))
    }

    /// Open a file, returning the file handle and open-mode hints.
    ///
    /// Data torrent files set `direct_io: true` so the adapter applies
    /// `FOPEN_DIRECT_IO`, bypassing the kernel page cache — this lets the
    /// daemon's errno (e.g. ENODATA for "no seeder") reach userspace instead
    /// of being converted to EIO by `filemap_read_folio`.
    pub fn open(&mut self, ino: u64) -> FsResult<OpenOutcome> {
        self.drain_projection_evictions();
        match ino {
            ROOT_INO | METADATA_INO | DATA_INO => Ok(0.into()),
            STATS_INO => {
                let fh = NEXT_FH.fetch_add(1, Ordering::SeqCst);
                self.inode_mgr.open_files.insert(fh, ino);
                // C-6.1.4: every read re-renders the file, so its length must
                // come from that read. Serving it through the kernel page
                // cache would freeze a stale rendering (and length).
                Ok(OpenOutcome {
                    fh,
                    direct_io: true,
                })
            }
            _ => {
                if InodeManager::is_stats_ino(ino) {
                    let fh = NEXT_FH.fetch_add(1, Ordering::SeqCst);
                    self.inode_mgr.open_files.insert(fh, ino);
                    return Ok(OpenOutcome {
                        fh,
                        direct_io: true,
                    });
                }

                if InodeManager::is_data_ino(ino) {
                    if let Some(DataInode::TorrentFile { .. }) =
                        self.inode_mgr.data_inodes.get(&ino)
                    {
                        let fh = NEXT_FH.fetch_add(1, Ordering::SeqCst);
                        self.inode_mgr.open_files.insert(fh, ino);
                        // Bypass page cache so read errors propagate directly.
                        Ok(OpenOutcome {
                            fh,
                            direct_io: true,
                        })
                    } else {
                        Ok(0.into())
                    }
                } else if self.inode_mgr.inodes.contains_key(&ino) {
                    let fh = NEXT_FH.fetch_add(1, Ordering::SeqCst);
                    self.inode_mgr.open_files.insert(fh, ino);
                    Ok(fh.into())
                } else {
                    Err(FsError::NotFound)
                }
            }
        }
    }

    /// [`Self::open`] for the FUSE adapter, which knows how the caller opened.
    ///
    /// A truncating open can still name a `.torrent` the daemon rejected: the
    /// kernel keeps the dentry its CREATE reply installed until the entry
    /// invalidation lands, and FUSE `RELEASE` is a background request, so the
    /// first same-name retry may reach the daemon before the notification.
    /// Rebuilding that inode keeps the retry's verdict with its content
    /// (C-2.4.4) instead of failing `ENOENT` on the deleted inode.
    ///
    /// The rebuild does not publish the name: the inode stays behind
    /// [`Self::open_rejected`] until a close finds valid content, so a
    /// truncating open that writes nothing — or invalid bytes — never brings
    /// the rejected name back. A non-truncating open never rebuilds anything.
    ///
    /// Negotiating atomic truncation also removed the kernel's follow-up
    /// `SETATTR`, which used to answer `EROFS` for `data/` and `EPERM` for the
    /// immutable namespaces; classify a truncating open here so those keep
    /// their verdict instead of handing out a write-mode handle.
    pub fn open_file(&mut self, ino: u64, mode: OpenMode) -> FsResult<OpenOutcome> {
        if mode == OpenMode::Plain {
            if self.open_rejected.contains(&ino) {
                // The inode only survives for the rewrite that holds it; the
                // name stays absent to everything else.
                return Err(FsError::NotFound);
            }
            return self.open(ino);
        }
        if ino == ROOT_INO
            || ino == METADATA_INO
            || ino == STATS_INO
            || InodeManager::is_stats_ino(ino)
        {
            return Err(FsError::NotPermitted);
        }
        if InodeManager::is_data_namespace(ino) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        self.restore_rejected_metadata(ino);
        // The truncation must land before the caller's bytes: the kernel no
        // longer sends the separate `SETATTR` that did it.
        self.buffered_torrents.remove(&ino);
        let cleared = match self.inode_mgr.inodes.get_mut(&ino) {
            Some(InodeData::File { data, .. }) => {
                let had_bytes = !data.is_empty();
                data.clear();
                had_bytes
            }
            _ => false,
        };
        if cleared {
            self.namespace.invalidate_pending_index();
        }
        let outcome = self.open(ino)?;
        // M-1: a successful truncating reopen replaces the active round with
        // an empty buffer owned by this handle; the previous round may no
        // longer settle anything. A removed inode gets no round at all.
        if !self.inode_mgr.is_unlinked_file(ino) {
            self.inode_mgr.begin_write_round(ino, outcome.fh);
        }
        Ok(outcome)
    }

    /// Remember that `release` just rejected the `.torrent` at `ino`.
    ///
    /// Only `ino` ties the rejection to the kernel's stale dentry, and only
    /// for the entry TTL; see [`RejectedMetadata`].
    fn record_rejected_metadata(&mut self, ino: u64, parent: u64, name: &str) {
        let now = Instant::now();
        // Expiry is the only eviction: dropping an unexpired record would let
        // the kernel's still-valid dentry decide the next retry again. The
        // latest rejection of a name is the one its dentry names.
        self.rejected_metadata.retain(|entry| {
            now.duration_since(entry.at) < REJECTED_METADATA_TTL
                && !(entry.parent == parent && entry.name == name)
        });
        self.rejected_metadata.push(RejectedMetadata {
            ino,
            parent,
            name: name.to_string(),
            at: now,
        });
    }

    /// Rebuild the inode a rejected write left behind while the kernel still
    /// holds its dentry.
    ///
    /// The rebuilt inode stays behind [`Self::open_rejected`], so `lookup`,
    /// `getattr`, `readdir` and `create` keep reporting the name as absent; it
    /// only becomes visible when a close finds valid content. It starts empty,
    /// so the retry's bytes are exactly what close later judges. The entry is
    /// dropped with the kernel dentry ([`REJECTED_METADATA_TTL`]) or when a
    /// create already took the name, and then the stale open keeps failing
    /// `ENOENT`.
    fn restore_rejected_metadata(&mut self, ino: u64) {
        let now = Instant::now();
        self.rejected_metadata
            .retain(|entry| now.duration_since(entry.at) < REJECTED_METADATA_TTL);
        let Some(index) = self
            .rejected_metadata
            .iter()
            .position(|entry| entry.ino == ino)
        else {
            return;
        };
        if self.inode_mgr.inodes.contains_key(&ino) {
            self.rejected_metadata.remove(index);
            return;
        }
        let rejected = self.rejected_metadata.remove(index);
        if self
            .metadata_child(rejected.parent, &rejected.name)
            .is_some()
        {
            return;
        }
        self.inode_mgr.inodes.insert(
            ino,
            InodeData::File {
                parent: rejected.parent,
                name: rejected.name,
                data: Vec::new(),
                unlinked: false,
            },
        );
        self.open_rejected.insert(ino);
        self.namespace.invalidate();
    }

    /// Drop a rejected `.torrent` from the metadata namespace.
    ///
    /// Only the last close reaches this: [`Self::release_with_pending_timeout`]
    /// hands the content back while another handle is still open, so the name
    /// is deleted now and stays recognizable for one stale-dentry retry
    /// ([`Self::restore_rejected_metadata`]).
    fn retire_rejected_torrent(&mut self, ino: u64, parent: u64, name: &str, data: Vec<u8>) {
        self.record_rejected_metadata(ino, parent, name);
        if self.inode_mgr.open_handle_count(ino) > 0 {
            // C-2.4.4: an open reference keeps the rejected buffer inode — out
            // of the namespace — until its last close; the reader still reads
            // the rejected bytes.
            if !data.is_empty() {
                self.restore_buffered_file(ino, data);
            }
            self.open_rejected.insert(ino);
            self.namespace.invalidate();
            return;
        }
        self.open_rejected.remove(&ino);
        self.inode_mgr.inodes.remove(&ino);
    }
    pub fn opendir(&mut self, ino: u64) -> FsResult<()> {
        self.drain_projection_evictions();
        match ino {
            ROOT_INO | METADATA_INO | DATA_INO => Ok(()),
            _ => {
                if InodeManager::is_data_ino(ino) {
                    // Only directories may be opened as a directory handle;
                    // a torrent file inode is reported as absent (C-2.2.6).
                    match self.inode_mgr.data_inodes.get(&ino) {
                        Some(DataInode::TorrentFile { .. }) | None => Err(FsError::NotFound),
                        Some(_) => Ok(()),
                    }
                } else {
                    match self.inode_mgr.inodes.get(&ino) {
                        Some(InodeData::Directory { .. }) => Ok(()),
                        Some(InodeData::File { .. }) | None => Err(FsError::NotFound),
                    }
                }
            }
        }
    }

    // ── Metadata namespace (.torrent lifecycle) ─────────────────────────────

    pub fn mknod(&mut self, parent: u64, name: &str) -> FsResult<Entry> {
        if InodeManager::is_data_namespace(parent) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if !self.inode_mgr.is_metadata_child(parent) {
            return Err(FsError::PermissionDenied);
        }

        if !name.ends_with(".torrent") {
            return Err(FsError::InvalidArgument);
        }

        if self.metadata_child(parent, name).is_some() {
            return Err(FsError::AlreadyExists);
        }

        let new_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
        self.inode_mgr.inodes.insert(
            new_ino,
            InodeData::File {
                parent,
                name: name.to_string(),
                data: Vec::new(),
                unlinked: false,
            },
        );

        info!(
            "Created file {} with inode {} in {}",
            name,
            new_ino,
            self.inode_mgr.get_full_path(parent)
        );
        Ok(Entry {
            ino: new_ino,
            attr: self.inode_mgr.attr_for_file(new_ino, 0),
        })
    }

    pub fn create(&mut self, parent: u64, name: &str) -> FsResult<Created> {
        if InodeManager::is_data_namespace(parent) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if !self.inode_mgr.is_metadata_child(parent) {
            return Err(FsError::PermissionDenied);
        }

        if !name.ends_with(".torrent") {
            return Err(FsError::InvalidArgument);
        }

        if self.metadata_child(parent, name).is_some() {
            return Err(FsError::AlreadyExists);
        }

        let new_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
        self.inode_mgr.inodes.insert(
            new_ino,
            InodeData::File {
                parent,
                name: name.to_string(),
                data: Vec::new(),
                unlinked: false,
            },
        );

        let fh = NEXT_FH.fetch_add(1, Ordering::SeqCst);
        self.inode_mgr.open_files.insert(fh, new_ino);
        // M-1: creating a file to deliver starts its first write round, even
        // if nothing is written — this handle's close judges the buffer.
        self.inode_mgr.begin_write_round(new_ino, fh);

        info!(
            "Created file {} with inode {} in {}",
            name,
            new_ino,
            self.inode_mgr.get_full_path(parent)
        );
        Ok(Created {
            attr: self.inode_mgr.attr_for_file(new_ino, 0),
            fh,
        })
    }

    pub fn write(&mut self, ino: u64, fh: u64, offset: i64, data: &[u8]) -> FsResult<u32> {
        // `.stats` files have virtual, immutable attributes — not a read-only
        // namespace — so a write is rejected with `EPERM` (`NotPermitted`),
        // matching `setattr` and `symlink`. Derived stats inodes belong to the
        // stats namespace, not to the read-only `data/` projection, so they
        // are classified before the data/ guard below: a write returns EPERM,
        // never EROFS.
        if ino == STATS_INO || InodeManager::is_stats_ino(ino) {
            return Err(FsError::NotPermitted);
        }

        // data/ namespace is read-only. Data inodes live in
        // `data_inodes`, not `inodes`, so without this guard `write` would
        // fall through to the `None` arm and return `ENOENT` — the inode
        // exists, it is just not writable. Return `EROFS` instead.
        if InodeManager::is_data_namespace(ino) {
            return Err(FsError::ReadOnlyFileSystem);
        }

        // A re-opened `.torrent` whose previous close handed its bytes to the
        // persist thread starts from that shared buffer, moved back if the
        // thread is done (zero-copy), so a partial rewrite keeps the old bytes.
        self.namespace.invalidate_pending_index();
        self.adopt_buffered_torrent(ino);

        let written = match self.inode_mgr.inodes.get_mut(&ino) {
            Some(InodeData::File {
                data: file_data,
                name,
                ..
            }) => {
                // FUSE hands us `offset: i64`. A negative offset
                // casts to a huge `usize` and a super-large offset makes
                // `Vec::resize` attempt a multi-GB allocation (OOM/abort on
                // the FUSE dispatch thread), while `offset + data.len()` can
                // overflow and the subsequent slice `panic`. Validate before
                // any allocation: reject negatives, cap the post-write size
                // at MAX_TORRENT_SIZE (the only writable inodes are .torrent
                // buffers), and use checked arithmetic for the end offset.
                if offset < 0 {
                    warn!("write to {} with negative offset {}", name, offset);
                    return Err(FsError::InvalidArgument);
                }
                let offset = offset as usize;

                let end = match offset.checked_add(data.len()) {
                    Some(e) => e,
                    None => {
                        return Err(FsError::FileTooLarge(format!(
                            "{}: write at offset {} + {} bytes overflows usize",
                            name,
                            offset,
                            data.len()
                        )));
                    }
                };

                if end > MAX_TORRENT_SIZE {
                    warn!(
                        "write to {} would grow file to {} bytes (limit {})",
                        name, end, MAX_TORRENT_SIZE
                    );
                    return Err(FsError::FileTooLarge(format!(
                        "{} exceeds {} bytes",
                        name, MAX_TORRENT_SIZE
                    )));
                }

                // M-1 / C-2.2: a zero-length write returns 0 and changes
                // nothing. Resizing to `offset` first would zero-fill past
                // EOF and silently rewrite the payload the owner will deliver.
                if data.is_empty() {
                    return Ok(0);
                }
                if offset > file_data.len() {
                    file_data.resize(offset, 0);
                }
                if end > file_data.len() {
                    file_data.resize(end, 0);
                }

                file_data[offset..end].copy_from_slice(data);

                info!("Wrote {} bytes to file {}", data.len(), name);
                Ok(data.len() as u32)
            }
            Some(InodeData::Directory { .. }) => Err(FsError::IsDirectory),
            None => Err(FsError::NotFound),
        };
        // M-1: bytes written through a handle that does not own the inode's
        // write round make it the owner, and the previous round may no longer
        // settle. Zero-length and failed writes acquire nothing.
        if let Ok(written) = written {
            // M-1: a removed name (unlink, overwrite rename) ends the inode's
            // settlement right; a handle that outlives it must not take a new
            // round, so its close can neither deliver nor revive the name.
            if written > 0
                && !self.inode_mgr.is_unlinked_file(ino)
                && !self.inode_mgr.owns_write_round(ino, fh)
            {
                let round = self.inode_mgr.begin_write_round(ino, fh);
                debug!(
                    "Write round {} of inode {} taken over by handle {}",
                    round.round, ino, round.owner
                );
            }
        }
        written
    }

    /// Validate a buffered `.torrent` on close (flush).
    pub fn flush(&mut self, ino: u64) -> FsResult<()> {
        let name = match self.inode_mgr.inodes.get(&ino) {
            Some(InodeData::File { name, .. }) if name.ends_with(".torrent") => name.clone(),
            _ => return Ok(()),
        };
        // Validate the buffer in place: the close path must not copy the whole
        // (up to 10 MiB) buffer just to parse it and throw the parse away.
        let data = self.buffered_torrent_bytes(ino).unwrap_or(&[]);

        // Every close of a zero-byte `.torrent` fails with EINVAL:
        // FUSE can't distinguish `cp` of an empty seed from `touch`,
        // `>` redirection, or a truncate-to-zero then close. The
        // rejection lands in `flush`/`close`, so only callers that
        // check `close(2)` (e.g. `cp`) can witness the errno; a tool
        // that ignores it (`touch`, `>`, `dd`) reporting rc=0 is its
        // own semantics, not an acceptance criterion. `release` still
        // discards the empty inode, so no ghost `data/` mirror survives.
        if data.is_empty() {
            warn!("Zero-byte torrent file {} rejected", name);
            return Err(FsError::InvalidArgument);
        }

        if data.len() > MAX_TORRENT_SIZE {
            warn!(
                "Torrent file {} exceeds size limit ({} bytes)",
                name,
                data.len()
            );
            return Err(FsError::FileTooLarge(format!(
                "{} exceeds {} bytes",
                name, MAX_TORRENT_SIZE
            )));
        }

        match TorrentInfo::validate_slice(data) {
            Ok(()) => {
                info!("Torrent {} validated successfully", name);
            }
            Err(e) => {
                warn!("Invalid .torrent file {}: {}", name, e.reason());
                return Err(FsError::CorruptTorrent(e.reason().to_string()));
            }
        }
        Ok(())
    }

    /// `FLUSH` from one handle (C-2.4.2, M-1): only the handle that owns the
    /// inode's active write round validates its buffer and records the
    /// rejection. Any other handle has nothing to report to its caller.
    pub fn flush_owned(&mut self, ino: u64, fh: u64) -> FsResult<()> {
        if !self.inode_mgr.owns_write_round(ino, fh) {
            return Ok(());
        }
        self.flush(ino)
    }

    /// [`Self::setattr`] for a truncate that arrived through an open handle.
    ///
    /// M-1: a handle-scoped truncate updates the active round's buffer, and a
    /// handle that does not own the round takes it over. A path truncate never
    /// produces a settleable handle, so it does not go through here.
    pub fn setattr_in_handle(&mut self, ino: u64, fh: u64, size: Option<u64>) -> FsResult<Attr> {
        let attr = self.setattr(ino, size)?;
        if size.is_some()
            && !self.inode_mgr.is_unlinked_file(ino)
            && !self.inode_mgr.owns_write_round(ino, fh)
        {
            let round = self.inode_mgr.begin_write_round(ino, fh);
            debug!(
                "Truncate round {} of inode {} taken over by handle {}",
                round.round, ino, round.owner
            );
        }
        Ok(attr)
    }

    /// Persist a closed `.torrent` into the database (release).
    pub fn release(&mut self, fh: u64) -> FsResult<()> {
        self.release_with_pending_timeout(fh, PENDING_ADD_TIMEOUT)
    }

    /// [`Self::release`] with an injectable pending-add deadline, so the
    /// "previous persist still in flight" path is testable in milliseconds.
    pub(crate) fn release_with_pending_timeout(
        &mut self,
        fh: u64,
        pending_timeout: Duration,
    ) -> FsResult<()> {
        if let Some(ino) = self.inode_mgr.open_files.remove(&fh) {
            // the file handle is now closed. If the inode was
            // unlinked while still open, this `release` is the "last close"
            // point at which the inode is finally destroyed (unless another
            // handle is still open). An unlinked `.torrent` was already
            // removed from the DB by `unlink`, so do NOT re-persist its
            // buffered bytes here — just retire the inode.
            if self.inode_mgr.is_unlinked_file(ino) {
                if self.inode_mgr.open_handle_count(ino) == 0 {
                    self.inode_mgr.inodes.remove(&ino);
                    self.inode_mgr.end_write_round(ino);
                    self.buffered_torrents.remove(&ino);
                }
                return Ok(());
            }

            // M-1 / C-2.4.4: only the handle that owns this inode's active
            // write round may judge its buffer, register a delivery or clean
            // up a rejection. A handle a later open replaced only releases
            // itself: it must not validate, deliver or clear the newer
            // round's bytes, nor remove a same-name replacement.
            if !self.inode_mgr.owns_write_round(ino, fh) {
                // A handle a later round replaced only releases itself
                // (C-2.4.4) — except that the last reference to an inode a
                // rejection took out of the namespace destroys it here
                // (C-2.4.4: open references keep it only until they close).
                if self.open_rejected.contains(&ino) && self.inode_mgr.open_handle_count(ino) == 0 {
                    self.open_rejected.remove(&ino);
                    self.inode_mgr.inodes.remove(&ino);
                    self.buffered_torrents.remove(&ino);
                    self.namespace.invalidate();
                }
                return Ok(());
            }
            let result = self.finish_owned_round(ino, pending_timeout);
            // C-2.5.3: a round settles at most once; either way this close
            // consumed it.
            self.inode_mgr.end_write_round(ino);
            return result;
        }
        Ok(())
    }

    /// Judge the buffer of `ino`'s active write round: register its delivery
    /// when the buffer is a valid `.torrent`, clean up the rejection when it is
    /// not (C-2.4.2, C-2.4.4). The caller owns the round and ends it afterwards.
    fn finish_owned_round(&mut self, ino: u64, pending_timeout: Duration) -> FsResult<()> {
        // Move the buffered bytes out of the inode instead of cloning the
        // whole (up to 10 MiB) buffer: the persist thread takes ownership,
        // and the dispatch side keeps a shared `Arc` handle so a read of
        // the same `.torrent` still sees its bytes.
        let Some((name, parent, data)) = self.take_buffered_file(ino) else {
            return Ok(());
        };
        if !name.ends_with(".torrent") {
            return Ok(());
        }
        let source_path = self.inode_mgr.extract_source_path(parent);
        let dedup_key = (source_path.clone(), name.clone());

        // Judged once, so the branches below cannot disagree
        // about these bytes.
        let verdict = if data.is_empty() {
            CloseVerdict::Empty
        } else if data.len() > MAX_TORRENT_SIZE {
            CloseVerdict::Oversized
        } else if TorrentInfo::validate_slice(&data).is_err() {
            CloseVerdict::Invalid
        } else {
            CloseVerdict::Valid
        };

        // A same-name create or directory may have taken the name
        // while this inode was hidden. The name then belongs to
        // that inode, so this close must neither publish its
        // content nor remove the row the new entry owns — it only
        // retires itself.
        if self.open_rejected.contains(&ino) && self.name_owned_by_other(ino, parent, &name) {
            // C-2.4.4: the name belongs to the replacement now, but this
            // inode's open references keep their bytes until the last close.
            if self.inode_mgr.open_handle_count(ino) > 0 {
                if !data.is_empty() {
                    self.restore_buffered_file(ino, data);
                }
                self.open_rejected.insert(ino);
                self.namespace.invalidate();
                warn!(
                    "Torrent {} now belongs to another inode; keeping this one for its readers",
                    name
                );
                return Ok(());
            }
            self.open_rejected.remove(&ino);
            self.inode_mgr.inodes.remove(&ino);
            self.buffered_torrents.remove(&ino);
            self.namespace.invalidate();
            warn!(
                "Torrent {} now belongs to another inode; dropping the retry's content",
                name
            );
            return Ok(());
        }
        if verdict == CloseVerdict::Empty {
            warn!("Zero-byte torrent file {} removed", name);
            // overwriting an existing `metadata/` file
            // with empty content removes the metadata inode but
            // left the DB row behind, orphaning the
            // `data/<seed>.torrent/` mirror.  Wait for an in-flight
            // `add_torrent` first so its row lands
            // before we delete it, then drop the row + inode.
            if let Err(e) = self.wait_for_pending_add(&dedup_key, pending_timeout, "release") {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            if let Err(e) = self.remove_torrent_and_data_state(&source_path, &name) {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            self.retire_rejected_torrent(ino, parent, &name, data);
            // C-2.4.4: the kernel cached a positive dentry for this
            // name from the rejected CREATE; leaving it makes an
            // immediate non-`O_EXCL` same-name retry resolve the
            // inode just deleted and fail with ENOENT before any
            // content is read.
            self.inval_metadata_entry_detached(parent, &name);
            return Err(FsError::NotFound);
        }

        if verdict == CloseVerdict::Oversized {
            // Defensive guard — unreachable via the public API:
            // `write` and `setattr` both cap the buffer at
            // MAX_TORRENT_SIZE, so an oversized `cp` fails in
            // `write` with EFBIG and lands in the invalid-bencode
            // branch below.  Kept (mirroring `flush`'s size guard)
            // in case a future path lets the buffer overshoot.
            if let Err(e) = self.wait_for_pending_add(&dedup_key, pending_timeout, "release") {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            if let Err(e) = self.remove_torrent_and_data_state(&source_path, &name) {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            self.retire_rejected_torrent(ino, parent, &name, data);
            self.inval_metadata_entry_detached(parent, &name);
            return Ok(());
        }

        if verdict == CloseVerdict::Invalid {
            warn!("Torrent {} invalid, removing inode", name);
            // same orphan fix + pending-add wait for
            // unparseable content (the oversized-`cp` case lands
            // here: `write` rejects the tail with EFBIG, leaving
            // partial invalid bytes behind).
            if let Err(e) = self.wait_for_pending_add(&dedup_key, pending_timeout, "release") {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            if let Err(e) = self.remove_torrent_and_data_state(&source_path, &name) {
                self.restore_buffered_file(ino, data);
                return Err(e);
            }
            self.retire_rejected_torrent(ino, parent, &name, data);
            self.inval_metadata_entry_detached(parent, &name);
            return Ok(());
        }

        // A deferred rejection kept this inode out of the
        // namespace until its last handle closed; the close is now
        // valid, so the name reappears with this content.
        if self.open_rejected.remove(&ino) {
            self.namespace.invalidate();
        }

        // An overwrite whose close lands while the previous
        // content is still being persisted must not be dropped:
        // wait for the in-flight add to settle (bounded by
        // C-2.5.5's close-path deadline), then persist this
        // content on top of it. Returning early here left the
        // database holding the OLD bytes while `metadata/` showed
        // the new torrent, so `data/` and a restart disagreed.
        // C-2.5.5: this wait may time out. The bytes must survive a
        // recoverable early return — the kernel ignores the
        // RELEASE error, so dropping them here would lose the new
        // content permanently and a later close would see an empty
        // buffer and delete the previously landed source.
        if let Err(e) = self.wait_for_pending_add(&dedup_key, pending_timeout, "release") {
            self.restore_buffered_file(ino, data);
            return Err(e);
        }

        // Mark the key in-flight, then DROP the lock before
        // spawning background work. Keyed by
        // `(source_path, filename)` so same-directory torrents
        // (root has `source_path == ""`) don't collide. Persistence
        // + handle registration run detached so the FUSE
        // dispatcher is never blocked: a DB write failure is
        // recorded and surfaced as EIO by the next lookup/readdir
        // of `data/` (the kernel drops the FUSE_RELEASE error).
        {
            let mut processing = self.processing_torrents.lock().map_err(|e| {
                error!("Mutex poisoned in release(): {}", e);
                FsError::LockPoisoned
            })?;
            processing.insert(dedup_key.clone(), ());
        }
        // C-2.5.3: this close registered the delivery; the round
        // settles once and never again.
        self.metrics.record_delivery();
        // Lock released here.

        // The inode is NOT removed here: if persistence fails, the
        // file must remain visible so the user can retry or delete
        // it, and the failure is recorded for
        // `lookup`/`readdir` to surface as EIO.  On success the
        // DB-backed entry supersedes this inode (lookup queries the
        // DB), so keeping it is harmless.
        if let Some(ts) = self.torrent_service.clone() {
            let shared = Arc::new(data);
            self.buffered_torrents.insert(ino, Arc::clone(&shared));
            let processing = self.processing_torrents.clone();
            let processing_cv = self.processing_torrents_cv.clone();
            let persist_errors = self.persist_errors.clone();
            let evictions = self.namespace.projection_eviction_queue();
            let versions = self.content_versions.clone();
            let cancel_sink = self.read_cancel_sink.clone();
            let cancelled = self.cancelled_reads.clone();
            let metrics = self.metrics.clone();
            let notifier = self.notifier.clone();
            let key = dedup_key.clone();
            std::thread::spawn(move || {
                let persisted = match ts.persist_torrent(shared.as_slice(), &source_path, &name) {
                    Ok(persisted) => {
                        // Clear any stale failure from a prior
                        // attempt; this one succeeded.
                        if let Ok(mut guard) = persist_errors.lock() {
                            guard.remove(&key);
                        }
                        // A replacement must settle the old
                        // content's in-flight reads now, without
                        // waiting for another FUSE request
                        // (C-4.5.3): publish the landed content id
                        // and cancel waiters of any other content,
                        // then queue the dispatch-side eviction. A
                        // re-persist of identical bytes changes
                        // nothing and cancels nothing.
                        if persisted.content_changed() {
                            FsService::record_content_published_shared(
                                &versions,
                                &cancel_sink,
                                &cancelled,
                                &metrics,
                                persisted.source_id(),
                                Some(persisted.content_id()),
                            );
                        }
                        // The new content has landed: queue an
                        // eviction of the projection inodes the
                        // row superseded, so the dispatch side
                        // stops serving the replaced content.
                        if let Ok(mut queue) = evictions.lock() {
                            if !queue.contains(&key) {
                                queue.push(key.clone());
                            }
                        }
                        ts.register_torrent_handle(&persisted);
                        Some(persisted)
                    }
                    Err(e) => {
                        error!("Failed to persist torrent {}: {}", name, e);
                        // record the failure so the next
                        // user-visible lookup/readdir of data/
                        // surfaces it as EIO.
                        if let Ok(mut guard) = persist_errors.lock() {
                            guard.insert(key.clone(), e.to_string());
                        }
                        None
                    }
                };
                // Clear the key and wake a rename/release blocked
                // on this pending add under one lock hold: a notify
                // after the guard dropped could land between the
                // waiter's predicate check and its wait, and the
                // waiter would sleep out the full deadline.
                if let Ok(mut guard) = processing.lock() {
                    guard.remove(&key);
                    processing_cv.notify_one();
                }
                // Purge the kernel's cached entries for what the
                // write replaced. Sent here, never from the drain:
                // the notify takes the parent lock the in-flight
                // lookup already holds. The key is cleared first so
                // no waiter on this add is blocked behind it.
                if let Some(persisted) = persisted {
                    if let Some(Some(sink)) = notifier.get() {
                        let (parent_ino, _) = FsService::split_data_dir_parent(&source_path);
                        notify_inval_entry(sink, parent_ino, &name);
                        // Root-level entries of the replaced and
                        // the landed content. The kernel holds them
                        // under whichever inode it resolved for the
                        // seed root: the landed row's, or the
                        // pending-window hash when the seed was
                        // looked up before the row landed.
                        let roots = [
                            InodeManager::make_torrent_root_ino(persisted.source_id()),
                            InodeManager::make_pending_torrent_ino(&source_path, &name),
                        ];
                        for root in roots {
                            if root == INVALID_INO {
                                continue;
                            }
                            for stale in persisted.changed_root_names() {
                                notify_inval_entry(sink, root, stale);
                            }
                        }
                    }
                }
            });
        } else {
            info!(
                "Torrent {} received (no DB configured, skipping insert)",
                name
            );
            self.buffered_torrents.insert(ino, Arc::new(data));
            if let Ok(mut guard) = self.processing_torrents.lock() {
                guard.remove(&dedup_key);
                // wake any waiter (defensive; no-DB path).
                self.processing_torrents_cv.notify_one();
            }
        }

        Ok(())
    }

    /// Remove a torrent by `(source_path, filename)` and clean up every
    /// `data/`-side trace: cached data inodes, kernel dentries, the
    /// processing-lock key, and the L1 range cache. Shared by `unlink` and
    /// `release`'s invalid-content path (where an overwrite removed the
    /// metadata inode but left the DB row behind). Callers run
    /// `wait_for_pending_add` first so an in-flight add lands its row *before*
    /// the removal, not after. Returns `Ok(Some((torrent_id, info_hash)))` when
    /// a row was removed, `Ok(None)` when none existed; DB errors propagate.
    fn remove_torrent_and_data_state(
        &mut self,
        source_path: &str,
        filename: &str,
    ) -> FsResult<Option<(i64, String)>> {
        // clear any recorded persistence failure for this
        // (source_path, filename) — the torrent is being removed, so the
        // `data/` mirror must not keep surfacing a stale EIO for it.
        if let Ok(mut guard) = self.persist_errors.lock() {
            guard.remove(&(source_path.to_string(), filename.to_string()));
        }

        let Some(ts) = &self.torrent_service else {
            return Ok(None);
        };

        let (torrent_id, info_hash) = match ts.remove_torrent(filename, source_path)? {
            Some(pair) => pair,
            None => {
                // No DB row (never added): still invalidate any stale pending
                // TorrentRoot cached from a prior lookup.
                let data_parent = if source_path.is_empty() {
                    DATA_INO
                } else {
                    InodeManager::make_source_path_dir_ino(source_path)
                };
                self.inval_data_entry(data_parent, filename);
                return Ok(None);
            }
        };

        self.cleanup_removed_torrent_data_state(torrent_id, &info_hash, source_path, filename)?;

        Ok(Some((torrent_id, info_hash)))
    }

    /// Evict every in-memory/`data/`-side trace of a torrent whose DB row has
    /// been removed: cached data inodes, the kernel dentry, the
    /// processing-lock key, and L1 range-cache entries. Pure cache cleanup —
    /// it takes the already-known `(torrent_id, info_hash, source_path,
    /// filename)` so callers that removed the row through a non-`remove_torrent`
    /// path (rename-overwrite) can reuse it. Empty metadata directories must
    /// persist (and be restored on restart), so no directory rows are pruned
    /// here — source-path directory rows and their cached `SourcePathDir`
    /// entries stay valid (the directories still exist, now empty).
    fn cleanup_removed_torrent_data_state(
        &mut self,
        torrent_id: i64,
        _info_hash: &str,
        source_path: &str,
        filename: &str,
    ) -> FsResult<()> {
        self.inode_mgr
            .data_inodes
            .retain(|_, data_inode| match data_inode {
                DataInode::TorrentRoot {
                    torrent_id: tid, ..
                } => *tid != torrent_id,
                DataInode::TorrentDir {
                    torrent_id: tid, ..
                } => *tid != torrent_id,
                DataInode::TorrentFile {
                    torrent_id: tid, ..
                } => *tid != torrent_id,
                DataInode::SourcePathDir { .. } => true,
            });

        // purge the kernel dentry cache for the removed torrent root
        // so the stale mirror vanishes at once instead of lingering for the
        // 1s FUSE TTL.
        let data_parent = if source_path.is_empty() {
            DATA_INO
        } else {
            InodeManager::make_source_path_dir_ino(source_path)
        };
        self.inval_data_entry(data_parent, filename);

        {
            let mut processing = self.processing_torrents.lock().map_err(|e| {
                error!(
                    "Mutex poisoned in cleanup_removed_torrent_data_state() processing_torrents: {}",
                    e
                );
                FsError::LockPoisoned
            })?;
            processing.remove(&(source_path.to_string(), filename.to_string()));
        }

        // L1 entries are keyed by the content-scoped `file_id`, which is never
        // reused, so entries of a removed torrent can no longer be hit; the
        // bounded cache reclaims them on overflow.
        self.retain_live_read_identities();
        if let Some(ts) = &self.torrent_service {
            ts.invalidate_file_identities(torrent_id);
        }

        // Any in-flight read for this source row settles with `EIO`
        // (C-4.5.3). The sink settles it now; the queued entry is the adapter's
        // fallback drain.
        self.record_source_removed(torrent_id);

        Ok(())
    }

    pub fn mkdir(&mut self, parent: u64, name: &str) -> FsResult<Attr> {
        if InodeManager::is_data_namespace(parent) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if !self.inode_mgr.is_metadata_child(parent) {
            return Err(FsError::PermissionDenied);
        }

        if self.metadata_child(parent, name).is_some() {
            return Err(FsError::AlreadyExists);
        }

        let source_path = if parent == METADATA_INO {
            name.to_string()
        } else {
            let parent_source_path = self.inode_mgr.extract_source_path(parent);
            if parent_source_path.is_empty() {
                name.to_string()
            } else {
                format!("{}/{}", parent_source_path, name)
            }
        };

        // Persist before touching the in-memory tree: a database failure must
        // leave `metadata/` unchanged (the directory row and its closure are
        // the restart-time truth), not create an inode that vanishes on the
        // next mount.
        if let Some(ref ts) = self.torrent_service {
            ts.ensure_metadata_directories(&source_path)?;
        }

        let new_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
        self.inode_mgr.inodes.insert(
            new_ino,
            InodeData::Directory {
                parent,
                name: name.to_string(),
            },
        );

        info!(
            "Created directory {} with inode {} in {}",
            name,
            new_ino,
            self.inode_mgr.get_full_path(parent)
        );
        Ok(self.inode_mgr.attr_for_dir(new_ino, true))
    }

    pub fn rmdir(&mut self, parent: u64, name: &str) -> FsResult<()> {
        if InodeManager::is_data_namespace(parent) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if !self.inode_mgr.is_metadata_child(parent) {
            return Err(FsError::PermissionDenied);
        }

        let ino = match self.metadata_child(parent, name) {
            Some(ino) => ino,
            None => {
                return Err(FsError::NotFound);
            }
        };

        match self.inode_mgr.inodes.get(&ino) {
            Some(InodeData::Directory { .. }) => {
                let has_children = self
                    .metadata_index()
                    .by_parent
                    .get(&ino)
                    .is_some_and(|children| !children.is_empty());

                if has_children {
                    return Err(FsError::DirectoryNotEmpty);
                }

                let source_path = self.inode_mgr.extract_source_path(ino);

                // Every source row under this directory disappears with it;
                // remember them so their in-flight reads settle with EIO
                // (C-4.5.3). The rows are still present before the delete.
                let removed_ids: Vec<i64> = self
                    .db
                    .as_ref()
                    .and_then(|db| db.lock().ok())
                    .and_then(|guard| guard.get_torrents_by_source_path_prefix(&source_path).ok())
                    .map(|torrents| torrents.iter().map(|t| t.id).collect())
                    .unwrap_or_default();

                // Delete the row first: on failure the inode (and the
                // directory) stays visible, matching the database truth that
                // would otherwise restore it on the next mount.
                if let Some(ref ts) = self.torrent_service {
                    ts.delete_metadata_directory(&source_path)?;
                }

                for torrent_id in &removed_ids {
                    if let Some(ref ts) = self.torrent_service {
                        ts.invalidate_file_identities(*torrent_id);
                    }
                    self.record_source_removed(*torrent_id);
                }

                self.inode_mgr.inodes.remove(&ino);

                // Clean up data_inodes cache.
                self.inode_mgr
                    .data_inodes
                    .retain(|_, data_inode| match data_inode {
                        DataInode::SourcePathDir { path } => {
                            if path == &source_path {
                                false
                            } else if source_path.is_empty() {
                                true
                            } else {
                                !path.starts_with(&format!("{}/", source_path))
                            }
                        }
                        _ => true,
                    });
                self.retain_live_read_identities();

                // purge the kernel dentry cache for the removed
                // `data/` SourcePathDir so the stale mirror vanishes at
                // once instead of lingering for the 1s FUSE TTL.
                let (dir_parent, dir_name) = Self::split_data_dir_parent(&source_path);
                self.inval_data_entry(dir_parent, &dir_name);

                info!(
                    "Deleted directory '{}' (source_path='{}')",
                    name, source_path
                );
                Ok(())
            }
            Some(InodeData::File { .. }) => Err(FsError::NotDirectory),
            None => Err(FsError::NotFound),
        }
    }

    pub fn unlink(&mut self, parent: u64, name: &str) -> FsResult<Option<i64>> {
        self.unlink_with_pending_timeout(parent, name, PENDING_ADD_TIMEOUT)
    }

    /// like `unlink`, but the pending-add wait timeout is
    /// injectable so tests can exercise the timeout path in milliseconds
    /// instead of hard-waiting out the production 5s deadline.
    pub(crate) fn unlink_with_pending_timeout(
        &mut self,
        parent: u64,
        name: &str,
        pending_timeout: Duration,
    ) -> FsResult<Option<i64>> {
        let mut removed_id = None;

        // `.stats` is a reserved virtual filename whose files have
        // immutable attributes — `rm` on it returns `EPERM` (`NotPermitted`),
        // matching `write`, `setattr`, and `symlink`.
        // The root `.stats` (`STATS_INO`) previously fell
        // through the metadata-child guard below → `EACCES`; the `data/`
        // subtree `.stats` (derived stats inode) previously hit the data/
        // guard → `EROFS`.  Both are rejections, but `.stats` must return a
        // single `EPERM` consistent with every other mutating operation on it.
        if name == ".stats" {
            return Err(FsError::NotPermitted);
        }
        if InodeManager::is_data_namespace(parent) {
            return Err(FsError::ReadOnlyFileSystem);
        }
        if !self.inode_mgr.is_metadata_child(parent) {
            return Err(FsError::PermissionDenied);
        }

        if !name.ends_with(".torrent") {
            return Err(FsError::InvalidArgument);
        }

        let ino = match self.metadata_child(parent, name) {
            Some(ino) => ino,
            None => {
                return Err(FsError::NotFound);
            }
        };

        match self.inode_mgr.inodes.get(&ino) {
            Some(InodeData::File {
                name,
                parent: file_parent,
                ..
            }) => {
                let filename = name.clone();
                let source_path = self.inode_mgr.extract_source_path(*file_parent);

                if self.torrent_service.is_some() {
                    // A fast `cp` followed by `rm` races the detached
                    // `add_torrent` from `release`: remove finds no row yet and
                    // marks the inode unlinked, then the in-flight add lands
                    // the row after the unlink and `data/` serves an orphaned
                    // root. Wait (bounded) for the pending add to settle so the
                    // remove finds and deletes the row; on timeout fail cleanly
                    // (inode untouched, user can retry).
                    let dedup_key = (source_path.clone(), filename.clone());
                    self.wait_for_pending_add(&dedup_key, pending_timeout, "unlink")?;

                    match self.remove_torrent_and_data_state(&source_path, &filename) {
                        Ok(Some((torrent_id, _info_hash))) => {
                            removed_id = Some(torrent_id);
                            // Defer inode destruction: mark it unlinked (so the
                            // name vanishes from lookup/readdir) but keep the
                            // inode + open handles alive — read/write/flush/
                            // release must keep working until the last handle
                            // closes. With no open handle, `unlink_file`
                            // destroys it now; `open_files` is NOT stripped (it
                            // would orphan the handle and drop buffered bytes).
                            self.inode_mgr.unlink_file(ino);
                            if !self.inode_mgr.inodes.contains_key(&ino) {
                                self.buffered_torrents.remove(&ino);
                            }
                            info!(
                                "Deleted torrent '{}' (id={}, source_path='{}')",
                                filename, torrent_id, source_path
                            );
                        }
                        Ok(None) => {
                            // same deferred-destruction logic.
                            self.inode_mgr.unlink_file(ino);
                            if !self.inode_mgr.inodes.contains_key(&ino) {
                                self.buffered_torrents.remove(&ino);
                            }
                            info!("Deleted file '{}' (not yet in database)", filename);
                        }
                        Err(e) => {
                            error!("Failed to delete torrent: {:?}", e);
                            return Err(e);
                        }
                    }
                } else {
                    // same deferred-destruction logic (no DB).
                    self.inode_mgr.unlink_file(ino);
                    if !self.inode_mgr.inodes.contains_key(&ino) {
                        self.buffered_torrents.remove(&ino);
                    }
                    info!("Deleted file '{}' (no database)", filename);
                }

                Ok(removed_id)
            }
            Some(InodeData::Directory { .. }) => Err(FsError::IsDirectory),
            None => Err(FsError::NotFound),
        }
    }

    pub fn rename(
        &mut self,
        parent: u64,
        name: &str,
        newparent: u64,
        newname: &str,
    ) -> FsResult<()> {
        self.rename_with_pending_timeout(parent, name, newparent, newname, PENDING_ADD_TIMEOUT)
    }

    /// the pending-add wait timeout is injectable so
    /// tests can exercise the timeout/rollback path in milliseconds instead
    /// of hard-waiting out the 5s production deadline.
    pub(crate) fn rename_with_pending_timeout(
        &mut self,
        parent: u64,
        name: &str,
        newparent: u64,
        newname: &str,
        pending_timeout: Duration,
    ) -> FsResult<()> {
        // data/ is a read-only namespace — renames into or out
        // of it must return `EROFS`, not `ENOENT` or `EPERM`. Check this
        // before parent existence: an inode number in the data range is
        // inherently read-only, regardless of whether it is currently
        // materialised.
        if InodeManager::is_data_namespace(parent) || InodeManager::is_data_namespace(newparent) {
            return Err(FsError::ReadOnlyFileSystem);
        }

        // Check parent existence in both inodes and data_inodes tables.
        let parent_exists = self.inode_mgr.inodes.contains_key(&parent)
            || self.inode_mgr.data_inodes.contains_key(&parent);
        if !parent_exists {
            return Err(FsError::NotFound);
        }

        // Destination parent missing → ENOENT, not ENOTDIR: the kernel
        // resolved the path but forwarded a stale or absent `newparent`
        // inode. `mv x missing/` never reaches this handler with a
        // non-directory source — the VFS answers ENOTDIR itself (fs/namei.c
        // do_renameat2) before calling into FUSE, exactly as on ext4/xfs/
        // tmpfs, so that wording is not ours to change. A directory source is
        // forwarded and renamed, matching the local filesystems.
        let newparent_exists = self.inode_mgr.inodes.contains_key(&newparent)
            || self.inode_mgr.data_inodes.contains_key(&newparent);
        if !newparent_exists {
            return Err(FsError::NotFound);
        }

        if !self.inode_mgr.is_metadata_child(parent) || !self.inode_mgr.is_metadata_child(newparent)
        {
            return Err(FsError::NotPermitted);
        }

        let source_ino = match self.metadata_child(parent, name) {
            Some(ino) => ino,
            None => {
                return Err(FsError::NotFound);
            }
        };

        // POSIX `rename` overwrite semantics: a regular file may be renamed
        // over an existing regular file — the destination is removed and the
        // source takes its name. Every other destination collision is still
        // rejected: a directory cannot silently replace (or be replaced by) a
        // file, and directory-over-directory keeps its existing EEXIST.
        let overwrite_target = if let Some(target_ino) = self.metadata_child(newparent, newname) {
            if target_ino == source_ino {
                return Ok(());
            }
            let source_is_file = matches!(
                self.inode_mgr.inodes.get(&source_ino),
                Some(InodeData::File { .. })
            );
            let target_is_file = matches!(
                self.inode_mgr.inodes.get(&target_ino),
                Some(InodeData::File { .. })
            );
            if source_is_file && target_is_file {
                Some(target_ino)
            } else {
                return Err(FsError::AlreadyExists);
            }
        } else {
            None
        };

        let is_directory = matches!(
            self.inode_mgr.inodes.get(&source_ino),
            Some(InodeData::Directory { .. })
        );

        if is_directory {
            // --- Directory rename ---
            let old_source_path = self.inode_mgr.extract_source_path(source_ino);
            let new_source_path = if newparent == METADATA_INO {
                newname.to_string()
            } else {
                let parent_path = self.inode_mgr.extract_source_path(newparent);
                if parent_path.is_empty() {
                    newname.to_string()
                } else {
                    format!("{}/{}", parent_path, newname)
                }
            };

            // Persist first: the row rename is one transaction, and applying
            // the new name in memory before it committed left `metadata/`
            // showing a moved directory whose database rows still pointed at
            // the old path (the next mount restored the old name, and `data/`
            // disagreed in between). A failed rename now leaves both names
            // exactly as they were in memory and in the database.
            if let Some(ref ts) = self.torrent_service {
                ts.rename_metadata_directory(&old_source_path, newname, &new_source_path)?;
                info!(
                    "Renamed metadata directory '{}' to '{}' (source_path: '{}' -> '{}')",
                    name, newname, old_source_path, new_source_path
                );
            } else {
                info!(
                    "Renamed directory '{}' to '{}' (no database)",
                    name, newname
                );
            }

            self.inode_mgr.inodes.insert(
                source_ino,
                InodeData::Directory {
                    parent: newparent,
                    name: newname.to_string(),
                },
            );

            // Update data_inodes cache.
            let old_prefix = format!("{}/", old_source_path);
            let new_prefix = format!("{}/", new_source_path);
            for data_inode in self.inode_mgr.data_inodes.values_mut() {
                match data_inode {
                    DataInode::SourcePathDir { path } => {
                        if path == &old_source_path {
                            *path = new_source_path.clone();
                        } else if path.starts_with(&old_prefix) {
                            *path = format!("{}{}", new_prefix, &path[old_prefix.len()..]);
                        }
                    }
                    DataInode::TorrentRoot { source_path, .. } => {
                        if source_path == &old_source_path {
                            *source_path = new_source_path.clone();
                        } else if source_path.starts_with(&old_prefix) {
                            *source_path =
                                format!("{}{}", new_prefix, &source_path[old_prefix.len()..]);
                        }
                    }
                    _ => {}
                }
            }

            // purge the kernel dentry cache for the renamed directory's old
            // `data/` projection so the stale mirror name vanishes at once
            // instead of lingering for the 1s FUSE TTL.
            let (dir_parent, dir_name) = Self::split_data_dir_parent(&old_source_path);
            self.inval_data_entry(dir_parent, &dir_name);

            Ok(())
        } else {
            // --- File rename ---
            // When both parents and the source exist and the destination
            // name does not already resolve (the preceding guards return
            // ENOENT/EEXIST otherwise), `metadata/` only accepts `.torrent`
            // files — also enforced in `create` — so dropping the suffix on
            // either side is rejected with `InvalidArgument` → EINVAL, not
            // `NotFound`/ENOENT: the destination parent exists, only the
            // target name is invalid. A missing destination *parent* fails
            // the kernel VFS intermediate LOOKUP with ENOENT regardless of
            // trailing slash; a missing *final* name reaches FUSE without a
            // slash (this EINVAL path) and yields ENOTDIR only under a
            // trailing slash.
            if !name.ends_with(".torrent") || !newname.ends_with(".torrent") {
                return Err(FsError::InvalidArgument);
            }

            let (old_name, was_unlinked) = match self.inode_mgr.inodes.get(&source_ino) {
                Some(InodeData::File { name, unlinked, .. }) => (name.clone(), *unlinked),
                None => {
                    return Err(FsError::NotFound);
                }
                _ => unreachable!(),
            };

            self.move_file_inode(source_ino, newparent, newname, was_unlinked)?;

            if let Some(ref ts) = self.torrent_service {
                let old_source_path = self.inode_mgr.extract_source_path(parent);
                let new_source_path = self.inode_mgr.extract_source_path(newparent);

                // a fast `cp` followed immediately by `mv` races
                // with the detached `add_torrent` thread spawned by
                // `release`: the DB row may not exist yet, so
                // `rename_torrent` silently no-ops (`Ok(None)`) and the row
                // later lands at the OLD name — the data/ mirror then keeps
                // serving the stale filename and the rename is lost on
                // restart. Wait (bounded) for the pending add to settle
                // first; on timeout fail so the caller retries.
                let dedup_key = (old_source_path.clone(), old_name.clone());
                // On timeout the helper returns Err and the inode is rolled
                // back to the pre-rename name below — a bare `?` would leave
                // metadata/ showing the new name while the still-pending
                // background add lands the DB row at the OLD one,
                if let Err(e) = self.wait_for_pending_add(&dedup_key, pending_timeout, "rename") {
                    self.restore_renamed_file(source_ino, parent, &old_name, was_unlinked);
                    return Err(e);
                }

                if let Some(target_ino) = overwrite_target {
                    // Overwrite: the destination and source rows must change
                    // atomically, so a source-side failure can never leave the
                    // destination already destroyed. Wait for the
                    // destination's in-flight add to settle first — a
                    // still-pending add would otherwise land a row at
                    // `(new_source_path, newname)` after our move and clobber
                    // the source. On timeout roll the source inode back; the
                    // destination is untouched.
                    let target_dedup_key = (new_source_path.clone(), newname.to_string());
                    if let Err(e) =
                        self.wait_for_pending_add(&target_dedup_key, pending_timeout, "rename")
                    {
                        self.restore_renamed_file(source_ino, parent, &old_name, was_unlinked);
                        return Err(e);
                    }

                    let result = match ts.rename_torrent_overwriting(
                        &old_name,
                        &old_source_path,
                        newname,
                        &new_source_path,
                    ) {
                        Ok(r) => r,
                        Err(e) => {
                            self.restore_renamed_file(source_ino, parent, &old_name, was_unlinked);
                            return Err(e);
                        }
                    };

                    match result {
                        MoveOverwriteResult::SourceAbsent => {
                            // The source's pending add failed to persist — no
                            // row to move. Roll the in-memory move back and
                            // FAIL the rename: both names stay in place, so the
                            // kernel's dentry view and the directory state
                            // agree. Surfacing an error (rather than the
                            // non-overwrite path's silent inode-only move) is
                            // deliberate — the destination must not be
                            // destroyed for a source that cannot replace it.
                            self.restore_renamed_file(source_ino, parent, &old_name, was_unlinked);
                            return Err(FsError::Internal(format!(
                                "cannot rename '{}': torrent has no persisted row",
                                old_name
                            )));
                        }
                        MoveOverwriteResult::Moved { removed_target } => {
                            // DB committed — the in-memory + cache mutations
                            // are now safe.
                            if let Ok(mut guard) = self.persist_errors.lock() {
                                guard.remove(&(new_source_path.clone(), newname.to_string()));
                            }
                            self.retire_overwritten_file(target_ino);
                            if let Some((target_id, target_info_hash)) = removed_target {
                                self.cleanup_removed_torrent_data_state(
                                    target_id,
                                    &target_info_hash,
                                    &new_source_path,
                                    newname,
                                )?;
                            }
                        }
                    }
                } else {
                    ts.rename_torrent(&old_name, &old_source_path, newname, &new_source_path)?;
                }

                // a cross-directory move leaves the old source-path
                // directory empty, but empty directories must persist (and be
                // restored on restart) — so no directory rows are pruned
                // here. Only the moved torrent's stale TorrentRoot cache
                // entry is evicted; the source-path directory rows and their
                // cached SourcePathDir entries stay valid.
                if old_source_path != new_source_path {
                    // Evict cached TorrentRoot entries bound to the old
                    // location so later lookups re-resolve from the DB at the
                    // new one.
                    self.inode_mgr
                        .data_inodes
                        .retain(|_, data_inode| match data_inode {
                            DataInode::TorrentRoot { source_path, .. } => {
                                source_path != &old_source_path
                            }
                            _ => true,
                        });

                    // purge the kernel dentry cache for the old
                    // data/ location so the stale name vanishes at once
                    // instead of lingering for the 1s FUSE TTL.
                    let old_data_parent = if old_source_path.is_empty() {
                        DATA_INO
                    } else {
                        InodeManager::make_source_path_dir_ino(&old_source_path)
                    };
                    self.inval_data_entry(old_data_parent, &old_name);
                } else {
                    // an intra-directory rename keeps the
                    // source_path but changes the filename — a cached
                    // TorrentRoot entry still carries the old `filename`, so
                    // data/ would keep listing the stale name (and the DB row
                    // under the new one would be shadowed) until restart.
                    // Evict it so later lookups re-resolve from the DB.
                    self.inode_mgr
                        .data_inodes
                        .retain(|_, data_inode| match data_inode {
                            DataInode::TorrentRoot {
                                source_path,
                                filename,
                                ..
                            } => !(source_path == &old_source_path && filename == &old_name),
                            _ => true,
                        });

                    // purge the kernel dentry cache for the old
                    // filename so the stale name vanishes from `data/` at
                    // once instead of lingering for the 1s FUSE TTL.
                    let data_parent = if old_source_path.is_empty() {
                        DATA_INO
                    } else {
                        InodeManager::make_source_path_dir_ino(&old_source_path)
                    };
                    self.inval_data_entry(data_parent, &old_name);
                }
                info!(
                    "Renamed torrent '{}' to '{}' (source_path: '{}' -> '{}')",
                    old_name, newname, old_source_path, new_source_path
                );
            } else {
                // No database: an overwrite still retires the destination
                // inode so the source takes its name.
                if let Some(target_ino) = overwrite_target {
                    self.retire_overwritten_file(target_ino);
                }
                info!("Renamed file '{}' to '{}' (no database)", old_name, newname);
            }
            Ok(())
        }
    }

    /// Remove a rename destination that the source replaces.
    ///
    /// `InodeManager::unlink_file` destroys the inode immediately when no
    /// handle is open and only marks it unlinked otherwise. Its parked shared
    /// buffer must follow the same lifetime: reclaim it now on immediate
    /// destruction, or keep it until the last handle closes (`release` already
    /// removes it there). Without this, repeated overwrite-renames leak one
    /// `Arc<Vec<u8>>` per destroyed destination.
    fn retire_overwritten_file(&mut self, target_ino: u64) {
        if self.inode_mgr.unlink_file(target_ino) {
            self.buffered_torrents.remove(&target_ino);
        }
    }

    /// Move a file inode's directory entry, carrying its buffer without a
    /// copy. The caller restores the old entry with
    /// [`Self::restore_renamed_file`] if the persist step fails.
    fn move_file_inode(
        &mut self,
        ino: u64,
        parent: u64,
        name: &str,
        unlinked: bool,
    ) -> FsResult<()> {
        match self.inode_mgr.inodes.remove(&ino) {
            Some(InodeData::File { data, .. }) => {
                self.inode_mgr.inodes.insert(
                    ino,
                    InodeData::File {
                        parent,
                        name: name.to_string(),
                        data,
                        unlinked,
                    },
                );
                Ok(())
            }
            Some(other) => {
                self.inode_mgr.inodes.insert(ino, other);
                Err(FsError::NotFound)
            }
            None => Err(FsError::NotFound),
        }
    }

    /// Put a file inode back at its pre-rename `(parent, name)`. The buffered
    /// `.torrent` bytes move back instead of being cloned, so a failed rename
    /// never copies the (up to 10 MiB) buffer a second time.
    fn restore_renamed_file(&mut self, ino: u64, parent: u64, name: &str, unlinked: bool) {
        if let Some(InodeData::File { data, .. }) = self.inode_mgr.inodes.remove(&ino) {
            self.inode_mgr.inodes.insert(
                ino,
                InodeData::File {
                    parent,
                    name: name.to_string(),
                    data,
                    unlinked,
                },
            );
        }
    }

    /// Wait (bounded by `timeout`) for a pending `add_torrent` at `dedup_key`
    /// to clear, sleeping on `processing_torrents_cv` rather than polling the
    /// map. On timeout the caller has already rolled back inode state and must
    /// fail. `timeout` is a parameter so tests can use a short deadline; `op`
    /// names the calling operation ("rename"/"unlink") for the timeout message.
    fn wait_for_pending_add(
        &self,
        dedup_key: &(String, String),
        timeout: Duration,
        op: &str,
    ) -> FsResult<()> {
        let deadline = crate::domain::time::deadline_after(timeout);
        let mut guard = self
            .processing_torrents
            .lock()
            .map_err(|_| FsError::LockPoisoned)?;
        while guard.contains_key(dedup_key) {
            let now = std::time::Instant::now();
            if now >= deadline {
                error!(
                    "Timed out waiting for pending add of '{:?}' before {}",
                    dedup_key, op
                );
                return Err(FsError::Internal(format!(
                    "torrent is still being processed; retry the {}",
                    op
                )));
            }
            let (g, timed_out) = self
                .processing_torrents_cv
                .wait_timeout(guard, deadline - now)
                .map_err(|_| {
                    error!("Condvar poisoned in {}() pending-add wait", op);
                    FsError::LockPoisoned
                })?;
            guard = g;
            if timed_out.timed_out() && guard.contains_key(dedup_key) {
                continue;
            }
        }
        drop(guard);
        Ok(())
    }

    // ── Data namespace (read-only: local / remote) ──────────────────────────

    /// Serve a read request across all namespaces (EISDIR, stats, data, metadata).
    pub fn read(&mut self, ino: u64, offset: i64, size: u32) -> FsResult<ReadOutcome> {
        self.drain_projection_evictions();
        match ino {
            ROOT_INO | METADATA_INO | DATA_INO => Err(FsError::IsDirectory),
            STATS_INO => {
                let offset = offset as usize;
                let stats = self.generate_global_stats_content();
                if offset >= stats.len() {
                    Ok(ReadOutcome::Ready(Vec::new()))
                } else {
                    let end = std::cmp::min(offset + size as usize, stats.len());
                    Ok(ReadOutcome::Ready(stats[offset..end].to_vec()))
                }
            }
            _ => {
                if InodeManager::is_stats_ino(ino) {
                    let stats = self.generate_data_stats_for_ino(ino);
                    let offset = offset as usize;
                    if offset >= stats.len() {
                        return Ok(ReadOutcome::Ready(Vec::new()));
                    }
                    let end = std::cmp::min(offset + size as usize, stats.len());
                    return Ok(ReadOutcome::Ready(stats[offset..end].to_vec()));
                }

                if InodeManager::is_data_ino(ino) {
                    let file = match self.inode_mgr.data_inodes.get(&ino) {
                        Some(DataInode::TorrentFile {
                            torrent_id,
                            file_id,
                            size,
                            ..
                        }) => Some((*torrent_id, *file_id, *size)),
                        _ => None,
                    };
                    if let Some((torrent_id, file_id, file_size)) = file {
                        let offset = offset as usize;
                        let read_size = size as usize;

                        debug!(
                            "Read request for torrent file (torrent_id={}, file_id={}, offset={}, size={})",
                            torrent_id, file_id, offset, read_size
                        );

                        let actual_size = file_size as usize;
                        if offset >= actual_size {
                            return Ok(ReadOutcome::Ready(Vec::new()));
                        }

                        let end = std::cmp::min(offset + read_size, actual_size);
                        let result_size = end - offset;

                        // A zero-length read returns zero bytes without
                        // entering the download path (C-4.1.6).
                        if result_size == 0 {
                            return Ok(ReadOutcome::Ready(Vec::new()));
                        }

                        // A pending projection has no landed source row yet
                        // (its inode carries the sentinel `torrent_id == 0`).
                        // The read becomes possible once the persist publishes
                        // the row, so report the retryable miss instead of the
                        // `EIO` reserved for superseded content.
                        if torrent_id == 0 || file_id == 0 {
                            return Err(FsError::NotFound);
                        }
                        // The identity was bound to this inode by the same
                        // projection that created it. Without it the inode
                        // belongs to superseded content: settle `EIO` instead
                        // of resolving (and materializing) the new content's
                        // file table underneath it.
                        let identity = self.read_identity(ino).ok_or_else(|| {
                            FsError::Io(format!(
                                "read identity unavailable for inode {ino} \
                                 (content was replaced or removed)",
                            ))
                        })?;
                        return self.read_data(
                            torrent_id,
                            file_id,
                            identity,
                            offset as u64,
                            result_size as u32,
                        );
                    }

                    // C-2.2.6: reading a directory is `EISDIR`, not `ENOENT`.
                    if self.inode_mgr.data_inodes.contains_key(&ino) {
                        return Err(FsError::IsDirectory);
                    }
                    return Err(FsError::NotFound);
                }

                if let Some(data) = self.buffered_torrent_bytes(ino) {
                    let offset = offset as usize;
                    let end = std::cmp::min(offset + size as usize, data.len());
                    if offset < data.len() {
                        Ok(ReadOutcome::Ready(data[offset..end].to_vec()))
                    } else {
                        Ok(ReadOutcome::Ready(Vec::new()))
                    }
                } else if matches!(
                    self.inode_mgr.inodes.get(&ino),
                    Some(InodeData::Directory { .. })
                ) {
                    Err(FsError::IsDirectory)
                } else {
                    Err(FsError::NotFound)
                }
            }
        }
    }

    /// Read torrent file data from local cache or the BitTorrent network.
    pub fn read_data(
        &mut self,
        torrent_id: i64,
        file_id: i64,
        identity: Arc<FileIdentity>,
        offset: u64,
        size: u32,
    ) -> FsResult<ReadOutcome> {
        if size == 0 {
            return Ok(ReadOutcome::Ready(Vec::new()));
        }

        // L1 range cache first (C-4.1.1): the key is content identity + file +
        // offset + length. The content-scoped, never-reused `file_id` carries
        // the content identity, so an L1 hit is answered without touching the
        // state database at all. `size` stays in the key so a smaller cached
        // read cannot satisfy a larger request with fewer bytes.
        let cache_key = format!("{}:{}:{}", file_id, offset, size);
        let cached = {
            let cache = self
                .torrent_data_cache
                .lock()
                .map_err(|_| FsError::LockPoisoned)?;
            cache.get(&cache_key).cloned()
        };
        if let Some(entry) = cached {
            if entry.has_publish_failure() {
                // C-4.1.8: an L1 hit must not skip the publication-failure
                // rules (C-5.5.4/C-5.5.7).  A piece that failed to publish
                // since this range was cached makes the entry stale: drop it
                // and re-judge the read through L2/deferred, where the engine
                // applies the failure outcome.
                if let Ok(mut cache) = self.torrent_data_cache.lock() {
                    cache.remove(&cache_key);
                }
            } else {
                record_l1_hit_access(
                    self.download_service
                        .as_ref()
                        .and_then(|ds| ds.get_cache_manager()),
                    &entry,
                );
                self.metrics.l1_hit();
                return Ok(ReadOutcome::Ready(entry.data));
            }
        }
        self.metrics.l1_miss();

        // The identity was captured by the projection that created this
        // inode, from the same statement that produced the bytes it names, so
        // a read never loads the torrent's file list (C-11.4 / F2) and its
        // content token cannot disagree with the info-hash.
        let info_hash = identity.info_hash.as_ref();
        let file_index = identity.file_index;

        if let Some(ds) = &self.download_service {
            // L3 (metadata) cache: parsed `TorrentInfo` keyed by info_hash,
            // avoiding a DB re-read + bencode re-parse on every read. The
            // lookup is content-scoped: the source row may already point at
            // replacement bytes while this inode still belongs to the old
            // content.
            let info = self.get_or_parse_torrent_info(&identity)?;

            // L2 (disk piece cache) precheck and read on this dispatch
            // thread (C-4.1.2): a complete cache hit is served straight from
            // the piece files, without an engine round-trip or network.
            match ds.read_cached_range(&info, file_index, offset, size) {
                Ok(CachedRangeRead::Ready(data)) => {
                    self.metrics.l2_hit();
                    // populate the L1 range cache so a
                    // repeated read of this exact range is served
                    // from RAM, bypassing L2 disk + metadata fsync.
                    insert_l1_range(
                        &self.torrent_data_cache,
                        file_id,
                        offset,
                        &data,
                        &info,
                        file_index,
                    );
                    // `info!` here printed ~2 lines per 128 KiB chunk, so a
                    // single `cat`/`cp` of a large seed produced hundreds of
                    // thousands of identical lines.  Read activity is observable
                    // in `.stats` (per-layer read counts: Cache L1/L2/L3 hits,
                    // deferred reads); byte totals are not tracked — per-chunk
                    // detail stays at DEBUG.
                    debug!(
                        "Read {} bytes from torrent file (torrent_id={}, file_id={}, cache=L2)",
                        data.len(),
                        torrent_id,
                        file_id
                    );
                    Ok(ReadOutcome::Ready(data))
                }
                Ok(CachedRangeRead::Empty) => {
                    self.metrics.l2_hit();
                    // The requested range is empty on disk: defer to the
                    // download engine. Both sub-scenarios converge on ENODATA
                    // in the deferred worker — no seeder waits the 30s window
                    // then surfaces `NoPeers` (`resolve_error`), while a
                    // file_offset mismatch returns `Ok(Vec::new())`
                    // immediately (`resolve_or_enodata`), no 30s wait.
                    warn!(
                        "Sync read returned 0 bytes for non-zero \
                         size (torrent_id={}, file_id={}, size={}); \
                         deferring to download path",
                        torrent_id, file_id, size
                    );
                    self.metrics.deferred_read();
                    Ok(ReadOutcome::Pending {
                        info,
                        file_index,
                        offset,
                        size,
                        info_hash: info_hash.to_string(),
                        torrent_id,
                        file_id,
                    })
                }
                Ok(CachedRangeRead::Miss) => {
                    self.metrics.l2_miss();
                    self.metrics.deferred_read();
                    debug!(
                        "Deferring read for torrent file (torrent_id={}, file_id={}): \
                         pieces not on disk, blocking in worker thread",
                        torrent_id, file_id
                    );
                    Ok(ReadOutcome::Pending {
                        info,
                        file_index,
                        offset,
                        size,
                        info_hash: info_hash.to_string(),
                        torrent_id,
                        file_id,
                    })
                }
                Err(e) => {
                    error!(
                        "Failed to check pieces on disk (torrent_id={}, file_id={}): {:?}",
                        torrent_id, file_id, e
                    );
                    Err(e.into())
                }
            }
        } else {
            error!("Download manager not available");
            Err(FsError::Internal(
                "download manager not available".to_string(),
            ))
        }
    }

    /// Return the parsed `TorrentInfo` for `info_hash`, hitting the L3
    /// (metadata) cache when possible.
    ///
    /// On a miss this reads the raw `.torrent` bytes from the DB once and
    /// parses them once; subsequent reads for the same torrent reuse the
    /// cached `Arc<TorrentInfo>` and skip both the DB re-read and the
    /// bencode re-parse.
    /// Parsed metadata of the content a read identity was minted for.
    ///
    /// The L3 key and the database lookup both use the identity's content,
    /// never the source row: a replacement can already have repointed the row
    /// to different bytes while this inode still belongs to the old content.
    /// A parsed hash that disagrees with the identity is reported as `EIO`
    /// and cached in neither L1 nor L3.
    fn get_or_parse_torrent_info(&self, identity: &FileIdentity) -> FsResult<Arc<TorrentInfo>> {
        let info_hash = identity.info_hash.as_ref();
        {
            let cache = self
                .torrent_info_cache
                .lock()
                .map_err(|_| FsError::LockPoisoned)?;
            if let Some(info) = cache.get(info_hash) {
                self.metrics.l3_hit();
                return Ok(info.clone());
            }
        }

        self.metrics.l3_miss();
        let info = Arc::new(
            TorrentInfo::from_bytes(self.get_torrent_raw_data(identity)?).map_err(|e| {
                error!("Failed to parse torrent info for download: {:?}", e);
                FsError::Internal(format!("failed to parse torrent info for download: {e:?}"))
            })?,
        );

        let parsed_hash = info.info_hash().map_err(|e| {
            error!("Failed to read parsed torrent info hash: {:?}", e);
            FsError::Internal(format!("failed to read parsed torrent info hash: {e:?}"))
        })?;
        if hex::encode(parsed_hash) != info_hash {
            error!(
                "Torrent metadata mismatch: identity expects info hash {} but parsed {}",
                info_hash,
                hex::encode(parsed_hash)
            );
            return Err(FsError::Io(format!(
                "torrent metadata for info hash {info_hash} does not describe that content"
            )));
        }

        {
            let mut cache = self
                .torrent_info_cache
                .lock()
                .map_err(|_| FsError::LockPoisoned)?;
            if cache.len() >= MAX_L3_ENTRIES {
                // Bounded cache (the contract leaves the bound to the
                // implementation): clear instead of growing without limit.
                cache.clear();
            }
            cache.insert(info_hash.to_string(), info.clone());
        }

        Ok(info)
    }

    /// Prepare every file identity of one source row before the read path
    /// needs them (a lookup/readdir of the torrent's data tree). Best-effort:
    /// a failure leaves the affected inodes without an identity, so their
    /// reads fail with `EIO` instead of falling back to a table load.
    fn ensure_file_identities(&self, source_id: i64) {
        if let Some(ts) = &self.torrent_service {
            if let Err(e) = ts.prepare_file_identities(source_id) {
                warn!(
                    "Failed to prepare file identities for torrent_id={}: {:?}",
                    source_id, e
                );
            }
        }
    }

    /// Raw `.torrent` bytes of the content `identity` was minted for.
    ///
    /// The content id is the authoritative pointer. The DB exposes source-row
    /// accessors only, so the identity's info hash narrows the candidate rows
    /// and [`Torrent::torrent_id`] selects the exact content; a row that has
    /// already moved to other bytes is never read. Missing content is `EIO`:
    /// the inode belongs to superseded content, not to a retryable miss.
    fn get_torrent_raw_data(&self, identity: &FileIdentity) -> FsResult<Vec<u8>> {
        let db = DataResolver::get_db(&self.db)?;
        let stored = {
            let db_guard = db.lock().map_err(|_| {
                error!("Database lock poisoned");
                FsError::LockPoisoned
            })?;
            let candidates = db_guard
                .get_torrents_by_infohash(identity.info_hash.as_ref())
                .map_err(|e| {
                    error!("Failed to look up torrent metadata by info hash: {:?}", e);
                    FsError::from(e)
                })?;
            let mut matched = None;
            for (source_id, ..) in candidates {
                let torrent = db_guard.get_torrent_by_id(source_id).map_err(|e| {
                    error!("Failed to get torrent {}: {:?}", source_id, e);
                    FsError::from(e)
                })?;
                if let Some(torrent) = torrent {
                    if torrent.torrent_id == identity.content_id {
                        matched = Some(torrent);
                        break;
                    }
                }
            }
            matched
        };

        if let Some(torrent) = stored {
            if let Some(data) = torrent.torrent_data {
                if !data.is_empty() {
                    return Ok(data);
                }
            }
        }

        for data in self.inode_mgr.inodes.values() {
            if let InodeData::File {
                name,
                data: file_data,
                unlinked,
                ..
            } = data
            {
                // skip unlinked-but-open inodes — their torrent_id
                // was already removed from the DB by `unlink`, so matching
                // their buffered bytes here would be a stale dirty read.
                if !*unlinked && name.ends_with(".torrent") && !file_data.is_empty() {
                    if let Ok(info) = TorrentInfo::from_bytes(file_data.clone()) {
                        if let Ok(metadata) = info.metadata() {
                            if hex::encode(metadata.info_hash) == identity.info_hash.as_ref() {
                                return Ok(file_data.clone());
                            }
                        }
                    }
                }
            }
        }

        // A close whose persist has not landed yet moved its bytes into the
        // shared buffer map; the inode itself is empty by then.
        for bytes in self.buffered_torrents.values() {
            if let Ok(info) = TorrentInfo::from_bytes(bytes.as_slice().to_vec()) {
                if let Ok(metadata) = info.metadata() {
                    if hex::encode(metadata.info_hash) == identity.info_hash.as_ref() {
                        return Ok(bytes.as_slice().to_vec());
                    }
                }
            }
        }

        Err(FsError::Io(format!(
            "torrent metadata for info hash {} is no longer available",
            identity.info_hash
        )))
    }

    // ── Stats namespace ─────────────────────────────────────────────────────

    /// Render the requested `.stats` content.
    pub fn read_stats(&self, kind: StatsKind) -> Vec<u8> {
        match kind {
            StatsKind::Global => self.generate_global_stats_content(),
            StatsKind::StatsInode { ino } => self.generate_data_stats_for_ino(ino),
        }
    }

    fn generate_global_stats_content(&self) -> Vec<u8> {
        let get_cm = || self.get_cache_manager();
        let session_stats = self.download_service.as_ref().map(|ds| ds.snapshot_stats());
        // report the current L1 range cache depth so `.stats`
        // reflects the now-populated memory cache. Rendering must not block
        // on active readers (C-6.5.1 / F6), so a contended L1 lock keeps the
        // last published depth instead of waiting for it.
        if let Ok(cache) = self.torrent_data_cache.try_lock() {
            self.metrics.set_l1_entries(cache.len() as u64);
        }
        generate_global_stats(
            self.inode_mgr.creation_time,
            &self.db,
            session_stats,
            get_cm,
            &self.listen_addr,
            Some(self.metrics.snapshot()),
        )
    }

    fn generate_dir_stats_content(&self, source_path: &str) -> Vec<u8> {
        let get_cm = || self.get_cache_manager();
        generate_directory_stats(source_path, &self.db, &self.download_service, get_cm)
    }

    fn generate_torrent_stats_for_id(&self, torrent_id: i64) -> Vec<u8> {
        // The lookup stays non-blocking (C-6.5.1 / F6): the render sits on the
        // dispatch thread, so a contended state lock degrades the output
        // instead of stalling behind an ingest transaction. The fetched row is
        // handed to the renderer directly so it is not read a second time.
        let Some(db) = self.db.as_ref() else {
            return b"Database not available\n".to_vec();
        };
        let torrent = match db.try_lock() {
            Ok(db_guard) => match db_guard.get_torrent_by_id(torrent_id).ok().flatten() {
                Some(t) => t,
                None => return format!("Torrent not found (id={})\n", torrent_id).into_bytes(),
            },
            Err(_) => return super::stats::locked_rendering(),
        };
        let get_cm = || self.get_cache_manager();
        super::stats::generate_torrent_stats_for_row(
            &torrent.info_hash,
            &torrent,
            &self.download_service,
            &get_cm,
        )
    }

    fn generate_data_stats_for_ino(&self, ino: u64) -> Vec<u8> {
        let dir_ino = match InodeManager::stats_ino_to_dir_ino(ino) {
            Some(d) => d,
            None => return b"Invalid stats inode\n".to_vec(),
        };

        if dir_ino == DATA_INO {
            return self.generate_dir_stats_content("");
        }

        match self.inode_mgr.data_inodes.get(&dir_ino) {
            Some(DataInode::SourcePathDir { path }) => self.generate_dir_stats_content(path),
            Some(DataInode::TorrentRoot { torrent_id, .. }) => {
                self.generate_torrent_stats_for_id(*torrent_id)
            }
            _ => b"Stats not available for this inode\n".to_vec(),
        }
    }
}

/// Background SHA-1 verification of on-disk cached pieces. After a restart,
/// [`CacheManager::scan_pieces_subdirectory`] re-registers every piece
/// unverified (it may be complete or a crash-leftover); this worker recomputes
/// each SHA-1 against the torrent's expected hash, marking matches verified
/// and purging mismatches/incomplete pieces so they re-download on demand.
/// Pieces still being written (`.incomplete` marker) are excluded via
/// `unverified_pieces`. Runs detached so it never blocks mount readiness.
fn spawn_cache_verification(
    cache: CacheHandle,
    infos_by_hash: HashMap<String, Arc<TorrentInfo>>,
) {
    let spawned = std::thread::Builder::new()
        .name("cache-verify".to_string())
        .spawn(move || {
            let unverified = match cache.lock() {
                Ok(c) => c.unverified_pieces(),
                Err(_) => {
                    warn!("Cache lock poisoned during piece verification");
                    return;
                }
            };

            let mut verified = 0usize;
            let mut purged = 0usize;
            let mut skipped = 0usize;

            for piece_key in unverified {
                let (info_hash, piece_index) = match split_piece_key(&piece_key) {
                    Some(v) => v,
                    None => {
                        warn!("Skipping malformed piece key: {}", piece_key);
                        skipped += 1;
                        continue;
                    }
                };

                let info = match infos_by_hash.get(info_hash) {
                    Some(info) => info,
                    None => {
                        // Torrent no longer present in the DB: leave untouched.
                        skipped += 1;
                        continue;
                    }
                };

                // Resolve the on-disk path inside a brief lock, then do all
                // file I/O lock-free so active reads (PieceStore /
                // DownloadService / .stats — all take the same cache mutex)
                // are never blocked by the verification thread.
                let path = match cache.lock() {
                    Ok(c) => c.piece_path(&piece_key),
                    Err(_) => {
                        warn!("Cache lock poisoned during piece verification");
                        return;
                    }
                };
                let Some(path) = path else {
                    warn!("Skipping piece verification for invalid cache key {piece_key}");
                    skipped += 1;
                    continue;
                };

                let outcome = verify_single_piece(&path, piece_index, info, &piece_key);

                match outcome {
                    VerifyOutcome::Verified => {
                        if let Ok(mut c) = cache.lock() {
                            c.mark_verified(&piece_key);
                        }
                        verified += 1;
                    }
                    VerifyOutcome::Purged => {
                        if let Ok(mut c) = cache.lock() {
                            let _ = c.delete_piece(&piece_key);
                        }
                        purged += 1;
                    }
                    VerifyOutcome::Skipped => {
                        skipped += 1;
                    }
                }
            }

            info!(
                "Cache piece verification complete: {} verified, {} purged, {} skipped",
                verified, purged, skipped
            );
        });

    if let Err(e) = spawned {
        warn!("Failed to spawn cache verification thread: {}", e);
    }
}

/// Outcome of verifying a single cached piece.
enum VerifyOutcome {
    Verified,
    Purged,
    Skipped,
}

/// Verify a single on-disk cached piece against its expected SHA-1 hash.
///
/// Pure file I/O — no cache lock is held.  The caller resolves the on-disk
/// `path` (and `piece_index`) from the piece key inside a brief lock, then
/// calls this function lock-free.  The caller is responsible for applying
/// the side effect (mark verified / delete piece).
fn verify_single_piece(
    path: &std::path::Path,
    piece_index: i32,
    info: &TorrentInfo,
    piece_key: &str,
) -> VerifyOutcome {
    let expected = match info.hash_for_piece(piece_index) {
        Some(h) => h,
        None => return VerifyOutcome::Skipped,
    };
    let expected_size = match info.piece_size(piece_index) {
        Some(s) => s,
        None => return VerifyOutcome::Skipped,
    };

    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => {
            warn!("Cached piece file missing, purging: {}", piece_key);
            return VerifyOutcome::Purged;
        }
    };

    let file_size = meta.len();
    if file_size != expected_size {
        warn!(
            "Cached piece has wrong size ({} != {}), purging incomplete piece: {}",
            file_size, expected_size, piece_key
        );
        return VerifyOutcome::Purged;
    }

    // a piece file may have the correct *logical* size
    // but still be incomplete — `write_piece` writes blocks at arbitrary
    // offsets, and a crash between block writes leaves a sparse file whose
    // zero-filled gaps make st_size match piece_length while the physical
    // allocation is smaller. Purge it: an incomplete piece left by a crash
    // is garbage and the space should be reclaimed. It will be re-downloaded
    // on demand, identical to a never-downloaded piece.
    if is_sparse_file(&meta, file_size) {
        warn!(
            "Cached piece is sparse (partial write), purging incomplete piece: {}",
            piece_key
        );
        return VerifyOutcome::Purged;
    }

    let data = match std::fs::read(path) {
        Ok(d) => d,
        Err(_) => {
            warn!("Cached piece file disappeared, purging: {}", piece_key);
            return VerifyOutcome::Purged;
        }
    };
    let actual = Sha1::from(&data[..]).digest().bytes();
    if actual == expected {
        VerifyOutcome::Verified
    } else {
        warn!(
            "Cached piece failed SHA-1 verification, purging: {}",
            piece_key
        );
        VerifyOutcome::Purged
    }
}

/// Split a piece key of the form `{info_hash}:piece:{index}` into its parts.
fn split_piece_key(key: &str) -> Option<(&str, i32)> {
    let mut parts = key.split(':');
    let info_hash = parts.next()?;
    if parts.next()? != "piece" {
        return None;
    }
    let index = parts.next()?.parse::<i32>().ok()?;
    Some((info_hash, index))
}

/// Whether a piece file is *sparse* (physical allocation < logical size).
/// `write_piece` writes blocks at arbitrary offsets; a crash between writes
/// leaves `st_size` correct but zero-filled gaps the filesystem never
/// allocated — not a complete piece. Compare `st_blocks * 512` (physical)
/// against `st_size` (logical) to detect it; an all-zero piece also looks
/// sparse and is purged too, then re-downloaded and re-verified with no data
/// loss. Takes the already-fetched `Metadata` to avoid a duplicate `stat`.
fn is_sparse_file(meta: &std::fs::Metadata, logical_size: u64) -> bool {
    if logical_size == 0 {
        return false;
    }
    use std::os::unix::fs::MetadataExt;
    let physical = meta.blocks() * 512;
    physical < logical_size
}

#[cfg(test)]
#[path = "tests/fs_service.rs"]
mod tests;
