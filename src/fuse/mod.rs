//! FUSE module — the thin protocol adapter (`TorrentFs`) over `FsService`.
//!
//! `TorrentFs` is now pure glue: every `Filesystem` method converts the FUSE
//! request parameters into a domain call, delegates to `FsService`, and
//! converts the domain result back into a `fuser` reply. All domain logic,
//! inode management, data resolution and stats rendering live in `FsService`
//! (and its helpers), which is unit-testable without a FUSE session.
//!
//! The errno mapping (`impl From<FsError> for libc::c_int`) lives in `errno`
//! — the single exit point from domain errors to kernel error codes.

pub mod errno;
pub mod fs_service;
pub mod fs_types;
pub mod inodes;
pub mod lookup;
pub mod stats;
pub mod worker_pool;

use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::raw::c_int;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;
use std::time::{Duration, UNIX_EPOCH};

pub use self::fs_service::FsService;
use self::fs_types::{Attr, FileKind, OpenMode, OpenOutcome, ReadOutcome, StatsKind};
pub use self::worker_pool::WorkerPool;
use fuser::{
    consts::FOPEN_DIRECT_IO, Filesystem, KernelConfig, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request,
};
use tracing::{debug, warn};

use crate::cache::CacheManager;
use crate::config::{TorrentfsConfig, DEFAULT_READ_TIMEOUT_SECS};
use crate::db::Database;
use crate::domain::fs_error::FsError;
use crate::infrastructure::metrics::Metrics;
use crate::services::download::DownloadService;
use crate::services::torrent::ContentVersion;

/// `fuser::Notifier` is the production kernel-cache invalidation sink.
impl fs_service::EntryInvalidator for fuser::Notifier {
    fn inval_entry(&self, parent: u64, name: &OsStr) -> std::io::Result<()> {
        fuser::Notifier::inval_entry(self, parent, name)
    }
}

// ── Pending reply table ────────────────────────────────────────────────────

/// Maximum number of concurrent pending (deferred) read replies.
const MAX_PENDING: usize = 256;

/// Dispatch margin (seconds) added to the engine's read budget when computing
/// the deferred-read deadline: covers worker-pool scheduling and the alert
/// consumer latency.  This is a heuristic safety pad, not a hard guarantee.
const READ_DEADLINE_MARGIN_SECS: u64 = 5;

/// The FUSE deadline (seconds from the read entry) for a given engine read
/// budget: the budget plus the dispatch margin.  Exposed so callers and
/// acceptance carriers assert against the same computation `read()` uses.
pub fn fuse_read_deadline_secs(budget_secs: u64) -> u64 {
    budget_secs.saturating_add(READ_DEADLINE_MARGIN_SECS)
}

/// A reply that can be resolved exactly once — either with data or an errno.
///
/// Implemented for `fuser::ReplyData` in production and for a counting mock in
/// tests, which lets the pending-table invariants (bounded capacity, deadline,
/// cancellation, exactly-once consumption) be unit-tested without a FUSE
/// session.
trait PendingReply {
    fn resolve_data(self, data: &[u8]);
    fn resolve_error(self, errno: libc::c_int);
}

impl PendingReply for ReplyData {
    fn resolve_data(self, data: &[u8]) {
        self.data(data);
    }
    fn resolve_error(self, errno: libc::c_int) {
        self.error(errno);
    }
}

/// Byte-range identity of a deferred read. Two reads with the same key
/// resolve to identical bytes, so they coalesce onto one engine download and
/// the result fans out to every waiter (previously the uncached piece's
/// concurrent readers serialized on the engine thread and later tickets
/// expired with ENODATA). Keyed by `info_hash` (content identity) so
/// duplicate torrents sharing an info_hash coalesce too; `file_index`,
/// `offset` and `size` select the exact byte range.
#[derive(Hash, Eq, PartialEq, Clone)]
struct RangeKey {
    info_hash: String,
    file_index: i32,
    offset: u64,
    size: u32,
}

/// A single waiter in a pending group: one FUSE reply, its cancellation scope
/// (`torrent_id`), and its own deadline.  Waiters in a group share one engine
/// download but may belong to different torrents (duplicate info_hash) and
/// arrive at different times, so cancellation and deadline expiry are both
/// tracked per waiter, not per group (a late joiner must not
/// inherit the leader's earlier deadline).
struct PendingEntry<R: PendingReply> {
    reply: R,
    torrent_id: i64,
    /// Content id from the same authoritative read that produced this
    /// waiter's bytes. A replacement cancels waiters of any other content, so
    /// a late source-id cancel cannot kill a read of the landed content
    /// (C-4.5.3).
    content_id: i64,
    deadline: Instant,
}

/// A group of waiters for the same byte range, sharing one engine download.
struct PendingGroup<R: PendingReply> {
    key: RangeKey,
    waiters: Vec<PendingEntry<R>>,
}

/// Bounded table of FUSE read replies waiting for pieces to download.
/// * Capacity is `MAX_PENDING` ranges; when full, `insert` blocks the FUSE
///   dispatch thread on a condvar until a slot frees (backpressure: block
///   briefly, never error, never truncate).
/// * Each waiter carries a deadline; a background thread expires overdue
///   waiters with ENODATA (piece-wait limit elapsed, no seeder).
/// * `unlink`/`remove_torrent` cancels in-flight reads for the removed
///   torrent (EIO). Every reply is consumed exactly once.
struct PendingTable<R: PendingReply = ReplyData> {
    inner: Mutex<Inner<R>>,
    /// Signalled whenever a group is removed, so a blocked `insert` can retry
    /// once a slot frees up.
    slot_freed: Condvar,
}

struct Inner<R: PendingReply> {
    /// ticket id → group of waiters.
    groups: HashMap<u64, PendingGroup<R>>,
    /// range key → ticket id (the coalescing index).
    by_range: HashMap<RangeKey, u64>,
    next_id: u64,
}

/// Result of inserting a pending reply into the table.
enum InsertOutcome {
    /// This insert created a new in-flight group; the caller must dispatch a
    /// worker to download the range and resolve the returned ticket id.
    Leader(u64),
    /// This insert joined an existing in-flight group for the same range; the
    /// leader's worker will resolve this reply.  No worker dispatch needed.
    Joined,
}

impl<R: PendingReply> PendingTable<R> {
    fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                groups: HashMap::with_capacity(MAX_PENDING),
                by_range: HashMap::with_capacity(MAX_PENDING),
                next_id: 0,
            }),
            slot_freed: Condvar::new(),
        }
    }

    /// Insert a pending reply for `key`, blocking while the table is full
    /// (backpressure).  Coalesces with an existing in-flight group for the
    /// same range so the piece downloads once and the result fans out.
    #[cfg(test)]
    fn insert(&self, reply: R, torrent_id: i64, deadline: Instant, key: RangeKey) -> InsertOutcome {
        self.insert_content(reply, torrent_id, 0, deadline, key)
    }

    /// Insert a pending reply registered under a content id.
    fn insert_content(
        &self,
        reply: R,
        torrent_id: i64,
        content_id: i64,
        deadline: Instant,
        key: RangeKey,
    ) -> InsertOutcome {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            // Coalesce onto an existing in-flight read of the same range: the
            // engine downloads the piece once and the result fans out to every
            // waiter.
            if let Some(&id) = inner.by_range.get(&key) {
                let group = inner
                    .groups
                    .get_mut(&id)
                    .expect("range index must reference a live group");
                group.waiters.push(PendingEntry {
                    reply,
                    torrent_id,
                    content_id,
                    deadline,
                });
                return InsertOutcome::Joined;
            }
            if inner.groups.len() < MAX_PENDING {
                let id = inner.next_id;
                inner.next_id = inner.next_id.wrapping_add(1);
                inner.by_range.insert(key.clone(), id);
                inner.groups.insert(
                    id,
                    PendingGroup {
                        key,
                        waiters: vec![PendingEntry {
                            reply,
                            torrent_id,
                            content_id,
                            deadline,
                        }],
                    },
                );
                return InsertOutcome::Leader(id);
            }
            inner = self
                .slot_freed
                .wait(inner)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Remove a group by ticket id, cleaning up the coalescing index.  Returns
    /// the removed group.
    fn remove_group(&self, id: u64) -> Option<PendingGroup<R>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let group = inner.groups.remove(&id)?;
        inner.by_range.remove(&group.key);
        Some(group)
    }

    /// Resolve a pending group with data, fanning out to every waiter.  Returns
    /// the number of waiters resolved.
    fn resolve(&self, id: u64, data: &[u8]) -> usize {
        self.resolve_with(id, data, || {})
    }

    /// Resolve with data, running `before_reply` once just before the first
    /// waiter is answered. The hook is skipped when the group already expired
    /// or was cancelled (no waiters left) or the settlement is empty, so a
    /// coalesced settlement backfills L1 at most once and only for a reply
    /// that actually delivers bytes (C-4.1.8).
    fn resolve_with(&self, id: u64, data: &[u8], before_reply: impl FnOnce()) -> usize {
        match self.remove_group(id) {
            Some(group) => {
                if !data.is_empty() {
                    before_reply();
                }
                let n = group.waiters.len();
                for waiter in group.waiters {
                    waiter.reply.resolve_data(data);
                }
                self.slot_freed.notify_all();
                n
            }
            None => 0,
        }
    }

    /// Resolve a pending group with an errno, fanning out to every waiter.
    /// Returns the number of waiters resolved.
    fn resolve_error(&self, id: u64, errno: libc::c_int) -> usize {
        match self.remove_group(id) {
            Some(group) => {
                let n = group.waiters.len();
                for waiter in group.waiters {
                    waiter.reply.resolve_error(errno);
                }
                self.slot_freed.notify_all();
                n
            }
            None => 0,
        }
    }

    /// Cancel every pending waiter for a given `torrent_id`, resolving each
    /// with EIO. Used by tests and by callers that need a wholesale cancel.
    #[cfg(test)]
    fn cancel_by_torrent_id(&self, torrent_id: i64) -> usize {
        self.cancel_reads_not_for_content(torrent_id, None)
    }

    /// Cancel the pending waiters of `torrent_id` that do not belong to
    /// `content_id`, resolving each with EIO; `None` cancels all of them.
    ///
    /// The content id comes from the same read as the waiter's bytes, so a
    /// replacement settles the old content's reads now while a read of the
    /// landed content survives a late cancel keyed on the same source row id.
    /// A group with remaining waiters (other torrents sharing the info_hash)
    /// stays in flight and its worker still resolves those. Returns the number
    /// of waiters cancelled.
    fn cancel_reads_not_for_content(&self, torrent_id: i64, content_id: Option<i64>) -> usize {
        let removed: Vec<R> = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut removed = Vec::new();
            let ids: Vec<u64> = inner.groups.keys().copied().collect();
            for id in ids {
                let group_empty = {
                    let group = inner
                        .groups
                        .get_mut(&id)
                        .expect("id collected from live groups");
                    let mut i = 0;
                    while i < group.waiters.len() {
                        let stale = group.waiters[i].torrent_id == torrent_id
                            && content_id.is_none_or(|id| group.waiters[i].content_id != id);
                        if stale {
                            removed.push(group.waiters.remove(i).reply);
                        } else {
                            i += 1;
                        }
                    }
                    group.waiters.is_empty()
                };
                if group_empty {
                    if let Some(group) = inner.groups.remove(&id) {
                        inner.by_range.remove(&group.key);
                    }
                }
            }
            removed
        };
        let count = removed.len();
        for reply in removed {
            reply.resolve_error(libc::EIO);
        }
        if count > 0 {
            self.slot_freed.notify_all();
        }
        count
    }

    /// Expire every waiter whose own deadline has passed, resolving each with
    /// `ENODATA` ("no data available"): a deferred read only expires when the
    /// piece-wait limit elapsed without the data arriving, i.e. the swarm has
    /// no seeder to serve it.  Expiry is per waiter:
    /// a late joiner keeps its own later deadline instead of
    /// inheriting the leader's.  A group is dropped only when all its waiters
    /// are gone.  Returns the number of waiters expired.
    fn expire(&self) -> usize {
        let now = Instant::now();
        let removed: Vec<R> = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut removed = Vec::new();
            let ids: Vec<u64> = inner.groups.keys().copied().collect();
            for id in ids {
                let group_empty = {
                    let group = inner
                        .groups
                        .get_mut(&id)
                        .expect("id collected from live groups");
                    let mut i = 0;
                    while i < group.waiters.len() {
                        if group.waiters[i].deadline <= now {
                            removed.push(group.waiters.remove(i).reply);
                        } else {
                            i += 1;
                        }
                    }
                    group.waiters.is_empty()
                };
                if group_empty {
                    if let Some(group) = inner.groups.remove(&id) {
                        inner.by_range.remove(&group.key);
                    }
                }
            }
            removed
        };
        let count = removed.len();
        for reply in removed {
            reply.resolve_error(libc::ENODATA);
        }
        if count > 0 {
            self.slot_freed.notify_all();
        }
        count
    }

    /// Resolve a pending group with data, or `ENODATA` when the data is empty
    /// but a non-zero `size` was requested; returns the waiters resolved. The
    /// deferred worker calls this instead of `resolve` so an `Ok(Vec::new())`
    /// from `read_file_range_blocking` (the engine's `file_offset` disagreeing
    /// with `pieces_on_disk`'s summed sizes) becomes `ENODATA`, not a 0-byte
    /// reply — which the kernel reads as EOF (`dd` exits 0, hiding the failure).
    /// `size > 0` for deferred reads; `size == 0` is a legitimate EOF, passed
    /// through unchanged. `before_reply` runs once only on the data path.
    fn resolve_or_enodata_with(
        &self,
        id: u64,
        data: &[u8],
        size: u32,
        before_reply: impl FnOnce(),
    ) -> usize {
        if data.is_empty() && size > 0 {
            self.resolve_error(id, libc::ENODATA)
        } else {
            self.resolve_with(id, data, before_reply)
        }
    }
}
impl<R: PendingReply + Send> fs_service::ReadCancelSink for PendingTable<R> {
    fn cancel_reads_not_for_content(&self, torrent_id: i64, content_id: Option<i64>) -> usize {
        PendingTable::cancel_reads_not_for_content(self, torrent_id, content_id)
    }
}

/// Result of registering a deferred read under a content id.
enum ContentRegistration {
    /// The content id still matches the source row: the waiter is live.
    Live(InsertOutcome),
    /// A replacement landed between the read's content resolution and its
    /// registration, so the waiter was settled as stale.
    Stale { cancelled: usize },
}

/// Register `reply` under the content id that its identity snapshot carried
/// and validate atomically with the replacement publish: the waiter is
/// inserted first, then the source's current content pointer is checked.
///
/// The pointer is the content row id itself, published by the write before it
/// exposes the new identities — never a counter sampled around the read. A
/// replacement settles waiters of any other content before this check; a
/// registration that lands after that sweep is caught here. Either way an
/// old-content read cannot survive and a read of the landed content cannot be
/// mistaken for it.
fn register_content_validated<R, F>(
    table: &PendingTable<R>,
    reply: R,
    torrent_id: i64,
    content_id: i64,
    deadline: Instant,
    key: RangeKey,
    current_version: F,
) -> ContentRegistration
where
    R: PendingReply,
    F: FnOnce() -> Option<ContentVersion>,
{
    let outcome = table.insert_content(reply, torrent_id, content_id, deadline, key);
    match current_version() {
        Some(ContentVersion::Current(current)) if current == content_id => {
            ContentRegistration::Live(outcome)
        }
        Some(ContentVersion::Current(current)) => ContentRegistration::Stale {
            cancelled: table.cancel_reads_not_for_content(torrent_id, Some(current)),
        },
        Some(ContentVersion::Removed) => ContentRegistration::Stale {
            cancelled: table.cancel_reads_not_for_content(torrent_id, None),
        },
        // The row predates this mount: no replacement was observed, so the
        // waiter is live. A later replacement's sweep still settles it.
        None => ContentRegistration::Live(outcome),
    }
}

/// FUSE entry TTL (seconds).
const TTL: Duration = Duration::from_secs(1);

pub struct TorrentFs {
    service: FsService,
    pending_table: Arc<PendingTable>,
    read_timeout_secs: u64,
    worker_pool: Arc<WorkerPool>,
}
impl TorrentFs {
    /// Settle every in-flight read whose source row was removed or repointed
    /// with `EIO` (C-4.5.3).
    ///
    /// Removal paths (unlink, empty/invalid overwrite on release, overwrite
    /// rename, directory removal) record the affected source row ids on the
    /// service; the adapter drains them after the operation returns, on the
    /// dispatch thread — so no read can slip in between the removal and the
    /// cancellation.
    fn drain_cancelled_reads(&mut self) {
        let pending = match self.service.cancelled_reads.lock() {
            Ok(mut queue) => std::mem::take(&mut *queue),
            Err(_) => return,
        };
        for (torrent_id, content_id) in pending {
            // The persist thread already settled its own entry through the
            // sink, and a read of the landed content carries the new
            // content id, so this drain only has work left for removal paths.
            let cancelled = self
                .pending_table
                .cancel_reads_not_for_content(torrent_id, content_id);
            if cancelled > 0 {
                warn!(
                    "Cancelled {} pending read(s) for torrent_id={} (content={:?})",
                    cancelled, torrent_id, content_id
                );
                self.service.metrics.pending_reads_dec_n(cancelled);
            }
        }
    }

    fn read_timeout(config: &TorrentfsConfig) -> u64 {
        config.timeouts.resolved_read_timeout_secs()
    }

    /// Number of download worker threads (bounded pool). Defaults to the
    /// number of logical CPUs when the config leaves it unset.
    fn download_workers(config: &TorrentfsConfig) -> usize {
        config
            .concurrency
            .download_workers
            .filter(|&v| v > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
            })
    }

    /// Capacity of the bounded download submission queue. Defaults to 256.
    fn download_queue_depth(config: &TorrentfsConfig) -> usize {
        config
            .concurrency
            .download_queue_depth
            .filter(|&v| v > 0)
            .unwrap_or(256)
    }
    /// Spawn a background thread that expires overdue pending replies every
    /// second, resolving each with ENODATA and decrementing the pending-reads
    /// metric once per expired entry.
    fn spawn_deadline_checker(pending_table: Arc<PendingTable>, metrics: Arc<Metrics>) {
        std::thread::spawn(move || {
            let tick = Duration::from_secs(1);
            loop {
                std::thread::sleep(tick);
                let expired = pending_table.expire();
                if expired > 0 {
                    for _ in 0..expired {
                        metrics.pending_reads_dec();
                    }
                    warn!(
                        "Pending table: {} entries expired (deadline exceeded)",
                        expired
                    );
                }
            }
        });
    }

    pub fn new_with_cache_path(cache_path: PathBuf, config: &TorrentfsConfig) -> Self {
        let timeout = Self::read_timeout(config);
        let service = FsService::new_with_cache_path(cache_path, config);
        let pending_table = Arc::new(PendingTable::new());
        let metrics = service.metrics.clone();
        Self::spawn_deadline_checker(pending_table.clone(), metrics);
        let sink: Arc<dyn fs_service::ReadCancelSink> = pending_table.clone();
        let _ = service.read_cancel_sink.set(sink);
        let worker_pool = WorkerPool::new(
            Self::download_workers(config),
            Self::download_queue_depth(config),
        );
        Self {
            service,
            pending_table,
            read_timeout_secs: timeout,
            worker_pool,
        }
    }

    #[allow(dead_code)]
    pub fn new() -> Self {
        let service = FsService::new();
        let pending_table = Arc::new(PendingTable::new());
        let metrics = service.metrics.clone();
        Self::spawn_deadline_checker(pending_table.clone(), metrics);
        let sink: Arc<dyn fs_service::ReadCancelSink> = pending_table.clone();
        let _ = service.read_cancel_sink.set(sink);
        let worker_pool = WorkerPool::new(
            Self::download_workers(&TorrentfsConfig::default_config()),
            Self::download_queue_depth(&TorrentfsConfig::default_config()),
        );
        Self {
            service,
            pending_table,
            read_timeout_secs: DEFAULT_READ_TIMEOUT_SECS,
            worker_pool,
        }
    }

    #[allow(dead_code)]
    pub fn new_with_db(_db: Database) -> Self {
        Self::new()
    }

    pub fn new_with_db_and_cache(
        db: Database,
        cache_path: PathBuf,
        config: &TorrentfsConfig,
    ) -> Self {
        let timeout = Self::read_timeout(config);
        let service = FsService::new_with_db_and_cache(db, cache_path, config);
        let pending_table = Arc::new(PendingTable::new());
        let metrics = service.metrics.clone();
        Self::spawn_deadline_checker(pending_table.clone(), metrics);
        let sink: Arc<dyn fs_service::ReadCancelSink> = pending_table.clone();
        let _ = service.read_cancel_sink.set(sink);
        let worker_pool = WorkerPool::new(
            Self::download_workers(config),
            Self::download_queue_depth(config),
        );
        Self {
            service,
            pending_table,
            read_timeout_secs: timeout,
            worker_pool,
        }
    }

    /// The download service, for the background alert consumer.
    pub fn download_service(&self) -> Option<&Arc<DownloadService>> {
        self.service.download_service.as_ref()
    }

    /// The bounded download worker pool, for graceful shutdown from `main`.
    pub fn worker_pool(&self) -> Arc<WorkerPool> {
        self.worker_pool.clone()
    }

    /// clone the [`fs_service::EntryInvalidator`] handle before
    /// `spawn_mount2` moves `self`.  After the session is live, `main`
    /// calls `notifier.set(Some(Arc::new(bg.notifier())))` on this handle to
    /// wire the kernel invalidation channel.
    pub fn notifier_handle(
        &self,
    ) -> Arc<std::sync::OnceLock<Option<Arc<dyn fs_service::EntryInvalidator>>>> {
        self.service.notifier.clone()
    }

    /// Get the CacheManager shared with DownloadService.
    pub fn get_cache_manager(&self) -> Option<Arc<Mutex<CacheManager>>> {
        self.service.get_cache_manager()
    }

    /// Generate global stats (delegates to FsService).
    pub fn generate_stats(&self) -> Vec<u8> {
        self.service.read_stats(StatsKind::Global)
    }

    /// Convert a domain `Attr` into a `fuser::FileAttr`, filling the fields the
    /// adapter owns: timestamps (from inode creation time) and uid/gid (process).
    fn to_fuse_attr(&self, attr: &Attr) -> fuser::FileAttr {
        let t = self.service.inode_mgr.creation_time;
        fuser::FileAttr {
            ino: attr.ino,
            size: attr.size,
            blocks: attr.size.div_ceil(512),
            atime: UNIX_EPOCH + t,
            mtime: UNIX_EPOCH + t,
            ctime: UNIX_EPOCH + t,
            crtime: UNIX_EPOCH + t,
            kind: kind_to_fuse(attr.kind),
            perm: attr.perm,
            nlink: attr.nlink,
            // SAFETY: libc::getuid() / libc::getgid() are always safe to call
            // in POSIX environments — they simply return the current process's
            // real user/group IDs and have no preconditions.
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
            rdev: 0,
            blksize: 512,
            flags: 0,
        }
    }
}

fn kind_to_fuse(kind: FileKind) -> fuser::FileType {
    match kind {
        FileKind::Directory => fuser::FileType::Directory,
        FileKind::RegularFile => fuser::FileType::RegularFile,
    }
}

// NOTE: fuser 0.16 requires `&mut self` on all Filesystem trait methods.
// Upgrading to a fuser version that accepts `&self` would enable true
// multi-threaded FUSE dispatch without serializing on a global lock.

impl Filesystem for TorrentFs {
    fn init(&mut self, _req: &Request<'_>, config: &mut KernelConfig) -> Result<(), c_int> {
        for (name, capability) in [
            ("FUSE_CAP_ASYNC_READ", fuser::consts::FUSE_ASYNC_READ),
            (
                "FUSE_CAP_ATOMIC_O_TRUNC",
                fuser::consts::FUSE_ATOMIC_O_TRUNC,
            ),
        ] {
            if let Err(e) = config.add_capabilities(capability) {
                tracing::warn!("Failed to set {}: {:?}", name, e);
            } else {
                tracing::info!("{} enabled", name);
            }
        }
        Ok(())
    }

    fn lookup(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match self.service.lookup(parent, &name.to_string_lossy()) {
            Ok(Some(entry)) => reply.entry(&TTL, &self.to_fuse_attr(&entry.attr), 0),
            Ok(None) => reply.error(FsError::NotFound.into()),
            Err(e) => reply.error(e.into()),
        }
    }

    fn getattr(&mut self, _req: &Request, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        match self.service.getattr(ino) {
            Ok(attr) => reply.attr(&TTL, &self.to_fuse_attr(&attr)),
            Err(e) => reply.error(e.into()),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        match self.service.readdir(ino, offset) {
            Ok(entries) => {
                for entry in entries {
                    if reply.add(
                        entry.ino,
                        entry.offset,
                        kind_to_fuse(entry.kind),
                        &entry.name,
                    ) {
                        break;
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(e.into()),
        }
    }

    fn open(&mut self, _req: &Request, ino: u64, flags: i32, reply: ReplyOpen) {
        // The kernel strips `O_CREAT` from `FUSE_OPEN` (measured: a `cp`
        // retry reaches this adapter as 0x8201 — `O_WRONLY|O_TRUNC`, no
        // `O_CREAT`), so `O_TRUNC` is the only truncation signal a retry
        // leaves here. The rebuilt inode stays out of the namespace until a
        // close finds valid content, so a truncating open alone revives
        // nothing.
        let mode = if flags & libc::O_TRUNC != 0 {
            OpenMode::Truncate
        } else {
            OpenMode::Plain
        };
        match self.service.open_file(ino, mode) {
            Ok(OpenOutcome { fh, direct_io }) => {
                // data/ torrent files set direct_io so the kernel
                // bypasses its page cache; otherwise `filemap_read_folio`
                // converts any failed read into EIO, masking the daemon's
                // real errno (e.g. ENODATA for "no seeder").
                let flags = if direct_io { FOPEN_DIRECT_IO } else { 0 };
                reply.opened(fh, flags);
            }
            Err(e) => reply.error(e.into()),
        }
    }

    fn flush(&mut self, _req: &Request, ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        // M-1 / C-2.4.2: only the handle that owns the inode's active write
        // round may validate its buffer (and have the rejection reported to
        // its caller). A replaced handle's flush has nothing to report.
        match self.service.flush_owned(ino, fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e.into()),
        }
    }

    fn release(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let result = self.service.release(fh);
        // An empty/invalid overwrite removes the source row; its in-flight
        // reads must settle with EIO (C-4.5.3).
        self.drain_cancelled_reads();
        match result {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e.into()),
        }
    }

    fn read(
        &mut self,
        _req: &Request,
        ino: u64,
        _fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        match self.service.read(ino, offset, size) {
            Ok(ReadOutcome::Ready(data)) => reply.data(&data),
            Ok(ReadOutcome::Pending {
                info,
                file_index,
                offset,
                size,
                info_hash,
                torrent_id,
                file_id,
            }) => {
                // Register under the content id of the identity this inode was
                // read through: the same immutable snapshot that produced the
                // bytes, so the token can never describe different content.
                let Some(content_id) = self
                    .service
                    .read_identity(ino)
                    .map(|identity| identity.content_id)
                else {
                    reply
                        .error(FsError::Io("pending read identity unavailable".to_string()).into());
                    return;
                };
                // the deadline must cover the engine's worst-case
                // read budget (state wait + recheck wait + peer-discovery wait
                // + piece wait), not just `read_timeout_secs`.  The old
                // `read_timeout + 5` (35s default) expired tickets before the
                // engine's own ~39s slow-path budget elapsed, so a
                // slow-but-present seeder that would have served the piece got
                // a premature ENODATA.
                let budget_secs = self
                    .service
                    .download_service
                    .as_ref()
                    .map(|ds| ds.read_wait_budget_secs())
                    .unwrap_or(self.read_timeout_secs);
                let deadline = crate::domain::time::deadline_after(Duration::from_secs(
                    fuse_read_deadline_secs(budget_secs),
                ));

                // Coalesce concurrent readers of the same range onto one engine
                // download; `insert` blocks the FUSE dispatch thread while the
                // table is full (backpressure: never error, never truncate).
                // Bump the pending-reads counter *before* `insert` so the waiter
                // is counted before any resolver (worker, deadline checker,
                // `cancel_by_torrent_id`) can see it — the old order let a
                // resolver `dec` first, permanently inflating the gauge (TOCTOU).
                self.service.metrics.pending_reads_inc();
                let key = RangeKey {
                    info_hash: info_hash.clone(),
                    file_index,
                    offset,
                    size,
                };
                // Content identity, waiter registration and the replacement
                // publish are related atomically here: insert first, then
                // reject the waiter if the source row already points at a
                // different content id than the one its bytes came from.
                let outcome = match register_content_validated(
                    &self.pending_table,
                    reply,
                    torrent_id,
                    content_id,
                    deadline,
                    key,
                    || self.service.content_version(torrent_id),
                ) {
                    ContentRegistration::Live(outcome) => outcome,
                    ContentRegistration::Stale { cancelled } => {
                        self.service.metrics.pending_reads_dec_n(cancelled);
                        return;
                    }
                };

                match outcome {
                    InsertOutcome::Joined => {
                        debug!(
                            "Deferred read coalesced onto existing download \
                             (info_hash={}, torrent_id={})",
                            info_hash, torrent_id
                        );
                    }
                    InsertOutcome::Leader(id) => {
                        debug!(
                            "Deferred read queued (ticket={}, info_hash={}, torrent_id={})",
                            id, info_hash, torrent_id
                        );
                        // Dispatch the read to the bounded worker pool and reply
                        // asynchronously.
                        match self.service.download_service.clone() {
                            Some(ds) => {
                                let metrics = self.service.metrics.clone();
                                let pt = self.pending_table.clone();
                                let cache = self.service.torrent_data_cache.clone();
                                let l1_info = info.clone();
                                let job = Box::new(move || {
                                    match ds
                                        .read_file_range_blocking(info, file_index, offset, size)
                                    {
                                        Ok(data) => {
                                            if data.is_empty() && size > 0 {
                                                warn!(
                                                    "Deferred read returned 0 bytes \
                                                     for non-zero size (ticket={}, \
                                                     size={}); resolving as ENODATA",
                                                    id, size
                                                );
                                            }
                                            debug!(
                                                "Read {} bytes from torrent file \
                                                 (ticket={}, offset={})",
                                                data.len(),
                                                id,
                                                offset
                                            );
                                            // `resolve_or_enodata_with` guards
                                            // against `Ok(empty)` for a non-zero
                                            // `size`, backfills L1 once before
                                            // fanning out, and resolves every
                                            // coalesced waiter with the shared
                                            // result (C-4.1.8).
                                            let n =
                                                pt.resolve_or_enodata_with(id, &data, size, || {
                                                    fs_service::insert_l1_range(
                                                        &cache,
                                                        file_id,
                                                        offset,
                                                        &data,
                                                        &l1_info,
                                                        file_index,
                                                    );
                                                });
                                            metrics.pending_reads_dec_n(n);
                                        }
                                        Err(e) => {
                                            warn!(
                                                "Failed to read torrent file data (async): {:?}",
                                                e
                                            );
                                            let n = pt.resolve_error(id, FsError::from(e).into());
                                            metrics.pending_reads_dec_n(n);
                                        }
                                    }
                                });
                                // `submit` blocks while the queue is full
                                // (backpressure); it only returns `Err` when
                                // the pool is shutting down.
                                if let Err(_job) = self.worker_pool.submit(job) {
                                    warn!("Download worker pool shutting down, dropping read");
                                    let n = self.pending_table.resolve_error(id, libc::EIO);
                                    self.service.metrics.pending_reads_dec_n(n);
                                }
                            }
                            None => {
                                let n = self.pending_table.resolve_error(
                                    id,
                                    FsError::Internal("download manager not available".to_string())
                                        .into(),
                                );
                                self.service.metrics.pending_reads_dec_n(n);
                            }
                        }
                    }
                }
            }
            Err(e) => reply.error(e.into()),
        }
    }

    fn opendir(&mut self, _req: &Request, ino: u64, _flags: i32, reply: ReplyOpen) {
        match self.service.opendir(ino) {
            Ok(()) => reply.opened(0, 0),
            Err(e) => reply.error(e.into()),
        }
    }

    fn releasedir(&mut self, _req: &Request, _ino: u64, _fh: u64, _flags: i32, reply: ReplyEmpty) {
        reply.ok();
    }

    fn mknod(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        match self.service.mknod(parent, &name.to_string_lossy()) {
            Ok(entry) => reply.entry(&TTL, &self.to_fuse_attr(&entry.attr), 0),
            Err(e) => reply.error(e.into()),
        }
    }

    fn create(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        match self.service.create(parent, &name.to_string_lossy()) {
            Ok(created) => reply.created(&TTL, &self.to_fuse_attr(&created.attr), 0, created.fh, 0),
            Err(e) => reply.error(e.into()),
        }
    }

    fn write(
        &mut self,
        _req: &Request,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        match self.service.write(ino, fh, offset, data) {
            Ok(n) => reply.written(n),
            Err(e) => reply.error(e.into()),
        }
    }

    fn mkdir(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        match self.service.mkdir(parent, &name.to_string_lossy()) {
            Ok(attr) => reply.entry(&TTL, &self.to_fuse_attr(&attr), 0),
            Err(e) => reply.error(e.into()),
        }
    }

    fn unlink(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let result = self.service.unlink(parent, &name.to_string_lossy());
        self.drain_cancelled_reads();
        match result {
            Ok(_) => reply.ok(),
            Err(e) => reply.error(e.into()),
        }
    }
    fn setattr(
        &mut self,
        _req: &Request,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<fuser::TimeOrNow>,
        mtime: Option<fuser::TimeOrNow>,
        ctime: Option<std::time::SystemTime>,
        fh: Option<u64>,
        crtime: Option<std::time::SystemTime>,
        chgtime: Option<std::time::SystemTime>,
        bkuptime: Option<std::time::SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        // chmod on a virtual/read-only namespace must not silently succeed —
        // `FsService::setattr` returns EROFS for `data/`, EPERM for `metadata/`,
        // `.stats`, and root. A *pure truncate* (the `O_TRUNC` `cp` overwrite
        // path) is a legitimate write, so it must reach the service with
        // `size = Some(n)` rather than the blanket EPERM; a request that also
        // carries a mode/uid/gid/timestamp change stays an attribute change
        // (truncate = None) and returns EPERM.
        let attr_change = mode.is_some()
            || uid.is_some()
            || gid.is_some()
            || atime.is_some()
            || mtime.is_some()
            || ctime.is_some()
            || crtime.is_some()
            || chgtime.is_some()
            || bkuptime.is_some();
        let truncate = if attr_change { None } else { size };
        // M-1: a truncate that arrived through an open handle belongs to that
        // handle's write round; a path truncate (`fh` is `None`) settles
        // nothing by itself.
        let result = match (truncate, fh) {
            (Some(size), Some(fh)) => self.service.setattr_in_handle(ino, fh, Some(size)),
            _ => self.service.setattr(ino, truncate),
        };
        match result {
            Ok(attr) => reply.attr(&TTL, &self.to_fuse_attr(&attr)),
            Err(e) => reply.error(e.into()),
        }
    }

    fn rename(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        let result = self.service.rename(
            parent,
            &name.to_string_lossy(),
            newparent,
            &newname.to_string_lossy(),
        );
        // An overwriting rename removes the destination source row.
        self.drain_cancelled_reads();
        match result {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e.into()),
        }
    }

    fn rmdir(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let result = self.service.rmdir(parent, &name.to_string_lossy());
        // Removing a metadata directory removes every source row under it.
        self.drain_cancelled_reads();
        match result {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e.into()),
        }
    }

    fn symlink(
        &mut self,
        _req: &Request,
        parent: u64,
        _link_name: &OsStr,
        _target: &std::path::Path,
        reply: ReplyEntry,
    ) {
        // `symlink` is unsupported.  `data/` must return `EROFS`
        // (matching chmod/write), every other namespace `EPERM` — the fuser
        // default returns `EPERM` for all parents, which never reached the
        // read-only-namespace guard.
        reply.error(self.service.symlink(parent).into());
    }
}
#[cfg(test)]
mod pending_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
    /// Counts how many times the reply is resolved (with data or error).  This
    /// is the test double for `fuser::ReplyData` and verifies the "consumed
    /// exactly once" invariant.
    #[derive(Debug)]
    struct MockReply {
        resolves: Arc<AtomicUsize>,
        /// Last errno passed to `resolve_error` (0 if the reply was resolved
        /// with data, or never resolved).
        last_errno: Arc<AtomicI32>,
        /// Whether `resolve_data` was called with a non-empty slice.
        got_data: Arc<AtomicBool>,
    }

    impl MockReply {
        /// Create a reply that tracks resolution count only (legacy tests).
        fn tracking(resolves: Arc<AtomicUsize>) -> Self {
            Self {
                resolves,
                last_errno: Arc::new(AtomicI32::new(0)),
                got_data: Arc::new(AtomicBool::new(false)),
            }
        }

        /// Create a reply with full tracking: resolution count, last errno,
        /// and whether non-empty data was delivered.
        fn tracked() -> (Self, Arc<AtomicUsize>, Arc<AtomicI32>, Arc<AtomicBool>) {
            let resolves = Arc::new(AtomicUsize::new(0));
            let last_errno = Arc::new(AtomicI32::new(0));
            let got_data = Arc::new(AtomicBool::new(false));
            (
                Self {
                    resolves: Arc::clone(&resolves),
                    last_errno: Arc::clone(&last_errno),
                    got_data: Arc::clone(&got_data),
                },
                resolves,
                last_errno,
                got_data,
            )
        }
    }

    impl PendingReply for MockReply {
        fn resolve_data(self, data: &[u8]) {
            if !data.is_empty() {
                self.got_data.store(true, Ordering::Relaxed);
            }
            self.resolves.fetch_add(1, Ordering::Relaxed);
        }
        fn resolve_error(self, errno: libc::c_int) {
            self.last_errno.store(errno, Ordering::Relaxed);
            self.resolves.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn deadline_in(d: std::time::Duration) -> Instant {
        Instant::now() + d
    }

    /// A distinct range key per `salt`, so tests that exercise separate
    /// tickets don't accidentally coalesce.
    fn key(salt: u32) -> RangeKey {
        RangeKey {
            info_hash: format!("ih{salt}"),
            file_index: 0,
            offset: salt as u64,
            size: 1,
        }
    }

    /// Extract the ticket id from a `Leader` outcome, panicking on `Joined`.
    fn leader(outcome: InsertOutcome) -> u64 {
        match outcome {
            InsertOutcome::Leader(id) => id,
            InsertOutcome::Joined => panic!("expected a Leader outcome"),
        }
    }

    #[test]
    fn insert_blocks_when_full_and_resumes_after_slot_frees() {
        let table = Arc::new(PendingTable::<MockReply>::new());
        let resolves = Arc::new(AtomicUsize::new(0));

        for i in 0..MAX_PENDING {
            let outcome = table.insert(
                MockReply::tracking(resolves.clone()),
                i as i64,
                deadline_in(std::time::Duration::from_secs(60)),
                key(i as u32),
            );
            assert_eq!(leader(outcome), i as u64, "insert {i} should succeed");
        }

        // The (MAX_PENDING + 1)-th insert blocks instead of failing: it waits
        // for a free slot (backpressure, no error).
        let table_clone = Arc::clone(&table);
        let resolves_clone = Arc::clone(&resolves);
        let blocker = std::thread::spawn(move || {
            table_clone.insert(
                MockReply::tracking(resolves_clone),
                MAX_PENDING as i64,
                deadline_in(std::time::Duration::from_secs(60)),
                key(MAX_PENDING as u32),
            )
        });

        // Let the blocker reach the condvar wait, then free one slot.
        std::thread::sleep(std::time::Duration::from_millis(100));
        table.resolve(0, b"ok");

        let outcome = blocker.join().unwrap();
        assert_eq!(leader(outcome), MAX_PENDING as u64);
        // Only the resolved group (id 0) was consumed.
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn cancel_by_torrent_id_resolves_only_matching_tickets() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let resolves = Arc::new(AtomicUsize::new(0));
        let a1 = leader(table.insert(
            MockReply::tracking(resolves.clone()),
            1,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        let a2 = leader(table.insert(
            MockReply::tracking(resolves.clone()),
            1,
            deadline_in(std::time::Duration::from_secs(60)),
            key(1),
        ));
        let b1 = leader(table.insert(
            MockReply::tracking(resolves.clone()),
            2,
            deadline_in(std::time::Duration::from_secs(60)),
            key(2),
        ));

        let cancelled = table.cancel_by_torrent_id(1);
        assert_eq!(cancelled, 2);
        assert_eq!(resolves.load(Ordering::Relaxed), 2);

        // The remaining group (torrent_id=2) resolves exactly once.
        table.resolve(b1, b"ok");
        assert_eq!(resolves.load(Ordering::Relaxed), 3);

        // Cancelled tickets are gone: resolving them again is a no-op.
        table.resolve(a1, b"dup");
        table.resolve(a2, b"dup");
        assert_eq!(resolves.load(Ordering::Relaxed), 3);
    }

    /// an expired (piece-wait-elapsed) deferred read resolves with
    /// ENODATA, not EIO, so `dd`/`cat` see "no data available" instead of
    /// "input/output error" when the swarm has no seeder.
    #[test]
    fn expire_resolves_overdue_tickets_with_enodata() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (reply, resolves, last_errno, _got_data) = MockReply::tracked();

        let overdue = leader(table.insert(
            reply,
            7,
            deadline_in(std::time::Duration::from_secs(0)),
            key(0),
        ));
        let future = leader(table.insert(
            MockReply::tracking(resolves.clone()),
            7,
            deadline_in(std::time::Duration::from_secs(60)),
            key(1),
        ));

        let expired = table.expire();
        assert_eq!(expired, 1);
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
        assert_eq!(
            last_errno.load(Ordering::Relaxed),
            libc::ENODATA,
            "expired deferred read must resolve as ENODATA"
        );

        // The future entry is unaffected.
        table.resolve(future, b"ok");
        assert_eq!(resolves.load(Ordering::Relaxed), 2);

        // The overdue entry is gone.
        table.resolve(overdue, b"dup");
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
    }

    /// when a deferred read's worker returns `Ok(empty)` for a
    /// non-zero-size request, `resolve_or_enodata` must resolve the reply
    /// with `ENODATA` — not 0 bytes (which the kernel interprets as EOF
    /// and `dd` exits 0).  This tests the production method directly.
    #[test]
    fn empty_data_for_nonzero_size_resolves_as_enodata() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (reply, _resolves, last_errno, got_data) = MockReply::tracked();

        let id = leader(table.insert(
            reply,
            42,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));

        // Worker got Ok(empty) for size=4096 → resolve_or_enodata must
        // translate to ENODATA.
        table.resolve_or_enodata_with(id, &[], 4096, || {});

        assert_eq!(
            last_errno.load(Ordering::Relaxed),
            libc::ENODATA,
            "empty data for non-zero size must resolve as ENODATA"
        );
        assert!(
            !got_data.load(Ordering::Relaxed),
            "no data should have been delivered"
        );
    }

    /// empty data for a zero-size read is a legitimate EOF —
    /// `resolve_or_enodata` must pass it through as data, not ENODATA.
    #[test]
    fn empty_data_for_zero_size_resolves_as_data() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (reply, _resolves, last_errno, got_data) = MockReply::tracked();

        let id = leader(table.insert(
            reply,
            42,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));

        table.resolve_or_enodata_with(id, &[], 0, || {});

        assert_eq!(
            last_errno.load(Ordering::Relaxed),
            0,
            "zero-size read should not produce an error"
        );
        assert!(
            !got_data.load(Ordering::Relaxed),
            "empty data should not set got_data"
        );
    }

    /// non-empty data is always resolved as data, regardless of
    /// `size`.
    #[test]
    fn nonempty_data_resolves_as_data() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (reply, _resolves, _last_errno, got_data) = MockReply::tracked();

        let id = leader(table.insert(
            reply,
            42,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));

        table.resolve_or_enodata_with(id, b"payload", 7, || {});

        assert!(
            got_data.load(Ordering::Relaxed),
            "non-empty data must be delivered"
        );
    }

    /// A deferred success backfills L1 once for the whole coalesced group,
    /// after removing the group and before answering any waiter (C-4.1.8).
    #[test]
    fn settlement_backfills_once_before_replying_to_coalesced_waiters() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, _errno, got_data) = MockReply::tracked();
        let (r1, resolves1, _errno1, got_data1) = MockReply::tracked();

        let id = leader(table.insert(
            r0,
            9,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        match table.insert(
            r1,
            9,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }

        let backfill_calls = Arc::new(AtomicUsize::new(0));
        let resolves_seen_by_backfill = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&backfill_calls);
        let seen = Arc::clone(&resolves_seen_by_backfill);
        let resolves_for_backfill = Arc::clone(&resolves);
        let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
            calls.fetch_add(1, Ordering::Relaxed);
            seen.store(
                resolves_for_backfill.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
        });

        assert_eq!(n, 2);
        assert_eq!(
            backfill_calls.load(Ordering::Relaxed),
            1,
            "one coalesced settlement must backfill L1 at most once"
        );
        assert_eq!(
            resolves_seen_by_backfill.load(Ordering::Relaxed),
            0,
            "backfill must happen before the first waiter is answered"
        );
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
        assert_eq!(resolves1.load(Ordering::Relaxed), 1);
        assert!(got_data.load(Ordering::Relaxed));
        assert!(got_data1.load(Ordering::Relaxed));
    }

    /// A group whose waiters all expired or were cancelled before the worker
    /// returned must not backfill L1: no reply delivers those bytes.
    #[test]
    fn settlement_of_empty_group_does_not_backfill() {
        for mode in ["expired", "cancelled"] {
            let table: PendingTable<MockReply> = PendingTable::new();
            let (r0, resolves, _errno, _got_data) = MockReply::tracked();
            let deadline = if mode == "expired" {
                deadline_in(std::time::Duration::from_secs(0))
            } else {
                deadline_in(std::time::Duration::from_secs(60))
            };
            let id = leader(table.insert(r0, 7, deadline, key(0)));
            if mode == "expired" {
                assert_eq!(table.expire(), 1);
            } else {
                assert_eq!(table.cancel_by_torrent_id(7), 1);
            }
            let resolves_before = resolves.load(Ordering::Relaxed);

            let backfill_calls = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&backfill_calls);
            let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
                calls.fetch_add(1, Ordering::Relaxed);
            });

            assert_eq!(n, 0, "mode={mode}: no live waiter remains");
            assert_eq!(
                backfill_calls.load(Ordering::Relaxed),
                0,
                "mode={mode}: a settlement that answers nobody must not backfill L1"
            );
            assert_eq!(resolves.load(Ordering::Relaxed), resolves_before);
        }
    }

    /// A coalesced group can lose one waiter to expiry or cancellation while
    /// another waiter is still live. The live waiter's non-empty success must
    /// still backfill L1 exactly once and before it is answered; the settled
    /// waiter must keep its error and receive no data (C-4.1.8).
    #[test]
    fn settlement_with_a_mixed_waiter_group_backfills_once_for_the_live_waiter() {
        for mode in ["expired", "cancelled"] {
            let table: PendingTable<MockReply> = PendingTable::new();
            let (r0, resolves0, errno0, got_data0) = MockReply::tracked();
            let (r1, resolves1, errno1, got_data1) = MockReply::tracked();
            let short_deadline = if mode == "expired" {
                deadline_in(std::time::Duration::from_secs(0))
            } else {
                deadline_in(std::time::Duration::from_secs(60))
            };
            let id = leader(table.insert(r0, 7, short_deadline, key(0)));
            match table.insert(
                r1,
                9,
                deadline_in(std::time::Duration::from_secs(60)),
                key(0),
            ) {
                InsertOutcome::Joined => {}
                InsertOutcome::Leader(_) => panic!("mode={mode}: same-range insert must coalesce"),
            }
            if mode == "expired" {
                assert_eq!(table.expire(), 1, "mode={mode}: only the overdue waiter expires");
            } else {
                assert_eq!(
                    table.cancel_by_torrent_id(7),
                    1,
                    "mode={mode}: only the cancelled torrent's waiter is removed"
                );
            }
            assert_eq!(
                resolves1.load(Ordering::Relaxed),
                0,
                "mode={mode}: the live waiter must still be pending"
            );

            let backfill_calls = Arc::new(AtomicUsize::new(0));
            let live_resolves_seen_by_backfill = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&backfill_calls);
            let seen = Arc::clone(&live_resolves_seen_by_backfill);
            let live_resolves = Arc::clone(&resolves1);
            let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
                calls.fetch_add(1, Ordering::Relaxed);
                seen.store(live_resolves.load(Ordering::Relaxed), Ordering::Relaxed);
            });

            assert_eq!(n, 1, "mode={mode}: only the live waiter is answered with data");
            assert_eq!(
                backfill_calls.load(Ordering::Relaxed),
                1,
                "mode={mode}: a mixed settlement must backfill L1 exactly once"
            );
            assert_eq!(
                live_resolves_seen_by_backfill.load(Ordering::Relaxed),
                0,
                "mode={mode}: backfill must happen before the live waiter is answered"
            );
            let expected_errno = if mode == "expired" {
                libc::ENODATA
            } else {
                libc::EIO
            };
            assert_eq!(errno0.load(Ordering::Relaxed), expected_errno);
            assert!(!got_data0.load(Ordering::Relaxed));
            assert_eq!(resolves0.load(Ordering::Relaxed), 1);
            assert!(got_data1.load(Ordering::Relaxed));
            assert_eq!(errno1.load(Ordering::Relaxed), 0);
            assert_eq!(resolves1.load(Ordering::Relaxed), 1);

            let mut repeat_backfill = 0;
            let n_again = table.resolve_or_enodata_with(id, b"payload", 7, || {
                repeat_backfill += 1;
            });
            assert_eq!(n_again, 0, "mode={mode}: the group is gone after settlement");
            assert_eq!(repeat_backfill, 0);
            assert_eq!(backfill_calls.load(Ordering::Relaxed), 1);
        }
    }

    /// Empty results resolve as ENODATA for a non-zero size and must not
    /// backfill L1 (C-4.1.8).
    #[test]
    fn empty_settlement_does_not_backfill() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, _resolves, last_errno, got_data) = MockReply::tracked();
        let id = leader(table.insert(
            r0,
            7,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));

        let backfill_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&backfill_calls);
        table.resolve_or_enodata_with(id, &[], 4096, move || {
            calls.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(
            backfill_calls.load(Ordering::Relaxed),
            0,
            "an empty result must not populate L1"
        );
        assert_eq!(last_errno.load(Ordering::Relaxed), libc::ENODATA);
        assert!(!got_data.load(Ordering::Relaxed));
    }

    /// concurrent readers of the same byte range coalesce onto one
    /// group sharing a single engine download; resolving the leader fans the
    /// data out to every waiter exactly once.
    #[test]
    fn coalesces_same_range_into_one_group_and_fans_out_data() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, last_errno, got_data) = MockReply::tracked();

        let id = leader(table.insert(
            r0,
            9,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        for _ in 0..2 {
            match table.insert(
                MockReply::tracking(resolves.clone()),
                9,
                deadline_in(std::time::Duration::from_secs(60)),
                key(0),
            ) {
                InsertOutcome::Joined => {}
                InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
            }
        }

        // Resolving the leader fans the data out to all three waiters.
        let resolved = table.resolve(id, b"shared");
        assert_eq!(resolved, 3);
        assert_eq!(resolves.load(Ordering::Relaxed), 3);
        assert_eq!(last_errno.load(Ordering::Relaxed), 0);
        assert!(got_data.load(Ordering::Relaxed));

        // The group is gone: a duplicate resolve is a no-op.
        assert_eq!(table.resolve(id, b"dup"), 0);
        assert_eq!(resolves.load(Ordering::Relaxed), 3);
    }

    /// a coalesced group resolves every waiter with the same errno
    /// when the shared download fails, not just the leader.
    #[test]
    fn coalesced_group_fans_out_error() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let resolves = Arc::new(AtomicUsize::new(0));
        let last_errno = Arc::new(AtomicI32::new(0));
        let got_data = Arc::new(AtomicBool::new(false));

        // Two waiters for the same range, tracking into the same counters.
        let r0 = MockReply {
            resolves: resolves.clone(),
            last_errno: last_errno.clone(),
            got_data: got_data.clone(),
        };
        let r1 = MockReply {
            resolves: resolves.clone(),
            last_errno: last_errno.clone(),
            got_data: got_data.clone(),
        };
        let id = leader(table.insert(
            r0,
            5,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        match table.insert(
            r1,
            5,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }

        let resolved = table.resolve_error(id, libc::EIO);
        assert_eq!(resolved, 2);
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
        assert_eq!(last_errno.load(Ordering::Relaxed), libc::EIO);
        assert!(!got_data.load(Ordering::Relaxed));
    }

    /// a coalesced group expires together — every waiter gets
    /// ENODATA, and `expire` reports the waiter count, not the group count.
    #[test]
    fn coalesced_group_expires_together() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, last_errno, _) = MockReply::tracked();
        let _ = table.insert(
            r0,
            5,
            deadline_in(std::time::Duration::from_secs(0)),
            key(0),
        );
        match table.insert(
            MockReply::tracking(resolves.clone()),
            5,
            deadline_in(std::time::Duration::from_secs(0)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }

        let expired = table.expire();
        assert_eq!(expired, 2);
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
        assert_eq!(last_errno.load(Ordering::Relaxed), libc::ENODATA);
    }

    /// cancellation is per waiter — cancelling one torrent in a
    /// coalesced group leaves the other torrent's waiter in flight.
    #[test]
    fn coalesced_group_cancels_only_matching_torrent() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, last_errno, _) = MockReply::tracked();
        let id = leader(table.insert(
            r0,
            1,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        match table.insert(
            MockReply::tracking(resolves.clone()),
            2,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }

        // Cancel torrent_id=1: only its waiter is resolved with EIO.
        let cancelled = table.cancel_by_torrent_id(1);
        assert_eq!(cancelled, 1);
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
        assert_eq!(last_errno.load(Ordering::Relaxed), libc::EIO);

        // The surviving waiter (torrent_id=2) still resolves with data.
        let resolved = table.resolve(id, b"ok");
        assert_eq!(resolved, 1);
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
    }

    /// A replacement publishes a new content id: waiters registered under the
    /// old one settle with `EIO`, while a read of the landed content survives
    /// a later cancel keyed on the same source row (C-4.5.3). The sink is the
    /// exact trait object the persist thread uses.
    #[test]
    fn cancel_reads_not_for_content_spares_waiters_of_landed_content() {
        let table = Arc::new(PendingTable::<MockReply>::new());
        let sink: Arc<dyn fs_service::ReadCancelSink> = table.clone();

        let (old_reply, old_resolves, old_errno, _) = MockReply::tracked();
        table.insert_content(
            old_reply,
            7,
            10,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        );
        let (new_reply, new_resolves, new_errno, new_got_data) = MockReply::tracked();
        let new_id = leader(table.insert_content(
            new_reply,
            7,
            20,
            deadline_in(std::time::Duration::from_secs(60)),
            key(1),
        ));

        // The persist thread settles old-content reads on the spot.
        assert_eq!(sink.cancel_reads_not_for_content(7, Some(20)), 1);
        assert_eq!(old_resolves.load(Ordering::Relaxed), 1);
        assert_eq!(old_errno.load(Ordering::Relaxed), libc::EIO);

        // A late cancel carrying the same source row id must not kill the
        // read registered after the replacement.
        assert_eq!(sink.cancel_reads_not_for_content(7, Some(20)), 0);
        assert_eq!(new_resolves.load(Ordering::Relaxed), 0);
        assert_eq!(table.resolve(new_id, b"landed content"), 1);
        assert_eq!(new_resolves.load(Ordering::Relaxed), 1);
        assert_eq!(new_errno.load(Ordering::Relaxed), 0);
        assert!(new_got_data.load(Ordering::Relaxed));
    }

    /// A replacement can publish entirely between the read resolving its
    /// content and registering its waiter, so the replacement's cancel sink
    /// never saw it. The post-insert content check must settle that stale
    /// waiter anyway — an old-content read must not escape under the new
    /// content id.
    #[test]
    fn stale_registration_is_settled_by_post_insert_content_check() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (reply, resolves, errno, got_data) = MockReply::tracked();

        let outcome = register_content_validated(
            &table,
            reply,
            7,
            10,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
            || Some(ContentVersion::Current(20)),
        );
        match outcome {
            ContentRegistration::Stale { cancelled } => assert_eq!(cancelled, 1),
            ContentRegistration::Live(_) => {
                panic!("a waiter of superseded content must not stay live")
            }
        }
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
        assert_eq!(errno.load(Ordering::Relaxed), libc::EIO);
        assert!(!got_data.load(Ordering::Relaxed));
    }

    /// When a stale waiter coalesces onto a group whose leader belongs to the
    /// landed content, only the stale waiter settles; the new-content read
    /// still resolves with data.
    #[test]
    fn stale_joiner_is_settled_without_killing_the_new_group() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (new_reply, new_resolves, new_errno, new_got_data) = MockReply::tracked();
        let id = leader(table.insert_content(
            new_reply,
            7,
            20,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));

        let (old_reply, old_resolves, old_errno, old_got_data) = MockReply::tracked();
        match register_content_validated(
            &table,
            old_reply,
            7,
            10,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
            || Some(ContentVersion::Current(20)),
        ) {
            ContentRegistration::Stale { cancelled } => assert_eq!(cancelled, 1),
            ContentRegistration::Live(_) => panic!("stale joiner must not survive"),
        }
        assert_eq!(old_resolves.load(Ordering::Relaxed), 1);
        assert_eq!(old_errno.load(Ordering::Relaxed), libc::EIO);
        assert!(!old_got_data.load(Ordering::Relaxed));

        assert_eq!(table.resolve(id, b"landed content"), 1);
        assert_eq!(new_resolves.load(Ordering::Relaxed), 1);
        assert_eq!(new_errno.load(Ordering::Relaxed), 0);
        assert!(new_got_data.load(Ordering::Relaxed));
    }

    /// after a group is resolved (removing its `by_range`
    /// entry), re-inserting the same range key must create a fresh group, not
    /// hit a stale coalescing index entry.
    #[test]
    fn reinsert_same_range_after_resolve_creates_new_group() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, _, _) = MockReply::tracked();

        let id0 = leader(table.insert(
            r0,
            3,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ));
        assert_eq!(table.resolve(id0, b"first"), 1);

        // Same range after resolution → a new group, not a stale Joined.
        match table.insert(
            MockReply::tracking(resolves.clone()),
            3,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Leader(id1) => {
                assert_ne!(id1, id0, "reinsert must mint a fresh group id");
                assert_eq!(table.resolve(id1, b"second"), 1);
            }
            InsertOutcome::Joined => panic!("reinsert must create a new group, not coalesce"),
        }
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
    }

    /// a waiter that joins after the leader's deadline keeps
    /// its own later deadline — expiry removes only the overdue leader, not the
    /// still-fresh joiner.
    #[test]
    fn late_joiner_keeps_own_deadline() {
        let table: PendingTable<MockReply> = PendingTable::new();
        let resolves = Arc::new(AtomicUsize::new(0));
        let last_errno0 = Arc::new(AtomicI32::new(0));
        let got_data0 = Arc::new(AtomicBool::new(false));
        let last_errno1 = Arc::new(AtomicI32::new(0));
        let got_data1 = Arc::new(AtomicBool::new(false));

        let r0 = MockReply {
            resolves: resolves.clone(),
            last_errno: last_errno0.clone(),
            got_data: got_data0.clone(),
        };
        let r1 = MockReply {
            resolves: resolves.clone(),
            last_errno: last_errno1.clone(),
            got_data: got_data1.clone(),
        };

        // Leader is already overdue; joiner is still fresh.
        let id = leader(table.insert(
            r0,
            5,
            deadline_in(std::time::Duration::from_secs(0)),
            key(0),
        ));
        match table.insert(
            r1,
            5,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }

        // Expiry removes only the overdue leader; the fresh joiner survives.
        let expired = table.expire();
        assert_eq!(expired, 1);
        assert_eq!(resolves.load(Ordering::Relaxed), 1);
        assert_eq!(last_errno0.load(Ordering::Relaxed), libc::ENODATA);

        // The surviving joiner still resolves with data via the shared worker.
        let resolved = table.resolve(id, b"ok");
        assert_eq!(resolved, 1);
        assert_eq!(resolves.load(Ordering::Relaxed), 2);
        assert_eq!(last_errno1.load(Ordering::Relaxed), 0);
        assert!(got_data1.load(Ordering::Relaxed));
    }
}
