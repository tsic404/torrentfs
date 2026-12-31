//! `DownloadEngine` — single-owner-thread actor for the download subsystem.
//! The engine thread exclusively owns the libtorrent `Session`, all
//! `TorrentHandle`s, [`PieceStore`] (data plane) and [`PieceScheduler`]
//! (control plane). Callers send [`Command`]s over `mpsc` and receive on a
//! `sync_channel`, so raw libtorrent pointers never cross a thread boundary
//! (hence the dropped `unsafe impl Send`). Non-blocking `.stats` reads use a
//! shared [`DownloadSnapshot`], republished each tick only while a `.stats`
//! reader is looking (see [`READER_DEMAND_TTL`]) and refreshed immediately by
//! mutating commands; an unread daemon does no periodic FFI work.  This
//! replaces the old big-lock `try_lock`.
//!
//! A read that has to wait on the swarm never blocks the engine thread: it is
//! parked on [`EngineState::pending_reads`] and advanced one step per loop
//! iteration, so its peer/piece-wait window cannot serialize other commands.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::error::{TorrentError, TorrentResult};
use crate::infrastructure::alert::{AlertConsumer, SharedSessionStats};
use crate::infrastructure::cache::CacheManager;
use crate::infrastructure::config::TorrentfsConfig;
use crate::infrastructure::metadata::{TorrentInfo, TrackerEntry};
use crate::infrastructure::metrics::Metrics;
use tracing::{info, warn};

use super::piece_scheduler::{PiecePriorityConfig, PieceScheduler, PieceStatus, ReadId};
use super::piece_store::{CachedRangeRead, PieceStore};
use super::session::{Session, TorrentHandle};
use super::types::{SessionStats, TorrentState, TorrentStatus};

/// A command sent to the download engine actor.
pub enum Command {
    /// Ensure a lightweight handle exists for a torrent (no download).
    EnsureHandle {
        info: Arc<TorrentInfo>,
        reply: SyncSender<TorrentResult<()>>,
    },
    /// Fire-and-forget variant of [`Command::EnsureHandle`]: the engine
    /// creates the handle eventually but the sender does not wait for it.
    /// Used by the FUSE write path (torrent release), which must never block
    /// the single-threaded FUSE dispatch loop on a busy download.
    EnsureHandleAsync { info: Arc<TorrentInfo> },
    /// Read a byte range from a file, driving the piece download if needed.
    /// Blocks the caller until the pieces are available; the engine thread
    /// itself stays free (the read parks on the pending-read queue).
    ReadFileRange {
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
        reply: SyncSender<TorrentResult<Vec<u8>>>,
    },
    /// Piece status for a torrent (used by `.stats`).
    GetPiecesStatus {
        info_hash: String,
        num_pieces: i32,
        reply: SyncSender<TorrentResult<Vec<PieceStatus>>>,
    },
    /// Remove a torrent handle from the engine session and clear its
    /// scheduler state.  Used by the unlink/remove path when the last DB
    /// reference to an info_hash is deleted, so the engine stops
    /// announcing/seeding a removed torrent.
    RemoveHandle { info_hash: String },
    /// Merge trackers from a duplicate-info_hash torrent into the existing
    /// handle. The engine checks the private flag:
    /// if either the existing or incoming torrent is private, the merge is
    /// skipped to prevent PT passkey leakage and peer cross-pollination.
    /// Fire-and-forget: the result is logged, not returned to the caller.
    MergeTrackers { info: Arc<TorrentInfo> },
    /// Query the current tracker list on a torrent handle (test
    /// support). Used by tests to verify PT isolation: private torrent
    /// trackers must not be merged into the existing handle.
    GetTrackers {
        info_hash: String,
        reply: SyncSender<TorrentResult<Vec<crate::TrackerEntry>>>,
    },
    /// Park a torrent's handle in libtorrent's paused state (regression
    /// carriers only).
    PauseTorrentForTest { info_hash: String },
    /// Clear a torrent handle's paused state without rebuilding it
    /// (regression carriers only).
    ResumeTorrentForTest { info_hash: String },
    /// Stop the engine thread.
    Shutdown,
}

/// Shared, non-blocking snapshot of the download subsystem state.
#[derive(Default)]
pub struct DownloadSnapshot {
    /// Per-info_hash torrent status.
    pub statuses: HashMap<String, TorrentStatus>,
    /// Per-info_hash `(piece_length, piece statuses)`.
    pub pieces: HashMap<String, (u64, Vec<PieceStatus>)>,
    /// Per-info_hash announce targets (`url` + `tier`) of the live handle,
    /// including trackers merged from a duplicate info_hash. Absent when the
    /// info_hash has no handle or its tracker list could not be read — an
    /// absent entry never means "no trackers".
    pub trackers: HashMap<String, Vec<TrackerEntry>>,
    /// Per-info_hash private flag. A torrent is "private" when
    /// its info dict has `private=1` (BEP-27). Private torrents are isolated
    /// from cross-site tracker merging to prevent passkey leakage and peer
    /// cross-pollination across PT swarms.
    pub private_torrents: HashMap<String, bool>,
    /// Per-info_hash seconds the swarm has been *continuously* empty (no peers
    /// and no seeds).  Absent for a swarm that currently has a peer/seed and
    /// for an info_hash whose status could not be read — so `None` never means
    /// "empty for zero seconds", it means "not observed empty".
    pub empty_swarm_secs: HashMap<String, u64>,
    /// Per-info_hash state of the reads parked in the engine for it, from the
    /// same `pending_reads` pass.  An absent info_hash means no read is parked
    /// (nobody is waiting), which `.stats` renders differently from a wait of
    /// zero seconds; both fields of an entry therefore always agree.
    pub waiting_reads: HashMap<String, WaitingReads>,
    /// Per-info_hash seconds a seeder has been connected with a zero download
    /// rate while a read waits — the sustained form of the `.stats` slow-swarm
    /// signal.  Absent for a torrent that is not in that state.
    pub slow_swarm_secs: HashMap<String, u64>,
}

/// Reads parked waiting for one torrent, aggregated for `.stats`.
///
/// A parked read is a read the engine is holding until data arrives, whichever
/// phase it is in (`WaitState`, `Recheck`, peer wait, piece wait) — so the
/// count and the age always describe the same set, and `.stats` can never
/// report a wait with zero readers beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitingReads {
    /// Whole seconds the oldest parked read has been waiting.  One continuous
    /// window per read: a phase switch does not restart it.
    pub oldest_secs: u64,
    /// Reads currently parked for this torrent.
    pub count: u32,
}

/// Handle to a running download engine.  Cheap to clone (`Send + Sync`).
pub struct DownloadEngine {
    tx: mpsc::Sender<Command>,
    stopping: Arc<AtomicBool>,
    join: Arc<Mutex<Option<JoinHandle<()>>>>,
    cache_manager: Arc<Mutex<CacheManager>>,
    shared_stats: SharedSessionStats,
    snapshot: Arc<Mutex<DownloadSnapshot>>,
    metrics: Arc<Metrics>,
    read_timeout_secs: u64,
    /// Configured peer-discovery wait; [`peer_discovery_window_secs`] applies
    /// the `read_timeout_secs` cap and the optional `peer_wait_cap_secs` on top
    /// of it.
    peer_discovery_wait_secs: u64,
    /// Optional hard ceiling on the peer-discovery window; `None` leaves the
    /// window to `read_timeout_secs` and `peer_discovery_wait_secs`.
    peer_wait_cap_secs: Option<u64>,
    /// Configured no-seeder piece-wait window, capped by `read_timeout_secs`
    /// like the other waits.
    no_seeder_read_timeout_secs: u64,
    /// Counter bumped by every `.stats` accessor; the engine thread opens a
    /// fresh [`READER_DEMAND_TTL`] window whenever it observes a change, which
    /// is what keeps the periodic snapshot publish and session-stats sample
    /// running while someone is looking at `.stats`.
    reader_demand: Arc<AtomicU64>,
}

/// State owned exclusively by the engine thread.
struct EngineState {
    session: Session,
    handles: HashMap<String, TorrentHandle>,
    /// Per-info_hash private flag. Populated at handle creation
    /// time from `TorrentInfo::is_private()`. Used to guard tracker merging:
    /// if either the existing or incoming torrent is private, the merge is
    /// skipped to prevent PT passkey leakage and peer cross-pollination.
    private_torrents: HashMap<String, bool>,
    store: PieceStore,
    read_timeout_secs: u64,
    /// Configured peer-discovery wait; [`peer_discovery_window_secs`] applies
    /// the `read_timeout_secs` cap and the optional `peer_wait_cap_secs` on top
    /// of it.
    peer_discovery_wait_secs: u64,
    /// Optional hard ceiling on the peer-discovery window; `None` leaves the
    /// window to `read_timeout_secs` and `peer_discovery_wait_secs`.
    peer_wait_cap_secs: Option<u64>,
    /// Configured no-seeder piece-wait window, capped by `read_timeout_secs`
    /// like the other waits.
    no_seeder_read_timeout_secs: u64,
    scheduler: PieceScheduler,
    cache_dir: String,
    metrics: Arc<Metrics>,
    snapshot: Arc<Mutex<DownloadSnapshot>>,
    stopping: Arc<AtomicBool>,
    alert_consumer: Option<AlertConsumer>,
    /// Piece-completion events forwarded by the alert consumer thread,
    /// drained by the engine loop and turned into piece registration.
    piece_finished_rx: mpsc::Receiver<(String, i32)>,
    /// Requests to re-derive piece marks from the have-bitmap after
    /// libtorrent dropped alerts; a dropped `piece_finished` would otherwise
    /// leave `.stats` reporting an on-disk piece as still wanted.
    resync_rx: mpsc::Receiver<()>,
    /// Reads parked while they wait on the swarm.  The engine loop polls them
    /// once per iteration instead of blocking the engine thread inside a read,
    /// so one sourceless read cannot serialize every other command behind its
    /// peer/piece-wait window.
    pending_reads: Vec<PendingRead>,
    /// Per-info_hash cold-start flight, shared by every read parked in the
    /// peer-discovery phase.  Concurrent cold reads of one torrent therefore
    /// run a single probe and share its outcome instead of each starting its
    /// own window and making its own "no seeder" decision.
    cold_flights: HashMap<String, ColdFlight>,
    /// Per-info_hash verdict of the last probe that found the swarm empty,
    /// inherited by the reads that follow it (see [`SourcelessSwarm`]).
    sourceless: HashMap<String, SourcelessSwarm>,
    /// Per-info_hash instant a read answered a publication failure.  The
    /// failure paused the torrent and its pause armed every peer's reconnect
    /// timer; the handle may look healthy again (resumed, no error) while the
    /// torrent cannot reach the seeder for a minute.  The next read must start
    /// from a fresh handle instead of probing a swarm it cannot reach.
    publish_failure_epoch: HashMap<String, Instant>,
    /// Per-info_hash instant the swarm last became empty (no peers, no seeds).
    /// Kept across ticks so the published age measures one continuous empty
    /// window instead of the time since the last snapshot.
    empty_swarm_since: HashMap<String, Instant>,
    /// Accessor counter shared with the engine handle (see
    /// [`DownloadEngine::mark_reader_demand`]).
    reader_demand: Arc<AtomicU64>,
    /// Counter value observed on the last iteration; a change opens a fresh
    /// reader-demand window.
    seen_reader_demand: u64,
    /// End of the current reader-demand window; `None` until the first
    /// `.stats` read.
    reader_demand_until: Option<Instant>,
    /// Per-info_hash instant a seeder was last connected with a zero download
    /// rate while a read waited.  Same continuous-window treatment as
    /// [`Self::empty_swarm_since`], so the `.stats` slow-swarm alert fires on a
    /// sustained stall rather than on the zero rate of a just-connected seeder.
    slow_swarm_since: HashMap<String, Instant>,
    /// Per-info_hash "already re-announced for this failure epoch" marks: the
    /// recovery after a publication failure announces once, not on every
    /// retry read, and a cleared failure record starts a new epoch.
    publish_failure_reannounced: HashSet<String>,
    /// Last `force_recheck` a publication-failure recovery issued, so a read
    /// that meets the same record keeps re-demanding the piece without
    /// re-hashing the torrent on every attempt.  A still-set libtorrent
    /// have-bit is what stops it from fetching the piece again (C-5.5.4).
    publish_failure_recheck_at: HashMap<String, Instant>,
    /// Last tracker announce made while recovering a publish failure, so the
    /// recovery re-probes the swarm on a bounded cadence instead of once or on
    /// every poll.
    publish_failure_reannounce_at: HashMap<String, Instant>,
    /// Last handle rebuild driven by a read while the failure record stands and
    /// the swarm has no peer.  The pause armed every peer's reconnect timer, so
    /// the same mount cannot fetch the piece again without a fresh handle
    /// (C-5.5.5); the throttle keeps one rebuild per window.
    publish_failure_rebuild_at: HashMap<String, Instant>,
    /// Rebuilds spent on this failure record.  Bounded, so a retrying read
    /// cannot keep replacing the handle before the fresh swarm connects.
    publish_failure_rebuild_count: HashMap<String, u32>,
}

/// Join the thread behind `join`, either unconditionally (`None`) or bounded by
/// `grace` (`Some`), and report whether it exited.
///
/// The handle lives behind a mutex because two shutdown paths may race (the
/// main thread's bounded stop and a `Drop` from whichever thread releases the
/// last `Arc`); taking it out under the same lock keeps exactly one joiner.
/// A bounded wait polls `JoinHandle::is_finished` and, at the deadline, takes
/// the handle without joining: the thread detaches, so neither a later
/// `shutdown()` nor `Drop` can block on it again.  Blocking is the one thing a
/// teardown must not do, so a poisoned lock also reports "no one to wait for".
fn join_thread_within(join: &Mutex<Option<JoinHandle<()>>>, grace: Option<Duration>) -> bool {
    let Some(grace) = grace else {
        if let Some(handle) = join.lock().ok().and_then(|mut g| g.take()) {
            let _ = handle.join();
        }
        return true;
    };
    let deadline = crate::domain::time::deadline_after(grace);
    loop {
        let finished = match join.lock() {
            Ok(guard) => match guard.as_ref() {
                None => return true,
                Some(handle) => handle.is_finished(),
            },
            Err(_) => return true,
        };
        if finished {
            if let Some(handle) = join.lock().ok().and_then(|mut g| g.take()) {
                let _ = handle.join();
            }
            return true;
        }
        if Instant::now() >= deadline {
            if let Ok(mut guard) = join.lock() {
                let _ = guard.take();
            }
            return false;
        }
        std::thread::sleep(ENGINE_SHUTDOWN_POLL_INTERVAL);
    }
}

impl DownloadEngine {
    pub fn new(cache_dir: &Path, config: &TorrentfsConfig) -> TorrentResult<Self> {
        Self::new_with_metrics(cache_dir, config, Arc::new(Metrics::new()))
    }

    pub fn new_with_metrics(
        cache_dir: &Path,
        config: &TorrentfsConfig,
        metrics: Arc<Metrics>,
    ) -> TorrentResult<Self> {
        let cache_dir_str = cache_dir.to_string_lossy().into_owned();
        let pieces_dir = cache_dir.join("pieces");
        std::fs::create_dir_all(&pieces_dir).map_err(|e| TorrentError::IoError(e.to_string()))?;

        // Send-safe shared state, created on the caller's thread.
        // Read cache_size from config, falling back to 1 GiB when unset or
        // non-positive (matches the historical default).
        let cache_size = config
            .cache
            .cache_size
            .map(|v| if v > 0 { v as u64 } else { 1024 * 1024 * 1024 })
            .unwrap_or(1024 * 1024 * 1024);
        let cache_manager = Arc::new(Mutex::new(CacheManager::new(cache_dir, cache_size)?));
        let store = PieceStore::new(cache_manager.clone());
        let scheduler = PieceScheduler::new(
            PiecePriorityConfig::from_toml(&config.piece_priority),
            cache_size,
        );

        let read_timeout_secs = config.timeouts.resolved_read_timeout_secs();
        let peer_discovery_wait_secs = config.timeouts.resolved_peer_discovery_wait_secs();
        let peer_wait_cap_secs = config.timeouts.resolved_peer_wait_cap_secs();
        let no_seeder_read_timeout_secs = config.timeouts.resolved_no_seeder_read_timeout_secs();

        let (tx, rx) = mpsc::channel::<Command>();
        let stopping = Arc::new(AtomicBool::new(false));
        let shared_stats = SharedSessionStats::new();
        let snapshot = Arc::new(Mutex::new(DownloadSnapshot::default()));
        let reader_demand = Arc::new(AtomicU64::new(0));

        // The libtorrent `Session` owns a raw pointer and is not `Send`, so it
        // must be created on the engine thread itself.  Everything else moved
        // into the closure is `Send`.
        let (init_tx, init_rx) = mpsc::sync_channel::<TorrentResult<()>>(1);
        let config = config.clone();

        // Clones moved into the engine thread; the originals remain for the
        // returned handle.
        let thread_snapshot = snapshot.clone();
        let thread_stopping = stopping.clone();
        let thread_metrics = metrics.clone();
        let thread_reader_demand = reader_demand.clone();

        let thread_shared_stats = shared_stats.clone();
        let handle = std::thread::Builder::new()
            // Named so a wedged engine is identifiable from outside the process
            // (`ps -L`, `/proc/<pid>/task/*/comm`): the stop path abandons this
            // thread at its bound, and a teardown diagnosis has to tell it apart
            // from the FUSE session and worker threads.
            .name(ENGINE_THREAD_NAME.to_string())
            .spawn(move || {
                let shared_stats = thread_shared_stats;
                let session = match Session::new_with_custom_storage(&config, &pieces_dir) {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                };
                // Spawn the dedicated alert consumer (design §4.2): it drains
                // libtorrent alerts event-driven via `set_alert_notify`, so the
                // engine loop no longer polls. `pop_alerts` is mutex-serialized
                // and thread-safe on the C++ side, so only the raw session
                // pointer crosses this thread boundary.
                // SAFETY: `session` outlives the consumer — `engine_loop` calls
                // `consumer.stop()` (unregistering the notify hook) before the
                // session is dropped.
                // Piece-completion events flow from the consumer thread back to
                // this engine loop over a dedicated channel; the engine drains
                // them and registers finished pieces (background/prefetch
                // downloads never go through a read's piece-wait loop).
                let (piece_finished_tx, piece_finished_rx) = mpsc::channel::<(String, i32)>();
                let (resync_tx, resync_rx) = mpsc::channel::<()>();
                let alert_consumer = unsafe {
                    AlertConsumer::spawn(
                        session.inner(),
                        shared_stats.clone(),
                        thread_metrics.clone(),
                        piece_finished_tx,
                        resync_tx,
                    )
                };
                let state = EngineState {
                    session,
                    handles: HashMap::new(),
                    private_torrents: HashMap::new(),
                    store,
                    scheduler,
                    cache_dir: cache_dir_str,
                    read_timeout_secs,
                    peer_discovery_wait_secs,
                    peer_wait_cap_secs,
                    no_seeder_read_timeout_secs,
                    metrics: thread_metrics,
                    snapshot: thread_snapshot,
                    stopping: thread_stopping,
                    alert_consumer: Some(alert_consumer),
                    piece_finished_rx,
                    resync_rx,
                    pending_reads: Vec::new(),
                    cold_flights: HashMap::new(),
                    sourceless: HashMap::new(),
                    publish_failure_epoch: HashMap::new(),
                    empty_swarm_since: HashMap::new(),
                    reader_demand: thread_reader_demand,
                    seen_reader_demand: 0,
                    reader_demand_until: None,
                    slow_swarm_since: HashMap::new(),
                    publish_failure_reannounced: HashSet::new(),
                    publish_failure_recheck_at: HashMap::new(),
                    publish_failure_reannounce_at: HashMap::new(),
                    publish_failure_rebuild_at: HashMap::new(),
                    publish_failure_rebuild_count: HashMap::new(),
                };
                let _ = init_tx.send(Ok(()));
                engine_loop(state, rx);
            })
            .map_err(|e| TorrentError::Unknown {
                code: -1,
                message: format!("Failed to spawn download engine thread: {}", e),
            })?;

        init_rx.recv().map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Download engine thread disconnected before init".to_string(),
        })??;

        Ok(DownloadEngine {
            tx,
            stopping,
            join: Arc::new(Mutex::new(Some(handle))),
            cache_manager,
            shared_stats: shared_stats.clone(),
            snapshot,
            metrics,
            read_timeout_secs,
            peer_discovery_wait_secs,
            peer_wait_cap_secs,
            no_seeder_read_timeout_secs,
            reader_demand,
        })
    }

    // ── Non-blocking snapshots (used by `.stats`) ────────────────────

    /// Shared cache handle (non-blocking `.stats` / on-disk checks).
    pub fn cache_manager(&self) -> Arc<Mutex<CacheManager>> {
        self.cache_manager.clone()
    }

    /// Cached session stats snapshot.
    pub fn snapshot_stats(&self) -> SessionStats {
        self.mark_reader_demand();
        self.shared_stats.snapshot()
    }

    /// Note that a `.stats` reader just consumed the shared snapshot.
    ///
    /// The engine publishes the snapshot and samples session stats only while
    /// a reader is looking (see [`READER_DEMAND_TTL`]); a counter rather than a
    /// flag so a read that lands while the engine is publishing still opens a
    /// fresh window instead of being swallowed by the publish in flight.
    fn mark_reader_demand(&self) {
        self.reader_demand.fetch_add(1, Ordering::Relaxed);
    }

    /// Non-blocking torrent status from the last engine snapshot.
    pub fn try_torrent_status(&self, info_hash: &str) -> Option<TorrentStatus> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .statuses
            .get(info_hash)
            .cloned()
    }

    /// Non-blocking piece status from the last engine snapshot.
    pub fn try_pieces_status(&self, info_hash: &str) -> Option<(u64, Vec<PieceStatus>)> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .pieces
            .get(info_hash)
            .cloned()
    }

    /// Non-blocking announce targets from the last engine snapshot: the
    /// handle's tracker list (`url` + `tier`), after any tracker merge.  `None`
    /// when the snapshot was locked, or holds no readable list for the
    /// info_hash — never "zero trackers", which is `Some(vec![])`.  Used by
    /// `.stats` to show which trackers the torrent announces to.
    pub fn try_trackers(&self, info_hash: &str) -> Option<Vec<TrackerEntry>> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .trackers
            .get(info_hash)
            .cloned()
    }

    /// Non-blocking private-flag check from the last engine snapshot.
    /// Returns `Some(true)` if the torrent's info dict has
    /// `private=1`, `Some(false)` if not, `None` if the info_hash has no
    /// handle in the snapshot. Used by `.stats` to display the PT isolation
    /// state.
    pub fn try_is_private(&self, info_hash: &str) -> Option<bool> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .private_torrents
            .get(info_hash)
            .copied()
    }

    /// Non-blocking "swarm has been empty for this many seconds" check from
    /// the last engine snapshot.  `None` when the snapshot has no entry for
    /// the info_hash — the handle is gone, its status was unreadable, or the
    /// swarm currently has a peer/seed.  Used by `.stats` to keep the health
    /// alert off a transient empty sample.
    pub fn try_empty_swarm_secs(&self, info_hash: &str) -> Option<u64> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .empty_swarm_secs
            .get(info_hash)
            .copied()
    }

    /// Non-blocking parked-read state for this info_hash from the last engine
    /// snapshot, or `None` when no read of that torrent is parked.  Both facts
    /// `.stats` shows about waiting — the oldest read's age and the number of
    /// parked reads — come from this one entry, so they can never contradict
    /// each other.  Used by `.stats` without blocking on the engine command
    /// channel.
    pub fn try_waiting_reads(&self, info_hash: &str) -> Option<WaitingReads> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .waiting_reads
            .get(info_hash)
            .copied()
    }

    /// Non-blocking "a connected seeder has delivered nothing for this many
    /// seconds while a read waited" check from the last engine snapshot.
    /// `None` when the snapshot has no entry — the torrent is not in that
    /// state.  Used by `.stats` to keep the slow-swarm alert off a zero rate
    /// sampled before the seeder's first block arrives.
    pub fn try_slow_swarm_secs(&self, info_hash: &str) -> Option<u64> {
        self.mark_reader_demand();
        self.snapshot
            .try_lock()
            .ok()?
            .slow_swarm_secs
            .get(info_hash)
            .copied()
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    pub fn read_timeout_secs(&self) -> u64 {
        self.read_timeout_secs
    }

    /// Configured no-seeder piece-wait window (seconds).  `.stats` sizes its
    /// empty-swarm health grace from this so the alert cannot fire while a
    /// no-seeder read is still inside the window the engine gave it.
    pub fn no_seeder_read_timeout_secs(&self) -> u64 {
        self.no_seeder_read_timeout_secs
    }

    /// Worst-case seconds a single `read_file_range` call may block its caller
    /// before returning its own result.  The FUSE deferred-read deadline must
    /// cover this budget (plus dispatch margin) so a ticket is never expired
    /// with ENODATA while the read is still legitimately waiting for a slow
    /// seeder.
    pub fn read_wait_budget_secs(&self) -> u64 {
        read_wait_budget_secs(
            self.read_timeout_secs,
            self.peer_discovery_wait_secs,
            self.peer_wait_cap_secs,
            self.no_seeder_read_timeout_secs,
        )
    }

    // ── Command senders ──────────────────────────────────────────────

    fn send(&self, cmd: Command) -> TorrentResult<()> {
        self.tx.send(cmd).map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Download engine has shut down".to_string(),
        })
    }

    /// Ensure a lightweight handle exists for a torrent.
    ///
    /// Blocks the caller until the engine thread has created (or found) the
    /// handle.  Only call this from contexts that may block (tests, the
    /// engine's own read path); never from the FUSE dispatch loop, where a
    /// busy download would stall every other filesystem operation.
    pub fn ensure_handle(&self, info: Arc<TorrentInfo>) -> TorrentResult<()> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::EnsureHandle { info, reply: tx })?;
        rx.recv().map_err(|_| Self::disconnected())?
    }

    /// Ensure a lightweight handle exists for a torrent without waiting for
    /// the engine thread to finish.
    ///
    /// The command is queued and executed eventually (the `Arc<TorrentInfo>`
    /// keeps the metadata alive).  Used by the FUSE release path so a torrent
    /// write never blocks the single-threaded FUSE dispatch loop on a busy
    /// download; the handle is created lazily on first read either way.
    pub fn ensure_handle_async(&self, info: Arc<TorrentInfo>) -> TorrentResult<()> {
        self.send(Command::EnsureHandleAsync { info })
    }

    /// Remove a torrent handle from the engine session and clear its
    /// scheduler state.  Fire-and-forget: the command is queued and
    /// executed eventually on the engine thread; this call does not block.
    /// Safe to call from the FUSE unlink path — it will never stall the
    /// dispatch loop on a busy engine.
    pub fn remove_handle(&self, info_hash: &str) -> TorrentResult<()> {
        self.send(Command::RemoveHandle {
            info_hash: info_hash.to_string(),
        })
    }

    /// Merge trackers from a duplicate-info_hash torrent into the existing
    /// handle. Fire-and-forget: the command is queued
    /// and executed on the engine thread; this call does not block. The
    /// engine checks the private flag — if either the existing or incoming
    /// torrent is private, the merge is skipped (PT isolation).
    pub fn merge_trackers(&self, info: Arc<TorrentInfo>) -> TorrentResult<()> {
        self.send(Command::MergeTrackers { info })
    }

    /// Query the current tracker list on a torrent handle.
    /// Synchronous: blocks until the engine thread responds. Used by tests
    /// to verify PT isolation — private torrent trackers must not be merged.
    pub fn get_trackers(&self, info_hash: &str) -> TorrentResult<Vec<crate::TrackerEntry>> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::GetTrackers {
            info_hash: info_hash.to_string(),
            reply: tx,
        })?;
        rx.recv().map_err(|_| Self::disconnected())?
    }

    /// Park the torrent's handle in libtorrent's paused state.  Regression
    /// carriers use it to stage the state a late disk-error pause leaves
    /// behind: paused, with no error and no failure record to drive a resume.
    /// No product path pauses a torrent.
    #[doc(hidden)]
    pub fn pause_torrent_for_test(&self, info_hash: &str) -> TorrentResult<()> {
        self.send(Command::PauseTorrentForTest {
            info_hash: info_hash.to_string(),
        })
    }

    /// Clear the torrent's paused state without replacing the handle.
    /// Regression carriers use it to reach what a resumed disk-error pause
    /// leaves behind: running again, peer reconnect timers still armed.
    #[doc(hidden)]
    pub fn resume_torrent_for_test(&self, info_hash: &str) -> TorrentResult<()> {
        self.send(Command::ResumeTorrentForTest {
            info_hash: info_hash.to_string(),
        })
    }

    /// Read a file range, driving the piece download if needed.
    ///
    /// Blocks the calling thread until the range is served or the wait windows
    /// elapse; the download itself is driven cooperatively on the engine thread,
    /// which stays free to serve other commands while this read waits.
    pub fn read_file_range(
        &self,
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<Vec<u8>> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::ReadFileRange {
            info,
            file_index,
            offset,
            size,
            reply: tx,
        })?;
        // The engine answers inside `read_wait_budget_secs`; the margin is a
        // backstop so a read it fails to settle errors out instead of blocking
        // this caller forever.
        let wait_budget = Duration::from_secs(
            self.read_wait_budget_secs()
                .saturating_add(READ_SETTLE_MARGIN_SECS),
        );
        match rx.recv_timeout(wait_budget) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => Err(TorrentError::Timeout(format!(
                "the download engine did not settle the read within {}s",
                wait_budget.as_secs()
            ))),
            Err(RecvTimeoutError::Disconnected) => Err(Self::disconnected()),
        }
    }

    /// Check whether all pieces needed for a file range are already on disk.
    ///
    /// Synchronous cache-only path: locks the shared cache directly and never
    /// talks to the engine thread, so it is safe on the FUSE dispatch loop.
    pub fn pieces_on_disk(
        &self,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<bool> {
        let cache = self.cache_manager();
        let cache = cache.lock().map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Cache lock poisoned".to_string(),
        })?;
        PieceStore::pieces_on_disk(&cache, info, file_index, offset, size)
    }

    /// Serve a range from the L2 disk piece cache on the caller's thread.
    ///
    /// Cache-only precheck plus read under the shared lock; a miss leaves the
    /// deferred download path to the caller.
    pub fn read_cached_range(
        &self,
        info: &TorrentInfo,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<CachedRangeRead> {
        PieceStore::new(self.cache_manager()).read_cached_range(info, file_index, offset, size)
    }

    /// Piece status for a torrent (synchronous).
    pub fn get_pieces_status(
        &self,
        info_hash: &str,
        num_pieces: i32,
    ) -> TorrentResult<Vec<PieceStatus>> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::GetPiecesStatus {
            info_hash: info_hash.to_string(),
            num_pieces,
            reply: tx,
        })?;
        rx.recv().map_err(|_| Self::disconnected())?
    }
    /// Stop the engine: abort in-flight reads and join the thread.
    /// Idempotent.
    pub fn shutdown(&self) {
        self.request_stop();
        self.join_engine(None);
    }

    /// Stop the engine, waiting at most `grace` for its thread to exit.
    ///
    /// Returns `true` when the thread exited and was joined, `false` when it
    /// was still running at the deadline.  A teardown must never hang on the
    /// engine thread: it can be parked inside a libtorrent FFI call that does
    /// not observe the stop flag, and the process is about to exit anyway.
    /// The join handle is taken either way, so a later `Drop` cannot block on
    /// the abandoned thread either.
    ///
    /// Idempotent: a second call finds no handle and reports `true`.
    pub fn shutdown_within(&self, grace: Duration) -> bool {
        self.request_stop();
        self.join_engine(Some(grace))
    }

    /// Flag the stop and queue the shutdown command (idempotent).
    fn request_stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Command::Shutdown);
    }

    /// Poll the engine thread until it exits, or abandon it at the deadline.
    /// See [`join_thread_within`].
    fn join_engine(&self, grace: Option<Duration>) -> bool {
        join_thread_within(&self.join, grace)
    }

    fn disconnected() -> TorrentError {
        TorrentError::Unknown {
            code: -1,
            message: "Download engine thread disconnected".to_string(),
        }
    }
}

impl Drop for DownloadEngine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// ── Engine loop ────────────────────────────────────────────────────────────

/// libtorrent `torrent_flags::upload_mode` numeric value (`1 << 1`).
///
/// Set once at add time (`add_torrent_upload_mode`) and cleared once by the
/// first read that needs the swarm — never re-armed.  libtorrent 2.1.1's
/// `torrent::set_upload_mode(true)` reaches `peer_connection::cancel_all_requests()`
/// for every connected peer, and that dereferences the piece picker
/// unconditionally; a torrent that finished every piece is a complete seed
/// whose picker libtorrent has already released, so re-arming it there aborts
/// the process.  The idle "request nothing" state is carried by the
/// piece-priority vector instead (see [`PieceScheduler::recompute`]).
const UPLOAD_MODE_FLAG: u64 = 1 << 1;

/// Cadence for re-announcing while a publish failure is being recovered.  The
/// pause announces the peer as stopped, so the tracker drops it; one announce
/// can land before the seeder re-registers, and libtorrent's next interval is
/// far past a read window.
const FOLLOW_UP_REANNOUNCE: Duration = Duration::from_secs(1);

/// Cadence for replacing the handle while a recorded publish failure leaves the
/// torrent running with no peer.  A read drives it (C-5.5.5), and the window is
/// wide enough for the fresh handle to re-announce and connect: replacing it
/// again before that cancels the reconnect and the piece is never fetched.
const FOLLOW_UP_REBUILD: Duration = Duration::from_secs(10);

/// Rebuilds allowed per failure record.
const MAX_FAILURE_REBUILDS: u32 = 3;

/// Upper bound (seconds) on the `force_recheck` wait in the stale-piece path.
/// It runs before peer discovery in the same read, so it adds to the read
/// budget.
pub(crate) const RECHECK_WAIT_CAP_SECS: u64 = 10;

/// Piece-wait window (seconds) for a read whose peer-discovery wait already
/// elapsed without a seeder.  Zero: the swarm probe (`force_reannounce` + up to
/// [`peer_discovery_window_secs`]) already gave a seeder time to appear;
/// finding none means the read is sourceless, so the piece-wait loop fails on
/// its first iteration rather than spending the no-seeder window again.  A
/// whole-file `cat` fans out into one 128 KiB chunk read per command, each
/// previously paying its own no-seeder window.
pub(crate) const NO_SEEDER_FAST_FAIL_SECS: u64 = 0;

/// Seconds the caller waits past the engine's own worst-case read budget
/// ([`read_wait_budget_secs`]) before treating the engine as not having
/// settled the read.  A backstop only: a read the engine answers returns well
/// inside that budget, and a read it cannot settle must fail instead of
/// blocking the caller (a FUSE worker) forever.
pub(crate) const READ_SETTLE_MARGIN_SECS: u64 = 5;

/// Peer-discovery window (seconds) for a read that finds an empty swarm: how
/// long it waits for a peer or seeder to appear before the swarm counts as
/// sourceless.
///
/// The window is `min(read_timeout_secs, peer_discovery_wait_secs)` — the
/// configured discovery wait covers a cold mount's first read (tracker announce
/// plus peer connect) while a short read timeout still bounds the whole read —
/// further capped by `peer_wait_cap_secs` when that optional fail-fast ceiling
/// is set.  Pure so the effective window is unit-testable without a running
/// engine.
fn peer_discovery_window_secs(
    read_timeout_secs: u64,
    peer_discovery_wait_secs: u64,
    peer_wait_cap_secs: Option<u64>,
) -> u64 {
    let window = std::cmp::min(read_timeout_secs, peer_discovery_wait_secs);
    peer_wait_cap_secs.map_or(window, |cap| std::cmp::min(window, cap))
}

/// Worst-case seconds a single `read_file_range` call may block its caller (a
/// FUSE deferred-read worker) before returning its own result: the
/// state-transition wait (`read_timeout_secs`), the recheck wait (≤
/// [`RECHECK_WAIT_CAP_SECS`]), the peer-discovery window (≤
/// [`peer_discovery_window_secs`]) and the piece-wait window.  The piece-wait
/// worst case is a seeder connecting at the very end of the short no-seeder
/// window (`no_seeder_read_timeout_secs`) and then getting a full
/// `read_timeout_secs` window from its connect time (the window resets on
/// seeder connect — see [`EngineState::poll_piece_wait`]).
///
/// This is the budget the FUSE deferred-read deadline must cover.  Pure so it
/// is unit-testable without a running engine.
pub(crate) fn read_wait_budget_secs(
    read_timeout_secs: u64,
    peer_discovery_wait_secs: u64,
    peer_wait_cap_secs: Option<u64>,
    no_seeder_read_timeout_secs: u64,
) -> u64 {
    let recheck_wait = std::cmp::min(read_timeout_secs, RECHECK_WAIT_CAP_SECS);
    let peer_wait = peer_discovery_window_secs(
        read_timeout_secs,
        peer_discovery_wait_secs,
        peer_wait_cap_secs,
    );
    let no_seeder_wait = std::cmp::min(read_timeout_secs, no_seeder_read_timeout_secs);
    read_timeout_secs
        .saturating_add(recheck_wait)
        .saturating_add(peer_wait)
        .saturating_add(no_seeder_wait)
        .saturating_add(read_timeout_secs)
}

/// Piece-wait window (seconds) for a single read: the full `read_timeout_secs`
/// when a seeder is connected (a slow-but-present seeder may still finish); the
/// no-seeder window (`no_seeder_read_timeout_secs`, itself capped by
/// `read_timeout_secs`) when no seeder is connected and peer discovery has not
/// elapsed (leechers may still serve, or a seeder may still connect); or zero
/// ([`NO_SEEDER_FAST_FAIL_SECS`]) once peer discovery elapsed with no seeder —
/// the read is sourceless and fails fast instead of tying up the caller and its
/// FUSE deadline budget for a seeder the probe proved cannot arrive.  Pure so
/// it is unit-testable without a running engine.
fn piece_wait_window_secs(
    has_seeder: bool,
    is_peer_wait_exhausted: bool,
    read_timeout_secs: u64,
    no_seeder_read_timeout_secs: u64,
) -> u64 {
    if has_seeder {
        read_timeout_secs
    } else if is_peer_wait_exhausted {
        NO_SEEDER_FAST_FAIL_SECS
    } else {
        std::cmp::min(read_timeout_secs, no_seeder_read_timeout_secs)
    }
}

/// Whether a swarm-status snapshot is completely empty — no peers and no
/// seeds.  The no-seeder fast-fail (`is_peer_wait_exhausted`) may only be set for
/// an empty swarm: a leecher (`num_peers > 0`) is still a potential source (or
/// a future seeder), so it keeps the regular no-seeder piece-wait window
/// rather than failing in zero seconds.  Pure so the exact condition is
/// unit-testable without a running engine.
fn swarm_is_empty(num_peers: i32, num_seeds: i32) -> bool {
    num_peers == 0 && num_seeds == 0
}

/// Advance a per-info_hash "condition has held since" clock.
///
/// `samples` holds one `(info_hash, holds)` entry per handle.  A condition that
/// keeps holding keeps its original start instant — the published age is
/// therefore one *continuous* window, not the time since the last sample.  A
/// condition that stops drops its entry, so its next window starts a fresh
/// clock; entries for handles that disappeared are dropped with it (the
/// returned map only covers `samples`).  Pure so the clock semantics are
/// unit-testable without a running engine.
///
/// Used for the empty-swarm clock (`.stats` health alert) and the slow-swarm
/// clock (seeder connected, zero download rate, a read waiting): both are
/// instantaneous samples that flap, so both alerts need a sustained window.
fn advance_condition_since(
    previous: &HashMap<String, Instant>,
    samples: &[(String, bool)],
    now: Instant,
) -> HashMap<String, Instant> {
    samples
        .iter()
        .filter(|(_, holds)| *holds)
        .map(|(info_hash, _)| {
            let since = previous.get(info_hash).copied().unwrap_or(now);
            (info_hash.clone(), since)
        })
        .collect()
}

/// Which window ended a read that timed out with no seeder connected, with the
/// numbers and the advice the operator-facing texts need.
///
/// Peer discovery and the no-seeder piece wait are the only two waits that can
/// end such a read, and only the discovery one is operator-tunable — so both the
/// stderr hint and the `NoPeers` message must name the window that actually
/// elapsed, and must not recommend a setting that cannot change the outcome.
/// Pure so the mapping is unit-testable without a running engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoSeederWait {
    /// The read spent its peer-discovery window on an empty swarm and never
    /// saw a seeder, so that window is what ended it.
    PeerDiscoveryWindow {
        /// Effective window: the `min` of the configured timeouts (see
        /// [`DiscoveryWindowAdvice`]).
        secs: u64,
        /// Which timeouts the window is a `min` of (only the configured ones).
        formula: &'static str,
        /// Which of those timeouts has to move to widen it — naming a
        /// non-binding one would not widen it.
        advice: &'static str,
    },
    /// The read ended in the no-seeder piece wait, which is
    /// `[timeouts] peer_discovery_wait_secs`-independent (it derives from
    /// `read_timeout_secs`, with `no_seeder_read_timeout_secs` capping it while
    /// no seeder is connected): either the discovery phase never ran out its
    /// window (a leecher-only swarm, or a peer that appeared during it), or a
    /// seeder connected only after the window elapsed and the piece wait
    /// restarted with the full `read_timeout_secs` window, so that longer wait
    /// is the one that elapsed.
    NoSeederPieceWait {
        /// The piece-wait window that elapsed.
        secs: u64,
        /// The discovery window the read did not run out, so both waits are
        /// visible in the message.
        discovery_window_secs: u64,
    },
}

/// How the effective peer-discovery window is composed, and which setting has
/// to move to widen it.
///
/// The window is a `min` of the configured timeouts, so a hint that names a
/// term above the minimum sends the operator to a knob that cannot change the
/// outcome — the criterion both texts in this family follow.  `formula` shows
/// the composition (listing only the terms actually configured), `advice` names
/// the term(s) currently binding it.
struct DiscoveryWindowAdvice {
    /// The window's `min` formula, e.g.
    /// `min(read_timeout_secs, peer_discovery_wait_secs)`.
    formula: &'static str,
    /// The timeout(s) that have to be raised for a retry to wait longer.
    advice: &'static str,
}

/// Which setting caps the effective peer-discovery window and therefore has to
/// move to widen it.
///
/// Every term at the window's minimum is named: the window is a `min`, so
/// raising only one of several tied terms leaves it exactly where it is.  Pure
/// so the mapping is unit-testable without a running engine.
fn discovery_window_advice(
    read_timeout_secs: u64,
    peer_discovery_wait_secs: u64,
    peer_wait_cap_secs: Option<u64>,
) -> DiscoveryWindowAdvice {
    let window = peer_discovery_window_secs(
        read_timeout_secs,
        peer_discovery_wait_secs,
        peer_wait_cap_secs,
    );
    // `window` is one of the terms below, so the final `else` is the
    // discovery-wait term: every other branch already claimed its own case.
    let read_timeout_binds = read_timeout_secs == window;
    let discovery_wait_binds = peer_discovery_wait_secs == window;
    let cap_binds = peer_wait_cap_secs == Some(window);
    let advice = if read_timeout_binds && discovery_wait_binds && cap_binds {
        "raise [timeouts] read_timeout_secs, peer_discovery_wait_secs and \
         peer_wait_cap_secs together (any one alone leaves the window \
         unchanged) and retry"
    } else if read_timeout_binds && discovery_wait_binds {
        "raise [timeouts] read_timeout_secs and peer_discovery_wait_secs \
         together (either alone leaves the window unchanged) and retry"
    } else if read_timeout_binds && cap_binds {
        "raise [timeouts] read_timeout_secs and peer_wait_cap_secs together \
         (either alone leaves the window unchanged) and retry"
    } else if discovery_wait_binds && cap_binds {
        "raise [timeouts] peer_discovery_wait_secs and peer_wait_cap_secs \
         together (either alone leaves the window unchanged) and retry"
    } else if read_timeout_binds {
        // The read timeout is the minimum: it caps the window, so raising the
        // discovery knob alone cannot widen it.
        "raise [timeouts] read_timeout_secs (it caps the window) and retry"
    } else if cap_binds {
        // The optional cap is the minimum: fail-fast is doing what it was set
        // to do, and only the cap can lift it.
        "raise [timeouts] peer_wait_cap_secs (it caps the window) and retry"
    } else {
        "raise [timeouts] peer_discovery_wait_secs and retry"
    };
    DiscoveryWindowAdvice {
        formula: if peer_wait_cap_secs.is_some() {
            "min(read_timeout_secs, peer_discovery_wait_secs, peer_wait_cap_secs)"
        } else {
            "min(read_timeout_secs, peer_discovery_wait_secs)"
        },
        advice,
    }
}

/// Which of the two waits ended this read, carrying the advice for it.
///
/// The discovery window ended the read only when the read exhausted that window
/// on an empty swarm *and* no seeder ever connected: that leaves the piece wait
/// at zero ([`NO_SEEDER_FAST_FAIL_SECS`]), so the discovery window is the only
/// wait the read spent.  A seeder that connects after the window elapsed does
/// not rescue the read — it restarts the piece wait at the full
/// `read_timeout_secs` — but it does end the discovery window's claim on the
/// outcome, so `has_seeder` must veto the discovery attribution: that read is
/// ended by the piece wait it went on to spend, and no `[timeouts]` value
/// widens it.  Pure so the mapping is unit-testable without a running engine.
fn no_seeder_wait(
    is_peer_wait_exhausted: bool,
    has_seeder: bool,
    discovery_window_secs: u64,
    piece_wait_secs: u64,
    discovery: DiscoveryWindowAdvice,
) -> NoSeederWait {
    if is_peer_wait_exhausted && !has_seeder {
        NoSeederWait::PeerDiscoveryWindow {
            secs: discovery_window_secs,
            formula: discovery.formula,
            advice: discovery.advice,
        }
    } else {
        NoSeederWait::NoSeederPieceWait {
            secs: piece_wait_secs,
            discovery_window_secs,
        }
    }
}

/// Advance the reader-demand window from the accessor counter.
///
/// A counter change opens a fresh [`READER_DEMAND_TTL`] window; an unchanged
/// counter leaves it where it is, so a reader that stops lets it lapse.
/// Returns the counter value to remember and the window end.  Pure so the
/// window semantics are unit-testable without a running engine.
fn advance_reader_demand(
    observed: u64,
    seen: u64,
    until: Option<Instant>,
    now: Instant,
) -> (u64, Option<Instant>) {
    if observed == seen {
        (seen, until)
    } else {
        (observed, Some(now + READER_DEMAND_TTL))
    }
}

/// Whether a reader-demand window is still open at `now`.  Pure so the
/// expiry boundary is unit-testable without a running engine.
fn reader_demand_is_live(until: Option<Instant>, now: Instant) -> bool {
    until.is_some_and(|deadline| now < deadline)
}

/// Whether a command should trigger a snapshot publish.
///
/// A mutating command (handle add/remove, tracker merge) changes what `.stats`
/// reports, so it publishes immediately.  A read command changes nothing
/// observable: it refreshes the rate-limited snapshot only for a watching
/// reader, which is what keeps that reader's status fresh during a read burst.
/// Pure so the gating is unit-testable without a running engine.
fn should_publish_after_command(
    is_read: bool,
    is_watched: bool,
    since_last_publish: Duration,
) -> bool {
    !is_read || (is_watched && since_last_publish >= SNAPSHOT_INTERVAL)
}

/// Age in whole seconds of every clock in `since`, sampled at `now`.
fn elapsed_secs_since(since: &HashMap<String, Instant>, now: Instant) -> HashMap<String, u64> {
    since
        .iter()
        .map(|(info_hash, since)| {
            (
                info_hash.clone(),
                now.saturating_duration_since(*since).as_secs(),
            )
        })
        .collect()
}

/// Aggregate the engine's parked reads into the per-info_hash `.stats` wait
/// state.
///
/// `waits` holds one `(info_hash, waiting_since)` entry per parked read, so one
/// pass yields both facts `.stats` shows about a torrent's waiting: how long its
/// *oldest* read has waited — a second reader joining a torrent already waiting
/// for a minute must not reset the report to zero — and how many reads are
/// parked.  An info_hash with no parked read gets no entry, which is how the
/// renderer tells "nobody waiting" from "waited zero seconds".  Pure so the
/// aggregation rule is unit-testable without a running engine.
fn aggregate_waiting_reads<'a>(
    waits: impl Iterator<Item = (&'a str, Instant)>,
    now: Instant,
) -> HashMap<String, WaitingReads> {
    let mut waiting_reads: HashMap<String, WaitingReads> = HashMap::new();
    for (info_hash, waiting_since) in waits {
        let waited = now.saturating_duration_since(waiting_since).as_secs();
        waiting_reads
            .entry(info_hash.to_string())
            .and_modify(|waits| {
                waits.oldest_secs = waits.oldest_secs.max(waited);
                waits.count += 1;
            })
            .or_insert(WaitingReads {
                oldest_secs: waited,
                count: 1,
            });
    }
    waiting_reads
}

/// Format the stderr hint emitted when a read times out with zero connected
/// seeders.  The message describes the *current* swarm state at
/// timeout — a seeder that connected and left during the wait also lands here,
/// so it says "no seeder connected", not "no seeder ever connected".  The
/// daemon writes the line to its own stderr (operator-facing; a FUSE daemon
/// has no channel into the reading client's stderr), letting the operator
/// tell "no seeder" apart from "seeder slow" (`DownloadTimeout`) and from a
/// cache stall ([`cache_stall_stderr_hint`]).
///
/// [`NoSeederWait`] carries which window actually ended the read and, for the
/// discovery one, which timeout has to move to widen it: pointing a read whose
/// discovery window was not what ended it — a leecher-only swarm, a peer that
/// arrived mid-discovery, or a seeder that connected only after the window
/// elapsed and then left — at `[timeouts] peer_discovery_wait_secs` would send
/// the operator to a knob that cannot change the outcome.  Pure so the exact
/// message is unit-testable without a running engine.
pub(crate) fn no_seeder_stderr_hint(num_peers: i32, num_seeds: i32, wait: NoSeederWait) -> String {
    let counts = format!("no seeder connected (Peers:{num_peers} Seeds:{num_seeds})");
    match wait {
        NoSeederWait::PeerDiscoveryWindow { secs, advice, .. } => {
            format!("{counts} within the {secs}s peer-discovery window; {advice}")
        }
        NoSeederWait::NoSeederPieceWait { secs, .. } => format!(
            "{counts} after the {secs}s no-seeder piece wait; no seeder is \
             present in the swarm"
        ),
    }
}

/// Format the `NoPeers` error returned when a piece-wait expires with zero
/// connected seeders and no cache-side evidence.  A read waiting on data the
/// on-disk cache no longer holds is a cache stall instead (see
/// [`cache_stall_message`]): telling the operator to check the tracker for a
/// `cache_size` problem is exactly the misattribution this split avoids.
///
/// The advice follows [`no_seeder_stderr_hint`]'s criterion — never recommend a
/// setting that cannot change this read's outcome.  The discovery branch states
/// the effective window's formula (`min` of the configured timeouts) and names
/// the one that caps it; the piece-wait branch states the bounds its window
/// derives from (`read_timeout_secs`, capped by the no-seeder setting while no
/// seeder is connected) and that `[timeouts] peer_discovery_wait_secs` does not
/// size it, so retrying with a larger discovery window would change nothing
/// while the swarm still has a peer.  Pure so the exact message is
/// unit-testable without a running engine.
pub(crate) fn no_peers_message(info_hash: &str, peer_wait_secs: u64, wait: NoSeederWait) -> String {
    match wait {
        NoSeederWait::PeerDiscoveryWindow {
            secs,
            formula,
            advice,
        } => format!(
            "No seeder connected for info_hash {info_hash} after {peer_wait_secs}s \
             of peer discovery (window {secs}s = {formula}). The torrent has no \
             available seeder — check tracker health, or {advice}."
        ),
        NoSeederWait::NoSeederPieceWait {
            secs,
            discovery_window_secs,
        } => format!(
            "No seeder connected for info_hash {info_hash} after {peer_wait_secs}s \
             of peer discovery (window {discovery_window_secs}s) + {secs}s \
             no-seeder piece wait. That wait derives from read_timeout_secs \
             (capped by [timeouts] no_seeder_read_timeout_secs while no seeder \
             is connected), not from [timeouts] peer_discovery_wait_secs — \
             check tracker health, or retry once a seeder joins."
        ),
    }
}

/// What a read's piece-wait window actually ran out of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadStallCause {
    /// No seeder is connected and no cache-side evidence explains the stall,
    /// so nothing in the swarm can serve the read.
    NoSeeder,
    /// The read is waiting on data the on-disk cache does not hold: the piece
    /// it waits on was there and is gone, or its range cannot fit the cache at
    /// all.  Either way the read cannot be served from the cache and depends
    /// on a re-download.
    CacheStall,
    /// A seeder is connected and the cache holds the read, but the pieces did
    /// not arrive inside the window.
    SlowSwarm,
}

/// What an expired read settles to once the completed-prefix probe has run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StalledOutcome {
    /// The completed prefix of the range, served as a short read.
    Prefix(Vec<u8>),
    /// Nothing servable; the classified cause decides the error family.
    Empty(ReadStallCause),
}

/// Decide an expired read's outcome.
///
/// A failed prefix probe yields `Empty(cause)` — it must not replace the cause
/// with the probe's error. In particular a no-seeder stall stays `NoSeeder`
/// (`ENODATA`, C-2.3.6) even when a partially written piece file made the
/// short-read probe fail with `PieceNotReady` (which would be `EIO`, C-2.3.5).
pub(crate) fn settle_stalled_read(
    cause: ReadStallCause,
    prefix: Option<Vec<u8>>,
) -> StalledOutcome {
    match prefix {
        Some(data) => StalledOutcome::Prefix(data),
        None => StalledOutcome::Empty(cause),
    }
}

/// Classify a read whose piece-wait window elapsed.
///
/// `stale_blockers` holds every piece this read found stale — libtorrent's bit
/// set but no usable on-disk data, i.e. the cache no longer holds data it once
/// held.  It counts only when it still contains the piece the read is blocked
/// on, so a stale observation for an already-served piece cannot colour a later
/// swarm stall; it must hold *all* of them, because a `force_recheck` clears the
/// bits of every missing piece at once, leaving no way to re-detect a piece
/// whose bit was already cleared by the time the read reaches it.  A read range
/// larger than the whole cache is the other cache-side evidence: its head
/// pieces are evicted by its tail's download before the read captures them, and
/// that is only reported with a seeder present (otherwise "no seeder" is the
/// cause the operator must act on first).  Pure so the classification is
/// unit-testable without a running engine.
pub(crate) fn classify_read_stall(
    num_seeds: i32,
    stale_blockers: &[i32],
    blocking_piece: i32,
    read_span_bytes: u64,
    cache_capacity_bytes: u64,
) -> ReadStallCause {
    if stale_blockers.contains(&blocking_piece) {
        ReadStallCause::CacheStall
    } else if num_seeds == 0 {
        ReadStallCause::NoSeeder
    } else if read_span_bytes > cache_capacity_bytes {
        ReadStallCause::CacheStall
    } else {
        ReadStallCause::SlowSwarm
    }
}

/// Byte count as MiB, so a read-failure message carries numbers the operator
/// can compare against `[cache] cache_size` (and the file size) directly.
fn format_mib(bytes: u64) -> String {
    format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// Format the stderr hint for a read stalled on the on-disk cache, mirroring
/// [`no_seeder_stderr_hint`] so the operator can grep the two causes apart.
/// `blocking_piece_stale` selects the evidence: the piece the read waits on is
/// gone from the cache, vs. a read range larger than the whole cache.  Pure so
/// the exact message is unit-testable without a running engine.
pub(crate) fn cache_stall_stderr_hint(
    read_span_bytes: u64,
    cache_capacity_bytes: u64,
    blocking_piece_stale: bool,
) -> String {
    let evidence = if blocking_piece_stale {
        "piece the read waits on is gone from cache"
    } else {
        "read span exceeds cache"
    };
    format!(
        "read stalled on the on-disk cache \
         (cache_size={}, read span={}, {evidence}); raise [cache] cache_size if \
         the cache is evicting data the read needs",
        format_mib(cache_capacity_bytes),
        format_mib(read_span_bytes)
    )
}

/// Format the stderr hint for a read stalled on a healthy-but-slow swarm,
/// mirroring [`no_seeder_stderr_hint`] and [`cache_stall_stderr_hint`] so the
/// operator can grep the three causes apart.  The prefix must not read as "no
/// seeder" — a seeder was connected when the piece-wait window elapsed — and
/// the window it names is the one the read actually ran out of, so the advice
/// points at the knob that widens that window.  Pure so the exact message is
/// unit-testable without a running engine.
pub(crate) fn slow_swarm_stderr_hint(
    num_peers: i32,
    num_seeds: i32,
    piece_idx: i32,
    piece_wait_secs: u64,
    progress_percent: f64,
) -> String {
    format!(
        "read stalled on a slow swarm (Peers:{num_peers} Seeds:{num_seeds}): \
         piece {piece_idx} did not arrive within the {piece_wait_secs}s \
         piece-wait window at {progress_percent:.2}% torrent progress; raise \
         [timeouts] read_timeout_secs and retry"
    )
}

/// Format the `Timeout` error for a read stalled on the on-disk cache rather
/// than on the swarm.  It states the evidence without claiming *why* the data
/// left the cache (eviction, a failed check, or removal outside the cache are
/// indistinguishable here), gives both numbers (`cache_size` against the read
/// span), both actions (size the cache to the file; the re-download needs a
/// reachable seeder), and the swarm state — the bare `ENODATA` the FUSE layer
/// returns cannot tell this apart from "no seeder" ([`no_peers_message`]) or
/// "seeder slow" (the plain `Timeout` message).  Pure so the exact message is
/// unit-testable without a running engine.
pub(crate) fn cache_stall_message(
    info_hash: &str,
    piece_wait_secs: u64,
    cache_capacity_bytes: u64,
    read_span_bytes: u64,
    blocking_piece_stale: bool,
    num_seeds: i32,
) -> String {
    let cause = if blocking_piece_stale {
        "the piece this read waits on was in the on-disk cache and is no \
         longer there (evicted, purged after a failed check, or removed \
         outside the cache), so it has to be re-downloaded"
    } else {
        "this read's range is larger than the whole on-disk cache, so its head \
         pieces are evicted by its tail's download before the read captures \
         them"
    };
    let action = if blocking_piece_stale {
        "raise [cache] cache_size to at least the size of the file being read \
         if the cache is evicting data the read still needs"
    } else {
        "raise [cache] cache_size to at least the size of the file being read \
         so the read's pieces stay resident"
    };
    let swarm = if num_seeds > 0 {
        "A seeder is connected, so the re-download itself is not blocked on \
         the swarm"
    } else {
        "No seeder is connected, so the re-download cannot start until one \
         connects"
    };
    format!(
        "Read timed out for info_hash {info_hash} after {piece_wait_secs:.0}s \
         piece wait: {cause}. cache_size = {capacity}, this read spans {span} — \
         {action}. {swarm}.",
        capacity = format_mib(cache_capacity_bytes),
        span = format_mib(read_span_bytes),
    )
}

/// Compute the partial-read bounds when the piece-wait window elapses. The
/// loop advances `piece_idx` in order, so on timeout every piece before it is
/// complete; return that contiguous prefix `[start_piece, last_complete]` as a
/// short read (visible progress) instead of 0 bytes the client can't tell from
/// EOF. Returns `(partial_end, partial_size)` covering `[absolute_offset,
/// partial_end)`, or `None` when the first requested piece is missing.
/// `partial_end` is the min of the request end and the last complete piece's
/// boundary (on the timeout path always a full piece boundary).
fn partial_read_bounds(
    start_piece: i32,
    last_complete: i32,
    piece_length: u64,
    absolute_offset: u64,
    end_offset: u64,
) -> Option<(u64, u32)> {
    if last_complete < start_piece {
        return None;
    }
    let partial_end = std::cmp::min(end_offset, (last_complete as u64 + 1) * piece_length);
    if partial_end <= absolute_offset {
        return None;
    }
    Some((partial_end, (partial_end - absolute_offset) as u32))
}

/// Piece indices libtorrent reports complete that the cache has not recorded.
///
/// This is the convergence decision behind a dropped `piece_finished` alert:
/// the bytes are on disk and the have-bitmap knows it, but the cache metadata
/// (and therefore the `.stats` marker) does not. Pure so the recovery can be
/// tested against a real [`PieceStore`] without a live session.
fn missing_piece_marks(
    num_pieces: i64,
    have_piece: impl Fn(i32) -> bool,
    is_recorded: impl Fn(i32) -> bool,
) -> Vec<i32> {
    (0..num_pieces)
        .map(|piece| piece as i32)
        .filter(|&piece| have_piece(piece) && !is_recorded(piece))
        .collect()
}

/// Snapshot refresh interval. Alerts are drained by a dedicated consumer
/// thread (`set_alert_notify`), so this interval bounds `.stats` staleness
/// for per-torrent status/pieces, and it paces the session-stats sample
/// request (`post_session_stats`, drained by the consumer into the shared
/// stats snapshot).  Both are published only while a `.stats` reader is
/// watching — see [`READER_DEMAND_TTL`].
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);

/// How long a `.stats` read keeps the periodic snapshot publish and
/// session-stats sample alive (`.stats` is their only consumer).  Each new
/// read reopens the window, so staleness is bounded by the reader's own
/// polling interval: a reader polling no slower than this sees the publish
/// cadence unchanged, a slower one sees the snapshot from the end of its
/// previous window, and a one-off read after an idle spell sees the previous
/// publish — the read right after it is fresh.
const READER_DEMAND_TTL: Duration = Duration::from_secs(2);

/// Poll cadence for parked reads while at least one is waiting on the swarm.
/// Matches the old inline piece-wait poll so a parked read observes a newly
/// available piece or a connecting seeder at the same granularity it used to
/// while it held the engine thread.
const PENDING_READ_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Poll cadence for the bounded engine join ([`DownloadEngine::shutdown_within`]).
/// Short enough that a normally-stopping engine is joined almost immediately,
/// long enough that the poll itself costs nothing during teardown.
const ENGINE_SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Name of the engine thread.
///
/// The stop path can abandon this thread at its bound, so an outside observer
/// (`ps -L`, `/proc/<pid>/task/*/comm`) has to be able to tell it apart from
/// the FUSE session and worker threads when a teardown is diagnosed.
pub const ENGINE_THREAD_NAME: &str = "torrent-engine";

// `comm` holds TASK_COMM_LEN - 1 bytes; the kernel truncates anything longer,
// so a name past the limit would make the thread unfindable by name.
const _: () = assert!(ENGINE_THREAD_NAME.len() <= 15);

/// Phase of a parked read's wait machine.  Each engine-loop iteration advances
/// every parked read by one step, so no phase ever sleeps on the engine
/// thread.
enum ReadPhase {
    /// The torrent is still checking/allocating; wait for it to settle.
    WaitState,
    /// Stale libtorrent piece bits were detected; a recheck is in flight.
    Recheck,
    /// The swarm looks empty; probe for a peer or seeder to connect.
    PeerWait,
    /// Piece deadlines are set; wait for the pieces to arrive.
    PieceWait,
}

/// One cold-start flight per info_hash: the shared peer-discovery window for
/// every read of that torrent that finds the swarm empty.
///
/// The first such read starts the flight (an initial `force_reannounce`, then
/// one re-announce per quarter of the window); concurrent reads of the same
/// info_hash attach to it and
/// observe the same outcome, so the probe and the "no seeder" decision are per
/// torrent instead of per reader.  The flight retires when its window ends —
/// either because a peer/seeder finally connected or because the probe
/// exhausted on an empty swarm — so a later read starts a fresh probe and can
/// discover a seeder that came online after the previous probe.  Concurrent
/// dedup holds only within the window; recovery from a transiently-empty swarm
/// is unchanged from the pre-flight behaviour.
struct ColdFlight {
    /// When the window started — shared by every attached read.
    started: Instant,
    /// When the probe gives up.
    deadline: Instant,
    /// Index of the last quarter-window re-announce slot already taken.
    reannounce_slot: u32,
}

impl ColdFlight {
    fn new(now: Instant, window: Duration) -> Self {
        Self {
            started: now,
            deadline: crate::domain::time::deadline_from(now, window),
            reannounce_slot: 0,
        }
    }

    /// Whether the window has ended.  A reader attaching to an expired flight
    /// would fail on its first poll with no chance to probe again, so the
    /// caller retires it and starts a fresh one.
    fn is_expired(&self, now: Instant) -> bool {
        now >= self.deadline
    }

    /// Whether a quarter-window re-announce slot is due and not yet taken.
    /// A late seeder may join at any point of the window, so the probe samples
    /// the tracker repeatedly instead of once at the half-window mark.  Marks
    /// the slot taken, so concurrent attached reads cannot each re-announce.
    fn take_reannounce(&mut self, now: Instant) -> bool {
        let window = self.deadline.saturating_duration_since(self.started);
        let step = window / 4;
        if step.is_zero() {
            return false;
        }
        let elapsed = now.saturating_duration_since(self.started);
        let slot = (elapsed.as_nanos() / step.as_nanos()) as u32;
        if slot <= self.reannounce_slot {
            return false;
        }
        self.reannounce_slot = slot;
        true
    }
}

/// A finished probe's verdict that a swarm has neither a peer nor a seed, kept
/// past the end of the probe's window so the reads that follow it do not each
/// re-open a cold flight.
///
/// A whole-file `cat` reaches the engine as one read per FUSE chunk, and with
/// an empty swarm every chunk used to pay a full discovery window of its own:
/// three chunks spent three windows (3 × 12s measured) waiting for a seeder
/// none of those windows could produce, while the first window's verdict
/// already spoke for all of them.  The verdict is evidence with a shelf life:
/// it speaks only for a swarm that is still empty, so it is dropped the moment
/// a peer or seed connects (checked against a live status read before the
/// verdict is applied) and it lapses one window after the probe gave up — the
/// next read then probes again, which is what keeps a seeder that came online
/// after the probe reachable.
struct SourcelessSwarm {
    /// Instant the probe gave up: the verdict's epoch and its TTL anchor.
    at: Instant,
    /// The probe's discovery window, reused as the verdict's TTL and its
    /// re-announce cadence.
    window: Duration,
    /// How long the probe's discovery wait actually ran, so an inheriting read
    /// reports the same elapsed window a fresh probe would have reported.
    elapsed: Duration,
    /// Instant of the last announce this verdict drove.  It starts at the
    /// probe's end — the probe already re-announced on its own cadence and
    /// then waited the rest out — so the first inherited read re-announces
    /// only a half-window later.
    last_announce: Instant,
}

impl SourcelessSwarm {
    fn new(at: Instant, window: Duration, elapsed: Duration) -> Self {
        Self {
            at,
            window,
            elapsed,
            last_announce: at,
        }
    }

    /// Whether the verdict still speaks for the swarm: less than one window has
    /// passed since the probe gave up.  At the boundary the verdict is spent —
    /// a read arriving there probes again instead of inheriting stale evidence.
    fn is_live(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.at) < self.window
    }

    /// Whether an inheriting read owes the swarm a re-announce, marking it
    /// taken.  One announce per half-window keeps the probe's cadence alive —
    /// the inheriting reads do not wait, so nothing else would drive discovery
    /// — without letting a burst of chunk reads announce once per read.
    fn take_reannounce(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.last_announce) < self.window / 2 {
            return false;
        }
        self.last_announce = now;
        true
    }
}

/// A read that passed validation and is ready to be served or parked.
struct PreparedRead {
    info: Arc<TorrentInfo>,
    file_index: i32,
    offset: u64,
    size: u32,
    info_hash: String,
    piece_length: u64,
    num_pieces: i32,
    total_size: u64,
    absolute_offset: u64,
    end_offset: u64,
    start_piece: i32,
    end_piece: i32,
    /// Pieces of the read's range that already had a cache record when the
    /// read arrived.  Only these can be cache hits: a piece downloaded for
    /// this read did not use a record that predates it (C-5.3.3).
    cached_pieces: HashSet<i32>,
    status: TorrentStatus,
}

/// A read waiting on the swarm, parked on the engine's queue instead of
/// blocking the engine thread.  The caller is still blocked on `reply`; only
/// the engine thread is freed.
struct PendingRead {
    info: Arc<TorrentInfo>,
    file_index: i32,
    offset: u64,
    size: u32,
    info_hash: String,
    piece_length: u64,
    num_pieces: i32,
    total_size: u64,
    absolute_offset: u64,
    end_offset: u64,
    start_piece: i32,
    end_piece: i32,
    /// Pieces of the range that had a cache record when the read arrived.
    cached_pieces: HashSet<i32>,
    /// First piece not yet known to be available.
    current_piece: i32,
    /// Reply channel to the caller blocked in `DownloadEngine::read_file_range`.
    reply: SyncSender<TorrentResult<Vec<u8>>>,
    phase: ReadPhase,
    /// When the current phase started (drives the recheck grace check).
    phase_start: Instant,
    /// When the current phase gives up.
    phase_deadline: Instant,
    /// Last observed torrent status — the peer/seed counts drive the windows.
    status: TorrentStatus,
    /// Peer discovery ran its full window on an empty swarm, so the piece wait
    /// collapses to zero seconds.
    is_peer_wait_exhausted: bool,
    /// A seeder is connected, so the piece wait uses the full read timeout.
    has_seeder: bool,
    /// Start of the piece-wait window; resets when a seeder connects.
    piece_wait_start: Instant,
    /// Actual peer-discovery wait once the peer-wait phase completes, bounded
    /// by [`peer_discovery_window_secs`] (the `[timeouts]
    /// peer_discovery_wait_secs` window capped by `read_timeout_secs` and by
    /// the optional `peer_wait_cap_secs`), so the `NoPeers` message reports it
    /// even when the piece wait then fast-fails at zero seconds.
    peer_wait_elapsed: Duration,
    /// Every piece of this read's range whose data was found missing from the
    /// on-disk cache although libtorrent's bit for it was set — i.e. the cache
    /// no longer holds data it once held (evicted, purged after a failed
    /// check, or removed outside the cache), so the read must re-download it.
    /// *All* such pieces are kept, not just the first: a `force_recheck` clears
    /// the bits of every missing piece at once, so a piece the read has not
    /// reached yet can never be re-detected once its bit is cleared.  The
    /// evidence counts at timeout only for the piece the read is blocked on
    /// (see `classify_read_stall`); a stale observation for an already-served
    /// piece cannot colour a later swarm stall because the read only advances
    /// past a piece once it is usable again.
    stale_blockers: Vec<i32>,
    /// The recheck has been observed in a checking state (TOCTOU guard).
    saw_checking: bool,
    /// Id of the reader this read registered with the scheduler, once the
    /// priority gradient has been applied.  Released by id so a concurrent read
    /// on the same torrent never releases the wrong reader.
    reader_id: Option<ReadId>,
    /// When this read began waiting.  Never reset by a phase transition, so
    /// `.stats` reports one continuous wait per read instead of restarting the
    /// clock at every peer-wait → piece-wait switch.
    waiting_since: Instant,
    /// Last time this read resumed the torrent while it sat in a settling
    /// state; see [`EngineState::kick_paused_settling`].
    settle_kick_at: Instant,
    /// This read already re-based its clock when it entered a settling state;
    /// one fixed deadline per entry, not a per-tick reset.
    settle_rebased: bool,
    /// This read already rechecked the published piece that replaced a stale
    /// publication-failure record.  A record that survives the recheck (a
    /// broken publish path) must not restart the check on every poll.
    stale_publish_recheck_done: bool,
}

impl PendingRead {
    fn new(prepared: PreparedRead, reply: SyncSender<TorrentResult<Vec<u8>>>) -> Self {
        let now = Instant::now();
        Self {
            info: prepared.info,
            file_index: prepared.file_index,
            offset: prepared.offset,
            size: prepared.size,
            info_hash: prepared.info_hash,
            piece_length: prepared.piece_length,
            num_pieces: prepared.num_pieces,
            total_size: prepared.total_size,
            absolute_offset: prepared.absolute_offset,
            end_offset: prepared.end_offset,
            start_piece: prepared.start_piece,
            end_piece: prepared.end_piece,
            cached_pieces: prepared.cached_pieces,
            current_piece: prepared.start_piece,
            reply,
            phase: ReadPhase::PieceWait,
            phase_start: now,
            phase_deadline: now,
            status: prepared.status,
            is_peer_wait_exhausted: false,
            has_seeder: false,
            piece_wait_start: now,
            peer_wait_elapsed: Duration::ZERO,
            stale_blockers: Vec::new(),
            saw_checking: false,
            reader_id: None,
            settle_kick_at: now,
            settle_rebased: false,
            stale_publish_recheck_done: false,
            waiting_since: now,
        }
    }

    /// Record `piece_idx` as a piece of this read whose data the on-disk cache
    /// no longer holds.  Idempotent: the read-start scan and the piece-wait
    /// loop can both observe the same piece, and a recheck can leave it stale
    /// for several polls.
    fn record_stale_piece(&mut self, piece_idx: i32) {
        if !self.stale_blockers.contains(&piece_idx) {
            self.stale_blockers.push(piece_idx);
        }
    }
}

/// Whether a libtorrent state means the torrent is still verifying or
/// allocating its storage and cannot serve a read yet.
fn is_settling_state(state: TorrentState) -> bool {
    matches!(
        state,
        TorrentState::QueuedForChecking
            | TorrentState::CheckingFiles
            | TorrentState::Allocating
            | TorrentState::CheckingResumeData
    )
}

fn engine_loop(mut state: EngineState, rx: Receiver<Command>) {
    tracing::info!("Download engine started");
    // `publish_snapshot` rebuilds the per-torrent piece grid — O(num_pieces)
    // cache lookups plus a `post_torrent_updates` FFI round-trip — so running
    // it after *every* command made byte-granular reads (`dd bs=1 count=4096`)
    // pathological on large torrents.  Non-read commands (handle add/remove,
    // tracker merge) mutate observable state, so they still publish
    // immediately.  `ReadFileRange` is the high-frequency command: a cached
    // read mutates nothing, so publishing per read is pure waste — instead
    // refresh on a wall-clock threshold.  The threshold must not gate on the
    // timeout branch: `recv_timeout` returns immediately while commands are
    // queued, so an idle-only publish would freeze `.stats` (per-torrent
    // status / num_peers) for the whole duration of a sustained read burst
    // (`dd bs=1 count=N`).
    let mut last_publish = Instant::now();
    // Cache-metadata flush cadence.  Tracked separately from `last_publish`
    // because the parked-read poll shortens the loop's wait to
    // `PENDING_READ_POLL_INTERVAL`: gating housekeeping on the publish timer
    // would then starve the flush for the whole duration of a parked read.
    let mut last_housekeeping = Instant::now();
    // Session-stats sample cadence for a watching `.stats` reader.  Also
    // separate from `last_publish`: a burst of read commands keeps the loop
    // out of its timeout branch, and each one would otherwise fire its own
    // `post_session_stats`.
    let mut last_stats_sample = Instant::now();
    loop {
        // Poll parked reads on the short cadence so a waiting read is checked
        // at roughly the old inline piece-wait granularity; with none parked,
        // fall back to the snapshot interval.
        let wait = if state.pending_reads.is_empty() {
            SNAPSHOT_INTERVAL
        } else {
            PENDING_READ_POLL_INTERVAL
        };
        // Open a fresh window when a `.stats` accessor has fired since the
        // last look; `is_watched` then gates every periodic FFI call below.
        let is_watched = state.refresh_reader_demand();
        match rx.recv_timeout(wait) {
            Ok(cmd) => {
                let is_read = matches!(cmd, Command::ReadFileRange { .. });
                let stop = state.handle_command(cmd);
                // Shutdown must not carry the loop's periodic work: a snapshot
                // publish runs per-torrent libtorrent sync calls and an
                // O(num_pieces) cache walk, which on a large torrent can hold
                // the join for far longer than a container's stop window.  The
                // parked reads are resolved by `abort_pending_reads` and the
                // cache metadata is flushed after the loop, so nothing the
                // skip would have done is needed for a clean stop.
                if stop {
                    break;
                }
                state.drain_piece_finished();
                state.drain_resync_requests();
                state.poll_pending_reads();
                let has_parked_read = !state.pending_reads.is_empty();
                if has_parked_read
                    || (is_watched && last_stats_sample.elapsed() >= SNAPSHOT_INTERVAL)
                {
                    state.refresh_session_stats();
                    last_stats_sample = Instant::now();
                }
                if should_publish_after_command(is_read, is_watched, last_publish.elapsed()) {
                    state.publish_snapshot();
                    last_publish = Instant::now();
                }
                // do NOT flush cache metadata per command.  Every
                // cached read marks the piece metadata dirty
                // (`record_access`), so a per-command flush fsync'd
                // `cache_metadata.txt` once per 1-byte read — the dominant
                // cost that made `dd bs=1 count=4096` hang on a cached file.
                // Flushing on the periodic tick (timeout branch) and on
                // shutdown is the "periodic flush" intent.
                if last_housekeeping.elapsed() >= SNAPSHOT_INTERVAL {
                    state.flush_cache_metadata();
                    last_housekeeping = Instant::now();
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                let housekeeping = last_housekeeping.elapsed() >= SNAPSHOT_INTERVAL;
                if housekeeping {
                    state.flush_cache_metadata();
                    last_housekeeping = Instant::now();
                }
                state.drain_piece_finished();
                state.drain_resync_requests();
                state.poll_pending_reads();
                let has_parked_read = !state.pending_reads.is_empty();
                if has_parked_read || (housekeeping && is_watched) {
                    state.refresh_session_stats();
                    last_stats_sample = Instant::now();
                }
                if is_watched && last_publish.elapsed() >= SNAPSHOT_INTERVAL {
                    state.publish_snapshot();
                    last_publish = Instant::now();
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    // Resolve every parked read before the session goes away: their callers
    // are blocked on the reply channel and would otherwise see a bare
    // disconnect error instead of the shutdown abort.
    state.abort_pending_reads();
    // final flush so metadata mutations that happened since the
    // last tick are durable before the engine thread exits.
    state.flush_cache_metadata();
    // Unregister the alert-notify hook before the session is dropped.
    if let Some(mut consumer) = state.alert_consumer.take() {
        consumer.stop();
    }
    tracing::info!("Download engine stopped");
}

/// The engine-loop actions a batch of parked reads needs.  [`EngineState`]
/// implements it in production; the parked-loop ordering tests supply a
/// recorder, so [`step_parked_reads`] is exercised as the real control flow.
trait ParkedReadOps {
    fn poll(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>>;
    fn finish(&mut self, read: &PendingRead, result: TorrentResult<Vec<u8>>);
    fn recover(&mut self, read: &PendingRead);
}

impl ParkedReadOps for EngineState {
    fn poll(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        self.poll_read(read)
    }

    fn finish(&mut self, read: &PendingRead, result: TorrentResult<Vec<u8>>) {
        self.finish_read(read, result)
    }

    fn recover(&mut self, read: &PendingRead) {
        self.recover_paused_after_publish_failure(&read.info_hash)
    }
}

/// Advance one batch of parked reads: a read that can already hand over a
/// published prefix is answered before any recovery, so the prefix is
/// delivered without clearing errors, resuming, re-announcing or re-demanding
/// the failed piece; only a read with nothing to deliver runs the per-torrent
/// recovery first (C-5.5.7).  A publish failure can land while reads are
/// parked, so each torrent is recovered once per batch.
fn step_parked_reads(
    store: &PieceStore,
    reads: Vec<PendingRead>,
    ops: &mut dyn ParkedReadOps,
) -> Vec<PendingRead> {
    let mut remaining: Vec<PendingRead> = Vec::with_capacity(reads.len());
    let mut recovered: Vec<String> = Vec::new();
    for mut read in reads {
        let deliverable = read_has_deliverable_prefix(
            store,
            &read.info_hash,
            read.start_piece,
            read.end_piece,
            read.piece_length,
            read.absolute_offset,
            read.end_offset,
        );
        if !deliverable && !recovered.iter().any(|hash| hash == &read.info_hash) {
            ops.recover(&read);
            recovered.push(read.info_hash.clone());
        }
        match ops.poll(&mut read) {
            Some(result) => ops.finish(&read, result),
            None => remaining.push(read),
        }
    }
    remaining
}

impl EngineState {
    /// request a fresh session-stats sample. Fire-and-forget —
    /// libtorrent answers with a `session_stats_alert` on the normal alert
    /// queue, which the alert-consumer thread drains into `shared_stats`.
    /// This is the sole producer for the `.stats` Global Rates counters.
    fn refresh_session_stats(&self) {
        self.session.post_stats();
    }

    /// Open a fresh reader-demand window if a `.stats` accessor has fired since
    /// the last look, and report whether one is live now.  `false` means no
    /// consumer for the snapshot: the periodic publish and session-stats
    /// sample are then skipped entirely.
    fn refresh_reader_demand(&mut self) -> bool {
        let observed = self.reader_demand.load(Ordering::Relaxed);
        let now = Instant::now();
        let (seen, until) = advance_reader_demand(
            observed,
            self.seen_reader_demand,
            self.reader_demand_until,
            now,
        );
        self.seen_reader_demand = seen;
        self.reader_demand_until = until;
        reader_demand_is_live(until, now)
    }

    /// Handle one command; returns `true` when the engine should stop.
    fn handle_command(&mut self, cmd: Command) -> bool {
        match cmd {
            Command::EnsureHandle { info, reply } => {
                let _ = reply.send(self.ensure_handle(&info));
            }
            Command::EnsureHandleAsync { info } => {
                let _ = self.ensure_handle(&info);
            }
            Command::ReadFileRange {
                info,
                file_index,
                offset,
                size,
                reply,
            } => {
                self.start_read(info, file_index, offset, size, reply);
            }
            Command::GetPiecesStatus {
                info_hash,
                num_pieces,
                reply,
            } => {
                let _ = reply.send(self.build_pieces_status(&info_hash, num_pieces));
            }
            Command::RemoveHandle { info_hash } => {
                let _ = self.remove_handle(&info_hash);
            }
            Command::MergeTrackers { info } => {
                self.merge_trackers(&info);
            }
            Command::GetTrackers { info_hash, reply } => {
                let result = match self.handles.get(&info_hash) {
                    Some(handle) => handle.trackers(),
                    None => Err(TorrentError::Unknown {
                        code: -1,
                        message: "No handle for info_hash".to_string(),
                    }),
                };
                let _ = reply.send(result);
            }
            Command::PauseTorrentForTest { info_hash } => {
                if let Some(handle) = self.handles.get(&info_hash) {
                    handle.pause_for_test();
                }
            }
            Command::ResumeTorrentForTest { info_hash } => {
                if let Some(handle) = self.handles.get(&info_hash) {
                    handle.clear_error();
                    handle.resume();
                }
            }
            Command::Shutdown => return true,
        }
        false
    }

    /// Ensure a lightweight handle exists for the torrent.
    ///
    /// The handle is added in upload_mode: it connects to trackers and peers
    /// (so peer/seed info is visible immediately) but never requests pieces,
    /// so nothing is downloaded until the first read that needs data.  On that
    /// read, [`Self::read_file_range`] clears the upload_mode flag to switch
    /// the torrent into download mode.
    fn ensure_handle(&mut self, info: &TorrentInfo) -> TorrentResult<()> {
        let info_hash = hex::encode(info.info_hash()?);
        if self.handles.contains_key(&info_hash) {
            return Ok(());
        }

        let pieces_dir = Path::new(&self.cache_dir).join("pieces");
        std::fs::create_dir_all(&pieces_dir).map_err(|e| TorrentError::IoError(e.to_string()))?;
        let torrent_save_dir = pieces_dir.join(&info_hash);
        std::fs::create_dir_all(&torrent_save_dir)
            .map_err(|e| TorrentError::IoError(e.to_string()))?;

        let handle = self
            .session
            .add_torrent_upload_mode(info, &torrent_save_dir)?;

        // Kick the tracker immediately instead of waiting for libtorrent's
        // scheduled first announce.  An idle (upload_mode) handle otherwise
        // announces only when libtorrent next ticks the tracker, so `.stats`
        // can report `Peers: 0 Seeds: 0` after a torrent is added until a
        // read drives the announce through the slow path.  Forcing it here
        // makes peer/seed counts observable right away, with no read.
        if !handle.force_reannounce() {
            tracing::debug!(
                "ensure_handle {}: force_reannounce rejected (non-fatal)",
                info_hash
            );
        }

        let (piece_length, num_pieces) = handle.get_torrent_info()?;
        self.scheduler.init_torrent(
            &info_hash,
            num_pieces as i32,
            piece_length,
            info.total_size(),
        )?;
        // Zero every piece priority in libtorrent.  A freshly added torrent
        // defaults all pieces to libtorrent's `default_priority` (4 = "want"),
        // so the moment the first read clears `upload_mode` the torrent would
        // request *every* piece — a full-file download for a large torrent the
        // instant any byte is read.  `init_torrent` above only records an
        // all-zero baseline in the scheduler; mirror it here so libtorrent
        // requests only the pieces `reader_added` actually elevates (the
        // selective, on-demand download the scheduler is designed to drive).
        // One bulk FFI call, not a per-piece loop: this runs on the single
        // engine command thread, so N round-trips would stall every other
        // torrent's command while a large torrent is added.
        if !handle.set_all_piece_priorities(0) {
            tracing::warn!(
                "ensure_handle {}: failed to zero piece priorities; the first \
                 read may re-request the whole file",
                info_hash
            );
        }
        // The fresh handle announces on its own schedule again, so a verdict
        // left by an earlier handle must not suppress its reads.
        self.sourceless.remove(&info_hash);
        // Record the private flag so that tracker merging can
        // check it without re-parsing the torrent_info on every duplicate
        // add. The flag is immutable for the lifetime of the info_hash.
        self.private_torrents
            .insert(info_hash.clone(), info.is_private());
        self.handles.insert(info_hash, handle);
        Ok(())
    }

    /// Remove a torrent handle from the session and clear its scheduler
    /// state.  Idempotent: a missing info_hash is a no-op.  Called on the
    /// engine thread when the last DB reference to an info_hash is deleted
    /// so the engine stops announcing/seeding a removed torrent
    /// and its handle/scheduler entries do not leak across add/remove cycles.
    fn remove_handle(&mut self, info_hash: &str) -> TorrentResult<()> {
        if let Some(handle) = self.handles.remove(info_hash) {
            // Detaching keeps the handle object alive; dropping it here runs
            // `lt_torrent_handle_destroy`. `remove_files` stays false: C-3.2.8
            // gives cache deletion to `TorrentService::remove_torrent`, which
            // releases this handle first and purges `<pieces>/<info_hash>` only
            // when no other row shares the info_hash.
            drop(self.session.remove_torrent(handle, false));
        }
        self.scheduler.remove_torrent(info_hash);
        self.private_torrents.remove(info_hash);
        self.cold_flights.remove(info_hash);
        self.sourceless.remove(info_hash);
        self.publish_failure_epoch.remove(info_hash);
        self.publish_failure_reannounced.remove(info_hash);
        self.publish_failure_recheck_at.remove(info_hash);
        self.publish_failure_reannounce_at.remove(info_hash);
        Ok(())
    }

    /// Merge trackers from a duplicate-info_hash torrent into the existing
    /// handle, with PT isolation guard. Called when `add_torrent` sees a
    /// duplicate info_hash: the new trackers are deduplicated and merged, then
    /// `force_reannounce` contacts them. **PT isolation**: if either torrent is
    /// `private` (BEP-27), the merge is skipped entirely — private announce URLs
    /// embed passkeys, and merging would leak them across swarms and
    /// cross-pollinate peers. Failures are non-fatal (warn-logged): the row and
    /// handle already exist.
    fn merge_trackers(&mut self, info: &TorrentInfo) {
        let info_hash = match info.info_hash() {
            Ok(h) => hex::encode(h),
            Err(e) => {
                warn!("merge_trackers: failed to get info_hash, skipping: {:?}", e);
                return;
            }
        };

        // PT isolation guard: if the incoming torrent is private,
        // do not merge its trackers into the existing handle.
        let incoming_private = info.is_private();

        // Look up the existing handle. If no handle exists yet, there's
        // nothing to merge into — the handle will be created on first
        // access with this torrent's own trackers.
        let existing_handle = match self.handles.get(&info_hash) {
            Some(h) => h,
            None => {
                // No handle yet — ensure_handle will create one from this
                // torrent's trackers on first access. Nothing to merge.
                return;
            }
        };

        // PT isolation guard: check the existing torrent's private flag.
        // Conservative: if the private flag is somehow missing from the map
        // (shouldn't happen — ensure_handle always populates it), treat as
        // private to avoid risking passkey leakage on an uncertain flag.
        let existing_private = self
            .private_torrents
            .get(&info_hash)
            .copied()
            .unwrap_or(true);

        if incoming_private || existing_private {
            info!(
                "PT isolation (TSI-2277): skipping tracker merge for {} — \
                 private flag on existing={} / incoming={}. \
                 Trackers remain independent; piece cache is shared.",
                info_hash, existing_private, incoming_private
            );
            return;
        }

        // Extract trackers from the incoming torrent.
        let incoming_trackers = match info.trackers() {
            Ok(t) => t,
            Err(e) => {
                warn!(
                    "merge_trackers {}: failed to extract trackers: {:?}",
                    info_hash, e
                );
                return;
            }
        };

        if incoming_trackers.is_empty() {
            // No trackers to merge — nothing to do.
            return;
        }

        // Extract existing trackers from the handle's torrent_info.
        // We use the handle's own tracker list via the FFI.
        let existing_trackers = match existing_handle.trackers() {
            Ok(t) => t,
            Err(e) => {
                warn!(
                    "merge_trackers {}: failed to get existing trackers: {:?}",
                    info_hash, e
                );
                return;
            }
        };

        // Deduplicate by URL, preserving tier information. Existing trackers
        // keep their tier; incoming trackers that are new get their original
        // tier (or a tier higher than any existing to avoid disrupting
        // the announce priority order).
        let mut seen: std::collections::HashSet<String> =
            existing_trackers.iter().map(|t| t.url.clone()).collect();
        let mut merged = existing_trackers.clone();
        for tracker in &incoming_trackers {
            if seen.insert(tracker.url.clone()) {
                merged.push(tracker.clone());
            }
        }

        if merged.len() == existing_trackers.len() {
            // All incoming trackers were duplicates — nothing new to merge.
            return;
        }

        // Replace trackers on the handle and force re-announce.
        if !existing_handle.replace_trackers(&merged) {
            warn!("merge_trackers {}: replace_trackers FFI failed", info_hash);
            return;
        }

        if !existing_handle.force_reannounce() {
            warn!(
                "merge_trackers {}: force_reannounce FFI failed (non-fatal)",
                info_hash
            );
        }

        info!(
            "merge_trackers {}: merged {} new tracker(s) into existing {} (total {})",
            info_hash,
            merged.len() - existing_trackers.len(),
            existing_trackers.len(),
            merged.len()
        );
    }

    /// Begin a read, running only the non-blocking setup here.  A range whose
    /// pieces are already local is served inline; anything that has to wait on
    /// the swarm is parked on [`EngineState::pending_reads`] and polled by the
    /// engine loop, so the engine thread never blocks inside a read and one
    /// sourceless read cannot serialize healthy commands behind its wait
    /// window.
    fn start_read(
        &mut self,
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
        reply: SyncSender<TorrentResult<Vec<u8>>>,
    ) {
        // A read that arrives after the stop request must not run the setup
        // path: `prepare_read` can call into libtorrent (handle creation scans
        // the piece cache) and the engine thread is being joined — the caller
        // is answered with the shutdown abort instead of paying that cost
        // ahead of the exit.
        if self.stopping.load(Ordering::Relaxed) {
            let _ = reply.send(Err(TorrentError::Timeout(
                "shutdown requested, read aborted".to_string(),
            )));
            return;
        }
        let mut prepared = match self.prepare_read(info, file_index, offset, size) {
            Ok(Some(prepared)) => prepared,
            // An empty range (offset past EOF, or a zero-span slice) is a
            // legitimate empty read, not a download failure.
            Ok(None) => {
                let _ = reply.send(Ok(Vec::new()));
                return;
            }
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };

        // A record whose piece has since been published is stale: the final
        // file is the evidence the failure is over, so the record and its
        // incomplete registration are dropped before the range is judged.  A
        // read that trusted them would stop at a piece that is already on
        // disk, truncating a complete crossing read to a short one
        // (C-5.5.4, C-5.5.5).
        for piece_idx in prepared.start_piece..=prepared.end_piece {
            if libtorrent_sys::fault::piece_publish_failed(&prepared.info_hash, piece_idx) {
                if let Some(expected) = prepared.info.piece_size(piece_idx) {
                    let _ = clear_stale_publish_failure_at(
                        &self.store,
                        &prepared.info_hash,
                        piece_idx,
                        expected,
                    );
                }
            }
        }
        // A read whose range still holds a recorded failure answers from what
        // is already published before any recovery runs: a non-empty prefix
        // (or the piece error) is delivered without re-checking, re-announcing,
        // rebuilding or re-demanding the failed piece (C-5.5.7).  Only when
        // there is no answer to deliver does the bounded recovery run.
        let answer_ready = (prepared.start_piece..=prepared.end_piece)
            .find(|&piece| libtorrent_sys::fault::piece_publish_failed(&prepared.info_hash, piece))
            .and_then(|piece_idx| {
                failed_piece_outcome(
                    prepared.start_piece,
                    piece_idx,
                    prepared.piece_length,
                    prepared.absolute_offset,
                    prepared.end_offset,
                    |index| {
                        self.store
                            .read_piece(&PieceStore::piece_key(&prepared.info_hash, index))
                            .ok()
                    },
                )
                .map(|answer| (piece_idx, answer))
            });
        if let Some(answer) = answer_ready.as_ref().map(|(_, answer)| answer) {
            // A non-empty prefix goes out before any recovery: no re-check,
            // re-announce, rebuild or re-demand runs ahead of it (C-5.5.7).
            // Without a prefix (the read starts inside the failed piece, or
            // the failure is ahead of it) the bounded recovery runs below.
            if let Ok(prefix) = answer {
                if !prefix.is_empty() {
                    let _ = reply.send(Ok(prefix.clone()));
                    return;
                }
            }
        }
        // Nothing to hand over yet: this is the read's demand, so a handle an
        // earlier disk error left unusable is replaced before the wait.
        if let Err(e) = self.rebuild_paused_handle(&prepared.info_hash, &prepared.info) {
            let _ = reply.send(Err(e));
            return;
        }
        // The fresh handle starts in checking/allocating; the wait machine
        // judges that state, not the stalled handle's status.
        if let Ok(status) = self
            .handles
            .get(&prepared.info_hash)
            .map_or(Err(()), |handle| handle.status().map_err(|_| ()))
        {
            prepared.status = status;
        }
        // A publication failure anywhere in this torrent pauses libtorrent on
        // the disk error it delivered, which also drops the swarm: unrelated
        // reads then find no peer and wait out their whole window. Keep the
        // torrent running — the failed piece stays unavailable (C-5.5.4) while
        // everything else is still fetched on demand (C-5.5.5).
        self.recover_paused_after_publish_failure(&prepared.info_hash);
        self.rebuild_due_after_publish_failure(&prepared.info_hash);
        // A recorded publish failure is re-demanded when the read actually
        // reaches that piece (the piece-wait branch), not on arrival: demanding
        // it here would re-request the failed piece before the read's own
        // prefix is served, and its failing publish would drop the swarm the
        // prefix still needs (C-5.5.5, C-5.5.7).
        let mut read = PendingRead::new(prepared, reply);
        if is_settling_state(read.status.state) {
            // Wait for the torrent to finish checking/allocating first: both
            // the stale-piece recheck and the local-pieces fast path need a
            // settled bitmask.
            read.phase = ReadPhase::WaitState;
            read.phase_start = Instant::now();
            self.pending_reads.push(read);
            return;
        }

        if let Some(result) = self.after_settling(&mut read) {
            let _ = read.reply.send(result);
            return;
        }
        self.pending_reads.push(read);
    }

    /// Replace a handle an earlier disk error left behind — paused, or resumed
    /// with every peer's reconnect timer armed — so a read that has to wait for
    /// this torrent can reach the swarm again inside a read window.
    ///
    /// Runs only when the read has nothing to hand over: a read that can serve
    /// a published prefix returns before this, so answering never waits on a
    /// rebuild (C-5.5.7).
    fn rebuild_paused_handle(
        &mut self,
        info_hash: &str,
        info: &Arc<TorrentInfo>,
    ) -> TorrentResult<()> {
        let (paused, settling) = match self.handles.get(info_hash) {
            Some(handle) => (
                handle.is_paused(),
                handle
                    .status()
                    .map(|status| is_settling_state(status.state))
                    .unwrap_or(false),
            ),
            None => return Ok(()),
        };
        // A check in progress is the recovery at work, not a detached swarm.
        // Replacing the handle here would cancel that check on every read, so
        // the piece never finishes verifying and never re-downloads.
        if settling {
            self.publish_failure_epoch.remove(info_hash);
            return Ok(());
        }
        if paused || self.publish_failure_epoch.contains_key(info_hash) {
            self.rebuild_handle_after_publish_failure(info_hash, info)?;
            self.publish_failure_epoch.remove(info_hash);
        }
        Ok(())
    }

    /// Recover a torrent from a piece publication failure: clear the disk
    /// error libtorrent paused it on, resume it, and stop wanting the pieces
    /// whose publish failed.
    ///
    /// The pause drops the swarm, so unrelated reads would otherwise spend
    /// their whole discovery window with no peer (C-5.5.5). Worse, a failed
    /// piece that stays wanted is re-requested, fails again and pauses the
    /// torrent once more, so the swarm never stays up. The failed pieces stay
    /// unavailable (C-5.5.4) until a read that needs one clears its record and
    /// demands it again (C-5.5.5, [`Self::note_publish_failure`]).
    fn recover_paused_after_publish_failure(&mut self, info_hash: &str) {
        let failed = libtorrent_sys::fault::failed_pieces(info_hash);
        if failed.is_empty() {
            self.publish_failure_reannounced.remove(info_hash);
            self.publish_failure_recheck_at.remove(info_hash);
            self.publish_failure_reannounce_at.remove(info_hash);
            self.publish_failure_rebuild_at.remove(info_hash);
            self.publish_failure_rebuild_count.remove(info_hash);
            return;
        }
        // The pause that delivered this failure dropped every peer, so an
        // empty-swarm snapshot taken around it is the pause talking, not an
        // absent swarm.  A retry read must probe again instead of inheriting
        // evidence the failure itself created (C-5.5.5, ADR-017).
        self.forget_sourceless_evidence(info_hash);
        let handle = match self.handles.get(info_hash) {
            Some(handle) => handle,
            None => return,
        };
        handle.clear_error();
        handle.resume();
        // The pause announced this peer as stopped, so the tracker dropped it;
        // one announce can also race the seeder's own re-registration, and
        // libtorrent's next interval is far past a read window.  Re-probe on a
        // bounded cadence until the record clears (C-5.5.5).
        let now = Instant::now();
        let due = self
            .publish_failure_reannounce_at
            .get(info_hash)
            .map_or(true, |last| {
                now.saturating_duration_since(*last) >= FOLLOW_UP_REANNOUNCE
            });
        if due {
            let _ = handle.force_reannounce();
            self.publish_failure_reannounce_at
                .insert(info_hash.to_string(), now);
        }
        // The suppression is once per record: doing it every tick would race
        // the retry read's re-demand and re-request a piece that already
        // failed.
        if self
            .publish_failure_reannounced
            .insert(info_hash.to_string())
        {
            for piece_idx in failed {
                self.scheduler.piece_failed(handle, info_hash, piece_idx);
            }
        }
    }

    /// Replace the handle when a recorded publish failure leaves the torrent
    /// running with no peer.
    ///
    /// The pause that delivered the failure armed every peer's reconnect timer,
    /// so resuming and re-announcing cannot bring the seeder back inside a read
    /// window; a fresh handle starts with an empty peer list and reconnects,
    /// which is what lets the same mount fetch the piece again (C-5.5.5).  It
    /// is read-driven and throttled: a read waiting on the torrent asks for the
    /// rebuild, and one rebuild per [`FOLLOW_UP_REBUILD`] window is enough.
    /// Once the read has left `WaitState` it no longer triggers rebuilds: a
    /// second replacement would push the discovery window back again.
    fn rebuild_due_after_publish_failure(&mut self, info_hash: &str) {
        if libtorrent_sys::fault::failed_pieces(info_hash).is_empty() {
            return;
        }
        if self.publish_failure_epoch.contains_key(info_hash) {
            return;
        }
        let peers = self
            .handles
            .get(info_hash)
            .and_then(|handle| handle.status().ok())
            .map(|status| status.num_peers + status.num_seeds)
            .unwrap_or(0);
        if peers > 0 {
            return;
        }
        let now = Instant::now();
        let due = self
            .publish_failure_rebuild_at
            .get(info_hash)
            .map_or(true, |last| {
                now.saturating_duration_since(*last) >= FOLLOW_UP_REBUILD
            });
        if !due {
            return;
        }
        let spent = self
            .publish_failure_rebuild_count
            .get(info_hash)
            .copied()
            .unwrap_or(0);
        if spent >= MAX_FAILURE_REBUILDS {
            return;
        }
        self.publish_failure_rebuild_count
            .insert(info_hash.to_string(), spent + 1);
        self.publish_failure_rebuild_at
            .insert(info_hash.to_string(), now);
        self.publish_failure_epoch
            .insert(info_hash.to_string(), now);
    }

    /// Drop this info_hash's peer-discovery evidence: the "swarm is empty"
    /// verdict and the cold flight built on it.  A publication failure pauses
    /// the torrent and drops the swarm, so a read that arrives while the
    /// failure is still recorded would otherwise fail on a verdict that the
    /// failure produced instead of running its own discovery.
    fn forget_sourceless_evidence(&mut self, info_hash: &str) {
        self.sourceless.remove(info_hash);
        self.cold_flights.remove(info_hash);
    }

    /// Replace the torrent handle after a publication failure.  The disk error
    /// paused the torrent, and that pause arms every known peer's reconnect
    /// timer — `(failcount + 1) * min_reconnect_time`, a minute per failed
    /// attempt by default.  Neither `resume()` nor a re-announce brings the
    /// swarm back inside a read window after that, so the same mount never
    /// reaches its seeder again.  A fresh handle starts with an empty peer
    /// list, announces at once and reconnects; its custom storage re-discovers
    /// the published pieces on disk (C-5.5.5).
    fn rebuild_handle_after_publish_failure(
        &mut self,
        info_hash: &str,
        info: &TorrentInfo,
    ) -> TorrentResult<()> {
        tracing::info!(
            "read_file_range {}: rebuilding the torrent handle to reconnect \
             a swarm the publish failure's pause detached",
            info_hash
        );
        self.remove_handle(info_hash)?;
        self.ensure_handle(info)?;
        Ok(())
    }

    /// Validate a read and collect everything the wait machine needs.  Errors
    /// here mean the read never touched the swarm, so the caller is answered
    /// immediately.  `Ok(None)` is an empty read, also served without touching
    /// the swarm.
    fn prepare_read(
        &mut self,
        info: Arc<TorrentInfo>,
        file_index: i32,
        offset: u64,
        size: u32,
    ) -> TorrentResult<Option<PreparedRead>> {
        self.ensure_handle(&info)?;
        let info_hash = hex::encode(info.info_hash()?);

        // ── Collect handle metadata (scoped borrow) ────────────────────
        let (piece_length, num_pieces, total_size, file_start_offset, file_size, status) = {
            let handle = self
                .handles
                .get(&info_hash)
                .ok_or_else(|| Self::missing())?;
            if !handle.is_valid() {
                return Err(TorrentError::InvalidFile(
                    "Torrent handle is invalid".to_string(),
                ));
            }
            let status = handle.status()?;
            let piece_info = handle.get_file_piece_info(file_index)?;
            let (piece_length, num_pieces) = handle.get_torrent_info()?;
            let file_start_offset = u64::try_from(piece_info.file_offset).map_err(|_| {
                TorrentError::InvalidFile(format!(
                    "file index {file_index} reported a negative offset {}",
                    piece_info.file_offset
                ))
            })?;
            let layout = info.layout().map_err(|error| {
                TorrentError::InvalidFile(format!("torrent file table unavailable: {error}"))
            })?;
            let file_size = layout
                .file_range(file_index)
                .map(|(start, end)| end - start)
                .ok_or_else(|| {
                    TorrentError::InvalidFile(format!(
                        "file index {file_index} is outside the torrent's {} file(s)",
                        layout.file_count()
                    ))
                })?;
            (
                piece_length as u64,
                num_pieces as i32,
                info.total_size(),
                file_start_offset,
                file_size,
                status,
            )
        };

        if num_pieces <= 0 || piece_length == 0 {
            return Err(TorrentError::InvalidFile(format!(
                "Invalid torrent: num_pieces = {}, piece_length = {}",
                num_pieces, piece_length
            )));
        }

        let absolute_offset = file_start_offset.checked_add(offset).ok_or_else(|| {
            TorrentError::InvalidFile("read offset overflows the torrent layout".to_string())
        })?;
        let file_end = file_start_offset.checked_add(file_size).ok_or_else(|| {
            TorrentError::InvalidFile("file end overflows the torrent layout".to_string())
        })?;
        let size = if absolute_offset < file_end {
            std::cmp::min(size as u64, file_end - absolute_offset) as u32
        } else {
            return Ok(None);
        };
        // A zero-length read is served as zero bytes, not as a one-byte
        // download (C-4.1.6). The clamp above can only reach zero when the
        // caller asked for zero bytes, since the offset is inside the file.
        if size == 0 {
            return Ok(None);
        }

        let start_piece = (absolute_offset / piece_length) as i32;
        let end_offset = absolute_offset.checked_add(size as u64).ok_or_else(|| {
            TorrentError::InvalidFile("read end overflows the torrent layout".to_string())
        })?;
        let end_piece = if size > 0 {
            std::cmp::min(((end_offset - 1) / piece_length) as i32, num_pieces - 1)
        } else {
            start_piece
        };
        if start_piece >= num_pieces {
            return Err(TorrentError::InvalidFile(format!(
                "start_piece {} exceeds num_pieces {}",
                start_piece, num_pieces
            )));
        }
        if start_piece > end_piece {
            return Ok(None);
        }

        // Snapshot the records that exist before this read touches anything.
        // A piece registered later in the same read was downloaded for it and
        // is not a cache hit (C-5.3.3: a rebuilt record starts at zero).
        let cached_pieces: HashSet<i32> = match self.store.cache_manager().lock() {
            Ok(cache) => (start_piece..=end_piece)
                .filter(|p| cache.has_piece(&PieceStore::piece_key(&info_hash, *p)))
                .collect(),
            Err(_) => HashSet::new(),
        };

        Ok(Some(PreparedRead {
            info,
            file_index,
            offset,
            size,
            info_hash,
            piece_length,
            num_pieces,
            total_size,
            absolute_offset,
            end_offset,
            start_piece,
            end_piece,
            cached_pieces,
            status,
        }))
    }

    /// Continue a read whose torrent has settled: recheck stale piece bits when
    /// any exist, otherwise serve from local pieces or park it in a swarm-wait
    /// phase.  Returns `Some(result)` when the read finishes here.
    fn after_settling(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        // Record every stale piece in the read's range as this read's cache
        // evidence: their data was in the cache and is gone, so the read has to
        // re-download them.  All of them, not just the first — the recheck
        // below clears every missing piece's bit at once, so a piece the read
        // has not reached yet could never be re-detected afterwards.  The
        // evidence only counts at timeout for the piece the read is blocked on
        // (see `classify_read_stall`).
        let stale_pieces = self.stale_pieces_in_range(
            &read.info_hash,
            read.start_piece,
            read.end_piece,
            read.piece_length,
            read.num_pieces,
            read.total_size,
        );
        if !stale_pieces.is_empty() {
            for piece_idx in stale_pieces {
                // The piece's record is gone even though the read arrived when
                // it existed; the re-download creates a new one, so this read
                // cannot be one of its hits.
                read.cached_pieces.remove(&piece_idx);
                read.record_stale_piece(piece_idx);
            }
            tracing::info!(
                "read_file_range: stale libtorrent piece state detected for \
                 info_hash={}, forcing recheck to clear bits for pieces {}-{}",
                read.info_hash,
                read.start_piece,
                read.end_piece
            );
            if !self.start_recheck(read) {
                return self.begin_waiting(read);
            }
            return None;
        }
        self.begin_waiting(read)
    }

    /// Start a `force_recheck` to clear stale `have_piece` bits (set but the
    /// piece file is missing or truncated) and park the read in the recheck
    /// phase.  Returns false when the recheck could not be started.
    fn start_recheck(&mut self, read: &mut PendingRead) -> bool {
        let recheck_started = self
            .handles
            .get(&read.info_hash)
            .map(|h| {
                // A disk error (a failed publish, or a failed serve) leaves
                // libtorrent paused on that error. `force_recheck` clears the
                // error but not the pause, and a paused torrent never starts
                // the check it queues: it would sit in `CheckingFiles` until
                // the read window elapses. Resume first so the check can run.
                h.clear_error();
                h.resume();
                h.force_recheck()
            })
            .unwrap_or(false);
        if !recheck_started {
            tracing::warn!(
                "force_recheck failed for info_hash={}; stale bits may persist",
                read.info_hash
            );
            return false;
        }
        read.phase = ReadPhase::Recheck;
        read.phase_start = Instant::now();
        read.phase_deadline = read.phase_start
            + Duration::from_secs(std::cmp::min(self.read_timeout_secs, RECHECK_WAIT_CAP_SECS));
        read.saw_checking = false;
        true
    }

    /// Serve a read from local pieces when possible, or against a recent
    /// probe's sourceless verdict when the swarm is still empty; otherwise
    /// apply the reader priority gradient and park it in a swarm-wait phase.
    /// Returns `Some(result)` when the read finished here.
    ///
    /// The verdict is applied before the gradient is registered: an inheriting
    /// read fails fast, and `reader_added` scales with torrent size and exists
    /// only to drive a download it would never start.
    fn begin_waiting(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        // A fully-cached read must not run the download machinery:
        // `reader_added`/`publish_snapshot`/`release_reader` scale with torrent
        // size and exist only to drive a download.  For a cached range their
        // per-read FFI overhead made byte-granular reads (`dd bs=1`) slow, so
        // read straight from the piece store.
        if self.all_pieces_local(
            &read.info_hash,
            read.start_piece,
            read.end_piece,
            read.piece_length,
            read.num_pieces,
            read.total_size,
        ) {
            return Some(self.read_from_disk(
                &read.info_hash,
                read.start_piece,
                read.end_piece,
                read.piece_length,
                read.num_pieces,
                read.total_size,
                read.absolute_offset,
                read.end_offset,
                read.size,
                &read.cached_pieces,
            ));
        }

        // A recent probe's verdict (see [`SourcelessSwarm`]) stands in for this
        // read's own discovery window: the read inherits the probe's outcome
        // instead of re-spending the window, which is what keeps a whole-file
        // `cat` — one read per FUSE chunk — from paying a window per chunk.
        if self.sourceless.contains_key(&read.info_hash) {
            // Only a live status read can tell whether the verdict still speaks
            // for the swarm: the read may have sat in the settle/recheck phases
            // while a peer or seed connected, which spends the verdict.  The
            // verdict is applied only on that fresh snapshot — a read that
            // cannot take one runs the normal discovery instead of inheriting
            // from last-known counts.
            let snapshot = self
                .handles
                .get(&read.info_hash)
                .and_then(|h| h.status().ok());
            if let Some(status) = &snapshot {
                read.status = status.clone();
            }
            let now = Instant::now();
            let inherited = match self.sourceless.get_mut(&read.info_hash) {
                Some(verdict)
                    if snapshot.is_some()
                        && swarm_is_empty(read.status.num_peers, read.status.num_seeds)
                        && verdict.is_live(now) =>
                {
                    Some((verdict.elapsed, verdict.take_reannounce(now)))
                }
                _ => None,
            };
            if let Some((elapsed, is_reannounce_due)) = inherited {
                // This read does not wait, so nothing else drives discovery
                // while the verdict suppresses it: keep the probe's own
                // announce cadence, which is what lets a seeder that joined
                // after the probe be found by a later read.
                if is_reannounce_due {
                    if let Some(handle) = self.handles.get(&read.info_hash) {
                        if !handle.force_probe_reannounce() {
                            tracing::debug!(
                                "read_file_range {}: probe re-announce rejected (non-fatal)",
                                read.info_hash
                            );
                        }
                    }
                }
                // The verdict stands in for the discovery window, not for the
                // data: pieces this read already holds are still served, as the
                // short read `read_timed_out` builds from the prefix.  The
                // range-wide check above is false as soon as one piece of the
                // range is missing, so advance `current_piece` past the locally
                // available prefix first — otherwise a read that spans a cached
                // prefix and missing pieces reports zero bytes for data it has.
                while read.current_piece <= read.end_piece
                    && self.piece_is_local(
                        &read.info_hash,
                        read.current_piece,
                        read.piece_length,
                        read.num_pieces,
                        read.total_size,
                    )
                {
                    read.current_piece += 1;
                }
                read.is_peer_wait_exhausted = true;
                read.peer_wait_elapsed = elapsed;
                // Settle from the same snapshot the verdict was applied on
                // (C-4.3.3/C-4.3.7): a second live read could already report a
                // seed that connected in between and classify the read as a
                // slow swarm that never spent a window — the family whose
                // advice does not name the discovery window's binding cap.
                return Some(self.read_timed_out(
                    read,
                    read.current_piece,
                    Duration::ZERO,
                    snapshot.as_ref(),
                ));
            }
            // Spent — a peer or seed is present, or the verdict aged out — so
            // this read runs its own discovery or download from here.  The
            // status refresh above already routed it (see the swarm check
            // below).
            self.sourceless.remove(&read.info_hash);
        }

        // ReaderAdded: elevate priority for this read.  Publish immediately so
        // `.stats` reflects the elevated priorities while the read is parked —
        // the old inline path published here because the engine blocked until
        // `release_reader` reset them, leaving `.stats` permanently all-`[]`.
        // The returned id is what releases *this* reader: a concurrent read on
        // the same torrent holds its own, so neither can release the other's.
        let reader_id = {
            let handle = match self.handles.get(&read.info_hash) {
                Some(h) => h,
                None => return Some(Err(Self::missing())),
            };
            match self.scheduler.reader_added(
                handle,
                &read.info,
                read.file_index,
                read.offset,
                read.size,
                &self.store,
            ) {
                Ok(id) => Some(id),
                Err(e) => {
                    tracing::warn!("read_file_range: reader_added failed: {:?}", e);
                    None
                }
            }
        };
        read.reader_id = reader_id;
        self.publish_snapshot();

        // Switch to download mode: the gradient above is already applied, so
        // clearing upload_mode lets libtorrent start requesting those pieces
        // from the peers it is already connected to.  This is the only clear —
        // the flag is never re-armed, see `UPLOAD_MODE_FLAG`.
        {
            let handle = match self.handles.get(&read.info_hash) {
                Some(h) => h,
                None => return Some(Err(Self::missing())),
            };
            if !handle.unset_flags(UPLOAD_MODE_FLAG) {
                tracing::warn!(
                    "read_file_range: failed to clear upload_mode for {}",
                    read.info_hash
                );
            }
        }
        self.publish_snapshot();

        // With zero connected peers/seeds, kick the swarm immediately: after a
        // delete + re-add the fresh handle's first announce can land outside
        // the tracker's min-interval, timing out an otherwise-healthy read.
        // (A live verdict would have ended this read above, so it probes.)
        if swarm_is_empty(read.status.num_peers, read.status.num_seeds) {
            self.enter_peer_wait(read);
        } else {
            self.enter_piece_wait(read);
        }
        None
    }

    /// Effective peer-discovery window for this engine:
    /// [`peer_discovery_window_secs`] over the waits and cap this engine was
    /// built with.
    fn peer_discovery_window_secs(&self) -> u64 {
        peer_discovery_window_secs(
            self.read_timeout_secs,
            self.peer_discovery_wait_secs,
            self.peer_wait_cap_secs,
        )
    }

    /// Park a read in the peer-discovery phase: the swarm looked empty, so
    /// attach it to the info_hash's shared cold flight (creating the flight and
    /// kicking one re-announce when it is the first reader of this cold
    /// period) and give peers a bounded window to appear.
    fn enter_peer_wait(&mut self, read: &mut PendingRead) {
        let window_secs = self.peer_discovery_window_secs();
        let window = Duration::from_secs(window_secs);
        // A flight whose window already elapsed is stale — attaching to it
        // would fail this read on its first poll, and only libtorrent's own
        // announce schedule could ever refresh the swarm.  Retire it so this
        // read probes again (a fresh `force_reannounce` + a fresh window); the
        // window's own expiry retires flights on the normal path, so this
        // guards a flight left behind by any other exit.
        if self
            .cold_flights
            .get(&read.info_hash)
            .map(|flight| flight.is_expired(Instant::now()))
            .unwrap_or(false)
        {
            self.cold_flights.remove(&read.info_hash);
        }
        if !self.cold_flights.contains_key(&read.info_hash) {
            // One line per cold flight (not per read, not per piece): the
            // wait itself is otherwise silent for its whole window, which reads
            // as a hang in the daemon log.
            tracing::info!(
                "read_file_range {}: swarm empty — waiting up to {}s for a \
                 peer to appear (peer discovery)",
                read.info_hash,
                window_secs
            );
            // First cold reader of this info_hash: kick the swarm once.  A
            // concurrent reader attaching below must not re-announce — the
            // flight already covers discovery for the whole torrent.
            if let Some(handle) = self.handles.get(&read.info_hash) {
                if !handle.force_probe_reannounce() {
                    tracing::debug!(
                        "read_file_range {}: probe re-announce rejected (non-fatal)",
                        read.info_hash
                    );
                }
            }
            self.cold_flights.insert(
                read.info_hash.clone(),
                ColdFlight::new(Instant::now(), window),
            );
        }
        let flight = self
            .cold_flights
            .get(&read.info_hash)
            .expect("cold flight was just created");
        read.phase = ReadPhase::PeerWait;
        read.phase_start = flight.started;
        read.phase_deadline = flight.deadline;
    }

    /// Park a read in the piece-wait phase: set piece deadlines for every piece
    /// not truly available, then wait for them to arrive.
    fn enter_piece_wait(&mut self, read: &mut PendingRead) {
        // `have_piece` can be stale (true but file purged or truncated).  Only
        // skip the deadline for pieces that are truly available — `have_piece`
        // true AND the file on disk reaches the expected size.  Stale pieces
        // still need a deadline so libtorrent re-requests them.
        if let Some(handle) = self.handles.get(&read.info_hash) {
            let mut rank = 0i32;
            for piece_idx in read.start_piece..=read.end_piece {
                let piece_key = PieceStore::piece_key(&read.info_hash, piece_idx);
                let expected = PieceStore::expected_piece_size(
                    piece_idx,
                    read.piece_length,
                    read.num_pieces,
                    read.total_size,
                );
                let truly_available = handle.have_piece(piece_idx)
                    && !self.store.has_stale_piece(&piece_key, expected);
                // A recorded publish failure is re-fetched only by the read
                // that answers it (C-5.5.5); a deadline here would pull it back
                // into the download and re-pause the swarm (C-6.3.3).
                let failed =
                    libtorrent_sys::fault::piece_publish_failed(&read.info_hash, piece_idx);
                if !truly_available && !failed {
                    // Order the range instead of giving every piece the same
                    // zero deadline: equal deadlines let libtorrent fetch the
                    // failed piece before the readable prefix (C-6.3.3).
                    handle.set_piece_deadline(piece_idx, rank.saturating_mul(100));
                    rank = rank.saturating_add(1);
                }
            }
        }
        read.has_seeder = read.status.num_seeds > 0;
        read.piece_wait_start = Instant::now();
        read.phase = ReadPhase::PieceWait;
    }

    /// Poll one parked read by a single step.  Returns `Some(result)` when the
    /// read terminates here (success, short read, or error); `None` keeps it
    /// parked for the next iteration.
    fn poll_read(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        if !self.handles.contains_key(&read.info_hash) {
            return Some(Err(Self::missing()));
        }
        // Answering comes before any recovery: a read that can hand over a
        // published prefix or its piece error does so without waiting on a
        // rebuild, a re-check, a re-announce or a re-demand (C-5.5.7).
        // A known-failed piece outranks every wait. Its data is unavailable
        // until a later publish succeeds (C-5.5.4, C-5.5.7), so the read must
        // answer with the piece error that becomes `EIO` instead of spending a
        // state or swarm window that would surface as a discovery timeout —
        // and the torrent is paused on the disk error a failed publish left
        // behind, so the wait would never finish on its own.
        if let Some(piece_idx) = (read.start_piece..=read.end_piece)
            .find(|&piece| libtorrent_sys::fault::piece_publish_failed(&read.info_hash, piece))
        {
            // A later publish of that piece leaves a complete file at the
            // final path; the record and the incomplete registration are then
            // stale evidence, not a failure this read has to answer.  The
            // published file is the evidence the failure is over, so the piece
            // is served from disk instead of waiting for another download.
            if self.clear_stale_publish_failure(read, piece_idx) {
                // The piece is registered complete and queued for the disk
                // read; fall through to the phase poll that consumes it.
            } else if let Some(answer) = self.failed_piece_answer(read, piece_idx) {
                // C-5.5.7: whichever side of the failed piece the request
                // starts on, a serviceable answer is handed over at once — the
                // piece error when it starts inside it, the contiguous
                // published prefix when it starts before it.  A non-empty
                // prefix triggers nothing else: re-checking, rebuilding or
                // re-demanding the failed piece here would re-pause the swarm
                // the prefix was just served from.
                if answer.is_err() {
                    self.note_publish_failure(&read.info_hash, piece_idx);
                }
                return Some(answer);
            }
        }
        // A pause (or an answered publish failure, whose pause armed the peer
        // reconnect timers) can leave the handle unable to reach the swarm
        // again: rebuild it and let the wait machine run on the fresh one.
        if self
            .handles
            .get(&read.info_hash)
            .is_some_and(|handle| handle.is_paused())
            || self.publish_failure_epoch.contains_key(&read.info_hash)
        {
            match self.rebuild_handle_after_publish_failure(&read.info_hash, &read.info) {
                Ok(()) => {
                    self.publish_failure_epoch.remove(&read.info_hash);
                    // Keep the read's progress: the rebuild gives it a fresh
                    // swarm, not a restart.  The fresh handle's priorities are
                    // zeroed, so its demand is registered again, and pieces
                    // that already have complete data stay at priority 0 so
                    // they are served from the cache (C-5.5.4).
                    read.reader_id = None;
                    if let Some(handle) = self.handles.get(&read.info_hash) {
                        match self.scheduler.reader_added(
                            handle,
                            &read.info,
                            read.file_index,
                            read.offset,
                            read.size,
                            &self.store,
                        ) {
                            Ok(id) => read.reader_id = Some(id),
                            Err(e) => {
                                tracing::warn!("reader_added after rebuild failed: {:?}", e);
                            }
                        }
                        for piece_idx in read.start_piece..=read.end_piece {
                            let key = PieceStore::piece_key(&read.info_hash, piece_idx);
                            if self
                                .store
                                .cache_manager()
                                .lock()
                                .map(|c| {
                                    PieceStore::is_piece_complete_in_cache(
                                        &c,
                                        &key,
                                        piece_idx,
                                        read.piece_length,
                                        read.num_pieces,
                                        read.total_size,
                                    )
                                })
                                .unwrap_or(false)
                            {
                                handle.set_piece_priority(piece_idx, 0);
                            }
                        }
                    }
                    read.phase_start = Instant::now();
                    read.piece_wait_start = Instant::now();
                }
                Err(e) => return Some(Err(e)),
            }
            return None;
        }

        if matches!(read.phase, ReadPhase::WaitState) {
            self.rebuild_due_after_publish_failure(&read.info_hash);
        }

        match read.phase {
            ReadPhase::WaitState => self.poll_wait_state(read),
            ReadPhase::Recheck => self.poll_recheck(read),
            ReadPhase::PeerWait => self.poll_peer_wait(read),
            ReadPhase::PieceWait => self.poll_piece_wait(read),
        }
    }

    /// Record that a read met a piece whose publication failed and re-demand
    /// the piece on the current handle (C-5.5.5).
    ///
    /// Every read that meets the record is a fresh demand: it must clear the
    /// disk error, resume the torrent, put a rebuilt handle back into download
    /// mode and give the piece a positive priority, or no later publish can
    /// ever clear the record.  A handle rebuilt after the failure is re-added
    /// in upload_mode with every piece priority zeroed, and the read that meets
    /// the record answers before the reader gradient is applied, so without
    /// this the piece is never requested again (AC-38).  The swarm half —
    /// re-announce and re-check — stays on a bounded cadence instead: the
    /// failure record is not consumed here, so a later read gets the same
    /// answer and a successful publish clears it.
    fn note_publish_failure(&mut self, info_hash: &str, piece_idx: i32) {
        // The pause's empty-swarm evidence is void (C-5.5.5).
        self.forget_sourceless_evidence(info_hash);
        let handle = match self.handles.get(info_hash) {
            Some(handle) => handle,
            None => return,
        };
        handle.clear_error();
        handle.resume();
        // A handle rebuilt after an earlier failure is re-added in upload_mode;
        // clearing the flag is what lets it request pieces at all.  The flag is
        // never re-armed (see `UPLOAD_MODE_FLAG`).
        if !handle.unset_flags(UPLOAD_MODE_FLAG) {
            tracing::debug!(
                "read_file_range {}: failed to clear upload_mode for the failed piece",
                info_hash
            );
        }
        // The re-demand is what keeps the retry alive (C-5.5.5): the scheduler
        // lifts its suppression and writes a positive priority, and keeps the
        // piece wanted across recomputes until it is ready or fails again.
        self.scheduler.piece_retry(handle, info_hash, piece_idx);
        let now = Instant::now();
        let announce_due = self
            .publish_failure_reannounce_at
            .get(info_hash)
            .is_none_or(|last| now.saturating_duration_since(*last) >= FOLLOW_UP_REANNOUNCE);
        if announce_due {
            let _ = handle.force_reannounce();
            self.publish_failure_reannounce_at
                .insert(info_hash.to_string(), now);
        }
        // C-5.5.4: a failed publish must leave the piece neither complete nor
        // locally available.  libtorrent can still hold its have-bit (the
        // blocks were written), so without a recheck it never asks for the data
        // again and the publish never retries.  One recheck per window is
        // enough; its out-of-band priority reset needs the one-shot rewrite.
        let recheck_due = self
            .publish_failure_recheck_at
            .get(info_hash)
            .is_none_or(|last| now.saturating_duration_since(*last) >= FOLLOW_UP_REBUILD);
        if recheck_due {
            let _ = handle.force_recheck();
            self.publish_failure_recheck_at
                .insert(info_hash.to_string(), now);
            self.scheduler.mark_priorities_dirty(info_hash);
        }
    }

    /// Answer a read at a piece whose publication failed (C-5.5.4 as ruled on
    /// 2026-12-12): a read that starts inside the failed piece is the piece
    /// error, and one that starts before it is the contiguous published
    /// prefix.  `None` means the prefix is empty, so the read stays parked and
    /// the C-4.2 wait windows judge it while the prefix fills in.
    fn failed_piece_answer(
        &self,
        read: &PendingRead,
        piece_idx: i32,
    ) -> Option<TorrentResult<Vec<u8>>> {
        let store = &self.store;
        failed_piece_outcome(
            read.start_piece,
            piece_idx,
            read.piece_length,
            read.absolute_offset,
            read.end_offset,
            |index| {
                store
                    .read_piece(&PieceStore::piece_key(&read.info_hash, index))
                    .ok()
            },
        )
    }

    /// Forget a recorded publication failure whose piece has since been
    /// published, and return whether the record was stale.
    ///
    /// A later write that completes publishes the piece with one rename, so
    /// the final path then holds a regular file of exactly the piece's
    /// expected size.  The failure record and the cache's incomplete
    /// registration describe a state the piece has left; a read that trusted
    /// them would answer `EIO` on every retry even though the data is on disk
    /// (C-5.5.4, C-5.5.5).  The record stays unverified, so the read still
    /// verifies the bytes before serving them.
    fn clear_stale_publish_failure(&mut self, read: &mut PendingRead, piece_idx: i32) -> bool {
        let Some(expected) = read.info.piece_size(piece_idx) else {
            return false;
        };
        // The published file is the evidence the failure is over: register the
        // piece complete (which also drops the `.incomplete` registration) and
        // hand it to this read's disk path.  Re-requesting it would download a
        // piece that is already on disk (C-5.5.4).
        match clear_stale_publish_failure_at(&self.store, &read.info_hash, piece_idx, expected) {
            Some(registered) => {
                if registered {
                    read.cached_pieces.insert(piece_idx);
                }
                true
            }
            None => false,
        }
    }

    /// Poll a read waiting for the torrent to leave a checking/allocating
    /// state.
    fn poll_wait_state(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        if self.stopping.load(Ordering::Relaxed) {
            return Some(Err(TorrentError::Timeout(
                "shutdown requested, read aborted".to_string(),
            )));
        }
        let max_wait_secs = self.read_timeout_secs;
        if read.phase_start.elapsed().as_secs() > max_wait_secs {
            return Some(Err(TorrentError::Timeout(format!(
                "Torrent stuck in state {:?} for {} seconds",
                read.status.state, max_wait_secs
            ))));
        }
        let status = self.handles.get(&read.info_hash).map(|h| h.status());
        match status {
            Some(Ok(s)) => {
                let is_settling = is_settling_state(s.state);
                read.status = s;
                if is_settling {
                    self.kick_paused_settling(read);
                    // A rebuilt handle spends time in checking/allocating; that
                    // phase is not the read's discovery window, so its clock
                    // starts on entry.  One fixed deadline, not a per-tick
                    // reset, so a torrent that never leaves checking still
                    // releases the read and its reader demand (C-4.2).
                    if !read.settle_rebased {
                        read.settle_rebased = true;
                        read.phase_start = Instant::now();
                    }
                    None
                } else {
                    read.settle_rebased = false;
                    self.after_settling(read)
                }
            }
            // A failed status read keeps the last known state, as the inline
            // wait loop did.
            _ => None,
        }
    }

    /// Resume a torrent that libtorrent paused while it sits in a settling
    /// state. `force_recheck` clears the error but not a pause that lands after
    /// its check is queued (a second failed publish, for example), and these
    /// handles are added without automatic management, so nothing else would
    /// ever start the queued check: the torrent would report `CheckingFiles`
    /// until the read window elapses on every attempt. Throttled because the
    /// engine polls parked reads far faster than libtorrent needs.
    fn kick_paused_settling(&self, read: &mut PendingRead) {
        const KICK_INTERVAL: Duration = Duration::from_millis(250);
        if read.settle_kick_at.elapsed() < KICK_INTERVAL {
            return;
        }
        if let Some(handle) = self.handles.get(&read.info_hash) {
            handle.resume();
        }
        read.settle_kick_at = Instant::now();
    }

    /// Poll a read waiting for a `force_recheck` to finish.  Falls through to
    /// the normal slow path once the recheck completes (or its cap elapses) —
    /// the recheck only clears stale bits; the read still has to fetch the
    /// piece.
    fn poll_recheck(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        if self.stopping.load(Ordering::Relaxed) {
            return Some(Err(TorrentError::Timeout(
                "shutdown requested, read aborted".to_string(),
            )));
        }
        if Instant::now() >= read.phase_deadline {
            tracing::warn!(
                "force_recheck did not finish within {:?} for info_hash={}",
                read.phase_deadline
                    .saturating_duration_since(read.phase_start),
                read.info_hash
            );
            return self.finish_recheck(read);
        }
        let status = self.handles.get(&read.info_hash).map(|h| h.status());
        match status {
            Some(Ok(s)) => {
                if is_settling_state(s.state) {
                    read.saw_checking = true;
                    self.kick_paused_settling(read);
                    None
                } else if read.saw_checking {
                    // We observed the checking state and it has now ended — the
                    // recheck is truly complete.
                    self.finish_recheck(read)
                } else if self
                    .stale_pieces_in_range(
                        &read.info_hash,
                        read.start_piece,
                        read.end_piece,
                        read.piece_length,
                        read.num_pieces,
                        read.total_size,
                    )
                    .is_empty()
                {
                    // The recheck cleared the stale bits even though the poll
                    // never saw a settling state (a small torrent rechecks
                    // faster than the poll).  This is the condition the recheck
                    // actually exists for, so it avoids the fixed 2s fallback.
                    self.finish_recheck(read)
                } else if read.phase_start.elapsed() > Duration::from_secs(2) {
                    // No checking state observed after 2s — the recheck may
                    // have completed instantly (unlikely) or failed to start.
                    // Fall through; the safety nets in `all_pieces_local` and
                    // the piece wait catch any remaining stale bits.
                    tracing::warn!(
                        "force_recheck: no checking state observed for \
                         info_hash={} after 2s, proceeding",
                        read.info_hash
                    );
                    self.finish_recheck(read)
                } else {
                    None
                }
            }
            // `status()` failed — proceed, as the inline wait did.
            _ => self.finish_recheck(read),
        }
    }

    /// Transition a read out of the recheck phase: mark the torrent's piece
    /// priorities dirty (the recheck reset libtorrent's priorities out-of-band,
    /// so the next `recompute` must rewrite them once) and fall through to the
    /// normal download path.
    fn finish_recheck(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        self.scheduler.mark_priorities_dirty(&read.info_hash);
        if read.reader_id.is_some() {
            // The read registered its reader before the recheck (a stale piece
            // surfaced mid-wait).  Recompute — the dirty flag forces a full
            // rewrite, re-elevating the cleared pieces — and re-enter the
            // piece wait without double-adding a reader.
            if let Some(handle) = self.handles.get(&read.info_hash) {
                self.scheduler
                    .recompute(handle, &read.info_hash, &self.store);
            }
            self.enter_piece_wait(read);
            return None;
        }
        self.begin_waiting(read)
    }

    /// Poll a read probing an empty-looking swarm for a peer or seeder.
    fn poll_peer_wait(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        if self.stopping.load(Ordering::Relaxed) {
            return Some(Err(TorrentError::Timeout(
                "shutdown requested, read aborted".to_string(),
            )));
        }

        if Instant::now() >= read.phase_deadline {
            // Final status refresh before declaring the swarm empty: a peer or
            // seeder that connected during the last poll window must not be
            // treated as absent.  A late leecher (`num_peers > 0, num_seeds ==
            // 0`) still gets the regular no-seeder piece-wait window instead of
            // a zero-second `NoPeers`.
            match self.handles.get(&read.info_hash).map(|h| h.status()) {
                Some(Ok(s)) => {
                    read.is_peer_wait_exhausted = swarm_is_empty(s.num_peers, s.num_seeds);
                    read.status = s;
                    self.publish_snapshot();
                }
                // A status read that fails during discovery is not itself the
                // read's outcome: keep the last known swarm state and let the
                // window expire, which classifies the stall as `NoPeers`
                // (`ENODATA`). Aborting here surfaced a transient FFI failure
                // as `EIO` before the discovery window had elapsed.
                Some(Err(e)) => {
                    tracing::debug!(
                        "read_file_range {}: status unavailable at discovery deadline: {:?}",
                        read.info_hash,
                        e
                    );
                    read.is_peer_wait_exhausted =
                        swarm_is_empty(read.status.num_peers, read.status.num_seeds);
                }
                None => return Some(Err(Self::missing())),
            }
            // The window elapsed: retire the flight so the next read of this
            // info_hash starts a fresh one — a new `force_reannounce` and a new
            // window.  A seeder that came online after the probe is then
            // discoverable by a retry; retaining the expired flight instead
            // would fail every later read instantly and leave discovery to
            // libtorrent's own (possibly minutes-long) announce schedule.
            self.cold_flights.remove(&read.info_hash);
            let now = Instant::now();
            read.peer_wait_elapsed = now.saturating_duration_since(read.phase_start);
            if read.is_peer_wait_exhausted {
                // Record the probe's verdict for the reads that follow it: with
                // the swarm still empty they inherit it instead of each
                // re-opening a cold flight and re-spending this window (see
                // [`SourcelessSwarm`]).
                if libtorrent_sys::fault::failed_pieces(&read.info_hash).is_empty() {
                    self.sourceless.insert(
                        read.info_hash.clone(),
                        SourcelessSwarm::new(
                            now,
                            Duration::from_secs(self.peer_discovery_window_secs()),
                            read.peer_wait_elapsed,
                        ),
                    );
                } else {
                    // A recorded publication failure paused the torrent and
                    // dropped every peer; this empty snapshot is not evidence
                    // about the swarm, so the retry read keeps probing
                    // (C-5.5.5, ADR-017).
                    self.sourceless.remove(&read.info_hash);
                }
            } else {
                // A peer or seed arrived inside the window, so no verdict.
                self.sourceless.remove(&read.info_hash);
            }
            tracing::info!(
                "read_file_range {}: peer discovery window elapsed; entering \
                 piece-wait after {}s",
                read.info_hash,
                read.peer_wait_elapsed.as_secs()
            );
            self.enter_piece_wait(read);
            return None;
        }

        // Keep the global `Connected:` counter fresh while the read is parked.
        self.refresh_session_stats();
        let status = self.handles.get(&read.info_hash).map(|h| h.status());
        match status {
            Some(Ok(s)) => {
                let has_swarm = s.num_peers > 0 || s.num_seeds > 0;
                read.status = s;
                // Refresh the shared snapshot so `.stats` shows peers/seeds as
                // they connect during the peer-wait phase.
                self.publish_snapshot();
                if has_swarm {
                    self.cold_flights.remove(&read.info_hash);
                    self.sourceless.remove(&read.info_hash);
                    read.peer_wait_elapsed =
                        Instant::now().saturating_duration_since(read.phase_start);
                    tracing::info!(
                        "read_file_range {}: peer discovered; entering \
                         piece-wait after {}s",
                        read.info_hash,
                        read.peer_wait_elapsed.as_secs()
                    );
                    self.enter_piece_wait(read);
                    return None;
                }
            }
            Some(Err(e)) => {
                tracing::debug!(
                    "read_file_range {}: status unavailable while waiting for a peer: {:?}",
                    read.info_hash,
                    e
                );
            }
            None => return Some(Err(Self::missing())),
        }

        // Nobody connected yet — re-announce on the flight's quarter-window
        // cadence so a seeder that came online mid-window is still discovered.
        // The flight owns the re-announce, so the reads sharing it produce
        // one, not one each.
        let due = self
            .cold_flights
            .get_mut(&read.info_hash)
            .map(|flight| flight.take_reannounce(Instant::now()))
            .unwrap_or(false);
        if due {
            if let Some(handle) = self.handles.get(&read.info_hash) {
                handle.force_probe_reannounce();
            }
        }
        None
    }

    /// Poll a read waiting for its pieces to arrive.
    fn poll_piece_wait(&mut self, read: &mut PendingRead) -> Option<TorrentResult<Vec<u8>>> {
        if self.stopping.load(Ordering::Relaxed) {
            return Some(Err(TorrentError::Timeout(
                "shutdown requested, read aborted".to_string(),
            )));
        }

        // Consume every piece that has become available, then wait on the first
        // one that has not — the old inline inner loop, minus the sleep on the
        // engine thread.
        loop {
            // A record dropped since the request arrived (an eviction while
            // this read waits) cannot serve the rest of it: drop it from the
            // hit candidates so the rebuilding read is not counted as a hit.
            if !read.cached_pieces.is_empty() {
                let info_hash = read.info_hash.clone();
                if let Ok(cache) = self.store.cache_manager().lock() {
                    read.cached_pieces
                        .retain(|p| cache.has_piece(&PieceStore::piece_key(&info_hash, *p)));
                }
            }
            let piece_idx = read.current_piece;
            if piece_idx > read.end_piece {
                return Some(self.read_from_disk(
                    &read.info_hash,
                    read.start_piece,
                    read.end_piece,
                    read.piece_length,
                    read.num_pieces,
                    read.total_size,
                    read.absolute_offset,
                    read.end_offset,
                    read.size,
                    &read.cached_pieces,
                ));
            }

            let have = self
                .handles
                .get(&read.info_hash)
                .map(|h| h.have_piece(piece_idx))
                .unwrap_or(false);
            // `have_piece` can be stale: the bit says complete but the file
            // was purged or truncated.  Such a piece cannot be re-downloaded
            // until a recheck clears the bit (libtorrent skips pieces it
            // already has), so detect it here and recheck instead of stalling
            // the piece-wait window.
            let stale = if have {
                let piece_key = PieceStore::piece_key(&read.info_hash, piece_idx);
                let expected = PieceStore::expected_piece_size(
                    piece_idx,
                    read.piece_length,
                    read.num_pieces,
                    read.total_size,
                );
                self.store.has_stale_piece(&piece_key, expected)
            } else {
                false
            };
            let have_valid = have && !stale;
            let cached = {
                let piece_key = PieceStore::piece_key(&read.info_hash, piece_idx);
                let cache = self.store.cache_manager();
                cache
                    .lock()
                    .map(|c| {
                        PieceStore::is_piece_complete_in_cache(
                            &c,
                            &piece_key,
                            piece_idx,
                            read.piece_length,
                            read.num_pieces,
                            read.total_size,
                        )
                    })
                    .unwrap_or(false)
            };
            self.metrics.record_poll(have_valid || cached);
            if have_valid || cached {
                // Defer registration to `read_from_disk`: eager `register_piece`
                // credits the cache size and can LRU-evict this just-downloaded
                // piece before `read_from_disk` reads it, re-triggering the
                // stale-bit recheck.
                read.current_piece += 1;
                continue;
            }

            // A piece whose publication failed is not available until a later
            // publish succeeds (C-5.5.4, C-5.5.7). Waiting out the window
            // would map a known-failed piece to the discovery timeout; return
            // the piece error immediately so the FUSE layer answers `EIO`.
            if libtorrent_sys::fault::piece_publish_failed(&read.info_hash, piece_idx) {
                if self.clear_stale_publish_failure(read, piece_idx) {
                    // The published piece is served from disk; fall through.
                } else if let Some(answer) = self.failed_piece_answer(read, piece_idx) {
                    // A serviceable answer goes out before any recovery: a
                    // non-empty prefix is handed over without re-checking,
                    // re-announcing, rebuilding or re-demanding the failed
                    // piece (C-5.5.7).
                    if answer.is_err() {
                        // No prefix: the read has already run its bounded
                        // recovery on entry; record the failure and answer the
                        // piece error.
                        self.note_publish_failure(&read.info_hash, piece_idx);
                    }
                    return Some(answer);
                } else {
                    // No prefix to hand over: recover and fall through to the
                    // wait window so this read still times out (C-4.2) instead
                    // of parking on a piece that cannot complete yet.
                    self.note_publish_failure(&read.info_hash, piece_idx);
                }
            }
            if stale {
                // The bit is set but the file is gone.  A recheck clears the
                // bit so libtorrent re-requests the piece; detected here (not
                // only in `after_settling`) because a whole-file read evicts
                // earlier pieces as later ones download, turning them stale
                // mid-wait — without this the wait runs out its 60s window.
                // The piece blocking the read is the one whose data left the
                // cache, so record it as the read's cache evidence.  Its record
                // is being rebuilt, so this read is not one of its hits.
                read.cached_pieces.remove(&piece_idx);
                read.record_stale_piece(piece_idx);
                if self.start_recheck(read) {
                    return None;
                }
                // Recheck failed to start: fall through to the normal wait
                // (the window will time out rather than loop).
            }

            // Reaching here means the piece is neither complete nor cached:
            // whatever the read gets now is a download, so it cannot be a hit
            // on a record that existed when the read arrived.
            read.cached_pieces.remove(&piece_idx);

            // A late-connecting seeder upgrades the wait window from the short
            // no-seeder timeout to the full read timeout.  The window restarts
            // from the connect time, so a seeder that arrives at the end of the
            // short window still gets a full `read_timeout_secs` rather than
            // its leftover sliver.
            if !read.has_seeder {
                if let Some(s) = self
                    .handles
                    .get(&read.info_hash)
                    .and_then(|h| h.status().ok())
                {
                    if s.num_seeds > 0 {
                        read.has_seeder = true;
                        read.piece_wait_start = Instant::now();
                        read.status = s;
                    }
                }
            }
            let window = Duration::from_secs(piece_wait_window_secs(
                read.has_seeder,
                read.is_peer_wait_exhausted,
                self.read_timeout_secs,
                self.no_seeder_read_timeout_secs,
            ));
            if read.piece_wait_start.elapsed() >= window {
                return Some(self.read_timed_out(read, piece_idx, window, None));
            }
            return None;
        }
    }

    /// Resolve a read whose piece-wait window elapsed: return the contiguous
    /// prefix of completed pieces when there is one, otherwise the
    /// `NoPeers`/`Timeout` error that distinguishes "no seeder" from "slow" and
    /// from a read stalled on the on-disk cache.
    fn read_timed_out(
        &mut self,
        read: &PendingRead,
        piece_idx: i32,
        window: Duration,
        snapshot: Option<&TorrentStatus>,
    ) -> TorrentResult<Vec<u8>> {
        // libtorrent's custom storage may have already written partial piece
        // data to disk for the requested range.  Record it as incomplete
        // metadata so `.stats` reflects the download progress the failed read
        // actually made.
        self.register_incomplete_on_disk_pieces(&read.info_hash, read.start_piece, read.end_piece);

        // Tell the three stalls apart: no seeder (`NoPeers`), a read the
        // on-disk cache window cannot cover (`Timeout` naming the cache), and
        // a slow-but-healthy swarm (`Timeout`).  The inherited settlement
        // hands in the snapshot its verdict was applied on, so the family it
        // classifies as cannot disagree with that decision; the piece wait
        // passes `None` and gets a live read.  If status is unavailable
        // (handle gone, `status()` failed), fall back to `Timeout` — don't
        // fabricate a zero-seeder swarm and mislead the user into checking
        // tracker health for a stale handle.
        let (progress, num_peers, num_seeds) = match snapshot {
            Some(s) => (s.progress * 100.0, s.num_peers, s.num_seeds),
            None => match self
                .handles
                .get(&read.info_hash)
                .and_then(|h| h.status().ok())
            {
                Some(s) => (s.progress * 100.0, s.num_peers, s.num_seeds),
                None => {
                    return Err(TorrentError::Timeout(format!(
                        "Timed out waiting for piece {} after {:.0}s \
                         (status unavailable)",
                        piece_idx,
                        window.as_secs(),
                    )));
                }
            },
        };
        let read_span_bytes = read.end_offset.saturating_sub(read.absolute_offset);
        // An unreadable capacity must not read as "the cache is too small":
        // `u64::MAX` leaves only the stale-blocker evidence to classify a stall
        // as a cache one.
        let cache_capacity_bytes = self
            .store
            .cache_manager()
            .lock()
            .map(|c| c.max_cache_size())
            .unwrap_or(u64::MAX);
        let blocking_piece_stale = read.stale_blockers.contains(&piece_idx);
        // Write the one-line hint to the daemon's own stderr (operator-facing;
        // FUSE has no channel into the client's stderr) via a direct,
        // non-panicking write: `eprintln!` panics on a broken stderr (aborting
        // this thread), and `tracing` writes to stdout, not stderr.
        let cause = classify_read_stall(
            num_seeds,
            &read.stale_blockers,
            piece_idx,
            read_span_bytes,
            cache_capacity_bytes,
        );
        // The prefix probe is attempted once, before the cause decides the
        // error: a failed probe leaves the cause untouched.
        if let StalledOutcome::Prefix(data) =
            settle_stalled_read(cause, self.partial_prefix(read, piece_idx))
        {
            return Ok(data);
        }
        match cause {
            ReadStallCause::NoSeeder => {
                let wait = no_seeder_wait(
                    read.is_peer_wait_exhausted,
                    read.has_seeder,
                    self.peer_discovery_window_secs(),
                    window.as_secs(),
                    discovery_window_advice(
                        self.read_timeout_secs,
                        self.peer_discovery_wait_secs,
                        self.peer_wait_cap_secs,
                    ),
                );
                let _ = writeln!(
                    std::io::stderr(),
                    "{}",
                    no_seeder_stderr_hint(num_peers, num_seeds, wait)
                );
                Err(TorrentError::NoPeers(no_peers_message(
                    &read.info_hash,
                    read.peer_wait_elapsed.as_secs(),
                    wait,
                )))
            }
            ReadStallCause::CacheStall => {
                let _ = writeln!(
                    std::io::stderr(),
                    "{}",
                    cache_stall_stderr_hint(
                        read_span_bytes,
                        cache_capacity_bytes,
                        blocking_piece_stale
                    )
                );
                Err(TorrentError::Timeout(cache_stall_message(
                    &read.info_hash,
                    window.as_secs(),
                    cache_capacity_bytes,
                    read_span_bytes,
                    blocking_piece_stale,
                    num_seeds,
                )))
            }
            ReadStallCause::SlowSwarm => {
                let _ = writeln!(
                    std::io::stderr(),
                    "{}",
                    slow_swarm_stderr_hint(
                        num_peers,
                        num_seeds,
                        piece_idx,
                        window.as_secs(),
                        f64::from(progress)
                    )
                );
                Err(TorrentError::Timeout(format!(
                    "Timed out waiting for piece {} after {:.0}s. \
                     Torrent progress: {:.2}%",
                    piece_idx,
                    window.as_secs(),
                    progress,
                )))
            }
        }
    }

    /// Serve the completed prefix of a timed-out read as a short read, when the
    /// range has one. A prefix probe that itself fails (piece file missing or
    /// short) yields `None`: the caller still classifies the timeout, so a
    /// discovery-window stall is `ENODATA`, not a piece-read `EIO`.
    fn partial_prefix(&mut self, read: &PendingRead, piece_idx: i32) -> Option<Vec<u8>> {
        let (partial_end, partial_size) = partial_read_bounds(
            read.start_piece,
            piece_idx - 1,
            read.piece_length,
            read.absolute_offset,
            read.end_offset,
        )?;
        self.read_from_disk(
            &read.info_hash,
            read.start_piece,
            piece_idx - 1,
            read.piece_length,
            read.num_pieces,
            read.total_size,
            read.absolute_offset,
            partial_end,
            partial_size,
            &read.cached_pieces,
        )
        .ok()
    }

    /// Advance every parked read by one step, resolving (and removing) the ones
    /// that terminated.
    fn poll_pending_reads(&mut self) {
        if self.pending_reads.is_empty() {
            return;
        }
        let parked = std::mem::take(&mut self.pending_reads);
        let store = self.store.clone();
        let next = {
            let ops: &mut dyn ParkedReadOps = &mut *self;
            step_parked_reads(&store, parked, ops)
        };
        self.pending_reads = next;
    }

    /// Deliver a parked read's final result and, when the reader priority
    /// gradient was applied, release exactly that reader.
    fn finish_read(&mut self, read: &PendingRead, result: TorrentResult<Vec<u8>>) {
        if let Some(id) = read.reader_id {
            self.release_reader(&read.info_hash, id);
        }
        let _ = read.reply.send(result);
    }

    /// Resolve every parked read with a shutdown abort.  Called as the engine
    /// loop exits so a blocked caller sees a timeout, not a bare channel
    /// disconnect.
    fn abort_pending_reads(&mut self) {
        for read in std::mem::take(&mut self.pending_reads) {
            self.finish_read(
                &read,
                Err(TorrentError::Timeout(
                    "shutdown requested, read aborted".to_string(),
                )),
            );
        }
    }

    /// Whether one piece of a read range is available locally right now: the
    /// handle has it and its on-disk data is present, or the piece store holds
    /// it complete.  A stale bit — `have_piece` true but the file gone or
    /// truncated — is *not* local: that piece has to be re-downloaded.
    fn piece_is_local(
        &self,
        info_hash: &str,
        piece_idx: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> bool {
        let handle = match self.handles.get(info_hash) {
            Some(h) => h,
            None => return false,
        };
        let piece_key = PieceStore::piece_key(info_hash, piece_idx);
        let complete = self
            .store
            .cache_manager()
            .lock()
            .map(|c| {
                PieceStore::is_piece_complete_in_cache(
                    &c,
                    &piece_key,
                    piece_idx,
                    piece_length,
                    num_pieces,
                    total_size,
                )
            })
            .unwrap_or(false);
        // use the unified stale detection — `have_piece` true
        // but the on-disk file is gone or truncated means the bit is
        // stale; the piece is NOT available locally and must be
        // re-downloaded.
        let have_valid = handle.have_piece(piece_idx)
            && !self.store.has_stale_piece(
                &piece_key,
                PieceStore::expected_piece_size(piece_idx, piece_length, num_pieces, total_size),
            );
        have_valid || complete
    }

    /// Whether every piece of a read range is available locally
    /// (see [`Self::piece_is_local`]).
    fn all_pieces_local(
        &self,
        info_hash: &str,
        start_piece: i32,
        end_piece: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> bool {
        (start_piece..=end_piece).all(|piece_idx| {
            self.piece_is_local(info_hash, piece_idx, piece_length, num_pieces, total_size)
        })
    }

    /// Every piece in the range whose libtorrent bitmask is stale —
    /// `have_piece == true` but the on-disk piece is missing or shorter than
    /// its expected size.  The data was in the cache and is no longer there;
    /// `has_stale_piece` cannot tell eviction from a verification purge from a
    /// file removed or truncated outside the cache, and all three leave the
    /// piece needing a re-download.  Empty when no such piece exists.  Returns
    /// *all* of them because the caller rechecks, and a `force_recheck` clears
    /// every missing piece's bit at once — a piece skipped here could never be
    /// re-detected.  The range is one read's span, so the vector stays small.
    fn stale_pieces_in_range(
        &self,
        info_hash: &str,
        start_piece: i32,
        end_piece: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) -> Vec<i32> {
        let handle = match self.handles.get(info_hash) {
            Some(h) => h,
            None => return Vec::new(),
        };
        let mut stale = Vec::new();
        for piece_idx in start_piece..=end_piece {
            if handle.have_piece(piece_idx) {
                let piece_key = PieceStore::piece_key(info_hash, piece_idx);
                let expected = PieceStore::expected_piece_size(
                    piece_idx,
                    piece_length,
                    num_pieces,
                    total_size,
                );
                if self.store.has_stale_piece(&piece_key, expected) {
                    stale.push(piece_idx);
                }
            }
        }
        stale
    }

    fn read_from_disk(
        &mut self,
        info_hash: &str,
        start_piece: i32,
        end_piece: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
        absolute_offset: u64,
        end_offset: u64,
        size: u32,
        cached_before: &HashSet<i32>,
    ) -> TorrentResult<Vec<u8>> {
        let store = &self.store;
        let result = read_range_from_pieces(
            start_piece,
            end_piece,
            piece_length,
            num_pieces,
            total_size,
            absolute_offset,
            end_offset,
            size,
            |piece_idx| {
                let piece_key = PieceStore::piece_key(info_hash, piece_idx);
                match store.read_piece(&piece_key) {
                    Ok(data) => {
                        // Count the access only for a record this read found in
                        // place; a piece downloaded for this read begins its
                        // count at zero.
                        if cached_before.contains(&piece_idx) {
                            store.record_piece_access(&piece_key);
                        }
                        Some(data)
                    }
                    Err(_) => None,
                }
            },
        )?;
        // Register every piece AFTER the whole range has been read.  A
        // per-piece register during the loop evicts the oldest cache entry on
        // each `add_piece`; on a warm read whose tail pieces are already
        // cached but whose head must be re-downloaded, the head's registrations
        // would evict the still-unread tail pieces and re-trigger the recheck
        // spin.  Deferring means all bytes are captured before any eviction.
        for piece_idx in start_piece..=end_piece {
            if !self.store.has_piece(info_hash, piece_idx) {
                self.register_piece(info_hash, piece_idx, piece_length, num_pieces, total_size);
            }
        }
        Ok(result)
    }

    fn register_piece(
        &mut self,
        info_hash: &str,
        piece_idx: i32,
        piece_length: u64,
        num_pieces: i32,
        total_size: u64,
    ) {
        let expected =
            PieceStore::expected_piece_size(piece_idx, piece_length, num_pieces, total_size);
        if let Err(e) = self.store.register_piece(info_hash, piece_idx, expected) {
            tracing::warn!(
                "register_piece: failed for {}:piece:{}: {:?}",
                info_hash,
                piece_idx,
                e
            );
        }
        if let Some(handle) = self.handles.get(info_hash) {
            self.scheduler.piece_ready(handle, info_hash, piece_idx);
        }
    }

    /// After a read's piece-wait window times out, record any
    /// partial piece data that libtorrent's custom storage already wrote to
    /// disk for the requested range as *incomplete* cache metadata.
    ///
    /// The bytes on disk are real download progress; without this, `.stats`
    /// reports zero cached pieces and the failed read leaves no trace of the
    /// work it actually did.  Verified pieces are left untouched, and a later
    /// successful `register_piece` upgrades the incomplete entries to
    /// verified.
    fn register_incomplete_on_disk_pieces(
        &self,
        info_hash: &str,
        start_piece: i32,
        end_piece: i32,
    ) {
        self.store
            .register_incomplete_pieces_in_range(info_hash, start_piece, end_piece);
    }

    fn release_reader(&mut self, info_hash: &str, id: ReadId) {
        if let Some(handle) = self.handles.get(info_hash) {
            self.scheduler
                .reader_released(handle, info_hash, id, &self.store);
        }
    }

    /// Drain all queued piece-completion events forwarded by the alert
    /// consumer thread and register each finished piece.  This is the
    /// convergence path for background/prefetch downloads: they never go
    /// through a read's piece-wait loop, so without it `piece_ready` would
    /// never fire and the retained prefetch window could not clean up.
    fn drain_piece_finished(&mut self) {
        while let Ok((info_hash, piece_index)) = self.piece_finished_rx.try_recv() {
            self.handle_piece_finished(&info_hash, piece_index);
        }
    }

    /// Re-derive the piece marks from libtorrent's have-bitmap.
    ///
    /// libtorrent drops alerts when its internal queue overflows, so a
    /// `piece_finished` can be lost and its piece would keep rendering as
    /// wanted (`[N]`) in `.stats` even though the data is on disk. The alert
    /// consumer forwards one request per drop event; the cost is one bitmap
    /// read per piece, paid only when a drop actually happened.
    fn drain_resync_requests(&mut self) {
        let mut requested = false;
        while self.resync_rx.try_recv().is_ok() {
            requested = true;
        }
        if !requested {
            return;
        }

        let mut missing = Vec::new();
        for (info_hash, handle) in &self.handles {
            let Ok((_piece_length, num_pieces)) = handle.get_torrent_info() else {
                continue;
            };
            for piece in missing_piece_marks(
                num_pieces,
                |piece| handle.have_piece(piece),
                |piece| self.store.has_piece(info_hash, piece),
            ) {
                missing.push((info_hash.clone(), piece));
            }
        }

        let registered = missing.len();
        for (info_hash, piece) in missing {
            if let Err(e) = self.store.register_finished_piece(&info_hash, piece) {
                tracing::warn!(
                    "resync: failed to register {}:piece:{}: {:?}",
                    info_hash,
                    piece,
                    e
                );
            }
            if let Some(handle) = self.handles.get(&info_hash) {
                self.scheduler.piece_ready(handle, &info_hash, piece);
            }
        }
        if registered > 0 {
            tracing::info!(
                "resync: registered {} piece(s) recovered from the have-bitmap",
                registered
            );
        }
    }

    /// Register a piece reported complete by the `piece_finished` alert and
    /// clear it from the scheduler's wanted set.  The piece is complete on
    /// disk (libtorrent has written and hash-checked it), so its on-disk size
    /// is the authoritative registered size.
    fn handle_piece_finished(&mut self, info_hash: &str, piece_index: i32) {
        if let Err(e) = self.store.register_finished_piece(info_hash, piece_index) {
            tracing::warn!(
                "handle_piece_finished: failed to register {}:piece:{}: {:?}",
                info_hash,
                piece_index,
                e
            );
        }
        if let Some(handle) = self.handles.get(info_hash) {
            self.scheduler.piece_ready(handle, info_hash, piece_index);
        }
    }

    /// Piece statuses for `.stats`.  A piece counts as cached only when it is a
    /// verified cache hit: a recorded partial or unpublished piece occupies
    /// cache bytes but cannot serve reads, so it must not complete the
    /// torrent.
    fn build_pieces_status(
        &self,
        info_hash: &str,
        num_pieces: i32,
    ) -> TorrentResult<Vec<PieceStatus>> {
        let cache = self.store.cache_manager();
        let cache = cache.lock().map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Cache lock poisoned".to_string(),
        })?;
        let priorities = self.scheduler.priorities(info_hash);
        let mut result = Vec::with_capacity(num_pieces as usize);
        for p in 0..num_pieces {
            let piece_key = PieceStore::piece_key(info_hash, p);
            let is_cached = cache.is_piece_available(&piece_key);
            let hit_count = if is_cached {
                cache.piece_hit_count(&piece_key)
            } else {
                0
            };
            let priority = priorities
                .and_then(|v| {
                    if (p as usize) < v.len() {
                        Some(v[p as usize])
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            result.push(PieceStatus {
                priority,
                is_cached,
                hit_count,
            });
        }
        Ok(result)
    }

    /// Publish the current engine state into the shared snapshot.
    ///
    /// Costs one `post_torrent_updates` FFI round trip (libtorrent rebuilds a
    /// `torrent_status` per handle), a status/tracker read per handle and one
    /// cache lookup per piece, so the loop calls it only while a `.stats`
    /// reader is looking (see [`READER_DEMAND_TTL`]).
    fn publish_snapshot(&mut self) {
        let mut statuses = HashMap::new();
        let mut pieces = HashMap::new();
        let mut trackers = HashMap::new();
        let mut swarms: Vec<(String, bool)> = Vec::new();
        // request libtorrent to refresh per-torrent statistics
        // before reading status. Without this, `status().num_peers` can
        // return 0 even when peers are connected — the internal peer list
        // is only refreshed on session tick or post_torrent_updates.
        self.session.post_torrent_updates();
        for (info_hash, handle) in &self.handles {
            if let Ok(status) = handle.status() {
                swarms.push((
                    info_hash.clone(),
                    swarm_is_empty(status.num_peers, status.num_seeds),
                ));
                statuses.insert(info_hash.clone(), status);
            }
            if let Ok(list) = handle.trackers() {
                trackers.insert(info_hash.clone(), list);
            }
            if let Some(num_pieces) = self.scheduler.num_pieces(info_hash) {
                if let Ok(status) = self.build_pieces_status(info_hash, num_pieces) {
                    let piece_length = self.scheduler.piece_length(info_hash).unwrap_or(0);
                    pieces.insert(info_hash.clone(), (piece_length, status));
                }
            }
        }
        let now = Instant::now();
        self.empty_swarm_since = advance_condition_since(&self.empty_swarm_since, &swarms, now);
        let empty_swarm_secs = elapsed_secs_since(&self.empty_swarm_since, now);
        let waiting_reads = aggregate_waiting_reads(
            self.pending_reads
                .iter()
                .map(|read| (read.info_hash.as_str(), read.waiting_since)),
            now,
        );
        // A seeder with a zero download rate is only a stall once it has held
        // for a while: the sample right after a connection lands before the
        // first block, so a single zero rate is not evidence of no progress.
        let slow_swarms: Vec<(String, bool)> = statuses
            .iter()
            .map(|(info_hash, status)| {
                (
                    info_hash.clone(),
                    status.num_seeds >= 1
                        && status.download_rate == 0
                        && waiting_reads.contains_key(info_hash),
                )
            })
            .collect();
        self.slow_swarm_since = advance_condition_since(&self.slow_swarm_since, &slow_swarms, now);
        let slow_swarm_secs = elapsed_secs_since(&self.slow_swarm_since, now);
        if let Ok(mut snap) = self.snapshot.lock() {
            *snap = DownloadSnapshot {
                statuses,
                pieces,
                trackers,
                private_torrents: self.private_torrents.clone(),
                empty_swarm_secs,
                waiting_reads,
                slow_swarm_secs,
            };
        }
    }

    /// periodically persist dirty cache metadata so the on-disk
    /// state does not lag too far behind the in-memory state.  Mutating
    /// cache methods (`record_access`, `add_piece`, `remove_piece`, …)
    /// only flag `metadata_dirty` instead of writing on every call; this
    /// is the single flush point that hits disk.  The `main.rs` shutdown
    /// path still calls `flush()` for the final fsync.
    ///
    /// The snapshot is taken under the cache lock and the serialization +
    /// fsync run outside it: at the engine's periodic cadence a rewrite of the
    /// whole map under the lock would stall every reader (`.stats`, the read
    /// path) for the duration of two fsyncs (C-5.2.1).
    fn flush_cache_metadata(&self) {
        let prepared = match self.store.cache_manager().lock() {
            Ok(mut cm) => cm.take_dirty_snapshot(),
            Err(_) => None,
        };
        let Some(snapshot) = prepared else {
            return;
        };
        if let Err(e) = snapshot.write() {
            tracing::warn!("Failed to flush cache metadata: {:?}", e);
            // The change is still only in memory; keep the map dirty so the
            // next tick retries instead of losing it.
            if let Ok(mut cm) = self.store.cache_manager().lock() {
                cm.mark_metadata_dirty();
            }
        }
    }

    fn missing() -> TorrentError {
        TorrentError::Unknown {
            code: -1,
            message: "Torrent handle missing".to_string(),
        }
    }

    /// Compute the byte-range within a piece that overlaps a requested read.
    fn piece_chunk_bounds(
        piece_data: &[u8],
        piece_idx: i32,
        piece_length: u64,
        absolute_offset: u64,
        end_offset: u64,
    ) -> Option<(usize, usize)> {
        let piece_start = (piece_idx as u64) * piece_length;
        let piece_end = piece_start + piece_data.len() as u64;
        let read_start = std::cmp::max(absolute_offset, piece_start);
        let read_end = std::cmp::min(end_offset, piece_end);
        if read_start < read_end {
            Some((
                (read_start - piece_start) as usize,
                (read_end - piece_start) as usize,
            ))
        } else {
            None
        }
    }
}

/// Read one byte range from the on-disk pieces through a caller-supplied
/// piece reader.
///
/// A piece the reader cannot supply at its expected size is `PieceNotReady`
/// when it overlaps the requested range: the ordinary missing/short/I/O path
/// keeps answering `EIO`, not a silent short read.  The published-prefix
/// short read is a separate decision (`failed_piece_outcome`).
fn read_range_from_pieces(
    start_piece: i32,
    end_piece: i32,
    piece_length: u64,
    num_pieces: i32,
    total_size: u64,
    absolute_offset: u64,
    end_offset: u64,
    size: u32,
    mut read_piece: impl FnMut(i32) -> Option<Vec<u8>>,
) -> TorrentResult<Vec<u8>> {
    let mut result = Vec::with_capacity(size as usize);
    for piece_idx in start_piece..=end_piece {
        let expected =
            PieceStore::expected_piece_size(piece_idx, piece_length, num_pieces, total_size);
        let piece_data = match read_piece(piece_idx) {
            Some(data) if (data.len() as u64) >= expected => data,
            _ => {
                let piece_start = (piece_idx as u64) * piece_length;
                let piece_end = piece_start + piece_length;
                if absolute_offset < piece_end && end_offset > piece_start {
                    return Err(TorrentError::PieceNotReady(format!(
                        "piece {} is not published; unavailable until a later publish succeeds",
                        piece_idx
                    )));
                }
                continue;
            }
        };
        if let Some((local_start, local_end)) = EngineState::piece_chunk_bounds(
            &piece_data,
            piece_idx,
            piece_length,
            absolute_offset,
            end_offset,
        ) {
            let chunk = &piece_data[local_start..local_end];
            result.extend_from_slice(chunk);
            if result.len() >= size as usize {
                break;
            }
        }
    }
    if size > 0 && result.len() < size as usize {
        return Err(TorrentError::PieceNotReady(format!(
            "short read: expected {} bytes, got {} bytes",
            size,
            result.len()
        )));
    }
    Ok(result)
}

/// The contiguous published bytes of `start_piece..=end_piece` inside the
/// requested window, stopping at the first piece the reader cannot supply.
///
/// A hole before the failed piece ends the prefix there instead of failing the
/// read: the ruling on C-5.5.4 (2026-12-12) makes the crossing read return the
/// published run from its start up to the first unserviceable byte.
fn published_prefix(
    start_piece: i32,
    end_piece: i32,
    piece_length: u64,
    absolute_offset: u64,
    end_offset: u64,
    mut read_piece: impl FnMut(i32) -> Option<Vec<u8>>,
) -> Vec<u8> {
    let mut out = Vec::new();
    if end_offset <= absolute_offset || end_piece < start_piece {
        return out;
    }
    for piece_idx in start_piece..=end_piece {
        let piece_start = (piece_idx as u64) * piece_length;
        if piece_start >= end_offset {
            break;
        }
        let Some(data) = read_piece(piece_idx) else {
            break;
        };
        // A truncated piece is the first unserviceable byte: stopping here
        // stops the prefix there instead of splicing its bytes to the next
        // piece.
        if data.len() < piece_length as usize {
            break;
        }
        if let Some((local_start, local_end)) = EngineState::piece_chunk_bounds(
            &data,
            piece_idx,
            piece_length,
            absolute_offset,
            end_offset,
        ) {
            out.extend_from_slice(&data[local_start..local_end]);
        }
        if (piece_idx as u64 + 1) * piece_length >= end_offset {
            break;
        }
    }
    out
}

/// Decide the read outcome for a piece whose publication already failed.
///
/// The ruling on C-5.5.4 (design `092dab68`) decides by where the read starts:
/// a positive-length read that starts inside the failed piece is the piece
/// error (`EIO`), and one that starts before it returns the contiguous
/// published prefix (a short read), even when a hole precedes the failed piece.
/// An empty prefix leaves the read parked (`None`) so C-4.2 can judge it once
/// its first piece is serviceable; the result never depends on whether an
/// earlier read consumed the failure record.
/// Forget a recorded publication failure whose piece has since been published.
///
/// A later write that completes publishes the piece with one rename, so the
/// final path then holds a regular file of exactly the piece's expected size.
/// The failure record and the cache's incomplete registration describe a state
/// the piece has left; a read that trusted them would stop at a piece that is
/// already on disk, truncating a complete crossing read (C-5.5.4, C-5.5.5).
///
/// `None` means the record is not stale.  `Some(registered)` means the record
/// was cleared and says whether the piece is also recorded complete — which
/// drops its `.incomplete` registration.
fn clear_stale_publish_failure_at(
    store: &PieceStore,
    info_hash: &str,
    piece_idx: i32,
    expected_size: u64,
) -> Option<bool> {
    if !store.is_published_piece(info_hash, piece_idx, expected_size) {
        return None;
    }
    libtorrent_sys::fault::clear_piece_publish_failed(info_hash, piece_idx);
    Some(matches!(
        store.register_finished_piece(info_hash, piece_idx),
        Ok(true)
    ))
}

/// Whether a read can already hand over a non-empty published prefix, so it
/// must not pay any recovery before answering (C-5.5.7).
///
/// A recorded failure inside the range answers with the contiguous published
/// prefix when the request starts before it; that answer needs no re-check,
/// rebuild, re-announce or re-demand of the failed piece.  A read that starts
/// inside the failed piece (its answer is the piece error) or whose prefix is
/// empty has nothing to deliver and still recovers.
fn read_has_deliverable_prefix(
    store: &PieceStore,
    info_hash: &str,
    start_piece: i32,
    end_piece: i32,
    piece_length: u64,
    absolute_offset: u64,
    end_offset: u64,
) -> bool {
    let Some(piece_idx) = (start_piece..=end_piece)
        .find(|&piece| libtorrent_sys::fault::piece_publish_failed(info_hash, piece))
    else {
        return false;
    };

    matches!(
        failed_piece_outcome(
            start_piece,
            piece_idx,
            piece_length,
            absolute_offset,
            end_offset,
            |index| store.read_piece(&PieceStore::piece_key(info_hash, index)).ok(),
        ),
        Some(Ok(prefix)) if !prefix.is_empty()
    )
}

fn failed_piece_outcome(
    start_piece: i32,
    piece_idx: i32,
    piece_length: u64,
    absolute_offset: u64,
    end_offset: u64,
    mut read_piece: impl FnMut(i32) -> Option<Vec<u8>>,
) -> Option<TorrentResult<Vec<u8>>> {
    if absolute_offset >= (piece_idx as u64) * piece_length {
        return Some(Err(TorrentError::PieceNotReady(format!(
            "piece {} failed to publish; unavailable until a later publish succeeds",
            piece_idx
        ))));
    }
    let prefix = published_prefix(
        start_piece,
        piece_idx - 1,
        piece_length,
        absolute_offset,
        end_offset,
        &mut read_piece,
    );
    if prefix.is_empty() {
        return None;
    }
    Some(Ok(prefix))
}

#[cfg(test)]
mod tests {
    use super::PieceStore;
    use super::{
        advance_condition_since, advance_reader_demand, aggregate_waiting_reads,
        cache_stall_message, cache_stall_stderr_hint, classify_read_stall, discovery_window_advice,
        failed_piece_outcome, join_thread_within, missing_piece_marks, no_peers_message,
        no_seeder_stderr_hint, no_seeder_wait, partial_read_bounds, peer_discovery_window_secs,
        piece_wait_window_secs, published_prefix, read_range_from_pieces, read_wait_budget_secs,
        reader_demand_is_live, settle_stalled_read, should_publish_after_command,
        slow_swarm_stderr_hint, swarm_is_empty, ColdFlight, DiscoveryWindowAdvice, DownloadEngine,
        NoSeederWait, ReadStallCause, SourcelessSwarm, StalledOutcome, WaitingReads,
        NO_SEEDER_FAST_FAIL_SECS, READER_DEMAND_TTL, SNAPSHOT_INTERVAL,
    };
    use crate::error::TorrentError;
    use crate::infrastructure::cache::CacheManager;
    use crate::infrastructure::config::{
        TorrentfsConfig, DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS, DEFAULT_PEER_DISCOVERY_WAIT_SECS,
        DEFAULT_READ_TIMEOUT_SECS, MAX_LOCAL_TIMEOUT_SECS,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    /// The advice the mapping hands the formatters for the shipped defaults
    /// (`read_timeout_secs` 60, discovery wait 30, no cap): the discovery wait
    /// is the binding term.
    const DEFAULT_DISCOVERY: DiscoveryWindowAdvice = DiscoveryWindowAdvice {
        formula: "min(read_timeout_secs, peer_discovery_wait_secs)",
        advice: "raise [timeouts] peer_discovery_wait_secs and retry",
    };

    /// A cold flight is the shared peer-discovery window of one info_hash: its
    /// deadline is fixed when the first reader creates it, so every reader that
    /// attaches later observes the same expiry instead of getting a fresh
    /// window of its own.
    #[test]
    fn cold_flight_deadline_is_fixed_at_creation() {
        let start = Instant::now();
        // The window `enter_peer_wait` computes for the shipped config: the
        // configured discovery wait, uncapped by read_timeout_secs (60) or by
        // the optional peer-wait cap (unset).
        let window = Duration::from_secs(DEFAULT_PEER_DISCOVERY_WAIT_SECS);
        let flight = ColdFlight::new(start, window);
        assert_eq!(flight.deadline, start + window);
        // Attachment copies `started`/`deadline` verbatim; a later reader must
        // not extend the window.
        assert_eq!(flight.started, start);
    }

    /// A flight is expired exactly when its window ended.  A reader attaching
    /// to an expired flight must start a fresh one (see `enter_peer_wait`):
    /// otherwise it would fail on its first poll and leave swarm discovery to
    /// libtorrent's own announce schedule.
    #[test]
    fn cold_flight_expires_at_its_deadline() {
        let start = Instant::now();
        let window = Duration::from_secs(DEFAULT_PEER_DISCOVERY_WAIT_SECS);
        let flight = ColdFlight::new(start, window);
        assert!(!flight.is_expired(start + window - Duration::from_secs(1)));
        assert!(flight.is_expired(start + window));
        assert!(flight.is_expired(start + window * 2));
    }

    /// The re-announce cadence belongs to the flight, not the reader: it fires
    /// once per quarter of the window, however many readers are attached, and
    /// never twice inside one quarter.
    #[test]
    fn cold_flight_reannounces_once_per_quarter_of_the_window() {
        let start = Instant::now();
        let window = Duration::from_secs(10);
        let mut flight = ColdFlight::new(start, window);

        assert!(
            !flight.take_reannounce(start + Duration::from_millis(2499)),
            "no re-announce before the first quarter elapsed"
        );
        assert!(
            flight.take_reannounce(start + Duration::from_millis(2500)),
            "first quarter re-announce fires at the quarter mark"
        );
        assert!(
            !flight.take_reannounce(start + Duration::from_millis(4900)),
            "a second poll inside the same quarter must not announce"
        );
        assert!(
            flight.take_reannounce(start + Duration::from_secs(5)),
            "second quarter fires at its mark"
        );
        assert!(
            !flight.take_reannounce(start + Duration::from_millis(7400)),
            "no announce inside the third quarter before its mark"
        );
        assert!(
            flight.take_reannounce(start + Duration::from_millis(7500)),
            "third quarter fires at its mark"
        );
    }

    /// A sourceless verdict speaks for exactly one window of wall-clock after
    /// the probe gave up: a read arriving inside that window inherits the
    /// probe's outcome instead of re-spending the window, and a read arriving
    /// at the boundary probes again — that lapse is what keeps a seeder that
    /// came online after the probe reachable by a retry.
    #[test]
    fn sourceless_verdict_lapses_one_window_after_the_probe() {
        let at = Instant::now();
        let window = Duration::from_secs(12);
        let verdict = SourcelessSwarm::new(at, window, window);

        assert!(verdict.is_live(at), "a fresh verdict is live");
        assert!(verdict.is_live(at + Duration::from_millis(11_999)));
        assert!(
            !verdict.is_live(at + window),
            "the verdict must be spent exactly one window after the probe"
        );
        assert!(!verdict.is_live(at + Duration::from_secs(60)));
    }

    /// The verdict's re-announce cadence is capped at one announce per
    /// half-window, repeated for as long as the verdict lives — the reads
    /// inheriting it do not wait, so nothing else drives discovery, and a
    /// seeder that joined after the probe must still be found.  A burst of
    /// chunk reads inside one half-window must not each announce.
    #[test]
    fn sourceless_verdict_reannounces_once_per_half_window() {
        let at = Instant::now();
        let window = Duration::from_secs(10);
        let mut verdict = SourcelessSwarm::new(at, window, window);

        assert!(
            !verdict.take_reannounce(at),
            "the probe already announced on its own cadence, so an inheriting \
             read must not announce immediately after it"
        );
        assert!(!verdict.take_reannounce(at + Duration::from_secs(4)));
        assert!(
            verdict.take_reannounce(at + Duration::from_secs(5)),
            "an inheriting read must announce once half the window elapsed"
        );
        assert!(
            !verdict.take_reannounce(at + Duration::from_secs(9)),
            "a later read inside the same half-window must not announce again"
        );
        assert!(
            verdict.take_reannounce(at + Duration::from_secs(10)),
            "the cadence keeps running while the verdict is live"
        );
    }

    /// the no-seeder stderr hint must use the exact message the
    /// operator greps for — `no seeder connected (Peers:N Seeds:M)` with the
    /// live peer/seed counts — so a currently-empty swarm is distinguishable
    /// from "seeder slow" and from a cache stall (which surface as different
    /// hints).  The advice is selected by which window actually ended the read,
    /// because only the discovery one is operator-tunable.
    #[test]
    fn no_seeder_hint_reports_live_counts() {
        assert_eq!(
            no_seeder_stderr_hint(
                0,
                0,
                NoSeederWait::PeerDiscoveryWindow {
                    secs: 30,
                    formula: DEFAULT_DISCOVERY.formula,
                    advice: DEFAULT_DISCOVERY.advice,
                }
            ),
            "no seeder connected (Peers:0 Seeds:0) within the 30s peer-discovery \
             window; raise [timeouts] peer_discovery_wait_secs and retry"
        );
        // Peers may be non-zero (leechers without the piece) while seeds stay 0.
        // This read ended in the piece wait, so the hint names that window
        // instead of the discovery knob.
        assert_eq!(
            no_seeder_stderr_hint(
                3,
                0,
                NoSeederWait::NoSeederPieceWait {
                    secs: 12,
                    discovery_window_secs: 30,
                }
            ),
            "no seeder connected (Peers:3 Seeds:0) after the 12s no-seeder piece \
             wait; no seeder is present in the swarm"
        );
        assert!(!no_seeder_stderr_hint(
            0,
            0,
            NoSeederWait::PeerDiscoveryWindow {
                secs: 30,
                formula: DEFAULT_DISCOVERY.formula,
                advice: DEFAULT_DISCOVERY.advice,
            }
        )
        .contains("cache"));
    }

    /// The no-seeder hint must name the window that actually ended the read:
    /// the discovery window only when the read exhausted it on an empty swarm
    /// and never saw a seeder, otherwise the piece wait it ended in.  Naming
    /// the discovery knob in the latter cases would point the operator at a
    /// knob that cannot change this read's outcome.
    #[test]
    fn no_seeder_wait_names_the_window_that_elapsed() {
        // Peer discovery ran out on an empty swarm and no seeder ever
        // connected: the piece wait stays at zero, so the discovery window is
        // the only wait the read spent.
        assert_eq!(
            no_seeder_wait(true, false, 30, 0, DEFAULT_DISCOVERY),
            NoSeederWait::PeerDiscoveryWindow {
                secs: 30,
                formula: DEFAULT_DISCOVERY.formula,
                advice: DEFAULT_DISCOVERY.advice,
            }
        );
        // A peer was already there (leecher-only swarm) or connected during
        // discovery: the piece wait ended the read, not the discovery window.
        assert_eq!(
            no_seeder_wait(false, false, 30, 12, DEFAULT_DISCOVERY),
            NoSeederWait::NoSeederPieceWait {
                secs: 12,
                discovery_window_secs: 30,
            }
        );
        // A seeder connected only after the discovery window elapsed, so the
        // piece wait restarted at the full read timeout and then ended the
        // read; the discovery window is not what the read ran out.
        assert_eq!(
            no_seeder_wait(true, true, 30, 60, DEFAULT_DISCOVERY),
            NoSeederWait::NoSeederPieceWait {
                secs: 60,
                discovery_window_secs: 30,
            }
        );
    }

    /// The discovery window is `min(read_timeout_secs, peer_discovery_wait_secs)`
    /// (and the optional `peer_wait_cap_secs` when set), so the advice must name
    /// whichever terms cap it — recommending a term above the minimum would
    /// send the operator to a knob that cannot widen the window.  Equal values
    /// need all of them, since raising one alone leaves the `min` as it is.
    #[test]
    fn discovery_window_advice_names_the_binding_knob() {
        // Shipped defaults (read_timeout 60, discovery wait 30, no cap): the
        // discovery wait is the smaller one.
        let discovery_binds = discovery_window_advice(60, 30, None);
        assert!(discovery_binds
            .advice
            .contains("raise [timeouts] peer_discovery_wait_secs"));
        assert!(!discovery_binds.advice.contains("read_timeout_secs"));
        // A short read timeout caps the window: the discovery knob alone cannot
        // widen it.
        let timeout_binds = discovery_window_advice(4, 30, None);
        assert!(timeout_binds
            .advice
            .contains("raise [timeouts] read_timeout_secs"));
        assert!(timeout_binds.advice.contains("caps the window"));
        // Both equal: either alone leaves the window unchanged.
        let both_bind = discovery_window_advice(30, 30, None);
        assert!(both_bind
            .advice
            .contains("read_timeout_secs and peer_discovery_wait_secs together"));
        // A configured cap below both waits is the binding term, and the
        // formula shows the cap's part in the `min`.
        let cap_binds = discovery_window_advice(60, 120, Some(5));
        assert_eq!(
            cap_binds.advice,
            "raise [timeouts] peer_wait_cap_secs (it caps the window) and retry"
        );
        assert!(cap_binds.formula.contains("peer_wait_cap_secs"));
        // A cap tied with the discovery wait: only raising both widens the
        // `min`.
        let cap_ties = discovery_window_advice(60, 30, Some(30));
        assert!(cap_ties
            .advice
            .contains("peer_discovery_wait_secs and peer_wait_cap_secs together"));
        // A cap above the window does not bind, so it must not be advised —
        // but it still appears in the formula, because it is what the read
        // timeout and discovery wait are `min`'d against.
        let cap_loose = discovery_window_advice(60, 30, Some(300));
        assert_eq!(
            cap_loose.advice,
            "raise [timeouts] peer_discovery_wait_secs and retry"
        );
        assert!(cap_loose.formula.contains("peer_wait_cap_secs"));
    }

    /// the `NoPeers` message describes an empty swarm only.  A read stalled on
    /// the cache is reported by `cache_stall_message` — the bare `ENODATA` the
    /// FUSE layer returns cannot tell the two apart, so the texts must differ.
    /// Each branch must also name the window the read ran out of and, for the
    /// discovery window, the formula and the knob that actually widen it — a
    /// read that ended in the piece wait must not be pointed at the discovery
    /// knob, which cannot change its outcome.
    #[test]
    fn no_peers_message_points_at_the_tracker_only() {
        let discovery = no_peers_message(
            "abc",
            9,
            NoSeederWait::PeerDiscoveryWindow {
                secs: 30,
                formula: DEFAULT_DISCOVERY.formula,
                advice: DEFAULT_DISCOVERY.advice,
            },
        );
        assert!(discovery.contains("check tracker health"));
        assert!(discovery.contains("raise [timeouts] peer_discovery_wait_secs"));
        assert!(
            discovery.contains("(window 30s = min(read_timeout_secs, peer_discovery_wait_secs))")
        );
        assert!(!discovery.contains("cache_size"));
        assert_ne!(
            discovery,
            cache_stall_message("abc", 15, 1 << 20, 1 << 20, true, 0)
        );

        // A configured cap is part of the window's formula, so the message
        // shows the read's actual bounds rather than the uncapped pair.
        let capped = no_peers_message(
            "abc",
            9,
            NoSeederWait::PeerDiscoveryWindow {
                secs: 5,
                formula: "min(read_timeout_secs, peer_discovery_wait_secs, peer_wait_cap_secs)",
                advice: "raise [timeouts] peer_wait_cap_secs (it caps the window) and retry",
            },
        );
        assert!(capped.contains(
            "(window 5s = min(read_timeout_secs, peer_discovery_wait_secs, peer_wait_cap_secs))"
        ));
        assert!(capped.contains("raise [timeouts] peer_wait_cap_secs"));

        // Piece-wait branch: states the fact and names the window's source; it
        // must not hand out the discovery knob as advice.
        let piece_wait = no_peers_message(
            "abc",
            9,
            NoSeederWait::NoSeederPieceWait {
                secs: 12,
                discovery_window_secs: 30,
            },
        );
        assert!(piece_wait.contains("check tracker health"));
        assert!(piece_wait.contains("derives from read_timeout_secs"));
        assert!(piece_wait.contains("not from [timeouts] peer_discovery_wait_secs"));
        assert!(
            !piece_wait.contains("raise [timeouts]"),
            "the piece-wait branch must not advise a timeout that cannot widen its window: {piece_wait}"
        );
        assert!(!piece_wait.contains("cache_size"));
    }

    /// The discovery window is the smallest of the configured wait, the
    /// `read_timeout_secs` cap that bounds the whole read, and the optional
    /// `peer_wait_cap_secs` fail-fast ceiling — each of them narrows the window
    /// and none of them widens another's.
    #[test]
    fn peer_discovery_window_is_capped_by_the_read_timeout() {
        assert_eq!(
            peer_discovery_window_secs(60, DEFAULT_PEER_DISCOVERY_WAIT_SECS, None),
            DEFAULT_PEER_DISCOVERY_WAIT_SECS
        );
        assert_eq!(peer_discovery_window_secs(4, 30, None), 4);
        assert_eq!(peer_discovery_window_secs(60, 120, None), 60);
        assert_eq!(peer_discovery_window_secs(120, 120, None), 120);
        // The optional cap narrows the window whenever it is below both.
        assert_eq!(peer_discovery_window_secs(60, 120, Some(20)), 20);
        assert_eq!(peer_discovery_window_secs(60, 30, Some(30)), 30);
        // A cap above the other bounds leaves them to decide the window.
        assert_eq!(peer_discovery_window_secs(60, 120, Some(300)), 60);
        assert_eq!(peer_discovery_window_secs(4, 30, Some(300)), 4);
    }

    /// A read waiting on a piece the cache no longer holds — or a read range
    /// larger than the whole cache — is a cache stall, not a swarm problem.
    /// Only an empty swarm without cache-side evidence is "no seeder", and only
    /// a seeder-backed read that fits the cache is "slow swarm".
    #[test]
    fn read_stall_cause_separates_cache_from_swarm() {
        const CACHE: u64 = 1 << 20;
        // No cache evidence, no seeder: the swarm is the cause.
        assert_eq!(
            classify_read_stall(0, &[], 0, CACHE, CACHE),
            ReadStallCause::NoSeeder
        );
        // The read waits on a piece whose data left the cache, and no seeder
        // can re-fetch it: still a cache stall — the data was resident and a
        // larger cache would have served the read without any seeder.
        assert_eq!(
            classify_read_stall(0, &[0], 0, CACHE / 8, CACHE),
            ReadStallCause::CacheStall
        );
        // Same with a seeder connected: the re-download is not blocked on the
        // swarm, so the cache is what the read ran out of.
        assert_eq!(
            classify_read_stall(1, &[0], 0, CACHE / 8, CACHE),
            ReadStallCause::CacheStall
        );
        // A read range larger than the cache cannot stay resident: a cache
        // stall once a seeder is there to serve the re-download.
        assert_eq!(
            classify_read_stall(1, &[], 0, 4 * CACHE, CACHE),
            ReadStallCause::CacheStall
        );
        // Range exactly filling the cache, seeder present, no cache evidence:
        // the swarm was merely slow.
        assert_eq!(
            classify_read_stall(1, &[], 0, CACHE, CACHE),
            ReadStallCause::SlowSwarm
        );
        // Unknown capacity (u64::MAX) can never be proven too small.
        assert_eq!(
            classify_read_stall(1, &[], 0, u64::MAX - 1, u64::MAX),
            ReadStallCause::SlowSwarm
        );
    }

    /// Cache evidence belongs to the piece the read is waiting on *now*: a
    /// stale piece the read already re-downloaded and moved past must not
    /// colour a later stall, or a slow swarm would be reported as a cache
    /// problem (the read advanced past it, so the bit is no longer the
    /// blocker).
    #[test]
    fn read_stall_cause_ignores_cache_evidence_for_a_served_piece() {
        const CACHE: u64 = 1 << 20;
        // Piece 0 was stale, got re-downloaded, and the read now waits on
        // piece 1 with a connected seeder: a slow swarm, not a cache stall.
        assert_eq!(
            classify_read_stall(1, &[0], 1, CACHE / 8, CACHE),
            ReadStallCause::SlowSwarm
        );
        // Without a seeder the same read is a plain no-seeder stall.
        assert_eq!(
            classify_read_stall(0, &[0], 1, CACHE / 8, CACHE),
            ReadStallCause::NoSeeder
        );
    }

    /// Several pieces of one read can lose their data at once, and the recheck
    /// clears all their bits together: the evidence for a piece the read has
    /// not reached yet has to survive on the recorded list, or the read's
    /// eventual stall on it would be blamed on the swarm.
    #[test]
    fn read_stall_cause_keeps_evidence_for_pieces_not_yet_reached() {
        const CACHE: u64 = 1 << 20;
        // Pieces 0..=2 were all stale; the read re-downloaded 0, is waiting on
        // 1, and 2 is still ahead of it.
        assert_eq!(
            classify_read_stall(1, &[0, 1, 2], 1, CACHE / 8, CACHE),
            ReadStallCause::CacheStall
        );
        // Same read, no seeder connected.
        assert_eq!(
            classify_read_stall(0, &[0, 1, 2], 1, CACHE / 8, CACHE),
            ReadStallCause::CacheStall
        );
    }

    /// The cache-stall message must name the cache and both actions, and must
    /// state which swarm state the read failed in — a user seeing only
    /// `ENODATA` has no other way to tell a `cache_size` problem from a missing
    /// seeder.  It must not claim *why* the data left the cache: eviction, a
    /// verification purge and an external removal are indistinguishable here.
    #[test]
    fn cache_stall_message_names_cache_cause_and_swarm_state() {
        let stale = cache_stall_message("abc", 15, 1 << 20, 1 << 20, true, 1);
        assert!(stale.contains("was in the on-disk cache and is no longer there"));
        assert!(stale.contains("evicted, purged after a failed check, or removed"));
        assert!(stale.contains("cache_size = 1.00 MiB"));
        assert!(stale.contains("this read spans 1.00 MiB"));
        assert!(stale.contains("raise [cache] cache_size"));
        assert!(stale.contains("not blocked on the swarm"));

        // No stale evidence: the cause is the read range, not a removed piece,
        // so the message must not claim the data ever was in the cache.
        let oversized = cache_stall_message("abc", 15, 1 << 20, 4 << 20, false, 1);
        assert!(oversized.contains("larger than the whole on-disk cache"));
        assert!(!oversized.contains("is no longer there"));
        assert!(!oversized.contains("purged"));

        // No seeder connected: the re-download cannot start, and the message
        // must say so instead of implying a healthy swarm.
        let sourceless = cache_stall_message("abc", 15, 1 << 20, 1 << 20, true, 0);
        assert!(sourceless.contains("cannot start until one connects"));
        assert!(!sourceless.contains("not blocked on the swarm"));
    }

    /// The cache-stall hint is what the operator greps in the daemon's stderr:
    /// it must carry the two numbers (so `[cache] cache_size` can be sized) and
    /// the evidence marker, and must not read like the no-seeder hint.
    #[test]
    fn cache_stall_hint_reports_numbers_and_evidence() {
        assert_eq!(
            cache_stall_stderr_hint(1 << 20, 1 << 20, true),
            "read stalled on the on-disk cache \
             (cache_size=1.00 MiB, read span=1.00 MiB, piece the read waits on \
             is gone from cache); raise [cache] cache_size if the cache is \
             evicting data the read needs"
        );
        assert_eq!(
            cache_stall_stderr_hint(4 << 20, 1 << 20, false),
            "read stalled on the on-disk cache \
             (cache_size=1.00 MiB, read span=4.00 MiB, read span exceeds cache); \
             raise [cache] cache_size if the cache is evicting data the read \
             needs"
        );
    }

    /// The slow-swarm hint is the third registered prefix: it must carry the
    /// live counts, the blocking piece, the window the read actually spent and
    /// the progress, and its wording must not suggest a sourceless swarm —
    /// a seeder was connected when the window elapsed.
    #[test]
    fn slow_swarm_hint_names_piece_window_and_progress() {
        let hint = slow_swarm_stderr_hint(2, 1, 7, 60, 12.5);
        assert_eq!(
            hint,
            "read stalled on a slow swarm (Peers:2 Seeds:1): piece 7 did not \
             arrive within the 60s piece-wait window at 12.50% torrent \
             progress; raise [timeouts] read_timeout_secs and retry"
        );
        assert!(!hint.contains("no seeder"));
        assert!(!hint.starts_with("read stalled on the on-disk cache"));
    }

    /// the read budget must cover all five synchronous phases —
    /// state-transition wait + recheck wait (capped) + peer-discovery window
    /// (min of its bounds) + no-seeder wait (capped) + piece wait (full window,
    /// reset on seeder connect) — so the FUSE deferred-read deadline never
    /// expires a ticket while the engine is still legitimately waiting.
    #[test]
    fn budget_covers_all_slow_path_phases() {
        // Shipped defaults: read_timeout_secs = 60 (DEFAULT_READ_TIMEOUT_SECS),
        // peer_discovery_wait_secs = 30 (DEFAULT_PEER_DISCOVERY_WAIT_SECS) and
        // no-seeder window = 15 (DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS), no
        // peer-wait cap:
        //   60 (state) + 10 (recheck cap) + 30 (peer discovery) + 15 (no-seeder
        //   cap) + 60 (piece) = 175s.
        assert_eq!(
            read_wait_budget_secs(
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_PEER_DISCOVERY_WAIT_SECS,
                None,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ),
            60 + 10 + 30 + 15 + 60
        );
        // A discovery window below the other bounds contributes only its own
        // value, and one above the read timeout is capped by it.
        assert_eq!(
            read_wait_budget_secs(60, 9, None, 15),
            60 + 10 + 9 + 15 + 60
        );
        assert_eq!(
            read_wait_budget_secs(60, 300, None, 15),
            60 + 10 + 60 + 15 + 60
        );
        // A peer-wait cap shortens the discovery term it caps.
        assert_eq!(
            read_wait_budget_secs(60, 300, Some(20), 15),
            60 + 10 + 20 + 15 + 60
        );
        // A raised no-seeder window adds its own value to the budget.
        assert_eq!(
            read_wait_budget_secs(60, 30, None, 45),
            60 + 10 + 30 + 45 + 60
        );
        // A no-seeder window above the read timeout is capped by it.
        assert_eq!(
            read_wait_budget_secs(60, 30, None, 300),
            60 + 10 + 30 + 60 + 60
        );
        // Short timeout still caps every phase at the timeout itself.
        assert_eq!(read_wait_budget_secs(4, 30, None, 15), 4 + 4 + 4 + 4 + 4);
        // Timeout below every cap.
        assert_eq!(read_wait_budget_secs(2, 30, None, 15), 2 + 2 + 2 + 2 + 2);
    }

    /// The largest configuration the loader admits must still convert into a
    /// deadline without overflowing the clock — the panic this budget used to
    /// cause when a timeout key carried a near-`u64::MAX` value.
    #[test]
    fn maximal_configured_budget_yields_a_representable_deadline() {
        let budget = read_wait_budget_secs(
            MAX_LOCAL_TIMEOUT_SECS,
            MAX_LOCAL_TIMEOUT_SECS,
            Some(MAX_LOCAL_TIMEOUT_SECS),
            MAX_LOCAL_TIMEOUT_SECS,
        );
        let before = Instant::now();
        let deadline = crate::domain::time::deadline_after(Duration::from_secs(budget));
        assert!(deadline > before);
        assert!(
            deadline <= before + Duration::from_secs(budget + 1),
            "the deadline must stay inside the configured budget"
        );
    }

    #[test]
    fn budget_exceeds_legacy_deadline_for_default_timeout() {
        // The old FUSE deadline was `read_timeout_secs + 5` — shorter than
        // the engine's worst-case budget and even its peer-wait+piece-wait
        // path. At the default timeout the budget (175s) still exceeds the
        // legacy deadline (65s), so a slow seeder is never expired early.
        assert!(
            read_wait_budget_secs(
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_PEER_DISCOVERY_WAIT_SECS,
                None,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ) > DEFAULT_READ_TIMEOUT_SECS + 5
        );
    }

    /// a no-seeder read must never wait the full read timeout — it caps at the
    /// configured no-seeder window
    /// ([`DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS`] by default), so the engine
    /// thread is not blocked for the whole `read_timeout_secs` and concurrent
    /// healthy reads on the same mount are not serialized behind a dead
    /// torrent.
    #[test]
    fn no_seeder_piece_wait_caps_at_short_timeout() {
        assert_eq!(
            piece_wait_window_secs(
                false,
                false,
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ),
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
        );
        assert_eq!(
            piece_wait_window_secs(false, false, 120, DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS),
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
        );
        // A raised no-seeder window keeps the read waiting longer — the
        // low-peer tradeoff the setting exists for.
        assert_eq!(piece_wait_window_secs(false, false, 120, 60), 60);
        // A read_timeout below the cap still bounds the window at itself.
        assert_eq!(piece_wait_window_secs(false, false, 3, 60), 3);
    }

    /// A discovery-window stall is `ENODATA`, never `EIO`: when the completed
    /// prefix probe fails (the old short-read path returned `PieceNotReady`
    /// from it), the classified `NoSeeder` cause must still decide the
    /// outcome. `FsError::from(NoPeers)` maps to `ENODATA` (C-2.3.6).
    #[test]
    fn no_seeder_stall_stays_enodata_when_the_prefix_probe_fails() {
        assert_eq!(
            settle_stalled_read(ReadStallCause::NoSeeder, None),
            StalledOutcome::Empty(ReadStallCause::NoSeeder),
            "a failed prefix probe must not replace the no-seeder verdict"
        );
        let errno: libc::c_int = crate::domain::fs_error::FsError::from(
            crate::error::TorrentError::NoPeers("no seeder".to_string()),
        )
        .into();
        assert_eq!(errno, libc::ENODATA);
        assert_ne!(errno, libc::EIO);
    }

    /// A successful prefix probe is served as a short read regardless of the
    /// cause, so a partially downloaded range still makes visible progress.
    #[test]
    fn stalled_read_serves_the_completed_prefix_when_available() {
        for cause in [
            ReadStallCause::NoSeeder,
            ReadStallCause::CacheStall,
            ReadStallCause::SlowSwarm,
        ] {
            assert_eq!(
                settle_stalled_read(cause, Some(b"prefix".to_vec())),
                StalledOutcome::Prefix(b"prefix".to_vec())
            );
        }
    }

    /// a sourceless read (peer discovery already elapsed with no seeder) must
    /// not spend the no-seeder window again — it fails fast so the engine
    /// thread is freed for healthy reads instead of re-blocking per chunk.
    #[test]
    fn peer_wait_exhausted_no_seeder_fails_fast() {
        assert_eq!(
            piece_wait_window_secs(
                false,
                true,
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ),
            NO_SEEDER_FAST_FAIL_SECS
        );
        // A seeder connected mid-wait still gets the full timeout, even when
        // peer discovery had previously elapsed.
        assert_eq!(
            piece_wait_window_secs(
                true,
                true,
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ),
            DEFAULT_READ_TIMEOUT_SECS
        );
    }

    /// the no-seeder fast-fail may only trigger for a truly empty swarm — a
    /// leecher (`num_peers > 0, num_seeds == 0`) is not empty, so it keeps the
    /// regular no-seeder piece-wait window instead of failing in zero seconds.
    #[test]
    fn swarm_is_empty_requires_no_peers_and_no_seeds() {
        assert!(swarm_is_empty(0, 0));
        assert!(!swarm_is_empty(1, 0));
        assert!(!swarm_is_empty(0, 1));
        assert!(!swarm_is_empty(3, 2));
    }

    /// a "condition has held since" clock must measure one continuous window:
    /// a holding sample starts the clock, subsequent holding samples keep the
    /// original start, a sample that stops holding drops the entry, and a
    /// handle absent from the next sample set is dropped entirely.
    #[test]
    fn advance_condition_since_tracks_continuous_window() {
        use std::collections::HashMap;
        use std::time::{Duration, Instant};

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(5);
        let t2 = t0 + Duration::from_secs(9);

        let mut previous: HashMap<String, Instant> = HashMap::new();
        previous = advance_condition_since(&previous, &[("a".into(), true)], t0);
        assert_eq!(previous.get("a"), Some(&t0));

        // still empty at t1 → keeps the original start, so the published age
        // measures the continuous window (5s), not the last sample.
        previous =
            advance_condition_since(&previous, &[("a".into(), true), ("b".into(), true)], t1);
        assert_eq!(previous.get("a"), Some(&t0));
        assert_eq!(previous.get("b"), Some(&t1));

        // "a" gains a peer at t2 → dropped; "b" stays empty → keeps t1.
        previous =
            advance_condition_since(&previous, &[("a".into(), false), ("b".into(), true)], t2);
        assert!(!previous.contains_key("a"));
        assert_eq!(previous.get("b"), Some(&t1));

        // "b" gains a peer, then goes empty again → a fresh clock at t2, not
        // the pre-connection start it had before.
        previous = advance_condition_since(&previous, &[("b".into(), false)], t2);
        assert!(!previous.contains_key("b"));
        previous = advance_condition_since(&previous, &[("b".into(), true)], t2);
        assert_eq!(previous.get("b"), Some(&t2));
    }

    /// one pass must yield both facts `.stats` shows about a torrent's waiting:
    /// the oldest parked read's age and how many are parked.  The oldest wins
    /// (a late reader must not reset the report), and an info_hash with no
    /// parked read stays absent so `.stats` can drop its wait lines.
    #[test]
    fn waiting_reads_report_oldest_age_and_count() {
        use std::collections::HashMap;
        use std::time::{Duration, Instant};

        let t0 = Instant::now();
        let now = t0 + Duration::from_secs(12);
        let waits = [
            ("torrent-a", t0),
            // A reader that joined 7s ago must not reset torrent-a's wait,
            // but it must still be counted.
            ("torrent-a", t0 + Duration::from_secs(5)),
            ("torrent-b", t0 + Duration::from_secs(7)),
        ];
        let published = aggregate_waiting_reads(
            waits.iter().map(|(info_hash, since)| (*info_hash, *since)),
            now,
        );
        assert_eq!(
            published.get("torrent-a"),
            Some(&WaitingReads {
                oldest_secs: 12,
                count: 2
            })
        );
        assert_eq!(
            published.get("torrent-b"),
            Some(&WaitingReads {
                oldest_secs: 5,
                count: 1
            })
        );
        assert_eq!(published.get("torrent-c"), None);

        let empty: HashMap<String, WaitingReads> =
            aggregate_waiting_reads(std::iter::empty::<(&str, Instant)>(), now);
        assert!(empty.is_empty());
    }

    /// a read with a connected seeder uses the full window so a
    /// slow-but-present seeder is not failed fast.
    #[test]
    fn seeder_piece_wait_uses_full_timeout() {
        assert_eq!(
            piece_wait_window_secs(
                true,
                false,
                DEFAULT_READ_TIMEOUT_SECS,
                DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS
            ),
            DEFAULT_READ_TIMEOUT_SECS
        );
        assert_eq!(piece_wait_window_secs(true, false, 3, 60), 3);
    }

    /// With the first piece missing, the partial read is empty —
    /// the read must keep its existing NoPeers/Timeout error, not fabricate
    /// a short read out of nothing.
    #[test]
    fn partial_bounds_none_when_first_piece_missing() {
        // Timed out on start_piece itself → last_complete = start_piece - 1.
        assert_eq!(
            partial_read_bounds(4, 3, 262_144, 1_048_576, 2_097_152),
            None
        );
    }

    /// The completed prefix clamps to the requested end and to the
    /// piece boundary of the last completed piece — a full piece length.
    #[test]
    fn partial_bounds_cover_completed_prefix() {
        // 256 KiB pieces; read [1 MiB, 2 MiB) spans pieces 4..=7.  Timed out
        // on piece 6 → pieces 4-5 completed: return [1 MiB, 1.5 MiB).
        assert_eq!(
            partial_read_bounds(4, 5, 262_144, 1_048_576, 2_097_152),
            Some((1_572_864, 524_288))
        );
    }

    /// When the requested end lands before the piece boundary, the
    /// partial end must clamp to the request end, not overrun it into the
    /// still-missing piece's span.
    #[test]
    fn partial_bounds_clamp_to_request_end() {
        // end_offset (1_200_000) is inside piece 4's span and short of the
        // piece-5 boundary (1_310_720): the clamp must stop at the request.
        assert_eq!(
            partial_read_bounds(4, 4, 262_144, 1_048_576, 1_200_000),
            Some((1_200_000, 151_424))
        );
        // First piece missing → None, regardless of how the end clamps.
        assert_eq!(
            partial_read_bounds(4, 3, 262_144, 1_048_576, 1_200_000),
            None
        );
    }

    /// A `.stats` accessor that the engine has already seen must not move the
    /// demand window: only a new accessor (a changed counter) opens a fresh
    /// one, so the window measures "is someone still reading" rather than
    /// "has anyone ever read".
    #[test]
    fn reader_demand_window_opens_only_on_a_new_accessor() {
        let now = Instant::now();
        let window = Some(now + READER_DEMAND_TTL);

        assert_eq!(advance_reader_demand(1, 1, window, now), (1, window));

        let (seen, until) = advance_reader_demand(2, 1, window, now);
        assert_eq!(seen, 2);
        assert_eq!(until, Some(now + READER_DEMAND_TTL));
    }

    /// The window is live strictly before its deadline and dead at it — the
    /// boundary decides whether an idle daemon resumes publishing.
    #[test]
    fn reader_demand_window_expires_at_its_deadline() {
        let now = Instant::now();
        let deadline = now + READER_DEMAND_TTL;

        assert!(reader_demand_is_live(Some(deadline), now));
        assert!(reader_demand_is_live(
            Some(deadline),
            deadline - Duration::from_millis(1)
        ));
        assert!(!reader_demand_is_live(Some(deadline), deadline));
        assert!(!reader_demand_is_live(None, now));
    }

    /// The window must outlast the publish cadence: a reader polling `.stats`
    /// once per `SNAPSHOT_INTERVAL` has to keep the engine publishing between
    /// two of its reads, otherwise a monitoring reader would see the engine
    /// fall idle between polls and its second read would be stale.  Slower
    /// readers are outside that guarantee by design — their staleness is
    /// bounded by their own polling interval (see [`READER_DEMAND_TTL`]).
    #[test]
    fn reader_demand_window_covers_the_publish_cadence() {
        assert!(READER_DEMAND_TTL >= 2 * SNAPSHOT_INTERVAL);
    }

    /// A mutating command always publishes — it changes what `.stats` reports —
    /// while a read command only refreshes the rate-limited snapshot for a
    /// watching reader: an unwatched read burst (`dd bs=1 count=N`) must not
    /// rebuild the piece grid every tick.
    #[test]
    fn read_commands_publish_only_for_a_watching_reader() {
        let early = SNAPSHOT_INTERVAL - Duration::from_millis(1);

        assert!(should_publish_after_command(false, false, Duration::ZERO));
        assert!(should_publish_after_command(false, true, early));
        assert!(!should_publish_after_command(
            true,
            false,
            SNAPSHOT_INTERVAL
        ));
        assert!(!should_publish_after_command(true, true, early));
        assert!(should_publish_after_command(true, true, SNAPSHOT_INTERVAL));
    }

    #[test]
    fn join_thread_within_joins_a_finished_thread() {
        let join = Mutex::new(Some(thread::spawn(|| {})));
        assert!(join_thread_within(&join, Some(Duration::from_secs(5))));
        // The handle was taken, so nothing is left to join.
        assert!(join.lock().unwrap().is_none());
    }

    /// The abandonment branch: a thread that does not observe the stop flag must
    /// be given up on at the deadline, and the handle taken so a later
    /// `shutdown()`/`Drop` cannot block on it a second time.  This is the branch
    /// the daemon relies on to finish a container stop instead of being
    /// SIGKILLed.
    #[test]
    fn join_thread_within_abandons_a_wedged_thread() {
        let release = Arc::new(AtomicBool::new(false));
        let release_thread = Arc::clone(&release);
        let join = Mutex::new(Some(thread::spawn(move || {
            while !release_thread.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(5));
            }
        })));

        let start = Instant::now();
        assert!(
            !join_thread_within(&join, Some(Duration::from_millis(50))),
            "a thread that never exits must be reported, not joined"
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "the bounded join took {:?}",
            start.elapsed()
        );
        assert!(
            join.lock().unwrap().is_none(),
            "the abandoned thread's handle must be taken"
        );
        // A second call finds no handle and must not block either.
        assert!(join_thread_within(&join, Some(Duration::from_millis(50))));
        // Release the abandoned thread so the test leaves no thread behind.
        release.store(true, Ordering::Relaxed);
    }

    /// `shutdown_within` on a live engine must stop the engine *thread*, not
    /// merely report success: the stop flag aborts parked work on the next
    /// poll, so the thread joins well inside the grace.
    ///
    /// Two observations prove the thread is gone, because a `true` return
    /// alone is satisfied by a stub: the join handle was consumed out of its
    /// slot, and the command channel has no consumer left — a request sent
    /// after the stop never gets an answer.  A daemon that kept the thread
    /// alive while this reported `true` would unmount FUSE under a live
    /// engine, which is the defect the bound exists to prevent.
    #[test]
    #[ignore = "creates a real libtorrent session; run in the non-coverage runtime lane"]
    fn shutdown_within_stops_an_idle_engine() {
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let mut config = TorrentfsConfig::default_config();
        config.dht.enabled = Some(false);
        config.local_discovery.lsd_enabled = Some(false);
        config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
        let engine = DownloadEngine::new(cache_dir.path(), &config).expect("engine");

        // The engine is alive first, so the reply-less path below can only be
        // explained by the stop.
        assert!(
            engine.get_pieces_status("idle-engine", 0).is_ok(),
            "the engine thread must answer a command before the stop"
        );

        let start = Instant::now();
        assert!(
            engine.shutdown_within(Duration::from_secs(5)),
            "an idle engine must stop inside the grace"
        );
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "shutdown_within took {:?}",
            start.elapsed()
        );
        assert!(
            engine.join.lock().unwrap().is_none(),
            "a successful stop must consume the engine thread's join handle"
        );
        assert!(
            engine.get_pieces_status("idle-engine", 0).is_err(),
            "the engine thread still answered a command after shutdown_within \
             reported success, so it never exited"
        );
        assert!(
            engine.shutdown_within(Duration::from_millis(1)),
            "a stopped engine reports success immediately"
        );
    }

    /// A dropped `piece_finished` alert leaves the bytes on disk while the
    /// cache metadata keeps rendering the mark as wanted (`[N]`). The resync
    /// must find exactly that piece and re-register the final mark — this is
    /// the convergence evidence, not just "a resync request was sent".
    #[test]
    fn resync_registers_the_final_piece_mark_after_a_dropped_alert(
    ) -> crate::error::TorrentResult<()> {
        let dir = tempfile::TempDir::new().unwrap();
        let cache = Arc::new(Mutex::new(CacheManager::new(dir.path(), 64 * 1024 * 1024)?));
        let store = PieceStore::new(cache.clone());
        let info_hash = "abcdef0123456789abcdef0123456789abcdef01";
        const NUM_PIECES: i64 = 4;

        // libtorrent completed every piece: the bytes are on disk.
        for piece in 0..NUM_PIECES {
            let key = PieceStore::piece_key(info_hash, piece as i32);
            let path = cache.lock().unwrap().ensure_piece_dir(&key)?;
            std::fs::write(&path, vec![0xA5u8; 32])?;
        }
        // The dropped alert means the metadata missed the last piece, so the
        // `.stats` marker still renders as wanted.
        for piece in 0..NUM_PIECES - 1 {
            assert!(store.register_finished_piece(info_hash, piece as i32)?);
        }
        let last = (NUM_PIECES - 1) as i32;
        let last_key = PieceStore::piece_key(info_hash, last);
        assert!(!cache.lock().unwrap().has_piece(&last_key));

        let missing = missing_piece_marks(
            NUM_PIECES,
            |_| true,
            |piece| store.has_piece(info_hash, piece),
        );
        assert_eq!(missing, vec![last], "resync must find the lost mark");

        // Applying the resync turns the final marker back on; `.stats` renders
        // it from the same `has_piece` predicate.
        for piece in &missing {
            assert!(store.register_finished_piece(info_hash, *piece)?);
        }
        assert!(cache.lock().unwrap().has_piece(&last_key));
        assert!(missing_piece_marks(
            NUM_PIECES,
            |_| true,
            |piece| { store.has_piece(info_hash, piece) }
        )
        .is_empty());
        Ok(())
    }

    /// C-5.5.3 / AC-36 (isolation boundary): the storage's publish-failure
    /// registry reports exactly the piece whose publish failed and clears it
    /// again.  The real failure *delivery* from the C++ storage, and the
    /// post-processing FUSE/peer observation, stay runtime criteria.
    #[test]
    fn publish_failure_registry__reports_and_clears_only_the_failed_piece() {
        let hash = "8d969eef6ecad3c29a3a629280e686cff8ca2d3f";
        let index = 7;
        assert!(!libtorrent_sys::fault::piece_publish_failed(hash, index));
        libtorrent_sys::fault::mark_piece_publish_failed(hash, index);
        assert!(libtorrent_sys::fault::piece_publish_failed(hash, index));
        assert!(
            !libtorrent_sys::fault::piece_publish_failed(hash, index + 1),
            "the failure must be scoped to its piece"
        );
        libtorrent_sys::fault::clear_piece_publish_failed(hash, index);
        assert!(!libtorrent_sys::fault::piece_publish_failed(hash, index));
    }
    /// A truncated prefix piece ends the prefix at its first unserviceable
    /// byte even when complete pieces follow it: the bytes are never spliced
    /// across the truncation.
    #[test]
    fn published_prefix__stops_at_the_first_truncated_piece() {
        let piece_length = 4u64;
        let complete = vec![7u8; 4];
        let truncated = vec![9u8; 2];
        let pieces: Vec<Vec<u8>> = vec![complete.clone(), truncated, complete.clone()];
        let prefix = published_prefix(0, 2, piece_length, 0, 12, |index| {
            Some(pieces[index as usize].clone())
        });
        assert_eq!(
            prefix, complete,
            "the prefix must stop at the truncated piece, not cross it"
        );
    }

    /// A read that can hand over a published prefix is answered before any
    /// recovery: the parked loop must not clear errors, resume, re-announce or
    /// re-demand the failed piece ahead of that short read, and the delivered
    /// bytes are exactly the published prefix.  A read that starts inside the
    /// failed piece or has an empty prefix has nothing to deliver and still
    /// recovers.  No session is created; the production decision functions run
    /// over a real cache tree.
    #[test]
    fn published_prefix__is_delivered_before_any_recovery() {
        let temp_dir = tempfile::TempDir::new().expect("cache dir");
        let cache = Arc::new(Mutex::new(
            CacheManager::new(temp_dir.path(), 1024 * 1024).expect("cache"),
        ));
        let store = PieceStore::new(cache.clone());
        let hash = "fedcba9876543210fedcba9876543210fedcba98";
        let piece_length = 4096u64;
        let first = vec![0x33u8; 4096];
        let key = |index: i32| PieceStore::piece_key(hash, index);
        let path = cache
            .lock()
            .expect("cache")
            .ensure_piece_dir(&key(0))
            .expect("piece path");
        std::fs::write(&path, &first).expect("write piece");
        cache
            .lock()
            .expect("cache")
            .add_piece(&key(0), first.len() as u64)
            .expect("publish piece");
        store
            .register_piece(hash, 0, piece_length)
            .expect("register piece 0");
        libtorrent_sys::fault::mark_piece_publish_failed(hash, 1);

        // The crossing read has a published prefix to hand over, so the parked
        // loop answers it without running the recovery first.
        assert!(
            super::read_has_deliverable_prefix(
                &store,
                hash,
                0,
                1,
                piece_length,
                0,
                piece_length * 2
            ),
            "a crossing read must be answered from its published prefix first"
        );
        match failed_piece_outcome(0, 1, piece_length, 0, piece_length * 2, |index| {
            store.read_piece(&key(index)).ok()
        }) {
            Some(Ok(bytes)) => assert_eq!(bytes, first, "the short read must be the exact prefix"),
            other => panic!("expected the published prefix, got {other:?}"),
        }

        // A read that starts inside the failed piece answers the piece error
        // and has no prefix to deliver.
        assert!(
            !super::read_has_deliverable_prefix(
                &store,
                hash,
                1,
                1,
                piece_length,
                piece_length,
                piece_length * 2
            ),
            "a read inside the failed piece has no prefix to deliver"
        );

        // A genuinely empty prefix: the failed piece is ahead of the request and
        // nothing before it is published.  The answer is `None` (the bounded
        // wait), not the piece error, and nothing is deliverable.
        let empty_dir = tempfile::TempDir::new().expect("cache dir");
        let empty_cache = Arc::new(Mutex::new(
            CacheManager::new(empty_dir.path(), 1024 * 1024).expect("cache"),
        ));
        let empty_store = PieceStore::new(empty_cache);
        let empty_hash = "00112233445566778899aabbccddeeff00112233";
        libtorrent_sys::fault::mark_piece_publish_failed(empty_hash, 1);
        match failed_piece_outcome(0, 1, piece_length, 0, piece_length * 2, |index| {
            empty_store
                .read_piece(&PieceStore::piece_key(empty_hash, index))
                .ok()
        }) {
            None => {}
            other => panic!(
                "an unpublished prefix must be the bounded wait, not the piece error, got {other:?}"
            ),
        }
        assert!(
            !super::read_has_deliverable_prefix(
                &empty_store,
                empty_hash,
                0,
                1,
                piece_length,
                0,
                piece_length * 2
            ),
            "an empty prefix must fall through to the bounded wait"
        );
        libtorrent_sys::fault::clear_piece_publish_failed(empty_hash, 1);
        libtorrent_sys::fault::clear_piece_publish_failed(hash, 1);
    }

    /// The parked-read loop is the real control flow of `poll_pending_reads`:
    /// a read that can hand over a published prefix is answered before any
    /// recovery (poll, then finish), while a read with nothing to deliver —
    /// a genuinely empty prefix, where the failed piece is ahead of the request
    /// and nothing before it is published, or the piece error from inside the
    /// failed piece — recovers first (recover, then poll).  Reverting the
    /// ordering to "recover unconditionally first" fails this test.  A recorder
    /// stands in for the engine, so no session is created.
    #[test]
    fn parked_reads__answer_a_prefix_before_recovering() {
        use super::{step_parked_reads, ParkedReadOps, PendingRead, ReadPhase};
        use crate::infrastructure::download::types::{TorrentState, TorrentStatus};
        use crate::infrastructure::metadata::TorrentInfo;
        use std::collections::HashSet;
        use std::sync::mpsc::sync_channel;

        struct Recorder {
            calls: Vec<String>,
        }

        impl ParkedReadOps for Recorder {
            fn poll(
                &mut self,
                read: &mut PendingRead,
            ) -> Option<crate::error::TorrentResult<Vec<u8>>> {
                self.calls.push(format!("poll:{}", read.info_hash));
                Some(Err(TorrentError::PieceNotReady("answered".to_string())))
            }

            fn finish(
                &mut self,
                read: &PendingRead,
                _result: crate::error::TorrentResult<Vec<u8>>,
            ) {
                self.calls.push(format!("finish:{}", read.info_hash));
            }

            fn recover(&mut self, read: &PendingRead) {
                self.calls.push(format!("recover:{}", read.info_hash));
            }
        }

        let piece_length = 16_384u64;
        let mut torrent = Vec::new();
        torrent.push(b'd');
        torrent.extend_from_slice(b"4:infod");
        torrent.extend_from_slice(b"6:lengthi32768e");
        torrent.extend_from_slice(b"4:name5:multi");
        torrent.extend_from_slice(b"12:piece lengthi16384e");
        torrent.extend_from_slice(b"6:pieces40:");
        torrent.extend_from_slice(&[0u8; 40]);
        torrent.extend_from_slice(b"ee");
        let info = Arc::new(TorrentInfo::from_bytes(torrent).expect("two-piece torrent parses"));

        let make_store = || -> (tempfile::TempDir, PieceStore) {
            let dir = tempfile::TempDir::new().expect("cache dir");
            let cache = Arc::new(Mutex::new(
                CacheManager::new(dir.path(), 1024 * 1024).expect("cache"),
            ));
            (dir, PieceStore::new(cache))
        };
        let publish = |store: &PieceStore, hash: &str, index: i32, bytes: &[u8]| {
            let path = store
                .cache_manager()
                .lock()
                .expect("cache")
                .ensure_piece_dir(&PieceStore::piece_key(hash, index))
                .expect("piece path");
            std::fs::write(&path, bytes).expect("write piece");
            store
                .cache_manager()
                .lock()
                .expect("cache")
                .add_piece(&PieceStore::piece_key(hash, index), bytes.len() as u64)
                .expect("publish piece");
            let _ = store.register_piece(hash, index, bytes.len() as u64);
        };

        let parked = |hash: &str,
                      start_piece: i32,
                      end_piece: i32,
                      absolute_offset: u64,
                      end_offset: u64|
         -> PendingRead {
            let (reply, _rx) = sync_channel(1);
            let now = Instant::now();
            PendingRead {
                info: info.clone(),
                file_index: 0,
                offset: absolute_offset,
                size: (end_offset - absolute_offset) as u32,
                info_hash: hash.to_string(),
                piece_length,
                num_pieces: 2,
                total_size: piece_length * 2,
                absolute_offset,
                end_offset,
                start_piece,
                end_piece,
                cached_pieces: HashSet::new(),
                current_piece: start_piece,
                reply,
                phase: ReadPhase::PieceWait,
                phase_start: now,
                phase_deadline: now + Duration::from_secs(60),
                status: TorrentStatus {
                    state: TorrentState::Downloading,
                    progress: 0.0,
                    total_done: 0,
                    total: piece_length * 2,
                    download_rate: 0,
                    upload_rate: 0,
                    total_download: 0,
                    total_upload: 0,
                    num_peers: 0,
                    num_seeds: 0,
                },
                is_peer_wait_exhausted: false,
                has_seeder: false,
                piece_wait_start: now,
                peer_wait_elapsed: Duration::ZERO,
                stale_blockers: Vec::new(),
                saw_checking: false,
                reader_id: None,
                waiting_since: now,
                settle_kick_at: now,
                settle_rebased: false,
                stale_publish_recheck_done: false,
            }
        };

        // A published prefix: poll and finish, no recovery.
        let prefix_hash = "1111222233334444555566667777888899990000";
        let (_prefix_dir, prefix_store) = make_store();
        publish(&prefix_store, prefix_hash, 0, &vec![0x44u8; 16_384]);
        libtorrent_sys::fault::mark_piece_publish_failed(prefix_hash, 1);
        let mut ops = Recorder { calls: Vec::new() };
        let remaining = step_parked_reads(
            &prefix_store,
            vec![parked(prefix_hash, 0, 1, 0, piece_length * 2)],
            &mut ops,
        );
        assert_eq!(
            ops.calls,
            vec![
                format!("poll:{prefix_hash}"),
                format!("finish:{prefix_hash}")
            ],
            "a read with a published prefix must be answered before any recovery"
        );
        assert!(
            remaining.is_empty(),
            "an answered read is finished, not re-parked"
        );
        libtorrent_sys::fault::clear_piece_publish_failed(prefix_hash, 1);

        // A genuinely empty prefix: recover first, then poll.
        let empty_hash = "0000999988887777666655554444333322221111";
        let (_empty_dir, empty_store) = make_store();
        libtorrent_sys::fault::mark_piece_publish_failed(empty_hash, 1);
        let mut ops = Recorder { calls: Vec::new() };
        step_parked_reads(
            &empty_store,
            vec![parked(empty_hash, 0, 1, 0, piece_length * 2)],
            &mut ops,
        );
        assert_eq!(
            ops.calls,
            vec![
                format!("recover:{empty_hash}"),
                format!("poll:{empty_hash}"),
                format!("finish:{empty_hash}")
            ],
            "an empty prefix must recover before the read is polled"
        );

        // The piece error from inside the failed piece: recover first, then poll.
        let mut ops = Recorder { calls: Vec::new() };
        step_parked_reads(
            &empty_store,
            vec![parked(empty_hash, 1, 1, piece_length, piece_length * 2)],
            &mut ops,
        );
        assert_eq!(
            ops.calls,
            vec![
                format!("recover:{empty_hash}"),
                format!("poll:{empty_hash}"),
                format!("finish:{empty_hash}")
            ],
            "a read inside the failed piece must recover before it is polled"
        );
        libtorrent_sys::fault::clear_piece_publish_failed(empty_hash, 1);
    }

    /// A record whose piece has since been published must not truncate a
    /// crossing read: the final file is the evidence the failure is over, so
    /// the record and the incomplete registration are dropped before the range
    /// is judged, and the read still returns every byte of the range.  The
    /// production decision functions run over a real cache tree; no session is
    /// created.
    #[test]
    fn stale_publish_record__a_republished_piece_does_not_truncate_a_crossing_read() {
        let temp_dir = tempfile::TempDir::new().expect("cache dir");
        let cache = Arc::new(Mutex::new(
            CacheManager::new(temp_dir.path(), 1024 * 1024).expect("cache"),
        ));
        let store = PieceStore::new(cache.clone());
        let hash = "0123456789abcdef0123456789abcdef01234567";
        let piece_length = 4096u64;
        let first = vec![0x11u8; 4096];
        let second = vec![0x22u8; 4096];
        let key = |index: i32| PieceStore::piece_key(hash, index);
        let publish = |index: i32, bytes: &[u8]| {
            let path = cache
                .lock()
                .expect("cache")
                .ensure_piece_dir(&key(index))
                .expect("piece path");
            std::fs::write(&path, bytes).expect("write piece");
            cache
                .lock()
                .expect("cache")
                .add_piece(&key(index), bytes.len() as u64)
                .expect("publish piece");
        };
        publish(0, &first);
        publish(1, &second);
        store
            .register_piece(hash, 0, piece_length as u64)
            .expect("register piece 0");
        store
            .register_incomplete_piece(hash, 1)
            .expect("register the stale incomplete piece 1");
        libtorrent_sys::fault::mark_piece_publish_failed(hash, 1);

        // The unresolved record alone clips the crossing read to the first
        // piece: this is the regression the sweep removes.
        let clipped = failed_piece_outcome(0, 1, piece_length, 0, piece_length * 2, |index| {
            store.read_piece(&key(index)).ok()
        });
        match clipped {
            Some(Ok(bytes)) => assert_eq!(
                bytes, first,
                "the stale record alone would clip the crossing read"
            ),
            other => panic!("expected the clipped prefix, got {other:?}"),
        }

        assert_eq!(
            super::clear_stale_publish_failure_at(&store, hash, 1, piece_length),
            Some(true),
            "the published final file must clear the stale record"
        );
        assert!(
            !libtorrent_sys::fault::piece_publish_failed(hash, 1),
            "the stale record must be gone"
        );
        assert!(
            store.is_piece_complete(hash, 1),
            "the republished piece is complete in the cache"
        );
        let mut full = first.clone();
        full.extend_from_slice(&second);
        let crossing = read_range_from_pieces(
            0,
            1,
            piece_length,
            2,
            piece_length * 2,
            0,
            piece_length * 2,
            (piece_length * 2) as u32,
            |index| store.read_piece(&key(index)).ok(),
        )
        .expect("the crossing read must serve from disk");
        assert_eq!(
            crossing, full,
            "the crossing read must return every byte, not stop at the stale record"
        );
    }

    /// AC-37 isolation boundary: the same fixture first observes the two-piece
    /// range available, then consumes a publication failure and checks the
    /// production decision.  The failed piece is unavailable (positive-length
    /// `EIO`), its completion is not restored, and one request that starts two
    /// bytes before the piece boundary returns exactly the published prefix.
    /// The piece reader is a fake over a real cache tree; no session is
    /// created.  The ruling on C-5.5.4 (design `092dab68`) decides by where
    /// the read starts, so the same fixture checks the crossing prefix, the
    /// in-piece error and the hole-before-the-failure short read.
    #[test]
    fn failed_piece_read__serves_the_published_prefix_and_eio_on_the_failed_piece() {
        let temp_dir = tempfile::TempDir::new().expect("cache dir");
        let cache = Arc::new(Mutex::new(
            CacheManager::new(temp_dir.path(), 1024 * 1024).expect("cache"),
        ));
        let store = PieceStore::new(cache.clone());
        let hash = "abcdef0123456789abcdef0123456789abcdef01";
        let piece_length = 16u64;
        let first: Vec<u8> = (0..16u8).collect();
        let second: Vec<u8> = (16..32u8).collect();
        let key = |index: i32| PieceStore::piece_key(hash, index);
        let publish = |index: i32, bytes: &[u8]| {
            let path = cache
                .lock()
                .expect("cache")
                .ensure_piece_dir(&key(index))
                .expect("piece path");
            std::fs::write(&path, bytes).expect("write piece");
            cache
                .lock()
                .expect("cache")
                .add_piece(&key(index), bytes.len() as u64)
                .expect("publish piece");
        };
        publish(0, &first);
        publish(1, &second);

        // The same fixture first observes the cross-piece range as available.
        let full = read_range_from_pieces(0, 1, piece_length, 2, 32, 14, 18, 4, |index| {
            store.read_piece(&key(index)).ok()
        })
        .expect("the published range is serviceable");
        let mut expected = first[14..16].to_vec();
        expected.extend_from_slice(&second[..2]);
        assert_eq!(full, expected);

        // A failed publish leaves no final piece behind: the piece is no longer
        // complete before a re-publish.
        cache
            .lock()
            .expect("cache")
            .delete_piece(&key(1))
            .expect("removed the unpublished piece");
        assert!(
            !store.is_piece_complete(hash, 1),
            "the failed piece must not be complete before a re-publish"
        );

        // A request that starts in the published prefix and crosses into the
        // failed piece returns exactly the prefix bytes, even with the failure
        // record gone: the answer follows the request start, not the record.
        let prefix = failed_piece_outcome(0, 1, piece_length, 14, 18, |index| {
            store.read_piece(&key(index)).ok()
        })
        .expect("a crossing read is answered")
        .expect("the published prefix is serviceable");
        assert_eq!(prefix, &first[14..16]);

        // A positive-length read that starts inside the failed piece is EIO.
        let err = failed_piece_outcome(1, 1, piece_length, 16, 20, |index| {
            store.read_piece(&key(index)).ok()
        })
        .expect("a read inside the failed piece is answered")
        .expect_err("the failed piece must not be served");
        assert!(
            matches!(err, TorrentError::PieceNotReady(_)),
            "the failed piece must answer EIO, got {err:?}"
        );

        // A hole before the failed piece ends the short read there instead of
        // failing the whole request (the ruling's "首个不可服务字节").
        let hole = failed_piece_outcome(0, 2, piece_length, 0, 40, |index| {
            store.read_piece(&key(index)).ok()
        })
        .expect("a crossing read over a hole is answered")
        .expect("the published prefix before the hole is serviceable");
        assert_eq!(hole, &first[..]);

        // An empty prefix is not a piece error: the read stays parked so C-4.2
        // can judge it once its first piece is published.
        assert!(
            failed_piece_outcome(1, 2, piece_length, 16, 40, |index| {
                store.read_piece(&key(index)).ok()
            })
            .is_none(),
            "an unserviceable start must leave the read parked, not answer EIO"
        );

        // An ordinary missing piece of an ordinary range stays PieceNotReady:
        // the prefix short read belongs to the publication-failure decision.
        let err = read_range_from_pieces(0, 1, piece_length, 2, 32, 14, 18, 4, |index| {
            store.read_piece(&key(index)).ok()
        })
        .expect_err("a missing piece in the range must stay PieceNotReady");
        assert!(matches!(err, TorrentError::PieceNotReady(_)));
    }

    /// AC-36 isolation boundary: the private test ABI drives the production
    /// `PieceStorage::write_block`/`finish_piece` path over a real cache tree.
    /// Each injected failure must fail the completion, leave no final piece and
    /// no `.incomplete` marker, and leave the production read predicate
    /// non-hit.  No libtorrent session is created.
    #[test]
    fn publish_failure__leaves_no_final_piece_or_marker() {
        use std::ffi::{c_char, c_void, CString};

        extern "C" {
            fn lt_test_piece_storage_create(
                base_path: *const c_char,
                info_hash_hex: *const c_char,
                torrent_bytes: *const c_char,
                len: i32,
            ) -> *mut c_void;
            fn lt_test_piece_storage_write_block(
                storage: *mut c_void,
                piece: i32,
                offset: i32,
                buf: *const c_char,
                size: i32,
            ) -> i32;
            fn lt_test_piece_storage_destroy(storage: *mut c_void);
        }

        let dir = tempfile::TempDir::new().expect("cache dir");
        let hash = "abcdef0123456789abcdef0123456789abcdef01";
        let base = CString::new(dir.path().to_str().expect("utf-8 temp path")).expect("no NUL");
        let hash_c = CString::new(hash).expect("no NUL");
        let mut torrent = Vec::new();
        torrent.push(b'd');
        torrent.extend_from_slice(b"4:infod");
        torrent.extend_from_slice(b"6:lengthi16e");
        torrent.extend_from_slice(b"4:name3:foo");
        torrent.extend_from_slice(b"12:piece lengthi16384e");
        torrent.extend_from_slice(b"6:pieces20:");
        torrent.extend_from_slice(&[0u8; 20]);
        torrent.extend_from_slice(b"ee");
        let block = [0u8; 16];
        let piece_path = dir.path().join(hash).join(format!("{hash}:piece:0"));
        let marker_path = dir
            .path()
            .join(hash)
            .join(format!("{hash}:piece:0.incomplete"));

        for kind in [
            libtorrent_sys::fault::WRITE,
            libtorrent_sys::fault::FSYNC,
            libtorrent_sys::fault::RENAME,
        ] {
            let storage = unsafe {
                lt_test_piece_storage_create(
                    base.as_ptr(),
                    hash_c.as_ptr(),
                    torrent.as_ptr() as *const c_char,
                    torrent.len() as i32,
                )
            };
            assert!(!storage.is_null(), "test storage must build");
            libtorrent_sys::fault::inject(hash, kind);
            let ok = unsafe {
                lt_test_piece_storage_write_block(
                    storage,
                    0,
                    0,
                    block.as_ptr() as *const c_char,
                    block.len() as i32,
                )
            };
            assert_eq!(ok, 0, "failure kind {kind} must fail the completion");
            assert!(
                !piece_path.is_file(),
                "kind {kind} left a final piece behind"
            );
            assert!(
                !marker_path.exists(),
                "kind {kind} left an .incomplete marker"
            );
            assert!(
                libtorrent_sys::fault::piece_publish_failed(hash, 0),
                "kind {kind} must record the failure for the read path"
            );
            libtorrent_sys::fault::clear_piece_publish_failed(hash, 0);
            unsafe { lt_test_piece_storage_destroy(storage) };
        }
    }
}
