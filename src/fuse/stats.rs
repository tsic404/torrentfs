//! StatsGenerator — generates the .stats file content.
//! Extracted from TorrentFs to separate stats generation from FUSE protocol handling.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use crate::cache::CacheManager;
use crate::db::{Database, Torrent, TorrentStatus};
use crate::infrastructure::config::DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS;
use crate::infrastructure::download::PieceStatus;
use crate::infrastructure::download::PieceStore;
use crate::infrastructure::download::SessionStats;
use crate::infrastructure::metadata::TrackerEntry;
use crate::infrastructure::metrics::MetricsSnapshot;
use crate::services::download::DownloadService;

/// Format bytes into human-readable form.
pub fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

/// Format a number with thousand separators.
pub fn format_num(n: u64) -> String {
    let s = n.to_string();
    let len = s.len();
    let mut result = String::with_capacity(len + (len.saturating_sub(1)) / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (len - i) % 3 == 0 {
            result.push(',');
        }
        result.push(c);
    }
    result
}

/// Render the cache-usage value for `.stats` with usage capped at the limit.
///
/// `CacheManager::current_size` can transiently exceed `max_cache_size`:
/// `evict_lru` never evicts a piece libtorrent is still writing, so it accepts
/// an over-budget state until the next pass. The raw ratio would print an
/// impossible `200.0%`, reading as a broken limit. Cap the displayed usage at
/// the limit and report the remainder as pending eviction instead.
fn format_cache_usage(current: u64, max: u64) -> String {
    if max == 0 {
        return format!("{} / {} (0.0%)", format_bytes(current), format_bytes(max));
    }
    let used = current.min(max);
    let pct = (used as f64 / max as f64) * 100.0;
    if current > max {
        format!(
            "{} / {} ({:.1}%, {} pending eviction)",
            format_bytes(used),
            format_bytes(max),
            pct,
            format_bytes(current - max)
        )
    } else {
        format!(
            "{} / {} ({:.1}%)",
            format_bytes(used),
            format_bytes(max),
            pct
        )
    }
}

// ── Shared helpers ──────────────────────────────────────────────────────────

const BANNER: &str = "===========================================================\n";
const BANNER_LINE: &str = "===========================================================";

/// Degraded rendering shared by every stats layer when the state lock is
/// held: the read still returns promptly with the usual banner shape instead
/// of stalling behind an ingest transaction (C-6.5.1 / F6).
pub(crate) fn locked_rendering() -> Vec<u8> {
    format!("  Database busy (locked)\n\n{BANNER_LINE}\n").into_bytes()
}

fn write_banner(output: &mut String, subtitle: Option<&str>) {
    let version = env!("CARGO_PKG_VERSION");
    output.push_str(BANNER);
    if let Some(sub) = subtitle {
        output.push_str(&format!("  torrentfs v{} — {}\n", version, sub));
    } else {
        output.push_str(&format!("  torrentfs v{}\n", version));
    }
    output.push_str(BANNER);
    output.push_str("\n\n");
}

fn write_overview(
    output: &mut String,
    creation_time: Duration,
    db: &Option<Arc<Mutex<Database>>>,
    session_stats: Option<&SessionStats>,
    get_cache_manager: &impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
    listen_addr: &str,
) {
    let now = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let uptime_secs = now.as_secs().saturating_sub(creation_time.as_secs());
    let uptime_h = uptime_secs / 3600;
    let uptime_m = (uptime_secs % 3600) / 60;
    let uptime_s = uptime_secs % 60;

    output.push_str("-- Overview --\n");
    output.push_str(&format!(
        "  Uptime:       {}h {}m {}s\n",
        uptime_h, uptime_m, uptime_s
    ));
    output.push_str("  Mount:        (dynamic)\n");

    let db_path = if db.is_some() { "(active)" } else { "(none)" };
    output.push_str(&format!("  Database:     {}\n", db_path));

    let (cache_total_size, cache_max_size, cache_dir_str) =
        if let Some(ref cm) = get_cache_manager() {
            if let Ok(cm_guard) = cm.try_lock() {
                (
                    cm_guard.current_size(),
                    cm_guard.max_cache_size(),
                    "(cache)",
                )
            } else {
                (0, 0, "(locked)")
            }
        } else {
            (0, 0, "(none)")
        };
    output.push_str(&format!("  Cache Dir:    {}\n", cache_dir_str));
    output.push_str(&format!(
        "  Cache Usage:  {}\n",
        format_cache_usage(cache_total_size, cache_max_size)
    ));

    if let Some(ss) = session_stats {
        output.push_str(&format!("  Listen:       {}\n", listen_addr));
        output.push_str(&format!("  DHT Nodes:    {}\n", ss.dht_nodes));
    } else {
        output.push_str("  Listen:       (not available)\n");
        output.push_str("  DHT Nodes:    —\n");
    }
}

fn write_global_rates(output: &mut String, session_stats: Option<&SessionStats>) {
    output.push_str("\n-- Global Rates --\n");
    if let Some(ss) = session_stats {
        output.push_str(&format!(
            "  Download Rate:  {}/s\n",
            format_bytes(ss.download_rate as u64)
        ));
        output.push_str(&format!(
            "  Upload Rate:    {}/s\n",
            format_bytes(ss.upload_rate as u64)
        ));
        output.push_str(&format!(
            "  Total DL:       {}\n",
            format_bytes(ss.total_downloaded as u64)
        ));
        output.push_str(&format!(
            "  Total UL:       {}\n",
            format_bytes(ss.total_uploaded as u64)
        ));
    } else {
        output.push_str("  Download Rate:  —\n");
        output.push_str("  Upload Rate:    —\n");
        output.push_str("  Total DL:       —\n");
        output.push_str("  Total UL:       —\n");
    }
}

fn write_connections(output: &mut String, session_stats: Option<&SessionStats>) {
    output.push_str("\n-- Connections --\n");
    if let Some(ss) = session_stats {
        output.push_str(&format!("  Connected:      {}\n", ss.peers_connected));
        output.push_str(&format!("  Half-open:      {}\n", ss.half_open_connections));
        output.push_str("  Total Attempts: —\n");
    } else {
        output.push_str("  Connected:      —\n");
        output.push_str("  Half-open:      —\n");
        output.push_str("  Total Attempts: —\n");
    }
}

fn write_torrent_overview_counts(output: &mut String, db: &Option<Arc<Mutex<Database>>>) {
    output.push_str("\n-- Torrents --\n");
    // Rendering never waits for the state database (F6 / C-6.5.1): an ingest
    // transaction can hold the single connection for seconds, so a contended
    // lock degrades the values instead of stalling the dispatch thread.
    // `None` means "no database configured" (zeroes, as the pre-contract
    // behaviour) and must stay distinct from a lock that was merely busy.
    let counts = match db.as_ref() {
        Some(db) => match db.try_lock() {
            Ok(guard) => {
                let (pending, downloading, seeding, error, total) = guard
                    .get_torrent_counts_by_status()
                    .unwrap_or((0, 0, 0, 0, 0));
                let unique_info_hashes = guard
                    .count_unique_info_hashes()
                    .unwrap_or(0);
                Some((
                    total,
                    unique_info_hashes,
                    pending,
                    downloading,
                    seeding,
                    error,
                ))
            }
            Err(_) => None,
        },
        None => Some((0, 0, 0, 0, 0, 0)),
    };

    match counts {
        Some((total, unique, pending, downloading, seeding, error)) => {
            output.push_str(&format!(
                "  Total: {}  Unique: {}  Pending: {}  Downloading: {}  Seeding: {}  Error: {}\n",
                total, unique, pending, downloading, seeding, error
            ));
        }
        None => {
            output.push_str(
                "  Total: (locked)  Unique: (locked)  Pending: (locked)  \
                 Downloading: (locked)  Seeding: (locked)  Error: (locked)\n",
            );
        }
    }
}

fn write_global_cache_summary(
    output: &mut String,
    get_cache_manager: &impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
) {
    output.push_str("\n-- Cache --\n");
    let (global_hits, global_misses, global_evictions) = if let Some(cm) = get_cache_manager() {
        if let Ok(cm_guard) = cm.try_lock() {
            (
                cm_guard.hit_count,
                cm_guard.miss_count,
                cm_guard.eviction_count,
            )
        } else {
            (0, 0, 0)
        }
    } else {
        (0, 0, 0)
    };
    let global_total = global_hits + global_misses;
    let hit_rate = if global_total > 0 {
        (global_hits as f64 / global_total as f64) * 100.0
    } else {
        0.0
    };
    output.push_str(&format!(
        "  Hits: {}  Misses: {}  Hit Rate: {:.1}%  Evictions: {}\n",
        format_num(global_hits),
        format_num(global_misses),
        hit_rate,
        format_num(global_evictions)
    ));
}

fn write_performance(output: &mut String) {
    output.push_str("\n-- Performance --\n");
    output.push_str("  Tick Interval:  1000 ms\n");
    output.push_str("  Memory (RSS):   —\n");
}

fn hit_rate(hits: u64, misses: u64) -> f64 {
    let total = hits + misses;
    if total > 0 {
        (hits as f64 / total as f64) * 100.0
    } else {
        0.0
    }
}

/// Render the observability counters. Absent counters (no
/// metrics wired, e.g. unit tests) render as zeroes/`—`.
fn write_observability(output: &mut String, metrics: Option<&MetricsSnapshot>) {
    output.push_str("\n-- Observability --\n");

    let m = metrics.cloned().unwrap_or_default();

    output.push_str(&format!(
        "  Cache L1 (memory):   hits {}  misses {}  hit rate {:.1}%  entries {}\n",
        format_num(m.l1_hits),
        format_num(m.l1_misses),
        hit_rate(m.l1_hits, m.l1_misses),
        format_num(m.l1_entries)
    ));
    output.push_str(&format!(
        "  Cache L2 (disk):     hits {}  misses {}  hit rate {:.1}%\n",
        format_num(m.l2_hits),
        format_num(m.l2_misses),
        hit_rate(m.l2_hits, m.l2_misses)
    ));
    output.push_str(&format!(
        "  Cache L3 (metadata): hits {}  misses {}  hit rate {:.1}%\n",
        format_num(m.l3_hits),
        format_num(m.l3_misses),
        hit_rate(m.l3_hits, m.l3_misses)
    ));
    output.push_str(&format!(
        "  Deferred reads:      {}  Pending: {} current / {} peak\n",
        format_num(m.deferred_reads),
        format_num(m.pending_reads_current),
        format_num(m.pending_reads_peak)
    ));
    output.push_str(&format!(
        "  Poll hit rate:       hits {} / checks {} ({:.1}%)\n",
        format_num(m.poll_hits),
        format_num(m.poll_checks),
        hit_rate(m.poll_hits, m.poll_checks)
    ));
    output.push_str(&format!(
        "  Download queue:      {} current / {} peak\n",
        format_num(m.download_queue_current),
        format_num(m.download_queue_peak)
    ));
    output.push_str(&format!(
        "  Workers:             {} active / {} peak\n",
        format_num(m.workers_active),
        format_num(m.workers_peak)
    ));

    let avg_wait_us = if m.lock_acquires > 0 {
        m.lock_wait_nanos / m.lock_acquires / 1_000
    } else {
        0
    };
    output.push_str(&format!(
        "  Lock wait:           {} acquisitions, avg {} µs (total {} ms)\n",
        format_num(m.lock_acquires),
        format_num(avg_wait_us),
        m.lock_wait_nanos / 1_000_000
    ));
}

fn status_to_english(status: &TorrentStatus) -> &'static str {
    match status {
        TorrentStatus::Pending => "Pending",
        TorrentStatus::Downloading => "Downloading",
        TorrentStatus::Seeding => "Seeding",
        TorrentStatus::Error => "Error",
    }
}

/// Display status for a torrent, derived from the same authoritative piece
/// snapshot that drives the progress column.  The persisted `torrents.status`
/// column has no production writer, so reading it would render `Pending` even
/// for a fully cached torrent; deriving from the piece snapshot keeps `Status`
/// and `Progress` in one `.stats` consistent: fully cached → `Seeding` at
/// `100.0%`, partially cached or actively read → `Downloading`, untouched →
/// `Pending`.  With no snapshot (no handle yet) the persisted status is
/// returned, matching the progress column's own fallback.
fn display_status(persisted: &TorrentStatus, pieces: Option<&[PieceStatus]>) -> TorrentStatus {
    let Some(pieces) = pieces else {
        return persisted.clone();
    };
    if is_download_complete(pieces) {
        TorrentStatus::Seeding
    } else if has_cached_piece(pieces) || has_active_reader(pieces) {
        TorrentStatus::Downloading
    } else {
        TorrentStatus::Pending
    }
}

/// Render the piece marker per the `.stats` spec:
/// `[x]` cached but never accessed (`hit_count == 0`),
/// `[X n]` cached and accessed `n` times (`hit_count > 0`),
/// `[N]` wanted but not cached (`!is_cached && priority > 0`),
/// `[]` not wanted and not cached (`!is_cached && priority == 0`).
fn write_piece_marker(out: &mut String, status: &PieceStatus) {
    if status.is_cached {
        if status.hit_count > 0 {
            use std::fmt::Write as _;
            let _ = write!(out, "[X {}]", status.hit_count);
        } else {
            out.push_str("[x]");
        }
    } else if status.priority > 0 {
        use std::fmt::Write as _;
        let _ = write!(out, "[{}]", status.priority);
    } else {
        out.push_str("[]");
    }
}

#[cfg(test)]
fn piece_marker(status: &PieceStatus) -> String {
    let mut out = String::new();
    write_piece_marker(&mut out, status);
    out
}

/// Download progress `[0.0, 1.0]` from verified, usable pieces. libtorrent's
/// `status.progress` is unreliable under the custom `PieceStorageDiskIO`
/// backend — its piece bitmap can report 1.0 even when nothing is downloaded,
/// because `async_check_files` reports success without feeding the bitmap back
/// and `async_hash` failures count as "not present". Recompute from the
/// authoritative verified snapshot (a record only counts once its piece is
/// published/validated) so `.stats` never shows 100% while reads still time
/// out waiting for pieces.
fn piece_progress(pieces: &[PieceStatus]) -> f64 {
    if pieces.is_empty() {
        return 0.0;
    }
    let cached = pieces.iter().filter(|p| p.is_cached).count();
    cached as f64 / pieces.len() as f64
}

/// Downloaded bytes from verified, usable pieces. libtorrent's
/// `status.total_done` is unreliable under the custom `PieceStorageDiskIO`
/// backend for the same reason as [`piece_progress`]: the piece bitmap is
/// never fed back, so `total_done` stays 0 after caching. Recompute from the
/// authoritative verified snapshot so Downloaded never counts partial or
/// unpublished bytes that only occupy cache space.
fn piece_downloaded(pieces: &[PieceStatus], piece_length: u64) -> u64 {
    if pieces.is_empty() || piece_length == 0 {
        return 0;
    }
    let cached = pieces.iter().filter(|p| p.is_cached).count() as u64;
    cached * piece_length
}

/// Whether a torrent is fully downloaded, judged by **verified, usable**
/// pieces (`is_cached`). A recorded partial or unpublished piece does not
/// count — reads that need it still fail. Returns `false` for an empty piece
/// list — no pieces means the snapshot is absent or the torrent has no
/// content, neither of which counts as a completed download.
fn is_download_complete(pieces: &[PieceStatus]) -> bool {
    !pieces.is_empty() && pieces.iter().all(|p| p.is_cached)
}

/// Whether any piece is a verified cache hit (`is_cached`) — the torrent has
/// already pulled down and published some bytes. Partial progress, distinct
/// from the all-cached state covered by [`is_download_complete`].
fn has_cached_piece(pieces: &[PieceStatus]) -> bool {
    pieces.iter().any(|p| p.is_cached)
}

/// Whether any piece currently carries a reader priority (`priority > 0`).
/// True while a reader holds its own gradient — and also while a released
/// reader's gradient is retained as the prefetch window, so this is *not* a
/// live-reader signal; use the scheduler's reader count for that.
fn has_active_reader(pieces: &[PieceStatus]) -> bool {
    pieces.iter().any(|p| p.priority > 0)
}

/// Render the `.stats` Pieces block. The header line is kept verbatim for
/// humans and existing consumers; the piece-marker line is prefixed with a
/// `Pieces:` label so parsers don't match the header's `Pieces (` literal.
/// `PieceSize`/`PieceCount` key-value lines follow the marker so metadata can
/// be read structurally instead of regex-parsing the header (which must stay
/// byte-for-byte unchanged).
///
/// The marker run is contiguous and whitespace-terminated by construction: no
/// separators and no trailing whitespace, so a strict
/// `^(\[\]|\[x\]|\[X n\]|\[N\])+$` check over the run passes.
fn piece_block(piece_length: u64, pieces: &[PieceStatus]) -> String {
    let mut markers = String::new();
    for piece in pieces {
        write_piece_marker(&mut markers, piece);
    }
    let mut out = String::new();
    out.push_str(&format!(
        "\n-- Pieces ({} pieces, {} each) --\n  Pieces: {}\n",
        pieces.len(),
        format_bytes(piece_length),
        markers.trim_end()
    ));
    out.push_str(&format!(
        "  PieceSize: {}\n  PieceCount: {}\n",
        format_bytes(piece_length),
        pieces.len()
    ));
    out
}

/// Render the `.stats` `-- Trackers --` block for one torrent.
///
/// Entries render as `tier <n>  <url>` in BEP-12 announce order (lowest tier
/// first, announce order kept inside a tier). `None` means no tracker list was
/// obtained — no download service, a snapshot locked by the engine, no handle
/// for this info_hash, or a failed handle read — so it renders cause-neutral:
/// naming one cause, or "no trackers", would assert a fact the data never
/// carried. `dht_nodes` is the session-wide DHT node count, marked `(global)`.
fn write_trackers(output: &mut String, trackers: Option<&[TrackerEntry]>, dht_nodes: Option<i32>) {
    output.push_str("\n-- Trackers --\n");
    match trackers {
        Some([]) => output.push_str("  No trackers — relying on DHT/LSD\n"),
        Some(list) => {
            let mut ordered: Vec<&TrackerEntry> = list.iter().collect();
            ordered.sort_by_key(|entry| entry.tier);
            for entry in ordered {
                output.push_str(&format!("  tier {}  {}\n", entry.tier, entry.url));
            }
        }
        None => output.push_str("  (unavailable — tracker list not read)\n"),
    }
    if let Some(nodes) = dht_nodes {
        output.push_str(&format!("  DHT Nodes: {} (global)\n", nodes));
    }
}

/// Consecutive seconds a torrent's swarm must stay empty (no peers, no seeds)
/// before the `.stats` health alert fires.  Peer/seed counts are instantaneous
/// samples that flap around zero while connections are established, so one
/// empty sample is not a health signal: alerting on it contradicts the `Peers:`
/// line a reader saw moments earlier or later.  The grace is the engine's
/// configured no-seeder *piece-wait* window
/// (`[timeouts] no_seeder_read_timeout_secs`), not the peer-discovery window: a
/// read that is still waiting for the swarm keeps its pieces wanted
/// (`priority > 0`), and that `active_download` signal — not this grace — holds
/// the alert off through the discovery phase, which may last
/// `[timeouts] peer_discovery_wait_secs` (30s by default).  A shorter
/// `read_timeout_secs`, which caps the piece-wait window, only makes the grace
/// the more conservative of the two.
fn empty_swarm_grace_secs(download_service: &Option<Arc<DownloadService>>) -> u64 {
    download_service
        .as_ref()
        .map(|ds| ds.no_seeder_read_timeout_secs())
        .unwrap_or(DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS)
}

/// Consecutive seconds a torrent must report a connected seeder with a zero
/// download rate before the `.stats` slow-swarm alert fires.  `download_rate`
/// is an instantaneous sample and a just-connected seeder has not delivered its
/// first block yet, so one zero sample is not a stall — alerting on it would
/// fire on every healthy connection.  Long enough to cover connection setup and
/// a bursty rate window, short enough to surface a stalled seeder well inside
/// the read's wait window.
const HEALTH_ALERT_SLOW_SWARM_GRACE_SECS: u64 = 5;

/// Render the per-torrent `.stats` health alert line, or `None` when the
/// observed state needs no explanation: a read waiting on an empty swarm (no
/// grace — a blocked reader is not a flapping peer count), a connected seeder
/// that has delivered nothing for [`HEALTH_ALERT_SLOW_SWARM_GRACE_SECS`], or a
/// sustained empty swarm with no download in progress (its grace is the
/// engine's configured no-seeder window, see [`empty_swarm_grace_secs`]).
/// `download_complete` suppresses every alert — zero peers is then the expected
/// end state — and counts reflect live connections, not tracker reachability.
fn health_alert(
    num_peers: i32,
    num_seeds: i32,
    download_rate: i64,
    empty_swarm_secs: u64,
    empty_swarm_grace_secs: u64,
    slow_swarm_secs: u64,
    download_complete: bool,
    active_download: bool,
    is_read_waiting: bool,
) -> Option<String> {
    if download_complete {
        return None;
    }
    // A blocked reader is evidence the empty sample is not connections still
    // flapping, so this alert needs no grace window.
    if num_peers == 0 && num_seeds == 0 && is_read_waiting {
        return Some(format!(
            "  ⚠ Waiting for peers ({empty_swarm_secs}s) — no connected peers; \
             a reader is waiting\n"
        ));
    }
    // Connected yet delivering nothing — a bare peer count cannot express it.
    // The rate must have held at zero for the grace window: the sample right
    // after a seeder connects lands before its first block.
    if num_seeds >= 1
        && download_rate == 0
        && is_read_waiting
        && slow_swarm_secs >= HEALTH_ALERT_SLOW_SWARM_GRACE_SECS
    {
        return Some(format!(
            "  ⚠ Slow swarm: seeder connected but no progress for {slow_swarm_secs}s\n"
        ));
    }
    if num_peers == 0
        && num_seeds == 0
        && empty_swarm_secs >= empty_swarm_grace_secs
        && !active_download
    {
        return Some(
            "  ⚠ Health: 0 peers / 0 seeds — no connected peers; tracker may be reachable\n"
                .to_string(),
        );
    }
    None
}

// ── Public API ──────────────────────────────────────────────────────────────

/// Generate global stats (no per-torrent details, no per-infohash cache breakdown).
pub fn generate_global_stats(
    creation_time: Duration,
    db: &Option<Arc<Mutex<Database>>>,
    session_stats: Option<SessionStats>,
    get_cache_manager: impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
    listen_addr: &str,
    metrics: Option<MetricsSnapshot>,
) -> Vec<u8> {
    let mut output = String::new();

    write_banner(&mut output, None);
    let ss_ref = session_stats.as_ref();
    write_overview(
        &mut output,
        creation_time,
        db,
        ss_ref,
        &get_cache_manager,
        listen_addr,
    );
    write_global_rates(&mut output, ss_ref);
    write_connections(&mut output, ss_ref);
    write_torrent_overview_counts(&mut output, db);
    write_global_cache_summary(&mut output, &get_cache_manager);
    write_performance(&mut output);
    write_observability(&mut output, metrics.as_ref());

    output.push('\n');
    output.push_str(BANNER_LINE);
    output.push('\n');
    output.into_bytes()
}

/// Generate stats for a single torrent identified by torrent_id and info_hash.
pub fn generate_torrent_stats(
    torrent_id: i64,
    info_hash: &str,
    db: &Option<Arc<Mutex<Database>>>,
    download_service: &Option<Arc<DownloadService>>,
    get_cache_manager: impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
) -> Vec<u8> {
    let mut output = String::new();

    // C-6.5.1 / F6: never block the dispatch thread on the engine or the
    // state database. A contended state lock degrades the whole rendering
    // instead of hiding behind a multi-second ingest transaction.
    let torrent = match db.as_ref() {
        Some(db) => match db.try_lock() {
            Ok(db_guard) => db_guard.get_torrent_by_id(torrent_id).ok().flatten(),
            Err(_) => return locked_rendering(),
        },
        None => None,
    };

    let t = match torrent {
        Some(t) => t,
        None => {
            output.push_str(&format!(
                "  Torrent not found (id={}, info_hash={}...)\n",
                torrent_id,
                &info_hash[..std::cmp::min(10, info_hash.len())]
            ));
            output.push('\n');
            output.push_str(BANNER_LINE);
            output.push('\n');
            return output.into_bytes();
        }
    };

    generate_torrent_stats_for_row(info_hash, &t, download_service, &get_cache_manager)
}

/// Render stats for a torrent whose state row the caller already loaded.
///
/// The FUSE stats path resolves the row once to learn the info hash; sharing
/// that row here avoids a second lookup that re-read the metadata blobs.
pub(crate) fn generate_torrent_stats_for_row(
    info_hash: &str,
    t: &Torrent,
    download_service: &Option<Arc<DownloadService>>,
    get_cache_manager: &impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
) -> Vec<u8> {
    let mut output = String::new();

    // Torrent title line
    output.push_str(&format!("===== torrent: {} =====\n\n", t.name));

    // Authoritative piece snapshot, shared by the Status and Progress columns
    // so the two can never disagree within this file.
    let piece_statuses = download_service
        .as_ref()
        .and_then(|ds| ds.try_get_pieces_status(info_hash));

    let status_str = status_to_english(&display_status(
        &t.status,
        piece_statuses.as_ref().map(|(_, pieces)| pieces.as_slice()),
    ));

    let (
        dl_rate,
        ul_rate,
        num_peers,
        num_seeds,
        progress,
        total_size,
        total_done,
        total_upload,
        total_download,
    ) = download_service
        .as_ref()
        .and_then(|ds| ds.try_query_torrent_status(info_hash))
        .map(|status| {
            (
                status.download_rate,
                status.upload_rate,
                status.num_peers,
                status.num_seeds,
                status.progress,
                status.total,
                status.total_done,
                status.total_upload,
                status.total_download,
            )
        })
        .unwrap_or((0, 0, 0, 0, 0.0, 0, 0, 0, 0));

    // Override libtorrent's progress with piece-availability-based progress.
    // libtorrent's status.progress is unreliable under the custom storage
    // backend (can report 1.0 before pieces are downloaded). Use the actual
    // cached piece count instead.
    let actual_progress = piece_statuses
        .as_ref()
        .map(|(_, pieces)| piece_progress(pieces))
        .unwrap_or(progress as f64);
    let prog_pct = if total_size > 0 {
        actual_progress * 100.0
    } else {
        0.0
    };

    // Override libtorrent's total_done with piece-availability-based bytes.
    // Same root cause as progress: status.total_done stays 0
    // under the custom storage backend. Recompute from cached pieces.
    let total_done = piece_statuses
        .as_ref()
        .map(|(piece_length, pieces)| piece_downloaded(pieces, *piece_length))
        .unwrap_or(total_done);

    // A fully cached torrent (all pieces present) is download-complete:
    // zero peers is then the expected end state, so suppress the health
    // alert. `piece_statuses` is the authoritative availability
    // source — libtorrent's `progress` can report 1.0 prematurely
    // so every piece must actually be cached, not merely
    // reported as such by libtorrent.
    let download_complete = piece_statuses
        .as_ref()
        .map(|(_, pieces)| is_download_complete(pieces))
        .unwrap_or(false);
    // A torrent actively fetching bytes — some piece already cached, or some
    // piece wanted by an active reader — is making progress, so suppress the
    // health alert during the transient zero-peer window before the tracker
    // announce returns. An absent piece snapshot yields no signal
    // either way: neither flag suppresses the alert.
    let active_download = piece_statuses
        .as_ref()
        .map(|(_, pieces)| has_cached_piece(pieces) || has_active_reader(pieces))
        .unwrap_or(false);
    // The reads the engine is holding for this torrent: one snapshot entry
    // yields both the oldest wait and the count, so `Waiting`, `Waited` and
    // `Active readers` can never disagree — including while a parked read is
    // still settling or rechecking, before it holds any piece priority. An
    // absent entry means no read is parked, which is not the same as waiting
    // zero seconds, so the lines are dropped rather than zeroed.
    let waiting_reads = download_service
        .as_ref()
        .and_then(|ds| ds.try_waiting_reads(info_hash));
    let is_read_waiting = waiting_reads.is_some();
    // How long the swarm has been continuously empty, from the engine's
    // per-tick samples. An absent entry (no handle, unreadable status, or a
    // live peer/seed) is not an observed empty swarm, so it counts as zero.
    let empty_swarm_secs = download_service
        .as_ref()
        .and_then(|ds| ds.try_empty_swarm_secs(info_hash))
        .unwrap_or(0);
    // How long a connected seeder has delivered nothing while a read waited.
    // Zero when the torrent is not in that state.
    let slow_swarm_secs = download_service
        .as_ref()
        .and_then(|ds| ds.try_slow_swarm_secs(info_hash))
        .unwrap_or(0);
    output.push_str("-- Status --\n");
    output.push_str(&format!("  Name: {}\n", t.name));
    output.push_str(&format!(
        "  Status: {}  Progress: {:.1}%  Size: {}\n",
        status_str,
        prog_pct,
        format_bytes(t.total_size as u64)
    ));

    let share = if total_download > 0 {
        format!("{:.2}", total_upload as f64 / total_download as f64)
    } else {
        "—".to_string()
    };

    output.push_str(&format!(
        "  DL: {}  UL: {}  Ratio: {}\n",
        format_bytes(total_done),
        format_bytes(total_upload as u64),
        share
    ));

    // -- Rates --
    output.push_str("\n-- Rates --\n");
    output.push_str(&format!(
        "  Rate: ↓ {}/s  ↑ {}/s\n",
        format_bytes(dl_rate as u64),
        format_bytes(ul_rate as u64)
    ));

    // -- Peers --
    output.push_str("\n-- Peers --\n");
    output.push_str(&format!("  Peers: {}  Seeds: {}\n", num_peers, num_seeds));
    // Wait-period fields, all three read from the one parked-read entry above.
    // `Waiting` is the state — the engine is holding a read right now — and
    // `Waited` carries that read's age; the peer-wait age, when there is one,
    // sits on the alert line (nothing is connected).
    output.push_str(if is_read_waiting {
        "  Waiting: yes\n"
    } else {
        "  Waiting: no\n"
    });
    // The oldest parked read's own wait, which also covers a connected-but-slow
    // seeder the peer wait does not. Dropped once no read is parked.
    if let Some(waits) = waiting_reads {
        output.push_str(&format!("  Waited: {}s\n", waits.oldest_secs));
    }
    // How many reads the engine is holding. Counted from the same aggregation,
    // so this is not the piece grid's `[N]` markers below: a torrent whose
    // readers have all released keeps its retained prefetch gradient but has no
    // parked read, and reports 0 here.
    output.push_str(&format!(
        "  Active readers: {}\n",
        waiting_reads.map(|waits| waits.count).unwrap_or(0)
    ));

    let health = health_alert(
        num_peers,
        num_seeds,
        dl_rate,
        empty_swarm_secs,
        empty_swarm_grace_secs(download_service),
        slow_swarm_secs,
        download_complete,
        active_download,
        is_read_waiting,
    );
    if let Some(line) = &health {
        output.push_str(line);
    }

    // -- Pieces -- visualised piece lifecycle (GitHub commit-record grid).
    // Uses only non-blocking locks so `.stats` never blocks on an active
    // download.
    if let Some((piece_length, pieces)) = &piece_statuses {
        if !pieces.is_empty() {
            output.push_str(&piece_block(*piece_length, pieces));
        }
    }

    // Info fields merged after the piece markers (no `-- Info --` header).
    if let Some(cm) = &get_cache_manager() {
        if let Ok(cm_guard) = cm.try_lock() {
            let cache_stats = cm_guard.get_cache_stats_by_infohash(info_hash);
            output.push_str(&format!(
                "Cache: {} pieces  {}  max={}\n",
                cache_stats.piece_count,
                format_bytes(cache_stats.total_size),
                cm_guard.max_cache_size()
            ));
        }
    }
    output.push_str(&format!("info_hash: {}\n", t.info_hash));
    output.push_str(&format!("source_path: \"{}\"\n", t.source_path));

    // -- Trackers -- announce targets, above the tracker_isolation line: for a
    // private torrent this list is exactly what isolation keeps out of other
    // sites' swarms. Both reads are snapshot reads, so rendering never blocks
    // the FUSE dispatch thread on the engine.
    let trackers = download_service
        .as_ref()
        .and_then(|ds| ds.try_trackers(info_hash));
    let dht_nodes = download_service
        .as_ref()
        .map(|ds| ds.snapshot_stats().dht_nodes);
    write_trackers(&mut output, trackers.as_deref(), dht_nodes);

    // PT isolation info: show the private flag and whether
    // tracker merging is isolated. Private torrents (private=1 in the info
    // dict) never participate in cross-site tracker merging.
    let is_private = download_service
        .as_ref()
        .and_then(|ds| ds.try_is_private(info_hash))
        .unwrap_or(false);
    output.push_str(&format!(
        "private: {}  tracker_isolation: {}\n",
        if is_private { "yes" } else { "no" },
        if is_private {
            "isolated (no cross-site merge)"
        } else {
            "merge-eligible"
        }
    ));

    output.push('\n');
    output.push_str(BANNER_LINE);
    output.push('\n');
    output.into_bytes()
}

/// Per-torrent `(downloaded bytes, progress)` for the directory Summary line.
///
/// Prefers the authoritative piece snapshot; when it is absent, falls back to
/// libtorrent's `(progress, total_done)` — the same fallback the `-- Torrents --`
/// detail list and the leaf `.stats` use, so one torrent never shows two
/// different progress values in the same file. Cached bytes size the final
/// piece at its real (short) length via [`PieceStore::expected_piece_size`], so
/// a fully cached small torrent reports its exact size, never more.
fn summary_torrent_stats(
    pieces: Option<(u64, &[PieceStatus])>,
    status: Option<(f64, u64)>,
    total_size: u64,
) -> (u64, f64) {
    match pieces {
        Some((piece_length, pieces)) => {
            let num_pieces = pieces.len() as i32;
            let downloaded = if piece_length == 0 {
                0
            } else {
                pieces
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.is_cached)
                    .map(|(i, _)| {
                        PieceStore::expected_piece_size(
                            i as i32,
                            piece_length,
                            num_pieces,
                            total_size,
                        )
                    })
                    .sum()
            };
            (downloaded, piece_progress(pieces))
        }
        None => {
            let (progress, done) = status.unwrap_or((0.0, 0));
            (done.min(total_size), progress)
        }
    }
}

/// Generate aggregated stats for all torrents under a given source_path.
pub fn generate_directory_stats(
    source_path: &str,
    db: &Option<Arc<Mutex<Database>>>,
    download_service: &Option<Arc<DownloadService>>,
    get_cache_manager: impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
) -> Vec<u8> {
    let mut output = String::new();

    output.push_str(&format!("===== directory: {} =====\n\n", source_path));

    // C-6.5.1 / F6: a contended state lock degrades the directory listing
    // rather than blocking the dispatch thread for the duration of an ingest
    // transaction.
    let torrents = match db.as_ref() {
        Some(db) => match db.try_lock() {
            Ok(db_guard) => db_guard
                .get_torrents_by_source_path_prefix(source_path)
                .unwrap_or_default(),
            Err(_) => return locked_rendering(),
        },
        None => vec![],
    };

    if torrents.is_empty() {
        output.push_str("  No torrents found under this path.\n");
        output.push('\n');
        output.push_str(BANNER_LINE);
        output.push('\n');
        return output.into_bytes();
    }

    let torrent_count = torrents.len();
    let mut total_size: u64 = 0;
    let mut total_done: u64 = 0;
    let mut total_upload: u64 = 0;
    let mut total_download: u64 = 0;
    let mut aggregate_dl_rate: i64 = 0;
    let mut aggregate_ul_rate: i64 = 0;
    let mut aggregate_peers: i32 = 0;
    let mut aggregate_seeds: i32 = 0;

    // Per-torrent (downloaded bytes, progress, display status) from the piece
    // snapshot, collected while aggregating so the Summary section can render
    // one line per torrent without a second piece query.
    let mut per_torrent: Vec<(u64, f64, TorrentStatus)> = Vec::with_capacity(torrents.len());

    for t in &torrents {
        let total = t.total_size.max(0) as u64;
        total_size += total;

        let status = download_service
            .as_ref()
            .and_then(|ds| ds.try_query_torrent_status(&t.info_hash));
        if let Some(status) = &status {
            total_upload += status.total_upload as u64;
            total_download += status.total_download as u64;
            aggregate_dl_rate += status.download_rate;
            aggregate_ul_rate += status.upload_rate;
            aggregate_peers += status.num_peers;
            aggregate_seeds += status.num_seeds;
        }

        let pieces = download_service
            .as_ref()
            .and_then(|ds| ds.try_get_pieces_status(&t.info_hash));
        let (downloaded, progress) = summary_torrent_stats(
            pieces.as_ref().map(|(len, ps)| (*len, ps.as_slice())),
            status.as_ref().map(|s| (s.progress as f64, s.total_done)),
            total,
        );
        total_done += downloaded;
        per_torrent.push((
            downloaded,
            progress,
            display_status(&t.status, pieces.as_ref().map(|(_, ps)| ps.as_slice())),
        ));
    }

    // -- Summary -- aggregate counts plus a one-line summary per torrent.
    output.push_str("-- Summary --\n");
    output.push_str(&format!(
        "  Torrents: {}  Total Size: {}  Downloaded: {}\n",
        torrent_count,
        format_bytes(total_size),
        format_bytes(total_done)
    ));
    for (t, (downloaded, progress, display)) in torrents.iter().zip(&per_torrent) {
        let status_str = status_to_english(display);
        let prog_pct = if t.total_size > 0 {
            progress * 100.0
        } else {
            0.0
        };
        output.push_str(&format!(
            "  {}  {}  {:.1}%  {} / {}\n",
            t.name,
            status_str,
            prog_pct,
            format_bytes(*downloaded),
            format_bytes(t.total_size.max(0) as u64),
        ));
    }

    // -- Rates --
    output.push_str("\n-- Rates --\n");
    output.push_str(&format!(
        "  DL Rate: ↓ {}/s  UL Rate: ↑ {}/s\n",
        format_bytes(aggregate_dl_rate as u64),
        format_bytes(aggregate_ul_rate as u64)
    ));
    output.push_str(&format!(
        "  Total UL: {}  Total DL: {}\n",
        format_bytes(total_upload),
        format_bytes(total_download)
    ));

    // -- Peers --
    output.push_str("\n-- Peers --\n");
    output.push_str(&format!(
        "  Peers: {}  Seeds: {}\n",
        aggregate_peers, aggregate_seeds
    ));

    // -- Cache --
    output.push_str("\n-- Cache --\n");
    if let Some(ref cm) = get_cache_manager() {
        if let Ok(cm_guard) = cm.try_lock() {
            let (cache_total_size, cache_max_size) =
                (cm_guard.current_size(), cm_guard.max_cache_size());
            let global_hits = cm_guard.hit_count;
            let global_misses = cm_guard.miss_count;
            let global_total = global_hits + global_misses;
            let hit_rate = if global_total > 0 {
                (global_hits as f64 / global_total as f64) * 100.0
            } else {
                0.0
            };
            output.push_str(&format!(
                "  Cache Usage: {}\n",
                format_cache_usage(cache_total_size, cache_max_size)
            ));
            output.push_str(&format!(
                "  Hits: {}  Misses: {}  Hit Rate: {:.1}%\n",
                format_num(global_hits),
                format_num(global_misses),
                hit_rate
            ));
        } else {
            output.push_str("  (locked)\n");
        }
    } else {
        output.push_str("  (none)\n");
    }

    output.push_str("\n-- Torrents --\n");
    for (idx, t) in torrents.iter().enumerate() {
        let piece_statuses = download_service
            .as_ref()
            .and_then(|ds| ds.try_get_pieces_status(&t.info_hash));
        let status_str = status_to_english(&display_status(
            &t.status,
            piece_statuses.as_ref().map(|(_, pieces)| pieces.as_slice()),
        ));

        let (dl_rate, ul_rate, peers, seeds, progress, ts) = download_service
            .as_ref()
            .and_then(|ds| ds.try_query_torrent_status(&t.info_hash))
            .map(|status| {
                (
                    status.download_rate,
                    status.upload_rate,
                    status.num_peers,
                    status.num_seeds,
                    status.progress,
                    status.total,
                )
            })
            .unwrap_or((0, 0, 0, 0, 0.0, 0));

        // Override libtorrent progress with piece-availability-based progress
        // libtorrent's progress can report 1.0 before pieces are
        // actually downloaded under the custom storage backend.
        let actual_progress = piece_statuses
            .as_ref()
            .map(|(_, pieces)| piece_progress(pieces))
            .unwrap_or(progress as f64);
        let prog_pct = if ts > 0 { actual_progress * 100.0 } else { 0.0 };

        // PT isolation indicator: show a 🔒 marker for private
        // torrents so users can see at a glance which torrents are isolated
        // from cross-site tracker merging.
        let is_private = download_service
            .as_ref()
            .and_then(|ds| ds.try_is_private(&t.info_hash))
            .unwrap_or(false);
        let private_marker = if is_private { "🔒" } else { "  " };

        output.push_str(&format!(
            "  {}#{:<3} {:<40} {}  {:>5.1}%  ↓ {:<10}/s  ↑ {:<10}/s  {:>3}P/{:<3}S\n",
            private_marker,
            idx + 1,
            if t.name.len() > 40 {
                t.name.chars().take(37).collect::<String>() + "..."
            } else {
                t.name.clone()
            },
            status_str,
            prog_pct,
            format_bytes(dl_rate as u64),
            format_bytes(ul_rate as u64),
            peers,
            seeds,
        ));
    }

    output.push('\n');
    output.push_str(BANNER_LINE);
    output.push('\n');
    output.into_bytes()
}

/// Generate the .stats file content (compatibility wrapper).
pub fn generate_stats(
    creation_time: Duration,
    db: &Option<Arc<Mutex<Database>>>,
    session_stats: Option<SessionStats>,
    get_cache_manager: impl Fn() -> Option<Arc<Mutex<CacheManager>>>,
    torrent_data_cache: &Arc<Mutex<HashMap<String, super::fs_service::L1RangeEntry>>>,
    listen_addr: &str,
    metrics: Option<MetricsSnapshot>,
) -> Vec<u8> {
    let _ = torrent_data_cache;
    generate_global_stats(
        creation_time,
        db,
        session_stats,
        get_cache_manager,
        listen_addr,
        metrics,
    )
}

#[cfg(test)]
#[path = "tests/stats.rs"]
mod tests;
