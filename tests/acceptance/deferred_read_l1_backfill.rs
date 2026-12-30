//! Design acceptance case TC-cache-12: a deferred read backfills L1 before its
//! success reply, so an immediate reread of the same clipped range is an L1
//! hit while L2 precheck, deferred-read and download counters stay flat
//! (`docs/03-acceptance.md` §C AC-30/AC-37, C-4.1.8, `docs/04-verification.md`
//! TC-cache-12).
//!
//! Frozen design head: torrentfs-design@f4f63175e91f8c4c1952b78bc15460d308e3fd9c.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use torrentfs::TorrentInfo;

use crate::common::{
    acquire_session_lock, build_multipiece_torrent_pieces, create_single_piece_torrent,
    daemon_config, fuse_mount_blocker, ingest_torrent_through_mount, read_with_deadline,
    wait_for_path, wait_for_projection, wave_slot, Daemon, MiniTracker, MountGate, WaveSlot,
    DAEMON_MOUNT_TIMEOUT,
};
use crate::seed_peer::SeedPeer;

pub const TC_ID: &str = "TC-cache-12";

const PIECE_COUNT: usize = 3;
const PIECE_LEN: usize = 256 * 1024;
/// A single FUSE read request (well under the kernel's 128 KiB max read) so
/// the kernel asks for the whole clipped range in one `read`; the reread can
/// then be served from L1 only if the deferred worker backfilled it.
const READ_LEN: usize = 64 * 1024;
const READ_BUDGET: Duration = Duration::from_secs(90);
const PROJECTION_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

/// The observability counters TC-cache-12 compares before and after the reread:
/// the root `.stats` lines written by `write_observability`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct CacheCounters {
    l1_hits: u64,
    l1_misses: u64,
    l1_entries: u64,
    l2_hits: u64,
    l2_misses: u64,
    deferred_reads: u64,
}

/// Read the root `.stats` observability block through the mount.
fn root_counters(mountpoint: &Path) -> CacheCounters {
    let path = mountpoint.join(".stats");
    let text = read_with_deadline(&path, Duration::from_secs(30))
        .unwrap_or_else(|e| panic!("read root .stats through the mount: {e}"));
    parse_root_counters(&String::from_utf8_lossy(&text))
}

/// Read exactly `len` bytes at `offset` with the same deadline guard the
/// whole-file helper uses, so the clipped range under test is what the kernel
/// asks for.
fn read_range(path: &Path, offset: u64, len: usize, timeout: Duration) -> std::io::Result<Vec<u8>> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let read_path = path.to_path_buf();
    std::thread::spawn(move || {
        let result = (|| -> std::io::Result<Vec<u8>> {
            let mut file = std::fs::File::open(&read_path)?;
            file.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; len];
            file.read_exact(&mut buf)?;
            Ok(buf)
        })();
        let _ = sender.send(result);
    });
    receiver.recv_timeout(timeout).unwrap_or_else(|_| {
        panic!(
            "read of {} at offset {offset} did not return within {timeout:?} (the mount is hanging)",
            path.display()
        )
    })
}

/// Parse the fields of the `Cache L1 (memory)`, `Cache L2 (disk)` and
/// `Deferred reads` lines. The renderer inserts thousand separators, so digits
/// are reassembled.
fn parse_root_counters(text: &str) -> CacheCounters {
    fn line<'a>(text: &'a str, prefix: &str) -> &'a str {
        text.lines()
            .find(|line| line.trim_start().starts_with(prefix))
            .unwrap_or_else(|| panic!("root .stats has no {prefix:?} line:\n{text}"))
    }
    fn parse_number(raw: &str) -> u64 {
        raw.replace(',', "")
            .parse::<u64>()
            .unwrap_or_else(|e| panic!("cannot parse counter {raw:?}: {e}"))
    }
    fn field_after(line: &str, label: &str) -> u64 {
        let tail = line
            .split_once(label)
            .unwrap_or_else(|| panic!("line {line:?} has no {label:?}"))
            .1
            .trim_start()
            .trim_start_matches(':')
            .trim_start();
        let raw = tail.split_whitespace().next().unwrap_or("");
        parse_number(raw)
    }

    let l1 = line(text, "Cache L1 (memory):");
    let l2 = line(text, "Cache L2 (disk):");
    let deferred = line(text, "Deferred reads:");
    CacheCounters {
        l1_hits: field_after(l1, "hits"),
        l1_misses: field_after(l1, "misses"),
        l1_entries: field_after(l1, "entries"),
        l2_hits: field_after(l2, "hits"),
        l2_misses: field_after(l2, "misses"),
        deferred_reads: field_after(deferred, "Deferred reads"),
    }
}

/// A daemon + tracker + projected torrent for one cache-12 read pair.
struct Rig {
    daemon: Daemon,
    mountpoint: std::path::PathBuf,
    tracker: MiniTracker,
    _slot: WaveSlot,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Rig {
    /// Start a daemon on a FUSE mount, start the tracker, build `torrent_fn`
    /// against the tracker's announce URL, ingest the resulting `.torrent`
    /// and wait for its projection.
    fn start(
        config: &str,
        torrent_name: &str,
        torrent_fn: impl FnOnce(&str) -> (Vec<u8>, Vec<u8>),
    ) -> (Rig, Vec<u8>, Vec<u8>) {
        assert!(
            fuse_mount_blocker().is_none(),
            "Rig::start called without checking fuse_mount_blocker() first"
        );
        let slot = wave_slot();
        let lock = acquire_session_lock();
        let mut daemon = Daemon::start(Some(config), "info");
        match daemon.wait_for_mount(DAEMON_MOUNT_TIMEOUT) {
            MountGate::Mounted => {}
            MountGate::Environment(detail) => {
                panic!("the environment refused the FUSE mount: {detail}")
            }
            MountGate::Failed(detail) => panic!("daemon did not mount:\n{detail}"),
        }
        let mountpoint = daemon.mountpoint();
        let tracker = MiniTracker::start();
        let (torrent_bytes, content) = torrent_fn(&tracker.announce_url());
        ingest_torrent_through_mount(&mountpoint, torrent_name, &torrent_bytes);
        assert!(
            wait_for_projection(&mountpoint, torrent_name, PROJECTION_TIMEOUT),
            "projection for {torrent_name} never appeared\n{}",
            daemon.output()
        );
        (
            Rig {
                daemon,
                mountpoint,
                tracker,
                _slot: slot,
                _lock: lock,
            },
            torrent_bytes,
            content,
        )
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.daemon.signal(libc::SIGTERM);
        let _ = self.daemon.wait_for_exit(EXIT_TIMEOUT);
    }
}

/// Wait until the seeder stops receiving piece requests, so a background
/// download started by the first read cannot be mistaken for a reread effect.
/// Returns the settled request count.
fn wait_for_seeder_quiet(seeder: &SeedPeer, quiet: Duration, timeout: Duration) -> usize {
    let deadline = std::time::Instant::now() + timeout;
    let mut last = seeder.pieces_served();
    let mut stable_since = std::time::Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(200));
        let current = seeder.pieces_served();
        if current != last {
            last = current;
            stable_since = std::time::Instant::now();
        } else if stable_since.elapsed() >= quiet {
            return last;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "seeder requests never settled (last count {current})"
        );
    }
}

/// Wait until the torrent's `.stats` is rendered from its persisted row: a
/// torrent `.stats` carries a `Peers:` line, while the temporary projection of
/// a freshly ingested torrent (C-2.5.3) does not. Reads of that temporary
/// projection answer `ENOENT`, so a case waits here before its first read.
fn wait_for_persisted_projection(mountpoint: &Path, torrent_name: &str, timeout: Duration) {
    let stats = mountpoint.join("data").join(torrent_name).join(".stats");
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let text = std::fs::read_to_string(&stats).unwrap_or_default();
        if text
            .lines()
            .any(|line| line.trim_start().starts_with("Peers:"))
        {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "projection of {torrent_name} never left the temporary window"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Shared precondition: ingest a torrent, wait for its file projection, find
/// the info hash and piece length from the parsed torrent.
fn projected_file(mountpoint: &Path, torrent_name: &str, info: &TorrentInfo) -> std::path::PathBuf {
    let path = mountpoint.join("data").join(torrent_name).join(info.name());
    assert!(
        wait_for_path(&path, PROJECTION_TIMEOUT),
        "projected file {} never appeared",
        path.display()
    );
    path
}

#[test]
fn delayed_read_backfills_l1_for_reread() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }
    let (rig, torrent_data, content) = Rig::start(
        &daemon_config(60, 10, 10),
        "deferred-read-reread.torrent",
        |announce_url| {
            build_multipiece_torrent_pieces(announce_url, "deferred-read-reread", PIECE_COUNT)
        },
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    assert_eq!(piece_len, PIECE_LEN, "fixture piece size");
    let file_path = projected_file(&rig.mountpoint, "deferred-read-reread.torrent", &info);

    // Announce a controlled protocol seeder to the same tracker the daemon
    // uses; a peer that is reachable only after the tracker announce means the
    // first read cannot hit a pre-warmed cache.
    let announce_url = rig.tracker.announce_url();
    let seeder = SeedPeer::start(info_hash, content.clone(), piece_len, &announce_url);
    let _ = &seeder;

    // Wait until the daemon has met the seed, so "there is a source" is a
    // precondition of the first read rather than part of the measurement.
    let torrent_stats = rig
        .mountpoint
        .join("data")
        .join("deferred-read-reread.torrent")
        .join(".stats");
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let stats = std::fs::read_to_string(&torrent_stats).unwrap_or_default();
        let has_seed = stats.lines().any(|line| {
            let Some((_, seeds)) = line.trim().strip_prefix("Peers:").and_then(|r| {
                let (_, seeds) = r.split_once("Seeds:")?;
                Some((r, seeds))
            }) else {
                return false;
            };
            seeds.trim().parse::<u32>().is_ok_and(|seeds| seeds >= 1)
        });
        if has_seed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "daemon never met the local seeder; the first read would not exercise the deferred \
             path\n{}",
            rig.daemon.output()
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    let clipped_len = READ_LEN;
    let clipped_end = clipped_len;
    assert!(
        clipped_end <= content.len(),
        "clipped range is inside the file"
    );

    // ── First read: cold L1/L2, enters the deferred path, succeeds ───────
    let before = root_counters(&rig.mountpoint);
    eprintln!("[{TC_ID}] before first read: {before:?}");
    let first = read_range(&file_path, 0, clipped_len, READ_BUDGET)
        .unwrap_or_else(|e| panic!("first read failed: {e}\n{}", rig.daemon.output()));
    assert_eq!(
        first.len(),
        clipped_len,
        "first read returned {} bytes, expected {clipped_len}",
        first.len()
    );
    assert_eq!(
        first,
        &content[..clipped_end],
        "first read bytes differ from the seeded source"
    );
    let settled = root_counters(&rig.mountpoint);
    eprintln!("[{TC_ID}] after first read: {settled:?}");
    assert!(
        settled.deferred_reads > before.deferred_reads,
        "first read did not enter the deferred path (deferred_reads {} -> {})",
        before.deferred_reads,
        settled.deferred_reads
    );
    assert!(
        settled.l2_misses > before.l2_misses,
        "first read did not miss the cold L2 precheck (l2_misses {} -> {})",
        before.l2_misses,
        settled.l2_misses
    );

    // ── Immediate reread of the same clipped range ──────────────────────
    let served_after_first =
        wait_for_seeder_quiet(&seeder, Duration::from_secs(2), Duration::from_secs(30));
    let reread = read_range(&file_path, 0, clipped_len, Duration::from_secs(30))
        .unwrap_or_else(|e| panic!("reread failed: {e}\n{}", rig.daemon.output()));
    assert_eq!(
        reread,
        first,
        "reread bytes differ from the first read (first {} bytes, reread {} bytes)",
        first.len(),
        reread.len()
    );
    assert_eq!(
        reread,
        &content[..clipped_end],
        "reread bytes differ from the seeded source"
    );
    let after = root_counters(&rig.mountpoint);
    eprintln!(
        "[{TC_ID}] after reread: {after:?} (pieces served {})",
        seeder.pieces_served()
    );
    assert_eq!(
        after.l1_hits,
        settled.l1_hits + 1,
        "reread did not increase the L1 hit count (cold {before:?}, after first read \
         {settled:?}, after reread {after:?}, pieces served {})",
        seeder.pieces_served()
    );
    assert_eq!(
        after.l2_hits, settled.l2_hits,
        "reread repeated the L2 precheck instead of an L1 hit (l2_hits {} -> {})",
        settled.l2_hits, after.l2_hits
    );
    assert_eq!(
        after.l2_misses, settled.l2_misses,
        "reread repeated the L2 precheck instead of an L1 hit (l2_misses {} -> {})",
        settled.l2_misses, after.l2_misses
    );
    assert_eq!(
        after.deferred_reads, settled.deferred_reads,
        "reread entered the deferred path instead of an L1 hit (deferred_reads {} -> {})",
        settled.deferred_reads, after.deferred_reads
    );
    assert_eq!(
        after.l1_entries, settled.l1_entries,
        "reread inserted a new L1 entry instead of reusing the backfilled one (entries {} -> {})",
        settled.l1_entries, after.l1_entries
    );
    assert_eq!(
        seeder.pieces_served(),
        served_after_first,
        "reread triggered another piece download (pieces served {} -> {})",
        served_after_first,
        seeder.pieces_served()
    );
}

#[test]
fn unsettled_deferred_read_backfills_nothing() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }
    let (rig, torrent_data, _content) = Rig::start(
        &daemon_config(10, 3, 3),
        "deferred-read-empty.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "deferred-read-empty"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent"));
    let file_path = projected_file(&rig.mountpoint, "deferred-read-empty.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "deferred-read-empty.torrent",
        PROJECTION_TIMEOUT,
    );

    // Sourceless swarm: the deferred read settles with ENODATA and no bytes.
    let before = root_counters(&rig.mountpoint);
    eprintln!("[{TC_ID}] before sourceless read: {before:?}");
    let error = read_with_deadline(&file_path, Duration::from_secs(60))
        .expect_err("sourceless read must fail");
    assert_eq!(
        error.raw_os_error(),
        Some(libc::ENODATA),
        "sourceless deferred read must answer ENODATA, got {error:?}"
    );
    let settled = root_counters(&rig.mountpoint);
    eprintln!("[{TC_ID}] after sourceless read: {settled:?}");
    assert!(
        settled.deferred_reads > before.deferred_reads,
        "sourceless read did not enter the deferred path (deferred_reads {} -> {})",
        before.deferred_reads,
        settled.deferred_reads
    );
    assert_eq!(
        settled.l1_entries, before.l1_entries,
        "an error settlement must not insert into L1 (entries {} -> {})",
        before.l1_entries, settled.l1_entries
    );
    assert_eq!(
        settled.l1_hits, before.l1_hits,
        "an error settlement must not produce an L1 hit (hits {} -> {})",
        before.l1_hits, settled.l1_hits
    );

    // With nothing backfilled, the reread must re-enter the deferred path.
    let reread = read_with_deadline(&file_path, Duration::from_secs(60))
        .expect_err("second sourceless read must fail");
    assert_eq!(
        reread.raw_os_error(),
        Some(libc::ENODATA),
        "second sourceless read must answer ENODATA, got {reread:?}"
    );
    let after = root_counters(&rig.mountpoint);
    eprintln!("[{TC_ID}] after sourceless reread: {after:?}");
    assert_eq!(
        after.l1_entries, settled.l1_entries,
        "the reread must not find a backfilled L1 entry (entries {} -> {})",
        settled.l1_entries, after.l1_entries
    );
    assert!(
        after.deferred_reads > settled.deferred_reads,
        "the reread must re-enter the deferred path (deferred_reads {} -> {})",
        settled.deferred_reads,
        after.deferred_reads
    );
}
