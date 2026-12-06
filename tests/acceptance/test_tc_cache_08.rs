//! Design acceptance case TC-cache-08: a failure in any of the three
//! publication steps — data write, sync, or the final publish — is delivered
//! to the engine, leaves no reusable cache record, and a later read does not
//! treat the piece as cached (`docs/03-acceptance.md` §C AC-36, contracts
//! C-5.5.3, C-2.3.5).
//!
//! Each fault is injected for this torrent only. The cache root is then made
//! unwritable so the engine cannot recover the piece behind the observation —
//! the test witnesses the failed state itself, not a retry that already fixed
//! it (recovery is TC-cache-10).

use crate::common::{base, local_test_config, wave_slot};
use std::ffi::CString;
use std::path::Path;
use std::time::{Duration, Instant};

use std::sync::Arc;

use torrentfs::{Session, TorrentInfo};

pub const TC_ID: &str = "TC-cache-08";

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = local_test_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config
}

fn wait_until(timeout: Duration, condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

/// The product's piece lock, released on drop so teardown cannot deadlock.
struct PieceLock(CString);

impl PieceLock {
    fn new(info_hash_hex: &str) -> Self {
        let hash = CString::new(info_hash_hex).expect("hash as C string");
        unsafe { libtorrent_sys::lt_lock_piece_read(hash.as_ptr()) };
        PieceLock(hash)
    }
}

impl Drop for PieceLock {
    fn drop(&mut self) {
        unsafe { libtorrent_sys::lt_unlock_piece_read(self.0.as_ptr()) };
    }
}

fn counters() -> libtorrent_sys::lt_disk_io_counters_t {
    let mut out = libtorrent_sys::lt_disk_io_counters_t {
        piece_fsyncs: 0,
        piece_markers: 0,
        write_blocks: 0,
        net_thread_io_calls: 0,
        net_callback_calls: 0,
        net_callback_total_us: 0,
        net_callback_max_us: 0,
        read_buffers_allocated: 0,
        read_buffers_released: 0,
        read_buffers_live: 0,
        read_buffers_dropped: 0,
        piece_publish_failures: 0,
        write_completion_errors: 0,
        write_completion_errors_delivered: 0,
    };
    unsafe { libtorrent_sys::lt_disk_io_counters_get(&mut out) };
    out
}

fn has_staging_file(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".part"))
        })
        .unwrap_or(false)
}

/// Attempts spent reclaiming the cache root while a retry keeps re-creating
/// it.
const BLOCK_CACHE_ROOT_ATTEMPTS: u32 = 64;

/// Put a regular file in place of the cache root directory.
///
/// The downloader session stays alive with its storage rooted here, so a retry
/// can re-create a directory between `remove_dir_all`'s walk and its final
/// `rmdir`, which fails with `DirectoryNotEmpty` and aborts before any
/// assertion. Renaming the tree aside is one atomic step even while a writer
/// holds entries below it; claiming the vacated name with a file then makes
/// every later open or rename below it fail with `ENOTDIR`. A retry that
/// re-created the directory in that window is renamed aside again.
fn block_cache_root(cache_dir: &Path) {
    let parent = cache_dir.parent().expect("cache dir has a parent");
    for attempt in 0..BLOCK_CACHE_ROOT_ATTEMPTS {
        let drained = parent.join(format!("pieces-drained-{attempt}"));
        match std::fs::rename(cache_dir, &drained) {
            // The name is free either way: the tree moved, or it was gone.
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("move cache dir aside: {error}"),
        }
        match std::fs::write(cache_dir, b"not a directory") {
            Ok(()) => return,
            // A retry re-created the directory after the rename; move that one
            // aside too and claim the name again.
            Err(error) if error.kind() == std::io::ErrorKind::IsADirectory => {}
            Err(error) => panic!("block cache root: {error}"),
        }
    }
    panic!("the downloader re-created the cache dir after {BLOCK_CACHE_ROOT_ATTEMPTS} attempts");
}

/// `kind` is `libtorrent_sys::fault::{WRITE, FSYNC, RENAME}`. Only fsync and
/// rename are publication failures; a write refusal never reaches the publish
/// step, so only the delivery counter is expected to move for it.
fn run_fault(kind: std::os::raw::c_int, expect_publish_failure: bool) {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let (torrent_data, content) =
        base::create_single_piece_torrent(&tracker.announce_url(), "tc-cache-08-fault");
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);

    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join("tc-cache-08-fault"), &content).expect("seed file");
    let mut seeder = torrentfs::Session::new(&quiet_config()).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "the seeder never verified its file"
    );

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let piece_dir = cache_dir.join(&info_hash_hex);
    let final_path = piece_dir.join(format!("{info_hash_hex}:piece:0"));
    let marker_path = final_path.with_extension("incomplete");

    let mut config = quiet_config();
    config.misc.disable_hash_checks = Some(true);
    let lock = PieceLock::new(&info_hash_hex);
    unsafe { libtorrent_sys::lt_disk_io_counters_reset() };

    let mut downloader =
        Session::new_with_custom_storage(&config, &cache_dir).expect("downloader session");
    let handle = downloader
        .add_torrent(&info, &cache_dir)
        .expect("downloader add torrent");

    if kind != libtorrent_sys::fault::WRITE {
        assert!(
            wait_until(Duration::from_secs(30), || has_staging_file(&piece_dir)),
            "the piece's blocks were never staged"
        );
    }
    libtorrent_sys::fault::inject(&info_hash_hex, kind);

    // Make every retry fail too, so the observation below cannot race a
    // recovery: ftruncate/open of the staging path or the publish rename
    // cannot succeed under a regular file at the cache root.
    block_cache_root(&cache_dir);
    drop(lock);

    assert!(
        wait_until(Duration::from_secs(15), || {
            let c = counters();
            if expect_publish_failure {
                c.write_completion_errors_delivered > 0 && c.piece_publish_failures > 0
            } else {
                c.write_completion_errors_delivered > 0
            }
        }),
        "the disk failure never reached the engine (counters: {:?})",
        counters()
    );

    assert!(
        !final_path.exists(),
        "a failed piece left its final file behind"
    );
    assert!(
        !marker_path.exists(),
        "a failed piece left its in-progress marker behind"
    );
    assert!(
        !has_staging_file(&piece_dir),
        "a failed piece left staging bytes behind"
    );
    assert!(
        !handle.have_piece(0),
        "the engine still reports a failed piece as complete"
    );
    assert!(
        libtorrent_sys::fault::piece_publish_failed(&info_hash_hex, 0),
        "the failed publication was not recorded as unavailable"
    );

    // A later read on an empty, restored cache must not be served from a
    // record: with no seeder and no bytes it cannot return content.
    drop(seeder);
    std::fs::remove_file(&cache_dir).expect("unblock cache root");
    std::fs::create_dir_all(&cache_dir).expect("restore cache dir");
    drop(handle);
    drop(downloader);
    let mut read_config = quiet_config();
    read_config.misc.disable_hash_checks = Some(true);
    read_config.timeouts.read_timeout_secs = Some(2);
    read_config.timeouts.no_seeder_read_timeout_secs = Some(2);
    let engine = torrentfs::download::DownloadEngine::new(cache_root.path(), &read_config)
        .expect("engine on the restored cache");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");
    let read = engine.read_file_range(Arc::clone(&info), 0, 0, content.len() as u32);
    assert!(
        read.is_err(),
        "a read was served from the cache even though the piece failed to publish"
    );
    engine.shutdown();
}

#[test]
fn tc_cache_08_write_failure_is_delivered_and_leaves_no_cache_record() {
    run_fault(libtorrent_sys::fault::WRITE, false);
}

#[test]
fn tc_cache_08_fsync_failure_is_delivered_and_leaves_no_cache_record() {
    run_fault(libtorrent_sys::fault::FSYNC, true);
}

#[test]
fn tc_cache_08_final_publish_failure_is_delivered_and_leaves_no_cache_record() {
    run_fault(libtorrent_sys::fault::RENAME, true);
}
