//! Regression carrier for the real FUSE read entry (ADR-017, C-5.5.3,
//! C-5.5.5, C-5.5.7).
//!
//! A piece publication failure pauses the torrent, and the pause detaches the
//! swarm for good: it arms every peer's reconnect timer, so resuming the
//! handle and re-announcing never reaches the seeder inside a read window.
//! The failure record, the "no peer" snapshot the pause produces, and the
//! rebuild of the handle all have to hand the mount a working swarm back.
//!
//! - A read arriving while the failure is still recorded answers the piece
//!   error (`EIO`) instead of a stale sourceless verdict.
//! - The failure mints an epoch: the next read replaces the handle — paused,
//!   or resumed with the reconnect timers still armed — before it probes the
//!   swarm (`fuse_read_after_a_real_publish_failure__…` runs the real blocked
//!   publish path and fails on the retry read when that rebuild is removed).
//! - A read that finds the handle paused rebuilds it before it waits.
//! - A directory left where the publish was blocked is a failed publish, not
//!   partial piece data, so it leaves no `.incomplete` marker and no cache
//!   record behind, and the next read downloads and publishes the piece.
//!
//! `tests/acceptance/test_tc_cache_10.rs` drives `DownloadEngine::
//! read_file_range` directly and retries in a loop, which cannot tell an
//! inherited verdict from a genuinely empty swarm.  This carrier goes through
//! the entry the FUSE adapter calls (`FsService::read`) and the call its
//! deferred worker makes (`DownloadService::read_file_range_blocking`).

mod common;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use common::{
    acquire_session_lock, build_multipiece_torrent_pieces, local_test_config, MiniTracker,
};
use torrentfs::fuse::fs_types::ReadOutcome;
use torrentfs::fuse::inodes::{DATA_INO, METADATA_INO};
use torrentfs::{Database, FsError, FsService, Session, TorrentInfo};

const TORRENT_NAME: &str = "fuse-publish-recovery.bin";
const FILENAME: &str = "fixture.torrent";
const PIECE_COUNT: usize = 6;

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = local_test_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config.tracker.min_announce_interval = Some(2);
    config.timeouts.read_timeout_secs = Some(20);
    config.timeouts.peer_discovery_wait_secs = Some(8);
    config.timeouts.no_seeder_read_timeout_secs = Some(3);
    config
}

fn errno(error: FsError) -> libc::c_int {
    error.into()
}

fn incomplete_marker(piece: &Path) -> PathBuf {
    let mut os = piece.as_os_str().to_os_string();
    os.push(".incomplete");
    PathBuf::from(os)
}

/// Serve one read exactly as the FUSE adapter does: `FsService::read`, and for
/// the deferred outcome the blocking engine call its worker thread runs.
fn fuse_read(svc: &mut FsService, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>, FsError> {
    let download = svc
        .download_service
        .clone()
        .expect("the service must own a download engine");
    match svc.read(ino, offset as i64, size)? {
        ReadOutcome::Ready(data) => Ok(data),
        ReadOutcome::Pending {
            info,
            file_index,
            offset,
            size,
            ..
        } => download
            .read_file_range_blocking(info, file_index, offset, size)
            .map_err(FsError::from),
    }
}

/// Wait for the ingest's background persist to land its source row and stop
/// touching the projection, the way the acceptance rig does before it reads:
/// a pending projection inode carries the `torrent_id == 0` sentinel and
/// answers `ENOENT` by contract.
fn wait_persisted(svc: &FsService) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let has_row = svc
            .db
            .as_ref()
            .expect("the service owns the database")
            .lock()
            .expect("db lock")
            .get_torrent_by_filename_and_source_path(FILENAME, "")
            .expect("query torrent row")
            .is_some();
        let idle = svc
            .processing_torrents
            .lock()
            .expect("pending map lock")
            .is_empty();
        if has_row && idle {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{FILENAME}: the persist must land within 15s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Resolve `data/<torrent file>/<name>` once the ingest has projected it.
fn wait_for_data_file(svc: &mut FsService, name: &str) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(Some(dir)) = svc.lookup(DATA_INO, FILENAME) {
            if let Ok(Some(file)) = svc.lookup(dir.ino, name) {
                return file.ino;
            }
        }
        assert!(
            Instant::now() < deadline,
            "data/{FILENAME}/{name} was never projected"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[allow(non_snake_case)]
#[test]
fn fuse_read_with_recorded_publish_failure__answers_eio_then_next_read_recovers() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as u64;
    let last_piece = PIECE_COUNT as i32 - 1;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, 0, &torrent_data)
        .expect("write torrent bytes");
    svc.flush(created.attr.ino).expect("flush torrent");
    svc.release(created.fh).expect("release torrent");
    wait_persisted(&svc);
    let file_ino = wait_for_data_file(&mut svc, TORRENT_NAME);

    // Block the last piece's final publish path before any read requests it:
    // the staging rename cannot replace a directory.
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    std::fs::create_dir_all(&piece_dir).expect("piece dir");
    let blocked = piece_dir.join(format!("{info_hash_hex}:piece:{last_piece}"));
    std::fs::create_dir_all(&blocked).expect("block the last publish path");
    let marker = incomplete_marker(&blocked);
    let cache_manager = svc
        .download_service
        .as_ref()
        .expect("download engine")
        .get_cache_manager()
        .expect("cache manager");
    let piece_key = format!("{info_hash_hex}:piece:{last_piece}");

    // An empty swarm spends the discovery window and answers ENODATA — the
    // existing no-seeder rule (C-5.5.7).  The blocked publish path is not
    // partial piece data, so the timeout must not make the cache believe a
    // piece is there (C-5.5.3).
    let error = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect_err("an empty swarm cannot serve the piece");
    assert_eq!(
        errno(error),
        libc::ENODATA,
        "an empty swarm must still answer ENODATA"
    );
    assert!(
        !marker.exists(),
        "a blocked publish path left an .incomplete marker for a write that never happened"
    );
    assert!(
        !cache_manager
            .lock()
            .expect("cache lock")
            .has_piece(&piece_key),
        "a blocked publish path was registered as a cache piece"
    );

    // Stage the state a live publish failure leaves behind for the next read:
    // the failure is recorded and no read has answered it yet.  The verdict
    // alone must not decide this read's answer (C-5.5.4, C-5.5.7).
    libtorrent_sys::fault::mark_piece_publish_failed(&info_hash_hex, last_piece);
    let error = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect_err("a piece whose publication failed cannot be served");
    assert_eq!(
        errno(error),
        libc::EIO,
        "a recorded publish failure must answer the piece error, not the stale verdict"
    );
    assert!(
        libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty(),
        "answering the failure must clear its record so the next read can demand the piece again"
    );

    // Restore the publish path and bring the seeder up: the next read on the
    // same mount (no remount, no restart) must fetch and publish the piece.
    std::fs::remove_dir_all(&blocked).expect("unblock the publish path");
    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join(TORRENT_NAME), &content).expect("seed file");
    let mut seeder = Session::new(&config).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("add torrent to seeder");
    let deadline = Instant::now() + Duration::from_secs(30);
    assert!(
        loop {
            if seed_handle.have_piece(last_piece) {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(Duration::from_millis(50));
        },
        "the seeder never verified the fixture"
    );
    seed_handle.force_reannounce();
    let deadline = Instant::now() + Duration::from_secs(10);
    while tracker.peer_count(&info_hash) == 0 {
        assert!(
            Instant::now() < deadline,
            "the seeder never registered with the tracker"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let bytes = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect("the same-mount retry must serve the piece");
    assert_eq!(
        bytes,
        &content[last_offset as usize..],
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        blocked.is_file(),
        "the retry read did not publish the piece"
    );
    assert!(
        !marker.exists(),
        "a successful publish must clear the incomplete marker"
    );
    assert!(
        !libtorrent_sys::fault::piece_publish_failed(&info_hash_hex, last_piece),
        "a successful publish must leave no failure record"
    );

    svc.download_service
        .as_ref()
        .expect("download engine")
        .shutdown();
}

/// `true` once `condition` holds, or after `timeout`.
fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

#[allow(non_snake_case)]
#[test]
fn fuse_read_with_a_paused_handle__rebuilds_the_swarm_and_serves_the_piece() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as u64;
    let last_piece = PIECE_COUNT as i32 - 1;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, 0, &torrent_data)
        .expect("write torrent bytes");
    svc.flush(created.attr.ino).expect("flush torrent");
    svc.release(created.fh).expect("release torrent");
    wait_persisted(&svc);
    let file_ino = wait_for_data_file(&mut svc, TORRENT_NAME);
    let download = svc
        .download_service
        .clone()
        .expect("the service must own a download engine");

    // A real seeder holds the whole fixture and the daemon reaches it before
    // the pause, so the pause is the only thing that detaches the swarm.
    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join(TORRENT_NAME), &content).expect("seed file");
    let mut seeder = Session::new(&config).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("add torrent to seeder");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle
            .have_piece(last_piece)),
        "the seeder never verified the fixture"
    );
    seed_handle.force_reannounce();
    assert!(
        wait_until(Duration::from_secs(10), || tracker.peer_count(&info_hash)
            > 0),
        "the seeder never registered with the tracker"
    );
    assert!(
        wait_until(Duration::from_secs(30), || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    // Park the handle: exactly what a piece write error's pause leaves behind
    // once its error and failure record are gone — no record will resume it,
    // and every peer's reconnect timer is armed.
    download
        .pause_torrent_for_test(&info_hash_hex)
        .expect("pause the handle");
    assert!(
        wait_until(Duration::from_secs(15), || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers == 0 && s.num_seeds == 0)),
        "the pause did not detach the swarm"
    );

    // One read through the FUSE entry must rebuild the swarm and serve the
    // piece; no caller-level retry loop hides a handle that stays detached.
    let bytes = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect("a read must rebuild the swarm and serve the piece");
    assert_eq!(
        bytes,
        &content[last_offset as usize..],
        "the recovered read must carry the seeded bytes"
    );
    let published = cache
        .path()
        .join("pieces")
        .join(&info_hash_hex)
        .join(format!("{info_hash_hex}:piece:{last_piece}"));
    assert!(published.is_file(), "the piece was not published");
    assert!(
        !incomplete_marker(&published).exists(),
        "a successful publish must leave no incomplete marker"
    );

    download.shutdown();
}

#[allow(non_snake_case)]
#[test]
fn fuse_read_after_a_real_publish_failure__retries_and_publishes_on_the_same_mount() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    // Keep the seeder from re-announcing: it must not learn the downloader
    // and reconnect inbound, or the recovery would not depend on the
    // downloader's own handle (the path this carrier pins down).
    tracker.set_seeder_announce_interval(1800);
    tracker.hide_leechers_from_seeders();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as u64;
    let last_piece = PIECE_COUNT as i32 - 1;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, 0, &torrent_data)
        .expect("write torrent bytes");
    svc.flush(created.attr.ino).expect("flush torrent");
    svc.release(created.fh).expect("release torrent");
    wait_persisted(&svc);
    let file_ino = wait_for_data_file(&mut svc, TORRENT_NAME);
    let download = svc
        .download_service
        .clone()
        .expect("the service must own a download engine");

    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join(TORRENT_NAME), &content).expect("seed file");
    let mut seeder = Session::new(&config).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("add torrent to seeder");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle
            .have_piece(last_piece)),
        "the seeder never verified the fixture"
    );
    seed_handle.force_reannounce();
    assert!(
        wait_until(Duration::from_secs(10), || tracker.peer_count(&info_hash)
            > 0),
        "the seeder never registered with the tracker"
    );
    assert!(
        wait_until(Duration::from_secs(30), || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    // Break the last piece's publish path while the swarm is up, then read
    // the whole file through the FUSE entry: the download requests the last
    // piece ahead of the read, so its publish failure lands while the read is
    // still being served — the swarm is detached before the answer, and the
    // failure must answer EIO instead of a silent short read.
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    std::fs::create_dir_all(&piece_dir).expect("piece dir");
    let blocked = piece_dir.join(format!("{info_hash_hex}:piece:{last_piece}"));
    std::fs::create_dir_all(&blocked).expect("block the last publish path");
    let whole = (PIECE_COUNT as u64 * piece_len) as u32;
    let error = fuse_read(&mut svc, file_ino, 0, whole)
        .expect_err("a read needing the failed piece must not be served");
    assert_eq!(
        errno(error),
        libc::EIO,
        "the read that meets the failure must answer EIO"
    );
    assert!(
        libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty(),
        "answering the failure must clear its record"
    );

    // The failed write's pause detaches the swarm and arms every peer's
    // reconnect timer.  Stage that pause here: the failed write's own pause is
    // cancelled by the engine's tick-level recovery before libtorrent finishes
    // disconnecting peers, so the detach is armed directly.
    download
        .pause_torrent_for_test(&info_hash_hex)
        .expect("pause the handle");
    assert!(
        wait_until(Duration::from_secs(15), || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers == 0 && s.num_seeds == 0)),
        "the pause never detached the swarm"
    );
    // Clear the pause's flag the way `recover_paused_after_publish_failure`
    // does, so the retry read starts from the state the QA run reached:
    // running, no failure record, but the peer reconnect timers still armed.
    download
        .resume_torrent_for_test(&info_hash_hex)
        .expect("clear the paused flag without a rebuild");

    // Restore the publish path and re-read once on the same mount: the retry
    // must publish the piece and serve it, with no caller-level retry loop.
    std::fs::remove_dir_all(&blocked).expect("unblock the publish path");
    let bytes = fuse_read(&mut svc, file_ino, 0, whole)
        .expect("the same-mount retry must publish and serve the piece");
    assert_eq!(
        bytes,
        &content[..],
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        blocked.is_file(),
        "the retry read did not publish the piece"
    );
    assert!(
        !incomplete_marker(&blocked).exists(),
        "a successful publish must leave no incomplete marker"
    );

    download.shutdown();
}
