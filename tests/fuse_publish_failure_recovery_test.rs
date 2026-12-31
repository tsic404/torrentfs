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

/// A leecher's first announce fires before the seeder registers with the
/// tracker, and libtorrent re-announces only about 30s later (measured 30.0s
/// against this tracker), so a 30s budget lands exactly on the cadence and
/// loses the race instead of bounding it.
const SEEDER_CONNECT_WAIT: Duration = Duration::from_secs(60);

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

/// Clear the process-global publish-failure registry for this torrent.
///
/// A failure stays recorded until a later publish succeeds (C-5.5.4), so a
/// test that ends on a recorded failure would hand it to the next test in this
/// binary: every case here builds the same fixture and therefore shares its
/// info hash.  Each case starts from an empty registry instead.
fn reset_publish_failures(info_hash_hex: &str) {
    for piece in libtorrent_sys::fault::failed_pieces(info_hash_hex) {
        libtorrent_sys::fault::clear_piece_publish_failed(info_hash_hex, piece);
    }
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
    reset_publish_failures(&info_hash_hex);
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
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
    // The warm prefix read may also have fetched and published the last
    // piece; clear it so the blocked path is what the next publish meets.
    let _ = std::fs::remove_file(&blocked);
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
    assert_eq!(
        libtorrent_sys::fault::failed_pieces(&info_hash_hex),
        vec![last_piece],
        "the failure record must stay until a later publish succeeds"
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

    wait_for_republish(&mut svc, file_ino, last_offset, piece_len as u32, &blocked);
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

/// Wait for the failure answer's retry demand to produce a successful publish.
///
/// A read is what re-demands the piece (C-5.5.5), so the wait issues one per
/// poll instead of sleeping on a background timer that no read drives.  Each
/// read is bounded by the engine's own read budget plus the caller backstop,
/// so the loop checks its deadline before starting a read and fails if one
/// read outlives that budget instead of hanging until the CI cap.
fn wait_for_republish(svc: &mut FsService, ino: u64, offset: u64, size: u32, piece_path: &Path) {
    let read_budget = Duration::from_secs(
        svc.download_service
            .as_ref()
            .expect("the service must own a download engine")
            .read_wait_budget_secs()
            .saturating_add(5),
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if piece_path.is_file() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the failure answer never led to a successful publish"
        );
        let started = Instant::now();
        let _ = fuse_read(svc, ino, offset, size);
        assert!(
            started.elapsed() < read_budget,
            "a read of the failed range blocked for {:?}, past the engine's \
             {read_budget:?} budget",
            started.elapsed()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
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
    reset_publish_failures(&info_hash_hex);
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
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
        wait_until(SEEDER_CONNECT_WAIT, || download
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
    reset_publish_failures(&info_hash_hex);
    let piece_len = info.piece_length() as u64;
    let last_piece = PIECE_COUNT as i32 - 1;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    // TC-cache-09 fixture: the failed piece's final path is blocked before
    // anything is downloaded, so the first read publishes every prefix piece
    // while that piece's publish fails.
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    std::fs::create_dir_all(&piece_dir).expect("piece dir");
    let blocked = piece_dir.join(format!("{info_hash_hex}:piece:{last_piece}"));
    let _ = std::fs::remove_file(&blocked);
    std::fs::create_dir_all(&blocked).expect("block the last publish path");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
        wait_until(SEEDER_CONNECT_WAIT, || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    // TC-cache-09: publish the prefix with its own retried read first.  A read
    // that reaches the failed piece answers the prefix published so far
    // (C-5.5.7), so the crossing assertion needs that prefix already on disk.
    let prefix_deadline = Instant::now() + Duration::from_secs(90);
    loop {
        match fuse_read(&mut svc, file_ino, 0, last_offset as u32) {
            Ok(bytes) if bytes.len() == last_offset as usize => break,
            _ if Instant::now() < prefix_deadline => {
                std::thread::sleep(Duration::from_millis(300));
            }
            other => panic!("the prefix never published: {other:?}"),
        }
    }

    let whole = (PIECE_COUNT as u64 * piece_len) as u32;
    // The crossing read hands over the contiguous published prefix exactly.
    let prefix = fuse_read(&mut svc, file_ino, 0, whole)
        .expect("a read that starts in the published prefix keeps serving it");
    assert_eq!(
        prefix,
        &content[..last_offset as usize],
        "the crossing read must carry exactly the published prefix"
    );
    // The failure handling has to finish first (the engine records the failed
    // publish and drops the piece's availability); then one read inside the
    // piece must answer the piece error exactly.
    assert!(
        wait_until(Duration::from_secs(240), || {
            !libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty()
        }),
        "the failed publication was never recorded"
    );
    let error = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect_err("a read starting inside the failed piece cannot be served");
    assert_eq!(
        errno(error),
        libc::EIO,
        "a read that starts inside the failed piece must answer EIO"
    );
    assert!(
        !libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty(),
        "the failure record must stay until a later publish succeeds"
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

    // Restore the publish path and wait for the retry publish the failure
    // answer re-demanded (C-5.5.5), then read once on the same mount.
    std::fs::remove_dir_all(&blocked).expect("unblock the publish path");
    wait_for_republish(&mut svc, file_ino, last_offset, piece_len as u32, &blocked);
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

/// A later publish of a previously failed piece leaves a complete file at the
/// final path, but the failure record and the `.incomplete` marker can outlive
/// it (the record was re-marked, or the publish happened outside the read that
/// registered the piece).  A read that trusts them would answer `EIO` forever
/// on a mount whose data is already on disk, so it must treat the published
/// file as the evidence that the failure is over.
#[allow(non_snake_case)]
#[test]
fn fuse_read_of_a_piece_published_with_a_stale_failure_record__clears_it_and_serves() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    reset_publish_failures(&info_hash_hex);
    let piece_len = info.piece_length() as u64;
    let last_piece = PIECE_COUNT as i32 - 1;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    // TC-cache-09 fixture: the failed piece's final path is blocked before
    // anything is downloaded, so the prefix read publishes every prefix piece
    // while that piece's publish fails.  The failed publish also leaves the
    // piece's cache registration incomplete, the state staged below.
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    let published = piece_dir.join(format!("{info_hash_hex}:piece:{last_piece}"));
    let _ = std::fs::remove_file(&published);
    std::fs::create_dir_all(&published).expect("block the final piece path");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
        wait_until(SEEDER_CONNECT_WAIT, || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    let whole = content.len() as u32;

    // TC-cache-09: publish the prefix with its own retried read first; a read
    // that reaches the failed piece answers the prefix published so far
    // (C-5.5.7), so the crossing assertion needs that prefix already on disk.
    let prefix_deadline = Instant::now() + Duration::from_secs(90);
    loop {
        match fuse_read(&mut svc, file_ino, 0, last_offset as u32) {
            Ok(bytes) if bytes.len() == last_offset as usize => break,
            _ if Instant::now() < prefix_deadline => {
                std::thread::sleep(Duration::from_millis(300));
            }
            other => panic!("the prefix never published: {other:?}"),
        }
    }
    let prefix = fuse_read(&mut svc, file_ino, 0, whole)
        .expect("a read that starts in the published prefix keeps serving it");
    assert_eq!(prefix, &content[..last_offset as usize]);
    std::fs::remove_dir(&published).expect("unblock the final piece path");

    // The piece is now published outside the read that would have registered
    // it, and the failure record is still set: the state a read has to
    // recognise as over.
    let marker = published.with_extension("incomplete");
    std::fs::write(
        &published,
        &content[last_offset as usize..(last_offset + piece_len) as usize],
    )
    .expect("write the published piece");
    std::fs::write(&marker, b"").expect("write the incomplete marker");
    // The read that timed out on the piece would have registered it through
    // the engine's own incomplete-registration entry; do the same.
    let cache_manager = svc.get_cache_manager().expect("cache manager");
    let piece_key = format!("{info_hash_hex}:piece:{last_piece}");
    cache_manager
        .lock()
        .expect("cache lock")
        .register_incomplete_piece(&piece_key, piece_len as u64)
        .expect("register the published piece as incomplete");
    libtorrent_sys::fault::mark_piece_publish_failed(&info_hash_hex, last_piece);
    assert!(
        cache_manager
            .lock()
            .expect("cache lock")
            .is_piece_incomplete(&piece_key),
        "the staged incomplete registration did not take"
    );

    let bytes = fuse_read(&mut svc, file_ino, last_offset, piece_len as u32)
        .expect("a published piece must be served despite the stale failure record");
    assert_eq!(bytes, &content[last_offset as usize..]);
    assert!(
        !marker.exists(),
        "the stale .incomplete marker must be cleared once the piece is served"
    );
    assert!(
        libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty(),
        "the stale failure record must be cleared once the piece is published"
    );
    assert!(
        !cache_manager
            .lock()
            .expect("cache lock")
            .is_piece_incomplete(&piece_key),
        "the stale incomplete registration must be cleared once the piece is published"
    );

    download.shutdown();
}

/// The order the field run hit: the first read window closes before the seeder
/// appears, the blocked publish fails afterwards, the block is removed and the
/// piece is published — and a later read on the same mount must serve it.
#[allow(non_snake_case)]
#[test]
fn fuse_read_after_a_late_seeder_and_a_blocked_publish__serves_on_the_same_mount() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    reset_publish_failures(&info_hash_hex);
    let last_piece = PIECE_COUNT as i32 - 1;
    let piece_len = info.piece_length() as u64;
    let last_offset = (last_piece as u64) * piece_len;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    // TC-cache-09 fixture: the failed piece's final path is blocked before
    // anything is downloaded, so the prefix read publishes every prefix piece
    // while that piece's publish fails.
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    let published = piece_dir.join(format!("{info_hash_hex}:piece:{last_piece}"));
    let _ = std::fs::remove_file(&published);
    std::fs::create_dir_all(&published).expect("block the final piece path");
    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
        .expect("write torrent bytes");
    svc.flush(created.attr.ino).expect("flush torrent");
    svc.release(created.fh).expect("release torrent");
    wait_persisted(&svc);
    let file_ino = wait_for_data_file(&mut svc, TORRENT_NAME);
    let download = svc
        .download_service
        .clone()
        .expect("the service must own a download engine");

    let whole = content.len() as u32;

    // First window: no seeder yet.
    let error = fuse_read(&mut svc, file_ino, 0, whole)
        .expect_err("a read with no seeder must answer the no-data error");
    assert_eq!(errno(error), libc::ENODATA);

    // The seeder arrives after that window; the blocked publish now fails.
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
    // No read is parked any more, so the daemon only connects when the next
    // read asks for a piece; the tracker has to list the seeder first.
    assert!(
        wait_until(Duration::from_secs(30), || tracker.peer_count(&info_hash)
            >= 2),
        "the late seeder never registered with the tracker"
    );
    let prefix = fuse_read(&mut svc, file_ino, 0, whole)
        .expect("a read that starts in the published prefix keeps serving it");
    assert!(
        content.starts_with(&prefix) && prefix.len() < content.len(),
        "the crossing read must carry exactly the contiguous published prefix"
    );

    // The block is removed; the failure answer re-demanded the piece, so wait
    // for that publish and then read the whole file on the same mount.
    std::fs::remove_dir(&published).expect("unblock the final piece path");
    wait_for_republish(
        &mut svc,
        file_ino,
        last_offset,
        piece_len as u32,
        &published,
    );
    let bytes = fuse_read(&mut svc, file_ino, 0, whole)
        .expect("a read after the block is removed must serve the whole file");
    assert_eq!(bytes, content);
    assert!(published.is_file(), "the piece was not published");
    let marker = published.with_extension("incomplete");
    assert!(!marker.exists(), "the publish left an .incomplete marker");

    download.shutdown();
}

/// Issue one read per poll until the piece's blocked publish has failed and
/// its failure record is visible to the read path.
///
/// A read is what drives the download and therefore the publish, so the loop
/// has to issue reads instead of sleeping on the daemon.
fn read_until_publish_failure_recorded(
    svc: &mut FsService,
    ino: u64,
    offset: u64,
    size: u32,
    info_hash_hex: &str,
    piece: i32,
) {
    let deadline = Instant::now() + Duration::from_secs(180);
    while !libtorrent_sys::fault::piece_publish_failed(info_hash_hex, piece) {
        assert!(
            Instant::now() < deadline,
            "the blocked publish never failed: piece {piece} has no failure record"
        );
        let _ = fuse_read(svc, ino, offset, size);
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[allow(non_snake_case)]
#[test]
fn same_mount_retry__publishes_the_failed_piece_once_the_blocker_is_removed() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    reset_publish_failures(&info_hash_hex);
    let piece_len = info.piece_length() as u64;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    // The first piece is blocked before anything is downloaded: the read
    // starts inside it, so its answer is the piece error (C-5.5.7) and the
    // retry that follows is a fresh demand for the same piece (C-5.5.5).
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    let published = piece_dir.join(format!("{info_hash_hex}:piece:0"));
    let _ = std::fs::remove_file(&published);
    std::fs::create_dir_all(&published).expect("block the first publish path");

    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "the seeder never verified the fixture"
    );
    seed_handle.force_reannounce();
    assert!(
        wait_until(Duration::from_secs(10), || tracker.peer_count(&info_hash)
            > 0),
        "the seeder never registered with the tracker"
    );
    assert!(
        wait_until(SEEDER_CONNECT_WAIT, || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    // The download lands and its publish fails on the blocked path: the read
    // that needed it is answered with the piece error.
    read_until_publish_failure_recorded(&mut svc, file_ino, 0, piece_len as u32, &info_hash_hex, 0);
    let error = fuse_read(&mut svc, file_ino, 0, piece_len as u32)
        .expect_err("a piece whose publication failed cannot be served");
    assert_eq!(
        errno(error),
        libc::EIO,
        "a recorded publication failure answers the piece error"
    );
    // A second read while the path is still blocked is answered the same way:
    // this is the demand the AC-38 retry extends (a later read, same mount).
    let error = fuse_read(&mut svc, file_ino, 0, piece_len as u32)
        .expect_err("the blocked piece must not be served");
    assert_eq!(errno(error), libc::EIO);

    // Restore the publish condition. Nothing is remounted or restarted, and
    // the swarm is healthy when the retry arrives.
    std::fs::remove_dir_all(&published).expect("unblock the publish path");
    assert!(
        wait_until(SEEDER_CONNECT_WAIT, || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the swarm never came back after the failure"
    );
    wait_for_republish(&mut svc, file_ino, 0, piece_len as u32, &published);
    let bytes = fuse_read(&mut svc, file_ino, 0, piece_len as u32)
        .expect("the same-mount retry must serve the piece");
    assert_eq!(
        bytes,
        &content[..piece_len as usize],
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        published.is_file(),
        "the retry read did not publish the piece"
    );
    assert!(
        !libtorrent_sys::fault::piece_publish_failed(&info_hash_hex, 0),
        "a successful publish must leave no failure record"
    );

    download.shutdown();
}

#[allow(non_snake_case)]
#[test]
fn rebuilt_handle_after_a_publish_failure__re_demands_the_piece_on_the_same_mount() {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) =
        build_multipiece_torrent_pieces(&tracker.announce_url(), TORRENT_NAME, PIECE_COUNT);
    let info = TorrentInfo::from_bytes(torrent_data.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    reset_publish_failures(&info_hash_hex);
    let piece_len = info.piece_length() as u64;
    let config = quiet_config();

    let cache = tempfile::TempDir::new().expect("cache root");
    let piece_dir = cache.path().join("pieces").join(&info_hash_hex);
    let published = piece_dir.join(format!("{info_hash_hex}:piece:0"));
    let _ = std::fs::remove_file(&published);
    std::fs::create_dir_all(&published).expect("block the first publish path");

    let mut svc = FsService::new_with_db_and_cache(
        Database::open_in_memory().expect("in-memory db"),
        cache.path().to_path_buf(),
        &config,
    );
    let created = svc.create(METADATA_INO, FILENAME).expect("create entry");
    svc.write(created.attr.ino, created.fh, 0, &torrent_data)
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
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "the seeder never verified the fixture"
    );
    seed_handle.force_reannounce();
    assert!(
        wait_until(Duration::from_secs(10), || tracker.peer_count(&info_hash)
            > 0),
        "the seeder never registered with the tracker"
    );
    assert!(
        wait_until(SEEDER_CONNECT_WAIT, || download
            .try_query_torrent_status(&info_hash_hex)
            .is_some_and(|s| s.num_peers > 0 || s.num_seeds > 0)),
        "the daemon never connected to the seeder"
    );

    // A real blocked publish leaves the failure record behind.
    read_until_publish_failure_recorded(&mut svc, file_ino, 0, piece_len as u32, &info_hash_hex, 0);

    // Pin the order the rebuild relies on: a same-mount read must meet the
    // recorded failure on the *old* handle and answer the piece error before
    // the handle is parked.  Without this assertion the test would still pass
    // if the read raced the pause and nothing had consumed the record yet.
    let error = fuse_read(&mut svc, file_ino, 0, piece_len as u32)
        .expect_err("a recorded publication failure cannot be served");
    assert_eq!(
        errno(error),
        libc::EIO,
        "a recorded publication failure answers the piece error"
    );

    // The disk error pauses the torrent, and the next read replaces the handle
    // (`rebuild_paused_handle`).  A handle rebuilt after a failure is re-added
    // in upload_mode with every piece priority zeroed, and the read that meets
    // the failure record answers before the reader gradient path clears that
    // flag.  Stage exactly that pause: this is the state TC-uat-5 F retried in.
    download
        .pause_torrent_for_test(&info_hash_hex)
        .expect("pause the handle");

    // Restore the publish condition, then retry on the same mount.
    std::fs::remove_dir_all(&published).expect("unblock the publish path");
    wait_for_republish(&mut svc, file_ino, 0, piece_len as u32, &published);
    let bytes = fuse_read(&mut svc, file_ino, 0, piece_len as u32)
        .expect("the same-mount retry must serve the piece after the rebuilt handle re-demands it");
    assert_eq!(
        bytes,
        &content[..piece_len as usize],
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        published.is_file(),
        "the retry read did not publish the piece"
    );
    assert!(
        !libtorrent_sys::fault::piece_publish_failed(&info_hash_hex, 0),
        "a successful publish must leave no failure record"
    );

    download.shutdown();
}
