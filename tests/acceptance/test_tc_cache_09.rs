//! Design acceptance case TC-cache-09: after the engine has processed a
//! publication failure, the piece is not reported complete and not announced,
//! a read that needs it answers `EIO`, and a published prefix still reads
//! (`docs/03-acceptance.md` §C AC-37, contracts C-5.5.4, C-5.5.7, C-2.3.5).
//!
//! The failure is made persistent by a directory at the piece's final path:
//! the publish rename cannot replace a directory, so every retry fails the
//! same way. Only the second piece is blocked; the first is downloaded and
//! published normally, which gives the prefix read its data.

use crate::common::{base, errno, reserve_tcp_port, wave_slot};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::{FsError, TorrentError, TorrentInfo};

pub const TC_ID: &str = "TC-cache-09";

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.tracker.min_announce_interval = Some(5);
    config.tracker.announce_to_all_tiers = Some(true);
    config.tracker.announce_to_all_trackers = Some(true);
    config.performance.aio_threads = Some(2);
    config.timeouts.read_timeout_secs = Some(20);
    config.timeouts.no_seeder_read_timeout_secs = Some(5);
    config
}

fn final_piece_path(cache_dir: &Path, hash: &str, index: usize) -> std::path::PathBuf {
    cache_dir.join(hash).join(format!("{hash}:piece:{index}"))
}

#[test]
fn tc_cache_09_failed_piece_reads_eio_and_published_prefix_stays_readable() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let harness = base::TestHarness::with_torrent(|announce_url| {
        base::build_multipiece_torrent_pieces(announce_url, "tc-cache-09-failed-piece", 2)
    });
    let content = harness.file_content.clone();
    let info =
        Arc::new(TorrentInfo::from_bytes(harness.torrent_data.clone()).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;
    let mut config = quiet_config();

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{}", listen_port.get()));
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");
    unsafe { libtorrent_sys::lt_disk_io_counters_reset() };

    // Permanently break the second piece's final publish before anything is
    // downloaded: a directory cannot be replaced by the staging rename.
    let blocked = final_piece_path(&cache_dir, &info_hash_hex, 1);
    std::fs::create_dir_all(&blocked).expect("block the second publish path");

    let prefix_deadline = Instant::now() + Duration::from_secs(90);
    let prefix = loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(e) if Instant::now() < prefix_deadline => {
                std::thread::sleep(Duration::from_millis(300));
                let _ = e;
            }
            Err(e) => panic!("the published prefix read failed: {e:?}"),
        }
    };
    assert_eq!(
        prefix,
        &content[..piece_len],
        "the first piece must read its published bytes"
    );
    let prefix_path = final_piece_path(&cache_dir, &info_hash_hex, 0);
    assert!(prefix_path.exists(), "the first piece was not published");

    let deadline = Instant::now() + Duration::from_secs(240);
    let err = loop {
        match engine.read_file_range(Arc::clone(&info), 0, piece_len as u64, piece_len as u32) {
            Ok(_) => panic!("a read was served from a piece that failed to publish"),
            Err(e @ TorrentError::PieceNotReady(_)) => break e,
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("expected the piece error (EIO), got {e:?}"),
        }
    };
    let fs_err: FsError = err.into();
    assert_eq!(
        errno(fs_err),
        libc::EIO,
        "a read needing the failed piece must answer EIO"
    );

    let counters = {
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
    };
    assert!(
        counters.write_completion_errors_delivered > 0,
        "the publication failure did not reach the engine"
    );
    assert!(
        blocked.is_dir(),
        "the blocking directory was replaced, so the publish did not fail"
    );

    // The failed piece has no published file and the prefix keeps its own.
    assert!(
        blocked.is_dir(),
        "the failed publish path was replaced by a piece file"
    );
    assert!(
        prefix_path.exists(),
        "the published prefix file disappeared after the second piece failed"
    );

    // The prefix still reads while the second piece is failed.
    let prefix_again = engine
        .read_file_range(Arc::clone(&info), 0, 0, piece_len as u32)
        .expect("the published prefix must stay readable");
    assert_eq!(prefix_again, &content[..piece_len]);

    engine.shutdown();
}

/// A failed piece must not poison a full recheck. `force_recheck` hashes every
/// piece, including the one whose publication failed. That hash has to answer
/// the check's own "not on disk" verdict (an empty hash with no storage error):
/// a storage error is fatal to `on_piece_hashed`, which pauses the torrent and
/// restarts the check from the first piece, so the check never finishes. A
/// check that runs to completion leaves `CheckingFiles` on its own (C-5.5.5:
/// a failed piece must not shut the rest of the mount down).
#[test]
fn tc_cache_09_force_recheck_with_a_failed_piece_completes() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let harness = base::TestHarness::with_torrent(|announce_url| {
        base::build_multipiece_torrent_pieces(announce_url, "tc-cache-09-recheck", 2)
    });
    let info = TorrentInfo::from_bytes(harness.torrent_data.clone()).expect("parse torrent");
    let info_hash_hex = hex::encode(info.info_hash().expect("info hash"));

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let mut config = quiet_config();
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    let mut session = torrentfs::download::Session::new_with_custom_storage(&config, &cache_dir)
        .expect("downloader session");

    // A plain add wants every piece, so the second one is downloaded and its
    // publish failure is recorded before the check runs.
    let blocked = final_piece_path(&cache_dir, &info_hash_hex, 1);
    std::fs::create_dir_all(&blocked).expect("block the second publish path");
    let handle = session.add_torrent(&info, &cache_dir).expect("add torrent");

    // Download the first piece alone first: a piece-1 retry would pause the
    // torrent and abort the piece-0 writes long before it completes (there is
    // no engine here to keep the torrent running).
    assert!(handle.set_piece_priority(1, 0));
    assert!(handle.set_piece_priority(0, 7));
    let download_deadline = Instant::now() + Duration::from_secs(120);
    while !handle.have_piece(0) {
        handle.clear_error();
        handle.resume();
        assert!(
            Instant::now() < download_deadline,
            "the first piece never downloaded"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // Now let the second piece download. Its publish failure pauses the
    // torrent; clear and resume like the engine does until the failure is
    // recorded. The record is what the recheck below must survive.
    assert!(handle.set_piece_priority(1, 1));
    let failure_deadline = Instant::now() + Duration::from_secs(60);
    while libtorrent_sys::fault::failed_pieces(&info_hash_hex).is_empty() {
        handle.clear_error();
        handle.resume();
        assert!(
            Instant::now() < failure_deadline,
            "the second piece never failed to publish"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        !handle.have_piece(1),
        "the failed piece was reported available"
    );

    assert!(handle.force_recheck(), "force_recheck was rejected");

    // `force_recheck` is processed asynchronously: libtorrent clears every
    // piece bit, reports `CheckingResumeData`, and only then reports
    // `CheckingFiles` for the check itself. A torrent that is auto-managed is
    // paused in `CheckingFiles`, so the queued check stays observable until
    // something resumes it. Do not resume while waiting here: an eager resume
    // runs this two-piece check in a few milliseconds, faster than any poll
    // interval that does not burn a core, and the wait would time out although
    // the check ran and finished (a loaded 4-core runner lost that race). The
    // deadline is a judgement cap, not the expected wait — the queued state
    // appears within one disk round trip.
    let start_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let state = handle.status().expect("torrent status").state;
        if state == torrentfs::download::TorrentState::CheckingFiles {
            break;
        }
        assert!(
            Instant::now() < start_deadline,
            "the recheck was never queued: state={state:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Now let the check run. A piece-1 retry can pause the torrent again
    // (there is no engine here to keep it running), so clear and resume like
    // the engine does — the check must still run to completion.
    let finish_deadline = Instant::now() + Duration::from_secs(60);
    while handle.status().expect("torrent status").state
        == torrentfs::download::TorrentState::CheckingFiles
    {
        handle.clear_error();
        handle.resume();
        assert!(
            Instant::now() < finish_deadline,
            "the recheck never finished: the failed piece restarts it from the \
             first piece"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(handle.have_piece(0), "the recheck dropped the valid piece");
    assert!(
        !handle.have_piece(1),
        "the failed piece was reported available after the recheck"
    );
    assert!(blocked.is_dir(), "the blocking directory was replaced");

    drop(handle);
}
