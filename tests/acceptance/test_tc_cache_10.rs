//! Design acceptance case TC-cache-10: after a publication failure, the same
//! mount retries and reads the correct bytes once the failure condition is
//! gone, without re-mounting and without downloading the whole torrent
//! (`docs/03-acceptance.md` §C AC-38, contract C-5.5.5).
//!
//! Six pieces are laid out and only the last is blocked, then requested and
//! unblocked. The prefix piece is read afterwards, so at retry time the last
//! piece is the only one ever requested (its read-ahead window is empty at
//! the end of the torrent). Pieces 1–4 therefore have no final file then; a
//! recovery that downloaded the whole torrent would publish them, which the
//! assertion after the retry rejects.

use crate::common::{base, wave_slot};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::{TorrentError, TorrentInfo};

pub const TC_ID: &str = "TC-cache-10";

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
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config.timeouts.read_timeout_secs = Some(20);
    config.timeouts.no_seeder_read_timeout_secs = Some(3);
    config
}

fn piece_path(cache_dir: &PathBuf, hash: &str, index: usize) -> PathBuf {
    cache_dir.join(hash).join(format!("{hash}:piece:{index}"))
}

#[test]
fn tc_cache_10_same_mount_retry_recovers_after_publish_failure() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let harness = base::TestHarness::with_torrent(|announce_url| {
        base::build_multipiece_torrent_pieces(announce_url, "tc-cache-10-retry", 6)
    });
    let content = harness.file_content.clone();
    let info =
        Arc::new(TorrentInfo::from_bytes(harness.torrent_data.clone()).expect("parse torrent"));
    let info_hash_hex = hex::encode(info.info_hash().expect("info hash"));
    let piece_len = info.piece_length() as usize;
    let config = quiet_config();

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");

    // Block the last piece before anything is read, so the first read both
    // triggers the download and meets the publish failure.
    let blocked = piece_path(&cache_dir, &info_hash_hex, 5);
    let _ = std::fs::remove_file(&blocked);
    std::fs::create_dir_all(&blocked).expect("block the last publish path");
    let last_offset = 5 * piece_len as u64;

    let failure_deadline = Instant::now() + Duration::from_secs(240);
    loop {
        match engine.read_file_range(Arc::clone(&info), 0, last_offset, piece_len as u32) {
            Err(TorrentError::PieceNotReady(_)) => break,
            Err(_) if Instant::now() < failure_deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("expected a piece error while blocked, got {e:?}"),
            Ok(_) => panic!("the blocked piece was served"),
        }
    }
    assert!(
        blocked.is_dir(),
        "the blocking directory was replaced, so the failure did not happen"
    );
    // Remove the failure condition and retry on the same engine.
    std::fs::remove_dir_all(&blocked).expect("remove blocker");
    let recovery_deadline = Instant::now() + Duration::from_secs(90);
    let recovered = loop {
        match engine.read_file_range(Arc::clone(&info), 0, last_offset, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(_) if Instant::now() < recovery_deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => panic!("the same-mount retry never recovered: {e:?}"),
        }
    };
    assert_eq!(
        recovered,
        &content[5 * piece_len..6 * piece_len],
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        blocked.exists(),
        "the last piece was not published after the retry"
    );

    // AC-38: the retry must not download the whole torrent. The last piece is
    // the only piece ever requested so far, and its read-ahead window is
    // empty (it ends the torrent), so pieces 1–4 must have no final file. A
    // recovery that fetched everything would publish all of them.
    assert!(
        (1..=4).all(|index| !piece_path(&cache_dir, &info_hash_hex, index).exists()),
        "the retry published unrequested pieces, i.e. downloaded the whole torrent"
    );

    // The prefix piece must still publish and serve normally on this mount.
    let prefix_deadline = Instant::now() + Duration::from_secs(90);
    loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(bytes) => {
                assert_eq!(bytes, &content[..piece_len]);
                break;
            }
            Err(_) if Instant::now() < prefix_deadline => {
                std::thread::sleep(Duration::from_millis(300));
            }
            Err(e) => panic!("prefix read failed: {e:?}"),
        }
    }
    assert!(piece_path(&cache_dir, &info_hash_hex, 0).exists());

    engine.shutdown();
}
