//! Design acceptance case TC-seeding-04: a peer obtains a piece only after it
//! was published — correct bytes and a growing upload counter — and once a
//! publication failure has been processed the piece is no longer available to
//! the swarm (`docs/03-acceptance.md` §F AC-53, contract C-7.6).
//!
//! A protocol-level peer connects to the daemon's listen port directly, so the
//! observation is a foreign client, not another libtorrent instance. The
//! failure is made permanent by a directory at the piece's final path.

use crate::common::{base, wave_slot};
use crate::wire_peer;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::{TorrentError, TorrentInfo};

pub const TC_ID: &str = "TC-seeding-04";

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

fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind probe port")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn final_piece_path(piece_dir: &PathBuf, hash: &str, index: usize) -> PathBuf {
    piece_dir.join(format!("{hash}:piece:{index}"))
}

fn read_retry(
    engine: &DownloadEngine,
    info: &Arc<TorrentInfo>,
    offset: u64,
    piece_len: usize,
) -> Result<Vec<u8>, TorrentError> {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        match engine.read_file_range(Arc::clone(info), 0, offset, piece_len as u32) {
            Ok(bytes) => return Ok(bytes),
            Err(e @ TorrentError::PieceNotReady(_)) => return Err(e),
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => return Err(e),
        }
    }
}

/// Retry the bitfield read: the session's accept path can reset the first
/// handshake while the torrent settles.
fn read_declared(
    port: u16,
    info_hash: [u8; 20],
    total_len: usize,
    piece_len: usize,
) -> Result<Vec<usize>, String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match wire_peer::declared(
            port,
            info_hash,
            total_len,
            piece_len,
            Instant::now() + Duration::from_secs(10),
        ) {
            Ok(declared) => return Ok(declared),
            Err(e) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(200));
                let _ = e;
            }
            Err(e) => return Err(e),
        }
    }
}

#[test]
fn tc_seeding_04_peer_sees_only_published_pieces() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let harness = base::TestHarness::with_torrent(|announce_url| {
        base::build_multipiece_torrent_pieces(announce_url, "tc-seeding-04-published-only", 2)
    });
    let content = harness.file_content.clone();
    let info =
        Arc::new(TorrentInfo::from_bytes(harness.torrent_data.clone()).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let piece_dir = cache_dir.join(&info_hash_hex);
    let listen_port = reserve_tcp_port();
    let mut config = quiet_config();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{listen_port}"));
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");

    // Publish both pieces through reads.
    let first = read_retry(&engine, &info, 0, piece_len).expect("first piece read");
    assert_eq!(first, &content[..piece_len]);
    let second =
        read_retry(&engine, &info, piece_len as u64, piece_len).expect("second piece read");
    assert_eq!(second, &content[piece_len..]);
    assert!(final_piece_path(&piece_dir, &info_hash_hex, 0).exists());
    assert!(final_piece_path(&piece_dir, &info_hash_hex, 1).exists());

    // Wait for the daemon's outgoing seeder connection so a foreign peer's
    // handshake lands on a live session.
    let peers_deadline = Instant::now() + Duration::from_secs(60);
    while engine
        .try_torrent_status(&info_hash_hex)
        .map(|status| status.num_peers)
        .unwrap_or(0)
        == 0
    {
        assert!(
            Instant::now() < peers_deadline,
            "the daemon session never connected to the seeder"
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    // After publication: announced, served, upload counter grows.
    let declared = read_declared(listen_port, info_hash, content.len(), piece_len)
        .expect("peer could not read the post-publication bitfield");
    assert!(
        declared.contains(&0) && declared.contains(&1),
        "published pieces are missing from the bitfield: {declared:?}"
    );
    let uploaded_before = engine.snapshot_stats().total_uploaded;
    let served = wire_peer::request_piece(
        listen_port,
        info_hash,
        content.len(),
        piece_len,
        0,
        Instant::now() + Duration::from_secs(15),
    )
    .expect("peer request failed")
    .expect("the peer did not receive the published piece");
    assert_eq!(
        served,
        &content[..piece_len],
        "the peer received wrong bytes"
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    while engine.snapshot_stats().total_uploaded <= uploaded_before {
        assert!(
            Instant::now() < deadline,
            "the upload counter did not grow after serving a published piece"
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    // Turn the last piece's publish path into a directory and force a
    // re-download: after the failure is processed the piece is no longer
    // announced or served.
    let blocked = final_piece_path(&piece_dir, &info_hash_hex, 1);
    std::fs::remove_file(&blocked).expect("drop the published piece");
    std::fs::create_dir_all(&blocked).expect("block the second publish path");
    let failure_deadline = Instant::now() + Duration::from_secs(240);
    loop {
        match engine.read_file_range(Arc::clone(&info), 0, piece_len as u64, piece_len as u32) {
            Err(TorrentError::PieceNotReady(_)) => break,
            Err(_) if Instant::now() < failure_deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("expected a piece error after the failed publish, got {e:?}"),
            Ok(_) => panic!("the failed piece was served"),
        }
    }
    assert!(blocked.is_dir(), "the failed piece left a published file");
    let declared = read_declared(listen_port, info_hash, content.len(), piece_len)
        .expect("peer could not read the failure bitfield");
    assert!(
        !declared.contains(&1),
        "the failed piece is still announced: {declared:?}"
    );
    let after_failure = wire_peer::request_piece(
        listen_port,
        info_hash,
        content.len(),
        piece_len,
        1,
        Instant::now() + Duration::from_secs(2),
    )
    .expect("peer request failed");
    assert!(
        after_failure.is_none(),
        "the peer received bytes for a piece whose publication failed"
    );

    engine.shutdown();
}
