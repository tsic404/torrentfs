//! Design acceptance case TC-config-08: with an explicit
//! `misc.disable_hash_checks = true`, a piece that does not match the torrent's
//! digest is never declared complete and its bytes are never served as
//! correct; re-fetching the correct piece completes normally
//! (`docs/03-acceptance.md` §G AC-67, contracts C-8.3.7, C-5.5.2).
//!
//! The first peer is a protocol peer that declares the piece and serves bytes
//! that do not hash to the torrent's digest. The key is explicitly `true`, so
//! a client that honoured it would accept those bytes; only the downgraded
//! value (engine hash checks on) can reject them. Judgement is made on the
//! published file and the read result, never on a warning line.

use crate::common::{base, wave_slot};
use crate::seed_peer::SeedPeer;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::TorrentInfo;

pub const TC_ID: &str = "TC-config-08";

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
    config.timeouts.no_seeder_read_timeout_secs = Some(2);
    config
}

fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind probe port")
        .local_addr()
        .expect("probe addr")
        .port()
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

fn final_piece_path(cache_dir: &PathBuf, hash: &str, index: usize) -> PathBuf {
    cache_dir.join(hash).join(format!("{hash}:piece:{index}"))
}

#[test]
fn tc_config_08_explicit_true_still_rejects_a_mismatched_piece() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let (torrent_data, content) =
        base::build_multipiece_torrent_pieces(&tracker.announce_url(), "tc-config-08-digest", 1);
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;

    let mut wrong = content.clone();
    for byte in wrong.iter_mut().take(1024) {
        *byte ^= 0xA5;
    }
    let bad_peer = SeedPeer::start(info_hash, wrong, piece_len, &tracker.announce_url());

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let listen_port = reserve_tcp_port();
    let mut config = quiet_config();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{listen_port}"));
    config.misc.disable_hash_checks = Some(true);
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");

    assert!(
        wait_until(Duration::from_secs(30), || {
            tracker.peer_count(&info_hash) >= 2
        }),
        "the mismatched peer never announced"
    );

    let final_path = final_piece_path(&cache_dir, &info_hash_hex, 0);
    let bad = engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32);
    assert!(
        bad.is_err(),
        "the mismatched piece was served as complete: {bad:?}"
    );
    assert!(
        bad_peer.pieces_served() > 0,
        "the mismatched peer never sent its bytes, so rejection was not exercised"
    );
    // Only the correct source remains, so the re-fetch cannot race the bad
    // peer's bytes.
    drop(bad_peer);

    // A correct seeder joins; the downgraded key must let the engine verify and
    // re-fetch the real piece.
    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join("tc-config-08-digest"), &content).expect("seed file");
    let mut seeder = torrentfs::Session::new(&quiet_config()).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "the correct seeder never verified its file"
    );

    let deadline = Instant::now() + Duration::from_secs(60);
    let good = loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => panic!("the correct piece was never fetched: {e:?}"),
        }
    };
    assert_eq!(
        good, content,
        "the completed read must carry the seeded bytes"
    );
    assert_eq!(
        std::fs::read(&final_path).expect("published piece"),
        content,
        "the published piece is not the verified torrent content"
    );
    drop(seeder);
    engine.shutdown();
}
