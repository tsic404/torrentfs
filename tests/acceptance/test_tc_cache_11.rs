//! Design acceptance case TC-cache-11: an interrupted, unpublished piece
//! leaves only staging bytes; a remount on the same cache directory must not
//! treat them as cached, and a read re-fetches and publishes the piece
//! (`docs/03-acceptance.md` §C AC-39, contract C-5.5.6).
//!
//! The cache is prepared exactly as a crash leaves it: one published piece
//! and a full-length `.part` staging file for the other, holding bytes that do
//! not match the torrent. A remounted engine must accept only the published
//! piece, then download and publish the staged one on read.

use crate::common::{base, wave_slot};
use crate::wire_peer;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::TorrentInfo;

pub const TC_ID: &str = "TC-cache-11";

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.tracker.min_announce_interval = Some(5);
    config.tracker.announce_to_all_tiers = Some(true);
    config.tracker.announce_to_all_trackers = Some(true);
    config.performance.aio_threads = Some(2);
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.timeouts.read_timeout_secs = Some(20);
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

fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind probe port")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn piece_path(piece_dir: &PathBuf, hash: &str, index: usize) -> PathBuf {
    piece_dir.join(format!("{hash}:piece:{index}"))
}

#[test]
fn tc_cache_11_staged_piece_is_not_reused_after_remount() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let (torrent_data, content) =
        base::build_multipiece_torrent_pieces(&tracker.announce_url(), "tc-cache-11-remount", 2);
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;

    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join("tc-cache-11-remount"), &content).expect("seed file");
    let mut config = quiet_config();
    let mut seeder = torrentfs::Session::new(&config).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || {
            seed_handle.have_piece(0) && seed_handle.have_piece(1)
        }),
        "the seeder never verified its pieces"
    );

    // The cache a crash leaves: piece 0 published, piece 1 only staged at full
    // length with bytes that are not the torrent's.
    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    let piece_dir = cache_dir.join(&info_hash_hex);
    std::fs::create_dir_all(&piece_dir).expect("create piece dir");
    std::fs::write(
        piece_path(&piece_dir, &info_hash_hex, 0),
        &content[..piece_len],
    )
    .expect("write published piece");
    let mut staged = content[piece_len..].to_vec();
    for byte in staged.iter_mut().take(4096) {
        *byte ^= 0x5A;
    }
    std::fs::write(
        piece_path(&piece_dir, &info_hash_hex, 1).with_extension("part"),
        &staged,
    )
    .expect("write staged piece");

    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{listen_port}"));
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("remounted engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");

    // The published piece is served from the cache on the remounted engine.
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
            Err(e) => panic!("the published piece did not survive the remount: {e:?}"),
        }
    }

    // The remount's bitfield declares only the published piece.
    let declared = wire_peer::declared(
        listen_port,
        info_hash,
        content.len(),
        piece_len,
        Instant::now() + Duration::from_secs(15),
    )
    .expect("peer could not read the remounted bitfield");
    assert!(
        declared.contains(&0),
        "the published piece must survive the remount: {declared:?}"
    );
    assert!(
        !declared.contains(&1),
        "the staged piece must not be treated as cached: {declared:?}"
    );

    // A read triggers re-fetch; the staged bytes must not be served.
    let deadline = Instant::now() + Duration::from_secs(90);
    let recovered = loop {
        match engine.read_file_range(Arc::clone(&info), 0, piece_len as u64, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(300));
            }
            Err(e) => panic!("the staged piece was never re-fetched: {e:?}"),
        }
    };
    assert_eq!(
        recovered,
        &content[piece_len..],
        "the staged bytes were reused instead of re-downloaded"
    );
    assert!(
        piece_path(&piece_dir, &info_hash_hex, 1).exists(),
        "the re-fetched piece was not published"
    );
    assert!(
        !piece_path(&piece_dir, &info_hash_hex, 1)
            .with_extension("part")
            .exists(),
        "the staging file outlived the published piece"
    );

    engine.shutdown();
}
