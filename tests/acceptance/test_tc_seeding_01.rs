//! Design acceptance case TC-seeding-01: a peer downloads correct bytes from
//! a seeding instance (`docs/03-acceptance.md` §F AC-50).
//!
//! Absorbed `tests/peer_download_test.rs::test_peer_discovery_via_tracker`
//! (the old copy is deleted): the downloader discovers the seeder via the
//! local tracker and reads the exact seeded content — i.e. the seeding
//! instance uploaded the correct bytes to the swarm.

use crate::common::{
    build_multipiece_torrent_pieces, local_test_config, unique_torrent, wave_slot, TestHarness,
};
use crate::wire_peer;
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub const TC_ID: &str = "TC-seeding-01";

#[test]
fn tc_seeding_01_peer_downloads_correct_bytes_from_seeder() {
    let _slot = wave_slot();
    let harness = TestHarness::new();

    let info_hash = hex::encode(harness.info.info_hash().expect("Failed to get info hash"));
    println!("Info hash: {}", info_hash);

    // Downloader session discovers the seeder via the shared tracker.
    let config = local_test_config();
    let mut dl_session =
        torrentfs::download::Session::new(&config).expect("Failed to create downloader session");

    let cache_dir = tempfile::TempDir::new().expect("Failed to create cache dir");

    let torrent_data = harness.torrent_data.clone();
    let dl_info = torrentfs::TorrentInfo::from_bytes(torrent_data)
        .expect("Failed to parse torrent for downloader");

    let handle = dl_session
        .add_torrent(&dl_info, cache_dir.path())
        .expect("Failed to add torrent to downloader session");

    // Brief settle — give the tracker's peer list time to include
    // the seeder on slow CI hardware.
    thread::sleep(Duration::from_secs(2));

    // ── Wait for the downloader to discover the seeder ─────────────────
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(60);
    let mut peers_found = false;

    loop {
        match handle.status() {
            Ok(status) => {
                if status.num_peers > 0 || status.num_seeds > 0 {
                    println!(
                        "Downloader: found {} peers, {} seeds!",
                        status.num_peers, status.num_seeds
                    );
                    peers_found = true;
                    break;
                }
                // Also check if already finished/seeding (file was cached somehow)
                if matches!(
                    status.state,
                    torrentfs::download::TorrentState::Finished
                        | torrentfs::download::TorrentState::Seeding
                ) {
                    println!("Downloader: torrent completed (may have found data locally)");
                    peers_found = true;
                    break;
                }
            }
            Err(e) => {
                panic!("Downloader: status error: {:?}", e);
            }
        }

        if start.elapsed() > timeout {
            break;
        }

        thread::sleep(Duration::from_millis(500));
    }

    let final_announce_count = harness.tracker.announce_count();
    assert!(
        peers_found,
        "Downloader did not find any peers within {} seconds. Tracker announces: {}",
        timeout.as_secs(),
        final_announce_count
    );

    // The downloader must also be able to read the full seeded content — this
    // is the observable "another peer obtains the correct bytes" criterion.
    let download_dir = tempfile::TempDir::new().expect("temp dir");
    let content: Vec<u8> = {
        // Wait for the download to complete.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            match handle.status() {
                Ok(status) => {
                    if matches!(
                        status.state,
                        torrentfs::download::TorrentState::Finished
                            | torrentfs::download::TorrentState::Seeding
                    ) {
                        break;
                    }
                }
                Err(_) => break,
            }
            if std::time::Instant::now() > deadline {
                panic!("downloader did not complete the transfer in time");
            }
            thread::sleep(Duration::from_millis(500));
        }
        let path = cache_dir.path().join("final_verification.txt");
        let content = std::fs::read(&path)
            .unwrap_or_else(|_| panic!("downloaded file missing at {:?}", path));
        assert_eq!(
            content, harness.file_content,
            "downloaded bytes must equal the seeded content"
        );
        content
    };
    assert_eq!(content.len(), 16384);
    let _ = download_dir;

    println!("\n=== Peer upload/download verified: exact bytes ===");
}

/// The criterion in the shape QA exercises: a foreign peer connects to the
/// daemon's session from the same host address the session already holds a
/// connection to, and pulls every piece the daemon caches.
///
/// Uses the shipped defaults rather than `local_test_config()`: the test-only
/// `allow_multiple_connections_per_ip` shortcut masks the peer-admission path
/// this case is about.
#[test]
fn tc_seeding_01_external_peer_pulls_cached_pieces() {
    let _slot = wave_slot();
    let harness = TestHarness::with_torrent(unique_torrent("seeding-01-external-peer.txt"));

    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{}", listen_port));

    let cache_dir = tempfile::TempDir::new().expect("Failed to create cache dir");
    let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
        .expect("Failed to create DownloadEngine");

    let info = Arc::new(
        torrentfs::TorrentInfo::from_bytes(harness.torrent_data.clone())
            .expect("Failed to parse torrent"),
    );
    let info_hash = info.info_hash().expect("Failed to get info hash");
    let status_key = hex::encode(info_hash);
    let full_len = harness.file_content.len() as u32;

    // Reading the whole file is what fills the daemon's cache and opens its
    // outgoing connection to the seeder — both on 127.0.0.1.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match engine.read_file_range(info.clone(), 0, 0, full_len) {
            Ok(data) => {
                assert_eq!(
                    data, harness.file_content,
                    "daemon read must match the seed"
                );
                break;
            }
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "daemon could not read the seeded file: {:?}",
                    e
                );
                thread::sleep(Duration::from_millis(500));
            }
        }
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let peers = engine
            .try_torrent_status(&status_key)
            .map(|status| status.num_peers)
            .unwrap_or(0);
        if peers > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "daemon session never connected to the seeder; the external peer's \
             same-address precondition would not be exercised"
        );
        thread::sleep(Duration::from_millis(200));
    }

    let uploaded_before = engine.snapshot_stats().total_uploaded;
    let pulled = wire_peer::pull_all(
        listen_port,
        info_hash,
        harness.file_content.len(),
        info.piece_length() as usize,
        Instant::now() + Duration::from_secs(30),
    )
    .unwrap_or_else(|e| panic!("external peer could not pull from the daemon: {}", e));

    assert_eq!(
        pulled, harness.file_content,
        "external peer must obtain the exact bytes the daemon cached"
    );

    // The upload side is part of the criterion: the session counter has to
    // move once the peer has taken the piece.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let uploaded = engine.snapshot_stats().total_uploaded;
        if uploaded > uploaded_before {
            println!(
                "upload counter grew {} -> {} after serving {} bytes",
                uploaded_before,
                uploaded,
                pulled.len()
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "session upload counter stayed at {} after serving {} bytes",
            uploaded_before,
            pulled.len()
        );
        thread::sleep(Duration::from_millis(200));
    }

    engine.shutdown();
}

/// AC-50 across a session boundary: the piece cache outlives the session, so a
/// daemon that starts with a warm cache and no read must still serve those
/// pieces. The regression this pins: the custom `disk_io` answered
/// `check_files` with an empty status, leaving the new session's bitfield
/// empty — every peer was unchoked with nothing to request.
#[test]
fn tc_seeding_01_cached_pieces_are_advertised_after_restart() {
    let _slot = wave_slot();
    let harness = TestHarness::with_torrent(unique_torrent("seeding-01-restart.txt"));

    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{}", listen_port));

    let cache_dir = tempfile::TempDir::new().expect("Failed to create cache dir");
    let info = Arc::new(
        torrentfs::TorrentInfo::from_bytes(harness.torrent_data.clone())
            .expect("Failed to parse torrent"),
    );
    let info_hash = info.info_hash().expect("Failed to get info hash");
    let status_key = hex::encode(info_hash);
    let full_len = harness.file_content.len() as u32;

    // First session: one full read fills the piece cache on disk.
    {
        let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
            .expect("Failed to create DownloadEngine");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match engine.read_file_range(info.clone(), 0, 0, full_len) {
                Ok(data) => {
                    assert_eq!(
                        data, harness.file_content,
                        "first session read must match the seed"
                    );
                    break;
                }
                Err(e) => {
                    assert!(
                        Instant::now() < deadline,
                        "first session could not read the seeded file: {:?}",
                        e
                    );
                    thread::sleep(Duration::from_millis(500));
                }
            }
        }
        engine.shutdown();
    }

    // Second session: no read, so every piece has to come from the cache.
    let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
        .expect("Failed to reopen the engine on the same cache");
    engine
        .ensure_handle(info.clone())
        .expect("Failed to register the torrent in the new session");

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let done = engine
            .try_torrent_status(&status_key)
            .map(|status| status.total_done)
            .unwrap_or(0);
        if done == u64::from(full_len) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the new session never learned the cached pieces (total_done {})",
            done
        );
        thread::sleep(Duration::from_millis(200));
    }

    let uploaded_before = engine.snapshot_stats().total_uploaded;
    let pulled = wire_peer::pull_all(
        listen_port,
        info_hash,
        harness.file_content.len(),
        info.piece_length() as usize,
        Instant::now() + Duration::from_secs(30),
    )
    .unwrap_or_else(|e| panic!("external peer could not pull the cached pieces: {}", e));
    assert_eq!(
        pulled, harness.file_content,
        "external peer must obtain the bytes the previous session cached"
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let uploaded = engine.snapshot_stats().total_uploaded;
        if uploaded > uploaded_before {
            println!(
                "upload counter grew {} -> {} after serving cached pieces",
                uploaded_before, uploaded
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "session upload counter stayed at {} after serving cached pieces",
            uploaded_before
        );
        thread::sleep(Duration::from_millis(200));
    }

    engine.shutdown();
}

/// AC-50 with an explicit `disable_hash_checks = true`: the key is downgraded
/// to `false`, so the restart runs the full check, which must still broadcast
/// only the piece that is actually on disk — one piece here, so the peer must
/// be told about that piece and nothing else.
#[test]
fn tc_seeding_01_partial_cache_is_not_broadcast_when_true_is_downgraded() {
    let _slot = wave_slot();
    let harness = TestHarness::with_torrent(|announce_url| {
        build_multipiece_torrent_pieces(announce_url, "seeding-01-disabled.txt", 16)
    });

    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.misc.disable_hash_checks = Some(true);
    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{}", listen_port));

    let cache_dir = tempfile::TempDir::new().expect("Failed to create cache dir");
    let info = Arc::new(
        torrentfs::TorrentInfo::from_bytes(harness.torrent_data.clone())
            .expect("Failed to parse torrent"),
    );
    let info_hash = info.info_hash().expect("Failed to get info hash");
    let status_key = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;
    let full_len = harness.file_content.len();
    let num_pieces = full_len.div_ceil(piece_len);
    assert!(num_pieces >= 16, "fixture exposes {} pieces", num_pieces);

    // First session fills the cache with every piece.  A read that outlives
    // its piece-wait window returns the completed prefix, so consume the file
    // the way a client does: resume at the new offset until it is all read.
    {
        let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
            .expect("Failed to create DownloadEngine");
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut content = vec![0u8; full_len];
        let mut read = 0usize;
        while read < full_len {
            let want = (full_len - read) as u32;
            match engine.read_file_range(info.clone(), 0, read as u64, want) {
                Ok(data) if !data.is_empty() => {
                    assert!(
                        read + data.len() <= full_len,
                        "read past the end: {} + {} > {}",
                        read,
                        data.len(),
                        full_len
                    );
                    content[read..read + data.len()].copy_from_slice(&data);
                    read += data.len();
                }
                Ok(_) => {
                    assert!(
                        Instant::now() < deadline,
                        "first session stalled after {} of {} bytes",
                        read,
                        full_len
                    );
                    thread::sleep(Duration::from_millis(200));
                }
                Err(e) => {
                    assert!(
                        Instant::now() < deadline,
                        "first session could not read the seeded file: {:?}",
                        e
                    );
                    thread::sleep(Duration::from_millis(500));
                }
            }
        }
        assert_eq!(
            content, harness.file_content,
            "first session read must match the seed"
        );
        engine.shutdown();
    }

    // Keep one piece on disk and drop the rest, which is what an eviction
    // leaves behind.
    let keep = num_pieces / 3;
    let pieces_dir = cache_dir.path().join("pieces").join(&status_key);
    let prefix = format!("{}:piece:", status_key);
    let mut kept = 0usize;
    for entry in std::fs::read_dir(&pieces_dir).expect("pieces dir must exist") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(index) = name
            .strip_prefix(&prefix)
            .and_then(|suffix| suffix.parse::<usize>().ok())
        else {
            continue;
        };
        if index == keep {
            kept += 1;
        } else {
            std::fs::remove_file(entry.path()).expect("evict piece");
        }
    }
    assert_eq!(
        kept, 1,
        "the cache must hold exactly one piece, saw {}",
        kept
    );

    // Second session: no read, so the peer's bitfield comes from the declared
    // cached set alone.
    let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
        .expect("Failed to reopen the engine on the same cache");
    engine
        .ensure_handle(info.clone())
        .expect("Failed to register the torrent in the new session");

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let done = engine
            .try_torrent_status(&status_key)
            .map(|status| status.total_done)
            .unwrap_or(0);
        assert!(
            done <= piece_len as u64,
            "only the cached piece may be declared, total_done={} (one piece = {})",
            done,
            piece_len
        );
        if done == piece_len as u64 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the cached piece was never declared (total_done {})",
            done
        );
        thread::sleep(Duration::from_millis(200));
    }

    let (declared, data) = wire_peer::pull_declared(
        listen_port,
        info_hash,
        full_len,
        piece_len,
        Instant::now() + Duration::from_secs(30),
    )
    .unwrap_or_else(|e| panic!("external peer could not read the declared pieces: {}", e));

    assert_eq!(
        declared,
        vec![keep],
        "the peer must be told about the cached piece only"
    );
    assert_eq!(
        &data[keep * piece_len..(keep + 1) * piece_len],
        &harness.file_content[keep * piece_len..(keep + 1) * piece_len],
        "the cached piece must be served with its exact bytes"
    );

    engine.shutdown();
}

/// Reserve a loopback port by binding and immediately releasing it. The daemon
/// session needs a known port: unlike the downloader-side tests it must be
/// reachable at a fixed address.
fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("Failed to bind a probe port")
        .local_addr()
        .expect("Failed to read the probe port")
        .port()
}
