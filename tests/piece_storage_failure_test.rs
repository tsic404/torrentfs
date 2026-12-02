//! Storage failures that happen before a piece's first block reaches the
//! staging file — the per-torrent directory cannot be created, or the staging
//! descriptor cannot be opened — must be recorded like a failed publication:
//! the read answers the piece error that becomes `EIO` at once instead of
//! waiting out its window, and a later read on the same mount retries and
//! recovers (`docs/02-contracts.md` C-5.5.3, C-5.5.5, C-5.5.7).
//!
//! Each case makes the directory uncreatable or the staging path unopenable
//! with a regular file in its place, reads once, restores the directory, and
//! reads again to prove the same mount gives up the retry that heals it.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{acquire_session_lock, create_single_piece_torrent, local_test_config, MiniTracker};
use torrentfs::download::DownloadEngine;
use torrentfs::{Session, TorrentError, TorrentInfo};

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = local_test_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config
}

fn piece_path(cache_dir: &Path, hash: &str, index: usize) -> PathBuf {
    cache_dir.join(hash).join(format!("{hash}:piece:{index}"))
}

#[derive(Clone, Copy)]
enum Blocked {
    /// A regular file where the pieces root must be: `mkdir` of the
    /// per-torrent directory fails with `ENOTDIR`.
    PiecesRoot,
    /// A regular file where the per-torrent directory must be: `mkdir` sees
    /// `EEXIST` and the staging `open` fails with `ENOTDIR`.
    TorrentDir,
}

fn run_blocked_storage(kind: Blocked, name: &str) {
    let _guard = acquire_session_lock();
    let tracker = MiniTracker::start();
    let (torrent_data, content) = create_single_piece_torrent(&tracker.announce_url(), name);
    let info = Arc::new(TorrentInfo::from_bytes(torrent_data).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;

    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(seed_dir.path().join(name), &content).expect("seed file");
    let mut seeder = Session::new(&quiet_config()).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "the seeder never verified its file"
    );

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    let piece_dir = cache_dir.join(&info_hash_hex);
    let final_path = piece_path(&cache_dir, &info_hash_hex, 0);
    let engine = DownloadEngine::new(cache_root.path(), &quiet_config()).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");

    // Break the write path before the first block can arrive. No peer is
    // connected yet: the read below is what starts the download.
    match kind {
        Blocked::PiecesRoot => {
            std::fs::remove_dir_all(&cache_dir).expect("remove pieces root");
            std::fs::write(&cache_dir, b"not a directory").expect("block pieces root");
        }
        Blocked::TorrentDir => {
            std::fs::remove_dir_all(&piece_dir).expect("remove torrent dir");
            std::fs::write(&piece_dir, b"not a directory").expect("block torrent dir");
        }
    }

    // A failed storage write must answer with the piece error, not with a
    // discovery timeout, or the wait window elapses before any retry.
    let failure_deadline = Instant::now() + Duration::from_secs(120);
    let err = loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(_) => panic!("a piece behind a failed storage path was served"),
            Err(e @ TorrentError::PieceNotReady(_)) => break e,
            Err(_) if Instant::now() < failure_deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => panic!("expected the piece error (EIO), got {e:?}"),
        }
    };
    assert!(
        format!("{err:?}").contains("failed to publish"),
        "unexpected piece error: {err:?}"
    );
    assert!(
        !final_path.exists(),
        "a failed storage write left the final piece file behind"
    );

    // Restore the path and retry on the same engine: the failure record must
    // not outlive a successful publish.
    match kind {
        Blocked::PiecesRoot => {
            std::fs::remove_file(&cache_dir).expect("unblock pieces root");
        }
        Blocked::TorrentDir => {
            std::fs::remove_file(&piece_dir).expect("unblock torrent dir");
        }
    }
    std::fs::create_dir_all(&piece_dir).expect("restore torrent dir");

    let recovery_deadline = Instant::now() + Duration::from_secs(90);
    let recovered = loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(_) if Instant::now() < recovery_deadline => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => panic!("the same-mount retry never recovered: {e:?}"),
        }
    };
    assert_eq!(
        recovered, content,
        "the recovered read must carry the seeded bytes"
    );
    assert!(
        final_path.exists(),
        "the piece was not published after the storage path was restored"
    );
    assert!(
        !libtorrent_sys::fault::piece_publish_failed(&info_hash_hex, 0),
        "a successful publish must clear the failure record"
    );
    engine.shutdown();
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

#[test]
fn uncreatable_pieces_root_answers_the_piece_error() {
    run_blocked_storage(Blocked::PiecesRoot, "storage-failure-pieces-root");
}

#[test]
fn unopenable_staging_path_answers_the_piece_error() {
    run_blocked_storage(Blocked::TorrentDir, "storage-failure-torrent-dir");
}
