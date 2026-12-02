//! Design acceptance case TC-cache-06: with the key unset, explicitly
//! `false` and explicitly `true`, a piece whose publication is blocked must
//! not be declared complete, and it completes only after the block is removed
//! (`docs/03-acceptance.md` §C AC-35, contracts C-5.5.1, C-5.5.2).
//!
//! The block is the product's own per-torrent piece lock: while it is held the
//! last block's write completion cannot publish the piece, so no completion
//! can be reported. An explicit `true` is downgraded to `false`, which this
//! case exercises side by side with the other two inputs.

use crate::common::{base, local_test_config, wave_slot};
use std::ffi::CString;
use std::path::Path;
use std::time::{Duration, Instant};

use torrentfs::{Session, TorrentInfo};

pub const TC_ID: &str = "TC-cache-06";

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

/// The product's per-torrent piece lock, released on drop so a failed
/// assertion cannot leave the storage threads blocked during teardown.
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

fn has_staging_file(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".part"))
        })
        .unwrap_or(false)
}

/// Run one configuration input: block the piece's publication, observe the
/// completion report, release, and read the published bytes back.
fn run_blocked_publish(disable: Option<bool>) {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let label = match disable {
        None => "unset",
        Some(false) => "false",
        Some(true) => "true (downgraded)",
    };

    let tracker = base::MiniTracker::start();
    let (torrent_data, content) = base::create_single_piece_torrent(
        &tracker.announce_url(),
        "tc-cache-06-blocked-publication",
    );
    let info = TorrentInfo::from_bytes(torrent_data).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);

    let seed_dir = tempfile::TempDir::new().expect("seed dir");
    std::fs::write(
        seed_dir.path().join("tc-cache-06-blocked-publication"),
        &content,
    )
    .expect("seed file");
    let mut seeder = Session::new(&quiet_config()).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_dir.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || seed_handle.have_piece(0)),
        "{label}: the seeder never verified its file"
    );

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let piece_dir = cache_dir.join(&info_hash_hex);
    let final_path = piece_dir.join(format!("{info_hash_hex}:piece:0"));

    let mut config = quiet_config();
    config.misc.disable_hash_checks = disable;
    let lock = PieceLock::new(&info_hash_hex);
    let mut downloader =
        Session::new_with_custom_storage(&config, &cache_dir).expect("downloader session");
    let handle = downloader
        .add_torrent(&info, &cache_dir)
        .expect("downloader add torrent");

    // The block lands after the staging file was created but before the piece
    // can be published.
    assert!(
        wait_until(Duration::from_secs(30), || has_staging_file(&piece_dir)),
        "{label}: the first block was never staged"
    );
    assert!(
        !handle.have_piece(0),
        "{label}: a piece was declared complete while its publication was blocked"
    );
    assert!(
        !final_path.exists(),
        "{label}: the final piece file exists before publication"
    );

    drop(lock);
    assert!(
        wait_until(Duration::from_secs(60), || handle.have_piece(0)),
        "{label}: the piece never completed after the publication block was removed"
    );
    let published = std::fs::read(&final_path).expect("published piece");
    assert_eq!(
        published, content,
        "{label}: the announced piece does not carry the seeded bytes"
    );
    assert!(
        !has_staging_file(&piece_dir),
        "{label}: a staging file outlived the published piece"
    );
}

#[test]
fn tc_cache_06_unset_key_blocks_completion_until_publication() {
    run_blocked_publish(None);
}

#[test]
fn tc_cache_06_explicit_false_blocks_completion_until_publication() {
    run_blocked_publish(Some(false));
}

#[test]
fn tc_cache_06_explicit_true_is_downgraded_and_blocks_until_publication() {
    run_blocked_publish(Some(true));
}
