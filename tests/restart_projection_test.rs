//! Controlled-boundary integration check: re-opening a persisted database
//! restores the metadata tree and the torrent projection.
//!
//! The database is file-backed and explicitly closed before the second open,
//! so a fixture that passed the same live connection through would not satisfy
//! the assertion. This constructs a real `FsService` (and therefore a real
//! libtorrent session through `DownloadService`), so it is an integration
//! carrier, not a unit test and not part of the unit-coverage denominator.

use torrentfs::fuse::fs_service::FsService;
use torrentfs::fuse::inodes::METADATA_INO;
use torrentfs::{Database, FileEntry, TorrentfsConfig};

#[test]
fn reopened_database__restores_the_metadata_projection() {
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("torrentfs.db");

    {
        let mut db = Database::open(&db_path).expect("open file-backed database");
        db.ensure_metadata_directories("deep").unwrap();
        let files = vec![FileEntry {
            path: "seed/a.bin".to_string(),
            size: 3,
        }];
        db.insert_torrent_with_files(
            "deep",
            "seed",
            "seed.torrent",
            3,
            "hash-restore-projection",
            1,
            &files,
        )
        .unwrap();
    }

    let db = Database::open(&db_path).expect("reopen the persisted database");
    let mut service = FsService::new_with_db_and_cache(
        db,
        dir.path().join("cache"),
        &TorrentfsConfig::default_config(),
    );

    let deep = service
        .lookup(METADATA_INO, "deep")
        .expect("lookup deep")
        .expect("the metadata directory must be restored");
    let names: Vec<String> = service
        .readdir(deep.ino, 0)
        .expect("readdir deep")
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert!(
        names.iter().any(|name| name == "seed.torrent"),
        "the persisted torrent must be restored under its source path: {names:?}"
    );
}
