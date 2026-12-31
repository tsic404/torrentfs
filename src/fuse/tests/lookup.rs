use super::{DataInode, DataResolver, FileKind, PendingIndexCache};

/// A fresh pending index cache for a test that exercises resolution only.
fn index_cache() -> Arc<Mutex<PendingIndexCache>> {
    Arc::new(Mutex::new(PendingIndexCache::new()))
}

/// `readdir_data` result without the state it carries — tests that only
/// assert entries use this.
fn list(
    inode_mgr: &mut InodeManager,
    db: &DbHandle,
    processing_torrents: &Arc<Mutex<HashMap<(String, String), ()>>>,
    pending_index: &Arc<Mutex<PendingIndexCache>>,
    ino: u64,
) -> Vec<(u64, i64, FileKind, String)> {
    DataResolver::readdir_data(inode_mgr, db, processing_torrents, pending_index, ino)
        .expect("readdir_data")
        .entries
}
use crate::db::{Database, InsertTorrentResult};
use crate::services::db::DbHandle;
use crate::fuse::inodes::{InodeManager, DATA_INO};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `current_state` must take both halves of the state under one hold: the
/// pending lock inside the database lock. Read separately, a write that does
/// not touch the in-flight set (a rename or removal) can land between them,
/// and the stale pre-write version then compares equal to a cached key —
/// serving one page from before the write. The listing build nests the same
/// way, so no reverse-order path is introduced.
#[test]
fn current_state_holds_the_database_lock_while_reading_the_pending_set() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let pending: Arc<Mutex<HashMap<(String, String), ()>>> =
        Arc::new(Mutex::new(HashMap::new()));
    // Hold the second half open, then start the state read.
    let pending_guard = pending.lock().unwrap();
    let reader = {
        let db = db.clone();
        let pending = pending.clone();
        std::thread::spawn(move || DataResolver::current_state(&db, &pending))
    };

    // While the state read waits for the pending lock it must already hold
    // the database lock, so no write can slip between the two halves.
    let mut held = false;
    for _ in 0..500 {
        if db.try_lock().is_err() {
            held = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(pending_guard);
    let state = reader.join().expect("state reader");

    assert!(
        held,
        "state read must hold the database lock while it reads the pending set"
    );
    assert_eq!(state, (0, 0), "empty database, no in-flight add");

    // The same value is what a listing built at this instant carries.
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    let listing = DataResolver::readdir_data(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
    )
    .expect("data/ listing");
    assert_eq!(listing.state, state);
}

/// The state returned with a listing is the state the entries were built
/// from: a listing can only carry a provisional entry if its state also
/// carries the in-flight add that produced it, and any database write moves
/// the state. That is what makes a cached listing and its key impossible to
/// disagree, so a stale listing can never be served.
#[test]
fn readdir_state_describes_the_listing_it_was_read_with() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    let pending = Arc::new(Mutex::new(HashMap::new()));

    let listing = DataResolver::readdir_data(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
    )
    .expect("data/ listing");
    assert_eq!(
        listing.state.1, 0,
        "no in-flight add ⇒ no pending signature"
    );
    assert!(!listing
        .entries
        .iter()
        .any(|(_, _, _, name)| name == "ghost.torrent"));

    let version = listing.state.0;
    db.lock()
        .unwrap()
        .insert_torrent("", "test", "persisted.torrent", 4096, "hash-state", 1)
        .unwrap();
    let listing = DataResolver::readdir_data(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
    )
    .expect("data/ listing");
    assert!(
        listing.state.0 > version,
        "a database write must move the listing state"
    );
    assert!(listing
        .entries
        .iter()
        .any(|(_, _, _, name)| name == "persisted.torrent"));

    pending
        .lock()
        .unwrap()
        .insert((String::new(), "ghost.torrent".to_string()), ());
    let listing = DataResolver::readdir_data(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
    )
    .expect("data/ listing");
    assert!(listing
        .entries
        .iter()
        .any(|(_, _, _, name)| name == "ghost.torrent"));
    assert_ne!(
        listing.state.1, 0,
        "a listing carrying a provisional entry must carry the add in its state"
    );
}

/// Empty processing_torrents map for tests that don't exercise the
/// pending-add fallback.
fn empty_pending() -> Arc<Mutex<HashMap<(String, String), ()>>> {
    Arc::new(Mutex::new(HashMap::new()))
}

/// Build a DB with a single torrent at the given source_path.
fn db_with_torrent(source_path: &str) -> DbHandle {
    let mut db = Database::open_in_memory().unwrap();
    let result = db
        .insert_torrent(
            source_path,
            "test-torrent",
            "test.torrent",
            1024,
            "abc123",
            1,
        )
        .unwrap();
    assert!(matches!(result, InsertTorrentResult::Inserted(_)));
    let db: DbHandle = Arc::new(Mutex::new(db));
    db
}

/// Find the `..` entry's ino from a readdir result.
fn dotdot_ino(entries: &[(u64, i64, FileKind, String)]) -> u64 {
    entries
        .iter()
        .find(|(_, _, _, name)| name == "..")
        .map(|(ino, _, _, _)| *ino)
        .expect("`..` entry not found")
}

/// TorrentRoot `..` must point to the parent source-path
/// directory inode, not an arbitrary sibling torrent root.
///
/// source_path = "a/b" → `..` should be `make_source_path_dir_ino("a")`,
/// matching the `..` returned by readdir on `SourcePathDir { path: "a" }`.
#[test]
fn torrent_root_dotdot_points_to_parent_source_path_dir() {
    let db = db_with_torrent("a/b");

    let torrent_ino = InodeManager::make_torrent_root_ino(1);

    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    inode_mgr.data_inodes.insert(
        torrent_ino,
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: "a/b".to_string(),
            name: "test-torrent".to_string(),
            filename: "test.torrent".to_string(),
        },
    );

    let entries = list(
        &mut inode_mgr,
        &db,
        &empty_pending(),
        &index_cache(),
        torrent_ino,
    );

    let dotdot = dotdot_ino(&entries);
    let expected = InodeManager::make_source_path_dir_ino("a");

    assert_eq!(
        dotdot, expected,
        "TorrentRoot `..` should point to parent source-path dir inode"
    );

    // Cross-check: readdir on the parent SourcePathDir { path: "a" }
    // must yield the same inode for its `.` entry, proving the tree
    // is consistent in both directions.
    let parent_ino = InodeManager::make_source_path_dir_ino("a");
    let mut inode_mgr2 = InodeManager::new(Duration::from_secs(0));
    inode_mgr2.data_inodes.insert(
        parent_ino,
        DataInode::SourcePathDir {
            path: "a".to_string(),
        },
    );
    let parent_entries = list(
        &mut inode_mgr2,
        &db,
        &empty_pending(),
        &index_cache(),
        parent_ino,
    );
    let dot = parent_entries
        .iter()
        .find(|(_, _, _, name)| name == ".")
        .map(|(ino, _, _, _)| *ino)
        .expect("`.` entry not found");

    assert_eq!(dot, parent_ino, "SourcePathDir `.` is its own inode");
}

/// when source_path is a single path segment (e.g. "a"),
/// `..` should point to DATA_INO (the data/ root), not skip to a
/// sibling torrent.
#[test]
fn torrent_root_dotdot_single_segment_points_to_data_ino() {
    let db = db_with_torrent("a");

    let torrent_ino = InodeManager::make_torrent_root_ino(1);
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    inode_mgr.data_inodes.insert(
        torrent_ino,
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: "a".to_string(),
            name: "test-torrent".to_string(),
            filename: "test.torrent".to_string(),
        },
    );

    let entries = list(
        &mut inode_mgr,
        &db,
        &empty_pending(),
        &index_cache(),
        torrent_ino,
    );

    assert_eq!(
        dotdot_ino(&entries),
        DATA_INO,
        "single-segment source_path `..` should be DATA_INO"
    );
}

/// empty source_path (torrent at data/ root) → `..` is DATA_INO.
#[test]
fn torrent_root_dotdot_empty_source_path_points_to_data_ino() {
    let db = db_with_torrent("");

    let torrent_ino = InodeManager::make_torrent_root_ino(1);
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    inode_mgr.data_inodes.insert(
        torrent_ino,
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: String::new(),
            name: "test-torrent".to_string(),
            filename: "test.torrent".to_string(),
        },
    );

    let entries = list(
        &mut inode_mgr,
        &db,
        &empty_pending(),
        &index_cache(),
        torrent_ino,
    );

    assert_eq!(
        dotdot_ino(&entries),
        DATA_INO,
        "empty source_path `..` should be DATA_INO"
    );
}

/// multiple torrents sharing a parent source_path — `..`
/// from any of their roots must resolve to the same parent dir
/// inode (the source-path dir), not to torrents[0]'s root.
#[test]
fn torrent_root_dotdot_shared_parent_is_stable_across_torrents() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_torrent("a/b", "t1", "t1.torrent", 1024, "h1", 1)
        .unwrap();
    db.insert_torrent("a/b", "t2", "t2.torrent", 2048, "h2", 1)
        .unwrap();
    let db: DbHandle = Arc::new(Mutex::new(db));

    let expected_parent = InodeManager::make_source_path_dir_ino("a");

    for (tid, name) in [(1, "t1"), (2, "t2")] {
        let torrent_ino = InodeManager::make_torrent_root_ino(tid);
        let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
        inode_mgr.data_inodes.insert(
            torrent_ino,
            DataInode::TorrentRoot {
                torrent_id: tid,
                source_path: "a/b".to_string(),
                name: name.to_string(),
                filename: format!("{}.torrent", name),
            },
        );

        let entries = list(
            &mut inode_mgr,
            &db,
            &empty_pending(),
            &index_cache(),
            torrent_ino,
        );

        assert_eq!(
            dotdot_ino(&entries),
            expected_parent,
            "torrent {} `..` should point to parent source-path dir, not a sibling",
            name
        );
    }
}

// ── pending add_torrent ENOENT window ──────────────────────

/// Minimal single-file bencode so `TorrentInfo::from_bytes` parses.
fn minimal_torrent_bytes() -> Vec<u8> {
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    t.extend_from_slice(b"6:lengthi16e");
    t.extend_from_slice(b"4:name3:foo");
    t.extend_from_slice(b"12:piece lengthi16384e");
    t.extend_from_slice(b"6:pieces20:");
    t.extend_from_slice(&[0u8; 20]);
    t.extend_from_slice(b"ee");
    t
}

/// when a background `add_torrent` is pending (the `.torrent`
/// file was written and `release` spawned the insert), `data/` lookup
/// must NOT return ENOENT.  It should resolve a provisional TorrentRoot
/// from the metadata inode table so the mirror is visible during the
/// ~0.1-0.5s window before the DB row lands.
#[test]
fn lookup_data_root_returns_pending_torrent_instead_of_enoent() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Simulate a `.torrent` file written to metadata/ (root, source_path="")
    // but not yet in the DB — exactly the window between release()
    // spawning add_torrent and the DB insert committing.
    let ino = crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        ino,
        crate::fuse::inodes::InodeData::File {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "pending.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Mark the torrent as pending in processing_torrents.
    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert((String::new(), "pending.torrent".to_string()), ());

    // lookup on data/ for "pending.torrent" must return a TorrentRoot,
    // not None (ENOENT).
    let result = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
        "pending.torrent",
    );
    let (ino, kind, size) = result.expect("pending torrent should resolve, not ENOENT");
    assert_eq!(kind, FileKind::Directory);
    assert_eq!(size, 0);

    // The data_inodes cache should have a TorrentRoot entry.
    let cached = inode_mgr.data_inodes.get(&ino).expect("cached TorrentRoot");
    match cached {
        DataInode::TorrentRoot {
            torrent_id,
            filename,
            name,
            ..
        } => {
            assert_eq!(*torrent_id, 0, "pending torrent uses sentinel id 0");
            assert_eq!(filename, "pending.torrent");
            assert_eq!(name, "foo", "name parsed from torrent metadata");
        }
        other => panic!("expected TorrentRoot, got {:?}", other),
    }
}

/// when no background `add_torrent` is pending, the data/
/// lookup still returns None (ENOENT) for a non-existent torrent —
/// the fallback only applies when `processing_torrents` has the key.
#[test]
fn lookup_data_root_returns_none_when_not_pending() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));
    let pending = empty_pending();

    let result = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
        "nonexistent.torrent",
    );
    assert!(
        result.is_none(),
        "non-pending missing torrent should be ENOENT"
    );
}

/// `readdir` on `data/` must include pending torrents so
/// `ls data/` shows them during the add_torrent window.
#[test]
fn readdir_data_root_includes_pending_torrent() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write a .torrent file to the metadata inode table.
    let ino = crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        ino,
        crate::fuse::inodes::InodeData::File {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "pending.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert((String::new(), "pending.torrent".to_string()), ());

    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), DATA_INO);

    // Find "pending.torrent" in the listing.
    let found = entries
        .iter()
        .any(|(_, _, _, name)| name == "pending.torrent");
    assert!(found, "readdir data/ must include pending torrent");
}

/// two pending torrents with different filenames in
/// the same source_path must get distinct inodes — no collision.
#[test]
fn multiple_pending_torrents_get_distinct_inodes() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write two .torrent files to metadata/ root.
    for fname in ["alpha.torrent", "beta.torrent"] {
        let ino =
            crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        inode_mgr.inodes.insert(
            ino,
            crate::fuse::inodes::InodeData::File {
                parent: crate::fuse::inodes::METADATA_INO,
                name: fname.to_string(),
                data: minimal_torrent_bytes(),
                unlinked: false,
            },
        );
    }

    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert((String::new(), "alpha.torrent".to_string()), ());
    pending
        .lock()
        .unwrap()
        .insert((String::new(), "beta.torrent".to_string()), ());

    // lookup both — must return different inos.
    let (ino_a, _, _) = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
        "alpha.torrent",
    )
    .expect("alpha pending should resolve");
    let (ino_b, _, _) = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
        "beta.torrent",
    )
    .expect("beta pending should resolve");
    assert_ne!(ino_a, ino_b, "pending torrents must have distinct inodes");

    // readdir must show both, with distinct inos.
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), DATA_INO);
    let names: Vec<&str> = entries.iter().map(|(_, _, _, n)| n.as_str()).collect();
    assert!(names.contains(&"alpha.torrent"), "readdir includes alpha");
    assert!(names.contains(&"beta.torrent"), "readdir includes beta");

    // No duplicate inos in the listing.
    let mut inos: Vec<u64> = entries.iter().map(|(i, _, _, _)| *i).collect();
    inos.sort_unstable();
    let before = inos.len();
    inos.dedup();
    assert_eq!(inos.len(), before, "readdir must not have duplicate inodes");
}

/// pending torrents under a SourcePathDir (not the
/// data/ root) must be injected into that directory's readdir listing
/// and resolve via lookup — the same ENOENT fix must work for
/// `data/subdir/pending.torrent`, not just `data/pending.torrent`.
#[test]
fn source_path_dir_readdir_and_lookup_include_pending_torrent() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Create a metadata subdirectory "sub" so source_path = "sub".
    let dir_ino =
        crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        dir_ino,
        crate::fuse::inodes::InodeData::Directory {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "sub".to_string(),
        },
    );

    // Write a .torrent file inside metadata/sub/.
    let file_ino =
        crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        file_ino,
        crate::fuse::inodes::InodeData::File {
            parent: dir_ino,
            name: "pending.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Set up the SourcePathDir in data_inodes so readdir_data can
    // resolve the parent.
    let sp_ino = InodeManager::make_source_path_dir_ino("sub");
    inode_mgr.data_inodes.insert(
        sp_ino,
        DataInode::SourcePathDir {
            path: "sub".to_string(),
        },
    );

    // Mark the torrent as pending.
    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert(("sub".to_string(), "pending.torrent".to_string()), ());

    // lookup on data/sub/ for "pending.torrent" must resolve.
    let result = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        sp_ino,
        "pending.torrent",
    );
    let (lookup_ino, kind, _) = result.expect("SourcePathDir pending should resolve");
    assert_eq!(kind, FileKind::Directory);

    // readdir on the SourcePathDir must include "pending.torrent".
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), sp_ino);
    let found = entries.iter().any(|(_, _, _, n)| n == "pending.torrent");
    assert!(found, "readdir SourcePathDir must include pending torrent");

    // The ino from readdir must match the ino from lookup.
    let readdir_ino = entries
        .iter()
        .find(|(_, _, _, n)| n == "pending.torrent")
        .map(|(i, _, _, _)| *i)
        .expect("pending entry in readdir");
    assert_eq!(
        lookup_ino, readdir_ino,
        "lookup and readdir inos must match"
    );
}

/// stale pending TorrentRoot(id=0) entries are
/// evicted from data_inodes once the DB row lands.  After the DB
/// insert completes, a readdir must not leave the stale pending ino
/// in the cache.
#[test]
fn stale_pending_torrent_evicted_after_db_row_lands() {
    // DB with a torrent that already landed (simulating add_torrent
    // having completed).
    let db = db_with_torrent("");
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write the .torrent file to the metadata inode table.
    let ino = crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        ino,
        crate::fuse::inodes::InodeData::File {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "test.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Simulate a stale pending entry: the processing_torrents map is
    // now empty (add_torrent completed), but a stale TorrentRoot(id=0)
    // is still cached from the previous lookup.
    let pending = empty_pending();
    let stale_ino = InodeManager::make_pending_torrent_ino("", "test.torrent");
    inode_mgr.data_inodes.insert(
        stale_ino,
        DataInode::TorrentRoot {
            torrent_id: 0,
            source_path: String::new(),
            name: "test-torrent".to_string(),
            filename: "test.torrent".to_string(),
        },
    );

    // readdir on data/ — must list the DB torrent and evict the stale
    // pending entry.
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), DATA_INO);
    assert!(
        entries.iter().any(|(_, _, _, n)| n == "test.torrent"),
        "DB torrent must be in listing"
    );

    // The stale pending ino must have been evicted from data_inodes.
    assert!(
        !inode_mgr.data_inodes.contains_key(&stale_ino),
        "stale pending entry must be evicted after DB row lands"
    );
}

// ── pending torrent internal file resolution ─────────────

/// Minimal multi-file bencode with a directory structure:
/// `foo` (root name) containing `dir/sub.txt` and `dir2/readme.txt`
/// and a root-level `top.txt`.
fn multifile_torrent_bytes() -> Vec<u8> {
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    // files list
    t.extend_from_slice(b"5:filesl");

    // dir/sub.txt — size 10
    t.push(b'd');
    t.extend_from_slice(b"6:lengthi10e");
    t.extend_from_slice(b"4:pathl3:dir7:sub.txte");
    t.push(b'e');

    // dir2/readme.txt — size 5
    t.push(b'd');
    t.extend_from_slice(b"6:lengthi5e");
    t.extend_from_slice(b"4:pathl4:dir210:readme.txte");
    t.push(b'e');

    // top.txt — size 8
    t.push(b'd');
    t.extend_from_slice(b"6:lengthi8e");
    t.extend_from_slice(b"4:pathl7:top.txte");
    t.push(b'e');

    t.extend_from_slice(b"e"); // end files list

    t.extend_from_slice(b"4:name3:foo");
    t.extend_from_slice(b"12:piece lengthi16384e");
    t.extend_from_slice(b"6:pieces20:");
    t.extend_from_slice(&[0u8; 20]);
    t.extend_from_slice(b"ee"); // end info dict + root dict
    t
}

/// Set up a pending torrent: write the .torrent to the metadata inode
/// table, insert a pending TorrentRoot in data_inodes, and mark the
/// key as pending in processing_torrents.
fn setup_pending_multifile(
    source_path: &str,
    filename: &str,
) -> (
    InodeManager,
    DbHandle,
    Arc<Mutex<HashMap<(String, String), ()>>>,
    u64,
) {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write the .torrent file to the metadata inode table.
    let file_ino =
        crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let parent_ino = if source_path.is_empty() {
        crate::fuse::inodes::METADATA_INO
    } else {
        // Create the metadata subdirectory chain.
        let parts: Vec<&str> = source_path.split('/').collect();
        let mut current_parent = crate::fuse::inodes::METADATA_INO;
        for part in parts {
            let dir_ino =
                crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            inode_mgr.inodes.insert(
                dir_ino,
                crate::fuse::inodes::InodeData::Directory {
                    parent: current_parent,
                    name: part.to_string(),
                },
            );
            current_parent = dir_ino;
        }
        current_parent
    };
    inode_mgr.inodes.insert(
        file_ino,
        crate::fuse::inodes::InodeData::File {
            parent: parent_ino,
            name: filename.to_string(),
            data: multifile_torrent_bytes(),
            unlinked: false,
        },
    );

    // Mark as pending.
    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert((source_path.to_string(), filename.to_string()), ());

    // Resolve the pending torrent root via lookup_data_inode.
    let parent_data_ino = if source_path.is_empty() {
        DATA_INO
    } else {
        InodeManager::make_source_path_dir_ino(source_path)
    };
    // If there's a source_path, insert the SourcePathDir in data_inodes.
    if !source_path.is_empty() {
        inode_mgr.data_inodes.insert(
            parent_data_ino,
            DataInode::SourcePathDir {
                path: source_path.to_string(),
            },
        );
    }
    let (root_ino, _, _) = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        parent_data_ino,
        filename,
    )
    .expect("pending torrent root should resolve");

    (inode_mgr, db, pending, root_ino)
}

/// readdir on a pending torrent root must list internal
/// files and directories from the bencode — not return empty.
#[test]
fn pending_torrent_root_readdir_lists_internal_files() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), root_ino);

    let names: Vec<&str> = entries.iter().map(|(_, _, _, n)| n.as_str()).collect();
    assert!(
        names.contains(&"dir"),
        "readdir should list directory 'dir'"
    );
    assert!(
        names.contains(&"dir2"),
        "readdir should list directory 'dir2'"
    );
    assert!(
        names.contains(&"top.txt"),
        "readdir should list root-level file 'top.txt'"
    );
}

/// lookup on a pending torrent root for an internal file
/// must resolve to a TorrentFile, not ENOENT.
#[test]
fn pending_torrent_root_lookup_resolves_internal_file() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    let result =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            root_ino,
            "top.txt",
        );
    let (ino, kind, size) = result.expect("pending root lookup for top.txt should resolve");
    assert_eq!(kind, FileKind::RegularFile);
    assert_eq!(size, 8, "top.txt size should be 8");

    // Verify the cached DataInode is a TorrentFile.
    let cached = inode_mgr.data_inodes.get(&ino).expect("cached TorrentFile");
    match cached {
        DataInode::TorrentFile { name, size, .. } => {
            assert_eq!(name, "top.txt");
            assert_eq!(*size, 8);
        }
        other => panic!("expected TorrentFile, got {:?}", other),
    }
}

/// lookup on a pending torrent root for an internal
/// directory must resolve to a TorrentDir, not ENOENT.
#[test]
fn pending_torrent_root_lookup_resolves_internal_dir() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    let result =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            root_ino,
            "dir",
        );
    let (ino, kind, _) = result.expect("pending root lookup for 'dir' should resolve");
    assert_eq!(kind, FileKind::Directory);

    // Verify the cached DataInode is a pending TorrentDir.
    let cached = inode_mgr.data_inodes.get(&ino).expect("cached TorrentDir");
    match cached {
        DataInode::TorrentDir {
            dir_path,
            torrent_source_path,
            torrent_filename,
            ..
        } => {
            assert_eq!(dir_path, "dir");
            assert_eq!(torrent_source_path, "");
            assert_eq!(torrent_filename, "multi.torrent");
        }
        other => panic!("expected TorrentDir, got {:?}", other),
    }
}

/// readdir on a pending torrent subdirectory must list its
/// contents from the bencode.
#[test]
fn pending_torrent_dir_readdir_lists_contents() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    // Lookup the 'dir' subdirectory.
    let (dir_ino, _, _) =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            root_ino,
            "dir",
        )
            .expect("lookup 'dir' should resolve");

    // readdir on the subdirectory should list 'sub.txt'.
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), dir_ino);
    let names: Vec<&str> = entries.iter().map(|(_, _, _, n)| n.as_str()).collect();
    assert!(
        names.contains(&"sub.txt"),
        "readdir on 'dir' should list 'sub.txt'"
    );
}

/// lookup on a pending torrent subdirectory for a file
/// must resolve, not ENOENT.
#[test]
fn pending_torrent_dir_lookup_resolves_file() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    // Lookup the 'dir' subdirectory.
    let (dir_ino, _, _) =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            root_ino,
            "dir",
        )
            .expect("lookup 'dir' should resolve");

    // Lookup 'sub.txt' inside 'dir'.
    let result =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            dir_ino,
            "sub.txt",
        );
    let (_, kind, size) = result.expect("lookup 'sub.txt' in 'dir' should resolve");
    assert_eq!(kind, FileKind::RegularFile);
    assert_eq!(size, 10, "sub.txt size should be 10");
}

/// pending internal file resolution works under a
/// SourcePathDir (not just data/ root).
#[test]
fn pending_torrent_under_source_path_dir_resolves_internal() {
    let (mut inode_mgr, db, pending, root_ino) =
        setup_pending_multifile("sub", "multi.torrent");

    // readdir on the pending root should list internal entries.
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), root_ino);
    let names: Vec<&str> = entries.iter().map(|(_, _, _, n)| n.as_str()).collect();
    assert!(
        names.contains(&"dir"),
        "readdir should list directory 'dir' under source_path"
    );
    assert!(
        names.contains(&"top.txt"),
        "readdir should list 'top.txt' under source_path"
    );

    // lookup for an internal file should resolve.
    let result =
        DataResolver::lookup_data_inode(
            &mut inode_mgr,
            &db,
            &pending,
            &index_cache(),
            root_ino,
            "top.txt",
        );
    let (_, kind, size) = result.expect("lookup 'top.txt' under source_path should resolve");
    assert_eq!(kind, FileKind::RegularFile);
    assert_eq!(size, 8);
}

/// single-file pending torrent — lookup for the single
/// file inside the root should resolve from bencode.
#[test]
fn pending_single_file_torrent_resolves_internal_file() {
    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write a single-file .torrent (name=foo, length=16).
    let file_ino =
        crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        file_ino,
        crate::fuse::inodes::InodeData::File {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "single.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    let pending = Arc::new(Mutex::new(HashMap::new()));
    pending
        .lock()
        .unwrap()
        .insert((String::new(), "single.torrent".to_string()), ());

    // Resolve the pending root.
    let (root_ino, _, _) = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        DATA_INO,
        "single.torrent",
    )
    .expect("pending root should resolve");

    // Lookup the internal file 'foo' (same as torrent name for
    // single-file torrents).
    let result = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        root_ino,
        "foo",
    );
    let (_, kind, size) = result.expect("lookup 'foo' should resolve");
    assert_eq!(kind, FileKind::RegularFile);
    assert_eq!(size, 16, "single file size should be 16");

    // readdir should list 'foo'.
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), root_ino);
    let names: Vec<&str> = entries.iter().map(|(_, _, _, n)| n.as_str()).collect();
    assert!(names.contains(&"foo"), "readdir should list 'foo'");
}

/// non-existent file inside a pending torrent root
/// should still return ENOENT (None) — the fallback only resolves
/// files that actually exist in the torrent.
#[test]
fn pending_torrent_lookup_nonexistent_file_returns_none() {
    let (mut inode_mgr, db, pending, root_ino) = setup_pending_multifile("", "multi.torrent");

    let result = DataResolver::lookup_data_inode(
        &mut inode_mgr,
        &db,
        &pending,
        &index_cache(),
        root_ino,
        "nonexistent.txt",
    );
    assert!(
        result.is_none(),
        "non-existent file in pending torrent should be ENOENT"
    );
}

/// The built index projects a multi-file torrent's directories and files,
/// keyed by `(parent path, entry name)` — the shape by-name resolution and
/// readdir consume.
#[test]
fn pending_index_projects_multifile_tree() {
    let data = multifile_torrent_bytes();
    let index = super::PendingIndex::build(&data).expect("should parse multi-file torrent");
    assert_eq!(index.name, "foo");

    assert!(matches!(
        index.children.get(&(String::new(), "dir".to_string())),
        Some(super::PendingChild::Directory(path)) if path == "dir"
    ));
    assert!(matches!(
        index.children.get(&("dir".to_string(), "sub.txt".to_string())),
        Some(super::PendingChild::File(10))
    ));
    assert!(matches!(
        index.children.get(&(String::new(), "top.txt".to_string())),
        Some(super::PendingChild::File(8))
    ));

    let root = index.listings.get("").expect("root listing");
    let names: Vec<&str> = root.iter().map(|entry| entry.name.as_str()).collect();
    assert!(names.contains(&"dir"));
    assert!(names.contains(&"dir2"));
    assert!(names.contains(&"top.txt"));
    assert!(root.iter().find(|e| e.name == "dir").is_some_and(|e| e.is_dir));
    assert!(root
        .iter()
        .find(|e| e.name == "top.txt")
        .is_some_and(|e| !e.is_dir && e.size == 8));
}

/// A single-file torrent's first-level entry is the file itself.
#[test]
fn pending_index_projects_singlefile_root() {
    let data = minimal_torrent_bytes();
    let index = super::PendingIndex::build(&data).expect("should parse single-file torrent");
    assert_eq!(index.name, "foo");
    assert!(matches!(
        index.children.get(&(String::new(), "foo".to_string())),
        Some(super::PendingChild::File(16))
    ));
    let root = index.listings.get("").expect("root listing");
    assert_eq!(root.len(), 1);
    assert_eq!(root[0].name, "foo");
}

/// Malformed bytes build no index (the pending path then falls back).
#[test]
fn pending_index_rejects_malformed_data() {
    assert!(super::PendingIndex::build(b"not bencode").is_none());
    assert!(super::PendingIndex::build(b"").is_none());
}

/// The number of files a pending torrent declares must not change what one
/// by-name lookup costs: the tree is built once and every lookup is a
/// single hash probe (F2 / C-11.6).
#[test]
fn pending_lookup_cost_is_independent_of_file_count() {
    fn wide_torrent(files: usize) -> Vec<u8> {
        let paths: Vec<Vec<Vec<u8>>> = (0..files)
            .map(|i| {
                vec![
                    b"dir".to_vec(),
                    format!("f{i}.txt").into_bytes(),
                ]
            })
            .collect();
        torrent_with_path_elements(b"foo", &paths)
    }

    for files in [500usize, 10_000] {
        let data = wide_torrent(files);
        let mut cache = super::PendingIndexCache::new();
        let probes = 200;
        for i in 0..probes {
            let name = format!("f{i}.txt");
            let child =
                cache.resolve("", "wide.torrent", &data, "dir", &name);
            assert!(
                matches!(child, Some(super::PendingChild::File(16))),
                "{files} files: probe {name} resolved to {child:?}"
            );
        }
        assert_eq!(
            cache.build_count(),
            1,
            "{files} files: the index must be built once, not per lookup"
        );
        assert_eq!(
            cache.lookup_visits(),
            probes,
            "{files} files: each lookup must be one probe, not a file-list scan"
        );
        cache.invalidate();
        let _ = cache.resolve("", "wide.torrent", &data, "dir", "f499.txt");
        assert_eq!(
            cache.build_count(),
            2,
            "invalidation drops the index; the next lookup rebuilds it once"
        );
    }
}

/// Build a multi-file torrent whose each `path` is a full element list, so
/// the test can inject `.`/`..`, empty, slash-bearing, and over-deep
/// segments that a single-element builder cannot express.
fn torrent_with_path_elements(name: &[u8], paths: &[Vec<Vec<u8>>]) -> Vec<u8> {
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    t.extend_from_slice(b"5:filesl");
    for path in paths {
        t.push(b'd');
        t.extend_from_slice(b"6:lengthi16e");
        t.extend_from_slice(b"4:pathl");
        for element in path {
            t.extend_from_slice(element.len().to_string().as_bytes());
            t.push(b':');
            t.extend_from_slice(element);
        }
        t.push(b'e');
        t.push(b'e');
    }
    t.push(b'e');
    t.extend_from_slice(b"4:name");
    t.extend_from_slice(name.len().to_string().as_bytes());
    t.push(b':');
    t.extend_from_slice(name);
    // libtorrent rejects a torrent whose `pieces` does not cover the whole
    // declared size, so derive the hash count from `paths` (each file is
    // 16 bytes, piece length 16384).
    let total_size = paths.len() as u64 * 16;
    let num_pieces = total_size.div_ceil(16384).max(1) as usize;
    t.extend_from_slice(b"12:piece lengthi16384e");
    t.extend_from_slice(format!("6:pieces{}:", num_pieces * 20).as_bytes());
    t.extend_from_slice(&vec![0u8; num_pieces * 20]);
    t.extend_from_slice(b"ee");
    t
}

/// `C-3.1.3`/M7: a pathological `.torrent` must never project `..`, an
/// empty name, or a `/`-bearing segment. libtorrent sanitises the elements
/// on its own, and the legality check drops anything still illegal.
#[test]
fn pending_paths_never_contain_illegal_segments() {
    let data = torrent_with_path_elements(
        b"foo",
        &[
            vec![b"..".to_vec(), b"evil.txt".to_vec()],
            vec![b"a/b".to_vec()],
            vec![b"".to_vec(), b"empty.txt".to_vec()],
            vec![b".".to_vec()],
            vec![b"ok.txt".to_vec()],
        ],
    );

    if let Some(index) = super::PendingIndex::build(&data) {
        for (parent, name) in index.children.keys() {
            assert!(
                super::is_legal_entry_name(name),
                "illegal projected entry name: {:?}",
                name
            );
            assert!(
                parent.is_empty() || super::is_legal_relative_path(parent),
                "illegal projected parent path: {:?}",
                parent
            );
            assert!(
                !parent.split('/').any(|part| part == ".."),
                "projected path escapes the torrent root: {:?}",
                parent
            );
        }
    }
}

/// `C-3.1.3`/M7: an over-deep path is rejected instead of building an
/// unbounded tree. libtorrent refuses the torrent (`max_directory_depth`);
/// the Rust-side check is the backstop if that ever changes.
#[test]
fn pending_paths_are_depth_bounded() {
    let deep: Vec<Vec<u8>> = (0..super::MAX_PENDING_PATH_DEPTH + 20)
        .map(|i| format!("d{i}").into_bytes())
        .collect();
    let data = torrent_with_path_elements(b"foo", &[deep]);

    if let Some(index) = super::PendingIndex::build(&data) {
        for (parent, name) in index.children.keys() {
            let depth = parent.split('/').filter(|p| !p.is_empty()).count() + 1;
            assert!(
                depth <= super::MAX_PENDING_PATH_DEPTH,
                "path depth {} exceeds the cap: {:?}/{:?}",
                depth,
                parent,
                name
            );
        }
    }
}

/// `C-3.1.3`/M7: a torrent declaring `..` as its root name must never
/// materialise that entry. libtorrent may sanitise the name instead of
/// rejecting the torrent; either way the pending projection only ever
/// exposes a legal single entry name.
#[test]
fn pending_root_name_must_be_a_legal_entry() {
    let data = torrent_with_path_elements(b"..", &[vec![b"evil.txt".to_vec()]]);
    if let Some(index) = super::PendingIndex::build(&data) {
        assert!(
            super::is_legal_entry_name(&index.name),
            "a `..` root name must not become a directory entry: {:?}",
            index.name
        );
        for (parent, name) in index.children.keys() {
            assert!(super::is_legal_entry_name(name));
            assert!(parent.is_empty() || super::is_legal_relative_path(parent));
        }
    }
}

/// stale pending TorrentDir (6M) and TorrentFile
/// (7M) entries are evicted from data_inodes when the DB row lands,
/// not just the TorrentRoot (5M).
#[test]
fn stale_pending_dir_and_file_evicted_after_db_row_lands() {
    let db = db_with_torrent("");
    let mut inode_mgr = InodeManager::new(Duration::from_secs(0));

    // Write the .torrent file to the metadata inode table.
    let ino = crate::fuse::inodes::NEXT_INO.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    inode_mgr.inodes.insert(
        ino,
        crate::fuse::inodes::InodeData::File {
            parent: crate::fuse::inodes::METADATA_INO,
            name: "test.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    let pending = empty_pending();

    // Insert stale pending entries: root, dir, and file.
    let stale_root = InodeManager::make_pending_torrent_ino("", "test.torrent");
    let stale_dir = InodeManager::make_pending_torrent_dir_ino("", "test.torrent", "subdir");
    let stale_file =
        InodeManager::make_pending_torrent_file_ino("", "test.torrent", "subdir/file.txt");

    inode_mgr.data_inodes.insert(
        stale_root,
        DataInode::TorrentRoot {
            torrent_id: 0,
            source_path: String::new(),
            name: "test-torrent".to_string(),
            filename: "test.torrent".to_string(),
        },
    );
    inode_mgr.data_inodes.insert(
        stale_dir,
        DataInode::TorrentDir {
            torrent_id: 0,
            dir_id: 0,
            name: "subdir".to_string(),
            dir_path: "subdir".to_string(),
            torrent_source_path: String::new(),
            torrent_filename: "test.torrent".to_string(),
        },
    );
    inode_mgr.data_inodes.insert(
        stale_file,
        DataInode::TorrentFile {
            torrent_id: 0,
            file_id: 0,
            name: "file.txt".to_string(),
            size: 16,
            torrent_source_path: String::new(),
            torrent_filename: "test.torrent".to_string(),
        },
    );

    // readdir on data/ — must list the DB torrent and evict ALL stale
    // pending entries (root + dir + file).
    let entries = list(&mut inode_mgr, &db, &pending, &index_cache(), DATA_INO);
    assert!(
        entries.iter().any(|(_, _, _, n)| n == "test.torrent"),
        "DB torrent must be in listing"
    );

    assert!(
        !inode_mgr.data_inodes.contains_key(&stale_root),
        "stale pending root must be evicted"
    );
    assert!(
        !inode_mgr.data_inodes.contains_key(&stale_dir),
        "stale pending dir must be evicted"
    );
    assert!(
        !inode_mgr.data_inodes.contains_key(&stale_file),
        "stale pending file must be evicted"
    );
}

// ── Pure path helpers ──

#[test]
fn is_legal_entry_name__accepts_plain_names_and_rejects_separators() {
    assert!(super::is_legal_entry_name("file.txt"));
    assert!(super::is_legal_entry_name("a b"));
    assert!(super::is_legal_entry_name("目录"));
    assert!(!super::is_legal_entry_name(""));
    assert!(!super::is_legal_entry_name("."));
    assert!(!super::is_legal_entry_name(".."));
    assert!(!super::is_legal_entry_name("dir/file"));
    assert!(!super::is_legal_entry_name("nul\0byte"));
}

#[test]
fn is_legal_relative_path__enforces_segment_legality_and_depth_cap() {
    assert!(super::is_legal_relative_path("a"));
    assert!(super::is_legal_relative_path("a/b/c.txt"));
    assert!(!super::is_legal_relative_path(""));
    assert!(!super::is_legal_relative_path("/a"));
    assert!(!super::is_legal_relative_path("a/"));
    assert!(!super::is_legal_relative_path("a//b"));
    assert!(!super::is_legal_relative_path("a/./b"));
    assert!(!super::is_legal_relative_path("a/../b"));

    let at_cap = vec!["seg"; super::MAX_PENDING_PATH_DEPTH].join("/");
    let over_cap = vec!["seg"; super::MAX_PENDING_PATH_DEPTH + 1].join("/");
    assert!(super::is_legal_relative_path(&at_cap));
    assert!(!super::is_legal_relative_path(&over_cap));
}

#[test]
fn relative_to_root__strips_only_the_root_component() {
    assert_eq!(
        super::relative_to_root("foo", "foo"),
        Some("foo".to_string())
    );
    assert_eq!(
        super::relative_to_root("foo/sub/file.txt", "foo"),
        Some("sub/file.txt".to_string())
    );
    assert_eq!(super::relative_to_root("bar/file.txt", "foo"), None);
    assert_eq!(super::relative_to_root("foobar/file.txt", "foo"), None);
    assert_eq!(super::relative_to_root("", "foo"), None);
}

// ── Resolver helpers ──

#[test]
fn get_db__returns_the_wired_database_and_rejects_an_absent_one() {
    let absent: Option<DbHandle> = None;
    let err = match DataResolver::get_db(&absent) {
        Ok(_) => panic!("an absent database must not resolve"),
        Err(err) => err,
    };
    assert_eq!(
        err,
        crate::domain::fs_error::FsError::Internal("database not available".to_string())
    );

    let db: DbHandle = Arc::new(Mutex::new(Database::open_in_memory().unwrap()));
    let present = Some(db.clone());
    let resolved = DataResolver::get_db(&present).expect("wired database");
    assert!(Arc::ptr_eq(resolved, &db));
}

#[test]
fn signature_of__empty_set_is_zero_and_key_order_does_not_matter() {
    let empty = HashMap::new();
    assert_eq!(DataResolver::signature_of(&empty), 0);

    let mut first = HashMap::new();
    first.insert(("a".to_string(), "one.torrent".to_string()), ());
    first.insert(("b".to_string(), "two.torrent".to_string()), ());
    let mut second = HashMap::new();
    second.insert(("b".to_string(), "two.torrent".to_string()), ());
    second.insert(("a".to_string(), "one.torrent".to_string()), ());
    assert_eq!(
        DataResolver::signature_of(&first),
        DataResolver::signature_of(&second)
    );
    assert_ne!(DataResolver::signature_of(&first), 0);

    second.remove(&("b".to_string(), "two.torrent".to_string()));
    assert_ne!(
        DataResolver::signature_of(&first),
        DataResolver::signature_of(&second),
        "removing an in-flight add must change the signature"
    );
}

#[test]
fn pending_signature__returns_zero_for_empty_or_poisoned_lock() {
    let empty = empty_pending();
    assert_eq!(DataResolver::pending_signature(&empty), 0);

    let poisoned = empty_pending();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = poisoned.lock().unwrap();
        panic!("poison the pending lock");
    }));
    assert!(poisoned.is_poisoned());
    assert_eq!(
        DataResolver::pending_signature(&poisoned),
        0,
        "a poisoned pending lock degrades to the steady-state signature"
    );
}
