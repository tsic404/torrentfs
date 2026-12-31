use super::*;

// ── stats ino derivation round-trip ──

#[test]
fn test_make_stats_ino_derives_from_dir_ino() {
    assert_eq!(
        InodeManager::make_stats_ino(DATA_INO),
        DATA_INO + STATS_INO_OFFSET
    );
    assert_eq!(
        InodeManager::make_stats_ino(ROOT_INO),
        ROOT_INO + STATS_INO_OFFSET
    );
    assert_eq!(
        InodeManager::make_stats_ino(METADATA_INO),
        METADATA_INO + STATS_INO_OFFSET
    );
}

#[test]
fn test_is_stats_ino_true_for_derived_inos() {
    assert!(InodeManager::is_stats_ino(InodeManager::make_stats_ino(
        DATA_INO
    )));
    assert!(InodeManager::is_stats_ino(InodeManager::make_stats_ino(
        ROOT_INO
    )));
}

#[test]
fn test_is_stats_ino_false_for_regular_inos() {
    assert!(!InodeManager::is_stats_ino(DATA_INO));
    assert!(!InodeManager::is_stats_ino(ROOT_INO));
    assert!(!InodeManager::is_stats_ino(METADATA_INO));
    assert!(!InodeManager::is_stats_ino(0));
}

#[test]
fn test_is_stats_ino_boundaries() {
    // The window starts at STATS_INO_OFFSET and is STATS_INO_SPAN wide.
    assert!(InodeManager::is_stats_ino(STATS_INO_OFFSET));
    assert!(InodeManager::is_stats_ino(STATS_INO_OFFSET + STATS_INO_SPAN - 1));
    assert!(!InodeManager::is_stats_ino(STATS_INO_OFFSET + STATS_INO_SPAN));
    assert!(!InodeManager::is_stats_ino(STATS_INO_OFFSET - 1));
}

// ── ID-derived inode row-id bound ──

#[test]
fn test_is_valid_row_id_boundaries() {
    assert!(InodeManager::is_valid_row_id(0));
    assert!(InodeManager::is_valid_row_id(MAX_DATA_ROWS as i64 - 1));
    assert!(!InodeManager::is_valid_row_id(MAX_DATA_ROWS as i64));
    assert!(!InodeManager::is_valid_row_id(-1));
}

#[test]
fn test_id_derived_inos_stay_inside_their_bands_at_row_cap() {
    // At the row cap each band still ends before the next one starts —
    // this is the invariant the compile-time asserts express.
    let max_id = MAX_DATA_ROWS as i64 - 1;
    let root = InodeManager::make_torrent_root_ino(max_id);
    let dir = InodeManager::make_torrent_dir_ino(max_id);
    let file = InodeManager::make_torrent_file_ino(max_id);
    assert!((DATA_TORRENT_INO_BASE..DATA_DIR_INO_BASE).contains(&root));
    assert!((DATA_DIR_INO_BASE..DATA_FILE_INO_BASE).contains(&dir));
    assert!((DATA_FILE_INO_BASE..SOURCE_PATH_DIR_INO_BASE).contains(&file));
    assert!(!InodeManager::is_stats_ino(file));
}

/// An out-of-range row id must not alias another namespace even in a
/// release build (where the old `debug_assert!` was compiled out). Each
/// derivation returns `INVALID_INO`, which no real inode occupies and
/// which every lookup path reports as absent.
#[test]
fn test_row_derived_inodes_reject_out_of_range_ids() {
    for bad in [MAX_DATA_ROWS as i64, MAX_DATA_ROWS as i64 + 4_000_000, i64::MAX, -1] {
        assert_eq!(InodeManager::make_torrent_root_ino(bad), INVALID_INO);
        assert_eq!(InodeManager::make_torrent_dir_ino(bad), INVALID_INO);
        assert_eq!(InodeManager::make_torrent_file_ino(bad), INVALID_INO);
    }
    assert!(!InodeManager::is_data_ino(INVALID_INO));
    assert!(!InodeManager::is_stats_ino(INVALID_INO));
}

/// The source-path band must be wide enough that distinct real directory
/// paths do not share an inode: the old 1_000_000-slot hash collided for
/// about half the trees once ~1_200 directories existed, and a collision
/// makes one directory resolve as another (or as `..`).
#[test]
fn test_source_path_inodes_are_distinct_for_many_paths() {
    let mut seen = std::collections::HashSet::new();
    for i in 0..10_000 {
        let path = format!("library/collection-{i}");
        let ino = InodeManager::make_source_path_dir_ino(&path);
        assert!(
            (SOURCE_PATH_DIR_INO_BASE
                ..SOURCE_PATH_DIR_INO_BASE + HASH_INO_SLOTS)
                .contains(&ino),
            "source-path inode {ino} escaped its band"
        );
        assert!(!InodeManager::is_stats_ino(ino));
        assert!(InodeManager::is_data_ino(ino));
        assert!(seen.insert(ino), "source-path inode collision at {path}");
    }
}

#[test]
fn test_stats_ino_to_dir_ino_round_trip() {
    let dir_ino = DATA_INO;
    let stats_ino = InodeManager::make_stats_ino(dir_ino);
    assert_eq!(InodeManager::stats_ino_to_dir_ino(stats_ino), Some(dir_ino));
}

#[test]
fn test_stats_ino_to_dir_ino_none_for_regular_ino() {
    assert_eq!(InodeManager::stats_ino_to_dir_ino(DATA_INO), None);
    assert_eq!(InodeManager::stats_ino_to_dir_ino(ROOT_INO), None);
    assert_eq!(InodeManager::stats_ino_to_dir_ino(0), None);
}

// ── Band arithmetic ──

#[test]
fn is_data_ino__excludes_non_data_and_stats_inodes() {
    assert!(InodeManager::is_data_ino(DATA_TORRENT_INO_BASE));
    assert!(InodeManager::is_data_ino(DATA_FILE_INO_BASE + MAX_DATA_ROWS - 1));
    assert!(!InodeManager::is_data_ino(DATA_TORRENT_INO_BASE - 1));
    assert!(!InodeManager::is_data_ino(DATA_INO));
    assert!(!InodeManager::is_data_ino(ROOT_INO));
    assert!(!InodeManager::is_data_ino(InodeManager::make_stats_ino(DATA_INO)));
    assert!(!InodeManager::is_data_ino(INVALID_INO));
}

#[test]
fn is_data_namespace__includes_the_data_root_only() {
    assert!(InodeManager::is_data_namespace(DATA_INO));
    assert!(InodeManager::is_data_namespace(DATA_TORRENT_INO_BASE));
    assert!(!InodeManager::is_data_namespace(ROOT_INO));
    assert!(!InodeManager::is_data_namespace(METADATA_INO));
    assert!(!InodeManager::is_data_namespace(STATS_INO));
    assert!(!InodeManager::is_data_namespace(InodeManager::make_stats_ino(
        DATA_INO
    )));
    assert!(!InodeManager::is_data_namespace(INVALID_INO));
}

#[test]
fn hash_derived_inodes__are_stable_and_stay_inside_their_own_band() {
    let source = InodeManager::make_source_path_dir_ino("library/collection");
    let root = InodeManager::make_pending_torrent_ino("library", "seed.torrent");
    let dir = InodeManager::make_pending_torrent_dir_ino("library", "seed.torrent", "sub");
    let file =
        InodeManager::make_pending_torrent_file_ino("library", "seed.torrent", "sub/f.bin");

    assert!((SOURCE_PATH_DIR_INO_BASE..SOURCE_PATH_DIR_INO_BASE + HASH_INO_SLOTS)
        .contains(&source));
    assert!((PENDING_TORRENT_INO_BASE..PENDING_TORRENT_INO_BASE + HASH_INO_SLOTS).contains(&root));
    assert!((PENDING_TORRENT_DIR_INO_BASE..PENDING_TORRENT_DIR_INO_BASE + HASH_INO_SLOTS)
        .contains(&dir));
    assert!((PENDING_TORRENT_FILE_INO_BASE..PENDING_TORRENT_FILE_INO_BASE + HASH_INO_SLOTS)
        .contains(&file));

    assert_eq!(
        source,
        InodeManager::make_source_path_dir_ino("library/collection"),
        "the same path must derive the same inode"
    );
    assert!(InodeManager::is_data_ino(source));
    assert!(!InodeManager::is_stats_ino(root));
    assert!(!InodeManager::is_stats_ino(dir));
    assert!(!InodeManager::is_stats_ino(file));
}

#[test]
fn stats_inodes__cover_the_whole_data_span_and_round_trip_at_both_edges() {
    let highest_data = PENDING_TORRENT_FILE_INO_BASE + HASH_INO_SLOTS - 1;
    let stats = InodeManager::make_stats_ino(highest_data);
    assert_eq!(stats, STATS_INO_OFFSET + highest_data);
    assert!(InodeManager::is_stats_ino(stats));
    assert_eq!(
        InodeManager::stats_ino_to_dir_ino(stats),
        Some(highest_data)
    );

    assert_eq!(InodeManager::stats_ino_to_dir_ino(STATS_INO_OFFSET), Some(0));
    assert_eq!(
        InodeManager::stats_ino_to_dir_ino(STATS_INO_OFFSET + STATS_INO_SPAN - 1),
        Some(STATS_INO_SPAN - 1)
    );
    assert_eq!(
        InodeManager::stats_ino_to_dir_ino(STATS_INO_OFFSET + STATS_INO_SPAN),
        None
    );
    assert_eq!(
        InodeManager::stats_ino_to_dir_ino(STATS_INO_OFFSET - 1),
        None
    );
}

// ── Inode tree operations ──

fn manager_with_paths() -> InodeManager {
    let mut manager = InodeManager::new(Duration::from_secs(0));
    manager.inodes.insert(
        100,
        InodeData::Directory {
            parent: METADATA_INO,
            name: "library".to_string(),
        },
    );
    manager.inodes.insert(
        101,
        InodeData::Directory {
            parent: 100,
            name: "sub".to_string(),
        },
    );
    manager.inodes.insert(
        102,
        InodeData::File {
            parent: 101,
            name: "seed.torrent".to_string(),
            data: vec![1, 2, 3],
            unlinked: false,
        },
    );
    manager.inodes.insert(
        103,
        InodeData::Directory {
            parent: DATA_INO,
            name: "orphan".to_string(),
        },
    );
    manager
}

#[test]
fn get_full_path__walks_parents_to_root_and_ignores_unknown_inodes() {
    let manager = manager_with_paths();
    assert_eq!(manager.get_full_path(ROOT_INO), "");
    assert_eq!(manager.get_full_path(METADATA_INO), "metadata");
    assert_eq!(manager.get_full_path(DATA_INO), "data");
    assert_eq!(manager.get_full_path(STATS_INO), ".stats");
    assert_eq!(manager.get_full_path(100), "metadata/library");
    assert_eq!(
        manager.get_full_path(102),
        "metadata/library/sub/seed.torrent"
    );
    assert_eq!(manager.get_full_path(103), "data/orphan");
    assert_eq!(manager.get_full_path(999), "");
}

#[test]
fn is_metadata_child__accepts_only_the_metadata_subtree() {
    let manager = manager_with_paths();
    assert!(manager.is_metadata_child(METADATA_INO));
    assert!(manager.is_metadata_child(100));
    assert!(manager.is_metadata_child(101));
    assert!(manager.is_metadata_child(102));
    assert!(!manager.is_metadata_child(ROOT_INO));
    assert!(!manager.is_metadata_child(DATA_INO));
    assert!(!manager.is_metadata_child(103));
    assert!(!manager.is_metadata_child(999));
}

#[test]
fn find_child_by_name__returns_live_children_only() {
    let mut manager = manager_with_paths();
    assert_eq!(
        manager.find_child_by_name(ROOT_INO, "metadata"),
        Some(METADATA_INO)
    );
    assert_eq!(manager.find_child_by_name(ROOT_INO, "data"), Some(DATA_INO));
    assert_eq!(manager.find_child_by_name(100, "sub"), Some(101));
    assert_eq!(manager.find_child_by_name(101, "seed.torrent"), Some(102));
    assert_eq!(manager.find_child_by_name(101, "missing"), None);
    assert_eq!(manager.find_child_by_name(DATA_INO, "library"), None);

    if let Some(InodeData::File { unlinked, .. }) = manager.inodes.get_mut(&102) {
        *unlinked = true;
    }
    assert_eq!(
        manager.find_child_by_name(101, "seed.torrent"),
        None,
        "an unlinked file must no longer be reachable by name"
    );
}

#[test]
fn find_ino_by_full_path__resolves_nested_paths_and_rejects_unknown_ones() {
    let manager = manager_with_paths();
    assert_eq!(
        manager.find_ino_by_full_path("metadata"),
        Some(METADATA_INO)
    );
    assert_eq!(manager.find_ino_by_full_path("data"), Some(DATA_INO));
    assert_eq!(manager.find_ino_by_full_path("metadata/library"), Some(100));
    assert_eq!(
        manager.find_ino_by_full_path("metadata/library/sub"),
        Some(101)
    );
    assert_eq!(
        manager.find_ino_by_full_path("metadata/library/sub/seed.torrent"),
        Some(102)
    );
    assert_eq!(manager.find_ino_by_full_path("metadata/missing"), None);
    assert_eq!(manager.find_ino_by_full_path(""), Some(ROOT_INO));
}

#[test]
fn extract_source_path__strips_the_metadata_prefix_only() {
    let manager = manager_with_paths();
    assert_eq!(manager.extract_source_path(METADATA_INO), "");
    assert_eq!(manager.extract_source_path(100), "library");
    assert_eq!(manager.extract_source_path(101), "library/sub");
    assert_eq!(manager.extract_source_path(102), "library/sub/seed.torrent");
    assert_eq!(manager.extract_source_path(DATA_INO), "data");
    assert_eq!(manager.extract_source_path(103), "data/orphan");
    assert_eq!(manager.extract_source_path(999), "");
}

fn db_torrent(id: i64, source_path: &str, name: &str, filename: &str) -> db::Torrent {
    db::Torrent {
        id,
        torrent_id: id,
        source_path: source_path.to_string(),
        name: name.to_string(),
        filename: filename.to_string(),
        total_size: 0,
        info_hash: String::new(),
        file_count: 0,
        status: db::TorrentStatus::Pending,
        torrent_data: Some(vec![b'd', b'e']),
        resume_data: None,
        created_at: String::new(),
    }
}

#[test]
fn restore_metadata_inodes__links_directories_by_depth_and_attaches_torrents() {
    let mut manager = InodeManager::new(Duration::from_secs(0));
    let dirs = vec![
        (11, Some(10), "sub".to_string(), "lib/sub".to_string()),
        (12, Some(999), "orphan".to_string(), "orphan".to_string()),
        (10, None, "lib".to_string(), "lib".to_string()),
    ];
    let torrents = vec![
        db_torrent(1, "lib/sub", "seed", "seed"),
        db_torrent(2, "", "plain.torrent", ""),
        db_torrent(3, "nowhere", "lost", "lost.torrent"),
    ];
    manager.restore_metadata_inodes(dirs, torrents);

    let lib = manager
        .find_child_by_name(METADATA_INO, "lib")
        .expect("depth-sorted parent must attach to metadata");
    let sub = manager
        .find_child_by_name(lib, "sub")
        .expect("nested directory must attach to its parent, even when listed first");
    let orphan = manager
        .find_child_by_name(METADATA_INO, "orphan")
        .expect("unknown parent id must fall back to metadata");
    assert_eq!(manager.get_full_path(orphan), "metadata/orphan");

    let nested = manager
        .find_child_by_name(sub, "seed.torrent")
        .expect("torrent must resolve its source directory and gain a .torrent suffix");
    match manager.inodes.get(&nested).unwrap() {
        InodeData::File { data, unlinked, .. } => {
            assert_eq!(data, &vec![b'd', b'e']);
            assert!(!unlinked);
        }
        other => panic!("expected file inode, got {other:?}"),
    }
    assert_eq!(
        manager.find_child_by_name(METADATA_INO, "plain.torrent"),
        Some(
            manager
                .find_ino_by_full_path("metadata/plain.torrent")
                .expect("name suffix must be kept when filename is empty")
        )
    );
    assert_eq!(
        manager.find_child_by_name(METADATA_INO, "lost.torrent"),
        Some(
            manager
                .find_ino_by_full_path("metadata/lost.torrent")
                .expect("unresolved source dir must fall back to metadata")
        )
    );
}

#[test]
fn attr_helpers__set_directory_and_file_modes() {
    let manager = InodeManager::new(Duration::from_secs(0));
    let writable = manager.attr_for_dir(100, true);
    assert_eq!(writable.ino, 100);
    assert_eq!(writable.kind, FileKind::Directory);
    assert_eq!(writable.perm, 0o755);
    assert_eq!(writable.nlink, 2);

    let read_only = manager.attr_for_dir(100, false);
    assert_eq!(read_only.perm, 0o555);

    let file = manager.attr_for_file(101, 4096);
    assert_eq!(file.ino, 101);
    assert_eq!(file.size, 4096);
    assert_eq!(file.kind, FileKind::RegularFile);
    assert_eq!(file.perm, 0o444);
    assert_eq!(file.nlink, 1);
}

#[test]
fn open_handle_count__counts_only_handles_for_the_inode() {
    let mut manager = manager_with_paths();
    assert_eq!(manager.open_handle_count(102), 0);
    manager.open_files.insert(1, 102);
    manager.open_files.insert(2, 102);
    manager.open_files.insert(3, 100);
    assert_eq!(manager.open_handle_count(102), 2);
    assert_eq!(manager.open_handle_count(100), 1);
    assert_eq!(manager.open_handle_count(ROOT_INO), 0);
}

#[test]
fn unlink_file__destroys_unreferenced_files_and_marks_open_ones_unlinked() {
    let mut manager = manager_with_paths();
    manager.inodes.insert(
        200,
        InodeData::File {
            parent: METADATA_INO,
            name: "closed.torrent".to_string(),
            data: Vec::new(),
            unlinked: false,
        },
    );
    manager.open_files.insert(7, 102);
    manager.begin_write_round(102, 7);

    assert!(manager.unlink_file(200));
    assert!(!manager.inodes.contains_key(&200));
    assert!(!manager.is_unlinked_file(200));

    assert!(!manager.unlink_file(102));
    assert!(manager.is_unlinked_file(102));
    assert_eq!(manager.find_child_by_name(101, "seed.torrent"), None);
    assert_eq!(
        manager.write_round_owner(102),
        None,
        "unlinking must end the inode's unsettled write round"
    );
    assert!(
        !manager.unlink_file(102),
        "an already unlinked file must not report a second destruction"
    );

    manager.open_files.remove(&7);
    assert!(
        !manager.unlink_file(102),
        "a second unlink must not claim to destroy the inode again"
    );
    assert!(manager.is_unlinked_file(102));
}

#[test]
fn write_round__moves_ownership_between_handles_until_ended() {
    let mut manager = InodeManager::new(Duration::from_secs(0));
    assert_eq!(manager.write_round_owner(50), None);
    assert!(!manager.owns_write_round(50, 1));

    let first = manager.begin_write_round(50, 1);
    assert_eq!(first.owner, 1);
    assert_eq!(manager.write_round_owner(50), Some(1));
    assert!(manager.owns_write_round(50, 1));
    assert!(!manager.owns_write_round(50, 2));

    let second = manager.begin_write_round(50, 2);
    assert!(second.round > first.round);
    assert!(manager.owns_write_round(50, 2));
    assert!(!manager.owns_write_round(50, 1));

    manager.end_write_round(50);
    assert_eq!(manager.write_round_owner(50), None);
    assert!(!manager.owns_write_round(50, 2));
}
