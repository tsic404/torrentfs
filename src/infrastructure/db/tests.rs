use super::*;
use rusqlite::Connection;
use tempfile::{NamedTempFile, TempDir};

#[test]
fn open_in_memory__succeeds() {
    let db = Database::open_in_memory();
    assert!(db.is_ok());
}

#[test]
fn insert_torrent__get_by_source_path_returns_the_same_fields() {
    let mut db = Database::open_in_memory().unwrap();

    let result = db
        .insert_torrent(
            "test/path",
            "Test Torrent",
            "Test Torrent.torrent",
            1024,
            "abc123",
            5,
        )
        .unwrap();
    assert_eq!(result, InsertTorrentResult::Inserted(1));

    let torrent = db.get_torrent_by_source_path("test/path").unwrap().unwrap();
    assert_eq!(torrent.source_path, "test/path");
    assert_eq!(torrent.name, "Test Torrent");
    assert_eq!(torrent.filename, "Test Torrent.torrent");
    assert_eq!(torrent.info_hash, "abc123");
    assert_eq!(torrent.total_size, 1024);
    assert_eq!(torrent.file_count, 5);
    assert_eq!(torrent.status, TorrentStatus::Pending);
}

#[test]
fn same_info_hash_across_source_paths__keeps_separate_rows() {
    let mut db = Database::open_in_memory().unwrap();

    let result1 = db
        .insert_torrent("path1", "Torrent 1", "Torrent 1", 1024, "hash1", 1)
        .unwrap();
    assert_eq!(result1, InsertTorrentResult::Inserted(1));

    let result2 = db
        .insert_torrent("path2", "Torrent 2", "Torrent 2", 2048, "hash1", 2)
        .unwrap();
    assert_eq!(result2, InsertTorrentResult::Inserted(2));

    let torrent1 = db.get_torrent_by_source_path("path1").unwrap().unwrap();
    let torrent2 = db.get_torrent_by_source_path("path2").unwrap().unwrap();
    assert_eq!(torrent1.info_hash, torrent2.info_hash);
    assert_eq!(torrent1.id, 1);
    assert_eq!(torrent2.id, 2);
}

/// Identical `.torrent` bytes copied to two source paths share one content row
/// (and one file list) but keep two distinct source entries.
#[test]
fn test_identical_bytes_share_content_across_source_paths() {
    let mut db = Database::open_in_memory().unwrap();
    let files = vec![FileEntry {
        path: "a.txt".to_string(),
        size: 10,
    }];
    let data: &[u8] = b"same-torrent-bytes";

    let first = db
        .insert_torrent_with_files_and_data(
            "big",
            "t",
            "selfseed.torrent",
            10,
            "hash1",
            1,
            &files,
            data,
        )
        .unwrap();
    let second = db
        .insert_torrent_with_files_and_data(
            "small",
            "t",
            "selfseed.torrent",
            10,
            "hash1",
            1,
            &files,
            data,
        )
        .unwrap();

    assert!(first.content_created);
    assert!(!first.source_reused);
    assert!(
        !second.content_created,
        "identical bytes must reuse content"
    );
    assert!(!second.source_reused, "second path is a fresh source entry");
    assert_eq!(first.content_id, second.content_id, "shared content row");
    assert_ne!(first.source_id, second.source_id, "distinct source entries");

    // Each source path has its own data/ display entry.
    assert_eq!(db.get_torrents_by_source_path("big").unwrap().len(), 1);
    assert_eq!(db.get_torrents_by_source_path("small").unwrap().len(), 1);

    // One content row, two source rows.
    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_count, 1);
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 2);

    // The shared file list is reachable from either source entry.
    assert_eq!(
        db.get_files_by_torrent_id(first.source_id).unwrap().len(),
        1
    );
    assert_eq!(
        db.get_files_by_torrent_id(second.source_id).unwrap().len(),
        1
    );
}

/// Overwriting a source reports the root-level names its previous content
/// exposed — files and directories alike — so the projection can drop their
/// kernel dentries. A fresh source reports none.
#[test]
fn test_overwrite_reports_the_replaced_root_names() {
    let mut db = Database::open_in_memory().unwrap();
    let previous = vec![
        FileEntry {
            path: "tree/leaf.bin".to_string(),
            size: 4,
        },
        FileEntry {
            path: "old.bin".to_string(),
            size: 4,
        },
    ];
    let first = db
        .insert_torrent_with_files_and_data(
            "",
            "old",
            "swap.torrent",
            8,
            "h-old",
            2,
            &previous,
            b"old-bytes",
        )
        .unwrap();
    assert!(
        first.replaced_root_names.is_empty(),
        "a fresh source replaces nothing"
    );

    let replacement = vec![FileEntry {
        path: "tree/other.bin".to_string(),
        size: 4,
    }];
    let second = db
        .insert_torrent_with_files_and_data(
            "",
            "new",
            "swap.torrent",
            4,
            "h-new",
            1,
            &replacement,
            b"new-bytes",
        )
        .unwrap();

    assert!(second.source_reused, "the source row is reused");
    assert_eq!(
        second.replaced_root_names,
        vec!["old.bin".to_string(), "tree".to_string()],
        "the replaced content's root file and root directory must both be reported"
    );
}

/// Different `.torrent` bytes (even with the same info_hash) must store one
/// content row each.
#[test]
fn test_different_bytes_create_distinct_content() {
    let mut db = Database::open_in_memory().unwrap();
    let files = vec![FileEntry {
        path: "a.txt".to_string(),
        size: 10,
    }];

    let first = db
        .insert_torrent_with_files_and_data(
            "big",
            "t",
            "selfseed.torrent",
            10,
            "hash1",
            1,
            &files,
            b"bytes-A",
        )
        .unwrap();
    let second = db
        .insert_torrent_with_files_and_data(
            "small",
            "t",
            "selfseed.torrent",
            10,
            "hash1",
            1,
            &files,
            b"bytes-B",
        )
        .unwrap();

    assert!(first.content_created);
    assert!(
        second.content_created,
        "different bytes must create new content"
    );
    assert_ne!(first.content_id, second.content_id);

    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_count, 2);
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 2);
}

/// Overwriting one source with a new info_hash must NOT release the old
/// info_hash's handle/pieces while another content still shares that
/// info_hash (same info_dict, different bytes).
#[test]
fn test_overwrite_keeps_shared_info_hash_state() {
    let mut db = Database::open_in_memory().unwrap();
    let files = vec![FileEntry {
        path: "a.txt".to_string(),
        size: 10,
    }];

    // Two distinct contents sharing info_hash H1 (e.g. only trackers differ).
    db.insert_torrent_with_files_and_data("big", "t", "s.torrent", 10, "H1", 1, &files, b"A")
        .unwrap();
    db.insert_torrent_with_files_and_data("small", "t", "s.torrent", 10, "H1", 1, &files, b"B")
        .unwrap();

    // Overwrite big/ with a different info_hash H2.
    let outcome = db
        .insert_torrent_with_files_and_data("big", "t", "s.torrent", 10, "H2", 1, &files, b"C")
        .unwrap();

    // H1 is still referenced by small/'s content, so it must not be released.
    assert_eq!(outcome.stale_info_hash, None);

    let big = db
        .get_torrent_by_filename_and_source_path("s.torrent", "big")
        .unwrap()
        .unwrap();
    assert_eq!(big.info_hash, "H2");
    let small = db
        .get_torrent_by_filename_and_source_path("s.torrent", "small")
        .unwrap()
        .unwrap();
    assert_eq!(small.info_hash, "H1");
}

/// Overwriting the last source of an info_hash must report that info_hash as
/// stale (so the caller can release its handle and piece cache).
#[test]
fn test_overwrite_releases_orphaned_info_hash() {
    let mut db = Database::open_in_memory().unwrap();
    let files = vec![FileEntry {
        path: "a.txt".to_string(),
        size: 10,
    }];

    db.insert_torrent_with_files_and_data("big", "t", "s.torrent", 10, "H1", 1, &files, b"A")
        .unwrap();

    let outcome = db
        .insert_torrent_with_files_and_data("big", "t", "s.torrent", 10, "H2", 1, &files, b"B")
        .unwrap();

    assert_eq!(outcome.stale_info_hash.as_deref(), Some("H1"));
}

#[test]
fn duplicate_source_and_filename__returns_duplicate_but_a_new_filename_inserts() {
    let mut db = Database::open_in_memory().unwrap();

    // Same source_path + same filename → Duplicate
    db.insert_torrent("path1", "Torrent 1", "Torrent 1", 1024, "hash1", 1)
        .unwrap();
    let result = db
        .insert_torrent("path1", "Torrent 1 again", "Torrent 1", 2048, "hash1", 2)
        .unwrap();
    assert_eq!(result, InsertTorrentResult::Duplicate(1));

    // Same source_path + different filename → Inserted (independent mirror)
    let result = db
        .insert_torrent("path1", "Torrent 2", "Torrent 2", 2048, "hash1", 2)
        .unwrap();
    assert!(matches!(result, InsertTorrentResult::Inserted(_)));
}

#[test]
fn set_torrent_status__get_by_id_reflects_each_new_status() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.status, TorrentStatus::Pending);

    db.set_torrent_status(torrent_id, &TorrentStatus::Downloading)
        .unwrap();
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.status, TorrentStatus::Downloading);

    db.set_torrent_status(torrent_id, &TorrentStatus::Seeding)
        .unwrap();
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.status, TorrentStatus::Seeding);

    db.set_torrent_status(torrent_id, &TorrentStatus::Error)
        .unwrap();
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.status, TorrentStatus::Error);
}

#[test]
fn set_torrent_data__get_by_id_returns_the_same_bytes() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert!(torrent.torrent_data.is_none());
    assert!(torrent.resume_data.is_none());

    let test_data = vec![1, 2, 3, 4, 5];
    db.set_torrent_data(torrent_id, &test_data).unwrap();
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.torrent_data, Some(test_data));

    let resume_data = vec![10, 20, 30];
    db.set_resume_data(torrent_id, &resume_data).unwrap();
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.resume_data, Some(resume_data));
}

#[test]
fn get_torrents_by_status__returns_only_matching_rows() {
    let mut db = Database::open_in_memory().unwrap();

    let id1 = match db
        .insert_torrent("path1", "T1", "T1", 100, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };
    let id2 = match db
        .insert_torrent("path2", "T2", "T2", 200, "hash2", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };
    let id3 = match db
        .insert_torrent("path3", "T3", "T3", 300, "hash3", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    db.set_torrent_status(id1, &TorrentStatus::Downloading)
        .unwrap();
    db.set_torrent_status(id2, &TorrentStatus::Seeding).unwrap();

    let pending = db.get_torrents_by_status(&TorrentStatus::Pending).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, id3);
    assert_eq!(pending[0].name, "T3");

    let downloading = db
        .get_torrents_by_status(&TorrentStatus::Downloading)
        .unwrap();
    assert_eq!(downloading.len(), 1);
    assert_eq!(downloading[0].id, id1);
    assert_eq!(downloading[0].name, "T1");

    let seeding = db.get_torrents_by_status(&TorrentStatus::Seeding).unwrap();
    assert_eq!(seeding.len(), 1);
    assert_eq!(seeding[0].id, id2);
    assert_eq!(seeding[0].name, "T2");
}

#[test]
fn insert_files__get_files_by_torrent_returns_every_entry() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 3)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir1/file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "dir2/file3.txt".to_string(),
            size: 300,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let all_files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert_eq!(all_files.len(), 3);
}

#[test]
fn inserted_files__record_the_full_relative_path() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test.torrent", 1024, "hash1", 3)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "a/b/c/deep.txt".to_string(),
            size: 300,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let all_files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert_eq!(all_files.len(), 3);

    // Verify path field is correctly populated
    let file1 = all_files.iter().find(|f| f.name == "file1.txt").unwrap();
    assert_eq!(file1.path, "dir1/file1.txt");

    let file2 = all_files.iter().find(|f| f.name == "file2.txt").unwrap();
    assert_eq!(file2.path, "file2.txt");

    let deep = all_files.iter().find(|f| f.name == "deep.txt").unwrap();
    assert_eq!(deep.path, "a/b/c/deep.txt");
}

#[test]
fn torrent_directories_by_parent__returns_the_two_root_subdirectories() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 2)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir2/file2.txt".to_string(),
            size: 200,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let root_dirs = db
        .get_torrent_directories_by_parent(None, torrent_id)
        .unwrap();
    assert_eq!(root_dirs.len(), 2);
}

#[test]
fn delete_torrent__removes_the_row_and_its_files() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![FileEntry {
        path: "file.txt".to_string(),
        size: 100,
    }];
    db.insert_files(torrent_id, &files).unwrap();

    db.delete_torrent(torrent_id).unwrap();

    let torrent = db.get_torrent_by_source_path("path1").unwrap();
    assert!(torrent.is_none());

    let files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert!(files.is_empty());
}

#[test]
fn get_files_in_directory__returns_direct_children_only() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 3)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir1/file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "dir1/sub/nested.txt".to_string(),
            size: 50,
        },
        FileEntry {
            path: "file3.txt".to_string(),
            size: 300,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let dirs = db
        .get_torrent_directories_by_parent(None, torrent_id)
        .unwrap();
    let dir1 = dirs.iter().find(|d| d.name == "dir1").unwrap();

    let dir_files = db.get_files_in_directory(dir1.id).unwrap();
    let mut names: Vec<&str> = dir_files.iter().map(|f| f.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec!["file1.txt", "file2.txt"],
        "a nested descendant must not be listed as a direct child"
    );
}

/// `get_torrent_file_by_name` must resolve a name *within* the requested
/// directory: the same name can exist in sibling directories, and the torrent
/// root is its own namespace.
#[test]
fn test_get_torrent_file_by_name_scopes_to_directory() {
    let mut db = Database::open_in_memory().unwrap();

    let source_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 4)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/a.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir2/a.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "root.txt".to_string(),
            size: 300,
        },
    ];
    db.insert_files(source_id, &files).unwrap();

    let dir1 = db
        .get_torrent_directory(source_id, None, "dir1")
        .unwrap()
        .unwrap();

    let nested = db
        .get_torrent_file_by_name(source_id, Some(dir1.id), "a.txt")
        .unwrap()
        .expect("file in dir1");
    assert_eq!(nested.size, 100);
    assert_eq!(nested.path, "dir1/a.txt");

    let root = db
        .get_torrent_file_by_name(source_id, None, "root.txt")
        .unwrap()
        .expect("file in the torrent root");
    assert_eq!(root.size, 300);

    assert!(
        db.get_torrent_file_by_name(source_id, None, "a.txt")
            .unwrap()
            .is_none(),
        "a file inside dir1 must not resolve from the torrent root"
    );
    assert!(
        db.get_torrent_file_by_name(source_id, Some(dir1.id), "root.txt")
            .unwrap()
            .is_none(),
        "a root file must not resolve from dir1"
    );
    assert!(db
        .get_torrent_file_by_name(source_id, Some(dir1.id), "missing.txt")
        .unwrap()
        .is_none());
}

/// Resolving one name must not walk the directory. With only the
/// `directory_id` index, `directory_id = ? AND name = ?` visited every row of
/// the directory, so each `lookup`/`stat` of a 14 000-file torrent paid that
/// cost — `ls -l` on such a directory never finished.
#[test]
fn test_name_lookup_is_indexed_not_a_directory_scan() {
    let db = Database::open_in_memory().unwrap();
    let plan = query_plan(&db.conn, super::file_ops::TORRENT_FILE_BY_NAME_SQL);

    assert!(
        plan.iter()
            .any(|step| step.contains("idx_torrent_files_dir_name")),
        "name lookup must be served by the (directory_id, name) index — the \
         `directory_id`-only index still visits every row of the directory, \
         plan was {plan:?}"
    );
    assert!(
        !plan.iter().any(|step| step.contains("SCAN torrent_files")),
        "name lookup must not scan torrent_files, plan was {plan:?}"
    );
}

/// Sibling *directories* need the same treatment as sibling files: with only
/// `idx_torrent_dirs_parent_id`, `torrent_id = ? AND parent_id IS ? AND name = ?`
/// visits every subdirectory of the parent, so a collection holding thousands of
/// subdirectories under one parent paid O(subdirectories) per `stat`.
#[test]
fn test_directory_name_lookup_is_indexed_not_a_directory_scan() {
    let db = Database::open_in_memory().unwrap();
    let plan = query_plan(&db.conn, super::file_ops::TORRENT_DIRECTORY_BY_NAME_SQL);
    assert!(
        plan.iter()
            .any(|step| step.contains("idx_torrent_dirs_torrent_parent_name")),
        "directory name lookup must be served by the \
         (torrent_id, parent_id, name) index — the `parent_id`-only index still \
         visits every subdirectory, plan was {plan:?}"
    );
    assert!(
        !plan
            .iter()
            .any(|step| step.contains("SCAN torrent_directories")),
        "directory name lookup must not scan torrent_directories, plan was {plan:?}"
    );
}

/// Plan of `sql`, with every placeholder bound to a dummy value (the planner
/// picks the index from the constraint shape, not the bound value).
fn query_plan(conn: &Connection, sql: &str) -> Vec<String> {
    let mut params = vec![
        rusqlite::types::Value::Integer(1),
        rusqlite::types::Value::Integer(1),
        rusqlite::types::Value::Text("x".to_string()),
    ];
    params.truncate(sql.matches('?').count());

    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("prepare plan query");
    stmt.query_map(rusqlite::params_from_iter(params), |row| {
        row.get::<_, String>(3)
    })
    .expect("query plan")
    .collect::<Result<Vec<_>, _>>()
    .expect("collect plan")
}

fn index_exists(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?",
        [name],
        |row| row.get::<_, i64>(0),
    )
    .expect("query sqlite_master")
        == 1
}

/// A state database written before the indexes existed sits at `user_version = 6`
/// without them. Opening it must add both — otherwise every name lookup on the
/// `data/` mirror keeps walking the parent, which is the hang they prevent.
#[test]
fn test_open_adds_name_lookup_index_to_pre_v7_database() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.db");

    {
        let db = Database::open(&path).unwrap();
        db.conn
            .execute_batch(
                "DROP INDEX IF EXISTS idx_torrent_files_dir_name;
                 DROP INDEX IF EXISTS idx_torrent_dirs_torrent_parent_name;",
            )
            .unwrap();
        db.conn.pragma_update(None, "user_version", 6).unwrap();
    }

    let db = Database::open(&path).unwrap();
    let version: i64 = db
        .conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 7);
    for index in [
        "idx_torrent_files_dir_name",
        "idx_torrent_dirs_torrent_parent_name",
    ] {
        assert!(
            index_exists(&db.conn, index),
            "opening a pre-v7 database must create {index}"
        );
    }
}

#[test]
fn get_all_files_under_directory__returns_the_whole_subtree() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 2)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "dir1/subdir/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir1/file2.txt".to_string(),
            size: 200,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let dirs = db
        .get_torrent_directories_by_parent(None, torrent_id)
        .unwrap();
    let dir1 = dirs.iter().find(|d| d.name == "dir1").unwrap();

    let all_files = db.get_all_files_under_directory(dir1.id).unwrap();
    assert_eq!(all_files.len(), 2);
}

#[test]
fn file_backed_database__reopen_keeps_the_torrent() {
    let temp_file = NamedTempFile::new().unwrap();
    let path = temp_file.path();

    {
        let mut db = Database::open(path).unwrap();
        db.insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
            .unwrap();
    }

    {
        let db = Database::open(path).unwrap();
        let torrent = db.get_torrent_by_source_path("path1").unwrap().unwrap();
        assert_eq!(torrent.name, "Test");
        assert_eq!(torrent.status, TorrentStatus::Pending);
    }
}

#[test]
fn get_torrent_by_info_hash__returns_the_matching_row() {
    let mut db = Database::open_in_memory().unwrap();

    db.insert_torrent("path1", "Test", "Test", 1024, "abc123", 1)
        .unwrap();

    let torrent = db.get_torrent_by_info_hash("abc123").unwrap().unwrap();
    assert_eq!(torrent.source_path, "path1");
}

#[test]
fn get_all_torrents__returns_every_inserted_row() {
    let mut db = Database::open_in_memory().unwrap();

    db.insert_torrent("path1", "Torrent 1", "Torrent 1", 1024, "hash1", 1)
        .unwrap();
    db.insert_torrent("path2", "Torrent 2", "Torrent 2", 2048, "hash2", 1)
        .unwrap();

    let torrents = db.get_all_torrents().unwrap();
    assert_eq!(torrents.len(), 2);
}

#[test]
fn nested_file_path__is_stored_as_one_file_entry() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![FileEntry {
        path: "a/b/c/file.txt".to_string(),
        size: 100,
    }];

    db.insert_files(torrent_id, &files).unwrap();

    let all_files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert_eq!(all_files.len(), 1);
}

#[test]
fn get_torrents_by_source_path__returns_only_that_path() {
    let mut db = Database::open_in_memory().unwrap();

    db.insert_torrent("path1", "Torrent 1", "Torrent 1", 1024, "hash1", 1)
        .unwrap();
    db.insert_torrent("path2", "Torrent 2", "Torrent 2", 2048, "hash2", 1)
        .unwrap();
    db.insert_torrent("other", "Torrent 3", "Torrent 3", 3072, "hash3", 1)
        .unwrap();

    let torrents = db.get_torrents_by_source_path("path1").unwrap();
    assert_eq!(torrents.len(), 1);
    assert_eq!(torrents[0].name, "Torrent 1");

    let torrents = db.get_torrents_by_source_path("nonexistent").unwrap();
    assert_eq!(torrents.len(), 0);
}

#[test]
fn get_torrents_by_source_path_prefix__includes_descendants_and_matches_underscores_literally() {
    let mut db = Database::open_in_memory().unwrap();

    // Insert torrents at various source_path hierarchy levels
    db.insert_torrent("os", "Ubuntu", "ubuntu.iso.torrent", 1024, "hash1", 1)
        .unwrap();
    db.insert_torrent("os/linux", "Debian", "debian.iso.torrent", 2048, "hash2", 1)
        .unwrap();
    db.insert_torrent("os/bsd", "FreeBSD", "freebsd.iso.torrent", 3072, "hash3", 1)
        .unwrap();
    db.insert_torrent("other", "Other", "other.torrent", 4096, "hash4", 1)
        .unwrap();

    // Prefix "os" should return torrents at "os", "os/linux", "os/bsd" (3 total)
    let torrents = db.get_torrents_by_source_path_prefix("os").unwrap();
    assert_eq!(torrents.len(), 3);
    let names: Vec<&str> = torrents.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"Ubuntu"));
    assert!(names.contains(&"Debian"));
    assert!(names.contains(&"FreeBSD"));

    // Prefix "os/linux" should return only the exact match and any deeper children
    let torrents = db.get_torrents_by_source_path_prefix("os/linux").unwrap();
    assert_eq!(torrents.len(), 1);
    assert_eq!(torrents[0].name, "Debian");

    // Prefix "other" should return only "other" (no deeper children)
    let torrents = db.get_torrents_by_source_path_prefix("other").unwrap();
    assert_eq!(torrents.len(), 1);
    assert_eq!(torrents[0].name, "Other");

    // Non-existent prefix returns empty
    let torrents = db
        .get_torrents_by_source_path_prefix("nonexistent")
        .unwrap();
    assert_eq!(torrents.len(), 0);

    // LIKE metacharacters in the prefix must be matched literally, not as
    // wildcards: "a_b" must NOT match "aXb" or "aYb".
    db.insert_torrent("aXb", "Should Not Match 1", "a1.torrent", 1024, "h_1", 1)
        .unwrap();
    db.insert_torrent("a_b", "Literal Underscore", "a2.torrent", 2048, "h_2", 1)
        .unwrap();
    db.insert_torrent("a_b/sub", "Literal Child", "a3.torrent", 4096, "h_3", 1)
        .unwrap();

    let torrents = db.get_torrents_by_source_path_prefix("a_b").unwrap();
    let names: Vec<&str> = torrents.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(torrents.len(), 2);
    assert!(names.contains(&"Literal Underscore"));
    assert!(names.contains(&"Literal Child"));
    assert!(!names.contains(&"Should Not Match 1"));
}

#[test]
fn get_source_path_prefixes__returns_the_next_path_segments() {
    let mut db = Database::open_in_memory().unwrap();

    db.insert_torrent("a/b", "Torrent 1", "Torrent 1", 1024, "hash1", 1)
        .unwrap();
    db.insert_torrent("a/c", "Torrent 2", "Torrent 2", 2048, "hash2", 1)
        .unwrap();
    db.insert_torrent("d", "Torrent 3", "Torrent 3", 3072, "hash3", 1)
        .unwrap();

    let prefixes = db.get_source_path_prefixes("").unwrap();
    assert!(prefixes.contains(&"a".to_string()));
    assert!(prefixes.contains(&"d".to_string()));

    let prefixes = db.get_source_path_prefixes("a").unwrap();
    assert!(prefixes.contains(&"b".to_string()));
    assert!(prefixes.contains(&"c".to_string()));
}

#[test]
fn test_metadata_directory_structure_preserved() {
    let mut db = Database::open_in_memory().unwrap();

    db.insert_torrent(
        "anime/naruto/season1",
        "Naruto S1",
        "Naruto S1",
        1024,
        "hash1",
        1,
    )
    .unwrap();
    db.insert_torrent(
        "anime/naruto/season2",
        "Naruto S2",
        "Naruto S2",
        2048,
        "hash2",
        1,
    )
    .unwrap();
    db.insert_torrent("anime/onepiece", "One Piece", "One Piece", 3072, "hash3", 1)
        .unwrap();
    db.insert_torrent(
        "movies/scifi",
        "SciFi Movies",
        "SciFi Movies",
        4096,
        "hash4",
        1,
    )
    .unwrap();

    let root = db.get_source_path_prefixes("").unwrap();
    assert_eq!(root.len(), 2);
    assert!(root.contains(&"anime".to_string()));
    assert!(root.contains(&"movies".to_string()));

    let anime = db.get_source_path_prefixes("anime").unwrap();
    assert_eq!(anime.len(), 2);
    assert!(anime.contains(&"naruto".to_string()));
    assert!(anime.contains(&"onepiece".to_string()));

    let naruto = db.get_source_path_prefixes("anime/naruto").unwrap();
    assert_eq!(naruto.len(), 2);
    assert!(naruto.contains(&"season1".to_string()));
    assert!(naruto.contains(&"season2".to_string()));

    let onepiece = db.get_source_path_prefixes("anime/onepiece").unwrap();
    assert_eq!(onepiece.len(), 0);

    let movies = db.get_source_path_prefixes("movies").unwrap();
    assert_eq!(movies.len(), 1);
    assert!(movies.contains(&"scifi".to_string()));
}

#[test]
fn test_delete_metadata_directory() {
    let mut db = Database::open_in_memory().unwrap();

    // Create a nested directory structure
    db.insert_torrent(
        "anime/naruto/season1",
        "Naruto S1",
        "Naruto S1",
        1024,
        "hash1",
        1,
    )
    .unwrap();

    // Verify the directory structure exists
    let root = db.get_source_path_prefixes("").unwrap();
    assert!(root.contains(&"anime".to_string()));

    let anime = db.get_source_path_prefixes("anime").unwrap();
    assert!(anime.contains(&"naruto".to_string()));

    let naruto = db.get_source_path_prefixes("anime/naruto").unwrap();
    assert!(naruto.contains(&"season1".to_string()));

    // Delete a leaf directory
    db.delete_metadata_directory("anime/naruto/season1")
        .unwrap();

    // Verify the leaf directory is gone
    let naruto = db.get_source_path_prefixes("anime/naruto").unwrap();
    assert!(!naruto.contains(&"season1".to_string()));

    // Delete a parent directory - should cascade delete children
    db.delete_metadata_directory("anime").unwrap();

    // Verify parent and children are gone
    let root = db.get_source_path_prefixes("").unwrap();
    assert!(!root.contains(&"anime".to_string()));

    let anime = db.get_source_path_prefixes("anime").unwrap();
    assert!(anime.is_empty());
}

#[test]
fn get_root_files__returns_only_top_level_entries() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 3)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![
        FileEntry {
            path: "file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "dir/file3.txt".to_string(),
            size: 300,
        },
    ];

    db.insert_files(torrent_id, &files).unwrap();

    let root_files = db.get_root_files(torrent_id).unwrap();

    let mut names: Vec<&str> = root_files.iter().map(|f| f.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec!["file1.txt", "file2.txt"],
        "nested files must not appear at the torrent root"
    );
}

#[test]
fn get_torrent_directory__returns_the_named_directory_row() {
    let mut db = Database::open_in_memory().unwrap();

    let torrent_id = match db
        .insert_torrent("path1", "Test", "Test", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let files = vec![FileEntry {
        path: "dir1/file.txt".to_string(),
        size: 100,
    }];

    db.insert_files(torrent_id, &files).unwrap();

    let dir = db.get_torrent_directory(torrent_id, None, "dir1").unwrap();
    assert!(dir.is_some());
    assert_eq!(dir.unwrap().name, "dir1");
}

#[test]
fn test_insert_torrent_with_files_atomic() {
    let mut db = Database::open_in_memory().unwrap();

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "dir1/file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "dir2/file3.txt".to_string(),
            size: 300,
        },
    ];

    // Insert torrent with files atomically
    let result = db
        .insert_torrent_with_files(
            "path1",
            "Test Torrent",
            "Test Torrent.torrent",
            600,
            "hash1",
            3,
            &files,
        )
        .unwrap();

    let torrent_id = match result {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    // Verify torrent was inserted
    let torrent = db.get_torrent_by_source_path("path1").unwrap().unwrap();
    assert_eq!(torrent.name, "Test Torrent");
    assert_eq!(torrent.filename, "Test Torrent.torrent");
    assert_eq!(torrent.total_size, 600);

    // Verify files were inserted
    let db_files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert_eq!(db_files.len(), 3);

    // Verify directories were created
    let root_dirs = db
        .get_torrent_directories_by_parent(None, torrent_id)
        .unwrap();
    assert_eq!(root_dirs.len(), 2);
}

/// `insert_torrent_with_files_and_data` writes `torrent_data` in the
/// SAME transaction as the row + file tree, so a failure cannot leave a
/// `torrent_data = NULL` row behind (the old `set_torrent_data` follow-up ran
/// outside the insert transaction and could be split by a disk-full).
#[test]
fn test_insert_torrent_with_files_and_data_is_atomic() {
    let files = vec![FileEntry {
        path: "a.txt".to_string(),
        size: 10,
    }];

    // Success: torrent_data is present immediately after commit.
    let mut db = Database::open_in_memory().unwrap();
    let result = db
        .insert_torrent_with_files_and_data(
            "path1",
            "Test",
            "Test.torrent",
            10,
            "hash1",
            1,
            &files,
            b"raw-torrent-bytes",
        )
        .unwrap();
    let id = result.source_id;
    let torrent = db.get_torrent_by_id(id).unwrap().unwrap();
    assert_eq!(
        torrent.torrent_data.as_deref(),
        Some(&b"raw-torrent-bytes"[..])
    );

    // Failure: a read-only connection makes the transaction fail and roll
    // back — no torrent row (and thus no NULL-torrent_data row) survives.
    let mut db2 = Database::open_in_memory().unwrap();
    db2.conn
        .execute_batch("PRAGMA query_only = ON;")
        .expect("set query_only");
    let result = db2.insert_torrent_with_files_and_data(
        "path2",
        "Test2",
        "Test2.torrent",
        10,
        "hash2",
        1,
        &files,
        b"raw-torrent-bytes",
    );
    assert!(result.is_err(), "read-only insert must fail");
    assert!(
        db2.get_torrents_by_source_path("path2").unwrap().is_empty(),
        "no partial row may survive the failed transaction"
    );
}

#[test]
fn test_insert_torrent_with_files_populates_path() {
    let mut db = Database::open_in_memory().unwrap();

    let files = vec![
        FileEntry {
            path: "dir1/file1.txt".to_string(),
            size: 100,
        },
        FileEntry {
            path: "file2.txt".to_string(),
            size: 200,
        },
        FileEntry {
            path: "a/b/c/deep.txt".to_string(),
            size: 300,
        },
    ];

    let torrent_id = match db
        .insert_torrent_with_files("path1", "Test", "Test.torrent", 600, "hash1", 3, &files)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    let all_files = db.get_files_by_torrent_id(torrent_id).unwrap();
    assert_eq!(all_files.len(), 3);

    let file1 = all_files.iter().find(|f| f.name == "file1.txt").unwrap();
    assert_eq!(file1.path, "dir1/file1.txt");

    let file2 = all_files.iter().find(|f| f.name == "file2.txt").unwrap();
    assert_eq!(file2.path, "file2.txt");

    let deep = all_files.iter().find(|f| f.name == "deep.txt").unwrap();
    assert_eq!(deep.path, "a/b/c/deep.txt");

    // Nested file must sit under the `c` directory, not at root (directory_id != None).
    let dir_a = db
        .get_torrent_directory(torrent_id, None, "a")
        .unwrap()
        .expect("dir `a` exists");
    let dir_b = db
        .get_torrent_directory(torrent_id, Some(dir_a.id), "b")
        .unwrap()
        .expect("dir `b` exists");
    let dir_c = db
        .get_torrent_directory(torrent_id, Some(dir_b.id), "c")
        .unwrap()
        .expect("dir `c` exists");
    assert_eq!(deep.directory_id, Some(dir_c.id));
}

#[test]
fn test_insert_torrent_with_files_duplicate() {
    let mut db = Database::open_in_memory().unwrap();

    let files = vec![FileEntry {
        path: "file1.txt".to_string(),
        size: 100,
    }];

    // First insert
    let result = db
        .insert_torrent_with_files(
            "path1",
            "Test Torrent",
            "Test Torrent.torrent",
            100,
            "hash1",
            1,
            &files,
        )
        .unwrap();
    assert!(matches!(result, InsertTorrentResult::Inserted(_)));

    // Same source_path + different filename → Inserted (independent mirror)
    let result = db
        .insert_torrent_with_files(
            "path1",
            "Test Torrent 2",
            "Test Torrent 2.torrent",
            200,
            "hash1",
            1,
            &files,
        )
        .unwrap();
    assert!(matches!(result, InsertTorrentResult::Inserted(_)));

    // Same source_path + same filename → Duplicate
    let result = db
        .insert_torrent_with_files(
            "path1",
            "Test Torrent 2",
            "Test Torrent 2.torrent",
            200,
            "hash1",
            1,
            &files,
        )
        .unwrap();
    assert!(matches!(result, InsertTorrentResult::Duplicate(_)));
}

#[test]
fn rename_torrent__updates_filename_and_clears_the_old_lookup() {
    let mut db = Database::open_in_memory().unwrap();

    // Insert a torrent
    let torrent_id = match db
        .insert_torrent("path1", "Old Name", "Old Name.torrent", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    // Verify initial state
    let torrent = db
        .get_torrent_by_filename_and_source_path("Old Name.torrent", "path1")
        .unwrap()
        .unwrap();
    assert_eq!(torrent.name, "Old Name");
    assert_eq!(torrent.filename, "Old Name.torrent");

    // Rename the torrent (filename only; the info-dict name is content-scoped
    // and therefore immutable).
    db.rename_torrent(torrent_id, "New Name.torrent", "path1")
        .unwrap();

    // Verify the rename
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.name, "Old Name");
    assert_eq!(torrent.filename, "New Name.torrent");

    // Old filename lookup should return None
    let old_lookup = db
        .get_torrent_by_filename_and_source_path("Old Name.torrent", "path1")
        .unwrap();
    assert!(old_lookup.is_none());

    // New filename lookup should work
    let new_lookup = db
        .get_torrent_by_filename_and_source_path("New Name.torrent", "path1")
        .unwrap();
    assert!(new_lookup.is_some());
}

#[test]
fn rename_torrent_across_directories__moves_the_source_path() {
    let mut db = Database::open_in_memory().unwrap();

    // Insert a torrent in "path1"
    let torrent_id = match db
        .insert_torrent("path1", "MyTorrent", "MyTorrent.torrent", 1024, "hash1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("Expected Inserted"),
    };

    // Verify initial state
    let torrent = db
        .get_torrent_by_filename_and_source_path("MyTorrent.torrent", "path1")
        .unwrap()
        .unwrap();
    assert_eq!(torrent.source_path, "path1");

    // Rename and move to "path2" (cross-directory rename)
    db.rename_torrent(torrent_id, "Renamed.torrent", "path2")
        .unwrap();

    // Verify the rename and source_path update
    let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
    assert_eq!(torrent.name, "MyTorrent");
    assert_eq!(torrent.filename, "Renamed.torrent");
    assert_eq!(torrent.source_path, "path2");

    // Old location lookup should return None
    let old_lookup = db
        .get_torrent_by_filename_and_source_path("MyTorrent.torrent", "path1")
        .unwrap();
    assert!(old_lookup.is_none());

    // New location lookup should work
    let new_lookup = db
        .get_torrent_by_filename_and_source_path("Renamed.torrent", "path2")
        .unwrap();
    assert!(new_lookup.is_some());
}

#[test]
fn rename_metadata_directory__renames_descendants_and_repoints_source_paths() {
    let mut db = Database::open_in_memory().unwrap();

    // Create metadata directories: "movies" and "movies/action"
    db.ensure_metadata_directories("movies/action").unwrap();

    // Insert a torrent in "movies/action"
    db.insert_torrent(
        "movies/action",
        "DieHard",
        "DieHard.torrent",
        1024,
        "hash1",
        1,
    )
    .unwrap();

    // Rename "movies" -> "films"
    db.rename_metadata_directory("movies", "films", "films")
        .unwrap();

    // Verify directory was renamed
    let dirs = db.get_all_metadata_directories().unwrap();
    let dir_paths: Vec<&str> = dirs.iter().map(|(_, _, _, p)| p.as_str()).collect();
    assert!(dir_paths.contains(&"films"));
    assert!(dir_paths.contains(&"films/action"));
    assert!(!dir_paths.contains(&"movies"));
    assert!(!dir_paths.contains(&"movies/action"));

    // Verify torrent source_path was updated
    let torrent = db.get_torrent_by_id(1).unwrap().unwrap();
    assert_eq!(torrent.source_path, "films/action");
}

#[test]
fn rename_metadata_directory_flat__renames_the_directory_and_source_path() {
    let mut db = Database::open_in_memory().unwrap();

    // Create metadata directory "old_dir"
    db.ensure_metadata_directories("old_dir").unwrap();

    // Insert a torrent in "old_dir"
    db.insert_torrent("old_dir", "MyTorrent", "MyTorrent.torrent", 512, "hash2", 1)
        .unwrap();

    // Rename "old_dir" -> "new_dir"
    db.rename_metadata_directory("old_dir", "new_dir", "new_dir")
        .unwrap();

    // Verify directory renamed
    let dirs = db.get_all_metadata_directories().unwrap();
    let dir_paths: Vec<&str> = dirs.iter().map(|(_, _, _, p)| p.as_str()).collect();
    assert!(dir_paths.contains(&"new_dir"));
    assert!(!dir_paths.contains(&"old_dir"));

    // Verify torrent source_path updated
    let torrent = db.get_torrent_by_id(1).unwrap().unwrap();
    assert_eq!(torrent.source_path, "new_dir");
}

#[test]
fn test_rename_metadata_directory_persists() {
    let temp_dir = TempDir::new().expect("Failed to create temp dir");
    let db_path = temp_dir.path().join("test.db");

    // Create, insert, rename, and close
    {
        let mut db = Database::open(&db_path).unwrap();
        db.ensure_metadata_directories("alpha").unwrap();
        db.insert_torrent("alpha", "Test", "Test.torrent", 100, "h1", 1)
            .unwrap();
        db.rename_metadata_directory("alpha", "beta", "beta")
            .unwrap();
    }

    // Reopen and verify persistence
    {
        let db = Database::open(&db_path).unwrap();
        let dirs = db.get_all_metadata_directories().unwrap();
        let dir_paths: Vec<&str> = dirs.iter().map(|(_, _, _, p)| p.as_str()).collect();
        assert!(dir_paths.contains(&"beta"));
        assert!(!dir_paths.contains(&"alpha"));

        let torrent = db.get_torrent_by_id(1).unwrap().unwrap();
        assert_eq!(torrent.source_path, "beta");
    }
}

#[test]
fn rename_metadata_directory_parent__repoints_every_nested_torrent() {
    let mut db = Database::open_in_memory().unwrap();

    // Create "a/b" and "a/c"
    db.ensure_metadata_directories("a/b").unwrap();
    db.ensure_metadata_directories("a/c").unwrap();

    // Insert torrents in different subdirs
    db.insert_torrent("a/b", "T1", "T1.torrent", 100, "h1", 1)
        .unwrap();
    db.insert_torrent("a/c", "T2", "T2.torrent", 200, "h2", 1)
        .unwrap();

    // Rename "a" -> "z"
    db.rename_metadata_directory("a", "z", "z").unwrap();

    // Both torrents should have updated source_paths
    let t1 = db.get_torrent_by_id(1).unwrap().unwrap();
    assert_eq!(t1.source_path, "z/b");
    let t2 = db.get_torrent_by_id(2).unwrap().unwrap();
    assert_eq!(t2.source_path, "z/c");
}

#[test]
fn rename_metadata_directory__treats_an_underscore_literally() {
    let mut db = Database::open_in_memory().unwrap();

    // Create "a_b/c" and "aXb/d" — the underscore in "a_b" must be literal,
    // not a LIKE wildcard matching "aXb".
    db.ensure_metadata_directories("a_b/c").unwrap();
    db.ensure_metadata_directories("aXb/d").unwrap();
    db.insert_torrent("a_b/c", "T1", "T1.torrent", 100, "h1", 1)
        .unwrap();
    db.insert_torrent("aXb/d", "T2", "T2.torrent", 200, "h2", 1)
        .unwrap();

    // Rename "a_b" -> "a_b_new" must NOT touch "aXb/d".
    db.rename_metadata_directory("a_b", "a_b_new", "a_b_new")
        .unwrap();

    let t1 = db.get_torrent_by_id(1).unwrap().unwrap();
    assert_eq!(t1.source_path, "a_b_new/c");
    let t2 = db.get_torrent_by_id(2).unwrap().unwrap();
    assert_eq!(t2.source_path, "aXb/d");
}

/// A move across parents must repoint the directory's `parent_id`: the
/// `data/` projection enumerates a directory's children by that column, so a
/// stale link leaves the moved subtree listed under its old location (and
/// restores it there on remount).  Persisted, so the reading side is checked
/// on a reopened database.
#[test]
fn test_rename_metadata_directory_across_parents_reparents() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");

    {
        let mut db = Database::open(&db_path).unwrap();
        db.ensure_metadata_directories("a/tree/sub").unwrap();
        db.ensure_metadata_directories("b").unwrap();
        // Direct child: matched by the exact-path update.
        db.insert_torrent("a/tree", "T1", "T1.torrent", 100, "h1", 1)
            .unwrap();
        // Subtree: matched by the prefix update.
        db.insert_torrent("a/tree/sub", "T2", "T2.torrent", 200, "h2", 1)
            .unwrap();

        // The old parent owns the moved directory before the move.
        assert_eq!(db.get_source_path_prefixes("a").unwrap(), vec!["tree"]);

        db.rename_metadata_directory("a/tree", "tree", "b/tree")
            .unwrap();

        // Both parents reflect the move immediately, and the directory's own
        // listing is unchanged (C-3.3.6).
        assert!(
            db.get_source_path_prefixes("a").unwrap().is_empty(),
            "the old parent must no longer list the moved directory"
        );
        assert_eq!(db.get_source_path_prefixes("b").unwrap(), vec!["tree"]);
        assert_eq!(
            db.get_source_path_prefixes("b/tree").unwrap(),
            vec!["sub"],
            "the moved directory must keep its own children"
        );

        // Moving back to the root clears the parent link again.  The emptied
        // parents keep their own rows — only `rmdir` deletes a directory.
        db.rename_metadata_directory("b/tree", "tree", "tree")
            .unwrap();
        assert!(db.get_source_path_prefixes("b").unwrap().is_empty());
        assert_eq!(
            db.get_source_path_prefixes("").unwrap(),
            vec!["a", "b", "tree"]
        );
    }

    let db = Database::open(&db_path).unwrap();
    assert_eq!(
        db.get_source_path_prefixes("").unwrap(),
        vec!["a", "b", "tree"],
        "the parent link must survive a reopen"
    );
    assert_eq!(db.get_source_path_prefixes("tree").unwrap(), vec!["sub"]);
    assert_eq!(
        db.get_torrent_by_source_path("tree").unwrap().unwrap().name,
        "T1"
    );
    assert_eq!(
        db.get_torrent_by_source_path("tree/sub")
            .unwrap()
            .unwrap()
            .name,
        "T2"
    );
}

#[test]
fn test_migrate_v5_preserves_child_data() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");

    // Create a v4 database with pre-existing data (torrent + files + directories)
    let torrent_id = {
        let mut db = Database::open(&db_path).unwrap();

        let files = vec![
            FileEntry {
                path: "dir1/file1.txt".to_string(),
                size: 100,
            },
            FileEntry {
                path: "file2.txt".to_string(),
                size: 200,
            },
        ];

        let result = db
            .insert_torrent_with_files("music", "Album", "Album.torrent", 300, "abc123", 2, &files)
            .unwrap();
        match result {
            InsertTorrentResult::Inserted(id) => id,
            _ => panic!("Expected Inserted"),
        }
    };

    // Re-open: triggers all migrations including v5
    {
        let db = Database::open(&db_path).unwrap();

        // Verify torrent survived migration
        let torrent = db.get_torrent_by_id(torrent_id).unwrap().unwrap();
        assert_eq!(torrent.name, "Album");
        assert_eq!(torrent.source_path, "music");

        // Verify child data preserved (was NOT cascade-deleted by DROP TABLE)
        let files = db.get_files_by_torrent_id(torrent_id).unwrap();
        assert_eq!(files.len(), 2, "torrent_files should survive v5 migration");

        let dirs = db
            .get_torrent_directories_by_parent(None, torrent_id)
            .unwrap();
        assert_eq!(
            dirs.len(),
            1,
            "torrent_directories should survive v5 migration"
        );
    }
}

#[test]
fn test_migrate_v5_dedup_conflicting_rows() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");

    // Build a v4 database manually so the new UNIQUE(source_path, filename)
    // is NOT yet active. Then insert two rows with same (source_path, filename)
    // but different info_hash — legal under old UNIQUE(info_hash, source_path).
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        Database::migrate_v1(&conn).unwrap();
        // v1 already includes v2 columns (file_count, status, etc.)
        Database::migrate_v3(&conn).unwrap();
        Database::migrate_v4(&conn).unwrap();
        conn.pragma_update(None, "user_version", 4).unwrap();

        conn.execute(
                    "INSERT INTO torrents (info_hash, name, total_size, file_count, status, source_path, filename)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    rusqlite::params!["hash1", "Torrent Old", 100i64, 1i64, "pending", "a", "T.torrent"],
                ).unwrap();

        conn.execute(
                    "INSERT INTO torrents (info_hash, name, total_size, file_count, status, source_path, filename)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    rusqlite::params!["hash2", "Torrent New", 200i64, 1i64, "pending", "a", "T.torrent"],
                ).unwrap();
    }

    // Re-open via Database::open — triggers v5 migration, must dedup and succeed
    {
        let db = Database::open(&db_path).unwrap();

        let torrents = db.get_torrents_by_source_path("a").unwrap();
        assert_eq!(
            torrents.len(),
            1,
            "dedup should keep one row per (source_path, filename)"
        );
        assert_eq!(
            torrents[0].info_hash, "hash2",
            "should keep the later row (MAX id)"
        );
        assert_eq!(torrents[0].name, "Torrent New");
    }
}

#[test]
fn test_migrate_v5_cleans_orphaned_child_rows() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");

    // Build a v4 database manually with two rows sharing (source_path, filename)
    // but different info_hash (legal under old UNIQUE(info_hash, source_path)).
    // Attach child rows to BOTH torrents so the non-retained one becomes an orphan.
    let orphan_id;
    let survivor_id;
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        Database::migrate_v1(&conn).unwrap();
        Database::migrate_v3(&conn).unwrap();
        Database::migrate_v4(&conn).unwrap();
        conn.pragma_update(None, "user_version", 4).unwrap();

        conn.execute(
            "INSERT INTO torrents (info_hash, name, total_size, file_count, status, source_path, filename)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params!["hash1", "Old", 100i64, 1i64, "pending", "a", "T.torrent"],
        ).unwrap();
        orphan_id = conn.last_insert_rowid();

        conn.execute(
            "INSERT INTO torrents (info_hash, name, total_size, file_count, status, source_path, filename)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params!["hash2", "New", 200i64, 1i64, "pending", "a", "T.torrent"],
        ).unwrap();
        survivor_id = conn.last_insert_rowid();

        // Child rows for the orphaned torrent
        conn.execute(
            "INSERT INTO torrent_directories (torrent_id, parent_id, name) VALUES (?1, NULL, 'dir_old')",
            rusqlite::params![orphan_id],
        ).unwrap();
        let old_dir_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO torrent_files (torrent_id, directory_id, name, size) VALUES (?1, ?2, 'f_old', 10)",
            rusqlite::params![orphan_id, old_dir_id],
        ).unwrap();
        conn.execute(
            "INSERT INTO directory_closure (ancestor_id, descendant_id, depth) VALUES (?1, ?1, 0)",
            rusqlite::params![old_dir_id],
        )
        .unwrap();

        // Child rows for the surviving torrent
        conn.execute(
            "INSERT INTO torrent_directories (torrent_id, parent_id, name) VALUES (?1, NULL, 'dir_new')",
            rusqlite::params![survivor_id],
        ).unwrap();
        let new_dir_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO torrent_files (torrent_id, directory_id, name, size) VALUES (?1, ?2, 'f_new', 20)",
            rusqlite::params![survivor_id, new_dir_id],
        ).unwrap();
        conn.execute(
            "INSERT INTO directory_closure (ancestor_id, descendant_id, depth) VALUES (?1, ?1, 0)",
            rusqlite::params![new_dir_id],
        )
        .unwrap();
    }

    // Re-open: v5 dedup + v6 split must delete the orphan's child rows and
    // leave exactly one source entry carrying the survivor's content.
    {
        let db = Database::open(&db_path).unwrap();

        let torrents = db.get_torrents_by_source_path("a").unwrap();
        assert_eq!(torrents.len(), 1, "dedup should keep one source entry");
        assert_eq!(
            torrents[0].info_hash, "hash2",
            "keeps the later row (MAX id)"
        );
        let source_id = torrents[0].id;

        // Survivor's child rows intact.
        let files = db.get_files_by_torrent_id(source_id).unwrap();
        assert_eq!(files.len(), 1, "survivor files preserved");
        assert_eq!(files[0].name, "f_new");

        let dirs = db
            .get_torrent_directories_by_parent(None, source_id)
            .unwrap();
        assert_eq!(dirs.len(), 1, "survivor directories preserved");
        assert_eq!(dirs[0].name, "dir_new");

        // Orphan's file ("f_old") is gone.
        assert!(
            !files.iter().any(|f| f.name == "f_old"),
            "orphan files cleaned up"
        );

        // directory_closure: no rows referencing the orphan's directory id.
        let conn = &db.conn;
        let dangling: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM directory_closure WHERE ancestor_id IN (
                    SELECT id FROM torrent_directories WHERE name = 'dir_old'
                ) OR descendant_id IN (
                    SELECT id FROM torrent_directories WHERE name = 'dir_old'
                )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(dangling, 0, "orphan directory_closure rows cleaned up");
    }
}

/// Renaming a directory whose name contains non-ASCII characters must rewrite
/// the descendant paths by character position: the old code cut with the Rust
/// byte length, so `电影/子目录` became `films/` + a truncated suffix and the
/// database (the restart-time truth) kept the wrong projection path.
#[test]
fn test_rename_metadata_directory_non_ascii_prefix_keeps_suffix() {
    let mut db = Database::open_in_memory().unwrap();

    db.ensure_metadata_directories("电影/子目录").unwrap();
    db.insert_torrent("电影", "Top", "top.torrent", 100, "h-top", 1)
        .unwrap();
    db.insert_torrent(
        "电影/子目录",
        "Nested",
        "nested.torrent",
        200,
        "h-nested",
        1,
    )
    .unwrap();

    db.rename_metadata_directory("电影", "films", "films")
        .unwrap();

    let dir_paths: Vec<String> = db
        .get_all_metadata_directories()
        .unwrap()
        .into_iter()
        .map(|(_, _, _, path)| path)
        .collect();
    assert!(
        dir_paths.contains(&"films".to_string()),
        "the renamed directory itself must keep its path, got {dir_paths:?}"
    );
    assert!(
        dir_paths.contains(&"films/子目录".to_string()),
        "the child directory must keep its non-ASCII suffix, got {dir_paths:?}"
    );
    assert!(
        !dir_paths.iter().any(|path| path.contains("电影")),
        "no path may keep the old prefix, got {dir_paths:?}"
    );

    let top = db
        .get_torrent_by_filename_and_source_path("top.torrent", "films")
        .unwrap();
    assert!(
        top.is_some(),
        "the exact source_path must follow the rename"
    );
    let nested = db
        .get_torrent_by_filename_and_source_path("nested.torrent", "films/子目录")
        .unwrap();
    assert!(
        nested.is_some(),
        "the descendant source_path must follow the rename intact"
    );
}

/// `LIKE` is case-insensitive for ASCII, so renaming `movies` used to rewrite
/// `Movies/...` too. The prefix match must be case-sensitive.
#[test]
fn test_rename_metadata_directory_case_variant_prefix_untouched() {
    let mut db = Database::open_in_memory().unwrap();

    db.ensure_metadata_directories("movies/sub").unwrap();
    db.ensure_metadata_directories("Movies/other").unwrap();
    db.insert_torrent("movies/sub", "Lower", "lower.torrent", 100, "h-lower", 1)
        .unwrap();
    db.insert_torrent("Movies/other", "Upper", "upper.torrent", 200, "h-upper", 1)
        .unwrap();

    db.rename_metadata_directory("movies", "films", "films")
        .unwrap();

    let lower = db
        .get_torrent_by_filename_and_source_path("lower.torrent", "films/sub")
        .unwrap();
    assert!(lower.is_some(), "the renamed subtree must follow `movies`");
    let upper = db
        .get_torrent_by_filename_and_source_path("upper.torrent", "Movies/other")
        .unwrap();
    assert!(
        upper.is_some(),
        "a case-variant sibling (`Movies/`) must not be rewritten by renaming `movies`"
    );

    let dir_paths: Vec<String> = db
        .get_all_metadata_directories()
        .unwrap()
        .into_iter()
        .map(|(_, _, _, path)| path)
        .collect();
    assert!(dir_paths.contains(&"Movies/other".to_string()));
}

/// `Database::open` must survive a database whose migration body committed but
/// whose `user_version` write was lost (the old code wrote it after the
/// transaction): re-running the rebuilt-schema migration used to fail on
/// columns that no longer exist, making every later start exit 1.
#[test]
fn test_reopen_after_lost_user_version_succeeds_and_keeps_data() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("lost-version.db");

    {
        let mut db = Database::open(&db_path).unwrap();
        db.insert_torrent("shelf", "Kept", "kept.torrent", 100, "h-kept", 1)
            .unwrap();
    }

    // Simulate the crash: the v6/v7 schema is in place, the stamp says v5.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "user_version", 5).unwrap();
    }

    let db =
        Database::open(&db_path).expect("reopening after a lost user_version stamp must succeed");
    let version: i64 = db
        .conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(
        version, 7,
        "the stamp must be repaired to the current schema"
    );

    let torrent = db
        .get_torrent_by_filename_and_source_path("kept.torrent", "shelf")
        .unwrap()
        .expect("the row inserted before the simulated crash must survive");
    assert_eq!(torrent.info_hash, "h-kept");
}

/// `Database` implements `TorrentRepository` and `FileRepository` by
/// delegating to its inherent operations. Call every trait method through
/// the trait (UFCS) so a missing or mis-wired delegation fails here
/// instead of only in a caller that happens to use the trait object.
#[test]
fn repository_traits__delegate_every_operation_to_the_database() {
    use crate::domain::repository::{FileRepository, TorrentRepository};

    let mut db = Database::open_in_memory().unwrap();
    let files = vec![
        FileEntry {
            path: "name/a.bin".to_string(),
            size: 4,
        },
        FileEntry {
            path: "name/b.bin".to_string(),
            size: 6,
        },
        FileEntry {
            path: "c.bin".to_string(),
            size: 2,
        },
    ];
    let id = match TorrentRepository::insert_torrent_with_files(
        &mut db,
        "",
        "name",
        "n.torrent",
        12,
        "hash-repository",
        3,
        &files,
    )
    .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    TorrentRepository::set_torrent_data(&mut db, id, b"torrent-bytes").unwrap();
    TorrentRepository::set_resume_data(&mut db, id, b"resume-bytes").unwrap();
    TorrentRepository::set_torrent_status(&mut db, id, &TorrentStatus::Seeding).unwrap();
    let stored = TorrentRepository::get_torrent_by_id(&db, id)
        .unwrap()
        .expect("row exists");
    assert_eq!(
        stored.torrent_data.as_deref(),
        Some(&b"torrent-bytes"[..]),
        "set_torrent_data must persist the bytes it was given"
    );
    assert_eq!(
        stored.resume_data.as_deref(),
        Some(&b"resume-bytes"[..]),
        "set_resume_data must persist the bytes it was given"
    );
    assert_eq!(
        stored.status,
        TorrentStatus::Seeding,
        "set_torrent_status must persist the requested status"
    );

    assert!(TorrentRepository::get_torrent_by_id(&db, id)
        .unwrap()
        .is_some());
    assert!(TorrentRepository::get_torrent_by_source_path(&db, "")
        .unwrap()
        .is_some());
    assert!(
        TorrentRepository::get_torrent_by_info_hash(&db, "hash-repository")
            .unwrap()
            .is_some()
    );
    assert!(
        TorrentRepository::get_torrent_by_filename_and_source_path(&db, "n.torrent", "")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        TorrentRepository::get_torrent_id_by_name_and_source_path(&db, "name", "").unwrap(),
        Some(id)
    );
    assert_eq!(TorrentRepository::get_all_torrents(&db).unwrap().len(), 1);
    assert_eq!(
        TorrentRepository::get_torrents_by_status(&db, &TorrentStatus::Seeding)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        TorrentRepository::get_torrents_by_source_path(&db, "")
            .unwrap()
            .len(),
        1
    );
    let (_, _, seeding, _, total) = TorrentRepository::get_torrent_counts_by_status(&db).unwrap();
    assert!(seeding >= 1 && total >= 1);
    assert_eq!(
        TorrentRepository::get_torrents_by_infohash(&db, "hash-repository")
            .unwrap()
            .len(),
        1
    );

    // File and metadata-directory operations.
    let files_by_id = FileRepository::get_files_by_torrent_id(&db, id).unwrap();
    assert_eq!(files_by_id.len(), 3);
    let root_files = FileRepository::get_root_files(&db, id).unwrap();
    assert_eq!(
        root_files.len(),
        1,
        "the flat root-level file must be listed"
    );
    assert_eq!(root_files[0].name, "c.bin");
    assert_eq!(root_files[0].path, "c.bin");
    assert_eq!(root_files[0].size, 2);
    let root_dirs = FileRepository::get_torrent_directories_by_parent(&db, None, id).unwrap();
    let root = root_dirs.first().expect("the torrent root directory");
    assert_eq!(
        FileRepository::get_files_in_directory(&db, root.id)
            .unwrap()
            .len(),
        2
    );
    assert!(
        FileRepository::get_torrent_file_by_name(&db, id, Some(root.id), "b.bin")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        FileRepository::get_all_files_under_directory(&db, root.id)
            .unwrap()
            .len(),
        2
    );
    assert!(FileRepository::get_file_by_path(&db, id, "name/b.bin")
        .unwrap()
        .is_some());
    assert!(
        FileRepository::get_file_by_path(&db, id, "c.bin")
            .unwrap()
            .is_some(),
        "a root-level file must resolve by its own path"
    );
    assert!(FileRepository::get_subdirectory_ids(&db, root.id)
        .unwrap()
        .is_empty());
    assert!(FileRepository::get_torrent_directory(&db, id, None, "name")
        .unwrap()
        .is_some());
    assert!(FileRepository::get_torrent_directory_by_id(&db, root.id)
        .unwrap()
        .is_some());

    FileRepository::ensure_metadata_directories(&mut db, "shelf/deep").unwrap();
    let directories = FileRepository::get_all_metadata_directories(&db).unwrap();
    assert!(
        directories
            .iter()
            .any(|(_, _, name, path)| name == "deep" && path == "shelf/deep"),
        "ensure_metadata_directories must create the named row: {directories:?}"
    );
    assert_eq!(
        FileRepository::get_source_path_prefixes(&db, "shelf").unwrap(),
        vec!["deep".to_string()]
    );
    FileRepository::rename_metadata_directory(&mut db, "shelf/deep", "renamed", "shelf/renamed")
        .unwrap();
    let directories = FileRepository::get_all_metadata_directories(&db).unwrap();
    assert!(
        !directories
            .iter()
            .any(|(_, _, _, path)| path == "shelf/deep"),
        "the old metadata path must be gone: {directories:?}"
    );
    assert!(
        directories
            .iter()
            .any(|(_, _, name, path)| name == "renamed" && path == "shelf/renamed"),
        "the renamed metadata row must exist: {directories:?}"
    );
    FileRepository::delete_metadata_directory(&mut db, "shelf/renamed").unwrap();
    assert!(
        !FileRepository::get_all_metadata_directories(&db)
            .unwrap()
            .iter()
            .any(|(_, _, _, path)| path == "shelf/renamed"),
        "delete_metadata_directory must remove the row"
    );

    // A second torrent inserted without files covers the plain trait
    // insert and `insert_files`, then the mutating torrent operations.
    let id2 = match TorrentRepository::insert_torrent(
        &mut db,
        "src2",
        "second",
        "second.torrent",
        3,
        "hash-repository-2",
        1,
    )
    .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    FileRepository::insert_files(
        &mut db,
        id2,
        &[FileEntry {
            path: "c.bin".to_string(),
            size: 3,
        }],
    )
    .unwrap();
    let id2_files = FileRepository::get_files_by_torrent_id(&db, id2).unwrap();
    assert_eq!(id2_files.len(), 1);
    assert_eq!(id2_files[0].path, "c.bin");
    TorrentRepository::rename_torrent(&mut db, id2, "renamed.torrent", "src3").unwrap();
    let renamed = TorrentRepository::get_torrent_by_id(&db, id2)
        .unwrap()
        .expect("the renamed row must survive");
    assert_eq!(renamed.filename, "renamed.torrent");
    assert_eq!(renamed.source_path, "src3");
    assert!(
        TorrentRepository::get_torrent_by_filename_and_source_path(&db, "second.torrent", "src2")
            .unwrap()
            .is_none(),
        "the old filename/source pair must no longer resolve"
    );
    TorrentRepository::delete_torrent(&mut db, id2).unwrap();
    assert!(
        TorrentRepository::get_torrent_by_id(&db, id2)
            .unwrap()
            .is_none(),
        "delete_torrent must remove the row"
    );
    assert!(
        FileRepository::get_files_by_torrent_id(&db, id2)
            .unwrap()
            .is_empty(),
        "delete_torrent must remove the torrent's files"
    );
}

/// A database from the oldest schema (`user_version = 1`, before the v2
/// columns) must upgrade through v2..v7 in one `open`, keep its torrent and
/// child rows, and end at the current schema with the v7 lookup indexes.
#[test]
fn open_v1_database__upgrades_through_every_version_and_keeps_rows() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("legacy-v1.db");

    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=ON;

             CREATE TABLE torrents (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 info_hash TEXT NOT NULL,
                 name TEXT NOT NULL,
                 total_size INTEGER NOT NULL,
                 source_path TEXT NOT NULL DEFAULT '',
                 created_at DATETIME NOT NULL DEFAULT (datetime('now')),
                 UNIQUE(info_hash, source_path)
             );

             CREATE TABLE torrent_directories (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 torrent_id INTEGER NOT NULL,
                 parent_id INTEGER,
                 name TEXT NOT NULL,
                 FOREIGN KEY (torrent_id) REFERENCES torrents(id) ON DELETE CASCADE,
                 FOREIGN KEY (parent_id) REFERENCES torrent_directories(id) ON DELETE CASCADE
             );

             CREATE TABLE directory_closure (
                 ancestor_id INTEGER NOT NULL,
                 descendant_id INTEGER NOT NULL,
                 depth INTEGER NOT NULL,
                 PRIMARY KEY (ancestor_id, descendant_id)
             );

             CREATE TABLE torrent_files (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 torrent_id INTEGER NOT NULL,
                 directory_id INTEGER,
                name TEXT NOT NULL,
                size INTEGER NOT NULL,
                piece_start INTEGER,
                piece_end INTEGER,
                 FOREIGN KEY (torrent_id) REFERENCES torrents(id) ON DELETE CASCADE,
                 FOREIGN KEY (directory_id) REFERENCES torrent_directories(id) ON DELETE CASCADE
             );

             INSERT INTO torrents (info_hash, name, total_size, source_path)
                 VALUES ('h-legacy', 'Legacy', 300, 'legacy');
             INSERT INTO torrent_directories (torrent_id, parent_id, name)
                 VALUES (1, NULL, 'dir');
             INSERT INTO torrent_files (torrent_id, directory_id, name, size)
                 VALUES (1, 1, 'payload.bin', 300);
             INSERT INTO directory_closure (ancestor_id, descendant_id, depth)
                 VALUES (1, 1, 0);
             PRAGMA user_version = 1;",
        )
        .unwrap();
    }

    let db = Database::open(&path).unwrap();

    let version: i64 = db
        .conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 7);

    let torrent = db.get_torrent_by_source_path("legacy").unwrap().unwrap();
    assert_eq!(torrent.name, "Legacy");
    assert_eq!(
        torrent.filename, "Legacy",
        "v4 must seed filename from name"
    );
    assert_eq!(torrent.info_hash, "h-legacy");
    assert_eq!(torrent.total_size, 300);
    assert_eq!(torrent.file_count, 1, "v2 default file_count");
    assert_eq!(torrent.status, TorrentStatus::Pending, "v2 default status");
    assert!(torrent.torrent_data.is_none());
    assert!(torrent.resume_data.is_none());

    let source_id = torrent.id;
    let files = db.get_files_by_torrent_id(source_id).unwrap();
    assert_eq!(files.len(), 1, "the legacy file row must survive");
    assert_eq!(files[0].name, "payload.bin");
    assert_eq!(files[0].size, 300);
    assert_eq!(files[0].directory_id, Some(1));

    let dirs = db
        .get_torrent_directories_by_parent(None, source_id)
        .unwrap();
    assert_eq!(dirs.len(), 1, "the legacy directory row must survive");
    assert_eq!(dirs[0].name, "dir");

    let closure_rows: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM directory_closure", [], |r| r.get(0))
        .unwrap();
    assert_eq!(closure_rows, 1, "the legacy closure row must survive");

    for index in [
        "idx_torrent_files_dir_name",
        "idx_torrent_dirs_torrent_parent_name",
        "idx_torrents_content_hash",
        "idx_torrent_sources_source_path",
    ] {
        assert!(index_exists(&db.conn, index), "missing {index}");
    }
    assert_eq!(
        db.get_source_path_prefixes("").unwrap(),
        vec!["legacy".to_string()],
        "the v3 metadata backfill must create the legacy source directory"
    );
}

/// Build a `user_version = 5` database (content rows carry `filename` and the
/// merged `(source_path, filename)` uniqueness) for raw v6 fixtures.
fn build_v5_database(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
    Database::migrate_v1(&conn).unwrap();
    Database::migrate_v3(&conn).unwrap();
    Database::migrate_v4(&conn).unwrap();
    conn.pragma_update(None, "user_version", 4).unwrap();
    Database::migrate_v5(&conn).unwrap();
    conn
}

/// v6 must fold torrent rows with identical `.torrent` bytes into one content
/// row, keep one source row per (source_path, filename), and retain the
/// canonical (lowest-id) row's download state and file tree.
#[test]
fn migrate_v6__collapses_identical_bytes_and_keeps_lowest_id_state_and_files() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("v5-dedup.db");

    {
        let conn = build_v5_database(&path);
        conn.execute(
            "INSERT INTO torrents (info_hash, name, total_size, file_count, status,
                 source_path, torrent_data, resume_data, created_at, filename)
             VALUES ('h1', 'First', 100, 1, 'seeding', 'alpha',
                 CAST('identical-bytes' AS BLOB), CAST('resume-first' AS BLOB), '2020-01-01 00:00:00', 'first.torrent')",
            [],
        )
        .unwrap();
        let first_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO torrents (info_hash, name, total_size, file_count, status,
                 source_path, torrent_data, resume_data, created_at, filename)
             VALUES ('h1', 'Second', 100, 1, 'seeding', 'beta',
                 CAST('identical-bytes' AS BLOB), CAST('resume-second' AS BLOB), '2021-01-01 00:00:00', 'second.torrent')",
            [],
        )
        .unwrap();
        let second_id = conn.last_insert_rowid();

        for (torrent_id, dir_name, file_name) in [
            (first_id, "first-dir", "first.bin"),
            (second_id, "second-dir", "second.bin"),
        ] {
            conn.execute(
                "INSERT INTO torrent_directories (torrent_id, parent_id, name) VALUES (?1, NULL, ?2)",
                rusqlite::params![torrent_id, dir_name],
            )
            .unwrap();
            let dir_id = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO torrent_files (torrent_id, directory_id, name, size) VALUES (?1, ?2, ?3, 10)",
                rusqlite::params![torrent_id, dir_id, file_name],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO directory_closure (ancestor_id, descendant_id, depth) VALUES (?1, ?1, 0)",
                rusqlite::params![dir_id],
            )
            .unwrap();
        }
    }

    let db = Database::open(&path).unwrap();

    let first = db
        .get_torrent_by_filename_and_source_path("first.torrent", "alpha")
        .unwrap()
        .unwrap();
    let second = db
        .get_torrent_by_filename_and_source_path("second.torrent", "beta")
        .unwrap()
        .unwrap();
    assert_eq!(
        first.torrent_id, second.torrent_id,
        "identical bytes must share one content row"
    );
    assert_ne!(first.id, second.id, "each source path keeps its own entry");
    assert_eq!(
        first.resume_data.as_deref(),
        Some(&b"resume-first"[..]),
        "the canonical (lowest-id) content state must be kept"
    );
    assert_eq!(
        second.created_at, "2020-01-01 00:00:00",
        "both sources must see the canonical content row"
    );

    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_count, 1);
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 2);
    let content_hash: String = db
        .conn
        .query_row("SELECT content_hash FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_hash, content_hash_of(b"identical-bytes"));

    let shared_files = db.get_files_by_torrent_id(second.id).unwrap();
    assert_eq!(
        shared_files.len(),
        1,
        "collapsed content keeps one file list"
    );
    assert_eq!(shared_files[0].name, "first.bin");
    let shared_dirs = db
        .get_torrent_directories_by_parent(None, second.id)
        .unwrap();
    assert_eq!(shared_dirs.len(), 1);
    assert_eq!(shared_dirs[0].name, "first-dir");

    let closure_rows: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM directory_closure", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        closure_rows, 1,
        "the collapsed duplicate's directory closure rows must be deleted"
    );
    assert!(index_exists(&db.conn, "idx_torrent_sources_source_path"));
}

/// Rows without raw bytes cannot be deduplicated by content hash, so v6 must
/// keep each as its own content row and keep each source's file list apart.
#[test]
fn migrate_v6__keeps_null_data_rows_as_distinct_contents() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("v5-null-data.db");

    {
        let conn = build_v5_database(&path);
        for (source_path, filename, dir_name, file_name) in [
            ("alpha", "alpha.torrent", "alpha-dir", "alpha.bin"),
            ("beta", "beta.torrent", "beta-dir", "beta.bin"),
        ] {
            conn.execute(
                "INSERT INTO torrents (info_hash, name, total_size, file_count, status,
                     source_path, torrent_data, resume_data, created_at, filename)
                 VALUES ('h-null', 'Null', 50, 1, 'pending', ?1, NULL, NULL,
                     '2022-02-02 00:00:00', ?2)",
                rusqlite::params![source_path, filename],
            )
            .unwrap();
            let torrent_id = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO torrent_directories (torrent_id, parent_id, name) VALUES (?1, NULL, ?2)",
                rusqlite::params![torrent_id, dir_name],
            )
            .unwrap();
            let dir_id = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO torrent_files (torrent_id, directory_id, name, size) VALUES (?1, ?2, ?3, 25)",
                rusqlite::params![torrent_id, dir_id, file_name],
            )
            .unwrap();
        }
    }

    let db = Database::open(&path).unwrap();

    let alpha = db
        .get_torrent_by_filename_and_source_path("alpha.torrent", "alpha")
        .unwrap()
        .unwrap();
    let beta = db
        .get_torrent_by_filename_and_source_path("beta.torrent", "beta")
        .unwrap()
        .unwrap();
    assert_ne!(
        alpha.torrent_id, beta.torrent_id,
        "rows without bytes must not collapse into one content row"
    );
    assert!(alpha.torrent_data.is_none());
    assert!(beta.torrent_data.is_none());

    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_count, 2);
    let hashed_rows: i64 = db
        .conn
        .query_row(
            "SELECT COUNT(*) FROM torrents WHERE content_hash = ''",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(hashed_rows, 2, "NULL data rows get an empty content hash");

    let alpha_files = db.get_files_by_torrent_id(alpha.id).unwrap();
    assert_eq!(alpha_files.len(), 1);
    assert_eq!(alpha_files[0].name, "alpha.bin");
    let beta_files = db.get_files_by_torrent_id(beta.id).unwrap();
    assert_eq!(beta_files.len(), 1);
    assert_eq!(beta_files[0].name, "beta.bin");
}

/// A metadata tree lost from the state database (but still implied by the
/// persisted source paths) must be rebuilt on demand.
#[test]
fn rebuild_metadata_directories__restores_the_directory_chain_from_source_paths() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_torrent("a/b", "T1", "t1.torrent", 10, "h1", 1)
        .unwrap();
    db.insert_torrent("c", "T2", "t2.torrent", 20, "h2", 1)
        .unwrap();

    db.conn
        .execute_batch("DELETE FROM metadata_directories;")
        .unwrap();
    assert!(
        db.get_source_path_prefixes("").unwrap().is_empty(),
        "the fixture must start with no metadata directories"
    );

    db.rebuild_metadata_directories().unwrap();

    assert_eq!(
        db.get_source_path_prefixes("").unwrap(),
        vec!["a".to_string(), "c".to_string()]
    );
    assert_eq!(
        db.get_source_path_prefixes("a").unwrap(),
        vec!["b".to_string()]
    );
}

#[test]
fn total_changes__counts_written_rows_and_does_not_advance_on_a_duplicate() {
    let mut db = Database::open_in_memory().unwrap();
    let before = db.total_changes();

    let id = match db
        .insert_torrent("", "T", "t.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    assert_eq!(
        db.total_changes() - before,
        2,
        "one torrents row plus one torrent_sources row"
    );

    let after_insert = db.total_changes();
    let duplicate = db
        .insert_torrent("", "T", "t.torrent", 10, "h1", 1)
        .unwrap();
    assert_eq!(duplicate, InsertTorrentResult::Duplicate(id));
    assert_eq!(
        db.total_changes(),
        after_insert,
        "a duplicate insert writes nothing"
    );

    db.set_torrent_status(id, &TorrentStatus::Seeding).unwrap();
    assert_eq!(db.total_changes() - after_insert, 1);
}

/// The nested directory helpers must scope to the requested parent: direct
/// children only, never a grandchild.
#[test]
fn nested_directories__children_are_listed_by_parent_but_grandchildren_are_not() {
    let mut db = Database::open_in_memory().unwrap();
    let source_id = match db
        .insert_torrent_with_files(
            "src",
            "T",
            "t.torrent",
            600,
            "h",
            6,
            &[
                FileEntry {
                    path: "a/b/x.bin".to_string(),
                    size: 1,
                },
                FileEntry {
                    path: "a/c/y.bin".to_string(),
                    size: 2,
                },
                FileEntry {
                    path: "a/b/d/z.bin".to_string(),
                    size: 3,
                },
            ],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    let a = db
        .get_torrent_directory(source_id, None, "a")
        .unwrap()
        .unwrap();
    let b = db
        .get_torrent_directory(source_id, Some(a.id), "b")
        .unwrap()
        .unwrap();
    let c = db
        .get_torrent_directory(source_id, Some(a.id), "c")
        .unwrap()
        .unwrap();
    let d = db
        .get_torrent_directory(source_id, Some(b.id), "d")
        .unwrap()
        .unwrap();

    let mut child_ids = db.get_subdirectory_ids(a.id).unwrap();
    child_ids.sort_unstable();
    assert_eq!(child_ids, vec![b.id, c.id]);
    assert!(
        !child_ids.contains(&d.id),
        "a grandchild is not a direct child"
    );

    let listed = db
        .get_torrent_directories_by_parent(Some(a.id), source_id)
        .unwrap();
    let mut names: Vec<&str> = listed.iter().map(|dir| dir.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["b", "c"]);
    for dir in &listed {
        assert_eq!(dir.parent_id, Some(a.id));
        assert_eq!(dir.torrent_id, a.torrent_id);
    }

    let fetched = db.get_torrent_directory_by_id(b.id).unwrap().unwrap();
    assert_eq!(fetched.name, "b");
    assert_eq!(fetched.parent_id, Some(a.id));
    assert_eq!(fetched.torrent_id, a.torrent_id);
    assert!(db.get_torrent_directory_by_id(9999).unwrap().is_none());
}

#[test]
fn get_file_by_path__distinguishes_root_nested_and_unknown_paths() {
    let mut db = Database::open_in_memory().unwrap();
    let source_id = match db
        .insert_torrent_with_files(
            "src",
            "T",
            "t.torrent",
            66,
            "h",
            3,
            &[
                FileEntry {
                    path: "root.txt".to_string(),
                    size: 11,
                },
                FileEntry {
                    path: "a/b.txt".to_string(),
                    size: 22,
                },
                FileEntry {
                    path: "a/c.txt".to_string(),
                    size: 33,
                },
            ],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let a = db
        .get_torrent_directory(source_id, None, "a")
        .unwrap()
        .unwrap();

    let root = db
        .get_file_by_path(source_id, "root.txt")
        .unwrap()
        .expect("root file");
    assert_eq!(root.size, 11);
    assert_eq!(root.directory_id, None);
    assert_eq!(root.path, "root.txt");

    let nested = db
        .get_file_by_path(source_id, "a/b.txt")
        .unwrap()
        .expect("nested file");
    assert_eq!(nested.size, 22);
    assert_eq!(nested.directory_id, Some(a.id));
    assert_eq!(nested.path, "a/b.txt");

    assert!(db
        .get_file_by_path(source_id, "a/missing.txt")
        .unwrap()
        .is_none());
    assert!(db
        .get_file_by_path(source_id, "missing/b.txt")
        .unwrap()
        .is_none());
    assert!(db.get_file_by_path(9999, "root.txt").unwrap().is_none());
}

#[test]
fn file_lookups__unknown_source_returns_no_rows_or_none() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_torrent_with_files(
        "src",
        "T",
        "t.torrent",
        10,
        "h",
        1,
        &[FileEntry {
            path: "a.bin".to_string(),
            size: 10,
        }],
    )
    .unwrap();

    assert!(db.get_files_by_torrent_id(9999).unwrap().is_empty());
    assert!(db.get_root_files(9999).unwrap().is_empty());
    assert!(db
        .get_torrent_directories_by_parent(None, 9999)
        .unwrap()
        .is_empty());
    assert!(db.get_torrent_directory(9999, None, "x").unwrap().is_none());
    assert!(db
        .get_torrent_file_by_name(9999, None, "a.bin")
        .unwrap()
        .is_none());
    assert!(db.get_file_by_path(9999, "a.bin").unwrap().is_none());
}

/// Inserting the same metadata identity at two source paths reuses the content
/// row while keeping one source entry per path.
#[test]
fn insert_torrent__matching_metadata_shares_one_content_row() {
    let mut db = Database::open_in_memory().unwrap();
    let first = match db
        .insert_torrent("alpha", "T", "t.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let second = match db
        .insert_torrent("beta", "T", "t.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    assert_ne!(first, second);

    let alpha = db.get_torrent_by_id(first).unwrap().unwrap();
    let beta = db.get_torrent_by_id(second).unwrap().unwrap();
    assert_eq!(alpha.torrent_id, beta.torrent_id);
    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(content_count, 1);
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 2);
}

#[test]
fn set_torrent_state__unknown_source_leaves_the_table_unchanged() {
    let mut db = Database::open_in_memory().unwrap();
    let id = match db
        .insert_torrent("src", "T", "t.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let before_torrents: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();

    db.set_torrent_data(9999, b"bytes").unwrap();
    db.set_resume_data(9999, b"resume").unwrap();
    db.set_torrent_status(9999, &TorrentStatus::Error).unwrap();

    let after_torrents: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(after_torrents, before_torrents);
    let torrent = db.get_torrent_by_id(id).unwrap().unwrap();
    assert!(torrent.torrent_data.is_none());
    assert!(torrent.resume_data.is_none());
    assert_eq!(torrent.status, TorrentStatus::Pending);
}

#[test]
fn move_torrent_replacing__returns_source_absent_and_keeps_the_destination() {
    let mut db = Database::open_in_memory().unwrap();
    let dest = match db
        .insert_torrent_with_files(
            "b",
            "Dest",
            "d.torrent",
            5,
            "h-dest",
            1,
            &[FileEntry {
                path: "dest.bin".to_string(),
                size: 5,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    let result = db
        .move_torrent_replacing("missing.torrent", "a", "d.torrent", "b")
        .unwrap();
    assert_eq!(result, MoveOverwriteResult::SourceAbsent);
    assert!(
        db.get_torrent_by_id(dest).unwrap().is_some(),
        "SourceAbsent must not touch the destination"
    );
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 1);
}

#[test]
fn move_torrent_replacing__moves_onto_a_vacant_destination_without_creating_a_row() {
    let mut db = Database::open_in_memory().unwrap();
    let src = match db
        .insert_torrent_with_files(
            "a",
            "Src",
            "s.torrent",
            5,
            "h-src",
            1,
            &[FileEntry {
                path: "src.bin".to_string(),
                size: 5,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    let result = db
        .move_torrent_replacing("s.torrent", "a", "renamed.torrent", "c")
        .unwrap();
    assert_eq!(
        result,
        MoveOverwriteResult::Moved {
            removed_target: None
        }
    );

    let moved = db.get_torrent_by_id(src).unwrap().unwrap();
    assert_eq!(moved.filename, "renamed.torrent");
    assert_eq!(moved.source_path, "c");
    assert_eq!(moved.info_hash, "h-src", "the content must be preserved");
    assert!(db
        .get_torrent_by_filename_and_source_path("s.torrent", "a")
        .unwrap()
        .is_none());
    assert_eq!(
        db.get_files_by_torrent_id(src).unwrap().len(),
        1,
        "the file list stays with the moved source"
    );
    let source_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrent_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source_count, 1);
    assert!(
        db.get_source_path_prefixes("")
            .unwrap()
            .contains(&"c".to_string()),
        "the destination metadata directory must be created"
    );
}

#[test]
fn move_torrent_replacing__deletes_the_replaced_destination_content_and_reports_it() {
    let mut db = Database::open_in_memory().unwrap();
    let src = match db
        .insert_torrent_with_files(
            "a",
            "Src",
            "s.torrent",
            4,
            "h-src",
            1,
            &[FileEntry {
                path: "src.bin".to_string(),
                size: 4,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let dest = match db
        .insert_torrent_with_files(
            "b",
            "Dest",
            "d.torrent",
            5,
            "h-dest",
            1,
            &[FileEntry {
                path: "dest.bin".to_string(),
                size: 5,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    let result = db
        .move_torrent_replacing("s.torrent", "a", "d.torrent", "b")
        .unwrap();
    assert_eq!(
        result,
        MoveOverwriteResult::Moved {
            removed_target: Some((dest, "h-dest".to_string()))
        }
    );

    let moved = db.get_torrent_by_id(src).unwrap().unwrap();
    assert_eq!(moved.filename, "d.torrent");
    assert_eq!(moved.source_path, "b");
    assert_eq!(moved.info_hash, "h-src");
    let files = db.get_files_by_torrent_id(src).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(
        files[0].name, "src.bin",
        "the source file list must survive"
    );
    assert!(db.get_torrent_by_id(dest).unwrap().is_none());
    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        content_count, 1,
        "the orphaned destination content row must be deleted"
    );
}

#[test]
fn move_torrent_replacing__keeps_destination_content_shared_with_another_source() {
    let mut db = Database::open_in_memory().unwrap();
    let src = match db
        .insert_torrent_with_files(
            "a",
            "Src",
            "s.torrent",
            4,
            "h-src",
            1,
            &[FileEntry {
                path: "src.bin".to_string(),
                size: 4,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let dest = match db
        .insert_torrent_with_files(
            "b",
            "Dest",
            "d.torrent",
            5,
            "h-dest",
            1,
            &[FileEntry {
                path: "dest.bin".to_string(),
                size: 5,
            }],
        )
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    // A second source path shares the destination's content row.
    let other = match db
        .insert_torrent("c", "Dest", "d.torrent", 5, "h-dest", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    let result = db
        .move_torrent_replacing("s.torrent", "a", "d.torrent", "b")
        .unwrap();
    assert_eq!(
        result,
        MoveOverwriteResult::Moved {
            removed_target: Some((dest, "h-dest".to_string()))
        }
    );

    assert!(
        db.get_torrent_by_id(other).unwrap().is_some(),
        "the other source of the shared content must survive"
    );
    let other_files = db.get_files_by_torrent_id(other).unwrap();
    assert_eq!(other_files.len(), 1);
    assert_eq!(other_files[0].name, "dest.bin");
    let content_count: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM torrents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        content_count, 2,
        "the shared destination content must not be deleted"
    );
    assert_eq!(
        db.get_torrent_by_id(src).unwrap().unwrap().info_hash,
        "h-src"
    );
}

#[test]
fn get_torrent_counts_by_status__counts_source_entries_not_content_rows() {
    let mut db = Database::open_in_memory().unwrap();
    let t1 = match db
        .insert_torrent("a", "T1", "t1.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let t2 = match db
        .insert_torrent("b", "T2", "t2.torrent", 20, "h2", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    db.insert_torrent("c", "T3", "t3.torrent", 30, "h3", 1)
        .unwrap();
    // Shares t1's content row: the status count must include this source too.
    db.insert_torrent("d", "T1 copy", "t1.torrent", 10, "h1", 1)
        .unwrap();

    db.set_torrent_status(t1, &TorrentStatus::Downloading)
        .unwrap();
    db.set_torrent_status(t2, &TorrentStatus::Seeding).unwrap();

    let counts = db.get_torrent_counts_by_status().unwrap();
    assert_eq!(
        counts,
        (1, 2, 1, 0, 4),
        "pending, downloading, seeding, error, total counts source entries"
    );
    assert_eq!(
        db.count_unique_info_hashes().unwrap(),
        3,
        "unique count deduplicates source entries sharing one content row"
    );
}

#[test]
fn get_torrent_id_by_name_and_source_path__returns_none_for_unknown_pairs() {
    let mut db = Database::open_in_memory().unwrap();
    let id = match db
        .insert_torrent("a", "Named", "t.torrent", 10, "h1", 1)
        .unwrap()
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };

    assert_eq!(
        db.get_torrent_id_by_name_and_source_path("Named", "a")
            .unwrap(),
        Some(id)
    );
    assert_eq!(
        db.get_torrent_id_by_name_and_source_path("Other", "a")
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_torrent_id_by_name_and_source_path("Named", "b")
            .unwrap(),
        None
    );
}

/// Creating the same metadata chain twice must reuse the rows, and the closure
/// table must record the ancestor depths of the nested directories.
#[test]
fn ensure_metadata_directories__second_call_reuses_rows_and_records_closure_depths() {
    let mut db = Database::open_in_memory().unwrap();
    db.ensure_metadata_directories("a/b/c").unwrap();
    db.ensure_metadata_directories("a/b/c").unwrap();

    let dirs = db.get_all_metadata_directories().unwrap();
    let mut paths: Vec<&str> = dirs.iter().map(|(_, _, _, path)| path.as_str()).collect();
    paths.sort_unstable();
    assert_eq!(paths, vec!["a", "a/b", "a/b/c"]);

    let a = dirs.iter().find(|(_, _, _, p)| p == "a").unwrap();
    let b = dirs.iter().find(|(_, _, _, p)| p == "a/b").unwrap();
    let c = dirs.iter().find(|(_, _, _, p)| p == "a/b/c").unwrap();
    assert_eq!(a.1, None);
    assert_eq!(b.1, Some(a.0));
    assert_eq!(c.1, Some(b.0));

    let closure_rows: i64 = db
        .conn
        .query_row("SELECT COUNT(*) FROM metadata_directory_closure", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(closure_rows, 6, "three self rows plus three ancestor rows");
    let a_to_c_depth: i64 = db
        .conn
        .query_row(
            "SELECT depth FROM metadata_directory_closure WHERE ancestor_id = ?1 AND descendant_id = ?2",
            rusqlite::params![a.0, c.0],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(a_to_c_depth, 2);

    assert_eq!(
        db.get_source_path_prefixes("a").unwrap(),
        vec!["b".to_string()]
    );
    assert_eq!(
        db.get_source_path_prefixes("a/b").unwrap(),
        vec!["c".to_string()]
    );
}
