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
    let plan = query_plan(
        &db.conn,
        "SELECT id FROM torrent_files WHERE torrent_id = ? AND directory_id IS ? AND name = ?",
    );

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
    let sql = "SELECT id FROM torrent_directories \
               WHERE torrent_id = ? AND parent_id IS ? AND name = ?";

    let plan = query_plan(&db.conn, sql);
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
    assert!(top.is_some(), "the exact source_path must follow the rename");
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
    db.insert_torrent(
        "Movies/other",
        "Upper",
        "upper.torrent",
        200,
        "h-upper",
        1,
    )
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

    let db = Database::open(&db_path)
        .expect("reopening after a lost user_version stamp must succeed");
    let version: i64 = db
        .conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 7, "the stamp must be repaired to the current schema");

    let torrent = db
        .get_torrent_by_filename_and_source_path("kept.torrent", "shelf")
        .unwrap()
        .expect("the row inserted before the simulated crash must survive");
    assert_eq!(torrent.info_hash, "h-kept");
}
