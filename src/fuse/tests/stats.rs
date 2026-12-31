use super::*;
use crate::cache::CacheManager;
use crate::db::Database;

/// `C-6.5.1`/F6/M6: rendering never blocks on the state database. While
/// another holder (here an ingest transaction) owns the lock, every stats
/// layer degrades to `(locked)` instead of waiting for it.
#[test]
fn contended_state_lock_degrades_instead_of_blocking() {
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(
        Database::open_in_memory().expect("db"),
    )));
    let guard = db.as_ref().unwrap().lock().expect("lock db");

    let global = generate_global_stats(Duration::from_secs(0), &db, None, || None, "", None);
    assert!(
        String::from_utf8(global)
            .expect("utf8")
            .contains("(locked)"),
        "global stats must degrade while the state lock is held"
    );

    let torrent = generate_torrent_stats(1, "hash", &db, &None, || None);
    assert!(
        String::from_utf8(torrent).expect("utf8").contains("locked"),
        "torrent stats must degrade while the state lock is held"
    );

    let directory = generate_directory_stats("", &db, &None, || None);
    assert!(
        String::from_utf8(directory)
            .expect("utf8")
            .contains("locked"),
        "directory stats must degrade while the state lock is held"
    );

    drop(guard);
}

#[test]
fn test_format_num_zero() {
    assert_eq!(format_num(0), "0");
}

#[test]
fn test_format_num_single_digit() {
    assert_eq!(format_num(5), "5");
}

#[test]
fn test_format_num_two_digits() {
    assert_eq!(format_num(42), "42");
}

#[test]
fn test_format_num_three_digits() {
    assert_eq!(format_num(999), "999");
}

#[test]
fn test_format_num_thousand() {
    assert_eq!(format_num(1000), "1,000");
}

#[test]
fn test_format_num_ten_thousand() {
    assert_eq!(format_num(10000), "10,000");
}

#[test]
fn test_format_num_hundred_thousand() {
    assert_eq!(format_num(100000), "100,000");
}

#[test]
fn test_format_num_million() {
    assert_eq!(format_num(1000000), "1,000,000");
}

#[test]
fn test_format_num_seven_digits() {
    assert_eq!(format_num(1234567), "1,234,567");
}

#[test]
fn test_format_num_eight_digits() {
    assert_eq!(format_num(12345678), "12,345,678");
}

#[test]
fn test_format_num_nine_digits() {
    assert_eq!(format_num(123456789), "123,456,789");
}

#[test]
fn test_format_num_u64_max() {
    assert_eq!(format_num(u64::MAX), "18,446,744,073,709,551,615");
}

#[test]
fn piece_marker__maps_each_piece_state_to_its_token() {
    // Downloaded, never accessed → `[x]`
    assert_eq!(
        piece_marker(&PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        }),
        "[x]"
    );
    // Downloaded and accessed 5 times → `[X 5]`
    assert_eq!(
        piece_marker(&PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 5,
        }),
        "[X 5]"
    );
    // Priority 3, not cached → `[3]`
    assert_eq!(
        piece_marker(&PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        }),
        "[3]"
    );
    // Not wanted → `[]`
    assert_eq!(
        piece_marker(&PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        }),
        "[]"
    );
}

#[test]
fn test_piece_progress_empty() {
    assert_eq!(piece_progress(&[]), 0.0);
}

#[test]
fn test_piece_progress_none_cached() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert_eq!(piece_progress(&pieces), 0.0);
}

#[test]
fn test_piece_progress_all_cached() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 2,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
    ];
    assert!((piece_progress(&pieces) - 1.0).abs() < f64::EPSILON);
}

#[test]
fn test_piece_progress_partial() {
    // 1 of 4 cached → 0.25 (25%)
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 1,
        },
        PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert!((piece_progress(&pieces) - 0.25).abs() < f64::EPSILON);
}

#[test]
fn test_piece_progress_ignores_priority() {
    // High priority but not cached → 0%
    let pieces = vec![
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert_eq!(piece_progress(&pieces), 0.0);
}

#[test]
fn test_piece_grid_shows_priority_during_active_read() {
    // during an active read, pieces with elevated priority
    // (not yet cached) must render as `[N]`, not `[]`.  The bug was that
    // the snapshot never captured elevated priorities, so every piece
    // showed `[]`.  This test locks the `piece_marker` rendering contract
    // the fix depends on: non-cached + priority > 0 → `[N]`.
    let grid = vec![
        // Cached, no accesses → `[x]`
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
        // Active read target, not cached, priority 7 → `[7]`
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
        // Prefetch edge, not cached, priority 1 → `[1]`
        PieceStatus {
            priority: 1,
            is_cached: false,
            hit_count: 0,
        },
        // Outside window, not cached, priority 0 → `[]`
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
    ];
    let rendered: String = grid.iter().map(piece_marker).collect();
    assert_eq!(rendered, "[x][7][1][]");
}

#[test]
fn test_piece_block_has_label_line() {
    // the marker line carries a `Pieces:` label independent of
    // the header's `Pieces (` literal, so parsers can locate the data line.
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
    ];
    let block = piece_block(256 * 1024, &pieces);
    // header stays byte-for-byte verbatim for existing consumers.
    assert!(block.contains("-- Pieces (2 pieces, 256.00 KB each) --\n"));
    assert!(block.contains("\n  Pieces: [x][7]\n"));
    // structured metadata lines appended after the marker line.
    assert!(block.contains("\n  PieceSize: 256.00 KB\n"));
    assert!(block.contains("\n  PieceCount: 2\n"));
}

#[test]
fn test_piece_block_marker_line_is_contiguous_and_whitespace_free() {
    // All four marker forms on one contiguous line, in piece order.
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 12,
        },
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
    ];
    let block = piece_block(256 * 1024, &pieces);
    assert_eq!(
        block,
        "\n-- Pieces (4 pieces, 256.00 KB each) --\n  Pieces: [x][X 12][7][]\n  PieceSize: 256.00 KB\n  PieceCount: 4\n"
    );

    // The marker run must end at a marker, never whitespace, so a strict
    // `^(\[\]|\[x\]|\[X n\]|\[N\])+$` check over the run passes.
    let marker_line = block
        .lines()
        .find(|line| line.starts_with("  Pieces: "))
        .expect("marker line present");
    assert_eq!(marker_line, "  Pieces: [x][X 12][7][]");
    assert!(marker_line.ends_with(']'));
    assert_eq!(marker_line, marker_line.trim_end());
}

#[test]
fn test_global_stats_header_present() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("torrentfs v0.1.0"));
    assert!(text.contains("-- Overview --"));
}

#[test]
fn test_global_stats_no_torrent_details() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(!text.contains("── 种子详情 ──"));
}

#[test]
fn test_global_stats_no_per_infohash_cache() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(!text.contains("[info_hash]"));
}

#[test]
fn test_global_stats_renders_eviction_count() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 64 * 1024).unwrap();

    let first = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:piece:0";
    let second = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:piece:0";

    let first_path = cache.ensure_piece_dir(first).unwrap();
    std::fs::write(&first_path, vec![0u8; 40_000]).unwrap();
    cache.add_piece(first, 40_000).unwrap();

    // The second piece pushes the cache over budget, evicting the first.
    let second_path = cache.ensure_piece_dir(second).unwrap();
    std::fs::write(&second_path, vec![0u8; 40_000]).unwrap();
    cache.add_piece(second, 40_000).unwrap();
    assert_eq!(cache.eviction_count, 1);

    let cm = Arc::new(Mutex::new(cache));
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        {
            let cm = cm.clone();
            move || Some(cm.clone())
        },
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(
        text.contains("Evictions: 1"),
        "stats must render the actual eviction count, got:\n{text}"
    );
}

#[test]
fn test_global_stats_cache_usage_clamped_when_over_budget() {
    // A piece libtorrent is still writing cannot be evicted, so the cache
    // holds more than its limit until the write completes. `.stats` must
    // cap the displayed usage at the limit instead of printing an
    // impossible >100% ratio.
    let temp_dir = tempfile::TempDir::new().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();

    let piece_key = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:piece:0";
    let piece_path = cache.ensure_piece_dir(piece_key).unwrap();
    std::fs::write(&piece_path, vec![0u8; 2 * 1024 * 1024]).unwrap();
    cache
        .register_incomplete_piece(piece_key, 2 * 1024 * 1024)
        .unwrap();
    assert_eq!(cache.current_size(), 2 * 1024 * 1024);
    assert_eq!(
        cache.eviction_count, 0,
        "an incomplete piece must not be evicted"
    );

    let cm = Arc::new(Mutex::new(cache));
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        {
            let cm = cm.clone();
            move || Some(cm.clone())
        },
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(
        text.contains("Cache Usage:  1.00 MB / 1.00 MB (100.0%, 1.00 MB pending eviction)"),
        "over-budget cache usage must be capped at the limit, got:\n{text}"
    );
    assert!(
        !text.contains("200.0%"),
        "stats must never render an over-limit percentage, got:\n{text}"
    );
}

#[test]
fn test_torrent_stats_cache_line_shows_max_cache_size() {
    // The leaf `.stats` Cache line must expose the configured limit so a
    // small-cache regression can read `max=<cache_size>` and compare it
    // against the actual config byte-for-byte, rather than re-deriving it
    // from a rounded human-readable form.
    use crate::db::InsertTorrentResult;
    let info_hash = "1234567890abcdef1234567890abcdef12345678";

    let mut db = Database::open_in_memory().unwrap();
    let InsertTorrentResult::Inserted(source_id) = db
        .insert_torrent("data", "ubuntu", "ubuntu.torrent", 1024, info_hash, 1)
        .unwrap()
    else {
        panic!("expected a fresh insert");
    };
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(db)));

    let temp_dir = tempfile::TempDir::new().unwrap();
    let max_bytes = 32 * 1024 * 1024;
    let mut cache = CacheManager::new(temp_dir.path(), max_bytes).unwrap();
    let piece_key = format!("{info_hash}:piece:0");
    let piece_path = cache.ensure_piece_dir(&piece_key).unwrap();
    std::fs::write(&piece_path, vec![0u8; 4 * 1024 * 1024]).unwrap();
    cache
        .register_incomplete_piece(&piece_key, 4 * 1024 * 1024)
        .unwrap();
    let cm = Arc::new(Mutex::new(cache));

    let stats = generate_torrent_stats(source_id, info_hash, &db, &None, {
        let cm = cm.clone();
        move || Some(cm.clone())
    });
    let text = String::from_utf8_lossy(&stats);
    assert!(
        text.contains(&format!("Cache: 1 pieces  4.00 MB  max={max_bytes}\n")),
        "leaf Cache line must carry max=<cache_size> in bytes, got:\n{text}"
    );
}

#[test]
fn test_torrent_stats_not_found() {
    let stats = generate_torrent_stats(999, "deadbeef", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("Torrent not found"));
}

#[test]
fn test_directory_stats_empty_path() {
    let stats = generate_directory_stats("/nonexistent", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("No torrents found"));
}

#[test]
fn generate_stats__renders_the_same_text_as_generate_global_stats() {
    let global = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let wrapper = generate_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        &Arc::new(Mutex::new(HashMap::new())),
        "0.0.0.0:6881",
        None,
    );
    let gtext = String::from_utf8_lossy(&global);
    let wtext = String::from_utf8_lossy(&wrapper);
    assert_eq!(
        gtext, wtext,
        "generate_stats should produce same output as generate_global_stats"
    );
}

#[test]
fn test_name_truncation_utf8_safe() {
    let long_cjk = "这是一个很长的种子文件名测试用例".to_string(); // 16 chars, 48 bytes
    assert!(long_cjk.len() > 40);
    let truncated = long_cjk.chars().take(37).collect::<String>() + "...";
    assert_eq!(truncated.chars().count(), 16 + 3);
}

#[test]
fn test_global_stats_ascii_borders() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("====="), "borders must be ASCII '='");
    assert!(!text.contains('\u{2550}'), "no Unicode double-line borders");
}

#[test]
fn test_global_stats_english_headers() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("-- Overview --"));
    assert!(text.contains("-- Global Rates --"));
    assert!(text.contains("-- Connections --"));
    assert!(text.contains("-- Torrents --"));
    assert!(text.contains("-- Cache --"));
    assert!(text.contains("-- Performance --"));
    assert!(text.contains("-- Observability --"));
}

#[test]
fn test_observability_renders_layered_cache_hit_rate() {
    let mut m = MetricsSnapshot::default();
    m.l1_hits = 40;
    m.l1_misses = 60;
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        Some(m),
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(
        text.contains("Cache L1 (memory):"),
        "missing L1 line: {text}"
    );
    assert!(
        text.contains("hit rate 40.0%"),
        "missing L1 hit rate: {text}"
    );
    assert!(text.contains("Cache L2 (disk):"), "missing L2 line: {text}");
    assert!(
        text.contains("Cache L3 (metadata):"),
        "missing L3 line: {text}"
    );
    assert!(
        text.contains("Deferred reads:"),
        "missing Deferred line: {text}"
    );
    assert!(text.contains("Poll hit rate:"), "missing poll line: {text}");
    assert!(
        text.contains("Download queue:"),
        "missing queue line: {text}"
    );
    assert!(text.contains("Workers:"), "missing workers line: {text}");
    assert!(
        text.contains("Lock wait:"),
        "missing lock wait line: {text}"
    );
}

#[test]
fn test_global_stats_total_unique_format() {
    let stats = generate_global_stats(
        Duration::from_secs(0),
        &None,
        None,
        || None,
        "0.0.0.0:6881",
        None,
    );
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("Total: "));
    assert!(text.contains("Unique: "));
}

#[test]
fn test_torrent_stats_english_status() {
    use crate::db::InsertTorrentResult;

    let info_hash = "0123456789abcdef0123456789abcdef01234567";
    let mut db = Database::open_in_memory().unwrap();
    let InsertTorrentResult::Inserted(source_id) = db
        .insert_torrent("data", "ubuntu", "ubuntu.torrent", 4096, info_hash, 1)
        .unwrap()
    else {
        panic!("expected a fresh insert");
    };
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(db)));

    let temp_dir = tempfile::TempDir::new().unwrap();
    let cache = Arc::new(Mutex::new(
        CacheManager::new(temp_dir.path(), 8 * 1024 * 1024).unwrap(),
    ));

    let stats = generate_torrent_stats(source_id, info_hash, &db, &None, {
        let cache = cache.clone();
        move || Some(cache.clone())
    });
    let text = String::from_utf8_lossy(&stats);

    assert!(
        text.starts_with("===== torrent: ubuntu =====\n"),
        "leaf stats must open with the torrent title, got:\n{text}"
    );
    for section in ["-- Status --", "-- Rates --", "-- Peers --"] {
        assert!(
            text.contains(&format!("\n{section}\n")),
            "leaf stats must include the {section} section, got:\n{text}"
        );
    }
    assert!(
        text.lines().any(|line| line.starts_with("Cache: ")),
        "leaf stats must include the Cache line, got:\n{text}"
    );
    assert!(
        text.contains(&format!("info_hash: {info_hash}\n")),
        "leaf stats must include its info_hash, got:\n{text}"
    );
    assert!(
        text.contains("  Status: Pending  Progress:"),
        "leaf stats must render the English status, got:\n{text}"
    );
    assert!(!text.contains("等待"));
    assert!(!text.contains("下载"));
    assert!(!text.contains("做种"));
    assert!(!text.contains("错误"));
}

#[test]
fn test_directory_stats_english_headers() {
    let stats = generate_directory_stats("/nonexistent", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(!text.contains("──"));
    assert!(text.contains("No torrents found"));
}

#[test]
fn test_torrent_stats_has_title_line() {
    use crate::db::InsertTorrentResult;

    let mut db = Database::open_in_memory().unwrap();
    let InsertTorrentResult::Inserted(first_id) = db
        .insert_torrent(
            "alpha",
            "Alpha Torrent",
            "alpha.torrent",
            1024,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            2,
        )
        .unwrap()
    else {
        panic!("expected a fresh insert");
    };
    let InsertTorrentResult::Inserted(second_id) = db
        .insert_torrent(
            "beta",
            "Beta Torrent",
            "beta.torrent",
            2048,
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            3,
        )
        .unwrap()
    else {
        panic!("expected a fresh insert");
    };
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(db)));

    let first = String::from_utf8(generate_torrent_stats(
        first_id,
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        &db,
        &None,
        || None,
    ))
    .unwrap();
    let second = String::from_utf8(generate_torrent_stats(
        second_id,
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        &db,
        &None,
        || None,
    ))
    .unwrap();

    assert!(
        first.starts_with("===== torrent: Alpha Torrent =====\n"),
        "first torrent stats must carry its own title, got:\n{first}"
    );
    assert!(
        second.starts_with("===== torrent: Beta Torrent =====\n"),
        "second torrent stats must carry its own title, got:\n{second}"
    );
    assert!(first.contains("info_hash: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"));
    assert!(second.contains("info_hash: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n"));
    assert_ne!(
        first, second,
        "stats for two different torrents must not be identical"
    );
}

#[test]
fn test_torrent_stats_section_headers_present_in_code() {
    // Verify the section header strings exist in the compiled binary
    // by checking the const patterns that would appear in any torrent stats output.
    let stats = generate_torrent_stats(999, "deadbeef", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    // torrent not found case; version banner must NOT appear (root-only)
    assert!(!text.contains("torrentfs v"));
}

#[test]
fn test_torrent_stats_no_version_banner() {
    // Leaf .stats must not include the version banner.
    let stats = generate_torrent_stats(999, "deadbeef", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(!text.contains("torrentfs v0"));
}

#[test]
fn test_directory_stats_header_format() {
    let stats = generate_directory_stats("/test/path", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(text.contains("===== directory: /test/path ====="));
}

#[test]
fn test_directory_stats_no_version_banner() {
    // Intermediate directory .stats must not include the version banner.
    let stats = generate_directory_stats("/test/path", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    assert!(!text.contains("torrentfs v0"));
}

#[test]
fn test_directory_stats_has_path_title() {
    let stats = generate_directory_stats("/nonexistent", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    // Path title uses spec format: ===== directory: {path} =====
    assert!(text.contains("===== directory: /nonexistent ====="));
}

#[test]
fn test_directory_stats_section_headers_empty() {
    let stats = generate_directory_stats("/nonexistent", &None, &None, || None);
    let text = String::from_utf8_lossy(&stats);
    // Empty path shows "No torrents found" not section headers
    assert!(text.contains("No torrents found"));
}

#[test]
fn test_directory_stats_summary_lists_each_torrent() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_torrent("os/linux", "ubuntu", "ubuntu.torrent", 1024, "hash-u", 1)
        .unwrap();
    db.insert_torrent("os/linux", "debian", "debian.torrent", 2048, "hash-d", 1)
        .unwrap();
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(db)));

    let stats = generate_directory_stats("os/linux", &db, &None, || None);
    let text = String::from_utf8_lossy(&stats);

    // Summary header carries the aggregate counts ...
    assert!(text.contains("-- Summary --\n"));
    assert!(text.contains("  Torrents: 2  Total Size: 3.00 KB  Downloaded: 0 B\n"));
    // ... and one line per torrent.
    assert!(
        text.contains("  ubuntu  Pending  0.0%  0 B / 1.00 KB\n"),
        "missing ubuntu summary line: {text}"
    );
    assert!(
        text.contains("  debian  Pending  0.0%  0 B / 2.00 KB\n"),
        "missing debian summary line: {text}"
    );

    // Rates holds only rates — the aggregate counts moved to Summary.
    let rates = text
        .split("-- Rates --")
        .nth(1)
        .and_then(|rest| rest.split("\n--").next())
        .unwrap();
    assert!(
        !rates.contains("Torrents:"),
        "Rates section must not carry aggregate counts: {rates}"
    );

    // The per-torrent detail list is still present.
    assert!(text.contains("\n-- Torrents --\n"));
}

/// C-6.1: a source-directory `.stats` covers the torrents under that
/// directory *and its descendants*, while a same-character-prefix sibling
/// (`os/linux-other`) and a root-level seed stay out.  A renderer that
/// queried only the exact path would miss `os/linux/desktop`; one that
/// matched a raw string prefix would wrongly include `os/linux-other`.
#[test]
fn directory_stats__includes_descendants_and_excludes_prefix_neighbours() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_torrent("os/linux", "ubuntu", "ubuntu.torrent", 1024, "hash-u", 1)
        .unwrap();
    db.insert_torrent(
        "os/linux/desktop",
        "debian",
        "debian.torrent",
        2048,
        "hash-d",
        1,
    )
    .unwrap();
    db.insert_torrent(
        "os/linux-other",
        "alpine",
        "alpine.torrent",
        4096,
        "hash-a",
        1,
    )
    .unwrap();
    db.insert_torrent("", "rootseed", "rootseed.torrent", 8192, "hash-r", 1)
        .unwrap();
    let db: Option<DbHandle> = Some(Arc::new(Mutex::new(db)));

    let stats = generate_directory_stats("os/linux", &db, &None, || None);
    let text = String::from_utf8_lossy(&stats);

    assert!(
        text.contains("===== directory: os/linux ====="),
        "the rendered scope must name its own path: {text}"
    );
    assert!(
        text.contains("  Torrents: 2  Total Size: 3.00 KB"),
        "the scope must count the direct torrent and its descendant: {text}"
    );
    assert!(text.contains("  ubuntu  "), "ubuntu is in scope: {text}");
    assert!(
        text.contains("  debian  "),
        "a descendant of the scope must be counted: {text}"
    );
    assert!(
        !text.contains("alpine"),
        "a same-prefix neighbour must not leak into the scope: {text}"
    );
    assert!(
        !text.contains("rootseed"),
        "a root-level seed must not leak into the scope: {text}"
    );
}

#[test]
fn test_summary_torrent_stats_falls_back_to_status_without_pieces() {
    // No piece snapshot: fall back to the same libtorrent status the
    // Torrents detail list uses, so one torrent can't show two different
    // progress values in the same file.
    let (downloaded, progress) = summary_torrent_stats(None, Some((0.42, 500)), 1024);
    assert_eq!(downloaded, 500);
    assert!((progress - 0.42).abs() < f64::EPSILON);
}

#[test]
fn test_summary_torrent_stats_sizes_short_final_piece_exactly() {
    // 1500-byte torrent in two 1024-byte pieces, both cached: the final
    // piece is 476 bytes, so the total is exactly 1500 — not 2×1024.
    let pieces = [
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
    ];
    let (downloaded, progress) =
        summary_torrent_stats(Some((1024, pieces.as_slice())), None, 1500);
    assert_eq!(downloaded, 1500);
    assert!((progress - 1.0).abs() < f64::EPSILON);
}

#[test]
fn test_summary_torrent_stats_counts_last_piece_remainder() {
    // Only the final piece is cached: 1500 - 1024 = 476 bytes, not 1024.
    let pieces = [
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
    ];
    let (downloaded, _) = summary_torrent_stats(Some((1024, pieces.as_slice())), None, 1500);
    assert_eq!(downloaded, 476);
}

#[test]
fn test_summary_torrent_stats_prefers_piece_snapshot() {
    // The authoritative piece snapshot wins over a stale status.
    let pieces = [PieceStatus {
        priority: 0,
        is_cached: true,
        hit_count: 0,
    }];
    let (downloaded, progress) =
        summary_torrent_stats(Some((1024, pieces.as_slice())), Some((0.9, 9000)), 1024);
    assert_eq!(downloaded, 1024);
    assert!((progress - 1.0).abs() < f64::EPSILON);
}

#[test]
fn test_piece_downloaded_empty() {
    assert_eq!(piece_downloaded(&[], 16384), 0);
}

#[test]
fn test_piece_downloaded_zero_piece_length() {
    let pieces = vec![PieceStatus {
        priority: 0,
        is_cached: true,
        hit_count: 0,
    }];
    assert_eq!(piece_downloaded(&pieces, 0), 0);
}

#[test]
fn test_piece_downloaded_none_cached() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert_eq!(piece_downloaded(&pieces, 16384), 0);
}

#[test]
fn test_piece_downloaded_all_cached() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 2,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
    ];
    // 2 pieces × 16384 bytes = 32768
    assert_eq!(piece_downloaded(&pieces, 16384), 32768);
}

#[test]
fn test_piece_downloaded_partial() {
    // 1 of 4 cached, piece_length 262144 → 262144 bytes downloaded
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 1,
        },
        PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert_eq!(piece_downloaded(&pieces, 262144), 262144);
}

#[test]
fn test_is_download_complete_empty_is_false() {
    // an absent/empty piece snapshot must not count as a
    // completed download — that would suppress the health alert for a
    // torrent whose pieces were never queried.
    assert!(!is_download_complete(&[]));
}

#[test]
fn test_is_download_complete_all_cached() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 2,
        },
    ];
    assert!(is_download_complete(&pieces));
}

#[test]
fn test_is_download_complete_partial() {
    let pieces = vec![
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 1,
        },
        PieceStatus {
            priority: 3,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert!(!is_download_complete(&pieces));
}

#[test]
fn test_health_alert_zero_peers_zero_seeds() {
    // the alert fires on a sustained empty swarm but must not claim the
    // tracker is unreachable — connected-peer count is not a
    // tracker-reachability signal.
    let line = health_alert(
        0,
        0,
        0,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        0,
        false,
        false,
        false,
    )
    .expect("alert should fire at 0/0 after the grace window");
    assert!(
        !line.contains("tracker may be unreachable"),
        "must not claim tracker unreachable: {line}"
    );
    assert!(
        line.contains("no connected peers"),
        "should describe the observed state: {line}"
    );
    assert!(
        line.contains("tracker may be reachable"),
        "should acknowledge tracker may be reachable: {line}"
    );
}

#[test]
fn test_health_alert_transient_empty_swarm_suppresses() {
    // a swarm empty for less than the grace window is still connecting —
    // peer counts flap around zero while the tracker announce and
    // connections settle, so no alert may fire on such a sample.
    assert!(
        health_alert(
            0,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS - 1,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            false,
            false,
        )
        .is_none(),
        "no alert for an empty swarm still inside the grace window"
    );
    assert!(
        health_alert(
            0,
            0,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            false,
            false
        )
        .is_none(),
        "no alert for an unobserved/just-empty swarm"
    );
    // A configured no-seeder window of 60s moves the grace with it: no
    // alert 15s in, where the shipped default would already fire.
    assert!(
        health_alert(0, 0, 0, 15, 60, 0, false, false, false).is_none(),
        "no alert while the configured grace has not elapsed"
    );
    assert!(
        health_alert(0, 0, 0, 60, 60, 0, false, false, false).is_some(),
        "the alert must still fire once the configured grace elapses"
    );
}

#[test]
fn test_health_alert_with_peers() {
    assert!(
        health_alert(
            3,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            false,
            false
        )
        .is_none(),
        "no alert when peers > 0"
    );
}

#[test]
fn test_health_alert_with_seeds() {
    assert!(
        health_alert(
            0,
            2,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            false,
            false
        )
        .is_none(),
        "no alert when seeds > 0 and no reader is waiting"
    );
}

#[test]
fn test_health_alert_both_present() {
    assert!(
        health_alert(
            5,
            1,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            false,
            false
        )
        .is_none(),
        "no alert when peers and seeds > 0 and no reader is waiting"
    );
}

#[test]
fn test_health_alert_download_complete_suppresses() {
    // a fully downloaded torrent legitimately has zero peers;
    // the health alert must not fire when download is complete.
    assert!(
        health_alert(
            0,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            true,
            false,
            false
        )
        .is_none(),
        "no alert when download is complete even at 0 peers / 0 seeds"
    );
    assert!(
        health_alert(
            0,
            0,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            true,
            false,
            true
        )
        .is_none(),
        "no alert when download is complete even with a parked read"
    );
    assert!(
        health_alert(
            1,
            1,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            HEALTH_ALERT_SLOW_SWARM_GRACE_SECS,
            true,
            true,
            true
        )
        .is_none(),
        "no alert when a finished torrent's read is served from cache"
    );
}

#[test]
fn test_health_alert_active_download_suppresses() {
    // during the transient zero-peer window before the first
    // tracker announce returns, a download that is actively fetching
    // bytes must not raise a health alert.
    assert!(
        health_alert(
            0,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            true,
            false
        )
        .is_none(),
        "no alert while a download is actively fetching bytes"
    );
}

#[test]
fn test_health_alert_waiting_for_peers_with_parked_read() {
    // A read parked on an empty swarm is a real wait, so the alert fires
    // immediately — the grace window only guards the no-reader case, where
    // an empty sample is just connections flapping.
    let line = health_alert(
        0,
        0,
        0,
        0,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        0,
        false,
        true,
        true,
    )
    .expect("a parked read on an empty swarm must alert without the grace window");
    assert!(
        line.contains("⚠ Waiting for peers (0s)"),
        "should name the wait and its age: {line}"
    );
    assert!(
        line.contains("no connected peers"),
        "should describe the observed swarm: {line}"
    );
}

#[test]
fn test_health_alert_waiting_for_peers_reports_empty_swarm_age() {
    let line = health_alert(
        0,
        0,
        0,
        7,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        0,
        false,
        true,
        true,
    )
    .expect("alert while a read waits on an empty swarm");
    assert!(
        line.contains("⚠ Waiting for peers (7s)"),
        "should report how long the swarm has been empty: {line}"
    );
}

#[test]
fn test_health_alert_slow_swarm_with_seeder() {
    // Seeder connected, read parked, no bytes arriving: the state a bare
    // peer count cannot express.
    let line = health_alert(
        1,
        1,
        0,
        0,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        HEALTH_ALERT_SLOW_SWARM_GRACE_SECS,
        false,
        true,
        true,
    )
    .expect("a connected seeder delivering nothing must alert");
    assert_eq!(
        line,
        format!(
            "  ⚠ Slow swarm: seeder connected but no progress for {}s\n",
            HEALTH_ALERT_SLOW_SWARM_GRACE_SECS
        )
    );
}

#[test]
fn test_health_alert_slow_swarm_requires_sustained_window() {
    // The sample right after a seeder connects lands before its first
    // block, so a single zero rate is not a stall.
    assert!(
        health_alert(
            1,
            1,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            HEALTH_ALERT_SLOW_SWARM_GRACE_SECS - 1,
            false,
            true,
            true
        )
        .is_none(),
        "no alert for a zero rate younger than the grace window"
    );
    let line = health_alert(
        1,
        1,
        0,
        0,
        DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
        7,
        false,
        true,
        true,
    )
    .expect("alert once the stall has held past the grace window");
    assert!(
        line.contains("no progress for 7s"),
        "should report how long the seeder has stalled: {line}"
    );
}

#[test]
fn test_health_alert_slow_swarm_requires_zero_rate() {
    // Bytes flowing with a seeder connected is steady state, not a stall.
    assert!(
        health_alert(
            1,
            1,
            65_536,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            30,
            false,
            true,
            true
        )
        .is_none(),
        "no alert while the seeder is delivering bytes"
    );
    // A seeder with no parked read is seeding, not stalling, however long
    // its rate has been zero.
    assert!(
        health_alert(
            1,
            1,
            0,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            30,
            false,
            false,
            false
        )
        .is_none(),
        "no alert when no read is parked"
    );
}

#[test]
fn test_health_alert_steady_download_silent() {
    // Data arriving with a read parked and peers present: the steady state
    // must stay free of alert lines.
    assert!(
        health_alert(
            2,
            1,
            2_097_152,
            0,
            DEFAULT_NO_SEEDER_READ_TIMEOUT_SECS,
            0,
            false,
            true,
            true
        )
        .is_none(),
        "steady download must not alert"
    );
}

#[test]
fn has_cached_piece__true_only_when_a_piece_is_cached() {
    let pieces = [
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 0,
            is_cached: true,
            hit_count: 1,
        },
    ];
    assert!(has_cached_piece(&pieces));
    assert!(!has_cached_piece(&pieces[..1]));
    assert!(!has_cached_piece(&[]));
}

#[test]
fn has_active_reader__true_only_for_a_nonzero_priority_piece() {
    let pieces = [
        PieceStatus {
            priority: 0,
            is_cached: false,
            hit_count: 0,
        },
        PieceStatus {
            priority: 7,
            is_cached: false,
            hit_count: 0,
        },
    ];
    assert!(has_active_reader(&pieces));
    assert!(!has_active_reader(&pieces[..1]));
    assert!(!has_active_reader(&[]));
}

/// A cached piece snapshot: `(priority, is_cached)` pairs.
fn snapshot(entries: &[(i32, bool)]) -> Vec<PieceStatus> {
    entries
        .iter()
        .map(|&(priority, is_cached)| PieceStatus {
            priority,
            is_cached,
            hit_count: 0,
        })
        .collect()
}

#[test]
fn test_display_status_tracks_progress_column() {
    // The reported defect: a fully cached torrent rendered `Status:
    // Pending` beside `Progress: 100.0%`. Deriving status from the same
    // piece snapshot as progress makes the pair consistent: 100% renders
    // `Seeding`, never `Pending`.
    let complete = snapshot(&[(0, true), (0, true)]);
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Pending, Some(&complete))),
        "Seeding"
    );
    assert_eq!(piece_progress(&complete), 1.0);

    let partial = snapshot(&[(0, true), (0, false)]);
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Pending, Some(&partial))),
        "Downloading"
    );
    assert!(piece_progress(&partial) > 0.0 && piece_progress(&partial) < 1.0);

    let untouched = snapshot(&[(0, false), (0, false)]);
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Pending, Some(&untouched))),
        "Pending"
    );
    assert_eq!(piece_progress(&untouched), 0.0);
}

#[test]
fn test_display_status_active_reader_is_downloading() {
    // A read in flight with nothing cached yet is being fetched, not
    // pending — even though the progress column still reads 0.0%.
    let wanted = snapshot(&[(7, false)]);
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Pending, Some(&wanted))),
        "Downloading"
    );
}

#[test]
fn test_display_status_without_snapshot_keeps_persisted() {
    // No handle yet: the progress column falls back to 0.0%, so the
    // persisted status is returned rather than a derived one.
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Error, None)),
        "Error"
    );
    assert_eq!(
        status_to_english(&display_status(&TorrentStatus::Pending, None)),
        "Pending"
    );
}

#[test]
fn test_trackers_block_lists_tier_and_url_in_announce_order() {
    // A multi-tier announce-list renders lowest tier first; announce order
    // is preserved inside a tier (BEP-12 contact order).
    let trackers = vec![
        TrackerEntry {
            tier: 2,
            url: "udp://third.example:1337/announce".into(),
        },
        TrackerEntry {
            tier: 0,
            url: "http://first.example/announce".into(),
        },
        TrackerEntry {
            tier: 0,
            url: "http://second.example/announce".into(),
        },
    ];

    let mut out = String::new();
    write_trackers(&mut out, Some(&trackers), None);

    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        vec![
            "",
            "-- Trackers --",
            "  tier 0  http://first.example/announce",
            "  tier 0  http://second.example/announce",
            "  tier 2  udp://third.example:1337/announce",
        ]
    );
}

#[test]
fn test_trackers_block_zero_trackers_points_at_dht_and_lsd() {
    let mut out = String::new();
    write_trackers(&mut out, Some(&[]), Some(412));

    assert!(
        out.contains("  No trackers — relying on DHT/LSD\n"),
        "empty tracker list must name the DHT/LSD fallback, got:\n{out}"
    );
    assert!(
        out.contains("  DHT Nodes: 412 (global)\n"),
        "DHT count must be marked global (no per-torrent DHT view), got:\n{out}"
    );
}

#[test]
fn test_trackers_block_unread_list_claims_no_cause() {
    // `None` covers three distinct states — the snapshot was locked, it
    // holds no handle for the info_hash, or the handle read failed — so the
    // block must pin none of them. It must not claim zero trackers either:
    // only a definitive empty list may say there are no trackers.
    let mut out = String::new();
    write_trackers(&mut out, None, None);

    assert!(
        out.contains("  (unavailable — tracker list not read)\n"),
        "an unread tracker list must say so, got:\n{out}"
    );
    assert!(!out.contains("No trackers"), "got:\n{out}");
    assert!(
        !out.contains("handle"),
        "the block must not name a cause it cannot establish, got:\n{out}"
    );
}

/// `.stats` counts a torrent complete only on pieces a read can actually
/// serve.  A piece recorded from partial on-disk bytes — a publish that
/// never completed — is cache occupancy, not a usable cache hit: reads
/// that need it still answer `EIO`, so progress and status must not claim
/// it is downloaded.
#[test]
#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]
fn unverified_pieces_do_not_complete_the_torrent() {
    use crate::infrastructure::config::TorrentfsConfig;
    use crate::infrastructure::download::DownloadEngine;

    let cache_dir = tempfile::TempDir::new().expect("cache dir");
    let mut config = TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    let engine = DownloadEngine::new(cache_dir.path(), &config).expect("engine");

    let info_hash = "abcdef0123456789abcdef0123456789abcdef01";
    const PIECE_LENGTH: u64 = 16 * 1024;
    let key = |piece: i32| format!("{info_hash}:piece:{piece}");
    {
        let cache = engine.cache_manager();
        let mut cache = cache.lock().expect("cache");
        // Piece 0 was published and verified: a real cache hit.
        let path = cache.ensure_piece_dir(&key(0)).expect("piece 0 path");
        std::fs::write(&path, vec![0xA5u8; PIECE_LENGTH as usize]).expect("write piece 0");
        cache
            .add_piece(&key(0), PIECE_LENGTH)
            .expect("register piece 0");
        // Piece 1 holds partial bytes from a publish that failed: the
        // record exists for cache occupancy, but the piece is not usable.
        let path = cache.ensure_piece_dir(&key(1)).expect("piece 1 path");
        std::fs::write(&path, vec![0x5Au8; 4096]).expect("write piece 1");
        cache
            .register_incomplete_piece(&key(1), 4096)
            .expect("register partial piece 1");
    }

    let pieces = engine
        .get_pieces_status(info_hash, 2)
        .expect("piece snapshot");
    assert!(pieces[0].is_cached, "the published piece must stay cached");
    assert!(
        !pieces[1].is_cached,
        "an unverified piece must not count as cached availability"
    );
    assert!(
        (piece_progress(&pieces) - 0.5).abs() < f64::EPSILON,
        "an unverified piece must not count as downloaded progress"
    );
    assert!(!is_download_complete(&pieces));
    assert!(!has_cached_piece(&pieces[1..]));
    assert!(
        piece_downloaded(&pieces, PIECE_LENGTH) < 2 * PIECE_LENGTH,
        "Downloaded must not claim bytes of an unverified piece"
    );
    assert_eq!(
        display_status(&TorrentStatus::Seeding, Some(&pieces)),
        TorrentStatus::Downloading,
        "a torrent with an unverified piece is still downloading"
    );

    // Recovery: the later successful publish verifies the piece, and the
    // torrent reports complete again.
    {
        let cache = engine.cache_manager();
        let mut cache = cache.lock().expect("cache");
        cache
            .add_piece(&key(1), PIECE_LENGTH)
            .expect("register piece 1");
    }
    let pieces = engine
        .get_pieces_status(info_hash, 2)
        .expect("piece snapshot");
    assert!(is_download_complete(&pieces));
    assert_eq!(piece_progress(&pieces), 1.0);
    assert_eq!(
        display_status(&TorrentStatus::Downloading, Some(&pieces)),
        TorrentStatus::Seeding
    );
}

// ── Unit formatting helpers ──

#[test]
fn format_bytes__selects_unit_and_renders_two_decimals() {
    assert_eq!(format_bytes(0), "0 B");
    assert_eq!(format_bytes(999), "999 B");
    assert_eq!(format_bytes(1023), "1023 B");
    assert_eq!(format_bytes(1024), "1.00 KB");
    assert_eq!(format_bytes(1536), "1.50 KB");
    assert_eq!(format_bytes(1024 * 1024), "1.00 MB");
    assert_eq!(format_bytes(1024 * 1024 + 512 * 1024), "1.50 MB");
    assert_eq!(format_bytes(1024 * 1024 * 1024), "1.00 GB");
    assert_eq!(
        format_bytes(1024 * 1024 * 1024 + 512 * 1024 * 1024),
        "1.50 GB"
    );
}

#[test]
fn format_cache_usage__renders_zero_limit_and_under_budget_percentage() {
    assert_eq!(format_cache_usage(0, 0), "0 B / 0 B (0.0%)");
    assert_eq!(format_cache_usage(2048, 0), "2.00 KB / 0 B (0.0%)");
    assert_eq!(
        format_cache_usage(512 * 1024, 1024 * 1024),
        "512.00 KB / 1.00 MB (50.0%)"
    );
    assert_eq!(
        format_cache_usage(1024 * 1024, 1024 * 1024),
        "1.00 MB / 1.00 MB (100.0%)"
    );
}

#[test]
fn format_cache_usage__caps_over_budget_and_reports_pending_eviction() {
    assert_eq!(
        format_cache_usage(3 * 1024 * 1024, 2 * 1024 * 1024),
        "2.00 MB / 2.00 MB (100.0%, 1.00 MB pending eviction)"
    );
}

#[test]
fn hit_rate__returns_zero_for_no_lookups_and_exact_percentages_otherwise() {
    assert_eq!(hit_rate(0, 0), 0.0);
    assert_eq!(hit_rate(0, 4), 0.0);
    assert_eq!(hit_rate(1, 3), 25.0);
    assert_eq!(hit_rate(3, 0), 100.0);
}

// ── Section rendering / degradation ──

#[test]
fn write_banner__renders_the_package_version_with_an_optional_subtitle() {
    let version = env!("CARGO_PKG_VERSION");
    let mut plain = String::new();
    write_banner(&mut plain, None);
    assert_eq!(
        plain,
        format!("===========================================================\n  torrentfs v{version}\n===========================================================\n\n\n")
    );

    let mut subtitled = String::new();
    write_banner(&mut subtitled, Some("section"));
    assert_eq!(
        subtitled,
        format!("===========================================================\n  torrentfs v{version} — section\n===========================================================\n\n\n")
    );
}

#[test]
fn locked_rendering__returns_the_busy_banner_bytes() {
    assert_eq!(
        locked_rendering(),
        b"  Database busy (locked)\n\n===========================================================\n"
            .to_vec()
    );
}

#[test]
fn write_overview__degrades_without_database_cache_or_session_stats() {
    let mut output = String::new();
    let no_db: Option<DbHandle> = None;
    let no_cache = || None;
    write_overview(
        &mut output,
        Duration::from_secs(0),
        &no_db,
        None,
        &no_cache,
        "127.0.0.1:6881",
    );
    assert!(output.starts_with("-- Overview --\n"));
    assert!(output.contains("  Database:     (none)\n"));
    assert!(output.contains("  Cache Dir:    (none)\n"));
    assert!(output.contains("  Cache Usage:  0 B / 0 B (0.0%)\n"));
    assert!(output.contains("  Listen:       (not available)\n"));
    assert!(output.contains("  DHT Nodes:    —\n"));
}

#[test]
fn write_global_rates__renders_dashes_when_session_stats_are_absent() {
    let mut output = String::new();
    write_global_rates(&mut output, None);
    assert_eq!(
        output,
        "\n-- Global Rates --\n  Download Rate:  —\n  Upload Rate:    —\n  Total DL:       —\n  Total UL:       —\n"
    );
}

#[test]
fn write_global_rates__formats_session_rates_and_totals() {
    let mut output = String::new();
    let ss = SessionStats {
        download_rate: 2048,
        upload_rate: 1024,
        total_downloaded: 1024 * 1024,
        total_uploaded: 0,
        dht_nodes: 7,
        peers_connected: 1,
        half_open_connections: 2,
    };
    write_global_rates(&mut output, Some(&ss));
    assert_eq!(
        output,
        "\n-- Global Rates --\n  Download Rate:  2.00 KB/s\n  Upload Rate:    1.00 KB/s\n  Total DL:       1.00 MB\n  Total UL:       0 B\n"
    );
}

#[test]
fn write_connections__renders_counts_or_dashes_when_stats_are_absent() {
    let mut absent = String::new();
    write_connections(&mut absent, None);
    assert_eq!(
        absent,
        "\n-- Connections --\n  Connected:      —\n  Half-open:      —\n  Total Attempts: —\n"
    );

    let mut present = String::new();
    let ss = SessionStats {
        download_rate: 0,
        upload_rate: 0,
        total_downloaded: 0,
        total_uploaded: 0,
        dht_nodes: 0,
        peers_connected: 3,
        half_open_connections: 1,
    };
    write_connections(&mut present, Some(&ss));
    assert_eq!(
        present,
        "\n-- Connections --\n  Connected:      3\n  Half-open:      1\n  Total Attempts: —\n"
    );
}

#[test]
fn write_performance__renders_the_static_section() {
    let mut output = String::new();
    write_performance(&mut output);
    assert_eq!(
        output,
        "\n-- Performance --\n  Tick Interval:  1000 ms\n  Memory (RSS):   —\n"
    );
}

#[test]
fn write_observability__renders_zeroed_lines_without_metrics() {
    let mut output = String::new();
    write_observability(&mut output, None);
    assert_eq!(
        output,
        concat!(
            "\n-- Observability --\n",
            "  Cache L1 (memory):   hits 0  misses 0  hit rate 0.0%  entries 0\n",
            "  Cache L2 (disk):     hits 0  misses 0  hit rate 0.0%\n",
            "  Cache L3 (metadata): hits 0  misses 0  hit rate 0.0%\n",
            "  Deferred reads:      0  Pending: 0 current / 0 peak\n",
            "  Poll hit rate:       hits 0 / checks 0 (0.0%)\n",
            "  Download queue:      0 current / 0 peak\n",
            "  Workers:             0 active / 0 peak\n",
            "  Lock wait:           0 acquisitions, avg 0 µs (total 0 ms)\n",
        )
    );
}

#[test]
fn write_observability__formats_counters_and_average_lock_wait() {
    let mut output = String::new();
    let metrics = MetricsSnapshot {
        deliveries_registered: 0,
        l1_hits: 1_234,
        l1_misses: 1,
        l1_entries: 7,
        lock_acquires: 4,
        lock_wait_nanos: 10_000_000,
        ..MetricsSnapshot::default()
    };
    write_observability(&mut output, Some(&metrics));
    assert!(output
        .contains("  Cache L1 (memory):   hits 1,234  misses 1  hit rate 99.9%  entries 7\n"));
    assert!(
        output.contains("  Lock wait:           4 acquisitions, avg 2,500 µs (total 10 ms)\n")
    );
}

#[test]
fn generate_torrent_stats__not_found_truncates_info_hash_to_ten_chars() {
    let output = generate_torrent_stats(42, "0123456789abcdef", &None, &None, || None);
    assert_eq!(
        String::from_utf8(output).unwrap(),
        "  Torrent not found (id=42, info_hash=0123456789...)\n\n===========================================================\n"
    );
}
