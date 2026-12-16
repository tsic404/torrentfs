//! Design acceptance case TC-ingest-05: two byte-identical `.torrent` files at
//! different `source_path` values share one content record and one progress
//! owner; two files with the same `info_hash` but different bytes stay
//! independent (`docs/03-acceptance.md` §A AC-05, contracts C-3.2.2 /
//! C-3.2.3 / C-3.2.5).

use crate::common::{
    create_single_piece_torrent, read_projection_file, wave_slot, IngestHarness, TestHarness,
};
use std::thread;
use std::time::{Duration, Instant};

pub const TC_ID: &str = "TC-ingest-05";

/// The `Status` / `Progress` / `DL` lines and the `-- Pieces` marker line —
/// the observable fields the design pins for this case.
fn pinned_stats_lines(stats: &str) -> Vec<String> {
    stats
        .lines()
        .filter(|line| {
            line.starts_with("  Status: ")
                || line.starts_with("  DL: ")
                || line.starts_with("  Pieces: ")
        })
        .map(str::to_string)
        .collect()
}

fn progress_percent(stats: &str) -> Option<f64> {
    let line = stats.lines().find(|line| line.starts_with("  Status: "))?;
    let start = line.find("Progress: ")? + "Progress: ".len();
    let rest = &line[start..];
    let end = rest.find('%')?;
    rest[..end].parse().ok()
}

/// Identical bytes at two source paths: both projections list the content,
/// one content record carries the state, and progress produced through one
/// copy is visible — letter for letter — through the other.
#[test]
fn tc_ingest_05_identical_bytes_share_one_content_record() {
    let _slot = wave_slot();
    let harness = TestHarness::with_torrent(|announce_url| {
        create_single_piece_torrent(announce_url, "ingest-05-shared.bin")
    });
    // File-backed so the content layer (`torrents`) can be queried directly.
    let mut ingest = IngestHarness::with_file_db();

    let a = ingest.mkdir(&["a"]);
    let b = ingest.mkdir(&["b"]);
    ingest.copy_torrent(a, "dup.torrent", &harness.torrent_data);
    ingest.copy_torrent(b, "dup.torrent", &harness.torrent_data);

    let info_hash = hex::encode(
        torrentfs::TorrentInfo::from_bytes(harness.torrent_data.clone())
            .expect("parse the fixture torrent")
            .info_hash()
            .expect("info hash"),
    );

    let content_ids = ingest.content_ids(&info_hash);
    assert_eq!(
        content_ids.len(),
        1,
        "identical bytes at two source paths must share one content record, got {:?}",
        content_ids
    );
    let sources: Vec<_> = ingest
        .torrents()
        .into_iter()
        .filter(|torrent| torrent.info_hash == info_hash)
        .collect();
    assert_eq!(sources.len(), 2, "both source paths must keep a source row");
    assert_eq!(
        sources[0].torrent_id, sources[1].torrent_id,
        "both source rows must point at the same content record"
    );
    assert_eq!(
        ingest.content_rows(&info_hash),
        1,
        "exactly one content row may back both projections"
    );

    // Read the whole file through the first projection's file inode: the
    // progress it produces must belong to the shared content, so the second
    // projection reports the same state.
    let file_ino = ingest
        .data_lookup(&["a", "dup.torrent", "ingest-05-shared.bin"])
        .expect("the first projection must resolve its file inode");
    let read = read_projection_file(&mut ingest, file_ino, harness.file_content.len() as u32);
    assert_eq!(
        read, harness.file_content,
        "the read must return the seeded bytes"
    );

    let root_a = ingest
        .data_lookup(&["a", "dup.torrent"])
        .expect("data/a/dup.torrent must resolve");
    let root_b = ingest
        .data_lookup(&["b", "dup.torrent"])
        .expect("data/b/dup.torrent must resolve");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stats_a = ingest.stats_text(root_a);
        let stats_b = ingest.stats_text(root_b);
        let lines_a = pinned_stats_lines(&stats_a);
        let lines_b = pinned_stats_lines(&stats_b);
        let marker_present = lines_a.iter().any(|line| line.starts_with("  Pieces: "));
        let shared_progress = progress_percent(&stats_a)
            .map(|progress| progress > 0.0)
            .unwrap_or(false);
        if lines_a == lines_b && marker_present && shared_progress {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "both leaves must show the same non-zero Status/Progress/DL and \
             -- Pieces marker within 10s\n--- a ---\n{}\n--- b ---\n{}",
            stats_a,
            stats_b
        );
        thread::sleep(Duration::from_millis(100));
    }
}

/// Same `info_hash`, different bytes (different tracker): two independent
/// content records, each projected at its own source path.
#[test]
fn tc_ingest_05_same_info_hash_different_bytes_stay_independent() {
    let _slot = wave_slot();
    let mut ingest = IngestHarness::with_file_db();

    let (bytes_a, _) =
        create_single_piece_torrent("http://127.0.0.1:9/announce-a", "ingest-05-split.bin");
    let (bytes_b, _) =
        create_single_piece_torrent("http://127.0.0.1:9/announce-b", "ingest-05-split.bin");
    assert_ne!(
        bytes_a, bytes_b,
        "different announce URLs must produce different torrent bytes"
    );
    let hash_a = hex::encode(
        torrentfs::TorrentInfo::from_bytes(bytes_a.clone())
            .expect("parse torrent a")
            .info_hash()
            .expect("info hash a"),
    );
    let hash_b = hex::encode(
        torrentfs::TorrentInfo::from_bytes(bytes_b.clone())
            .expect("parse torrent b")
            .info_hash()
            .expect("info hash b"),
    );
    assert_eq!(
        hash_a, hash_b,
        "the fixture must vary only the tracker, keeping one info_hash"
    );

    let a = ingest.mkdir(&["a"]);
    let b = ingest.mkdir(&["b"]);
    ingest.copy_torrent(a, "same.torrent", &bytes_a);
    ingest.copy_torrent(b, "same.torrent", &bytes_b);

    let content_ids = ingest.content_ids(&hash_a);
    assert_eq!(
        content_ids.len(),
        2,
        "same info_hash with different bytes must keep two content records, got {:?}",
        content_ids
    );
    let sources: Vec<_> = ingest
        .torrents()
        .into_iter()
        .filter(|torrent| torrent.info_hash == hash_a)
        .collect();
    assert_eq!(sources.len(), 2, "one source row per projection");
    assert_ne!(
        sources[0].torrent_id, sources[1].torrent_id,
        "each source must own its own content record"
    );
    assert_eq!(
        ingest.content_rows(&hash_a),
        2,
        "byte-distinct torrents sharing an info_hash keep two content rows"
    );

    assert!(
        ingest
            .data_lookup(&["a", "same.torrent", "ingest-05-split.bin"])
            .is_some(),
        "the first projection must list its own entry"
    );
    assert!(
        ingest
            .data_lookup(&["b", "same.torrent", "ingest-05-split.bin"])
            .is_some(),
        "the second projection must list its own entry"
    );
}

/// `cp a x.torrent; cp b x.torrent` back to back: the second close may land
/// while the first one's persistence is still running. The database — and
/// therefore `data/` and a restart — must carry the second content
/// (`C-3.2.6`, `C-2.5.4`).
#[test]
fn tc_ingest_05_overwrite_inside_persistence_window_keeps_latest_content() {
    use torrentfs::fuse::inodes::METADATA_INO;

    let _slot = wave_slot();
    let mut ingest = IngestHarness::with_file_db();
    let announce = "http://127.0.0.1:6973/announce";
    let (first, _) = create_single_piece_torrent(announce, "ingest-05-window-first.bin");
    let (second, _) = create_single_piece_torrent(announce, "ingest-05-window-second.bin");

    {
        let svc = ingest.service();
        let created = svc
            .create(METADATA_INO, "race.torrent")
            .expect("create the first file");
        let ino = created.attr.ino;
        svc.write(ino, created.fh, 0, &first).expect("write the first bytes");
        svc.flush(ino).expect("flush the first bytes");
        svc.release(created.fh).expect("release the first close");

        // The overwriting `cp` runs before the first add necessarily settled.
        let fh = svc.open(ino).expect("reopen for the overwrite").fh;
        svc.setattr(ino, Some(0)).expect("truncate");
        svc.write(ino, fh, 0, &second).expect("write the second bytes");
        svc.flush(ino).expect("flush the second bytes");
        svc.release(fh).expect("release the second close");
    }

    ingest.wait_persisted();

    let second_hash = hex::encode(
        torrentfs::TorrentInfo::from_bytes(second.clone())
            .expect("parse the second torrent")
            .info_hash()
            .expect("info hash"),
    );
    let rows: Vec<_> = ingest
        .torrents()
        .into_iter()
        .filter(|torrent| torrent.filename == "race.torrent")
        .collect();
    assert_eq!(rows.len(), 1, "one source row per metadata name");
    assert_eq!(
        rows[0].info_hash, second_hash,
        "the database must hold the second close's content, not the first's"
    );
    assert_eq!(
        rows[0].torrent_data.as_deref(),
        Some(second.as_slice()),
        "the stored bytes must be the second torrent"
    );

    assert!(
        ingest
            .data_lookup(&["race.torrent", "ingest-05-window-second.bin"])
            .is_some(),
        "data/ must project the second content's file"
    );
    assert!(
        ingest
            .data_lookup(&["race.torrent", "ingest-05-window-first.bin"])
            .is_none(),
        "data/ must not keep the replaced content's file"
    );

    let mut remounted = ingest.remount();
    assert!(
        remounted
            .data_lookup(&["race.torrent", "ingest-05-window-second.bin"])
            .is_some(),
        "a restart must restore the second content"
    );
    assert!(
        remounted
            .data_lookup(&["race.torrent", "ingest-05-window-first.bin"])
            .is_none(),
        "a restart must not restore the replaced content"
    );
}
