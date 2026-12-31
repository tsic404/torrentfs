//! Design acceptance case TC-negative-05: expanding a directory at one-entry
//! pagination granularity must grow with the entry count, not with its square
//! (`docs/03-acceptance.md` §J AC-91, §验收范围规则).
//!
//! The walk mirrors the kernel: one entry consumed per `readdir` call, the
//! next call resuming from that entry's offset.  Each scale runs on its own
//! instance holding only that scale's directory, so a per-call full-table scan
//! cannot hide behind the other scale's rows.  A listing whose per-call
//! post-processing filters the whole directory and clones the tail costs
//! O(directory) per call, so the two scales — 4x apart and in the ten
//! thousands — come out roughly 16x apart; a per-page listing comes out
//! roughly 4x apart, under the design's 8x bound.
//!
//! The 8x bound separates those shapes only while one full scan of the smaller
//! scale costs at least half a request's fixed overhead: the calibration below
//! measures both on this machine, raises both scales 4x once when that headroom
//! is missing, and fails as undecidable if it stays missing rather than
//! recording a pass.

use std::collections::BTreeSet;
use std::hint::black_box;
use std::time::{Duration, Instant};

use torrentfs::fuse::inodes::DATA_INO;
use torrentfs::{FileEntry, FsService, InsertTorrentResult};

use crate::common::{service_with_state, wave_slot};

pub const TC_ID: &str = "TC-negative-05";

/// Smaller scale: AC-91 puts it at no fewer than twenty thousand entries and
/// the larger one at four times it.  Both are raised together when the
/// calibration finds no headroom.
const SMALL_ENTRIES: usize = 20_000;
const SCALE_FACTOR: usize = 4;

/// Calibration tier, small enough that a scan of it costs nothing next to one
/// request's fixed cost.
const CALIBRATION_ENTRIES: usize = 100;

/// The design's bound: a per-page listing is about `SCALE_FACTOR`, a listing
/// that rescans the directory per call is about `SCALE_FACTOR²`.
const MAX_GROWTH: f64 = 8.0;

/// The design allows one 4x raise of both scales when headroom is missing and
/// then stops the determination.
const MAX_RAISES: usize = 1;

/// Walks averaged for the scan bound; the minimum is the bound.
const SCAN_SAMPLES: usize = 5;

/// Floor under the calibrated fixed cost, so a zero reading cannot be divided
/// by.
const MIN_FIXED_COST: Duration = Duration::from_micros(1);

/// One scale's expansion record.
struct Tier {
    entries: usize,
    names: Vec<String>,
    elapsed: Duration,
}

impl Tier {
    /// One request's fixed cost: the walk issues one non-empty request per
    /// entry plus the terminating empty one.
    fn per_call(&self) -> Duration {
        let calls = (self.names.len() + 1) as f64;
        Duration::from_secs_f64(self.elapsed.as_secs_f64() / calls)
    }
}

/// Every file of one torrent sits in a single directory, so one listing
/// carries `entries` rows.
fn seed_torrent(db: &mut dyn torrentfs::services::db::TorrentDb, filename: &str, entries: usize) {
    let source_id = match db
        .insert_torrent(
            "",
            filename,
            filename,
            entries as i64,
            filename,
            entries as i64,
        )
        .expect("insert torrent row")
    {
        InsertTorrentResult::Inserted(id) | InsertTorrentResult::Duplicate(id) => id,
    };
    let files: Vec<FileEntry> = (0..entries)
        .map(|index| FileEntry {
            path: format!("bulk/{index:05}.bin"),
            size: 1,
        })
        .collect();
    db.insert_files(source_id, &files).expect("insert file tree");
}

/// Resolve the `bulk/` directory of one seeded torrent through the projection,
/// the way the kernel reaches it: `data/<filename>` then the torrent's tree.
fn bulk_directory(service: &mut FsService, filename: &str) -> u64 {
    let root = service
        .lookup(DATA_INO, filename)
        .unwrap_or_else(|e| panic!("lookup data/{filename}: {e:?}"))
        .unwrap_or_else(|| panic!("data/{filename} must be projected"));
    service
        .lookup(root.ino, "bulk")
        .unwrap_or_else(|e| panic!("lookup {filename}/bulk: {e:?}"))
        .unwrap_or_else(|| panic!("{filename}/bulk must be projected"))
        .ino
}

/// Expand a directory one entry per call, resuming from the offset of the
/// entry just consumed, and time the whole expansion.
fn expand_one_entry_per_call(service: &mut FsService, ino: u64) -> (Vec<String>, Duration) {
    let mut names = Vec::new();
    let mut offset = 0;
    let start = Instant::now();
    loop {
        let page = service
            .readdir(ino, offset)
            .unwrap_or_else(|e| panic!("readdir({ino}, {offset}): {e:?}"));
        let Some(entry) = page.first() else { break };
        assert!(
            entry.offset > offset,
            "readdir({ino}, {offset}) must start past the requested offset, got {entry:?}"
        );
        offset = entry.offset;
        names.push(entry.name.clone());
    }
    (names, start.elapsed())
}

/// The walk must hand out every entry of the directory exactly once.
fn assert_exact(names: &[String], files: usize, label: &str) {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for name in names {
        assert!(
            seen.insert(name.as_str()),
            "{label}: entry '{name}' was listed twice"
        );
    }
    assert_eq!(
        names.len(),
        files + 2,
        "{label}: the walk must cover '.', '..' and all {files} files"
    );
    for anchor in [".", ".."] {
        assert!(
            seen.contains(anchor),
            "{label}: the walk must include '{anchor}'"
        );
    }
    assert_eq!(
        names.iter().filter(|name| name.ends_with(".bin")).count(),
        files,
        "{label}: every file must appear in the walk"
    );
}

/// Measure one scale on its own instance: seeded with only this directory's
/// torrent, a listing that scans the whole table cannot match the other
/// scale's cost, and a listing that rescans the directory pays for this scale
/// alone.
fn measure_tier(entries: usize, label: &str) -> Tier {
    let (mut service, _cache) = service_with_state();
    let filename = format!("{label}.torrent");
    {
        let db = service
            .db
            .as_ref()
            .expect("service owns its database")
            .clone();
        let mut guard = db.lock().expect("lock database");
        seed_torrent(&mut *guard, &filename, entries);
    }
    let dir = bulk_directory(&mut service, &filename);

    // The first request materialises the listing once; the design does not
    // judge that one-off cost (it amortises over the entries), so it stays
    // outside the timed window.  Every later request is served from the
    // listing and must cost a page, not a directory scan.
    let warm = service
        .readdir(dir, 0)
        .unwrap_or_else(|e| panic!("{label}: warm readdir: {e:?}"));
    assert!(
        !warm.is_empty(),
        "{label}: the warm readdir must list this directory's entries"
    );

    let (names, elapsed) = expand_one_entry_per_call(&mut service, dir);
    assert_exact(&names, entries, &format!("{label} directory"));
    Tier {
        entries,
        names,
        elapsed,
    }
}

/// The fixed per-request cost `c`, calibrated on a tier where a per-request
/// scan costs nothing measurable.
fn calibrated_fixed_cost() -> Duration {
    measure_tier(CALIBRATION_ENTRIES, "calibration")
        .per_call()
        .max(MIN_FIXED_COST)
}

/// A lower bound on what one per-request full scan of `names` adds: a linear
/// in-memory walk comparing every name against one probe, the cheapest shape
/// the scope forbids (a materialised list filtered per request).  A database
/// scan costs more, so this bounds the hardest violation to catch; the minimum
/// of several walks is the bound.
fn full_scan_lower_bound(names: &[String]) -> Duration {
    let probe = names[names.len() / 2].as_str();
    (0..SCAN_SAMPLES)
        .map(|_| {
            let start = Instant::now();
            let hits = names.iter().filter(|name| name.as_str() == probe).count();
            let elapsed = start.elapsed();
            black_box(hits);
            elapsed
        })
        .min()
        .expect("SCAN_SAMPLES is not zero")
}

#[test]
fn tc_negative_05_one_entry_pagination_does_not_scan_the_directory_per_call() {
    let _slot = wave_slot();

    let fixed_cost = calibrated_fixed_cost();
    let mut small_entries = SMALL_ENTRIES;
    let mut small = measure_tier(small_entries, "small");
    let mut scan_cost = full_scan_lower_bound(&small.names);
    let mut raises = 0;
    while scan_cost < fixed_cost * 2 {
        assert!(
            raises < MAX_RAISES,
            "TC-negative-05 has no discriminating power on this machine: one full scan \
             of {small_entries} entries costs {scan_cost:?} against a fixed request cost \
             of {fixed_cost:?}, short of the 2x headroom the {MAX_GROWTH}x bound needs to \
             separate a per-request scan from a per-page listing after {raises} raise(s)"
        );
        raises += 1;
        small_entries *= SCALE_FACTOR;
        small = measure_tier(small_entries, "small");
        scan_cost = full_scan_lower_bound(&small.names);
        eprintln!(
            "TC-negative-05: raised both scales to {small_entries}/{} entries; a full \
             scan now costs {scan_cost:?} against a fixed request cost of {fixed_cost:?}",
            small_entries * SCALE_FACTOR
        );
    }

    let large = measure_tier(small_entries * SCALE_FACTOR, "large");

    eprintln!(
        "TC-negative-05: fixed request {fixed_cost:?} (calibrated on \
         {CALIBRATION_ENTRIES} entries), full-scan lower bound {scan_cost:?} on \
         {small_entries} entries ({:.2}x the fixed cost, 2x required), scales {}/{} \
         entries, raises {raises}",
        scan_cost.as_secs_f64() / fixed_cost.as_secs_f64(),
        small.entries,
        large.entries
    );
    eprintln!(
        "TC-negative-05: {} entries expanded in {:?} ({:.2?} per request), {} entries \
         in {:?} ({:.2?} per request) — growth {:.2}x, bound {MAX_GROWTH}x",
        small.entries,
        small.elapsed,
        small.per_call(),
        large.entries,
        large.elapsed,
        large.per_call(),
        large.elapsed.as_secs_f64() / small.elapsed.as_secs_f64().max(1e-9)
    );

    let growth = large.elapsed.as_secs_f64() / small.elapsed.as_secs_f64().max(1e-9);
    assert!(
        growth < MAX_GROWTH,
        "expanding {} entries took {:?} against {:?} for {} ({growth:.2}x): a \
         {SCALE_FACTOR}x directory must not cost {MAX_GROWTH}x or more at one-entry \
         pagination granularity",
        large.entries,
        large.elapsed,
        small.elapsed,
        small.entries
    );
}
