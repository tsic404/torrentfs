//! Ignored microbenchmark for the L2 precheck, piece read, cache metadata
//! flush and `.stats` render costs. Each case runs `SAMPLES` rounds so a
//! before/after change can be read against run-to-run spread instead of a
//! single noisy number.
//!
//! Run:
//! `cargo test --release --locked --test read_path_microbench -- --ignored --nocapture`

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use torrentfs::fuse::stats::{generate_global_stats, generate_torrent_stats};
use torrentfs::infrastructure::db::Database;
use torrentfs::{CacheManager, PieceStore, TorrentInfo};

const PIECE_LENGTH: usize = 256 * 1024;
const NUM_PIECES: usize = 256;
const MAX_CACHE_SIZE: u64 = 1024 * 1024 * 1024;
const SAMPLES: u32 = 5;

fn build_torrent(piece_length: usize, num_pieces: usize) -> (Vec<u8>, Vec<u8>) {
    let total = piece_length * num_pieces;
    let content: Vec<u8> = (0..total)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
        .collect();
    let mut hashes = Vec::with_capacity(20 * num_pieces);
    for piece in 0..num_pieces {
        let mut hasher = sha1_smol::Sha1::new();
        hasher.update(&content[piece * piece_length..(piece + 1) * piece_length]);
        hashes.extend_from_slice(&hasher.digest().bytes());
    }
    let announce = "http://127.0.0.1:0/announce";
    let mut torrent = Vec::new();
    torrent.extend_from_slice(b"d8:announce");
    torrent.extend_from_slice(announce.len().to_string().as_bytes());
    torrent.push(b':');
    torrent.extend_from_slice(announce.as_bytes());
    torrent.extend_from_slice(b"4:infod6:lengthi");
    torrent.extend_from_slice(total.to_string().as_bytes());
    torrent.extend_from_slice(b"e4:name9:range.bin12:piece lengthi");
    torrent.extend_from_slice(piece_length.to_string().as_bytes());
    torrent.push(b'e');
    torrent.extend_from_slice(b"6:pieces");
    torrent.extend_from_slice(hashes.len().to_string().as_bytes());
    torrent.push(b':');
    torrent.extend_from_slice(&hashes);
    torrent.extend_from_slice(b"ee");
    (torrent, content)
}

fn report<T>(name: &str, iters: u32, mut op: impl FnMut() -> T) {
    let mut samples = Vec::with_capacity(SAMPLES as usize);
    for sample in 0..SAMPLES {
        let start = Instant::now();
        for _ in 0..iters {
            std::hint::black_box(op());
        }
        let elapsed = start.elapsed();
        let mean_us = elapsed.as_secs_f64() * 1e6 / iters as f64;
        samples.push(mean_us);
        println!(
            "{name}\tsample={}\titers={iters}\tmean_us={mean_us:.3}\ttotal_ms={:.3}",
            sample + 1,
            elapsed.as_secs_f64() * 1e3
        );
    }
    let ordered = {
        let mut sorted = samples.clone();
        sorted.sort_by(|left, right| left.partial_cmp(right).unwrap());
        sorted
    };
    println!(
        "{name}\tsummary\tsamples={SAMPLES}\tmedian_us={:.3}\tmin_us={:.3}\tmax_us={:.3}",
        ordered[ordered.len() / 2],
        ordered[0],
        ordered[ordered.len() - 1]
    );
}

#[test]
#[ignore = "microbenchmark; run with --release --ignored --nocapture"]
fn read_path_microbench() {
    let dir = TempDir::new().unwrap();
    let cache = Arc::new(Mutex::new(
        CacheManager::new(dir.path(), MAX_CACHE_SIZE).unwrap(),
    ));
    let store = PieceStore::new(cache.clone());
    let (torrent_bytes, content) = build_torrent(PIECE_LENGTH, NUM_PIECES);
    let info = TorrentInfo::from_bytes(torrent_bytes).unwrap();
    let info_hash = hex::encode(info.info_hash().unwrap());

    for piece_idx in 0..NUM_PIECES as i32 {
        let key = PieceStore::piece_key(&info_hash, piece_idx);
        let path = {
            let guard = cache.lock().unwrap();
            guard.ensure_piece_dir(&key).unwrap()
        };
        let start = piece_idx as usize * PIECE_LENGTH;
        std::fs::write(&path, &content[start..start + PIECE_LENGTH]).unwrap();
        store
            .register_piece(&info_hash, piece_idx, PIECE_LENGTH as u64)
            .unwrap();
    }

    let first_key = PieceStore::piece_key(&info_hash, 0);
    let in_piece_offset = 123usize;
    let cross_piece_offset = (PIECE_LENGTH - 1000) as u64;

    report("pieces_on_disk_4k_one_piece", 1000, || {
        let guard = cache.lock().unwrap();
        PieceStore::pieces_on_disk(&guard, &info, 0, in_piece_offset as u64, 4096).unwrap()
    });
    report("pieces_on_disk_128k_two_pieces", 1000, || {
        let guard = cache.lock().unwrap();
        PieceStore::pieces_on_disk(&guard, &info, 0, cross_piece_offset, 131_072).unwrap()
    });
    report("record_piece_access", 1000, || {
        let mut guard = cache.lock().unwrap();
        guard.record_access(&first_key).unwrap();
    });
    report("read_piece_range_4k", 1000, || {
        store.read_piece_range(&first_key, 4096, 4096).unwrap()
    });
    report("read_piece_whole_256k", 500, || {
        store.read_piece(&first_key).unwrap()
    });
    report("metadata_flush_256_entries", 20, || {
        {
            let mut guard = cache.lock().unwrap();
            let _ = guard.record_access(&first_key);
        }
        let snapshot = cache.lock().unwrap().take_dirty_snapshot().unwrap();
        snapshot.write().unwrap();
    });

    let mut db = Database::open_in_memory().unwrap();
    let torrent_id = match db
        .insert_torrent(
            "selfseed.torrent",
            "selfseed",
            "selfseed.torrent",
            (PIECE_LENGTH * NUM_PIECES) as i64,
            &info_hash,
            NUM_PIECES as i64,
        )
        .unwrap()
    {
        torrentfs::InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {other:?}"),
    };
    let db = Some(Arc::new(Mutex::new(db)));

    report("stats_global_render", 200, || {
        generate_global_stats(
            Duration::ZERO,
            &db,
            None,
            || Some(cache.clone()),
            "127.0.0.1:0",
            None,
        )
    });
    report("stats_torrent_render", 200, || {
        generate_torrent_stats(torrent_id, &info_hash, &db, &None, || Some(cache.clone()))
    });
}
