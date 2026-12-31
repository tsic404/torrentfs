//! Ignored microbenchmark for the L2 precheck, piece read, cache metadata
//! flush and `.stats` render costs. Each case runs `SAMPLES` rounds so a
//! before/after change can be read against run-to-run spread instead of a
//! single noisy number.
//!
//! `read_path_concurrent_microbench` drives `PieceStore::read_cached_range`
//! from several threads on one shared `CacheManager` and reports throughput,
//! P99 and the measured `cache` mutex acquisition wait. The FUSE mount cannot
//! produce reader-vs-reader contention because dispatch is single-threaded
//! (C-11.5), and `.stats`' Lock wait line is a frozen reserved field
//! (C-6.2.6), so this probe is where the lock wait is measured.
//!
//! Run:
//! `cargo test --release --locked --test read_path_microbench -- --ignored --nocapture`

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use torrentfs::fuse::stats::{generate_global_stats, generate_torrent_stats};
use torrentfs::infrastructure::db::Database;
use torrentfs::infrastructure::download::CachedRangeRead;
use torrentfs::{CacheManager, PieceStore, TorrentInfo};

const PIECE_LENGTH: usize = 256 * 1024;
const NUM_PIECES: usize = 256;
const MAX_CACHE_SIZE: u64 = 1024 * 1024 * 1024;
const SAMPLES: u32 = 5;

fn build_torrent_named(name: &str, piece_length: usize, num_pieces: usize) -> (Vec<u8>, Vec<u8>) {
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
    torrent.extend_from_slice(b"e4:name");
    torrent.extend_from_slice(name.len().to_string().as_bytes());
    torrent.push(b':');
    torrent.extend_from_slice(name.as_bytes());
    torrent.extend_from_slice(b"12:piece lengthi");
    torrent.extend_from_slice(piece_length.to_string().as_bytes());
    torrent.push(b'e');
    torrent.extend_from_slice(b"6:pieces");
    torrent.extend_from_slice(hashes.len().to_string().as_bytes());
    torrent.push(b':');
    torrent.extend_from_slice(&hashes);
    torrent.extend_from_slice(b"ee");
    (torrent, content)
}

fn build_torrent(piece_length: usize, num_pieces: usize) -> (Vec<u8>, Vec<u8>) {
    build_torrent_named("range.bin", piece_length, num_pieces)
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
    let db: Option<torrentfs::services::db::DbHandle> = Some(Arc::new(Mutex::new(db)));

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

struct TorrentFixture {
    info: TorrentInfo,
    content: Vec<u8>,
}

type ReadOp = (usize, i32, u64, u32);

fn install_torrent(
    cache: &Arc<Mutex<CacheManager>>,
    store: &PieceStore,
    name: &str,
    num_pieces: usize,
) -> TorrentFixture {
    let (torrent_bytes, content) = build_torrent_named(name, PIECE_LENGTH, num_pieces);
    let info = TorrentInfo::from_bytes(torrent_bytes).unwrap();
    let info_hash = hex::encode(info.info_hash().unwrap());
    for piece_idx in 0..num_pieces as i32 {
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
    TorrentFixture { info, content }
}

fn split_plan(threads: usize, ops: &[ReadOp]) -> Vec<Vec<ReadOp>> {
    (0..threads)
        .map(|thread| ops.iter().skip(thread).step_by(threads).copied().collect())
        .collect()
}

fn run_concurrent_case(
    name: &str,
    fixtures: &[TorrentFixture],
    cache: &Arc<Mutex<CacheManager>>,
    plans: &[Vec<ReadOp>],
    ops_per_thread: usize,
) {
    let store = PieceStore::new(cache.clone());
    let stop = AtomicBool::new(false);
    let lock_waits: Mutex<Vec<u64>> = Mutex::new(Vec::new());
    let mut latencies: Vec<Vec<u64>> = vec![Vec::new(); plans.len()];
    let mut elapsed = Duration::ZERO;

    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let tick = Instant::now();
                let guard = cache.lock().unwrap();
                let waited = tick.elapsed().as_nanos() as u64;
                drop(guard);
                lock_waits.lock().unwrap().push(waited);
                std::thread::sleep(Duration::from_micros(50));
            }
        });
        let started = Instant::now();
        let readers: Vec<_> = latencies
            .iter_mut()
            .enumerate()
            .map(|(worker, lat)| {
                let plan = &plans[worker];
                let store = &store;
                scope.spawn(move || {
                    for step in 0..ops_per_thread {
                        let (fixture_idx, file_index, offset, size) = plan[step % plan.len()];
                        let fixture = &fixtures[fixture_idx];
                        let tick = Instant::now();
                        let outcome = store
                            .read_cached_range(&fixture.info, file_index, offset, size)
                            .unwrap();
                        lat.push(tick.elapsed().as_nanos() as u64);
                        match outcome {
                            CachedRangeRead::Ready(data) => {
                                let start = offset as usize;
                                assert_eq!(data.len(), size as usize);
                                assert_eq!(
                                    &data[..],
                                    &fixture.content[start..start + size as usize],
                                    "{name}: content mismatch at offset {offset}"
                                );
                            }
                            other => panic!("{name}: expected Ready, got {other:?}"),
                        }
                    }
                })
            })
            .collect();
        for reader in readers {
            reader.join().unwrap();
        }
        elapsed = started.elapsed();
        stop.store(true, Ordering::Relaxed);
    });

    let mut merged: Vec<u64> = latencies.into_iter().flatten().collect();
    merged.sort_unstable();
    let mut waits = lock_waits.into_inner().unwrap();
    waits.sort_unstable();
    let total_ops = merged.len();
    let over_10us = waits.iter().filter(|&&wait| wait > 10_000).count();
    let wait_at = |fraction: f64| -> u64 {
        if waits.is_empty() {
            0
        } else {
            waits[((waits.len() - 1) as f64 * fraction) as usize]
        }
    };
    println!(
        "{name}\tsummary\tthreads={}\tops={total_ops}\tops_per_s={:.0}\tmean_us={:.2}\tp50_us={:.2}\tp99_us={:.2}\tmax_us={:.2}\tlock_samples={}\tlock_wait_p50_ns={}\tlock_wait_p99_ns={}\tlock_wait_max_ns={}\tlock_wait_over_10us={over_10us}",
        plans.len(),
        total_ops as f64 / elapsed.as_secs_f64(),
        merged.iter().sum::<u64>() as f64 / total_ops as f64 / 1000.0,
        merged[total_ops / 2] as f64 / 1000.0,
        merged[total_ops * 99 / 100] as f64 / 1000.0,
        merged[total_ops - 1] as f64 / 1000.0,
        waits.len(),
        wait_at(0.5),
        wait_at(0.99),
        wait_at(1.0),
    );
}

#[test]
#[ignore = "microbenchmark; run with --release --ignored --nocapture"]
fn read_path_concurrent_microbench() {
    let dir = TempDir::new().unwrap();
    let cache = Arc::new(Mutex::new(
        CacheManager::new(dir.path(), MAX_CACHE_SIZE).unwrap(),
    ));
    let store = PieceStore::new(cache.clone());

    let single = install_torrent(&cache, &store, "range.bin", NUM_PIECES);
    let fixtures = vec![
        single,
        install_torrent(&cache, &store, "file_a.bin", 64),
        install_torrent(&cache, &store, "file_b.bin", 64),
        install_torrent(&cache, &store, "file_c.bin", 64),
    ];

    let small = 4096u32;
    let chunk = 131_072u32;
    let data_size = (PIECE_LENGTH * NUM_PIECES) as u64;
    let file_size = (PIECE_LENGTH * 64) as u64;

    let distinct_ranges: Vec<ReadOp> = (0..8000)
        .map(|k| (0, 0, (k * 16) % (data_size - small as u64), small))
        .collect();
    let same_piece_start = 128 * PIECE_LENGTH as u64;
    let same_piece: Vec<ReadOp> = (0..3840)
        .map(|k| (0, 0, same_piece_start + k * 16, small))
        .collect();
    let cross_piece: Vec<ReadOp> = (1..NUM_PIECES)
        .flat_map(|boundary| {
            (0..4).map(move |shift| {
                (
                    0,
                    0,
                    boundary as u64 * PIECE_LENGTH as u64 - chunk as u64 / 2 + shift * 16,
                    chunk,
                )
            })
        })
        .collect();
    let distinct_files: Vec<ReadOp> = (0..1000)
        .flat_map(|k| {
            let offset = (k * 16) % (file_size - small as u64);
            (0..4).map(move |fixture| (fixture, 0, offset, small))
        })
        .collect();

    let shapes: [(&str, &[ReadOp]); 4] = [
        ("concurrent_distinct_files", &distinct_files),
        ("concurrent_distinct_ranges", &distinct_ranges),
        ("concurrent_same_piece", &same_piece),
        ("concurrent_cross_piece", &cross_piece),
    ];
    for (name, ops) in shapes {
        run_concurrent_case(
            &format!("{name}_t1"),
            &fixtures,
            &cache,
            &split_plan(1, ops),
            20_000,
        );
        run_concurrent_case(
            &format!("{name}_t4"),
            &fixtures,
            &cache,
            &split_plan(4, ops),
            5_000,
        );
    }
}
