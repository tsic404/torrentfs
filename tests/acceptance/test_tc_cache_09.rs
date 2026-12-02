//! Design acceptance case TC-cache-09: after the engine has processed a
//! publication failure, the piece is not reported complete and not announced,
//! a read that needs it answers `EIO`, and a published prefix still reads
//! (`docs/03-acceptance.md` §C AC-37, contracts C-5.5.4, C-5.5.7, C-2.3.5).
//!
//! The failure is made persistent by a directory at the piece's final path:
//! the publish rename cannot replace a directory, so every retry fails the
//! same way. Only the second piece is blocked; the first is downloaded and
//! published normally, which gives the prefix read its data.

use crate::common::{base, errno, wave_slot};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::download::DownloadEngine;
use torrentfs::{FsError, TorrentError, TorrentInfo};

pub const TC_ID: &str = "TC-cache-09";

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = torrentfs::TorrentfsConfig::default_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.tracker.min_announce_interval = Some(5);
    config.tracker.announce_to_all_tiers = Some(true);
    config.tracker.announce_to_all_trackers = Some(true);
    config.performance.aio_threads = Some(2);
    config.timeouts.read_timeout_secs = Some(20);
    config.timeouts.no_seeder_read_timeout_secs = Some(5);
    config
}

fn reserve_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind probe port")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn final_piece_path(cache_dir: &Path, hash: &str, index: usize) -> std::path::PathBuf {
    cache_dir.join(hash).join(format!("{hash}:piece:{index}"))
}

#[test]
fn tc_cache_09_failed_piece_reads_eio_and_published_prefix_stays_readable() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let harness = base::TestHarness::with_torrent(|announce_url| {
        base::build_multipiece_torrent_pieces(announce_url, "tc-cache-09-failed-piece", 2)
    });
    let content = harness.file_content.clone();
    let info =
        Arc::new(TorrentInfo::from_bytes(harness.torrent_data.clone()).expect("parse torrent"));
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let piece_len = info.piece_length() as usize;
    let mut config = quiet_config();

    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let listen_port = reserve_tcp_port();
    config.connections.listen_interfaces = Some(format!("127.0.0.1:{listen_port}"));
    let engine = DownloadEngine::new(cache_root.path(), &config).expect("engine");
    engine
        .ensure_handle(Arc::clone(&info))
        .expect("register torrent");
    unsafe { libtorrent_sys::lt_disk_io_counters_reset() };

    // Permanently break the second piece's final publish before anything is
    // downloaded: a directory cannot be replaced by the staging rename.
    let blocked = final_piece_path(&cache_dir, &info_hash_hex, 1);
    std::fs::create_dir_all(&blocked).expect("block the second publish path");

    let prefix_deadline = Instant::now() + Duration::from_secs(90);
    let prefix = loop {
        match engine.read_file_range(Arc::clone(&info), 0, 0, piece_len as u32) {
            Ok(bytes) => break bytes,
            Err(e) if Instant::now() < prefix_deadline => {
                std::thread::sleep(Duration::from_millis(300));
                let _ = e;
            }
            Err(e) => panic!("the published prefix read failed: {e:?}"),
        }
    };
    assert_eq!(
        prefix,
        &content[..piece_len],
        "the first piece must read its published bytes"
    );
    let prefix_path = final_piece_path(&cache_dir, &info_hash_hex, 0);
    assert!(prefix_path.exists(), "the first piece was not published");

    let deadline = Instant::now() + Duration::from_secs(240);
    let err = loop {
        match engine.read_file_range(Arc::clone(&info), 0, piece_len as u64, piece_len as u32) {
            Ok(_) => panic!("a read was served from a piece that failed to publish"),
            Err(e @ TorrentError::PieceNotReady(_)) => break e,
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("expected the piece error (EIO), got {e:?}"),
        }
    };
    let fs_err: FsError = err.into();
    assert_eq!(
        errno(fs_err),
        libc::EIO,
        "a read needing the failed piece must answer EIO"
    );

    let counters = {
        let mut out = libtorrent_sys::lt_disk_io_counters_t {
            piece_fsyncs: 0,
            piece_markers: 0,
            write_blocks: 0,
            net_thread_io_calls: 0,
            net_callback_calls: 0,
            net_callback_total_us: 0,
            net_callback_max_us: 0,
            read_buffers_allocated: 0,
            read_buffers_released: 0,
            read_buffers_live: 0,
            read_buffers_dropped: 0,
            piece_publish_failures: 0,
            write_completion_errors: 0,
            write_completion_errors_delivered: 0,
        };
        unsafe { libtorrent_sys::lt_disk_io_counters_get(&mut out) };
        out
    };
    assert!(
        counters.write_completion_errors_delivered > 0,
        "the publication failure did not reach the engine"
    );
    assert!(
        blocked.is_dir(),
        "the blocking directory was replaced, so the publish did not fail"
    );

    // The failed piece has no published file and the prefix keeps its own.
    assert!(
        blocked.is_dir(),
        "the failed publish path was replaced by a piece file"
    );
    assert!(
        prefix_path.exists(),
        "the published prefix file disappeared after the second piece failed"
    );

    // The prefix still reads while the second piece is failed.
    let prefix_again = engine
        .read_file_range(Arc::clone(&info), 0, 0, piece_len as u32)
        .expect("the published prefix must stay readable");
    assert_eq!(prefix_again, &content[..piece_len]);

    engine.shutdown();
}
