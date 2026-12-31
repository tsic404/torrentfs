//! The probe re-announce bypasses a tracker's minimum announce interval;
//! every other forced re-announce still honours it.
//!
//! A tracker that omits `min interval` gets libtorrent's 30 s default, and one
//! that returns a longer value asks clients to wait that long before another
//! announce. A cold read's discovery window is shorter than that, so the probe
//! path may clear the minimum interval — but publish-failure recovery and the
//! other `force_reannounce` callers cannot: they use the shared call, which must
//! keep waiting out what the tracker asked for.
//!
//! This test pins that split with a tracker that answers both a long `min
//! interval` and a long announce interval (so the periodic schedule never
//! interferes with the forced-call observations): the shared call must stay
//! silent for the observation window while the probe reaches the tracker at
//! once.

mod common;

use std::time::{Duration, Instant};

use common::{acquire_session_lock, create_single_piece_torrent, local_test_config, MiniTracker};
use torrentfs::{Session, TorrentInfo};

/// The tracker asks clients to wait an hour between announces; a read probe's
/// discovery window is seconds, which is the whole point of the exception.
const MIN_INTERVAL_SECS: u64 = 3600;
/// The forced-call observation window, comfortably shorter than the tracker's
/// minimum interval and than the probe's prompt path.
const OBSERVATION_WINDOW: Duration = Duration::from_secs(2);

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = local_test_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config
}

#[test]
fn probe_reannounce_bypasses_min_interval_while_shared_reannounce_waits_it_out() {
    let _lock = acquire_session_lock();
    let tracker = MiniTracker::start();
    tracker.set_min_interval(MIN_INTERVAL_SECS);
    tracker.set_leecher_announce_interval(3600);

    let (torrent_bytes, _content) =
        create_single_piece_torrent(&tracker.announce_url(), "tracker-min-interval.bin");
    let info = TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent");
    let temp_dir = tempfile::TempDir::new().expect("temp dir for save path");
    let mut session = Session::new(&quiet_config()).expect("create session");
    let handle = session
        .add_torrent(&info, temp_dir.path())
        .expect("add torrent to session");

    let first_announce_deadline = Instant::now() + Duration::from_secs(5);
    while tracker.announce_count() == 0 {
        assert!(
            Instant::now() < first_announce_deadline,
            "the torrent never sent its first announce"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_secs(1));

    let before = tracker.announce_count();
    assert!(
        handle.force_reannounce(),
        "force_reannounce must be accepted"
    );
    std::thread::sleep(OBSERVATION_WINDOW);
    assert_eq!(
        tracker.announce_count(),
        before,
        "the shared force_reannounce bypassed the tracker's min interval"
    );

    let probe_started = Instant::now();
    assert!(
        handle.force_probe_reannounce(),
        "force_probe_reannounce must be accepted"
    );
    while tracker.announce_count() == before {
        assert!(
            Instant::now() < probe_started + OBSERVATION_WINDOW,
            "the read probe did not reach the tracker promptly"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}
