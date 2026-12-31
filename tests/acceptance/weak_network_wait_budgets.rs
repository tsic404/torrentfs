//! Design acceptance case TC-config-10: the frozen weak-network wait examples
//! produce the pinned read budgets and FUSE deadlines (175/180, 265/270,
//! 295/300 s); an exhausted discovery window with no seeder stops waiting for
//! a piece; a read entry's FUSE deadline answers `ENODATA` exactly once and
//! does not cancel the engine read (`docs/03-acceptance.md` §G AC-69/AC-60/
//! AC-17, `docs/04-verification.md` TC-config-10, C-4.2.7/C-4.2.8/C-4.2.9).
//!
//! Frozen design head: torrentfs-design@f4f63175e91f8c4c1952b78bc15460d308e3fd9c.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use torrentfs::fuse::fuse_read_deadline_secs;
use torrentfs::TorrentInfo;

use crate::common::{
    acquire_session_lock, build_multipiece_torrent_pieces, create_single_piece_torrent,
    daemon_config, fuse_mount_blocker, ingest_torrent_through_mount, read_with_deadline,
    wait_for_projection, wave_slot, Daemon, MiniTracker, MountGate, WaveSlot, DAEMON_MOUNT_TIMEOUT,
};
use crate::seed_peer::{PeerDelays, SeedPeer};

pub const TC_ID: &str = "TC-config-10";

const PROJECTION_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

/// The frozen weak-network examples: `(label, read_timeout, no_seeder,
/// discovery, expected budget, expected deadline)`. The budget is C-4.2.7's
/// `R + min(R, 10) + discovery window + min(R, no_seeder) + R`.
const WAIT_EXAMPLE_CASES: &[(&str, u64, u64, u64, u64, u64)] = &[
    ("default", 60, 15, 30, 175, 180),
    ("discovery-slow", 90, 15, 60, 265, 270),
    ("transfer-slow", 120, 15, 30, 295, 300),
];

/// The connection/discovery surface every case needs, with the `[timeouts]`
/// section left out so the default row exercises the shipped defaults.
fn base_config() -> String {
    r#"
[connections]
listen_interfaces = "127.0.0.1:0"
allow_multiple_connections_per_ip = true
peer_connect_timeout = 5

[dht]
enabled = false

[local_discovery]
lsd_enabled = true
upnp_enabled = false
natpmp_enabled = false

[tracker]
announce_to_all_trackers = true
announce_to_all_tiers = true
min_announce_interval = 5
"#
    .to_string()
}

/// The base config with the three read windows set explicitly.
fn config_with_timeouts(read: u64, no_seeder: u64, discovery: u64) -> String {
    format!(
        "{base}\n[timeouts]\nread_timeout_secs = {read}\nno_seeder_read_timeout_secs = {no_seeder}\npeer_discovery_wait_secs = {discovery}\n",
        base = base_config()
    )
}

/// Load `text` through the shipped file loader — read → parse → `validate()` →
/// `validate_enum_ranges()` — so the config surface under test is the one the
/// CLI and the container see, not the bare deserializer.
fn config_from_toml(text: &str) -> torrentfs::TorrentfsConfig {
    let mut file = tempfile::NamedTempFile::new().expect("temp config file");
    std::io::Write::write_all(&mut file, text.as_bytes()).expect("write temp config");
    torrentfs::TorrentfsConfig::from_file(file.path()).expect("test config must load")
}

/// Offline preflight: the shipped binary accepts the config and exits 0 (the
/// D criterion's preflight step).
fn config_check_exit_code(text: &str) -> i32 {
    let dir = tempfile::TempDir::new().expect("config dir");
    let path = dir.path().join("config.toml");
    std::fs::write(&path, text).expect("write config");
    let output = Command::new(env!("CARGO_BIN_EXE_torrentfs"))
        .args(["--config-check", "--config"])
        .arg(&path)
        .output()
        .expect("run torrentfs --config-check");
    assert!(
        output.status.success(),
        "--config-check rejected the config: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.status.code().unwrap_or(-1)
}

/// A daemon + tracker + projected torrent for one FUSE read scenario.
struct Rig {
    daemon: Daemon,
    mountpoint: PathBuf,
    tracker: MiniTracker,
    _slot: WaveSlot,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Rig {
    fn start(
        config: &str,
        torrent_name: &str,
        torrent_fn: impl FnOnce(&str) -> (Vec<u8>, Vec<u8>),
    ) -> (Rig, Vec<u8>, Vec<u8>) {
        assert!(
            fuse_mount_blocker().is_none(),
            "Rig::start called without checking fuse_mount_blocker() first"
        );
        let slot = wave_slot();
        let lock = acquire_session_lock();
        let mut daemon = Daemon::start(Some(config), "info");
        match daemon.wait_for_mount(DAEMON_MOUNT_TIMEOUT) {
            MountGate::Mounted => {}
            MountGate::Environment(detail) => {
                panic!("the environment refused the FUSE mount: {detail}")
            }
            MountGate::Failed(detail) => panic!("daemon did not mount:\n{detail}"),
        }
        let mountpoint = daemon.mountpoint();
        let tracker = MiniTracker::start();
        let (torrent_bytes, content) = torrent_fn(&tracker.announce_url());
        ingest_torrent_through_mount(&mountpoint, torrent_name, &torrent_bytes);
        assert!(
            wait_for_projection(&mountpoint, torrent_name, PROJECTION_TIMEOUT),
            "projection for {torrent_name} never appeared\n{}",
            daemon.output()
        );
        (
            Rig {
                daemon,
                mountpoint,
                tracker,
                _slot: slot,
                _lock: lock,
            },
            torrent_bytes,
            content,
        )
    }

    fn projected_file(&self, torrent_name: &str, info: &TorrentInfo) -> PathBuf {
        self.mountpoint
            .join("data")
            .join(torrent_name)
            .join(info.name())
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.daemon.signal(libc::SIGTERM);
        let _ = self.daemon.wait_for_exit(EXIT_TIMEOUT);
    }
}

/// Wait until the torrent's `.stats` is rendered from its persisted row: a
/// torrent `.stats` carries a `Peers:` line, while the temporary projection of
/// a freshly ingested torrent (C-2.5.3) does not. Reads of that temporary
/// projection answer `ENOENT`, so a case waits here before its first read.
fn wait_for_persisted_projection(mountpoint: &Path, torrent_name: &str, timeout: Duration) {
    let stats = mountpoint.join("data").join(torrent_name).join(".stats");
    let deadline = Instant::now() + timeout;
    loop {
        let text = std::fs::read_to_string(&stats).unwrap_or_default();
        if text
            .lines()
            .any(|line| line.trim_start().starts_with("Peers:"))
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "projection of {torrent_name} never left the temporary window"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Wait until the projection `.stats` reports a seed, so "there is a source"
/// is a precondition of the success read rather than part of its measurement.
fn wait_for_seed(projection: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(projection.join(".stats")) {
            if let Some(line) = text
                .lines()
                .find(|line| line.trim_start().starts_with("Peers:"))
            {
                if let Some((_, seeds)) = line.split_once("Seeds:") {
                    if seeds.trim().parse::<u32>().is_ok_and(|seeds| seeds >= 1) {
                        return true;
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    false
}

/// Read `path` once its projection has settled and return the outcome with the
/// wall-clock time the read itself took, so a case bounds the wait phase, not
/// the handover to the read entry.
fn read_timed(path: &Path, timeout: Duration) -> (std::io::Result<Vec<u8>>, Duration) {
    let start = Instant::now();
    let outcome = read_with_deadline(path, timeout);
    (outcome, start.elapsed())
}

/// Read exactly `len` bytes at `offset` with a wall-clock ceiling, returning
/// the outcome and the time the read took.
fn read_range_timed(
    path: &Path,
    offset: u64,
    len: usize,
    timeout: Duration,
) -> (std::io::Result<Vec<u8>>, Duration) {
    let (sender, receiver) = mpsc::channel();
    let read_path = path.to_path_buf();
    let start = Instant::now();
    std::thread::spawn(move || {
        let result = (|| -> std::io::Result<Vec<u8>> {
            let mut file = std::fs::File::open(&read_path)?;
            file.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; len];
            file.read_exact(&mut buf)?;
            Ok(buf)
        })();
        let _ = sender.send(result);
    });
    let outcome = receiver.recv_timeout(timeout).unwrap_or_else(|_| {
        panic!(
            "read of {} at offset {offset} did not return within {timeout:?} (the mount is hanging)",
            path.display()
        )
    });
    (outcome, start.elapsed())
}

/// Start a seeder after `delay`, so the swarm stays empty until a chosen point
/// inside (or after) a read's discovery window. The seeder is handed back over
/// the channel once it has announced.
fn start_seeder_after(
    delay: Duration,
    info_hash: [u8; 20],
    content: Vec<u8>,
    piece_len: usize,
    announce_url: &str,
) -> mpsc::Receiver<SeedPeer> {
    let (sender, receiver) = mpsc::channel();
    let announce_url = announce_url.to_string();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        let seeder = SeedPeer::start(info_hash, content, piece_len, &announce_url);
        let _ = sender.send(seeder);
    });
    receiver
}

/// Each frozen example resolves to its pinned budget, and the FUSE deadline is
/// the production deadline computation (not a literal `+ 5`). The default row
/// omits `[timeouts]` entirely; revoking an explicit override restores the
/// shipped defaults.
#[test]
fn weak_network_budget_and_deadline_pairs() {
    let cache_dir = tempfile::TempDir::new().unwrap();
    for (label, read, no_seeder, discovery, budget, deadline) in WAIT_EXAMPLE_CASES {
        let text = if *label == "default" {
            base_config()
        } else {
            config_with_timeouts(*read, *no_seeder, *discovery)
        };
        eprintln!("[{TC_ID}] {label}: config accepted by --config-check");
        assert_eq!(config_check_exit_code(&text), 0, "{label}");

        let config = config_from_toml(&text);
        assert_eq!(
            config.timeouts.resolved_read_timeout_secs(),
            *read,
            "{label}: read timeout must resolve as configured or defaulted"
        );
        assert_eq!(
            config.timeouts.resolved_peer_discovery_wait_secs(),
            *discovery,
            "{label}: discovery wait must resolve as configured or defaulted"
        );
        assert_eq!(
            config.timeouts.resolved_no_seeder_read_timeout_secs(),
            *no_seeder,
            "{label}: no-seeder wait must resolve as configured or defaulted"
        );
        assert_eq!(
            config.timeouts.resolved_peer_wait_cap_secs(),
            None,
            "{label}: the examples leave the discovery window uncapped"
        );

        let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &config)
            .unwrap_or_else(|e| panic!("{label}: engine must start: {e:?}"));
        assert_eq!(
            engine.read_wait_budget_secs(),
            *budget,
            "{label}: engine read budget must be the pinned value"
        );
        assert_eq!(
            fuse_read_deadline_secs(engine.read_wait_budget_secs()),
            *deadline,
            "{label}: FUSE deadline must come from the production deadline computation"
        );
        engine.shutdown();
    }

    // Revoking the explicit transfer-slow override restores the shipped
    // defaults (60 / 30 / uncapped / 15) and the default budget/deadline pair.
    let explicit = config_from_toml(&config_with_timeouts(120, 15, 30));
    assert_eq!(explicit.timeouts.resolved_read_timeout_secs(), 120);
    assert_eq!(explicit.timeouts.resolved_peer_discovery_wait_secs(), 30);
    assert_eq!(explicit.timeouts.resolved_no_seeder_read_timeout_secs(), 15);

    let revoked = config_from_toml(&base_config());
    assert_eq!(
        revoked.timeouts.resolved_read_timeout_secs(),
        60,
        "revoking the override restores the default read timeout"
    );
    assert_eq!(
        revoked.timeouts.resolved_peer_discovery_wait_secs(),
        30,
        "revoking the override restores the default discovery wait"
    );
    assert_eq!(
        revoked.timeouts.resolved_no_seeder_read_timeout_secs(),
        15,
        "revoking the override restores the default no-seeder wait"
    );
    let engine = torrentfs::download::DownloadEngine::new(cache_dir.path(), &revoked)
        .expect("engine must start on the revoked config");
    assert_eq!(
        engine.read_wait_budget_secs(),
        175,
        "the revoked config restores the default 175 s budget"
    );
    assert_eq!(
        fuse_read_deadline_secs(engine.read_wait_budget_secs()),
        180,
        "the revoked config restores the default 180 s FUSE deadline"
    );
    engine.shutdown();
}

/// A seeder that joins after the default discovery window is too late for the
/// default wait: the read answers `ENODATA` with the discovery-window
/// diagnostic. The same seeder inside the extended discovery window lets the
/// read return the correct source bytes, and a late seeder that joins after the
/// default failure is still served by the same daemon.
#[test]
fn late_seeder_needs_the_extended_discovery_window() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }

    // Default window: discovery waits 30 s, so a seeder joining at 40 s is too
    // late — the read settles with ENODATA and the discovery diagnostic.
    let (rig, torrent_bytes, content) = Rig::start(
        &base_config(),
        "weak-network-late-join.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "weak-network-late-join"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-late-join.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-late-join.torrent",
        PROJECTION_TIMEOUT,
    );

    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    let seeder_rx = start_seeder_after(
        Duration::from_secs(40),
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
    );

    let (outcome, elapsed) = read_timed(&file, Duration::from_secs(90));
    let error = outcome.expect_err("a read with no seeder inside the default window must fail");
    eprintln!("[{TC_ID}] default window: ENODATA after {elapsed:?}");
    assert_eq!(
        error.raw_os_error(),
        Some(libc::ENODATA),
        "the default-window read must answer ENODATA, got {error:?}\n{}",
        rig.daemon.output()
    );
    assert!(
        elapsed >= Duration::from_secs(25) && elapsed < Duration::from_secs(40),
        "the read must wait out the discovery window, not fail early or after the seeder \
         joined (elapsed {elapsed:?})"
    );
    let output = rig.daemon.output();
    assert!(
        output.contains("no seeder connected") && output.contains("peer-discovery window"),
        "the discovery failure must carry the phase diagnostic\n{output}"
    );

    // The seeder joins after the default failure; the same daemon still serves
    // it on a later read.
    let seeder = seeder_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the delayed seeder never started");
    let projection = rig
        .mountpoint
        .join("data")
        .join("weak-network-late-join.torrent");
    assert!(
        wait_for_seed(&projection, PROJECTION_TIMEOUT),
        "the daemon never met the seeder that joined after the default failure\n{}",
        rig.daemon.output()
    );
    let served = read_with_deadline(&file, Duration::from_secs(90)).unwrap_or_else(|e| {
        panic!(
            "read after the late seeder joined failed: {e}\n{}",
            rig.daemon.output()
        )
    });
    assert_eq!(
        served, content,
        "the read after the late seeder joined returned the wrong bytes"
    );
    assert!(
        seeder.pieces_served() >= 1,
        "the late seeder served no pieces\n{}",
        rig.daemon.output()
    );
    // Release this daemon (and its session lock) before the contrast window.
    drop(rig);

    // Extended discovery window: the frozen discovery-slow example (90 s read
    // timeout, 60 s discovery wait). The same seeder joins at 40 s; the cold
    // flight re-announces every quarter of its window (15/30/45 s), so the
    // 45 s announce is the first one after the seeder joined and the read
    // discovers it before the window ends.
    let (rig, torrent_bytes, content) = Rig::start(
        &config_with_timeouts(90, 15, 60),
        "weak-network-extended-join.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "weak-network-extended-join"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-extended-join.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-extended-join.torrent",
        PROJECTION_TIMEOUT,
    );
    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    let seeder_rx = start_seeder_after(
        Duration::from_secs(40),
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
    );

    let (outcome, elapsed) = read_timed(&file, Duration::from_secs(90));
    eprintln!("[{TC_ID}] extended window: read returned after {elapsed:?}");
    let served = outcome.unwrap_or_else(|e| {
        panic!(
            "the extended-window read failed: {e}\n{}",
            rig.daemon.output()
        )
    });
    assert_eq!(
        served, content,
        "the extended-window read returned the wrong bytes"
    );
    assert!(
        elapsed >= Duration::from_secs(35),
        "the read did not wait for the late seeder inside the extended window (elapsed {elapsed:?})"
    );
    let seeder = seeder_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the delayed seeder never started");
    assert!(
        seeder.pieces_served() >= 1,
        "the extended-window seeder served no pieces\n{}",
        rig.daemon.output()
    );
}

/// A seeder that is connected but answers its first piece after the default
/// read timeout is too slow for the default window: the read answers `ENODATA`
/// with the slow-swarm diagnostic. The same piece delay inside the extended
/// read timeout returns the correct source bytes.
#[test]
fn late_first_piece_needs_the_extended_read_timeout() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }

    let delays = PeerDelays {
        handshake: Duration::from_secs(0),
        piece: Duration::from_secs(75),
    };

    // Default read timeout (60 s): the first piece arrives at 75 s, so the
    // read settles with ENODATA and the slow-swarm diagnostic.
    let (rig, torrent_bytes, content) = Rig::start(
        &base_config(),
        "weak-network-late-piece.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "weak-network-late-piece"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-late-piece.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-late-piece.torrent",
        PROJECTION_TIMEOUT,
    );
    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    let seeder = SeedPeer::start_delayed(
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
        delays,
    );
    let projection = rig
        .mountpoint
        .join("data")
        .join("weak-network-late-piece.torrent");
    assert!(
        wait_for_seed(&projection, PROJECTION_TIMEOUT),
        "the daemon never met the connected seeder\n{}",
        rig.daemon.output()
    );

    let (outcome, elapsed) = read_timed(&file, Duration::from_secs(90));
    let error = outcome.expect_err("a read whose first piece is too slow must fail");
    eprintln!("[{TC_ID}] default read timeout: ENODATA after {elapsed:?}");
    assert_eq!(
        error.raw_os_error(),
        Some(libc::ENODATA),
        "the slow-swarm read must answer ENODATA, got {error:?}\n{}",
        rig.daemon.output()
    );
    assert!(
        elapsed >= Duration::from_secs(55) && elapsed < Duration::from_secs(75),
        "the read must wait out the piece-wait window, not fail early or after the piece \
         arrived (elapsed {elapsed:?})"
    );
    let output = rig.daemon.output();
    assert!(
        output.contains("read stalled on a slow swarm")
            && output.contains("piece-wait window")
            && output.contains("raise [timeouts] read_timeout_secs"),
        "the slow-swarm failure must carry the phase diagnostic\n{output}"
    );
    let _ = seeder;
    // Release this daemon (and its session lock) before the contrast window.
    drop(rig);

    // Extended read timeout (120 s): the same 75 s piece delay is inside the
    // window, so the read returns the correct source bytes.
    let (rig, torrent_bytes, content) = Rig::start(
        &config_with_timeouts(120, 15, 30),
        "weak-network-extended-piece.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "weak-network-extended-piece"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-extended-piece.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-extended-piece.torrent",
        PROJECTION_TIMEOUT,
    );
    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    let seeder = SeedPeer::start_delayed(
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
        delays,
    );
    let projection = rig
        .mountpoint
        .join("data")
        .join("weak-network-extended-piece.torrent");
    assert!(
        wait_for_seed(&projection, PROJECTION_TIMEOUT),
        "the daemon never met the connected seeder\n{}",
        rig.daemon.output()
    );

    let (outcome, elapsed) = read_timed(&file, Duration::from_secs(100));
    eprintln!("[{TC_ID}] extended read timeout: read returned after {elapsed:?}");
    let served = outcome.unwrap_or_else(|e| {
        panic!(
            "the extended read-timeout read failed: {e}\n{}",
            rig.daemon.output()
        )
    });
    assert_eq!(
        served, content,
        "the extended read-timeout read returned the wrong bytes"
    );
    assert!(
        elapsed >= Duration::from_secs(70),
        "the read did not wait for the delayed first piece (elapsed {elapsed:?})"
    );
    assert!(
        seeder.pieces_served() >= 1,
        "the extended read-timeout seeder served no pieces\n{}",
        rig.daemon.output()
    );
}

/// The frozen transfer-slow example (120 s read timeout, 30 s discovery wait):
/// a seeder is already online when the read starts, but answers its first
/// piece only at 45 s.  The read must leave the discovery window as soon as
/// the cold flight learns the seeder's address and wait the piece out in the
/// piece-wait phase — an expired 30 s discovery window must not settle it
/// with `ENODATA`.
#[test]
fn present_seeder_with_slow_first_piece_waits_in_piece_wait() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }

    let (rig, torrent_bytes, content) = Rig::start(
        &config_with_timeouts(120, 15, 30),
        "weak-network-transfer-slow.torrent",
        |announce_url| create_single_piece_torrent(announce_url, "weak-network-transfer-slow"),
    );
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-transfer-slow.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-transfer-slow.torrent",
        PROJECTION_TIMEOUT,
    );
    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    let seeder = SeedPeer::start_delayed(
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
        PeerDelays {
            handshake: Duration::from_secs(0),
            piece: Duration::from_secs(45),
        },
    );

    // The read starts with the swarm still empty in the daemon's view: the
    // cold flight has to announce to learn the seeder's address, then hand
    // the wait over to the piece-wait phase for the 45 s piece.
    let (outcome, elapsed) = read_timed(&file, Duration::from_secs(100));
    eprintln!("[{TC_ID}] transfer-slow example: read returned after {elapsed:?}");
    let served = outcome.unwrap_or_else(|e| {
        panic!(
            "the transfer-slow read failed: {e}\n{}",
            rig.daemon.output()
        )
    });
    assert_eq!(
        served, content,
        "the transfer-slow read returned the wrong bytes"
    );
    assert!(
        elapsed >= Duration::from_secs(40),
        "the read did not wait for the delayed first piece (elapsed {elapsed:?})"
    );
    let output = rig.daemon.output();
    assert!(
        !output.contains("peer-discovery window"),
        "the read settled in the discovery phase instead of waiting for the piece\n{output}"
    );
    assert!(
        output.contains("swarm empty"),
        "the read did not start with a discovery probe\n{output}"
    );
    // The switch into piece-wait must happen when the seeder appears, inside
    // the 30 s discovery window — not at the deadline.  The daemon logs the
    // transition with the peer-wait time it spent, so the assertion reads that
    // positive event instead of inferring it from the final outcome.
    let switch_line = output
        .lines()
        .find(|line| line.contains("peer discovered; entering piece-wait after "))
        .unwrap_or_else(|| {
            panic!(
                "the read never left peer-wait for piece-wait while the seeder \
                 was reachable inside the 30s discovery window\n{output}"
            )
        });
    let switched_after: u64 = switch_line
        .rsplit_once("entering piece-wait after ")
        .and_then(|(_, rest)| rest.split('s').next())
        .and_then(|secs| secs.trim().parse().ok())
        .unwrap_or_else(|| panic!("unparseable piece-wait transition line: {switch_line}"));
    assert!(
        switched_after < 30,
        "the read entered piece-wait after {switched_after}s, outside the 30s \
         discovery window\n{output}"
    );
    assert!(
        !output.contains("peer discovery window elapsed"),
        "the read left peer-wait only at the 30s deadline instead of as soon \
         as the seeder appeared\n{output}"
    );
    assert!(
        elapsed > Duration::from_secs(30),
        "the first piece arrived before the 30s discovery window ended, so the \
         delayed-piece wait was not exercised (elapsed {elapsed:?})"
    );
    assert!(
        seeder.pieces_served() >= 1,
        "the delayed seeder served no pieces\n{output}"
    );
}

/// With a single download worker, a read entry whose engine read is still
/// queued hits its own FUSE deadline: it answers `ENODATA` once while the
/// daemon logs a pending-table expiry, and the engine read is not cancelled —
/// a seeder that joins afterwards is still served by the same daemon.
#[test]
fn fuse_deadline_expires_once_and_keeps_engine_read() {
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("SKIP {TC_ID}: this environment cannot mount FUSE ({blocker})");
        return;
    }

    let config = format!(
        "{}\n[concurrency]\ndownload_workers = 1\n",
        daemon_config(12, 4, 6)
    );
    const PIECE_COUNT: usize = 4;
    let (rig, torrent_bytes, content) =
        Rig::start(&config, "weak-network-deadline.torrent", |announce_url| {
            build_multipiece_torrent_pieces(announce_url, "weak-network-deadline", PIECE_COUNT)
        });
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent"));
    let file = rig.projected_file("weak-network-deadline.torrent", &info);
    wait_for_persisted_projection(
        &rig.mountpoint,
        "weak-network-deadline.torrent",
        PROJECTION_TIMEOUT,
    );

    let info_hash = info.info_hash().expect("info hash");
    let piece_len = info.piece_length() as usize;
    // A seeder that completes the handshake and stays connected but delays
    // every PIECE reply beyond the read window, so each read parks on the
    // piece-wait window (and settles via the engine's slow-swarm timeout)
    // instead of fast-failing on an empty swarm. The delay is long enough
    // that the seeder remains a counted, connected seed for the whole case.
    let delayed_seeder = SeedPeer::start_delayed(
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
        PeerDelays {
            handshake: Duration::ZERO,
            piece: Duration::from_secs(60),
        },
    );

    // Wait for the delayed seeder to connect before reading, so every read
    // parks on the piece-wait window rather than fast-failing on an empty
    // swarm.
    let projection = rig
        .mountpoint
        .join("data")
        .join("weak-network-deadline.torrent");
    assert!(
        wait_for_seed(&projection, PROJECTION_TIMEOUT),
        "the daemon never met the delayed seeder\n{}",
        rig.daemon.output()
    );

    // Five distinct-range reads at once. With one download worker the first
    // four park for the piece-wait window and settle; the fifth's job is still
    // queued when its FUSE deadline (budget 44 s + 5 s margin) expires.
    const READ_LEN: usize = 32 * 1024;
    let offsets: [u64; 5] = [0, 32 * 1024, 64 * 1024, 96 * 1024, 128 * 1024];
    let (sender, receiver) = mpsc::channel();
    let mut handles = Vec::new();
    for offset in offsets {
        let path = file.clone();
        let sender = sender.clone();
        handles.push(std::thread::spawn(move || {
            let _ = sender.send(read_range_timed(
                &path,
                offset,
                READ_LEN,
                Duration::from_secs(90),
            ));
        }));
    }
    drop(sender);

    let mut elapsed = Vec::new();
    for _ in 0..offsets.len() {
        let (outcome, read_elapsed) = receiver
            .recv_timeout(Duration::from_secs(120))
            .expect("a deadline read never returned");
        let error = outcome.expect_err("a deadline-expired read must answer ENODATA");
        assert_eq!(
            error.raw_os_error(),
            Some(libc::ENODATA),
            "a deadline read must answer ENODATA once, got {error:?}\n{}",
            rig.daemon.output()
        );
        eprintln!("[{TC_ID}] deadline read answered ENODATA after {read_elapsed:?}");
        elapsed.push(read_elapsed);
    }
    for handle in handles {
        handle.join().expect("a deadline read thread panicked");
    }

    let output = rig.daemon.output();
    assert!(
        output.contains("entries expired (deadline exceeded)"),
        "no FUSE deadline expiry was logged; the deadline path was not exercised\n{output}"
    );
    let max_elapsed = *elapsed.iter().max().expect("at least one deadline read");
    assert!(
        max_elapsed >= Duration::from_secs(40),
        "no read entry waited for its FUSE deadline (max elapsed {max_elapsed:?})"
    );
    // Tear down the delayed seeder before the real one joins, so the engine
    // cannot keep requesting from a peer that never answers within a window.
    drop(delayed_seeder);

    // The engine read was not cancelled: a real seeder that joins afterwards is
    // served by the same daemon and returns the correct bytes.
    let seeder = SeedPeer::start(
        info_hash,
        content.clone(),
        piece_len,
        &rig.tracker.announce_url(),
    );
    let projection = rig
        .mountpoint
        .join("data")
        .join("weak-network-deadline.torrent");
    assert!(
        wait_for_seed(&projection, PROJECTION_TIMEOUT),
        "the daemon never met the seeder that joined after the deadline expiry\n{}",
        rig.daemon.output()
    );
    let served = read_with_deadline(&file, Duration::from_secs(90)).unwrap_or_else(|e| {
        panic!(
            "read after the deadline expiry failed: {e}\n{}",
            rig.daemon.output()
        )
    });
    assert_eq!(
        served, content,
        "the read after the deadline expiry returned the wrong bytes"
    );
    assert!(
        seeder.pieces_served() >= 1,
        "the engine read was cancelled: the seeder served no pieces\n{}",
        rig.daemon.output()
    );
}
