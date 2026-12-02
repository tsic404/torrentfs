//! Design acceptance case TC-cache-07: v1, v2-only and hybrid torrents,
//! including a short tail piece, a piece that crosses a file boundary and
//! explicit pad intervals, complete only after their pieces are published and
//! never wait for padding that is never transferred
//! (`docs/03-acceptance.md` §C AC-35, contracts C-5.5.2, C-3.4.2).
//!
//! Every format is downloaded for real from an empty cache. The publish of the
//! first piece is blocked with the product's piece lock; while it is held the
//! piece is neither complete nor published, and it completes only after the
//! block is released. Published files are then checked for their exact size,
//! which is how a layout that waits for untransferable pad blocks fails this
//! case (it would never complete).

use crate::common::{base, local_test_config, wave_slot};
use sha2::{Digest, Sha256};
use std::ffi::CString;
use std::path::Path;
use std::time::{Duration, Instant};

use torrentfs::{Session, TorrentInfo};

pub const TC_ID: &str = "TC-cache-07";

const BLOCK: usize = 16_384;

fn quiet_config() -> torrentfs::TorrentfsConfig {
    let mut config = local_test_config();
    config.dht.enabled = Some(false);
    config.local_discovery.lsd_enabled = Some(false);
    config.local_discovery.upnp_enabled = Some(false);
    config.local_discovery.natpmp_enabled = Some(false);
    config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
    config
}

fn wait_until(timeout: Duration, condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

fn has_staging_file(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".part"))
        })
        .unwrap_or(false)
}

// ── fixture builders ────────────────────────────────────────────────────────

fn ben_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(bytes.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(bytes);
}

fn ben_int(out: &mut Vec<u8>, value: u64) {
    out.push(b'i');
    out.extend_from_slice(value.to_string().as_bytes());
    out.push(b'e');
}

fn sha1(bytes: &[u8]) -> [u8; 20] {
    use sha1_smol::Sha1;
    let mut hasher = Sha1::new();
    hasher.update(bytes);
    hasher.digest().bytes()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn sha256_pair(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

/// Merkle root of the 16 KiB leaves of one file, padded to a power of two —
/// the shape these fixtures produce.
fn merkle_root(leaves: &[[u8; 32]]) -> [u8; 32] {
    let target = leaves.len().next_power_of_two();
    let mut layer = leaves.to_vec();
    layer.resize(target, [0u8; 32]);
    while layer.len() > 1 {
        layer = layer
            .chunks(2)
            .map(|pair| sha256_pair(&pair[0], &pair[1]))
            .collect();
    }
    layer[0]
}

fn block_hashes(data: &[u8]) -> Vec<[u8; 32]> {
    data.chunks(BLOCK).map(sha256).collect()
}

fn patterned(size: usize, modulus: usize) -> Vec<u8> {
    (0..size).map(|i| (i % modulus) as u8).collect()
}

struct Fixture {
    torrent: Vec<u8>,
    /// Real files in torrent order: path inside the torrent, bytes.
    files: Vec<(Vec<u8>, Vec<u8>)>,
    /// Expected published piece sizes, in index order.
    piece_sizes: Vec<usize>,
    /// Single-file torrents place one file at `<save>/<name>`; multi-file ones
    /// place their entries under `<save>/<name>/`.
    is_single_file: bool,
}

/// v1-style torrent with explicit `attr: p` pads between piece-aligned files;
/// `include_v2` also emits the BEP 52 file tree and meta version (hybrid).
fn padded_fixture(
    name: &str,
    files: &[(&[u8], Vec<u8>)],
    piece_len: usize,
    announce_url: &str,
    include_v2: bool,
) -> Fixture {
    let mut stream = Vec::new();
    let mut pads = Vec::with_capacity(files.len());
    for (_, data) in files {
        stream.extend_from_slice(data);
        let pad = (piece_len - data.len() % piece_len) % piece_len;
        pads.push(pad);
        stream.resize(stream.len() + pad, 0);
    }
    let pieces: Vec<Vec<u8>> = stream.chunks(piece_len).map(<[u8]>::to_vec).collect();
    let piece_hashes: Vec<u8> = pieces.iter().flat_map(|piece| sha1(piece)).collect();

    let mut tree = Vec::new();
    tree.push(b'd');
    for ((file_name, data), _) in files.iter().zip(&pads) {
        ben_bytes(&mut tree, *file_name);
        tree.push(b'd');
        ben_bytes(&mut tree, b"");
        tree.push(b'd');
        ben_bytes(&mut tree, b"length");
        ben_int(&mut tree, data.len() as u64);
        ben_bytes(&mut tree, b"pieces root");
        ben_bytes(&mut tree, &merkle_root(&block_hashes(data)));
        tree.push(b'e');
        tree.push(b'e');
    }
    tree.push(b'e');

    let mut v1_files = Vec::new();
    v1_files.push(b'l');
    let push_file = |out: &mut Vec<u8>, size: usize, names: &[&[u8]]| {
        out.push(b'd');
        ben_bytes(out, b"length");
        ben_int(out, size as u64);
        ben_bytes(out, b"path");
        out.push(b'l');
        for name in names {
            ben_bytes(out, name);
        }
        out.push(b'e');
        out.push(b'e');
    };
    let push_pad = |out: &mut Vec<u8>, size: usize| {
        out.push(b'd');
        ben_bytes(out, b"attr");
        ben_bytes(out, b"p");
        ben_bytes(out, b"length");
        ben_int(out, size as u64);
        ben_bytes(out, b"path");
        out.push(b'l');
        ben_bytes(out, b".pad");
        ben_bytes(out, size.to_string().as_bytes());
        out.push(b'e');
        out.push(b'e');
    };
    for ((file_name, data), pad) in files.iter().zip(&pads) {
        push_file(&mut v1_files, data.len(), &[*file_name]);
        if *pad > 0 {
            push_pad(&mut v1_files, *pad);
        }
    }
    v1_files.push(b'e');

    let mut info = Vec::new();
    info.push(b'd');
    if include_v2 {
        ben_bytes(&mut info, b"file tree");
        info.extend_from_slice(&tree);
    }
    ben_bytes(&mut info, b"files");
    info.extend_from_slice(&v1_files);
    if include_v2 {
        ben_bytes(&mut info, b"meta version");
        ben_int(&mut info, 2);
    }
    ben_bytes(&mut info, b"name");
    ben_bytes(&mut info, name.as_bytes());
    ben_bytes(&mut info, b"piece length");
    ben_int(&mut info, piece_len as u64);
    ben_bytes(&mut info, b"pieces");
    ben_bytes(&mut info, &piece_hashes);
    info.push(b'e');

    let mut torrent = Vec::new();
    torrent.push(b'd');
    ben_bytes(&mut torrent, b"announce");
    ben_bytes(&mut torrent, announce_url.as_bytes());
    ben_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(&info);
    ben_bytes(&mut torrent, b"piece layers");
    torrent.extend_from_slice(b"de");
    torrent.push(b'e');

    Fixture {
        torrent,
        files: files
            .iter()
            .map(|(name, data)| (name.to_vec(), data.clone()))
            .collect(),
        piece_sizes: pieces.iter().map(Vec::len).collect(),
        is_single_file: false,
    }
}

/// v2-only torrent: short files, each padded to a piece boundary, so every
/// piece's transferable payload is just the file and the pad tail is never
/// requested.
fn v2_only_fixture(
    name: &str,
    files: &[(&[u8], Vec<u8>)],
    piece_len: usize,
    announce_url: &str,
) -> Fixture {
    let mut tree = Vec::new();
    tree.push(b'd');
    for (file_name, data) in files {
        ben_bytes(&mut tree, *file_name);
        tree.push(b'd');
        ben_bytes(&mut tree, b"");
        tree.push(b'd');
        ben_bytes(&mut tree, b"length");
        ben_int(&mut tree, data.len() as u64);
        ben_bytes(&mut tree, b"pieces root");
        ben_bytes(&mut tree, &merkle_root(&block_hashes(data)));
        tree.push(b'e');
        tree.push(b'e');
    }
    tree.push(b'e');

    let mut info = Vec::new();
    info.push(b'd');
    ben_bytes(&mut info, b"file tree");
    info.extend_from_slice(&tree);
    ben_bytes(&mut info, b"meta version");
    ben_int(&mut info, 2);
    ben_bytes(&mut info, b"name");
    ben_bytes(&mut info, name.as_bytes());
    ben_bytes(&mut info, b"piece length");
    ben_int(&mut info, piece_len as u64);
    info.push(b'e');

    let mut torrent = Vec::new();
    torrent.push(b'd');
    ben_bytes(&mut torrent, b"announce");
    ben_bytes(&mut torrent, announce_url.as_bytes());
    ben_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(&info);
    ben_bytes(&mut torrent, b"piece layers");
    torrent.extend_from_slice(b"de");
    torrent.push(b'e');

    Fixture {
        torrent,
        files: files
            .iter()
            .map(|(name, data)| (name.to_vec(), data.clone()))
            .collect(),
        piece_sizes: files.iter().map(|(_, data)| data.len()).collect(),
        is_single_file: false,
    }
}

/// v1 single-file torrent with real piece hashes (short tail when the content
/// is not a whole number of pieces).
fn v1_single(name: &str, content: &[u8], piece_len: usize, announce_url: &str) -> Fixture {
    let count = content.len().div_ceil(piece_len).max(1);
    let mut hashes = Vec::with_capacity(count * 20);
    for index in 0..count {
        let start = index * piece_len;
        let end = (start + piece_len).min(content.len());
        hashes.extend_from_slice(&sha1(&content[start..end]));
    }
    let mut info = Vec::new();
    info.push(b'd');
    ben_bytes(&mut info, b"length");
    ben_int(&mut info, content.len() as u64);
    ben_bytes(&mut info, b"name");
    ben_bytes(&mut info, name.as_bytes());
    ben_bytes(&mut info, b"piece length");
    ben_int(&mut info, piece_len as u64);
    ben_bytes(&mut info, b"pieces");
    ben_bytes(&mut info, &hashes);
    info.push(b'e');
    let mut torrent = Vec::new();
    torrent.push(b'd');
    ben_bytes(&mut torrent, b"announce");
    ben_bytes(&mut torrent, announce_url.as_bytes());
    ben_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(&info);
    torrent.push(b'e');
    Fixture {
        torrent,
        files: vec![(name.as_bytes().to_vec(), content.to_vec())],
        piece_sizes: (0..count)
            .map(|index| (content.len() - index * piece_len).min(piece_len))
            .collect(),
        is_single_file: true,
    }
}

/// v1 multi-file torrent whose pieces cross file boundaries.
fn v1_cross_file(
    name: &str,
    files: &[(&str, Vec<u8>)],
    piece_len: usize,
    announce_url: &str,
) -> Fixture {
    let flat: Vec<u8> = files
        .iter()
        .flat_map(|(_, content)| content.iter().copied())
        .collect();
    let count = flat.len().div_ceil(piece_len).max(1);
    let mut hashes = Vec::with_capacity(count * 20);
    for index in 0..count {
        let start = index * piece_len;
        let end = (start + piece_len).min(flat.len());
        hashes.extend_from_slice(&sha1(&flat[start..end]));
    }
    let mut list = Vec::new();
    list.push(b'l');
    for (path, content) in files {
        list.push(b'd');
        ben_bytes(&mut list, b"length");
        ben_int(&mut list, content.len() as u64);
        ben_bytes(&mut list, b"path");
        list.push(b'l');
        for component in path.split('/') {
            ben_bytes(&mut list, component.as_bytes());
        }
        list.push(b'e');
        list.push(b'e');
    }
    list.push(b'e');

    let mut info = Vec::new();
    info.push(b'd');
    ben_bytes(&mut info, b"files");
    info.extend_from_slice(&list);
    ben_bytes(&mut info, b"name");
    ben_bytes(&mut info, name.as_bytes());
    ben_bytes(&mut info, b"piece length");
    ben_int(&mut info, piece_len as u64);
    ben_bytes(&mut info, b"pieces");
    ben_bytes(&mut info, &hashes);
    info.push(b'e');

    let mut torrent = Vec::new();
    torrent.push(b'd');
    ben_bytes(&mut torrent, b"announce");
    ben_bytes(&mut torrent, announce_url.as_bytes());
    ben_bytes(&mut torrent, b"info");
    torrent.extend_from_slice(&info);
    torrent.push(b'e');
    Fixture {
        torrent,
        files: files
            .iter()
            .map(|(path, content)| (path.as_bytes().to_vec(), content.clone()))
            .collect(),
        piece_sizes: (0..count)
            .map(|index| (flat.len() - index * piece_len).min(piece_len))
            .collect(),
        is_single_file: false,
    }
}

// ── execution ───────────────────────────────────────────────────────────────

/// The product's piece lock, released on drop so teardown cannot deadlock.
struct PieceLock(CString);

impl PieceLock {
    fn new(info_hash_hex: &str) -> Self {
        let hash = CString::new(info_hash_hex).expect("hash as C string");
        unsafe { libtorrent_sys::lt_lock_piece_read(hash.as_ptr()) };
        PieceLock(hash)
    }
}

impl Drop for PieceLock {
    fn drop(&mut self) {
        unsafe { libtorrent_sys::lt_unlock_piece_read(self.0.as_ptr()) };
    }
}

/// Keeps the seeder, tracker and temp roots alive while the downloader is used.
struct Swarm {
    #[allow(dead_code)]
    downloader: Session,
    #[allow(dead_code)]
    seeder: Session,
    #[allow(dead_code)]
    seed_root: tempfile::TempDir,
    #[allow(dead_code)]
    cache_root: tempfile::TempDir,
}

fn run_fixture(fixture: &Fixture, label: &str) -> Swarm {
    let info = TorrentInfo::from_bytes(fixture.torrent.clone()).expect("parse torrent");
    let info_hash = info.info_hash().expect("info hash");
    let info_hash_hex = hex::encode(info_hash);
    let name = info.name();

    let seed_root = tempfile::TempDir::new().expect("seed root");
    if fixture.is_single_file {
        let (_, data) = &fixture.files[0];
        std::fs::write(seed_root.path().join(&name), data).expect("seed file");
    } else {
        for (path, data) in &fixture.files {
            let path = seed_root
                .path()
                .join(&name)
                .join(String::from_utf8_lossy(path).as_ref());
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("create seed parent");
            }
            std::fs::write(path, data).expect("seed file");
        }
    }

    let config = quiet_config();
    let mut seeder = Session::new(&config).expect("seeder session");
    let seed_handle = seeder
        .add_torrent(&info, seed_root.path())
        .expect("seeder add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || {
            (0..fixture.piece_sizes.len() as i32).all(|p| seed_handle.have_piece(p))
        }),
        "{label}: the seeder never verified its pieces"
    );
    let cache_root = tempfile::TempDir::new().expect("cache root");
    let cache_dir = cache_root.path().join("pieces");
    std::fs::create_dir_all(&cache_dir).expect("create cache dir");
    let piece_dir = cache_dir.join(&info_hash_hex);

    let lock = PieceLock::new(&info_hash_hex);
    let mut downloader =
        Session::new_with_custom_storage(&config, &cache_dir).expect("downloader session");
    let handle = downloader
        .add_torrent(&info, &cache_dir)
        .expect("downloader add torrent");
    assert!(
        wait_until(Duration::from_secs(30), || has_staging_file(&piece_dir)),
        "{label}: the first piece was never staged"
    );
    assert!(
        !handle.have_piece(0),
        "{label}: the first piece was declared complete before publication"
    );
    drop(lock);
    assert!(
        wait_until(Duration::from_secs(60), || {
            (0..fixture.piece_sizes.len() as i32).all(|p| handle.have_piece(p))
        }),
        "{label}: pieces never completed after the publish block was removed"
    );

    for (index, expected) in fixture.piece_sizes.iter().enumerate() {
        let path = piece_dir.join(format!("{info_hash_hex}:piece:{index}"));
        let stored = std::fs::read(&path).expect("published piece");
        assert_eq!(
            stored.len(),
            *expected,
            "{label}: piece {index} was published with the wrong size"
        );
    }
    assert!(
        !has_staging_file(&piece_dir),
        "{label}: a staging file outlived the published pieces"
    );

    Swarm {
        downloader,
        seeder,
        seed_root,
        cache_root,
    }
}

#[test]
fn tc_cache_07_v1_short_tail_publishes_tail_before_completion() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let piece_len = 32 * 1024;
    let content = patterned(piece_len + piece_len / 2, 197);
    let fixture = v1_single(
        "tc-cache-07-v1-tail.bin",
        &content,
        piece_len,
        &tracker.announce_url(),
    );
    let swarm = run_fixture(&fixture, "v1-tail");
    drop(swarm);
}

#[test]
fn tc_cache_07_v1_cross_file_pieces_publish_full_pieces() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let piece_len = 16 * 1024;
    let fixture = v1_cross_file(
        "tc-cache-07-cross-file",
        &[
            ("a.bin", patterned(20_000, 31)),
            ("b.bin", patterned(9_000, 43)),
        ],
        piece_len,
        &tracker.announce_url(),
    );
    let swarm = run_fixture(&fixture, "v1-cross");
    drop(swarm);
}

#[test]
fn tc_cache_07_v1_pad_intervals_do_not_stall_completion() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let piece_len = 65_536;
    let files = vec![
        (b"a.bin".to_vec(), patterned(50_000, 251)),
        (b"b.bin".to_vec(), patterned(3_000, 241)),
    ];
    let refs: Vec<(&[u8], Vec<u8>)> = files
        .iter()
        .map(|(name, data)| (name.as_slice(), data.clone()))
        .collect();
    let fixture = padded_fixture(
        "tc-cache-07-v1-pad",
        &refs,
        piece_len,
        &tracker.announce_url(),
        false,
    );
    let swarm = run_fixture(&fixture, "v1-pad");
    drop(swarm);
}

#[test]
fn tc_cache_07_v2_only_short_files_complete_without_pad_payload() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let piece_len = 65_536;
    let files = vec![
        (b"a.bin".to_vec(), patterned(3_000, 37)),
        (b"b.bin".to_vec(), patterned(3_000, 53)),
    ];
    let refs: Vec<(&[u8], Vec<u8>)> = files
        .iter()
        .map(|(name, data)| (name.as_slice(), data.clone()))
        .collect();
    let fixture = v2_only_fixture("tc-cache-07-v2", &refs, piece_len, &tracker.announce_url());
    let swarm = run_fixture(&fixture, "v2-only");
    drop(swarm);
}

#[test]
fn tc_cache_07_hybrid_pad_intervals_publish_padded_pieces() {
    let _slot = wave_slot();
    let _guard = base::acquire_session_lock();
    let tracker = base::MiniTracker::start();
    let piece_len = 65_536;
    let files = vec![
        (b"a.bin".to_vec(), patterned(50_000, 251)),
        (b"b.bin".to_vec(), patterned(3_000, 241)),
    ];
    let refs: Vec<(&[u8], Vec<u8>)> = files
        .iter()
        .map(|(name, data)| (name.as_slice(), data.clone()))
        .collect();
    let fixture = padded_fixture(
        "tc-cache-07-hybrid",
        &refs,
        piece_len,
        &tracker.announce_url(),
        true,
    );
    let swarm = run_fixture(&fixture, "hybrid");
    drop(swarm);
}
