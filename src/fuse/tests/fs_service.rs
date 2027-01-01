use super::*;

impl FsService {
    /// Test shorthand for the common case: the handle that owns `ino`'s
    /// write round performs the write (M-1). Tests that exercise ownership
    /// transfer call `write` with an explicit handle instead.
    fn write_owned(&mut self, ino: u64, offset: i64, data: &[u8]) -> FsResult<u32> {
        let fh = match self.inode_mgr.write_round_owner(ino) {
            Some(owner) => owner,
            // No active round: this is the (only) handle open on the
            // inode, exactly how an overwrite through a fresh `open`
            // reaches the daemon.
            None => {
                let mut open = self
                    .inode_mgr
                    .open_files
                    .iter()
                    .filter(|(_, open_ino)| **open_ino == ino)
                    .map(|(fh, _)| *fh);
                let only = open.next().unwrap_or_else(|| {
                    panic!("inode {ino} has no active write round and no open handle")
                });
                assert!(
                    open.next().is_none(),
                    "inode {ino} needs an explicit handle"
                );
                only
            }
        };
        self.write(ino, fh, offset, data)
    }
}
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::cache::CacheManager;
use crate::db::{Database, FileEntry, InsertTorrentResult};
use crate::infrastructure::metrics::Metrics;
use crate::metadata::TorrentInfo;
use crate::services::torrent::TorrentService;

use crate::fuse::inodes::InodeManager;

/// Minimal single-file bencode so `TorrentInfo::from_bytes` parses.
fn minimal_torrent_bytes() -> Vec<u8> {
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    t.extend_from_slice(b"6:lengthi16e");
    t.extend_from_slice(b"4:name3:foo");
    t.extend_from_slice(b"12:piece lengthi16384e");
    t.extend_from_slice(b"6:pieces20:");
    t.extend_from_slice(&[0u8; 20]);
    t.extend_from_slice(b"ee");
    t
}

/// A single-file torrent whose `name` field (and therefore info-hash)
/// differs per call — lets tests overwrite one torrent with a distinct
/// one and assert the stored bytes actually changed.
fn minimal_torrent_named(name: &str) -> Vec<u8> {
    assert!(!name.is_empty(), "name must be non-empty");
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    t.extend_from_slice(b"6:lengthi16e");
    t.extend_from_slice(b"4:name");
    t.extend_from_slice(name.len().to_string().as_bytes());
    t.push(b':');
    t.extend_from_slice(name.as_bytes());
    t.extend_from_slice(b"12:piece lengthi16384e");
    t.extend_from_slice(b"6:pieces20:");
    t.extend_from_slice(&[0u8; 20]);
    t.extend_from_slice(b"ee");
    t
}

/// A single-file torrent with the same `info` dict as
/// [`minimal_torrent_named`], plus a top-level `announce`. The
/// `info` dict — and therefore the info-hash — is unchanged, while the
/// bytes differ, so it lands as a distinct content record that shares
/// the first torrent's info-hash (C-3.2.3).
fn minimal_torrent_named_with_announce(name: &str, announce: &str) -> Vec<u8> {
    let base = minimal_torrent_named(name);
    let mut t = Vec::with_capacity(base.len() + announce.len() + 16);
    t.push(b'd');
    t.extend_from_slice(b"8:announce");
    t.extend_from_slice(announce.len().to_string().as_bytes());
    t.push(b':');
    t.extend_from_slice(announce.as_bytes());
    t.extend_from_slice(&base[1..]);
    t
}

fn service_with_torrent(torrent_bytes: &[u8]) -> (FsService, String, i64, Arc<Metrics>) {
    let info = TorrentInfo::from_bytes(torrent_bytes.to_vec()).expect("parse torrent");
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    drop(info);

    let mut db = Database::open_in_memory().expect("in-memory db");
    let torrent_id = match db
        .insert_torrent("src", "foo", "foo.torrent", 16, &info_hash, 1)
        .expect("insert torrent")
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {:?}", other),
    };
    db.set_torrent_data(torrent_id, torrent_bytes)
        .expect("set torrent data");

    let db_arc = Arc::new(Mutex::new(db));
    let metrics = Arc::new(Metrics::new());
    let torrent_service = TorrentService::new(db_arc.clone(), None);
    let content_versions = torrent_service.content_versions();
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    let svc = FsService {
        inode_mgr,
        db: Some(db_arc.clone()),
        torrent_service: Some(torrent_service),
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        processing_torrents_cv: Arc::new(Condvar::new()),
        download_service: None,
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics: metrics.clone(),
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions,
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    };
    (svc, info_hash, torrent_id, metrics)
}

#[test]
fn torrent_info_cached_by_info_hash() {
    let torrent_bytes = minimal_torrent_bytes();
    let (svc, info_hash, torrent_id, metrics) = service_with_torrent(&torrent_bytes);
    let content_id = {
        let db = svc.db.as_ref().expect("test service has a db");
        let guard = db.lock().expect("db lock");
        guard
            .get_torrent_by_id(torrent_id)
            .expect("read row")
            .expect("row exists")
            .torrent_id
    };
    let identity = identity_for(&info_hash, 0, content_id);

    // First lookup: miss → parse + insert.
    let first = svc.get_or_parse_torrent_info(&identity).unwrap();
    assert_eq!(metrics.snapshot().l3_misses, 1);
    assert_eq!(metrics.snapshot().l3_hits, 0);

    // Second lookup: hit → same Arc, no re-parse.
    let second = svc.get_or_parse_torrent_info(&identity).unwrap();
    assert_eq!(metrics.snapshot().l3_misses, 1);
    assert_eq!(metrics.snapshot().l3_hits, 1);
    assert!(Arc::ptr_eq(&first, &second));
}

/// Persist `count` distinct single-file torrents and return each one's
/// `(info_hash, read identity)`.
fn persisted_identities(svc: &mut FsService, count: usize) -> Vec<(String, Arc<FileIdentity>)> {
    (0..count)
        .map(|i| {
            let bytes = minimal_torrent_named(&format!("l3-{i:03}"));
            let info_hash = info_hash_of(&bytes);
            let (_, content_id, _) =
                persist_at(svc, &bytes, "l3", &format!("l3-{i:03}.torrent"));
            (info_hash.clone(), identity_for(&info_hash, 0, content_id))
        })
        .collect()
}

/// The L3 metadata cache is bounded by `MAX_L3_ENTRIES`: inserting one
/// entry past the bound clears the table and keeps the new entry, so a
/// library larger than the bound cannot grow the cache without limit.
#[test]
fn l3_cache_clears_when_full() {
    let mut svc = service_with_db();
    let entries = persisted_identities(&mut svc, MAX_L3_ENTRIES + 1);
    for (_, identity) in &entries[..MAX_L3_ENTRIES] {
        svc.get_or_parse_torrent_info(identity)
            .expect("parse into L3");
    }
    assert_eq!(
        svc.torrent_info_cache.lock().unwrap().len(),
        MAX_L3_ENTRIES,
        "the cache must fill up to the bound, no further"
    );

    let (new_hash, new_identity) = &entries[MAX_L3_ENTRIES];
    svc.get_or_parse_torrent_info(new_identity)
        .expect("overflow insert");
    {
        let cache = svc.torrent_info_cache.lock().unwrap();
        assert_eq!(
            cache.len(),
            1,
            "the overflow insert must clear the table before inserting"
        );
        assert!(
            cache.contains_key(new_hash),
            "the entry that triggered the clear must survive"
        );
    }
    let snapshot = svc.metrics.snapshot();
    assert_eq!(snapshot.l3_misses, (MAX_L3_ENTRIES + 1) as u64);
    assert_eq!(snapshot.l3_hits, 0);
}

/// Within the bound, a repeated read of one `info_hash` reuses the cached
/// metadata object; once an overflow clears the table, the same read is a
/// miss again and re-inserts the metadata it parsed under that `info_hash`.
#[test]
fn l3_cache_reuses_entry_until_overflow() {
    let mut svc = service_with_db();
    let entries = persisted_identities(&mut svc, MAX_L3_ENTRIES + 1);
    let (first_hash, first_identity) = &entries[0];
    let first = svc
        .get_or_parse_torrent_info(first_identity)
        .expect("first parse");
    let again = svc
        .get_or_parse_torrent_info(first_identity)
        .expect("cached read");
    assert!(
        Arc::ptr_eq(&first, &again),
        "a repeat read of the same info_hash must reuse the cached metadata"
    );
    assert_eq!(svc.metrics.snapshot().l3_hits, 1);
    assert_eq!(svc.metrics.snapshot().l3_misses, 1);

    for (_, identity) in &entries[1..MAX_L3_ENTRIES] {
        svc.get_or_parse_torrent_info(identity)
            .expect("fill to bound");
    }
    assert_eq!(svc.torrent_info_cache.lock().unwrap().len(), MAX_L3_ENTRIES);
    svc.get_or_parse_torrent_info(&entries[MAX_L3_ENTRIES].1)
        .expect("overflow insert");
    assert!(
        !svc.torrent_info_cache
            .lock()
            .unwrap()
            .contains_key(first_hash),
        "overflow must drop the first entry"
    );

    let reparsed = svc
        .get_or_parse_torrent_info(first_identity)
        .expect("reparse after overflow");
    assert_eq!(
        hex::encode(reparsed.info_hash().expect("reparsed info hash")),
        *first_hash,
        "the re-parsed metadata must describe the info_hash it is cached under"
    );
    assert_eq!(
        svc.torrent_info_cache.lock().unwrap().len(),
        2,
        "only the overflow survivor and the re-parsed entry remain"
    );
    let snapshot = svc.metrics.snapshot();
    assert_eq!(snapshot.l3_misses, (MAX_L3_ENTRIES + 2) as u64);
    assert_eq!(snapshot.l3_hits, 1);
}

/// The L3 cache is keyed by `info_hash`, not by content record: a read of
/// one content record and a read of a sibling content record with the
/// same `info_hash` (e.g. torrents differing only in `announce`) must
/// share one parse, not re-read the DB and re-parse per record.
#[test]
fn l3_cache_reuses_entry_across_content_records() {
    let mut svc = service_with_db();
    let plain = minimal_torrent_named("l3-shared");
    let tracked =
        minimal_torrent_named_with_announce("l3-shared", "http://tracker.example/announce");
    let shared_hash = info_hash_of(&plain);
    assert_eq!(
        info_hash_of(&tracked),
        shared_hash,
        "the announce field must not change the info_hash"
    );
    assert_ne!(plain, tracked, "the two torrents must have distinct bytes");

    let (_, content_plain, _) = persist_at(&mut svc, &plain, "l3", "l3-shared-plain.torrent");
    let (_, content_tracked, _) =
        persist_at(&mut svc, &tracked, "l3", "l3-shared-tracked.torrent");
    assert_ne!(
        content_plain, content_tracked,
        "distinct bytes must land as distinct content records"
    );
    let plain_identity = identity_for(&shared_hash, 0, content_plain);
    let tracked_identity = identity_for(&shared_hash, 0, content_tracked);

    let first = svc
        .get_or_parse_torrent_info(&plain_identity)
        .expect("parse first content record");
    assert_eq!(svc.metrics.snapshot().l3_misses, 1);
    assert_eq!(svc.metrics.snapshot().l3_hits, 0);

    let second = svc
        .get_or_parse_torrent_info(&tracked_identity)
        .expect("read sibling content record");
    assert!(
        Arc::ptr_eq(&first, &second),
        "a sibling content record of the same info_hash must reuse the cached parse"
    );
    assert_eq!(
        svc.metrics.snapshot().l3_hits,
        1,
        "the sibling read must count as an L3 hit"
    );
    assert_eq!(
        svc.metrics.snapshot().l3_misses,
        1,
        "the sibling read must not re-read the DB or re-parse"
    );
    assert_eq!(
        hex::encode(second.info_hash().expect("cached info hash")),
        shared_hash
    );
}

#[test]
fn split_piece_key_parses_info_hash_and_index() {
    assert_eq!(
        split_piece_key("abcdef0123456789:piece:42"),
        Some(("abcdef0123456789", 42))
    );
    // Non-`piece` segment or missing index are rejected.
    assert_eq!(split_piece_key("abc:data:0"), None);
    assert_eq!(split_piece_key("abc:piece:x"), None);
    assert_eq!(split_piece_key("abc"), None);
    assert_eq!(split_piece_key(""), None);
}

/// an unwritable cache directory must leave the download
/// engine unset (`download_service == None`) instead of crashing or
/// silently mounting a filesystem that can only browse metadata.  `main`
/// turns this `None` into a fatal exit before mounting, so the behavior
/// is observable here at the construction-failure path.
#[test]
fn unwritable_cache_dir_yields_no_download_service() {
    let dir = tempfile::TempDir::new().expect("temp dir");
    // A regular file where the cache directory component should be: the
    // engine's `create_dir_all(<cache>/pieces)` fails with ENOTDIR, so the
    // download service is left unset.
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"").expect("write blocker");

    let svc = FsService::new_with_cache_path(blocker, &TorrentfsConfig::default_config());
    assert!(
        svc.download_service.is_none(),
        "unwritable cache dir must leave download_service unset"
    );
}

/// Bare service without any torrents — sufficient for testing
/// that mutating operations on the read-only `data/` namespace return
/// `EROFS` (`ReadOnlyFileSystem`), not `ENOENT` or `EACCES`.
fn bare_service() -> FsService {
    let metrics = Arc::new(Metrics::new());
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    FsService {
        inode_mgr,
        db: None,
        processing_torrents_cv: Arc::new(Condvar::new()),
        torrent_service: None,
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        download_service: None,
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics,
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions: Arc::new(Mutex::new(HashMap::new())),
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    }
}

fn test_identity(file_index: i32, content_id: i64) -> Arc<FileIdentity> {
    Arc::new(FileIdentity {
        info_hash: Arc::from("0123456789abcdef0123456789abcdef01234567"),
        file_index,
        content_id,
    })
}

fn identity_for(info_hash: &str, file_index: i32, content_id: i64) -> Arc<FileIdentity> {
    Arc::new(FileIdentity {
        info_hash: Arc::from(info_hash),
        file_index,
        content_id,
    })
}

#[test]
fn data_namespace_write_returns_erofs() {
    let mut svc = bare_service();
    // DATA_INO (the `data/` root) is a directory → would be EISDIR
    // without the read-only guard, but the guard fires first.
    let err = svc.write(DATA_INO, 0, 0, b"x").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // A data file inode (not in `inodes`, only in `data_inodes`) would
    // previously fall through to the `None` arm → `NotFound` → ENOENT.
    let data_file_ino = DATA_FILE_INO_BASE + 1;
    let err = svc.write(data_file_ino, 0, 0, b"x").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);
}

/// `setattr` (chmod/chown/truncate/utimens) on the read-only
/// `data/` namespace must return `EROFS`. Before this guard, `getattr`
/// returned the current attributes (exit 0) and left the mode untouched —
/// a silent success that differed from `write`/`rmdir`/`unlink`/`rename`.
#[test]
fn data_namespace_setattr_returns_erofs() {
    let mut svc = bare_service();

    let err = svc.setattr(DATA_INO, None).unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // A data file inode lives in `data_inodes`, not `inodes`; without the
    // guard `getattr` would resolve it and return its attributes.
    let data_file_ino = DATA_FILE_INO_BASE + 1;
    let err = svc.setattr(data_file_ino, None).unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);
}

/// an *attribute change* (chmod/chown/utimens) on the
/// `metadata/` namespace must return `EPERM` — never a silent success.
/// `metadata/` is writable (create/write/rename/unlink work), so `EROFS`
/// would be misleading; `EPERM` reflects "attributes are virtual and
/// immutable". A truncate (size change) is *not* an attribute change —
/// it must succeed (see `metadata_file_truncate_succeeds`).
#[test]
fn metadata_namespace_setattr_returns_eperm() {
    let mut svc = bare_service();

    let err = svc.setattr(METADATA_INO, None).unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    // A metadata/ file (writable .torrent buffer, but attributes are
    // virtual and immutable) must also reject an attribute change.
    let ino = svc
        .create(METADATA_INO, "ubuntu.iso.torrent")
        .expect("create metadata file")
        .attr
        .ino;
    let err = svc.setattr(ino, None).unwrap_err();
    assert_eq!(err, FsError::NotPermitted);
}

/// a *truncate* (size change) on a `metadata/` file is a
/// legitimate write — `cp` overwriting an existing `.torrent` opens it
/// with `O_TRUNC`, which the kernel turns into `setattr(size=0)`. That
/// must resize the in-memory buffer and succeed, not return `EPERM`.
#[test]
fn metadata_file_truncate_succeeds() {
    let mut svc = bare_service();
    let ino = svc
        .create(METADATA_INO, "debian.torrent")
        .expect("create metadata file")
        .attr
        .ino;
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write torrent bytes");

    // Truncate to 0 (the O_TRUNC overwrite path) must succeed.
    let attr = svc.setattr(ino, Some(0)).expect("truncate must succeed");
    assert_eq!(attr.size, 0);

    // The in-memory buffer is cleared.
    let file_data = match svc.inode_mgr.inodes.get(&ino) {
        Some(InodeData::File { data, .. }) => data,
        other => panic!("expected File inode, got {:?}", other),
    };
    assert!(
        file_data.is_empty(),
        "truncate to 0 must clear buffered bytes"
    );

    // A subsequent write repopulates from offset 0 (no stale tail).
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("rewrite after truncate");
    let file_data = match svc.inode_mgr.inodes.get(&ino) {
        Some(InodeData::File { data, .. }) => data,
        other => panic!("expected File inode, got {:?}", other),
    };
    assert_eq!(file_data, &minimal_torrent_bytes());
}

/// truncating to `MAX_TORRENT_SIZE + 1` must be
/// rejected with `FileTooLarge` (→ EFBIG), mirroring the write-path
/// guard — never a silent cap or an over-limit allocation.
#[test]
fn truncate_beyond_max_size_returns_file_too_large() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "big.torrent");
    let over = MAX_TORRENT_SIZE as u64 + 1;
    let err = svc.setattr(ino, Some(over)).unwrap_err();
    assert!(matches!(err, FsError::FileTooLarge(_)));
    // Buffer untouched (still empty).
    assert!(svc
        .inode_mgr
        .inodes
        .get(&ino)
        .and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.is_empty()),
            _ => None,
        })
        .unwrap());
}

/// truncating to exactly `MAX_TORRENT_SIZE` is the
/// positive boundary the reject test hovers around — the guard uses
/// strict `>`, so the limit itself must be accepted.
#[test]
fn truncate_to_exact_max_size_is_allowed() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "max.torrent");
    let attr = svc
        .setattr(ino, Some(MAX_TORRENT_SIZE as u64))
        .expect("truncate at limit");
    assert_eq!(attr.size, MAX_TORRENT_SIZE as u64);
    assert_eq!(
        svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.len()),
            _ => None,
        }),
        Some(MAX_TORRENT_SIZE)
    );
}

/// truncating to a *larger* size (grow) must
/// zero-fill the extended region and make `getattr` report the new size;
/// a subsequent write past the grown tail must still append correctly.
#[test]
fn truncate_grow_zero_fills_and_reflects_new_size() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "grow.torrent");
    svc.write_owned(ino, 0, b"AB").expect("write 2 bytes");

    // Grow from 2 → 4: the [2..4] region must be zero-filled.
    let attr = svc.setattr(ino, Some(4)).expect("grow truncate");
    assert_eq!(attr.size, 4);
    let data = svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
        InodeData::File { data, .. } => Some(data.clone()),
        _ => None,
    });
    assert_eq!(data.as_deref(), Some(b"AB\0\0".as_slice()));

    // getattr reflects the grown size.
    assert_eq!(svc.getattr(ino).expect("getattr").size, 4);

    // A subsequent write after the grown tail appends normally.
    svc.write_owned(ino, 4, b"CD").expect("write after grow");
    let data = svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
        InodeData::File { data, .. } => Some(data.clone()),
        _ => None,
    });
    assert_eq!(data.as_deref(), Some(b"AB\0\0CD".as_slice()));
}

/// the complete host-side `cp`-overwrite sequence on an existing
/// `metadata/` file. The first `cp` creates the file (create → write →
/// flush → release); the second `cp` overwrites it (lookup → O_TRUNC
/// truncate → open → write → flush → release). Every step — especially
/// the truncate — must succeed, and the stored bytes must be replaced by
/// the new torrent.
#[test]
fn cp_overwrite_existing_torrent_flow() {
    let wait_idle = |svc: &FsService| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if svc.processing_torrents.lock().unwrap().is_empty() {
                return;
            }
            if std::time::Instant::now() > deadline {
                panic!("processing_torrents not cleaned up after 10s");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    };

    let mut svc = service_with_db();
    let first = minimal_torrent_named("first");
    let second = minimal_torrent_named("second");
    assert_ne!(first, second);

    // First `cp`: create a new file.
    let created = svc.create(METADATA_INO, "debian.torrent").expect("create");
    let ino = created.attr.ino;
    svc.write_owned(ino, 0, &first).expect("first write");
    svc.flush(ino).expect("first flush");
    svc.release(created.fh).expect("first release");
    wait_idle(&svc);

    // Second `cp`: overwrite the existing file.
    let entry = svc
        .lookup(METADATA_INO, "debian.torrent")
        .expect("lookup")
        .expect("existing file must resolve");
    assert_eq!(entry.ino, ino, "overwrite must target the same inode");

    // `cp` with `O_TRUNC`: the kernel sends `FUSE_OPEN` first, then the
    // `SETATTR(size=0)` truncate (fs/fuse/file.c). Follow that order.
    let fh = match svc.open(ino).expect("open") {
        OpenOutcome { fh, .. } => fh,
    };
    // Truncate to 0 — the regression: must not return EPERM.
    let attr = svc.setattr(ino, Some(0)).expect("truncate must not EPERM");
    assert_eq!(attr.size, 0);
    svc.write_owned(ino, 0, &second).expect("overwrite write");
    svc.flush(ino).expect("overwrite flush");
    svc.release(fh).expect("overwrite release");
    wait_idle(&svc);

    // The DB row now holds the second torrent's bytes.
    let db = svc.db.as_ref().unwrap().lock().unwrap();
    let row = db
        .get_torrent_by_filename_and_source_path("debian.torrent", "")
        .expect("db query")
        .expect("torrent persisted");
    assert_eq!(
        row.torrent_data.as_deref(),
        Some(second.as_slice()),
        "overwrite must replace the stored bytes"
    );
}

/// Concurrent host-side overwrites of an existing `metadata/` file must
/// never surface `EPERM`; each writer does the full `cp`-overwrite under
/// a shared mutex. The mutex mirrors production: the FUSE dispatcher is
/// single-threaded (`&mut self` on every `Filesystem` method), so host
/// requests are serialized at exactly this boundary. The test asserts the
/// serialized truncate→write sequence never returns `EPERM` and always
/// leaves one writer's full payload (torn writes are precluded by design).
#[test]
fn concurrent_overwrite_existing_torrent_never_eperm() {
    let svc = Arc::new(Mutex::new(bare_service()));

    // Prime an existing file (the first `cp`).
    {
        let mut s = svc.lock().unwrap();
        let created = s.create(METADATA_INO, "debian.torrent").expect("create");
        s.write(created.attr.ino, created.fh, 0, &minimal_torrent_bytes())
            .expect("prime write");
        s.release(created.fh).expect("prime release");
    }

    const WRITERS: usize = 4;
    const ITERATIONS: usize = 20;
    let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
    let payload = minimal_torrent_named("concurrent");
    let mut handles = Vec::new();

    for _ in 0..WRITERS {
        let svc = Arc::clone(&svc);
        let barrier = Arc::clone(&barrier);
        let payload = payload.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..ITERATIONS {
                let mut s = svc.lock().unwrap();
                let entry = s
                    .lookup(METADATA_INO, "debian.torrent")
                    .expect("lookup")
                    .expect("file exists");
                let ino = entry.ino;
                // O_TRUNC truncate — the regression point.
                s.setattr(ino, Some(0)).expect("truncate must not EPERM");
                let fh = match s.open(ino).expect("open") {
                    OpenOutcome { fh, .. } => fh,
                };
                s.write(ino, fh, 0, &payload).expect("write");
                s.flush(ino).expect("flush");
                s.release(fh).expect("release");
            }
        }));
    }
    for h in handles {
        h.join().expect("writer thread panicked");
    }

    // Final content is exactly one full payload (no torn/partial write).
    let mut s = svc.lock().unwrap();
    let entry = s
        .lookup(METADATA_INO, "debian.torrent")
        .expect("lookup")
        .expect("file exists");
    // `release` moves the buffer into the shared handle now, so the current
    // bytes live in whichever of the inode / parked Arc holds them.
    let data = s
        .buffered_torrent_bytes(entry.ino)
        .expect("file inode has buffered bytes")
        .to_vec();
    assert_eq!(data, payload);
}

/// the root directory and the `.stats` virtual files have
/// fixed modes (0o555 / 0o444) just like `metadata/`, so `setattr` on
/// them must also return `EPERM` instead of silently returning the
/// current attributes (exit 0) while leaving the mode untouched.
#[test]
fn root_and_stats_setattr_return_eperm() {
    let mut svc = bare_service();

    let err = svc.setattr(ROOT_INO, None).unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    let err = svc.setattr(STATS_INO, None).unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    // A derived stats inode is not part of the read-only projection; it
    // must be classified as stats and rejected with EPERM, never EROFS.
    let stats_ino = InodeManager::make_stats_ino(DATA_INO);
    assert!(InodeManager::is_stats_ino(stats_ino));
    let err = svc.setattr(stats_ino, None).unwrap_err();
    assert_eq!(err, FsError::NotPermitted);
}

/// `write` on the `.stats` virtual files must return `EPERM`
/// (`NotPermitted`) — their attributes are virtual and immutable, not a
/// read-only namespace — matching `setattr` and `symlink`.
/// Before the change it wrongly returned `EROFS`.
#[test]
fn stats_write_returns_eperm() {
    let mut svc = bare_service();

    let err = svc.write(STATS_INO, 0, 0, b"x").unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    // A derived stats inode is not part of the read-only projection; it
    // must be classified as stats and rejected with EPERM, never EROFS.
    let stats_ino = InodeManager::make_stats_ino(DATA_INO);
    assert!(InodeManager::is_stats_ino(stats_ino));
    let err = svc.write(stats_ino, 0, 0, b"x").unwrap_err();
    assert_eq!(err, FsError::NotPermitted);
}

/// `unlink` (`rm`) on the `.stats` virtual files must return
/// `EPERM` (`NotPermitted`), matching `write` — not `EACCES`
/// (the root `.stats` previously fell through the metadata-child guard)
/// nor `EROFS` (the `data/` subtree `.stats` previously hit the data/
/// guard).
#[test]
fn stats_unlink_returns_eperm() {
    let mut svc = bare_service();

    // Root `.stats` (STATS_INO, parent ROOT_INO).
    let err = svc.unlink(ROOT_INO, ".stats").unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    // `data/` subtree `.stats` (derived stats inode, parent DATA_INO).
    let err = svc.unlink(DATA_INO, ".stats").unwrap_err();
    assert_eq!(err, FsError::NotPermitted);

    // No side effects: the root `.stats` inode must still exist.
    assert!(svc.inode_mgr.inodes.contains_key(&STATS_INO));
}

/// C-2.1: the mounted root exposes exactly the two parent entries plus the
/// three namespaces, and each namespace keeps its documented kind/mode:
/// the writable `metadata/` tree, the read-only `data/` tree, and the
/// `0444` regular `.stats` file.
#[test]
fn mount_root__lists_metadata_data_and_stats_only() {
    let mut svc = bare_service();
    let entries = svc.readdir(ROOT_INO, 0).expect("readdir root");
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(
        names,
        vec![".", "..", "metadata", "data", ".stats"],
        "the root must not expose entries beyond the two parents and the namespaces"
    );

    for (name, kind, perm) in [
        ("metadata", FileKind::Directory, 0o755),
        ("data", FileKind::Directory, 0o555),
        (".stats", FileKind::RegularFile, 0o444),
    ] {
        let entry = entries
            .iter()
            .find(|entry| entry.name == name)
            .unwrap_or_else(|| panic!("root is missing {name}"));
        assert_eq!(entry.kind, kind, "{name} has the wrong kind");
        let attr = svc.getattr(entry.ino).expect("getattr root entry");
        assert_eq!(attr.perm, perm, "{name} has the wrong mode");
    }
}

/// C-6.1 / AC-44: `.stats` must not appear anywhere it is not defined —
/// not in a nested `metadata/` directory and not inside a multi-file
/// torrent's internal directory.  The root and the torrent root keep their
/// `.stats` as the positive control, so a handler that rejects every
/// `.stats` lookup cannot pass.
#[test]
fn stats__absent_from_nested_metadata_and_torrent_subdirectories() {
    let mut svc = service_with_db();
    let deep = svc
        .mkdir(METADATA_INO, "deep")
        .expect("mkdir metadata/deep")
        .ino;
    let deep_entry = svc
        .lookup(METADATA_INO, "deep")
        .expect("lookup metadata/deep")
        .expect("metadata/deep must exist");
    assert_eq!(deep_entry.ino, deep);

    let files = vec![
        FileEntry {
            path: "seed/a.bin".to_string(),
            size: 1,
        },
        FileEntry {
            path: "seed/sub/b.bin".to_string(),
            size: 1,
        },
    ];
    {
        let mut db = svc.db.as_ref().expect("db").lock().expect("db lock");
        db.insert_torrent_with_files(
            "",
            "seed",
            "seed.torrent",
            2,
            "hash-stats-nested",
            2,
            &files,
        )
        .expect("insert multi-file torrent");
    }
    let root = svc
        .lookup(DATA_INO, "seed.torrent")
        .expect("lookup torrent root")
        .expect("the torrent must project");
    let root_names = readdir_names(&mut svc, root.ino);
    assert!(
        root_names.iter().any(|name| name == "seed"),
        "the multi-file torrent must list its info.name root: {root_names:?}"
    );
    let seed_dir = svc
        .lookup(root.ino, "seed")
        .expect("lookup info.name root")
        .expect("the multi-file torrent must project its info.name root");
    let sub = svc
        .lookup(seed_dir.ino, "sub")
        .expect("lookup torrent subdirectory")
        .expect("the multi-file torrent must project its subdirectory");

    for (label, parent) in [("data/", DATA_INO), ("data/seed.torrent/", root.ino)] {
        assert!(
            svc.lookup(parent, ".stats")
                .expect("lookup allowed .stats")
                .is_some(),
            "{label} must expose its own .stats"
        );
    }
    for (label, parent) in [
        ("metadata/", METADATA_INO),
        ("metadata/deep/", deep),
        ("data/seed.torrent/seed/", seed_dir.ino),
        ("data/seed.torrent/seed/sub/", sub.ino),
    ] {
        let names = readdir_names(&mut svc, parent);
        assert!(
            !names.iter().any(|name| name == ".stats"),
            "{label} must not list .stats: {names:?}"
        );
        assert!(
            svc.lookup(parent, ".stats")
                .expect("lookup forbidden .stats")
                .is_none(),
            "{label} must not resolve .stats"
        );
    }
}

/// C-4.1 / AC-11: head, middle and tail reads return exactly the requested
/// bytes, and a range that runs past EOF is clipped to the file size.  The
/// L1 entries are keyed by the exact `(offset, length)` the handler passes
/// down, so an off-by-one in clipping or assembly cannot pass.
#[test]
fn data_read__returns_exact_bytes_for_head_middle_and_clipped_tail() {
    let mut svc = bare_service();
    let ino = DATA_FILE_INO_BASE + 7;
    let content: Vec<u8> = (0..10).collect();
    svc.inode_mgr.data_inodes.insert(
        ino,
        DataInode::TorrentFile {
            torrent_id: 1,
            file_id: 7,
            name: "known.bin".to_string(),
            size: content.len() as i64,
            torrent_source_path: String::new(),
            torrent_filename: String::new(),
        },
    );
    svc.namespace.bind_read_identity(ino, test_identity(0, 1));
    {
        let mut cache = svc.torrent_data_cache.lock().unwrap();
        cache.insert("7:0:4".to_string(), content[0..4].to_vec().into());
        cache.insert("7:4:4".to_string(), content[4..8].to_vec().into());
        cache.insert("7:8:2".to_string(), content[8..10].to_vec().into());
        cache.insert("7:6:4".to_string(), content[6..10].to_vec().into());
    }

    for (offset, size, expected) in [
        (0i64, 4u32, &content[0..4]),
        (4, 4, &content[4..8]),
        (8, 4, &content[8..10]),
        (6, 8, &content[6..10]),
    ] {
        let outcome = svc.read(ino, offset, size).expect("read known range");
        let ReadOutcome::Ready(bytes) = outcome else {
            panic!("offset {offset} size {size} must be served from cache");
        };
        assert_eq!(
            bytes, expected,
            "offset {offset} size {size} returned the wrong bytes or length"
        );
    }
}

/// C-2.2 / C-3.3.1: the namespace guard runs before the source-existence
/// check, so a rename inside `data/` is still `EROFS` when the source is
/// missing — never `ENOENT`.
#[test]
fn data_namespace_rename__missing_source_still_returns_erofs() {
    let mut svc = bare_service();
    let err = svc
        .rename(DATA_INO, "missing.torrent", DATA_INO, "moved.torrent")
        .expect_err("a rename inside data/ must be rejected");
    assert_eq!(err, FsError::ReadOnlyFileSystem);
}

/// C-3.1 / AC-13: a persisted single-file torrent projects a `0555`
/// directory named after the full `.torrent` filename, and its `0444`
/// child reports the size declared by the metadata — not the download
/// progress.
#[test]
fn persisted_projection__carries_declared_mode_and_size() {
    let mut svc = service_with_db();
    let declared_size = 4096i64;
    {
        let mut db = svc.db.as_ref().expect("db").lock().expect("db lock");
        let files = vec![FileEntry {
            path: "seed.bin".to_string(),
            size: declared_size,
        }];
        db.insert_torrent_with_files(
            "",
            "seed",
            "seed.torrent",
            declared_size,
            "hash-projection-mode",
            1,
            &files,
        )
        .expect("insert torrent with files");
    }

    let root = svc
        .lookup(DATA_INO, "seed.torrent")
        .expect("lookup projected root")
        .expect("a persisted torrent must project");
    let root_attr = svc.getattr(root.ino).expect("getattr projected root");
    assert_eq!(root_attr.kind, FileKind::Directory);
    assert_eq!(root_attr.perm, 0o555);

    let file = svc
        .lookup(root.ino, "seed.bin")
        .expect("lookup projected file")
        .expect("the projected root must list its file");
    let file_attr = svc.getattr(file.ino).expect("getattr projected file");
    assert_eq!(file_attr.kind, FileKind::RegularFile);
    assert_eq!(file_attr.perm, 0o444);
    assert_eq!(
        file_attr.size, declared_size as u64,
        "the projected size must come from the metadata, not the cache"
    );
}

/// Helper: create an empty writable `.torrent` inode via the public
/// `create()` path (not direct `inodes` manipulation) and return its
/// ino. Using the real path keeps the test honest about the
/// `InodeData::File` layout without duplicating its constructor.
fn writable_file_ino(svc: &mut FsService, name: &str) -> u64 {
    svc.create(METADATA_INO, name)
        .expect("create writable file")
        .attr
        .ino
}

/// a negative offset must be rejected before any allocation
/// rather than cast to a huge `usize` and fed to `Vec::resize` (OOM).
#[test]
fn write_rejects_negative_offset() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "f.torrent");
    let err = svc.write_owned(ino, -1, b"x").unwrap_err();
    assert_eq!(err, FsError::InvalidArgument);
    // No partial allocation: the file is still empty.
    assert_eq!(
        svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.len()),
            _ => None,
        }),
        Some(0)
    );
}

/// an offset that would grow the buffer past MAX_TORRENT_SIZE
/// is rejected with `FileTooLarge` (→ EFBIG) instead of allocating.
#[test]
fn write_rejects_offset_beyond_max_size() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "big.torrent");
    let over = MAX_TORRENT_SIZE as i64 + 1;
    let err = svc.write_owned(ino, over, b"x").unwrap_err();
    assert!(matches!(err, FsError::FileTooLarge(_)));
    // Buffer untouched.
    assert!(svc
        .inode_mgr
        .inodes
        .get(&ino)
        .and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.is_empty()),
            _ => None,
        })
        .unwrap());
}

/// `offset + data.len()` exceeding `MAX_TORRENT_SIZE` (even
/// when offset alone is within bounds) is rejected, not silently capped.
#[test]
fn write_rejects_end_beyond_max_size() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "edge.torrent");
    // Offset alone is within the limit, but offset + 2 pushes end past
    // it — no pre-seeded data needed.
    let base = MAX_TORRENT_SIZE - 1;
    let err = svc.write_owned(ino, base as i64, b"xy").unwrap_err();
    assert!(matches!(err, FsError::FileTooLarge(_)));
}

/// a write whose `end` lands exactly on MAX_TORRENT_SIZE is
/// allowed (the guard uses strict `>`, mirroring `flush`'s `>`). This
/// is the positive boundary the reject tests hover around.
#[test]
fn write_at_exact_max_size_is_allowed() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "max.torrent");
    // MAX_TORRENT_SIZE bytes from offset 0 → end == MAX_TORRENT_SIZE.
    let payload = vec![0u8; MAX_TORRENT_SIZE];
    let n = svc.write_owned(ino, 0, &payload).expect("write at limit");
    assert_eq!(n, MAX_TORRENT_SIZE as u32);
    assert_eq!(
        svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.len()),
            _ => None,
        }),
        Some(MAX_TORRENT_SIZE)
    );
}

/// a normal write at a positive offset still works and grows
/// the buffer with a zero gap (regression guard for the guard logic).
#[test]
fn write_at_positive_offset_grows_with_gap() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "gap.torrent");
    let n = svc.write_owned(ino, 4, b"AB").expect("write ok");
    assert_eq!(n, 2);
    let data = svc.inode_mgr.inodes.get(&ino).and_then(|d| match d {
        InodeData::File { data, .. } => Some(data.clone()),
        _ => None,
    });
    assert_eq!(data.as_deref(), Some(b"\0\0\0\0AB".as_slice()));
}

/// a huge positive offset (would cast to a multi-GB `usize`
/// and trigger a runaway `Vec::resize`) is rejected by the size cap
/// before any allocation. This is the local-DoS vector the guard closes.
#[test]
fn write_rejects_huge_positive_offset() {
    let mut svc = bare_service();
    let ino = writable_file_ino(&mut svc, "big.torrent");
    // Far beyond MAX_TORRENT_SIZE but still a valid positive i64.
    let huge = MAX_TORRENT_SIZE as i64 * 2;
    let err = svc.write_owned(ino, huge, b"x").unwrap_err();
    assert!(matches!(err, FsError::FileTooLarge(_)));
    // No allocation happened.
    assert!(svc
        .inode_mgr
        .inodes
        .get(&ino)
        .and_then(|d| match d {
            InodeData::File { data, .. } => Some(data.is_empty()),
            _ => None,
        })
        .unwrap());
}

#[test]
fn data_namespace_create_mknod_mkdir_return_erofs() {
    let mut svc = bare_service();

    let err = svc.create(DATA_INO, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    let err = svc.mknod(DATA_INO, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    let err = svc.mkdir(DATA_INO, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // A nested data inode as parent.
    let data_dir_ino = DATA_DIR_INO_BASE + 5;
    let err = svc.mkdir(data_dir_ino, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);
}

/// Writing a file without the `.torrent` suffix into `metadata/` is an
/// invalid name, not a permission failure: the user must name the file
/// `.torrent`, so `create`/`mknod`/`unlink` reject it with
/// `InvalidArgument` → EINVAL, not `PermissionDenied` → EACCES.
#[test]
fn metadata_suffix_rejection_returns_einval_not_eacces() {
    let mut svc = bare_service();

    let err = svc.create(METADATA_INO, "no-suffix").unwrap_err();
    assert_eq!(err, FsError::InvalidArgument);

    let err = svc.mknod(METADATA_INO, "no-suffix").unwrap_err();
    assert_eq!(err, FsError::InvalidArgument);

    let err = svc.unlink(METADATA_INO, "no-suffix").unwrap_err();
    assert_eq!(err, FsError::InvalidArgument);
}

/// Dropping the `.torrent` suffix on a rename is the same invalid-name
/// rejection as `create` — `InvalidArgument` → EINVAL, not EACCES.
#[test]
fn metadata_rename_suffix_drop_returns_einval_not_eacces() {
    let mut svc = bare_service();
    let created = svc.create(METADATA_INO, "keep.torrent").expect("create");

    let err = svc
        .rename(METADATA_INO, "keep.torrent", METADATA_INO, "dropped")
        .unwrap_err();
    assert_eq!(err, FsError::InvalidArgument);

    // The inode is untouched and still resolvable under its old name.
    assert!(
        svc.inode_mgr
            .find_child_by_name(METADATA_INO, "keep.torrent")
            == Some(created.attr.ino)
    );
}

/// `rmdir`/`unlink` on the read-only `data/` namespace must return `EROFS`
/// with no side effect — no inode/`data_inodes` mutation, no cache
/// eviction. A mutation would corrupt FUSE session state (stale/missing
/// readdir entries, or a half-removed inode dereference aborting the
/// session). Pins the early-return contract so a future refactor can't
/// bypass the guard.
#[test]
fn data_namespace_unlink_rmdir_return_erofs() {
    let mut svc = bare_service();

    // Snapshot the inode tables before any EROFS operation.
    let inodes_before = svc.inode_mgr.inodes.len();
    let data_inodes_before = svc.inode_mgr.data_inodes.len();

    let err = svc.unlink(DATA_INO, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    let err = svc.rmdir(DATA_INO, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    let data_dir_ino = DATA_DIR_INO_BASE + 5;
    let err = svc.unlink(data_dir_ino, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);
    let err = svc.rmdir(data_dir_ino, "foo").unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // No side effects — the early-return guard must not
    // mutate inode state, which would corrupt the FUSE session.
    assert_eq!(
        svc.inode_mgr.inodes.len(),
        inodes_before,
        "EROFS path must not mutate the inode table"
    );
    assert_eq!(
        svc.inode_mgr.data_inodes.len(),
        data_inodes_before,
        "EROFS path must not mutate the data_inodes cache"
    );
}

#[test]
fn data_namespace_rename_returns_erofs() {
    let mut svc = bare_service();

    // Rename *into* data/ as the new parent.
    let err = svc
        .rename(METADATA_INO, "foo", DATA_INO, "bar")
        .unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // Rename *out of* data/ as the source parent.
    let err = svc
        .rename(DATA_INO, "foo", METADATA_INO, "bar")
        .unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);

    // Both parents in data/ namespace.
    let data_dir_ino = DATA_DIR_INO_BASE + 5;
    let err = svc
        .rename(data_dir_ino, "foo", DATA_INO, "bar")
        .unwrap_err();
    assert_eq!(err, FsError::ReadOnlyFileSystem);
}

/// `symlink` is unsupported everywhere, but the read-only
/// `data/` namespace must return `EROFS` (matching `write`/`chmod`/
/// `rmdir`/`unlink`/`rename`), while every other namespace returns
/// `EPERM`.  Before the guard, `symlink` never reached the service: the
/// fuser default answered `EPERM` for every parent.
#[test]
fn symlink_returns_erofs_in_data_namespace_only() {
    let mut svc = bare_service();

    // data/ root and a nested data inode → EROFS.
    assert_eq!(svc.symlink(DATA_INO), FsError::ReadOnlyFileSystem);
    let data_dir_ino = DATA_DIR_INO_BASE + 5;
    assert_eq!(svc.symlink(data_dir_ino), FsError::ReadOnlyFileSystem);

    // metadata/ and a nested metadata directory → EPERM (unsupported).
    assert_eq!(svc.symlink(METADATA_INO), FsError::NotPermitted);
    svc.mkdir(METADATA_INO, "dir").expect("mkdir");
    let dir_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "dir")
        .expect("dir inode");
    assert_eq!(svc.symlink(dir_ino), FsError::NotPermitted);
}

/// A cross-directory mv of a `.torrent` from the metadata root moves the
/// DB row and must evict the stale TorrentRoot cache entry bound to the
/// old (root) source_path, so a later lookup re-resolves under cat-b.
#[test]
fn cross_directory_mv_evicts_stale_torrent_root_cache() {
    let mut svc = service_with_db();

    // mkdir cat-b under metadata/ (persisted via ensure_metadata_directories).
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    // Simulate a torrent previously added at the root: a DB row with
    // source_path == "" plus the restored File inode in metadata/.
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("", "ubuntu-iso", "ubuntu.iso.torrent", 16, "hash-2373", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: METADATA_INO,
            name: "ubuntu.iso.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Warm the data/ cache so eviction is actually exercised.
    svc.inode_mgr.data_inodes.insert(
        InodeManager::make_torrent_root_ino(1),
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: String::new(),
            name: "ubuntu-iso".to_string(),
            filename: "ubuntu.iso.torrent".to_string(),
        },
    );

    // Cross-directory move: metadata/ubuntu.iso.torrent → metadata/cat-b/.
    svc.rename(
        METADATA_INO,
        "ubuntu.iso.torrent",
        cat_b_ino,
        "ubuntu.iso.torrent",
    )
    .expect("cross-directory rename");

    // The DB row moved to cat-b; nothing references the old location.
    {
        let db = svc.db.as_ref().unwrap().lock().unwrap();
        assert!(
            db.get_torrent_by_filename_and_source_path("ubuntu.iso.torrent", "")
                .unwrap()
                .is_none(),
            "old location must be empty after the move"
        );
        assert!(
            db.get_torrent_by_filename_and_source_path("ubuntu.iso.torrent", "cat-b")
                .unwrap()
                .is_some(),
            "torrent must live at cat-b after the move"
        );
    }

    // The stale TorrentRoot cached for the old (root) source_path must be
    // evicted — a later lookup re-resolves from the DB under cat-b.
    assert!(
        !svc.inode_mgr
            .data_inodes
            .contains_key(&InodeManager::make_torrent_root_ino(1)),
        "stale TorrentRoot cache entry for the old source_path must be evicted"
    );
}

/// a cross-directory mv of a `.torrent` empties the old
/// source-path directory, but empty directories must persist (and be
/// restored on restart) — so the `cat-a` row survives in
/// `metadata_directories`, while only the moved torrent's stale
/// TorrentRoot cache entry is evicted.
#[test]
fn cross_directory_mv_persists_emptied_source_dir() {
    let mut svc = service_with_db();

    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "t1", "t1.torrent", 16, "hash-a1", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: cat_a_ino,
            name: "t1.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Warm the data/ caches for both paths before the move.
    svc.inode_mgr.data_inodes.insert(
        InodeManager::make_source_path_dir_ino("cat-a"),
        DataInode::SourcePathDir {
            path: "cat-a".to_string(),
        },
    );
    svc.inode_mgr.data_inodes.insert(
        InodeManager::make_torrent_root_ino(1),
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: "cat-a".to_string(),
            name: "t1".to_string(),
            filename: "t1.torrent".to_string(),
        },
    );

    // Cross-directory move: metadata/cat-a/t1.torrent → metadata/cat-b/t1.torrent.
    svc.rename(cat_a_ino, "t1.torrent", cat_b_ino, "t1.torrent")
        .expect("cross-directory rename");

    // DB: the torrent moved to cat-b, but the now-empty cat-a directory
    // row must survive (empty directories persist across restart).
    {
        let db = svc.db.as_ref().unwrap().lock().unwrap();
        assert!(db
            .get_torrent_by_filename_and_source_path("t1.torrent", "cat-a")
            .unwrap()
            .is_none());
        assert!(db
            .get_torrent_by_filename_and_source_path("t1.torrent", "cat-b")
            .unwrap()
            .is_some());
        assert!(
            db.get_source_path_prefixes("")
                .unwrap()
                .contains(&"cat-a".to_string()),
            "emptied cat-a directory must persist in metadata_directories"
        );
        assert!(
            db.get_source_path_prefixes("")
                .unwrap()
                .contains(&"cat-b".to_string()),
            "destination directory must survive"
        );
    }

    // The moved torrent's TorrentRoot cache entry bound to the old
    // location must be evicted — later lookups re-resolve from the DB.
    assert!(
        !svc.inode_mgr
            .data_inodes
            .contains_key(&InodeManager::make_torrent_root_ino(1)),
        "stale TorrentRoot cache entry for cat-a must be evicted"
    );
    // The SourcePathDir cache entry for cat-a stays valid — the empty
    // directory still exists.
    assert!(
        svc.inode_mgr
            .data_inodes
            .contains_key(&InodeManager::make_source_path_dir_ino("cat-a")),
        "SourcePathDir cache entry for persisted empty cat-a must remain"
    );
}

/// removing the last torrent from a directory must NOT prune
/// the now-empty directory from `metadata_directories` — the empty
/// directory persists so it is restored on restart.
#[test]
fn unlink_last_torrent_persists_emptied_directory() {
    let mut svc = service_with_db();

    svc.mkdir(METADATA_INO, "media").expect("mkdir media");
    let media_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "media")
        .expect("media inode");

    // Add a torrent under media/ directly (source_path = "media").
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("media", "t1", "t1.torrent", 16, "hash-media", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: media_ino,
            name: "t1.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Remove the torrent — the directory it lived in becomes empty.
    let removed = svc.unlink(media_ino, "t1.torrent").expect("unlink torrent");
    assert!(removed.is_some(), "unlink must remove the landed DB row");

    // The now-empty media directory must survive in the DB.
    let db = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db.get_source_path_prefixes("")
            .unwrap()
            .contains(&"media".to_string()),
        "emptied media directory must persist in metadata_directories"
    );
}

/// an intra-directory rename (same parent) must NOT run
/// orphan cleanup — only the filename changes.
#[test]
fn intra_directory_rename_skips_orphan_cleanup() {
    let mut svc = service_with_db();

    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");

    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "t1", "old.torrent", 16, "hash-r1", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: cat_a_ino,
            name: "old.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    svc.rename(cat_a_ino, "old.torrent", cat_a_ino, "new.torrent")
        .expect("intra-directory rename");

    // Same source_path: the directory must remain — it still holds t1.
    let db = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db.get_source_path_prefixes("")
            .unwrap()
            .contains(&"cat-a".to_string()),
        "intra-directory rename must not prune the still-populated directory"
    );
}

/// a fast `cp` (release → detached add_torrent) followed
/// immediately by a rename must wait for the pending add to settle, so
/// the DB row lands at the NEW name instead of the old one. Simulate the
/// race by inserting a pending entry in `processing_torrents` before
/// calling rename; the rename must block until it clears and then move
/// the row.
#[test]
fn intra_directory_rename_waits_for_pending_add() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");

    // The .torrent file exists as an inode but NOT yet in the DB —
    // exactly the window between release() spawning add_torrent and
    // insert_torrent_with_files committing.
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: cat_a_ino,
            name: "t1.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Mark the add as pending, and clear it from another thread after a
    // short delay — mimicking the background insert committing. The
    // notify_one is essential: it exercises the same wake path
    // `release`'s background add uses, so this test verifies the
    // Condvar wakeup instead of falling through to the timeout.
    {
        let processing = svc.processing_torrents.clone();
        let processing_cv = svc.processing_torrents_cv.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            if let Ok(mut guard) = processing.lock() {
                guard.remove(&("cat-a".to_string(), "t1.torrent".to_string()));
            }
            processing_cv.notify_one();
        });
        svc.processing_torrents
            .lock()
            .unwrap()
            .insert(("cat-a".to_string(), "t1.torrent".to_string()), ());
    }

    let started = std::time::Instant::now();

    svc.rename(cat_a_ino, "t1.torrent", cat_a_ino, "renamed.torrent")
        .expect("rename must wait for the pending add and succeed");

    // The rename must return via the Condvar wakeup, not by waiting out
    // the 5s production timeout.
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "rename must be woken by notify_one promptly, took {:?}",
        started.elapsed()
    );

    // The pending entry was consumed by the simulated add; nothing is
    // left behind.
    assert!(
        svc.processing_torrents.lock().unwrap().is_empty(),
        "pending-add map must be drained"
    );
}

/// while the add is still pending past the timeout, the rename
/// must FAIL rather than silently no-op the DB update (which would leave
/// the data/ mirror on the stale filename).
#[test]
fn intra_directory_rename_fails_when_add_stays_pending() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");

    let t1_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        t1_ino,
        InodeData::File {
            parent: cat_a_ino,
            name: "t1.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Pending forever — no background thread will clear it.
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(("cat-a".to_string(), "t1.torrent".to_string()), ());

    // Inject a short deadline: exercising the full rename timeout path
    // must not hard-wait out the 5s production constant.
    let started = std::time::Instant::now();
    let result = svc.rename_with_pending_timeout(
        cat_a_ino,
        "t1.torrent",
        cat_a_ino,
        "renamed.torrent",
        Duration::from_millis(100),
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timeout path must honor the injected deadline, took {:?}",
        started.elapsed()
    );
    assert!(
        result.is_err(),
        "rename over a stuck pending add must fail instead of losing the rename"
    );

    match svc.inode_mgr.inodes.get(&t1_ino) {
        Some(InodeData::File { name, .. }) if name == "t1.torrent" => {}
        other => panic!(
            "inode must be rolled back to old name 't1.torrent' after rename timeout, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }
}

/// the 5s production timeout must not be
/// baked into the wait loop — exercise the timeout path with a short
/// injected deadline so this test stays fast.
#[test]
fn wait_for_pending_add_times_out_with_short_deadline() {
    let svc = service_with_db();
    let key = ("cat-a".to_string(), "t1.torrent".to_string());
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    let started = std::time::Instant::now();
    let err = svc
        .wait_for_pending_add(&key, Duration::from_millis(100), "rename")
        .expect_err("short timeout must fail");
    assert!(
        matches!(err, FsError::Internal(_)),
        "timeout must surface as Internal error, got {:?}",
        err
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timeout must honor the injected deadline, took {:?}",
        started.elapsed()
    );
}

/// an intra-directory rename must evict the cached TorrentRoot
/// carrying the OLD filename — otherwise data/ keeps listing the stale
/// name until restart even though the DB row is updated.
#[test]
fn intra_directory_rename_evicts_stale_torrent_root_cache() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");

    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "t1", "old.torrent", 16, "hash-2378", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: cat_a_ino,
            name: "old.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // Warm the data/ cache with the pre-rename TorrentRoot entry.
    svc.inode_mgr.data_inodes.insert(
        InodeManager::make_torrent_root_ino(1),
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: "cat-a".to_string(),
            name: "t1".to_string(),
            filename: "old.torrent".to_string(),
        },
    );

    svc.rename(cat_a_ino, "old.torrent", cat_a_ino, "new.torrent")
        .expect("intra-directory rename");

    // The stale cached entry (old filename) must be evicted so later
    // lookups re-resolve from the DB at the new filename.
    assert!(
        !svc.inode_mgr
            .data_inodes
            .contains_key(&InodeManager::make_torrent_root_ino(1)),
        "stale TorrentRoot cache entry with the old filename must be evicted"
    );

    // And the DB row must now carry the new filename at the same path.
    {
        let db = svc.db.as_ref().unwrap().lock().unwrap();
        assert!(
            db.get_torrent_by_filename_and_source_path("new.torrent", "cat-a")
                .unwrap()
                .is_some(),
            "DB row must be renamed in place"
        );
    }
}

/// `cp` over an existing metadata torrent, then a fast `mv`. The `cp`
/// releases a NEW info-hash under the OLD filename while the previous
/// DB row still exists, so the background `add_torrent` takes the
/// `Duplicate` branch and keeps the stale row; the rename then finds no
/// row at the new name and no-ops. On restart the OLD torrent is restored
/// and metadata/ + data/ show unexpected duplicates.
#[test]
fn rename_after_overwrite_syncs_stale_row() {
    let mut svc = service_with_db();

    // A previous torrent already persisted at (root, "a.torrent").
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("", "stale", "a.torrent", 16, "hash-old", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }

    // `cp` overwrites it with different torrent bytes and closes the
    // handle. The inode now carries the NEW bytes but keeps the name.
    let (ino, fh) = create_torrent_file(&mut svc, "a.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write ok");
    svc.release(fh).expect("release ok");

    // Simulate the background add_torrent having settled via the
    // Duplicate branch (row id 1 kept as-is) — drain the pending map
    // like the real thread would after its insert attempt.
    loop {
        if svc.processing_torrents.lock().unwrap().is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // The fast `mv`: the row at the new name does not exist yet, so the
    // pre-fix rename no-ops and the stale row survives at "a.torrent".
    svc.rename(METADATA_INO, "a.torrent", METADATA_INO, "b.torrent")
        .expect("rename ok");

    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    let row = db_guard
        .get_torrent_by_filename_and_source_path("b.torrent", "")
        .unwrap()
        .expect("row must exist at the new name");

    // The overwritten row must reflect the NEW torrent content — the
    // pre-fix Duplicate branch kept the stale info-hash/bytes, so the
    // restart restored the old torrent and data/ served its file tree.
    let expected = {
        let info = TorrentInfo::from_bytes(minimal_torrent_bytes()).unwrap();
        hex::encode(info.info_hash().unwrap())
    };
    assert_eq!(
        row.info_hash, expected,
        "row must carry the NEW info-hash after overwrite+rename, got {}",
        row.info_hash
    );
}

/// Renaming into a destination whose parent inode is absent must surface
/// `NotFound` (→ `ENOENT`, "no such file or directory"), not
/// `NotDirectory` (→ `ENOTDIR`): the destination parent does not exist,
/// so "not a directory" misdescribes the failure. This covers a rename
/// arriving with a `newparent` inode no longer in the tables — the
/// `mv metadata/seed metadata/nonexistent/` form cannot be its trigger,
/// since the kernel answers ENOTDIR for it before FUSE is consulted.
#[test]
fn rename_missing_destination_parent_returns_not_found() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "seed").expect("mkdir seed");

    // A parent inode absent from both tables and outside every reserved
    // range (below DATA_TORRENT_INO_BASE, so the data-namespace guard
    // does not preempt it with EROFS).
    let missing_newparent = 999_999;
    assert!(!svc.inode_mgr.inodes.contains_key(&missing_newparent));
    assert!(!svc.inode_mgr.data_inodes.contains_key(&missing_newparent));

    let err = svc
        .rename(METADATA_INO, "seed", missing_newparent, "seed")
        .expect_err("rename into a missing destination parent must fail");

    assert_eq!(err, FsError::NotFound);
}

/// `mv metadata/cat-b/x.torrent metadata/cat-a/x.torrent` when
/// `cat-a/x.torrent` already exists must overwrite the destination per
/// POSIX `rename` semantics — the source torrent replaces the target
/// (target row + inode removed, source row re-pointed at the new
/// location) — instead of returning `AlreadyExists`/EEXIST.
#[test]
fn rename_over_existing_torrent_overwrites_target() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    // Two distinct torrents at the same filename in each directory.
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "target", "x.torrent", 16, "hash-target", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
        match db.insert_torrent("cat-b", "source", "x.torrent", 16, "hash-source", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    let target_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        target_ino,
        InodeData::File {
            parent: cat_a_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );
    let source_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        source_ino,
        InodeData::File {
            parent: cat_b_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    svc.rename(cat_b_ino, "x.torrent", cat_a_ino, "x.torrent")
        .expect("same-name move must overwrite the destination, not return EEXIST");

    // The source inode now lives at (cat-a, "x.torrent").
    match svc.inode_mgr.inodes.get(&source_ino) {
        Some(InodeData::File { parent, name, .. }) => {
            assert_eq!(*parent, cat_a_ino, "source inode must move into cat-a");
            assert_eq!(name, "x.torrent");
        }
        other => panic!(
            "source inode must survive the rename, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }
    // The target inode is retired (no open handles in this test).
    assert!(
        !svc.inode_mgr.inodes.contains_key(&target_ino),
        "target inode must be removed by the overwrite"
    );

    // DB: exactly one row at (cat-a, "x.torrent") carrying the source's
    // content; the target row is gone and cat-b no longer holds one.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    let moved = db_guard
        .get_torrent_by_filename_and_source_path("x.torrent", "cat-a")
        .unwrap()
        .expect("source row must land at cat-a/x.torrent");
    assert_eq!(
        moved.info_hash, "hash-source",
        "cat-a must carry the source torrent, not the target"
    );
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("x.torrent", "cat-b")
            .unwrap()
            .is_none(),
        "the source location cat-b/x.torrent must be vacated"
    );
    assert_eq!(
        db_guard.get_all_torrents().unwrap().len(),
        1,
        "target row must be removed, leaving only the source"
    );
}

/// A same-name `mv` (POSIX `renameat` overwrite) over an existing torrent
/// must replace the destination's full byte stream with the source's — the
/// destination row carries the source `.torrent` bytes, never the old
/// bytes and never an empty stream. This pins the QA regression contract
/// (`renameat(AT_FDCWD)` replacing an existing torrent's full byte stream).
#[test]
fn rename_over_existing_torrent_replaces_full_byte_stream() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    // Distinct byte streams: the bencode `name` field differs, so each
    // parses to a distinct info-dict and a distinct content row.
    let source_bytes = minimal_torrent_named("source");
    let dest_bytes = minimal_torrent_named("dest");

    {
        let ts = svc.torrent_service.clone().expect("torrent service");
        ts.add_torrent(&source_bytes, "cat-b", "x.torrent")
            .expect("add source torrent");
        ts.add_torrent(&dest_bytes, "cat-a", "x.torrent")
            .expect("add destination torrent");
    }

    let target_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        target_ino,
        InodeData::File {
            parent: cat_a_ino,
            name: "x.torrent".to_string(),
            data: dest_bytes.clone(),
            unlinked: false,
        },
    );
    let source_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        source_ino,
        InodeData::File {
            parent: cat_b_ino,
            name: "x.torrent".to_string(),
            data: source_bytes.clone(),
            unlinked: false,
        },
    );

    svc.rename(cat_b_ino, "x.torrent", cat_a_ino, "x.torrent")
        .expect("same-name move must overwrite the destination");

    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    let moved = db_guard
        .get_torrent_by_filename_and_source_path("x.torrent", "cat-a")
        .unwrap()
        .expect("source row must land at cat-a/x.torrent");
    assert_eq!(
        moved.torrent_data.as_deref(),
        Some(source_bytes.as_slice()),
        "cat-a/x.torrent must carry the source's full byte stream"
    );
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("x.torrent", "cat-b")
            .unwrap()
            .is_none(),
        "the source location cat-b/x.torrent must be vacated"
    );
}

/// The overwrite path must be atomic: when the source's pending add does
/// not settle in time (simulated with a pre-seeded `processing_torrents`
/// key and a short injected deadline), the rename fails and BOTH names
/// survive — the source inode/row stay at `cat-b`, the target inode/row
/// stay at `cat-a`. A non-atomic implementation (destroy the target first)
/// would leave the target name vacant and its data lost.
#[test]
fn rename_overwrite_failure_keeps_both_names() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "target", "x.torrent", 16, "hash-target", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
        match db.insert_torrent("cat-b", "source", "x.torrent", 16, "hash-source", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    let target_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        target_ino,
        InodeData::File {
            parent: cat_a_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );
    let source_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        source_ino,
        InodeData::File {
            parent: cat_b_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    // The source's add stays pending forever — no background thread will
    // clear it, so the source-side wait times out under the short deadline.
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(("cat-b".to_string(), "x.torrent".to_string()), ());

    let started = std::time::Instant::now();
    let result = svc.rename_with_pending_timeout(
        cat_b_ino,
        "x.torrent",
        cat_a_ino,
        "x.torrent",
        Duration::from_millis(100),
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timeout path must honor the injected deadline, took {:?}",
        started.elapsed()
    );
    assert!(
        result.is_err(),
        "rename over a stuck pending source add must fail, not destroy the target"
    );

    // The source inode is rolled back to (cat-b, "x.torrent").
    match svc.inode_mgr.inodes.get(&source_ino) {
        Some(InodeData::File { parent, name, .. }) => {
            assert_eq!(*parent, cat_b_ino, "source inode must stay in cat-b");
            assert_eq!(name, "x.torrent");
        }
        other => panic!(
            "source inode must survive the failed rename, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }
    // The target inode is untouched (still at cat-a, not unlinked).
    match svc.inode_mgr.inodes.get(&target_ino) {
        Some(InodeData::File {
            parent,
            name,
            unlinked,
            ..
        }) => {
            assert_eq!(*parent, cat_a_ino, "target inode must stay in cat-a");
            assert_eq!(name, "x.torrent");
            assert!(!*unlinked, "target inode must not be unlinked");
        }
        other => panic!(
            "target inode must survive the failed rename, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }

    // DB: both rows remain at their original locations.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("x.torrent", "cat-a")
            .unwrap()
            .is_some(),
        "target row must survive the failed rename at cat-a"
    );
    let source_row = db_guard
        .get_torrent_by_filename_and_source_path("x.torrent", "cat-b")
        .unwrap()
        .expect("source row must survive the failed rename at cat-b");
    assert_eq!(source_row.info_hash, "hash-source");
    assert_eq!(
        db_guard.get_all_torrents().unwrap().len(),
        2,
        "failed overwrite must not delete either row"
    );
}

/// When the source torrent's DB row is absent (a prior persist failed),
/// the overwrite must FAIL — never silently report success. The source and
/// destination both stay in place (inode + row), so the kernel's dentry
/// view and the FUSE directory state stay consistent.
#[test]
fn rename_overwrite_source_absent_returns_error() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "cat-a").expect("mkdir cat-a");
    svc.mkdir(METADATA_INO, "cat-b").expect("mkdir cat-b");
    let cat_a_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-a")
        .expect("cat-a inode");
    let cat_b_ino = svc
        .inode_mgr
        .find_child_by_name(METADATA_INO, "cat-b")
        .expect("cat-b inode");

    // The destination has a persisted row; the source only has an inode
    // (its add never landed — e.g. a failed persist).
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("cat-a", "target", "x.torrent", 16, "hash-target", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(_)) => {}
            other => panic!("unexpected insert result: {:?}", other),
        }
    }
    let target_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        target_ino,
        InodeData::File {
            parent: cat_a_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );
    let source_ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        source_ino,
        InodeData::File {
            parent: cat_b_ino,
            name: "x.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    let err = svc
        .rename(cat_b_ino, "x.torrent", cat_a_ino, "x.torrent")
        .expect_err("rename over an unpersisted source must fail");

    assert!(
        matches!(err, FsError::Internal(_)),
        "expected Internal error for a missing source row, got {:?}",
        err
    );

    // Both names stay in place: source inode back at cat-b, target inode
    // still at cat-a (not unlinked).
    match svc.inode_mgr.inodes.get(&source_ino) {
        Some(InodeData::File { parent, name, .. }) => {
            assert_eq!(*parent, cat_b_ino, "source inode must stay in cat-b");
            assert_eq!(name, "x.torrent");
        }
        other => panic!(
            "source inode must survive the failed rename, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }
    match svc.inode_mgr.inodes.get(&target_ino) {
        Some(InodeData::File {
            parent,
            name,
            unlinked,
            ..
        }) => {
            assert_eq!(*parent, cat_a_ino, "target inode must stay in cat-a");
            assert_eq!(name, "x.torrent");
            assert!(!*unlinked, "target inode must not be unlinked");
        }
        other => panic!(
            "target inode must survive the failed rename, got {:?}",
            other.map(|d| match d {
                InodeData::File { name, .. } => name.clone(),
                _ => "<non-file>".to_string(),
            })
        ),
    }

    // The destination row survives; no source row exists (it never did).
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("x.torrent", "cat-a")
            .unwrap()
            .is_some(),
        "target row must survive the failed rename at cat-a"
    );
    assert_eq!(
        db_guard.get_all_torrents().unwrap().len(),
        1,
        "failed overwrite must not delete the destination row"
    );
}

#[test]
fn data_namespace_inodes_correctly_identified() {
    // Unit-test the helper itself.
    assert!(InodeManager::is_data_namespace(DATA_INO));
    assert!(InodeManager::is_data_namespace(DATA_TORRENT_INO_BASE));
    assert!(InodeManager::is_data_namespace(DATA_TORRENT_INO_BASE + 42));
    assert!(InodeManager::is_data_namespace(DATA_DIR_INO_BASE + 1));
    assert!(InodeManager::is_data_namespace(DATA_FILE_INO_BASE + 1));
    assert!(InodeManager::is_data_namespace(SOURCE_PATH_DIR_INO_BASE));

    // Non-data inodes are not in the data namespace.
    assert!(!InodeManager::is_data_namespace(ROOT_INO));
    assert!(!InodeManager::is_data_namespace(METADATA_INO));
    assert!(!InodeManager::is_data_namespace(STATS_INO));
    assert!(!InodeManager::is_data_namespace(
        NEXT_INO.load(Ordering::SeqCst),
    ));
}

/// opening a `data/` torrent file must set `direct_io: true`
/// so the kernel bypasses its page cache and the daemon's errno
/// (e.g. ENODATA) reaches userspace instead of being converted to EIO.
#[test]
fn open_data_torrent_file_sets_direct_io() {
    let mut svc = bare_service();
    let ino = DATA_FILE_INO_BASE + 1;
    svc.inode_mgr.data_inodes.insert(
        ino,
        DataInode::TorrentFile {
            torrent_id: 1,
            file_id: 1,
            name: "foo".to_string(),
            size: 16,
            torrent_source_path: String::new(),
            torrent_filename: String::new(),
        },
    );
    let outcome = svc.open(ino).expect("open data file");
    assert!(
        outcome.direct_io,
        "data torrent file must request direct_io"
    );
    assert_ne!(outcome.fh, 0, "data torrent file must get a real fh");
}

/// an out-of-bounds read (`offset >= file_size`) must return
/// 0 bytes (EOF), never dirty piece data. The `read` handler's guard is
/// the first line of defense before any piece is read from cache/network.
#[test]
fn read_at_or_past_eof_returns_empty() {
    let mut svc = bare_service();
    let ino = DATA_FILE_INO_BASE + 1;
    svc.inode_mgr.data_inodes.insert(
        ino,
        DataInode::TorrentFile {
            torrent_id: 1,
            file_id: 1,
            name: "foo".to_string(),
            size: 16,
            torrent_source_path: String::new(),
            torrent_filename: String::new(),
        },
    );

    // offset == file_size (exactly at EOF) → empty.
    let out = svc.read(ino, 16, 4096).expect("read at EOF");
    assert!(
        matches!(&out, ReadOutcome::Ready(d) if d.is_empty()),
        "read at offset == file_size must return empty (EOF)"
    );

    // offset > file_size (past EOF) → empty.
    let out = svc.read(ino, 999_999_999, 1).expect("read past EOF");
    assert!(
        matches!(&out, ReadOutcome::Ready(d) if d.is_empty()),
        "read at offset > file_size must return empty (EOF)"
    );

    // offset < file_size (in bounds) must NOT be served as EOF: it
    // proceeds to `read_data`, which fails here because `bare_service`
    // has no torrent service. This asserts the guard does not over-fire.
    svc.namespace.bind_read_identity(ino, test_identity(0, 1));
    let err = match svc.read(ino, 15, 4096) {
        Err(e) => e,
        Ok(_) => panic!("in-bounds read must not be served as Ready"),
    };
    assert!(
        matches!(&err, FsError::Internal(_)),
        "in-bounds read must not be treated as EOF; got {err:?}"
    );
}

/// non-data files (e.g. metadata) must NOT set direct_io —
/// page cache is fine for static in-memory content.
#[test]
fn open_metadata_file_does_not_set_direct_io() {
    let mut svc = bare_service();
    let ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        ino,
        InodeData::File {
            parent: ROOT_INO,
            name: "x".to_string(),
            data: vec![b'x'],
            unlinked: false,
        },
    );
    let outcome = svc.open(ino).expect("open metadata file");
    assert!(
        !outcome.direct_io,
        "metadata file must not request direct_io"
    );
}

/// `C-6.1.4`: every `.stats` read re-renders the file, so the open must
/// bypass the kernel page cache — otherwise the kernel serves a stale
/// rendering (and an outdated length) until its cache expires.
#[test]
fn open_stats_file_sets_direct_io() {
    let mut svc = bare_service();
    let outcome = svc.open(STATS_INO).expect("open global stats");
    assert!(
        outcome.direct_io,
        "global .stats must request direct_io to re-render per read"
    );

    let derived = InodeManager::make_stats_ino(DATA_INO);
    let outcome = svc.open(derived).expect("open derived stats");
    assert!(
        outcome.direct_io,
        "derived .stats must request direct_io to re-render per read"
    );
}

/// `C-2.2.6`: a directory listing aimed at a file is `ENOENT`, never
/// `ENOTDIR`.
#[test]
fn readdir_on_a_metadata_file_returns_not_found() {
    let mut svc = bare_service();
    let ino = svc
        .create(METADATA_INO, "x.torrent")
        .expect("create metadata file")
        .attr
        .ino;
    assert_eq!(
        svc.readdir(ino, 0)
            .expect_err("readdir on a file must fail"),
        FsError::NotFound,
        "C-2.2.6 requires ENOENT for a listing aimed at a file"
    );
}

/// `C-2.2.6`: reading a directory is `EISDIR`, not `ENOENT`.
#[test]
fn read_on_a_directory_returns_is_directory() {
    let mut svc = bare_service();
    let sub = svc.mkdir(METADATA_INO, "sub").expect("mkdir").ino;
    match svc.read(sub, 0, 4096) {
        Err(FsError::IsDirectory) => {}
        Err(other) => panic!("expected EISDIR for a metadata directory, got {:?}", other),
        Ok(_) => panic!("expected EISDIR for a metadata directory, got a read"),
    }

    let root_ino = DATA_DIR_INO_BASE + 7;
    svc.inode_mgr.data_inodes.insert(
        root_ino,
        DataInode::TorrentRoot {
            torrent_id: 1,
            source_path: String::new(),
            name: "t".to_string(),
            filename: "t.torrent".to_string(),
        },
    );
    match svc.read(root_ino, 0, 4096) {
        Err(FsError::IsDirectory) => {}
        Err(other) => panic!("expected EISDIR for a data directory, got {:?}", other),
        Ok(_) => panic!("expected EISDIR for a data directory, got a read"),
    }
}

/// `C-4.1.6`: a zero-length read returns zero bytes without entering the
/// download path (the old `.max(1)` clamp turned it into one byte).
#[test]
fn zero_length_read_returns_empty() {
    let mut svc = bare_service();
    let ino = DATA_FILE_INO_BASE + 2;
    svc.inode_mgr.data_inodes.insert(
        ino,
        DataInode::TorrentFile {
            torrent_id: 1,
            file_id: 2,
            name: "foo".to_string(),
            size: 16,
            torrent_source_path: String::new(),
            torrent_filename: String::new(),
        },
    );

    let out = svc.read(ino, 4, 0).expect("zero-length read");
    assert!(
        matches!(&out, ReadOutcome::Ready(d) if d.is_empty()),
        "a zero-length read must return zero bytes"
    );
    // The per-read helper must short-circuit too, not fall through to the
    // (here unavailable) torrent service.
    let out = svc
        .read_data(1, 2, test_identity(0, 1), 4, 0)
        .expect("zero-length read_data");
    assert!(matches!(&out, ReadOutcome::Ready(d) if d.is_empty()));
}

/// `C-11.4`/H3: an L1 hit is answered without touching the state database
/// or the torrent service at all. A service with neither must still serve
/// the cached range.
#[test]
fn read_hits_l1_without_the_state_database() {
    let mut svc = bare_service();
    svc.torrent_data_cache
        .lock()
        .unwrap()
        .insert(format!("{}:{}:{}", 42, 8, 4), vec![7, 8, 9, 10].into());
    let out = svc
        .read_data(1, 42, test_identity(0, 1), 8, 4)
        .expect("L1 hit");
    assert!(matches!(&out, ReadOutcome::Ready(d) if d == &vec![7, 8, 9, 10]));
}

/// `C-4.5.3`/M4: unlinking a landed source row queues its id so the
/// adapter can settle that row's in-flight reads with `EIO`.
#[test]
fn unlink_queues_cancellation_for_the_removed_source_row() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "media").expect("mkdir media");
    let media_ino = svc
        .metadata_child(METADATA_INO, "media")
        .expect("media inode");
    let torrent_id = {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        match db.insert_torrent("media", "t1", "t1.torrent", 16, "hash-cancel", 1) {
            Ok(crate::db::InsertTorrentResult::Inserted(id)) => id,
            other => panic!("unexpected insert result: {:?}", other),
        }
    };
    svc.inode_mgr.inodes.insert(
        NEXT_INO.fetch_add(1, Ordering::SeqCst),
        InodeData::File {
            parent: media_ino,
            name: "t1.torrent".to_string(),
            data: minimal_torrent_bytes(),
            unlinked: false,
        },
    );

    svc.unlink(media_ino, "t1.torrent").expect("unlink torrent");
    let cancelled = svc.cancelled_reads.lock().unwrap();
    assert!(
        cancelled.iter().any(|(id, _)| *id == torrent_id),
        "removed source row must be queued for read cancellation"
    );
}

/// `C-4.5.3`/M4: removing a metadata directory removes every source row
/// under it, so all of their ids are queued for cancellation.
#[test]
fn rmdir_queues_cancellation_for_every_source_row_under_it() {
    let mut svc = service_with_db();
    svc.mkdir(METADATA_INO, "media").expect("mkdir media");
    let ids: Vec<i64> = {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        ["a.torrent", "b.torrent"]
            .iter()
            .map(
                |name| match db.insert_torrent("media", "t", name, 16, "hash-rmdir", 1) {
                    Ok(crate::db::InsertTorrentResult::Inserted(id)) => id,
                    other => panic!("unexpected insert result: {:?}", other),
                },
            )
            .collect()
    };

    svc.rmdir(METADATA_INO, "media").expect("rmdir media");
    let cancelled = svc.cancelled_reads.lock().unwrap();
    for id in ids {
        assert!(
            cancelled.iter().any(|(queued, _)| *queued == id),
            "source row {} under the removed directory must be cancelled",
            id
        );
    }
}

#[test]
fn is_sparse_file_detects_sparse_partial_write() {
    // Simulate a partial multi-block piece write: create a file with the
    // right logical size but a zero-filled gap (sparse hole) by seeking
    // past the start before writing the trailing block.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse_piece");
    use std::io::{Seek, Write};
    let mut file = std::fs::File::create(&path).unwrap();
    // Write 16 KiB at offset 256 KiB — the file's logical size becomes
    // 256 KiB + 16 KiB, but bytes 0..256 KiB are a sparse hole.
    file.seek(std::io::SeekFrom::Start(256 * 1024)).unwrap();
    file.write_all(&vec![0xABu8; 16 * 1024]).unwrap();
    drop(file);

    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.len(), 256 * 1024 + 16 * 1024);
    assert!(
        is_sparse_file(&meta, meta.len()),
        "file with a sparse hole must be detected as sparse"
    );
}

#[test]
fn is_sparse_file_false_for_complete_file() {
    // A fully-written (non-sparse) file must not be flagged as sparse.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("complete_piece");
    std::fs::write(&path, vec![0xCDu8; 262_144]).unwrap();

    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.len(), 262_144);
    assert!(
        !is_sparse_file(&meta, meta.len()),
        "fully-written file must not be detected as sparse"
    );
}

#[test]
fn is_sparse_file_false_for_empty_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty_piece");
    std::fs::write(&path, b"").unwrap();
    let meta = std::fs::metadata(&path).unwrap();
    assert!(!is_sparse_file(&meta, 0));
}

/// Build a single-file bencoded torrent whose single piece has a known
/// SHA-1 hash.  Returns `(torrent_bytes, piece_content, piece_length)`.
fn build_single_piece_torrent() -> (Vec<u8>, Vec<u8>, u64) {
    let piece_length: usize = 16_384;
    let content = (0..piece_length)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<u8>>();
    let hash = {
        use sha1_smol::Sha1;
        Sha1::from(&content).digest().bytes()
    };
    let mut t = Vec::new();
    t.push(b'd');
    t.extend_from_slice(b"4:infod");
    t.extend_from_slice(b"6:lengthi");
    t.extend_from_slice(content.len().to_string().as_bytes());
    t.push(b'e');
    t.extend_from_slice(b"4:name4:test");
    t.extend_from_slice(b"12:piece lengthi");
    t.extend_from_slice(piece_length.to_string().as_bytes());
    t.push(b'e');
    t.extend_from_slice(b"6:pieces20:");
    t.extend_from_slice(&hash);
    t.extend_from_slice(b"ee");
    (t, content, piece_length as u64)
}

/// Write a sparse piece file to `piece_path` whose *logical* size equals
/// `piece_length` but whose physical allocation is smaller — simulating an
/// interrupted multi-block write where only the trailing block was
/// flushed to disk.  The tail starts at `piece_length / 4` so it never
/// underflows for small pieces (the prior `piece_length -
/// 4096` could underflow when `piece_length < 4096`).
fn write_sparse_piece_file(piece_path: &std::path::Path, content: &[u8], piece_length: u64) {
    use std::io::{Seek, Write};
    let tail_start = piece_length / 4;
    let mut file = std::fs::File::create(piece_path).unwrap();
    file.seek(std::io::SeekFrom::Start(tail_start)).unwrap();
    file.write_all(&content[tail_start as usize..]).unwrap();
    drop(file);
}

#[test]
fn verify_single_piece_sparse_file_is_purged() {
    let (torrent_bytes, content, piece_length) = build_single_piece_torrent();
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent"));
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let piece_key = format!("{}:piece:0", info_hash);
    let temp_dir = tempfile::tempdir().unwrap();

    // Create the piece file on disk *before* constructing the
    // CacheManager so the startup scan registers it as unverified
    // (exactly like a real restart).
    let pieces_dir = temp_dir.path().join("pieces").join(&info_hash);
    std::fs::create_dir_all(&pieces_dir).unwrap();
    let piece_path = pieces_dir.join(&piece_key);

    // Sparse file: correct logical size but a zero-filled hole at the
    // start (simulates an interrupted multi-block write where only the
    // trailing block was flushed to disk).
    write_sparse_piece_file(&piece_path, &content, piece_length);

    let cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    // Scan registered the piece but left it unverified.
    assert!(cache.has_piece(&piece_key));
    assert!(!cache.is_piece_verified(&piece_key));

    // a sparse (partial-write) piece is purged, not skipped.
    let outcome = verify_single_piece(&piece_path, 0, &info, &piece_key);
    assert!(
        matches!(outcome, VerifyOutcome::Purged),
        "sparse piece file should be purged, not skipped"
    );
    // The caller (spawn_cache_verification) applies Purged by deleting
    // the piece from the cache; here we only assert the outcome, but
    // the purge contract implies the file is reclaimable.
}

#[test]
fn verify_single_piece_complete_correct_hash_is_verified() {
    let (torrent_bytes, content, _piece_length) = build_single_piece_torrent();
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent"));
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let piece_key = format!("{}:piece:0", info_hash);

    let temp_dir = tempfile::tempdir().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    let piece_path = cache.ensure_piece_dir(&piece_key).unwrap();
    std::fs::write(&piece_path, &content).unwrap();
    cache.add_piece(&piece_key, content.len() as u64).unwrap();

    let outcome = verify_single_piece(&piece_path, 0, &info, &piece_key);
    assert!(
        matches!(outcome, VerifyOutcome::Verified),
        "complete piece with correct hash should be verified"
    );
}

#[test]
fn verify_single_piece_complete_wrong_hash_is_purged() {
    let (torrent_bytes, _content, piece_length) = build_single_piece_torrent();
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent"));
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let piece_key = format!("{}:piece:0", info_hash);

    let temp_dir = tempfile::tempdir().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    let piece_path = cache.ensure_piece_dir(&piece_key).unwrap();
    // Write a complete, non-sparse file with wrong content.
    std::fs::write(&piece_path, vec![0xFFu8; piece_length as usize]).unwrap();
    cache.add_piece(&piece_key, piece_length).unwrap();
    let outcome = verify_single_piece(&piece_path, 0, &info, &piece_key);
    assert!(
        matches!(outcome, VerifyOutcome::Purged),
        "complete non-sparse piece with wrong hash should be purged"
    );
}

#[test]
fn verify_single_piece_wrong_size_is_purged() {
    let (torrent_bytes, _content, piece_length) = build_single_piece_torrent();
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent"));
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let piece_key = format!("{}:piece:0", info_hash);

    let temp_dir = tempfile::tempdir().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    let piece_path = cache.ensure_piece_dir(&piece_key).unwrap();
    // Write a short file (incomplete piece).
    std::fs::write(&piece_path, vec![0u8; piece_length as usize / 2]).unwrap();
    cache.add_piece(&piece_key, piece_length / 2).unwrap();

    let outcome = verify_single_piece(&piece_path, 0, &info, &piece_key);
    assert!(
        matches!(outcome, VerifyOutcome::Purged),
        "wrong-size piece should be purged"
    );
}

/// a purged incomplete piece must be deleted from the cache
/// (metadata + on-disk file) so the disk space is reclaimed.  This
/// exercises the full `spawn_cache_verification` purge contract by
/// applying `VerifyOutcome::Purged` via `delete_piece` — the same path
/// the verification worker uses.
#[test]
fn purged_sparse_piece_frees_disk_and_metadata() {
    let (torrent_bytes, content, piece_length) = build_single_piece_torrent();
    let info = Arc::new(TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent"));
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let piece_key = format!("{}:piece:0", info_hash);

    let temp_dir = tempfile::tempdir().unwrap();

    // Create a sparse piece file on disk *before* constructing the
    // CacheManager so the startup scan registers it as unverified.
    let pieces_dir = temp_dir.path().join("pieces").join(&info_hash);
    std::fs::create_dir_all(&pieces_dir).unwrap();
    let piece_path = pieces_dir.join(&piece_key);

    // Sparse file: correct logical size but a zero-filled hole at the
    // start (simulates an interrupted multi-block write where only the
    // trailing block was flushed to disk).
    write_sparse_piece_file(&piece_path, &content, piece_length);

    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    assert!(cache.has_piece(&piece_key));
    assert!(!cache.is_piece_verified(&piece_key));
    assert!(piece_path.exists());
    let size_before = cache.current_size();
    assert!(size_before > 0, "scan should credit the piece size");

    // Verify → Purged → the worker applies the side effect.
    let outcome = verify_single_piece(&piece_path, 0, &info, &piece_key);
    assert!(matches!(outcome, VerifyOutcome::Purged));
    cache.delete_piece(&piece_key).unwrap();

    // The piece is gone from metadata, verified set, and disk.
    assert!(!cache.has_piece(&piece_key));
    assert!(!cache.is_piece_verified(&piece_key));
    assert!(!piece_path.exists(), "purged piece file must be deleted");
    assert_eq!(cache.current_size(), 0, "current_size must drop to zero");
}

// ── release must not block the FUSE dispatch thread ─────────

/// Build a service backed by an in-memory DB + TorrentService so
/// `release` can exercise the full add_torrent path.
fn service_with_db() -> FsService {
    let db = Database::open_in_memory().expect("in-memory db");
    service_with_database(db)
}

fn service_with_database(db: Database) -> FsService {
    let db_arc = Arc::new(Mutex::new(db));
    let metrics = Arc::new(Metrics::new());
    let torrent_service = TorrentService::new(db_arc.clone(), None);
    let content_versions = torrent_service.content_versions();
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    FsService {
        inode_mgr,
        db: Some(db_arc.clone()),
        torrent_service: Some(torrent_service),
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        download_service: None,
        processing_torrents_cv: Arc::new(Condvar::new()),
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics,
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions,
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    }
}

/// Service with a real download engine, so `read` on an uncached range
/// yields `ReadOutcome::Pending` exactly as the adapter sees it.
fn service_with_download() -> (FsService, tempfile::TempDir) {
    let cache_dir = tempfile::TempDir::new().expect("cache dir");
    let download_service = Arc::new(
        DownloadService::new(cache_dir.path(), &TorrentfsConfig::default_config())
            .expect("download service"),
    );
    let db = Database::open_in_memory().expect("in-memory db");
    let db_arc = Arc::new(Mutex::new(db));
    let metrics = Arc::new(Metrics::new());
    let torrent_service = TorrentService::new(db_arc.clone(), Some(download_service.clone()));
    let content_versions = torrent_service.content_versions();
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    let svc = FsService {
        inode_mgr,
        db: Some(db_arc.clone()),
        torrent_service: Some(torrent_service),
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        processing_torrents_cv: Arc::new(Condvar::new()),
        download_service: Some(download_service),
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics,
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions,
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    };
    (svc, cache_dir)
}

/// Create a writable `.torrent` inode via the public `create()` path and
/// return its (ino, fh).
fn create_torrent_file(svc: &mut FsService, name: &str) -> (u64, u64) {
    let created = svc.create(METADATA_INO, name).expect("create file");
    (created.attr.ino, created.fh)
}

/// A mock sink that records each cancellation the persist thread issues.
struct RecordingCancelSink {
    calls: Mutex<Vec<(i64, Option<i64>)>>,
}

impl RecordingCancelSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<(i64, Option<i64>)> {
        self.calls.lock().unwrap().clone()
    }
}

impl ReadCancelSink for RecordingCancelSink {
    fn cancel_reads_not_for_content(&self, torrent_id: i64, content_id: Option<i64>) -> usize {
        self.calls.lock().unwrap().push((torrent_id, content_id));
        0
    }
}

/// Wait for the persist thread to issue `expected` sink calls. The
/// detached persist thread can run before or after `release` returns, so
/// an immediate assertion would race.
fn wait_for_sink_calls(sink: &RecordingCancelSink, expected: usize) -> Vec<(i64, Option<i64>)> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let calls = sink.calls();
        if calls.len() >= expected || std::time::Instant::now() > deadline {
            return calls;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Insert a source row with `count` files (and no raw torrent bytes), so
/// file-identity tests can exercise a wide table cheaply.
fn insert_wide_torrent(svc: &mut FsService, count: usize) -> i64 {
    let info_hash = "0123456789abcdef0123456789abcdef01234567";
    insert_source_with_files(svc, "wide", "wide.torrent", info_hash, count)
}

fn insert_source_with_files(
    svc: &mut FsService,
    source_path: &str,
    filename: &str,
    info_hash: &str,
    count: usize,
) -> i64 {
    let files: Vec<FileEntry> = (0..count)
        .map(|index| FileEntry {
            path: format!("dir/f{index}.txt"),
            size: index as i64,
        })
        .collect();
    let db = svc.db.as_ref().expect("test service has a database");
    let mut guard = db.lock().expect("test database lock");
    match guard.insert_torrent_with_files(
        source_path,
        source_path,
        filename,
        files.iter().map(|file| file.size).sum(),
        info_hash,
        files.len() as i64,
        &files,
    ) {
        Ok(InsertTorrentResult::Inserted(id)) => id,
        other => panic!("unexpected insert result: {other:?}"),
    }
}

/// Read the last file's row id for the `count`-file source created by
/// [`insert_wide_torrent`].
fn last_file_id(svc: &mut FsService, source_id: i64) -> i64 {
    let db = svc.db.as_ref().expect("test service has a database");
    let guard = db.lock().expect("test database lock");
    guard
        .get_files_by_torrent_id(source_id)
        .expect("read file rows")
        .last()
        .expect("wide torrent has files")
        .id
}

#[test]
fn last_file_id_follows_the_source_when_source_and_content_ids_differ() {
    let mut svc = service_with_db();
    let replaced_source =
        insert_source_with_files(&mut svc, "replaced", "replaced.torrent", &"a".repeat(40), 1);
    let replacement_files = vec![FileEntry {
        path: "replaced.txt".to_string(),
        size: 7,
    }];
    {
        let db = svc.db.as_ref().expect("test service has a database");
        let mut guard = db.lock().expect("test database lock");
        let result = guard
            .insert_torrent_with_files(
                "replaced",
                "replaced",
                "replaced.torrent",
                7,
                &"b".repeat(40),
                1,
                &replacement_files,
            )
            .expect("replace source content");
        assert!(
            matches!(result, InsertTorrentResult::Duplicate(id) if id == replaced_source),
            "replacing a location keeps its source row and moves it to a fresh content row"
        );
    }

    let source_id = insert_wide_torrent(&mut svc, 3);
    let expected = {
        let db = svc.db.as_ref().expect("test service has a database");
        let guard = db.lock().expect("test database lock");
        let content_id = guard
            .get_torrent_by_id(source_id)
            .expect("read source row")
            .expect("wide source exists")
            .torrent_id;
        assert_ne!(
            content_id, source_id,
            "fixture must separate source and content ids"
        );
        assert!(
            guard
                .get_files_by_torrent_id(content_id)
                .expect("read files by content id")
                .is_empty(),
            "content id must not resolve to the wide source's files"
        );
        guard
            .get_file_by_path(source_id, "dir/f2.txt")
            .expect("read last wide file")
            .expect("last wide file exists")
            .id
    };

    assert_eq!(last_file_id(&mut svc, source_id), expected);
}

/// `PersistedTorrent::content_changed` must report what the source row
/// actually did: replacing the location's content differs from a re-persist
/// of identical bytes or the first landing at a new source.
#[test]
fn persisted_content_changed_distinguishes_overwrite_from_first_persist() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "identity.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write");
    svc.flush(ino).expect("flush");
    svc.release(fh).expect("release");
    wait_for_processing_empty(&svc);

    let first = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .persist_torrent(&minimal_torrent_named("bar"), "", "identity.torrent")
        .expect("overwrite");
    assert!(first.content_changed(), "different bytes must be a replace");

    let same = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .persist_torrent(&minimal_torrent_named("bar"), "", "identity.torrent")
        .expect("identical re-persist");
    assert!(
        !same.content_changed(),
        "identical bytes re-persisted at the same location must not cancel"
    );

    let fresh = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .persist_torrent(&minimal_torrent_bytes(), "", "fresh.torrent")
        .expect("first persist at a new source");
    assert!(
        !fresh.content_changed(),
        "a new source has nothing to cancel"
    );
}

/// `release` moves the buffer into the shared handle (no 10 MiB copy) and
/// a read-only close hands that same allocation back; `flush` validates the
/// shared bytes in place. This is the E5 evidence.
#[test]
fn release_moves_the_buffer_and_flush_shares_it() {
    let mut svc = service_with_db();
    let bytes = minimal_torrent_bytes();
    let (ino, fh) = create_torrent_file(&mut svc, "shared.torrent");
    svc.write_owned(ino, 0, &bytes).expect("write");
    let original_ptr = match svc.inode_mgr.inodes.get(&ino) {
        Some(InodeData::File { data, .. }) => data.as_ptr(),
        _ => panic!("created inode must be a file"),
    };

    svc.flush(ino).expect("flush validates in place");
    svc.release(fh).expect("release");
    wait_for_processing_empty(&svc);

    let parked = svc
        .buffered_torrents
        .get(&ino)
        .expect("release parks the buffer as a shared handle");
    assert_eq!(
        parked.as_ptr(),
        original_ptr,
        "release must move the allocation into the Arc, not copy it"
    );
    svc.flush(ino)
        .expect("flush must validate the shared buffer without moving it");
    assert_eq!(
        svc.buffered_torrents.get(&ino).map(|bytes| bytes.as_ptr()),
        Some(original_ptr),
        "flush must not replace the shared allocation"
    );
    match svc
        .read(ino, 0, bytes.len() as u32)
        .expect("read parked torrent")
    {
        ReadOutcome::Ready(data) => {
            assert_eq!(data, bytes, "the shared buffer must still serve reads")
        }
        _ => panic!("a metadata read must be ready, not deferred"),
    }

    // A read-only close reclaims the same allocation (zero-copy).
    let (_, _, reclaimed) = svc.take_buffered_file(ino).expect("close reclaims bytes");
    assert_eq!(reclaimed.as_ptr(), original_ptr);
    assert_eq!(reclaimed.as_slice(), bytes.as_slice());

    let db = svc.db.as_ref().expect("test service has a database");
    let row = db
        .lock()
        .unwrap()
        .get_torrent_by_source_path("")
        .expect("read row")
        .expect("release persisted the torrent");
    assert!(
        row.torrent_data.is_some_and(|data| !data.is_empty()),
        "the close must not look like a zero-byte overwrite"
    );
}

/// A metadata close with unchanged bytes must not cancel in-flight data
/// reads; a real content replace must fire the sink immediately with the
/// landed content id.
#[test]
fn unchanged_metadata_close_does_not_cancel_but_a_replace_does() {
    let mut svc = service_with_db();
    let sink = RecordingCancelSink::new();
    svc.read_cancel_sink
        .set(sink.clone() as Arc<dyn ReadCancelSink>)
        .ok()
        .expect("sink is unset in a fresh test service");

    // First landing: a new source has nothing to cancel.
    let (ino, fh) = create_torrent_file(&mut svc, "cancel.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write");
    svc.flush(ino).expect("flush");
    svc.release(fh).expect("first release");
    wait_for_processing_empty(&svc);
    assert!(
        sink.calls().is_empty(),
        "persisting a new source must not cancel reads"
    );

    // Read-only open + close of the persisted file: same bytes, same
    // content row — still nothing to cancel.
    let entry = svc
        .lookup(METADATA_INO, "cancel.torrent")
        .expect("lookup metadata child")
        .expect("persisted file is visible");
    let fh = svc.open(entry.ino).expect("read-only open").fh;
    svc.release(fh).expect("identical release");
    wait_for_processing_empty(&svc);
    assert!(
        sink.calls().is_empty(),
        "an unchanged byte-for-byte close must not cancel in-flight reads"
    );

    let (source_id, first_content_id) = {
        let db = svc.db.as_ref().expect("test service has a database");
        let guard = db.lock().unwrap();
        let row = guard
            .get_torrent_by_source_path("")
            .expect("read row")
            .expect("row exists");
        (row.id, row.torrent_id)
    };
    assert_eq!(
        svc.content_version(source_id),
        Some(ContentVersion::Current(first_content_id)),
        "the landed content id is the authoritative publish token"
    );

    // Overwrite with different bytes through the kernel's sequence:
    // open → truncate → write → flush → release.
    let different = minimal_torrent_named("bar");
    let fh = svc.open(entry.ino).expect("open for overwrite").fh;
    svc.setattr(entry.ino, Some(0)).expect("truncate");
    svc.write_owned(entry.ino, 0, &different)
        .expect("overwrite write");
    svc.flush(entry.ino).expect("flush");
    svc.release(fh).expect("overwrite release");
    let calls = wait_for_sink_calls(&sink, 1);
    let replaced_content_id = {
        let db = svc.db.as_ref().expect("test service has a database");
        let guard = db.lock().unwrap();
        guard
            .get_torrent_by_source_path("")
            .expect("read row")
            .expect("row exists")
            .torrent_id
    };
    assert_ne!(replaced_content_id, first_content_id);
    assert_eq!(
        calls,
        vec![(source_id, Some(replaced_content_id))],
        "a content replace must settle older reads immediately, once"
    );
    assert!(
        svc.cancelled_reads
            .lock()
            .unwrap()
            .contains(&(source_id, Some(replaced_content_id))),
        "the adapter drain must receive the landed content id"
    );
}

/// Identity resolution lives on the projection path: opening a file binds
/// the identity its lookup prepared to the inode, so neither a cold read
/// nor a read of an already-open file after the 256-source prepared cache
/// overflowed (or after the source's identities were invalidated) visits a
/// single file-table row. Only a fresh lookup may prepare the source once
/// (H3 / C-11.4 / F2).
#[test]
fn open_file_reads_never_load_the_file_table_after_cache_overflow() {
    const FILES: usize = 20_000;
    let mut svc = service_with_db();
    let source_id = insert_wide_torrent(&mut svc, FILES);
    let file_id = last_file_id(&mut svc, source_id);
    let preparations = |svc: &FsService| {
        svc.torrent_service
            .as_ref()
            .unwrap()
            .file_identity_query_count()
    };
    let rows_visited = |svc: &FsService| {
        svc.torrent_service
            .as_ref()
            .unwrap()
            .file_identity_rows_read()
    };
    let table_loads = |svc: &FsService| {
        svc.torrent_service
            .as_ref()
            .unwrap()
            .full_file_list_load_count()
    };
    assert_eq!(preparations(&svc), 0);
    assert_eq!(rows_visited(&svc), 0);
    assert_eq!(table_loads(&svc), 0);

    // Walk the real data tree to the last file. The lookup of its parent
    // prepares the source once (one ordered statement over every row) and
    // binds the identity to the file inode.
    let source_dir = svc
        .lookup(DATA_INO, "wide")
        .expect("lookup source-path dir")
        .expect("source-path dir exists");
    let root = svc
        .lookup(source_dir.ino, "wide.torrent")
        .expect("lookup torrent root")
        .expect("torrent root exists");
    let dir = svc
        .lookup(root.ino, "dir")
        .expect("lookup torrent dir")
        .expect("torrent dir exists");
    let file = svc
        .lookup(dir.ino, "f19999.txt")
        .expect("lookup torrent file")
        .expect("torrent file exists");
    assert_eq!(preparations(&svc), 1, "one bulk preparation on lookup");
    assert_eq!(
        rows_visited(&svc),
        FILES as u64,
        "preparation visits one row per file, once"
    );
    assert_eq!(table_loads(&svc), 0, "never a whole-table load");
    let identity = svc
        .read_identity(file.ino)
        .expect("lookup binds the read identity to the inode");
    assert_eq!(identity.file_index, (FILES - 1) as i32);
    assert_eq!(
        identity.info_hash.as_ref(),
        "0123456789abcdef0123456789abcdef01234567"
    );
    assert_eq!(identity.content_id, {
        let db = svc.db.as_ref().unwrap().lock().unwrap();
        db.get_torrent_by_id(source_id).unwrap().unwrap().torrent_id
    });

    let before_prep = preparations(&svc);
    let before_rows = rows_visited(&svc);
    // Cold read: the inode already carries the identity.
    let _ = svc.read(file.ino, 0, 1);
    assert_eq!(preparations(&svc), before_prep, "cold read: zero prep");
    assert_eq!(rows_visited(&svc), before_rows, "cold read: zero rows");

    // Fill the 256-source prepared cache so the wide source is cleared by
    // real overflow, exactly as a long-lived daemon would.
    for index in 0..256 {
        let info_hash = format!("{:040x}", index + 1);
        let source = insert_source_with_files(
            &mut svc,
            &format!("src{index}"),
            &format!("src{index}.torrent"),
            &info_hash,
            1,
        );
        svc.ensure_file_identities(source);
    }
    assert!(
        svc.torrent_service
            .as_ref()
            .unwrap()
            .prepared_file_identity(source_id, file_id)
            .is_none(),
        "the 256-source overflow must have cleared the wide source"
    );

    // The file is still open: its inode-bound identity keeps the read off
    // the file table even though every prepared entry is gone.
    let overflow_prep = preparations(&svc);
    let overflow_rows = rows_visited(&svc);
    let _ = svc.read(file.ino, 0, 1);
    assert_eq!(
        preparations(&svc),
        overflow_prep,
        "post-overflow read: zero preparations"
    );
    assert_eq!(
        rows_visited(&svc),
        overflow_rows,
        "post-overflow read: zero rows"
    );

    // The same holds when only this source is invalidated (the old
    // per-file cache eviction path) and every other cache is dropped.
    svc.torrent_service
        .as_ref()
        .unwrap()
        .invalidate_file_identities(source_id);
    svc.torrent_data_cache.lock().unwrap().clear();
    svc.torrent_info_cache.lock().unwrap().clear();
    let _ = svc.read(file.ino, 0, 1);
    assert_eq!(preparations(&svc), overflow_prep);
    assert_eq!(rows_visited(&svc), overflow_rows);
    assert_eq!(table_loads(&svc), 0, "read path never loads the file table");

    // A fresh lookup after the overflow re-prepares the source once on the
    // projection path; the following read is still free.
    let _ = svc.lookup(dir.ino, "f19999.txt").expect("relookup file");
    assert_eq!(
        preparations(&svc),
        overflow_prep + 1,
        "lookup: one bulk preparation after overflow"
    );
    assert_eq!(
        rows_visited(&svc),
        overflow_rows + FILES as u64,
        "lookup: the only enumeration is one preparation"
    );
    let _ = svc.read(file.ino, 0, 1);
    assert_eq!(preparations(&svc), overflow_prep + 1);
    assert_eq!(rows_visited(&svc), overflow_rows + FILES as u64);
    assert_eq!(table_loads(&svc), 0);
}

/// Counting reply for the real pending-table interleaving test.
struct CountReply {
    resolves: Arc<std::sync::atomic::AtomicUsize>,
    errno: Arc<std::sync::atomic::AtomicI32>,
    got_data: Arc<std::sync::atomic::AtomicBool>,
}

impl CountReply {
    fn new() -> (
        Self,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicI32>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let resolves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let errno = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let got_data = Arc::new(std::sync::atomic::AtomicBool::new(false));
        (
            Self {
                resolves: resolves.clone(),
                errno: errno.clone(),
                got_data: got_data.clone(),
            },
            resolves,
            errno,
            got_data,
        )
    }
}

impl super::super::PendingReply for CountReply {
    fn resolve_data(self, _data: &[u8]) {
        self.got_data
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.resolves
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn resolve_error(self, errno: libc::c_int) {
        self.errno
            .store(errno, std::sync::atomic::Ordering::Relaxed);
        self.resolves
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The real lookup→read interleaving the review asks for: content B has
/// already landed in the database (lookup and read both see it) while the
/// persist thread has not yet published the cancellation. The identity
/// B's read registers comes from the same statement as its bytes, so it
/// must survive the sweep; A's older read must settle with `EIO` exactly
/// once.
#[test]
#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]
fn read_of_db_landed_content_survives_publish_and_old_read_settles_once() {
    use std::sync::atomic::Ordering;

    let (mut svc, _cache_dir) = service_with_download();
    let table = Arc::new(super::super::PendingTable::<CountReply>::new());
    svc.read_cancel_sink
        .set(table.clone() as Arc<dyn ReadCancelSink>)
        .ok()
        .expect("sink is unset in a fresh test service");

    // Land content A through the kernel's real write→release path.
    let (ino, fh) = create_torrent_file(&mut svc, "identity.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write A");
    svc.flush(ino).expect("flush A");
    svc.release(fh).expect("release A");
    wait_for_processing_empty(&svc);

    let root = svc
        .lookup(DATA_INO, "identity.torrent")
        .expect("lookup root")
        .expect("root exists");
    let a_file = svc
        .lookup(root.ino, "foo")
        .expect("lookup A file")
        .expect("A file exists");
    let (source_id, content_a) = {
        let db = svc.db.as_ref().unwrap().lock().unwrap();
        let row = db
            .get_torrent_by_source_path("")
            .expect("read row")
            .expect("row exists");
        (row.id, row.torrent_id)
    };
    let (a_hash, a_index, a_content) = pending_identity(&mut svc, a_file.ino);
    assert_eq!(a_content, content_a);

    // Register A while its content is still the published one.
    let (a_reply, a_resolves, a_errno, a_data) = CountReply::new();
    let _ = expect_leader(super::super::register_content_validated(
        &table,
        a_reply,
        source_id,
        a_content,
        pending_deadline(),
        range_key(&a_hash, a_index),
        || svc.content_version(source_id),
    ));
    assert_eq!(a_resolves.load(Ordering::Relaxed), 0);

    // Content B lands in the database and its identities are prepared,
    // but the persist thread has not run its cancellation sweep yet.
    let b_bytes = minimal_torrent_named("bar");
    let persisted = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .persist_torrent(&b_bytes, "", "identity.torrent")
        .expect("persist B");
    assert!(persisted.content_changed(), "B replaces A");
    assert_eq!(persisted.source_id(), source_id);
    let content_b = persisted.content_id();
    assert_ne!(content_b, content_a);
    assert_eq!(
        svc.content_version(source_id),
        Some(ContentVersion::Current(content_b)),
        "the landed pointer is published before identities become visible"
    );
    assert_eq!(
        a_resolves.load(Ordering::Relaxed),
        0,
        "no sweep has run yet: A's waiter is still parked"
    );

    // DB-first lookup and read of B: both see the landed content.
    let root_b = svc
        .lookup(DATA_INO, "identity.torrent")
        .expect("relookup root")
        .expect("root exists");
    let b_file = svc
        .lookup(root_b.ino, "bar")
        .expect("lookup B file")
        .expect("B file exists");
    let (b_hash, b_index, b_content) = pending_identity(&mut svc, b_file.ino);
    assert_eq!(b_content, content_b);

    let (b_reply, b_resolves, b_errno, b_data) = CountReply::new();
    let b_ticket = expect_leader(super::super::register_content_validated(
        &table,
        b_reply,
        source_id,
        b_content,
        pending_deadline(),
        range_key(&b_hash, b_index),
        || svc.content_version(source_id),
    ));
    assert_eq!(
        b_resolves.load(Ordering::Relaxed),
        0,
        "B's read must not be cancelled by its own publish"
    );

    // The persist thread now publishes the new content and settles only
    // the old content's waiters.
    assert_eq!(
        svc.record_content_published(source_id, content_b),
        1,
        "exactly A's waiter is settled"
    );
    assert_eq!(a_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(a_errno.load(Ordering::Relaxed), libc::EIO);
    assert!(!a_data.load(Ordering::Relaxed));
    assert_eq!(
        b_resolves.load(Ordering::Relaxed),
        0,
        "the landed content's read survives"
    );

    // A repeated publish settles nothing: no double settlement.
    assert_eq!(svc.record_content_published(source_id, content_b), 0);
    assert_eq!(a_resolves.load(Ordering::Relaxed), 1);

    assert_eq!(table.resolve(b_ticket, b"landed-content"), 1);
    assert_eq!(b_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(b_errno.load(Ordering::Relaxed), 0);
    assert!(b_data.load(Ordering::Relaxed));
}

/// Land `bytes` at a source path through the real persist path and return
/// `(source row id, content id, first file id)`.
fn persist_at(
    svc: &mut FsService,
    bytes: &[u8],
    source_path: &str,
    filename: &str,
) -> (i64, i64, i64) {
    let persisted = svc
        .torrent_service
        .as_ref()
        .expect("test service has a torrent service")
        .persist_torrent(bytes, source_path, filename)
        .expect("persist torrent");
    let source_id = persisted.source_id();
    let content_id = persisted.content_id();
    let file_id = svc
        .db
        .as_ref()
        .expect("test service has a db")
        .lock()
        .expect("db lock")
        .get_files_by_torrent_id(source_id)
        .expect("read files")[0]
        .id;
    (source_id, content_id, file_id)
}

fn info_hash_of(bytes: &[u8]) -> String {
    hex::encode(
        TorrentInfo::from_bytes(bytes.to_vec())
            .expect("parse torrent")
            .info_hash()
            .expect("info hash"),
    )
}

/// The window the review reproduced: content B is already in the database
/// and the source row points at it, but the projection eviction has not
/// run, so the inode still carries content A's identity. A second source
/// keeps A referenced, so the DB can still legitimately resolve A and the
/// test isolates the source-row/content mismatch.
fn stale_identity_fixture() -> (
    FsService,
    tempfile::TempDir,
    i64,
    i64,
    Arc<FileIdentity>,
    String,
) {
    let (mut svc, cache_dir) = service_with_download();
    let bytes_a = minimal_torrent_bytes();
    let bytes_b = minimal_torrent_named("bar");
    let (source_a, content_a, file_a) = persist_at(&mut svc, &bytes_a, "a", "a.torrent");
    let _shared = persist_at(&mut svc, &bytes_a, "shared", "shared.torrent");
    let (repointed, content_b, _) = persist_at(&mut svc, &bytes_b, "a", "a.torrent");

    assert_eq!(repointed, source_a, "the same source row is repointed");
    assert_ne!(content_a, content_b);
    let a_hash = info_hash_of(&bytes_a);
    let row_hash = {
        let db = svc.db.as_ref().expect("test service has a db");
        let guard = db.lock().expect("db lock");
        guard
            .get_torrent_by_id(source_a)
            .expect("read row")
            .expect("row exists")
            .info_hash
    };
    assert_eq!(
        row_hash,
        info_hash_of(&bytes_b),
        "the source row already serves B while the inode is still A"
    );
    (
        svc,
        cache_dir,
        source_a,
        file_a,
        identity_for(&a_hash, 0, content_a),
        a_hash,
    )
}

#[test]
#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]
fn stale_inode_pending_read_keeps_its_own_content() {
    let (mut svc, _cache_dir, source_a, file_a, identity, a_hash) = stale_identity_fixture();

    let (info, info_hash, file_index, file_id) = match svc
        .read_data(source_a, file_a, identity, 0, 16)
        .expect("uncached read defers")
    {
        ReadOutcome::Pending {
            info,
            info_hash,
            file_index,
            file_id,
            ..
        } => (info, info_hash, file_index, file_id),
        ReadOutcome::Ready(data) => {
            panic!("uncached read must defer, got {} bytes", data.len())
        }
    };
    assert_eq!(
        hex::encode(info.info_hash().expect("pending info hash")),
        a_hash,
        "the deferred read must carry A's piece map, not the row's replacement"
    );
    assert_eq!(info_hash, a_hash);
    assert_eq!(file_index, 0);
    assert_eq!(
        file_id, file_a,
        "the deferred settlement must backfill L1 under the read's content-scoped file id"
    );
    assert!(
        svc.torrent_data_cache.lock().unwrap().is_empty(),
        "read_data settles nothing itself; only the deferred settlement may backfill L1 (C-4.1.8)"
    );
    let cache = svc.torrent_info_cache.lock().unwrap();
    let cached = cache
        .get(&a_hash)
        .expect("A's parsed metadata is cached under A's key");
    assert_eq!(
        hex::encode(cached.info_hash().expect("cached info hash")),
        a_hash,
        "the L3 entry keyed by A must describe A"
    );
}

#[test]
#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]
fn stale_inode_ready_arm_resolves_metadata_by_content() {
    let (mut svc, _cache_dir, source_a, file_a, identity, a_hash) = stale_identity_fixture();

    // `offset == file_size` makes the on-disk pre-check short-circuit to
    // true for an empty range, so the Ready arm runs; the engine then
    // returns an empty range, which defers with the metadata it was given.
    let (info, info_hash) = match svc
        .read_data(source_a, file_a, identity, 16, 1)
        .expect("ready-arm read")
    {
        ReadOutcome::Pending {
            info, info_hash, ..
        } => (info, info_hash),
        ReadOutcome::Ready(data) => {
            panic!("an empty range must defer, got {} bytes", data.len())
        }
    };
    assert_eq!(
        hex::encode(info.info_hash().expect("pending info hash")),
        a_hash,
        "the Ready arm must give the engine A's metadata, not B's"
    );
    assert_eq!(info_hash, a_hash);
    assert_eq!(
        svc.metrics.snapshot().l2_hits,
        1,
        "the on-disk fast path must have run"
    );
    assert!(
        svc.torrent_data_cache.lock().unwrap().is_empty(),
        "an empty range must not populate L1 (C-4.1.8)"
    );
    let cache = svc.torrent_info_cache.lock().unwrap();
    let cached = cache
        .get(&a_hash)
        .expect("A's parsed metadata is cached under A's key");
    assert_eq!(
        hex::encode(cached.info_hash().expect("cached info hash")),
        a_hash
    );
}

#[test]
#[ignore = "creates a real libtorrent session; excluded from unit-coverage sampling"]
fn stale_inode_read_fails_when_its_content_is_gone() {
    let (mut svc, _cache_dir) = service_with_download();
    let bytes_a = minimal_torrent_bytes();
    let bytes_b = minimal_torrent_named("bar");
    let (source_a, content_a, file_a) = persist_at(&mut svc, &bytes_a, "a", "a.torrent");
    let a_hash = info_hash_of(&bytes_a);
    let (_, content_b, _) = persist_at(&mut svc, &bytes_b, "a", "a.torrent");
    assert_ne!(content_a, content_b);
    assert!(
        svc.db
            .as_ref()
            .expect("test service has a db")
            .lock()
            .expect("db lock")
            .get_torrents_by_infohash(&a_hash)
            .expect("look up content")
            .is_empty(),
        "the replaced content row is gone, so only B is reachable"
    );

    let err = match svc.read_data(source_a, file_a, identity_for(&a_hash, 0, content_a), 0, 16)
    {
        Err(e) => e,
        Ok(ReadOutcome::Ready(data)) => {
            panic!("superseded content served {} bytes", data.len())
        }
        Ok(ReadOutcome::Pending { .. }) => {
            panic!("superseded content produced a deferred transfer")
        }
    };
    assert!(
        matches!(err, FsError::Io(_)),
        "superseded content must settle as EIO, got {err:?}"
    );
    assert!(
        !svc.torrent_info_cache.lock().unwrap().contains_key(&a_hash),
        "a failed content lookup must not cache B under A's key"
    );
    assert!(
        svc.torrent_data_cache.lock().unwrap().is_empty(),
        "an error settlement must not populate L1 (C-4.1.8)"
    );
}

fn pending_identity(svc: &mut FsService, ino: u64) -> (String, i32, i64) {
    let content_id = svc
        .read_identity(ino)
        .expect("the inode is bound to a read identity")
        .content_id;
    match svc.read(ino, 0, 16).expect("read yields a pending outcome") {
        ReadOutcome::Pending {
            info_hash,
            file_index,
            ..
        } => (info_hash, file_index, content_id),
        ReadOutcome::Ready(_) => panic!("an uncached range must not be ready"),
    }
}

fn range_key(info_hash: &str, file_index: i32) -> super::super::RangeKey {
    super::super::RangeKey {
        info_hash: info_hash.to_string(),
        file_index,
        offset: 0,
        size: 16,
    }
}

fn pending_deadline() -> std::time::Instant {
    std::time::Instant::now() + std::time::Duration::from_secs(60)
}

fn expect_leader(outcome: super::super::ContentRegistration) -> u64 {
    match outcome {
        super::super::ContentRegistration::Live(super::super::InsertOutcome::Leader(id)) => id,
        super::super::ContentRegistration::Live(super::super::InsertOutcome::Joined) => {
            panic!("distinct ranges must not coalesce")
        }
        super::super::ContentRegistration::Stale { .. } => {
            panic!("the read's own content must be live")
        }
    }
}

/// Wait (bounded) for the detached `add_torrent` thread(s) spawned by
/// `release` to clear `processing_torrents` — i.e. the DB insert landed —
/// so a subsequent assertion on DB state observes the settled row.
fn wait_for_processing_empty(svc: &FsService) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if svc.processing_torrents.lock().unwrap().is_empty() {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("processing_torrents not cleaned up after 10s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Wait (bounded) for the persist thread to have issued `expected` entry
/// invalidations. It notifies after clearing the pending key, so an empty
/// `processing_torrents` does not mean the notifications already landed.
fn wait_for_invalidations(
    recorder: &RecordingInvalidator,
    expected: usize,
) -> Vec<(u64, String)> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let calls = recorder.calls();
        if calls.len() >= expected || std::time::Instant::now() > deadline {
            return calls;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Closing an empty `.torrent` file hits the fast path.
/// `release` discards the inode and returns `NotFound` (ENOENT) — a
/// zero-byte file is treated as if it never existed — without touching
/// `processing_torrents` or the DB.
#[test]
fn release_empty_torrent_is_fast_path() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "empty.torrent");

    // release must return immediately — no DB insert, no background spawn.
    let err = svc
        .release(fh)
        .expect_err("empty torrent release should ENOENT");
    assert_eq!(err, FsError::NotFound);

    // Inode is removed.
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
    // processing_torrents is untouched (empty).
    assert!(svc.processing_torrents.lock().unwrap().is_empty());
}

/// Closing a `.torrent` with invalid (non-parseable) data must
/// also hit the fast path — no DB insert, no background spawn.
#[test]
fn release_invalid_torrent_is_fast_path() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "bad.torrent");
    // Write garbage that is non-empty but not a valid torrent.
    svc.write_owned(ino, 0, b"not a torrent").expect("write ok");

    svc.release(fh).expect("release ok");

    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
    assert!(svc.processing_torrents.lock().unwrap().is_empty());
}

/// C-2.4.4: every rejection in `release` must also drop the kernel's cached
/// `metadata/` dentry for the rejected name. That dentry was cached as
/// positive when CREATE answered and points at the inode the rejection just
/// deleted, so without this invalidation an immediate non-`O_EXCL`
/// same-name retry resolves the dead inode and fails with ENOENT before the
/// daemon ever sees the retry's content.
#[test]
fn release_rejection_invalidates_the_metadata_entry() {
    let mut svc = service_with_db();
    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();

    let (_, fh) = create_torrent_file(&mut svc, "empty.torrent");
    let err = svc.release(fh).expect_err("empty release should ENOENT");
    assert_eq!(err, FsError::NotFound);
    assert_eq!(
        wait_for_invalidations(&recorder, 2),
        vec![
            (DATA_INO, "empty.torrent".to_string()),
            (METADATA_INO, "empty.torrent".to_string()),
        ],
        "the empty-content rejection must drop the data/ and metadata dentries"
    );
    assert_ne!(
        recorder.thread_of(METADATA_INO, "empty.torrent"),
        Some(std::thread::current().id()),
        "the metadata invalidation must run off the dispatch thread"
    );

    let (ino, fh) = create_torrent_file(&mut svc, "bad.torrent");
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh).expect("release invalid");
    assert_eq!(
        wait_for_invalidations(&recorder, 4),
        vec![
            (DATA_INO, "empty.torrent".to_string()),
            (METADATA_INO, "empty.torrent".to_string()),
            (DATA_INO, "bad.torrent".to_string()),
            (METADATA_INO, "bad.torrent".to_string()),
        ],
        "the non-bencode rejection must drop the data/ and metadata dentries"
    );

    // The oversized buffer is unreachable through `write`/`setattr` (both
    // cap at `MAX_TORRENT_SIZE`), so seed the inode directly.
    let (ino, fh) = create_torrent_file(&mut svc, "huge.torrent");
    match svc.inode_mgr.inodes.get_mut(&ino) {
        Some(InodeData::File { data, .. }) => data.resize(MAX_TORRENT_SIZE + 1, 0),
        other => panic!("expected a file inode, got {other:?}"),
    }
    svc.release(fh).expect("release oversized");
    assert_eq!(
        wait_for_invalidations(&recorder, 6),
        vec![
            (DATA_INO, "empty.torrent".to_string()),
            (METADATA_INO, "empty.torrent".to_string()),
            (DATA_INO, "bad.torrent".to_string()),
            (METADATA_INO, "bad.torrent".to_string()),
            (DATA_INO, "huge.torrent".to_string()),
            (METADATA_INO, "huge.torrent".to_string()),
        ],
        "the oversized rejection must drop the data/ and metadata dentries"
    );
}

/// C-2.4.4: the first same-name retry may reach the daemon before the
/// rejection's entry invalidation (the kernel's `RELEASE` is a background
/// request), so the daemon must not answer that open with `ENOENT` on the
/// inode it just deleted. With no invalidator wired at all — the
/// notification never arrives — the truncating open rebuilds the rejected
/// inode and the verdict stays with the retry's content.
#[test]
fn rejected_retry_is_judged_by_content_without_the_notification() {
    let mut svc = service_with_db();
    let name = "retry.torrent";

    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh).expect("invalid release");
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));

    // The rejected name stays absent to every namespace operation.
    assert!(svc.lookup(METADATA_INO, name).expect("lookup").is_none());
    assert_eq!(svc.getattr(ino).unwrap_err(), FsError::NotFound);
    // A plain open is not a rewrite and keeps failing on the dead inode.
    assert_eq!(
        svc.open_file(ino, OpenMode::Plain).unwrap_err(),
        FsError::NotFound
    );

    // The truncating retry rebuilds the inode and is judged by content,
    // but the rebuild alone publishes nothing: the name stays absent until
    // a close finds valid content.
    let fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("the truncating retry must reach the content check")
        .fh;
    assert!(
        svc.lookup(METADATA_INO, name).expect("lookup").is_none(),
        "rebuilding the inode must not bring the rejected name back"
    );
    svc.setattr(ino, Some(0)).expect("O_TRUNC");
    svc.write_owned(ino, 0, b"still not a torrent")
        .expect("write bad");
    assert!(
        matches!(svc.flush(ino).unwrap_err(), FsError::CorruptTorrent(_)),
        "the invalid retry must be rejected at close"
    );
    svc.release(fh).expect("invalid retry release");

    // The next retry with valid content is accepted and persists.
    let fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("valid retry open")
        .fh;
    svc.setattr(ino, Some(0)).expect("O_TRUNC");
    let bytes = minimal_torrent_named("retried");
    svc.write_owned(ino, 0, &bytes).expect("write valid");
    svc.flush(ino).expect("valid content");
    svc.release(fh).expect("valid release");
    wait_for_processing_empty(&svc);

    let row = svc
        .db
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .get_torrent_by_filename_and_source_path(name, "")
        .expect("db query")
        .expect("the accepted retry must persist a row");
    assert_eq!(row.torrent_data.as_deref(), Some(bytes.as_slice()));
    assert!(
        svc.lookup(DATA_INO, name).expect("lookup").is_some(),
        "the accepted retry must project"
    );
}

/// C-2.4.4: the kernel runs `RELEASE` in the background, so a same-name
/// rewrite can open the rejected inode first and write part of its content
/// before the old close lands. That late close must neither delete the
/// inode nor judge a half-written payload, and the retry's own close must
/// persist exactly the bytes the retry wrote — not only the part that
/// happened to arrive after the late close.
#[test]
fn late_rejection_keeps_the_rewrite_bytes_it_cannot_judge() {
    let mut svc = service_with_db();
    let name = "reordered.torrent";

    let (ino, old_fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");

    // The rewrite opens the still-alive inode before the old close runs
    // and writes the first half of its not-yet-parseable content.
    let retry_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("rewrite open")
        .fh;
    let bytes = minimal_torrent_named("reordered");
    let split = bytes.len() / 2;
    svc.write_owned(ino, 0, &bytes[..split])
        .expect("rewrite first half");

    // The old `RELEASE` arrives now. C-2.4.4 / M-1: a replaced handle only
    // releases itself — it does not validate, deliver or clear the retry's
    // bytes, and it leaves the name where the retry put it.
    svc.release(old_fh).expect("late rejection release");
    assert!(
        svc.inode_mgr.open_handle_count(ino) > 0,
        "the retry's handle must survive the late rejection"
    );
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        Some(retry_fh),
        "the retry keeps the round"
    );
    assert_eq!(
        svc.lookup(METADATA_INO, name)
            .expect("lookup")
            .map(|e| e.ino),
        Some(ino),
        "the name still resolves to the retrying inode"
    );
    match svc.inode_mgr.inodes.get(&ino) {
        Some(InodeData::File { data, .. }) => assert_eq!(
            data.len(),
            split,
            "the late close must leave the retry's bytes in place"
        ),
        other => panic!("expected the retry's file inode, got {other:?}"),
    }
    assert_delivery(&mut svc, name, None);

    // The second half completes the payload, but the retry has not closed:
    // nothing may be delivered yet.
    svc.write(ino, retry_fh, split as i64, &bytes[split..])
        .expect("rewrite second half");
    svc.flush_owned(ino, retry_fh).expect("valid retry content");
    assert!(
        svc.lookup(DATA_INO, name).expect("lookup").is_none(),
        "the complete payload must not project before the retry closes"
    );
    assert_delivery(&mut svc, name, None);

    // The retry's own close delivers the whole torrent.
    svc.release(retry_fh).expect("valid retry release");
    wait_for_processing_empty(&svc);

    let row = svc
        .db
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .get_torrent_by_filename_and_source_path(name, "")
        .expect("db query")
        .expect("the retry accepted after the late rejection must persist");
    assert_eq!(row.torrent_data.as_deref(), Some(bytes.as_slice()));
    assert!(
        svc.lookup(DATA_INO, name).expect("lookup").is_some(),
        "the accepted retry must project"
    );
}

/// C-2.4.4: the retry can finish its whole payload before the old close
/// lands. That close still carries bytes another handle wrote, so it must
/// deliver nothing: no row, no projection until the retry's own close,
/// which then delivers exactly those bytes.
#[test]
fn late_close_does_not_deliver_a_complete_rewrite() {
    let mut svc = service_with_db();
    let name = "complete-rewrite.torrent";

    let (ino, old_fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");

    let retry_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("rewrite open")
        .fh;
    let bytes = minimal_torrent_named("complete");
    svc.write_owned(ino, 0, &bytes)
        .expect("rewrite writes the payload");
    svc.flush(ino).expect("valid retry content");

    svc.release(old_fh).expect("late rejection release");
    wait_for_processing_empty(&svc);
    assert_delivery(&mut svc, name, None);
    assert!(
        svc.lookup(DATA_INO, name).expect("lookup").is_none(),
        "the late close must not deliver the rewrite it did not write"
    );

    svc.release(retry_fh).expect("retry close");
    wait_for_processing_empty(&svc);
    assert_delivery(&mut svc, name, Some(&bytes));
}

/// Whether the daemon has delivered `name`: the row's bytes, or `None` when
/// no row exists. The projection must follow the row exactly, so a
/// pending-but-undelivered write has neither.
fn delivered_bytes(svc: &mut FsService, name: &str) -> Option<Vec<u8>> {
    assert_eq!(
        svc.lookup(DATA_INO, name).expect("lookup").is_some(),
        svc.db
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .get_torrent_by_filename_and_source_path(name, "")
            .expect("db query")
            .is_some(),
        "the data/ projection must follow the delivered row"
    );
    svc.db
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .get_torrent_by_filename_and_source_path(name, "")
        .expect("db query")
        .map(|row| row.torrent_data.unwrap_or_default())
}

fn assert_delivery(svc: &mut FsService, name: &str, expected: Option<&[u8]>) {
    match (delivered_bytes(svc, name), expected) {
        (None, None) => {}
        (Some(actual), Some(expected)) => assert_eq!(
            actual.as_slice(),
            expected,
            "the delivered row must carry this content"
        ),
        (actual, expected) => panic!(
            "delivery mismatch for {name}: got {:?}, expected {:?}",
            actual.map(|bytes| bytes.len()),
            expected.map(|bytes| bytes.len())
        ),
    }
}

/// C-2.5.3 / M-1: the writer's own close starts the delivery even while a
/// read-only handle still holds the inode. The reader's close changes
/// nothing — not the name, the bytes, the projection or the registration.
#[test]
fn writer_close_with_a_reader_open_still_delivers() {
    let mut svc = service_with_db();
    let name = "writer-and-reader.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("alpha");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.flush_owned(ino, fh).expect("valid content");
    let reader = svc.open_file(ino, OpenMode::Plain).expect("read handle").fh;

    svc.release(fh).expect("writer close");
    wait_for_processing_empty(&svc);
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "the writer's close must register the delivery once"
    );
    assert_single_entry(&mut svc, name, ino);
    assert_delivery(&mut svc, name, Some(&bytes));
    match svc
        .read(ino, 0, bytes.len() as u32)
        .expect("read through the reader's handle")
    {
        ReadOutcome::Ready(read) => assert_eq!(read, bytes),
        _ => panic!("a metadata read must be ready"),
    }

    svc.release(reader).expect("reader close");
    wait_for_processing_empty(&svc);
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "a reader's close must not register again"
    );
    assert_single_entry(&mut svc, name, ino);
    assert_delivery(&mut svc, name, Some(&bytes));
}

/// M-1 / C-2.4.2 / TC-ingest-06 「不取得归属的操作」: a read-only open, a
/// zero-length write and an `EFBIG` write leave the round with its writer.
#[test]
fn zero_length_and_failed_writes_do_not_take_the_round() {
    let mut svc = service_with_db();
    let name = "not-acquired.torrent";
    let (ino, writer) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("alpha");
    svc.write_owned(ino, 0, &bytes).expect("write");

    let reader = svc.open_file(ino, OpenMode::Plain).expect("read handle").fh;
    assert_eq!(
        svc.write(ino, reader, 0, b"").expect("zero-length write"),
        0
    );
    assert!(matches!(
        svc.write(ino, reader, MAX_TORRENT_SIZE as i64, b"x")
            .unwrap_err(),
        FsError::FileTooLarge(_)
    ));
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        Some(writer),
        "none of these operations may take the round"
    );

    svc.flush_owned(ino, writer).expect("valid content");
    svc.release(writer).expect("writer close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&bytes));

    svc.release(reader).expect("reader close");
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_single_entry(&mut svc, name, ino);
    assert_delivery(&mut svc, name, Some(&bytes));
}

/// M-1 / C-2.4.2: only the owning handle's `FLUSH` validates the buffer and
/// records the rejection; a replaced handle has nothing to report.
#[test]
fn non_owner_flush_does_not_validate() {
    let mut svc = service_with_db();
    let name = "flush-owner.torrent";
    let (ino, replaced) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    let retry = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("retry open")
        .fh;
    svc.write(ino, retry, 0, b"still not a torrent")
        .expect("retry write");

    assert!(
        svc.flush_owned(ino, replaced).is_ok(),
        "a replaced handle must not report the retry's buffer"
    );
    assert!(matches!(
        svc.flush_owned(ino, retry).unwrap_err(),
        FsError::CorruptTorrent(_)
    ));

    svc.release(replaced).expect("late close");
    assert_delivery(&mut svc, name, None);
    svc.release(retry).expect("retry close");
    assert_delivery(&mut svc, name, None);
}

/// One name resolves to one inode: `readdir` lists it once and `lookup`
/// answers with the surviving inode.
fn assert_single_entry(svc: &mut FsService, name: &str, expected_ino: u64) {
    let listed = svc.readdir(METADATA_INO, 0).expect("readdir");
    assert_eq!(
        listed.iter().filter(|entry| entry.name == name).count(),
        1,
        "one name must resolve to one directory entry"
    );
    let entry = svc
        .lookup(METADATA_INO, name)
        .expect("lookup")
        .expect("the name must resolve");
    assert_eq!(
        entry.ino, expected_ino,
        "the surviving inode must own the name"
    );
}

/// The file table a fixture declares: `(path below the torrent root, size)`
/// sorted, so a projection can be compared entry by entry.
fn fixture_file_table(bytes: &[u8]) -> Vec<(String, u64)> {
    let info = TorrentInfo::from_bytes(bytes.to_vec()).expect("parse the fixture torrent");
    let mut files: Vec<(String, u64)> = info
        .files()
        .expect("the fixture must declare a file table")
        .into_iter()
        .map(|file| (file.path, file.size))
        .collect();
    files.sort();
    files
}

/// The file table the `data/` projection of `name` serves right now,
/// relative to the torrent root and sorted. The traversal uses the same
/// `lookup`/`readdir` the adapter does, so it covers the temporary
/// projection of a delivery that has not landed yet as well.
fn projection_file_table(svc: &mut FsService, name: &str) -> Vec<(String, u64)> {
    let root = svc
        .lookup(DATA_INO, name)
        .expect("projection lookup")
        .unwrap_or_else(|| panic!("{name} must project"))
        .ino;
    let mut table = Vec::new();
    collect_projection_files(svc, root, "", &mut table);
    table.sort();
    table
}

fn collect_projection_files(
    svc: &mut FsService,
    dir: u64,
    prefix: &str,
    table: &mut Vec<(String, u64)>,
) {
    for entry in svc.readdir(dir, 0).expect("projection readdir") {
        // "." / ".." and the virtual `.stats` file are not the seed's
        // declared file table.
        if entry.name == "." || entry.name == ".." || entry.name == ".stats" {
            continue;
        }
        let path = if prefix.is_empty() {
            entry.name.clone()
        } else {
            format!("{prefix}/{}", entry.name)
        };
        match entry.kind {
            FileKind::Directory => collect_projection_files(svc, entry.ino, &path, table),
            FileKind::RegularFile => {
                let size = svc.getattr(entry.ino).expect("projection attr").size;
                table.push((path, size));
            }
        }
    }
}

/// A service whose reads and writes use two connections on one on-disk
/// database. A test can hold the writer's connection to keep a delivery
/// from landing while the reads still answer from the other one.
fn service_with_split_db(dir: &tempfile::TempDir) -> (FsService, Arc<Mutex<Database>>) {
    let path = dir.path().join("metadata.db");
    let db_read = Arc::new(Mutex::new(Database::open(&path).expect("open read db")));
    let db_write = Arc::new(Mutex::new(Database::open(&path).expect("open write db")));
    let torrent_service = TorrentService::new(db_write.clone(), None);
    let mut svc = service_with_db();
    svc.content_versions = torrent_service.content_versions();
    svc.db = Some(db_read);
    svc.torrent_service = Some(torrent_service);
    (svc, db_write)
}

/// M-1 / TC-ingest-06 「非截断覆写与归属转移」: the handle that wrote the last
/// bytes of the overwrite owns the round. The earlier writer's close still
/// shows the delivered V1; only the owner's close registers V2.
#[test]
fn non_truncating_overwrite_delivers_from_the_writing_handle() {
    let mut svc = service_with_db();
    let name = "overwrite.torrent";
    let v1 = minimal_torrent_named("alpha");
    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, &v1).expect("v1 write");
    svc.release(fh).expect("v1 close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);

    let v2 = minimal_torrent_named("bravo");
    let first = svc.open(ino).expect("first writer").fh;
    let second = svc.open(ino).expect("second writer").fh;
    let tail = v2.len() / 2;
    svc.write(ino, first, 0, &v2[..tail]).expect("first half");
    assert_eq!(svc.inode_mgr.write_round_owner(ino), Some(first));
    svc.write(ino, second, tail as i64, &v2[tail..])
        .expect("second half");
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        Some(second),
        "the handle that wrote last owns the round"
    );

    svc.flush_owned(ino, second).expect("v2 content");
    svc.release(first).expect("first close");
    wait_for_processing_empty(&svc);
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "a replaced writer must not register"
    );
    assert_delivery(&mut svc, name, Some(&v1));

    svc.release(second).expect("owner close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 2);
    assert_delivery(&mut svc, name, Some(&v2));
}

/// M-1 / TC-ingest-06 「删除与轮次替换」: a truncating reopen starts a fresh
/// round on the same inode. The older writer's close neither delivers nor
/// clears it; the newest handle's close registers its own buffer.
#[test]
fn truncating_reopen_replaces_the_write_round() {
    let mut svc = service_with_db();
    let name = "replaced-round.torrent";
    let v1 = minimal_torrent_named("alpha");
    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, &v1).expect("v1 write");
    svc.release(fh).expect("v1 close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);

    let older = svc.open(ino).expect("older writer").fh;
    svc.write(ino, older, 0, b"x").expect("older write");
    assert_eq!(svc.inode_mgr.write_round_owner(ino), Some(older));

    let v3 = minimal_torrent_named("bravo");
    let third = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("truncating reopen")
        .fh;
    svc.write(ino, third, 0, &v3).expect("v3 write");
    assert_eq!(svc.inode_mgr.write_round_owner(ino), Some(third));

    svc.release(older).expect("older close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&v1));

    svc.flush_owned(ino, third).expect("v3 content");
    svc.release(third).expect("third close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 2);
    assert_delivery(&mut svc, name, Some(&v3));
}

/// C-2.5.2 / M-1: `unlink` ends the active round. The still-open writer's
/// close neither revives the name nor registers a delivery.
#[test]
fn unlink_ends_the_active_write_round() {
    let mut svc = service_with_db();
    let name = "unlinked-round.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("alpha");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.unlink(METADATA_INO, name).expect("unlink");
    assert!(svc.inode_mgr.write_round_owner(ino).is_none());

    svc.release(fh).expect("close after unlink");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert!(svc.lookup(METADATA_INO, name).expect("lookup").is_none());
    assert_delivery(&mut svc, name, None);
}

/// M-1 removal row / C-2.5.2: after `unlink` or an overwrite rename, a
/// handle that outlives the name cannot take a new write round. Its
/// `FLUSH` and `RELEASE` settle nothing, and the last close recycles the
/// round with the inode.
#[test]
fn removed_name_cannot_take_a_new_round() {
    let mut svc = service_with_db();
    let unlinked = "removed-round.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, unlinked);
    svc.write_owned(ino, 0, &minimal_torrent_named("alpha"))
        .expect("write");
    svc.unlink(METADATA_INO, unlinked).expect("unlink");
    assert_eq!(svc.inode_mgr.write_round_owner(ino), None);

    assert_eq!(
        svc.write(ino, fh, 0, b"later")
            .expect("a write after the removal still lands in the buffer"),
        5
    );
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        None,
        "a removed name must not take a new round"
    );
    svc.flush_owned(ino, fh).expect("flush after unlink");
    svc.release(fh).expect("close after unlink");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert!(
        !svc.inode_mgr.inodes.contains_key(&ino),
        "the last close recycles the unlinked inode"
    );
    assert_eq!(svc.inode_mgr.write_round_owner(ino), None);
    assert_delivery(&mut svc, unlinked, None);

    // The overwrite rename removes its target the same way: its still-open
    // handle may not settle anything either.
    let target = "overwritten.torrent";
    let (old_ino, old_fh) = create_torrent_file(&mut svc, target);
    svc.write_owned(old_ino, 0, &minimal_torrent_named("old"))
        .expect("old write");
    let (new_ino, new_fh) = create_torrent_file(&mut svc, "incoming.torrent");
    let replacement = minimal_torrent_named("new");
    svc.write_owned(new_ino, 0, &replacement)
        .expect("incoming write");
    svc.release(new_fh).expect("incoming close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);

    svc.rename(METADATA_INO, "incoming.torrent", METADATA_INO, target)
        .expect("overwrite rename");
    assert_eq!(svc.inode_mgr.write_round_owner(old_ino), None);

    assert_eq!(
        svc.write(old_ino, old_fh, 0, b"later")
            .expect("a write through the replaced handle still lands"),
        5
    );
    assert_eq!(
        svc.inode_mgr.write_round_owner(old_ino),
        None,
        "an overwritten name must not take a new round"
    );
    svc.flush_owned(old_ino, old_fh)
        .expect("flush after rename");
    svc.release(old_fh).expect("close after rename");
    wait_for_processing_empty(&svc);
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "the replaced handle must not register a delivery"
    );
    assert!(!svc.inode_mgr.inodes.contains_key(&old_ino));
    assert_eq!(svc.inode_mgr.write_round_owner(old_ino), None);
    assert_single_entry(&mut svc, target, new_ino);
    assert_delivery(&mut svc, target, Some(&replacement));
}

/// C-2.4.4 reference lifetime: when the retry's close finds the name owned
/// by a replacement inode, the replaced inode still lives for the reader
/// that opened it — and keeps those bytes — until the last close.
#[test]
fn replaced_name_keeps_the_old_inode_for_its_reader() {
    let mut svc = service_with_db();
    let name = "replaced-name.torrent";
    let (ino, writer) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("bad write");
    // The reader opens the name while it is still visible, so it survives
    // the rejection as an open reference.
    let reader = svc.open_file(ino, OpenMode::Plain).expect("reader open").fh;
    svc.release(writer).expect("rejection");
    assert_delivery(&mut svc, name, None);

    let retry = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("retry open")
        .fh;
    let bytes = minimal_torrent_named("rebuilt");
    svc.write(ino, retry, 0, &bytes).expect("retry write");
    svc.flush_owned(ino, retry).expect("valid retry");

    // Another inode takes the name while this one is still hidden.
    let (new_ino, new_fh) = create_torrent_file(&mut svc, name);
    svc.release(retry).expect("retry close");
    wait_for_processing_empty(&svc);

    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert!(
        svc.inode_mgr.inodes.contains_key(&ino),
        "the reader keeps the replaced inode"
    );
    assert_eq!(svc.inode_mgr.write_round_owner(ino), None);
    match svc.read(ino, 0, bytes.len() as u32).expect("reader read") {
        ReadOutcome::Ready(read) => assert_eq!(read, bytes),
        _ => panic!("a metadata read must be ready"),
    }
    assert_single_entry(&mut svc, name, new_ino);
    assert_delivery(&mut svc, name, None);

    // The replacement owns the name, its row and its projection.
    let new_bytes = minimal_torrent_named("replacement");
    svc.write_owned(new_ino, 0, &new_bytes)
        .expect("replacement write");
    svc.release(new_fh).expect("replacement close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&new_bytes));
    assert_single_entry(&mut svc, name, new_ino);

    svc.release(reader).expect("last close");
    assert!(
        !svc.inode_mgr.inodes.contains_key(&ino),
        "the last close recycles the replaced inode"
    );
    assert_eq!(svc.inode_mgr.write_round_owner(ino), None);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&new_bytes));
    assert_single_entry(&mut svc, name, new_ino);
}

/// M-1 「零长度写入」/ C-2.2: a zero-length write past EOF returns 0 without
/// zero-filling the buffer, so the owner still delivers its own bytes.
#[test]
fn zero_length_write_past_eof_keeps_the_buffer() {
    let mut svc = service_with_db();
    let name = "empty-write.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("alpha");
    svc.write_owned(ino, 0, &bytes).expect("write");

    assert_eq!(
        svc.write(ino, fh, (bytes.len() + 7) as i64, b"")
            .expect("a zero-length write past EOF returns 0"),
        0
    );
    assert_eq!(svc.inode_mgr.write_round_owner(ino), Some(fh));
    assert_eq!(
        svc.buffered_torrent_bytes(ino).map(<[u8]>::to_vec),
        Some(bytes.clone()),
        "a zero-length write must not extend the buffer"
    );

    svc.release(fh).expect("owner close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&bytes));

    // A non-zero write past EOF keeps its zero-fill semantics.
    let (other_ino, other_fh) = create_torrent_file(&mut svc, "past-eof.torrent");
    let other = minimal_torrent_named("bravo");
    svc.write_owned(other_ino, 0, &other).expect("write");
    assert_eq!(
        svc.write(other_ino, other_fh, (other.len() + 2) as i64, b"x")
            .expect("a non-zero write past EOF still zero-fills"),
        1
    );
    assert_eq!(
        svc.buffered_torrent_bytes(other_ino).map(<[u8]>::len),
        Some(other.len() + 3)
    );
}

/// C-2.4.4: a rejection takes the name out of the namespace at once, but
/// an open reference keeps the buffer inode — and its bytes — until the
/// last close destroys it.
#[test]
fn rejection_keeps_the_inode_until_the_last_reference() {
    let mut svc = service_with_db();
    let name = "held.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bad = b"not a torrent";
    svc.write_owned(ino, 0, bad).expect("write bad");
    let reader = svc.open_file(ino, OpenMode::Plain).expect("read handle").fh;

    svc.release(fh).expect("rejection");
    assert!(svc.lookup(METADATA_INO, name).expect("lookup").is_none());
    assert!(
        svc.inode_mgr.inodes.contains_key(&ino),
        "the open reference keeps the buffer inode"
    );
    match svc.read(ino, 0, bad.len() as u32).expect("reader read") {
        ReadOutcome::Ready(read) => assert_eq!(read, bad),
        _ => panic!("a metadata read must be ready"),
    }
    assert_delivery(&mut svc, name, None);

    svc.release(reader).expect("last reference closes");
    assert!(
        !svc.inode_mgr.inodes.contains_key(&ino),
        "the last close destroys the rejected inode"
    );
}

/// C-2.4.4 / M-1: a rejected name rebuilt by a truncating retry stays out
/// of the namespace. When a same-name create takes the name first, the
/// rebuilt inode's close drops its content instead of publishing a second
/// entry under that name.
#[test]
fn hidden_rebuild_yields_the_name_to_a_later_create() {
    let mut svc = service_with_db();
    let name = "rebuilt.torrent";

    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh).expect("rejection");
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));

    // The kernel's stale dentry still names the rejected inode: a
    // truncating open rebuilds it, hidden and owned by the retry handle.
    let retry = svc.open_file(ino, OpenMode::Truncate).expect("rebuild").fh;
    assert!(svc.lookup(METADATA_INO, name).expect("lookup").is_none());

    let created = svc.create(METADATA_INO, name).expect("same-name create");
    assert_ne!(created.attr.ino, ino, "create installs its own inode");
    let kept = minimal_torrent_named("alpha");
    svc.write(created.attr.ino, created.fh, 0, &kept)
        .expect("create write");
    svc.release(created.fh).expect("create close");
    wait_for_processing_empty(&svc);
    assert_delivery(&mut svc, name, Some(&kept));

    // The rebuilt inode closes last with valid content, but the name now
    // belongs to the create: one name resolves to one inode.
    let retried = minimal_torrent_named("bravo");
    svc.write(ino, retry, 0, &retried).expect("retry write");
    svc.flush_owned(ino, retry).expect("retry content");
    svc.release(retry).expect("retry close");
    wait_for_processing_empty(&svc);

    assert_single_entry(&mut svc, name, created.attr.ino);
    assert_delivery(&mut svc, name, Some(&kept));
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
}

/// C-2.4.4: the kernel strips `O_CREAT` from `FUSE_OPEN`, so a truncating
/// open of a rejected name cannot be told apart from a create-style retry.
/// What must hold either way is that the open alone revives nothing: the
/// rebuilt inode stays out of the namespace, a close with no content is
/// rejected, and only a close with valid content brings the name back.
#[test]
fn truncating_open_alone_does_not_revive_a_rejected_torrent() {
    let mut svc = service_with_db();
    let name = "truncate.torrent";

    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh).expect("rejection");

    // A truncating open that writes nothing: the close rejects it again
    // and the name never appears.
    let empty_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("the truncating open reaches the content check")
        .fh;
    assert!(
        svc.lookup(METADATA_INO, name).expect("lookup").is_none(),
        "the truncating open must not publish the rejected name"
    );
    // The kernel answers the retry's `OPEN` with a `GETATTR` on the same
    // inode, so the inode it just opened must still report attributes.
    assert_eq!(
        svc.getattr(ino).expect("attr").size,
        0,
        "the reopened inode reports the empty content the close will judge"
    );
    assert!(
        matches!(svc.flush(ino).unwrap_err(), FsError::InvalidArgument),
        "a truncating close with no content is rejected"
    );
    assert_eq!(
        svc.release(empty_fh).unwrap_err(),
        FsError::NotFound,
        "the zero-byte rejection reports the name as gone"
    );
    assert!(
        svc.lookup(METADATA_INO, name).expect("lookup").is_none(),
        "the rejected empty close must leave the name absent"
    );
    assert!(
        svc.lookup(DATA_INO, name).expect("lookup").is_none(),
        "the rejected empty close must not project"
    );
    // With no handle left the inode is gone, so a stale dentry resolves to
    // nothing at all rather than to a hidden file.
    assert_eq!(
        svc.getattr(ino).unwrap_err(),
        FsError::NotFound,
        "a rejected inode must not outlive its last handle"
    );

    // The same open with valid content is accepted and becomes visible.
    let retry_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("retry open")
        .fh;
    let bytes = minimal_torrent_named("truncate");
    svc.write_owned(ino, 0, &bytes).expect("valid write");
    svc.flush(ino).expect("valid content");
    svc.release(retry_fh).expect("valid release");
    wait_for_processing_empty(&svc);
    let row = svc
        .db
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .get_torrent_by_filename_and_source_path(name, "")
        .expect("db query")
        .expect("the valid retry must persist");
    assert_eq!(row.torrent_data.as_deref(), Some(bytes.as_slice()));
    assert!(
        svc.lookup(METADATA_INO, name).expect("lookup").is_some(),
        "the accepted retry publishes the name again"
    );
    assert_eq!(
        svc.getattr(ino).expect("attr").size,
        bytes.len() as u64,
        "the published inode answers attributes again"
    );
}

/// AC-06 「关闭期间的路径截断」: a valid `FLUSH` followed by a path
/// truncate to zero makes the owner's `RELEASE` settle an empty buffer —
/// no registration, projection or source row — and frees the name for an
/// immediate same-name delivery.
#[test]
fn valid_flush_then_path_truncate_to_zero_settles_empty() {
    let mut svc = service_with_db();
    let name = "truncated-empty.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, &minimal_torrent_named("alpha"))
        .expect("write");
    svc.flush_owned(ino, fh)
        .expect("the first delivery's flush succeeds");

    svc.setattr(ino, Some(0)).expect("path truncate to zero");
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        Some(fh),
        "a path truncate keeps the write round's owner"
    );
    assert_eq!(
        svc.buffered_torrent_bytes(ino).map(<[u8]>::len),
        Some(0),
        "the path truncate must leave the buffer empty before RELEASE"
    );
    assert!(
        !svc.buffered_torrents.contains_key(&ino),
        "an empty buffer is parked nowhere"
    );
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert_delivery(&mut svc, name, None);
    assert_eq!(
        svc.lookup(METADATA_INO, name)
            .expect("lookup")
            .map(|entry| entry.ino),
        Some(ino),
        "the name still resolves to the original inode after the truncate"
    );

    // The empty close must invalidate the cached entry before a same-name
    // rebuild; observe the invalidation landing, off the dispatch thread.
    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();
    let _ = svc.release(fh);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let invalidations = loop {
        let calls = recorder.calls();
        if calls
            .iter()
            .any(|(parent, entry)| *parent == METADATA_INO && entry == name)
            || std::time::Instant::now() > deadline
        {
            break calls;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(
        invalidations
            .iter()
            .any(|(parent, entry)| *parent == METADATA_INO && entry == name),
        "the empty close must invalidate the metadata entry before the rebuild: {invalidations:?}"
    );
    assert_ne!(
        recorder.thread_of(METADATA_INO, name),
        Some(std::thread::current().id()),
        "the metadata invalidation must run off the dispatch thread"
    );

    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert!(svc.lookup(METADATA_INO, name).expect("lookup").is_none());
    assert!(
        !svc.inode_mgr.inodes.contains_key(&ino),
        "the empty close recycles the buffer inode"
    );
    assert!(!svc.buffered_torrents.contains_key(&ino));
    assert_eq!(svc.inode_mgr.write_round_owner(ino), None);
    assert_delivery(&mut svc, name, None);

    // The invalidation has landed by now, so the immediate same-name
    // create reaches a clean name and delivers the first time.
    let (again_ino, again_fh) = create_torrent_file(&mut svc, name);
    let again = minimal_torrent_named("again");
    svc.write_owned(again_ino, 0, &again).expect("retry write");
    svc.release(again_fh).expect("retry close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&again));
    assert_single_entry(&mut svc, name, again_ino);
}

/// AC-06 「关闭期间的路径截断」: extending a valid seed by one zero byte
/// after its `FLUSH` keeps the name and registers exactly one delivery of
/// the extended raw bytes. The file table the projection serves matches
/// the fixture both before the row lands (temporary projection) and after,
/// and `metadata/` reads the extended bytes back.
#[test]
fn valid_flush_then_trailing_zero_byte_delivers_the_extended_payload() {
    let dir = tempfile::TempDir::new().expect("db dir");
    let (mut svc, db_write) = service_with_split_db(&dir);
    let name = "extended-zero.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("alpha");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.flush_owned(ino, fh).expect("first delivery flush");

    let mut extended = bytes.clone();
    extended.push(0);
    svc.setattr(ino, Some(extended.len() as u64))
        .expect("path truncate extends by one zero byte");
    assert_eq!(
        svc.buffered_torrent_bytes(ino).map(<[u8]>::to_vec),
        Some(extended.clone())
    );
    assert_eq!(svc.inode_mgr.write_round_owner(ino), Some(fh));
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert_delivery(&mut svc, name, None);
    assert_eq!(
        svc.lookup(METADATA_INO, name)
            .expect("lookup")
            .map(|entry| entry.ino),
        Some(ino),
        "the name still resolves to the original inode after the truncate"
    );

    // Hold the writer's connection so the delivery stays parked between
    // its registration and its landing; the projection still answers.
    let expected_table = fixture_file_table(&extended);
    let parked_root = InodeManager::make_pending_torrent_ino("", name);
    let writer_guard = db_write.lock().expect("lock the writer connection");
    svc.release(fh).expect("owner close");
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_eq!(
        svc.inode_mgr.write_round_owner(ino),
        None,
        "the close must clear the round's ownership"
    );
    assert_eq!(
        svc.lookup(DATA_INO, name)
            .expect("lookup")
            .map(|entry| entry.ino),
        Some(parked_root),
        "an unlanded delivery must project through its pending root"
    );
    assert_eq!(
        projection_file_table(&mut svc, name),
        expected_table,
        "before landing, the temporary projection must serve the fixture's file table"
    );
    drop(writer_guard);
    wait_for_processing_empty(&svc);

    let landed_root = svc
        .lookup(DATA_INO, name)
        .expect("lookup")
        .expect("the landed delivery must project")
        .ino;
    assert_ne!(
        landed_root, parked_root,
        "the landed row must supersede the pending root"
    );
    assert_eq!(
        projection_file_table(&mut svc, name),
        expected_table,
        "after landing, the projection must keep the fixture's file table"
    );
    assert_single_entry(&mut svc, name, ino);
    assert_delivery(&mut svc, name, Some(&extended));
    match svc
        .read(ino, 0, extended.len() as u32)
        .expect("metadata read")
    {
        ReadOutcome::Ready(read) => assert_eq!(
            read, extended,
            "metadata/ must read back the fixture with the appended zero byte"
        ),
        _ => panic!("a metadata read must be ready"),
    }
}

/// TC-ingest-06 「同 inode 即时重试」: the rejection's `EINVAL`, the retry
/// opened on the same inode, and the registration count at each stage.
/// One group writes the full payload before the late old close, one
/// completes a half-written prefix after it, and an unfinished prefix is
/// the rejected contrast.
#[test]
fn same_inode_retry_registers_only_from_the_retry_close() {
    let mut svc = service_with_db();

    // Full payload group.
    let name = "same-inode.torrent";
    let (ino, old_fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("bad write");
    assert!(
        matches!(
            svc.flush_owned(ino, old_fh).unwrap_err(),
            FsError::CorruptTorrent(_)
        ),
        "the rejected close must report EINVAL"
    );
    assert_eq!(svc.metrics.deliveries_registered(), 0);

    let retry = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("same-inode retry open")
        .fh;
    let bytes = minimal_torrent_named("retried");
    svc.write(ino, retry, 0, &bytes)
        .expect("retry writes the full payload");
    svc.flush_owned(ino, retry).expect("valid retry");
    assert_eq!(
        svc.metrics.deliveries_registered(),
        0,
        "the retry must not deliver before its close"
    );

    svc.release(old_fh).expect("late old close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 0);
    assert_eq!(
        svc.lookup(METADATA_INO, name)
            .expect("lookup")
            .map(|entry| entry.ino),
        Some(ino),
        "the name still resolves to the retrying inode"
    );
    assert_delivery(&mut svc, name, None);

    svc.release(retry).expect("retry close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 1);
    assert_delivery(&mut svc, name, Some(&bytes));
    assert_single_entry(&mut svc, name, ino);
    assert_eq!(
        projection_file_table(&mut svc, name),
        fixture_file_table(&bytes),
        "the full payload group's projection must match the fixture's file table"
    );

    // Prefix-then-completed group: the prefix is judged only once the
    // retry completes it and closes.
    let prefix_name = "completed-prefix.torrent";
    let (prefix_ino, prefix_old) = create_torrent_file(&mut svc, prefix_name);
    svc.write_owned(prefix_ino, 0, b"not a torrent")
        .expect("bad write");
    assert!(matches!(
        svc.flush_owned(prefix_ino, prefix_old).unwrap_err(),
        FsError::CorruptTorrent(_)
    ));
    let prefix_retry = svc
        .open_file(prefix_ino, OpenMode::Truncate)
        .expect("prefix retry open")
        .fh;
    let retry_bytes = minimal_torrent_named("prefix");
    let split = retry_bytes.len() / 2;
    svc.write(prefix_ino, prefix_retry, 0, &retry_bytes[..split])
        .expect("prefix write");
    assert!(
        matches!(
            svc.flush_owned(prefix_ino, prefix_retry).unwrap_err(),
            FsError::CorruptTorrent(_)
        ),
        "the unfinished prefix must report EINVAL"
    );

    svc.release(prefix_old).expect("late old close");
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "the late old close must not register a delivery"
    );
    assert_eq!(
        svc.lookup(METADATA_INO, prefix_name)
            .expect("lookup")
            .map(|entry| entry.ino),
        Some(prefix_ino),
        "the name still resolves to the retrying inode after the late old close"
    );
    assert_eq!(
        svc.buffered_torrent_bytes(prefix_ino).map(<[u8]>::to_vec),
        Some(retry_bytes[..split].to_vec()),
        "the retry keeps its prefix bytes after the late old close"
    );

    svc.write(
        prefix_ino,
        prefix_retry,
        split as i64,
        &retry_bytes[split..],
    )
    .expect("complete the prefix");
    svc.flush_owned(prefix_ino, prefix_retry)
        .expect("completed retry");
    assert_eq!(
        svc.metrics.deliveries_registered(),
        1,
        "nothing registers before the completing close"
    );
    assert_delivery(&mut svc, prefix_name, None);
    svc.release(prefix_retry).expect("completed retry close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 2);
    assert_delivery(&mut svc, prefix_name, Some(&retry_bytes));
    assert_single_entry(&mut svc, prefix_name, prefix_ino);
    assert_eq!(
        projection_file_table(&mut svc, prefix_name),
        fixture_file_table(&retry_bytes),
        "the completed prefix group's projection must match the fixture's file table"
    );

    // Unfinished prefix contrast: the close is rejected, nothing is
    // published, and the name is free for an immediate delivery.
    let contrast_name = "unfinished-prefix.torrent";
    let (contrast_ino, contrast_old) = create_torrent_file(&mut svc, contrast_name);
    svc.write_owned(contrast_ino, 0, b"not a torrent")
        .expect("bad write");
    assert!(matches!(
        svc.flush_owned(contrast_ino, contrast_old).unwrap_err(),
        FsError::CorruptTorrent(_)
    ));
    let contrast_retry = svc
        .open_file(contrast_ino, OpenMode::Truncate)
        .expect("contrast retry open")
        .fh;
    svc.write(contrast_ino, contrast_retry, 0, &retry_bytes[..split])
        .expect("contrast prefix write");
    assert!(matches!(
        svc.flush_owned(contrast_ino, contrast_retry).unwrap_err(),
        FsError::CorruptTorrent(_)
    ));
    svc.release(contrast_old).expect("late old close");
    svc.release(contrast_retry)
        .expect("unfinished prefix close");
    wait_for_processing_empty(&svc);
    assert_eq!(
        svc.metrics.deliveries_registered(),
        2,
        "the unfinished prefix registers no delivery"
    );
    assert!(svc
        .lookup(METADATA_INO, contrast_name)
        .expect("lookup")
        .is_none());
    assert_delivery(&mut svc, contrast_name, None);

    let (reused_ino, reused_fh) = create_torrent_file(&mut svc, contrast_name);
    svc.write_owned(reused_ino, 0, &retry_bytes)
        .expect("reused write");
    svc.release(reused_fh).expect("reused close");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.metrics.deliveries_registered(), 3);
    assert_delivery(&mut svc, contrast_name, Some(&retry_bytes));
    assert_eq!(
        projection_file_table(&mut svc, contrast_name),
        fixture_file_table(&retry_bytes),
        "the immediate retry's projection must match the fixture's file table"
    );
}

/// A delivered seed can be held by several read-only handles. Closing one
/// of them carries the copy the delivering close parked, not a rewrite, so
/// it must keep the name, the inode and the projection instead of hiding
/// the seed the way a rejected write is hidden.
#[test]
fn closing_one_read_handle_keeps_a_delivered_seed_visible() {
    let mut svc = service_with_db();
    let name = "two-readers.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("two-readers");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.release(fh).expect("deliver");
    wait_for_processing_empty(&svc);
    assert_delivery(&mut svc, name, Some(&bytes));

    let first = svc.open(ino).expect("first read handle").fh;
    let second = svc.open(ino).expect("second read handle").fh;
    svc.release(first).expect("close one read handle");
    wait_for_processing_empty(&svc);

    assert_single_entry(&mut svc, name, ino);
    assert_delivery(&mut svc, name, Some(&bytes));
    assert!(
        !svc.open_rejected.contains(&ino),
        "a read-only close must not hide a delivered seed"
    );
    match svc
        .read(ino, 0, bytes.len() as u32)
        .expect("read through the surviving handle")
    {
        ReadOutcome::Ready(read) => assert_eq!(read, bytes),
        _ => panic!("a metadata read must be ready"),
    }

    svc.release(second).expect("close the last read handle");
    assert_delivery(&mut svc, name, Some(&bytes));
}

/// C-2.2.1: atomic truncation removed the kernel's follow-up `SETATTR`, so
/// a truncating open must keep the verdicts `setattr` used to give: the
/// `data/` projection is read-only and the immutable namespaces refuse,
/// instead of handing out a write-mode handle.
#[test]
fn truncating_open_keeps_the_namespace_verdicts() {
    let mut svc = service_with_db();
    let cases = [
        (DATA_INO, FsError::ReadOnlyFileSystem),
        (
            InodeManager::make_torrent_root_ino(1),
            FsError::ReadOnlyFileSystem,
        ),
        (STATS_INO, FsError::NotPermitted),
        (
            InodeManager::make_stats_ino(DATA_INO),
            FsError::NotPermitted,
        ),
        (ROOT_INO, FsError::NotPermitted),
        (METADATA_INO, FsError::NotPermitted),
    ];
    for (ino, expected) in cases {
        for mode in [OpenMode::Truncate] {
            assert_eq!(
                svc.open_file(ino, mode).unwrap_err(),
                expected,
                "inode {ino} opened as {mode:?} must keep {expected:?}"
            );
        }
    }
}

/// A truncating open of a live metadata `.torrent` still empties it: with
/// atomic truncation the kernel no longer sends the follow-up `SETATTR`,
/// so the open itself has to truncate.
#[test]
fn truncating_open_empties_a_live_metadata_torrent() {
    let mut svc = service_with_db();
    let name = "live.torrent";
    let (ino, fh) = create_torrent_file(&mut svc, name);
    let bytes = minimal_torrent_named("live");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.flush(ino).expect("valid content");
    svc.release(fh).expect("release");
    wait_for_processing_empty(&svc);
    assert_eq!(svc.getattr(ino).expect("attr").size, bytes.len() as u64);

    let _trunc_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("truncating open of a live torrent")
        .fh;
    assert_eq!(
        svc.getattr(ino).expect("attr").size,
        0,
        "the open truncates"
    );
}

/// C-2.4.4: more rejections than any fixed cap must not evict a record
/// whose kernel dentry is still valid. The first rejected inode stays
/// recognizable, so its immediate truncating retry is still judged by
/// content (instead of failing `ENOENT`).
#[test]
fn rejected_metadata_survives_a_burst_of_rejections() {
    let mut svc = service_with_db();
    let first_name = "first.torrent";

    let (first_ino, first_fh) = create_torrent_file(&mut svc, first_name);
    svc.write_owned(first_ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(first_fh).expect("first rejection");

    for i in 0..200 {
        let name = format!("burst{i}.torrent");
        let (ino, fh) = create_torrent_file(&mut svc, &name);
        svc.write_owned(ino, 0, b"not a torrent")
            .expect("write bad");
        svc.release(fh).expect("burst rejection");
    }

    let fh = svc
        .open_file(first_ino, OpenMode::Truncate)
        .expect("the first rejected inode must still be rebuildable")
        .fh;
    let bytes = minimal_torrent_named("burst");
    svc.write_owned(first_ino, 0, &bytes)
        .expect("valid retry write");
    svc.flush(first_ino).expect("valid retry content");
    svc.release(fh).expect("valid retry release");
    wait_for_processing_empty(&svc);
    assert!(
        svc.lookup(DATA_INO, first_name).expect("lookup").is_some(),
        "the first rejected name must still accept a valid retry"
    );
}

/// C-2.4.4: only a create-style rewrite (`O_TRUNC`, negotiated atomically)
/// may rebuild a rejected name. A plain writable open carries no such
/// flag and must keep failing `ENOENT` on the deleted inode.
#[test]
fn plain_open_does_not_rebuild_a_rejected_name() {
    let mut svc = service_with_db();
    let name = "plain.torrent";

    let (ino, fh) = create_torrent_file(&mut svc, name);
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh).expect("rejection");
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));

    assert_eq!(
        svc.open_file(ino, OpenMode::Plain).unwrap_err(),
        FsError::NotFound,
        "a plain writable open must not rebuild the rejected name"
    );
    assert!(
        !svc.inode_mgr.inodes.contains_key(&ino),
        "the failed plain open must not leave an inode behind"
    );

    // The create-style retry rebuilds it and is judged by content.
    let retry_fh = svc
        .open_file(ino, OpenMode::Truncate)
        .expect("truncating retry open")
        .fh;
    let bytes = minimal_torrent_named("plain");
    svc.write_owned(ino, 0, &bytes).expect("valid retry write");
    svc.flush(ino).expect("valid retry content");
    svc.release(retry_fh).expect("valid retry release");
    wait_for_processing_empty(&svc);
    assert!(svc.lookup(DATA_INO, name).expect("lookup").is_some());
}

/// overwriting an existing `metadata/` `.torrent` (already in the
/// DB) with invalid bencode removes the metadata inode but must ALSO delete
/// the existing DB row, so the `data/<seed>.torrent/` mirror does not
/// become an orphan.  The overwrite path is `open` → `setattr(size=0)`
/// (O_TRUNC) → `write` bad bytes → `release`.
#[test]
fn release_invalid_overwrite_removes_existing_db_row() {
    let mut svc = service_with_db();

    // First add a valid torrent and let the detached add_torrent land.
    let (ino, fh) = create_torrent_file(&mut svc, "seed.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write valid");
    svc.release(fh).expect("release valid");
    wait_for_processing_empty(&svc);

    {
        let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
        assert!(
            db_guard
                .get_torrent_by_filename_and_source_path("seed.torrent", "")
                .expect("db query")
                .is_some(),
            "valid torrent must be in the DB before overwrite"
        );
    }

    // The valid `release` keeps the inode (the DB-backed entry supersedes
    // it), so the overwrite targets the same inode.
    assert!(svc.inode_mgr.inodes.contains_key(&ino));

    // Overwrite with invalid bencode: O_TRUNC then bad write, then close.
    let fh2 = svc.open(ino).expect("reopen").fh;
    svc.setattr(ino, Some(0)).expect("truncate");
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");
    svc.release(fh2).expect("release invalid overwrite");

    // The metadata inode is removed...
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
    // ...and the DB row is gone too — no orphaned data/ mirror.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("seed.torrent", "")
            .expect("db query")
            .is_none(),
        "overwriting with invalid content must remove the existing DB row"
    );
}

/// overwriting an existing torrent with empty content
/// (`cp /dev/null` onto it) hits `release`'s empty-data branch and must
/// also remove the existing DB row.
#[test]
fn release_empty_overwrite_removes_existing_db_row() {
    let mut svc = service_with_db();

    let (ino, fh) = create_torrent_file(&mut svc, "seed.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write valid");
    svc.release(fh).expect("release valid");
    wait_for_processing_empty(&svc);

    // An overwrite through a fresh handle writes and flushes, then a path
    // truncate empties the round's buffer (C-2.4.2): its owner's `RELEASE`
    // performs the rejection cleanup.
    let fh2 = svc.open(ino).expect("reopen").fh;
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("overwrite write");
    svc.flush_owned(ino, fh2).expect("overwrite flush");
    svc.setattr(ino, Some(0)).expect("path truncate");
    let err = svc.release(fh2).expect_err("empty release should ENOENT");
    assert_eq!(err, FsError::NotFound);

    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("seed.torrent", "")
            .expect("db query")
            .is_none(),
        "empty overwrite must remove the existing DB row"
    );
}

/// an invalid-content overwrite racing a detached `add_torrent`
/// (the same race `unlink` guards via `wait_for_pending_add`)
/// must block until the add settles, then delete the row it landed —
/// otherwise the in-flight add rebuilds the `data/` orphan this fix clears.
#[test]
fn release_invalid_overwrite_waits_for_pending_add_then_removes_row() {
    let mut svc = service_with_db();

    let key = ("".to_string(), "seed.torrent".to_string());
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    let (ino, fh) = create_torrent_file(&mut svc, "seed.torrent");
    svc.write_owned(ino, 0, b"not a torrent")
        .expect("write bad");

    // Simulate the detached `add_torrent` thread: after a short delay it
    // lands the DB row, then clears the pending key (signalling release to
    // proceed). Without the wait, release would observe no row yet and
    // return `Ok(None)`, leaving this row orphaned in `data/`.
    let db = svc.db.as_ref().unwrap().clone();
    let processing = svc.processing_torrents.clone();
    let cv = svc.processing_torrents_cv.clone();
    let key2 = key.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        {
            let mut db_guard = db.lock().unwrap();
            db_guard
                .insert_torrent("", "seed", "seed.torrent", 16, "hash-3080", 1)
                .expect("insert torrent");
        }
        processing.lock().unwrap().remove(&key2);
        cv.notify_one();
    });

    // release must block until the pending add settles, then remove the
    // freshly-inserted row.
    svc.release(fh).expect("release invalid overwrite");

    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("seed.torrent", "")
            .expect("db query")
            .is_none(),
        "invalid overwrite must wait for the pending add, then remove its row"
    );
}

/// Closing a valid `.torrent` file must NOT block the caller.
/// `add_torrent` runs on a background thread; `release` returns `Ok(())`
/// immediately.  The `processing_torrents` entry is cleaned up by the
/// background thread after the DB insert completes, and the torrent is
/// persisted in the DB.
#[test]
fn release_valid_torrent_returns_immediately() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "valid.torrent");
    let data = minimal_torrent_bytes();
    svc.write_owned(ino, 0, &data).expect("write ok");

    // release should return instantly — the DB insert is deferred to a
    // background thread.
    let start = std::time::Instant::now();
    svc.release(fh).expect("release ok");
    let elapsed = start.elapsed();

    // Even an in-memory DB insert takes < 1s; the point is that
    // release itself does not wait for it.  Allow generous slack
    // for CI scheduling jitter.
    assert!(
        elapsed.as_secs() < 5,
        "release took {:?} — should be near-instant",
        elapsed
    );

    // Inode is NOT removed (data integrity: if add_torrent fails, the
    // file must remain visible to the user).
    assert!(svc.inode_mgr.inodes.contains_key(&ino));

    // Wait for the background thread to finish and clean up
    // processing_torrents.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if svc.processing_torrents.lock().unwrap().is_empty() {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!("processing_torrents not cleaned up after 10s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // Verify the torrent was persisted to the DB by the background thread.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    let torrent = db_guard
        .get_torrent_by_filename_and_source_path("valid.torrent", "")
        .expect("db query");
    assert!(torrent.is_some(), "torrent should be in DB after release");
    assert_eq!(torrent.unwrap().filename, "valid.torrent");
}

// ── data/ readdir paging + listing cache ────────────────────

/// Insert a torrent with `files` files, all inside one directory, and
/// return `(torrent root ino, inner directory ino)` resolved the way the
/// kernel resolves them (lookup by name).
fn insert_torrent_with_one_directory(
    svc: &mut FsService,
    filename: &str,
    file_count: usize,
) -> (u64, u64) {
    let source_id = {
        let db = svc.db.as_ref().unwrap().clone();
        let mut guard = db.lock().unwrap();
        match guard
            .insert_torrent(
                "cat",
                "collection",
                filename,
                4096,
                "hash-pages",
                file_count as i64,
            )
            .unwrap()
        {
            InsertTorrentResult::Inserted(id) => id,
            other => panic!("expected Inserted, got {other:?}"),
        }
    };
    let files: Vec<FileEntry> = (0..file_count)
        .map(|i| FileEntry {
            path: format!("disc/track_{i:05}.flac"),
            size: 4096,
        })
        .collect();
    {
        let db = svc.db.as_ref().unwrap().clone();
        let mut guard = db.lock().unwrap();
        guard.insert_files(source_id, &files).unwrap();
    }

    let source_dir = svc
        .lookup(DATA_INO, "cat")
        .expect("lookup cat")
        .expect("cat source-path directory");
    let root = svc
        .lookup(source_dir.ino, filename)
        .expect("lookup torrent root")
        .expect("torrent root");
    let inner = svc
        .lookup(root.ino, "disc")
        .expect("lookup disc")
        .expect("inner directory");
    (root.ino, inner.ino)
}

/// The kernel reads a `data/` directory one page at a time and passes back
/// the offset of the last entry it accepted. Walking a directory that way
/// must yield every entry exactly once and strictly increasing offsets —
/// the listing cache serves the later pages from the list the first page
/// built, so a shifted or stale list would duplicate or drop entries.
#[test]
fn readdir_pages_to_the_end_without_gaps_or_duplicates() {
    let mut svc = service_with_db();
    let file_count = 300;
    let (_root_ino, dir_ino) =
        insert_torrent_with_one_directory(&mut svc, "pages.torrent", file_count);

    let mut names = Vec::new();
    let mut offset = 0i64;
    loop {
        let page = svc.readdir(dir_ino, offset).expect("readdir page");
        if page.is_empty() {
            break;
        }
        assert!(
            page.windows(2).all(|pair| pair[0].offset < pair[1].offset),
            "offsets must strictly increase within a page"
        );
        assert!(
            page[0].offset > offset,
            "page must continue after the requested offset"
        );
        offset = page.last().unwrap().offset;
        names.extend(page.into_iter().map(|entry| entry.name));
    }

    // `.`, `..` and the files themselves, each exactly once.
    assert_eq!(
        names.len(),
        file_count + 2,
        "walk must cover the whole listing"
    );
    let mut files: Vec<&String> = names
        .iter()
        .filter(|name| name.ends_with(".flac"))
        .collect();
    files.sort();
    files.dedup();
    assert_eq!(files.len(), file_count);
}

/// The listing cache is keyed on the state it was derived from: a torrent
/// added after the listing was built must show up on the next `readdir`,
/// not only after a restart or a timer.
#[test]
fn readdir_reflects_a_torrent_added_after_the_listing_was_cached() {
    let mut svc = service_with_db();
    insert_torrent_row(&svc, "first.torrent");
    assert!(readdir_names(&mut svc, DATA_INO).contains(&"first.torrent".to_string()));

    insert_torrent_row(&svc, "second.torrent");
    let names = readdir_names(&mut svc, DATA_INO);
    assert!(
        names.contains(&"first.torrent".to_string())
            && names.contains(&"second.torrent".to_string()),
        "listing must be refreshed after the database changed, got {names:?}"
    );
}

/// A `.torrent` whose background add is still in flight shows up in `data/`
/// as a provisional entry. The listing cache is keyed on that in-flight set:
/// when the add goes away without a single SQL statement (no database, or the
/// first write failing — `total_changes` only counts statements that ran),
/// the next `readdir` must not keep serving the provisional entry.
#[test]
fn readdir_drops_a_provisional_entry_whose_add_left_without_a_write() {
    let mut svc = service_with_db();
    insert_torrent_row(&svc, "persisted.torrent");

    svc.processing_torrents
        .lock()
        .unwrap()
        .insert((String::new(), "ghost.torrent".to_string()), ());
    let names = readdir_names(&mut svc, DATA_INO);
    assert!(
        names.contains(&"ghost.torrent".to_string()),
        "listing must show the in-flight add, got {names:?}"
    );

    svc.processing_torrents.lock().unwrap().clear();
    let names = readdir_names(&mut svc, DATA_INO);
    assert!(
        !names.contains(&"ghost.torrent".to_string()),
        "the provisional entry must vanish with its add, got {names:?}"
    );
    assert!(names.contains(&"persisted.torrent".to_string()));
}

fn insert_torrent_row(svc: &FsService, filename: &str) {
    let db = svc.db.as_ref().unwrap().clone();
    let mut guard = db.lock().unwrap();
    guard
        .insert_torrent("", "test", filename, 4096, &format!("hash-{filename}"), 1)
        .unwrap();
}

fn readdir_names(svc: &mut FsService, ino: u64) -> Vec<String> {
    svc.readdir(ino, 0)
        .expect("readdir")
        .into_iter()
        .map(|entry| entry.name)
        .collect()
}

/// a DB write failure (e.g. disk full → SQLite
/// `SystemIoFailure`) must not be silent.  Persistence runs on a detached
/// thread (keeping the FUSE dispatcher unblocked) and records the
/// failure; the next user-visible `lookup`/`readdir` of `data/` surfaces
/// it as `FsError::Database` → EIO.  The kernel drops the FUSE_RELEASE
/// reply error, so `release` itself cannot propagate it.
#[test]
fn release_propagates_db_write_failure_as_eio() {
    let db = Database::open_in_memory().expect("in-memory db");
    // Simulate a full disk: make the connection read-only so the INSERT
    // fails.  Any SQLite write error maps to FsError::Database → EIO.
    db.conn
        .execute_batch("PRAGMA query_only = ON;")
        .expect("set query_only");
    let db_arc = Arc::new(Mutex::new(db));
    let metrics = Arc::new(Metrics::new());
    let torrent_service = TorrentService::new(db_arc.clone(), None);
    let content_versions = torrent_service.content_versions();
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    let mut svc = FsService {
        inode_mgr,
        db: Some(db_arc.clone()),
        torrent_service: Some(torrent_service),
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        processing_torrents_cv: Arc::new(Condvar::new()),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        download_service: None,
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics,
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions,
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    };

    let (ino, fh) = create_torrent_file(&mut svc, "full.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write ok");

    // release returns Ok (persistence is async); the failure is recorded
    // for the data/ mirror to surface.
    svc.release(fh).expect("release ok");
    wait_for_processing_empty(&svc);

    // The metadata inode stays visible so the user can retry or delete.
    assert!(svc.inode_mgr.inodes.contains_key(&ino));
    // No leaked pending key.
    assert!(svc.processing_torrents.lock().unwrap().is_empty());

    // The failure is surfaced as EIO by the data/ mirror, not silently
    // omitted.
    let lookup_err = svc
        .lookup(DATA_INO, "full.torrent")
        .expect_err("failed torrent lookup must EIO");
    assert!(
        matches!(lookup_err, FsError::Database(_)),
        "expected FsError::Database, got {:?}",
        lookup_err
    );
    let readdir_err = svc
        .readdir(DATA_INO, 0)
        .expect_err("failed torrent readdir must EIO");
    assert!(
        matches!(readdir_err, FsError::Database(_)),
        "expected FsError::Database, got {:?}",
        readdir_err
    );
}

/// `processing_torrents` is NOT held during `add_torrent` —
/// the lock is released before the background thread is spawned.  Two
/// `.torrent` files in the root directory (both `source_path == ""`)
/// must both be processed and persisted — the dedup key is
/// `(source_path, filename)`, so they don't collide.
#[test]
fn release_does_not_hold_processing_lock_during_add() {
    let mut svc = service_with_db();
    let (ino1, fh1) = create_torrent_file(&mut svc, "a.torrent");
    let data = minimal_torrent_bytes();
    svc.write_owned(ino1, 0, &data).expect("write ok");
    svc.release(fh1).expect("release ok");

    // At this point the background thread for a.torrent may or may not
    // have finished.  Either way, processing_torrents should be lockable
    // without blocking (it would be held only briefly by the background
    // thread's cleanup).  The second release for a *different* file
    // must succeed immediately — even though both share source_path "".
    let (ino2, fh2) = create_torrent_file(&mut svc, "b.torrent");
    svc.write_owned(ino2, 0, &data).expect("write ok");

    let start = std::time::Instant::now();
    svc.release(fh2).expect("release ok");
    let elapsed = start.elapsed();
    assert!(
        elapsed.as_secs() < 5,
        "second release took {:?} — should not wait for first",
        elapsed
    );

    // Wait for both background threads to finish.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if svc.processing_torrents.lock().unwrap().is_empty() {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!("processing_torrents not cleaned up after 10s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // Both torrents must be in the DB — the tuple dedup key prevents
    // the second from being skipped as a duplicate of the first.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    let t1 = db_guard
        .get_torrent_by_filename_and_source_path("a.torrent", "")
        .expect("db query");
    assert!(t1.is_some(), "a.torrent should be in DB");
    let t2 = db_guard
        .get_torrent_by_filename_and_source_path("b.torrent", "")
        .expect("db query");
    assert!(t2.is_some(), "b.torrent should be in DB");
}

/// `flush` for an empty `.torrent` returns `EINVAL` — a zero-byte seed
/// has no metadata to parse, so `cp` must fail on close with the
/// invalid-seed signal rather than silently succeeding.
#[test]
fn flush_empty_torrent_returns_einval() {
    let mut svc = service_with_db();
    let (ino, _fh) = create_torrent_file(&mut svc, "empty.torrent");

    let first = svc.flush(ino).unwrap_err();
    let second = svc.flush(ino).unwrap_err();
    assert_eq!(first, FsError::InvalidArgument);
    assert_eq!(
        second, first,
        "repeated FLUSH on the same empty buffer must return the same result"
    );
    assert!(
        svc.inode_mgr.inodes.contains_key(&ino),
        "FLUSH must keep the buffer inode until RELEASE"
    );
}

/// a non-empty but unparseable `.torrent` fails `flush` with a
/// reason-carrying `CorruptTorrent` (→ EINVAL), so the user sees
/// `Invalid .torrent file: <reason>` rather than a bare "Invalid
/// argument" that cannot distinguish an invalid seed from other I/O
/// errors.
#[test]
fn flush_invalid_torrent_returns_corrupt_torrent() {
    let mut svc = service_with_db();
    let (ino, _fh) = create_torrent_file(&mut svc, "bad.torrent");
    svc.write_owned(ino, 0, b"not a torrent").expect("write ok");

    let first = svc.flush(ino).unwrap_err();
    let second = svc.flush(ino).unwrap_err();
    match &first {
        FsError::CorruptTorrent(reason) => {
            assert!(
                !reason.is_empty(),
                "invalid .torrent must carry a non-empty reason"
            );
        }
        other => panic!("expected CorruptTorrent, got {:?}", other),
    }
    assert_eq!(
        second, first,
        "repeated FLUSH on the same invalid buffer must return the same rejection"
    );
    assert!(
        svc.inode_mgr.inodes.contains_key(&ino),
        "FLUSH must keep the buffer inode until RELEASE"
    );
}

// ── unlink-while-open keeps the inode alive ───────────────

/// `unlink` on a file with no open handle destroys the
/// inode immediately — the name is gone and the inode is absent.
#[test]
fn unlink_closed_file_destroys_inode() {
    let mut svc = bare_service();
    // Create a file, write valid torrent bytes, and close the handle.
    // `release` for valid data does NOT remove the inode (no DB in
    // bare_service, so the add_torrent path is skipped but the inode
    // lingers), so the inode is alive with zero open handles — the
    // precondition for immediate destruction on unlink.
    let created = svc.create(METADATA_INO, "closed.torrent").expect("create");
    let ino = created.attr.ino;
    let fh = created.fh;
    let data = minimal_torrent_bytes();
    svc.write_owned(ino, 0, &data).expect("write valid torrent");
    svc.release(fh).expect("close handle");
    assert!(svc.inode_mgr.inodes.contains_key(&ino));
    assert_eq!(svc.inode_mgr.open_handle_count(ino), 0);

    // unlink with no open handle → immediate destruction.
    svc.unlink(METADATA_INO, "closed.torrent").expect("unlink");
    assert_eq!(
        svc.inode_mgr
            .find_child_by_name(METADATA_INO, "closed.torrent"),
        None
    );
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
}

/// an open handle keeps read/write working after unlink, and
/// the inode is destroyed only on the LAST release (not the first).
#[test]
fn unlink_while_open_keeps_handle_until_last_release() {
    let mut svc = bare_service();
    let created = svc.create(METADATA_INO, "open.torrent").expect("create");
    let ino = created.attr.ino;
    let fh1 = created.fh;
    // Open a second handle on the same inode.
    let fh2 = match svc.open(ino).expect("open") {
        OpenOutcome { fh, .. } => fh,
    };
    svc.write(ino, fh1, 0, b"hello").expect("write");

    // unlink while both handles are open.
    svc.unlink(METADATA_INO, "open.torrent").expect("unlink");
    // Name gone, inode lingers (unlinked).
    assert_eq!(
        svc.inode_mgr
            .find_child_by_name(METADATA_INO, "open.torrent"),
        None
    );
    assert!(svc.inode_mgr.is_unlinked_file(ino));
    assert_eq!(svc.inode_mgr.open_handle_count(ino), 2);

    // read/write via fh1's ino still succeed.
    svc.write(ino, fh2, 5, b"!").expect("write after unlink");
    let outcome = svc.read(ino, 0, 6).expect("read after unlink");
    let buf = match outcome {
        ReadOutcome::Ready(b) => b,
        _ => panic!("expected Ready read"),
    };
    assert_eq!(&buf, b"hello!");

    // First release: inode survives (fh2 still open).
    svc.release(fh1).expect("release fh1");
    assert!(svc.inode_mgr.inodes.contains_key(&ino));
    assert_eq!(svc.inode_mgr.open_handle_count(ino), 1);

    // Second (last) release: inode destroyed.
    svc.release(fh2).expect("release fh2");
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
}

/// after unlink, `readdir` no longer lists the file even
/// though its inode lingers for an open handle.
#[test]
fn unlink_hides_name_from_readdir_while_open() {
    let mut svc = bare_service();
    let created = svc.create(METADATA_INO, "hidden.torrent").expect("create");
    let ino = created.attr.ino;
    let fh = created.fh;
    // Visible before unlink.
    let names: Vec<String> = svc
        .readdir(METADATA_INO, 0)
        .expect("readdir")
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert!(names.iter().any(|n| n == "hidden.torrent"));

    svc.unlink(METADATA_INO, "hidden.torrent").expect("unlink");

    // Gone from readdir after unlink.
    let names: Vec<String> = svc
        .readdir(METADATA_INO, 0)
        .expect("readdir")
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert!(!names.iter().any(|n| n == "hidden.torrent"));
    // Inode still alive.
    assert!(svc.inode_mgr.inodes.contains_key(&ino));
    svc.release(fh).expect("release");
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
}

/// a second `unlink` of the same name returns `ENOENT`
/// because `find_child_by_name` skips the unlinked inode.
#[test]
fn unlink_twice_returns_not_found() {
    let mut svc = bare_service();
    let created = svc.create(METADATA_INO, "twice.torrent").expect("create");
    let _fh = created.fh;
    svc.unlink(METADATA_INO, "twice.torrent")
        .expect("first unlink");
    let err = svc.unlink(METADATA_INO, "twice.torrent").unwrap_err();
    assert_eq!(err, FsError::NotFound);
}

/// creating a new file with the same name as an unlinked-but-
/// still-open inode succeeds (the old name is freed even though the
/// old inode lingers).
#[test]
fn recreate_name_after_unlink_while_open_succeeds() {
    let mut svc = bare_service();
    let created = svc.create(METADATA_INO, "reuse.torrent").expect("create");
    let old_ino = created.attr.ino;
    let _fh = created.fh;
    svc.unlink(METADATA_INO, "reuse.torrent").expect("unlink");
    // Re-create with the same name — must not collide with the lingering
    // unlinked inode.
    let created2 = svc.create(METADATA_INO, "reuse.torrent").expect("recreate");
    assert_ne!(created2.attr.ino, old_ino);
    // Both inodes coexist: old one (unlinked, open) + new one (linked).
    assert!(svc.inode_mgr.is_unlinked_file(old_ino));
    assert!(!svc.inode_mgr.is_unlinked_file(created2.attr.ino));
}

/// an unlinked `.torrent` is NOT re-persisted on release —
/// the torrent was already removed from the DB by `unlink`, so
/// `release` just destroys the buffered inode.
#[test]
fn unlinked_torrent_not_repersisted_on_release() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "repersist.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_bytes())
        .expect("write");
    svc.unlink(METADATA_INO, "repersist.torrent")
        .expect("unlink");
    assert!(svc.inode_mgr.is_unlinked_file(ino));
    // release must NOT spawn a background add_torrent for an unlinked
    // file — processing_torrents stays empty.
    svc.release(fh).expect("release");
    assert!(svc.processing_torrents.lock().unwrap().is_empty());
    // Inode destroyed on last release.
    assert!(!svc.inode_mgr.inodes.contains_key(&ino));
}

/// a fast `cp` immediately followed by `rm` must not leave an
/// orphaned DB row. `unlink` waits (bounded) for the detached
/// `add_torrent` (spawned by `release`) to settle before calling
/// `remove_torrent`, so the row the add just landed is found and deleted
/// instead of surviving as a ghost `data/` entry with no metadata/.
#[test]
fn unlink_waits_for_pending_add_then_removes_row() {
    let mut svc = service_with_db();

    let key = ("".to_string(), "foo.torrent".to_string());
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    let _ino = writable_file_ino(&mut svc, "foo.torrent");

    // Simulate the detached `add_torrent` thread: after a short delay it
    // lands the DB row, then clears the pending key (signalling unlink to
    // proceed). Without the pending-add wait, unlink would observe no row
    // yet, return `Ok(None)`, and this row would be orphaned.
    let db = svc.db.as_ref().unwrap().clone();
    let processing = svc.processing_torrents.clone();
    let cv = svc.processing_torrents_cv.clone();
    let key2 = key.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        {
            let mut db_guard = db.lock().unwrap();
            db_guard
                .insert_torrent("", "foo", "foo.torrent", 16, "hash-2967", 1)
                .expect("insert torrent");
        }
        processing.lock().unwrap().remove(&key2);
        cv.notify_one();
    });

    // unlink must block until the pending add settles, then find + delete
    // the freshly-inserted row.
    let removed = svc
        .unlink(METADATA_INO, "foo.torrent")
        .expect("unlink must succeed");
    assert!(removed.is_some(), "unlink must remove the landed DB row");

    // No orphan: the row is gone.
    let db_guard = svc.db.as_ref().unwrap().lock().unwrap();
    assert!(
        db_guard
            .get_torrent_by_filename_and_source_path("foo.torrent", "")
            .expect("db query")
            .is_none(),
        "torrent row must be removed, not left as a data/ orphan"
    );
}

/// if the pending add never settles (stuck), `unlink` must fail
/// cleanly (leaving the inode visible) instead of returning `Ok(None)` and
/// letting the eventual add land an orphaned row. Exercises the
/// injected-deadline path without hard-waiting the 5s production timeout.
#[test]
fn unlink_fails_cleanly_when_add_stays_pending() {
    let mut svc = service_with_db();
    let ino = writable_file_ino(&mut svc, "stuck.torrent");

    // Pending forever — no background thread will clear it.
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(("".to_string(), "stuck.torrent".to_string()), ());

    let started = std::time::Instant::now();
    let result = svc.unlink_with_pending_timeout(
        METADATA_INO,
        "stuck.torrent",
        Duration::from_millis(100),
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timeout must honor the injected deadline, took {:?}",
        started.elapsed()
    );
    assert!(
        result.is_err(),
        "unlink over a stuck pending add must fail, not orphan"
    );

    // Clean failure: the inode is untouched and still visible under
    // metadata/, so the user can retry once the add settles.
    assert!(!svc.inode_mgr.is_unlinked_file(ino));
    assert!(svc.inode_mgr.inodes.contains_key(&ino));
}

/// a directory whose only remaining
/// child is an unlinked-but-still-open file must be removable — POSIX
/// treats "only unlinked-but-open files" as empty. Before the fix,
/// `rmdir` saw the lingering unlinked `File` inode as a child and
/// wrongly returned `ENOTEMPTY`.
#[test]
fn rmdir_succeeds_after_unlink_while_open() {
    let mut svc = bare_service();
    // Create a subdirectory under metadata/ and a .torrent inside it.
    let dir = svc.mkdir(METADATA_INO, "sub").expect("mkdir sub").ino;
    let created = svc.create(dir, "x.torrent").expect("create");
    let _fh = created.fh;
    // Unlink the file while its handle is open — inode lingers (unlinked).
    svc.unlink(dir, "x.torrent").expect("unlink");
    assert!(svc.inode_mgr.is_unlinked_file(created.attr.ino));
    assert!(svc.inode_mgr.inodes.contains_key(&created.attr.ino));
    // The directory now has no *visible* children; rmdir must succeed.
    svc.rmdir(METADATA_INO, "sub")
        .expect("rmdir after unlink-while-open");
    assert!(!svc.inode_mgr.inodes.contains_key(&dir));
}

/// the L1 range cache is bounded by
/// `MAX_L1_ENTRIES`.  When full, inserting a new entry clears the
/// cache so memory does not grow unboundedly.
#[test]
fn l1_cache_evicts_when_full() {
    let svc = bare_service();
    let payload = vec![0xABu8; 4096];
    let info = TorrentInfo::from_bytes(minimal_torrent_bytes()).expect("parse");
    for i in 0..MAX_L1_ENTRIES {
        insert_l1_range(&svc.torrent_data_cache, 1, i as u64, &payload, &info, 0);
    }
    assert_eq!(svc.torrent_data_cache.lock().unwrap().len(), MAX_L1_ENTRIES);
    // One more insert triggers eviction.
    let payload = vec![0xCDu8; 4096];
    insert_l1_range(&svc.torrent_data_cache, 1, 999, &payload, &info, 0);
    let cache = svc.torrent_data_cache.lock().unwrap();
    assert_eq!(
        cache.len(),
        1,
        "cache should have been cleared and now hold only the new entry"
    );
    assert!(cache.contains_key("1:999:4096"));
}

/// L1 cache keys include the actual returned length so a
/// read with a different size at the same offset does not collide.
#[test]
fn l1_cache_key_includes_size() {
    let svc = bare_service();
    let small = vec![0u8; 4096];
    let large = vec![0u8; 131072];
    let info = TorrentInfo::from_bytes(minimal_torrent_bytes()).expect("parse");
    insert_l1_range(&svc.torrent_data_cache, 42, 0, &small, &info, 0);
    insert_l1_range(&svc.torrent_data_cache, 42, 0, &large, &info, 0);
    let cache = svc.torrent_data_cache.lock().unwrap();
    assert!(cache.contains_key("42:0:4096"));
    assert!(cache.contains_key("42:0:131072"));
    // Both entries coexist — no truncation.
    assert_eq!(cache.len(), 2);
}

/// An empty result never enters L1, and the key records the bytes actually
/// returned so a short prefix cannot satisfy a longer request (C-4.1.8).
#[test]
fn insert_l1_range_skips_empty_and_keys_by_actual_length() {
    let svc = bare_service();
    let info = TorrentInfo::from_bytes(minimal_torrent_bytes()).expect("parse");
    insert_l1_range(&svc.torrent_data_cache, 7, 4, &[], &info, 0);
    assert!(svc.torrent_data_cache.lock().unwrap().is_empty());

    insert_l1_range(&svc.torrent_data_cache, 7, 4, b"abc", &info, 0);
    let cache = svc.torrent_data_cache.lock().unwrap();
    assert_eq!(
        cache.get("7:4:3").map(|e| e.data.as_slice()),
        Some(&b"abc"[..])
    );
    assert!(
        !cache.contains_key("7:4:8"),
        "a short prefix must not answer a request for more bytes"
    );
}

/// The inserted entry carries the pieces that served the range, so an L1
/// hit can apply C-5.1.4 access accounting without re-reading metadata.
#[test]
fn l1_entry_attributes_the_pieces_that_served_the_range() {
    let svc = bare_service();
    let info = TorrentInfo::from_bytes(minimal_torrent_bytes()).expect("parse");
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    insert_l1_range(&svc.torrent_data_cache, 42, 8, &[1, 2, 3, 4], &info, 0);
    let cache = svc.torrent_data_cache.lock().unwrap();
    let entry = cache.get("42:8:4").expect("entry inserted");
    assert_eq!(entry.info_hash, info_hash);
    assert_eq!(entry.pieces, vec![0], "the 16-byte file spans piece 0");
    assert_eq!(entry.data, vec![1, 2, 3, 4]);
}

/// An L1 hit increments the access records of the pieces it was served
/// by (C-5.1.4) and skips records that are no longer available, whose
/// `record_access` would count as misses.
#[test]
fn l1_hit_records_access_for_available_pieces_only() {
    let hash = "0123456789abcdef0123456789abcdef01234567";
    let temp_dir = tempfile::tempdir().unwrap();
    let mut cache = CacheManager::new(temp_dir.path(), 1024 * 1024).unwrap();
    let available_key = PieceStore::piece_key(hash, 0);
    let missing_key = PieceStore::piece_key(hash, 1);
    cache.add_piece(&available_key, 1024).unwrap();
    // Incomplete: registered but not verified, so `is_piece_available`
    // is false.
    cache.ensure_piece_dir(&missing_key).unwrap();
    cache.register_incomplete_piece(&missing_key, 1024).unwrap();
    let misses_before = cache.miss_count;

    let entry = L1RangeEntry {
        data: vec![1, 2, 3, 4],
        info_hash: hash.to_string(),
        pieces: vec![0, 1],
    };
    let cache = Arc::new(Mutex::new(cache));
    record_l1_hit_access(Some(cache.clone()), &entry);

    let cache = cache.lock().unwrap();
    assert_eq!(
        cache.piece_hit_count(&available_key),
        1,
        "an L1-served read counts as an access of the piece that served it"
    );
    assert_eq!(
        cache.piece_hit_count(&missing_key),
        0,
        "an unavailable record must not gain a hit"
    );
    assert_eq!(
        cache.miss_count, misses_before,
        "skipping an unavailable record must not count as a cache miss"
    );
}

/// A publication failure on a serving piece makes an L1 entry stale
/// (C-4.1.8): `has_publish_failure` reports it, and an unrelated piece's
/// record does not.
#[test]
fn l1_entry_reports_publish_failure_on_its_serving_pieces() {
    let hash = "f00d000000000000000000000000000000000000";
    let entry = L1RangeEntry {
        data: vec![0u8; 4096],
        info_hash: hash.to_string(),
        pieces: vec![1, 2],
    };
    assert!(!entry.has_publish_failure());

    libtorrent_sys::fault::mark_piece_publish_failed(hash, 2);
    assert!(
        entry.has_publish_failure(),
        "a failed serving piece must be reported"
    );
    let other = L1RangeEntry {
        data: vec![0u8; 4096],
        info_hash: hash.to_string(),
        pieces: vec![0, 1],
    };
    assert!(!other.has_publish_failure());

    libtorrent_sys::fault::clear_piece_publish_failed(hash, 2);
    assert!(!entry.has_publish_failure());
}

/// `read_data` drops an L1 entry whose serving piece has a publication
/// failure and re-judges the read through the L2/deferred path, which
/// applies C-5.5.4/C-5.5.7 (C-4.1.8).
#[test]
fn read_data_drops_l1_entry_whose_piece_failed_to_publish() {
    let mut svc = bare_service();
    let torrent_bytes = minimal_torrent_named("l1-failed-piece");
    let info = TorrentInfo::from_bytes(torrent_bytes).expect("parse");
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    insert_l1_range(&svc.torrent_data_cache, 42, 8, &[1, 2, 3, 4], &info, 0);
    assert!(svc
        .torrent_data_cache
        .lock()
        .unwrap()
        .contains_key("42:8:4"));

    libtorrent_sys::fault::mark_piece_publish_failed(&info_hash, 0);
    let out = svc.read_data(1, 42, test_identity(0, 1), 8, 4);
    libtorrent_sys::fault::clear_piece_publish_failed(&info_hash, 0);

    match out {
        Err(e) => assert!(
            matches!(e, FsError::Internal(_)),
            "the stale entry must fall through to the missing-download-manager path"
        ),
        Ok(_) => panic!("a publish-failed serving piece must not be served from L1"),
    }
    assert!(
        !svc.torrent_data_cache
            .lock()
            .unwrap()
            .contains_key("42:8:4"),
        "the stale L1 entry must be dropped"
    );
}

#[test]
fn test_non_ascii_filenames_db_round_trip() {
    // Verify that multi-file torrents with non-ASCII (UTF-8)
    // file names can be inserted, retrieved, and looked up by name
    // through the DB — the same path FUSE lookup/readdir uses.
    let name = "测试种子".as_bytes();
    let file1 = "你好.txt".as_bytes().to_vec();
    let file2 = "世界.txt".as_bytes().to_vec();
    let torrent_bytes = crate::infrastructure::metadata::build_multifile_torrent(
        name,
        &[(file1, 16), (file2, 16)],
        16,
    );
    let info = TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent");
    let metadata = info.metadata().expect("get metadata");
    let info_hash_hex = hex::encode(metadata.info_hash);

    let dir = tempfile::TempDir::new().unwrap();
    let mut db = Database::open(&dir.path().join("test.db")).unwrap();

    let file_entries: Vec<FileEntry> = metadata
        .files
        .iter()
        .map(|f| FileEntry {
            path: f.path.clone(),
            size: f.size as i64,
        })
        .collect();

    let result = db
        .insert_torrent_with_files(
            "",
            &metadata.name,
            "test.torrent",
            metadata.total_size as i64,
            &info_hash_hex,
            metadata.num_files as i64,
            &file_entries,
        )
        .expect("insert");
    let torrent_id = match result {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("expected insertion"),
    };

    // Root directory = torrent name (first component of file_path).
    let root_dirs = db
        .get_torrent_directories_by_parent(None, torrent_id)
        .expect("get root dirs");
    assert_eq!(root_dirs.len(), 1);
    assert_eq!(root_dirs[0].name, "测试种子");

    // Files under the root directory.
    let dir_files = db
        .get_files_in_directory(root_dirs[0].id)
        .expect("get dir files");
    assert_eq!(dir_files.len(), 2);
    assert_eq!(dir_files[0].name, "你好.txt");
    assert_eq!(dir_files[1].name, "世界.txt");

    // Simulate FUSE lookup: find a file by name in the directory.
    let found = dir_files.iter().find(|f| f.name == "你好.txt");
    assert!(found.is_some(), "lookup should find 你好.txt");

    // The read path maps file_id → file_index via `files.iter().position`,
    // where `files` comes from `get_files_by_torrent_id` (ordered by `id`).
    // This must match libtorrent's `info.files()` order — a divergence
    // would use the wrong file_index → wrong piece range → EIO. Both DB
    // insertion (`insert_torrent_with_files`) and `info.files()` iterate
    // the file list in the same order.
    let all_files = db
        .get_files_by_torrent_id(torrent_id)
        .expect("get all files");
    let info_files = info.files().expect("get libtorrent files");
    assert_eq!(all_files.len(), info_files.len());
    for (db_idx, db_file) in all_files.iter().enumerate() {
        // Each DB file's `path` must match the corresponding
        // libtorrent file's path at the same index.
        assert_eq!(
            db_file.path, info_files[db_idx].path,
            "DB file at index {} (id={}, name={:?}) has path {:?} \
             but libtorrent file at index {} has path {:?} — \
             ordering mismatch would cause wrong file_index in reads",
            db_idx, db_file.id, db_file.name, db_file.path, db_idx, info_files[db_idx].path,
        );
    }
    // Two calls must return the same order (stability).
    let all_files_2 = db
        .get_files_by_torrent_id(torrent_id)
        .expect("get all files (2nd call)");
    let ids_1: Vec<i64> = all_files.iter().map(|f| f.id).collect();
    let ids_2: Vec<i64> = all_files_2.iter().map(|f| f.id).collect();
    assert_eq!(ids_1, ids_2, "DB file ordering must be stable across calls");
}

#[test]
fn test_non_utf8_filenames_db_round_trip() {
    // Non-UTF-8 (e.g. GBK) file names are sanitized by
    // libtorrent to '_' before reaching Rust.  The sanitized names
    // are valid UTF-8 and can be stored/retrieved from the DB.
    let name: &[u8] = b"\xb2\xe2\xca\xd4"; // 测试 in GBK
    let file1: &[u8] = b"\xc4\xe3\xba\xc3.txt"; // 你好.txt in GBK
    let file2: &[u8] = b"\xca\xc0\xbd\xe7.txt"; // 世界.txt in GBK
    let torrent_bytes = crate::infrastructure::metadata::build_multifile_torrent(
        name,
        &[(file1.to_vec(), 16), (file2.to_vec(), 16)],
        16,
    );
    let info = TorrentInfo::from_bytes(torrent_bytes).expect("parse torrent");
    let metadata = info.metadata().expect("get metadata");

    // Sanitized names must be valid UTF-8 for SQLite TEXT storage.
    for f in &metadata.files {
        assert!(
            std::str::from_utf8(f.path.as_bytes()).is_ok(),
            "sanitized path must be valid UTF-8: {:?}",
            f.path
        );
    }

    let info_hash_hex = hex::encode(metadata.info_hash);
    let dir = tempfile::TempDir::new().unwrap();
    let mut db = Database::open(&dir.path().join("test.db")).unwrap();

    let file_entries: Vec<FileEntry> = metadata
        .files
        .iter()
        .map(|f| FileEntry {
            path: f.path.clone(),
            size: f.size as i64,
        })
        .collect();

    let result = db
        .insert_torrent_with_files(
            "",
            &metadata.name,
            "test.torrent",
            metadata.total_size as i64,
            &info_hash_hex,
            metadata.num_files as i64,
            &file_entries,
        )
        .expect("insert");
    let torrent_id = match result {
        InsertTorrentResult::Inserted(id) => id,
        _ => panic!("expected insertion"),
    };

    // Verify files are retrievable.
    let all_files = db.get_files_by_torrent_id(torrent_id).expect("get files");
    assert_eq!(all_files.len(), 2);
}

/// `guard_empty_read` must reject empty data for a non-zero
/// `size` with `FsError::NoPeers` (→ ENODATA), preventing the silent
/// 0-byte EOF that `read_data`'s sync path would otherwise produce.
#[test]
fn sync_empty_data_guard_maps_to_no_peers() {
    // Empty data, non-zero size → error.
    let err = guard_empty_read(&[], 4096).unwrap_err();
    assert!(matches!(err, FsError::NoPeers(_)));
}
/// when `pieces_on_disk` reports the range as on-disk but
/// `read_file_range` returns empty, `read_data` must defer to the download
/// engine (`Pending`) rather than fail immediately with ENODATA.  Reading
/// at `offset == file_size` makes `pieces_on_disk` short-circuit to `true`
/// (empty range) and the engine return `Ok(Vec::new())` immediately, so the
/// sync empty-read deferral is exercised without a live seeder.
#[test]
fn sync_empty_read_defers_to_download_path() {
    let torrent_bytes = minimal_torrent_bytes(); // single 16-byte file
    let info = TorrentInfo::from_bytes(torrent_bytes.clone()).expect("parse torrent");
    let info_hash = hex::encode(info.info_hash().expect("info hash"));
    let files = info.files().expect("files");

    let mut db = Database::open_in_memory().expect("in-memory db");
    let file_entries: Vec<FileEntry> = files
        .iter()
        .map(|f| FileEntry {
            path: f.path.clone(),
            size: f.size as i64,
        })
        .collect();
    let torrent_id = match db
        .insert_torrent_with_files(
            "src",
            "foo",
            "foo.torrent",
            16,
            &info_hash,
            1,
            &file_entries,
        )
        .expect("insert torrent")
    {
        InsertTorrentResult::Inserted(id) => id,
        other => panic!("unexpected insert result: {:?}", other),
    };
    db.set_torrent_data(torrent_id, &torrent_bytes)
        .expect("set torrent data");
    let db_arc = Arc::new(Mutex::new(db));
    let file_id = db_arc
        .lock()
        .unwrap()
        .get_files_by_torrent_id(torrent_id)
        .expect("get files")[0]
        .id;

    let cache_dir = tempfile::TempDir::new().expect("cache dir");
    let config = TorrentfsConfig::default_config();
    let download_service =
        Arc::new(DownloadService::new(cache_dir.path(), &config).expect("download service"));

    let metrics = Arc::new(Metrics::new());
    let torrent_service = TorrentService::new(db_arc.clone(), Some(download_service.clone()));
    let content_versions = torrent_service.content_versions();
    let inode_mgr = InodeManager::new(Duration::from_secs(0));
    let namespace = NamespaceState::new(inode_mgr.inodes.revision());
    let mut svc = FsService {
        inode_mgr,
        db: Some(db_arc.clone()),
        torrent_service: Some(torrent_service),
        processing_torrents: Arc::new(Mutex::new(HashMap::new())),
        persist_errors: Arc::new(Mutex::new(HashMap::new())),
        processing_torrents_cv: Arc::new(Condvar::new()),
        download_service: Some(download_service),
        torrent_data_cache: Arc::new(Mutex::new(HashMap::new())),
        torrent_info_cache: Arc::new(Mutex::new(HashMap::new())),
        listen_addr: String::new(),
        metrics,
        notifier: Arc::new(OnceLock::new()),
        data_readdir_cache: None,
        namespace,
        cancelled_reads: Arc::new(Mutex::new(Vec::new())),
        content_versions,
        read_cancel_sink: Arc::new(OnceLock::new()),
        buffered_torrents: HashMap::new(),
        open_rejected: HashSet::new(),
        rejected_metadata: Vec::new(),
    };

    // `offset == file_size` (16) → `pieces_on_disk` says "empty range"
    // (true) and `read_file_range` returns empty → defer, not error.
    svc.ensure_file_identities(torrent_id);
    let identity = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .prepared_file_identity(torrent_id, file_id)
        .expect("source identities are prepared on insert");
    let outcome = svc
        .read_data(torrent_id, file_id, identity, 16, 1)
        .expect("read_data must succeed");
    assert!(
        matches!(outcome, ReadOutcome::Pending { .. }),
        "sync empty read must defer to the download path (Pending), not error"
    );
}

/// `guard_empty_read` must pass through non-empty data and
/// zero-size reads without error.
#[test]
fn sync_empty_data_guard_passes_nonempty_and_zero_size() {
    // Non-empty data, non-zero size → ok.
    assert!(guard_empty_read(b"data", 4).is_ok());
    // Empty data, zero size → ok (legitimate EOF).
    assert!(guard_empty_read(&[], 0).is_ok());
}

/// `split_data_dir_parent` maps a top-level source-path to
/// `DATA_INO` and a nested path to its parent's `SourcePathDir` inode.
#[test]
fn split_data_dir_parent_maps_correctly() {
    // Top-level: parent is data/ root.
    let (parent, name) = FsService::split_data_dir_parent("cat-a");
    assert_eq!(parent, DATA_INO);
    assert_eq!(name, "cat-a");

    // Nested: parent is the SourcePathDir inode of the parent path.
    let (parent, name) = FsService::split_data_dir_parent("cat-a/sub");
    assert_eq!(parent, InodeManager::make_source_path_dir_ino("cat-a"));
    assert_eq!(name, "sub");

    // Deeply nested.
    let (parent, name) = FsService::split_data_dir_parent("a/b/c");
    assert_eq!(parent, InodeManager::make_source_path_dir_ino("a/b"));
    assert_eq!(name, "c");
}

/// `inval_data_entry` is a no-op when no `Notifier` is wired
/// (the test/constructor path — `OnceLock` is empty).  The call must
/// not panic.
#[test]
fn inval_data_entry_noop_without_notifier() {
    let svc = bare_service();
    // No notifier set — this must be a silent no-op.
    svc.inval_data_entry(DATA_INO, "foo.torrent");
}

/// Records every kernel dentry invalidation the service issues, so tests
/// can assert which `data/` entry a daemon-side removal drops.
#[derive(Default)]
struct RecordingInvalidator {
    calls: Mutex<Vec<RecordedInvalidation>>,
}

struct RecordedInvalidation {
    parent: u64,
    name: String,
    thread: std::thread::ThreadId,
}

impl RecordingInvalidator {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn calls(&self) -> Vec<(u64, String)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| (call.parent, call.name.clone()))
            .collect()
    }

    /// Thread that issued the invalidation for `(parent, name)`.
    fn thread_of(&self, parent: u64, name: &str) -> Option<std::thread::ThreadId> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .find(|call| call.parent == parent && call.name == name)
            .map(|call| call.thread)
    }
}

impl EntryInvalidator for RecordingInvalidator {
    fn inval_entry(&self, parent: u64, name: &OsStr) -> std::io::Result<()> {
        self.calls.lock().unwrap().push(RecordedInvalidation {
            parent,
            name: name.to_string_lossy().into_owned(),
            thread: std::thread::current().id(),
        });
        Ok(())
    }
}

/// A directory rename must invalidate the OLD projection entry under the
/// old parent, so `data/<old>` stops resolving at once.  Renaming to a
/// different parent must still target that old parent, and the destination
/// name must never be the invalidation target.
#[test]
fn rename_dir_invalidates_the_old_projection_entry() {
    let mut svc = bare_service();
    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();

    let a = svc.mkdir(METADATA_INO, "a").expect("mkdir a").ino;
    svc.mkdir(a, "tree").expect("mkdir a/tree");
    let b = svc.mkdir(METADATA_INO, "b").expect("mkdir b").ino;

    // Cross-parent rename: `a/tree` -> `b/sub`.
    svc.rename(a, "tree", b, "sub")
        .expect("rename a/tree -> b/sub");
    assert_eq!(
        recorder.calls(),
        vec![(
            InodeManager::make_source_path_dir_ino("a"),
            "tree".to_string()
        )],
        "the old parent's `tree` entry must be the invalidation target"
    );

    // Root-level rename: `b/sub` -> `moved`.
    svc.rename(b, "sub", METADATA_INO, "moved")
        .expect("rename b/sub -> moved");
    assert_eq!(
        recorder.calls(),
        vec![
            (
                InodeManager::make_source_path_dir_ino("a"),
                "tree".to_string()
            ),
            (
                InodeManager::make_source_path_dir_ino("b"),
                "sub".to_string()
            ),
        ],
        "moving a nested directory to the root invalidates it under its old parent"
    );

    // A directory already at the root is invalidated under `data/`.
    svc.mkdir(METADATA_INO, "top").expect("mkdir top");
    svc.rename(METADATA_INO, "top", METADATA_INO, "top2")
        .expect("rename top -> top2");
    assert_eq!(
        recorder.calls(),
        vec![
            (
                InodeManager::make_source_path_dir_ino("a"),
                "tree".to_string()
            ),
            (
                InodeManager::make_source_path_dir_ino("b"),
                "sub".to_string()
            ),
            (DATA_INO, "top".to_string()),
        ],
        "a root-level rename must invalidate the old name under data/"
    );
}

/// An overwrite whose close lands while the previous content is still
/// being persisted must not be dropped. `release` waits for the in-flight
/// add to settle and then persists the new bytes; before the fix it
/// returned early, leaving the OLD bytes in the database while
/// `metadata/` already showed the new torrent.
#[test]
fn release_overwrite_waits_for_in_flight_add_then_persists() {
    let mut svc = service_with_db();
    let key = ("".to_string(), "race.torrent".to_string());

    // The first close's detached persist is still running.
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    let (ino, fh) = create_torrent_file(&mut svc, "race.torrent");
    let bytes = minimal_torrent_named("second");
    svc.write_owned(ino, 0, &bytes).expect("write");

    // The in-flight add settles shortly after the second close starts
    // waiting on the pending key.
    let processing = svc.processing_torrents.clone();
    let cv = svc.processing_torrents_cv.clone();
    let settle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        processing.lock().unwrap().remove(&key);
        cv.notify_one();
    });

    svc.release(fh)
        .expect("release must persist the new bytes after the wait");
    settle.join().expect("settle thread");
    wait_for_processing_empty(&svc);

    let db = svc.db.as_ref().unwrap().lock().unwrap();
    let row = db
        .get_torrent_by_filename_and_source_path("race.torrent", "")
        .unwrap()
        .expect("the overwrite must have persisted a row");
    assert_eq!(
        row.torrent_data.as_deref(),
        Some(bytes.as_slice()),
        "the database must hold the second close's bytes, not the first's"
    );
}

/// An overwrite must evict the cached projection inodes of the replaced
/// content: otherwise an inode the kernel already holds keeps reporting
/// the old file tree (name, size, children) after the database moved on.
#[test]
fn release_overwrite_evicts_the_old_projection_inodes() {
    let mut svc = service_with_db();

    let (ino, fh) = create_torrent_file(&mut svc, "swap.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_named("first"))
        .expect("prime write");
    svc.release(fh).expect("prime release");
    wait_for_processing_empty(&svc);

    // Warm `data/` with the first content's root and file inodes.
    let old_root = svc
        .lookup(DATA_INO, "swap.torrent")
        .expect("lookup")
        .expect("the first content must project");
    let old_file = svc
        .lookup(old_root.ino, "first")
        .expect("lookup")
        .expect("the single-file torrent projects its content name");
    assert!(svc.inode_mgr.data_inodes.contains_key(&old_file.ino));

    // The replacement must also invalidate the kernel's dentry for the
    // torrent root, otherwise the old attrs stay cached for the TTL.
    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();

    // Overwrite with a torrent whose content name differs.
    let replacement = minimal_torrent_named("second");
    let fh = svc.open(ino).expect("reopen").fh;
    svc.setattr(ino, Some(0)).expect("truncate");
    svc.write_owned(ino, 0, &replacement)
        .expect("overwrite write");
    svc.release(fh).expect("overwrite release");
    wait_for_processing_empty(&svc);

    // The next dispatch-facing call drains the queued eviction.
    let new_root = svc
        .lookup(DATA_INO, "swap.torrent")
        .expect("lookup")
        .expect("the replacement must project");

    assert!(
        !svc.inode_mgr.data_inodes.contains_key(&old_file.ino),
        "the replaced content's file inode must be evicted"
    );
    // The source row id is unchanged by an overwrite, so the root inode is
    // stable — it must be re-resolved, not keep the replaced content's
    // metadata.
    match svc.inode_mgr.data_inodes.get(&new_root.ino) {
        Some(DataInode::TorrentRoot { name, .. }) => assert_eq!(
            name, "second",
            "the root inode must be re-resolved to the replacement's content"
        ),
        other => panic!("expected a cached TorrentRoot, got {other:?}"),
    }
    // The dentry invalidation is issued by the persist thread after it
    // clears the pending key, so wait for it instead of assuming it landed
    // before `wait_for_processing_empty` returned.
    let pending_ino = InodeManager::make_pending_torrent_ino("", "swap.torrent");
    let expected = vec![
        (DATA_INO, "swap.torrent".to_string()),
        (old_root.ino, "first".to_string()),
        (old_root.ino, "second".to_string()),
        (pending_ino, "first".to_string()),
        (pending_ino, "second".to_string()),
    ];
    assert_eq!(
        wait_for_invalidations(&recorder, expected.len()),
        expected,
        "the overwrite must drop the kernel's cached root dentry and both \
         contents' root entries, under the landed and the pending root id"
    );
    assert!(
        svc.lookup(new_root.ino, "second")
            .expect("lookup")
            .is_some(),
        "the projection must serve the replacement's content name"
    );
    assert!(
        svc.lookup(new_root.ino, "first").expect("lookup").is_none(),
        "the replaced content's name must no longer resolve"
    );
}

/// Regression for the overwrite that leaves the replaced content's entry
/// resolvable on a mount that never lists the seed root: the persist thread
/// must invalidate every root-level name of the replaced and the landed
/// content, not just the seed root's own name.
#[test]
fn overwrite_without_readdir_invalidates_the_replaced_root_entries() {
    let mut svc = service_with_db();

    let (ino, fh) = create_torrent_file(&mut svc, "swap.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_named("old.bin"))
        .expect("prime write");
    svc.release(fh).expect("prime release");
    wait_for_processing_empty(&svc);

    // What a client that browsed the seed root holds when it overwrites.
    let root = svc
        .lookup(DATA_INO, "swap.torrent")
        .expect("lookup")
        .expect("the first content must project");
    assert!(svc.lookup(root.ino, "old.bin").expect("lookup").is_some());

    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();

    let fh = svc.open(ino).expect("reopen").fh;
    svc.setattr(ino, Some(0)).expect("truncate");
    svc.write_owned(ino, 0, &minimal_torrent_named("new.bin"))
        .expect("overwrite write");
    svc.release(fh).expect("overwrite release");
    wait_for_processing_empty(&svc);

    // No readdir happens in this test: the drain runs from the next
    // lookup, exactly as on a mount that only ever resolves by name.
    let pending_ino = InodeManager::make_pending_torrent_ino("", "swap.torrent");
    let expected = vec![
        (DATA_INO, "swap.torrent".to_string()),
        (root.ino, "old.bin".to_string()),
        (root.ino, "new.bin".to_string()),
        (pending_ino, "old.bin".to_string()),
        (pending_ino, "new.bin".to_string()),
    ];
    assert_eq!(
        wait_for_invalidations(&recorder, expected.len()),
        expected,
        "each replaced root entry must be dropped from the kernel cache"
    );

    let after = svc
        .lookup(DATA_INO, "swap.torrent")
        .expect("lookup")
        .expect("the replacement must project");
    assert!(
        svc.lookup(after.ino, "old.bin").expect("lookup").is_none(),
        "the replaced entry must not resolve without a readdir"
    );
    assert!(
        svc.lookup(after.ino, "new.bin").expect("lookup").is_some(),
        "the replacement's entry must resolve without a readdir"
    );
}

/// The temporary projection of a landed source must not survive on the
/// daemon side until some listing happens to observe the row: the drain
/// evicts its children and promotes the pending root onto the row, so a
/// kernel-held pending inode still resolves the landed content.
#[test]
fn drain_drops_the_temporary_projection_without_a_readdir() {
    let mut svc = service_with_db();

    let bytes = minimal_torrent_named("seed.txt");
    let (ino, _fh) = create_torrent_file(&mut svc, "race.torrent");
    svc.write_owned(ino, 0, &bytes).expect("write");
    let key = ("".to_string(), "race.torrent".to_string());
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    // A client resolves the seed root while the add is in flight.
    let pending_root = svc
        .lookup(DATA_INO, "race.torrent")
        .expect("lookup")
        .expect("pending projection")
        .ino;
    assert_eq!(
        pending_root,
        InodeManager::make_pending_torrent_ino("", "race.torrent")
    );
    let pending_child = svc
        .lookup(pending_root, "seed.txt")
        .expect("pending child lookup")
        .expect("the bencode tree exposes the entry")
        .ino;
    assert!(matches!(
        svc.inode_mgr.data_inodes.get(&pending_child),
        Some(DataInode::TorrentFile { torrent_id: 0, .. })
    ));

    // The detached persist lands and queues the eviction; the persist
    // thread is the only one that notifies, so the queue is all the
    // dispatch side gets.
    drop(
        svc.torrent_service
            .as_ref()
            .unwrap()
            .persist_torrent(&bytes, "", "race.torrent")
            .expect("persist"),
    );
    svc.namespace.queue_projection_eviction(key);
    svc.processing_torrents.lock().unwrap().clear();

    // Any dispatch request drains; this one is not a readdir.
    svc.getattr(DATA_INO).expect("getattr");

    assert!(
        !svc.inode_mgr.data_inodes.contains_key(&pending_child),
        "the temporary child entry must be evicted once the row lands"
    );
    match svc.inode_mgr.data_inodes.get(&pending_root) {
        Some(DataInode::TorrentRoot { torrent_id, .. }) => assert_ne!(
            *torrent_id, 0,
            "the pending root must be promoted onto the landed row"
        ),
        other => panic!("expected a promoted TorrentRoot, got {other:?}"),
    }
    assert!(
        svc.lookup(pending_root, "seed.txt")
            .expect("child lookup through the promoted root")
            .is_some(),
        "a kernel-held pending root must keep resolving through the row"
    );
    assert!(
        svc.lookup(pending_root, "gone.bin")
            .expect("lookup")
            .is_none(),
        "the promoted root must not invent entries the row lacks"
    );
    let row_root = svc
        .lookup(DATA_INO, "race.torrent")
        .expect("row-backed lookup")
        .expect("the row must project");
    assert_ne!(
        row_root.ino, pending_root,
        "the row-backed root keeps its own inode id"
    );
}

/// A torrent row id outside the addressable band must never be encoded
/// into another namespace (a `.stats` inode or a source-path directory):
/// lookup fails with an I/O error and the listing refuses the entry.
#[test]
fn data_lookup_rejects_unaddressable_torrent_row_id() {
    let db = Database::open_in_memory().expect("in-memory db");
    db.conn
        .execute_batch(
            "INSERT INTO torrents
                     (id, info_hash, name, total_size, file_count, status)
                 VALUES (1000000, 'h-big', 'big', 16, 1, 'pending');
                 INSERT INTO torrent_sources
                     (id, torrent_id, source_path, filename)
                 VALUES (1000000, 1000000, '', 'big.torrent');",
        )
        .expect("seed an out-of-range row id");
    let mut svc = service_with_database(db);

    let err = svc
        .lookup(DATA_INO, "big.torrent")
        .expect_err("an unaddressable row id must not resolve");
    assert!(
        matches!(err, FsError::Internal(_)),
        "expected EIO-class error, got {err:?}"
    );
    assert!(
        !svc.inode_mgr.data_inodes.contains_key(&INVALID_INO),
        "the sentinel must not stay cached as a data inode"
    );

    let err = svc
        .readdir(DATA_INO, 0)
        .expect_err("a listing containing an unaddressable entry must fail");
    assert!(
        matches!(err, FsError::Internal(_)),
        "expected EIO-class error, got {err:?}"
    );
}

/// A lookup may already be walking through a pending-window root when the
/// persist lands and queues its eviction. The drain must keep that root
/// resolvable: its inode is hash-derived (the resolver cannot rebuild it
/// from the number), so dropping it turns the in-flight child lookup into
/// `ENOENT` — `data/<seed>.torrent` visible, its content missing. The drain
/// therefore promotes the pending root onto the landed row instead of
/// dropping it, which retires the temporary projection while the entry the
/// kernel holds keeps serving the row's tree.
#[test]
fn pending_root_keeps_resolving_children_after_the_eviction_drain() {
    let mut svc = service_with_db();
    let (ino, _fh) = create_torrent_file(&mut svc, "race.torrent");
    let bytes = minimal_torrent_named("seed.txt");
    svc.write_owned(ino, 0, &bytes).expect("write");

    let key = ("".to_string(), "race.torrent".to_string());
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert(key.clone(), ());

    let pending_root = svc
        .lookup(DATA_INO, "race.torrent")
        .expect("lookup")
        .expect("pending projection")
        .ino;
    assert_eq!(
        pending_root,
        InodeManager::make_pending_torrent_ino("", "race.torrent")
    );
    assert!(svc
        .lookup(pending_root, "seed.txt")
        .expect("pending child lookup")
        .is_some());

    // The detached persist lands.
    let persisted = svc
        .torrent_service
        .as_ref()
        .unwrap()
        .persist_torrent(&bytes, "", "race.torrent")
        .expect("persist");
    drop(persisted);
    svc.namespace.queue_projection_eviction(key);
    svc.processing_torrents.lock().unwrap().clear();

    let after = svc
        .lookup(pending_root, "seed.txt")
        .expect("child lookup after persist");
    assert!(
        after.is_some(),
        "the kernel's pending root inode must still resolve its child after the persist lands"
    );
    assert!(
        svc.inode_mgr.data_inodes.contains_key(&pending_root),
        "the drain must leave the kernel-held pending root cached"
    );

    // A path walk that starts at `data/` resolves the row-backed root and
    // still reaches the content.
    let db_root = svc
        .lookup(DATA_INO, "race.torrent")
        .expect("row-backed lookup")
        .expect("the persisted row must project");
    assert_ne!(db_root.ino, pending_root);
    assert!(svc
        .lookup(db_root.ino, "seed.txt")
        .expect("row-backed child lookup")
        .is_some());
}

/// The dispatch-side drain runs inside a request the kernel is holding the
/// parent directory's inode lock for; `FUSE_NOTIFY_INVAL_ENTRY` takes that
/// same lock, so notifying from here deadlocks the mount until the kernel
/// gives up. The dentry invalidation must come from the persist thread
/// instead (`release`), never from the drain.
#[test]
fn dispatch_drain_never_notifies_the_kernel() {
    let mut svc = service_with_db();
    let (ino, fh) = create_torrent_file(&mut svc, "deferred.torrent");
    svc.write_owned(ino, 0, &minimal_torrent_named("first"))
        .expect("write");
    svc.release(fh).expect("release");
    wait_for_processing_empty(&svc);

    let root = svc
        .lookup(DATA_INO, "deferred.torrent")
        .expect("lookup")
        .expect("projection");
    let child = svc
        .lookup(root.ino, "first")
        .expect("lookup")
        .expect("content");
    assert!(svc.inode_mgr.data_inodes.contains_key(&child.ino));

    // A row has landed for this key: the drain has real eviction work.
    let recorder = RecordingInvalidator::new();
    svc.notifier.set(Some(recorder.clone())).ok();
    svc.namespace
        .queue_projection_eviction(("".to_string(), "deferred.torrent".to_string()));

    // Run every dispatch entry point that drains the queue.
    svc.lookup(DATA_INO, "deferred.torrent").expect("lookup");
    svc.readdir(DATA_INO, 0).expect("readdir");
    svc.getattr(root.ino).expect("getattr");
    svc.open(root.ino).expect("open");

    assert!(
        !svc.inode_mgr.data_inodes.contains_key(&child.ino),
        "the drain must still evict the superseded child inode"
    );
    assert!(
        recorder.calls().is_empty(),
        "the dispatch-side drain must not issue FUSE notifications: {:?}",
        recorder.calls()
    );
}

/// After `release` moves the bytes into `buffered_torrents`, attributes and
/// lookup must report that authoritative length, not the empty inode
/// buffer. A non-empty `.torrent` reported as 0 bytes breaks `cp`/`stat`.
#[test]
fn parked_metadata_bytes_drive_getattr_and_lookup_sizes() {
    let mut svc = service_with_db();
    let bytes = minimal_torrent_bytes();
    let (ino, fh) = create_torrent_file(&mut svc, "sized.torrent");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.flush(ino).expect("flush");
    svc.release(fh).expect("release");
    wait_for_processing_empty(&svc);

    assert!(
        matches!(
            svc.inode_mgr.inodes.get(&ino),
            Some(InodeData::File { data, .. }) if data.is_empty()
        ),
        "release must leave the inode buffer empty (bytes moved to the Arc)"
    );
    assert!(
        svc.buffered_torrents.contains_key(&ino),
        "release must park the bytes as a shared handle"
    );

    assert_eq!(
        svc.getattr(ino).expect("getattr").size,
        bytes.len() as u64,
        "getattr must report the parked byte length, not zero"
    );
    let entry = svc
        .lookup(METADATA_INO, "sized.torrent")
        .expect("lookup")
        .expect("metadata child is visible");
    assert_eq!(
        entry.attr.size,
        bytes.len() as u64,
        "lookup must report the parked byte length, not zero"
    );
    assert_eq!(entry.ino, ino);
}

/// In the window between `release` parking the bytes and the DB row
/// landing, `data/` must parse the parked buffer: the declared torrent
/// name (C-3.1.3), the directory listing and by-name resolution all come
/// from it, not from the filename stem.
#[test]
fn pending_persist_uses_parked_bytes_for_name_listing_and_lookup() {
    let mut svc = service_with_db();
    let bytes = minimal_torrent_named("declared-name");
    let (ino, fh) = create_torrent_file(&mut svc, "paused.torrent");
    svc.write_owned(ino, 0, &bytes).expect("write");
    svc.flush(ino).expect("flush");

    // Freeze the exact state `release` leaves before its persist thread
    // finishes: inode buffer moved out, bytes parked, key in flight.
    let (name, _parent, data) = svc.take_buffered_file(ino).expect("buffer");
    svc.buffered_torrents.insert(ino, Arc::new(data));
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert((String::new(), name.clone()), ());
    let _ = fh;

    let root = svc
        .lookup(DATA_INO, "paused.torrent")
        .expect("pending root lookup")
        .expect("pending root is visible");
    match svc.inode_mgr.data_inodes.get(&root.ino) {
        Some(DataInode::TorrentRoot { name, .. }) => {
            assert_eq!(
                name, "declared-name",
                "C-3.1.3: the first-level name is the metadata declaration"
            );
        }
        other => panic!("expected a pending TorrentRoot, got {other:?}"),
    }

    // The `data/` entry keeps the metadata filename; the declared name is
    // the torrent's first-level entry (C-3.1.3) and must come from the
    // parked bytes below.
    let data_entries = svc.readdir(DATA_INO, 0).expect("data listing");
    assert!(
        data_entries
            .iter()
            .any(|entry| entry.name == "paused.torrent"),
        "the data/ directory lists the metadata filename: {data_entries:?}"
    );

    let children = svc.readdir(root.ino, 0).expect("pending torrent listing");
    assert!(
        children.iter().any(|entry| entry.name == "declared-name"),
        "the pending torrent tree must come from the parked bytes: {children:?}"
    );
    let child = svc
        .lookup(root.ino, "declared-name")
        .expect("pending by-name lookup")
        .expect("pending child resolves by its declared path");
    assert_eq!(child.attr.size, 16, "the bencode file size must survive");
}

/// A close that finds the previous persist still in flight must not lose
/// the new bytes: the timeout restores buffer ownership, keeps the
/// previously landed source, and a later close persists the new content
/// (C-2.5.5; the kernel drops RELEASE errors, so this cannot be an error
/// path that discards data).
#[test]
fn release_timeout_keeps_new_bytes_and_previous_row() {
    let mut svc = service_with_db();
    let first_bytes = minimal_torrent_named("alpha");
    let (ino, fh) = create_torrent_file(&mut svc, "retry.torrent");
    svc.write_owned(ino, 0, &first_bytes).expect("write");
    svc.flush(ino).expect("flush");
    svc.release(fh).expect("first release");
    wait_for_processing_empty(&svc);

    let row_bytes = |svc: &FsService| {
        svc.db
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .get_torrent_by_source_path("")
            .expect("read row")
            .and_then(|torrent| torrent.torrent_data)
    };
    assert_eq!(
        row_bytes(&svc).as_deref(),
        Some(first_bytes.as_slice()),
        "the first persist must have landed"
    );

    let entry = svc
        .lookup(METADATA_INO, "retry.torrent")
        .expect("lookup")
        .expect("persisted file");
    let second_bytes = minimal_torrent_named("bravo");
    let fh = svc.open(entry.ino).expect("open for overwrite").fh;
    svc.setattr(entry.ino, Some(0)).expect("truncate");
    svc.write_owned(entry.ino, 0, &second_bytes)
        .expect("overwrite");
    svc.flush(entry.ino).expect("flush");

    // Simulate the previous add still being in flight for this key.
    svc.processing_torrents
        .lock()
        .unwrap()
        .insert((String::new(), "retry.torrent".to_string()), ());
    let err = svc
        .release_with_pending_timeout(fh, Duration::from_millis(100))
        .expect_err("the injected pending add must time out");
    assert!(matches!(err, FsError::Internal(_)));

    assert_eq!(
        svc.buffered_torrent_bytes(entry.ino),
        Some(second_bytes.as_slice()),
        "a timeout must restore the new bytes, not drop them"
    );
    assert_eq!(
        row_bytes(&svc).as_deref(),
        Some(first_bytes.as_slice()),
        "the previous landed source must survive the timeout"
    );

    // Let the pending add settle and retry the close: the new content is
    // persisted, proving nothing was irrecoverably lost.
    svc.processing_torrents
        .lock()
        .unwrap()
        .remove(&(String::new(), "retry.torrent".to_string()));
    let fh = svc.open(entry.ino).expect("reopen after timeout").fh;
    // M-1: only an owning handle may deliver, so the retry writes the
    // recovered bytes again and closes.
    svc.write(entry.ino, fh, 0, &second_bytes)
        .expect("rewrite the recovered bytes");
    svc.flush_owned(entry.ino, fh).expect("retry flush");
    svc.release(fh).expect("retry release");
    wait_for_processing_empty(&svc);
    assert_eq!(
        row_bytes(&svc).as_deref(),
        Some(second_bytes.as_slice()),
        "the retried close must persist the recovered bytes"
    );
}

/// Repeated overwrite-renames destroy each destination inode; their parked
/// shared buffers must be reclaimed with the inode, or every overwrite
/// leaks one (up to 10 MiB) allocation.
#[test]
fn repeated_overwrite_rename_reclaims_destination_buffers() {
    let mut svc = service_with_db();
    let source_bytes = minimal_torrent_named("source");
    let (source_ino, source_fh) = create_torrent_file(&mut svc, "source.torrent");
    svc.write_owned(source_ino, 0, &source_bytes)
        .expect("source write");
    svc.flush(source_ino).expect("source flush");
    svc.release(source_fh).expect("source release");
    wait_for_processing_empty(&svc);

    let mut target_inos = Vec::new();
    let mut source_name = "source.torrent".to_string();
    for index in 0..5 {
        let name = format!("target-{index}.torrent");
        let (target_ino, target_fh) = create_torrent_file(&mut svc, &name);
        svc.write_owned(target_ino, 0, &minimal_torrent_named(&format!("t{index}")))
            .expect("target write");
        svc.flush(target_ino).expect("target flush");
        svc.release(target_fh).expect("target release");
        wait_for_processing_empty(&svc);
        assert!(
            svc.buffered_torrents.contains_key(&target_ino),
            "the destination buffer is parked before the rename"
        );
        target_inos.push(target_ino);

        svc.rename(METADATA_INO, &source_name, METADATA_INO, &name)
            .expect("overwrite rename");
        source_name = name.clone();
        assert!(
            !svc.inode_mgr.inodes.contains_key(&target_ino),
            "no open handle: the destination inode is destroyed immediately"
        );
        assert!(
            !svc.buffered_torrents.contains_key(&target_ino),
            "an immediately destroyed destination must not leak its buffer"
        );
    }

    let live: HashSet<u64> = svc.inode_mgr.inodes.keys().copied().collect();
    for ino in svc.buffered_torrents.keys() {
        assert!(
            live.contains(ino),
            "a parked buffer must belong to a live inode: {ino} is gone"
        );
    }
    assert_eq!(
        svc.buffered_torrents.len(),
        1,
        "only the surviving source buffer remains"
    );
    assert!(svc.buffered_torrents.contains_key(&source_ino));
}

/// C-2.1 / C-6.1: `getattr` gives each namespace its documented kind and
/// mode, sizes the virtual stats from its rendered content, and rejects an
/// unknown inode.
#[test]
fn getattr__classifies_each_namespace_and_rejects_unknown_inodes() {
    let mut svc = bare_service();

    for (ino, kind, perm) in [
        (ROOT_INO, FileKind::Directory, 0o555),
        (METADATA_INO, FileKind::Directory, 0o755),
        (DATA_INO, FileKind::Directory, 0o555),
    ] {
        let attr = svc.getattr(ino).expect("getattr directory");
        assert_eq!((attr.kind, attr.perm), (kind, perm), "inode {ino}");
    }
    let stats = svc.getattr(STATS_INO).expect("getattr root stats");
    assert_eq!((stats.kind, stats.perm), (FileKind::RegularFile, 0o444));
    assert!(stats.size > 0, "the root stats must have rendered content");

    let derived = InodeManager::make_stats_ino(DATA_INO);
    let derived_attr = svc.getattr(derived).expect("getattr derived stats");
    assert_eq!(
        (derived_attr.kind, derived_attr.perm),
        (FileKind::RegularFile, 0o444)
    );
    assert!(derived_attr.size > 0);
    assert!(matches!(svc.getattr(999_999_999), Err(FsError::NotFound)));
}

/// C-2.1: lookup resolves exactly the three root namespaces, and `.stats`
/// exists only where the stats namespace defines it.
#[test]
fn lookup__resolves_namespaces_and_their_own_stats_only() {
    let mut svc = bare_service();
    for (name, ino, kind) in [
        ("metadata", METADATA_INO, FileKind::Directory),
        ("data", DATA_INO, FileKind::Directory),
        (".stats", STATS_INO, FileKind::RegularFile),
    ] {
        let entry = svc
            .lookup(ROOT_INO, name)
            .expect("lookup root child")
            .unwrap_or_else(|| panic!("root is missing {name}"));
        assert_eq!((entry.ino, entry.attr.kind), (ino, kind), "{name}");
    }
    assert!(svc
        .lookup(ROOT_INO, "other")
        .expect("lookup other")
        .is_none());
    assert!(svc
        .lookup(METADATA_INO, "missing")
        .expect("lookup missing")
        .is_none());
    assert!(svc
        .lookup(METADATA_INO, ".stats")
        .expect("lookup metadata stats")
        .is_none());
    let stats = svc
        .lookup(DATA_INO, ".stats")
        .expect("lookup data stats")
        .expect("data/ must expose .stats");
    assert!(InodeManager::is_stats_ino(stats.ino));
    assert_eq!(stats.attr.kind, FileKind::RegularFile);
    assert_eq!(stats.attr.perm, 0o444);
}

/// C-2.4: `mknod` only accepts `.torrent` names in the writable metadata
/// namespace, reports a duplicate, and leaves the created file empty.
#[test]
fn mknod__rejects_data_namespace_and_bad_suffix_and_detects_duplicates() {
    let mut svc = bare_service();

    assert_eq!(
        svc.mknod(DATA_INO, "x.torrent").unwrap_err(),
        FsError::ReadOnlyFileSystem
    );
    assert_eq!(
        svc.mknod(METADATA_INO, "x.txt").unwrap_err(),
        FsError::InvalidArgument
    );
    let created = svc.mknod(METADATA_INO, "x.torrent").expect("mknod");
    assert_eq!(created.attr.kind, FileKind::RegularFile);
    assert_eq!(created.attr.perm, 0o444);
    assert_eq!(created.attr.size, 0);
    assert_eq!(
        svc.mknod(METADATA_INO, "x.torrent").unwrap_err(),
        FsError::AlreadyExists
    );
    let attr = svc.getattr(created.ino).expect("getattr created file");
    assert_eq!(
        (attr.kind, attr.perm, attr.size),
        (FileKind::RegularFile, 0o444, 0)
    );
}

/// C-6.1 / C-6.2: a torrent-root `.stats` renders that seed's own block,
/// while a derived stats inode with no matching torrent degrades instead
/// of inventing a torrent.
#[test]
fn read_stats__torrent_root_renders_that_torrent() {
    let mut svc = service_with_db();
    let files = vec![FileEntry {
        path: "seed/a.bin".to_string(),
        size: 4,
    }];
    {
        let mut db = svc.db.as_ref().unwrap().lock().unwrap();
        db.insert_torrent_with_files(
            "",
            "seed",
            "seed.torrent",
            4,
            "hash-stats-torrent",
            1,
            &files,
        )
        .unwrap();
    }
    let root = svc
        .lookup(DATA_INO, "seed.torrent")
        .expect("lookup torrent root")
        .expect("the torrent must project");
    let stats_ino = InodeManager::make_stats_ino(root.ino);
    let text =
        String::from_utf8_lossy(&svc.read_stats(StatsKind::StatsInode { ino: stats_ino }))
            .to_string();
    assert!(
        text.contains("seed"),
        "the seed must appear in its stats: {text}"
    );
    assert!(
        !text.contains("not found"),
        "an existing torrent must not render as missing: {text}"
    );

    let unknown = InodeManager::make_stats_ino(DATA_DIR_INO_BASE + 9_999);
    let text = String::from_utf8_lossy(&svc.read_stats(StatsKind::StatsInode { ino: unknown }))
        .to_string();
    assert!(
        text.contains("not available") || text.contains("not found"),
        "an unknown stats inode must degrade explicitly: {text}"
    );
}

/// The inode table's write interface owns cache invalidation, so callers no
/// longer invalidate the metadata index by hand. An insert, a same-count
/// rename and a removal must each be visible to the next lookup.
#[test]
fn inode_table_writes_invalidate_metadata_index_without_explicit_calls() {
    let mut svc = bare_service();
    assert!(svc.metadata_child(METADATA_INO, "sample.torrent").is_none());

    let ino = NEXT_INO.fetch_add(1, Ordering::SeqCst);
    svc.inode_mgr.inodes.insert(
        ino,
        InodeData::File {
            parent: METADATA_INO,
            name: "sample.torrent".to_string(),
            data: Vec::new(),
            unlinked: false,
        },
    );
    assert_eq!(
        svc.metadata_child(METADATA_INO, "sample.torrent"),
        Some(ino)
    );

    let Some(InodeData::File { name, .. }) = svc.inode_mgr.inodes.get_mut(&ino) else {
        panic!("sample inode must stay in the table");
    };
    *name = "renamed.torrent".to_string();
    assert!(svc.metadata_child(METADATA_INO, "sample.torrent").is_none());
    assert_eq!(
        svc.metadata_child(METADATA_INO, "renamed.torrent"),
        Some(ino)
    );

    svc.inode_mgr.inodes.remove(&ino);
    assert!(svc
        .metadata_child(METADATA_INO, "renamed.torrent")
        .is_none());
}
