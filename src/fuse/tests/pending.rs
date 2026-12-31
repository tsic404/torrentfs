use super::*;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
/// Counts how many times the reply is resolved (with data or error).  This
/// is the test double for `fuser::ReplyData` and verifies the "consumed
/// exactly once" invariant.
#[derive(Debug)]
struct MockReply {
    resolves: Arc<AtomicUsize>,
    /// Last errno passed to `resolve_error` (0 if the reply was resolved
    /// with data, or never resolved).
    last_errno: Arc<AtomicI32>,
    /// Whether `resolve_data` was called with a non-empty slice.
    got_data: Arc<AtomicBool>,
}

impl MockReply {
    /// Create a reply that tracks resolution count only (legacy tests).
    fn tracking(resolves: Arc<AtomicUsize>) -> Self {
        Self {
            resolves,
            last_errno: Arc::new(AtomicI32::new(0)),
            got_data: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Create a reply with full tracking: resolution count, last errno,
    /// and whether non-empty data was delivered.
    fn tracked() -> (Self, Arc<AtomicUsize>, Arc<AtomicI32>, Arc<AtomicBool>) {
        let resolves = Arc::new(AtomicUsize::new(0));
        let last_errno = Arc::new(AtomicI32::new(0));
        let got_data = Arc::new(AtomicBool::new(false));
        (
            Self {
                resolves: Arc::clone(&resolves),
                last_errno: Arc::clone(&last_errno),
                got_data: Arc::clone(&got_data),
            },
            resolves,
            last_errno,
            got_data,
        )
    }
}

impl PendingReply for MockReply {
    fn resolve_data(self, data: &[u8]) {
        if !data.is_empty() {
            self.got_data.store(true, Ordering::Relaxed);
        }
        self.resolves.fetch_add(1, Ordering::Relaxed);
    }
    fn resolve_error(self, errno: libc::c_int) {
        self.last_errno.store(errno, Ordering::Relaxed);
        self.resolves.fetch_add(1, Ordering::Relaxed);
    }
}

fn deadline_in(d: std::time::Duration) -> Instant {
    Instant::now() + d
}

/// A distinct range key per `salt`, so tests that exercise separate
/// tickets don't accidentally coalesce.
fn key(salt: u32) -> RangeKey {
    RangeKey {
        info_hash: format!("ih{salt}"),
        file_index: 0,
        offset: salt as u64,
        size: 1,
    }
}

/// Extract the ticket id from a `Leader` outcome, panicking on `Joined`.
fn leader(outcome: InsertOutcome) -> u64 {
    match outcome {
        InsertOutcome::Leader(id) => id,
        InsertOutcome::Joined => panic!("expected a Leader outcome"),
    }
}

#[test]
fn insert_blocks_when_full_and_resumes_after_slot_frees() {
    let table = Arc::new(PendingTable::<MockReply>::new());
    let resolves = Arc::new(AtomicUsize::new(0));

    for i in 0..MAX_PENDING {
        let outcome = table.insert(
            MockReply::tracking(resolves.clone()),
            i as i64,
            deadline_in(std::time::Duration::from_secs(60)),
            key(i as u32),
        );
        assert_eq!(leader(outcome), i as u64, "insert {i} should succeed");
    }

    // The (MAX_PENDING + 1)-th insert blocks instead of failing: it waits
    // for a free slot (backpressure, no error).
    let table_clone = Arc::clone(&table);
    let resolves_clone = Arc::clone(&resolves);
    let blocker = std::thread::spawn(move || {
        table_clone.insert(
            MockReply::tracking(resolves_clone),
            MAX_PENDING as i64,
            deadline_in(std::time::Duration::from_secs(60)),
            key(MAX_PENDING as u32),
        )
    });

    // Let the blocker reach the condvar wait, then free one slot.
    std::thread::sleep(std::time::Duration::from_millis(100));
    table.resolve(0, b"ok");

    let outcome = blocker.join().unwrap();
    assert_eq!(leader(outcome), MAX_PENDING as u64);
    // Only the resolved group (id 0) was consumed.
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
}
#[test]
fn cancel_by_torrent_id_resolves_only_matching_tickets() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let resolves = Arc::new(AtomicUsize::new(0));
    let a1 = leader(table.insert(
        MockReply::tracking(resolves.clone()),
        1,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    let a2 = leader(table.insert(
        MockReply::tracking(resolves.clone()),
        1,
        deadline_in(std::time::Duration::from_secs(60)),
        key(1),
    ));
    let b1 = leader(table.insert(
        MockReply::tracking(resolves.clone()),
        2,
        deadline_in(std::time::Duration::from_secs(60)),
        key(2),
    ));

    let cancelled = table.cancel_by_torrent_id(1);
    assert_eq!(cancelled, 2);
    assert_eq!(resolves.load(Ordering::Relaxed), 2);

    // The remaining group (torrent_id=2) resolves exactly once.
    table.resolve(b1, b"ok");
    assert_eq!(resolves.load(Ordering::Relaxed), 3);

    // Cancelled tickets are gone: resolving them again is a no-op.
    table.resolve(a1, b"dup");
    table.resolve(a2, b"dup");
    assert_eq!(resolves.load(Ordering::Relaxed), 3);
}

/// an expired (piece-wait-elapsed) deferred read resolves with
/// ENODATA, not EIO, so `dd`/`cat` see "no data available" instead of
/// "input/output error" when the swarm has no seeder.
#[test]
fn expire_resolves_overdue_tickets_with_enodata() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (reply, resolves, last_errno, _got_data) = MockReply::tracked();

    let overdue = leader(table.insert(
        reply,
        7,
        deadline_in(std::time::Duration::from_secs(0)),
        key(0),
    ));
    let future = leader(table.insert(
        MockReply::tracking(resolves.clone()),
        7,
        deadline_in(std::time::Duration::from_secs(60)),
        key(1),
    ));

    let expired = table.expire();
    assert_eq!(expired, 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
    assert_eq!(
        last_errno.load(Ordering::Relaxed),
        libc::ENODATA,
        "expired deferred read must resolve as ENODATA"
    );

    // The future entry is unaffected.
    table.resolve(future, b"ok");
    assert_eq!(resolves.load(Ordering::Relaxed), 2);

    // The overdue entry is gone.
    table.resolve(overdue, b"dup");
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
}

/// when a deferred read's worker returns `Ok(empty)` for a
/// non-zero-size request, `resolve_or_enodata` must resolve the reply
/// with `ENODATA` — not 0 bytes (which the kernel interprets as EOF
/// and `dd` exits 0).  This tests the production method directly.
#[test]
fn empty_data_for_nonzero_size_resolves_as_enodata() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (reply, _resolves, last_errno, got_data) = MockReply::tracked();

    let id = leader(table.insert(
        reply,
        42,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));

    // Worker got Ok(empty) for size=4096 → resolve_or_enodata must
    // translate to ENODATA.
    table.resolve_or_enodata_with(id, &[], 4096, || {});

    assert_eq!(
        last_errno.load(Ordering::Relaxed),
        libc::ENODATA,
        "empty data for non-zero size must resolve as ENODATA"
    );
    assert!(
        !got_data.load(Ordering::Relaxed),
        "no data should have been delivered"
    );
}

/// empty data for a zero-size read is a legitimate EOF —
/// `resolve_or_enodata` must pass it through as data, not ENODATA.
#[test]
fn empty_data_for_zero_size_resolves_as_data() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (reply, _resolves, last_errno, got_data) = MockReply::tracked();

    let id = leader(table.insert(
        reply,
        42,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));

    table.resolve_or_enodata_with(id, &[], 0, || {});

    assert_eq!(
        last_errno.load(Ordering::Relaxed),
        0,
        "zero-size read should not produce an error"
    );
    assert!(
        !got_data.load(Ordering::Relaxed),
        "empty data should not set got_data"
    );
}

/// non-empty data is always resolved as data, regardless of
/// `size`.
#[test]
fn nonempty_data_resolves_as_data() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (reply, _resolves, _last_errno, got_data) = MockReply::tracked();

    let id = leader(table.insert(
        reply,
        42,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));

    table.resolve_or_enodata_with(id, b"payload", 7, || {});

    assert!(
        got_data.load(Ordering::Relaxed),
        "non-empty data must be delivered"
    );
}

/// A deferred success backfills L1 once for the whole coalesced group,
/// after removing the group and before answering any waiter (C-4.1.8).
#[test]
fn settlement_backfills_once_before_replying_to_coalesced_waiters() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, resolves, _errno, got_data) = MockReply::tracked();
    let (r1, resolves1, _errno1, got_data1) = MockReply::tracked();

    let id = leader(table.insert(
        r0,
        9,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    match table.insert(
        r1,
        9,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ) {
        InsertOutcome::Joined => {}
        InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
    }

    let backfill_calls = Arc::new(AtomicUsize::new(0));
    let resolves_seen_by_backfill = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&backfill_calls);
    let seen = Arc::clone(&resolves_seen_by_backfill);
    let resolves_for_backfill = Arc::clone(&resolves);
    let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
        calls.fetch_add(1, Ordering::Relaxed);
        seen.store(
            resolves_for_backfill.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
    });

    assert_eq!(n, 2);
    assert_eq!(
        backfill_calls.load(Ordering::Relaxed),
        1,
        "one coalesced settlement must backfill L1 at most once"
    );
    assert_eq!(
        resolves_seen_by_backfill.load(Ordering::Relaxed),
        0,
        "backfill must happen before the first waiter is answered"
    );
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
    assert_eq!(resolves1.load(Ordering::Relaxed), 1);
    assert!(got_data.load(Ordering::Relaxed));
    assert!(got_data1.load(Ordering::Relaxed));
}

/// A group whose waiters all expired or were cancelled before the worker
/// returned must not backfill L1: no reply delivers those bytes.
#[test]
fn settlement_of_empty_group_does_not_backfill() {
    for mode in ["expired", "cancelled"] {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves, _errno, _got_data) = MockReply::tracked();
        let deadline = if mode == "expired" {
            deadline_in(std::time::Duration::from_secs(0))
        } else {
            deadline_in(std::time::Duration::from_secs(60))
        };
        let id = leader(table.insert(r0, 7, deadline, key(0)));
        if mode == "expired" {
            assert_eq!(table.expire(), 1);
        } else {
            assert_eq!(table.cancel_by_torrent_id(7), 1);
        }
        let resolves_before = resolves.load(Ordering::Relaxed);

        let backfill_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&backfill_calls);
        let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
            calls.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(n, 0, "mode={mode}: no live waiter remains");
        assert_eq!(
            backfill_calls.load(Ordering::Relaxed),
            0,
            "mode={mode}: a settlement that answers nobody must not backfill L1"
        );
        assert_eq!(resolves.load(Ordering::Relaxed), resolves_before);
    }
}

/// A coalesced group can lose one waiter to expiry or cancellation while
/// another waiter is still live. The live waiter's non-empty success must
/// still backfill L1 exactly once and before it is answered; the settled
/// waiter must keep its error and receive no data (C-4.1.8).
#[test]
fn settlement_with_a_mixed_waiter_group_backfills_once_for_the_live_waiter() {
    for mode in ["expired", "cancelled"] {
        let table: PendingTable<MockReply> = PendingTable::new();
        let (r0, resolves0, errno0, got_data0) = MockReply::tracked();
        let (r1, resolves1, errno1, got_data1) = MockReply::tracked();
        let short_deadline = if mode == "expired" {
            deadline_in(std::time::Duration::from_secs(0))
        } else {
            deadline_in(std::time::Duration::from_secs(60))
        };
        let id = leader(table.insert(r0, 7, short_deadline, key(0)));
        match table.insert(
            r1,
            9,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("mode={mode}: same-range insert must coalesce"),
        }
        if mode == "expired" {
            assert_eq!(table.expire(), 1, "mode={mode}: only the overdue waiter expires");
        } else {
            assert_eq!(
                table.cancel_by_torrent_id(7),
                1,
                "mode={mode}: only the cancelled torrent's waiter is removed"
            );
        }
        assert_eq!(
            resolves1.load(Ordering::Relaxed),
            0,
            "mode={mode}: the live waiter must still be pending"
        );

        let backfill_calls = Arc::new(AtomicUsize::new(0));
        let live_resolves_seen_by_backfill = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&backfill_calls);
        let seen = Arc::clone(&live_resolves_seen_by_backfill);
        let live_resolves = Arc::clone(&resolves1);
        let n = table.resolve_or_enodata_with(id, b"payload", 7, move || {
            calls.fetch_add(1, Ordering::Relaxed);
            seen.store(live_resolves.load(Ordering::Relaxed), Ordering::Relaxed);
        });

        assert_eq!(n, 1, "mode={mode}: only the live waiter is answered with data");
        assert_eq!(
            backfill_calls.load(Ordering::Relaxed),
            1,
            "mode={mode}: a mixed settlement must backfill L1 exactly once"
        );
        assert_eq!(
            live_resolves_seen_by_backfill.load(Ordering::Relaxed),
            0,
            "mode={mode}: backfill must happen before the live waiter is answered"
        );
        let expected_errno = if mode == "expired" {
            libc::ENODATA
        } else {
            libc::EIO
        };
        assert_eq!(errno0.load(Ordering::Relaxed), expected_errno);
        assert!(!got_data0.load(Ordering::Relaxed));
        assert_eq!(resolves0.load(Ordering::Relaxed), 1);
        assert!(got_data1.load(Ordering::Relaxed));
        assert_eq!(errno1.load(Ordering::Relaxed), 0);
        assert_eq!(resolves1.load(Ordering::Relaxed), 1);

        let mut repeat_backfill = 0;
        let n_again = table.resolve_or_enodata_with(id, b"payload", 7, || {
            repeat_backfill += 1;
        });
        assert_eq!(n_again, 0, "mode={mode}: the group is gone after settlement");
        assert_eq!(repeat_backfill, 0);
        assert_eq!(backfill_calls.load(Ordering::Relaxed), 1);
    }
}

/// Empty results resolve as ENODATA for a non-zero size and must not
/// backfill L1 (C-4.1.8).
#[test]
fn empty_settlement_does_not_backfill() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, _resolves, last_errno, got_data) = MockReply::tracked();
    let id = leader(table.insert(
        r0,
        7,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));

    let backfill_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&backfill_calls);
    table.resolve_or_enodata_with(id, &[], 4096, move || {
        calls.fetch_add(1, Ordering::Relaxed);
    });

    assert_eq!(
        backfill_calls.load(Ordering::Relaxed),
        0,
        "an empty result must not populate L1"
    );
    assert_eq!(last_errno.load(Ordering::Relaxed), libc::ENODATA);
    assert!(!got_data.load(Ordering::Relaxed));
}

/// concurrent readers of the same byte range coalesce onto one
/// group sharing a single engine download; resolving the leader fans the
/// data out to every waiter exactly once.
#[test]
fn coalesces_same_range_into_one_group_and_fans_out_data() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, resolves, last_errno, got_data) = MockReply::tracked();

    let id = leader(table.insert(
        r0,
        9,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    for _ in 0..2 {
        match table.insert(
            MockReply::tracking(resolves.clone()),
            9,
            deadline_in(std::time::Duration::from_secs(60)),
            key(0),
        ) {
            InsertOutcome::Joined => {}
            InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
        }
    }

    // Resolving the leader fans the data out to all three waiters.
    let resolved = table.resolve(id, b"shared");
    assert_eq!(resolved, 3);
    assert_eq!(resolves.load(Ordering::Relaxed), 3);
    assert_eq!(last_errno.load(Ordering::Relaxed), 0);
    assert!(got_data.load(Ordering::Relaxed));

    // The group is gone: a duplicate resolve is a no-op.
    assert_eq!(table.resolve(id, b"dup"), 0);
    assert_eq!(resolves.load(Ordering::Relaxed), 3);
}

/// a coalesced group resolves every waiter with the same errno
/// when the shared download fails, not just the leader.
#[test]
fn coalesced_group_fans_out_error() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let resolves = Arc::new(AtomicUsize::new(0));
    let last_errno = Arc::new(AtomicI32::new(0));
    let got_data = Arc::new(AtomicBool::new(false));

    // Two waiters for the same range, tracking into the same counters.
    let r0 = MockReply {
        resolves: resolves.clone(),
        last_errno: last_errno.clone(),
        got_data: got_data.clone(),
    };
    let r1 = MockReply {
        resolves: resolves.clone(),
        last_errno: last_errno.clone(),
        got_data: got_data.clone(),
    };
    let id = leader(table.insert(
        r0,
        5,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    match table.insert(
        r1,
        5,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ) {
        InsertOutcome::Joined => {}
        InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
    }

    let resolved = table.resolve_error(id, libc::EIO);
    assert_eq!(resolved, 2);
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
    assert_eq!(last_errno.load(Ordering::Relaxed), libc::EIO);
    assert!(!got_data.load(Ordering::Relaxed));
}

/// a coalesced group expires together — every waiter gets
/// ENODATA, and `expire` reports the waiter count, not the group count.
#[test]
fn coalesced_group_expires_together() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, resolves, last_errno, _) = MockReply::tracked();
    let _ = table.insert(
        r0,
        5,
        deadline_in(std::time::Duration::from_secs(0)),
        key(0),
    );
    match table.insert(
        MockReply::tracking(resolves.clone()),
        5,
        deadline_in(std::time::Duration::from_secs(0)),
        key(0),
    ) {
        InsertOutcome::Joined => {}
        InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
    }

    let expired = table.expire();
    assert_eq!(expired, 2);
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
    assert_eq!(last_errno.load(Ordering::Relaxed), libc::ENODATA);
}

/// cancellation is per waiter — cancelling one torrent in a
/// coalesced group leaves the other torrent's waiter in flight.
#[test]
fn coalesced_group_cancels_only_matching_torrent() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, resolves, last_errno, _) = MockReply::tracked();
    let id = leader(table.insert(
        r0,
        1,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    match table.insert(
        MockReply::tracking(resolves.clone()),
        2,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ) {
        InsertOutcome::Joined => {}
        InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
    }

    // Cancel torrent_id=1: only its waiter is resolved with EIO.
    let cancelled = table.cancel_by_torrent_id(1);
    assert_eq!(cancelled, 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
    assert_eq!(last_errno.load(Ordering::Relaxed), libc::EIO);

    // The surviving waiter (torrent_id=2) still resolves with data.
    let resolved = table.resolve(id, b"ok");
    assert_eq!(resolved, 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
}

/// A replacement publishes a new content id: waiters registered under the
/// old one settle with `EIO`, while a read of the landed content survives
/// a later cancel keyed on the same source row (C-4.5.3). The sink is the
/// exact trait object the persist thread uses.
#[test]
fn cancel_reads_not_for_content_spares_waiters_of_landed_content() {
    let table = Arc::new(PendingTable::<MockReply>::new());
    let sink: Arc<dyn fs_service::ReadCancelSink> = table.clone();

    let (old_reply, old_resolves, old_errno, _) = MockReply::tracked();
    table.insert_content(
        old_reply,
        7,
        10,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    );
    let (new_reply, new_resolves, new_errno, new_got_data) = MockReply::tracked();
    let new_id = leader(table.insert_content(
        new_reply,
        7,
        20,
        deadline_in(std::time::Duration::from_secs(60)),
        key(1),
    ));

    // The persist thread settles old-content reads on the spot.
    assert_eq!(sink.cancel_reads_not_for_content(7, Some(20)), 1);
    assert_eq!(old_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(old_errno.load(Ordering::Relaxed), libc::EIO);

    // A late cancel carrying the same source row id must not kill the
    // read registered after the replacement.
    assert_eq!(sink.cancel_reads_not_for_content(7, Some(20)), 0);
    assert_eq!(new_resolves.load(Ordering::Relaxed), 0);
    assert_eq!(table.resolve(new_id, b"landed content"), 1);
    assert_eq!(new_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(new_errno.load(Ordering::Relaxed), 0);
    assert!(new_got_data.load(Ordering::Relaxed));
}

/// A replacement can publish entirely between the read resolving its
/// content and registering its waiter, so the replacement's cancel sink
/// never saw it. The post-insert content check must settle that stale
/// waiter anyway — an old-content read must not escape under the new
/// content id.
#[test]
fn stale_registration_is_settled_by_post_insert_content_check() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (reply, resolves, errno, got_data) = MockReply::tracked();

    let outcome = register_content_validated(
        &table,
        reply,
        7,
        10,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
        || Some(ContentVersion::Current(20)),
    );
    match outcome {
        ContentRegistration::Stale { cancelled } => assert_eq!(cancelled, 1),
        ContentRegistration::Live(_) => {
            panic!("a waiter of superseded content must not stay live")
        }
    }
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
    assert_eq!(errno.load(Ordering::Relaxed), libc::EIO);
    assert!(!got_data.load(Ordering::Relaxed));
}

/// When a stale waiter coalesces onto a group whose leader belongs to the
/// landed content, only the stale waiter settles; the new-content read
/// still resolves with data.
#[test]
fn stale_joiner_is_settled_without_killing_the_new_group() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (new_reply, new_resolves, new_errno, new_got_data) = MockReply::tracked();
    let id = leader(table.insert_content(
        new_reply,
        7,
        20,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));

    let (old_reply, old_resolves, old_errno, old_got_data) = MockReply::tracked();
    match register_content_validated(
        &table,
        old_reply,
        7,
        10,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
        || Some(ContentVersion::Current(20)),
    ) {
        ContentRegistration::Stale { cancelled } => assert_eq!(cancelled, 1),
        ContentRegistration::Live(_) => panic!("stale joiner must not survive"),
    }
    assert_eq!(old_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(old_errno.load(Ordering::Relaxed), libc::EIO);
    assert!(!old_got_data.load(Ordering::Relaxed));

    assert_eq!(table.resolve(id, b"landed content"), 1);
    assert_eq!(new_resolves.load(Ordering::Relaxed), 1);
    assert_eq!(new_errno.load(Ordering::Relaxed), 0);
    assert!(new_got_data.load(Ordering::Relaxed));
}

/// after a group is resolved (removing its `by_range`
/// entry), re-inserting the same range key must create a fresh group, not
/// hit a stale coalescing index entry.
#[test]
fn reinsert_same_range_after_resolve_creates_new_group() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let (r0, resolves, _, _) = MockReply::tracked();

    let id0 = leader(table.insert(
        r0,
        3,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ));
    assert_eq!(table.resolve(id0, b"first"), 1);

    // Same range after resolution → a new group, not a stale Joined.
    match table.insert(
        MockReply::tracking(resolves.clone()),
        3,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ) {
        InsertOutcome::Leader(id1) => {
            assert_ne!(id1, id0, "reinsert must mint a fresh group id");
            assert_eq!(table.resolve(id1, b"second"), 1);
        }
        InsertOutcome::Joined => panic!("reinsert must create a new group, not coalesce"),
    }
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
}

/// a waiter that joins after the leader's deadline keeps
/// its own later deadline — expiry removes only the overdue leader, not the
/// still-fresh joiner.
#[test]
fn late_joiner_keeps_own_deadline() {
    let table: PendingTable<MockReply> = PendingTable::new();
    let resolves = Arc::new(AtomicUsize::new(0));
    let last_errno0 = Arc::new(AtomicI32::new(0));
    let got_data0 = Arc::new(AtomicBool::new(false));
    let last_errno1 = Arc::new(AtomicI32::new(0));
    let got_data1 = Arc::new(AtomicBool::new(false));

    let r0 = MockReply {
        resolves: resolves.clone(),
        last_errno: last_errno0.clone(),
        got_data: got_data0.clone(),
    };
    let r1 = MockReply {
        resolves: resolves.clone(),
        last_errno: last_errno1.clone(),
        got_data: got_data1.clone(),
    };

    // Leader is already overdue; joiner is still fresh.
    let id = leader(table.insert(
        r0,
        5,
        deadline_in(std::time::Duration::from_secs(0)),
        key(0),
    ));
    match table.insert(
        r1,
        5,
        deadline_in(std::time::Duration::from_secs(60)),
        key(0),
    ) {
        InsertOutcome::Joined => {}
        InsertOutcome::Leader(_) => panic!("same-range insert must coalesce"),
    }

    // Expiry removes only the overdue leader; the fresh joiner survives.
    let expired = table.expire();
    assert_eq!(expired, 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
    assert_eq!(last_errno0.load(Ordering::Relaxed), libc::ENODATA);

    // The surviving joiner still resolves with data via the shared worker.
    let resolved = table.resolve(id, b"ok");
    assert_eq!(resolved, 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 2);
    assert_eq!(last_errno1.load(Ordering::Relaxed), 0);
    assert!(got_data1.load(Ordering::Relaxed));
}
