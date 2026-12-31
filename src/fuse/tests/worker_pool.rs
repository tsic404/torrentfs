use super::*;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

#[test]
fn queue_is_bounded_with_backpressure() {
    let pool = WorkerPool::new(1, 2);
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

    // First job blocks the single worker: signal start, then wait to be
    // released.
    assert!(pool
        .try_submit(Box::new(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        }))
        .is_ok());

    // Wait until the worker has dequeued (and is now blocked inside) the
    // first job, so the queue is empty and the worker cannot drain.
    started_rx.recv().unwrap();

    // Fill the queue to capacity.
    for _ in 0..2 {
        assert!(pool.try_submit(Box::new(|| {})).is_ok());
    }
    // The next submit must be rejected: the queue is full.
    assert!(pool.try_submit(Box::new(|| {})).is_err());

    // Release the blocked worker and shut down cleanly.
    let _ = release_tx.send(());
    pool.shutdown();
}

#[test]
fn submit_blocks_when_queue_full_and_resumes() {
    let pool = WorkerPool::new(1, 2);
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

    // First job blocks the single worker.
    assert!(pool
        .submit(Box::new(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        }))
        .is_ok());
    started_rx.recv().unwrap();

    // Fill the queue to capacity (2 queued).
    for _ in 0..2 {
        assert!(pool.submit(Box::new(|| {})).is_ok());
    }

    // A blocking submit must wait (not error) until a worker drains a slot.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let pool_clone = Arc::clone(&pool);
    std::thread::spawn(move || {
        assert!(pool_clone.submit(Box::new(|| {})).is_ok());
        let _ = done_tx.send(());
    });

    // Let the submitter reach the blocking `send`, then release the worker.
    std::thread::sleep(Duration::from_millis(50));
    let _ = release_tx.send(());

    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("blocking submit should unblock once a worker drains the queue");

    pool.shutdown();
}

#[test]
fn jobs_are_drained_on_shutdown() {
    let pool = WorkerPool::new(2, 4);
    let ran = Arc::new(AtomicUsize::new(0));
    // Submit exactly `queue_depth` jobs so none are rejected by
    // backpressure: workers execute some immediately, the rest sit in the
    // queue and must be drained by `shutdown`.
    for _ in 0..4 {
        let ran = Arc::clone(&ran);
        assert!(pool
            .try_submit(Box::new(move || {
                ran.fetch_add(1, Ordering::SeqCst);
            }))
            .is_ok());
    }
    pool.shutdown();
    assert_eq!(ran.load(Ordering::SeqCst), 4);
}

#[test]
fn concurrency_is_bounded_by_worker_count() {
    let pool = WorkerPool::new(2, 8);
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    for _ in 0..8 {
        let running = Arc::clone(&running);
        let peak = Arc::clone(&peak);
        assert!(pool
            .try_submit(Box::new(move || {
                let cur = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(10));
                running.fetch_sub(1, Ordering::SeqCst);
            }))
            .is_ok());
    }
    pool.shutdown();
    // Hard invariant: concurrency never exceeds the worker count.
    assert!(
        peak.load(Ordering::SeqCst) <= 2,
        "concurrency peak {} exceeded worker count",
        peak.load(Ordering::SeqCst)
    );
    assert_eq!(running.load(Ordering::SeqCst), 0);
}

#[test]
fn shutdown_rejects_new_submissions() {
    let pool = WorkerPool::new(2, 4);
    pool.shutdown();
    assert!(pool.try_submit(Box::new(|| {})).is_err());
    // Idempotent.
    pool.shutdown();
}

#[test]
fn shutdown_within_joins_idle_workers() {
    let pool = WorkerPool::new(2, 2);
    let start = Instant::now();
    assert!(
        pool.shutdown_within(Duration::from_secs(2)),
        "an idle pool must drain inside the window"
    );
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(pool.try_submit(Box::new(|| {})).is_err());
}

/// The defect this guards: a teardown must not hang on a worker parked in
/// a download read.  Before the bounded variant, `shutdown` joined such a
/// worker unconditionally and the daemon was SIGKILLed by the container
/// runtime; now it reports the timeout and the process can exit.
#[test]
fn shutdown_within_abandons_a_wedged_worker() {
    let pool = WorkerPool::new(1, 1);
    let release = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let release_job = Arc::clone(&release);

    assert!(pool
        .try_submit(Box::new(move || {
            let _ = started_tx.send(());
            while !release_job.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(5));
            }
        }))
        .is_ok());
    started_rx.recv().unwrap();

    let start = Instant::now();
    assert!(
        !pool.shutdown_within(Duration::from_millis(50)),
        "a wedged worker must be reported, not silently joined"
    );
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "the bounded shutdown took {:?}",
        start.elapsed()
    );

    // The handle was taken, so a second call cannot block either.
    assert!(pool.shutdown_within(Duration::from_millis(50)));
    // Release the abandoned worker so the test leaves no thread behind.
    release.store(true, Ordering::Relaxed);
}

#[test]
fn shutdown_interrupts_inflight_job() {
    let pool = WorkerPool::new(1, 1);
    let stop = pool.stopping_flag();
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();

    // A job that blocks until the pool's stopping flag is set, simulating
    // an in-flight read observing shutdown and aborting its piece-wait.
    assert!(pool
        .try_submit(Box::new(move || {
            let _ = started_tx.send(());
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }))
        .is_ok());

    // Wait until the worker is inside the job.
    started_rx.recv().unwrap();

    // Shutdown must return promptly: the job observes the stopping flag
    // and exits, so `join` is not blocked by the in-flight job.
    pool.shutdown();
}

#[test]
fn panicking_job_does_not_kill_worker() {
    // A single-worker pool: submit a panicking job, then a normal job.
    // The first job signals that the worker has entered it, then panics.
    // The panic is caught by `catch_unwind`, so the worker survives and
    // dequeues the second job. The second job signals completion via a
    // channel — if the worker had died on the panic, the second job would
    // never run and the recv would time out.
    let pool = WorkerPool::new(1, 4);
    let (panic_started_tx, panic_started_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

    // First job: signal start then panic.
    assert!(pool
        .try_submit(Box::new(move || {
            let _ = panic_started_tx.send(());
            panic!("boom from job");
        }))
        .is_ok());

    // Wait until the worker has entered the panicking job.
    panic_started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("panicking job should start");

    // Second job must still execute — the worker survived the panic.
    assert!(pool
        .try_submit(Box::new(move || {
            let _ = done_tx.send(());
        }))
        .is_ok());

    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("second job must run after the first job panicked");

    pool.shutdown();
}
