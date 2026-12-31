//! Bounded download worker pool.
//!
//! Replaces the unbounded per-read `thread::spawn` with a fixed pool of
//! workers fed by a bounded `sync_channel`. `submit` is blocking: when the
//! queue is full the caller (the FUSE dispatch thread) blocks until a worker
//! drains a slot — the design §9 backpressure model (block briefly, never
//! error). `try_submit` is the non-blocking variant used by tests and fast
//! shutdown rejection.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SendError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// A unit of work dispatched to the download worker pool.
pub type Job = Box<dyn FnOnce() + Send + 'static>;

/// Poll cadence for the bounded worker join ([`WorkerPool::shutdown_within`]).
const WORKER_SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Bounded pool of download worker threads.
///
/// The pool owns `workers` threads that pull `Job`s off a bounded
/// `sync_channel` of capacity `queue_depth`. The single sender lives behind a
/// mutex so `shutdown` can drop it (via `take`) and thereby signal the workers
/// to drain the remaining queue and exit.
pub struct WorkerPool {
    tx: Mutex<Option<SyncSender<Job>>>,
    /// Set once `shutdown` begins so `submit`/`try_submit` can reject new work.
    stopping: Arc<AtomicBool>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    workers: usize,
    queue_depth: usize,
}

impl WorkerPool {
    /// Spawn `workers` threads fed by a bounded queue of `queue_depth` jobs.
    ///
    /// Panics if either bound is zero.
    pub fn new(workers: usize, queue_depth: usize) -> Arc<Self> {
        assert!(workers > 0, "WorkerPool requires at least one worker");
        assert!(queue_depth > 0, "WorkerPool requires non-zero queue depth");

        let (tx, rx) = sync_channel::<Job>(queue_depth);
        let stopping = Arc::new(AtomicBool::new(false));
        let rx = Arc::new(Mutex::new(rx));

        let mut handles = Vec::with_capacity(workers);
        for i in 0..workers {
            let rx = Arc::clone(&rx);
            let handle = thread::Builder::new()
                .name(format!("download-worker-{i}"))
                .spawn(move || worker_loop(rx))
                .expect("failed to spawn download worker");
            handles.push(handle);
        }

        Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            stopping,
            handles: Mutex::new(handles),
            workers,
            queue_depth,
        })
    }

    /// Number of worker threads in the pool.
    pub fn workers(&self) -> usize {
        self.workers
    }

    /// Capacity of the bounded submission queue.
    pub fn queue_depth(&self) -> usize {
        self.queue_depth
    }

    /// The pool's stopping flag — shared with worker jobs so an in-flight
    /// `read_file_range_blocking` can observe shutdown and abort its piece
    /// wait instead of blocking the `shutdown` join forever.
    pub fn stopping_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopping)
    }

    /// Enqueue a job, blocking while the queue is full (backpressure).
    ///
    /// Returns `Err(job)` only when the pool is shutting down (stopping flag
    /// set or the sender dropped). A full queue blocks the caller until a
    /// worker drains a slot — it never returns `Err` for backpressure.
    pub fn submit(&self, job: Job) -> Result<(), Job> {
        if self.stopping.load(Ordering::SeqCst) {
            return Err(job);
        }
        // Hold the sender mutex across the (possibly blocking) `send`. Workers
        // only use the receiver, so this does not serialize them; `shutdown`
        // waits for this mutex, but a blocked `send` always unblocks once a
        // worker drains a slot (workers keep draining until the sender drops).
        let guard = match self.tx.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(job),
        };
        let tx = match guard.as_ref() {
            Some(tx) => tx,
            None => return Err(job),
        };
        match tx.send(job) {
            Ok(()) => Ok(()),
            Err(SendError(job)) => Err(job),
        }
    }

    /// Try to enqueue a job without blocking.
    ///
    /// Returns `Err(job)` when the queue is full (backpressure) or the pool is
    /// shutting down.
    pub fn try_submit(&self, job: Job) -> Result<(), Job> {
        if self.stopping.load(Ordering::SeqCst) {
            return Err(job);
        }
        let guard = match self.tx.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(job),
        };
        let tx = match guard.as_ref() {
            Some(tx) => tx,
            None => return Err(job),
        };
        match tx.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(job)) => Err(job),
            Err(TrySendError::Disconnected(job)) => Err(job),
        }
    }

    /// Graceful shutdown: stop accepting new jobs, drain the queue, and join
    /// every worker. Returns only after all queued jobs have completed.
    ///
    /// Idempotent — subsequent calls are no-ops.
    pub fn shutdown(&self) {
        self.stop_accepting();
        self.join_workers(None);
    }

    /// Graceful shutdown bounded by `grace`.
    ///
    /// Returns `true` when every worker exited within the window, `false` when
    /// at least one was still running at the deadline.  A worker can be parked
    /// inside a download read that outlives the engine's own stop signal (the
    /// read waits on a blocking call into libtorrent), and a process teardown
    /// must not hang on it — the callers exit the process, which ends the
    /// thread.  The handles are taken either way, so a later `shutdown()` is a
    /// no-op rather than a second, unbounded join.
    ///
    /// Idempotent.
    pub fn shutdown_within(&self, grace: Duration) -> bool {
        self.stop_accepting();
        self.join_workers(Some(grace))
    }

    /// Reject new submissions and drop the sender so workers drain and exit.
    fn stop_accepting(&self) {
        // 1. Reject new submissions.
        self.stopping.store(true, Ordering::SeqCst);
        // 2. Drop the single sender: workers consume the remaining queued jobs
        //    and then observe `recv() == Disconnected` and exit.
        if let Ok(mut guard) = self.tx.lock() {
            drop(guard.take());
        }
    }

    /// Join the workers, either unconditionally (`None`) or within `grace`.
    fn join_workers(&self, grace: Option<Duration>) -> bool {
        let handles = {
            let mut guard = match self.handles.lock() {
                Ok(guard) => guard,
                Err(_) => return true,
            };
            std::mem::take(&mut *guard)
        };
        let Some(grace) = grace else {
            for handle in handles {
                let _ = handle.join();
            }
            return true;
        };
        let deadline = crate::domain::time::deadline_after(grace);
        let mut pending = handles;
        loop {
            pending.retain(|handle| !handle.is_finished());
            if pending.is_empty() {
                return true;
            }
            if Instant::now() >= deadline {
                // Abandon: the handles detach on drop, so the still-running
                // workers cannot block the caller a second time.
                return false;
            }
            thread::sleep(WORKER_SHUTDOWN_POLL_INTERVAL);
        }
    }
}

/// Worker loop: pull jobs until the sender is dropped (queue drained).
fn worker_loop(rx: Arc<Mutex<Receiver<Job>>>) {
    loop {
        // Hold the receiver lock only while dequeuing; run the job outside the
        // lock so sibling workers can dequeue concurrently while this one
        // executes.
        let job = {
            let guard = match rx.lock() {
                Ok(guard) => guard,
                Err(_) => break,
            };
            match guard.recv() {
                Ok(job) => job,
                Err(_) => break, // sender dropped — queue drained
            }
        };
        // Isolate job panics so a single panicking job cannot permanently
        // kill this worker (which would silently shrink the pool toward zero,
        // eventually stalling `submit` forever). The worker catches the
        // unwind and continues to the next job.
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || job()))
        {
            // Try to extract a human-readable message from the panic
            // payload. `panic!` with a `&'static str` or `String` yields a
            // payload that downcasts to those types; anything else is logged
            // as an unknown panic so the worker still survives.
            let msg = payload
                .downcast_ref::<&'static str>()
                .map(|s| s.to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "<non-string panic payload>".to_string());
            tracing::error!(
                msg = %msg,
                "worker pool job panicked; worker continues to next job"
            );
        }
    }
}

#[cfg(test)]
#[path = "tests/worker_pool.rs"]
mod tests;
