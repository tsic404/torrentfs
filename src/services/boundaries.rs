//! Kernel- and adapter-facing ports that the FUSE application service
//! consumes but must not name concretely, so tests can inject recording
//! sinks instead of standing up a mount.

use std::ffi::OsStr;
use std::io;

/// Sink for kernel dentry invalidation.
///
/// Production wires `fuser::Notifier` (via `TorrentFs::notifier_handle`); the
/// trait exists so tests can record which `data/` entries a daemon-side
/// removal drops, instead of the concrete type being uninjectable.
pub trait EntryInvalidator: Send + Sync {
    /// Drop the kernel's cached dentry for `name` under `parent`.
    fn inval_entry(&self, parent: u64, name: &OsStr) -> io::Result<()>;
}

/// Sink the background persist thread uses to settle in-flight reads of a
/// source row it just repointed, without waiting for another FUSE operation.
///
/// Waiters are tagged with the content id from the same authoritative read
/// that produced their bytes. Only waiters of another content are cancelled:
/// a read of the landed content carries the landed id and survives a late
/// cancel keyed on the same source row (C-4.5.3).
pub trait ReadCancelSink: Send + Sync {
    /// Cancel every waiter for `torrent_id` that is not for `content_id`;
    /// `None` cancels all of them (the source row was removed). Returns the
    /// number of waiters settled with `EIO`.
    fn cancel_reads_not_for_content(&self, torrent_id: i64, content_id: Option<i64>) -> usize;
}
