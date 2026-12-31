//! Single errno mapping exit point: `FsError` → `libc::c_int`.
//!
//! This is the ONLY place in the codebase that translates a domain `FsError`
//! into an errno. See the architecture design doc §7.2 for the full table.

use libc::{
    EACCES, EEXIST, EFBIG, EINVAL, EIO, EISDIR, ENAMETOOLONG, ENODATA, ENOENT, ENOMEM, ENOSPC,
    ENOTDIR, ENOTEMPTY, EPERM, EROFS, ESTALE,
};

use crate::domain::fs_error::FsError;

impl From<FsError> for libc::c_int {
    fn from(e: FsError) -> Self {
        match e {
            // ── path / namespace ──
            FsError::NotFound => ENOENT,
            FsError::NotDirectory => ENOTDIR,
            FsError::IsDirectory => EISDIR,
            FsError::AlreadyExists => EEXIST,
            FsError::DirectoryNotEmpty => ENOTEMPTY,
            FsError::StaleHandle => ESTALE,
            // ── permission ──
            FsError::PermissionDenied => EACCES,
            FsError::ReadOnlyFileSystem => EROFS,
            FsError::NotPermitted => EPERM,
            // ── argument / input ──
            FsError::InvalidArgument => EINVAL,
            FsError::FileTooLarge(_) => EFBIG,
            FsError::NameTooLong => ENAMETOOLONG,
            // ── data integrity ──
            FsError::CorruptTorrent(_) => EINVAL,
            FsError::CorruptPiece(_) => EIO,
            // ── persistence ──
            FsError::Database(_) | FsError::Migration(_) => EIO,
            // ── remote / network (BitTorrent domain) ──
            // NoPeers and DownloadTimeout map to ENODATA
            // ("No data available") so the user sees a meaningful error
            // ("no available seeder" / "waiting for a seeder timed out")
            // instead of the generic EIO ("Input/output error") when the
            // swarm has no seeder. A read the on-disk cache cannot serve —
            // the piece it waits on is gone from the cache, or its range is
            // larger than the whole cache — also lands on ENODATA (its error
            // text names the cache, not the swarm). Other download errors
            // (failure, corrupt piece) still map to EIO.
            FsError::NoPeers(_) | FsError::DownloadTimeout(_) => ENODATA,
            FsError::PieceNotReady(_) | FsError::DownloadFailed(_) => EIO,
            // ── internal / system ──
            FsError::Io(_) => EIO,
            FsError::NoSpace(_) => ENOSPC,
            FsError::OutOfMemory(_) => ENOMEM,
            FsError::Internal(_) | FsError::LockPoisoned => EIO,
        }
    }
}

#[cfg(test)]
#[path = "tests/errno.rs"]
mod tests;
