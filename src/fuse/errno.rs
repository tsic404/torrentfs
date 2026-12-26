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
mod tests {
    use super::*;

    /// The path/namespace errno mappings must stay precise: `NotFound` is
    /// "no such file or directory" (ENOENT) while `NotDirectory` is "not a
    /// directory" (ENOTDIR). Swapping them misreports a missing destination
    /// parent (a rename with an absent `newparent`) as a type error.
    #[test]
    fn not_found_maps_to_enoent_not_enotdir() {
        let e: libc::c_int = FsError::NotFound.into();
        assert_eq!(e, libc::ENOENT);
        assert_ne!(e, libc::ENOTDIR);

        let e: libc::c_int = FsError::NotDirectory.into();
        assert_eq!(e, libc::ENOTDIR);
    }

    #[test]
    fn no_peers_maps_to_enodata_not_eio() {
        let e: libc::c_int = FsError::NoPeers("no seeder".to_string()).into();
        assert_eq!(e, libc::ENODATA);
        assert_ne!(e, libc::EIO);
    }

    /// `DownloadTimeout` ("waiting for a seeder timed out") maps to
    /// ENODATA so a read that blocks out the piece-wait limit surfaces as
    /// "no data available", not the generic EIO.
    #[test]
    fn download_timeout_maps_to_enodata_not_eio() {
        let e: libc::c_int = FsError::DownloadTimeout("slow".to_string()).into();
        assert_eq!(e, libc::ENODATA);
        assert_ne!(e, libc::EIO);
    }

    #[test]
    fn download_failed_still_maps_to_eio() {
        let e: libc::c_int = FsError::DownloadFailed("boom".to_string()).into();
        assert_eq!(e, libc::EIO);
    }

    #[test]
    fn piece_not_ready_still_maps_to_eio() {
        let e: libc::c_int = FsError::PieceNotReady("waiting".to_string()).into();
        assert_eq!(e, libc::EIO);
    }

    /// when the piece-wait times out with zero seeders, the engine
    /// returns `NoPeers` (not `Timeout`). This must still map to ENODATA, not
    /// EIO, so the user sees "no data available" instead of "I/O error".
    #[test]
    fn no_seeder_timeout_maps_to_enodata() {
        let e: libc::c_int = FsError::NoPeers(
            "No seeder connected for info_hash abc after 30s. \
             The torrent has no available seeder — check tracker health or \
             try again later."
                .to_string(),
        )
        .into();
        assert_eq!(e, libc::ENODATA);
        assert_ne!(e, libc::EIO);
    }

    /// Every variant has an explicitly frozen errno in C-2.3; pin the whole
    /// table so a single swapped arm (e.g. `PermissionDenied` → EPERM or
    /// `CorruptTorrent` → EIO) fails here.
    #[test]
    fn every_error_maps_to_its_contract_errno() {
        let cases: [(&str, FsError, libc::c_int); 25] = [
            ("NotFound", FsError::NotFound, libc::ENOENT),
            ("NotDirectory", FsError::NotDirectory, libc::ENOTDIR),
            ("IsDirectory", FsError::IsDirectory, libc::EISDIR),
            ("AlreadyExists", FsError::AlreadyExists, libc::EEXIST),
            (
                "DirectoryNotEmpty",
                FsError::DirectoryNotEmpty,
                libc::ENOTEMPTY,
            ),
            ("StaleHandle", FsError::StaleHandle, libc::ESTALE),
            ("PermissionDenied", FsError::PermissionDenied, libc::EACCES),
            (
                "ReadOnlyFileSystem",
                FsError::ReadOnlyFileSystem,
                libc::EROFS,
            ),
            ("NotPermitted", FsError::NotPermitted, libc::EPERM),
            ("InvalidArgument", FsError::InvalidArgument, libc::EINVAL),
            (
                "FileTooLarge",
                FsError::FileTooLarge("2 GiB".to_string()),
                libc::EFBIG,
            ),
            ("NameTooLong", FsError::NameTooLong, libc::ENAMETOOLONG),
            (
                "CorruptTorrent",
                FsError::CorruptTorrent("bad bencode".to_string()),
                libc::EINVAL,
            ),
            (
                "CorruptPiece",
                FsError::CorruptPiece("hash mismatch".to_string()),
                libc::EIO,
            ),
            (
                "Database",
                FsError::Database("locked".to_string()),
                libc::EIO,
            ),
            ("Migration", FsError::Migration("v5".to_string()), libc::EIO),
            (
                "NoPeers",
                FsError::NoPeers("zero peers".to_string()),
                libc::ENODATA,
            ),
            (
                "PieceNotReady",
                FsError::PieceNotReady("piece 3".to_string()),
                libc::EIO,
            ),
            (
                "DownloadTimeout",
                FsError::DownloadTimeout("slow".to_string()),
                libc::ENODATA,
            ),
            (
                "DownloadFailed",
                FsError::DownloadFailed("engine error".to_string()),
                libc::EIO,
            ),
            ("Io", FsError::Io("disk error".to_string()), libc::EIO),
            (
                "NoSpace",
                FsError::NoSpace("disk full".to_string()),
                libc::ENOSPC,
            ),
            (
                "OutOfMemory",
                FsError::OutOfMemory("oom".to_string()),
                libc::ENOMEM,
            ),
            (
                "Internal",
                FsError::Internal("invariant".to_string()),
                libc::EIO,
            ),
            ("LockPoisoned", FsError::LockPoisoned, libc::EIO),
        ];

        for (name, error, expected) in cases {
            let mapped: libc::c_int = error.into();
            assert_eq!(
                mapped, expected,
                "wrong errno for {}: expected {}, got {}",
                name, expected, mapped
            );
        }
    }
}
