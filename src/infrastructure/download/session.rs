use std::ffi::{c_char, CStr, CString};
use std::path::Path;
use std::ptr;

use crate::config::TorrentfsConfig;
use crate::error::{error_from_c, TorrentError, TorrentResult};

use super::types::{FilePieceInfo, TorrentState, TorrentStatus};

pub struct Session {
    pub(crate) inner: libtorrent_sys::lt_session_t,
    /// Settings JSON for applying to the session (via apply_settings or baked
    /// into session_params during session creation).
    settings_json: CString,
}

pub struct TorrentHandle {
    pub(crate) inner: libtorrent_sys::lt_torrent_handle_t,
    pub(crate) info_hash: String,
    #[allow(dead_code)]
    pub(crate) session: libtorrent_sys::lt_session_t,
}

impl Session {
    pub fn new(config: &TorrentfsConfig) -> TorrentResult<Self> {
        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };

        // Create session with default settings (no listen_interface, no custom storage)
        let inner = unsafe { libtorrent_sys::lt_session_create(ptr::null(), &mut error) };

        if inner.is_null() {
            return Err(unsafe { error_from_c(&error) });
        }

        // Save settings JSON for later application
        let settings_json = config.to_settings_json();
        let settings_json_c = CString::new(&settings_json[..]).unwrap_or_default();

        let session = Session {
            inner,
            settings_json: settings_json_c,
        };

        // Apply user configuration via JSON
        if settings_json != "{}" {
            unsafe {
                libtorrent_sys::lt_session_apply_settings(
                    session.inner,
                    session.settings_json.as_ptr(),
                );
            }
        }

        Ok(session)
    }

    /// Create a session with custom piece storage (PieceStorageDiskIO) from the start.
    /// Settings are baked into the session_params on the C++ side, so no post-hoc
    /// apply_settings is needed.
    pub fn new_with_custom_storage(
        config: &TorrentfsConfig,
        piece_cache_dir: &Path,
    ) -> TorrentResult<Self> {
        let settings_json = config.to_settings_json();
        let settings_json_c = CString::new(&settings_json[..]).unwrap_or_default();

        let piece_cache_dir_c = CString::new(piece_cache_dir.to_string_lossy().into_owned())
            .map_err(|_| TorrentError::InvalidFile("Cache dir contains null byte".to_string()))?;

        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };

        let inner = unsafe {
            libtorrent_sys::lt_session_create_with_custom_storage(
                piece_cache_dir_c.as_ptr(),
                if settings_json != "{}" {
                    settings_json_c.as_ptr()
                } else {
                    ptr::null()
                },
                &mut error,
            )
        };

        if inner.is_null() {
            return Err(unsafe { error_from_c(&error) });
        }

        Ok(Session {
            inner,
            settings_json: settings_json_c,
        })
    }

    /// Read a boolean setting from the live libtorrent session.
    pub fn get_bool_setting(&self, key: &str) -> TorrentResult<bool> {
        let key_c = CString::new(key).map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Setting key contains null byte".to_string(),
        })?;
        let mut out: i32 = 0;
        let result = unsafe {
            libtorrent_sys::lt_session_get_bool_setting(self.inner, key_c.as_ptr(), &mut out)
        };
        if result == 0 {
            Ok(out != 0)
        } else {
            Err(TorrentError::Unknown {
                code: result,
                message: format!("Setting '{}' not found or session unavailable", key),
            })
        }
    }

    /// Read a string setting from the live libtorrent session.
    pub fn get_str_setting(&self, key: &str) -> TorrentResult<String> {
        let key_c = CString::new(key).map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Setting key contains null byte".to_string(),
        })?;
        let mut out: *mut c_char = ptr::null_mut();
        let result = unsafe {
            libtorrent_sys::lt_session_get_str_setting(self.inner, key_c.as_ptr(), &mut out)
        };
        if result == 0 && !out.is_null() {
            let val = unsafe { CStr::from_ptr(out) }
                .to_string_lossy()
                .into_owned();
            unsafe { libtorrent_sys::lt_string_free(out) };
            Ok(val)
        } else {
            Err(TorrentError::Unknown {
                code: result,
                message: format!("Setting '{}' not found or session unavailable", key),
            })
        }
    }

    /// Read an integer setting from the live libtorrent session.
    pub fn get_int_setting(&self, key: &str) -> TorrentResult<i32> {
        let key_c = CString::new(key).map_err(|_| TorrentError::Unknown {
            code: -1,
            message: "Setting key contains null byte".to_string(),
        })?;
        let mut out: i32 = 0;
        let result = unsafe {
            libtorrent_sys::lt_session_get_int_setting(self.inner, key_c.as_ptr(), &mut out)
        };
        if result == 0 {
            Ok(out)
        } else {
            Err(TorrentError::Unknown {
                code: result,
                message: format!("Setting '{}' not found or session unavailable", key),
            })
        }
    }

    /// Re-apply saved settings JSON to the libtorrent session.
    /// No longer needed in normal flow: settings are now baked into session_params
    /// on the C++ side during session rebuild. Kept for testing / manual recovery.
    #[allow(dead_code)]
    fn reapply_settings(&self) {
        if self.settings_json.as_bytes() != b"{}" {
            unsafe {
                libtorrent_sys::lt_session_apply_settings(self.inner, self.settings_json.as_ptr());
            }
        }
    }

    pub fn add_torrent(
        &mut self,
        info: &crate::TorrentInfo,
        save_path: &Path,
    ) -> TorrentResult<TorrentHandle> {
        let save_path_c = CString::new(save_path.to_string_lossy().into_owned())
            .map_err(|_| TorrentError::InvalidFile("Save path contains null byte".to_string()))?;

        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };

        let handle = unsafe {
            libtorrent_sys::lt_session_add_torrent(
                self.inner,
                info.inner,
                save_path_c.as_ptr(),
                &mut error,
            )
        };

        if handle.is_null() {
            Err(unsafe { error_from_c(&error) })
        } else {
            let info_hash = hex::encode(info.info_hash()?);
            Ok(TorrentHandle {
                inner: handle,
                info_hash,
                session: self.inner,
            })
        }
    }

    /// Add a torrent in upload_mode: connects to trackers and peers
    /// but never requests pieces. Use for lightweight status-only handles.
    pub fn add_torrent_upload_mode(
        &mut self,
        info: &crate::TorrentInfo,
        save_path: &Path,
    ) -> TorrentResult<TorrentHandle> {
        let save_path_c = CString::new(save_path.to_string_lossy().into_owned())
            .map_err(|_| TorrentError::InvalidFile("Save path contains null byte".to_string()))?;

        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };

        let handle = unsafe {
            libtorrent_sys::lt_session_add_torrent_upload_mode(
                self.inner,
                info.inner,
                save_path_c.as_ptr(),
                &mut error,
            )
        };

        if handle.is_null() {
            Err(unsafe { error_from_c(&error) })
        } else {
            let info_hash = hex::encode(info.info_hash()?);
            Ok(TorrentHandle {
                inner: handle,
                info_hash,
                session: self.inner,
            })
        }
    }

    /// Remove a torrent from the session.  The torrent is detached but the
    /// handle object stays valid — calls on it fail with
    /// `invalid_torrent_handle` instead of dereferencing freed memory — so the
    /// caller receives it back and releases it by dropping it (which runs
    /// `lt_torrent_handle_destroy`, the same as any other handle).
    pub fn remove_torrent(&mut self, handle: TorrentHandle, remove_files: bool) -> TorrentHandle {
        unsafe {
            libtorrent_sys::lt_session_remove_torrent(
                self.inner,
                handle.inner,
                if remove_files { 1 } else { 0 },
            );
        }
        handle
    }

    pub(crate) fn inner(&self) -> libtorrent_sys::lt_session_t {
        self.inner
    }

    /// request a fresh session-stats sample. The resulting
    /// `session_stats_alert` is drained by the alert-consumer thread, which
    /// updates the shared stats snapshot. Fire-and-forget and never blocks.
    pub fn post_stats(&self) {
        unsafe { libtorrent_sys::lt_session_post_session_stats(self.inner) };
    }

    /// fire-and-forget request for libtorrent to refresh per-torrent
    /// statistics (num_peers, num_seeds, etc.). Without this, `status()` may
    /// return stale peer counts — the internal peer list is only refreshed
    /// when the session processes a tick or `post_torrent_updates`.
    pub fn post_torrent_updates(&self) {
        unsafe { libtorrent_sys::lt_session_post_torrent_updates(self.inner) };
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        unsafe {
            libtorrent_sys::lt_session_destroy(self.inner);
        }
    }
}

impl TorrentHandle {
    pub fn is_valid(&self) -> bool {
        unsafe { libtorrent_sys::lt_torrent_handle_is_valid(self.inner) != 0 }
    }

    /// Clear a torrent-level error such as the disk error libtorrent raises
    /// after a failed piece write. Needed so the same mount can retry the
    /// piece instead of staying stopped.
    pub fn clear_error(&self) {
        extern "C" {
            fn lt_torrent_handle_clear_error(handle: libtorrent_sys::lt_torrent_handle_t);
        }
        // SAFETY: the handle is owned by this wrapper and still valid here.
        unsafe { lt_torrent_handle_clear_error(self.inner) };
    }

    /// Resume a torrent that libtorrent stopped on an error.
    pub fn resume(&self) {
        extern "C" {
            fn lt_torrent_handle_resume(handle: libtorrent_sys::lt_torrent_handle_t);
        }
        // SAFETY: the handle is owned by this wrapper and still valid here.
        unsafe { lt_torrent_handle_resume(self.inner) };
    }

    /// Whether libtorrent holds the torrent in its paused state.  A piece
    /// write error pauses it; the flag is the only trace of that pause once
    /// the error itself has been cleared.
    pub fn is_paused(&self) -> bool {
        extern "C" {
            fn lt_torrent_handle_is_paused(handle: libtorrent_sys::lt_torrent_handle_t) -> i32;
        }
        // SAFETY: the handle is owned by this wrapper and still valid here.
        unsafe { lt_torrent_handle_is_paused(self.inner) > 0 }
    }

    /// Park the handle in libtorrent's paused state.  Regression carriers use
    /// it to stage what a disk-error pause can leave behind: paused with no
    /// error and no publication-failure record to drive a resume.
    #[doc(hidden)]
    pub fn pause_for_test(&self) {
        extern "C" {
            fn lt_torrent_handle_pause_now(handle: libtorrent_sys::lt_torrent_handle_t);
        }
        // SAFETY: the handle is owned by this wrapper and still valid here.
        unsafe { lt_torrent_handle_pause_now(self.inner) };
    }

    pub fn status(&self) -> TorrentResult<TorrentStatus> {
        let mut state: i32 = 0;
        let mut progress: f32 = 0.0;
        let mut total_done: u64 = 0;
        let mut total: u64 = 0;
        let mut download_rate: i64 = 0;
        let mut upload_rate: i64 = 0;
        let mut total_download: i64 = 0;
        let mut total_upload: i64 = 0;
        let mut num_peers: i32 = 0;
        let mut num_seeds: i32 = 0;

        let result = unsafe {
            libtorrent_sys::lt_torrent_handle_status(
                self.inner,
                &mut state,
                &mut progress,
                &mut total_done,
                &mut total,
                &mut download_rate,
                &mut upload_rate,
                &mut total_download,
                &mut total_upload,
                &mut num_peers,
                &mut num_seeds,
            )
        };

        if result != 0 {
            Err(TorrentError::Unknown {
                code: result,
                message: "Failed to get torrent status".to_string(),
            })
        } else {
            Ok(TorrentStatus {
                state: TorrentState::from(state),
                progress,
                total_done,
                total,
                download_rate,
                upload_rate,
                total_download,
                total_upload,
                num_peers,
                num_seeds,
            })
        }
    }

    pub fn get_file_piece_info(&self, file_index: i32) -> TorrentResult<FilePieceInfo> {
        // The FFI boundary rejects a negative index too; rejecting it here
        // keeps the invalid value from reaching libtorrent at all and gives the
        // caller a domain error instead of a bare code.
        if file_index < 0 {
            return Err(TorrentError::InvalidFile(format!(
                "negative file index {file_index}"
            )));
        }
        let mut first_piece: i64 = 0;
        let mut num_pieces: i64 = 0;
        let mut file_offset: i64 = 0;

        let result = unsafe {
            libtorrent_sys::lt_torrent_handle_get_piece_info(
                self.inner,
                file_index,
                &mut first_piece,
                &mut num_pieces,
                &mut file_offset,
            )
        };

        if result != 0 {
            Err(TorrentError::Unknown {
                code: result,
                message: "Failed to get file piece info".to_string(),
            })
        } else {
            Ok(FilePieceInfo {
                first_piece,
                num_pieces,
                file_offset,
            })
        }
    }

    pub fn get_torrent_info(&self) -> TorrentResult<(i64, i64)> {
        let mut piece_length: i64 = 0;
        let mut num_pieces: i64 = 0;

        let result = unsafe {
            libtorrent_sys::lt_torrent_handle_get_torrent_info(
                self.inner,
                &mut piece_length,
                &mut num_pieces,
            )
        };

        if result != 0 {
            Err(TorrentError::Unknown {
                code: result,
                message: "Failed to get torrent info from handle".to_string(),
            })
        } else {
            Ok((piece_length, num_pieces))
        }
    }

    /// Range validation — `0 <= piece_index < num_pieces` — is owned by
    /// `lt_torrent_handle_have_piece`: it is the only side that knows the
    /// torrent's piece count, and it answers `false` for a negative or
    /// past-the-end index instead of reading past the piece bitfield.
    pub fn have_piece(&self, piece_index: i32) -> bool {
        unsafe { libtorrent_sys::lt_torrent_handle_have_piece(self.inner, piece_index) != 0 }
    }

    /// Set a piece deadline to prioritize downloading this piece.
    pub fn set_piece_deadline(&self, piece_index: i32, deadline_ms: i32) -> bool {
        unsafe {
            libtorrent_sys::lt_torrent_handle_set_piece_deadline(
                self.inner,
                piece_index,
                deadline_ms,
            ) == 0
        }
    }

    /// Set piece priority for seeding/availability announcement.
    pub fn set_piece_priority(&self, piece_index: i32, priority: i32) -> bool {
        unsafe {
            libtorrent_sys::lt_torrent_handle_set_piece_priority(self.inner, piece_index, priority)
                == 0
        }
    }

    /// Set every piece's priority in a single bulk call.
    ///
    /// Used to align libtorrent's default priority (4 = "want") with the
    /// scheduler's all-zero baseline when a torrent is added, so the first
    /// read only downloads the pieces `reader_added` elevates.  Bulk — one FFI
    /// round-trip — rather than a per-piece loop: the engine thread is the
    /// single command loop, and N per-piece round-trips would stall every
    /// other torrent's command while a large torrent is added.
    pub fn set_all_piece_priorities(&self, priority: i32) -> bool {
        unsafe {
            libtorrent_sys::lt_torrent_handle_set_all_piece_priorities(self.inner, priority) == 0
        }
    }

    /// Clear one or more `torrent_flags_t` bits on the underlying handle.
    ///
    /// Used to switch a lightweight upload_mode handle into download mode by
    /// clearing `torrent_flags::upload_mode` (numeric value `1 << 1`).
    ///
    /// There is deliberately no `set_flags` counterpart: the only caller it
    /// ever had was the idle `upload_mode` re-arm, and re-arming that flag on
    /// a torrent libtorrent has already released the piece picker for aborts
    /// the process (see `UPLOAD_MODE_FLAG` in `download::engine`).  The FFI
    /// binding `lt_torrent_handle_set_flags` is kept in the wrapper.
    pub fn unset_flags(&self, flags: u64) -> bool {
        unsafe { libtorrent_sys::lt_torrent_handle_unset_flags(self.inner, flags) == 0 }
    }

    /// Force libtorrent to re-verify all pieces.  After a `delete_piece` the
    /// on-disk piece file is gone, but libtorrent's internal piece bitmask
    /// may still mark it as complete (stale resume state).  `force_recheck`
    /// puts the torrent back into the checking queue so libtorrent re-reads
    /// the custom storage and discovers the missing piece, clearing its
    /// `have_piece` bit so the next read triggers a fresh download.
    pub fn force_recheck(&self) -> bool {
        unsafe { libtorrent_sys::lt_torrent_handle_force_recheck(self.inner) == 0 }
    }

    /// Replace all trackers on the underlying handle with the given entries.
    /// Internally calls `handle.replace_trackers(vector<announce_entry>)`.
    /// After replacing, call `force_reannounce()` to immediately contact the
    /// new trackers.
    pub fn replace_trackers(&self, trackers: &[crate::TrackerEntry]) -> bool {
        // Serialize via serde_json — guarantees RFC 8259 compliance
        // (control char escaping, proper string handling).
        let json = match serde_json::to_string(trackers) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let c_json = match CString::new(json) {
            Ok(s) => s,
            Err(_) => return false,
        };

        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };

        // SAFETY: `self.inner` is a valid handle; `c_json` is a valid
        // NUL-terminated C string; `error` is stack-allocated.
        let result = unsafe {
            libtorrent_sys::lt_torrent_handle_replace_trackers(
                self.inner,
                c_json.as_ptr(),
                &mut error,
            )
        };

        result == 0
    }

    /// Force a tracker re-announce. After `replace_trackers`, this tells
    /// libtorrent to contact the new tracker set right away instead of waiting
    /// for the next scheduled announce interval. It still honours the
    /// tracker's minimum announce interval; a read-discovery probe that must
    /// reach the tracker inside its window uses [`TorrentHandle::force_probe_reannounce`].
    pub fn force_reannounce(&self) -> bool {
        // SAFETY: `self.inner` is a valid handle.
        unsafe { libtorrent_sys::lt_torrent_handle_force_reannounce(self.inner) == 0 }
    }

    /// Force a read-discovery probe's tracker re-announce, bypassing the
    /// tracker's minimum announce interval so the probe reaches the tracker
    /// inside the read's discovery window. Non-probe callers (for example
    /// publish-failure recovery) must keep using [`force_reannounce`].
    ///
    /// [`force_reannounce`]: TorrentHandle::force_reannounce
    pub fn force_probe_reannounce(&self) -> bool {
        // SAFETY: `self.inner` is a valid handle.
        unsafe { libtorrent_sys::lt_torrent_handle_force_probe_reannounce(self.inner) == 0 }
    }

    /// Extract the current tracker list from the handle.
    ///
    /// Returns the live tracker list reflecting any prior `replace_trackers`
    /// calls. Used by the tracker merge logic to get the existing handle's
    /// trackers for dedup before merging in a duplicate torrent's trackers.
    pub fn trackers(&self) -> TorrentResult<Vec<crate::TrackerEntry>> {
        let mut error = libtorrent_sys::lt_error_t {
            message: ptr::null(),
            code: 0,
        };
        let mut json_ptr: *mut std::os::raw::c_char = ptr::null_mut();

        // SAFETY: `self.inner` is a valid handle; `json_ptr` and `error`
        // are stack-allocated and properly initialized.
        let result = unsafe {
            libtorrent_sys::lt_torrent_handle_trackers(self.inner, &mut json_ptr, &mut error)
        };

        if result != 0 {
            return Err(unsafe { error_from_c(&error) });
        }

        if json_ptr.is_null() {
            return Ok(Vec::new());
        }

        // SAFETY: `json_ptr` was populated by the successful FFI call and
        // points to a NUL-terminated C string. We copy it before freeing.
        let json_str = unsafe { CStr::from_ptr(json_ptr) }
            .to_string_lossy()
            .into_owned();

        // SAFETY: `json_ptr` was allocated by `strdup` in the C++ wrapper;
        // `lt_string_free` calls `free` exactly once.
        unsafe { libtorrent_sys::lt_string_free(json_ptr) };

        serde_json::from_str::<Vec<crate::TrackerEntry>>(&json_str).map_err(|e| {
            TorrentError::ParseError(format!("Failed to parse handle trackers JSON: {e}"))
        })
    }

    pub fn info_hash(&self) -> &str {
        &self.info_hash
    }
}

impl Drop for TorrentHandle {
    fn drop(&mut self) {
        if !self.inner.is_null() {
            unsafe {
                libtorrent_sys::lt_torrent_handle_destroy(self.inner);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::metadata::TrackerEntry;
    use crate::TorrentInfo;
    use std::time::{Duration, Instant};

    fn quiet_config() -> TorrentfsConfig {
        let mut config = TorrentfsConfig::default_config();
        config.dht.enabled = Some(false);
        config.local_discovery.lsd_enabled = Some(false);
        config.local_discovery.upnp_enabled = Some(false);
        config.local_discovery.natpmp_enabled = Some(false);
        config.connections.listen_interfaces = Some("127.0.0.1:0".to_string());
        config.connections.allow_multiple_connections_per_ip = Some(true);
        config.performance.aio_threads = Some(2);
        config
    }

    fn single_piece_torrent() -> TorrentInfo {
        let content = vec![b'X'; 16_384];
        let mut hasher = sha1_smol::Sha1::new();
        hasher.update(&content);
        let hash = hasher.digest().bytes();
        let announce = "http://127.0.0.1:0/announce";
        let mut torrent = Vec::new();
        torrent.push(b'd');
        torrent.extend_from_slice(b"8:announce");
        torrent.extend_from_slice(announce.len().to_string().as_bytes());
        torrent.push(b':');
        torrent.extend_from_slice(announce.as_bytes());
        torrent.extend_from_slice(b"4:infod");
        torrent.extend_from_slice(b"6:lengthi16384e");
        torrent.extend_from_slice(b"4:name9:piece.bin");
        torrent.extend_from_slice(b"12:piece lengthi16384e");
        torrent.extend_from_slice(b"6:pieces20:");
        torrent.extend_from_slice(&hash);
        torrent.extend_from_slice(b"ee");
        TorrentInfo::from_bytes(torrent).expect("parse torrent")
    }

    struct Fixture {
        session: Session,
        save_dir: tempfile::TempDir,
    }

    fn add_handle() -> (Fixture, TorrentHandle, TorrentInfo) {
        let save_dir = tempfile::tempdir().expect("temp save dir");
        let info = single_piece_torrent();
        let mut session = Session::new(&quiet_config()).expect("create session");
        let handle = session
            .add_torrent(&info, save_dir.path())
            .expect("add torrent");
        (Fixture { session, save_dir }, handle, info)
    }

    fn wait_for_status(handle: &TorrentHandle) -> TorrentStatus {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(status) = handle.status() {
                if !matches!(
                    status.state,
                    TorrentState::CheckingFiles
                        | TorrentState::QueuedForChecking
                        | TorrentState::Allocating
                        | TorrentState::CheckingResumeData
                ) {
                    return status;
                }
            }
            assert!(
                Instant::now() < deadline,
                "torrent never left the checking state"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    #[test]
    fn added_torrent_exposes_its_info_hash_and_parsed_size() {
        let (_fixture, handle, info) = add_handle();
        assert_eq!(handle.info_hash(), hex::encode(info.info_hash().unwrap()));
        assert!(handle.is_valid());

        let (piece_length, num_pieces) = handle.get_torrent_info().expect("torrent info");
        assert_eq!(piece_length, 16_384);
        assert_eq!(num_pieces, 1);

        let status = wait_for_status(&handle);
        let total: u64 = 16_384;
        assert_eq!(status.total, total);
        assert_eq!(status.total_done, 0);
        assert!(matches!(
            status.state,
            TorrentState::Downloading
                | TorrentState::Finished
                | TorrentState::Seeding
                | TorrentState::DownloadingMetadata
        ));
    }

    #[test]
    fn get_file_piece_info__maps_the_files_piece_range_and_rejects_invalid_indices() {
        let (_fixture, handle, _info) = add_handle();
        let info = handle
            .get_file_piece_info(0)
            .expect("first file piece info");
        assert_eq!(info.first_piece, 0);
        assert_eq!(info.num_pieces, 1);
        assert_eq!(info.file_offset, 0);

        match handle.get_file_piece_info(-1) {
            Err(TorrentError::InvalidFile(message)) => {
                assert_eq!(message, "negative file index -1")
            }
            other => panic!("expected invalid-file error for negative index, got {other:?}"),
        }
        match handle.get_file_piece_info(1) {
            Err(TorrentError::Unknown { code, message }) => {
                assert_ne!(code, 0);
                assert_eq!(message, "Failed to get file piece info");
            }
            other => panic!("expected unknown error for out-of-range index, got {other:?}"),
        }
    }

    #[test]
    fn piece_controls__accept_the_valid_piece_and_report_missing_pieces_as_absent() {
        let (_fixture, handle, _info) = add_handle();
        assert!(handle.set_all_piece_priorities(0));
        assert!(handle.set_piece_priority(0, 4));
        assert!(handle.set_piece_deadline(0, 1_000));
        assert!(handle.unset_flags(1 << 1));
        assert!(handle.force_recheck());
        assert!(!handle.have_piece(-1));
        assert!(!handle.have_piece(99));
    }

    #[test]
    fn pause_for_test__pauses_and_resume_clears_the_pause() {
        let (_fixture, handle, _info) = add_handle();
        wait_for_status(&handle);

        assert!(!handle.is_paused());
        handle.pause_for_test();
        assert!(handle.is_paused());
        handle.clear_error();
        handle.resume();
        assert!(!handle.is_paused());
    }

    #[test]
    fn replace_trackers__round_trips_through_trackers_json() {
        let (_fixture, handle, _info) = add_handle();
        let trackers = vec![
            TrackerEntry {
                tier: 0,
                url: "http://127.0.0.1:1/announce".to_string(),
            },
            TrackerEntry {
                tier: 1,
                url: "udp://127.0.0.1:2/announce".to_string(),
            },
        ];
        assert!(handle.replace_trackers(&trackers));

        let mut live = handle.trackers().expect("query trackers");
        live.sort_by_key(|t| t.tier);
        assert_eq!(live, trackers);
        assert!(handle.force_reannounce());
    }

    #[test]
    fn removed_handle__reports_errors_instead_of_panicking() {
        let (mut fixture, handle, _info) = add_handle();
        let handle = fixture.session.remove_torrent(handle, false);

        let deadline = Instant::now() + Duration::from_secs(10);
        while handle.is_valid() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(!handle.is_valid());
        match handle.status() {
            Err(TorrentError::Unknown { code, message }) => {
                assert_ne!(code, 0);
                assert_eq!(message, "Failed to get torrent status");
            }
            other => panic!("expected status error after removal, got {other:?}"),
        }
        match handle.get_torrent_info() {
            Err(TorrentError::Unknown { code, message }) => {
                assert_ne!(code, 0);
                assert_eq!(message, "Failed to get torrent info from handle");
            }
            other => panic!("expected torrent-info error after removal, got {other:?}"),
        }
        match handle.trackers() {
            Err(TorrentError::ParseError(message)) => assert_eq!(message, "Invalid torrent handle"),
            other => panic!("expected tracker error after removal, got {other:?}"),
        }
        assert!(!handle.replace_trackers(&[TrackerEntry {
            tier: 0,
            url: "http://127.0.0.1:1/announce".to_string(),
        }]));
        assert!(!handle.force_reannounce());
        assert!(!handle.set_piece_priority(0, 4));
        assert!(!handle.set_piece_deadline(0, 1_000));
        assert!(!handle.set_all_piece_priorities(0));
        assert!(!handle.unset_flags(1 << 1));
        assert!(!handle.force_recheck());
        assert!(!handle.have_piece(0));
        handle.clear_error();
        handle.resume();
    }

    #[test]
    fn custom_storage__rejects_a_piece_cache_dir_with_a_null_byte() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let config = quiet_config();
        let bad = Path::new(OsStr::from_bytes(b"cache\0dir"));
        match Session::new_with_custom_storage(&config, bad) {
            Err(TorrentError::InvalidFile(message)) => {
                assert_eq!(message, "Cache dir contains null byte")
            }
            other => panic!(
                "expected invalid-file error for NUL cache dir, got {:?}",
                other.err()
            ),
        }
    }

    #[test]
    fn add_torrent__rejects_a_save_path_with_a_null_byte() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let mut session = Session::new(&quiet_config()).expect("create session");
        let info = single_piece_torrent();
        let bad = Path::new(OsStr::from_bytes(b"save\0dir"));
        match session.add_torrent(&info, bad) {
            Err(TorrentError::InvalidFile(message)) => {
                assert_eq!(message, "Save path contains null byte")
            }
            other => panic!(
                "expected invalid-file error for NUL save path, got {:?}",
                other.err()
            ),
        }
    }
}
