//! Design acceptance case TC-config-09: an explicit
//! `misc.disable_hash_checks = true` is legal and each entry point warns once
//! with the full key, the requested value, the effective value and why they
//! differ; unset and explicit `false` do not warn; a non-boolean value still
//! fails (`docs/03-acceptance.md` §G AC-68, contract C-8.3.7).
//!
//! The offline check runs the shipped binary with `--config-check`, so it also
//! pins the exit code (0 for the downgraded key). The startup half runs the
//! real daemon with `--log-file`; its warning is counted in that log.

use crate::common::{fuse_mount_blocker, wave_slot, Daemon};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

pub const TC_ID: &str = "TC-config-09";

const WARNING_KEY: &str = "misc.disable_hash_checks";

fn write_config(dir: &tempfile::TempDir, body: &str) -> PathBuf {
    let path = dir.path().join("config.toml");
    std::fs::write(&path, body).expect("write config");
    path
}

fn config_check(body: &str) -> (i32, String) {
    let dir = tempfile::TempDir::new().expect("config dir");
    let path = write_config(&dir, body);
    let output = Command::new(env!("CARGO_BIN_EXE_torrentfs"))
        .args(["--config-check", "--config"])
        .arg(&path)
        .output()
        .expect("run torrentfs --config-check");
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    (output.status.code().unwrap_or(-1), text)
}

fn warning_lines(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| line.contains(WARNING_KEY) && line.contains("WARN"))
        .collect()
}

#[test]
fn tc_config_09_preflight_warns_once_for_explicit_true_and_exits_zero() {
    let (code, text) = config_check("[misc]\ndisable_hash_checks = true\n");
    assert_eq!(
        code, 0,
        "--config-check must accept the downgraded key: {text}"
    );
    let warnings = warning_lines(&text);
    assert_eq!(
        warnings.len(),
        1,
        "expected exactly one downgrade warning, saw {warnings:?} in:\n{text}"
    );
    let line = warnings[0];
    assert!(line.contains("requested value true"), "{line}");
    assert!(line.contains("effective value false"), "{line}");
    assert!(
        line.contains("hash checks") || line.contains("publication"),
        "the warning must say why the value changed: {line}"
    );
}

#[test]
fn tc_config_09_preflight_does_not_warn_for_unset_or_false() {
    for body in ["[misc]\n", "[misc]\ndisable_hash_checks = false\n"] {
        let (code, text) = config_check(body);
        assert_eq!(code, 0, "{body:?} must be valid: {text}");
        let warnings = warning_lines(&text);
        assert!(
            warnings.is_empty(),
            "{body:?} must not warn about the downgrade: {warnings:?}"
        );
    }
}

#[test]
fn tc_config_09_preflight_still_rejects_a_non_boolean_value() {
    let (code, text) = config_check("[misc]\ndisable_hash_checks = \"yes\"\n");
    assert_ne!(
        code, 0,
        "a non-boolean value must fail the offline check: {text}"
    );
}

/// The daemon's startup warning is written from the loaded config, once.
#[test]
fn tc_config_09_startup_warns_once_for_explicit_true() {
    let _slot = wave_slot();
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("startup half skipped: {blocker}");
        return;
    }
    let mut daemon = Daemon::start(Some("[misc]\ndisable_hash_checks = true\n"), "info");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut log = String::new();
    while Instant::now() < deadline {
        log = std::fs::read_to_string(daemon.log_path()).unwrap_or_default();
        if log.contains(WARNING_KEY) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let warnings: Vec<&str> = log
        .lines()
        .filter(|line| line.contains(WARNING_KEY) && line.contains("WARN"))
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "expected exactly one startup warning, saw {warnings:?} in:\n{log}"
    );
    assert!(
        warnings[0].contains("requested value true"),
        "{}",
        warnings[0]
    );
    assert!(
        warnings[0].contains("effective value false"),
        "{}",
        warnings[0]
    );

    daemon.signal(libc::SIGTERM);
    let _ = daemon.wait_for_exit(Duration::from_secs(30));
}

#[test]
fn tc_config_09_startup_does_not_warn_for_unset_or_false() {
    let _slot = wave_slot();
    if let Some(blocker) = fuse_mount_blocker() {
        eprintln!("startup half skipped: {blocker}");
        return;
    }
    for body in ["[misc]\n", "[misc]\ndisable_hash_checks = false\n"] {
        let mut daemon = Daemon::start(Some(body), "info");
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut log = String::new();
        while Instant::now() < deadline {
            log = std::fs::read_to_string(daemon.log_path()).unwrap_or_default();
            if log.contains("Loaded configuration") || log.contains("WARN") {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(
            !log.contains(WARNING_KEY),
            "{body:?} produced a downgrade warning at startup:\n{log}"
        );
        daemon.signal(libc::SIGTERM);
        let _ = daemon.wait_for_exit(Duration::from_secs(30));
    }
}
