#!/usr/bin/env bash
# Unit-test line-coverage gate for the `torrentfs` package.
#
# Scope: the crate's own production sources (`src/`).  `--lib --bins` runs the
# unit tests only; the `tests/` integration and acceptance targets are not
# built.  `libtorrent-sys/` is the FFI binding layer and is excluded here.
#
# The report is post-processed by `ci/coverage_report.py`, which removes every
# inline `#[cfg(test)]` item from the denominator and keeps never-executed
# production lines as misses.  Both the local check and the CI `coverage` job
# run this script, so they measure the same production-line ratio.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

threshold="${COVERAGE_MIN_LINES:-80}"
report_dir="${COVERAGE_REPORT_DIR:-target/coverage}"
lcov="${report_dir}/lcov.info"
mkdir -p "$report_dir"

# A failing unit test exits non-zero before any report exists; keep the real
# status but still surface a diagnostic.
set +e
cargo llvm-cov \
    --locked \
    --lib \
    --bins \
    --ignore-filename-regex '(^|/)libtorrent-sys/' \
    --lcov \
    --output-path "$lcov"
tests_status=$?
set -e

if [ "$tests_status" -ne 0 ]; then
    echo "coverage gate: FAILED (exit ${tests_status}); the unit test run failed" >&2
    exit "$tests_status"
fi

exec python3 ci/coverage_report.py "$lcov" "$threshold"
