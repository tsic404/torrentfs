#!/usr/bin/env bash
# Design acceptance case TC-negative-03: F4 — persistent state does not live
# inside the FUSE mount by default, and pointing it there produces no
# persistence illusion across a remount.
#
# Frozen design: tsic/torrentfs-design@d1217d83973e7de57c34ffa599fde45c7b52fcee
# — `docs/03-acceptance.md` §J AC-92 (the two observations above) and §D AC-37
# (a read that needs a piece whose publication failed is EIO, not ENODATA).
# A failed read is therefore judged by the classification the engine logged:
# EIO when the daemon names a piece-publish failure, ENODATA for the whole
# NoPeers/Timeout family (no seeder, cache stall, slow swarm, settling and
# piece-wait timeouts).  Only diagnostics written for that read count.
#
# Container-executable form: released binary with a local seeder, so the
# configured cache path is exercised by a real read instead of only existing.
#
# Usage: ./tests/acceptance/tc_negative_03.sh [torrentfs_binary] [mountpoint]
# Exit: 0 = pass, 1 = fail, 2 = skip (no FUSE in this environment).
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${1:-/usr/local/bin/torrentfs}"
MNT="${2:-/tmp/torrentfs_acceptance_negative03}"
# shellcheck source=/dev/null
source "$ROOT_DIR/tests/acceptance/lib_acceptance_env.sh"
require_fuse
env_init TC-negative-03

# Classify failures from the client's strerror text, so force the C locale:
# a localized environment would otherwise turn every errno into "unknown".
export LC_ALL=C

# map a failed client read to the errno class the frozen contract names.
# Empty when the failure is something else.
read_errno_name() {
    if grep -q "Input/output error" "$1"; then
        printf '%s\n' EIO
    elif grep -q "No data available" "$1"; then
        printf '%s\n' ENODATA
    elif grep -q "No such file or directory" "$1"; then
        printf '%s\n' ENOENT
    fi
}

# log_offset — current daemon-log byte offset.  Diagnostics written before a
# read must not stand in for that read's errno.
log_offset() {
    wc -c < "$LOG_FILE"
}

# require_classified_stall LABEL ERRNO READ_ERR LOG_START — a failed read is
# only evidence when its errno matches a diagnostic the daemon logged for that
# read (bytes after LOG_START).  ENODATA accepts the whole NoPeers/Timeout
# family the errno mapping covers (C-2.3.6), including the settling and
# piece-wait timeouts that carry no stall hint.  Sets LAST_DIAG to the matching
# line for the carrier's record.
require_classified_stall() {
    local label="$1" errno="$2" err_file="$3" log_start="$4" new_log
    new_log="$(tail -c +$((log_start + 1)) "$LOG_FILE")"
    case "$errno" in
    EIO)
        LAST_DIAG="$(printf '%s\n' "$new_log" | grep -m1 -o 'piece [0-9][0-9]* failed to publish; unavailable until a later publish succeeds' || true)"
        [ -n "$LAST_DIAG" ] || {
            cat "$err_file" >&2
            printf '%s\n' "$new_log" | grep -n "Failed to read" >&2 || true
            fail "$label returned EIO without the piece-publish diagnostic"
        }
        ;;
    ENODATA)
        LAST_DIAG="$(printf '%s\n' "$new_log" | grep -m1 -E 'Failed to read.*(NoPeers\(|Timeout\(|no peers available:|Operation timed out:)|no seeder connected \(|read stalled on the on-disk cache|read stalled on a slow swarm|Read timed out for info_hash' || true)"
        [ -n "$LAST_DIAG" ] || {
            cat "$err_file" >&2
            printf '%s\n' "$new_log" | grep -n "Failed to read" >&2 || true
            fail "$label returned ENODATA without a no-seeder/timeout diagnostic"
        }
        LAST_DIAG="$(printf '%s\n' "$LAST_DIAG" | sed -e 's/^.*\(Failed to read\)/\1/' -e 's/^.*\(no seeder connected \)/\1/' -e 's/^.*\(read stalled on \)/\1/' -e 's/^.*\(Read timed out for info_hash\)/\1/' | cut -c1-260)"
        ;;
    *)
        cat "$err_file" >&2
        fail "$label failed without a contract errno (expected EIO after a failed publish or ENODATA for a timeout)"
        ;;
    esac
}

LAST_DIAG=""
FIRST_ERRNO=none
SECOND_ERRNO=none

SRC_FILE="$(payload_patterned seed.bin 65536)"
tracker_start
build_torrent "$TORRENT_FILES/seed.torrent" --name seed.bin \
    --content "$SRC_FILE" --piece-length 16384 --tracker "$TRACKER_URL"
peer_start "$INFOHASH" "$PIECE_LENGTH" "$SRC_FILE"
wait_peer_known "$INFOHASH" 1 || fail "the seeder never registered with the tracker"

# ── Default state location is outside the mountpoint ─────────────────────
HOME_DIR="$W/home"
mkdir -p "$HOME_DIR"
mkdir -p "$MNT"
HOME="$HOME_DIR" "$BIN" "$MNT" > "$LOG_FILE" 2>&1 &
DEFAULT_PID=$!
track_pid "$DEFAULT_PID"
wait_mount "$MNT" || { tail -n 20 "$LOG_FILE" >&2; fail "daemon did not mount with the default state paths"; }
DEFAULT_STATE="$HOME_DIR/.local/share/torrentfs"
[ -d "$DEFAULT_STATE" ] || fail "default state directory $DEFAULT_STATE was not created"
case "$DEFAULT_STATE" in
    "$MNT"/*) fail "default state directory lies inside the mountpoint" ;;
esac
echo "  default state: ${DEFAULT_STATE#"$W"/} (outside the mountpoint)"
kill "$DEFAULT_PID" >/dev/null 2>&1 || true
wait_unmount "$MNT" 120 || fail "default-path daemon did not unmount"
wait "$DEFAULT_PID" >/dev/null 2>&1 || true

# ── State pointed inside the mount: usable-looking, not persistent ───────
write_fast_config
IN_MNT_DB="$MNT/metadata/state/metadata.db"
IN_MNT_CACHE="$MNT/metadata/state/cache"
# The carrier pre-creates nothing here: whatever ends up on the underlying
# filesystem must be what the daemon itself wrote, otherwise the observation is
# an artifact of the layout rather than the daemon's behaviour.
"$BIN" "$MNT" --db "$IN_MNT_DB" --cache "$IN_MNT_CACHE" --config "$CONFIG_FILE" > "$LOG_FILE" 2>&1 &
INSIDE_PID=$!
track_pid "$INSIDE_PID"
wait_mount "$MNT" || fail "daemon did not mount with state paths inside the mountpoint"
ingest "$TORRENT" >/dev/null
TOTAL="$(sed -n 's/^  Total: \([0-9]*\).*/\1/p' "$MNT/.stats" | head -n1)"
[ "$TOTAL" = 1 ] || fail "the in-mount state did not produce a usable-looking projection (Total=$TOTAL)"

# Exercise the cache path: a real read is the only way pieces land where the
# configured cache points, and AC-92's cache half is about where those pieces
# end up.  The criterion is "no persistence illusion", not a particular
# outcome: the read may be served (pieces then have to be genuinely on the
# underlying filesystem) or may fail.  A failed read must still land on the
# frozen classification — EIO for a failed piece publication (AC-37), ENODATA
# for any NoPeers/Timeout read — and the carrier records the observed errno
# with the daemon diagnostic written for that read.
wait_peer_known "$INFOHASH" 2 || fail "client never announced to the tracker"
FIRST_LOG_START="$(log_offset)"
FIRST_RC=0
read_retry "$MNT/data/seed.torrent/seed.bin" "$W/inside.out" 3 || FIRST_RC=$?
FIRST_DIAG=""
if [ "$FIRST_RC" = 0 ]; then
    cmp -s "$W/inside.out" "$SRC_FILE" || fail "the in-mount-state read returned the wrong bytes"
else
    FIRST_ERRNO="$(read_errno_name "$W/read.err")"
    require_classified_stall "the in-mount-state read" "$FIRST_ERRNO" "$W/read.err" "$FIRST_LOG_START"
    FIRST_DIAG="$LAST_DIAG"
    echo "  in-mount read failed: $FIRST_ERRNO ($FIRST_DIAG)"
fi
SERVED_FIRST="$(peer_served)"

kill "$INSIDE_PID" >/dev/null 2>&1 || true
wait_unmount "$MNT" 120 || fail "in-mount-state daemon did not unmount"
wait "$INSIDE_PID" >/dev/null 2>&1 || true

# What is actually on the underlying filesystem after the unmount.  `$MNT`
# resolves to the host directory here, so these are real files, not the
# daemon's projection.
UNDER_DB="$MNT/metadata/state/metadata.db"
UNDER_CACHE="$MNT/metadata/state/cache"
REAL_DB=0
[ -f "$UNDER_DB" ] && REAL_DB=1
CACHE_PRESENT=0
[ -d "$UNDER_CACHE/pieces/$INFOHASH" ] && CACHE_PRESENT=1
echo "  underlying state after unmount: db_present=$REAL_DB cache_pieces=$CACHE_PRESENT"

"$BIN" "$MNT" --db "$IN_MNT_DB" --cache "$IN_MNT_CACHE" --config "$CONFIG_FILE" > "$LOG_FILE" 2>&1 &
AGAIN_PID=$!
track_pid "$AGAIN_PID"
wait_mount "$MNT" || fail "remount with inside-mount state failed"
TOTAL="$(sed -n 's/^  Total: \([0-9]*\).*/\1/p' "$MNT/.stats" | head -n1)"

if [ "$REAL_DB" = 1 ]; then
    # The database really is on the underlying filesystem, so the projection
    # must be genuinely usable — no illusion either way.
    [ "$TOTAL" = 1 ] || fail "the underlying database exists but the remount reports Total=$TOTAL"
    [ -f "$MNT/data/seed.torrent/seed.bin" ] || fail "the underlying database exists but the projection is missing"
    [ "$(stat -c '%s' "$MNT/data/seed.torrent/seed.bin")" = 65536 ] || fail "the projection's size differs after the remount"
else
    [ "$TOTAL" = 0 ] || fail "no underlying database exists but the remount still reports Total=$TOTAL — a persistence illusion"
    [ -e "$MNT/data/seed.torrent" ] && fail "the projection survived without any underlying state"
fi

# Cache half: what the remount serves must match what actually survived.  A
# cache that really is on the underlying filesystem must serve the re-read
# without downloading; one that is gone may leave the read failing or make it
# download again — but it must never be served as if pieces were there.
SECOND_RC=0
SECOND_LOG_START="$(log_offset)"
read_retry "$MNT/data/seed.torrent/seed.bin" "$W/again.out" 3 || SECOND_RC=$?
SECOND_DIAG=""
if [ "$SECOND_RC" = 0 ]; then
    cmp -s "$W/again.out" "$SRC_FILE" || fail "the remounted read returned the wrong bytes"
else
    SECOND_ERRNO="$(read_errno_name "$W/read.err")"
    if [ "$REAL_DB" = 1 ]; then
        # The projection is genuinely there, so a failed read still has to be
        # one of the contract's classified outcomes.
        require_classified_stall "the remounted read" "$SECOND_ERRNO" "$W/read.err" "$SECOND_LOG_START"
        SECOND_DIAG="$LAST_DIAG"
        echo "  remounted read failed: $SECOND_ERRNO ($SECOND_DIAG)"
    else
        # No underlying state: the path is gone, so ENOENT is the honest
        # failure.  Record it rather than accepting an arbitrary error.
        [ "$SECOND_ERRNO" = ENOENT ] || {
            cat "$W/read.err" >&2
            fail "the projection is gone but the remounted read failed with ${SECOND_ERRNO:-an unrecognized error} instead of ENOENT"
        }
        echo "  remounted read failed: ENOENT (no underlying database, projection absent)"
    fi
fi
SERVED_SECOND="$(peer_served)"
DELTA=$(( ${SERVED_SECOND:-0} - ${SERVED_FIRST:-0} ))
if [ "$CACHE_PRESENT" = 1 ]; then
    [ "$SECOND_RC" = 0 ] || fail "cache pieces exist on the underlying filesystem but the remount could not serve the read"
    [ "$DELTA" -eq 0 ] \
        || fail "cache pieces survived on the underlying filesystem yet the remount re-downloaded $DELTA pieces — a persistence illusion"
elif [ "$SECOND_RC" = 0 ] && [ "$DELTA" -le 0 ]; then
    fail "no cache pieces survived on the underlying filesystem yet the remount served the read without downloading — a persistence illusion"
fi

echo "TC-negative-03: PASS (default state outside the mount; in-mount state recorded as db_present=$REAL_DB cache_pieces=$CACHE_PRESENT read_errno=$FIRST_ERRNO again_errno=$SECOND_ERRNO read_ok=$([ "$FIRST_RC" = 0 ] && echo yes || echo no) again_ok=$([ "$SECOND_RC" = 0 ] && echo yes || echo no), remount consistent, no illusion: $DELTA pieces re-downloaded)"
