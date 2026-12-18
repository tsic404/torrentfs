#!/usr/bin/env bash
# Cache re-read: the first read lands the file on disk and the second read is
# served from the cache without asking the swarm for any block.
#
# Design traceability: acceptance case TC-cache-01 / AC-30 (`docs/03-acceptance.md`
# §D AC-30; `docs/verification/cache.md`), contracts C-4.1.2 (a disk cache hit
# serves synchronously without network) and C-5.1 (cache budget and hit count).
#
# Container-executable form: released binary.  The fixture peer counts REQUEST
# messages, not PIECE replies: a cold read can leave duplicate replies arriving
# late, but only a new request is the client going back to the swarm.  After
# the cold read the carrier resets the peer: every client connection is closed
# and the counters start a new epoch, so any request counted after the reset
# necessarily belongs to a connection opened for the second read.  The peer
# tags state writes with fresh tokens and stops on a failed write, so an
# unreadable, stale or dead observation fails the case instead of passing it.
#
# Usage: ./tests/acceptance/cache_reread_no_refetch.sh [torrentfs_binary] [mountpoint]
# Exit: 0 = pass, 1 = fail, 2 = skip (no FUSE in this environment).
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${1:-/usr/local/bin/torrentfs}"
MNT="${2:-/tmp/torrentfs_acceptance_cache_reread}"
# shellcheck source=/dev/null
source "$ROOT_DIR/tests/acceptance/lib_acceptance_env.sh"
require_fuse
env_init cache-reread
write_fast_config

nonce() {
    printf '%s-%s-%s\n' "$$" "$RANDOM" "$(date +%s%N)"
}

SRC="$(payload_patterned payload.bin 4194304)"
tracker_start
build_torrent "$TORRENT_FILES/seed.torrent" --name seed.bin --content "$SRC" \
    --piece-length 262144 --tracker "$TRACKER_URL"
PEER_CONTROL="$W/peer.control"
peer_start "$INFOHASH" "$PIECE_LENGTH" "$SRC"
wait_peer_known "$INFOHASH" 1 || fail "peer never registered with the tracker"

daemon_start
ingest "$TORRENT" >/dev/null
wait_peer_known "$INFOHASH" 2 || fail "client never announced to the tracker"
FILE="$MNT/data/seed.torrent/seed.bin"

# ── Cold read: download into the cache ─────────────────────────────────
read_retry "$FILE" "$W/first" 3 || fail "cold read failed"
cmp -s "$W/first" "$SRC" || fail "cold read content differs from the source"
CACHE_BYTES="$(du -sb "$CACHE_DIR" | cut -f1)"
[ "${CACHE_BYTES:-0}" -gt 0 ] || fail "cache directory is still empty after the cold read"
HITS_BEFORE="$(sed -n 's/^  Hits: \([0-9]*\).*/\1/p' "$MNT/.stats" | head -n1)"
PIECES_LINE="$(grep -m1 '^Cache:' "$MNT/data/seed.torrent/.stats")"

COLD_SYNC="$(nonce)"
peer_sync "$COLD_SYNC" || fail "fixture peer observation invalid: no fresh snapshot after the cold read"
COLD_REQUESTS="$(peer_requests)"
COLD_SERVED="$(peer_served)"
COLD_UNIQUE="$(peer_unique)"
[ "${COLD_REQUESTS:-0}" -gt 0 ] || fail "fixture peer received no REQUEST during the cold read"
echo "  cold read: requests=$COLD_REQUESTS served=$COLD_SERVED unique=$COLD_UNIQUE cache=${CACHE_BYTES}B hits=$HITS_BEFORE '${PIECES_LINE}'"

# ── Reset barrier before the second read ───────────────────────────────
# The peer drains already-delivered requests, closes every client connection
# and clears its counters, so a late cold-read reply can no longer grow the
# observation and a request counted from here on must have been sent on a
# connection opened after this point.
EPOCH="$(nonce)"
peer_reset "$EPOCH" || fail "fixture peer observation invalid: reset barrier not acknowledged"

# ── Second read: must come from the cache alone ────────────────────────
read_retry "$FILE" "$W/second" 1 || fail "second read failed"
cmp -s "$W/second" "$SRC" || fail "second read content differs from the source"
# The barrier already separates the epochs; this settle only widens the
# capture window for any request a background path might issue after the read.
sleep 0.5
SYNC="$(nonce)"
peer_sync "$SYNC" || fail "fixture peer observation invalid: no fresh snapshot after the second read"
kill -0 "$PEER_PID" 2>/dev/null || fail "fixture peer is not running; observation invalid"
[ "$(peer_field epoch)" = "$EPOCH" ] || fail "fixture peer epoch changed; observation invalid"
[ "$(peer_field port)" = "$PEER_PORT" ] || fail "fixture peer state does not match its port; observation invalid"
REQUESTS_AFTER="$(peer_requests)"
SERVED_AFTER="$(peer_served)"
UNIQUE_AFTER="$(peer_unique)"
[ "${REQUESTS_AFTER:-x}" = "0" ] \
    || fail "second read went back to the swarm: peer received ${REQUESTS_AFTER:-?} new block request(s) after the cold read"

HITS_AFTER="$(sed -n 's/^  Hits: \([0-9]*\).*/\1/p' "$MNT/.stats" | head -n1)"
[ "${HITS_AFTER:-0}" -gt "${HITS_BEFORE:-0}" ] \
    || fail "cache hit counter did not grow (${HITS_BEFORE} → ${HITS_AFTER})"
CACHE_BYTES_AFTER="$(du -sb "$CACHE_DIR" | cut -f1)"
[ "$CACHE_BYTES_AFTER" -ge "$CACHE_BYTES" ] || fail "cache usage shrank across the hit"

echo "cache-reread: PASS (second read served from cache: hits ${HITS_BEFORE}→${HITS_AFTER}, no new swarm request; cold read requests=$COLD_REQUESTS served=$COLD_SERVED unique=$COLD_UNIQUE, post-reset new requests=$REQUESTS_AFTER replies=$SERVED_AFTER distinct=$UNIQUE_AFTER, cache=${CACHE_BYTES_AFTER}B)"
