#!/usr/bin/env bash
# Reproducible read-path benchmark for a mounted torrentfs daemon.
#
# Starts the self-seed swarm (local tracker + seeder, 127.0.0.1 only) and one
# torrentfs daemon, ingests the single-file torrent, then drives
# `ci/bench_read_path.py` against the mount. One invocation produces one
# build's full result set; compare two builds by running it once per binary:
#
#   cold read (swarm) → L1 hot read → L2 hot read (4 KiB + sustained +
#   sequential) → `.stats` render → idle daemon CPU → watched `.stats`
#   snapshot tick → concurrent reads (4 client processes: different files,
#   different ranges, one piece, piece boundary) → parked-read poll loop CPU
#
# Usage: ci/run_read_path_bench.sh [--binary PATH] [--payload-mib N]
#                                  [--keep] [--label NAME]
#
# Environment notes: requires /dev/fuse, fusermount(3), python3 and a built
# release binary (default target/release/torrentfs). The payload is 64 MiB
# (256 pieces of 256 KiB) unless --payload-mib overrides it. Set
# TORRENTFS_SELFSEED_BIN to reuse a prebuilt seeder example binary from
# another build (e.g. the baseline commit) instead of rebuilding it.
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT_DIR/target/release/torrentfs}"
PAYLOAD_MIB=64
KEEP=0
LABEL="baseline"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --binary) BIN="$2"; shift 2 ;;
        --payload-mib) PAYLOAD_MIB="$2"; shift 2 ;;
        --keep) KEEP=1; shift ;;
        --label) LABEL="$2"; shift 2 ;;
        *) echo "run_read_path_bench: unknown option: $1" >&2; exit 2 ;;
    esac
done

[[ -x "$BIN" ]] || { echo "missing executable binary: $BIN" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "python3 required" >&2; exit 1; }
[ -c /dev/fuse ] || { echo "no /dev/fuse" >&2; exit 1; }

WORK="$(mktemp -d "${TMPDIR:-/tmp}/torrentfs-bench.XXXXXX")"
MNT="$WORK/mnt"
CACHE="$WORK/cache"
STATE="$WORK/state"
SEED="$WORK/seed"
mkdir -p "$MNT" "$CACHE" "$STATE" "$SEED"

cat > "$WORK/config.toml" <<'TOML'
[timeouts]
read_timeout_secs = 20
peer_discovery_wait_secs = 12
no_seeder_read_timeout_secs = 4
[connections]
listen_interfaces = "127.0.0.1:0"
[local_discovery]
lsd_enabled = false
upnp_enabled = false
natpmp_enabled = false
[dht]
enabled = false
TOML

DAEMON_PID=""
SEED_PID=""

unmount_path() {
    fusermount3 -u -z "$1" >/dev/null 2>&1 \
        || fusermount -u -z "$1" >/dev/null 2>&1 || true
}

cleanup() {
    if [ -n "$DAEMON_PID" ]; then
        kill -TERM "$DAEMON_PID" >/dev/null 2>&1 || true
        for _ in $(seq 1 40); do
            kill -0 "$DAEMON_PID" 2>/dev/null || break
            sleep 0.25
        done
        kill -KILL "$DAEMON_PID" >/dev/null 2>&1 || true
    fi
    unmount_path "$MNT"
    if [ -n "$SEED_PID" ]; then
        pkill -TERM -P "$SEED_PID" >/dev/null 2>&1 || true
        kill -TERM "$SEED_PID" >/dev/null 2>&1 || true
    fi
    if [ "$KEEP" = "1" ]; then
        echo "[bench] work dir kept: $WORK" >&2
    else
        rm -rf "$WORK"
    fi
}
trap cleanup EXIT

echo "[bench] label=$LABEL binary=$BIN payload_mib=$PAYLOAD_MIB work=$WORK" >&2

# ── 1. Self-seed swarm (tracker + seeder) ───────────────────────────────
"$ROOT_DIR/ci/run_self_seed_env.sh" --payload-mib "$PAYLOAD_MIB" \
    --tracker-bind 127.0.0.1 --output-dir "$SEED" > "$WORK/seed.log" 2>&1 &
SEED_PID=$!
for _ in $(seq 1 600); do
    grep -q 'seeder\] ready' "$WORK/seed.log" 2>/dev/null && break
    sleep 0.5
done
if ! grep -q 'seeder\] ready' "$WORK/seed.log" 2>/dev/null; then
    echo "[bench] seeder did not become ready" >&2
    tail -20 "$WORK/seed.log" >&2
    exit 1
fi

# ── 2. Daemon ───────────────────────────────────────────────────────────
"$BIN" "$MNT" --cache "$CACHE" --db "$STATE/metadata.db" \
    --config "$WORK/config.toml" --log-level warn \
    --log-file "$WORK/daemon.log" > "$WORK/daemon.out" 2>&1 &
DAEMON_PID=$!
for _ in $(seq 1 240); do
    mountpoint -q "$MNT" && break
    sleep 0.25
done
if ! mountpoint -q "$MNT"; then
    echo "[bench] mount did not appear" >&2
    tail -20 "$WORK/daemon.out" >&2
    exit 1
fi

# ── 3. Ingest the torrent and wait for its data projection ──────────────
cp "$SEED/selfseed.torrent" "$MNT/metadata/"
for _ in $(seq 1 240); do
    [ -f "$MNT/data/selfseed.torrent/selfseed" ] && break
    sleep 0.25
done
if [ ! -f "$MNT/data/selfseed.torrent/selfseed" ]; then
    echo "[bench] data file did not appear after ingest" >&2
    exit 1
fi
# Let the first announce round-trip settle so the cold read finds the seeder.
sleep 1

# ── 4. Workload ─────────────────────────────────────────────────────────
if ! python3 "$ROOT_DIR/ci/bench_read_path.py" \
    --mount "$MNT" \
    --daemon-pid "$DAEMON_PID" \
    --seeder-pid "$SEED_PID" \
    --spare-torrent "$SEED/movie.torrent" \
    --out-dir "$WORK" | tee "$WORK/results.txt"; then
    echo "[bench] driver failed" >&2
    exit 1
fi

echo "" >&2
echo "[bench] results ($LABEL):" >&2
sed 's/\t/\t= /' "$WORK/results.txt" >&2

if [ "$KEEP" = "1" ]; then
    echo "$WORK" > "$ROOT_DIR/.bench-last-dir"
fi
