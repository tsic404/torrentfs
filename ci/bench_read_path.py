#!/usr/bin/env python3
"""Read-path benchmark driver for a mounted torrentfs instance.

Drives a fixed workload against the mounted single-file torrent seeded by
`ci/run_self_seed_env.sh` and prints `phase.metric<TAB>value` lines so a
before/after comparison can be re-run with the same command. Read latencies
are measured around a single `pread(2)`; anything not timed (counter parsing,
`/proc` sampling) sits outside those brackets.

Every phase samples the `.stats` cache counters before and after its workload
and asserts the phase landed in the tier it claims to measure, so a phase
cannot silently measure another cache level (the first hot-L2 sample used to
repeat the warmed L1 key; cold reads used to accept any positive-length
return).

The torrentfs data files open with `FOPEN_DIRECT_IO`, so every `pread` here
reaches the daemon — kernel page cache never stands in for the daemon's L1/L2
paths.

After the read phases the driver also measures the engine work this change
leaves untouched: `.stats`-driven snapshot publishing while watched (1 s
snapshot tick) and the 200 ms parked-read polling loop while one read waits
for a swarm that never arrives.

The concurrent phases run before the parked read: several client processes
issue `pread(2)` at the same time in four shapes (different files, different
ranges of one file, offsets inside one piece, chunk reads straddling piece
boundaries) and report throughput, P99 latency, the dispatch thread's CPU
share and its sampled wait channel. FUSE dispatch is single-threaded
(C-11.5), so the dispatch thread's `futex` samples are the only lock wait
this harness can observe; the cache mutex wait itself is measured in-process
by `tests/read_path_microbench.rs` because `.stats`' Lock wait line is a
frozen reserved field (C-6.2.6).
"""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def ns_now():
    return time.perf_counter_ns()


def percentile(sorted_ns, fraction):
    if not sorted_ns:
        return 0.0
    index = min(len(sorted_ns) - 1, int(len(sorted_ns) * fraction))
    return sorted_ns[index] / 1000.0


def emit(phase, metrics):
    for key, value in metrics.items():
        print(f"{phase}.{key}\t{value}")


def require(condition, message):
    if not condition:
        print(f"bench check failed: {message}", file=sys.stderr)
        sys.exit(1)


def latency_metrics(lat_ns):
    if not lat_ns:
        return {}
    ordered = sorted(lat_ns)
    return {
        "n": len(ordered),
        "mean_us": round(sum(ordered) / len(ordered) / 1000.0, 1),
        "p50_us": round(percentile(ordered, 0.50), 1),
        "p99_us": round(percentile(ordered, 0.99), 1),
        "max_us": round(ordered[-1] / 1000.0, 1),
    }


def daemon_cpu_ms(pid):
    with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as handle:
        fields = handle.read().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    return ticks * 1000.0 / os.sysconf("SC_CLK_TCK")


def thread_cpu_ns(pid):
    """(all threads CPU ns, torrent-engine thread CPU ns) from /proc schedstat."""
    total = 0
    engine = 0
    task_dir = f"/proc/{pid}/task"
    try:
        tids = os.listdir(task_dir)
    except OSError:
        return 0, 0
    for tid in tids:
        try:
            with open(f"{task_dir}/{tid}/comm", "r", encoding="utf-8") as handle:
                name = handle.read().strip()
            with open(f"{task_dir}/{tid}/schedstat", "r", encoding="utf-8") as handle:
                runtime_ns = int(handle.read().split()[0])
        except (OSError, ValueError, IndexError):
            continue
        total += runtime_ns
        if name == "torrent-engine":
            engine += runtime_ns
    return total, engine


def read_text(path):
    with open(path, "rb") as handle:
        return handle.read().decode("utf-8", "replace")


# `.stats` formats counts with thousands separators (`hits 2,001`).
_NUM = r"([\d,]+)"
READ_COUNTERS = {
    "L1": re.compile(rf"Cache L1 \(memory\):\s+hits {_NUM}\s+misses {_NUM}"),
    "L2": re.compile(rf"Cache L2 \(disk\):\s+hits {_NUM}\s+misses {_NUM}"),
    "L3": re.compile(rf"Cache L3 \(metadata\):\s+hits {_NUM}\s+misses {_NUM}"),
    "deferred": re.compile(
        rf"Deferred reads:\s+{_NUM}\s+Pending:\s+{_NUM} current / {_NUM} peak"
    ),
    "poll": re.compile(rf"Poll hit rate:\s+hits {_NUM} / checks {_NUM}"),
}


def parse_number(text):
    return int(text.replace(",", ""))


def parse_read_counters(stats_text):
    counters = {}
    for name, pattern in READ_COUNTERS.items():
        match = pattern.search(stats_text)
        if not match:
            continue
        if name == "deferred":
            counters["deferred"] = parse_number(match.group(1))
            counters["pending_current"] = parse_number(match.group(2))
            counters["pending_peak"] = parse_number(match.group(3))
        elif name == "poll":
            counters["poll_hits"] = parse_number(match.group(1))
            counters["poll_checks"] = parse_number(match.group(2))
        else:
            counters[f"{name.lower()}_hits"] = parse_number(match.group(1))
            counters[f"{name.lower()}_misses"] = parse_number(match.group(2))
    return counters


def counter_delta(before, after):
    delta = {}
    for key, value in after.items():
        delta[key] = value - before.get(key, 0)
    return delta


def pread_timed(fd, size, offset):
    start = ns_now()
    data = os.pread(fd, size, offset)
    elapsed = ns_now() - start
    return data, elapsed


def hot_l2_offset(index, small, size):
    """Stride the file by 2*small, skipping the warmed L1 key at offset 0."""
    offset = ((index + 1) * small * 2) % (size - small)
    if offset == 0:
        offset = small
    return offset


def process_alive(pid):
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as handle:
            state = handle.read().rsplit(")", 1)[1].split()[0]
    except (OSError, IndexError):
        return False
    return state not in ("Z", "X")


def child_pids(pid):
    try:
        with open(f"/proc/{pid}/task/{pid}/children", "r", encoding="utf-8") as handle:
            return [int(token) for token in handle.read().split()]
    except (OSError, ValueError):
        return []


def stop_process_tree(pid, timeout_secs=5.0):
    """Stop the self-seed script and its seeder/tracker child."""
    deadline = time.monotonic() + timeout_secs
    while time.monotonic() < deadline:
        targets = [pid] + child_pids(pid)
        alive = [target for target in targets if process_alive(target)]
        if not alive:
            return
        for target in alive:
            try:
                os.kill(target, signal.SIGTERM)
            except ProcessLookupError:
                pass
        time.sleep(0.1)
    for target in [pid] + child_pids(pid):
        try:
            os.kill(target, signal.SIGKILL)
        except ProcessLookupError:
            pass


def find_fuse_dispatch_tid(pid):
    """Return the fuser session thread id, or None when it cannot be identified."""
    task_dir = f"/proc/{pid}/task"
    try:
        tids = os.listdir(task_dir)
    except OSError:
        return None
    for tid in tids:
        try:
            comm = read_text(f"{task_dir}/{tid}/comm").strip()
            wchan = read_text(f"{task_dir}/{tid}/wchan").strip()
        except OSError:
            continue
        if comm == "torrentfs" and "fuse" in wchan:
            return int(tid)
    return None


def thread_cpu_and_switches(pid, tid):
    """(runtime ns, voluntary context switches) of one thread."""
    runtime_ns = int(read_text(f"/proc/{pid}/task/{tid}/schedstat").split()[0])
    status = read_text(f"/proc/{pid}/task/{tid}/status")
    match = re.search(r"voluntary_ctxt_switches:\s+(\d+)", status)
    switches = int(match.group(1)) if match else 0
    return runtime_ns, switches


def parse_wchan_counts(text):
    counts = {}
    for token in text.strip().split(","):
        if not token:
            continue
        name, _, count = token.partition("=")
        counts[name] = counts.get(name, 0) + int(count)
    return counts


def classify_wchan(name):
    if name == "0":
        return "running"
    if "futex" in name:
        return "futex"
    if "fuse" in name:
        return "fuse_wait"
    return "other"


CONCURRENT_WORKER = r'''
import json
import os
import sys
import time

path = sys.argv[1]
offsets = [int(token) for token in sys.argv[2].split(",")]
read_size = int(sys.argv[3])
start_ns = int(sys.argv[4])
end_ns = int(sys.argv[5])
expected = sys.argv[6]
out_path = sys.argv[7]

expected_blob = expected.encode("ascii") * read_size if expected else None
fd = os.open(path, os.O_RDONLY)
while time.monotonic_ns() < start_ns:
    time.sleep(0.0005)
lat_ns = []
ops = 0
index = 0
first_error = ""
while time.monotonic_ns() < end_ns:
    offset = offsets[index % len(offsets)]
    tick = time.perf_counter_ns()
    data = os.pread(fd, read_size, offset)
    lat_ns.append(time.perf_counter_ns() - tick)
    ops += 1
    if not first_error:
        if len(data) != read_size:
            first_error = f"short read {len(data)}/{read_size} at offset {offset}"
        elif expected_blob is not None and data != expected_blob:
            first_error = f"content mismatch at offset {offset}"
    index += 1
os.close(fd)
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump({"ops": ops, "bytes": ops * read_size, "lat_ns": lat_ns,
               "first_error": first_error}, handle)
'''


WCHAN_SAMPLER = r'''
import sys
import time

pid = sys.argv[1]
tid = sys.argv[2]
end_ns = int(sys.argv[3])
path = f"/proc/{pid}/task/{tid}/wchan"
counts = {}
while time.monotonic_ns() < end_ns:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            wchan = handle.read().strip() or "0"
    except OSError:
        break
    counts[wchan] = counts.get(wchan, 0) + 1
    time.sleep(0.0005)
print(",".join(f"{name}={count}" for name, count in sorted(counts.items())))
'''


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mount", required=True)
    parser.add_argument("--daemon-pid", type=int, required=True)
    parser.add_argument("--relative-file", default="data/selfseed.torrent/selfseed")
    parser.add_argument("--chunk", type=int, default=131072)
    parser.add_argument("--small", type=int, default=4096)
    parser.add_argument("--iters", type=int, default=2000)
    parser.add_argument("--stats-iters", type=int, default=200)
    parser.add_argument("--hot-seq-passes", type=int, default=2)
    parser.add_argument("--sustain-secs", type=float, default=2.5)
    parser.add_argument("--idle-secs", type=float, default=3.0)
    parser.add_argument("--settle-secs", type=float, default=2.5)
    parser.add_argument("--watch-secs", type=float, default=3.0)
    parser.add_argument("--watch-interval-ms", type=float, default=200.0)
    parser.add_argument("--pending-secs", type=float, default=3.0)
    parser.add_argument("--pending-poll-ms", type=float, default=200.0)
    parser.add_argument("--seeder-pid", type=int, default=None)
    parser.add_argument("--spare-torrent", default=None)
    parser.add_argument(
        "--spare-relative-file", default="data/movie.torrent/movie/file_A"
    )
    parser.add_argument("--concurrent-threads", type=int, default=4)
    parser.add_argument("--concurrent-secs", type=float, default=1.5)
    parser.add_argument("--piece-length", type=int, default=262144)
    parser.add_argument("--out-dir", default=None)
    args = parser.parse_args()

    data_path = os.path.join(args.mount, args.relative_file)
    torrent_name = args.relative_file.split("/")[1]
    global_stats_path = os.path.join(args.mount, ".stats")
    torrent_stats_path = os.path.join(args.mount, "data", torrent_name, ".stats")
    size = os.path.getsize(data_path)
    emit("env", {"payload_bytes": size, "chunk": args.chunk, "small": args.small,
                 "iters": args.iters, "daemon_pid": args.daemon_pid})

    def sample_counters():
        return parse_read_counters(read_text(global_stats_path))

    def finish_phase(phase, before):
        delta = counter_delta(before, sample_counters())
        emit(phase, {f"delta_{key}": value for key, value in delta.items()})
        return delta

    def expect(delta, phase, **expected):
        for key, value in expected.items():
            actual = delta.get(key, 0)
            require(actual == value, f"{phase}: {key} expected {value}, got {actual}")

    def expect_untouched(delta, phase):
        expect(delta, phase, l1_hits=0, l1_misses=0, l2_hits=0, l2_misses=0,
               l3_hits=0, l3_misses=0, deferred=0)

    fd = os.open(data_path, os.O_RDONLY)

    # Cold pass: sequential read of the whole file through the swarm. Every
    # chunk must arrive whole and the byte total must cover the file.
    cold_lat = []
    cold_bytes = 0
    cold_chunks = (size + args.chunk - 1) // args.chunk
    cold_before = sample_counters()
    start = ns_now()
    for offset in range(0, size, args.chunk):
        want = min(args.chunk, size - offset)
        data, elapsed = pread_timed(fd, want, offset)
        if len(data) != want:
            print(f"cold short read at offset {offset}: {len(data)}/{want}",
                  file=sys.stderr)
            sys.exit(1)
        cold_bytes += len(data)
        cold_lat.append(elapsed)
    cold_total_ms = (ns_now() - start) / 1e6
    require(cold_bytes == size,
            f"cold pass returned {cold_bytes} of {size} bytes")
    emit("cold_seq", latency_metrics(cold_lat))
    emit("cold_seq", {
        "total_ms": round(cold_total_ms, 1),
        "bytes": cold_bytes,
        "mib_per_s": round(cold_bytes / (1024 * 1024) / (cold_total_ms / 1000.0), 1),
    })
    cold_delta = finish_phase("cold_seq", cold_before)
    expect(cold_delta, "cold_seq", l1_hits=0, l3_misses=1)
    require(cold_delta.get("l1_misses", 0) >= cold_chunks,
            f"cold_seq: only {cold_delta.get('l1_misses', 0)} L1 misses for "
            f"{cold_chunks} chunk reads")
    require(cold_delta.get("l3_hits", 0) == cold_delta.get("l1_misses", 0) - 1,
            "cold_seq: each L1 miss should consult the metadata cache once")
    require(cold_delta.get("l2_hits", 0) + cold_delta.get("l2_misses", 0)
            == cold_delta.get("l1_misses", 0),
            "cold_seq: every L1 miss must count as one L2 hit or miss")
    require(cold_delta.get("deferred", 0) == cold_delta.get("l2_misses", 0),
            "cold_seq: every L2 miss must defer exactly one read")
    require(cold_delta.get("l2_misses", 0) >= 1,
            "cold_seq: expected at least one L2 miss on an empty cache")

    # Warm the single hot L1 entry (first read misses L1, then it stays).
    warm_before = sample_counters()
    warm_data, warm_ns = pread_timed(fd, args.small, 0)
    require(len(warm_data) == args.small,
            f"warm read returned {len(warm_data)} of {args.small} bytes")
    emit("warm", {"bytes": len(warm_data), "us": round(warm_ns / 1000.0, 1)})
    warm_delta = finish_phase("warm", warm_before)
    expect(warm_delta, "warm", l1_hits=0, l1_misses=1, l3_hits=1, l3_misses=0,
           l2_hits=1, l2_misses=0, deferred=0)

    # Hot L1: repeat the same (offset, size) so every read after the warm-up
    # is served from the in-process L1 range cache.
    hot_l1_before = sample_counters()
    l1_lat = []
    for _ in range(args.iters):
        data, elapsed = pread_timed(fd, args.small, 0)
        l1_lat.append(elapsed)
        if len(data) != args.small:
            print("hot_l1 short read", file=sys.stderr)
            sys.exit(1)
    emit("hot_l1", latency_metrics(l1_lat))
    emit("hot_l1", {
        "mib_per_s": round(
            args.iters * args.small / (1024 * 1024) / (sum(l1_lat) / 1e9), 1
        )
    })
    hot_l1_delta = finish_phase("hot_l1", hot_l1_before)
    expect(hot_l1_delta, "hot_l1", l1_hits=args.iters, l1_misses=0, l3_hits=0,
           l3_misses=0, l2_hits=0, l2_misses=0, deferred=0)

    # Hot L2 small reads: distinct offsets walking the file in 8 KiB steps,
    # starting past the warmed L1 key at offset 0, so the L1 key
    # (file_id:offset:size) never repeats and every read exercises the L2
    # precheck + disk read path.
    l2_small_offsets = [
        hot_l2_offset(index, args.small, size) for index in range(args.iters)
    ]
    require(l2_small_offsets[0] != 0,
            "hot_l2_small: first read repeats the warmed L1 key (offset 0)")
    require(len(set(l2_small_offsets)) == len(l2_small_offsets),
            "hot_l2_small: offset cycle is shorter than --iters")
    metadata_path = None
    if args.out_dir:
        metadata_path = os.path.join(args.out_dir, "cache", "cache_metadata.txt")
    l2_small_lat = []
    rewrite_count = 0
    last_metadata_sig = None
    if metadata_path and os.path.exists(metadata_path):
        stat = os.stat(metadata_path)
        last_metadata_sig = (stat.st_mtime_ns, stat.st_size)
    l2_small_before = sample_counters()
    cpu_start_ms = daemon_cpu_ms(args.daemon_pid)
    for offset in l2_small_offsets:
        data, elapsed = pread_timed(fd, args.small, offset)
        l2_small_lat.append(elapsed)
        if len(data) != args.small:
            print(f"hot_l2_small short read at {offset}", file=sys.stderr)
            sys.exit(1)
        if metadata_path and os.path.exists(metadata_path):
            stat = os.stat(metadata_path)
            signature = (stat.st_mtime_ns, stat.st_size)
            if signature != last_metadata_sig:
                rewrite_count += 1
                last_metadata_sig = signature
    cpu_after_small_ms = daemon_cpu_ms(args.daemon_pid)
    emit("hot_l2_small", latency_metrics(l2_small_lat))
    emit("hot_l2_small", {
        "mib_per_s": round(
            args.iters * args.small / (1024 * 1024) / (sum(l2_small_lat) / 1e9), 1
        ),
        "metadata_rewrites": rewrite_count,
        "daemon_cpu_ms": round(cpu_after_small_ms - cpu_start_ms, 1),
        "daemon_cpu_us_per_read": round(
            (cpu_after_small_ms - cpu_start_ms) * 1000.0 / args.iters, 1
        ),
    })
    l2_small_delta = finish_phase("hot_l2_small", l2_small_before)
    expect(l2_small_delta, "hot_l2_small", l1_hits=0, l1_misses=args.iters,
           l3_hits=args.iters, l3_misses=0, l2_hits=args.iters, l2_misses=0,
           deferred=0)

    # Sustained hot L2: keep reading distinct 4 KiB ranges for long enough
    # that the engine's ~1 s cache-metadata flush fires, so its CPU cost and
    # metadata rewrites show up in the measurement.
    sustained_before = sample_counters()
    sustained_lat = []
    sustained_rewrites = 0
    last_metadata_sig = None
    if metadata_path and os.path.exists(metadata_path):
        stat = os.stat(metadata_path)
        last_metadata_sig = (stat.st_mtime_ns, stat.st_size)
    cpu_start_ms = daemon_cpu_ms(args.daemon_pid)
    sustained_start = ns_now()
    index = args.iters
    sustained_reads = 0
    while (ns_now() - sustained_start) < args.sustain_secs * 1e9:
        offset = hot_l2_offset(index, args.small, size)
        data, elapsed = pread_timed(fd, args.small, offset)
        sustained_lat.append(elapsed)
        if len(data) != args.small:
            print(f"hot_l2_sustained short read at {offset}", file=sys.stderr)
            sys.exit(1)
        index += 1
        sustained_reads += 1
        if metadata_path and os.path.exists(metadata_path):
            stat = os.stat(metadata_path)
            signature = (stat.st_mtime_ns, stat.st_size)
            if signature != last_metadata_sig:
                sustained_rewrites += 1
                last_metadata_sig = signature
    sustained_total_ms = (ns_now() - sustained_start) / 1e6
    cpu_after_sustained_ms = daemon_cpu_ms(args.daemon_pid)
    emit("hot_l2_sustained", latency_metrics(sustained_lat))
    emit("hot_l2_sustained", {
        "secs": round(sustained_total_ms / 1000.0, 2),
        "mib_per_s": round(
            sustained_reads * args.small / (1024 * 1024)
            / (sustained_total_ms / 1000.0), 1
        ),
        "metadata_rewrites": sustained_rewrites,
        "daemon_cpu_ms": round(cpu_after_sustained_ms - cpu_start_ms, 1),
        "daemon_cpu_us_per_read": round(
            (cpu_after_sustained_ms - cpu_start_ms) * 1000.0
            / max(sustained_reads, 1), 1
        ),
    })
    sustained_delta = finish_phase("hot_l2_sustained", sustained_before)
    expect(sustained_delta, "hot_l2_sustained", l1_hits=0,
           l1_misses=sustained_reads, l3_hits=sustained_reads, l3_misses=0,
           l2_hits=sustained_reads, l2_misses=0, deferred=0)

    # Hot L2 sequential: chunk-sized reads at shifted offsets (distinct from
    # the cold pass offsets, so L1 misses), repeated for throughput.
    seq_before = sample_counters()
    seq_lat = []
    seq_bytes = 0
    seq_calls = 0
    start = ns_now()
    for pass_index in range(args.hot_seq_passes):
        shift = (pass_index + 1) * 4096
        for offset in range(shift, size - args.chunk, args.chunk):
            data, elapsed = pread_timed(fd, args.chunk, offset)
            seq_lat.append(elapsed)
            seq_bytes += len(data)
            seq_calls += 1
            if len(data) != args.chunk:
                print(f"hot_l2_seq short read at {offset}", file=sys.stderr)
                sys.exit(1)
    seq_total_ms = (ns_now() - start) / 1e6
    emit("hot_l2_seq", latency_metrics(seq_lat))
    emit("hot_l2_seq", {
        "total_ms": round(seq_total_ms, 1),
        "bytes": seq_bytes,
        "mib_per_s": round(seq_bytes / (1024 * 1024) / (seq_total_ms / 1000.0), 1),
    })
    seq_delta = finish_phase("hot_l2_seq", seq_before)
    expect(seq_delta, "hot_l2_seq", l1_hits=0, l3_misses=0, l2_misses=0,
           deferred=0)
    require(seq_delta.get("l1_misses", 0) >= seq_calls,
            f"hot_l2_seq: {seq_delta.get('l1_misses', 0)} L1 misses for "
            f"{seq_calls} chunk reads")
    expect(seq_delta, "hot_l2_seq", l2_hits=seq_delta.get("l1_misses", 0),
           l3_hits=seq_delta.get("l1_misses", 0))

    # Stats rendering: every read re-renders the document on the fly. These
    # never touch the data cache, so the read counters must not move.
    stats_reads = []
    stats_bytes = 0
    stats_global_before = sample_counters()
    cpu_stats_start_ms = daemon_cpu_ms(args.daemon_pid)
    start = ns_now()
    for _ in range(args.stats_iters):
        tick = ns_now()
        payload = read_text(global_stats_path)
        stats_reads.append(ns_now() - tick)
        stats_bytes = len(payload)
    stats_total_ms = (ns_now() - start) / 1e6
    cpu_stats_end_ms = daemon_cpu_ms(args.daemon_pid)
    emit("stats_global", latency_metrics(stats_reads))
    emit("stats_global", {
        "bytes": stats_bytes,
        "total_ms": round(stats_total_ms, 1),
        "us_per_read": round(stats_total_ms * 1000.0 / args.stats_iters, 1),
        "daemon_cpu_us_per_read": round(
            (cpu_stats_end_ms - cpu_stats_start_ms) * 1000.0 / args.stats_iters, 1
        ),
    })
    expect_untouched(finish_phase("stats_global", stats_global_before),
                     "stats_global")

    torrent_stats_reads = []
    torrent_stats_bytes = 0
    stats_torrent_before = sample_counters()
    cpu_stats_start_ms = daemon_cpu_ms(args.daemon_pid)
    for _ in range(args.stats_iters):
        tick = ns_now()
        payload = read_text(torrent_stats_path)
        torrent_stats_reads.append(ns_now() - tick)
        torrent_stats_bytes = len(payload)
    torrent_stats_total_ms = sum(torrent_stats_reads) / 1e6
    cpu_stats_end_ms = daemon_cpu_ms(args.daemon_pid)
    emit("stats_torrent", latency_metrics(torrent_stats_reads))
    emit("stats_torrent", {
        "bytes": torrent_stats_bytes,
        "us_per_read": round(
            torrent_stats_total_ms * 1000.0 / args.stats_iters, 1
        ),
        "daemon_cpu_us_per_read": round(
            (cpu_stats_end_ms - cpu_stats_start_ms) * 1000.0 / args.stats_iters, 1
        ),
    })
    expect_untouched(finish_phase("stats_torrent", stats_torrent_before),
                     "stats_torrent")

    # Idle: let earlier `.stats` demand lapse (READER_DEMAND_TTL = 2 s), then
    # measure the engine's own periodic wakeups with no reader watching.
    idle_before = sample_counters()
    time.sleep(args.settle_secs)
    cpu_idle_start = daemon_cpu_ms(args.daemon_pid)
    idle_all_start, idle_engine_start = thread_cpu_ns(args.daemon_pid)
    time.sleep(args.idle_secs)
    cpu_idle_end = daemon_cpu_ms(args.daemon_pid)
    idle_all_end, idle_engine_end = thread_cpu_ns(args.daemon_pid)
    idle_ms = cpu_idle_end - cpu_idle_start
    idle_all_ms = (idle_all_end - idle_all_start) / 1e6
    idle_engine_ms = (idle_engine_end - idle_engine_start) / 1e6
    emit("idle", {
        "cpu_ms": round(idle_ms, 1),
        "cpu_pct_of_core": round(idle_ms / (args.idle_secs * 1000.0) * 100.0, 2),
        "all_threads_cpu_ms": round(idle_all_ms, 3),
        "all_threads_cpu_pct_of_core": round(
            idle_all_ms / (args.idle_secs * 1000.0) * 100.0, 3
        ),
        "engine_cpu_ms": round(idle_engine_ms, 3),
        "engine_cpu_pct_of_core": round(
            idle_engine_ms / (args.idle_secs * 1000.0) * 100.0, 3
        ),
        "secs": args.idle_secs,
    })
    idle_delta = finish_phase("idle", idle_before)
    expect_untouched(idle_delta, "idle")
    expect(idle_delta, "idle", poll_checks=0)

    # Watched `.stats` reads: keep reader demand live so the engine runs its
    # 1 s snapshot publish + session-stats sample.
    time.sleep(args.settle_secs)
    watch_before = sample_counters()
    watch_all_start, watch_engine_start = thread_cpu_ns(args.daemon_pid)
    watch_cpu_start = daemon_cpu_ms(args.daemon_pid)
    watch_start = ns_now()
    watch_reads = 0
    while (ns_now() - watch_start) < args.watch_secs * 1e9:
        read_text(global_stats_path)
        watch_reads += 1
        time.sleep(args.watch_interval_ms / 1000.0)
    watch_elapsed = (ns_now() - watch_start) / 1e9
    watch_all_end, watch_engine_end = thread_cpu_ns(args.daemon_pid)
    watch_cpu_end = daemon_cpu_ms(args.daemon_pid)
    watch_engine_ms = (watch_engine_end - watch_engine_start) / 1e6
    watch_all_ms = (watch_all_end - watch_all_start) / 1e6
    watch_daemon_ms = watch_cpu_end - watch_cpu_start
    emit("snapshot_watch", {
        "secs": round(watch_elapsed, 2),
        "stats_reads": watch_reads,
        "daemon_cpu_ms": round(watch_daemon_ms, 1),
        "all_threads_cpu_ms": round(watch_all_ms, 3),
        "engine_cpu_ms": round(watch_engine_ms, 3),
        "engine_cpu_pct_of_core": round(
            watch_engine_ms / (watch_elapsed * 1000.0) * 100.0, 3
        ),
    })
    expect_untouched(finish_phase("snapshot_watch", watch_before),
                     "snapshot_watch")
    require(watch_engine_ms > 0.0,
            "snapshot_watch: engine thread recorded no CPU, so no snapshot "
            "publish was exercised")

    # Concurrent phases: several client processes issue pread(2) at the same
    # time. FUSE dispatch is single-threaded (C-11.5), so client concurrency
    # queues at the dispatch thread; its CPU share and sampled wait channel
    # show whether the cache mutex or anything else stalls it.
    if args.seeder_pid and args.spare_torrent:
        movie_torrent_name = os.path.basename(args.spare_torrent)
        movie_dir = os.path.dirname(
            os.path.join(args.mount, args.spare_relative_file)
        )
        movie_files = [
            (os.path.join(movie_dir, "file_A"), "a"),
            (os.path.join(movie_dir, "file_B"), "b"),
            (os.path.join(movie_dir, "subdir", "file_C"), "c"),
        ]
        shutil.copyfile(
            args.spare_torrent,
            os.path.join(args.mount, "metadata", movie_torrent_name),
        )
        wait_deadline = time.monotonic() + 15.0
        while time.monotonic() < wait_deadline:
            if all(os.path.isfile(path) for path, _ in movie_files):
                break
            time.sleep(0.05)
        require(all(os.path.isfile(path) for path, _ in movie_files),
                f"concurrent: movie data files did not appear under {movie_dir}")
        # Warm every piece of the movie files so the timed windows measure
        # cached reads instead of the first swarm download.
        for path, _ in movie_files:
            with open(path, "rb") as handle:
                while handle.read(args.chunk):
                    pass

        concurrent_scratch = tempfile.mkdtemp(
            prefix="torrentfs-bench-concurrent-"
        )

        def run_concurrent_phase(phase, workers):
            start_ns = time.monotonic_ns() + 300_000_000
            end_ns = start_ns + int(args.concurrent_secs * 1e9)
            procs = []
            result_paths = []
            for index, (path, offsets, read_size, expected) in enumerate(workers):
                require(len(offsets) > 0,
                        f"{phase}: worker {index} has no offsets")
                result_path = os.path.join(
                    concurrent_scratch, f"{phase}-{index}.json"
                )
                result_paths.append(result_path)
                procs.append(
                    subprocess.Popen(
                        [
                            sys.executable,
                            "-c",
                            CONCURRENT_WORKER,
                            path,
                            ",".join(str(offset) for offset in offsets),
                            str(read_size),
                            str(start_ns),
                            str(end_ns),
                            expected,
                            result_path,
                        ],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                    )
                )
            while time.monotonic_ns() < start_ns - 5_000_000:
                time.sleep(0.0005)
            before = sample_counters()
            dispatch_tid = find_fuse_dispatch_tid(args.daemon_pid)
            dispatch_before = (
                thread_cpu_and_switches(args.daemon_pid, dispatch_tid)
                if dispatch_tid is not None
                else None
            )
            sampler = (
                subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        WCHAN_SAMPLER,
                        str(args.daemon_pid),
                        str(dispatch_tid),
                        str(end_ns),
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
                if dispatch_tid is not None
                else None
            )
            worker_errors = []
            for proc in procs:
                _, stderr = proc.communicate()
                if proc.returncode != 0:
                    worker_errors.append(
                        stderr.decode("utf-8", "replace").strip()
                        or f"worker exit {proc.returncode}"
                    )
            require(not worker_errors,
                    f"{phase}: worker failed: {'; '.join(worker_errors)}")
            sampler_output = ""
            if sampler is not None:
                sampler_output, _ = sampler.communicate()
            after = sample_counters()
            dispatch_after = (
                thread_cpu_and_switches(args.daemon_pid, dispatch_tid)
                if dispatch_tid is not None
                else None
            )
            lat_ns = []
            total_ops = 0
            total_bytes = 0
            for index, result_path in enumerate(result_paths):
                with open(result_path, "r", encoding="utf-8") as handle:
                    result = json.load(handle)
                require(not result["first_error"],
                        f"{phase}: worker {index}: {result['first_error']}")
                total_ops += result["ops"]
                total_bytes += result["bytes"]
                lat_ns.extend(result["lat_ns"])
            require(total_ops > 0, f"{phase}: no reads completed")
            elapsed_s = args.concurrent_secs
            emit(phase, {
                "threads": len(workers),
                "secs": round(elapsed_s, 2),
                "ops": total_ops,
                "ops_per_s": round(total_ops / elapsed_s, 1),
                "mib_per_s": round(total_bytes / (1024 * 1024) / elapsed_s, 1),
            })
            emit(phase, latency_metrics(lat_ns))
            if dispatch_before is not None and dispatch_after is not None:
                dispatch_ms = (dispatch_after[0] - dispatch_before[0]) / 1e6
                emit(phase, {
                    "dispatch_cpu_ms": round(dispatch_ms, 1),
                    "dispatch_cpu_pct_of_core": round(
                        dispatch_ms / (elapsed_s * 1000.0) * 100.0, 1
                    ),
                    "dispatch_voluntary_switches": (
                        dispatch_after[1] - dispatch_before[1]
                    ),
                })
            if sampler_output:
                grouped = {}
                for name, count in parse_wchan_counts(sampler_output).items():
                    key = classify_wchan(name)
                    grouped[key] = grouped.get(key, 0) + count
                samples = sum(grouped.values())
                if samples:
                    emit(phase, {
                        "dispatch_samples": samples,
                        "dispatch_running_pct": round(
                            grouped.get("running", 0) / samples * 100.0, 1
                        ),
                        "dispatch_futex_wait_pct": round(
                            grouped.get("futex", 0) / samples * 100.0, 1
                        ),
                        "dispatch_fuse_wait_pct": round(
                            grouped.get("fuse_wait", 0) / samples * 100.0, 1
                        ),
                    })
            delta = finish_phase(phase, before)
            expect(delta, phase, l2_misses=0, deferred=0)
            # Each FUSE READ may be split into max_read-sized chunks, so a
            # single pread can produce more than one L1 lookup; the counters
            # must still account for every L1 miss down to L2 and L3.
            l1_misses = delta.get("l1_misses", 0)
            l1_events = delta.get("l1_hits", 0) + l1_misses
            require(l1_events >= total_ops,
                    f"{phase}: {l1_events} L1 events for {total_ops} reads")
            require(
                delta.get("l3_hits", 0) + delta.get("l3_misses", 0) == l1_misses,
                f"{phase}: metadata cache events do not match {l1_misses} L1 misses",
            )
            require(
                delta.get("l2_hits", 0) == l1_misses,
                f"{phase}: {delta.get('l2_hits', 0)} L2 hits for {l1_misses} L1 misses",
            )
            emit(phase, {
                "l1_hit_rate": round(delta.get("l1_hits", 0) / l1_events, 3)
            })

        threads = args.concurrent_threads
        piece_length = args.piece_length
        small = args.small
        chunk = args.chunk
        data_size = size
        file_paths = [data_path] + [path for path, _ in movie_files]
        file_expected = ["a"] + [expected for _, expected in movie_files]

        # 1. Different files: one worker per file, all inside the same window.
        distinct_files_workers = []
        for index in range(min(threads, len(file_paths))):
            file_size = os.path.getsize(file_paths[index])
            offsets = [
                (k * 16) % (file_size - small) for k in range(0, 1000)
            ]
            distinct_files_workers.append(
                (file_paths[index], offsets, small, file_expected[index])
            )
        run_concurrent_phase("concurrent_distinct_files",
                             distinct_files_workers)

        # 2. Different ranges: each worker owns one quarter of the file.
        quarter = data_size // threads
        distinct_ranges_workers = []
        for index in range(threads):
            base = index * quarter
            offsets = [base + k * 16 for k in range(0, 1000)]
            distinct_ranges_workers.append((data_path, offsets, small, "a"))
        run_concurrent_phase("concurrent_distinct_ranges",
                             distinct_ranges_workers)

        # 3. Same piece: every worker reads a different offset inside one piece.
        piece_index = 128
        piece_start = piece_index * piece_length
        same_piece_workers = []
        for index in range(threads):
            base = piece_start + index * 1000 * 16
            offsets = [base + k * 16 for k in range(0, 1000)]
            same_piece_workers.append((data_path, offsets, small, "a"))
        run_concurrent_phase("concurrent_same_piece", same_piece_workers)

        # 4. Cross piece: each chunk read straddles a piece boundary.
        cross_piece_workers = []
        for index in range(threads):
            offsets = [
                boundary * piece_length - chunk // 2
                for boundary in range(1 + index, 256, threads)
            ]
            cross_piece_workers.append((data_path, offsets, chunk, "a"))
        run_concurrent_phase("concurrent_cross_piece", cross_piece_workers)

        # Restore the cold state pending_poll expects: drop the movie torrent
        # so its pieces cache and data inodes are purged, then let the parked
        # read re-ingest it as an L2 miss.
        os.unlink(os.path.join(args.mount, "metadata", movie_torrent_name))
        wait_deadline = time.monotonic() + 15.0
        while time.monotonic() < wait_deadline:
            if not os.path.exists(movie_files[0][0]):
                break
            time.sleep(0.05)
        require(not os.path.exists(movie_files[0][0]),
                "concurrent: movie data files were not removed after unlink")
        shutil.rmtree(concurrent_scratch, ignore_errors=True)

    # Parked-read polling: stop the swarm, ingest a second (uncached) torrent
    # and start one real read on it. The engine wakes every 200 ms
    # (PENDING_READ_POLL_INTERVAL) to poll the parked read and republish its
    # snapshot while `Waiting: yes` and `Active readers: 1` are reported.
    if args.seeder_pid and args.spare_torrent:
        pending_before = sample_counters()
        time.sleep(args.settle_secs)
        stop_process_tree(args.seeder_pid)
        spare_name = os.path.basename(args.spare_torrent)
        shutil.copyfile(
            args.spare_torrent,
            os.path.join(args.mount, "metadata", spare_name),
        )
        spare_path = os.path.join(args.mount, args.spare_relative_file)
        spare_stats_path = os.path.join(args.mount, "data", spare_name, ".stats")
        wait_deadline = time.monotonic() + 15.0
        while time.monotonic() < wait_deadline and not os.path.isfile(spare_path):
            time.sleep(0.1)
        require(os.path.isfile(spare_path),
                f"pending_poll: spare data file did not appear: {spare_path}")

        reader = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os, sys; fd = os.open(sys.argv[1], os.O_RDONLY); "
                "os.pread(fd, int(sys.argv[2]), int(sys.argv[3]))",
                spare_path,
                str(args.small),
                "0",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        parked = False
        park_deadline = time.monotonic() + 5.0
        while time.monotonic() < park_deadline:
            counters = sample_counters()
            if counters.get("pending_current", 0) >= (
                pending_before.get("pending_current", 0) + 1
            ):
                parked = True
                break
            time.sleep(0.05)
        require(parked, "pending_poll: parked read did not show up as pending")

        window_before = sample_counters()
        pending_all_start, pending_engine_start = thread_cpu_ns(args.daemon_pid)
        pending_cpu_start = daemon_cpu_ms(args.daemon_pid)
        window_start = ns_now()
        observations = 0
        waiting_yes = 0
        active_readers_max = 0
        waited_max = 0
        pending_max = 0
        while (ns_now() - window_start) < args.pending_secs * 1e9:
            counters = parse_read_counters(read_text(global_stats_path))
            torrent_text = read_text(spare_stats_path)
            pending_max = max(pending_max,
                              counters.get("pending_current", 0))
            if re.search(r"^\s*Waiting: yes\s*$", torrent_text, re.MULTILINE):
                waiting_yes += 1
            match = re.search(r"^\s*Active readers:\s+(\d+)", torrent_text,
                              re.MULTILINE)
            if match:
                active_readers_max = max(active_readers_max, int(match.group(1)))
            match = re.search(r"^\s*Waited:\s+(\d+)s", torrent_text, re.MULTILINE)
            if match:
                waited_max = max(waited_max, int(match.group(1)))
            observations += 1
            time.sleep(args.pending_poll_ms / 1000.0)
        window_elapsed = (ns_now() - window_start) / 1e9
        pending_all_end, pending_engine_end = thread_cpu_ns(args.daemon_pid)
        pending_cpu_end = daemon_cpu_ms(args.daemon_pid)
        pending_engine_ms = (pending_engine_end - pending_engine_start) / 1e6
        pending_all_ms = (pending_all_end - pending_all_start) / 1e6
        pending_daemon_ms = pending_cpu_end - pending_cpu_start
        emit("pending_poll", {
            "secs": round(window_elapsed, 2),
            "observations": observations,
            "waiting_yes": waiting_yes,
            "active_readers_max": active_readers_max,
            "waited_max_s": waited_max,
            "pending_current_max": pending_max,
            "daemon_cpu_ms": round(pending_daemon_ms, 1),
            "all_threads_cpu_ms": round(pending_all_ms, 3),
            "engine_cpu_ms": round(pending_engine_ms, 3),
            "engine_cpu_pct_of_core": round(
                pending_engine_ms / (window_elapsed * 1000.0) * 100.0, 3
            ),
        })
        window_delta = finish_phase("pending_poll_window", window_before)
        expect_untouched(window_delta, "pending_poll_window")
        pending_delta = counter_delta(pending_before, sample_counters())
        emit("pending_poll", {
            f"delta_{key}": value for key, value in pending_delta.items()
        })
        expect(pending_delta, "pending_poll", l1_hits=0, l1_misses=1,
               l2_hits=0, l2_misses=1, deferred=1)
        require(waiting_yes >= 1,
                "pending_poll: parked read never reported Waiting: yes")
        require(active_readers_max >= 1,
                "pending_poll: parked read never reported an active reader")
        require(pending_max >= 1,
                "pending_poll: parked read never showed up as pending")
        require(waited_max >= 1,
                "pending_poll: parked read age never advanced")
        require(pending_engine_ms > 0.0,
                "pending_poll: engine thread recorded no CPU, so the parked-read "
                "poll loop was not exercised")
        reader.kill()
        try:
            reader.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            pass

    final_stats_text = read_text(global_stats_path)
    if args.out_dir:
        with open(os.path.join(args.out_dir, "stats-global.txt"), "w",
                  encoding="utf-8") as handle:
            handle.write(final_stats_text)
        with open(os.path.join(args.out_dir, "stats-torrent.txt"), "w",
                  encoding="utf-8") as handle:
            handle.write(read_text(torrent_stats_path))
        if args.spare_torrent:
            spare_stats_path = os.path.join(
                args.mount, "data", os.path.basename(args.spare_torrent), ".stats"
            )
            if os.path.exists(spare_stats_path):
                with open(os.path.join(args.out_dir, "stats-spare-torrent.txt"),
                          "w", encoding="utf-8") as handle:
                    handle.write(read_text(spare_stats_path))

    os.close(fd)


if __name__ == "__main__":
    main()
