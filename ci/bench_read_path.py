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
"""

import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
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
