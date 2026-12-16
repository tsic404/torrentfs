#!/usr/bin/env bash
# Design acceptance case TC-ingest-06: a non-bencode `.torrent` write is
# rejected at close with `EINVAL` and leaves no `data/` projection; a same-name
# retry started at once is judged by its content alone — still invalid stays
# rejected, valid content is accepted and its projection appears inside the
# design's 200 ms window (AC-06; contracts C-2.4.2 / C-2.4.4).
#
# Mount form.  The service-layer module (`test_tc_ingest_06.rs`) can only see
# the daemon's verdict; the kernel-side residue (the rejected file's dentry and
# the `data/` name looked up while it was absent) is visible only on a mount.
# Here the `data/` name is probed while the write is rejected — caching a
# negative dentry — and the valid retry must project with no sleep, so removing
# the rejection path's `inval_data_entry` leaves the stale negative entry in
# place and fails the case.
#
# The same-name probes run in the rejecting write's own process: the kernel
# sends FUSE `RELEASE` in the background, and the rejection's entry
# invalidation may land after the first retry.  A fresh process would give the
# notification time to win and hide exactly the interleaving this case has to
# reject (contract C-2.4.4).
#
# Usage: ./tests/acceptance/torrent_rejection_retry.sh [torrentfs_binary] [mountpoint]
# Exit: 0 = pass, 1 = fail, 2 = skipped (no FUSE 3 mount capability).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${1:-$ROOT_DIR/target/release/torrentfs}"
MNT="${2:-/tmp/torrentfs_acceptance_rejection_retry}"

# Self-gate: libfuse2's fusermount rejects the daemon's non-empty mountpoint
# (it carries `.torrentfs.lock`); only a fuse3 environment can run this.
command -v fusermount3 >/dev/null 2>&1 || {
    echo "torrent_rejection_retry: SKIP — fusermount3 (libfuse3) is required for a mount" >&2
    exit 2
}
[ -e /dev/fuse ] || { echo "torrent_rejection_retry: SKIP — /dev/fuse is not available" >&2; exit 2; }
[ -x "$BIN" ] || { echo "torrent_rejection_retry: SKIP — binary not found: $BIN" >&2; exit 2; }
# The retry must share the rejecting write's process; perl is part of the
# acceptance image and is the smallest interpreter that reports close(2).
command -v perl >/dev/null 2>&1 || {
    echo "torrent_rejection_retry: SKIP — perl is required for the same-process retry probe" >&2
    exit 2
}

# shellcheck source=/dev/null
source "$ROOT_DIR/tests/acceptance/lib_fuse_harness.sh"
# shellcheck source=/dev/null
source "$ROOT_DIR/tests/acceptance/lib_seed_torrent.sh"

BAD="$(mktemp)"
GOOD="$(mktemp)"
trap 'rm -f "$BAD" "$GOOD"; cleanup' EXIT

fail() {
    echo "torrent_rejection_retry: FAIL — $1" >&2
    echo "  --- daemon log (tail) ---" >&2
    tail -n 20 "$LOG_FILE" >&2 2>/dev/null || true
    exit 1
}

# Monotonic seconds (10 ms resolution) for the design's 200 ms bound.
monotonic_now() {
    cut -d' ' -f1 /proc/uptime
}

# One process: close a rejected write, then open the same name again at once.
# Arguments: <path> <bad payload> <retry payload>.
# Emits `key=errno` lines (`0` = success); the caller asserts them.
retry_probe() {
    perl - "$@" <<'PERL'
use strict;
use warnings;
use Fcntl qw(O_WRONLY O_CREAT O_TRUNC);

# The probe asserts every errno itself; a deliberately rejected close makes Perl
# warn about the failing flush, which would only duplicate that assertion.
$SIG{__WARN__} = sub {};

sub slurp {
    my ($path) = @_;
    open(my $fh, '<:raw', $path) or die "read $path: $!";
    local $/;
    my $bytes = <$fh>;
    close($fh) or die "close $path: $!";
    return $bytes;
}

sub uptime {
    open(my $fh, '<', '/proc/uptime') or die "read /proc/uptime: $!";
    my ($seconds) = split ' ', scalar <$fh>;
    close($fh);
    return $seconds;
}

# O_CREAT|O_TRUNC write. Open, write and close are reported apart, by errno
# (not strerror) so the result does not depend on the host locale: only the
# close carries the content verdict, and a write that fails must not be
# reported as the close's errno.
sub write_truncating {
    my ($path, $bytes) = @_;
    my $fh;
    unless (sysopen($fh, $path, O_WRONLY | O_CREAT | O_TRUNC)) {
        return { open => 0 + $!, write => -1, close => -1 };
    }
    my $offset = 0;
    my $write_errno = 0;
    while ($offset < length $bytes) {
        my $written = syswrite($fh, $bytes, length($bytes) - $offset, $offset);
        unless (defined $written) {
            $write_errno = 0 + $!;
            last;
        }
        $offset += $written;
    }
    my $closed = close($fh);
    return {
        open  => 0,
        write => $write_errno,
        # -1: no close verdict, the write already failed.
        close => ($write_errno ? -1 : ($closed ? 0 : 0 + $!)),
    };
}

my ($path, $bad, $retry_payload) = @ARGV;
my $bad_bytes = slurp($bad);
my $retry_bytes = slurp($retry_payload);

my $rejected = write_truncating($path, $bad_bytes);
print "reject_open=", $rejected->{open}, "\n";
print "reject_write=", $rejected->{write}, "\n";
print "reject_close=", $rejected->{close}, "\n";
print "reject_close_at=", uptime(), "\n";


my $retried = write_truncating($path, $retry_bytes);
print "retry_open=", $retried->{open}, "\n";
print "retry_write=", $retried->{write}, "\n";
print "retry_close=", $retried->{close}, "\n";
PERL
}

# One process: close a rejected write, then open the same name without the
# create-style flags. Both a plain writable open and a bare O_TRUNC must keep
# failing ENOENT; only `O_TRUNC|O_CREAT` is the rewrite the daemon may rebuild.
# Arguments: <path> <bad payload>. Emits `key=errno` lines.
non_create_probe() {
    perl - "$@" <<'PERL'
use strict;
use warnings;
use Fcntl qw(O_WRONLY O_CREAT O_TRUNC);

# The probe asserts every errno itself; a deliberately rejected close makes Perl
# warn about the failing flush, which would only duplicate that assertion.
$SIG{__WARN__} = sub {};

sub slurp {
    my ($path) = @_;
    open(my $fh, '<:raw', $path) or die "read $path: $!";
    local $/;
    my $bytes = <$fh>;
    close($fh) or die "close $path: $!";
    return $bytes;
}

sub write_truncating {
    my ($path, $bytes) = @_;
    my $fh;
    unless (sysopen($fh, $path, O_WRONLY | O_CREAT | O_TRUNC)) {
        return { open => 0 + $!, write => -1, close => -1 };
    }
    my $offset = 0;
    my $write_errno = 0;
    while ($offset < length $bytes) {
        my $written = syswrite($fh, $bytes, length($bytes) - $offset, $offset);
        unless (defined $written) {
            $write_errno = 0 + $!;
            last;
        }
        $offset += $written;
    }
    my $closed = close($fh);
    return {
        open  => 0,
        write => $write_errno,
        close => ($write_errno ? -1 : ($closed ? 0 : 0 + $!)),
    };
}

# 0 on success, the errno of the failed open otherwise.
sub open_errno {
    my ($path, $flags) = @_;
    my $fh;
    return 0 if sysopen($fh, $path, $flags);
    my $errno = 0 + $!;
    close($fh);
    return $errno;
}

my ($path, $bad) = @ARGV;
my $bad_bytes = slurp($bad);

my $rejected = write_truncating($path, $bad_bytes);
print "reject_open=", $rejected->{open}, "\n";
print "reject_write=", $rejected->{write}, "\n";
print "reject_close=", $rejected->{close}, "\n";

# The kernel delivers the rejection's entry invalidation asynchronously, so the
# first attempt can still resolve the pre-rejection inode. Ask until the plain
# writable open reports the name as gone.
my $plain_open = 0;
for my $attempt (1 .. 20) {
    $plain_open = open_errno($path, O_WRONLY);
    last if $plain_open;
}
print "plain_open=", $plain_open, "\n";

# The kernel strips O_CREAT from FUSE_OPEN, so a truncating open cannot be told
# apart from a create-style retry. It may reach the content check, but the close
# it leads to carries no content and must be rejected, leaving nothing behind.
my $trunc_fh;
my $trunc_open;
my $trunc_close = -1;
if (sysopen($trunc_fh, $path, O_WRONLY | O_TRUNC)) {
    $trunc_open = 0;
    $trunc_close = close($trunc_fh) ? 0 : 0 + $!;
} else {
    $trunc_open = 0 + $!;
}
print "trunc_open=", $trunc_open, "\n";
print "trunc_close=", $trunc_close, "\n";
PERL
}

# C-2.5.3 / TC-ingest-06「首次投递与读者」: a read handle that opened the seed
# before the writer closed must not stop that close from registering the
# delivery. While the reader still holds the inode the projection must exist,
# the name must resolve to the reader's inode exactly once and the reader must
# read the whole original payload; a probe that only checks after the reader
# closes would pass a delayed delivery. The reader's own close then changes
# nothing.
# Arguments: <metadata path> <payload path> <projected data path>.
concurrent_reader_probe() {
    perl - "$@" <<'PERL'
use strict;
use warnings;
use Fcntl qw(O_WRONLY O_CREAT O_TRUNC O_RDONLY);
$SIG{__WARN__} = sub {};
my ($path, $payload_path, $projected) = @ARGV;
my ($dir, $base) = $path =~ m{^(.*)/([^/]+)$} or die "bad metadata path: $path";
my $payload = do {
    open(my $in, '<:raw', $payload_path) or die "open payload: $!";
    local $/;
    <$in>;
};
my $writer;
unless (sysopen($writer, $path, O_WRONLY | O_CREAT | O_TRUNC)) {
    print "writer_open=", 0 + $!, "\n";
    exit 0;
}
print "writer_open=0\n";
my $n = syswrite($writer, $payload, length $payload, 0);
print "writer_write=", (defined $n ? 0 : 0 + $!), "\n";
my $reader;
unless (sysopen($reader, $path, O_RDONLY)) {
    print "reader_open=", 0 + $!, "\n";
    close($writer);
    exit 0;
}
print "reader_open=0\n";
print "writer_close=", (close($writer) ? 0 : 0 + $!), "\n";
my @rst = stat($reader);
print "reader_ino=", (@rst ? $rst[1] : -1), "\n";
my $projected_while_open = 0;
for (1 .. 20) {
    if (-d $projected) { $projected_while_open = 1; last; }
    select(undef, undef, undef, 0.01);
}
print "while_projection=$projected_while_open\n";
my @nst = stat($path);
print "while_name_ino=", (@nst ? $nst[1] : -1), "\n";
my $name_count = 0;
if (opendir(my $dh, $dir)) {
    while (defined(my $entry = readdir($dh))) {
        $name_count++ if $entry eq $base;
    }
    closedir($dh);
}
print "while_name_count=$name_count\n";
my $first = sysread($reader, my $buf, length $payload);
print "reader_read=", (defined $first ? 0 : 0 + $!), "\n";
print "reader_bytes=", (defined $first ? $first : -1), "\n";
print "reader_match=", (defined $first && $buf eq $payload ? 1 : 0), "\n";
print "reader_payload_bytes=", length $payload, "\n";
print "reader_close=", (close($reader) ? 0 : 0 + $!), "\n";
my @ast = stat($path);
print "after_name_ino=", (@ast ? $ast[1] : -1), "\n";
print "after_projection=", (-d $projected ? 1 : 0), "\n";
my $after_match = 0;
my $fresh;
if (sysopen($fresh, $path, O_RDONLY)) {
    my $r = sysread($fresh, my $buf2, length $payload);
    $after_match = (defined $r && $buf2 eq $payload) ? 1 : 0;
    close($fresh);
}
print "after_read_match=$after_match\n";
PERL
}

# Reads one `key=value` line out of a probe's output.
probe_value() {
    printf '%s\n' "$1" | sed -n "s/^$2=//p"
}

# The rejecting open and the immediate same-name open must both reach the
# daemon; only the close may carry a verdict. The bytes themselves must land
# through write(), so a write-stage failure is caught here instead of being
# read as the close's verdict.
assert_probe_opens() {
    local out="$1" label="$2" errno
    errno="$(probe_value "$out" reject_open)"
    [ "$errno" = 0 ] ||
        fail "$label: the rejecting open must reach the daemon, got errno '$errno' ($out)"
    errno="$(probe_value "$out" reject_write)"
    [ "$errno" = 0 ] ||
        fail "$label: the rejected content must be written in full, got errno '$errno' from write ($out)"
    errno="$(probe_value "$out" reject_close)"
    [ "$errno" = 22 ] ||
        fail "$label: the rejected close must report EINVAL (22), got '$errno' ($out)"

    errno="$(probe_value "$out" retry_open)"
    [ "$errno" = 0 ] ||
        fail "$label: the immediate same-name open must not fail, got errno '$errno' ($out)"
    errno="$(probe_value "$out" retry_write)"
    [ "$errno" = 0 ] ||
        fail "$label: the retry's bytes must be written in full, got errno '$errno' from write ($out)"
}

printf 'not a bencoded torrent\n' > "$BAD"
make_seed_torrent "$GOOD" candidate.txt

# cp checks close(2); its error text carries the EINVAL witness.
if err="$(cp "$BAD" "$MNT/metadata/candidate.torrent" 2>&1)"; then
    fail "a non-bencode write must be rejected, cp exited 0"
fi
case "$err" in
    *"Invalid argument"*) ;;
    *) fail "expected EINVAL (Invalid argument) from close, got: $err" ;;
esac
if [ -e "$MNT/data/candidate.torrent" ]; then
    fail "a rejected write must not project a directory"
fi

# Same-name retry, still invalid: decided by content, same verdict.
if err="$(cp "$BAD" "$MNT/metadata/candidate.torrent" 2>&1)"; then
    fail "an immediate same-name retry must be rejected by content"
fi
case "$err" in
    *"Invalid argument"*) ;;
    *) fail "the retry must report the same EINVAL, got: $err" ;;
esac
if [ -e "$MNT/data/candidate.torrent" ]; then
    fail "the rejected retry must not project a directory"
fi

# Same-name retry, now valid: accepted, and the projection appears inside the
# design's 200ms window.  A stale negative dentry from the probes above would
# hide it for the full 1s TTL.
cp "$GOOD" "$MNT/metadata/candidate.torrent" || fail "valid content must be accepted"
# 20 x 10ms = the design's 200ms window.
for _ in $(seq 1 20); do
    [ -d "$MNT/data/candidate.torrent" ] && break
    sleep 0.01
done
[ -d "$MNT/data/candidate.torrent" ] ||
    fail "the accepted retry's projection did not appear within 200ms"

# Same-name retry in the rejecting write's process, still invalid: the open
# must reach the daemon and close must judge the bytes, not a stale dentry.
out="$(retry_probe "$MNT/metadata/retry_bad.torrent" "$BAD" "$BAD")" ||
    fail "the invalid-content retry probe failed to run: $out"
assert_probe_opens "$out" "invalid-content retry"
[ "$(probe_value "$out" retry_close)" = 22 ] ||
    fail "the invalid-content retry must be rejected at close, got: $out"
if [ -e "$MNT/data/retry_bad.torrent" ]; then
    fail "the rejected same-process retry must not project a directory"
fi

# Same-name retry in the rejecting write's process, now valid: the open must
# succeed, the close must accept, and the projection must appear within 200 ms
# of the rejection's close — measured monotonically, with no sleep in between.
make_seed_torrent "$GOOD" retried.txt
out="$(retry_probe "$MNT/metadata/retry_good.torrent" "$BAD" "$GOOD")" ||
    fail "the valid-content retry probe failed to run: $out"
assert_probe_opens "$out" "valid-content retry"
[ "$(probe_value "$out" retry_close)" = 0 ] ||
    fail "the valid-content retry must close without error, got: $out"
rejected_at="$(probe_value "$out" reject_close_at)"
for _ in $(seq 1 20); do
    [ -d "$MNT/data/retry_good.torrent" ] && break
    sleep 0.01
done
[ -d "$MNT/data/retry_good.torrent" ] ||
    fail "the accepted same-process retry's projection did not appear within 200ms"
elapsed="$(awk -v a="$rejected_at" -v b="$(monotonic_now)" 'BEGIN { printf "%.2f", b - a }')"
awk -v elapsed="$elapsed" 'BEGIN { exit !(elapsed <= 0.2) }' ||
    fail "the retry was judged ${elapsed}s after the rejection, over the 200ms bound"

# C-2.5.3 / TC-ingest-06「首次投递与读者」: the writer's own close starts the
# delivery while a read handle still holds the seed.
out="$(concurrent_reader_probe "$MNT/metadata/concurrent.torrent" "$GOOD" "$MNT/data/concurrent.torrent")" ||
    fail "the concurrent-reader probe failed to run: $out"
[ "$(probe_value "$out" writer_open)" = 0 ] ||
    fail "the writer open must succeed, got: $out"
[ "$(probe_value "$out" writer_write)" = 0 ] ||
    fail "the writer write must succeed, got: $out"
[ "$(probe_value "$out" reader_open)" = 0 ] ||
    fail "the reader open must succeed, got: $out"
[ "$(probe_value "$out" writer_close)" = 0 ] ||
    fail "the writer close must accept the seed, got: $out"
[ "$(probe_value "$out" while_projection)" = 1 ] ||
    fail "the writer's close must project the seed while a reader still holds it, got: $out"
[ "$(probe_value "$out" while_name_count)" = 1 ] ||
    fail "the name must appear once while the reader holds the seed, got: $out"
[ "$(probe_value "$out" while_name_ino)" = "$(probe_value "$out" reader_ino)" ] ||
    fail "the name must resolve to the reader's inode while it is open, got: $out"
[ "$(probe_value "$out" reader_read)" = 0 ] ||
    fail "the reader must read the seed, got: $out"
[ "$(probe_value "$out" reader_bytes)" = "$(probe_value "$out" reader_payload_bytes)" ] ||
    fail "the reader must read the whole payload, got: $out"
[ "$(probe_value "$out" reader_match)" = 1 ] ||
    fail "the reader must read the original payload bytes, got: $out"
[ "$(probe_value "$out" reader_close)" = 0 ] ||
    fail "the reader close must not fail, got: $out"
[ "$(probe_value "$out" after_projection)" = 1 ] ||
    fail "the reader's close must keep the projection, got: $out"
[ "$(probe_value "$out" after_name_ino)" = "$(probe_value "$out" reader_ino)" ] ||
    fail "the reader's close must keep the same inode behind the name, got: $out"
[ "$(probe_value "$out" after_read_match)" = 1 ] ||
    fail "the seed bytes must stay readable after the reader's close, got: $out"
[ -e "$MNT/metadata/concurrent.torrent" ] ||
    fail "the seed must stay resolvable after the writer's close"

# Only the create-style rewrite may rebuild a rejected name. In the rejecting
# write's own process, a plain writable open and a bare O_TRUNC (no O_CREAT)
# must both keep failing ENOENT and leave no projection behind.
out="$(non_create_probe "$MNT/metadata/non_create.torrent" "$BAD")" ||
    fail "the non-create open probe failed to run: $out"
[ "$(probe_value "$out" reject_write)" = 0 ] ||
    fail "the rejected content must be written in full, got: $out"
[ "$(probe_value "$out" reject_close)" = 22 ] ||
    fail "the rejected close must report EINVAL (22), got: $out"
[ "$(probe_value "$out" plain_open)" = 2 ] ||
    fail "a plain writable open must keep failing ENOENT (2), got: $out"
# A truncating open may reach the content check (the kernel strips O_CREAT, so
# it cannot be told apart from a create-style retry), but its close carries no
# content: that close must report EINVAL and leave nothing projected.
trunc_open="$(probe_value "$out" trunc_open)"
case "$trunc_open" in
    0)
        [ "$(probe_value "$out" trunc_close)" = 22 ] ||
            fail "a truncating close with no content must report EINVAL (22), got: $out"
        ;;
    2) ;;
    *) fail "a truncating open must reach the content check or fail ENOENT, got: $out" ;;
esac
for _ in $(seq 1 20); do
    [ -e "$MNT/metadata/non_create.torrent" ] || break
    sleep 0.01
done
if [ -e "$MNT/metadata/non_create.torrent" ]; then
    fail "a truncating open with no content must leave the rejected name absent"
fi
if [ -e "$MNT/data/non_create.torrent" ]; then
    fail "a non-create open must not make a rejected name project"
fi

# Atomic truncation removed the kernel's follow-up SETATTR, which answered
# EROFS for the read-only data/ projection; a truncating open must keep that
# verdict and leave the file exactly as it was.
data_file="$(find "$MNT/data/candidate.torrent" -maxdepth 1 -type f -print -quit)"
[ -n "$data_file" ] || fail "the accepted seed has no data/ file to truncate"
before="$(stat -c '%s %Y' "$data_file")"
out="$(perl -e 'use Fcntl qw(O_WRONLY O_TRUNC); my ($p)=@ARGV; my $fh; my $ok = sysopen($fh, $p, O_WRONLY|O_TRUNC); printf "data_trunc_open=%d\n", $ok ? 0 : 0+$!; close($fh) if $ok;' "$data_file")" ||
    fail "the data/ truncation probe failed to run: $out"
[ "$(probe_value "$out" data_trunc_open)" = 30 ] ||
    fail "a truncating open of a data/ file must keep EROFS (30), got: $out"
after="$(stat -c '%s %Y' "$data_file")"
[ "$before" = "$after" ] ||
    fail "a refused data/ truncation must leave the file unchanged"

# A rejected overwrite of an existing seed must also clear its projection: the
# rejection removes the row, so the `data/` name (whose dentry was just looked
# up) must stop resolving without waiting for the TTL.  The kernel sends
# FUSE_RELEASE asynchronously (`fuse_simple_background`), so the daemon's
# row-removal and invalidation may land just after `cp` returns; wait for it
# within the design's 200ms freshness bound.  A missing invalidation leaves the
# stale name resolving for the full 1s entry TTL and still fails here.
make_seed_torrent "$GOOD" victim.txt
cp "$GOOD" "$MNT/metadata/victim.torrent" || fail "seed setup write failed"
for _ in $(seq 1 60); do
    [ -d "$MNT/data/victim.torrent" ] && break
    sleep 0.1
done
[ -d "$MNT/data/victim.torrent" ] || fail "seed setup did not project"
stat "$MNT/data/victim.torrent" >/dev/null   # hold the positive dentry
if err="$(cp "$BAD" "$MNT/metadata/victim.torrent" 2>&1)"; then
    fail "a non-bencode overwrite must be rejected"
fi
case "$err" in
    *"Invalid argument"*) ;;
    *) fail "the overwrite must report EINVAL, got: $err" ;;
esac
# 20 x 10ms = the design's 200ms window, five times below the 1s TTL.
for _ in $(seq 1 20); do
    [ -e "$MNT/data/victim.torrent" ] || break
    sleep 0.01
done
if [ -e "$MNT/data/victim.torrent" ]; then
    fail "the rejected overwrite left the old projection resolvable (stale dentry)"
fi

echo "torrent_rejection_retry: PASS (EINVAL on close, no projection, content-judged create-style retries, non-create opens and data/ truncation refused)"
