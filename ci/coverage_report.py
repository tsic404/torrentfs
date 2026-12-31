#!/usr/bin/env python3
"""Production-line coverage gate for the `torrentfs` crate.

Reads an lcov report produced by `cargo-llvm-cov --lcov` and counts only
lines in the crate's own production sources (`src/`).

Measurable lines come from the source, not from the report: every line inside a
function body that carries a complete statement is measured, minus inline
`#[cfg(test)]` items and minus the frozen runtime-boundary items listed below.
An instrumented line (`DA` record) supplies its hit count; a statement line the
build did not instrument is counted as a zero-hit line, so a file or a line the
report omits cannot silently shrink the denominator.  A candidate line that is
not a statement (delimiter, block header, declaration, continuation, attribute,
`use`) is classified and counted in the output instead of being dropped
silently.

`DA` records inside `#[cfg(test)]` items are stripped even though the test
profile instruments them.

The runtime-boundary ledger is printed item by item with the frozen criterion,
the executable runtime carrier, and the restoration condition.  Sampling and
reporting never run a real session or unmount a boundary.

Exit status 1 when the measured total is below the minimum (default 80).
"""

import re
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"

# Whole `impl` blocks that can only run against a live libtorrent session or a
# mounted filesystem.  Entry: file -> impl name -> (criteria, carrier, restore).
RUNTIME_IMPLS = {
    "src/infrastructure/download/engine.rs": {
        "EngineState": (
            "engine-loop state; only constructible with a live `Session`",
            "test_tc_read_*.rs / test_tc_cache_*.rs (acceptance-fuse-e2e)",
            "extract the isolable read/prefix logic behind a free function and "
            "move it out of this ledger",
        ),
    },
    "src/infrastructure/download/session.rs": {
        "Session": (
            "libtorrent session wrapper owned by the engine actor",
            "test_tc_read_*.rs / test_tc_cache_*.rs (acceptance-fuse-e2e)",
            "provide a session-free Session double",
        ),
    },
    "src/fuse/mod.rs": {
        "Filesystem": (
            "fuser protocol adapter; C-4.5 dispatch needs a live /dev/fuse",
            "tc_*.sh via acceptance-fuse-e2e / docker-build-amd64",
            "provide a fuser test double",
        ),
    },
}

# Runtime-boundary functions inside an `impl` that also holds isolable helpers.
# Only the named functions are removed; the rest of the impl stays measurable.
# Entry: file -> impl name -> (criteria, carrier, restore, set of fn names).
RUNTIME_FUNCTIONS = {
    "src/infrastructure/download/engine.rs": {
        "DownloadEngine": (
            "drives the live libtorrent session and engine thread",
            "test_tc_read_*.rs / test_tc_cache_*.rs (acceptance-fuse-e2e)",
            "drive each function behind a session-free command boundary",
            {
                "new",
                "new_with_metrics",
                "send",
                "ensure_handle",
                "ensure_handle_async",
                "remove_handle",
                "merge_trackers",
                "get_trackers",
                "pause_torrent_for_test",
                "resume_torrent_for_test",
                "read_file_range",
                "get_pieces_status",
                "shutdown",
                "shutdown_within",
                "request_stop",
                "join_engine",
                "disconnected",
                "drop",
            },
        ),
    },
    "src/fuse/mod.rs": {
        "TorrentFs": (
            "TorrentFs constructors create a libtorrent session and start "
            "deadline threads",
            "tc_*.sh via acceptance-fuse-e2e / docker-build-amd64",
            "construct TorrentFs behind a session-free factory",
            {
                "drain_cancelled_reads",
                "spawn_deadline_checker",
                "new_with_cache_path",
                "new",
                "new_with_db",
                "new_with_db_and_cache",
            },
        ),
    },
}


def brace_span(source: str, start: int) -> int:
    depth = 0
    end = start
    while end < len(source):
        char = source[end]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return end
        end += 1
    return len(source) - 1


def line_of(source: str, pos: int) -> int:
    return source.count("\n", 0, pos) + 1


def impl_body(source: str, impl_name: str) -> tuple[int, int] | None:
    """Return the (start, end) character offsets of an `impl <impl_name> {`."""
    name = re.escape(impl_name)
    generic = r"(?:<[^>{;\n]*>[ \t]*)?"
    inherent = re.compile(
        r"^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)*impl[ \t]+"
        + generic
        + name
        + r"\b[^{;\n]*\{",
        re.MULTILINE,
    )
    trait_impl = re.compile(
        r"^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)*impl[ \t]+"
        + generic
        + name
        + r"\b[^{;\n]*\bfor\b[^{;\n]*\{",
        re.MULTILINE,
    )
    match = inherent.search(source) or trait_impl.search(source)
    if match is None:
        return None
    brace = match.end() - 1
    return match.start(), brace_span(source, brace)


def function_span(source: str, signature: re.Match[str]) -> tuple[int, int] | None:
    """Span of one `fn` item, from its signature line to its closing brace."""
    paren = source.find("(", signature.end() - 1)
    depth = 0
    i = paren
    while i < len(source):
        if source[i] == "(":
            depth += 1
        elif source[i] == ")":
            depth -= 1
            if depth == 0:
                break
        i += 1
    j = i + 1
    while j < len(source) and source[j] not in "{;":
        j += 1
    if j >= len(source) or source[j] == ";":
        return None
    return signature.start(), brace_span(source, j)


def function_ranges(source: str, impl_name: str, names: set[str]) -> dict[str, set[int]]:
    """Line ranges of the named functions inside one `impl` block."""
    out: dict[str, set[int]] = {}
    body = impl_body(source, impl_name)
    if body is None:
        return out
    start, end = body
    pattern = re.compile(
        r"^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)*(?:async[ \t]+|unsafe[ \t]+)?"
        r"fn[ \t]+([A-Za-z_][A-Za-z0-9_]*)\s*(?:<[^<>\n]*>)?\s*\(",
        re.MULTILINE,
    )
    for match in pattern.finditer(source):
        if match.start() < start or match.start() > end:
            continue
        name = match.group(1)
        if name not in names:
            continue
        span = function_span(source, match)
        if span is None:
            continue
        fn_start, fn_end = span
        out[name] = set(range(line_of(source, fn_start), line_of(source, fn_end) + 1))
    return out


def cfg_test_lines(source: str) -> set[int]:
    """Line numbers covered by `#[cfg(test)]` items."""
    lines: set[int] = set()
    for match in re.finditer(r"#\[cfg\(test\)\]", source):
        cursor = match.end()
        brace = source.find("{", cursor)
        semi = source.find(";", cursor)
        if brace < 0 and semi < 0:
            continue
        if semi >= 0 and (brace < 0 or semi < brace):
            lines.update(range(line_of(source, match.start()), line_of(source, semi) + 1))
            continue
        end = brace_span(source, brace)
        lines.update(range(line_of(source, match.start()), line_of(source, end) + 1))
    return lines


def mask_comments(source: str) -> str:
    """Blank out comments (preserving line structure) and keep string text."""
    chars = list(source)
    n = len(source)
    i = 0
    while i < n:
        char = source[i]
        if char == '"':
            i += 1
            while i < n:
                if source[i] == "\\":
                    i += 2
                    continue
                if source[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if char == "/" and i + 1 < n and source[i + 1] == "/":
            while i < n and source[i] != "\n":
                chars[i] = " "
                i += 1
            continue
        if char == "/" and i + 1 < n and source[i + 1] == "*":
            chars[i] = chars[i + 1] = " "
            i += 2
            while i < n:
                if source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    chars[i] = chars[i + 1] = " "
                    i += 2
                    break
                if source[i] != "\n":
                    chars[i] = " "
                i += 1
            continue
        i += 1
    return "".join(chars)


def body_lines(source: str) -> set[int]:
    """Lines inside a function body, outside `cfg(test)`, carrying code."""
    masked = mask_comments(source)
    bodies: set[int] = set()
    for match in re.finditer(
        r"\bfn\s+[A-Za-z_][A-Za-z0-9_]*\s*(?:<[^<>\n]*>)?\s*\(", masked
    ):
        span = function_span(masked, match)
        if span is None:
            continue
        start, end = span
        bodies.update(range(line_of(masked, start), line_of(masked, end) + 1))

    test_lines = cfg_test_lines(source)
    lines: set[int] = set()
    for index, line in enumerate(masked.splitlines(), start=1):
        if index not in bodies or index in test_lines:
            continue
        if not line.strip():
            continue
        lines.add(index)
    return lines


# How a source candidate line inside a function body is classified when it is
# not a statement line.  The counts are printed with every run, so a statement
# line never leaves the measured surface without an entry here.
CANDIDATE_KINDS = (
    "attribute",
    "declaration",
    "uninitialized",
    "block header",
    "delimiter",
    "continuation",
    "pattern",
    "statement",
)

# A line ending in one of these leaves an expression unfinished, so the next
# code line continues it instead of starting a statement.
CONTINUATION_TAIL = (
    "(",
    "[",
    "{",
    ",",
    "=",
    "=>",
    "|",
    "&&",
    "||",
    "+",
    "-",
    "*",
    "/",
    "::",
    ":",
    "?",
    "<",
    ">",
    "&",
)

# A line starting with one of these can only continue the previous line.
CONTINUATION_HEAD = (
    ".",
    "|",
    "=>",
    "+",
    "&&",
    "||",
    ")",
    "]",
    "}",
    ",",
    ";",
    "?",
    ":",
    "<",
    ">",
    "=",
    "&",
    "*",
    "-",
    "/",
)

DECLARATION = re.compile(
    r"^(?:(?:pub(?:\([^)]*\))?|unsafe|async|const|extern\s+\"[^\"]*\")\s+)*"
    r"(?:use|mod|fn|type|const|static|struct|enum|union|trait|extern)\b"
)
UNINITIALIZED = re.compile(r"^let\s+[A-Za-z_][A-Za-z0-9_]*\s*(?::[^;=]+)?;$")
BLOCK_HEADER = re.compile(r"\b(if|else|match|for|while|loop)\b")


def neighbouring_code(lines: list[str], index: int, step: int) -> int | None:
    """The previous (step=-1) or next (step=1) non-blank line number."""
    cursor = index + step
    while 1 <= cursor <= len(lines) and not lines[cursor - 1].strip():
        cursor += step
    return cursor if 1 <= cursor <= len(lines) else None


def classify_line(lines: list[str], index: int) -> str:
    """Classify one code line inside a function body.

    A line is a statement when it executes on its own: it ends with a
    semicolon, or it is a block tail expression that directly follows a
    semicolon, closing brace or opening brace boundary.  That covers standalone
    tail expressions such as `Ok(value)`, which carry no terminator and still
    run.  A line that continues the previous expression, opens or closes a
    block, declares something, or forms a match pattern keeps its own class.
    """
    text = lines[index - 1].strip()
    if text.startswith("#["):
        return "attribute"
    if DECLARATION.match(text):
        return "declaration"
    if UNINITIALIZED.match(text):
        return "uninitialized"
    if re.fullmatch(r"[}\)\;\,]+", text):
        return "delimiter"
    if text.startswith(CONTINUATION_HEAD):
        return "continuation"
    if text.endswith("{"):
        return "block header"
    following = neighbouring_code(lines, index, 1)
    if following is not None:
        next_text = lines[following - 1].strip()
        if next_text.startswith(("|", "=>")):
            # The first line of a multi-line match pattern; its arm comes next.
            return "pattern"
        if next_text.startswith("{"):
            return "block header"
    if text.endswith(";"):
        return "statement"
    previous = neighbouring_code(lines, index, -1)
    if previous is not None:
        tail = lines[previous - 1].rstrip()
        if tail and tail[-1] in ";}{" and not text.endswith(","):
            return "statement"
    return "continuation"


def statement_lines(source: str) -> set[int]:
    """Statement lines inside a function body, derived from the source alone.

    A statement line the build did not instrument still exists, so the caller
    counts it as a zero-hit line instead of letting it vanish from the
    denominator.
    """
    lines = mask_comments(source).splitlines()
    return {
        index
        for index in body_lines(source)
        if classify_line(lines, index) == "statement"
    }


def read_lcov(path: Path) -> dict[str, dict[int, int]]:
    files: dict[str, dict[int, int]] = {}
    current: str | None = None
    for raw in path.read_text().splitlines():
        if raw.startswith("SF:"):
            current = raw[3:]
            files.setdefault(current, {})
        elif raw.startswith("DA:") and current is not None:
            fields = raw[3:].split(",")
            if len(fields) >= 2:
                files[current][int(fields[0])] = int(fields[1])
    return files


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: coverage_report.py <lcov> [minimum-percent]", file=sys.stderr)
        return 2
    lcov = Path(sys.argv[1])
    minimum = float(sys.argv[2]) if len(sys.argv) > 2 else 80.0
    if not lcov.is_file():
        print(f"coverage: lcov report not found: {lcov}", file=sys.stderr)
        return 2

    files = read_lcov(lcov)
    by_path = {Path(path).resolve(): hits for path, hits in files.items()}

    total = covered = 0
    rows: list[tuple[int, int, str]] = []
    ledger: list[str] = []
    unlisted: list[str] = []
    uninstrumented = 0
    classified = {kind: 0 for kind in CANDIDATE_KINDS}

    for path in sorted(SRC.rglob("*.rs")):
        if path.name == "tests.rs" or "tests" in path.relative_to(SRC).parts[:-1]:
            # Test-only module files (`#[cfg(test)] mod tests;` or a `tests/`
            # submodule declared under `#[cfg(test)]`) are not production
            # source even though they are separate files.
            continue
        relative = path.relative_to(SRC.parent).as_posix()
        source = path.read_text()
        hits = by_path.get(path.resolve(), {})
        test_lines = cfg_test_lines(source)

        excluded: set[int] = set()
        for impl_name, (criteria, carrier, restore) in RUNTIME_IMPLS.get(relative, {}).items():
            body = impl_body(source, impl_name)
            if body is None:
                continue
            start, end = body
            lines = set(range(line_of(source, start), line_of(source, end) + 1))
            excluded |= lines
            hit = sum(1 for line in lines if hits.get(line, 0) > 0)
            ledger.append(
                f"  {relative} impl {impl_name}: {len(lines)} measurable lines "
                f"({hit} covered) — {criteria}; carrier: {carrier}; restore: {restore}"
            )
        for impl_name, spec in RUNTIME_FUNCTIONS.get(relative, {}).items():
            criteria, carrier, restore, names = spec
            for fn_name, lines in function_ranges(source, impl_name, names).items():
                excluded |= lines
                hit = sum(1 for line in lines if hits.get(line, 0) > 0)
                ledger.append(
                    f"  {relative} impl {impl_name}::{fn_name}: {len(lines)} "
                    f"measurable lines ({hit} covered) — {criteria}; "
                    f"carrier: {carrier}; restore: {restore}"
                )

        # One rule for every file: the measured surface is every source
        # statement line plus every instrumented line.  A statement line the
        # build did not instrument is a miss, never a line that disappears from
        # the denominator; the candidates that are not statements are counted
        # by class in the summary instead of being dropped silently.
        instrumented = {
            line for line in hits if line not in test_lines and line not in excluded
        }
        statements = statement_lines(source) - test_lines - excluded
        missing = statements - instrumented
        # Fixed denominator: the source statement lines.  A `DA` row only
        # supplies hits; a DA line that is not a source statement never adds a
        # row to the denominator.
        measurable = statements | (instrumented & body_lines(source))
        hit = sum(1 for line in measurable if hits.get(line, 0) > 0)
        if not instrumented:
            if statements:
                unlisted.append(
                    f"  {relative}: absent from lcov; "
                    f"{len(statements)} statement lines counted as zero-hit"
                )
            else:
                unlisted.append(
                    f"  {relative}: absent from lcov; no production statement lines"
                )
        uninstrumented += len(missing)
        masked_lines = mask_comments(source).splitlines()
        for line in body_lines(source) - test_lines - excluded - measurable:
            kind = classify_line(masked_lines, line)
            classified[kind] = classified.get(kind, 0) + 1

        total += len(measurable)
        covered += hit
        rows.append((len(measurable) - hit, len(measurable), relative))


    if total == 0:
        print("coverage: no measurable production lines found", file=sys.stderr)
        return 2

    print("runtime-boundary ledger (frozen; restore by isolated fixture):")
    for entry in ledger:
        print(entry)
    if unlisted:
        print("production files absent from lcov:")
        for entry in unlisted:
            print(entry)
    if uninstrumented:
        print(
            f"source statement lines missing from the report "
            f"(counted as zero-hit): {uninstrumented}"
        )
    outside = {kind: count for kind, count in classified.items() if count}
    if outside:
        print(
            "source candidates outside the measured surface: "
            + ", ".join(f"{kind} {count}" for kind, count in sorted(outside.items()))
        )
    for missed, lines, name in sorted(rows, reverse=True):
        if missed:
            print(f"  {lines - missed:5d}/{lines:5d}  {name}")
    percent = covered * 100.0 / total
    print(
        f"production lines: {covered}/{total} = {percent:.2f}% "
        f"(threshold {minimum:.2f}%)"
    )
    if percent + 1e-9 < minimum:
        print(
            f"coverage gate: FAILED; production line coverage {percent:.2f}% "
            f"is below {minimum:.2f}%",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
