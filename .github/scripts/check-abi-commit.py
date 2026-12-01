#!/usr/bin/env python3
"""An ABI change lands Rust, both headers and a Go ABI test in ONE commit.

WHY THIS EXISTS. The rule (AGENTS.md, "Single cdylib rule (cgo)"): changing
any `extern "C"` signature or `NET_*` constant touches Rust, `include/*.h`,
`go/net.h` and the Go side in the same commit. The -117 constant
(`NET_ERR_MESH_SESSION_SUPERSEDED`) landed across three commits
(3c9fa8bde -> 70b008909 -> 0aa63e69f) with no commit touching the Go ABI
tests: `header_parity_test.go` was red between the first two, and until the
third a Go send receiving -117 surfaced as "mesh unknown error (code -117)".
History cannot be rewritten, and a bisect or revert inside such a window
yields a header pair that silently drifts — so the closure is this guard:
the next such commit fails loudly instead of passing in pieces.

WHAT TRIGGERS IT. A commit's diff changing a `NET_*` constant DEFINITION —
a Rust `const`/`static`, a `#define`, or an enum member — or an `extern
"C"` SIGNATURE under the FFI surface: the `extern "C"` line itself, any
continuation line of a multi-line signature (a parameter or return edit
such as `len: u32` -> `len: u64`, which changes no line that says
`extern "C"` at all), or a declaration inside an `extern "C" { … }`
block. Continuation lines are attributed to their signature through the
file text at the commit (`_extern_c_spans`), not the diff's context
lines, so an opener further than the context radius from the edit still
triggers. Mentions in comments and prose do not trigger, and neither do
`extern "C"` changes outside the FFI surface, nor those inside a top-level
`#[cfg(test)] mod … { … }` (a test's own callbacks are in no shipped
library). Only that exact attribute is exempt, and a module whose end is not
found exempts nothing.

WHAT IT REQUIRES. The same commit must touch all four groups:

  1. the Rust FFI   - net/crates/net/src/ffi/**, bindings/go/*-ffi/**
  2. a C header     - net/crates/net/include/*.h
  3. a Go mirror    - go/net.h, go/net_cortex.h
  4. a Go ABI test  - go/abi_stability*_test.go, go/header_parity_test.go

and, for a header whose Go mirror is a cgo PREAMBLE (`PREAMBLE_MIRRORS`:
net_sensing.h -> go/sensing.go), that preamble file when the header moves.

WHAT IT DOES NOT CHECK. That the two headers agree constant-for-constant
(`header_parity_test.go` owns that), that one value is identical everywhere,
or that a new extern function is witnessed — only that the groups move
TOGETHER. Merge commits are skipped: the commits they merge are checked
individually (they are in the same range), but a conflict resolution that
introduces an ABI change of its own is not detected. A constant whose homes
grow beyond the file lists above needs those lists extended in the same
commit.

RANGE. `--range A..B` (default `HEAD^..HEAD`); in CI the step passes
`merge-base(origin/master, sha)..sha` on a branch (a newer push cancels the
older run, so a per-push range would skip the cancelled push's commits) and
the push's `before..sha` on master. When the base is unresolvable (a new branch or a
force push) the guard checks the tip commit and says so — an unevaluable
base must not silently retire the check.

Self-test: `check-abi-commit.py --self-test` drives every rejection path
against synthetic diffs.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

RUST_FFI_PREFIXES = (
    "net/crates/net/src/ffi/",
    "net/crates/net/bindings/go/net-ffi/",
    # The C-ABI rlib shims net-ffi links into the one libnet. Their NET_*
    # consts and externs ARE the Rust FFI for their headers (net_sensing.h's
    # live in org-ffi), so a change there satisfies this group.
    "net/crates/net/bindings/go/compute-ffi/",
    "net/crates/net/bindings/go/deck-ffi/",
    "net/crates/net/bindings/go/mcp-ffi/",
    "net/crates/net/bindings/go/meshdb-ffi/",
    "net/crates/net/bindings/go/meshos-ffi/",
    "net/crates/net/bindings/go/org-ffi/",
    "net/crates/net/bindings/go/rpc-ffi/",
)
C_HEADER_PREFIX = "net/crates/net/include/"
# The C headers that have a Go mirror header (go/net.h, go/net_cortex.h).
MIRRORED_HEADERS = {
    "net/crates/net/include/net.go.h",
    "net/crates/net/include/net_cortex.h",
}
# Headers whose Go mirror is a cgo PREAMBLE rather than a go/*.h header. A
# commit that changes the ABI and touches one of these headers must touch its
# preamble file too: the header-to-preamble constant test cannot see a
# signature the preamble never declared.
PREAMBLE_MIRRORS = {
    "net/crates/net/include/net_sensing.h": "go/sensing.go",
}
GO_HEADER_RE = re.compile(r"^go/[^/]+\.h$")
GO_ABI_TEST_RE = re.compile(r"^go/(abi_stability.*|header_parity)_test\.go$")

_RUST_CONST = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const|static)\s+(NET_[A-Z0-9_]+)\b"
)
# A `#define` that carries a value (or is function-like). A bare
# `#define NET_X_H` is an include guard or a flag: it has no ABI value to
# drift, and a new header's guard must not demand an ABI-change commit; a
# trailing comment (`#define NET_X_H /* guard */`) is not a value either.
_C_DEFINE = re.compile(r"^\s*#\s*define\s+(NET_[A-Z0-9_]+)(?:\(|[ \t]+(?!/[/*])\S)")
_C_ENUM = re.compile(r"^\s*(NET_[A-Z0-9_]+)\s*=")
# C definitions live in headers and C sources, and ALSO in Go cgo preambles
# (go/aggregator.go defines NET_REGISTRY_* there): `.go` is scanned for the
# C patterns. Rust constants stay `.rs`-only.
_CONST_PATTERNS = (
    (_RUST_CONST, (".rs",)),
    (_C_DEFINE, (".h", ".c", ".go")),
    (_C_ENUM, (".h", ".c", ".go")),
)
_EXTERN_C = re.compile(r'\bextern\s+"C"')
_EXTERN_C_BLOCK = re.compile(r'\bextern\s+"C"\s*\{\s*$')
_CFG_TEST = re.compile(r"^#\[cfg\(test\)\]\s*$")
# What may stand between the attribute and the module it applies to: another
# one-line attribute, a line comment, or nothing.
_BEFORE_MOD = re.compile(r"^(?:#\[|//|\s*$)")
_TOP_LEVEL_MOD = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{\s*$")
_COMMENT_LINE = re.compile(r"^\s*(?://|/\*|\*)")
_HUNK = re.compile(r"^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@")

_GROUP_LABELS = {
    "rust": "the Rust FFI (net/crates/net/src/ffi/**, bindings/go/*-ffi/**)",
    "headers": "a C header (net/crates/net/include/*.h)",
    "go_headers": "a Go mirror header (go/net.h, go/net_cortex.h)",
    "go_tests": "a Go ABI test (go/abi_stability*_test.go, go/header_parity_test.go)",
}


def _error(message: str, *detail: str) -> None:
    print(f"::error::{message}")
    for line in detail:
        print(line)


def _diff_path(field: str) -> str | None:
    path = field.strip().split("\t", 1)[0]
    if path == "/dev/null":
        return None
    if path.startswith(("a/", "b/")):
        path = path[2:]
    return path or None


def _extern_c_spans(text: str) -> set[int]:
    """1-based line numbers inside an `extern "C"` signature or block.

    A function signature spans its `extern "C"` opener through the line
    that opens the body (`{`) or ends the declaration (`;`); an
    `extern "C" { … }` block spans its braces. Comment lines are not part
    of a span — a prose mention of `extern "C"` must never arm it.
    """
    spans: set[int] = set()
    sig = False
    block = False
    depth = 0
    for lineno, line in enumerate(text.splitlines(), 1):
        if _COMMENT_LINE.match(line):
            continue
        if block:
            spans.add(lineno)
            depth += line.count("{") - line.count("}")
            if depth <= 0:
                block = False
            continue
        if sig:
            spans.add(lineno)
            depth += line.count("(") - line.count(")")
            if depth <= 0:
                depth = 0
                if "{" in line or ";" in line:
                    sig = False
            continue
        if _EXTERN_C_BLOCK.search(line):
            spans.add(lineno)
            block = True
            depth = line.count("{") - line.count("}")
        elif _EXTERN_C.search(line):
            spans.add(lineno)
            sig = True
            depth = line.count("(") - line.count(")")
            if depth <= 0 and ("{" in line or ";" in line):
                sig = False
    return spans


def _test_mod_lines(text: str) -> set[int]:
    """1-based line numbers inside a top-level `#[cfg(test)] mod … { … }`.

    The FFI crates are rustfmt-checked, so a top-level module ends at the
    first line that is exactly `}`. No brace counting: a brace in a string
    would stretch the exemption over production code, whereas a `}` line
    inside a raw string only ends it early, which checks more. A module
    with no such end is not exempt.
    """
    out: set[int] = set()
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        if not _CFG_TEST.match(lines[i]):
            i += 1
            continue
        mod = i + 1
        while mod < len(lines) and _BEFORE_MOD.match(lines[mod]):
            mod += 1
        if mod >= len(lines) or not _TOP_LEVEL_MOD.match(lines[mod]):
            i += 1
            continue
        end = next((n for n in range(mod + 1, len(lines)) if lines[n] == "}"), None)
        if end is None:
            break
        out.update(range(i + 1, end + 2))
        i = end + 1
    return out


def diff_changes(
    patch: str,
    sources: dict[str, tuple[str | None, str | None]] | None = None,
) -> tuple[set[str], set[str], bool]:
    """(touched files, changed `NET_*` constant names, ffi `extern "C"` hit).

    `sources` maps a path to its (pre-commit, post-commit) text. A changed
    line that lands INSIDE an `extern "C"` signature or block of the
    version it belongs to triggers even when the line itself never says
    `extern "C"` — a parameter on a continuation line (`len: u32` ->
    `len: u64`) changes no matched line and must still demand the four
    groups. Attribution runs on the file text rather than the diff's
    context lines, so an opener further from the edit than the context
    radius still reaches its continuation lines. Without `sources`
    (synthetic diffs) the trigger degrades to the line-local match.
    """
    files: set[str] = set()
    consts: set[str] = set()
    extern_c = False
    # A removed line belongs to the old path, an added one to the new: they
    # differ when the commit renames the file, and one is empty when it
    # creates or deletes it.
    old_path = new_path = ""
    spans = {
        (path, side): _extern_c_spans(text or "")
        for path, (old, new) in (sources or {}).items()
        for side, text in (("old", old), ("new", new))
        if text is not None
    }
    test_lines = {
        (path, side): _test_mod_lines(text)
        for path, (old, new) in (sources or {}).items()
        for side, text in (("old", old), ("new", new))
        if text is not None
    }
    # The line number the NEXT line of each side has.
    old_ln = new_ln = 0
    for line in patch.splitlines():
        if line.startswith("--- "):
            old_path = _diff_path(line[4:]) or ""
            if old_path:
                files.add(old_path)
            continue
        if line.startswith("+++ "):
            new_path = _diff_path(line[4:]) or ""
            if new_path:
                files.add(new_path)
            continue
        hunk = _HUNK.match(line)
        if hunk:
            old_ln, new_ln = int(hunk.group(1)), int(hunk.group(2))
            continue
        if line.startswith(("---", "+++")) or line[:1] not in ("+", "-", " "):
            continue
        added = line[0] == "+"
        if line[0] == " ":
            old_ln += 1
            new_ln += 1
            continue
        lineno = new_ln if added else old_ln
        current = new_path if added else old_path
        if added:
            new_ln += 1
        else:
            old_ln += 1
        body = line[1:]
        if _COMMENT_LINE.match(body):
            continue
        # Each pattern only in the language it describes: a `#define` line
        # inside a Python string (a checker's self-test) or a Markdown code
        # block is not an ABI constant.
        for rx, exts in _CONST_PATTERNS:
            if not current.endswith(exts):
                continue
            m = rx.match(body)
            if m:
                consts.add(m.group(1))
        if not current.startswith(RUST_FFI_PREFIXES):
            continue
        side = "new" if added else "old"
        if lineno in test_lines.get((current, side), ()):
            continue
        if _EXTERN_C.search(body):
            extern_c = True
            continue
        if lineno in spans.get((current, side), ()):
            extern_c = True
    return files, consts, extern_c


def violations(
    consts: set[str],
    extern_c: bool,
    touched: set[str],
    mirrored: set[str] | None = None,
) -> list[str]:
    """Rule verdict for one commit; empty means it landed atomically.

    `mirrored` names the constants a mirrored header (net.go.h,
    net_cortex.h) declares before or after the commit. A changed constant
    in that set needs its Go mirror whatever other headers the commit
    touched. `None` (synthetic diffs) means no constant is known to be
    mirrored.
    """
    if not consts and not extern_c:
        return []
    groups = {
        "rust": any(f.startswith(RUST_FFI_PREFIXES) for f in touched),
        "headers": any(
            f.startswith(C_HEADER_PREFIX) and f.endswith(".h") for f in touched
        ),
        "go_headers": any(bool(GO_HEADER_RE.match(f)) for f in touched),
        "go_tests": any(bool(GO_ABI_TEST_RE.match(f)) for f in touched),
    }
    # Only net.go.h and net_cortex.h have Go mirror headers. A change whose C
    # side is confined to other headers (net_rpc.h, net_org.h, ...) has no
    # mirror to touch; Go keeps those surfaces in cgo preambles, which the Go
    # ABI test group covers. A change touching no header at all still needs
    # every group. The waiver is decided by where each changed constant is
    # declared, not only by which files the commit touched: a mirrored
    # constant (NET_ERR_MESH_INIT, in net.go.h) changed beside an incidental
    # net_rpc.h edit still needs go/net.h.
    headers_touched = {
        f for f in touched if f.startswith(C_HEADER_PREFIX) and f.endswith(".h")
    }
    if (
        headers_touched
        and not headers_touched & MIRRORED_HEADERS
        and not consts & (mirrored or set())
    ):
        groups["go_headers"] = True
    missing = [label for key, label in _GROUP_LABELS.items() if not groups[key]]
    for header, preamble in sorted(PREAMBLE_MIRRORS.items()):
        if header in touched and preamble not in touched:
            missing.append(f"the cgo preamble that mirrors {header} ({preamble})")
    if not missing:
        return []
    what = []
    if consts:
        what.append("NET_* constant(s) " + ", ".join(sorted(consts)))
    if extern_c:
        what.append('an `extern "C"` signature')
    return [
        f"the commit changes {' and '.join(what)} but does not touch:",
        *(f"  {m}" for m in missing),
        '  The ABI rule: an extern "C" / NET_* change lands Rust, the headers and',
        "  the Go ABI tests in ONE commit. Landed in pieces, every commit between",
        "  the pieces is red, or silently wrong under a bisect.",
    ]


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=ROOT,
        check=True,
    ).stdout


def _show_at(rev: str, path: str) -> str | None:
    try:
        return _git("show", f"{rev}:{path}")
    except subprocess.CalledProcessError:
        return None


def ffi_sources(
    sha: str, patch: str, show=_show_at
) -> dict[str, tuple[str | None, str | None]]:
    """(pre-commit, post-commit) text of every changed FFI `.rs` file at `sha`.

    The diff alone cannot attribute a continuation-line edit to its
    `extern "C"` signature when the opener is outside the hunk's context;
    the file can. Both sides of each header are read: a deleted or renamed
    file's old text is at its old path. A side that cannot be read (root
    commit, no such file on that side) is `None`, and that side degrades to
    the line-local trigger.
    """
    out: dict[str, tuple[str | None, str | None]] = {}
    for line in patch.splitlines():
        if not line.startswith(("--- ", "+++ ")):
            continue
        path = _diff_path(line[4:])
        if path and path.endswith(".rs") and path.startswith(RUST_FFI_PREFIXES):
            out[path] = (show(f"{sha}^", path), show(sha, path))
    return out


def mirrored_consts(sha: str) -> set[str]:
    """Every `NET_*` constant a mirrored header declares at `sha` or `sha^`.

    Both sides: a constant the commit removes from net.go.h was mirrored,
    and so was one it adds there.
    """
    names: set[str] = set()
    for rev in (f"{sha}^", sha):
        for path in sorted(MIRRORED_HEADERS):
            text = _show_at(rev, path)
            if text is None:
                continue
            for line in text.splitlines():
                for rx in (_C_DEFINE, _C_ENUM):
                    m = rx.match(line)
                    if m:
                        names.add(m.group(1))
    return names


def default_range() -> str:
    before = os.environ.get("GITHUB_EVENT_BEFORE", "")
    sha = os.environ.get("GITHUB_SHA", "HEAD")
    if before and before != "0" * 40:
        return f"{before}..{sha}"
    return "HEAD^..HEAD"


def resolve_commits(range_spec: str) -> tuple[list[str], list[str]]:
    """(commit SHAs oldest-first, warnings) for `A..B`, degrading loudly."""
    try:
        return _git("rev-list", "--reverse", range_spec).split(), []
    except subprocess.CalledProcessError:
        head = range_spec.rsplit("..", 1)[-1] or "HEAD"
        return [head], [
            f"range {range_spec} is not resolvable (new branch or force push); "
            f"checking only the tip commit {head[:9]}"
        ]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--range",
        default=None,
        help="commits to check, A..B (default: $GITHUB_EVENT_BEFORE..$GITHUB_SHA, "
        "else HEAD^..HEAD)",
    )
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return self_test()

    spec = args.range or default_range()
    commits, warnings = resolve_commits(spec)
    for w in warnings:
        print(f"::warning::{w}")
    if not commits:
        print(f"no commits in {spec}")
        return 0

    failed = 0
    for sha in commits:
        try:
            parents = _git("rev-list", "--parents", "-n", "1", sha).split()[1:]
            if len(parents) > 1:
                print(f"  .. {sha[:9]} merge commit — its own commits carry the change")
                continue
            patch = _git("show", "--format=", "--patch", "--no-color", sha)
            subject = _git("log", "-1", "--format=%s", sha).strip()
        except subprocess.CalledProcessError as exc:
            _error(f"could not read commit {sha}: {exc}")
            return 1
        files, consts, extern_c = diff_changes(patch, ffi_sources(sha, patch))
        problems = violations(
            consts, extern_c, files, mirrored_consts(sha) if consts else None
        )
        if problems:
            failed = 1
            _error(f"commit {sha[:9]} breaks the ABI one-commit rule", *problems)
        else:
            print(f"  ok {sha[:9]} {subject}")
    return failed


# --------------------------------------------------------------------------
# Self-test: every rejection path, against synthetic diffs.
# --------------------------------------------------------------------------


def self_test() -> int:
    print("==> self-test")
    bad: list[str] = []

    def expect(label: str, condition: bool) -> None:
        print(f"  {'ok  ' if condition else 'FAIL'} {label}")
        if not condition:
            bad.append(label)

    expect(
        "nothing changed demands nothing",
        violations(set(), False, set()) == [],
    )

    rust_change = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -1,2 +1,2 @@\n"
        "-pub(crate) const NET_ERR_FOO: c_int = -116;\n"
        "+pub(crate) const NET_ERR_FOO: c_int = -117;\n"
    )
    files, consts, extern_c = diff_changes(rust_change)
    expect(
        "a changed Rust const definition is detected",
        consts == {"NET_ERR_FOO"}
        and not extern_c
        and files == {"net/crates/net/src/ffi/mesh.rs"},
    )
    expect(
        "Rust alone violates the rule (headers and Go ABI test missing)",
        violations(consts, extern_c, files) != [],
    )
    both_headers = files | {"net/crates/net/include/net.go.h", "go/net.h"}
    expect(
        "both headers without a Go ABI test still violates",
        violations(consts, extern_c, both_headers) != [],
    )
    unmirrored = files | {"net/crates/net/include/net_rpc.h", "go/abi_stability_test.go"}
    expect(
        "a change confined to an unmirrored header (net_rpc.h) needs no Go mirror header",
        violations(consts, extern_c, unmirrored) == [],
    )
    expect(
        "a MIRRORED constant changed beside an unmirrored header still needs its Go mirror",
        violations(consts, extern_c, unmirrored, {"NET_ERR_FOO"}) != []
        and violations(
            consts, extern_c, unmirrored | {"go/net.h"}, {"NET_ERR_FOO"}
        ) == [],
    )
    expect(
        "the same change without its Go ABI test still violates",
        violations(consts, extern_c, files | {"net/crates/net/include/net_rpc.h"}) != [],
    )
    expect(
        "a mirrored header (net.go.h) without go/net.h still violates",
        violations(
            consts, extern_c,
            files | {"net/crates/net/include/net.go.h", "go/abi_stability_test.go"},
        ) != [],
    )
    expect(
        "all four groups landing together passes",
        violations(
            consts,
            extern_c,
            both_headers | {"go/header_parity_test.go"},
        )
        == [],
    )

    define = (
        "--- a/go/net.h\n"
        "+++ b/go/net.h\n"
        "@@ -1 +1 @@\n"
        "-#define NET_STREAM_TIMEOUT 5\n"
        "+#define NET_STREAM_TIMEOUT 30\n"
    )
    _, consts, extern_c = diff_changes(define)
    expect("a changed #define is detected", consts == {"NET_STREAM_TIMEOUT"})

    guard = (
        "--- /dev/null\n"
        "+++ b/net/crates/net/tests/c_abi/helpers/net_demo.h\n"
        "@@ -0,0 +1,3 @@\n"
        "+#ifndef NET_DEMO_H\n"
        "+#define NET_DEMO_H\n"
        "+#define NET_DEMO_MAX(a, b) ((a) > (b) ? (a) : (b))\n"
    )
    _, consts, _ = diff_changes(guard)
    expect(
        "an include guard (#define with no value) does not trigger; a function-like macro does",
        consts == {"NET_DEMO_MAX"},
    )

    commented_guard = (
        "--- /dev/null\n"
        "+++ b/net/crates/net/include/net_demo2.h\n"
        "@@ -0,0 +1,2 @@\n"
        "+#define NET_DEMO2_H /* include guard */\n"
        "+#define NET_DEMO2_H2 // also a guard\n"
    )
    _, consts, _ = diff_changes(commented_guard)
    expect("an include guard with a trailing comment does not trigger", consts == set())

    cgo = (
        "--- a/go/aggregator.go\n"
        "+++ b/go/aggregator.go\n"
        "@@ -1 +1 @@\n"
        "-#define NET_REGISTRY_ERR_CODEC                2\n"
        "+#define NET_REGISTRY_ERR_CODEC                3\n"
    )
    _, consts, _ = diff_changes(cgo)
    expect("a #define in a Go cgo preamble is detected", consts == {"NET_REGISTRY_ERR_CODEC"})

    in_python = (
        "--- a/.github/scripts/check-demo.py\n"
        "+++ b/.github/scripts/check-demo.py\n"
        "@@ -1 +1,2 @@\n"
        ' _HEADER = """\n'
        "+#define NET_DEMO_OK 0\n"
    )
    _, consts, _ = diff_changes(in_python)
    expect("a #define line inside a Python file does not trigger", consts == set())

    enum = (
        "--- a/net/crates/net/include/net.go.h\n"
        "+++ b/net/crates/net/include/net.go.h\n"
        "@@ -1 +1 @@\n"
        "-    NET_ERR_FOO = -116,\n"
        "+    NET_ERR_FOO = -117,\n"
    )
    _, consts, extern_c = diff_changes(enum)
    expect("a changed enum member is detected", consts == {"NET_ERR_FOO"})

    prose = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -1 +1 @@\n"
        "-/// Returns NET_ERR_FOO on failure.\n"
        "+/// Returns NET_ERR_FOO (see the header) on failure.\n"
    )
    _, consts, extern_c = diff_changes(prose)
    expect(
        "a prose mention of a NET_* name does not trigger",
        not consts
        and not extern_c
        and violations(consts, extern_c, set()) == [],
    )

    extern = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -1 +1 @@\n"
        '-pub unsafe extern "C" fn net_mesh_close(h: *mut H) -> c_int {\n'
        '+pub unsafe extern "C" fn net_mesh_close(h: *mut H, why: c_int) -> c_int {\n'
    )
    files, consts, extern_c = diff_changes(extern)
    expect(
        'a changed `extern "C"` line in the FFI surface triggers',
        extern_c and not consts,
    )
    expect(
        "the extern-C-only diff drives its rejection end to end",
        violations(consts, extern_c, files) != [],
    )
    sensing = {
        "net/crates/net/bindings/go/org-ffi/src/sensing.rs",
        "net/crates/net/include/net_sensing.h",
        "go/abi_stability_sensing_test.go",
    }
    expect(
        "a sensing ABI change without its cgo preamble (go/sensing.go) is rejected",
        violations(set(), True, sensing) != [],
    )
    expect(
        "the same sensing change WITH go/sensing.go lands atomically",
        violations(set(), True, sensing | {"go/sensing.go"}) == [],
    )
    expect(
        'violations(set(), True, {ffi-file}) is non-empty — an '
        'extern-"C"-ONLY change with just the Rust FFI file is rejected '
        "(a regression that returns [] when consts is empty fails here)",
        violations(set(), True, {"net/crates/net/src/ffi/mesh.rs"}) != [],
    )

    outside = (
        "--- a/net/crates/net/tests/ffi.rs\n"
        "+++ b/net/crates/net/tests/ffi.rs\n"
        "@@ -1 +1 @@\n"
        '-    let f: extern "C" fn() = a;\n'
        '+    let f: extern "C" fn() = b;\n'
    )
    _, consts, extern_c = diff_changes(outside)
    expect(
        '`extern "C"` outside the FFI surface does not trigger',
        not extern_c and not consts,
    )

    fn_old = (
        "#[no_mangle]\n"
        'pub unsafe extern "C" fn net_mesh_send(\n'
        "    h: *mut Handle,\n"
        "    buf: *const u8,\n"
        "    n: usize,\n"
        "    len: u32,\n"
        ") -> c_int {\n"
        "    0\n"
        "}\n"
    )
    fn_new = fn_old.replace("len: u32", "len: u64")
    srcs = {"net/crates/net/src/ffi/mesh.rs": (fn_old, fn_new)}
    # The `extern "C"` opener is on file line 2; the edit is on line 6 —
    # outside this hunk entirely (the hunk starts at line 3). A line-local
    # trigger sees a bare parameter edit and stays silent.
    continuation = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -3,5 +3,5 @@\n"
        "     h: *mut Handle,\n"
        "     buf: *const u8,\n"
        "     n: usize,\n"
        "-    len: u32,\n"
        "+    len: u64,\n"
        " ) -> c_int {\n"
    )
    files, consts, extern_c = diff_changes(continuation, srcs)
    expect(
        "a parameter edit on a CONTINUATION line of a multi-line `extern \"C\"` "
        "signature triggers (the opener is outside the hunk)",
        extern_c and not consts and files == {"net/crates/net/src/ffi/mesh.rs"},
    )
    expect(
        "the continuation-line signature change alone violates the one-commit rule",
        violations(consts, extern_c, files) != [],
    )

    body_edit = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -8 +8 @@\n"
        "-    0\n"
        "+    1\n"
    )
    _, consts, extern_c = diff_changes(body_edit, srcs)
    expect(
        "a body edit outside every extern-C span does not trigger",
        not consts and not extern_c,
    )

    block_old = (
        'extern "C" {\n'
        "    pub fn net_mesh_len(h: *mut Handle, len: u32) -> c_int;\n"
        "}\n"
    )
    block_new = block_old.replace("len: u32", "len: u64")
    block_edit = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -2 +2 @@\n"
        "-    pub fn net_mesh_len(h: *mut Handle, len: u32) -> c_int;\n"
        "+    pub fn net_mesh_len(h: *mut Handle, len: u64) -> c_int;\n"
    )
    _, consts, extern_c = diff_changes(
        block_edit, {"net/crates/net/src/ffi/mesh.rs": (block_old, block_new)}
    )
    expect(
        'a declaration edit inside an `extern "C" { … }` block triggers',
        extern_c and not consts,
    )

    last_new = fn_old.replace(") -> c_int {", ") -> i64 {")
    last_line = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -7 +7 @@\n"
        "-) -> c_int {\n"
        "+) -> i64 {\n"
    )
    _, _, extern_c = diff_changes(
        last_line, {"net/crates/net/src/ffi/mesh.rs": (fn_old, last_new)}
    )
    expect("a return type on a signature's LAST line triggers", extern_c)

    above = (
        "--- a/net/crates/net/src/ffi/mesh.rs\n"
        "+++ b/net/crates/net/src/ffi/mesh.rs\n"
        "@@ -1 +1 @@\n"
        "-#[no_mangle]\n"
        "+#[inline]\n"
    )
    _, _, extern_c = diff_changes(
        above,
        {
            "net/crates/net/src/ffi/mesh.rs": (
                fn_old,
                fn_old.replace("#[no_mangle]", "#[inline]"),
            )
        },
    )
    expect("the line above a signature is not part of it", not extern_c)

    # Line 2 of each text is a module opener, line 3 the callback.
    def renamed(
        head: str, tail: str, line: int = 3, indent: str = "    "
    ) -> bool:
        ffi = "net/crates/net/bindings/go/compute-ffi/src/lib.rs"
        fns = [indent + f'unsafe extern "C" fn {n}() {{}}\n' for n in ("a", "b")]
        patch = (
            f"--- a/{ffi}\n+++ b/{ffi}\n@@ -{line} +{line} @@\n-{fns[0]}+{fns[1]}"
        )
        srcs = {ffi: (head + fns[0] + tail, head + fns[1] + tail)}
        return diff_changes(patch, srcs)[2]

    expect(
        "a renamed callback inside a #[cfg(test)] module does not trigger",
        not renamed("#[cfg(test)]\nmod tests {\n", "}\n"),
    )
    expect(
        "an attribute between #[cfg(test)] and its module is allowed",
        not renamed("#[cfg(test)]\n#[allow(x)]\nmod tests {\n", "}\n", 4),
    )
    expect(
        "production code AFTER a test module still triggers",
        renamed("#[cfg(test)]\nmod tests {\n}\n", "", 4, ""),
    )
    expect(
        "code in a module that is not #[cfg(test)] triggers",
        renamed("// a module\nmod real {\n", "}\n"),
    )
    expect(
        "any other cfg triggers, even one naming test",
        renamed('#[cfg(any(test, feature = "x"))]\nmod m {\n', "}\n")
        and renamed("#[cfg(not(test))]\nmod m {\n", "}\n"),
    )
    expect(
        "an out-of-line #[cfg(test)] mod exempts nothing after it",
        renamed("#[cfg(test)]\nmod tests;\n", "mod m {\n}\n", 3, ""),
    )
    expect(
        "a test module with no closing line exempts nothing",
        renamed("#[cfg(test)]\nmod tests {\n", ""),
    )

    for gap, n in (("\n", 1), ("// helpers\n", 1), ("\n// a\n\n#[allow(x)]\n", 4)):
        expect(
            f"blank and comment lines before a test module are skipped ({gap!r})",
            not renamed(f"#[cfg(test)]\n{gap}mod tests {{\n", "}\n", 3 + n),
        )
    expect(
        "a comment between a #[cfg(test)] fn and a later mod exempts nothing",
        renamed("#[cfg(test)]\nfn f() {}\n// m\nmod m {\n", "}\n", 5),
    )

    # Text read only through `ffi_sources`, as `main` does.
    ffi_dir = "net/crates/net/bindings/go/compute-ffi/src"
    test_only = '#[cfg(test)]\nmod tests {\n    extern "C" fn a() {}\n}\n'
    prod = 'extern "C" fn a(\n    n: u32,\n) {\n}\n'

    def removed(text: str, lineno: int, old: str, new: str | None) -> bool:
        line = text.splitlines()[lineno - 1]
        patch = (
            f"--- a/{old}\n+++ {'b/' + new if new else '/dev/null'}\n"
            f"@@ -{lineno} +{lineno - 1},0 @@\n-{line}\n"
        )
        tree = {("c^", old): text}
        if new:
            tree[("c", new)] = text.replace(line + "\n", "")
        srcs = ffi_sources("c", patch, lambda rev, path: tree.get((rev, path)))
        return diff_changes(patch, srcs)[2]

    a, b = f"{ffi_dir}/a.rs", f"{ffi_dir}/b.rs"
    expect(
        "deleting a file that holds only a test module's callback does not trigger",
        not removed(test_only, 3, a, None),
    )
    expect(
        "a test callback removed while its file is renamed does not trigger",
        not removed(test_only, 3, a, b),
    )
    expect(
        "a production signature in a deleted file triggers",
        removed(prod, 1, a, None),
    )
    expect(
        "a continuation line removed while its file is renamed triggers",
        removed(prod, 2, a, b),
    )
    expect(
        "a signature removed while its file moves OUT of the FFI surface triggers",
        removed(prod, 1, a, "net/crates/net/src/other.rs"),
    )

    if bad:
        _error(f"self-test failed: {len(bad)} predicate(s) wrong", *bad)
        return 1
    print("self-test: every rejection path fires")
    return 0


if __name__ == "__main__":
    sys.exit(main())
