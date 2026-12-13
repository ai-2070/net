#!/usr/bin/env python3
"""Every API symbol the SDK spine and the inline-group pages name must exist.

WHY THIS EXISTS. Phase 3 converted one page and found three invented C symbols,
a version pin for an unpublished release, and the wrong entry-point class in two
languages — on the first page a self-serve reader opens. Phase 4 converted the
whole spine and found more of the same shape: `serve_tool(node, …)` in two
bindings where the function takes an RPC handle, `CallOptions::default()
.with_deadline(…)` where no such method exists, `serve_rpc_typed` called with two
arguments where it takes three, and a Go example passing `*MeshRpc` to a function
that wants `*TypedMeshRpc`.

None of those were caught by a human reading the page, because they all read
correctly. They were caught by opening the source. That is the check, and this is
it running in CI instead of once.

WHAT IT PROVES, AND WHAT IT DOES NOT. Every symbol listed here resolves in the
named binding's tree. That is evidence level `source-match`: the name exists. It
is NOT proof the call compiles, that the argument order is right, or that the
example runs. Claiming more would be the thing this file exists to prevent —
`docs/data/examples.yaml` carries the levels above this one, for code that is
actually executed.

TWO PAGE SHAPES, ONE RULE. The spine (`pages:`) is composed: one fragment file
per lens, so "the page names it" means the fragment does. A guide with inline
code groups (`inline:`) is one file carrying every language as adjacent fences,
so there the symbol has to appear INSIDE A FENCE OF ITS OWN LANGUAGE. Searching
the whole file would pass a Go row on the strength of the Rust block beside it,
which is the exact defect — one binding's object graph written out in another's
syntax — that this checker exists to catch.

The list is authored, not extracted. A regex over code fences cannot tell an SDK
symbol from a local variable, and a checker that guesses produces either noise
nobody reads or silence nobody trusts.

  .github/scripts/check-spine-symbols.py              # check
  .github/scripts/check-spine-symbols.py --self-test  # plant defects
"""

from __future__ import annotations

import os
import re
import subprocess
import sys

# Every check in this suite prints its verdict with U+2713 / U+2717, and some
# of the identifiers it echoes carry em-dashes. Python picks stdout's encoding
# from the platform, so on a cp1252 console those characters raise
# UnicodeEncodeError mid-report — the checker dies partway through and its
# caller sees a truncated run rather than a verdict. Force UTF-8 so the output
# is the same everywhere the checker runs.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

try:
    import yaml
except ModuleNotFoundError:  # pragma: no cover
    sys.exit("PyYAML is required: python3 -m pip install pyyaml")

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
MANIFEST = os.environ.get("SPINE_SYMBOLS", "docs/data/spine-symbols.yaml")

# Same tree map the capability record's anchors resolve against, and for the
# same reason: a symbol has to exist SOMEWHERE in the binding. Whether it sits on
# the ergonomic wrapper or the layer underneath is carried editorially — by the
# record's `core-only` mode, and by the fragment prose that says which handle to
# reach for.
TREES = {
    "rust": (["net/crates/net/sdk/src", "net/crates/net/payments/src",
              "net/crates/net/src"], (".rs",)),
    # napi declares the Node surface in Rust, so .rs counts for TypeScript.
    "typescript": (["net/crates/net/sdk-ts/src", "net/crates/net/bindings/node"],
                   (".ts", ".rs")),
    "python": (["net/crates/net/sdk-py/src", "net/crates/net/bindings/python"],
               (".py", ".pyi", ".rs")),
    "go": (["go"], (".go",)),
}

# Fence tokens per lens. Mirrors FENCE_LANGUAGE in web/src/lib/docs-language.ts,
# which is what decides which tab a fence renders under.
FENCE_TOKENS = {
    "rust": ("rust", "rs"),
    "typescript": ("typescript", "ts"),
    "python": ("python", "py"),
    "go": ("go",),
}

# Leading whitespace is allowed: a fence inside a list item is indented.
# A fence, read the way a markdown renderer reads it. A line of backticks is an
# opener only where it can be one: indented at most three columns from the
# container it sits in. Four or more is an INDENTED CODE BLOCK, which renders
# as literal text, backticks and all — so a "go block" written that way shows
# the reader no Go block, and must not satisfy a Go row. The one container the
# corpus indents fences inside is a list item, so that is the one tracked.
OPENER = re.compile(r"^([ \t]*)(`{3,})([A-Za-z0-9_+-]*)[^`\n]*$")
LIST_ITEM = re.compile(r"^[ ]*(?:[-*+]|\d{1,9}[.)])[ ]+(?=\S)")
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _indent(line: str) -> int:
    flat = line.expandtabs(4)
    return len(flat) - len(flat.lstrip(" "))


def _opens_fence(lines: list[str], at: int) -> bool:
    """Is the backtick run on line `at` a fence opener in its container?"""
    indent = _indent(lines[at])
    if indent <= 3:
        return True
    for prev in reversed(lines[:at]):
        if not prev.strip():
            continue
        flat = prev.expandtabs(4)
        item = LIST_ITEM.match(flat)
        if item:
            content = len(item.group(0))  # column where the item's text starts
            if content <= indent:
                return indent - content <= 3
            continue  # a deeper item; it cannot contain this line
        if _indent(flat) <= 3:
            return False  # reached top-level prose: no list item holds it
    return False


def fences(source: str) -> list[tuple[str, str]]:
    """(info token, body) for every fence in `source`, in order."""
    out = []
    lines = source.split("\n")
    i = 0
    while i < len(lines):
        m = OPENER.match(lines[i])
        if not m or not _opens_fence(lines, i):
            i += 1
            continue
        close = re.compile(r"^[ \t]*`{%d,}[ \t]*$" % len(m.group(2)))
        body = []
        i += 1
        while i < len(lines) and not close.match(lines[i]):
            body.append(lines[i])
            i += 1
        out.append((m.group(3), "\n".join(body)))
        i += 1  # past the closer
    return out


def has(symbol: str, text: str, idents: set[str] | None = None) -> bool:
    """Is `symbol` in `text` as a whole name, not as part of a longer one?

    Substring matching let `Free` pass on `net_redex_free`'s neighbours and
    `name` pass on `ChannelName`: a row could "prove" an API that is not there.
    """
    if IDENT.fullmatch(symbol):
        if idents is not None:
            return symbol in idents
        return re.search(r"(?<![A-Za-z0-9_])%s(?![A-Za-z0-9_])"
                         % re.escape(symbol), text) is not None
    return symbol in text  # a path or `A::b` spelling: compared as written


# Names an inline row may not carry: each is a real method somewhere in every
# binding, so finding it resolves nothing. Compared case-insensitively, so the
# Go spelling (`Close`) is refused with the others.
GENERIC = frozenset("""
    name process start build free close send recv finish sync tail get open new
    state snapshot restore spawn append deliver connect serve raw rpc submit
    complete identity builder ingest adapter event config stats flush poll
    publish shutdown split tasks memories promote requirements
""".split())

RED, GREEN, DIM, OFF = "\033[31m", "\033[32m", "\033[2m", "\033[0m"


def fenced(source: str, lens: str) -> str:
    """Everything inside this lens's code fences, and nothing else."""
    return "\n".join(body for token, body in fences(source)
                     if token in FENCE_TOKENS[lens])


def blobs() -> dict[str, str]:
    listing = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT,
                             capture_output=True, text=True, check=True).stdout
    tracked = [p for p in listing.split("\0") if p]
    out: dict[str, str] = {}
    for lens, (roots, exts) in TREES.items():
        chunks = []
        for path in tracked:
            if not path.endswith(exts):
                continue
            if not any(path.startswith(r + "/") or path == r for r in roots):
                continue
            try:
                with open(os.path.join(ROOT, path), encoding="utf-8",
                          errors="replace") as fh:
                    chunks.append(fh.read())
            except OSError:
                pass
        out[lens] = "\n".join(chunks)
    return out


def load(path: str) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def run(manifest_path: str, docs_dir: str) -> int:
    fail = 0
    doc = load(manifest_path)
    trees = blobs()
    names = {lens: set(IDENT.findall(blob)) for lens, blob in trees.items()}
    # (label, lenses, file for a lens, how to narrow that file to the claim)
    entries = []
    for page, lenses in sorted((doc.get("pages") or {}).items()):
        entries.append((page, lenses,
                        lambda lens, page=page: os.path.join(
                            docs_dir, "sdk", page, f"{lens}.md"),
                        lambda src, lens: src, "fragment"))
    for slug, lenses in sorted((doc.get("inline") or {}).items()):
        entries.append((slug, lenses,
                        lambda lens, slug=slug: os.path.join(
                            docs_dir, *slug.split("/")) + ".md",
                        fenced, "page"))

    print(f"==> Spine symbols ({os.path.relpath(manifest_path, ROOT)})")

    total = resolved = 0
    for page, lenses, locate, narrow, noun in entries:
        for lens, symbols in sorted((lenses or {}).items()):
            if lens not in TREES:
                print(f"  {RED}✗{OFF} {page}/{lens}: unknown lens "
                      f"(closed set: {', '.join(sorted(TREES))})")
                fail += 1
                continue
            # A fragment must exist for the symbols to be claimed FROM. A
            # manifest entry for a fragment nobody wrote is a stale claim.
            frag = locate(lens)
            if not os.path.exists(frag):
                print(f"  {RED}✗{OFF} {page}/{lens}: no such {noun} "
                      f"({os.path.relpath(frag, ROOT)})")
                fail += 1
                continue
            frag_src = narrow(open(frag, encoding="utf-8").read(), lens)
            for symbol in symbols or []:
                total += 1
                if noun == "page" and symbol.lower() in GENERIC:
                    print(f"  {RED}✗{OFF} {page}/{lens}: `{symbol}` is too "
                          f"generic to identify an API; leave it off the row")
                    fail += 1
                    continue
                if not has(symbol, trees[lens], names[lens]):
                    print(f"  {RED}✗{OFF} {page}/{lens}: `{symbol}` resolves "
                          f"nowhere in the {lens} tree")
                    fail += 1
                    continue
                # And the page has to actually name it. A manifest that drifts
                # ahead of the prose proves a symbol nobody is being shown.
                if not has(symbol, frag_src):
                    where = ("fragment never mentions it" if noun == "fragment"
                             else f"page has it in no {lens} code block")
                    print(f"  {RED}✗{OFF} {page}/{lens}: `{symbol}` is declared "
                          f"but the {where}")
                    fail += 1
                    continue
                resolved += 1

    if fail == 0:
        print(f"  {GREEN}✓{OFF} {resolved}/{total} symbols resolve in their "
              f"binding and appear on their page")
        print(f"  {DIM}    evidence level: source-match — the name exists. Not "
              f"a claim that the example compiles or runs.{OFF}")
        print()
        print("Every symbol the spine names is a symbol the binding has.")
        return 0
    print()
    print(f"{fail} spine-symbol problem(s).")
    return 1


def self_test() -> int:
    """Plant defects in a scratch manifest and require each to be reported."""
    import shutil
    import tempfile

    print("==> Self-test — planting defects in a scratch manifest")
    src = load(os.path.join(ROOT, MANIFEST))
    docs = os.path.join(ROOT, "web/src/content/docs")

    cases = [
        ("a symbol that resolves nowhere", "resolves nowhere",
         lambda d: d["pages"]["announce"]["rust"].append("net_totally_invented")),
        ("a symbol the page never mentions", "never mentions it",
         # `Mesh` exists in the Rust tree but the announce fragment does not
         # name it, so this is the manifest drifting ahead of the prose.
         lambda d: d["pages"]["announce"]["rust"].append("MeshBlobAdapter")),
        ("an unknown lens", "unknown lens",
         lambda d: d["pages"]["announce"].update({"cobol": ["MOVE"]})),
        ("a fragment that does not exist", "no such fragment",
         lambda d: d["pages"].update({"nonexistent-page": {"rust": ["Mesh"]}})),
        # The inline rule. `EventBusConfig` is on the event-bus guide and `Mesh`
        # is all over the Go tree, but neither is in a ```go fence there: the
        # first is the Rust block's, the second is nobody's.
        ("an inline symbol only another language's block names",
         "in no go code block",
         lambda d: d["inline"]["guides/event-bus"]["go"].append("Mesh")),
        ("an inline symbol that resolves nowhere", "resolves nowhere",
         lambda d: d["inline"]["guides/nrpc"]["python"].append(
             "net_totally_invented")),
        ("an inline page that does not exist", "no such page",
         lambda d: d["inline"].update({"guides/nonexistent": {"go": ["New"]}})),
        # Whole names only. `sweep_retentio` is inside `sweep_retention` in the
        # tree and on the page; it is not a symbol either of them has.
        ("a generic name on an inline row", "too generic",
         lambda d: d["inline"]["guides/durable-logs"]["go"].append("Close")),
        ("a symbol that is only part of a longer name", "resolves nowhere",
         lambda d: d["inline"]["guides/durable-logs"]["python"].append(
             "sweep_retentio")),
    ]

    failures = 0

    # The fence reader, on markdown shaped to fool it. Four columns of indent
    # at top level is an indented code block: the reader sees backticks, not Go.
    tick = "`" * 3
    shapes = [
        ("a top-level fence", f"{tick}go\nnet.New()\n{tick}\n", True),
        ("a fence inside a list item",
         f"1. Step\n\n   {tick}go\n   net.New()\n   {tick}\n", True),
        ("a fence under a nested list item",
         f"- a\n  - b\n\n    {tick}go\n    net.New()\n    {tick}\n", True),
        ("an indented code block that only looks like a fence",
         f"Prose.\n\n    {tick}go\n    net.New()\n    {tick}\n", False),
        ("a block indented too far for its list item",
         f"- a\n\n        {tick}go\n        net.New()\n        {tick}\n", False),
    ]
    for label, markdown, is_go in shapes:
        if ("net.New()" in fenced(markdown, "go")) == is_go:
            print(f"  {GREEN}✓{OFF} read {label} correctly")
        else:
            print(f"  {RED}✗{OFF} misread {label}")
            failures += 1

    for label, expect, mutate in cases:
        import copy
        scratch = copy.deepcopy(src)
        mutate(scratch)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "spine-symbols.yaml")
            with open(path, "w", encoding="utf-8") as fh:
                yaml.safe_dump(scratch, fh, sort_keys=False, allow_unicode=True)
            import io
            import contextlib
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                code = run(path, docs)
            out = buf.getvalue()
        if code != 0 and expect in out:
            print(f"  {GREEN}✓{OFF} reported {label}")
        else:
            print(f"  {RED}✗{OFF} did NOT report {label}")
            failures += 1

    # And the unmodified manifest still passes, so the cases above are testing
    # the planted defect rather than a manifest that was already broken.
    import io
    import contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = run(os.path.join(ROOT, MANIFEST), docs)
    if code == 0:
        print(f"  {GREEN}✓{OFF} the unmodified manifest passes")
    else:
        print(f"  {RED}✗{OFF} the unmodified manifest FAILS")
        print(buf.getvalue())
        failures += 1

    print()
    if failures:
        print(f"{failures} self-test failure(s).")
        return 1
    print("The checker reports every planted defect.")
    return 0


def main() -> int:
    os.chdir(ROOT)
    if "--self-test" in sys.argv:
        return self_test()
    return run(os.path.join(ROOT, MANIFEST),
               os.path.join(ROOT, "web/src/content/docs"))


if __name__ == "__main__":
    sys.exit(main())
