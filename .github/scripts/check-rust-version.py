#!/usr/bin/env python3
"""The declared minimum Rust version is the compiler CI actually builds with.

THE SOURCE OF TRUTH is `[workspace.package] rust-version` in
`net/crates/net/Cargo.toml`. Every workspace crate inherits it
(`rust-version.workspace = true`), so someone on an older compiler is told
"requires rustc 1.101" by cargo instead of meeting a compile error deep in
the build.

A declared minimum is a promise, and this check is what keeps it true. The
only compiler CI builds with is the one `net/crates/net/rust-toolchain.toml`
pins, so the declared version must be that toolchain's minor:

  * lower, and it claims support for a compiler nothing here has compiled
    with -- the claim rots the first time someone uses a newer std API;
  * higher, and cargo refuses to build the workspace with its own pin.

Declaring a lower floor is possible, but it needs a CI job that builds with
that older compiler; add the job first, then relax this check to hold the
declared version to that job's toolchain.

What it checks (M = the declared version, P = the pinned toolchain):

  * M is `MAJOR.MINOR`, and equals P's `MAJOR.MINOR`;
  * every workspace member: `rust-version.workspace = true`, or exactly M;
  * the published standalone crates (`PUBLISHED_STANDALONE_CRATES`), which
    cannot inherit: exactly M;
  * any other tracked `Cargo.toml` that declares a `rust-version`: exactly M
    (an unpublished probe crate need not declare one);
  * every toolchain a workflow installs by number (`toolchain: "1.101.0"`,
    `dtolnay/rust-toolchain@1.101.0`): exactly P. A workflow on an older
    compiler than M could not build; one on a different patch of the same
    minor is a second pin that a toolchain bump would miss.

Usage: check-rust-version.py [--self-test]
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
    sys.stderr.write("check-rust-version.py needs Python 3.11+ (tomllib)\n")
    sys.exit(2)

ROOT = Path(__file__).resolve().parents[2]
CRATES = ROOT / "net" / "crates" / "net"
WORKFLOWS = ROOT / ".github" / "workflows"

# Crates published from outside the workspace (they cannot inherit).
PUBLISHED_STANDALONE_CRATES = ["leaf/Cargo.toml"]

_PIN = re.compile(r"\d+\.\d+\.\d+")
_DECLARED = re.compile(r"\d+\.\d+")
# A toolchain a workflow installs by number: the `toolchain:` input of a
# setup action, or the action ref itself. Channels (`stable`, `nightly`)
# and `${{ ... }}` expressions are not numbers and are not matched.
_WORKFLOW_TOOLCHAIN = re.compile(
    r"""(?:^\s*toolchain:\s*["']?|rust-toolchain@)(\d+\.\d+(?:\.\d+)?)\b""", re.M
)


def minor_of(version: str) -> str:
    major, minor, *_ = version.split(".")
    return f"{major}.{minor}"


def workflow_toolchains(text: str) -> list[tuple[int, str]]:
    """`(line number, version)` for every numbered toolchain in a workflow.

    Comment lines are skipped: they describe a toolchain, they do not
    install one.
    """
    found = []
    for number, line in enumerate(text.splitlines(), start=1):
        if line.lstrip().startswith("#"):
            continue
        for match in _WORKFLOW_TOOLCHAIN.finditer(line):
            found.append((number, match.group(1)))
    return found


def pinned_toolchain() -> str:
    path = CRATES / "rust-toolchain.toml"
    channel = tomllib.loads(path.read_text(encoding="utf-8")).get("toolchain", {}).get("channel")
    if not isinstance(channel, str) or not _PIN.fullmatch(channel):
        raise SystemExit(
            f"net/crates/net/rust-toolchain.toml: channel is {channel!r}; this check "
            "needs a numbered MAJOR.MINOR.PATCH pin to hold the declared version to"
        )
    return channel


def declared_version() -> str:
    doc = tomllib.loads((CRATES / "Cargo.toml").read_text(encoding="utf-8"))
    version = doc.get("workspace", {}).get("package", {}).get("rust-version")
    if not isinstance(version, str):
        raise SystemExit("net/crates/net/Cargo.toml has no [workspace.package] rust-version")
    return version


def tracked(pattern: str) -> list[Path]:
    out = subprocess.run(
        ["git", "ls-files", pattern], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.split()
    return [ROOT / p for p in out if "node_modules" not in p]


def check(m: str, pin: str) -> list[str]:
    problems: list[str] = []
    rel = lambda p: p.relative_to(ROOT).as_posix()  # noqa: E731

    if not _DECLARED.fullmatch(m):
        problems.append(
            f"net/crates/net/Cargo.toml: [workspace.package] rust-version is {m!r}; "
            "write it as MAJOR.MINOR"
        )
    elif m != minor_of(pin):
        problems.append(
            f"net/crates/net/Cargo.toml: [workspace.package] rust-version is {m}, but "
            f"rust-toolchain.toml pins {pin}; the declared version must be "
            f"{minor_of(pin)}, the only compiler CI builds with"
        )

    # --- the workspace members, which inherit.
    root_doc = tomllib.loads((CRATES / "Cargo.toml").read_text(encoding="utf-8"))
    seen: set[Path] = set()
    for member in root_doc["workspace"]["members"]:
        manifest = (CRATES / member / "Cargo.toml").resolve()
        seen.add(manifest)
        pkg = tomllib.loads(manifest.read_text(encoding="utf-8"))["package"]
        v = pkg.get("rust-version")
        if v != {"workspace": True} and v != m:
            problems.append(
                f"{rel(manifest)}: rust-version is {v!r}; use "
                f"`rust-version.workspace = true` (M = {m})"
            )

    # --- the published crates that cannot inherit.
    for path in PUBLISHED_STANDALONE_CRATES:
        manifest = (CRATES / path).resolve()
        seen.add(manifest)
        pkg = tomllib.loads(manifest.read_text(encoding="utf-8"))["package"]
        if pkg.get("rust-version") != m:
            problems.append(
                f"{rel(manifest)}: rust-version is {pkg.get('rust-version')!r}, not {m}"
            )

    # --- anything else that chose to declare one.
    for manifest in tracked("*Cargo.toml"):
        manifest = manifest.resolve()
        if manifest in seen:
            continue
        pkg = tomllib.loads(manifest.read_text(encoding="utf-8")).get("package") or {}
        v = pkg.get("rust-version")
        if v is not None and v != m:
            problems.append(f"{rel(manifest)}: rust-version is {v!r}, not {m}")

    # --- every toolchain a workflow installs by number.
    for workflow in sorted(WORKFLOWS.glob("*.yml")):
        for line, version in workflow_toolchains(workflow.read_text(encoding="utf-8")):
            if version != pin:
                problems.append(
                    f"{rel(workflow)}:{line}: installs toolchain {version}, not the "
                    f"pinned {pin}"
                )

    return problems


def self_test() -> int:
    failures = []
    for version, want in [("1.100.1", "1.100"), ("1.9.0", "1.9"), ("2.0.12", "2.0")]:
        if minor_of(version) != want:
            failures.append(f"minor_of({version!r}) = {minor_of(version)!r}, expected {want!r}")
    workflow = "\n".join(
        [
            "      - uses: dtolnay/rust-toolchain@stable",
            "      - uses: dtolnay/rust-toolchain@master",
            "        with:",
            '          toolchain: "1.100.1"',
            "          toolchain: 1.99.0",
            "      # toolchain: 1.0.0 is only described here",
            "      - uses: dtolnay/rust-toolchain@1.98",
            "          toolchain: ${{ matrix.rust }}",
            "          toolchain: nightly",
            "      - uses: dtolnay/rust-toolchain@nightly",
        ]
    )
    got = workflow_toolchains(workflow)
    want = [(4, "1.100.1"), (5, "1.99.0"), (7, "1.98")]
    if got != want:
        failures.append(f"workflow_toolchains = {got!r}, expected {want!r}")
    for good in ("1.100", "1.9", "2.0"):
        if not _DECLARED.fullmatch(good):
            failures.append(f"{good!r} should be a valid declared version")
    for bad in ("1.100.1", "1", "stable", "1.100 "):
        if _DECLARED.fullmatch(bad):
            failures.append(f"{bad!r} should not be a valid declared version")
    for f in failures:
        print(f"FAIL  {f}")
    print("self-test ok" if not failures else f"self-test: {len(failures)} failure(s)")
    return 1 if failures else 0


def main(argv: list[str]) -> int:
    if argv[1:] == ["--self-test"]:
        return self_test()
    pin = pinned_toolchain()
    m = declared_version()
    problems = check(m, pin)
    if problems:
        print(f"Rust version check failed (declared {m}, pinned toolchain {pin}):")
        for p in problems:
            print(f"  - {p}")
        return 1
    print(f"The declared Rust version is the pinned toolchain's: {m} (toolchain {pin})")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
