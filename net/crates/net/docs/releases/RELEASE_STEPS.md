# How to release Net

This is the full procedure for an agent (or a person) doing a release. Follow
the steps in order. Nothing here needs knowledge of an earlier release.

`X` is the **full** version (`0.49.0`, never `0.49`), `X.Y` the short one, and
`OLD` the version released before it. Commands are bash and run from the
repository root unless a step says otherwise. On Windows use Git Bash, and
`python` where this says `python3`.

## What a release is

One version, published everywhere from **one commit on `master`**, by pushing
nine tags. Each tag starts its own workflows:

| Tag | Workflows (`.github/workflows/`) | Publishes |
|---|---|---|
| `vX` | `install-version.yml` | Nothing. It is the tag the GitHub release hangs on |
| `crates-vX` | `release-crates.yml` | crates.io: `net-mesh-wire`, `net-mesh`, `net-mesh-sdk-macros`, `net-mesh-sdk`, `net-mesh-mcp`, in that order |
| `python-vX` | `release-python.yml` | PyPI `net-mesh` |
| `pypi-sdk-vX` | `release-pypi-sdk.yml` | PyPI `net-mesh-sdk` |
| `node-vX` | `release-npm.yml` | npm `@net-mesh/core` and its 8 platform packages |
| `npm-sdk-vX` | `release-npm-sdk.yml` | npm `@net-mesh/sdk` |
| `npm-browser-vX` | `release-npm-browser.yml` | npm `@net-mesh/browser` |
| `cli-vX` | `release-net-cli.yml`, `release-npm-cli.yml`, `release-pypi-cli.yml`, `release-binaries-cli.yml` | crates.io `net-cli`, npm `@net-mesh/cli`, PyPI `net-mesh-cli`, archives on the GitHub release |
| `deck-vX` | `release-net-deck.yml`, `release-npm-deck.yml`, `release-pypi-deck.yml`, `release-binaries-deck.yml` | crates.io `net-deck`, npm `@net-mesh/deck`, PyPI `net-deck`, archives on the GitHub release |

Not published, on purpose: `net-mesh-leaf`, `net-payments` and
`net-aggregator-daemon`. They are bumped with everything else but have no
release workflow. Publishing one means writing a workflow, not pushing a tag.

The work is two pull requests with the tags between them:

1. **Release PR**: the release note and the version bump (steps 1–7).
2. **Tags and the GitHub release** on the merge commit (steps 8–11).
3. **Follow-up PR**: install pages and the C ABI baseline, which may only name
   a version once its tag exists (step 12).

## Rules

- **A published version is permanent.** crates.io, npm and PyPI never accept
  the same version twice. Deleting a tag does not unpublish anything.
- **Get the user's go-ahead** before merging, pushing tags or creating the
  GitHub release. One approval that names the whole sequence is enough.
- **Do not merge on red without asking.** `master` has no branch protection,
  so GitHub will not stop you.
- **Re-run failed jobs only** (`gh run rerun <run-id> --failed`), never a whole
  release run: the jobs that passed have already published, and would fail.
- **Read a failure before re-running it.** See "When something fails".
- **Report what happened**, including checks you did not run. A package is
  published when its registry shows it, not when its tag is pushed.

## Step 1: Settle the version and codename

Ask the user for the codename if they have not given one. Codenames are rock
and metal song titles. The note credits the band and year, so confirm both.

```bash
git fetch origin --tags
git tag -l 'v*' --sort=-v:refname | head -5     # OLD is the newest one
gh release list -L 5                            # titles and emoji used so far
```

A patch release normally keeps its minor's codename and emoji (v0.45 and
v0.45.1 are both "Breaking the Law").

## Step 2: Preflight

```bash
gh auth status
git switch -c <you>/X.Y-release origin/master
gh run list --branch master --workflow CI -L 5
python3 .github/scripts/check-versions.py       # must agree on OLD
(cd web && bun install --frozen-lockfile)       # needed by the web checks
```

`check-docs-tiers.py` needs `pyyaml`. Install it in a virtual environment
outside the repository if it is missing.

Look for an unfinished previous release too: if its follow-up PR never merged,
the install pages and C ABI baseline still name an older version. Finish that
first.

## Step 3: Survey what changed

```bash
git log --merges --first-parent --format='%h %s%n    %b' vOLD..origin/master
git diff --stat vOLD origin/master
git diff vOLD origin/master -- net/crates/net/include    # C ABI
```

Read the pull requests and the code, not just the titles. For each change
decide whether a user of a published package would notice it. Leave out CI,
test-only and planning work. Also collect:

- breaking changes, in APIs **and** on the wire (can X talk to OLD?);
- changed defaults, error codes and minimum toolchain versions;
- what was planned but did not land;
- security reviews that a plan or PR asked for and that are not on record.
  Raise those with the user.

## Step 4: Write the release note

File: `net/crates/net/docs/releases/RELEASE_vX.Y_<CODENAME>.md`, codename in
capitals with underscores and no punctuation. A patch release uses the full
version (`RELEASE_v0.45.1_BREAKING_THE_LAW.md`).

If a `PENDING_vX_BREAKING.md` file exists in that folder, fold its entries
into the note and delete it.

Use the newest note as the model. The shape is:

1. `# Net vX.Y — "Codename"`
2. An italic paragraph: band and year, then the release in two or three
   sentences.
3. `## What's in it`: one bold-led bullet per headline change.
4. One `##` section per area, with what changed for the user and the API names.
5. `## Version bump`, `## Breaking changes`, `## How to upgrade`.
6. `## Not in this release`: what is still open.
7. `---`, then `Released YYYY-MM-DD.`, then `## License` and its link.

Check every claim against the code: names, defaults, numbers, and which
languages have the feature. Do not claim more than the tests show. The date is
the day the tags go out, so correct it before merging if it has slipped.

Register the note. Each of these takes one line, next to the previous release:

- `docs/data/tiers.yaml`
- `web/scripts/sync-releases.mjs`, in `TITLES`
- `web/src/docs.order.ts`, newest first

Then mirror it to the website and check. Never edit the mirror by hand:

```bash
(cd web && bun run sync:releases && bun run check)
python3 .github/scripts/check-docs-tiers.py
python3 .github/scripts/check-doc-code-width.py
python3 .github/scripts/check-one-library-docs.py
```

Show the note to the user before going on. Then commit it as
`docs(release): vX.Y — Codename`.

## Step 5: Bump every version

The source of truth is `[workspace.package] version` in
`net/crates/net/Cargo.toml`, which workspace crates inherit. The version is
also written out in places that cannot inherit it:

- `version = "..."` on path dependencies onto our own crates, in every
  `Cargo.toml`, and `leaf/Cargo.toml` itself;
- npm `package.json` files and their `@net-mesh/*` pins;
- Python `pyproject.toml` files (the version, and the `net-mesh>=X,<next minor`
  bound in `sdk-py`) and both `__version__` strings;
- `net-version` in three `.claude/skills/*/SKILL.md` files;
- the Hermes integration (`requirements.txt` and its loader check) and a
  comment in `release-crates.yml`;
- 10 `Cargo.lock` files and `bindings/python/uv.lock`.

**Do not find-and-replace across the repository.** Release notes, fixtures and
test data mention old versions and must not change, and a third-party crate can
have the same version number as ours. (`aws-lc-sys` was at 0.48.0 when Net was.)

Take the file list from the previous bump. This script edits those files, and
in the lockfiles only our own packages:

```bash
LAST=$(git log -1 --format=%h --grep='^chore(release): bump every package')
git show --format= --name-only "$LAST" | grep -v '\.lock$' > /tmp/bump-files.txt

cat > /tmp/bump.py <<'PY'
import re, subprocess, sys
files, old, new = sys.argv[1:4]
def cap(v):
    major, minor, _ = v.split(".")
    return f"<{major}.{int(minor) + 1}.0".encode()
o, n = old.encode(), new.encode()
for path in open(files).read().split():
    data = open(path, "rb").read()
    out = data.replace(cap(old), b"@CAP@").replace(o, n).replace(b"@CAP@", cap(new))
    if out == data:
        print("UNCHANGED, check by hand:", path)
    open(path, "wb").write(out)
tracked = subprocess.check_output(["git", "ls-files"], text=True).split("\n")
for path in (p for p in tracked if p.endswith(("Cargo.lock", "uv.lock"))):
    parts = re.split(rb"(?m)^(?=\[\[package\]\])", open(path, "rb").read())
    field, count = b'version = "' + o + b'"', 0
    for i, part in enumerate(parts):
        if field not in part:
            continue
        name = re.search(rb'name = "([^"]+)"', part).group(1)
        if path.endswith("uv.lock"):
            ours = name == b"net-mesh"
        else:
            ours = not re.search(rb'(?m)^source = "', part)
        if ours:
            parts[i] = part.replace(field, b'version = "' + n + b'"', 1)
            count += 1
        else:
            print("left alone:", name.decode(), "in", path)
    if count:
        open(path, "wb").write(b"".join(parts))
PY
python3 /tmp/bump.py /tmp/bump-files.txt OLD X
```

A file added since the last bump is not in that list. `check-versions.py`
catches the published ones. For the rest, look through what still says `OLD`:

```bash
git diff --stat && git diff                     # read all of it
git grep -nF 'OLD' -- ':!*/releases/*' ':!docs/internal' ':!*.lock'
python3 .github/scripts/check-versions.py       # "All published versions agree: X"
python3 .github/scripts/check-rust-version.py
for lock in $(git ls-files '*Cargo.lock'); do
  cargo metadata --locked --format-version 1 \
    --manifest-path "$(dirname "$lock")/Cargo.toml" >/dev/null || echo "FAIL $lock"
done
```

**Leave these at OLD until step 12:** the install pages
(`web/src/content/docs/start/install/`) and the C ABI baseline. They name the
newest release **tag**, and changing them early fails CI.

Commit as `chore(release): bump every package to X`.

## Step 6: Open the release PR

Push the branch and open a PR against `master` titled
`chore(release): vX — Codename`. Say what the note covers, what the bump
touched, which checks ran, and which did not. The CI run is the first full
build of the bump.

```bash
gh pr checks <PR>
```

Lockfile changes make the builds cold, so this run is slower than usual.

## Step 7: Merge

When every check has passed or been skipped, and the user has approved it:

```bash
gh pr merge <PR> --merge --match-head-commit <full sha CI tested>
git fetch origin master
M=$(gh pr view <PR> --json mergeCommit -q .mergeCommit.oid)
git diff --stat <sha CI tested> "$M"            # empty unless master moved
git show "$M:net/crates/net/Cargo.toml" | grep -m1 '^version'    # X
```

If `master` moved, look at what came in: it ships too. `M` is the commit for
**every** tag. Do not tag the release branch.

## Step 8: Push `vX` and create the GitHub release

```bash
git ls-remote --tags origin "*vX"               # must print nothing
git tag vX "$M" && git push origin refs/tags/vX
```

The GitHub release must exist **before** `cli-vX` and `deck-vX`, because their
workflows attach archives to it. Its body is the release note without the `# `
title and without the footer (from the last `---` down):

```bash
git show "$M:net/crates/net/docs/releases/RELEASE_vX.Y_<CODENAME>.md" > /tmp/note.md
python3 - /tmp/note.md /tmp/body.md <<'PY'
import sys
text = open(sys.argv[1], encoding="utf-8").read().replace("\r\n", "\n")
assert text.startswith("# ")
text = text.split("\n", 1)[1].lstrip("\n")
cut = text.rindex("\n---\n")
assert "Released " in text[cut:] and "## License" in text[cut:]
open(sys.argv[2], "w", encoding="utf-8", newline="\n").write(text[:cut].rstrip() + "\n")
PY
gh release create vX --verify-tag --latest \
  --title '<emoji> Net vX.Y — "Codename"' --notes-file /tmp/body.md
```

Pick an emoji that the recent releases have not used.

**Expected failure:** the `Install version` workflow goes red on this tag,
because the install pages still name `OLD`. Step 12 fixes it.

## Step 9: Push the six independent tags

Push them **one at a time**. GitHub starts no workflows when more than three
tags arrive in one push.

```bash
for t in crates python pypi-sdk node npm-sdk npm-browser; do
  git tag "$t-vX" "$M" && git push origin "refs/tags/$t-vX"; sleep 3
done
gh run list -L 40 --json databaseId,headBranch,workflowName,status,conclusion \
  -q '.[]|select(.headBranch|endswith("vX"))|"\(.databaseId) \(.headBranch) \(.workflowName) \(.status) \(.conclusion)"'
```

`natsim-enroll` and `Panic strategy witness` also run on every tag. They
publish nothing.

## Step 10: Wait for the crates, then push `cli` and `deck`

`net-cli` and `net-deck` depend on `net-mesh`, `net-mesh-sdk` and
`net-mesh-mcp` at X from crates.io. Wait for the `Release Rust crates` run to
succeed **and** for the index to show X:

```bash
gh run watch <crates run id> --exit-status
for c in net-mesh-wire net-mesh net-mesh-sdk-macros net-mesh-sdk net-mesh-mcp; do
  echo "$c $(curl -s "https://index.crates.io/ne/t-/$c" | tail -1 | grep -o '"vers":"[^"]*"')"
done

for t in cli deck; do
  git tag "$t-vX" "$M" && git push origin "refs/tags/$t-vX"; sleep 3
done
```

Expect the rest to take **two to three hours**, mostly waiting for macOS
runners. The macOS and Windows wheels alone take over an hour. Wait in the
background and do not push other work: its CI competes for the same runners.

**Expected failure:** `Publish parent @net-mesh/cli` or `@net-mesh/deck`. That
job runs `check-npm-platform-packages.py --registry`, which wants all 16
platform packages of **both** products. Whichever workflow finishes first
fails, and so does one that checks seconds after a publish. Nothing is wrong
with the build. When the same command passes locally, re-run the failed job:

```bash
python3 .github/scripts/check-npm-platform-packages.py --registry   # wait for exit 0
gh run rerun <run id> --failed
```

## Step 11: Verify every registry

Check the registries themselves, not only the workflows:

```bash
for p in core sdk browser cli deck; do
  curl -s "https://registry.npmjs.org/@net-mesh%2f$p" | python3 -c \
    'import sys,json; d=json.load(sys.stdin); print("npm", d["name"], d["dist-tags"]["latest"])'
done
for p in net-mesh net-mesh-sdk net-mesh-cli net-deck; do
  curl -s "https://pypi.org/pypi/$p/json" | python3 -c \
    'import sys,json; i=json.load(sys.stdin); print("pypi", i["info"]["name"], i["info"]["version"], len(i["urls"]), "files")'
done
for c in net-mesh-wire net-mesh net-mesh-sdk-macros net-mesh-sdk net-mesh-mcp net-cli net-deck; do
  echo "crates $c $(curl -s "https://index.crates.io/ne/t-/$c" | tail -1 | grep -o '"vers":"[^"]*"')"
done
gh release view vX --json assets -q '(.assets|length), .assets[].name'
```

Registries can lag a few minutes behind a successful run. Compare counts with
the previous release. For 0.48.0 they were:

- GitHub release: 20 files (8 CLI archives, 8 Deck archives, 2 anchor archives,
  `SHA256SUMS-cli`, `SHA256SUMS-deck`);
- PyPI: `net-mesh` 43, `net-mesh-sdk` 2, `net-mesh-cli` 9, `net-deck` 9.

Until PyPI has `net-mesh` at X, `net-mesh-sdk` X cannot be installed, because
it requires it. Finish `python-vX` first if several things need attention.

## Step 12: Follow-up PR

Prepare it on a new branch from the updated `master` any time after `vX`
exists. Open it only after `cli-vX` and `deck-vX` are pushed, and **merge it
only once every package is live**, because the install pages say it is.

Change `OLD` to `X` (short form where the text uses it) in:

- `web/src/content/docs/start/install/`: `_shared.md`, `python.md`, `rust.md`,
  `typescript.md`;
- `.github/scripts/check-c-abi.py`: `DEFAULT_RELEASE`;
- `.github/workflows/ci.yml`, the C ABI audit step: the comment, and both sides
  of the `refs/tags/vOLD:refs/tags/vOLD` fetch;
- `net/crates/net/tests/c_abi/breaks.toml`: the default named in the header;
- the release note's date, only if the tags went out on another day. Then run
  `bun run sync:releases` in `web/` again.

```bash
python3 .github/scripts/check-install-version.py    # every reference names X.Y
python3 .github/scripts/check-versions.py
(cd web && bun run check:releases)
git diff --stat vX HEAD -- net/crates/net/include   # empty, or explain it in the PR
```

If the headers have changed since the tag, the C ABI audit may need an entry in
`breaks.toml`. The full audit needs a built bundle and a C compiler, so CI runs
it.

Title: `docs(release): X shipped — install pages and C ABI baseline`. Merge it
the way step 7 does, after the user has approved it.

The release is done when every package in step 11 shows X, this PR is merged,
and `check-install-version.py` passes on `master`.

## When something fails

Read the log first. The annotations often name the cause when the log is gone:

```bash
gh run view <run id> --json jobs \
  -q '.jobs[]|select(.conclusion!="success" and .conclusion!="skipped")|"\(.databaseId) \(.name) \(.conclusion)"'
gh run view <run id> --log-failed | tail -40
gh api repos/ai-2070/net/check-runs/<job id>/annotations -q '.[].message'
```

| What you see | What to do |
|---|---|
| "not acquired by Runner", "socket hang up", a timeout in a setup step | Infrastructure. `gh run rerun <id> --failed` |
| A job `cancelled` beside a failed one | The matrix stopped early. The same command re-runs both |
| `Publish parent @net-mesh/cli` or `deck` fails | See step 10 |
| A PyPI workflow fails in a wheel job | Nothing was uploaded: `publish` needs every wheel. Re-run the failed jobs |
| `Release Rust crates` fails part-way | Check which crates are on crates.io. If none are, re-run it. If some are, a re-run stops at the first one already published, so the rest have to be published by hand, in order, by someone with the token. Ask the user |
| `node-vX` fails while publishing | Check which `@net-mesh/core-*` packages exist on npm at X before any re-run |
| A test fails in PR CI | Look for the same failure on `master`, and check whether the PR could cause it. Re-run a flake once and say so in your report. If it fails again, investigate |
| The code or a manifest is wrong | See below |

Flakes seen during 0.49: `collector_reports_flush_busy_ratio` (Rust),
`TestLiveSubnetExportedCallFromAGeneratedScenario` (Go), and
`C consumers (windows-latest)` reaching its 75-minute limit on a cold cache.

**When the tagged commit itself is wrong**, what you can do depends on what is
already published under that tag:

- **Nothing published:** fix it on `master`, delete the tag, and tag the new
  commit. Ask the user first, because the tags then no longer share one commit.

  ```bash
  git tag -d <tag> && git push origin --delete <tag>    # full name: cli-v0.49.0
  ```

- **Anything published:** the version is used up. Ship a patch release through
  this whole procedure. Yanking a crate or deprecating an npm package is the
  user's decision.

## Registry credentials

You do not need any of these locally. The workflows hold them.

- **crates.io:** the `CARGO_REGISTRY_TOKEN` secret.
- **PyPI:** trusted publishing through the `pypi` environment.
- **npm:** the `NPM_TOKEN` secret, or trusted publishing, which is set up **per
  package** (platform packages included) and bound to the publishing workflow:
  `npm trust github <pkg> --repo ai-2070/net --file <workflow>.yml --allow-publish`.
  A package must already exist on npm before that can be configured, so a new
  package's first release needs the token.
