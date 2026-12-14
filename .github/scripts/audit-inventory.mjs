#!/usr/bin/env node
// Inventory of the 2026-11-14 bug audit: which findings are still open.
//
// The audit (docs/internal/misc/BUG_AUDIT_2026_11_14.md) lists every finding
// as `### <ID> — <title>` before its first fix round, with the severity as
// the first word of the entry's `**Severity...:**` line. A finding counts as
// fixed when its ID appears in a fix round (everything from
// `## Security fix round` on, minus each round's `Left open` section) or in
// the remediation plan, with grouped IDs expanded: `GANG-01/02/03`,
// `BLOB-01, -04`, `NRTC-01..05`.
//
// That rule over-counts in one known way: a document can name a finding only
// to say it is open. A line of a fix round that says so ("not fixed", "still
// open", "unchanged") is skipped (see `NOT_FIXED_LINE`); the remediation
// plan's few such names are listed in NAMED_BUT_OPEN, with where they are
// named. Each phase of the Mediums plan re-checks its findings at head anyway
// (its rule 1). This script is the starting list, not a verdict.
//
// Usage:
//   node .github/scripts/audit-inventory.mjs              counts, then the open list by area
//   node .github/scripts/audit-inventory.mjs --counts     counts only
//   node .github/scripts/audit-inventory.mjs --area POL,PAY
//   node .github/scripts/audit-inventory.mjs --severity medium
//   node .github/scripts/audit-inventory.mjs --self-test
//
// No dependencies: plain Node (18 or later).

import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const AUDIT = join(ROOT, "docs/internal/misc/BUG_AUDIT_2026_11_14.md");
const REMEDIATION = join(
  ROOT,
  "docs/internal/plans/BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md",
);
const FIX_ROUNDS_START = "## Security fix round";

// Named in the remediation plan only to say they are open: PFACE-01,
// GRPC-01..06 and NRTC-01..05 (its F5 correction), and the three Highs it
// hands to designs of their own, SUBP-05, NHS-02 and ANCHOR-01. (REPL-07 is
// fixed but for its last slice, R7d, which is not a finding of its own.)
const NAMED_BUT_OPEN = new Set([
  "PFACE-01",
  "SUBP-05",
  "NHS-02",
  "ANCHOR-01",
  ...range("GRPC", 1, 6),
  ...range("NRTC", 1, 5),
]);

function range(prefix, from, to) {
  const out = [];
  for (let n = from; n <= to; n++) out.push(`${prefix}-${String(n).padStart(2, "0")}`);
  return out;
}

// Every finding ID a text names, with grouped forms expanded.
export function mentionedIds(text) {
  const ids = new Set();
  // A head `ABC-12`, then any run of `/13`, `, -14`, `..16`, `–18`.
  const group =
    /\b([A-Z][A-Z0-9]*)-(\d{2,3})((?:\s*(?:\/|,\s*-|\.\.|–|—)\s*\d{2,3}\b)*)/g;
  for (const m of text.matchAll(group)) {
    const [, prefix, first, tail] = m;
    const width = first.length;
    let prev = Number(first);
    ids.add(`${prefix}-${first}`);
    for (const part of tail.matchAll(/(\/|,\s*-|\.\.|–|—)\s*(\d{2,3})/g)) {
      const n = Number(part[2]);
      const isRange = part[1] === ".." || part[1] === "–" || part[1] === "—";
      const from = isRange ? prev + 1 : n;
      for (let k = from; k <= n; k++) ids.add(`${prefix}-${String(k).padStart(width, "0")}`);
      prev = n;
    }
  }
  return ids;
}

// A fix-round line that names findings to say they are still open: "ORG-04:
// not fixed", "... CONSENT-04 and MCP-11 are unchanged".
const NOT_FIXED_LINE = /\bnot fixed\b|\bstill open\b|\b(?:is|are) unchanged\b/i;

// The fix-round text with every `Left open` section cut out, and every line
// that says the findings it names are still open: neither is a fix.
export function withoutLeftOpen(text) {
  const out = [];
  let skipLevel = 0;
  for (const line of text.split("\n")) {
    const h = /^(#{2,6})\s+(.*)$/.exec(line);
    if (h) {
      const level = h[1].length;
      if (skipLevel && level <= skipLevel) skipLevel = 0;
      if (!skipLevel && /left open/i.test(h[2])) {
        skipLevel = level;
        continue;
      }
    }
    if (!skipLevel && !NOT_FIXED_LINE.test(line)) out.push(line);
  }
  return out.join("\n");
}

function bucket(word) {
  const w = word.toLowerCase();
  if (w === "high" || w === "medium" || w === "low") return w;
  return "qualified"; // Qualified, Potential, Known (limitation), Unconfirmed, ...
}

export function findings(auditText) {
  const head = auditText.split(FIX_ROUNDS_START)[0];
  const out = [];
  let current = null;
  for (const line of head.split("\n")) {
    const h = /^### ([A-Z][A-Z0-9]*-\d{2,3}) — (.*)$/.exec(line);
    if (h) {
      current = { id: h[1], title: h[2].trim(), severity: null };
      out.push(current);
      continue;
    }
    if (current && current.severity === null) {
      const s = /^- \*\*Severity[^:]*:\*\*\s*([A-Za-z]+)/.exec(line);
      if (s) current.severity = bucket(s[1]);
    }
  }
  return out;
}

export function inventory(auditText, remediationText) {
  const rounds = auditText.includes(FIX_ROUNDS_START)
    ? auditText.slice(auditText.indexOf(FIX_ROUNDS_START))
    : "";
  const fixed = mentionedIds(withoutLeftOpen(rounds));
  for (const id of mentionedIds(remediationText)) fixed.add(id);
  for (const id of NAMED_BUT_OPEN) fixed.delete(id);
  const all = findings(auditText);
  return all.map((f) => ({ ...f, open: !fixed.has(f.id) }));
}

function selfTest() {
  const eq = (a, b, what) => {
    const x = JSON.stringify([...a].sort());
    const y = JSON.stringify([...b].sort());
    if (x !== y) throw new Error(`${what}: got ${x}, want ${y}`);
  };
  eq(mentionedIds("GANG-01/02/03"), ["GANG-01", "GANG-02", "GANG-03"], "slash group");
  eq(mentionedIds("BLOB-01, -04"), ["BLOB-01", "BLOB-04"], "comma group");
  eq(mentionedIds("NRTC-01..03"), ["NRTC-01", "NRTC-02", "NRTC-03"], "dot range");
  eq(mentionedIds("TG-16–18 and X-2"), ["TG-16", "TG-17", "TG-18"], "dash range");
  eq(mentionedIds("**POL-02/03** and PAY-06."), ["POL-02", "POL-03", "PAY-06"], "markdown");
  const cut = withoutLeftOpen(
    "## Round\n- **A-01** fixed\n### Left open\n- **B-01** open\n### Behaviour changes\n- C-01\n",
  );
  eq(mentionedIds(cut), ["A-01", "C-01"], "left open cut");
  const said = withoutLeftOpen(
    "## Round\n- **A-01** fixed\n3. **B-01: not fixed.** Choose.\n- C-01 and D-01 are unchanged.\n",
  );
  eq(mentionedIds(said), ["A-01"], "a line that says not fixed");
  const audit = [
    "### A-01 — one",
    "- **Severity / status:** Medium; source-confirmed.",
    "### A-02 — two",
    "- **Severity/confidence:** Qualified medium; needs intent.",
    "### A-03 — three",
    "- **Severity / status:** Low.",
    "## Security fix round",
    "- **A-01** fixed",
    "### Left open",
    "- **A-03** not yet",
  ].join("\n");
  const inv = inventory(audit, "");
  eq(inv.filter((f) => f.open).map((f) => f.id), ["A-02", "A-03"], "inventory");
  eq(inv.map((f) => f.severity), ["medium", "qualified", "low"], "severity");
  console.log("self-test: ok");
}

function main(argv) {
  if (argv.includes("--self-test")) return selfTest();
  const arg = (name) => {
    const i = argv.indexOf(name);
    return i >= 0 ? argv[i + 1] : null;
  };
  const areas = arg("--area")?.split(",").map((s) => s.trim().toUpperCase());
  const severity = arg("--severity")?.toLowerCase();

  const inv = inventory(readFileSync(AUDIT, "utf8"), readFileSync(REMEDIATION, "utf8"));
  const total = inv.length;
  const open = inv.filter((f) => f.open);
  const count = (s) => open.filter((f) => f.severity === s).length;
  console.log(`findings: ${total}`);
  for (const s of ["high", "medium", "low", "qualified"]) console.log(`open ${s}: ${count(s)}`);
  if (argv.includes("--counts")) return;

  const shown = open.filter(
    (f) =>
      (!areas || areas.includes(f.id.split("-")[0])) && (!severity || f.severity === severity),
  );
  const byArea = new Map();
  for (const f of shown) {
    const area = f.id.split("-")[0];
    if (!byArea.has(area)) byArea.set(area, []);
    byArea.get(area).push(f);
  }
  for (const [area, list] of [...byArea].sort(([a], [b]) => a.localeCompare(b))) {
    console.log(`\n${area} (${list.length})`);
    for (const f of list) console.log(`  ${f.id.padEnd(10)} ${f.severity.padEnd(9)} ${f.title}`);
  }
}

// Run only as a script: importing the helpers (a test, a sibling tool) must
// not read the repository or print.
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2));
}
