import type { DocsOrderConfig } from "@/lib/docs";

// Custom ordering, hiding, and labelling for the /docs sidebar.
//
// - `sections` orders top-level folders. Missing ones append alpha after.
// - `folders[<slug-path>]` orders a folder's children (files + nested
//   folders mixed). Missing ones append alpha after.
// - `hide` removes entries from the sidebar entirely. Folders cascade —
//   hiding `misc` also makes everything under `misc/` unreachable.
// - `labels` names entries that have no file to carry frontmatter (a
//   folder with no README). A page's own `title:` frontmatter wins over
//   this map; the fallback is the titleized filename.
//
// Slug paths use lowercased filenames-without-`.md` and lowercased folder
// names, joined by `/`: `"releases"`, `"plans/nested"`,
// `"releases/release-v0.17-atomic-playboys"`. All keys are matched
// case-insensitively, and `_` / `-` are interchangeable — so
// `"release_v0.17_atomic_playboys"` and `"release-v0.17-atomic-playboys"`
// resolve to the same entry. Dashes are the canonical (URL) form.
export const DOCS_ORDER: DocsOrderConfig = {
  sections: [
    "start",
    // The "should I use this, and how is it different" material sits before the
    // tour: a reader deciding whether Net applies to them was previously meeting
    // the CLI reference first, because this section sat second-to-last.
    "worldview",
    "sdk",
    "guides",
    "tutorials",
    "concepts",
    "agent-briefs",
    "payments",
    "reference",
    "releases",
  ],
  folders: {
    sdk: ["rust", "typescript", "browser", "python", "go", "c"],
    "sdk/rust": [
      "quickstart",
      "announce",
      "discover",
      "invoke",
      "watch",
      "artifacts",
      "errors",
    ],
    "sdk/typescript": [
      "quickstart",
      "announce",
      "discover",
      "invoke",
      "watch",
      "artifacts",
      "errors",
    ],
    // The browser surface is not the announce/discover/invoke spine: it is a
    // different runtime with its own entry points, so it is organised by what
    // a page does with it rather than by the capability path.
    "sdk/browser": ["quickstart", "session", "store", "netcode", "world", "three", "errors"],
    "sdk/python": [
      "quickstart",
      "announce",
      "discover",
      "invoke",
      "watch",
      "artifacts",
      "errors",
    ],
    "sdk/go": [
      "quickstart",
      "announce",
      "discover",
      "invoke",
      "watch",
      "artifacts",
      "errors",
    ],
    // C doesn't follow the announce/discover/invoke spine — it's ten headers
    // across five libraries, so it's organised by boundary concern instead.
    "sdk/c": [
      "quickstart",
      "headers-and-linking",
      "memory-and-threading",
      "errors",
    ],
    "agent-briefs": [
      "wrap-and-use-an-mcp-server",
      "build-a-recoverable-capability",
      "generate-typed-tool-bindings",
    ],
    worldview: [
      "agentic-mesh",
      "right-and-wrong-use-cases",
      "how-net-compares",
    ],
    start: ["what-is-net", "join-a-mesh", "install", "quickstart", "claude-skills"],
    concepts: [
      "architecture",
      "webrtc-transport",
      "identity",
      "capabilities",
      "channels",
      "events-and-causality",
      "agent-identity",
      "organizations",
      "security-model",
      "tool-federation",
      "subnets",
      "storage-stack",
    ],
    guides: [
      // Core communication surfaces.
      "event-bus",
      "discover-and-invoke",
      "nrpc",
      "private-capabilities",
      "protected-streaming",
      "gpu-federation",
      "mesh-streams",
      // Integrations and agent handoff.
      "wrap-mcp-server",
      "expose-net-as-mcp",
      "agent-to-agent",
      // Delivery, recovery, and durable work.
      "submitted-is-not-completed",
      "recover-failed-workflow",
      "task-lifecycle",
      "durable-logs",
      // Materialized state and artifacts.
      "cortex-folds",
      "netdb-queries",
      "dataforts",
      // Placement, continuity, and production operations.
      "daemons-and-placement",
      "gang-scheduler",
      "continuity-and-migration",
      "nat-and-traversal",
      "production-deployment",
      "troubleshooting",
    ],
    reference: [
      // User and operator surfaces first.
      "cli",
      "deck",
      "eventbus-api",
      "capability-schema",
      "mcp-bridge",
      "filter-dsl",
      "error-codes",
      // Extension, persistence, and protocol internals.
      "adapter-trait",
      "replication-config",
      "redis-dedup",
      "subprotocol-ids",
      "wire-format",
      "versioning",
      "glossary",
    ],
    payments: [
      "what-net-payments-is",
      "x402-and-net",
      "the-lifecycle",
      "paid-agent-work",
      "verification-tiers",
      "spend-policy-and-approvals",
      "non-custodial-signing",
      "networks",
      "failure-schematic",
      "billing",
    ],
    tutorials: [
      "fleet-telemetry",
      "distributed-daemon",
      "event-sourced-service",
    ],
    // Releases — newest first.
    releases: [
      "RELEASE_v0.52_THE_CHAIN",
      "RELEASE_v0.51_DOOM_DANCE",
      "RELEASE_v0.50_FREE_BIRD",
      "RELEASE_v0.49_INTO_THE_FIRE",
      "RELEASE_v0.48_COMIN_UNDER_FIRE",
      "RELEASE_v0.47_START_ME_UP",
      "RELEASE_v0.46_HERE_I_GO_AGAIN",
      "RELEASE_v0.45.1_BREAKING_THE_LAW",
      "RELEASE_v0.45_BREAKING_THE_LAW",
      "RELEASE_v0.44.1_ACE_OF_SPADES",
      "RELEASE_v0.44_ACE_OF_SPADES",
      "RELEASE_v0.43_IRON_MAN",
      "RELEASE_v0.42_BACK_IN_BLACK",
      "RELEASE_v0.41.1_THUNDERSTRUCK",
      "RELEASE_v0.41_THUNDERSTRUCK",
      "RELEASE_v0.40_HIGHWAY_STAR",
      "RELEASE_v0.39_KICKSTART_MY_HEART",
      "RELEASE_v0.38.2_TWO_TRIBES",
      "RELEASE_v0.38.1_TWO_TRIBES",
      "RELEASE_v0.38_TWO_TRIBES",
      "RELEASE_v0.37.1_TURBO_LOVER",
      "RELEASE_v0.37_TURBO_LOVER",
      "RELEASE_v0.36_PARANOID",
      "RELEASE_v0.35_DOUBLEBACK",
      "RELEASE_v0.34_HOTEL_CALIFORNIA",
      "RELEASE_v0.33_CIRCUS_MAXIMUS",
      "RELEASE_v0.32_SUMMER_MADNESS",
      "RELEASE_v0.31_HOLD_THE_LINE",
      "RELEASE_v0.30_FINAL_COUNTDOWN",
      "RELEASE_v0.29.1_SUMMER_OF_69",
      "RELEASE_v0.29_SUMMER_OF_69",
      "RELEASE_v0.28_ROUND_AND_ROUND",
      "RELEASE_v0.27.7_PURPLE_RAIN",
      "RELEASE_v0.27.6_PURPLE_RAIN",
      "RELEASE_v0.27.5_PURPLE_RAIN",
      "RELEASE_v0.27.4_PURPLE_RAIN",
      "RELEASE_v0.27.3_PURPLE_RAIN",
      "RELEASE_v0.27.2_PURPLE_RAIN",
      "RELEASE_v0.27.1_PURPLE_RAIN",
      "RELEASE_v0.27_PURPLE_RAIN",
      "RELEASE_v0.26_MONKEY_BUSINESS",
      "RELEASE_v0.25_SHOCK_TO_THE_SYSTEM",
      "RELEASE_v0.24_MONEY_FOR_NOTHING",
      "RELEASE_v0.23_GIMME_SHELTER",
      "RELEASE_v0.22_ALL_ALONG_THE_WATCHTOWER",
      "RELEASE_v0.21_RADAR_LOVE",
      "release-v0.20.2",
      "release-v0.20-smoke-on-the-water",
      "release-v0.19-push-it-to-the-limit",
      "release-v0.18-welcome-to-the-jungle",
      "release-v0.17-atomic-playboys",
      "release-v0.16-eye-of-the-tiger",
      "release-v0.15-rebel-yell",
      "release-v0.14-the-warriors",
      "release-v0.13-chippin-in",
      "release-v0.12-firestarter",
      "release-v0.11-black-diamond",
      "release-v0.10-hex",
      "release-v0.9-first-blood",
      "release-v0.8-killing-moon",
    ],
  },
  // Titles live in each page's frontmatter (`title:`), which `lib/docs.ts`
  // reads while walking the tree. This map used to carry one hand-written
  // label per page — 144 of them — duplicating what the page already knew
  // and silently going stale whenever someone added a doc and forgot the
  // second file. Only entries with no file of their own need one now:
  // folders that have no README to carry frontmatter.
  labels: {
    releases: "Changelog",
    sdk: "SDKs",
  },
  // Sections whose CHILDREN are not listed in the sidebar. The header row is the
  // entry and links to the section's own URL, where the full list lives — for
  // `releases` that is the generated folder index (`/docs/releases`), which
  // already lists every version newest-first with dates. Unlike `hide`, nothing
  // becomes unreachable: this only decides how much of a long list the nav shows
  // at rest, and a reader inside the section still gets the list back (see
  // `FolderBlock`).
  singleEntry: ["releases"],
  languages: {
    // D7 — two reference pages are Rust-native content sitting in a
    // language-neutral section. `adapter-trait` documents a Rust trait you cannot
    // implement from Go or TypeScript; `eventbus-api` documents the Rust types.
    // Their physical path and canonical URL do not move (inbound links, and three
    // reference pages were ported into the skill corpus) — only the navigation
    // owner changes, which is exactly the mechanism DOCS_STRATEGY_PLAN.md
    // prescribes for a reclassification.
    //
    // NOT gated, deliberately: `redis-dedup` carries per-language helpers for all
    // five bindings, and `replication-config` documents protocol-level knobs. Both
    // read as Rust-native by fence count and are not.
    "reference/adapter-trait": ["rust"],
    "reference/eventbus-api": ["rust"],
    // Each SDK spine is visible under its language pill. Rust is the default.
    "sdk/rust": ["rust"],
    "sdk/typescript": ["ts"],
    // The browser package is TypeScript over a WebAssembly leaf. It is a
    // separate runtime from `@net-mesh/sdk`, not a separate language, so it is
    // gated to the TypeScript pill rather than given one of its own.
    "sdk/browser": ["ts"],
    "sdk/python": ["python"],
    "sdk/go": ["go"],
    "sdk/c": ["c"],
  },
};
