use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use net_sdk::dataforts::BlobAdapter;
use net_sdk::deck::{DeckClient, MeshOsSnapshot};
use ratatui::{
    layout::{Constraint, Direction, Layout, Rect},
    DefaultTerminal, Frame,
};

use crate::{tabs, widgets};

/// Restoration target when the operator presses `[Esc]` on
/// LOGS after pivoting in via `[l]`. Captures both the
/// navigation context (focus page / tab) and the LOGS-tab
/// state the pivot clobbered (search / level filter / pause).
/// Esc must restore both halves; otherwise an operator who
/// paused at `Warn`, pivoted to inspect a daemon's logs, and
/// Esc'd back would find their pause gone and the level filter
/// stuck at Debug on the next visit.
#[derive(Clone, Debug)]
pub struct LogsBackTarget {
    /// Where the operator was — focus page or plain tab.
    pub context: LogsBackContext,
    /// `logs_search` value before `filter_logs_for_id`
    /// overwrote it with the entity hex. Restored verbatim.
    pub prior_search: String,
    /// `logs_min_level` value before the pivot lowered it to
    /// `Debug`. Restored verbatim.
    pub prior_min_level: net_sdk::deck::LogLevel,
    /// `logs_paused` value before the pivot cleared it.
    /// Restored via move so the frozen-snapshot allocation
    /// isn't duplicated.
    pub prior_paused: Option<Vec<net_sdk::deck::LogRecord>>,
}

/// The addresses that make an RTC anchor usable, as the NODES
/// table shows them (Stage 4b; the STUN endpoint is Stage 6).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AnchorAddresses {
    /// The announced public RTC socket — what a browser aims ICE
    /// at, and the diagnostic probe's target.
    pub rtc_addr: Option<String>,
    /// The **separately announced STUN endpoint**
    /// (`rtc_stun_addr`), when this anchor configured one. `None`
    /// on every anchor that did not, which is why [`Self::cell`]
    /// appends it only when it is there: an anchor without one has
    /// to read exactly as it did before the field existed, and a
    /// `—` next to a real RTC address would read as a broken
    /// announcement rather than an unused option.
    pub rtc_stun_addr: Option<String>,
    /// The announced bootstrap listener URL.
    pub rtc_bootstrap: Option<String>,
}

impl AnchorAddresses {
    /// One cell's worth: the RTC socket if there is one, else the
    /// bootstrap URL's host, else the bare anchor marker. An anchor
    /// with neither address announced is still an anchor — and
    /// showing it as one is how an operator notices it is
    /// unreachable.
    ///
    /// An anchor that announced a separate STUN endpoint gets it
    /// appended (`203.0.113.7:7101 stun 203.0.113.7:7102`); one
    /// that did not renders exactly the string it rendered before
    /// Stage 6.
    pub fn cell(&self) -> String {
        let base = if let Some(addr) = self.rtc_addr.as_deref() {
            addr.to_string()
        } else if let Some(url) = self.rtc_bootstrap.as_deref() {
            let host = url
                .trim_start_matches("https://")
                .trim_start_matches("http://")
                .split('/')
                .next()
                .unwrap_or(url);
            host.to_string()
        } else {
            "anchor (no address)".to_string()
        };
        // Two endpoints are two facts, and the second one is the
        // one a browser gathers against — labelled, because an
        // unlabelled second socket beside the first is unreadable.
        match self.rtc_stun_addr.as_deref() {
            Some(stun) => format!("{base} stun {stun}"),
            None => base,
        }
    }
}

/// The ANCHOR column's data for one frame: either the anchors the
/// Deck's node has ingested, or the statement that this build
/// cannot read them at all.
///
/// Two states, because they are two different facts and one map
/// cannot express both. A `webrtc` build that has heard no anchor
/// announce itself holds an empty map, and the column renders `—`
/// per row: there is no anchor here. A build without `webrtc` has
/// no `rtc_addr` / `rtc_bootstrap` fields to read at all, so "no
/// anchors" is a claim it is not entitled to make — it holds
/// `None`, and the column says so instead of borrowing the `—`
/// that means something else.
#[derive(Clone, Debug)]
pub struct AnchorRollup(
    /// What `DeckClient::rtc_anchors` returned, keyed by node id —
    /// or `None` on a build that cannot read it.
    ///
    /// Not an intra-doc link on purpose: that accessor is
    /// `#[cfg(feature = "webrtc")]` on the core crate, so it does
    /// not exist in the documentation configuration CI builds
    /// (`cargo doc -p net-deck --no-deps`, default features) and a
    /// link to it is a hard error there.
    Option<std::collections::BTreeMap<u64, AnchorAddresses>>,
);

impl AnchorRollup {
    /// The addresses `node_id` announced, if it announced the
    /// anchor role at all.
    pub fn get(&self, node_id: u64) -> Option<&AnchorAddresses> {
        self.0.as_ref().and_then(|rows| rows.get(&node_id))
    }

    /// `true` when this build cannot read the anchor fields, so a
    /// row's `—` must not be read as "not an anchor".
    pub fn not_this_build(&self) -> bool {
        self.0.is_none()
    }

    /// The width, in characters, of the widest cell this rollup
    /// will paint — what the ANCHOR column has to be able to hold.
    ///
    /// Zero for a build that cannot read the fields and for a mesh
    /// with no anchors: both paint strings narrower than the
    /// column's own floor, so the layout is the caller's constant
    /// either way. Goes through [`AnchorAddresses::cell`] rather
    /// than measuring the fields, so the width can never disagree
    /// with the text.
    pub fn widest_cell(&self) -> usize {
        self.0
            .as_ref()
            .and_then(|rows| rows.values().map(|a| a.cell().chars().count()).max())
            .unwrap_or(0)
    }
}

/// Read the anchor rollup off the deck client.
///
/// **R6: the rows come from the mesh node the client is attached
/// to.** `DeckClient::rtc_anchors` returns the mesh-less default
/// when no `MeshNode` was wired in, which is why this used to be
/// structurally empty; both Deck construction sites
/// (`crate::runtime::spawn_with_psk` and `crate::demo::spawn`) now
/// attach the live node they observe via `DeckClient::with_mesh`,
/// so what lands here is what that node has ingested from signed
/// announcements.
fn collect_rtc_anchors(
    #[cfg_attr(not(feature = "webrtc"), allow(unused_variables))] deck: &Arc<DeckClient>,
) -> AnchorRollup {
    #[cfg(feature = "webrtc")]
    let rows = Some(
        deck.rtc_anchors()
            .into_iter()
            .map(|row| {
                (
                    row.node_id,
                    AnchorAddresses {
                        rtc_addr: row.rtc_addr.map(|a| a.to_string()),
                        rtc_stun_addr: row.rtc_stun_addr,
                        rtc_bootstrap: row.rtc_bootstrap,
                    },
                )
            })
            .collect(),
    );
    // No `rtc_addr` / `rtc_bootstrap` in this build's announcement
    // type; there is nothing to read and nothing to claim.
    #[cfg(not(feature = "webrtc"))]
    let rows = None;
    AnchorRollup(rows)
}

/// One node's ICE attempt ledger, as the ICE column renders it —
/// plan §10's `ice_direct / ice_attempted` field telemetry.
///
/// **The denominator is attempts, not sessions**, and the column
/// prints it alongside the percentage for that reason.
///
/// A local value type, not the core's `IceStats`, for the same
/// reason [`AnchorAddresses`] is not the core's `RtcAnchorRow`: the
/// core type exists only in a `webrtc` build, and this column has to
/// render — saying "not in this build" — in a Deck that has no RTC
/// at all.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IceLedger {
    /// **The denominator.** Direct-path attempts: one per signalling
    /// dialog.
    pub attempted: u64,
    /// Attempts that ended with an installed direct RTC endpoint.
    pub direct: u64,
    /// Attempts that hit their deadline with ICE never connected —
    /// the pair stayed on the anchor. Not a failure.
    pub relayed: u64,
    /// Attempts that ended for a reason other than their deadline.
    pub failed: u64,
}

impl IceLedger {
    /// Attempts counted in the denominator with no outcome yet.
    /// Saturating: the counters are independent relaxed atomics, so
    /// a read can straddle a terminating attempt.
    pub fn pending(&self) -> u64 {
        self.attempted
            .saturating_sub(self.direct)
            .saturating_sub(self.relayed)
            .saturating_sub(self.failed)
    }

    /// `direct / attempted`, or `None` when nothing was attempted.
    /// **`None` is not zero** — see [`IceRollup::cell`].
    pub fn direct_ratio(&self) -> Option<f64> {
        if self.attempted == 0 {
            return None;
        }
        Some(self.direct as f64 / self.attempted as f64)
    }
}

/// The ICE column's data for one frame: plan §10's
/// `ice_direct / ice_attempted` field telemetry for **the Deck's own
/// node**, or the statement that this build cannot read it.
///
/// Three states, because they are three different facts and a bare
/// number can only express one:
///
/// * `None` — this build has no RTC at all, so "no attempts" is a
///   claim it is not entitled to make. The column says so, rather
///   than borrowing the `—` that means something else.
/// * `Some(None)` — an RTC-capable build whose node has no RTC
///   driver: there is no attempt ledger. Not the same as a ledger
///   reading zero.
/// * `Some(Some(ledger))` — the ledger. Whose ratio may still be
///   absent, because zero attempts has no ratio and `0/0` is not
///   `0 %`.
///
/// **It is this node's own ledger, not a per-peer fact.** An attempt
/// ledger is not announced and cannot be read across the mesh, so
/// the column populates the local row and shows `—` on every remote
/// one. To ask whether a given pair is direct, ask the pair.
#[derive(Clone, Debug)]
pub struct IceRollup(
    /// What `DeckClient::ice_stats` returned, or `None` on a build
    /// that cannot read it.
    ///
    /// Not an intra-doc link on purpose, for the same reason
    /// [`AnchorRollup`]'s field is not: that accessor is
    /// `#[cfg(feature = "webrtc")]` on the core crate and does not
    /// exist in the documentation configuration CI builds.
    Option<Option<IceLedger>>,
);

impl IceRollup {
    /// The ledger, when this build can read one and the node has
    /// one.
    pub fn ledger(&self) -> Option<&IceLedger> {
        self.0.as_ref().and_then(|inner| inner.as_ref())
    }

    /// `true` when this build cannot read the ICE ledger at all, so
    /// a row's `—` must not be read as "no attempts".
    pub fn not_this_build(&self) -> bool {
        self.0.is_none()
    }

    /// The cell text for the local node's row.
    ///
    /// Every branch is a distinct statement, and none of them is a
    /// number that could be misread:
    ///
    /// * `not in this build` — nothing to read.
    /// * `no rtc driver` — this node keeps no attempt ledger.
    /// * `no attempts` — the ledger exists and is empty. **Not
    ///   `0 %`**: a node that has never attempted a direct path has
    ///   no direct-path ratio, and `0 %` would report total failure
    ///   where nothing has happened.
    /// * `6/9 67%` — direct over ATTEMPTS, the denominator spelled
    ///   out next to the percentage so the ratio cannot be read as
    ///   a session success rate.
    /// * a trailing `+1 pending` when attempts are still in flight,
    ///   because that is exactly when the four outcomes do not yet
    ///   sum to the denominator.
    pub fn cell(&self) -> String {
        let Some(inner) = self.0.as_ref() else {
            return "not in this build".to_string();
        };
        let Some(stats) = inner.as_ref() else {
            return "no rtc driver".to_string();
        };
        let Some(ratio) = stats.direct_ratio() else {
            return "no attempts".to_string();
        };
        let pending = stats.pending();
        let head = format!(
            "{}/{} {}%",
            stats.direct,
            stats.attempted,
            (ratio * 100.0).round() as u64
        );
        if pending == 0 {
            head
        } else {
            format!("{head} +{pending} pending")
        }
    }
}

/// Read the ICE ledger off the deck client.
///
/// Same wiring as [`collect_rtc_anchors`]: `DeckClient::ice_stats`
/// reads the `MeshNode` attached with `DeckClient::with_mesh`, and
/// returns `None` when there is no node or no RTC driver behind it.
fn collect_ice_stats(
    #[cfg_attr(not(feature = "webrtc"), allow(unused_variables))] deck: &Arc<DeckClient>,
) -> IceRollup {
    #[cfg(feature = "webrtc")]
    let ledger = Some(deck.ice_stats().map(|s| IceLedger {
        attempted: s.attempted,
        direct: s.direct,
        relayed: s.relayed,
        failed: s.failed,
    }));
    // No RTC in this build: there is no attempt ledger to read and
    // nothing to claim about one.
    #[cfg(not(feature = "webrtc"))]
    let ledger = None;
    IceRollup(ledger)
}

/// Navigation half of [`LogsBackTarget`] — the three
/// contexts `filter_logs_for_id` is reachable from.
#[derive(Clone, Debug)]
pub enum LogsBackContext {
    /// Operator was on the DAEMON focus page (`daemon_focus`
    /// was set). Esc restores the focus entry verbatim.
    DaemonFocus(crate::tabs::daemon_page::DaemonFocusEntry),
    /// Operator was on the NODE focus page.
    NodeFocus(crate::tabs::node_page::NodeFocusEntry),
    /// Operator was on a regular tab — Esc returns there
    /// without restoring any focus.
    Tab(Tab),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tab {
    NetMap,
    Nodes,
    Daemons,
    Groups,
    Dataforts,
    Nrpc,
    Blobs,
    Logs,
    Audit,
    Replicas,
    Migrations,
    Failures,
    /// Hidden tab — reaches the hierarchical subnet view through
    /// `DeckClient::known_subnets` etc. Out of the visible
    /// rotation so the `1..0` strip stays at 10 slots; operators
    /// open via the `H` ("Hierarchy") key.
    Subnets,
    /// Hidden tab — reaches `SubnetGateway` stats and the export
    /// table. Open via `V` ("Visibility gate"). `G` is reserved
    /// for vim-style cursor-to-bottom; `S` clashes with Groups
    /// navigation.
    Gateways,
    /// Hidden tab — reaches the in-process `AggregatorDaemon`'s
    /// latest summaries via the `DeckClient::aggregator_*`
    /// accessors. Open via `B` ("Bridge" — aggregators bridge
    /// subnet tiers).
    Aggregators,
}

impl Tab {
    /// Tab order rendered by the tab strip. The first 10 slots
    /// (`NetMap`..`Logs`) carry numeric shortcuts `1`..`9` plus
    /// `0` — LOGS is pinned to `0` so the alphabetic shortcuts
    /// stay free. The trailing four (`Subnets`, `Gateways`,
    /// `Aggregators`, `Audit`) render to the right of LOGS in
    /// the strip without numeric prefixes; they're reachable
    /// via letter shortcuts (`H`/`V`/`B`/`U`) and via
    /// `Tab`/`Shift+Tab` cycling. FAILURES stays hidden — its
    /// variant + state + render module are still in the
    /// codebase for one-line re-enablement here.
    pub fn all() -> &'static [Tab] {
        &[
            // Primary — numeric shortcuts 1..9 + 0.
            Tab::NetMap,
            Tab::Nodes,
            Tab::Daemons,
            Tab::Groups,
            Tab::Dataforts,
            Tab::Nrpc,
            Tab::Blobs,
            Tab::Migrations,
            Tab::Replicas,
            Tab::Logs,
            // Extended — letter shortcuts, no numeric prefix.
            Tab::Subnets,
            Tab::Gateways,
            Tab::Aggregators,
            Tab::Audit,
        ]
    }

    /// Number of entries in [`Tab::all`] that carry numeric
    /// keystroke prefixes (`[1]`..`[9]` + `[0]`). Tabs at or
    /// beyond this index render label-only.
    pub const PRIMARY_COUNT: usize = 10;

    pub fn label(self) -> &'static str {
        match self {
            Tab::NetMap => "NET.MAP",
            Tab::Nodes => "NODES",
            Tab::Daemons => "DAEMONS",
            Tab::Groups => "GROUPS",
            Tab::Dataforts => "DATAFORTS",
            Tab::Nrpc => "NRPC",
            Tab::Logs => "LOGS",
            Tab::Audit => "AUDIT",
            Tab::Replicas => "CHAINS",
            Tab::Migrations => "MIGRATIONS",
            Tab::Failures => "FAILURES",
            Tab::Blobs => "BLOBS",
            Tab::Subnets => "SUBNETS",
            Tab::Gateways => "GATEWAYS",
            Tab::Aggregators => "AGGREGATORS",
        }
    }

    /// Letter-shortcut chip for tabs past the digit-shortcut
    /// range (`Tab::PRIMARY_COUNT..`). The tab strip's `[N]`
    /// prefix uses digits 1..9 + 0 for the first 10 tabs;
    /// later tabs get a single uppercase letter chosen to
    /// avoid keymap collisions documented at the keystroke
    /// site:
    ///   - `H` (subnets / Hierarchy) — `S` collides with
    ///     Groups, `G` with vim-style bottom.
    ///   - `V` (gateways / Visibility gate) — `G` taken.
    ///   - `B` (aggregators).
    ///   - `U` (aUdit) — `A` taken by ICE flush-avoid-lists
    ///     on a node focus page.
    ///
    /// Returning `None` for primary tabs (which use digit
    /// shortcuts) plus any future tab without an assigned
    /// letter — the tab strip renderer falls back to a
    /// label-only entry in that case.
    pub fn letter_shortcut(self) -> Option<char> {
        match self {
            Tab::Subnets => Some('H'),
            Tab::Gateways => Some('V'),
            Tab::Aggregators => Some('B'),
            Tab::Audit => Some('U'),
            _ => None,
        }
    }

    pub fn next(self) -> Tab {
        let all = Self::all();
        // `Tab` has variants beyond `Tab::all()` (e.g. focused-
        // page-only variants); fall back to the head of the
        // cycle instead of panicking when the current tab isn't
        // in the wheel.
        match all.iter().position(|t| *t == self) {
            Some(i) => all[(i + 1) % all.len()],
            None => all[0],
        }
    }

    pub fn prev(self) -> Tab {
        let all = Self::all();
        match all.iter().position(|t| *t == self) {
            Some(i) => all[(i + all.len() - 1) % all.len()],
            None => all[0],
        }
    }
}

pub struct App {
    pub current: Tab,
    pub should_quit: bool,
    pub started: Instant,
    pub tick: u64,
    /// The deck client. Always present — the binary spawns
    /// an in-process runtime at startup. Tabs read snapshot
    /// data through it.
    pub deck: Arc<DeckClient>,
    /// Latest snapshot refreshed on each tick. Wrapped in
    /// `Arc` so cloning into per-tab scope is one
    /// atomic-refcount op. Tabs check whether the snapshot's
    /// collections are empty to decide between live and
    /// fixture rendering paths.
    pub snapshot: Arc<MeshOsSnapshot>,
    /// Stage 4b: the RTC anchors this node has ingested, keyed by
    /// node id, refreshed with the snapshot. `rtc_addr` /
    /// `rtc_bootstrap` do not ride `PeerSnapshot`, so the NODES
    /// table reads them from here.
    /// [`AnchorRollup::not_this_build`] on a build without `webrtc`,
    /// which is also a build that cannot use them.
    pub rtc_anchors: AnchorRollup,
    /// Stage 6: this node's own ICE attempt ledger, refreshed with
    /// the snapshot — plan §10's `ice_direct / ice_attempted` field
    /// telemetry, which does not ride `PeerSnapshot` either and is
    /// not a per-peer fact at all, so the NODES table's ICE column
    /// paints it on the local row only.
    pub ice: IceRollup,
    /// Memoized SUBNETS-tab derivation against the current
    /// snapshot. `subnet_rollups_with_local` and
    /// `aggregator_source_subnets` get called every frame on
    /// the SUBNETS tab (8 fps); walking the snapshot peers +
    /// allocating fresh `HashSet`/`Vec` per frame is wasted
    /// work. Cleared by `refresh_snapshot` whenever the
    /// snapshot Arc swaps — until then, repeated render-path
    /// calls reuse the cached derivation.
    subnet_view_cache: std::cell::RefCell<SubnetViewCache>,
    /// Phase-4 streaming tail for LOGS. Fed by a background
    /// `subscribe_logs` task; the LOGS render path reads from
    /// this buffer instead of `snapshot.log_ring`, so the
    /// operator's session can outlive the substrate ring cap.
    pub logs_tail: crate::streams::LogsTail,
    /// Phase-4 streaming tail for AUDIT. Same shape as
    /// `logs_tail`; replaces the `snapshot.admin_audit`
    /// dependency on the AUDIT render path.
    pub audit_tail: crate::streams::AuditTail,
    /// Phase-4 streaming tail for FAILURES. Backs the FAILURES
    /// tab — executor rejections, drain failures, constraint
    /// drops.
    pub failures_tail: crate::streams::FailuresTail,
    /// Registered blob adapters. DATAFORTS lists them at the
    /// top of the tab; the cursored adapter drives the detail
    /// body. Empty when no adapter is wired (the tab shows
    /// its "no adapter wired" empty state).
    pub blob_adapters: Vec<Arc<net_sdk::dataforts::MeshBlobAdapter>>,
    /// Cursor on the DATAFORTS adapter list.
    pub dataforts_cursor: usize,
    /// NRPC tab tail — observed nRPC calls. Populated by the
    /// `samples-logs` seeder today; a real nRPC observer will
    /// wire in later without changing the consumer.
    pub nrpc_tail: crate::streams::NrpcTail,
    /// BLOBS inventory tail — periodically refreshed from
    /// `MeshBlobAdapter::list(...)`. Empty when no adapter is
    /// wired; the BLOBS tab shows its empty state in that
    /// case.
    pub blobs_tail: crate::streams::BlobsTail,
    /// Cursor on the BLOBS tab — index into the visible
    /// (filtered) projection of `blobs_tail.snapshot()`.
    /// Persists across tab switches so the operator's
    /// selection survives a quick pivot away (same for every
    /// `*_cursor` field below).
    pub blobs_cursor: usize,
    /// Cursor on the GATEWAYS tab — resolved export-rule rows.
    pub gateways_cursor: usize,
    /// Cursor on the SUBNETS tab — `subnets_with_members` rows.
    pub subnets_cursor: usize,
    /// Cursor on the AGGREGATORS tab — buffered
    /// `SummaryAnnouncement`s (newest-first).
    pub aggregators_cursor: usize,
    /// BLOBS substring search. Matches hash prefix; empty =
    /// no filter.
    pub blobs_search: String,
    /// When `true`, keystrokes go into `blobs_search`.
    pub blobs_search_editing: bool,
    /// Cluster bookmark store — loaded from
    /// `$XDG_CONFIG_HOME/deck/bookmarks.toml` at startup.
    /// Surfaced through the cluster picker modal (`:` to open).
    pub bookmarks: crate::bookmarks::BookmarkStore,
    /// Active cluster identity. `"local"` for the in-process
    /// runtime the binary spawned at startup; future remote
    /// connections will set this to the bookmark name. Today
    /// switching to a non-`"local"` value is gated by the
    /// substrate RPC slice — the picker surfaces a toast
    /// rather than misleadingly succeeding.
    pub active_cluster: String,
    /// The substrate runtime's local node id, plumbed from the
    /// harness at startup. Used everywhere the UI synthesizes
    /// or attributes per-node state to "this node"
    /// (placement-based pivots, admin commits, local-datafort
    /// node card) so the deck never hardcodes a literal that
    /// can drift from the actual `MeshOsConfig::this_node`.
    pub this_node: net_sdk::meshos::NodeId,
    /// Cursor on the GROUPS tab's lineage tree. Indices into
    /// the live group list — `j`/`k` move the cursor; the
    /// detail pane on the right reflects whichever member is
    /// pointed to.
    pub groups_cursor: DaemonCursor,
    /// Cursor on the DAEMONS tab — flat index into the daemon
    /// list in lineage-group order (same order the table
    /// renders). `Enter` opens the NODE page for the cursored
    /// daemon's placement.
    pub daemons_cursor: usize,
    /// Cursor on the NET.MAP tab — index into the same
    /// peers-sorted-by-id order the LIST tab uses, so the
    /// cursor stays semantically aligned across the two
    /// node-centric tabs. `Enter` opens the node detail
    /// modal.
    pub netmap_cursor: usize,
    /// Cursor on the LIST tab's nodes table — index into the
    /// peers map's sorted key order. `j`/`k` moves it; the
    /// row gets a `▶` marker + brighter id styling. Action
    /// bindings (`c` cordon, `C` uncordon, future drain)
    /// target the cursored node.
    pub nodes_cursor: usize,
    /// Cursor on the CHAINS tab — index into the replicas
    /// map's sorted-by-chain order.
    pub replica_cursor: usize,
    /// Cursor on the MIGRATIONS tab — index into
    /// `snapshot.in_flight_migrations`.
    pub migration_cursor: usize,
    /// Cursor on the FAILURES tab — index into the failures
    /// tail. 0 = newest record (since the projection reverses
    /// the buffer for display).
    pub failures_cursor: usize,
    /// AUDIT tab filter: show only ICE force-* records when true.
    pub audit_force_only: bool,
    /// AUDIT tab filter: cap the visible rows. `None` shows
    /// the full ring; values cycle via `[n]` on the AUDIT tab.
    pub audit_limit: Option<usize>,
    /// LOGS tab filter: minimum log level to project. Cycled
    /// via `[f]` on the LOGS tab through Info → Warn → Error
    /// → Debug → Info.
    pub logs_min_level: net_sdk::deck::LogLevel,
    /// LOGS tab pause: when `Some`, the log grid renders this
    /// frozen Vec instead of the streaming tail. Toggled via
    /// `[p]` on the LOGS tab. Other tabs keep using the live
    /// snapshot — only the log tail is paused.
    pub logs_paused: Option<Vec<net_sdk::deck::LogRecord>>,
    /// NRPC tab pause: same shape as `logs_paused`. Toggled
    /// via `[p]` on the NRPC tab. Calls keep flowing into
    /// `nrpc_tail` underneath; the render path just substitutes
    /// the frozen snapshot when this is `Some`.
    pub nrpc_paused: Option<Vec<crate::streams::NrpcCall>>,
    /// LOGS tab substring filter applied to record messages.
    /// Empty = no filter. Edited via `[/]`; survives switching
    /// off the LOGS tab until explicitly cleared.
    pub logs_search: String,
    /// When `true`, keystrokes go into `logs_search` instead of
    /// the normal binding table. Toggled via `[/]` (enter) and
    /// `Enter`/`Esc` (exit; Esc also clears the buffer).
    pub logs_search_editing: bool,
    /// AUDIT tab substring search. Matches against command name,
    /// operator IDs, and the rendered target text. Edited via
    /// `[/]` on the AUDIT tab.
    pub audit_search: String,
    /// When `true`, keystrokes go into `audit_search` instead of
    /// the normal binding table.
    pub audit_search_editing: bool,
    /// FAILURES tab substring search. Matches against the source
    /// token and the reason string.
    pub failures_search: String,
    /// When `true`, keystrokes go into `failures_search` instead
    /// of the normal binding table.
    pub failures_search_editing: bool,
    /// Active modal overlay (confirmation prompt, future
    /// signature collector, future help screen). When `Some`,
    /// the modal absorbs key input until dismissed.
    pub modal: Option<Modal>,
    /// Focused node — when `Some`, the body of the active
    /// tab is replaced with a full-page node detail view of
    /// the peer with this id. Set by `[Enter]` on NODES,
    /// NET.MAP, DATAFORTS, or a Daemon-page placement row;
    /// cleared by `[Esc]`.
    pub node_focus: Option<crate::tabs::node_page::NodeFocusEntry>,
    /// SUBNET focus page state — `Some` after the operator
    /// pressed `Enter` on a cursored SUBNETS row. The focus
    /// page renders instead of the SUBNETS list until the
    /// operator hits `Esc`.
    pub subnet_focus: Option<crate::tabs::subnet_page::SubnetFocusEntry>,
    /// Focused daemon — same shape as `node_focus` but for the
    /// Daemon page. Mutually exclusive with `node_focus`; each
    /// `focus_*` helper clears the other before setting.
    pub daemon_focus: Option<crate::tabs::daemon_page::DaemonFocusEntry>,
    /// What to restore when the operator presses `[Esc]` on the
    /// LOGS tab after pivoting in via `[l]`. Captures the
    /// focus / tab state at pivot time so Esc returns the
    /// operator exactly where they came from instead of leaving
    /// them stranded on LOGS with a stale filter.
    pub logs_back: Option<LogsBackTarget>,
    /// Ephemeral "toast" message shown in the footer for
    /// ~3 seconds after an action. Used for confirming
    /// side-effects the operator can't see directly — e.g.
    /// `[w]` exports report `"wrote N records to <path>"` so
    /// the operator knows the file landed without leaving
    /// the TUI.
    pub toast: Option<(String, Instant)>,
    /// Sender side of the spawn-back toast channel. Cloned into
    /// every detached admin dispatch task so failed simulate /
    /// commit calls surface as a footer toast instead of being
    /// silently dropped.
    pub toast_tx: std::sync::mpsc::Sender<String>,
    /// Receiver side; drained by the tick loop into `toast`.
    pub toast_rx: std::sync::mpsc::Receiver<String>,
    /// In-flight admin / ICE dispatch tasks the operator
    /// confirmed during this session. Each `dispatch_confirm`
    /// pushes its `JoinHandle` here so the binary can await
    /// any still-running ones on shutdown (with a timeout)
    /// instead of cancelling them mid-RPC.
    pub pending_admin: std::sync::Arc<parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

#[derive(Clone, Debug)]
pub enum Modal {
    Confirm(crate::widgets::confirm::ConfirmAction),
    /// Help overlay — full binding reference. Dismissed with
    /// `?` (toggle), `Esc`, or `q`.
    Help,
    /// Node picker — `j/k` to cursor through peers, `Enter`
    /// transitions to a `Confirm` modal with the cursored
    /// peer baked into the action.
    PickNode {
        purpose: crate::widgets::pick_node::PickNodePurpose,
        cursor: usize,
    },
    /// Duration-input prompt — operator types a value with
    /// `s`/`m`/`h` units. `Enter` parses and transitions to a
    /// `Confirm` modal; parse failures stash an `error` on the
    /// modal and the operator can keep editing.
    ParamInput {
        purpose: crate::widgets::param_input::ParamInputPurpose,
        buffer: String,
        error: Option<String>,
    },
    /// Cluster picker — lists `"local"` + the bookmark store's
    /// entries. `j`/`k` to cursor, `Enter` to select. Selecting
    /// `"local"` is a no-op (already active); selecting a
    /// bookmark today toasts a deferred-feature notice because
    /// the substrate RPC slice isn't landed yet.
    ClusterPicker {
        cursor: usize,
        /// Sorted snapshot taken at modal-open time. Cached so
        /// the cursor handler + render path don't re-sort the
        /// bookmark store on every `j`/`k` keystroke. Bookmarks
        /// can't be mutated while the picker is open, so a
        /// snapshot-at-open is durably correct.
        sorted: Vec<crate::bookmarks::Bookmark>,
    },
    /// Blob detail — opened with `[Enter]` on the BLOBS tab.
    /// Snapshots the cursored entry into the modal so a
    /// subsequent inventory refresh under the cursor doesn't
    /// shift the body. Dismissed with the usual `Esc` / `q`.
    BlobDetail {
        entry: net_sdk::dataforts::BlobInventoryEntry,
        /// Node hosting this blob. Threaded in so the modal can
        /// label the holder and `[Enter]` can jump straight to
        /// the NODE page for it. Always the local datafort
        /// (`App::this_node`) today — BLOBS sources from local
        /// adapters; cross-node attribution lands with the
        /// remote inventory probe.
        host_id: u64,
        host_label: Option<String>,
    },
    /// Export confirmation — pops after `[e]` lands a file
    /// on disk so the operator sees the resolved path before
    /// returning to the tab. Carries the outcome (success
    /// with path + count, or failure with error string).
    ExportDone {
        outcome: crate::widgets::export_done::ExportOutcome,
    },
}

/// Internal helper enum used by `propose_node_action` to
/// pick which `ConfirmAction` variant to build. Keeps the key
/// handler short.
enum NodeActionKind {
    Cordon,
    Uncordon,
    /// Drain with a fixed 5-minute window. Future UX: a
    /// `[D]` "drain with custom window" prompt that takes a
    /// numeric input.
    Drain,
    /// Indefinite maintenance window — no auto-exit. The
    /// modal passes `drain_for = None`, deferring to the
    /// cluster's configured default deadline.
    EnterMaintenance,
    ExitMaintenance,
    ClearAvoidList,
    InvalidatePlacement,
}

/// Map a lowercase action keypress to its NodeActionKind. Used
/// by both the NODES tab dispatcher and the NODE-page focus
/// handler so the bindings stay aligned between the list and
/// the dedicated page.
fn node_action_for(code: KeyCode) -> Option<NodeActionKind> {
    match code {
        KeyCode::Char('c') => Some(NodeActionKind::Cordon),
        KeyCode::Char('C') => Some(NodeActionKind::Uncordon),
        KeyCode::Char('d') => Some(NodeActionKind::Drain),
        KeyCode::Char('m') => Some(NodeActionKind::EnterMaintenance),
        KeyCode::Char('M') => Some(NodeActionKind::ExitMaintenance),
        KeyCode::Char('a') => Some(NodeActionKind::ClearAvoidList),
        KeyCode::Char('i') => Some(NodeActionKind::InvalidatePlacement),
        _ => None,
    }
}

/// The proposal an ICE confirmation approved, rebuilt from its parts for
/// the commit (DECK-02). It used to be rebuilt from the action and
/// simulated again: a new `issued_at_ms`, possibly a new blast radius,
/// neither of them what the operator saw.
fn approved_proposal(
    deck: &DeckClient,
    approved: crate::widgets::confirm::ApprovedIce,
) -> Result<net_sdk::deck::SimulatedIceProposal<'_>, net_sdk::deck::IceError> {
    net_sdk::deck::SimulatedIceProposal::from_simulated_parts(
        deck,
        approved.action,
        approved.issued_at_ms,
        approved.blast,
        &approved.provenance,
    )
}

/// How long a confirmation may sit open before its proposal is too old to
/// commit: the substrate's signing freshness window, less a margin for the
/// commit's own latency and clock skew.
const ICE_APPROVAL_MAX_AGE_MS: u64 =
    net_sdk::deck::DEFAULT_SIGNING_FRESHNESS_WINDOW.as_millis() as u64 - 10_000;

/// Whether a proposal simulated at `issued_at_ms` is too old to commit at
/// `now_ms`. The commit signs the stamp the operator saw (DECK-02), so a
/// confirmation left open past the freshness window would only be refused
/// by the substrate as `envelope_expired`.
fn approval_is_stale(issued_at_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(issued_at_ms) >= ICE_APPROVAL_MAX_AGE_MS
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// ICE commit pipeline shared by every ICE variant: rebuild the approved
/// proposal (its `issued_at_ms` and blast radius, as shown), sign it with
/// the deck's operator identity, commit the signed bundle. Errors surface
/// in the audit ring as `Rejected` entries; on success the audit row reads
/// `Accepted`. Failures at the commit boundary also flow into `toast_tx`
/// so the operator sees the rejection in the footer immediately instead of
/// waiting for the audit ring to update. A confirmation older than the
/// signing freshness window is not sent: the operator proposes it again,
/// which simulates afresh.
async fn dispatch_ice(
    deck: &Arc<DeckClient>,
    approved: crate::widgets::confirm::ApprovedIce,
    toast_tx: std::sync::mpsc::Sender<String>,
) {
    let kind = approved.action.kind();
    if approval_is_stale(approved.issued_at_ms, now_unix_ms()) {
        let _ = toast_tx.send(format!(
            "ICE {kind} not sent: the preview is older than the signing window; \
             propose it again to re-simulate"
        ));
        return;
    }
    let simulated = match approved_proposal(deck, approved) {
        Ok(s) => s,
        Err(err) => {
            let _ = toast_tx.send(format!("ICE {kind} rejected: {err}"));
            return;
        }
    };
    let sig = deck.identity().sign_proposal(
        simulated.action(),
        simulated.issued_at_ms(),
        &simulated.blast_hash(),
    );
    if let Err(err) = simulated.commit(&[sig]).await {
        let _ = toast_tx.send(format!("ICE {kind} rejected: commit failed — {err}"));
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DaemonCursor {
    pub group: usize,
    pub member: usize,
}

/// Synthetic per-node greedy config used while the substrate has
/// no remote-greedy probe. Values are deterministically derived
/// from the node id so the deck shows varied (but stable) configs
/// across peers in samples mode. Locked defaults match
/// `GreedyConfig::default()` from the dataforts module.
fn synthetic_greedy_view(node_id: u64, label: Option<&'static str>) -> tabs::dataforts::GreedyView {
    // Cheap hash off the id so each peer gets a stable but
    // distinct config slot.
    let h = (node_id ^ (node_id >> 17)) as usize;
    let proximity_max_rtt_ms: u64 = match h % 4 {
        0 => 100,
        1 => 200, // matches GreedyConfig default
        2 => 350,
        _ => 500,
    };
    let total_cap_bytes: u64 = match h % 3 {
        0 => 4 * (1u64 << 30),  // 4 GiB
        1 => 10 * (1u64 << 30), // GreedyConfig default (10 GiB)
        _ => 32 * (1u64 << 30), // 32 GiB
    };
    let per_channel_cap_bytes: u64 = 100 * (1u64 << 20); // 100 MiB default
    let bandwidth_budget_fraction: f32 = match h % 4 {
        0 => 0.15,
        1 => 0.25, // default
        2 => 0.40,
        _ => 0.60,
    };
    let nic_peak_bytes_per_s: u64 = 125_000_000; // 1 Gbps default
                                                 // Scopes derive from the label (region suffix) when present
                                                 // so the demo reads "scopes: region:ap-south1" etc.
    let scopes: Vec<String> = match label {
        Some(l) if l.starts_with("eu-") || l.starts_with("us-") || l.starts_with("ap-") => {
            vec![format!("region:{l}")]
        }
        Some("gpu-rig") => vec!["intent:compute".to_string(), "region:any".to_string()],
        Some("edge") | Some("lab-bench") => vec!["intent:sensor".to_string()],
        _ => Vec::new(),
    };
    let (colocation, intent_match) = if h.is_multiple_of(2) {
        ("SoftPreference", "AnyOfLocalCapabilities")
    } else {
        ("Strict", "Strict")
    };
    tabs::dataforts::GreedyView {
        proximity_max_rtt_ms,
        per_channel_cap_bytes,
        total_cap_bytes,
        bandwidth_budget_fraction,
        nic_peak_bytes_per_s,
        scopes,
        colocation,
        intent_match,
        observer_inflight_cap: 1024,
    }
}

/// Memoized SUBNETS-tab derivations against the most-recent
/// snapshot. Single-threaded UI code, so `RefCell` interior
/// mutation is fine. Both fields are `None` after a snapshot
/// swap; populated on first access; reused per frame.
#[derive(Default)]
struct SubnetViewCache {
    rollups: Option<(
        Option<net_sdk::subnets::SubnetId>,
        Vec<net_sdk::deck::SubnetRollup>,
    )>,
    agg_subnets: Option<std::collections::HashSet<net_sdk::subnets::SubnetId>>,
}

impl SubnetViewCache {
    fn invalidate(&mut self) {
        self.rollups = None;
        self.agg_subnets = None;
    }
}

impl App {
    pub fn new(
        deck: Arc<DeckClient>,
        tails: crate::streams::Tails,
        blob_adapters: Vec<Arc<net_sdk::dataforts::MeshBlobAdapter>>,
        bookmarks: crate::bookmarks::BookmarkStore,
        this_node: net_sdk::meshos::NodeId,
    ) -> Self {
        let snapshot = Arc::new(deck.status());
        let rtc_anchors = collect_rtc_anchors(&deck);
        let ice = collect_ice_stats(&deck);
        let (toast_tx, toast_rx) = std::sync::mpsc::channel();
        let crate::streams::Tails {
            logs: logs_tail,
            audit: audit_tail,
            failures: failures_tail,
            blobs: blobs_tail,
            nrpc: nrpc_tail,
        } = tails;
        Self {
            current: Tab::NetMap,
            logs_tail,
            audit_tail,
            failures_tail,
            blob_adapters,
            dataforts_cursor: 0,
            nrpc_tail,
            blobs_tail,
            blobs_cursor: 0,
            gateways_cursor: 0,
            subnets_cursor: 0,
            aggregators_cursor: 0,
            blobs_search: String::new(),
            blobs_search_editing: false,
            bookmarks,
            active_cluster: "local".to_string(),
            this_node,
            should_quit: false,
            started: Instant::now(),
            tick: 0,
            deck,
            snapshot,
            rtc_anchors,
            subnet_view_cache: std::cell::RefCell::new(SubnetViewCache::default()),
            ice,
            groups_cursor: DaemonCursor::default(),
            daemons_cursor: 0,
            netmap_cursor: 0,
            nodes_cursor: 0,
            replica_cursor: 0,
            migration_cursor: 0,
            failures_cursor: 0,
            audit_force_only: false,
            audit_limit: None,
            logs_min_level: net_sdk::deck::LogLevel::Info,
            logs_paused: None,
            nrpc_paused: None,
            logs_search: String::new(),
            logs_search_editing: false,
            audit_search: String::new(),
            audit_search_editing: false,
            failures_search: String::new(),
            failures_search_editing: false,
            modal: None,
            node_focus: None,
            daemon_focus: None,
            subnet_focus: None,
            logs_back: None,
            toast: None,
            toast_tx,
            toast_rx,
            pending_admin: std::sync::Arc::new(parking_lot::Mutex::new(Vec::new())),
        }
    }

    /// Clone the `pending_admin` handle so the binary can
    /// await in-flight admin tasks on shutdown. Cheap (one
    /// Arc clone); the resulting handle observes the same
    /// Vec the App pushes into.
    pub fn pending_admin_handle(
        &self,
    ) -> std::sync::Arc<parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>> {
        std::sync::Arc::clone(&self.pending_admin)
    }

    pub fn run(mut self, mut terminal: DefaultTerminal) -> color_eyre::Result<()> {
        let tick_rate = Duration::from_millis(120);
        let mut last_tick = Instant::now();
        while !self.should_quit {
            terminal.draw(|f| self.draw(f))?;
            let timeout = tick_rate.saturating_sub(last_tick.elapsed());
            if event::poll(timeout)? {
                if let Event::Key(key) = event::read()? {
                    if key.kind == KeyEventKind::Press {
                        self.on_key(key.code, key.modifiers);
                    }
                }
            }
            if last_tick.elapsed() >= tick_rate {
                self.tick = self.tick.wrapping_add(1);
                self.refresh_snapshot();
                self.drain_toast_channel();
                self.expire_toast();
                last_tick = Instant::now();
            }
        }
        Ok(())
    }

    fn refresh_snapshot(&mut self) {
        self.snapshot = Arc::new(self.deck.status());
        self.rtc_anchors = collect_rtc_anchors(&self.deck);
        self.ice = collect_ice_stats(&self.deck);
        // Snapshot just swapped — every memoized derivation
        // against it is now stale.
        self.subnet_view_cache.borrow_mut().invalidate();
    }

    /// Drain any toasts queued by detached dispatch tasks; the
    /// most recent message wins (matches `set_toast`'s "latest
    /// action overwrites" rule).
    fn drain_toast_channel(&mut self) {
        let mut latest: Option<String> = None;
        while let Ok(msg) = self.toast_rx.try_recv() {
            latest = Some(msg);
        }
        if let Some(msg) = latest {
            self.set_toast(msg);
        }
    }

    /// 3-second decay on toast messages so a confirmation
    /// doesn't sit on screen forever; new actions overwrite
    /// stale toasts immediately via [`Self::set_toast`].
    fn expire_toast(&mut self) {
        if let Some((_, t)) = self.toast.as_ref() {
            if t.elapsed() >= Duration::from_secs(3) {
                self.toast = None;
            }
        }
    }

    /// Set the footer's ephemeral message. Replaces any prior
    /// toast — the latest action's confirmation always wins.
    pub fn set_toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), Instant::now()));
    }

    /// Resolve a node id to its human label using the chained
    /// lookup in `crate::nodes::label_for`: fixture first, then
    /// scoped caps, then first plain cap. Falls back to the
    /// fixture-only `label_of` when the peer isn't in the
    /// snapshot (e.g. the local node `App::this_node`).
    pub fn node_label(&self, id: u64) -> Option<String> {
        let id_hex = format!("0x{id:x}");
        if let Some(peer) = self.snapshot.peers.get(&id) {
            crate::nodes::label_for(&id_hex, &peer.capability_set)
        } else {
            crate::nodes::label_of(&id_hex).map(|s| s.to_string())
        }
    }

    /// `0x{id:x}.{label}` if the chain returns a label, bare
    /// hex otherwise. Used by the confirm-modal proposals to
    /// stamp the action target in a way the operator recognises.
    pub fn node_display(&self, id: u64) -> String {
        let suffix = self
            .node_label(id)
            .map(|l| format!(".{l}"))
            .unwrap_or_default();
        format!("0x{id:x}{suffix}")
    }

    /// Focus the node at `peer_index` in the snapshot's
    /// peers-by-id order. Peers iterate the BTreeMap order, so
    /// this matches both LIST and NET.MAP cursor semantics —
    /// the index is whichever cursor the caller passes.
    /// Snapshots the `PeerSnapshot` so the upper page body
    /// stays stable across a subsequent tick under the focused
    /// id.
    fn focus_node(&mut self, peer_index: usize) {
        // NET.MAP layout is `[local, ...peers]` — cursor 0
        // resolves to the local node. Route through the
        // existing `focus_host` so the local synthesis path
        // and remote-peer lookup share one entry point.
        if peer_index == 0 {
            let label = crate::nodes::label_for(
                &format!("0x{:x}", self.this_node),
                &self.local_peer_snapshot().capability_set,
            );
            self.focus_host(self.this_node, label);
            return;
        }
        let pair = self
            .snapshot
            .peers
            .iter()
            .nth(peer_index - 1)
            .map(|(id, p)| (*id, p.clone()));
        if let Some((id, peer)) = pair {
            let label = crate::nodes::label_for(&format!("0x{id:x}"), &peer.capability_set);
            self.daemon_focus = None;
            self.node_focus = Some(crate::tabs::node_page::NodeFocusEntry {
                id,
                label,
                peer,
                placement_cursor: 0,
            });
        }
    }

    /// Open the Daemon page focused on the cursored daemon in
    /// the GROUPS tab. Resolves the daemon via its grouped
    /// position in the GROUPS list (same indexing the tab
    /// renders).
    fn focus_groups_cursored_daemon(&mut self) {
        let groups = crate::lineage::group_daemons(&self.snapshot.daemons);
        let Some(group) = groups.get(self.groups_cursor.group) else {
            return;
        };
        let Some(member) = group.members.get(self.groups_cursor.member) else {
            return;
        };
        self.focus_daemon(member.id, member.daemon.clone());
    }

    /// Open the Daemon page on `id`, snapshotting the daemon at
    /// focus time so the facts pane stays stable across ticks.
    /// Clears `node_focus` so the page replaces, not stacks on,
    /// any previously-focused node view.
    fn focus_daemon(&mut self, id: u64, snapshot: net_sdk::deck::DaemonSnapshot) {
        self.node_focus = None;
        self.daemon_focus = Some(crate::tabs::daemon_page::DaemonFocusEntry {
            id,
            snapshot,
            cursor: 0,
        });
    }

    /// Resolve the cursored migration in the MIGRATIONS tab and
    /// open the Daemon page for the daemon being migrated. The
    /// daemon may not be in this node's `snapshot.daemons` (the
    /// substrate folds only locally-supervised daemons, and a
    /// migration's daemon lives on the source node until
    /// cutover); we synthesize a minimal placeholder snapshot in
    /// that case so the operator still gets a useful page —
    /// identity + the placement edge they can drill into via
    /// `[Enter]` on the placement row.
    fn focus_migration_cursored(&mut self) {
        let Some(m) = self
            .snapshot
            .in_flight_migrations
            .get(self.migration_cursor)
            .cloned()
        else {
            return;
        };
        let daemon = if let Some(d) = self.snapshot.daemons.get(&m.daemon_origin) {
            d.clone()
        } else {
            // Placeholder: the daemon is mid-migration and not on
            // this node. Stamp placement against the source node
            // (the authoritative copy until cutover) so the page
            // reads "running on source, migrating to target."
            // Name carries the daemon's origin hex so the page
            // header isn't ambiguous against other "(migrating)"
            // rows the operator may navigate through.
            net_sdk::deck::DaemonSnapshot {
                name: format!("(migrating) 0x{:x}", m.daemon_origin),
                lifecycle: net_sdk::deck::DaemonLifecycleSnapshot::Running,
                health: None,
                saturation: 0.0,
                restart_state: net_sdk::deck::RestartStateSnapshot::Idle,
                placement: m.source_node,
                age_ms: m.elapsed_ms,
            }
        };
        self.focus_daemon(m.daemon_origin, daemon);
    }

    /// Resolve the cursored daemon in the flat DAEMONS tab and
    /// open its Daemon page. Mirrors `focus_groups_cursored_daemon`
    /// for the GROUPS lineage view.
    fn focus_daemons_cursored(&mut self) {
        let mut idx = 0usize;
        let groups = crate::lineage::group_daemons(&self.snapshot.daemons);
        for g in &groups {
            for m in &g.members {
                if idx == self.daemons_cursor {
                    self.focus_daemon(m.id, m.daemon.clone());
                    return;
                }
                idx += 1;
            }
        }
    }

    /// Walk the Daemon page's group-row cursor up / down.
    /// Cursor 0 = placement node, 1..=N = sibling at index N-1.
    fn step_daemon_focus_cursor(&mut self, delta: i32) {
        let Some(focus) = self.daemon_focus.as_ref() else {
            return;
        };
        let rows = crate::tabs::daemon_page::group_rows(focus, &self.snapshot);
        if rows.is_empty() {
            return;
        }
        let cur = focus.cursor as i64 + delta as i64;
        let last = rows.len().saturating_sub(1) as i64;
        let next = cur.clamp(0, last) as usize;
        if let Some(f) = self.daemon_focus.as_mut() {
            f.cursor = next;
        }
    }

    /// Dispatch `[Enter]` on the Daemon page: placement-node row
    /// opens the Node page; sibling daemon row swaps focus to
    /// that daemon's page.
    fn dispatch_daemon_focus_enter(&mut self) {
        let Some(focus) = self.daemon_focus.as_ref() else {
            return;
        };
        let rows = crate::tabs::daemon_page::group_rows(focus, &self.snapshot);
        let cursor = focus.cursor.min(rows.len().saturating_sub(1));
        let Some(row) = rows.get(cursor) else { return };
        match row {
            crate::tabs::daemon_page::GroupRow::PlacementNode { id } => {
                let id = *id;
                let label = self.node_label(id);
                self.focus_host(id, label);
            }
            crate::tabs::daemon_page::GroupRow::Sibling { id } => {
                let id = *id;
                if let Some(d) = self.snapshot.daemons.get(&id) {
                    self.focus_daemon(id, d.clone());
                }
            }
        }
    }

    /// Walk the Node page's placement cursor through the daemons
    /// running on the focused node.
    fn step_node_placement_cursor(&mut self, delta: i32) {
        let Some(focus) = self.node_focus.as_ref() else {
            return;
        };
        let daemons = crate::tabs::node_page::daemons_on(&self.snapshot, focus.id);
        if daemons.is_empty() {
            return;
        }
        let cur = focus.placement_cursor as i64 + delta as i64;
        let last = daemons.len().saturating_sub(1) as i64;
        let next = cur.clamp(0, last) as usize;
        if let Some(f) = self.node_focus.as_mut() {
            f.placement_cursor = next;
        }
    }

    /// Step the SUBNET focus page's member cursor, clamped to
    /// the visible (in-snapshot) member count.
    fn step_subnet_member_cursor(&mut self, delta: i32) {
        let Some(focus) = self.subnet_focus.as_ref() else {
            return;
        };
        let n = crate::tabs::subnet_page::visible_member_count(
            focus,
            &self.snapshot,
            Some(self.this_node),
        );
        if n == 0 {
            return;
        }
        let cur = focus.member_cursor as i64 + delta as i64;
        let last = n.saturating_sub(1) as i64;
        let next = cur.clamp(0, last) as usize;
        if let Some(f) = self.subnet_focus.as_mut() {
            f.member_cursor = next;
        }
    }

    /// Open the NODE focus page for the cursored member of the
    /// drilled subnet. Drops `subnet_focus` so the render
    /// dispatcher promotes the node page in its place — same
    /// shape as `open_cursored_node_placement`.
    fn open_cursored_subnet_member(&mut self) {
        let Some(focus) = self.subnet_focus.as_ref() else {
            return;
        };
        let Some(id) = crate::tabs::subnet_page::cursored_member_id(
            focus,
            &self.snapshot,
            Some(self.this_node),
        ) else {
            return;
        };
        self.subnet_focus = None;
        self.focus_host(id, None);
    }

    /// Open the cursored placement daemon's Daemon page from the
    /// Node page focus.
    fn open_cursored_node_placement(&mut self) {
        let Some(focus) = self.node_focus.as_ref() else {
            return;
        };
        let daemons = crate::tabs::node_page::daemons_on(&self.snapshot, focus.id);
        if daemons.is_empty() {
            return;
        }
        let cursor = focus.placement_cursor.min(daemons.len() - 1);
        let (id, d) = daemons[cursor];
        let d = d.clone();
        self.focus_daemon(id, d);
    }

    /// Open the NODE page on `host_id`. Used by the blob-detail
    /// modal's `[Enter]` so an operator inspecting a chunk can
    /// jump straight to the host node. Mirrors `focus_node` but
    /// takes an explicit id rather than a peer-index — the host
    /// is often the local node, which doesn't live in
    /// `snapshot.peers`.
    /// Pivot to the LOGS tab with the search prefilled to the
    /// given entity id (node or daemon). The substrate stamps
    /// `node_id` + `daemon_id` on every record, and the LOGS
    /// `record_matches` filter greps the rendered `0xN` form of
    /// each, so a single hex string narrows the tail to just
    /// the entries touching that entity. Also drops the
    /// level filter to Debug so nothing's hidden, and clears
    /// any active node/daemon focus since the operator is now
    /// reading logs.
    fn filter_logs_for_id(&mut self, id: u64) {
        // Capture where the operator came from + the LOGS-tab
        // state the pivot is about to clobber, so `[Esc]` on
        // LOGS can restore both halves. Focus-mode capture
        // wins because it's the deeper context and the
        // operator expects Esc to walk back up the stack, not
        // snap to the tab the focus came from originally.
        let context = if let Some(focus) = self.daemon_focus.as_ref() {
            LogsBackContext::DaemonFocus(focus.clone())
        } else if let Some(focus) = self.node_focus.as_ref() {
            LogsBackContext::NodeFocus(focus.clone())
        } else {
            LogsBackContext::Tab(self.current)
        };
        self.logs_back = Some(LogsBackTarget {
            context,
            prior_search: std::mem::take(&mut self.logs_search),
            prior_min_level: self.logs_min_level,
            prior_paused: self.logs_paused.take(),
        });
        self.logs_search = format!("0x{id:x}");
        self.logs_search_editing = false;
        self.logs_min_level = net_sdk::deck::LogLevel::Debug;
        self.current = Tab::Logs;
        self.node_focus = None;
        self.daemon_focus = None;
    }

    /// Restore the pre-`[l]` context AND the LOGS-tab state the
    /// pivot clobbered (search, level filter, pause). An
    /// operator who paused at `Warn`, pivoted to inspect a
    /// daemon's logs, and Esc'd back gets their pause + level
    /// back; an operator who pivoted from a fresh LOGS view
    /// gets fresh LOGS back. Any custom search the operator
    /// typed on LOGS post-pivot is replaced by the pre-pivot
    /// search — Esc-back means "undo the pivot", which
    /// includes any temporary LOGS edits the pivot session
    /// introduced.
    fn pop_logs_back(&mut self) -> bool {
        let Some(target) = self.logs_back.take() else {
            return false;
        };
        self.logs_search = target.prior_search;
        self.logs_search_editing = false;
        self.logs_min_level = target.prior_min_level;
        self.logs_paused = target.prior_paused;
        match target.context {
            LogsBackContext::DaemonFocus(focus) => {
                self.daemon_focus = Some(focus);
                self.node_focus = None;
            }
            LogsBackContext::NodeFocus(focus) => {
                self.node_focus = Some(focus);
                self.daemon_focus = None;
            }
            LogsBackContext::Tab(tab) => {
                self.current = tab;
            }
        }
        true
    }

    /// Build a `PeerSnapshot` representing the local node from
    /// the synthetic datafort fixture data. The substrate's fold
    /// never inserts the local node into `snapshot.peers` (probes
    /// report on remote peers only), so any tab that wants to
    /// render the local node alongside remote peers — NODES /
    /// NET.MAP / the NODE page — asks for this synthesis.
    pub fn local_peer_snapshot(&self) -> net_sdk::deck::PeerSnapshot {
        let local = self.local_datafort();
        let mut caps = std::collections::BTreeSet::new();
        for c in &local.capabilities {
            caps.insert(c.clone());
        }
        net_sdk::deck::PeerSnapshot {
            health: Some(net_sdk::deck::PeerHealthSnapshot::Healthy),
            cpu_load_1m: local.cpu_load_1m,
            mem_used_bytes: local.mem_used_bytes,
            mem_total_bytes: local.mem_total_bytes,
            disk_used_bytes: local.disk_used_bytes,
            disk_total_bytes: local.disk_total_bytes,
            capability_set: caps,
            software_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            // Already current when a focus page opens: the NODES row
            // shows this chip from the same state (DECK-04).
            maintenance: Some(crate::tabs::nodes::local_maintenance_mirror(
                &self.snapshot.local_maintenance,
            )),
            ..Default::default()
        }
    }

    fn focus_host(&mut self, host_id: u64, host_label: Option<String>) {
        // Mirror `focus_daemon`'s mutual-exclusion: opening the
        // Node page drops any Daemon-page focus so the render
        // dispatcher (which checks daemon_focus first) doesn't
        // keep showing the old page over the new one.
        self.daemon_focus = None;
        if host_id == self.this_node {
            self.node_focus = Some(crate::tabs::node_page::NodeFocusEntry {
                id: host_id,
                label: host_label,
                peer: self.local_peer_snapshot(),
                placement_cursor: 0,
            });
        } else if let Some((id, peer)) =
            self.snapshot.peers.iter().find(|(pid, _)| **pid == host_id)
        {
            let label = host_label
                .or_else(|| crate::nodes::label_for(&format!("0x{:x}", *id), &peer.capability_set));
            self.node_focus = Some(crate::tabs::node_page::NodeFocusEntry {
                id: *id,
                label,
                peer: peer.clone(),
                placement_cursor: 0,
            });
        }
    }

    /// Snapshot of the deck's local node as a `NodeCardView`.
    /// Used by the DAEMONS detail panel when the cursored
    /// daemon's placement is the local node — that id isn't in
    /// `snapshot.peers`, so we synthesize it here from the same
    /// data the DATAFORTS local row reads.
    fn local_node_card(&self) -> crate::widgets::node_card::NodeCardView {
        let local = self.local_datafort();
        crate::widgets::node_card::NodeCardView {
            id: self.this_node,
            label: Some("local".to_string()),
            is_local: true,
            health: Some("Healthy"),
            cpu_load_1m: local.cpu_load_1m,
            mem_used_bytes: local.mem_used_bytes,
            mem_total_bytes: local.mem_total_bytes,
            disk_used_bytes: local.disk_used_bytes,
            disk_total_bytes: local.disk_total_bytes,
            capabilities: local.capabilities.clone(),
        }
    }

    /// Build the DATAFORT view rendered on the NODE page for the
    /// focused peer. Local datafort gets the full adapter list;
    /// remote dataforts surface only the aggregate disk + the
    /// `dataforts.*` cap tags (no remote-adapter probe today).
    fn datafort_view_for(&self, node_id: u64) -> tabs::node_page::DatafortView {
        if node_id == self.this_node {
            let adapters: Vec<tabs::node_page::DatafortAdapterRow> = self
                .blob_adapters
                .iter()
                .map(|a| {
                    let m = a.metrics().snapshot();
                    tabs::node_page::DatafortAdapterRow {
                        id: a.adapter_id().to_string(),
                        disk_used_bytes: m.disk_used_bytes,
                        disk_capacity_bytes: m.disk_capacity_bytes,
                        overflow_enabled: a.overflow_enabled(),
                        overflow_active: m.overflow.active,
                    }
                })
                .collect();
            let (disk_used, disk_total) = adapters.iter().fold((0u64, 0u64), |(u, t), a| {
                (u + a.disk_used_bytes, t + a.disk_capacity_bytes)
            });
            let overflow_enabled = adapters.iter().any(|a| a.overflow_enabled);
            let overflow_active = adapters.iter().any(|a| a.overflow_active);
            tabs::node_page::DatafortView {
                is_local: true,
                disk_used_bytes: Some(disk_used),
                disk_total_bytes: Some(disk_total),
                overflow_enabled,
                overflow_active,
                adapters,
                greedy: None,
            }
        } else if let Some((_, peer)) = self.snapshot.peers.iter().find(|(id, _)| **id == node_id) {
            let has_greedy = peer
                .capability_set
                .iter()
                .any(|c| c == "greedy.cache" || c == "dataforts.greedy.cache");
            // Fixture-only here — synthetic_greedy_view derives
            // a scope set keyed off `region:` / `gpu-rig` etc.
            // and uses the static fixture's vocabulary.
            let label = crate::nodes::label_of(&format!("0x{node_id:x}"));
            let greedy = if has_greedy {
                Some(synthetic_greedy_view(node_id, label))
            } else {
                None
            };
            tabs::node_page::DatafortView {
                is_local: false,
                disk_used_bytes: peer.disk_used_bytes,
                disk_total_bytes: peer.disk_total_bytes,
                overflow_enabled: peer
                    .capability_set
                    .iter()
                    .any(|c| c == "dataforts.blob.overflow"),
                overflow_active: false,
                adapters: Vec::new(),
                greedy,
            }
        } else {
            tabs::node_page::DatafortView::default()
        }
    }

    /// Focus the NODE page on the datafort at `idx` in the
    /// dataforts list. For the local datafort the deck
    /// synthesizes a `PeerSnapshot` from the same view the
    /// DATAFORTS tab renders (the local node isn't in
    /// `snapshot.peers`); for a remote datafort we look the
    /// peer up by id.
    fn focus_datafort(&mut self, idx: usize) {
        let entries = self.collect_dataforts();
        let Some(entry) = entries.get(idx) else {
            return;
        };
        self.daemon_focus = None;
        if entry.is_local {
            // The one local synthesis (`local_peer_snapshot` builds from
            // the same `local_datafort` this entry is), so this page
            // carries what the NODE page does, maintenance included
            // (DECK-04).
            let peer = self.local_peer_snapshot();
            self.node_focus = Some(crate::tabs::node_page::NodeFocusEntry {
                id: entry.id,
                label: entry.label.clone(),
                peer,
                placement_cursor: 0,
            });
        } else if let Some((id, peer)) = self
            .snapshot
            .peers
            .iter()
            .find(|(pid, _)| **pid == entry.id)
        {
            let label = crate::nodes::label_for(&format!("0x{:x}", *id), &peer.capability_set);
            self.node_focus = Some(crate::tabs::node_page::NodeFocusEntry {
                id: *id,
                label,
                peer: peer.clone(),
                placement_cursor: 0,
            });
        }
    }

    /// Build the DATAFORTS list for the current frame. Always
    /// starts with the local datafort (the deck's host node +
    /// its wired adapters), then appends every peer that
    /// advertises a dataforts capability — blob storage or
    /// greedy cache — as a remote datafort.
    fn collect_dataforts(&self) -> Vec<tabs::dataforts::DatafortEntry> {
        let mut out: Vec<tabs::dataforts::DatafortEntry> = Vec::new();
        out.push(self.local_datafort());
        for (id, p) in self.snapshot.peers.iter() {
            let has_blob = p
                .capability_set
                .iter()
                .any(|c| c == "dataforts.blob.storage");
            let has_greedy = p
                .capability_set
                .iter()
                .any(|c| c == "greedy.cache" || c == "dataforts.greedy.cache");
            if !has_blob && !has_greedy {
                continue;
            }
            let label = crate::nodes::label_for(&format!("0x{:x}", *id), &p.capability_set);
            let health = match p.health {
                Some(net_sdk::deck::PeerHealthSnapshot::Healthy) => Some("Healthy"),
                Some(net_sdk::deck::PeerHealthSnapshot::Degraded) => Some("Degraded"),
                Some(net_sdk::deck::PeerHealthSnapshot::Unreachable) => Some("Unreachable"),
                _ => None,
            };
            // synthetic_greedy_view takes the static fixture
            // vocabulary; pass the bare fixture label, not the
            // chained one, so scope tags stay coherent.
            let greedy_fixture_label = crate::nodes::label_of(&format!("0x{:x}", *id));
            let greedy = if has_greedy {
                Some(synthetic_greedy_view(*id, greedy_fixture_label))
            } else {
                None
            };
            out.push(tabs::dataforts::DatafortEntry {
                id: *id,
                label,
                is_local: false,
                health,
                cpu_load_1m: p.cpu_load_1m,
                mem_used_bytes: p.mem_used_bytes,
                mem_total_bytes: p.mem_total_bytes,
                disk_used_bytes: p.disk_used_bytes,
                disk_total_bytes: p.disk_total_bytes,
                capabilities: p.capability_set.iter().cloned().collect(),
                adapters: Vec::new(),
                greedy,
            });
        }
        out
    }

    /// The local datafort: synthetic node stats + the actual
    /// per-adapter snapshots from `self.blob_adapters`. Disk
    /// aggregates across every wired adapter so the node-level
    /// gauge reflects the host's total blob footprint.
    fn local_datafort(&self) -> tabs::dataforts::DatafortEntry {
        let adapters: Vec<tabs::dataforts::AdapterEntry> = self
            .blob_adapters
            .iter()
            .map(|a| {
                let metrics = a.metrics().snapshot();
                let overflow_enabled = a.overflow_enabled();
                tabs::dataforts::AdapterEntry {
                    id: a.adapter_id().to_string(),
                    metrics,
                    overflow_enabled,
                }
            })
            .collect();
        let (disk_used, disk_total) = adapters.iter().fold((0u64, 0u64), |(u, t), a| {
            (
                u + a.metrics.disk_used_bytes,
                t + a.metrics.disk_capacity_bytes,
            )
        });
        let any_overflow = adapters.iter().any(|a| a.overflow_enabled);
        let mut capabilities = vec![
            "compute.daemon".to_string(),
            "meshos.health".to_string(),
            "dataforts.blob.storage".to_string(),
        ];
        if any_overflow {
            capabilities.push("dataforts.blob.overflow".to_string());
        }
        tabs::dataforts::DatafortEntry {
            id: self.this_node,
            label: Some("local".to_string()),
            is_local: true,
            health: Some("Healthy"),
            cpu_load_1m: Some(0.42),
            mem_used_bytes: Some(28u64 << 30),
            mem_total_bytes: Some(64u64 << 30),
            disk_used_bytes: Some(disk_used),
            disk_total_bytes: Some(disk_total),
            capabilities,
            adapters,
            // Local datafort is blob-only today; greedy isn't
            // wired into the deck runtime.
            greedy: None,
        }
    }

    /// Snapshot the cursored BLOBS entry into a detail modal.
    /// The modal owns its copy of the entry so a subsequent
    /// inventory refresh (~500 ms tick) under the cursor
    /// doesn't shift the body the operator is reading.
    /// Snapshot the cursored SUBNETS row into `subnet_focus`.
    /// Mirrors the demo-fixture fallback so the focus page
    /// works even when no real mesh is wired (e.g. `--features
    /// demo`).
    fn open_subnet_focus(&mut self) {
        let rollups = self.subnet_rollups();
        if rollups.is_empty() {
            return;
        }
        let idx = self.subnets_cursor.min(rollups.len() - 1);
        let row = &rollups[idx];
        self.subnet_focus = Some(crate::tabs::subnet_page::SubnetFocusEntry {
            subnet: row.subnet,
            members: row.members.clone(),
            is_local: row.is_local,
            member_cursor: 0,
        });
    }

    /// Subnets known to host an aggregator source. Powers the
    /// SUBNETS `AGG` column. Today the only sync source is
    /// `aggregator_snapshot()` (one entry — the deck's local
    /// aggregator if installed); a future slice can layer in a
    /// periodically-refreshed `aggregator_registry_snapshot`
    /// cache for cluster-wide coverage.
    fn aggregator_source_subnets(&self) -> std::collections::HashSet<net_sdk::subnets::SubnetId> {
        if let Some(cached) = self.subnet_view_cache.borrow().agg_subnets.as_ref() {
            return cached.clone();
        }
        let mut out = std::collections::HashSet::new();
        if let Some(snap) = self.deck.aggregator_snapshot() {
            out.insert(snap.source_subnet);
        }
        #[cfg(feature = "demo")]
        if out.is_empty() {
            // Fixture aggregator lives on `1.2`; surface it so
            // the demo SUBNETS panel lights up at least one row.
            out.insert(crate::demo::fixtures::aggregator().source_subnet);
        }
        self.subnet_view_cache.borrow_mut().agg_subnets = Some(out.clone());
        out
    }

    /// Pull the subnet rollup list the SUBNETS panel renders.
    /// Mirrors the demo-fixture fallback so cursor + Enter
    /// work even when no real mesh is wired.
    fn subnet_rollups(&self) -> Vec<net_sdk::deck::SubnetRollup> {
        self.subnet_rollups_with_local().1
    }

    /// Same as `subnet_rollups` but also returns the resolved
    /// `local` subnet pointer the table uses. Under
    /// `--features demo` the fixture pulls real peer IDs from
    /// `self.snapshot.peers` so members tagged into each fixture
    /// subnet actually resolve when the operator drills in.
    fn subnet_rollups_with_local(
        &self,
    ) -> (
        Option<net_sdk::subnets::SubnetId>,
        Vec<net_sdk::deck::SubnetRollup>,
    ) {
        if let Some(cached) = self.subnet_view_cache.borrow().rollups.as_ref() {
            return cached.clone();
        }
        let local = self.deck.local_subnet();
        let rollups = self.deck.subnets_with_members(None);
        let value = {
            #[cfg(feature = "demo")]
            {
                if rollups.is_empty() && local.is_none() {
                    let peer_ids: Vec<u64> = self.snapshot.peers.keys().copied().collect();
                    crate::demo::fixtures::subnets(self.this_node, &peer_ids)
                } else {
                    (local, rollups)
                }
            }
            #[cfg(not(feature = "demo"))]
            {
                (local, rollups)
            }
        };
        self.subnet_view_cache.borrow_mut().rollups = Some(value.clone());
        value
    }

    fn open_blob_detail(&mut self) {
        let entries = self.blobs_tail.snapshot();
        if entries.is_empty() {
            return;
        }
        let needle = self.blobs_search.to_ascii_lowercase();
        // Apply the same filter the render path uses so the
        // cursor + modal stay coherent with the visible rows.
        let visible: Vec<_> = entries
            .iter()
            .filter(|e| tabs::blobs::record_matches(e, &needle))
            .cloned()
            .collect();
        let idx = self.blobs_cursor.min(visible.len().saturating_sub(1));
        if let Some(entry) = visible.get(idx) {
            // BLOBS sources from the local adapters today, so
            // every entry's host is `this_node`. When remote
            // adapter probes land, populate this from the entry.
            self.modal = Some(Modal::BlobDetail {
                entry: entry.clone(),
                host_id: self.this_node,
                host_label: Some("local".to_string()),
            });
        }
    }

    /// Cluster-picker selection: index 0 is the always-present
    /// `"local"` entry; subsequent indices map to the sorted
    /// bookmark list. Selecting `local` is a no-op (already
    /// active); selecting a remote bookmark surfaces a toast
    /// noting the substrate RPC slice is required — the
    /// connection itself can't dial until the wire layer lands.
    fn commit_cluster_pick(&mut self, cursor: usize) {
        if cursor == 0 {
            // Already on local — no-op feedback.
            if self.active_cluster != "local" {
                self.active_cluster = "local".to_string();
                self.set_toast("switched to local cluster");
            }
            return;
        }
        let sorted: Vec<crate::bookmarks::Bookmark> =
            self.bookmarks.sorted().into_iter().cloned().collect();
        let Some(bm) = sorted.get(cursor - 1) else {
            return;
        };
        // Real switch requires the substrate's deck-RPC slice
        // (DECK_PLAN.md § Deferred work § Multi-Cluster
        // Switcher). The picker UX exists today so operators
        // can manage bookmarks; the dial happens when the
        // substrate slot lands.
        self.set_toast(format!(
            "remote cluster '{}' — substrate RPC slice required",
            bm.name
        ));
    }

    /// Export the LOGS view to a file. Applies the same filter
    /// stack the render path uses (level threshold + substring
    /// search) so the export reflects what the operator sees;
    /// pause state determines live-vs-frozen source. Confirms
    /// success or failure in the footer toast.
    /// Wrap an export result into the `ExportDone` modal so
    /// the operator sees the resolved path immediately — toasts
    /// are too easy to miss in a busy session, and the path is
    /// the actionable bit (operator copies it into the incident
    /// write-up).
    fn open_export_modal(
        &mut self,
        tab: &str,
        result: Result<crate::widgets::export::ExportResult, crate::widgets::export::ExportError>,
    ) {
        use crate::widgets::export_done::ExportOutcome;
        let outcome = match result {
            Ok(out) => ExportOutcome::Ok {
                tab: tab.to_string(),
                path: out.path,
                count: out.count,
            },
            Err(message) => ExportOutcome::Err {
                tab: tab.to_string(),
                message,
            },
        };
        self.modal = Some(Modal::ExportDone { outcome });
    }

    fn export_logs(&mut self) {
        let records: Vec<net_sdk::deck::LogRecord> = match &self.logs_paused {
            Some(frozen) => frozen.clone(),
            None => self.logs_tail.snapshot(),
        };
        let min_rank = tabs::logs::level_rank(self.logs_min_level);
        let needle = self.logs_search.to_ascii_lowercase();
        let filtered: Vec<_> = records
            .into_iter()
            .filter(|r| tabs::logs::level_rank(r.level) >= min_rank)
            .filter(|r| tabs::logs::record_matches(r, &needle))
            .collect();
        let result = crate::widgets::export::write_logs(&filtered);
        self.open_export_modal("LOGS", result);
    }

    fn export_audit(&mut self) {
        let records = self.audit_tail.snapshot();
        let needle = self.audit_search.to_ascii_lowercase();
        let limit = self.audit_limit.unwrap_or(usize::MAX);
        // Match render-time projection: newest-first, force-only
        // + search applied, capped to limit. Then re-reverse so
        // the file reads chronologically (oldest-first) while
        // the on-screen view is newest-first.
        let filtered: Vec<_> = records
            .iter()
            .rev()
            .filter(|r| !self.audit_force_only || r.event.is_ice())
            .filter(|r| tabs::audit::record_matches(r, &needle))
            .take(limit)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        let result = crate::widgets::export::write_audit(&filtered);
        self.open_export_modal("AUDIT", result);
    }

    fn export_failures(&mut self) {
        let records = self.failures_tail.snapshot();
        let needle = self.failures_search.to_ascii_lowercase();
        let filtered: Vec<_> = records
            .iter()
            .filter(|r| tabs::failures::record_matches(r, &needle))
            .cloned()
            .collect();
        let result = crate::widgets::export::write_failures(&filtered);
        self.open_export_modal("FAILURES", result);
    }

    fn export_blobs(&mut self) {
        let entries = self.blobs_tail.snapshot();
        let needle = self.blobs_search.to_ascii_lowercase();
        let filtered: Vec<_> = entries
            .iter()
            .filter(|e| tabs::blobs::record_matches(e, &needle))
            .cloned()
            .collect();
        let result = crate::widgets::export::write_blobs(&filtered);
        self.open_export_modal("BLOBS", result);
    }

    fn on_key(&mut self, code: KeyCode, mods: KeyModifiers) {
        // Modal absorbs all input until dismissed.
        if self.modal.is_some() {
            self.on_modal_key(code, mods);
            return;
        }
        // Drop alphabetic `Char` keypresses carrying an
        // extended modifier (Ctrl / Alt / Super). Without this
        // gate an operator's terminal-native readline chord —
        // `^A` cursor-home, `^D` EOF, `⌥W` word-back, etc. —
        // matches one of the lowercase / uppercase admin arms
        // below (every `Char('X')` arm matches regardless of
        // modifiers). Ctrl-C remains the explicit exception
        // (quit); everything else routes to a no-op so the
        // operator's chord does what the terminal expects
        // rather than firing an admin proposal.
        if let KeyCode::Char(c) = code {
            if c.is_ascii_alphabetic()
                && mods.intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
                && !(c == 'c' && mods.contains(KeyModifiers::CONTROL))
            {
                return;
            }
        }
        // Focused node page: Esc returns to the underlying
        // tab; cursor + tab-switch keys still work so the
        // operator can navigate back without explicitly
        // un-focusing first.
        // Tab-switch keys exit any focus mode cleanly. Defined
        // once so both branches below check the same set. `0`
        // is in here because it now jumps to LOGS.
        let is_tab_switch = matches!(
            code,
            KeyCode::Char('0'..='9')
                | KeyCode::Tab
                | KeyCode::BackTab
                | KeyCode::Left
                | KeyCode::Right
        );

        // Daemon page focus has priority — when both are set
        // (shouldn't happen, but defensive), drop only this
        // one on Esc / tab-switch.
        if self.daemon_focus.is_some() {
            if matches!(code, KeyCode::Esc) {
                self.daemon_focus = None;
                return;
            }
            if is_tab_switch {
                self.daemon_focus = None;
            } else if matches!(code, KeyCode::Down | KeyCode::Char('j' | 's')) {
                self.step_daemon_focus_cursor(1);
                return;
            } else if matches!(code, KeyCode::Up | KeyCode::Char('k' | 'w')) {
                self.step_daemon_focus_cursor(-1);
                return;
            } else if matches!(code, KeyCode::Enter) {
                self.dispatch_daemon_focus_enter();
                return;
            } else if matches!(code, KeyCode::Char('r')) {
                self.propose_restart_all_daemons();
                return;
            } else if matches!(code, KeyCode::Char('R')) {
                self.propose_ice_force_restart_daemon();
                return;
            } else if matches!(code, KeyCode::Char('l')) {
                // Pivot to LOGS filtered for this daemon's id.
                if let Some(focus) = self.daemon_focus.as_ref() {
                    let id = focus.id;
                    self.filter_logs_for_id(id);
                }
                return;
            } else if matches!(code, KeyCode::Char('?')) {
                self.modal = Some(Modal::Help);
                return;
            } else if matches!(code, KeyCode::Char('g')) {
                // Vim-style top/bottom mirror the cursor tabs.
                if let Some(f) = self.daemon_focus.as_mut() {
                    f.cursor = 0;
                }
                return;
            } else if matches!(code, KeyCode::Char('G')) {
                let last = self
                    .daemon_focus
                    .as_ref()
                    .map(|focus| {
                        crate::tabs::daemon_page::group_rows(focus, &self.snapshot)
                            .len()
                            .saturating_sub(1)
                    })
                    .unwrap_or(0);
                if let Some(f) = self.daemon_focus.as_mut() {
                    f.cursor = last;
                }
                return;
            } else {
                return;
            }
        }
        if self.node_focus.is_some() {
            if matches!(code, KeyCode::Esc) {
                self.node_focus = None;
                return;
            }
            if is_tab_switch {
                self.node_focus = None;
                // fall through to the normal handler
            } else if matches!(code, KeyCode::Down | KeyCode::Char('j' | 's')) {
                self.step_node_placement_cursor(1);
                return;
            } else if matches!(code, KeyCode::Up | KeyCode::Char('k' | 'w')) {
                self.step_node_placement_cursor(-1);
                return;
            } else if matches!(code, KeyCode::Enter) {
                self.open_cursored_node_placement();
                return;
            } else if let Some(kind) = node_action_for(code) {
                // Routine admin actions on the focused node —
                // mirror NODES tab bindings so the operator can
                // act without Esc-ing back to the list.
                self.propose_node_action(kind);
                return;
            } else if matches!(code, KeyCode::Char('D')) {
                self.propose_drop_replicas();
                return;
            } else if matches!(code, KeyCode::Char('F')) {
                self.propose_ice_freeze();
                return;
            } else if matches!(code, KeyCode::Char('T')) {
                self.propose_ice_thaw();
                return;
            } else if matches!(code, KeyCode::Char('A')) {
                self.propose_ice_flush_avoid_lists();
                return;
            } else if matches!(code, KeyCode::Char('l')) {
                // Pivot to LOGS filtered for this node's id —
                // greps the tail for `0x<hex>` matches on
                // either `node_id` or `daemon_id` so the
                // operator sees every record touching this
                // host (own daemons + node-level chatter).
                if let Some(focus) = self.node_focus.as_ref() {
                    let id = focus.id;
                    self.filter_logs_for_id(id);
                }
                return;
            } else if matches!(code, KeyCode::Char('?')) {
                self.modal = Some(Modal::Help);
                return;
            } else if matches!(code, KeyCode::Char('g')) {
                if let Some(f) = self.node_focus.as_mut() {
                    f.placement_cursor = 0;
                }
                return;
            } else if matches!(code, KeyCode::Char('G')) {
                let last = self
                    .node_focus
                    .as_ref()
                    .map(|focus| {
                        crate::tabs::node_page::daemons_on(&self.snapshot, focus.id)
                            .len()
                            .saturating_sub(1)
                    })
                    .unwrap_or(0);
                if let Some(f) = self.node_focus.as_mut() {
                    f.placement_cursor = last;
                }
                return;
            } else {
                return;
            }
        }
        // Subnet focus page absorber. Mirrors the node-focus
        // shape: Esc / tab-switch drop the focus; j/k/g/G walk
        // the members table; Enter drills into the NODE focus
        // page for the cursored member.
        if self.subnet_focus.is_some() {
            if matches!(code, KeyCode::Esc) {
                self.subnet_focus = None;
                return;
            }
            if is_tab_switch {
                self.subnet_focus = None;
                // fall through to the normal handler
            } else if matches!(code, KeyCode::Down | KeyCode::Char('j' | 's')) {
                self.step_subnet_member_cursor(1);
                return;
            } else if matches!(code, KeyCode::Up | KeyCode::Char('k' | 'w')) {
                self.step_subnet_member_cursor(-1);
                return;
            } else if matches!(code, KeyCode::Char('g')) {
                if let Some(f) = self.subnet_focus.as_mut() {
                    f.member_cursor = 0;
                }
                return;
            } else if matches!(code, KeyCode::Char('G')) {
                let n = self
                    .subnet_focus
                    .as_ref()
                    .map(|f| {
                        crate::tabs::subnet_page::visible_member_count(
                            f,
                            &self.snapshot,
                            Some(self.this_node),
                        )
                    })
                    .unwrap_or(0);
                if let Some(f) = self.subnet_focus.as_mut() {
                    f.member_cursor = n.saturating_sub(1);
                }
                return;
            } else if matches!(code, KeyCode::Enter) {
                self.open_cursored_subnet_member();
                return;
            } else if matches!(code, KeyCode::Char('?')) {
                self.modal = Some(Modal::Help);
                return;
            } else {
                return;
            }
        }
        // Search prompts are the second-tier absorber: while a
        // tab's `_editing` flag is set, keystrokes go into that
        // tab's query buffer rather than the normal bindings.
        if self.logs_search_editing
            || self.audit_search_editing
            || self.failures_search_editing
            || self.blobs_search_editing
        {
            self.on_search_key(code);
            return;
        }
        match code {
            // Esc on LOGS pops the back-target the `[l]` pivot
            // stashed — operator returns to whichever focus
            // page or tab they came from. Without a stashed
            // target Esc falls through to the no-op below.
            KeyCode::Esc if self.current == Tab::Logs => {
                self.pop_logs_back();
            }
            // Top-level Esc is a no-op. The modal absorber + focus
            // absorbers above handle Esc-to-dismiss in their own
            // arms; the outer fall-through used to quit the app,
            // which made Esc a session-ending key in any context
            // where the operator pressed it to "cancel" without
            // a modal open. Quit stays on `q` and Ctrl-C.
            KeyCode::Esc => {}
            KeyCode::Char('q') => self.should_quit = true,
            KeyCode::Char('c') if mods.contains(KeyModifiers::CONTROL) => self.should_quit = true,
            // Help overlay — works on every tab, no cursor
            // required.
            KeyCode::Char('?') => {
                self.modal = Some(Modal::Help);
            }
            // Cluster picker — global, opens from any tab.
            KeyCode::Char(':') => {
                let sorted: Vec<crate::bookmarks::Bookmark> =
                    self.bookmarks.sorted().into_iter().cloned().collect();
                self.modal = Some(Modal::ClusterPicker { cursor: 0, sorted });
            }
            // `l` was previously bound here as a vim-style
            // tab-cycle alias, but the per-tab / focus-mode
            // `l` shortcut (jump to LOGS filtered for the
            // cursored id) needs the key. Tab cycling stays
            // on Tab / BackTab / arrow keys.
            KeyCode::Tab | KeyCode::Right => self.current = self.current.next(),
            KeyCode::BackTab | KeyCode::Left => self.current = self.current.prev(),
            // Numeric tab jumps follow `Tab::all()` order. `0`
            // is the 10th slot (LOGS) — pinned there so the
            // alphabetic shortcuts stay free.
            KeyCode::Char('1') => self.current = Tab::NetMap,
            KeyCode::Char('2') => self.current = Tab::Nodes,
            KeyCode::Char('3') => self.current = Tab::Daemons,
            KeyCode::Char('4') => self.current = Tab::Groups,
            KeyCode::Char('5') => self.current = Tab::Dataforts,
            KeyCode::Char('6') => self.current = Tab::Nrpc,
            KeyCode::Char('7') => self.current = Tab::Blobs,
            KeyCode::Char('8') => self.current = Tab::Migrations,
            KeyCode::Char('9') => self.current = Tab::Replicas,
            KeyCode::Char('0') => self.current = Tab::Logs,
            // Hidden tabs reachable via uppercase letters so the
            // visible `1..0` strip stays at 10 slots. SUBNETS +
            // GATEWAYS surface the subnet hierarchy + gateway
            // counters per `SCALING_SUBNET_SPEC.md` Phase A.
            // `S` collides with Groups navigation; `G` with
            // vim-style cursor-to-bottom — both rejected. `H` for
            // "Hierarchy" (Subnets) and `V` for the visibility
            // gate (Gateways) are genuinely unused across the
            // keymap.
            KeyCode::Char('H') => self.current = Tab::Subnets,
            KeyCode::Char('V') => self.current = Tab::Gateways,
            KeyCode::Char('B') => self.current = Tab::Aggregators,
            // `U` for aUdit — `A` is taken by ICE flush-avoid-lists
            // when on a node focus page (app.rs:1535).
            KeyCode::Char('U') => self.current = Tab::Audit,
            // DAEMON tab navigation. Lowercase letters walk the
            // member axis (cursor inside the focused group);
            // uppercase letters + arrows walk the group axis.
            // Arrows match the group axis because operators
            // typically think of the daemon list as "groups
            // first, members within"; the member axis is the
            // tighter sub-cursor reached via j/k/w/s.
            KeyCode::Char('j' | 's') if self.current == Tab::Groups => {
                self.groups_cursor.member = self.groups_cursor.member.saturating_add(1);
                self.clamp_groups_cursor();
            }
            KeyCode::Char('k' | 'w') if self.current == Tab::Groups => {
                self.groups_cursor.member = self.groups_cursor.member.saturating_sub(1);
            }
            KeyCode::Char('J' | 'S') | KeyCode::Down if self.current == Tab::Groups => {
                self.groups_cursor.group = self.groups_cursor.group.saturating_add(1);
                self.groups_cursor.member = 0;
                self.clamp_groups_cursor();
            }
            KeyCode::Char('K' | 'W') | KeyCode::Up if self.current == Tab::Groups => {
                self.groups_cursor.group = self.groups_cursor.group.saturating_sub(1);
                self.groups_cursor.member = 0;
            }
            // DAEMON tab actions: `r` proposes
            // restart-all-daemons on the cursored member's
            // host node. Pops a confirmation modal; Enter on
            // the modal fires the signed admin commit.
            KeyCode::Char('r') if self.current == Tab::Groups => {
                self.propose_restart_all_daemons();
            }
            // ICE force-restart on GROUPS tab. Targets the
            // cursored daemon; bypasses crash-loop backoff.
            KeyCode::Char('R') if self.current == Tab::Groups => {
                self.propose_ice_force_restart_daemon();
            }
            // NODES tab navigation: `j`/`k`/`s`/`w` + arrows move
            // the cursor through the nodes table (sorted by
            // NodeId). `s`/`w` are the WASD alias for `j`/`k`.
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Nodes => {
                self.nodes_cursor = self.nodes_cursor.saturating_add(1);
                self.clamp_nodes_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Nodes => {
                self.nodes_cursor = self.nodes_cursor.saturating_sub(1);
            }
            // DAEMONS flat-table cursor — single axis over the
            // lineage-group flattened order. Enter opens the
            // placement node's NODE page.
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Daemons => {
                self.daemons_cursor = self.daemons_cursor.saturating_add(1);
                self.clamp_daemons_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Daemons => {
                self.daemons_cursor = self.daemons_cursor.saturating_sub(1);
            }
            // NET.MAP shares the peers-by-id order with LIST.
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::NetMap => {
                self.netmap_cursor = self.netmap_cursor.saturating_add(1);
                self.clamp_netmap_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::NetMap => {
                self.netmap_cursor = self.netmap_cursor.saturating_sub(1);
            }
            // DATAFORTS adapter list cursor.
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Dataforts => {
                self.dataforts_cursor = self.dataforts_cursor.saturating_add(1);
                self.clamp_dataforts_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Dataforts => {
                self.dataforts_cursor = self.dataforts_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Replicas => {
                self.replica_cursor = self.replica_cursor.saturating_add(1);
                self.clamp_replica_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Replicas => {
                self.replica_cursor = self.replica_cursor.saturating_sub(1);
            }
            // ICE force-evict-replica on the cursored chain.
            // Opens a holder picker scoped to the chain's
            // current holders; the chosen holder drops its
            // replica on commit.
            KeyCode::Char('E') if self.current == Tab::Replicas => {
                self.propose_ice_force_evict_replica();
            }
            // ICE force-cutover: opens the node picker for the
            // cursored chain. Operator picks a target peer →
            // Confirm modal transitions in with the chain +
            // target baked in.
            KeyCode::Char('O') if self.current == Tab::Replicas => {
                self.propose_ice_force_cutover();
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Migrations => {
                self.migration_cursor = self.migration_cursor.saturating_add(1);
                self.clamp_migration_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Migrations => {
                self.migration_cursor = self.migration_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Failures => {
                self.failures_cursor = self.failures_cursor.saturating_add(1);
                self.clamp_failures_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Failures => {
                self.failures_cursor = self.failures_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Blobs => {
                self.blobs_cursor = self.blobs_cursor.saturating_add(1);
                self.clamp_blobs_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Blobs => {
                self.blobs_cursor = self.blobs_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Gateways => {
                self.gateways_cursor = self.gateways_cursor.saturating_add(1);
                self.clamp_gateways_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Gateways => {
                self.gateways_cursor = self.gateways_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Subnets => {
                self.subnets_cursor = self.subnets_cursor.saturating_add(1);
                self.clamp_subnets_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Subnets => {
                self.subnets_cursor = self.subnets_cursor.saturating_sub(1);
            }
            KeyCode::Char('j' | 's') | KeyCode::Down if self.current == Tab::Aggregators => {
                self.aggregators_cursor = self.aggregators_cursor.saturating_add(1);
                self.clamp_aggregators_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up if self.current == Tab::Aggregators => {
                self.aggregators_cursor = self.aggregators_cursor.saturating_sub(1);
            }
            // Vim-style top/bottom on every cursor-driven tab.
            // `g` jumps to the first row / group / member; `G`
            // jumps to the last. No-op on tabs without a list.
            KeyCode::Char('g') => self.cursor_to_top(),
            KeyCode::Char('G') => self.cursor_to_bottom(),
            // ICE kill-migration on the cursored migration row.
            KeyCode::Char('K') if self.current == Tab::Migrations => {
                self.propose_ice_kill_migration();
            }
            // AUDIT filters. `f` toggles ICE-only; `n` cycles
            // the row limit none → 25 → 100 → none.
            KeyCode::Char('f') if self.current == Tab::Audit => {
                self.audit_force_only = !self.audit_force_only;
            }
            // LOGS: cycle the minimum-level threshold.
            // Info → Warn → Error → Debug → Info.
            KeyCode::Char('f') if self.current == Tab::Logs => {
                use net_sdk::deck::LogLevel;
                self.logs_min_level = match self.logs_min_level {
                    LogLevel::Info => LogLevel::Warn,
                    LogLevel::Warn => LogLevel::Error,
                    LogLevel::Error => LogLevel::Debug,
                    _ => LogLevel::Info,
                };
            }
            // LOGS: pause the tail. `None` follows live; toggling
            // captures the current ring so the operator can read
            // without the tail scrolling out from under them.
            // Other tabs keep using the live snapshot.
            KeyCode::Char('p') if self.current == Tab::Logs => {
                self.logs_paused = match self.logs_paused.take() {
                    Some(_) => None,
                    None => Some(self.logs_tail.snapshot()),
                };
            }
            // NRPC pause: same toggle shape as LOGS — freezes
            // the call ring in place so the operator can scan
            // recent calls without new injections rolling them
            // off the visible window.
            KeyCode::Char('p') if self.current == Tab::Nrpc => {
                self.nrpc_paused = match self.nrpc_paused.take() {
                    Some(_) => None,
                    None => Some(self.nrpc_tail.snapshot()),
                };
            }
            // LOGS: open the substring search prompt. The
            // existing buffer is preserved so the operator can
            // refine instead of retyping.
            KeyCode::Char('/') if self.current == Tab::Logs => {
                self.logs_search_editing = true;
            }
            // AUDIT: same prompt pattern, scoped to the audit
            // ring. Matches against command name, operator IDs,
            // and rendered target text.
            KeyCode::Char('/') if self.current == Tab::Audit => {
                self.audit_search_editing = true;
            }
            // FAILURES: substring search across source + reason.
            KeyCode::Char('/') if self.current == Tab::Failures => {
                self.failures_search_editing = true;
            }
            // BLOBS: substring search against the hash hex.
            KeyCode::Char('/') if self.current == Tab::Blobs => {
                self.blobs_search_editing = true;
            }
            // Export the current filtered view to a timestamped
            // file in the cwd. Captures only what would render —
            // operator's filter chips dictate what lands in the
            // file. Surfaces success/failure in the footer toast.
            KeyCode::Char('e') if self.current == Tab::Logs => self.export_logs(),
            KeyCode::Char('e') if self.current == Tab::Audit => self.export_audit(),
            KeyCode::Char('e') if self.current == Tab::Failures => self.export_failures(),
            KeyCode::Char('e') if self.current == Tab::Blobs => self.export_blobs(),
            // BLOBS: open the detail modal for the cursored
            // entry. Snapshots the entry so a subsequent
            // inventory refresh doesn't shift the body.
            KeyCode::Enter if self.current == Tab::Blobs => self.open_blob_detail(),
            // SUBNETS: Enter opens the SUBNET focus page for the
            // cursored row — header (id/depth/parent/members/local)
            // + member list with peer health rolled up from the
            // current snapshot. Esc returns to the SUBNETS table.
            KeyCode::Enter if self.current == Tab::Subnets => {
                self.open_subnet_focus();
            }
            // Open the dedicated node detail page for the
            // cursored peer on NODES (`nodes_cursor`) or NET.MAP
            // (`netmap_cursor`). Both tabs share the
            // peers-by-id order, so the right cursor is
            // dispatched per source tab. Esc returns to the
            // originating tab.
            KeyCode::Enter if self.current == Tab::NetMap => {
                self.focus_node(self.netmap_cursor);
            }
            KeyCode::Enter if self.current == Tab::Nodes => {
                self.focus_node(self.nodes_cursor);
            }
            // DATAFORTS: Enter opens the NODE page for the
            // cursored datafort. Local goes via a synthesized
            // PeerSnapshot (the local node isn't in
            // `snapshot.peers`); remote dataforts find the
            // matching peer by id.
            KeyCode::Enter if self.current == Tab::Dataforts => {
                self.focus_datafort(self.dataforts_cursor);
            }
            // DAEMONS / GROUPS: Enter opens the Daemon page for
            // the cursored daemon. From there the operator can
            // drill into the placement Node or jump to a sibling.
            KeyCode::Enter if self.current == Tab::Daemons => {
                self.focus_daemons_cursored();
            }
            // DAEMONS row admin actions — mirror the daemon-focus
            // mode so operators can act without first opening the
            // Daemon page. `d`/`r` route through the cursored
            // daemon's host (drain / restart-all); `R` is the
            // ICE force-restart that targets the daemon itself.
            KeyCode::Char('d') if self.current == Tab::Daemons => {
                self.propose_drain_daemon_host();
            }
            KeyCode::Char('r') if self.current == Tab::Daemons => {
                self.propose_restart_all_daemons();
            }
            KeyCode::Char('R') if self.current == Tab::Daemons => {
                self.propose_ice_force_restart_daemon();
            }
            KeyCode::Enter if self.current == Tab::Groups => {
                self.focus_groups_cursored_daemon();
            }
            // MIGRATIONS: Enter opens the Daemon page for the
            // daemon under the cursor, same cross-link pattern as
            // DAEMONS / GROUPS. Useful for jumping from a stalled
            // migration row to the daemon's lineage / placement
            // view without remembering the origin hex.
            KeyCode::Enter if self.current == Tab::Migrations => {
                self.focus_migration_cursored();
            }
            // DATAFORTS: cross-link to BLOBS. Operators reading
            // aggregate metrics jump straight to per-chunk
            // inventory of the same adapter.
            KeyCode::Char('b') if self.current == Tab::Dataforts => {
                self.current = Tab::Blobs;
            }
            // DATAFORTS / NODES: `l` pivots straight to LOGS
            // filtered for the cursored row's id. Saves the
            // operator the Enter → l detour through the NODE
            // page when they already know which host they want
            // a log tail for.
            KeyCode::Char('l') if self.current == Tab::Dataforts => {
                let entries = self.collect_dataforts();
                if let Some(entry) = entries.get(self.dataforts_cursor) {
                    let id = entry.id;
                    self.filter_logs_for_id(id);
                }
            }
            KeyCode::Char('l') if self.current == Tab::Nodes => {
                if let Some(id) = self.cursored_node() {
                    self.filter_logs_for_id(id);
                }
            }
            KeyCode::Char('l') if self.current == Tab::Daemons => {
                if let Some((id, _)) = self.cursored_daemon_for_admin() {
                    self.filter_logs_for_id(id);
                }
            }
            KeyCode::Char('l') if self.current == Tab::Groups => {
                if let Some((id, _)) = self.cursored_daemon_for_admin() {
                    self.filter_logs_for_id(id);
                }
            }
            KeyCode::Char('n') if self.current == Tab::Audit => {
                self.audit_limit = match self.audit_limit {
                    None => Some(25),
                    Some(25) => Some(100),
                    _ => None,
                };
            }
            // LIST tab actions on the cursored node: `c` cordon,
            // `C` uncordon, `d` drain (5-minute default window).
            KeyCode::Char('c') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::Cordon);
            }
            KeyCode::Char('C') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::Uncordon);
            }
            KeyCode::Char('d') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::Drain);
            }
            KeyCode::Char('m') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::EnterMaintenance);
            }
            KeyCode::Char('M') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::ExitMaintenance);
            }
            KeyCode::Char('a') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::ClearAvoidList);
            }
            KeyCode::Char('i') if self.current == Tab::Nodes => {
                self.propose_node_action(NodeActionKind::InvalidatePlacement);
            }
            KeyCode::Char('D') if self.current == Tab::Nodes => {
                self.propose_drop_replicas();
            }
            // ICE break-glass on NODES tab: `F` freeze, `T` thaw,
            // `A` flush avoid lists (global scope). Cluster-wide
            // except where noted; capital letters distinguish
            // from routine commands.
            KeyCode::Char('F') if self.current == Tab::Nodes => {
                self.propose_ice_freeze();
            }
            KeyCode::Char('T') if self.current == Tab::Nodes => {
                self.propose_ice_thaw();
            }
            KeyCode::Char('A') if self.current == Tab::Nodes => {
                self.propose_ice_flush_avoid_lists();
            }
            _ => {}
        }
    }

    fn propose_ice_freeze(&mut self) {
        use crate::widgets::param_input::ParamInputPurpose;
        let purpose = ParamInputPurpose::IceFreezeTtl;
        let buffer = purpose.default_buffer().to_string();
        self.modal = Some(Modal::ParamInput {
            purpose,
            buffer,
            error: None,
        });
    }

    /// Simulate `action` through the client, as the commit will be signed
    /// over, and keep the result whole for the confirmation (DECK-02). The
    /// preview the operator approves is then the proposal the commit
    /// executes. `None`, with a toast, if the client refuses to simulate.
    fn approve_ice(
        &mut self,
        action: net_sdk::deck::IceActionProposal,
    ) -> Option<crate::widgets::confirm::ApprovedIce> {
        use futures::FutureExt as _;
        use net_sdk::deck::IceActionProposal as A;
        let deck = Arc::clone(&self.deck);
        let ice = deck.ice();
        let proposal = match action {
            A::FreezeCluster { ttl } => ice.freeze_cluster(ttl),
            A::ThawCluster => ice.thaw_cluster(),
            A::FlushAvoidLists { scope } => ice.flush_avoid_lists(scope),
            A::ForceEvictReplica { chain, victim } => ice.force_evict_replica(chain, victim),
            A::ForceRestartDaemon { daemon } => ice.force_restart_daemon(daemon),
            A::ForceCutover { chain, target } => ice.force_cutover(chain, target),
            A::KillMigration { migration } => ice.kill_migration(migration),
            other => {
                self.set_toast(format!(
                    "ICE {} has no confirmation in the deck",
                    other.kind()
                ));
                return None;
            }
        };
        // `simulate` reads the snapshot and returns without awaiting.
        match proposal.simulate().now_or_never() {
            Some(Ok(simulated)) => Some(crate::widgets::confirm::ApprovedIce::new(&simulated)),
            Some(Err(err)) => {
                self.set_toast(format!("ICE simulate failed — {err}"));
                None
            }
            None => {
                self.set_toast("ICE simulate did not complete");
                None
            }
        }
    }

    fn propose_ice_thaw(&mut self) {
        use net_sdk::deck::IceActionProposal;
        let action = IceActionProposal::ThawCluster;
        let Some(approved) = self.approve_ice(action) else {
            return;
        };
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::IceThawCluster { approved },
        ));
    }

    fn propose_drop_replicas(&mut self) {
        let Some(node) = self.cursored_node() else {
            return;
        };
        // Default: every chain this node currently holds. The
        // operator confirms before any commit fires.
        let chains: Vec<u64> = self
            .snapshot
            .replicas
            .iter()
            .filter(|(_, r)| r.holders.contains(&node))
            .map(|(chain, _)| *chain)
            .collect();
        let node_display = self.node_display(node);
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::DropReplicas {
                node,
                node_display,
                chains,
            },
        ));
    }

    fn propose_ice_flush_avoid_lists(&mut self) {
        use net_sdk::deck::{AvoidScope, IceActionProposal};
        let action = IceActionProposal::FlushAvoidLists {
            scope: AvoidScope::Global,
        };
        let Some(approved) = self.approve_ice(action) else {
            return;
        };
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::IceFlushAvoidLists { approved },
        ));
    }

    fn propose_ice_force_restart_daemon(&mut self) {
        use net_sdk::deck::{DaemonRef, IceActionProposal};
        // Same resolver as `propose_restart_all_daemons`: works
        // from the Daemon page, the GROUPS lineage view, and
        // the DAEMONS flat list.
        let Some((daemon_id, daemon)) = self.cursored_daemon_for_admin() else {
            return;
        };
        let daemon_name = daemon.name.clone();
        let action = IceActionProposal::ForceRestartDaemon {
            daemon: DaemonRef {
                id: daemon_id,
                name: daemon_name.clone(),
            },
        };
        let Some(approved) = self.approve_ice(action) else {
            return;
        };
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::IceForceRestartDaemon {
                daemon_id,
                daemon_name,
                approved,
            },
        ));
    }

    fn clamp_nodes_cursor(&mut self) {
        // NODES table is `[local, ...peers]` — the local row
        // always sits at index 0, so the clamp upper bound is
        // 1 + peers.len(). Same shape for `clamp_netmap_cursor`
        // since NET.MAP includes the local node at the center.
        let n = 1 + self.snapshot.peers.len();
        if n == 0 {
            self.nodes_cursor = 0;
        } else if self.nodes_cursor >= n {
            self.nodes_cursor = n - 1;
        }
    }

    fn clamp_netmap_cursor(&mut self) {
        // NET.MAP's project_live_peers prepends the local node
        // before remote peers, so the layout's index space is
        // `[local, ...peers]` — same shape as NODES.
        let n = 1 + self.snapshot.peers.len();
        if n == 0 {
            self.netmap_cursor = 0;
        } else if self.netmap_cursor >= n {
            self.netmap_cursor = n - 1;
        }
    }

    fn clamp_dataforts_cursor(&mut self) {
        // DATAFORTS lists one row per datafort node (local +
        // every peer carrying a dataforts cap), not per blob
        // adapter. Pinning to `blob_adapters.len()` stuck the
        // cursor at 3 even when 7 dataforts were rendered.
        let n = self.collect_dataforts().len();
        if n == 0 {
            self.dataforts_cursor = 0;
        } else if self.dataforts_cursor >= n {
            self.dataforts_cursor = n - 1;
        }
    }

    fn clamp_replica_cursor(&mut self) {
        let n = self.snapshot.replicas.len();
        if n == 0 {
            self.replica_cursor = 0;
        } else if self.replica_cursor >= n {
            self.replica_cursor = n - 1;
        }
    }

    fn clamp_migration_cursor(&mut self) {
        let n = self.snapshot.in_flight_migrations.len();
        if n == 0 {
            self.migration_cursor = 0;
        } else if self.migration_cursor >= n {
            self.migration_cursor = n - 1;
        }
    }

    /// Number of FAILURES rows the render path will actually
    /// emit given the current `/` search needle. Held under the
    /// records lock to avoid cloning the full tail just to
    /// count it.
    fn visible_failures_count(&self) -> usize {
        let needle = self.failures_search.to_ascii_lowercase();
        let records = self.failures_tail.records.lock();
        if needle.is_empty() {
            return records.len();
        }
        records
            .iter()
            .filter(|r| tabs::failures::record_matches(r, &needle))
            .count()
    }

    /// Number of BLOBS rows the render path will actually emit
    /// given the current `/` search needle. Mirrors
    /// [`Self::visible_failures_count`].
    fn visible_blobs_count(&self) -> usize {
        let needle = self.blobs_search.to_ascii_lowercase();
        let records = self.blobs_tail.records.lock();
        if needle.is_empty() {
            return records.len();
        }
        records
            .iter()
            .filter(|r| tabs::blobs::record_matches(r, &needle))
            .count()
    }

    fn clamp_failures_cursor(&mut self) {
        // Clamp against the filtered count so the cursor + Enter
        // target stay coherent with the visible rows when a `/`
        // search narrows the list.
        let n = self.visible_failures_count();
        if n == 0 {
            self.failures_cursor = 0;
        } else if self.failures_cursor >= n {
            self.failures_cursor = n - 1;
        }
    }

    fn clamp_blobs_cursor(&mut self) {
        let n = self.visible_blobs_count();
        if n == 0 {
            self.blobs_cursor = 0;
        } else if self.blobs_cursor >= n {
            self.blobs_cursor = n - 1;
        }
    }

    /// Count gateway export rows the panel will render. Reads
    /// `DeckClient::gateway_exports()` for the live path; under
    /// `--features demo` the count comes from the fixture so
    /// `gateways_cursor` clamps correctly even when no real
    /// gateway is wired.
    fn gateway_row_count(&self) -> usize {
        let n = self.deck.gateway_exports().len();
        #[cfg(feature = "demo")]
        {
            if n == 0 && self.deck.gateway_stats().is_none() {
                return crate::demo::fixtures::gateways().1.len();
            }
        }
        n
    }

    fn clamp_gateways_cursor(&mut self) {
        let n = self.gateway_row_count();
        if n == 0 {
            self.gateways_cursor = 0;
        } else if self.gateways_cursor >= n {
            self.gateways_cursor = n - 1;
        }
    }

    /// Count subnet rollup rows the panel will render. Same
    /// demo-fixture fallback shape as `gateway_row_count`.
    fn subnet_row_count(&self) -> usize {
        self.subnet_rollups_with_local().1.len()
    }

    fn clamp_subnets_cursor(&mut self) {
        let n = self.subnet_row_count();
        if n == 0 {
            self.subnets_cursor = 0;
        } else if self.subnets_cursor >= n {
            self.subnets_cursor = n - 1;
        }
    }

    /// Count buffered summaries the AGGREGATORS panel will
    /// render. Falls back to the fixture when the deck has no
    /// AggregatorDaemon wired.
    fn aggregator_row_count(&self) -> usize {
        match self.deck.aggregator_snapshot() {
            Some(snap) => snap.summaries.len(),
            None => {
                #[cfg(feature = "demo")]
                {
                    crate::demo::fixtures::aggregator().summaries.len()
                }
                #[cfg(not(feature = "demo"))]
                {
                    0
                }
            }
        }
    }

    fn clamp_aggregators_cursor(&mut self) {
        let n = self.aggregator_row_count();
        if n == 0 {
            self.aggregators_cursor = 0;
        } else if self.aggregators_cursor >= n {
            self.aggregators_cursor = n - 1;
        }
    }

    /// Absorb a single keypress into the active tab's search
    /// buffer. `Enter` commits (filter stays active), `Esc`
    /// cancels and clears, `Backspace` pops, any printable char
    /// appends. Non-handled keys are dropped so they don't leak
    /// to the normal binding table.
    fn on_search_key(&mut self, code: KeyCode) {
        let (buffer, editing) = if self.logs_search_editing {
            (&mut self.logs_search, &mut self.logs_search_editing)
        } else if self.audit_search_editing {
            (&mut self.audit_search, &mut self.audit_search_editing)
        } else if self.failures_search_editing {
            (&mut self.failures_search, &mut self.failures_search_editing)
        } else if self.blobs_search_editing {
            (&mut self.blobs_search, &mut self.blobs_search_editing)
        } else {
            return;
        };
        match code {
            KeyCode::Enter => *editing = false,
            KeyCode::Esc => {
                *editing = false;
                buffer.clear();
            }
            KeyCode::Backspace => {
                buffer.pop();
            }
            KeyCode::Char(c) => buffer.push(c),
            _ => {}
        }
    }

    fn cursor_to_top(&mut self) {
        match self.current {
            Tab::NetMap => self.netmap_cursor = 0,
            Tab::Dataforts => self.dataforts_cursor = 0,
            Tab::Nodes => self.nodes_cursor = 0,
            Tab::Daemons => self.daemons_cursor = 0,
            Tab::Replicas => self.replica_cursor = 0,
            Tab::Migrations => self.migration_cursor = 0,
            Tab::Failures => self.failures_cursor = 0,
            Tab::Blobs => self.blobs_cursor = 0,
            Tab::Gateways => self.gateways_cursor = 0,
            Tab::Subnets => self.subnets_cursor = 0,
            Tab::Aggregators => self.aggregators_cursor = 0,
            Tab::Groups => self.groups_cursor = DaemonCursor::default(),
            _ => {}
        }
    }

    fn cursor_to_bottom(&mut self) {
        match self.current {
            Tab::NetMap => {
                // `[local, ...peers]` — local always present.
                let n = 1 + self.snapshot.peers.len();
                self.netmap_cursor = n.saturating_sub(1);
            }
            Tab::Dataforts => {
                // The rendered list is `1 local + N remote
                // dataforts`, sourced from `collect_dataforts()`.
                // `blob_adapters.len()` only counts the local
                // node's wired blob adapters and skips the
                // remote-datafort rows entirely; using it here
                // landed the cursor at the wrong row whenever a
                // peer advertised `dataforts.blob.storage`.
                let n = self.collect_dataforts().len();
                self.dataforts_cursor = n.saturating_sub(1);
            }
            Tab::Nodes => {
                // `[local, ...peers]` — local always present, so
                // total rows = 1 + peers.len().
                let n = 1 + self.snapshot.peers.len();
                self.nodes_cursor = n.saturating_sub(1);
            }
            Tab::Daemons => {
                let n = tabs::daemons::total_daemons(&self.snapshot);
                self.daemons_cursor = n.saturating_sub(1);
            }
            Tab::Replicas => {
                let n = self.snapshot.replicas.len();
                self.replica_cursor = n.saturating_sub(1);
            }
            Tab::Migrations => {
                let n = self.snapshot.in_flight_migrations.len();
                self.migration_cursor = n.saturating_sub(1);
            }
            Tab::Failures => {
                let n = self.visible_failures_count();
                self.failures_cursor = n.saturating_sub(1);
            }
            Tab::Blobs => {
                let n = self.visible_blobs_count();
                self.blobs_cursor = n.saturating_sub(1);
            }
            Tab::Gateways => {
                let n = self.gateway_row_count();
                self.gateways_cursor = n.saturating_sub(1);
            }
            Tab::Subnets => {
                let n = self.subnet_row_count();
                self.subnets_cursor = n.saturating_sub(1);
            }
            Tab::Aggregators => {
                let n = self.aggregator_row_count();
                self.aggregators_cursor = n.saturating_sub(1);
            }
            Tab::Groups => {
                let groups = crate::lineage::group_daemons(&self.snapshot.daemons);
                if let Some(last) = groups.len().checked_sub(1) {
                    self.groups_cursor.group = last;
                    self.groups_cursor.member = groups[last].members.len().saturating_sub(1);
                }
            }
            _ => {}
        }
    }

    fn propose_ice_force_cutover(&mut self) {
        let Some((chain, _)) = self.snapshot.replicas.iter().nth(self.replica_cursor) else {
            return;
        };
        self.modal = Some(Modal::PickNode {
            purpose: crate::widgets::pick_node::PickNodePurpose::ForceCutoverTarget {
                chain: *chain,
            },
            cursor: 0,
        });
    }

    fn propose_ice_force_evict_replica(&mut self) {
        // Open a picker over the cursored chain's holders. The
        // Enter handler transitions into the Confirm modal once
        // the operator chooses which holder to evict.
        let Some((chain, replica)) = self.snapshot.replicas.iter().nth(self.replica_cursor) else {
            return;
        };
        if replica.holders.is_empty() {
            return; // chain has no holders; nothing to evict
        }
        self.modal = Some(Modal::PickNode {
            purpose: crate::widgets::pick_node::PickNodePurpose::ForceEvictHolder { chain: *chain },
            cursor: 0,
        });
    }

    fn propose_ice_kill_migration(&mut self) {
        use net_sdk::deck::IceActionProposal;
        let Some(m) = self
            .snapshot
            .in_flight_migrations
            .get(self.migration_cursor)
        else {
            return;
        };
        let migration = m.daemon_origin;
        let action = IceActionProposal::KillMigration { migration };
        let Some(approved) = self.approve_ice(action) else {
            return;
        };
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::IceKillMigration {
                migration,
                approved,
            },
        ));
    }

    /// Resolve the NodeId the active admin action should target.
    /// When the NODE page is open, that's the focused node;
    /// otherwise the cursored peer on NODES. Returns `None`
    /// only when nothing is focused and the peers map is empty.
    pub fn cursored_node(&self) -> Option<u64> {
        if let Some(focus) = self.node_focus.as_ref() {
            return Some(focus.id);
        }
        // NODES table is `[local, ...peers]` — cursor 0 maps to
        // `this_node`, 1..=N to peers.iter().nth(N - 1). Match
        // the table's render order so admin actions land on
        // the row the operator's eye is on.
        if self.nodes_cursor == 0 {
            return Some(self.this_node);
        }
        self.snapshot
            .peers
            .keys()
            .nth(self.nodes_cursor - 1)
            .copied()
    }

    fn propose_node_action(&mut self, kind: NodeActionKind) {
        let Some(node) = self.cursored_node() else {
            return;
        };
        let node_display = self.node_display(node);
        // Drain takes an operator-typed window, so it routes
        // through ParamInput rather than building a Confirm
        // directly with the hardcoded default.
        if matches!(kind, NodeActionKind::Drain) {
            use crate::widgets::param_input::ParamInputPurpose;
            let purpose = ParamInputPurpose::DrainWindow { node, node_display };
            let buffer = purpose.default_buffer().to_string();
            self.modal = Some(Modal::ParamInput {
                purpose,
                buffer,
                error: None,
            });
            return;
        }
        let action = match kind {
            NodeActionKind::Cordon => {
                crate::widgets::confirm::ConfirmAction::Cordon { node, node_display }
            }
            NodeActionKind::Uncordon => {
                crate::widgets::confirm::ConfirmAction::Uncordon { node, node_display }
            }
            NodeActionKind::Drain => unreachable!("Drain handled above"),
            NodeActionKind::EnterMaintenance => {
                crate::widgets::confirm::ConfirmAction::EnterMaintenance {
                    node,
                    node_display,
                    drain_for: None,
                }
            }
            NodeActionKind::ExitMaintenance => {
                crate::widgets::confirm::ConfirmAction::ExitMaintenance { node, node_display }
            }
            NodeActionKind::ClearAvoidList => {
                crate::widgets::confirm::ConfirmAction::ClearAvoidList { node, node_display }
            }
            NodeActionKind::InvalidatePlacement => {
                crate::widgets::confirm::ConfirmAction::InvalidatePlacement { node, node_display }
            }
        };
        self.modal = Some(Modal::Confirm(action));
    }

    fn on_modal_key(&mut self, code: KeyCode, _mods: KeyModifiers) {
        // ParamInput is a typing surface — every Char (including
        // `q`) goes into the buffer, so it must be dispatched
        // before the normal `q`/Esc dismiss logic.
        if matches!(self.modal, Some(Modal::ParamInput { .. })) {
            self.on_param_input_key(code);
            return;
        }
        match code {
            // Help overlay toggles off on `?` as well as the
            // standard dismiss keys.
            KeyCode::Char('?') if matches!(self.modal, Some(Modal::Help)) => {
                self.modal = None;
            }
            KeyCode::Esc | KeyCode::Char('q') => {
                self.modal = None;
            }
            // Cursor navigation inside the PickNode modal.
            KeyCode::Char('j' | 's') | KeyCode::Down
                if matches!(self.modal, Some(Modal::PickNode { .. })) =>
            {
                if let Some(Modal::PickNode { cursor, .. }) = self.modal.as_mut() {
                    *cursor = cursor.saturating_add(1);
                }
                self.clamp_pick_cursor();
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up
                if matches!(self.modal, Some(Modal::PickNode { .. })) =>
            {
                if let Some(Modal::PickNode { cursor, .. }) = self.modal.as_mut() {
                    *cursor = cursor.saturating_sub(1);
                }
            }
            // Cluster picker cursor.
            KeyCode::Char('j' | 's') | KeyCode::Down
                if matches!(self.modal, Some(Modal::ClusterPicker { .. })) =>
            {
                if let Some(Modal::ClusterPicker { cursor, sorted }) = self.modal.as_mut() {
                    let n = 1 + sorted.len();
                    *cursor = (*cursor + 1).min(n.saturating_sub(1));
                }
            }
            KeyCode::Char('k' | 'w') | KeyCode::Up
                if matches!(self.modal, Some(Modal::ClusterPicker { .. })) =>
            {
                if let Some(Modal::ClusterPicker { cursor, .. }) = self.modal.as_mut() {
                    *cursor = cursor.saturating_sub(1);
                }
            }
            KeyCode::Enter | KeyCode::Char(' ') => {
                let modal = self.modal.take();
                match modal {
                    Some(Modal::Confirm(action)) => self.dispatch_confirm(action),
                    Some(Modal::PickNode { purpose, cursor }) => {
                        self.commit_pick(purpose, cursor);
                    }
                    Some(Modal::ClusterPicker { cursor, .. }) => {
                        self.commit_cluster_pick(cursor);
                    }
                    // BlobDetail: Enter opens the NODE page for
                    // the host (the modal already shows the
                    // host id.label — Enter is the jump). Esc
                    // / q close without navigating.
                    Some(Modal::BlobDetail {
                        host_id,
                        host_label,
                        ..
                    }) => {
                        self.focus_host(host_id, host_label);
                    }
                    // ^ host_label is now Option<String>; moved
                    // by `take()` above so this is the owning
                    // copy.
                    // ExportDone is informational — Enter closes.
                    Some(Modal::ExportDone { .. }) => {}
                    // ParamInput is intercepted earlier in this
                    // function; reaching here would be a bug.
                    Some(Modal::ParamInput { .. }) => {}
                    Some(Modal::Help) | None => {}
                }
            }
            _ => {}
        }
    }

    /// Absorb a single keypress into the ParamInput modal's
    /// buffer. Backspace pops, Enter parses+commits (or stashes
    /// an error), Esc cancels the whole modal, and any printable
    /// char extends the buffer.
    fn on_param_input_key(&mut self, code: KeyCode) {
        match code {
            KeyCode::Esc => self.modal = None,
            KeyCode::Enter => self.commit_param_input(),
            KeyCode::Backspace => {
                if let Some(Modal::ParamInput { buffer, error, .. }) = self.modal.as_mut() {
                    buffer.pop();
                    *error = None;
                }
            }
            KeyCode::Char(c) => {
                if let Some(Modal::ParamInput { buffer, error, .. }) = self.modal.as_mut() {
                    if buffer.chars().count() < crate::widgets::param_input::MAX_BUFFER_LEN {
                        buffer.push(c);
                        *error = None;
                    }
                }
            }
            _ => {}
        }
    }

    /// Try to parse the current ParamInput buffer; on success,
    /// transition to a `Confirm` modal carrying the parsed
    /// value. On failure, restash the modal with an error
    /// string so the operator can keep editing.
    fn commit_param_input(&mut self) {
        use crate::widgets::param_input::{parse_duration, ParamInputPurpose};
        let modal = self.modal.take();
        let Some(Modal::ParamInput {
            purpose, buffer, ..
        }) = modal
        else {
            return;
        };
        let parsed = match parse_duration(&buffer) {
            Ok(d) => d,
            Err(err) => {
                self.modal = Some(Modal::ParamInput {
                    purpose,
                    buffer,
                    error: Some(err),
                });
                return;
            }
        };
        let (min, max) = purpose.range();
        if parsed < min || parsed > max {
            self.modal = Some(Modal::ParamInput {
                purpose,
                buffer,
                error: Some(format!(
                    "out of range ({}..={})",
                    crate::widgets::param_input::fmt_duration(min),
                    crate::widgets::param_input::fmt_duration(max),
                )),
            });
            return;
        }
        match purpose {
            ParamInputPurpose::DrainWindow { node, node_display } => {
                self.modal = Some(Modal::Confirm(
                    crate::widgets::confirm::ConfirmAction::Drain {
                        node,
                        node_display,
                        drain_for: parsed,
                    },
                ));
            }
            ParamInputPurpose::IceFreezeTtl => {
                use net_sdk::deck::IceActionProposal;
                let action = IceActionProposal::FreezeCluster { ttl: parsed };
                let Some(approved) = self.approve_ice(action) else {
                    return;
                };
                self.modal = Some(Modal::Confirm(
                    crate::widgets::confirm::ConfirmAction::IceFreezeCluster {
                        ttl: parsed,
                        approved,
                    },
                ));
            }
        }
    }

    /// Clamp the picker cursor against the candidate set the
    /// current `PickNodePurpose` would offer.
    fn clamp_pick_cursor(&mut self) {
        let n = match self.modal.as_ref() {
            Some(Modal::PickNode { purpose, .. }) => {
                purpose.candidates(&self.snapshot, self.this_node).len()
            }
            _ => return,
        };
        if let Some(Modal::PickNode { cursor, .. }) = self.modal.as_mut() {
            if n == 0 {
                *cursor = 0;
            } else if *cursor >= n {
                *cursor = n - 1;
            }
        }
    }

    /// Transition from `PickNode` to `Confirm` once the
    /// operator presses Enter — bake the cursored candidate
    /// into the appropriate ICE action variant.
    fn commit_pick(&mut self, purpose: crate::widgets::pick_node::PickNodePurpose, cursor: usize) {
        use net_sdk::deck::IceActionProposal;
        let candidates = purpose.candidates(&self.snapshot, self.this_node);
        let Some(picked) = candidates.get(cursor).copied() else {
            return;
        };
        let picked_display = self.node_display(picked);
        match purpose {
            crate::widgets::pick_node::PickNodePurpose::ForceCutoverTarget { chain } => {
                let action = IceActionProposal::ForceCutover {
                    chain,
                    target: picked,
                };
                let Some(approved) = self.approve_ice(action) else {
                    return;
                };
                self.modal = Some(Modal::Confirm(
                    crate::widgets::confirm::ConfirmAction::IceForceCutover {
                        chain,
                        target_display: picked_display,
                        approved,
                    },
                ));
            }
            crate::widgets::pick_node::PickNodePurpose::ForceEvictHolder { chain } => {
                let action = IceActionProposal::ForceEvictReplica {
                    chain,
                    victim: picked,
                };
                let Some(approved) = self.approve_ice(action) else {
                    return;
                };
                self.modal = Some(Modal::Confirm(
                    crate::widgets::confirm::ConfirmAction::IceForceEvictReplica {
                        chain,
                        victim_display: picked_display,
                        approved,
                    },
                ));
            }
        }
    }

    /// Build a restart-all-daemons confirmation for the
    /// cursored daemon's host node. No-op if no daemon is
    /// selected (empty snapshot, etc.).
    /// Resolve the daemon the operator's cursor is on for an
    /// admin action. Priority:
    ///   1. An open Daemon page (`daemon_focus`).
    ///   2. The DAEMONS flat-list cursor (when on `Tab::Daemons`).
    ///   3. The GROUPS lineage-view cursor (when on `Tab::Groups`).
    ///
    /// Returns `None` when the operator's context isn't one of
    /// the above, or when the snapshot has no daemons at the
    /// resolved index.
    fn cursored_daemon_for_admin(&self) -> Option<(u64, net_sdk::deck::DaemonSnapshot)> {
        if let Some(focus) = self.daemon_focus.as_ref() {
            return Some((focus.id, focus.snapshot.clone()));
        }
        let groups = crate::lineage::group_daemons(&self.snapshot.daemons);
        match self.current {
            Tab::Daemons => {
                // DAEMONS tab walks the same flat order
                // `focus_daemons_cursored` uses.
                let mut idx = 0usize;
                for g in &groups {
                    for m in &g.members {
                        if idx == self.daemons_cursor {
                            return Some((m.id, m.daemon.clone()));
                        }
                        idx += 1;
                    }
                }
                None
            }
            Tab::Groups => groups
                .get(self.groups_cursor.group)
                .and_then(|g| g.members.get(self.groups_cursor.member))
                .map(|m| (m.id, m.daemon.clone())),
            _ => None,
        }
    }

    /// Drain the cursored daemon's host. Opens the same
    /// ParamInput modal `propose_node_action(Drain)` uses, with
    /// the daemon's placement node as the target. The substrate
    /// doesn't model a per-daemon drain; the closest meaningful
    /// action is "drain the host this daemon runs on," which
    /// triggers the cluster to migrate all daemons off, this one
    /// included.
    fn propose_drain_daemon_host(&mut self) {
        use crate::widgets::param_input::ParamInputPurpose;
        let Some((_, daemon)) = self.cursored_daemon_for_admin() else {
            return;
        };
        let node = daemon.placement;
        let node_display = self.node_display(node);
        let purpose = ParamInputPurpose::DrainWindow { node, node_display };
        let buffer = purpose.default_buffer().to_string();
        self.modal = Some(Modal::ParamInput {
            purpose,
            buffer,
            error: None,
        });
    }

    fn propose_restart_all_daemons(&mut self) {
        // Routes the action to the cursored daemon's host —
        // works from the Daemon page, the GROUPS lineage view,
        // and the DAEMONS flat list.
        let Some((_, daemon)) = self.cursored_daemon_for_admin() else {
            return;
        };
        let node = daemon.placement;
        let node_display = self.node_display(node);
        let daemon_count = self
            .snapshot
            .daemons
            .values()
            .filter(|d| d.placement == node)
            .count();
        self.modal = Some(Modal::Confirm(
            crate::widgets::confirm::ConfirmAction::RestartAllDaemons {
                node,
                node_display,
                daemon_count,
            },
        ));
    }

    /// Spawn a tokio task that fires the SDK call corresponding
    /// to the confirmed action. Routine admin failures surface
    /// as a footer toast; ICE failures additionally surface
    /// through the audit ring via `dispatch_ice`. The
    /// `JoinHandle` is stashed on `pending_admin` so a quit
    /// (q / Ctrl-C) can await any still-running dispatches
    /// before tearing down the harness — operators see the
    /// outcome land instead of the RPC getting cancelled mid-
    /// flight on shutdown.
    fn dispatch_confirm(&self, action: crate::widgets::confirm::ConfirmAction) {
        let deck = Arc::clone(&self.deck);
        let toast_tx = self.toast_tx.clone();
        let handle = tokio::spawn(async move {
            use crate::widgets::confirm::ConfirmAction;
            let report_routine = |kind: &str, res: Result<_, _>| {
                if let Err(err) = res {
                    let _ = toast_tx.send(format!("{kind} failed — {err}"));
                }
            };
            match action {
                ConfirmAction::RestartAllDaemons { node, .. } => {
                    report_routine(
                        "restart_all_daemons",
                        deck.admin().restart_all_daemons(node).await,
                    );
                }
                ConfirmAction::Cordon { node, .. } => {
                    report_routine("cordon", deck.admin().cordon(node).await);
                }
                ConfirmAction::Uncordon { node, .. } => {
                    report_routine("uncordon", deck.admin().uncordon(node).await);
                }
                ConfirmAction::Drain {
                    node, drain_for, ..
                } => {
                    report_routine("drain", deck.admin().drain(node, drain_for).await);
                }
                ConfirmAction::EnterMaintenance {
                    node, drain_for, ..
                } => {
                    report_routine(
                        "enter_maintenance",
                        deck.admin().enter_maintenance(node, drain_for).await,
                    );
                }
                ConfirmAction::ExitMaintenance { node, .. } => {
                    report_routine(
                        "exit_maintenance",
                        deck.admin().exit_maintenance(node).await,
                    );
                }
                ConfirmAction::ClearAvoidList { node, .. } => {
                    report_routine(
                        "clear_avoid_list",
                        deck.admin().clear_avoid_list(node).await,
                    );
                }
                ConfirmAction::InvalidatePlacement { node, .. } => {
                    report_routine(
                        "invalidate_placement",
                        deck.admin().invalidate_placement(node).await,
                    );
                }
                // Every ICE confirmation commits the proposal it showed
                // (DECK-02), never a fresh simulation.
                ConfirmAction::IceFreezeCluster { approved, .. }
                | ConfirmAction::IceThawCluster { approved }
                | ConfirmAction::IceForceRestartDaemon { approved, .. }
                | ConfirmAction::IceFlushAvoidLists { approved }
                | ConfirmAction::IceKillMigration { approved, .. }
                | ConfirmAction::IceForceEvictReplica { approved, .. }
                | ConfirmAction::IceForceCutover { approved, .. } => {
                    dispatch_ice(&deck, approved, toast_tx.clone()).await;
                }
                ConfirmAction::DropReplicas { node, chains, .. } => {
                    report_routine(
                        "drop_replicas",
                        deck.admin().drop_replicas(node, chains).await,
                    );
                }
            }
        });
        // Stash the handle so shutdown can await it. Also drop
        // any already-finished handles while we have the lock,
        // so a long session doesn't accumulate dead entries.
        let mut pending = self.pending_admin.lock();
        pending.retain(|h| !h.is_finished());
        pending.push(handle);
    }

    /// Clamp the daemon cursor against the current snapshot's
    /// live lineage groups. With no daemons in the snapshot
    /// the cursor is reset to (0, 0) — the fixture tab uses
    /// hardcoded constants in that case.
    fn clamp_groups_cursor(&mut self) {
        let groups = crate::lineage::group_daemons(&self.snapshot.daemons);
        if groups.is_empty() {
            self.groups_cursor = DaemonCursor::default();
            return;
        }
        if self.groups_cursor.group >= groups.len() {
            self.groups_cursor.group = groups.len() - 1;
        }
        let n_members = groups[self.groups_cursor.group].members.len();
        if n_members == 0 {
            self.groups_cursor.member = 0;
        } else if self.groups_cursor.member >= n_members {
            self.groups_cursor.member = n_members - 1;
        }
    }

    /// Clamp the DAEMONS flat-table cursor.
    fn clamp_daemons_cursor(&mut self) {
        let n = tabs::daemons::total_daemons(&self.snapshot);
        if n == 0 {
            self.daemons_cursor = 0;
        } else if self.daemons_cursor >= n {
            self.daemons_cursor = n - 1;
        }
    }

    fn draw(&self, frame: &mut Frame<'_>) {
        let area = frame.area();
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(1), // top status line
                Constraint::Length(1), // tab bar
                Constraint::Length(1), // rule
                Constraint::Min(0),    // body
                Constraint::Length(1), // footer
            ])
            .split(area);
        widgets::status_bar::render(frame, chunks[0], self);
        widgets::tab_bar::render(frame, chunks[1], self.current);
        widgets::rule::render(frame, chunks[2]);
        // Daemon focus pre-empts the tab's normal body. The
        // operator drilled into a daemon (from DAEMONS, GROUPS,
        // or a NODE page's placement row); the Daemon page owns
        // the body until they Esc out.
        if let Some(focus) = self.daemon_focus.as_ref() {
            let logs = self.logs_tail.snapshot();
            tabs::daemon_page::render(
                frame,
                chunks[3],
                focus,
                &self.snapshot,
                &logs,
                self.this_node,
            );
            widgets::footer::render(
                frame,
                chunks[4],
                self.current,
                widgets::footer::FocusKind::Daemon,
                self.toast.as_ref().map(|(s, _)| s.as_str()),
            );
            self.render_modal_overlay(frame, area);
            return;
        }
        // Node focus pre-empts the tab's normal body — the
        // operator drilled into a peer; the page owns the
        // body until they Esc out.
        if let Some(focus) = self.node_focus.as_ref() {
            let has_blob = focus
                .peer
                .capability_set
                .iter()
                .any(|c| c == "dataforts.blob.storage");
            let has_greedy = focus
                .peer
                .capability_set
                .iter()
                .any(|c| c == "greedy.cache" || c == "dataforts.greedy.cache");
            let datafort = if has_blob || has_greedy {
                Some(self.datafort_view_for(focus.id))
            } else {
                None
            };
            tabs::node_page::render(frame, chunks[3], focus, &self.snapshot, datafort.as_ref());
            widgets::footer::render(
                frame,
                chunks[4],
                self.current,
                widgets::footer::FocusKind::Node,
                self.toast.as_ref().map(|(s, _)| s.as_str()),
            );
            // Modal overlay still renders on top in case one
            // is open (rare in focus mode but possible).
            self.render_modal_overlay(frame, area);
            return;
        }
        // SUBNET focus page — same pre-emption shape as the
        // node / daemon focus pages.
        if let Some(focus) = self.subnet_focus.as_ref() {
            let local_peer = self.local_peer_snapshot();
            let local_row = tabs::subnet_page::LocalMemberRow {
                id: self.this_node,
                peer: &local_peer,
                local_maintenance: &self.snapshot.local_maintenance,
            };
            tabs::subnet_page::render(
                frame,
                chunks[3],
                focus,
                &self.snapshot,
                Some(local_row),
                &self.rtc_anchors,
                &self.ice,
            );
            widgets::footer::render(
                frame,
                chunks[4],
                self.current,
                widgets::footer::FocusKind::Subnet,
                self.toast.as_ref().map(|(s, _)| s.as_str()),
            );
            self.render_modal_overlay(frame, area);
            return;
        }
        match self.current {
            Tab::NetMap => {
                let logs = self.logs_tail.snapshot();
                let local_peer = self.local_peer_snapshot();
                let local_anchor = tabs::net_map::LocalAnchor {
                    id: self.this_node,
                    peer: &local_peer,
                };
                tabs::net_map::render(
                    frame,
                    chunks[3],
                    self.tick,
                    Some(&self.snapshot),
                    self.netmap_cursor,
                    &logs,
                    Some(local_anchor),
                )
            }
            Tab::Nodes => {
                let local_peer = self.local_peer_snapshot();
                let local_row = tabs::nodes::LocalNodeRow {
                    id: self.this_node,
                    peer: &local_peer,
                    local_maintenance: &self.snapshot.local_maintenance,
                };
                tabs::nodes::render(
                    frame,
                    chunks[3],
                    Some(&self.snapshot),
                    self.nodes_cursor,
                    Some(local_row),
                    &self.rtc_anchors,
                    &self.ice,
                );
            }
            Tab::Daemons => {
                tabs::daemons::render(frame, chunks[3], Some(&self.snapshot), self.daemons_cursor)
            }
            Tab::Dataforts => {
                let entries = self.collect_dataforts();
                tabs::dataforts::render(frame, chunks[3], &entries, self.dataforts_cursor);
            }
            Tab::Nrpc => {
                let owned: Vec<crate::streams::NrpcCall>;
                let calls: &[crate::streams::NrpcCall] = match &self.nrpc_paused {
                    Some(frozen) => frozen.as_slice(),
                    None => {
                        // Render reads at frame rate; clone only
                        // the slice the table can show — bounded
                        // by the body height. The +8 cushion
                        // covers a redraw racing a resize. The
                        // pause toggle (rare keystroke) still
                        // uses the full `snapshot()` so the
                        // frozen view captures the whole ring.
                        let body_height = chunks[3].height as usize;
                        let visible_cap = body_height.saturating_sub(3).saturating_add(8);
                        owned = self.nrpc_tail.snapshot_tail(visible_cap);
                        owned.as_slice()
                    }
                };
                tabs::nrpc::render(frame, chunks[3], calls, self.nrpc_paused.is_some());
            }
            Tab::Groups => {
                let logs = self.logs_tail.snapshot();
                let local_node = self.local_node_card();
                tabs::groups::render(
                    frame,
                    chunks[3],
                    Some(&self.snapshot),
                    self.groups_cursor,
                    &local_node,
                    &logs,
                );
            }
            Tab::Logs => {
                // Live records come from the streaming tail
                // (Phase 4); a paused snapshot is a frozen Vec
                // captured at `[p]`-toggle time.
                // The grid is never taller than the body.
                let rows = chunks[3].height as usize;
                let (level, search) = (self.logs_min_level, self.logs_search.as_str());
                let log = match &self.logs_paused {
                    Some(frozen) => tabs::logs::LogWindow::of(frozen.iter(), rows, level, search),
                    None => self.logs_tail.window(rows, level, search),
                };
                tabs::logs::render(
                    frame,
                    chunks[3],
                    &log,
                    tabs::logs::LogsView {
                        min_level: self.logs_min_level,
                        paused: self.logs_paused.is_some(),
                        search: &self.logs_search,
                        search_editing: self.logs_search_editing,
                    },
                );
            }
            Tab::Audit => {
                let records = self.audit_tail.snapshot();
                tabs::audit::render(
                    frame,
                    chunks[3],
                    &records,
                    self.audit_force_only,
                    self.audit_limit,
                    &self.audit_search,
                    self.audit_search_editing,
                );
            }
            Tab::Replicas => {
                tabs::replicas::render(frame, chunks[3], Some(&self.snapshot), self.replica_cursor)
            }
            Tab::Migrations => tabs::migrations::render(
                frame,
                chunks[3],
                Some(&self.snapshot),
                self.migration_cursor,
                self.this_node,
            ),
            Tab::Failures => {
                let records = self.failures_tail.snapshot();
                tabs::failures::render(
                    frame,
                    chunks[3],
                    &records,
                    self.failures_cursor,
                    &self.failures_search,
                    self.failures_search_editing,
                );
            }
            Tab::Blobs => {
                let entries = self.blobs_tail.snapshot();
                tabs::blobs::render(
                    frame,
                    chunks[3],
                    &entries,
                    self.blobs_cursor,
                    &self.blobs_search,
                    self.blobs_search_editing,
                );
            }
            Tab::Subnets => {
                let agg_subnets = self.aggregator_source_subnets();
                let (local, rollups) = self.subnet_rollups_with_local();
                tabs::subnets::render(
                    frame,
                    chunks[3],
                    local,
                    &rollups,
                    &self.snapshot,
                    &agg_subnets,
                    self.subnets_cursor,
                )
            }
            Tab::Gateways => {
                tabs::gateways::render(frame, chunks[3], &self.deck, self.gateways_cursor)
            }
            Tab::Aggregators => {
                tabs::aggregators::render(frame, chunks[3], &self.deck, self.aggregators_cursor)
            }
        }
        widgets::footer::render(
            frame,
            chunks[4],
            self.current,
            widgets::footer::FocusKind::None,
            self.toast.as_ref().map(|(s, _)| s.as_str()),
        );

        self.render_modal_overlay(frame, area);
    }

    /// Render the active modal (if any) over the body. Hoisted
    /// out of `draw` so the focused-node early-return path can
    /// still surface modals (rare: a confirm-modal opened from
    /// the page itself once we add page-level actions).
    fn render_modal_overlay(&self, frame: &mut Frame<'_>, area: Rect) {
        match &self.modal {
            Some(Modal::Confirm(action)) => widgets::confirm::render(frame, area, action),
            Some(Modal::Help) => widgets::help::render(frame, area),
            Some(Modal::PickNode { purpose, cursor }) => {
                widgets::pick_node::render(
                    frame,
                    area,
                    purpose,
                    &self.snapshot,
                    self.this_node,
                    *cursor,
                );
            }
            Some(Modal::ParamInput {
                purpose,
                buffer,
                error,
            }) => {
                widgets::param_input::render(frame, area, purpose, buffer, error.as_deref());
            }
            Some(Modal::ClusterPicker { cursor, sorted }) => {
                widgets::cluster_picker::render(frame, area, sorted, &self.active_cluster, *cursor);
            }
            Some(Modal::BlobDetail {
                entry,
                host_id,
                host_label,
            }) => {
                widgets::blob_detail::render(frame, area, entry, *host_id, host_label.as_deref());
            }
            Some(Modal::ExportDone { outcome }) => {
                widgets::export_done::render(frame, area, outcome);
            }
            None => {}
        }
    }
}

#[cfg(test)]
mod anchor_cell_tests {
    use super::{AnchorAddresses, AnchorRollup, IceRollup};

    /// Draw the NODES tab into an offscreen terminal `width`
    /// columns wide and return every symbol it painted. Row-major,
    /// so a cell's text is contiguous in the result.
    fn nodes_tab_text_at(width: u16, rollup: &AnchorRollup) -> String {
        use ratatui::{backend::TestBackend, Terminal};

        let mut snapshot = net_sdk::deck::MeshOsSnapshot::default();
        snapshot
            .peers
            .insert(0xA11CE, net_sdk::deck::PeerSnapshot::default());
        let mut terminal = Terminal::new(TestBackend::new(width, 8)).expect("offscreen terminal");
        terminal
            .draw(|frame| {
                crate::tabs::nodes::render(
                    frame,
                    frame.area(),
                    Some(&snapshot),
                    0,
                    None,
                    rollup,
                    // No local row here, so the ICE column paints
                    // nothing either way: this helper is about the
                    // ANCHOR cell.
                    &IceRollup(Some(None)),
                );
            })
            .expect("draw NODES");
        terminal
            .backend()
            .buffer()
            .content
            .iter()
            .map(|cell| cell.symbol())
            .collect()
    }

    /// The same draw at 150 columns: wide enough that the ANCHOR
    /// column gets real width after the ten fixed columns and
    /// ICE's floor.
    fn nodes_tab_text(rollup: &AnchorRollup) -> String {
        nodes_tab_text_at(150, rollup)
    }

    /// **R6.** The NODES tab paints the rollup's addresses in the
    /// ANCHOR column, and a build that cannot read the fields says
    /// so instead of painting the `—` that means "not an anchor".
    #[test]
    fn the_anchor_column_paints_the_rollup_and_distinguishes_a_build_that_cannot_read_it() {
        let ingested = AnchorRollup(Some(
            [(
                0xA11CE,
                AnchorAddresses {
                    rtc_addr: Some("203.0.113.7:7101".to_string()),
                    rtc_stun_addr: None,
                    rtc_bootstrap: Some("https://anchor.example.com".to_string()),
                },
            )]
            .into_iter()
            .collect(),
        ));
        let painted = nodes_tab_text(&ingested);
        assert!(
            painted.contains("ANCHOR"),
            "the column must be in the header: {painted}"
        );
        assert!(
            painted.contains("203.0.113.7:7101"),
            "the announced RTC socket must reach the operator's screen, not just the \
             rollup: {painted}"
        );

        // Same peer, `webrtc` off: nothing was read, so the column
        // must not imply the peer is not an anchor.
        let painted = nodes_tab_text(&AnchorRollup(None));
        assert!(
            painted.contains("not in this build"),
            "a build that cannot read the anchor fields must say so: {painted}"
        );
        assert!(
            !painted.contains("203.0.113.7:7101"),
            "…and must not invent addresses it never read: {painted}"
        );
    }

    /// The ANCHOR cell prefers the address a browser aims ICE at,
    /// falls back to the bootstrap host, and never renders an
    /// announced anchor as if it were not one.
    #[test]
    fn the_anchor_cell_prefers_the_rtc_socket_then_the_bootstrap_host() {
        let both = AnchorAddresses {
            rtc_addr: Some("203.0.113.7:7101".to_string()),
            rtc_stun_addr: None,
            rtc_bootstrap: Some("https://anchor.example.com/rtc".to_string()),
        };
        assert_eq!(both.cell(), "203.0.113.7:7101");

        let url_only = AnchorAddresses {
            rtc_addr: None,
            rtc_stun_addr: None,
            rtc_bootstrap: Some("https://anchor.example.com/rtc".to_string()),
        };
        assert_eq!(url_only.cell(), "anchor.example.com");

        // An anchor that announced neither is still an anchor —
        // showing it as one is how an operator notices it is
        // unreachable, and a blank cell would read as "not an
        // anchor".
        assert_eq!(AnchorAddresses::default().cell(), "anchor (no address)");
    }

    /// **Stage 6.** An anchor that announced a separate STUN
    /// endpoint shows both; an anchor that announced none renders
    /// the string it rendered before the field existed.
    ///
    /// The second half is the one that matters: the field is off
    /// unless an operator configures it, so nearly every row in
    /// the field is the `None` case, and any placeholder there
    /// (`—`, `stun: -`, a trailing separator) would be a column
    /// full of noise announcing an option nobody took.
    ///
    /// Inverse receipt: make [`AnchorAddresses::cell`] append
    /// unconditionally — `format!("{base} stun {}", …unwrap_or("—"))`
    /// — and the `no_stun` assertion fails with
    /// `"203.0.113.7:7101 stun —"`; make it never append and the
    /// `announced` assertion fails with the bare RTC address, the
    /// endpoint a browser actually gathers against having silently
    /// not reached the operator.
    #[test]
    fn the_anchor_cell_appends_an_announced_stun_endpoint_and_adds_nothing_without_one() {
        let announced = AnchorAddresses {
            rtc_addr: Some("203.0.113.7:7101".to_string()),
            rtc_stun_addr: Some("203.0.113.7:7102".to_string()),
            rtc_bootstrap: Some("https://anchor.example.com".to_string()),
        };
        assert_eq!(
            announced.cell(),
            "203.0.113.7:7101 stun 203.0.113.7:7102",
            "both endpoints, labelled — the RTC socket a browser aims ICE at and the \
             distinct endpoint it gathers against"
        );

        let no_stun = AnchorAddresses {
            rtc_addr: Some("203.0.113.7:7101".to_string()),
            rtc_stun_addr: None,
            rtc_bootstrap: Some("https://anchor.example.com".to_string()),
        };
        assert_eq!(
            no_stun.cell(),
            "203.0.113.7:7101",
            "an anchor that configured no STUN endpoint renders exactly as it did \
             before Stage 6 — no placeholder that reads like a value"
        );
        assert_eq!(
            AnchorAddresses {
                rtc_addr: None,
                rtc_stun_addr: None,
                rtc_bootstrap: Some("https://anchor.example.com/rtc".to_string()),
            }
            .cell(),
            "anchor.example.com",
            "…and the bootstrap-host fallback is untouched too"
        );
    }

    /// **Stage 6, on the operator's actual screen.** Both endpoints
    /// are painted in full, and a mesh with no announced STUN
    /// endpoint paints the ANCHOR column exactly as it did before
    /// Stage 6 — same width, same text.
    ///
    /// Two widths on purpose. The column was `Length(21)`, sized to
    /// `rtc_addr` alone, and two endpoints need 38: at 180 columns
    /// there is room to the right of ICE's floor and the cell must
    /// be painted whole, because a clipped `203.0.113.7:71` reads
    /// as a broken announcement rather than a narrowed one. At 150
    /// — the width the pre-existing tests draw at — a row with no
    /// STUN endpoint must be indistinguishable from the old one,
    /// which is the case nearly every anchor in the field is in.
    ///
    /// Inverse receipt: pin the column back to
    /// `Constraint::Length(21)` in `tabs::nodes` and the first half
    /// fails — the painted buffer holds `203.0.113.7:7101 stun`
    /// and no endpoint — while the no-STUN half still passes,
    /// which is exactly why the width is derived from the widest
    /// cell instead of a constant. Drop the `widest_cell` clamp's
    /// `BASE` floor and the second half fails instead: a 16-char
    /// cell would shrink the column below its header.
    #[test]
    fn the_anchor_column_paints_both_endpoints_in_full_and_is_unchanged_without_one() {
        let rollup = |stun: Option<&str>| {
            AnchorRollup(Some(
                [(
                    0xA11CE,
                    AnchorAddresses {
                        rtc_addr: Some("203.0.113.7:7101".to_string()),
                        rtc_stun_addr: stun.map(str::to_string),
                        rtc_bootstrap: Some("https://anchor.example.com".to_string()),
                    },
                )]
                .into_iter()
                .collect(),
            ))
        };

        let painted = nodes_tab_text_at(180, &rollup(Some("203.0.113.7:7102")));
        assert!(
            painted.contains("203.0.113.7:7101 stun 203.0.113.7:7102"),
            "both endpoints must reach the screen whole — a clipped one is a wrong \
             address, not a shorter one: {painted}"
        );

        // The case every anchor that has not opted in is in: at the
        // width the pre-Stage-6 tests draw, the column is the same
        // 21 characters holding the same text.
        let painted_without = nodes_tab_text(&rollup(None));
        assert!(
            painted_without.contains("203.0.113.7:7101"),
            "the RTC socket still paints: {painted_without}"
        );
        assert!(
            !painted_without.contains("stun"),
            "an anchor that announced no STUN endpoint must paint no trace of one: \
             {painted_without}"
        );

        let area = ratatui::layout::Rect::new(0, 0, 150, 8);
        assert_eq!(
            crate::tabs::nodes::anchor_column_width(&rollup(None), area),
            21,
            "no announced STUN endpoint anywhere in the mesh: the column keeps the \
             exact width it had before Stage 6, so the whole table's layout is \
             unchanged"
        );
        assert_eq!(
            crate::tabs::nodes::anchor_column_width(&AnchorRollup(None), area),
            21,
            "…and so does a build that cannot read the fields at all"
        );
        assert_eq!(
            crate::tabs::nodes::anchor_column_width(
                &rollup(Some("203.0.113.7:7102")),
                ratatui::layout::Rect::new(0, 0, 180, 8)
            ),
            38,
            "with an announced endpoint and room for it, the column is exactly as wide \
             as the cell it has to hold"
        );
        assert_eq!(
            crate::tabs::nodes::anchor_column_width(&rollup(Some("203.0.113.7:7102")), area),
            22,
            "and at a width that cannot fit both, ICE keeps its floor: the column takes \
             the headroom there is rather than pushing another column's numbers off the \
             screen"
        );
    }

    /// **R6 wiring witness.** The rollup the ANCHOR column renders
    /// carries a real anchor's announced addresses.
    ///
    /// Built the way production builds it:
    /// `crate::runtime::spawn_with_psk` is the entire body of
    /// `crate::runtime::spawn` (which differs only in minting the
    /// PSK), so the `DeckClient` here is the one the binary hands
    /// to `App::new`. A real anchor — RTC configured, public
    /// `rtc_addr`, bootstrap URL — handshakes with that runtime's
    /// own mesh node and announces itself; the assertion reads
    /// back exactly what `App::refresh_snapshot` reads.
    ///
    /// Inverse: drop `.with_mesh(mesh.node_arc())` in
    /// `crate::runtime::spawn_with_psk` and the rollup is
    /// `Ingested({})` forever — the announcement still arrives,
    /// the client just has no node to read it from. That was the
    /// shipped state: a comment claiming a mesh the constructor
    /// never attached.
    #[cfg(feature = "webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_rollup_the_anchor_column_renders_carries_an_ingested_anchor() {
        use net::adapter::net::rtc::RtcConfig;

        // One trust domain for the deck's node and the anchor that
        // peers with it; `spawn` mints a random one per process.
        const PSK: [u8; 32] = [0x4Bu8; 32];
        let public: std::net::SocketAddr = "203.0.113.7:7101".parse().expect("addr");

        let harness = crate::runtime::spawn_with_psk(&PSK)
            .await
            .expect("the deck runtime");
        let deck = harness.deck();

        let anchor = net_sdk::MeshBuilder::new("127.0.0.1:0", &PSK)
            .expect("anchor builder")
            .rtc(RtcConfig {
                public_addr: Some(public),
                ..RtcConfig::new()
                    .with_bind_addr("127.0.0.1:0".parse().expect("addr"))
                    .with_bootstrap_url("https://anchor.example.com")
            })
            .build()
            .await
            .expect("the anchor node");
        anchor.start().expect("mesh start");
        // The deck's node is already dispatching (`spawn` starts
        // it), so the anchor joins over the routed handshake — the
        // same path any peer takes against a running node.
        anchor
            .connect_via(
                &harness.mesh().local_addr().to_string(),
                harness.mesh().public_key(),
                harness.mesh().node_id(),
            )
            .await
            .expect("the anchor must reach the deck's node");
        let anchor_id = anchor.node_id();
        // `start` only schedules the re-announce loop; the first
        // announcement is this one.
        anchor
            .announce_capabilities(net_sdk::capabilities::CapabilitySet::new())
            .await
            .expect("announce");

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let rollup = loop {
            let rollup = super::collect_rtc_anchors(&deck);
            if rollup.get(anchor_id).is_some() || tokio::time::Instant::now() >= deadline {
                break rollup;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        };

        assert!(
            !rollup.not_this_build(),
            "this build reads the anchor fields; the rollup must not claim otherwise"
        );
        // The map the ANCHOR column indexes, straight off the
        // rollup the render path holds.
        let rows = rollup.0.as_ref().expect("the ingested rows");
        assert!(
            !rows.is_empty(),
            "the deck's node ingested an anchor announcement, so the column's rollup \
             cannot be empty — an empty one means the client is reading a mesh it does \
             not have"
        );
        let row = rows
            .get(&anchor_id)
            .unwrap_or_else(|| panic!("the anchor row (rollup has {:?})", rows.keys()));
        assert_eq!(
            row.rtc_addr.as_deref(),
            Some("203.0.113.7:7101"),
            "the ANCHOR cell renders the announced RTC socket; without it the column \
             lists an anchor nobody can reach"
        );
        assert_eq!(
            row.rtc_bootstrap.as_deref(),
            Some("https://anchor.example.com"),
            "…and the operator's configured bootstrap URL, not a synthesised one"
        );
        assert_eq!(
            row.cell(),
            "203.0.113.7:7101",
            "the cell the operator actually sees"
        );
    }
}

#[cfg(test)]
mod ice_cell_tests {
    use super::{IceLedger, IceRollup};

    fn stats(attempted: u64, direct: u64, relayed: u64, failed: u64) -> IceLedger {
        IceLedger {
            attempted,
            direct,
            relayed,
            failed,
        }
    }

    /// Draw the NODES tab **with a local row** into an offscreen
    /// terminal and return every symbol it painted. The local row is
    /// the only one the ICE column populates: an attempt ledger is
    /// this node's own.
    fn nodes_tab_text(ice: &IceRollup) -> String {
        use ratatui::{backend::TestBackend, Terminal};

        let mut snapshot = net_sdk::deck::MeshOsSnapshot::default();
        snapshot
            .peers
            .insert(0xA11CE, net_sdk::deck::PeerSnapshot::default());
        let local_peer = net_sdk::deck::PeerSnapshot::default();
        // Wide enough that the ICE column (the last, `Min(24)`) gets
        // real width after the eleven fixed columns.
        let mut terminal = Terminal::new(TestBackend::new(170, 8)).expect("offscreen terminal");
        terminal
            .draw(|frame| {
                let local = crate::tabs::nodes::LocalNodeRow {
                    id: 0x10CA1,
                    peer: &local_peer,
                    local_maintenance: &snapshot.local_maintenance,
                };
                crate::tabs::nodes::render(
                    frame,
                    frame.area(),
                    Some(&snapshot),
                    0,
                    Some(local),
                    &super::AnchorRollup(Some(Default::default())),
                    ice,
                );
            })
            .expect("draw NODES");
        terminal
            .backend()
            .buffer()
            .content
            .iter()
            .map(|cell| cell.symbol())
            .collect()
    }

    /// The column reaches the operator's screen carrying **its own
    /// denominator**: `6/9`, not a bare `67%`.
    ///
    /// That is the whole point of the slice. A lone percentage is
    /// the thing that gets read as "a third of our sessions are
    /// broken" for a year; `6/9` on the screen says what was
    /// counted.
    #[test]
    fn the_ice_column_paints_the_ratio_with_its_denominator_not_a_bare_percentage() {
        let painted = nodes_tab_text(&IceRollup(Some(Some(stats(9, 6, 2, 1)))));
        assert!(
            painted.contains("ICE"),
            "the column must be in the header: {painted}"
        );
        assert!(
            painted.contains("6/9 67%"),
            "the cell must carry direct-over-ATTEMPTS and the percentage: {painted}"
        );
        assert_eq!(
            painted.matches("6/9").count(),
            1,
            "and only on the local row — an attempt ledger is this node's own, so a \
             remote row showing it would be a claim about a peer that nothing on \
             this node can support: {painted}"
        );
    }

    /// **The degenerate case is rendered as an absence.** A node that
    /// has attempted nothing has no ratio; painting `0%` would report
    /// total failure where nothing has happened.
    #[test]
    fn zero_attempts_is_painted_as_no_attempts_and_never_as_zero_percent() {
        let painted = nodes_tab_text(&IceRollup(Some(Some(stats(0, 0, 0, 0)))));
        assert!(
            painted.contains("no attempts"),
            "an empty ledger says so: {painted}"
        );
        assert!(
            !painted.contains("0%"),
            "0/0 is not 0 per cent, and the column must not print one: {painted}"
        );
    }

    /// An attempt in flight is shown, because that is exactly when
    /// the outcome terms do not sum to the denominator.
    #[test]
    fn attempts_still_in_flight_are_named_in_the_cell() {
        let painted = nodes_tab_text(&IceRollup(Some(Some(stats(4, 1, 0, 0)))));
        assert!(
            painted.contains("1/4 25% +3 pending"),
            "the residual belongs next to the ratio: three attempts are counted in \
             the denominator and in no outcome yet: {painted}"
        );
    }

    /// Three absences, three different statements — the same
    /// discipline the ANCHOR column keeps.
    #[test]
    fn the_three_absences_are_distinguished_rather_than_collapsed() {
        assert_eq!(
            IceRollup(None).cell(),
            "not in this build",
            "no RTC in the build: 'no attempts' is a claim it cannot make"
        );
        assert_eq!(
            IceRollup(Some(None)).cell(),
            "no rtc driver",
            "no driver is no ledger — not a ledger reading zero"
        );
        assert_eq!(
            IceRollup(Some(Some(stats(0, 0, 0, 0)))).cell(),
            "no attempts",
            "a ledger that exists and is empty"
        );
        let painted = nodes_tab_text(&IceRollup(None));
        assert!(
            painted.contains("not in this build"),
            "and the screen says it too: {painted}"
        );
    }

    /// The cell rounds the percentage but never rounds the
    /// denominator away: `2/3` stays `2/3` at 67 %, so two surfaces
    /// reporting "67%" can still be told apart by what they counted.
    #[test]
    fn the_percentage_is_rounded_but_the_counts_are_exact() {
        assert_eq!(IceRollup(Some(Some(stats(3, 2, 1, 0)))).cell(), "2/3 67%");
        assert_eq!(
            IceRollup(Some(Some(stats(9, 6, 3, 0)))).cell(),
            "6/9 67%",
            "the same percentage, a different population — which is why the counts \
             are on the screen"
        );
    }
}

#[cfg(test)]
mod ice_confirmation_tests {
    use super::*;
    use crate::widgets::confirm::ApprovedIce;

    /// DECK-02: the confirmation kept the blast radius it displayed, and
    /// dispatch ignored it: it rebuilt the proposal and simulated again,
    /// so the commit carried a new stamp and whatever blast radius the
    /// state produced by then, a preview nobody reviewed. The commit must
    /// execute the proposal that was shown.
    /// DECK-02 review: the commit signs the stamp the operator saw, and
    /// nothing refreshed it, so a confirmation left open past the signing
    /// freshness window was refused by the substrate as `envelope_expired`
    /// after the operator confirmed. Such a confirmation is not sent.
    #[test]
    fn a_confirmation_past_the_signing_window_is_not_sent() {
        let issued = 1_000_000;
        assert!(!approval_is_stale(issued, issued));
        assert!(!approval_is_stale(
            issued,
            issued + ICE_APPROVAL_MAX_AGE_MS - 1
        ));
        assert!(approval_is_stale(issued, issued + ICE_APPROVAL_MAX_AGE_MS));
        assert!(
            ICE_APPROVAL_MAX_AGE_MS
                < net_sdk::deck::DEFAULT_SIGNING_FRESHNESS_WINDOW.as_millis() as u64,
            "stale before the substrate would refuse it"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ice_confirmation_commits_the_proposal_it_showed() {
        let harness = crate::runtime::spawn().await.expect("harness");
        let deck = harness.deck();

        let shown = deck
            .ice()
            .freeze_cluster(Duration::from_secs(60))
            .simulate()
            .await
            .expect("simulate");
        let approved = ApprovedIce::new(&shown);
        drop(shown);
        // Long enough that a proposal built now carries a later stamp.
        tokio::time::sleep(Duration::from_millis(5)).await;

        let committed = approved_proposal(&deck, approved.clone()).expect("rebuild");
        assert_eq!(committed.issued_at_ms(), approved.issued_at_ms);
        assert_eq!(committed.blast_radius(), &approved.blast);

        let sig = deck.identity().sign_proposal(
            committed.action(),
            committed.issued_at_ms(),
            &committed.blast_hash(),
        );
        committed.commit(&[sig]).await.expect("commit");
    }
}

#[cfg(test)]
mod local_focus_tests {
    use super::*;
    use net_sdk::deck::{MaintenanceMirrorSnapshot, MaintenanceStateSnapshot};

    /// DECK-04: both local focus constructors left `maintenance` at its
    /// default, while the NODES row derives its chip from
    /// `local_maintenance`. A NODE page opened on the local node during
    /// maintenance left out what the deck already knew.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_local_focus_page_carries_the_current_maintenance_state() {
        let harness = crate::runtime::spawn().await.expect("harness");
        let tails = crate::streams::Tails {
            logs: crate::streams::LogsTail::new(16),
            audit: crate::streams::AuditTail::new(16),
            failures: crate::streams::FailuresTail::new(16),
            blobs: crate::streams::BlobsTail::new(),
            nrpc: crate::streams::NrpcTail::new(16),
        };
        let mut app = App::new(
            harness.deck(),
            tails,
            Vec::new(),
            crate::bookmarks::BookmarkStore::empty(),
            harness.this_node(),
        );
        let mut snapshot = (*app.snapshot).clone();
        snapshot.local_maintenance = MaintenanceStateSnapshot::Maintenance { since_ms: 1 };
        app.snapshot = Arc::new(snapshot);

        app.focus_host(app.this_node, None);
        let shown = app.node_focus.as_ref().map(|f| f.peer.maintenance);
        assert_eq!(shown, Some(Some(MaintenanceMirrorSnapshot::Maintenance)));

        app.node_focus = None;
        app.focus_datafort(0);
        let shown = app.node_focus.as_ref().map(|f| f.peer.maintenance);
        assert_eq!(shown, Some(Some(MaintenanceMirrorSnapshot::Maintenance)));
    }
}
