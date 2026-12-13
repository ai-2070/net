//! Views — a keyed read model described as data and folded in Rust.
//!
//! The tasks and memories models each ship a fold written for one
//! domain. A view is the general case for JSON events: the caller
//! supplies a [`ViewConfig`] naming a key and a set of reducers, and
//! the fold maintains one row per key.
//!
//! ```json
//! {
//!   "key": "/order_id",
//!   "fields": {
//!     "status": { "op": "last", "path": "/status" },
//!     "events": { "op": "count" },
//!     "total":  { "op": "sum", "path": "/amount" }
//!   },
//!   "delete_when": { "path": "/type", "equals": "deleted" }
//! }
//! ```
//!
//! No caller code runs inside the fold, which is what lets every
//! language binding offer the same view: a binding forwards the config
//! text and the query calls. The full specification, including the
//! order of evaluation and the error rules, is in
//! `docs/internal/plans/CUSTOM_FOLD_BINDINGS_PLAN.md`.
//!
//! Structure mirrors the other models:
//!
//! - [`ViewConfig`] — the parsed description; strict.
//! - [`ViewState`] — rows ordered by key, plus [`ViewStats`].
//! - [`ViewFold`] — applies one event.
//! - [`ViewAdapter`] — typed wrapper over `CortexAdapter<ViewState>`.

mod adapter;
mod config;
mod fold;
mod state;

pub use adapter::{ViewAdapter, ViewListOptions, ViewRow, DISPATCH_VIEW_EVENT};
pub use config::{
    ViewConfig, ViewConfigError, ViewEnvelope, ViewField, ViewOnError, ViewOp, ViewPath,
    ViewPredicate, MAX_VIEW_CAP, MAX_VIEW_FIELDS, MAX_VIEW_KEY_PARTS, MAX_VIEW_PREDICATE_DEPTH,
    MAX_VIEW_PREDICATE_WIDTH, VIEW_SEMANTICS_VERSION,
};
pub use fold::ViewFold;
pub use state::{ViewState, ViewStats};
