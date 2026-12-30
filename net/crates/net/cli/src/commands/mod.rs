//! Subcommand implementations.
//!
//! One module per top-level subcommand. Each module exposes a
//! `run(...)` function that takes the parsed argv struct and
//! returns `Result<(), CliError>`.
//!
//! Phase 1 wires `version` first so the binary builds + the clap
//! router is exercised; the read-only substrate-driven commands
//! (`identity`, `snapshot`, `audit`, `log`, `failures`, `daemon`,
//! `cap`, `peer`, `port`, `db`, `netdb`) land in subsequent
//! commits.

pub mod admin;
pub mod aggregator;
pub mod anchor;
pub mod audit;
pub mod blob;
pub mod cap;
pub mod channel;
pub(crate) mod channel_link;
pub mod completion;
pub mod daemon;
pub mod db;
pub mod enrollment;
pub mod forwarding;
pub mod gateway;
pub mod ice;
pub mod identity;
pub(crate) mod joined;
pub mod lifecycle;
pub mod logs;
pub mod man;
pub mod mcp;
pub mod mesh;
pub mod netdb;
pub mod node;
pub mod open_mesh;
pub mod org;
pub mod peer;
pub mod port;
pub mod relay;
pub mod rpc;
pub(crate) mod scope;
pub mod snapshot;
pub mod subnet;
pub(crate) mod subnet_active;
pub mod transfer;
pub mod typegen;
pub mod version;
pub mod wrap;
