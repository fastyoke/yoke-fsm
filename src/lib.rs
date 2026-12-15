// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

#![doc = include_str!("../README.md")]
//!
//! # Crate map
//!
//! | Item | Role |
//! |---|---|
//! | [`Workflow`], [`Transition`], [`Action`] | The definition, as data. [`Workflow::validate`] checks it; [`Workflow::step`] is the pure transition function. |
//! | [`Engine`] | Runs a workflow durably against a [`Store`]: [`start`](Engine::start), [`fire`](Engine::fire), [`override_state`](Engine::override_state), [`history`](Engine::history), [`verify`](Engine::verify), [`pending`](Engine::pending) / [`ack`](Engine::ack). |
//! | [`Store`], [`MemoryStore`], `SqliteStore` | Persistence. Implement [`Store`] for another database. |
//! | [`LedgerEntry`], [`replay`] | The append-only history and its checker. |
//! | [`GuardEvaluator`], `JsonLogicGuards`, [`NoGuards`] | Guard evaluation. |
//! | [`graph`] | The structural checks, over plain edges. |
//! | [`Error`] | One error type for everything. |
//!
//! # Feature flags
//!
//! | Feature | Default | Enables |
//! |---|---|---|
//! | `jsonlogic` | yes | `JsonLogicGuards`, through [`fsm-guards`](https://crates.io/crates/fsm-guards). Without it, [`DefaultGuards`] is [`NoGuards`]. |
//! | `sqlite` | no | `SqliteStore` and `SQLITE_SCHEMA`, through `sqlx` with the tokio runtime. |
//!
//! # Guarantees
//!
//! - **Determinism.** [`Workflow::validate`] refuses two transitions for one
//!   `(state, event)`, and guards are pure, so a transition depends only on
//!   the current state, the event and its data.
//! - **All or nothing.** An engine call either commits the state change, its
//!   ledger entry and its actions together, or writes nothing.
//! - **No lost updates.** Commits are conditional on the version read;
//!   a writer that lost a race gets [`Error::Conflict`].
//! - **Tamper-evident history.** The ledger is append-only, numbered without
//!   gaps, and [`replay`] checks every entry against the workflow.
//! - **Tenant isolation.** Every store operation is scoped by tenant.
//! - **No `unsafe`, no panics on bad input.** The crate forbids `unsafe`
//!   code, and malformed definitions, data or stored rows come back as
//!   [`Error`]s.
//!
//! # Minimum supported Rust version
//!
//! 1.75, for `async fn` and `impl Future` return types in traits.
#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![warn(
    clippy::missing_docs_in_private_items,
    clippy::missing_errors_doc,
    rustdoc::broken_intra_doc_links,
    rustdoc::private_intra_doc_links
)]
// Some docs link to feature-gated items (`JsonLogicGuards`, `SqliteStore`);
// with those features off the links have no target. docs.rs builds with every
// feature, where all links resolve.
#![cfg_attr(
    not(all(feature = "jsonlogic", feature = "sqlite")),
    allow(rustdoc::broken_intra_doc_links)
)]

pub mod engine;
pub mod error;
pub mod graph;
pub mod guard;
pub mod ledger;
#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod store;
pub mod workflow;

pub use engine::{Engine, Event, Fired};
pub use error::Error;
#[cfg(feature = "jsonlogic")]
pub use guard::JsonLogicGuards;
pub use guard::{DefaultGuards, GuardError, GuardEvaluator, NoGuards};
pub use ledger::{replay, EntryKind, LedgerEntry};
#[cfg(feature = "sqlite")]
pub use sqlite::{SqliteStore, SCHEMA as SQLITE_SCHEMA};
pub use store::{Commit, Instance, MemoryStore, NewEntry, OutboxItem, Store, StoreError};
pub use workflow::{Action, Step, Transition, Validation, Workflow, WorkflowBuilder};

/// Milliseconds since the Unix epoch, for `recorded_at_ms`. Saturates rather
/// than panicking on a clock before 1970 or after the year 292 million.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}
