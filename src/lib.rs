// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod engine;
mod error;
pub mod graph;
mod guard;
mod ledger;
#[cfg(feature = "sqlite")]
mod sqlite;
mod store;
mod workflow;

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

/// Milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}
