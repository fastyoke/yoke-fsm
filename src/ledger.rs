// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The append-only event ledger, and replay.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;
use crate::workflow::Workflow;

/// What kind of entry this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    /// The instance was created in the initial state.
    Created,
    /// A transition fired (including self-loops).
    Transition,
    /// An operator forced the state, bypassing transitions and guards.
    Override,
}

impl EntryKind {
    /// The name stored in the database.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Transition => "transition",
            Self::Override => "override",
        }
    }

    /// Parse a stored name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "created" => Some(Self::Created),
            "transition" => Some(Self::Transition),
            "override" => Some(Self::Override),
            _ => None,
        }
    }
}

/// One immutable record in an instance's history.
///
/// `seq` starts at 1 and equals the instance's version after the entry was
/// committed, so the ledger and the current state can never disagree silently:
/// [`replay`] checks them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// Position in the instance's history, from 1.
    pub seq: u64,
    /// What happened.
    pub kind: EntryKind,
    /// The event name, for transitions.
    pub event: Option<String>,
    /// The state before. `None` for `Created`.
    pub from: Option<String>,
    /// The state after.
    pub to: String,
    /// Who did it, if known.
    pub actor: Option<String>,
    /// Why, for overrides.
    pub reason: Option<String>,
    /// The event data, as given to the guard.
    pub data: Value,
    /// When it was committed, in milliseconds since the Unix epoch.
    pub recorded_at_ms: i64,
}

/// Rebuild an instance's state from its ledger and check every entry.
///
/// Checks that `seq` runs 1, 2, 3, ... with no gap; that the first entry is
/// `Created` in the initial state; that every transition entry starts where
/// the previous one ended and matches an edge of `workflow`; and that every
/// override lands on a known state. Guards are not re-evaluated: they were
/// checked when the event was committed, against the data recorded with it.
///
/// Returns the final state.
pub fn replay(workflow: &Workflow, entries: &[LedgerEntry]) -> Result<String, Error> {
    let corrupt = |msg: String| Error::CorruptLedger(msg);
    let mut state: Option<&str> = None;
    for (i, e) in entries.iter().enumerate() {
        let want = i as u64 + 1;
        if e.seq != want {
            return Err(corrupt(format!("expected seq {want}, found {}", e.seq)));
        }
        match (e.kind, state) {
            (EntryKind::Created, None) => {
                if e.to != workflow.initial_state {
                    return Err(corrupt(format!(
                        "created in '{}', but the initial state is '{}'",
                        e.to, workflow.initial_state
                    )));
                }
            }
            (EntryKind::Created, Some(_)) => {
                return Err(corrupt(format!("seq {}: second 'created' entry", e.seq)));
            }
            (_, None) => {
                return Err(corrupt("history does not start with 'created'".into()));
            }
            (EntryKind::Transition, Some(cur)) => {
                let event = e.event.as_deref().unwrap_or_default();
                if e.from.as_deref() != Some(cur) {
                    return Err(corrupt(format!(
                        "seq {}: starts in {:?}, but the instance was in '{cur}'",
                        e.seq, e.from
                    )));
                }
                if workflow.target(cur, event) != Some(e.to.as_str()) {
                    return Err(corrupt(format!(
                        "seq {}: '{cur}' --{event}--> '{}' is not an edge of the workflow",
                        e.seq, e.to
                    )));
                }
            }
            (EntryKind::Override, Some(_)) => {
                if !workflow.is_known_state(&e.to) {
                    return Err(corrupt(format!(
                        "seq {}: override to unknown state '{}'",
                        e.seq, e.to
                    )));
                }
            }
        }
        state = Some(e.to.as_str());
    }
    state
        .map(str::to_owned)
        .ok_or_else(|| corrupt("empty ledger".into()))
}
