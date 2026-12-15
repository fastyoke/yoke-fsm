// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The append-only event ledger, and replay.
//!
//! Every change to an instance appends one [`LedgerEntry`]: its creation,
//! every transition (self-loops included) and every operator override. An
//! entry is never updated or deleted. The ledger is therefore both the audit
//! trail (who did what, when, on which data) and an independent record of
//! the state, which [`replay`] rebuilds and checks against the workflow.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;
use crate::workflow::Workflow;

/// What kind of change a [`LedgerEntry`] records.
///
/// Serialized in `snake_case` (`"created"`, `"transition"`, `"override"`),
/// the same names [`EntryKind::as_str`] returns.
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
    /// The name stored in the database: `"created"`, `"transition"` or
    /// `"override"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Transition => "transition",
            Self::Override => "override",
        }
    }

    /// Parse a name produced by [`EntryKind::as_str`]. `None` for anything
    /// else.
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
    /// Position in the instance's history: 1 for creation, then 2, 3, ...
    /// with no gaps.
    pub seq: u64,
    /// What kind of change this was.
    pub kind: EntryKind,
    /// The event name. `Some` for transitions, `None` otherwise.
    pub event: Option<String>,
    /// The state before. `None` only for [`EntryKind::Created`].
    pub from: Option<String>,
    /// The state after. Equal to `from` for a self-loop.
    pub to: String,
    /// Who did it, if the caller said. Always `Some` for overrides.
    pub actor: Option<String>,
    /// Why. Always `Some` and non-blank for overrides, `None` otherwise.
    pub reason: Option<String>,
    /// The event data the guard was evaluated against. `null` for creation
    /// and overrides.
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
///
/// # Errors
///
/// [`Error::CorruptLedger`] describing the first problem found, including
/// for an empty ledger.
///
/// # Examples
///
/// ```
/// use yoke_fsm::{replay, EntryKind, LedgerEntry, Workflow};
/// use serde_json::Value;
///
/// let wf = Workflow::builder("door", "closed").on("closed", "open", "open").build().unwrap();
/// let entry = |seq, kind, event: Option<&str>, from: Option<&str>, to: &str| LedgerEntry {
///     seq, kind,
///     event: event.map(Into::into), from: from.map(Into::into), to: to.into(),
///     actor: None, reason: None, data: Value::Null, recorded_at_ms: 0,
/// };
/// let history = [
///     entry(1, EntryKind::Created, None, None, "closed"),
///     entry(2, EntryKind::Transition, Some("open"), Some("closed"), "open"),
/// ];
/// assert_eq!(replay(&wf, &history).unwrap(), "open");
///
/// // An entry claiming an edge the workflow does not have is caught.
/// let forged = [history[0].clone(), entry(2, EntryKind::Transition, Some("slam"), Some("closed"), "open")];
/// assert!(replay(&wf, &forged).is_err());
/// ```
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
