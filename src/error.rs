// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The crate's error type.

use crate::guard::GuardError;
use crate::store::StoreError;

/// Everything that can go wrong.
///
/// Errors fall into three groups:
///
/// - **Refusals** that leave the instance untouched and are normal in a
///   running system: [`NoTransition`](Error::NoTransition),
///   [`GuardRejected`](Error::GuardRejected), [`Conflict`](Error::Conflict),
///   [`NotFound`](Error::NotFound), [`AlreadyExists`](Error::AlreadyExists),
///   [`EmptyReason`](Error::EmptyReason), [`UnknownState`](Error::UnknownState).
///   Show them to the user, or retry on `Conflict`.
/// - **Definition problems**: [`InvalidWorkflow`](Error::InvalidWorkflow) and
///   [`Guard`](Error::Guard). Fix the workflow or the data the caller sends.
/// - **Infrastructure and integrity**: [`Store`](Error::Store) and
///   [`CorruptLedger`](Error::CorruptLedger). Alert on these.
///
/// No variant means a partial write: when an engine call fails, it has
/// written nothing.
///
/// The enum is `#[non_exhaustive]`; match with a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The workflow definition did not parse, or did not validate. Carries
    /// the parse error or the validation errors joined with `"; "`.
    #[error("invalid workflow: {0}")]
    InvalidWorkflow(String),
    /// The state is not part of the workflow: an instance's stored state that
    /// the current definition no longer has, or an override target.
    #[error("unknown state '{0}'")]
    UnknownState(String),
    /// No transition for this event from this state. Includes every event
    /// fired at an instance in a terminal state.
    #[error("no transition for event '{event}' from state '{state}'")]
    NoTransition {
        /// The current state.
        state: String,
        /// The event that was fired.
        event: String,
    },
    /// The transition's guard evaluated to `false`. A normal "no".
    #[error("guard rejected event '{event}' in state '{state}'")]
    GuardRejected {
        /// The current state.
        state: String,
        /// The event that was fired.
        event: String,
    },
    /// The guard could not be evaluated. See [`GuardError`] for why.
    #[error("guard for event '{event}' failed: {source}")]
    Guard {
        /// The event that was fired.
        event: String,
        /// Why evaluation failed.
        #[source]
        source: GuardError,
    },
    /// No instance with this id in this tenant.
    #[error("no instance '{id}' in tenant '{tenant}'")]
    NotFound {
        /// The tenant.
        tenant: String,
        /// The instance id.
        id: String,
    },
    /// An instance with this id already exists in this tenant.
    #[error("instance '{id}' already exists in tenant '{tenant}'")]
    AlreadyExists {
        /// The tenant.
        tenant: String,
        /// The instance id.
        id: String,
    },
    /// Another writer changed the instance between this call's load and its
    /// commit. Nothing was written. Retrying the same call is safe: it
    /// reloads, and the guard is evaluated against the new state.
    #[error("instance '{id}' was modified concurrently (expected version {expected})")]
    Conflict {
        /// The instance id.
        id: String,
        /// The version this writer read.
        expected: u64,
    },
    /// [`Engine::override_state`](crate::Engine::override_state) needs a
    /// non-blank reason for the audit trail.
    #[error("an override needs a non-empty reason")]
    EmptyReason,
    /// The ledger does not replay to a valid history, or disagrees with the
    /// stored instance. See [`replay`](crate::replay). Carries a description
    /// of the first problem.
    #[error("ledger is inconsistent: {0}")]
    CorruptLedger(String),
    /// The store failed for a reason other than a version conflict.
    #[error(transparent)]
    Store(StoreError),
}
