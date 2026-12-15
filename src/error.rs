// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! Errors.

use crate::guard::GuardError;
use crate::store::StoreError;

/// Everything that can go wrong.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The workflow definition did not parse or did not validate.
    #[error("invalid workflow: {0}")]
    InvalidWorkflow(String),
    /// The state is not part of the workflow.
    #[error("unknown state '{0}'")]
    UnknownState(String),
    /// No transition for this event from this state.
    #[error("no transition for event '{event}' from state '{state}'")]
    NoTransition {
        /// The current state.
        state: String,
        /// The event that was fired.
        event: String,
    },
    /// The transition's guard evaluated to `false`.
    #[error("guard rejected event '{event}' in state '{state}'")]
    GuardRejected {
        /// The current state.
        state: String,
        /// The event that was fired.
        event: String,
    },
    /// The guard could not be evaluated.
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
    /// Another writer changed the instance between load and commit. Nothing
    /// was written; reload and retry.
    #[error("instance '{id}' was modified concurrently (expected version {expected})")]
    Conflict {
        /// The instance id.
        id: String,
        /// The version this writer read.
        expected: u64,
    },
    /// An override needs a non-empty reason for the audit trail.
    #[error("an override needs a non-empty reason")]
    EmptyReason,
    /// The ledger does not replay to a valid history.
    #[error("ledger is inconsistent: {0}")]
    CorruptLedger(String),
    /// The store failed.
    #[error(transparent)]
    Store(StoreError),
}
