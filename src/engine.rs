// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The engine: workflow + store + guard evaluator.

use serde_json::Value;

use crate::error::Error;
use crate::guard::{DefaultGuards, GuardEvaluator};
use crate::ledger::{replay, EntryKind, LedgerEntry};
use crate::store::{Commit, Instance, NewEntry, OutboxItem, Store, StoreError};
use crate::workflow::{Action, Step, Workflow};

/// An event to fire at an instance.
///
/// ```
/// use yoke_fsm::Event;
/// use serde_json::json;
///
/// let e = Event::new("pay").data(json!({ "amount": 40 })).by("alice@example.com");
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// The event name.
    pub name: String,
    /// Data the guard is evaluated against. Recorded in the ledger.
    pub data: Value,
    /// Who fired it. Recorded in the ledger.
    pub actor: Option<String>,
}

impl Event {
    /// An event with no data and no actor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            data: Value::Object(serde_json::Map::new()),
            actor: None,
        }
    }

    /// Set the data.
    #[must_use]
    pub fn data(mut self, data: Value) -> Self {
        self.data = data;
        self
    }

    /// Set the actor.
    #[must_use]
    pub fn by(mut self, actor: impl Into<String>) -> Self {
        self.actor = Some(actor.into());
        self
    }
}

impl From<&str> for Event {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

/// What [`Engine::fire`] did.
#[derive(Debug, Clone, PartialEq)]
pub struct Fired {
    /// The instance after the commit.
    pub instance: Instance,
    /// The transition taken.
    pub step: Step,
}

impl Fired {
    /// The actions the transition enqueued in the outbox.
    pub fn actions(&self) -> &[Action] {
        &self.step.actions
    }
}

/// Runs one [`Workflow`] against a [`Store`].
///
/// Each call loads the instance, computes the transition, and commits the new
/// state, the ledger entry and the outbox actions in one atomic write guarded
/// by the version it read. Two concurrent writers cannot both win: the loser
/// gets [`Error::Conflict`] and nothing of theirs is written.
#[derive(Debug)]
pub struct Engine<S, G = DefaultGuards> {
    workflow: Workflow,
    store: S,
    guards: G,
}

impl<S: Store> Engine<S, DefaultGuards> {
    /// An engine with the default guard evaluator. Fails if the workflow does
    /// not validate.
    pub fn new(workflow: Workflow, store: S) -> Result<Self, Error> {
        Self::with_guards(workflow, store, DefaultGuards::default())
    }
}

fn store_err(e: StoreError) -> Error {
    Error::Store(e)
}

impl<S: Store, G: GuardEvaluator> Engine<S, G> {
    /// An engine with a custom guard evaluator.
    pub fn with_guards(workflow: Workflow, store: S, guards: G) -> Result<Self, Error> {
        let v = workflow.validate();
        if !v.is_ok() {
            return Err(Error::InvalidWorkflow(v.errors.join("; ")));
        }
        Ok(Self {
            workflow,
            store,
            guards,
        })
    }

    /// The workflow.
    pub fn workflow(&self) -> &Workflow {
        &self.workflow
    }

    /// The store.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Create an instance in the initial state.
    pub async fn start(
        &self,
        tenant: &str,
        id: &str,
        actor: Option<&str>,
    ) -> Result<Instance, Error> {
        let state = self.workflow.initial_state.clone();
        let commit = Commit {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
            expected_version: 0,
            state: state.clone(),
            entry: NewEntry {
                kind: EntryKind::Created,
                event: None,
                from: None,
                to: state.clone(),
                actor: actor.map(str::to_owned),
                reason: None,
                data: Value::Null,
                recorded_at_ms: crate::now_ms(),
            },
            outbox: Vec::new(),
        };
        match self.store.commit(commit).await {
            Ok(version) => Ok(Instance {
                tenant: tenant.to_owned(),
                id: id.to_owned(),
                state,
                version,
            }),
            Err(StoreError::Conflict) => Err(Error::AlreadyExists {
                tenant: tenant.to_owned(),
                id: id.to_owned(),
            }),
            Err(e) => Err(store_err(e)),
        }
    }

    /// Load an instance.
    pub async fn get(&self, tenant: &str, id: &str) -> Result<Instance, Error> {
        self.store
            .load(tenant, id)
            .await
            .map_err(store_err)?
            .ok_or_else(|| Error::NotFound {
                tenant: tenant.to_owned(),
                id: id.to_owned(),
            })
    }

    /// Fire an event. Evaluates the guard, then commits atomically.
    pub async fn fire(
        &self,
        tenant: &str,
        id: &str,
        event: impl Into<Event>,
    ) -> Result<Fired, Error> {
        let event = event.into();
        let current = self.get(tenant, id).await?;
        let step = self
            .workflow
            .step(&current.state, &event.name, &event.data, &self.guards)?;
        let commit = Commit {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
            expected_version: current.version,
            state: step.to.clone(),
            entry: NewEntry {
                kind: EntryKind::Transition,
                event: Some(step.event.clone()),
                from: Some(step.from.clone()),
                to: step.to.clone(),
                actor: event.actor,
                reason: None,
                data: event.data,
                recorded_at_ms: crate::now_ms(),
            },
            outbox: step.actions.clone(),
        };
        let version = self.commit(commit, current.version).await?;
        Ok(Fired {
            instance: Instance {
                tenant: tenant.to_owned(),
                id: id.to_owned(),
                state: step.to.clone(),
                version,
            },
            step,
        })
    }

    /// Force an instance into `target`, bypassing transitions and guards.
    ///
    /// For operators fixing a stuck or mistaken instance. `target` must be a
    /// known state and `reason` must not be blank: both are recorded, with the
    /// actor, as an `override` entry in the ledger. Enqueues no actions.
    pub async fn override_state(
        &self,
        tenant: &str,
        id: &str,
        target: &str,
        reason: &str,
        actor: &str,
    ) -> Result<Instance, Error> {
        if reason.trim().is_empty() {
            return Err(Error::EmptyReason);
        }
        if !self.workflow.is_known_state(target) {
            return Err(Error::UnknownState(target.to_owned()));
        }
        let current = self.get(tenant, id).await?;
        let commit = Commit {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
            expected_version: current.version,
            state: target.to_owned(),
            entry: NewEntry {
                kind: EntryKind::Override,
                event: None,
                from: Some(current.state),
                to: target.to_owned(),
                actor: Some(actor.to_owned()),
                reason: Some(reason.to_owned()),
                data: Value::Null,
                recorded_at_ms: crate::now_ms(),
            },
            outbox: Vec::new(),
        };
        let version = self.commit(commit, current.version).await?;
        Ok(Instance {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
            state: target.to_owned(),
            version,
        })
    }

    /// An instance's full history, oldest first.
    pub async fn history(&self, tenant: &str, id: &str) -> Result<Vec<LedgerEntry>, Error> {
        self.store.ledger(tenant, id).await.map_err(store_err)
    }

    /// Replay the ledger and check it ends in the stored state.
    /// Returns the state on success.
    pub async fn verify(&self, tenant: &str, id: &str) -> Result<String, Error> {
        let inst = self.get(tenant, id).await?;
        let ledger = self.history(tenant, id).await?;
        let state = replay(&self.workflow, &ledger)?;
        if state != inst.state || ledger.len() as u64 != inst.version {
            return Err(Error::CorruptLedger(format!(
                "ledger replays to '{state}' at version {}, but the instance is '{}' at version {}",
                ledger.len(),
                inst.state,
                inst.version
            )));
        }
        Ok(state)
    }

    /// Up to `limit` outbox actions waiting to run for a tenant.
    pub async fn pending(&self, tenant: &str, limit: usize) -> Result<Vec<OutboxItem>, Error> {
        self.store.pending(tenant, limit).await.map_err(store_err)
    }

    /// Mark outbox actions done.
    pub async fn ack(&self, tenant: &str, ids: &[i64]) -> Result<(), Error> {
        self.store.ack(tenant, ids).await.map_err(store_err)
    }

    async fn commit(&self, commit: Commit, expected: u64) -> Result<u64, Error> {
        let id = commit.id.clone();
        self.store.commit(commit).await.map_err(|e| match e {
            StoreError::Conflict => Error::Conflict { id, expected },
            other => store_err(other),
        })
    }
}
