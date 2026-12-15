// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The engine: a [`Workflow`], a [`Store`] and a [`GuardEvaluator`] together.
//!
//! [`Engine`] is the durable half of the crate. Every write it makes goes
//! through one code path:
//!
//! 1. load the instance and remember its version;
//! 2. compute the step with the pure [`Workflow::step`];
//! 3. send one [`Commit`] to the store: the new state, one ledger entry and
//!    the step's actions, applied atomically and only if the version is
//!    still the one read in step 1.
//!
//! Nothing is written when a guard rejects an event, when no transition
//! matches, or when another writer got there first.

use serde_json::Value;

use crate::error::Error;
use crate::guard::{DefaultGuards, GuardEvaluator};
use crate::ledger::{replay, EntryKind, LedgerEntry};
use crate::store::{Commit, Instance, NewEntry, OutboxItem, Store, StoreError};
use crate::workflow::{Action, Step, Workflow};

/// An event to fire at an instance with [`Engine::fire`].
///
/// `name` selects the transition. `data` is what the guard sees, and it is
/// stored in the ledger entry, so the history records the facts each
/// decision was made on. `actor` names who fired it, for the audit trail.
///
/// A plain `&str` converts into an event with no data and no actor, so
/// `engine.fire(tenant, id, "ship")` works.
///
/// ```
/// use yoke_fsm::Event;
/// use serde_json::json;
///
/// let e = Event::new("pay").data(json!({ "amount": 40 })).by("alice@example.com");
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// The event name, matched against [`Transition::event`](crate::Transition::event).
    pub name: String,
    /// Data the guard is evaluated against. Recorded in the ledger entry.
    ///
    /// Defaults to an empty JSON object.
    pub data: Value,
    /// Who fired it, for example a user id or email. Recorded in the ledger entry.
    pub actor: Option<String>,
}

impl Event {
    /// An event with empty-object data and no actor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            data: Value::Object(serde_json::Map::new()),
            actor: None,
        }
    }

    /// Set the data the guard is evaluated against.
    #[must_use]
    pub fn data(mut self, data: Value) -> Self {
        self.data = data;
        self
    }

    /// Set who fired the event.
    #[must_use]
    pub fn by(mut self, actor: impl Into<String>) -> Self {
        self.actor = Some(actor.into());
        self
    }
}

/// `"ship".into()` is `Event::new("ship")`.
impl From<&str> for Event {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

/// What [`Engine::fire`] committed.
#[derive(Debug, Clone, PartialEq)]
pub struct Fired {
    /// The instance after the commit, with its new state and version.
    pub instance: Instance,
    /// The transition taken: from, to, event and actions.
    pub step: Step,
}

impl Fired {
    /// The actions the transition enqueued in the outbox.
    ///
    /// They are already stored; you do not need to run them here. A worker
    /// draining [`Engine::pending`] will pick them up.
    pub fn actions(&self) -> &[Action] {
        &self.step.actions
    }
}

/// Runs one [`Workflow`] against a [`Store`].
///
/// Each write loads the instance, computes the transition with
/// [`Workflow::step`], and commits the new state, the ledger entry and the
/// outbox actions in one atomic write guarded by the version it read.
///
/// # Concurrency
///
/// Two writers racing on the same instance cannot both win. The one whose
/// commit lands second finds the version changed and gets
/// [`Error::Conflict`]; nothing of theirs is written. Retrying is safe:
/// reload and fire again, and the guard is re-evaluated against the new
/// state. The engine holds no locks of its own and is `Send + Sync` when its
/// store and evaluator are, so share it across tasks behind an `Arc`.
///
/// # Tenants
///
/// Every method takes a `tenant`. Instance ids only need to be unique within
/// a tenant, and a store never returns or changes another tenant's rows. If
/// you have a single tenant, pass a constant.
///
/// # Example
///
/// ```
/// use yoke_fsm::{Engine, Event, MemoryStore, Workflow};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), yoke_fsm::Error> {
/// let wf = Workflow::builder("ticket", "open")
///     .on("open", "resolve", "resolved")
///     .terminal(["resolved"])
///     .build()?;
/// let engine = Engine::new(wf, MemoryStore::new())?;
///
/// engine.start("acme", "T-1", Some("alice")).await?;
/// let fired = engine.fire("acme", "T-1", Event::new("resolve").by("bob")).await?;
/// assert_eq!(fired.instance.state, "resolved");
/// assert_eq!(fired.instance.version, 2);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Engine<S, G = DefaultGuards> {
    /// The validated definition every instance runs.
    workflow: Workflow,
    /// Where instances, ledgers and the outbox live.
    store: S,
    /// Evaluates transition guards.
    guards: G,
}

impl<S: Store> Engine<S, DefaultGuards> {
    /// An engine with the default guard evaluator ([`DefaultGuards`]).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidWorkflow`] if [`Workflow::validate`] reports errors.
    pub fn new(workflow: Workflow, store: S) -> Result<Self, Error> {
        Self::with_guards(workflow, store, DefaultGuards::default())
    }
}

/// Wrap a store failure.
fn store_err(e: StoreError) -> Error {
    Error::Store(e)
}

impl<S: Store, G: GuardEvaluator> Engine<S, G> {
    /// An engine with a custom guard evaluator, for a rule language other than
    /// JSONLogic, or JSONLogic with a different budget.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidWorkflow`] if [`Workflow::validate`] reports errors.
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

    /// The workflow this engine runs.
    pub fn workflow(&self) -> &Workflow {
        &self.workflow
    }

    /// The store, for anything the engine does not wrap (for example the
    /// SQLite pool).
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Create an instance in the workflow's initial state.
    ///
    /// Writes a `created` ledger entry (seq 1) recording `actor`. The
    /// returned instance has version 1.
    ///
    /// # Errors
    ///
    /// - [`Error::AlreadyExists`] if `id` already exists in `tenant`.
    /// - [`Error::Store`] if the store fails.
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

    /// Load an instance's current state and version.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`] if there is no such instance in `tenant`.
    /// - [`Error::Store`] if the store fails.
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

    /// Fire an event at an instance.
    ///
    /// Loads the instance, evaluates the transition's guard against the
    /// event's data, and commits the new state, a `transition` ledger entry
    /// (with the event's data and actor) and the transition's actions in one
    /// atomic write. On any error, nothing is written.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`] if there is no such instance.
    /// - [`Error::NoTransition`] if the current state has no transition for
    ///   this event (including any event in a terminal state).
    /// - [`Error::GuardRejected`] if the guard evaluated to `false`.
    /// - [`Error::Guard`] if the guard could not be evaluated.
    /// - [`Error::Conflict`] if another writer changed the instance first.
    /// - [`Error::Store`] if the store fails.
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
    /// For operators fixing a stuck or mistaken instance, or closing one that
    /// should never continue, without adding a "cancelled" state wired to
    /// every other state. `target` may be any [known
    /// state](Workflow::known_states), whether or not an edge leads there.
    ///
    /// The override is recorded as an `override` ledger entry carrying the
    /// actor and the reason, which are the audit record of the decision. It
    /// enqueues no actions and evaluates no guards. [`replay`] accepts it as
    /// long as the target is a known state.
    ///
    /// # Errors
    ///
    /// - [`Error::EmptyReason`] if `reason` is blank.
    /// - [`Error::UnknownState`] if `target` is not part of the workflow.
    /// - [`Error::NotFound`] if there is no such instance.
    /// - [`Error::Conflict`] if another writer changed the instance first.
    /// - [`Error::Store`] if the store fails.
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

    /// An instance's full history, oldest first (seq 1, 2, 3, ...).
    ///
    /// Empty if the instance does not exist.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] if the store fails.
    pub async fn history(&self, tenant: &str, id: &str) -> Result<Vec<LedgerEntry>, Error> {
        self.store.ledger(tenant, id).await.map_err(store_err)
    }

    /// Replay an instance's ledger and check it agrees with the stored state.
    ///
    /// Runs [`replay`] over the history, then checks the result equals the
    /// instance's current state and the number of entries equals its version.
    /// Returns the state on success. Use it in a periodic audit job, or after
    /// restoring a backup.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`] if there is no such instance.
    /// - [`Error::CorruptLedger`] if the ledger does not replay, or replays
    ///   to a different state or version than the one stored.
    /// - [`Error::Store`] if the store fails.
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

    /// Up to `limit` outbox actions waiting to run for `tenant`, oldest first.
    ///
    /// Items stay pending until [`Engine::ack`]ed, so a worker that crashes
    /// mid-batch sees them again. Run actions idempotently.
    ///
    /// ```
    /// use yoke_fsm::{Engine, MemoryStore, Transition, Workflow};
    /// use serde_json::json;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), yoke_fsm::Error> {
    /// let wf = Workflow::builder("order", "paid")
    ///     .transition(Transition::new("paid", "ship", "shipped").action("notify", json!({})))
    ///     .terminal(["shipped"])
    ///     .build()?;
    /// let engine = Engine::new(wf, MemoryStore::new())?;
    /// engine.start("acme", "o-1", None).await?;
    /// engine.fire("acme", "o-1", "ship").await?;
    ///
    /// for job in engine.pending("acme", 100).await? {
    ///     // ... perform job.action here ...
    ///     engine.ack("acme", &[job.id]).await?;
    /// }
    /// assert!(engine.pending("acme", 100).await?.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::Store`] if the store fails.
    pub async fn pending(&self, tenant: &str, limit: usize) -> Result<Vec<OutboxItem>, Error> {
        self.store.pending(tenant, limit).await.map_err(store_err)
    }

    /// Mark outbox actions done so [`Engine::pending`] stops returning them.
    ///
    /// Ids belonging to another tenant, unknown ids and ids already
    /// acknowledged are ignored.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] if the store fails.
    pub async fn ack(&self, tenant: &str, ids: &[i64]) -> Result<(), Error> {
        self.store.ack(tenant, ids).await.map_err(store_err)
    }

    /// Send a commit to the store, turning a version conflict into
    /// [`Error::Conflict`] for this instance.
    async fn commit(&self, commit: Commit, expected: u64) -> Result<u64, Error> {
        let id = commit.id.clone();
        self.store.commit(commit).await.map_err(|e| match e {
            StoreError::Conflict => Error::Conflict { id, expected },
            other => store_err(other),
        })
    }
}
