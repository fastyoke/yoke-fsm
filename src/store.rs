// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! Persistence: the [`Store`] trait and the in-memory [`MemoryStore`].
//!
//! A store holds three things per tenant: instances (current state and
//! version), each instance's append-only ledger, and the outbox of actions
//! waiting to run. The [`Engine`](crate::Engine) only ever writes through
//! [`Store::commit`], which must apply a state change, its ledger entry and
//! its actions all together or not at all.
//!
//! The crate ships [`MemoryStore`] and, with the `sqlite` feature,
//! [`SqliteStore`](crate::SqliteStore). See [`Store`] for what an
//! implementation for another database must guarantee.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ledger::{EntryKind, LedgerEntry};
use crate::workflow::Action;

/// A workflow instance: one order, one ticket, one shipment.
///
/// This is the cheap, current view. The full history lives in the ledger
/// ([`Engine::history`](crate::Engine::history)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Instance {
    /// The tenant that owns it. Every store query is scoped by tenant.
    pub tenant: String,
    /// Its id, unique within the tenant. Chosen by the caller.
    pub id: String,
    /// The current state, a [known state](crate::Workflow::known_states) of the workflow.
    pub state: String,
    /// Bumped by every commit, starting at 1 on creation.
    ///
    /// Always equals the `seq` of the instance's last ledger entry, and is the
    /// value optimistic concurrency checks against.
    pub version: u64,
}

/// A ledger entry before the store assigns its `seq`.
///
/// Built by the engine and carried in a [`Commit`]. The fields mean the same
/// as on [`LedgerEntry`].
#[derive(Debug, Clone, PartialEq)]
pub struct NewEntry {
    /// What happened.
    pub kind: EntryKind,
    /// The event name; `Some` only for transitions.
    pub event: Option<String>,
    /// The state before; `None` only for creation.
    pub from: Option<String>,
    /// The state after.
    pub to: String,
    /// Who did it, if known.
    pub actor: Option<String>,
    /// Why; `Some` only for overrides.
    pub reason: Option<String>,
    /// The event data the guard saw; `null` for creation and overrides.
    pub data: Value,
    /// Commit time, in milliseconds since the Unix epoch.
    pub recorded_at_ms: i64,
}

impl NewEntry {
    /// The stored entry, with `seq` assigned.
    pub(crate) fn into_entry(self, seq: u64) -> LedgerEntry {
        LedgerEntry {
            seq,
            kind: self.kind,
            event: self.event,
            from: self.from,
            to: self.to,
            actor: self.actor,
            reason: self.reason,
            data: self.data,
            recorded_at_ms: self.recorded_at_ms,
        }
    }
}

/// One atomic write: move the instance, append to its ledger, enqueue actions.
///
/// A store must apply all of it or none of it.
///
/// - `expected_version == 0` means **create**: insert the instance with
///   version 1, or fail with [`StoreError::Conflict`] if it already exists.
/// - Otherwise **update**: apply only if the stored version still equals
///   `expected_version`, and set it to `expected_version + 1`. If it does
///   not, fail with [`StoreError::Conflict`] and write nothing.
///
/// The ledger entry gets `seq = expected_version + 1`, and each outbox item
/// records that `seq`.
#[derive(Debug, Clone, PartialEq)]
pub struct Commit {
    /// The tenant that owns the instance.
    pub tenant: String,
    /// The instance id.
    pub id: String,
    /// The version the writer read, or 0 to create the instance.
    pub expected_version: u64,
    /// The state to store.
    pub state: String,
    /// The ledger entry to append. Its `seq` will be `expected_version + 1`.
    pub entry: NewEntry,
    /// Actions to enqueue in the outbox, in order. Often empty.
    pub outbox: Vec<Action>,
}

/// An action waiting in the outbox, as returned by
/// [`Engine::pending`](crate::Engine::pending).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxItem {
    /// Outbox id, unique within the store and increasing in enqueue order.
    /// Pass it to [`Engine::ack`](crate::Engine::ack); it also makes a good
    /// idempotency key for the side effect.
    pub id: i64,
    /// The tenant that owns the instance.
    pub tenant: String,
    /// The instance whose transition enqueued it.
    pub instance_id: String,
    /// The ledger `seq` of that transition, linking the action to the
    /// history entry that caused it.
    pub seq: u64,
    /// What to do.
    pub action: Action,
}

/// Store failures.
///
/// The engine turns these into [`Error::Conflict`](crate::Error::Conflict),
/// [`Error::AlreadyExists`](crate::Error::AlreadyExists) or
/// [`Error::Store`](crate::Error::Store).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The version check failed, or the instance to create already exists.
    /// Nothing was written.
    #[error("version conflict")]
    Conflict,
    /// Anything else: a database error, a poisoned lock, bad stored data.
    /// The message is for logs.
    #[error("store error: {0}")]
    Backend(String),
}

/// Where instances, ledgers and the outbox live.
///
/// Implement it to run the engine on another database. The methods return
/// `Send` futures, so you can write them as `async fn` in your `impl`.
///
/// # Contract
///
/// - **Tenant isolation.** Every method takes a tenant and must only read or
///   write that tenant's rows. Include the tenant in every query.
/// - **Atomic commits.** [`Store::commit`] applies the instance change, the
///   ledger entry and the outbox items together, or none of them. Use one
///   database transaction.
/// - **Optimistic concurrency.** A commit checks the version it was given
///   (see [`Commit`]) and fails with [`StoreError::Conflict`] on a mismatch.
///   Make the check part of the write itself (`UPDATE ... WHERE version = ?`)
///   rather than a separate read, or two writers can both pass it.
/// - **Append-only ledger.** Never update or delete a ledger entry. If your
///   database supports it, enforce this with permissions or triggers, as
///   [`SqliteStore`](crate::SqliteStore) does.
///
/// Run the crate's test suite pattern against your store: create, conflict,
/// tenant isolation and outbox ack are the behaviours that matter.
pub trait Store: Send + Sync {
    /// Load an instance, or `None` if it does not exist in `tenant`.
    fn load(
        &self,
        tenant: &str,
        id: &str,
    ) -> impl Future<Output = Result<Option<Instance>, StoreError>> + Send;

    /// Apply a [`Commit`] atomically and return the new version
    /// (`expected_version + 1`). See [Contract](Store#contract).
    fn commit(&self, commit: Commit) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// An instance's ledger entries ordered by `seq`, oldest first. Empty if
    /// the instance does not exist.
    fn ledger(
        &self,
        tenant: &str,
        id: &str,
    ) -> impl Future<Output = Result<Vec<LedgerEntry>, StoreError>> + Send;

    /// Up to `limit` unacknowledged outbox items for `tenant`, oldest first.
    fn pending(
        &self,
        tenant: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<OutboxItem>, StoreError>> + Send;

    /// Mark outbox items done. Ids that are unknown, already acknowledged or
    /// belong to another tenant are ignored.
    fn ack(&self, tenant: &str, ids: &[i64])
        -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// `(tenant, id)`.
type Key = (String, String);

/// Everything a [`MemoryStore`] holds, behind one lock.
#[derive(Debug, Default)]
struct Mem {
    /// Each instance with its ledger.
    instances: HashMap<Key, (Instance, Vec<LedgerEntry>)>,
    /// Outbox items in enqueue order, with an "acknowledged" flag.
    outbox: Vec<(OutboxItem, bool)>,
    /// The last outbox id handed out.
    next_outbox_id: i64,
}

/// A [`Store`] in process memory.
///
/// For tests, prototypes and single-process tools: nothing survives a
/// restart. It meets the whole [`Store`] contract, including atomic commits
/// and version checks, with one mutex around all data, so behaviour you test
/// against it carries over to a durable store.
#[derive(Debug, Default)]
pub struct MemoryStore {
    /// All data, behind one lock.
    inner: Mutex<Mem>,
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Run `f` with the lock held. A poisoned lock becomes
    /// [`StoreError::Backend`] rather than a panic.
    fn with<T>(&self, f: impl FnOnce(&mut Mem) -> Result<T, StoreError>) -> Result<T, StoreError> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| StoreError::Backend("memory store mutex poisoned".into()))?;
        f(&mut guard)
    }
}

impl Store for MemoryStore {
    async fn load(&self, tenant: &str, id: &str) -> Result<Option<Instance>, StoreError> {
        let key = (tenant.to_owned(), id.to_owned());
        self.with(|m| Ok(m.instances.get(&key).map(|(i, _)| i.clone())))
    }

    async fn commit(&self, c: Commit) -> Result<u64, StoreError> {
        self.with(|m| {
            let key = (c.tenant.clone(), c.id.clone());
            let version = c.expected_version + 1;
            let current = m.instances.get(&key).map(|(i, _)| i.version);
            match (c.expected_version, current) {
                (0, None) => {}
                (expected, Some(v)) if expected == v && expected != 0 => {}
                _ => return Err(StoreError::Conflict),
            }
            let entry = c.entry.into_entry(version);
            let slot = m.instances.entry(key).or_insert_with(|| {
                (
                    Instance {
                        tenant: c.tenant.clone(),
                        id: c.id.clone(),
                        state: String::new(),
                        version: 0,
                    },
                    Vec::new(),
                )
            });
            slot.0.state = c.state;
            slot.0.version = version;
            slot.1.push(entry);
            for action in c.outbox {
                m.next_outbox_id += 1;
                m.outbox.push((
                    OutboxItem {
                        id: m.next_outbox_id,
                        tenant: c.tenant.clone(),
                        instance_id: c.id.clone(),
                        seq: version,
                        action,
                    },
                    false,
                ));
            }
            Ok(version)
        })
    }

    async fn ledger(&self, tenant: &str, id: &str) -> Result<Vec<LedgerEntry>, StoreError> {
        let key = (tenant.to_owned(), id.to_owned());
        self.with(|m| {
            Ok(m.instances
                .get(&key)
                .map(|(_, l)| l.clone())
                .unwrap_or_default())
        })
    }

    async fn pending(&self, tenant: &str, limit: usize) -> Result<Vec<OutboxItem>, StoreError> {
        self.with(|m| {
            Ok(m.outbox
                .iter()
                .filter(|(item, acked)| !acked && item.tenant == tenant)
                .take(limit)
                .map(|(item, _)| item.clone())
                .collect())
        })
    }

    async fn ack(&self, tenant: &str, ids: &[i64]) -> Result<(), StoreError> {
        self.with(|m| {
            for (item, acked) in &mut m.outbox {
                if item.tenant == tenant && ids.contains(&item.id) {
                    *acked = true;
                }
            }
            Ok(())
        })
    }
}
