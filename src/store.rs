// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! Persistence: the [`Store`] trait and the in-memory store.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ledger::{EntryKind, LedgerEntry};
use crate::workflow::Action;

/// A workflow instance: one order, one ticket, one shipment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Instance {
    /// The tenant that owns it. Every store query is scoped by tenant.
    pub tenant: String,
    /// Its id, unique within the tenant.
    pub id: String,
    /// The current state.
    pub state: String,
    /// Bumped by every commit. Equals the `seq` of the last ledger entry.
    pub version: u64,
}

/// A ledger entry before the store assigns its `seq`.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEntry {
    /// What happened.
    pub kind: EntryKind,
    /// The event name, for transitions.
    pub event: Option<String>,
    /// The state before.
    pub from: Option<String>,
    /// The state after.
    pub to: String,
    /// Who did it.
    pub actor: Option<String>,
    /// Why, for overrides.
    pub reason: Option<String>,
    /// The event data.
    pub data: Value,
    /// Commit time, ms since the Unix epoch.
    pub recorded_at_ms: i64,
}

impl NewEntry {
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
/// A store must apply all of it or none of it. `expected_version == 0` means
/// "create": it fails with [`StoreError::Conflict`] if the instance exists.
/// Otherwise the write applies only if the stored version still equals
/// `expected_version` (optimistic concurrency).
#[derive(Debug, Clone, PartialEq)]
pub struct Commit {
    /// The tenant.
    pub tenant: String,
    /// The instance id.
    pub id: String,
    /// The version the writer read; 0 to create.
    pub expected_version: u64,
    /// The state to write.
    pub state: String,
    /// The ledger entry to append. Its `seq` will be `expected_version + 1`.
    pub entry: NewEntry,
    /// Actions to enqueue in the outbox.
    pub outbox: Vec<Action>,
}

/// An action waiting in the outbox.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxItem {
    /// Outbox id, unique within the store. Pass it to [`Store::ack`].
    pub id: i64,
    /// The tenant.
    pub tenant: String,
    /// The instance whose transition enqueued it.
    pub instance_id: String,
    /// The ledger `seq` of that transition.
    pub seq: u64,
    /// The action.
    pub action: Action,
}

/// Store failures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The version check failed, or the instance to create already exists.
    #[error("version conflict")]
    Conflict,
    /// Anything else.
    #[error("store error: {0}")]
    Backend(String),
}

/// Where instances, ledgers and the outbox live.
///
/// Implement it for your database. Every method takes a tenant and must only
/// touch that tenant's rows.
pub trait Store: Send + Sync {
    /// Load an instance.
    fn load(
        &self,
        tenant: &str,
        id: &str,
    ) -> impl Future<Output = Result<Option<Instance>, StoreError>> + Send;

    /// Apply a [`Commit`] atomically. Returns the new version.
    fn commit(&self, commit: Commit) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// An instance's ledger, oldest first.
    fn ledger(
        &self,
        tenant: &str,
        id: &str,
    ) -> impl Future<Output = Result<Vec<LedgerEntry>, StoreError>> + Send;

    /// Up to `limit` unacknowledged outbox items for a tenant, oldest first.
    fn pending(
        &self,
        tenant: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<OutboxItem>, StoreError>> + Send;

    /// Mark outbox items done. Unknown ids are ignored.
    fn ack(&self, tenant: &str, ids: &[i64])
        -> impl Future<Output = Result<(), StoreError>> + Send;
}

type Key = (String, String);

#[derive(Debug, Default)]
struct Mem {
    instances: HashMap<Key, (Instance, Vec<LedgerEntry>)>,
    outbox: Vec<(OutboxItem, bool)>,
    next_outbox_id: i64,
}

/// A [`Store`] in process memory. For tests, prototypes and single-process
/// tools; nothing survives a restart.
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: Mutex<Mem>,
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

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
