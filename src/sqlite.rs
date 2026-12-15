// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! A durable [`Store`] on SQLite (feature `sqlite`).
//!
//! [`SqliteStore`] keeps instances, ledgers and the outbox in three tables
//! (see [`SCHEMA`]). It uses `sqlx` with the tokio runtime and runtime-checked
//! queries, so building it needs no database and no `DATABASE_URL`.
//!
//! SQLite is a good fit for a single-node service: one file, WAL mode for
//! concurrent readers, and transactions strong enough for the commit
//! contract. Writes are serialized by SQLite; the version check turns a lost
//! race into [`Error::Conflict`](crate::Error::Conflict) rather than a
//! silent overwrite.

use std::str::FromStr;
use std::time::Duration;

use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::Row;

use crate::ledger::{EntryKind, LedgerEntry};
use crate::store::{Commit, Instance, OutboxItem, Store, StoreError};
use crate::workflow::Action;

/// The schema [`SqliteStore::migrate`] creates. Safe to run more than once
/// (every statement is `IF NOT EXISTS`).
///
/// - `fsm_instances`: one row per instance, keyed `(tenant_id, id)`, with the
///   current `state` and `version`.
/// - `fsm_ledger`: one row per ledger entry, keyed
///   `(tenant_id, instance_id, seq)`; `data` holds JSON text.
/// - `fsm_outbox`: one row per enqueued action; `acked_at_ms` is `NULL`
///   until acknowledged. Each row references the ledger entry that caused it.
///
/// The ledger is append-only in the database itself: triggers abort any
/// `UPDATE` or `DELETE` on `fsm_ledger`, including from raw SQL run by other
/// tools. Foreign keys tie ledger rows to instances and outbox rows to
/// ledger rows. If you manage migrations yourself, copy this text into a
/// migration instead of calling [`SqliteStore::migrate`].
pub const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS fsm_instances (
    tenant_id     TEXT    NOT NULL,
    id            TEXT    NOT NULL,
    state         TEXT    NOT NULL,
    version       INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
CREATE TABLE IF NOT EXISTS fsm_ledger (
    tenant_id      TEXT    NOT NULL,
    instance_id    TEXT    NOT NULL,
    seq            INTEGER NOT NULL,
    kind           TEXT    NOT NULL CHECK (kind IN ('created', 'transition', 'override')),
    event          TEXT,
    from_state     TEXT,
    to_state       TEXT    NOT NULL,
    actor          TEXT,
    reason         TEXT,
    data           TEXT    NOT NULL,
    recorded_at_ms INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, instance_id, seq),
    FOREIGN KEY (tenant_id, instance_id) REFERENCES fsm_instances (tenant_id, id)
);
CREATE TRIGGER IF NOT EXISTS fsm_ledger_no_update BEFORE UPDATE ON fsm_ledger
BEGIN SELECT RAISE(ABORT, 'fsm_ledger is append-only'); END;
CREATE TRIGGER IF NOT EXISTS fsm_ledger_no_delete BEFORE DELETE ON fsm_ledger
BEGIN SELECT RAISE(ABORT, 'fsm_ledger is append-only'); END;
CREATE TABLE IF NOT EXISTS fsm_outbox (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id   TEXT    NOT NULL,
    instance_id TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    kind        TEXT    NOT NULL,
    params      TEXT    NOT NULL,
    acked_at_ms INTEGER,
    FOREIGN KEY (tenant_id, instance_id, seq) REFERENCES fsm_ledger (tenant_id, instance_id, seq)
);
CREATE INDEX IF NOT EXISTS fsm_outbox_pending ON fsm_outbox (tenant_id, acked_at_ms, id);
";

/// A [`Store`] on SQLite.
///
/// [`SqliteStore::connect`] opens the database with WAL journaling, foreign
/// keys on, `synchronous = NORMAL` and a 5 s busy timeout, then creates the
/// schema. Every query is scoped by `tenant_id`.
///
/// Cloning is cheap: clones share the connection pool.
///
/// ```no_run
/// use yoke_fsm::{Engine, SqliteStore, Workflow};
///
/// # async fn run(workflow: Workflow) -> Result<(), yoke_fsm::Error> {
/// let store = SqliteStore::connect("sqlite://workflows.db")
///     .await
///     .map_err(yoke_fsm::Error::Store)?;
/// let engine = Engine::new(workflow, store)?;
/// engine.start("acme", "order-1", None).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct SqliteStore {
    /// The connection pool; clones of the store share it.
    pool: SqlitePool,
}

/// Wrap a sqlx error as [`StoreError::Backend`].
fn backend(e: sqlx::Error) -> StoreError {
    StoreError::Backend(e.to_string())
}

/// A version or seq as SQLite's `INTEGER`.
fn to_i64(v: u64) -> Result<i64, StoreError> {
    i64::try_from(v).map_err(|_| StoreError::Backend("version overflow".into()))
}

/// A stored `INTEGER` as a version or seq; negative values are corrupt data.
fn to_u64(v: i64) -> Result<u64, StoreError> {
    u64::try_from(v).map_err(|_| StoreError::Backend("negative version in database".into()))
}

/// Serialize JSON for a `TEXT` column.
fn json_text(v: &serde_json::Value) -> Result<String, StoreError> {
    serde_json::to_string(v).map_err(|e| StoreError::Backend(e.to_string()))
}

/// Parse a `TEXT` column holding JSON.
fn parse_json(s: &str) -> Result<serde_json::Value, StoreError> {
    serde_json::from_str(s).map_err(|e| StoreError::Backend(e.to_string()))
}

impl SqliteStore {
    /// Open the database at `url`, creating the file if needed, and create
    /// the schema.
    ///
    /// `url` is a sqlx SQLite URL such as `sqlite://workflows.db` or
    /// `sqlite::memory:`. An in-memory database lives in one connection, so
    /// for `:memory:` the pool is limited to one connection; file databases
    /// get up to eight.
    ///
    /// # Errors
    ///
    /// [`StoreError::Backend`] if the URL is invalid, the file cannot be
    /// opened, or the schema cannot be created.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let opts = SqliteConnectOptions::from_str(url)
            .map_err(backend)?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        // An in-memory database exists per connection, so keep exactly one.
        let max = if url.contains(":memory:") { 1 } else { 8 };
        let pool = SqlitePoolOptions::new()
            .max_connections(max)
            .connect_with(opts)
            .await
            .map_err(backend)?;
        let store = Self { pool };
        store.migrate().await?;
        Ok(store)
    }

    /// Use an existing pool, for example one your application already shares.
    ///
    /// Call [`SqliteStore::migrate`] once before use (or apply [`SCHEMA`]
    /// through your own migrations). Enable foreign keys on the pool's
    /// connections, or the references between tables are not enforced.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Create the tables, triggers and index in [`SCHEMA`] if they do not
    /// exist.
    ///
    /// # Errors
    ///
    /// [`StoreError::Backend`] if a statement fails.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::raw_sql(SCHEMA)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    /// The underlying pool, for queries of your own (reporting on
    /// `fsm_ledger`, for example).
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

impl Store for SqliteStore {
    async fn load(&self, tenant: &str, id: &str) -> Result<Option<Instance>, StoreError> {
        let row =
            sqlx::query("SELECT state, version FROM fsm_instances WHERE tenant_id = ? AND id = ?")
                .bind(tenant)
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        row.map(|r| {
            Ok(Instance {
                tenant: tenant.to_owned(),
                id: id.to_owned(),
                state: r.get("state"),
                version: to_u64(r.get("version"))?,
            })
        })
        .transpose()
    }

    async fn commit(&self, c: Commit) -> Result<u64, StoreError> {
        let version = c.expected_version + 1;
        let v = to_i64(version)?;
        let now = c.entry.recorded_at_ms;
        // The first statement writes, so SQLite takes the write lock up front
        // and a deferred transaction cannot deadlock on a read-to-write upgrade.
        let mut tx = self.pool.begin().await.map_err(backend)?;
        if c.expected_version == 0 {
            let res = sqlx::query(
                "INSERT INTO fsm_instances (tenant_id, id, state, version, updated_at_ms)
                 VALUES (?, ?, ?, ?, ?) ON CONFLICT (tenant_id, id) DO NOTHING",
            )
            .bind(&c.tenant)
            .bind(&c.id)
            .bind(&c.state)
            .bind(v)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            if res.rows_affected() == 0 {
                return Err(StoreError::Conflict);
            }
        } else {
            let res = sqlx::query(
                "UPDATE fsm_instances SET state = ?, version = ?, updated_at_ms = ?
                 WHERE tenant_id = ? AND id = ? AND version = ?",
            )
            .bind(&c.state)
            .bind(v)
            .bind(now)
            .bind(&c.tenant)
            .bind(&c.id)
            .bind(to_i64(c.expected_version)?)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            if res.rows_affected() == 0 {
                return Err(StoreError::Conflict);
            }
        }
        let e = &c.entry;
        sqlx::query(
            "INSERT INTO fsm_ledger
               (tenant_id, instance_id, seq, kind, event, from_state, to_state, actor, reason, data, recorded_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&c.tenant)
        .bind(&c.id)
        .bind(v)
        .bind(e.kind.as_str())
        .bind(&e.event)
        .bind(&e.from)
        .bind(&e.to)
        .bind(&e.actor)
        .bind(&e.reason)
        .bind(json_text(&e.data)?)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        for a in &c.outbox {
            sqlx::query(
                "INSERT INTO fsm_outbox (tenant_id, instance_id, seq, kind, params) VALUES (?, ?, ?, ?, ?)",
            )
            .bind(&c.tenant)
            .bind(&c.id)
            .bind(v)
            .bind(&a.kind)
            .bind(json_text(&a.params)?)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(version)
    }

    async fn ledger(&self, tenant: &str, id: &str) -> Result<Vec<LedgerEntry>, StoreError> {
        let rows = sqlx::query(
            "SELECT seq, kind, event, from_state, to_state, actor, reason, data, recorded_at_ms
             FROM fsm_ledger WHERE tenant_id = ? AND instance_id = ? ORDER BY seq",
        )
        .bind(tenant)
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.iter()
            .map(|r| {
                let kind: String = r.get("kind");
                let data: String = r.get("data");
                Ok(LedgerEntry {
                    seq: to_u64(r.get("seq"))?,
                    kind: EntryKind::parse(&kind).ok_or_else(|| {
                        StoreError::Backend(format!("unknown entry kind '{kind}'"))
                    })?,
                    event: r.get("event"),
                    from: r.get("from_state"),
                    to: r.get("to_state"),
                    actor: r.get("actor"),
                    reason: r.get("reason"),
                    data: parse_json(&data)?,
                    recorded_at_ms: r.get("recorded_at_ms"),
                })
            })
            .collect()
    }

    async fn pending(&self, tenant: &str, limit: usize) -> Result<Vec<OutboxItem>, StoreError> {
        let rows = sqlx::query(
            "SELECT id, instance_id, seq, kind, params FROM fsm_outbox
             WHERE tenant_id = ? AND acked_at_ms IS NULL ORDER BY id LIMIT ?",
        )
        .bind(tenant)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.iter()
            .map(|r| {
                let params: String = r.get("params");
                Ok(OutboxItem {
                    id: r.get("id"),
                    tenant: tenant.to_owned(),
                    instance_id: r.get("instance_id"),
                    seq: to_u64(r.get("seq"))?,
                    action: Action {
                        kind: r.get("kind"),
                        params: parse_json(&params)?,
                    },
                })
            })
            .collect()
    }

    async fn ack(&self, tenant: &str, ids: &[i64]) -> Result<(), StoreError> {
        let now = crate::now_ms();
        let mut tx = self.pool.begin().await.map_err(backend)?;
        for id in ids {
            sqlx::query(
                "UPDATE fsm_outbox SET acked_at_ms = ? WHERE tenant_id = ? AND id = ? AND acked_at_ms IS NULL",
            )
            .bind(now)
            .bind(tenant)
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(())
    }
}
