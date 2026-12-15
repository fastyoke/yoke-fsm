// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

// These tests use JSONLogic guards.
#![cfg(feature = "jsonlogic")]

//! One behavioural suite, run against every store.

mod common;

use serde_json::json;
use yoke_fsm::{Commit, Engine, EntryKind, Error, Event, GuardError, MemoryStore, NewEntry, Store};

async fn contract<S: Store>(engine: Engine<S>) {
    let e = &engine;

    // create, and refuse a duplicate
    let i = e.start("t1", "o1", Some("shop")).await.unwrap();
    assert_eq!((i.state.as_str(), i.version), ("placed", 1));
    assert!(matches!(
        e.start("t1", "o1", None).await,
        Err(Error::AlreadyExists { .. })
    ));

    // guard false / guard error / no transition all leave state alone
    let r = e
        .fire("t1", "o1", Event::new("pay").data(json!({ "amount": 5 })))
        .await;
    assert!(matches!(r, Err(Error::GuardRejected { .. })), "{r:?}");
    let r = e
        .fire("t1", "o1", Event::new("pay").data(json!({ "other": 1 })))
        .await;
    assert!(
        matches!(r, Err(Error::Guard { source: GuardError::MissingVar(ref v), .. }) if v == "amount"),
        "{r:?}"
    );
    let r = e.fire("t1", "o1", "deliver").await;
    assert!(matches!(r, Err(Error::NoTransition { .. })), "{r:?}");
    assert_eq!(e.get("t1", "o1").await.unwrap().version, 1);

    // a passing transition commits state, ledger and outbox together
    let f = e
        .fire(
            "t1",
            "o1",
            Event::new("pay").data(json!({ "amount": 40 })).by("alice"),
        )
        .await
        .unwrap();
    assert_eq!((f.instance.state.as_str(), f.instance.version), ("paid", 2));
    assert_eq!(f.actions()[0].kind, "send_receipt");
    let pending = e.pending("t1", 10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        (pending[0].seq, pending[0].action.params.clone()),
        (2, json!({ "template": "paid" }))
    );

    // self-loop: same state, new version and ledger entry
    e.fire("t1", "o1", "ship").await.unwrap();
    let f = e.fire("t1", "o1", "note").await.unwrap();
    assert!(f.step.is_self_loop());
    assert_eq!(
        (f.instance.state.as_str(), f.instance.version),
        ("shipped", 4)
    );

    // terminal: nothing leaves it
    e.fire("t1", "o1", "deliver").await.unwrap();
    assert!(matches!(
        e.fire("t1", "o1", "note").await,
        Err(Error::NoTransition { .. })
    ));

    // override: needs a reason and a known state, is recorded, enqueues nothing
    assert!(matches!(
        e.override_state("t1", "o1", "paid", "  ", "ops").await,
        Err(Error::EmptyReason)
    ));
    assert!(matches!(
        e.override_state("t1", "o1", "lost", "x", "ops").await,
        Err(Error::UnknownState(_))
    ));
    let i = e
        .override_state("t1", "o1", "refunded", "customer complaint", "ops@x")
        .await
        .unwrap();
    assert_eq!((i.state.as_str(), i.version), ("refunded", 6));

    let h = e.history("t1", "o1").await.unwrap();
    let kinds: Vec<EntryKind> = h.iter().map(|x| x.kind).collect();
    assert_eq!(
        kinds,
        [
            EntryKind::Created,
            EntryKind::Transition,
            EntryKind::Transition,
            EntryKind::Transition,
            EntryKind::Transition,
            EntryKind::Override
        ]
    );
    assert_eq!(h[1].actor.as_deref(), Some("alice"));
    assert_eq!(h[1].data, json!({ "amount": 40 }));
    assert_eq!(h[5].reason.as_deref(), Some("customer complaint"));
    assert_eq!(e.verify("t1", "o1").await.unwrap(), "refunded");

    // optimistic concurrency: a stale writer is refused and writes nothing
    let stale = Commit {
        tenant: "t1".into(),
        id: "o1".into(),
        expected_version: 2,
        state: "placed".into(),
        entry: NewEntry {
            kind: EntryKind::Override,
            event: None,
            from: Some("paid".into()),
            to: "placed".into(),
            actor: None,
            reason: Some("stale".into()),
            data: json!(null),
            recorded_at_ms: 0,
        },
        outbox: vec![],
    };
    assert_eq!(
        e.store().commit(stale).await,
        Err(yoke_fsm::StoreError::Conflict)
    );
    assert_eq!(e.history("t1", "o1").await.unwrap().len(), 6);

    // tenants are isolated
    assert!(matches!(
        e.get("t2", "o1").await,
        Err(Error::NotFound { .. })
    ));
    assert!(e.history("t2", "o1").await.unwrap().is_empty());
    assert!(e.pending("t2", 10).await.unwrap().is_empty());
    e.start("t2", "o1", None).await.unwrap();
    assert_eq!(e.get("t2", "o1").await.unwrap().state, "placed");
    assert_eq!(e.get("t1", "o1").await.unwrap().state, "refunded");

    // ack only touches the caller's tenant
    let ids: Vec<i64> = e
        .pending("t1", 10)
        .await
        .unwrap()
        .iter()
        .map(|j| j.id)
        .collect();
    assert_eq!(ids.len(), 2);
    e.ack("t2", &ids).await.unwrap();
    assert_eq!(e.pending("t1", 10).await.unwrap().len(), 2);
    e.ack("t1", &ids[..1]).await.unwrap();
    assert_eq!(e.pending("t1", 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn memory_store() {
    contract(Engine::new(common::order(), MemoryStore::new()).unwrap()).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_store() {
    let store = yoke_fsm::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    contract(Engine::new(common::order(), store).unwrap()).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_ledger_is_append_only() {
    let store = yoke_fsm::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    let e = Engine::new(common::order(), store).unwrap();
    e.start("t1", "o1", None).await.unwrap();
    let pool = e.store().pool();
    assert!(sqlx::query("UPDATE fsm_ledger SET to_state = 'paid'")
        .execute(pool)
        .await
        .is_err());
    assert!(sqlx::query("DELETE FROM fsm_ledger")
        .execute(pool)
        .await
        .is_err());
    assert_eq!(e.history("t1", "o1").await.unwrap().len(), 1);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_file_survives_reopen_and_races_resolve() {
    let dir = std::env::temp_dir().join(format!("yoke-fsm-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("wf.db").display());
    {
        let store = yoke_fsm::SqliteStore::connect(&url).await.unwrap();
        let e = Engine::new(common::order(), store).unwrap();
        e.start("t1", "o1", None).await.unwrap();
        e.fire("t1", "o1", Event::new("pay").data(json!({ "amount": 50 })))
            .await
            .unwrap();
    }
    let store = yoke_fsm::SqliteStore::connect(&url).await.unwrap();
    let e = std::sync::Arc::new(Engine::new(common::order(), store).unwrap());
    assert_eq!(e.verify("t1", "o1").await.unwrap(), "paid");

    // Two writers race from "paid": exactly one wins.
    let a = {
        let e = e.clone();
        tokio::spawn(async move { e.fire("t1", "o1", "ship").await })
    };
    let b = {
        let e = e.clone();
        tokio::spawn(async move { e.fire("t1", "o1", "refund").await })
    };
    let (a, b) = (a.await.unwrap(), b.await.unwrap());
    let wins = [a.is_ok(), b.is_ok()].iter().filter(|x| **x).count();
    assert_eq!(wins, 1, "{a:?} {b:?}");
    let loser = if a.is_ok() { b } else { a };
    assert!(
        matches!(
            loser,
            Err(Error::Conflict { .. } | Error::NoTransition { .. })
        ),
        "{loser:?}"
    );
    assert_eq!(e.history("t1", "o1").await.unwrap().len(), 3);
    e.verify("t1", "o1").await.unwrap();
    std::fs::remove_dir_all(&dir).ok();
}
