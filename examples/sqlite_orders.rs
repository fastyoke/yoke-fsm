// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! A durable order workflow on SQLite with an outbox worker.
//!
//! cargo run --example sqlite_orders --features sqlite

use serde_json::json;
use yoke_fsm::{Engine, Error, Event, SqliteStore, Transition, Workflow};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let workflow = Workflow::builder("order", "placed")
        .transition(
            Transition::new("placed", "pay", "paid")
                .guard(json!({ ">=": [{ "var": "amount" }, { "var": "total" }] }))
                .action("send_receipt", json!({})),
        )
        .transition(
            Transition::new("paid", "ship", "shipped")
                .action("notify_carrier", json!({ "carrier": "ups" })),
        )
        .on("shipped", "deliver", "delivered")
        .on("paid", "refund", "refunded")
        .terminal(["delivered", "refunded"])
        .build()?;

    println!("{}", workflow.to_mermaid());

    let store = SqliteStore::connect("sqlite::memory:")
        .await
        .map_err(Error::Store)?;
    let engine = Engine::new(workflow, store)?;

    engine.start("acme", "order-42", Some("storefront")).await?;
    engine
        .fire(
            "acme",
            "order-42",
            Event::new("pay")
                .data(json!({ "amount": 120, "total": 120 }))
                .by("alice@example.com"),
        )
        .await?;
    engine.fire("acme", "order-42", "ship").await?;

    // An outbox worker: run each action, then acknowledge it.
    for job in engine.pending("acme", 10).await? {
        println!(
            "running {} for {} (seq {})",
            job.action.kind, job.instance_id, job.seq
        );
        engine.ack("acme", &[job.id]).await?;
    }

    // The ledger is append-only, even to raw SQL.
    let res = sqlx::query("DELETE FROM fsm_ledger")
        .execute(engine.store().pool())
        .await;
    println!(
        "raw DELETE on the ledger: {}",
        if res.is_err() { "refused" } else { "allowed?!" }
    );

    for e in engine.history("acme", "order-42").await? {
        println!(
            "#{} {:?} {:?} -> {} by {:?}",
            e.seq, e.kind, e.event, e.to, e.actor
        );
    }
    println!(
        "verified state: {}",
        engine.verify("acme", "order-42").await?
    );
    Ok(())
}
