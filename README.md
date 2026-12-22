# yoke-fsm: a durable FSM workflow engine for Rust

**A durable FSM workflow engine for Rust.** Define a finite state machine as
data (JSON or a builder), fire events at its instances, and get a workflow
engine you can trust with real records: guards run in a sandbox, every change
lands in an append-only ledger, concurrent writers cannot both win, and side
effects go through a transactional outbox. Keep it in memory, or make it
durable on SQLite.

[![crates.io](https://img.shields.io/crates/v/yoke-fsm.svg)](https://crates.io/crates/yoke-fsm)
[![docs.rs](https://docs.rs/yoke-fsm/badge.svg)](https://docs.rs/yoke-fsm)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/fastyoke/yoke-fsm/blob/main/LICENSE)

Part of the workflow engine behind [FastYoke](https://www.fastyoke.io), which
runs multi-tenant logistics and business workflows in production: FastYoke's
engine evaluates every transition guard, and checks every workflow it saves,
through this crate. The same guard evaluator decides conditional page routing
in FastYoke's [free form builder](https://www.fastyoke.io/free-forms).

```toml
[dependencies]
yoke-fsm = "0.1"                                        # in-memory + JSONLogic guards
# yoke-fsm = { version = "0.1", features = ["sqlite"] } # + durable SQLite store
```

## Why another state machine crate?

Most Rust FSM crates model a state machine *inside your program*: states are
types or enum variants, transitions are compiled in, and the machine lives as
long as the value does. That is the right tool for protocol parsers, device
drivers and game logic.

A **workflow** is different. An order, a shipment or a support ticket lives for
days, survives restarts, is changed by several people at once, and has to be
auditable afterwards. Its states are often edited by someone who does not
write Rust. `yoke-fsm` is built for that case:

| | |
|---|---|
| **Workflows are data** | JSON definitions you can store in a database, version, and edit in a visual designer, then validate before use. |
| **Deterministic transitions** | `(state, event, data) -> (state', actions)`. [`Workflow::step`] is pure; the same inputs always give the same answer. |
| **Sandboxed guards** | Guards are [JSONLogic](https://jsonlogic.com) rules run by [`fsm-guards`](https://crates.io/crates/fsm-guards) with a node budget. They are never string-parsed or executed as host code. Plug in your own with [`GuardEvaluator`]. |
| **Append-only ledger** | Every create, transition and override is an immutable [`LedgerEntry`] with actor, data and time. On SQLite, triggers make `UPDATE`/`DELETE` on the ledger fail. [`replay`] rebuilds and checks the state from it. |
| **Optimistic concurrency** | Each commit is conditional on the version read. Two writers racing on one instance: one wins, the other gets [`Error::Conflict`] and nothing of theirs is written. |
| **Transactional outbox** | A transition's actions are written in the same transaction as the state change. A worker drains them with [`Engine::pending`] / [`Engine::ack`], so a crash never loses or invents a side effect. |
| **Multi-tenant** | Every instance belongs to a tenant and every store query is scoped by it. |
| **Self-loops and overrides** | `from == to` transitions record audit events and retries without moving. [`Engine::override_state`] lets an operator force a state, with a mandatory reason, outside the graph. |

## Quick start

```rust
use yoke_fsm::{Engine, Event, MemoryStore, Workflow, Error};
use serde_json::json;

# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Error> {
let workflow = Workflow::from_json(r#"{
    "name": "order",
    "initial_state": "placed",
    "terminal_states": ["delivered", "refunded"],
    "transitions": [
        { "from": "placed",  "event": "pay",     "to": "paid",
          "guard": { ">=": [{ "var": "amount" }, 40] },
          "actions": [{ "kind": "send_receipt" }] },
        { "from": "paid",    "event": "ship",    "to": "shipped",
          "actions": [{ "kind": "notify_carrier", "params": { "carrier": "ups" } }] },
        { "from": "shipped", "event": "note",    "to": "shipped" },
        { "from": "shipped", "event": "deliver", "to": "delivered" },
        { "from": "paid",    "event": "refund",  "to": "refunded" }
    ]
}"#)?;

let engine = Engine::new(workflow, MemoryStore::new())?;
engine.start("acme", "order-1", Some("shop")).await?;

// A guard that fails leaves the order where it was.
let err = engine.fire("acme", "order-1", Event::new("pay").data(json!({ "amount": 10 }))).await;
assert!(matches!(err, Err(Error::GuardRejected { .. })));

// One that passes moves it, records who did it, and enqueues the receipt.
let fired = engine
    .fire("acme", "order-1", Event::new("pay").data(json!({ "amount": 40 })).by("alice@example.com"))
    .await?;
assert_eq!(fired.instance.state, "paid");
assert_eq!(fired.actions()[0].kind, "send_receipt");

engine.fire("acme", "order-1", "ship").await?;
engine.fire("acme", "order-1", "note").await?; // self-loop: same state, new ledger entry

// Run side effects from the outbox, then acknowledge them.
let jobs = engine.pending("acme", 100).await?;
assert_eq!(jobs.len(), 2);
let ids: Vec<i64> = jobs.iter().map(|j| j.id).collect();
engine.ack("acme", &ids).await?;

// The ledger is the audit trail, and it replays to the current state.
assert_eq!(engine.history("acme", "order-1").await?.len(), 4);
assert_eq!(engine.verify("acme", "order-1").await?, "shipped");
# Ok(())
# }
```

## Durable on SQLite

Enable the `sqlite` feature and swap the store. Nothing else changes.

```rust,ignore
use yoke_fsm::{Engine, SqliteStore};

let store = SqliteStore::connect("sqlite://workflows.db").await?; // WAL, foreign keys, busy timeout
let engine = Engine::new(workflow, store)?;
```

The schema ([`SQLITE_SCHEMA`](https://docs.rs/yoke-fsm/latest/yoke_fsm/constant.SQLITE_SCHEMA.html))
has three tables, `fsm_instances`, `fsm_ledger` and `fsm_outbox`, all keyed by
`tenant_id`. See [`examples/sqlite_orders.rs`](https://github.com/fastyoke/yoke-fsm/blob/main/examples/sqlite_orders.rs).
For another database, implement [`Store`]: five methods, one of which must be
atomic.

## Guards

With the default `jsonlogic` feature, a guard is a JSONLogic rule evaluated
against the event's data:

```json
{ "and": [
    { ">=": [{ "var": "paid" }, { "var": "total" }] },
    { "in": [{ "var": "country" }, ["US", "CA"]] }
] }
```

A rule that reads a variable the data does not have is an error
([`GuardError::MissingVar`]), not a silent `false`, and a rule that exceeds its
node budget is stopped. An object with two operators, such as
`{ ">": [...], "<": [...] }`, is an error too: plain JSONLogic reads it as a
literal, which would always pass. Combine them with `and`. Without the feature, [`NoGuards`] refuses any guarded
transition; implement [`GuardEvaluator`] to bring your own rule language. Keep
evaluators pure: no I/O, no clock.

## Validation and diagrams

[`Workflow::validate`] rejects a machine that is not deterministic (two
transitions for one `(state, event)`) or a terminal state with an outgoing
edge, and warns about unreachable states and undeclared dead ends.
The same checks are available over plain `(from, event, to)` edges in the
[`graph`] module, so you can run them on your own schema type or raw JSON
without converting it to a `Workflow`.
[`Workflow::to_mermaid`] renders the graph:

```mermaid
stateDiagram-v2
    [*] --> placed
    placed --> paid : pay [guarded]
    paid --> shipped : ship
    shipped --> shipped : note
    shipped --> delivered : deliver
    paid --> refunded : refund
    delivered --> [*]
    refunded --> [*]
```

## When to use something else

- **Compile-time state machines** (typestates, embedded, protocol parsers):
  [`statig`](https://crates.io/crates/statig), [`rust-fsm`](https://crates.io/crates/rust-fsm),
  [`sm`](https://crates.io/crates/sm) or [`smlang`](https://crates.io/crates/smlang).
- **Durable execution of arbitrary code** (sagas, long-running functions with
  timers): Temporal or Restate.
- **A full multi-tenant platform** with visual workflow design, forms, scheduling
  and integrations on top of this model: [FastYoke](https://www.fastyoke.io).

## License

MIT. See [LICENSE](https://github.com/fastyoke/yoke-fsm/blob/main/LICENSE).

[`Workflow::step`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Workflow.html#method.step
[`Workflow::validate`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Workflow.html#method.validate
[`Workflow::to_mermaid`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Workflow.html#method.to_mermaid
[`GuardEvaluator`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/trait.GuardEvaluator.html
[`GuardError::MissingVar`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/enum.GuardError.html#variant.MissingVar
[`NoGuards`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.NoGuards.html
[`LedgerEntry`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.LedgerEntry.html
[`replay`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/fn.replay.html
[`Error::Conflict`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/enum.Error.html#variant.Conflict
[`Engine::pending`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Engine.html#method.pending
[`Engine::ack`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Engine.html#method.ack
[`Engine::override_state`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/struct.Engine.html#method.override_state
[`graph`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/graph/index.html
[`Store`]: https://docs.rs/yoke-fsm/latest/yoke_fsm/trait.Store.html
