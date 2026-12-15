// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

// These tests use JSONLogic guards.
#![cfg(feature = "jsonlogic")]

mod common;

use serde_json::json;
use yoke_fsm::{replay, EntryKind, Error, JsonLogicGuards, LedgerEntry, Workflow};

#[test]
fn validate_rejects_nondeterminism_and_leaky_terminals() {
    let wf = Workflow::from_json(
        r#"{ "initial_state": "a", "terminal_states": ["c"],
             "transitions": [
               { "from": "a", "event": "go", "to": "b" },
               { "from": "a", "event": "go", "to": "c" },
               { "from": "c", "event": "back", "to": "a" } ] }"#,
    )
    .unwrap();
    let v = wf.validate();
    assert_eq!(v.errors.len(), 2, "{v:?}");
    assert!(matches!(
        yoke_fsm::Engine::new(wf, yoke_fsm::MemoryStore::new()),
        Err(Error::InvalidWorkflow(_))
    ));
}

#[test]
fn validate_warns_about_unreachable_and_dead_ends() {
    let wf = Workflow::from_json(
        r#"{ "initial_state": "a", "states": ["orphan"],
             "transitions": [{ "from": "a", "event": "go", "to": "b" }] }"#,
    )
    .unwrap();
    let v = wf.validate();
    assert!(v.is_ok());
    assert!(v
        .warnings
        .iter()
        .any(|w| w.contains("'orphan' is not reachable")));
    assert!(v.warnings.iter().any(|w| w.contains("'b' has no outgoing")));
}

#[test]
fn step_is_pure_and_deterministic() {
    let wf = common::order();
    let g = JsonLogicGuards::default();
    let a = wf
        .step("placed", "pay", &json!({ "amount": 99 }), &g)
        .unwrap();
    let b = wf
        .step("placed", "pay", &json!({ "amount": 99 }), &g)
        .unwrap();
    assert_eq!(a, b);
    assert_eq!(a.to, "paid");
    assert!(matches!(
        wf.step("nowhere", "pay", &json!({}), &g),
        Err(Error::UnknownState(_))
    ));
}

#[test]
fn guard_budget_is_enforced() {
    let wf = Workflow::builder("w", "a")
        .transition(yoke_fsm::Transition::new("a", "go", "b").guard(json!({ "==": [1, 1] })))
        .terminal(["b"])
        .build()
        .unwrap();
    let r = wf.step("a", "go", &json!({}), &JsonLogicGuards::with_budget(1));
    assert!(
        matches!(
            r,
            Err(Error::Guard {
                source: yoke_fsm::GuardError::BudgetExceeded(1),
                ..
            })
        ),
        "{r:?}"
    );
}

#[test]
fn json_round_trip() {
    let wf = common::order();
    let text = serde_json::to_string(&wf).unwrap();
    assert_eq!(Workflow::from_json(&text).unwrap(), wf);
}

#[test]
fn mermaid() {
    let m = common::order().to_mermaid();
    assert!(m.starts_with("stateDiagram-v2\n    [*] --> placed\n"));
    assert!(m.contains("placed --> paid : pay [guarded]"));
    assert!(m.contains("delivered --> [*]"));
}

fn entry(
    seq: u64,
    kind: EntryKind,
    event: Option<&str>,
    from: Option<&str>,
    to: &str,
) -> LedgerEntry {
    LedgerEntry {
        seq,
        kind,
        event: event.map(Into::into),
        from: from.map(Into::into),
        to: to.into(),
        actor: None,
        reason: None,
        data: json!(null),
        recorded_at_ms: 0,
    }
}

#[test]
fn replay_detects_tampering() {
    let wf = common::order();
    let good = vec![
        entry(1, EntryKind::Created, None, None, "placed"),
        entry(
            2,
            EntryKind::Transition,
            Some("pay"),
            Some("placed"),
            "paid",
        ),
        entry(3, EntryKind::Override, None, Some("paid"), "placed"),
    ];
    assert_eq!(replay(&wf, &good).unwrap(), "placed");

    let mut gap = good.clone();
    gap[2].seq = 4;
    assert!(matches!(replay(&wf, &gap), Err(Error::CorruptLedger(_))));

    let mut bad_edge = good.clone();
    bad_edge[1].to = "shipped".into();
    assert!(matches!(
        replay(&wf, &bad_edge),
        Err(Error::CorruptLedger(_))
    ));

    let mut wrong_from = good.clone();
    wrong_from[1].from = Some("paid".into());
    assert!(matches!(
        replay(&wf, &wrong_from),
        Err(Error::CorruptLedger(_))
    ));

    assert!(matches!(
        replay(&wf, &good[1..]),
        Err(Error::CorruptLedger(_))
    ));
    assert!(matches!(replay(&wf, &[]), Err(Error::CorruptLedger(_))));
}
