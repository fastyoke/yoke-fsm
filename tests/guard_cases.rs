// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The guard cases every FastYoke evaluator runs, from
//! `fixtures/guard-cases.json`.
#![cfg(feature = "jsonlogic")]

use serde_json::{json, Value};
use yoke_fsm::{GuardError, GuardEvaluator, JsonLogicGuards};

#[test]
fn shared_guard_cases() {
    let file: Value = serde_json::from_str(include_str!("fixtures/guard-cases.json")).unwrap();
    for case in file["cases"].as_array().unwrap() {
        let got = JsonLogicGuards::default().evaluate(&case["rule"], &case["data"]);
        let ok = match &case["expect"] {
            Value::Bool(want) => got == Ok(*want),
            e if e == "missing_var" => {
                got == Err(GuardError::MissingVar(case["var"].as_str().unwrap().into()))
            }
            _ => matches!(got, Err(GuardError::Malformed(_))),
        };
        assert!(ok, "{}: got {got:?}", case["name"]);
    }
}

#[test]
fn literal_objects_can_be_allowed_and_the_tag_still_comes_off() {
    let guards = JsonLogicGuards::default().allow_literal_objects();
    let two = json!({ "==": [1, 2], "!=": [1, 1] });
    assert_eq!(guards.evaluate(&two, &json!({})), Ok(true));
    let tagged = json!({ "==": [1, 2], "kind": "json_logic" });
    assert_eq!(guards.evaluate(&tagged, &json!({})), Ok(false));
}
