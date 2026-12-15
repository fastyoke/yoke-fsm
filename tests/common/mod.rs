// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

use serde_json::json;
use yoke_fsm::{Transition, Workflow};

pub fn order() -> Workflow {
    Workflow::builder("order", "placed")
        .transition(
            Transition::new("placed", "pay", "paid")
                .guard(json!({ ">=": [{ "var": "amount" }, 40] }))
                .action("send_receipt", json!({ "template": "paid" })),
        )
        .transition(Transition::new("paid", "ship", "shipped").action("notify_carrier", json!({})))
        .on("shipped", "note", "shipped")
        .on("shipped", "deliver", "delivered")
        .on("paid", "refund", "refunded")
        .terminal(["delivered", "refunded"])
        .build()
        .expect("valid workflow")
}
