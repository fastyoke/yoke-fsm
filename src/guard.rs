// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! Guard evaluation.
//!
//! Guards are data, not code: a rule stored in the workflow definition and
//! evaluated by a sandboxed interpreter. They are never parsed as strings or
//! executed as host code, so a workflow edited by a user cannot run arbitrary
//! logic on your server.

use serde_json::Value;

/// Why a guard could not be evaluated. A guard that evaluates to `false` is
/// not an error; it is [`Error::GuardRejected`](crate::Error::GuardRejected).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum GuardError {
    /// The rule is not well formed, or uses an unsupported operator.
    #[error("guard rule malformed: {0}")]
    Malformed(String),
    /// The rule reads a variable the event data does not have.
    #[error("guard references missing variable '{0}'")]
    MissingVar(String),
    /// A type or arity error during evaluation.
    #[error("guard type error: {0}")]
    TypeError(String),
    /// The rule needed more evaluation steps than its budget allows.
    #[error("guard rule exceeded its budget of {0} nodes")]
    BudgetExceeded(usize),
    /// A custom operator registered with the evaluator failed.
    #[error("custom operator '{op}' failed: {message}")]
    CustomOpFailed {
        /// The operator name.
        op: String,
        /// Its error message.
        message: String,
    },
    /// A guard is present but no evaluator is configured.
    #[error("this engine has no guard evaluator; enable the `jsonlogic` feature or supply one")]
    Unsupported,
}

/// Evaluates guard rules. Implement it to plug in another rule language.
///
/// Implementations must be pure: no I/O and no clock, so that a transition
/// depends only on `(state, event, data)`.
pub trait GuardEvaluator: Send + Sync {
    /// Evaluate `rule` against `data`.
    fn evaluate(&self, rule: &Value, data: &Value) -> Result<bool, GuardError>;
}

/// Refuses every guard. The default when the `jsonlogic` feature is off.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoGuards;

impl GuardEvaluator for NoGuards {
    fn evaluate(&self, _rule: &Value, _data: &Value) -> Result<bool, GuardError> {
        Err(GuardError::Unsupported)
    }
}

/// [JSONLogic](https://jsonlogic.com) guards through
/// [`fsm-guards`](https://crates.io/crates/fsm-guards): a node budget caps the
/// work any rule can do, and a reference to a missing variable is an error
/// rather than a silent `false`.
///
/// ```
/// use yoke_fsm::{GuardEvaluator, JsonLogicGuards};
/// use serde_json::json;
///
/// let g = JsonLogicGuards::default();
/// let rule = json!({ ">=": [{ "var": "paid" }, { "var": "total" }] });
/// assert!(g.evaluate(&rule, &json!({ "paid": 50, "total": 40 })).unwrap());
/// ```
#[cfg(feature = "jsonlogic")]
#[derive(Debug, Clone, Copy)]
pub struct JsonLogicGuards {
    budget: usize,
}

#[cfg(feature = "jsonlogic")]
impl JsonLogicGuards {
    /// The default node budget.
    pub const DEFAULT_BUDGET: usize = 200;

    /// Evaluator with a custom node budget.
    pub fn with_budget(budget: usize) -> Self {
        Self { budget }
    }
}

#[cfg(feature = "jsonlogic")]
impl Default for JsonLogicGuards {
    fn default() -> Self {
        Self::with_budget(Self::DEFAULT_BUDGET)
    }
}

#[cfg(feature = "jsonlogic")]
impl GuardEvaluator for JsonLogicGuards {
    fn evaluate(&self, rule: &Value, data: &Value) -> Result<bool, GuardError> {
        let ctx = fsm_guards::EvalCtx::new().with_fuel(self.budget);
        fsm_guards::evaluate(rule, data, &ctx).map_err(|e| match e {
            fsm_guards::GuardError::Malformed(m) => GuardError::Malformed(m),
            fsm_guards::GuardError::MissingVar(p) => GuardError::MissingVar(p),
            fsm_guards::GuardError::TypeError(m) => GuardError::TypeError(m),
            fsm_guards::GuardError::FuelExceeded { limit } => GuardError::BudgetExceeded(limit),
            fsm_guards::GuardError::CustomOpFailed { op, source } => GuardError::CustomOpFailed {
                op,
                message: source,
            },
        })
    }
}

/// The evaluator [`Engine::new`](crate::Engine::new) uses.
#[cfg(feature = "jsonlogic")]
pub type DefaultGuards = JsonLogicGuards;
/// The evaluator [`Engine::new`](crate::Engine::new) uses.
#[cfg(not(feature = "jsonlogic"))]
pub type DefaultGuards = NoGuards;
