// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The workflow definition: states, transitions, guards and actions.

use std::collections::{BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;
use crate::graph::{self, Edge};
use crate::guard::GuardEvaluator;

/// A side effect a transition asks for.
///
/// The engine never runs actions itself. It returns them from
/// [`Engine::fire`](crate::Engine::fire) and, in the same atomic commit as the
/// state change, writes them to the store's outbox, so a worker can run each
/// one at least once even if the process dies right after the commit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Action {
    /// What to do, for example `"send_email"`. Free-form; your worker decides.
    pub kind: String,
    /// Parameters for the action. `null` when the definition gives none.
    #[serde(default)]
    pub params: Value,
}

/// One edge of the state graph.
///
/// A transition whose `from` and `to` are the same state is a *self-loop*: it
/// changes nothing but still evaluates its guard, appends a ledger entry and
/// enqueues its actions. Use it for audit-only events ("note added"), retries,
/// and counters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Transition {
    /// The state the instance must be in.
    pub from: String,
    /// The state the instance moves to.
    pub to: String,
    /// The event name that fires this transition.
    pub event: String,
    /// An optional guard. With the default `jsonlogic` feature this is a
    /// [JSONLogic](https://jsonlogic.com) rule evaluated against the event's data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guard: Option<Value>,
    /// Side effects, written to the outbox when the transition commits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<Action>,
}

impl Transition {
    /// A transition with no guard and no actions.
    pub fn new(from: impl Into<String>, event: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            event: event.into(),
            guard: None,
            actions: Vec::new(),
        }
    }

    /// Set the guard.
    #[must_use]
    pub fn guard(mut self, rule: Value) -> Self {
        self.guard = Some(rule);
        self
    }

    /// Add an action.
    #[must_use]
    pub fn action(mut self, kind: impl Into<String>, params: Value) -> Self {
        self.actions.push(Action {
            kind: kind.into(),
            params,
        });
        self
    }

    /// True when `from == to`.
    pub fn is_self_loop(&self) -> bool {
        self.from == self.to
    }
}

/// A finite state machine definition.
///
/// Usually loaded from JSON (so it can live in a database or be edited by a
/// visual designer), or built in code with [`Workflow::builder`].
///
/// ```
/// use yoke_fsm::Workflow;
///
/// let wf = Workflow::from_json(r#"{
///     "name": "door",
///     "initial_state": "closed",
///     "terminal_states": [],
///     "transitions": [
///         { "from": "closed", "event": "open",  "to": "open" },
///         { "from": "open",   "event": "close", "to": "closed" }
///     ]
/// }"#).unwrap();
/// assert_eq!(wf.target("closed", "open"), Some("open"));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workflow {
    /// A label for the workflow. Not used by the engine.
    #[serde(default)]
    pub name: String,
    /// The state every new instance starts in.
    pub initial_state: String,
    /// Extra states not named by any transition (optional).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<String>,
    /// States in which the instance is finished. A declared terminal state may
    /// not have outgoing transitions; [`Workflow::validate`] reports it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terminal_states: Vec<String>,
    /// The edges.
    #[serde(default)]
    pub transitions: Vec<Transition>,
}

/// Problems [`Workflow::validate`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Validation {
    /// Problems that make the workflow unusable. [`Engine`](crate::Engine) refuses them.
    pub errors: Vec<String>,
    /// Likely mistakes that still leave a usable workflow.
    pub warnings: Vec<String>,
}

impl Validation {
    /// True when there are no errors.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// The outcome of a pure [`Workflow::step`].
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    /// The state before.
    pub from: String,
    /// The state after.
    pub to: String,
    /// The event that fired.
    pub event: String,
    /// The actions the transition asks for.
    pub actions: Vec<Action>,
}

impl Step {
    /// True when the step leaves the state unchanged.
    pub fn is_self_loop(&self) -> bool {
        self.from == self.to
    }
}

impl Workflow {
    /// Start building a workflow in code.
    pub fn builder(name: impl Into<String>, initial_state: impl Into<String>) -> WorkflowBuilder {
        WorkflowBuilder {
            wf: Workflow {
                name: name.into(),
                initial_state: initial_state.into(),
                states: Vec::new(),
                terminal_states: Vec::new(),
                transitions: Vec::new(),
            },
        }
    }

    /// Parse a workflow from JSON. Does not validate it.
    pub fn from_json(json: &str) -> Result<Self, Error> {
        serde_json::from_str(json).map_err(|e| Error::InvalidWorkflow(e.to_string()))
    }

    /// Every state the definition mentions: the initial state, both ends of
    /// every transition, `states` and `terminal_states`.
    pub fn known_states(&self) -> BTreeSet<&str> {
        let mut out = BTreeSet::new();
        out.insert(self.initial_state.as_str());
        for t in &self.transitions {
            out.insert(t.from.as_str());
            out.insert(t.to.as_str());
        }
        out.extend(self.states.iter().map(String::as_str));
        out.extend(self.terminal_states.iter().map(String::as_str));
        out
    }

    /// True when `state` appears anywhere in the definition.
    pub fn is_known_state(&self, state: &str) -> bool {
        self.known_states().contains(state)
    }

    /// True when `state` is a declared terminal state.
    pub fn is_terminal(&self, state: &str) -> bool {
        self.terminal_states.iter().any(|s| s == state)
    }

    /// The transition for `(state, event)`, if any.
    pub fn transition(&self, state: &str, event: &str) -> Option<&Transition> {
        self.transitions
            .iter()
            .find(|t| t.from == state && t.event == event)
    }

    /// Where `event` leads from `state`, ignoring guards.
    pub fn target(&self, state: &str, event: &str) -> Option<&str> {
        self.transition(state, event).map(|t| t.to.as_str())
    }

    /// The events that have a transition out of `state`, ignoring guards.
    pub fn events_from<'a>(&'a self, state: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.transitions
            .iter()
            .filter(move |t| t.from == state)
            .map(|t| t.event.as_str())
    }

    /// The transitions as plain [`Edge`]s, for the checks in [`graph`].
    pub fn edges(&self) -> impl Iterator<Item = Edge<'_>> + Clone + '_ {
        self.transitions
            .iter()
            .map(|t| Edge::new(&t.from, &t.event, &t.to))
    }

    /// The states reachable from the initial state.
    pub fn reachable_states(&self) -> HashSet<&str> {
        graph::reachable(&self.initial_state, self.edges())
    }

    /// Check the definition.
    ///
    /// Errors: an empty initial state or event name, two transitions for the
    /// same `(from, event)` (the machine would not be deterministic), and a
    /// declared terminal state with an outgoing transition.
    ///
    /// Warnings: states that cannot be reached from the initial state, and
    /// dead ends (no outgoing transition) that are not declared terminal.
    pub fn validate(&self) -> Validation {
        let mut v = Validation::default();
        if self.initial_state.trim().is_empty() {
            v.errors.push("initial_state is empty".into());
        }
        for t in &self.transitions {
            if t.event.trim().is_empty() {
                v.errors.push(format!(
                    "transition {} -> {} has an empty event",
                    t.from, t.to
                ));
            }
            if t.from.trim().is_empty() || t.to.trim().is_empty() {
                v.errors
                    .push(format!("transition '{}' has an empty state name", t.event));
            }
        }
        for (from, event) in graph::duplicate_keys(self.edges()) {
            v.errors.push(format!(
                "two transitions for event '{event}' from state '{from}': the machine must be deterministic"
            ));
        }
        let terminals: Vec<&str> = self.terminal_states.iter().map(String::as_str).collect();
        for t in graph::leaky_terminals(&terminals, self.edges()) {
            v.errors
                .push(format!("terminal state '{t}' has an outgoing transition"));
        }
        let reachable = self.reachable_states();
        let froms: HashSet<&str> = self.transitions.iter().map(|t| t.from.as_str()).collect();
        for s in self.known_states() {
            if !reachable.contains(s) {
                v.warnings.push(format!(
                    "state '{s}' is not reachable from '{}'",
                    self.initial_state
                ));
            }
            if !froms.contains(s) && !self.is_terminal(s) && s != self.initial_state {
                v.warnings.push(format!(
                    "state '{s}' has no outgoing transition but is not declared terminal"
                ));
            }
        }
        v
    }

    /// Compute one transition without touching any store.
    ///
    /// `(state, event, data) -> (state', actions)`. Deterministic: the same
    /// inputs always give the same result. The guard, if any, is evaluated
    /// against `data` by `guards`.
    pub fn step<G: GuardEvaluator + ?Sized>(
        &self,
        state: &str,
        event: &str,
        data: &Value,
        guards: &G,
    ) -> Result<Step, Error> {
        if !self.is_known_state(state) {
            return Err(Error::UnknownState(state.to_owned()));
        }
        let t = self
            .transition(state, event)
            .ok_or_else(|| Error::NoTransition {
                state: state.to_owned(),
                event: event.to_owned(),
            })?;
        if let Some(rule) = &t.guard {
            let passed = guards.evaluate(rule, data).map_err(|source| Error::Guard {
                event: event.to_owned(),
                source,
            })?;
            if !passed {
                return Err(Error::GuardRejected {
                    state: state.to_owned(),
                    event: event.to_owned(),
                });
            }
        }
        Ok(Step {
            from: t.from.clone(),
            to: t.to.clone(),
            event: t.event.clone(),
            actions: t.actions.clone(),
        })
    }

    /// Render the state graph as a [Mermaid](https://mermaid.js.org) `stateDiagram-v2`.
    /// Guarded transitions are marked with `[guarded]`.
    pub fn to_mermaid(&self) -> String {
        let mut out = String::from("stateDiagram-v2\n");
        out.push_str(&format!("    [*] --> {}\n", self.initial_state));
        for t in &self.transitions {
            let mark = if t.guard.is_some() { " [guarded]" } else { "" };
            out.push_str(&format!(
                "    {} --> {} : {}{}\n",
                t.from, t.to, t.event, mark
            ));
        }
        for s in &self.terminal_states {
            out.push_str(&format!("    {s} --> [*]\n"));
        }
        out
    }
}

/// Builds a [`Workflow`] in code. See [`Workflow::builder`].
#[derive(Debug, Clone)]
pub struct WorkflowBuilder {
    wf: Workflow,
}

impl WorkflowBuilder {
    /// Add a transition.
    #[must_use]
    pub fn transition(mut self, t: Transition) -> Self {
        self.wf.transitions.push(t);
        self
    }

    /// Add an unguarded transition with no actions.
    #[must_use]
    pub fn on(self, from: &str, event: &str, to: &str) -> Self {
        self.transition(Transition::new(from, event, to))
    }

    /// Declare terminal states.
    #[must_use]
    pub fn terminal<I, S>(mut self, states: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.wf
            .terminal_states
            .extend(states.into_iter().map(Into::into));
        self
    }

    /// Finish, validating the result.
    pub fn build(self) -> Result<Workflow, Error> {
        let v = self.wf.validate();
        if v.is_ok() {
            Ok(self.wf)
        } else {
            Err(Error::InvalidWorkflow(v.errors.join("; ")))
        }
    }
}
