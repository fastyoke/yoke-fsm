// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! The workflow definition: states, transitions, guards and actions.
//!
//! A [`Workflow`] is plain data. It names an initial state, a list of
//! [`Transition`]s (`from --event--> to`, optionally guarded, optionally
//! carrying [`Action`]s), and the states in which an instance is finished.
//! Because it is data, it round-trips through JSON unchanged: you can keep
//! workflows in a database, version them, diff them, and let a visual
//! designer edit them, then load them here.
//!
//! Two operations matter:
//!
//! - [`Workflow::validate`] checks a definition before you trust it. It
//!   rejects machines that are not deterministic, and warns about likely
//!   authoring mistakes.
//! - [`Workflow::step`] computes a single transition as a pure function,
//!   `(state, event, data) -> (state', actions)`, with no I/O. The
//!   [`Engine`](crate::Engine) is a thin, durable wrapper around it.
//!
//! # JSON shape
//!
//! ```json
//! {
//!   "name": "order",
//!   "initial_state": "placed",
//!   "states": ["on_hold"],
//!   "terminal_states": ["delivered", "refunded"],
//!   "transitions": [
//!     { "from": "placed", "event": "pay", "to": "paid",
//!       "guard": { ">=": [{ "var": "amount" }, 40] },
//!       "actions": [{ "kind": "send_receipt", "params": { "template": "paid" } }] }
//!   ]
//! }
//! ```
//!
//! Only `initial_state` is required. `name`, `states`, `terminal_states`,
//! `guard`, `actions` and an action's `params` may be omitted.

use std::collections::{BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;
use crate::graph::{self, Edge};
use crate::guard::GuardEvaluator;

/// A side effect a transition asks for.
///
/// The engine never runs actions itself, and this crate attaches no meaning
/// to `kind` or `params`: they are instructions for *your* code. When a
/// transition commits, its actions are written to the store's outbox in the
/// same atomic write as the state change. A worker then reads them with
/// [`Engine::pending`](crate::Engine::pending), performs them, and calls
/// [`Engine::ack`](crate::Engine::ack).
///
/// This gives **at-least-once** delivery tied to the state change: an action
/// is never lost because the process died after the commit, and never
/// enqueued for a transition that did not commit. A worker that crashes
/// between doing the work and acknowledging it will see the item again, so
/// make actions idempotent (for example, key an email on the outbox `id`).
///
/// ```
/// use yoke_fsm::Action;
/// use serde_json::json;
///
/// let a: Action = serde_json::from_value(json!({ "kind": "send_receipt" })).unwrap();
/// assert_eq!(a.kind, "send_receipt");
/// assert!(a.params.is_null()); // `params` defaults to null
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Action {
    /// What to do, for example `"send_email"` or `"notify_carrier"`.
    ///
    /// Free-form: your worker matches on it.
    pub kind: String,
    /// Parameters for the action, passed through to the outbox unchanged.
    ///
    /// `null` when the definition gives none.
    #[serde(default)]
    pub params: Value,
}

/// One edge of the state graph: `from --event--> to`.
///
/// An instance in state `from` that receives `event` moves to `to`, provided
/// the optional [`guard`](Transition::guard) passes. At most one transition
/// may exist per `(from, event)` pair; [`Workflow::validate`] rejects
/// duplicates, because the machine would no longer be deterministic.
///
/// # Self-loops
///
/// A transition whose `from` and `to` are the same state is a *self-loop*.
/// It does not move the instance, but it is otherwise a full transition: the
/// guard is evaluated, a ledger entry is appended, the version is bumped and
/// the actions are enqueued. Use self-loops for audit-only events ("note
/// added", "driver checked in"), for retrying a side effect while waiting on
/// a forward transition, and for counters.
///
/// Every firing appends to the ledger, which is append-only, so bound
/// automatically fired self-loops with a guard (`retry_count < 3`) or rate
/// limit them in the caller.
///
/// ```
/// use yoke_fsm::Transition;
/// use serde_json::json;
///
/// let t = Transition::new("placed", "pay", "paid")
///     .guard(json!({ ">=": [{ "var": "amount" }, 40] }))
///     .action("send_receipt", json!({ "template": "paid" }));
/// assert!(!t.is_self_loop());
/// assert!(Transition::new("shipped", "note", "shipped").is_self_loop());
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Transition {
    /// The state the instance must be in for this transition to apply.
    pub from: String,
    /// The state the instance moves to. Equal to `from` for a self-loop.
    pub to: String,
    /// The event name that fires this transition.
    pub event: String,
    /// An optional guard, evaluated against the event's
    /// [`data`](crate::Event::data) before anything is written.
    ///
    /// With the default `jsonlogic` feature this is a
    /// [JSONLogic](https://jsonlogic.com) rule, for example
    /// `{ ">=": [{ "var": "amount" }, 40] }`. Its meaning is up to the
    /// [`GuardEvaluator`] the engine was built with. If the guard evaluates to
    /// `false` the event is refused with [`Error::GuardRejected`] and nothing
    /// changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guard: Option<Value>,
    /// Side effects, written to the outbox when the transition commits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<Action>,
}

impl Transition {
    /// A transition `from --event--> to` with no guard and no actions.
    ///
    /// Note the argument order: source state, then event, then target state,
    /// which reads like the edge itself.
    pub fn new(from: impl Into<String>, event: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            event: event.into(),
            guard: None,
            actions: Vec::new(),
        }
    }

    /// Set the guard rule, replacing any previous one.
    #[must_use]
    pub fn guard(mut self, rule: Value) -> Self {
        self.guard = Some(rule);
        self
    }

    /// Append an action. Actions are enqueued in the order they are added.
    #[must_use]
    pub fn action(mut self, kind: impl Into<String>, params: Value) -> Self {
        self.actions.push(Action {
            kind: kind.into(),
            params,
        });
        self
    }

    /// True when `from == to`. See [Self-loops](Transition#self-loops).
    pub fn is_self_loop(&self) -> bool {
        self.from == self.to
    }
}

/// A finite state machine definition.
///
/// Usually loaded from JSON with [`Workflow::from_json`] (so it can live in a
/// database or be edited by a visual designer), or built in code with
/// [`Workflow::builder`]. See the [module documentation](self) for the JSON
/// shape.
///
/// A `Workflow` on its own is inert: it describes the graph and computes
/// single steps. To run instances durably, hand it to an
/// [`Engine`](crate::Engine).
///
/// ```
/// use yoke_fsm::Workflow;
///
/// let wf = Workflow::from_json(r#"{
///     "name": "door",
///     "initial_state": "closed",
///     "transitions": [
///         { "from": "closed", "event": "open",  "to": "open" },
///         { "from": "open",   "event": "close", "to": "closed" }
///     ]
/// }"#).unwrap();
/// assert!(wf.validate().is_ok());
/// assert_eq!(wf.target("closed", "open"), Some("open"));
/// assert_eq!(wf.target("closed", "close"), None);
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workflow {
    /// A human label for the workflow. Not used by the engine.
    #[serde(default)]
    pub name: String,
    /// The state every new instance starts in.
    pub initial_state: String,
    /// Extra states that no transition names yet (optional).
    ///
    /// Useful for a state you plan to wire up later, or as a target for
    /// [`Engine::override_state`](crate::Engine::override_state). Validation
    /// warns that such a state is unreachable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<String>,
    /// States in which an instance is finished.
    ///
    /// A declared terminal state may not have outgoing transitions:
    /// [`Workflow::validate`] reports one as an error. Declaring terminals is
    /// optional, but it lets validation tell an intended end state from a
    /// typo that accidentally created a dead end.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terminal_states: Vec<String>,
    /// The edges of the graph.
    #[serde(default)]
    pub transitions: Vec<Transition>,
}

/// The result of [`Workflow::validate`].
///
/// Errors make a workflow unusable: [`Engine::new`](crate::Engine::new) and
/// [`WorkflowBuilder::build`] refuse it. Warnings point at likely authoring
/// mistakes but leave a workflow that runs correctly; show them to whoever
/// edits the workflow.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Validation {
    /// Problems that make the workflow unusable, as readable sentences.
    pub errors: Vec<String>,
    /// Likely mistakes that still leave a usable workflow, as readable sentences.
    pub warnings: Vec<String>,
}

impl Validation {
    /// True when there are no errors. Warnings do not count.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// The outcome of a pure [`Workflow::step`]: which transition was taken.
///
/// Returned inside [`Fired`](crate::Fired) by [`Engine::fire`](crate::Engine::fire)
/// once the step has been committed.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    /// The state before the transition.
    pub from: String,
    /// The state after the transition. Equal to `from` for a self-loop.
    pub to: String,
    /// The event that fired.
    pub event: String,
    /// The actions the transition asks for, in definition order.
    pub actions: Vec<Action>,
}

impl Step {
    /// True when the step leaves the state unchanged (a self-loop).
    pub fn is_self_loop(&self) -> bool {
        self.from == self.to
    }
}

impl Workflow {
    /// Start building a workflow in code.
    ///
    /// ```
    /// use yoke_fsm::Workflow;
    ///
    /// let wf = Workflow::builder("ticket", "open")
    ///     .on("open", "assign", "assigned")
    ///     .on("assigned", "resolve", "resolved")
    ///     .terminal(["resolved"])
    ///     .build()
    ///     .unwrap();
    /// assert_eq!(wf.transitions.len(), 2);
    /// ```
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

    /// Parse a workflow from JSON.
    ///
    /// This only parses. Call [`Workflow::validate`] before trusting the
    /// result, or let [`Engine::new`](crate::Engine::new) do it.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidWorkflow`] if `json` is not valid JSON or does not
    /// match the workflow shape (for example, `initial_state` is missing).
    pub fn from_json(json: &str) -> Result<Self, Error> {
        serde_json::from_str(json).map_err(|e| Error::InvalidWorkflow(e.to_string()))
    }

    /// Every state the definition mentions, sorted: the initial state, both
    /// ends of every transition, [`states`](Workflow::states) and
    /// [`terminal_states`](Workflow::terminal_states).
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

    /// True when `state` appears anywhere in the definition (see
    /// [`Workflow::known_states`]).
    pub fn is_known_state(&self, state: &str) -> bool {
        self.known_states().contains(state)
    }

    /// True when `state` is listed in [`terminal_states`](Workflow::terminal_states).
    pub fn is_terminal(&self, state: &str) -> bool {
        self.terminal_states.iter().any(|s| s == state)
    }

    /// The transition for `(state, event)`, if any. Guards are not evaluated.
    pub fn transition(&self, state: &str, event: &str) -> Option<&Transition> {
        self.transitions
            .iter()
            .find(|t| t.from == state && t.event == event)
    }

    /// Where `event` leads from `state`, ignoring guards. `None` if no
    /// transition matches.
    pub fn target(&self, state: &str, event: &str) -> Option<&str> {
        self.transition(state, event).map(|t| t.to.as_str())
    }

    /// The events that have a transition out of `state`, in definition order,
    /// ignoring guards. Useful for showing which buttons to offer a user.
    ///
    /// ```
    /// use yoke_fsm::Workflow;
    ///
    /// let wf = Workflow::builder("order", "paid")
    ///     .on("paid", "ship", "shipped")
    ///     .on("paid", "refund", "refunded")
    ///     .terminal(["shipped", "refunded"])
    ///     .build()
    ///     .unwrap();
    /// let events: Vec<&str> = wf.events_from("paid").collect();
    /// assert_eq!(events, ["ship", "refund"]);
    /// ```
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

    /// The states reachable from the initial state by following transitions,
    /// including the initial state itself. Guards are ignored.
    pub fn reachable_states(&self) -> HashSet<&str> {
        graph::reachable(&self.initial_state, self.edges())
    }

    /// Check the definition.
    ///
    /// **Errors** (the workflow is unusable):
    ///
    /// - the initial state is empty;
    /// - a transition has an empty event or state name;
    /// - two transitions share a `(from, event)` pair, so the machine is not
    ///   deterministic;
    /// - a declared terminal state has an outgoing transition.
    ///
    /// **Warnings** (probably a mistake):
    ///
    /// - a state cannot be reached from the initial state;
    /// - a state has no outgoing transition but is not declared terminal (a
    ///   dead end that may be a typo in some `from`).
    ///
    /// ```
    /// use yoke_fsm::Workflow;
    ///
    /// let mut wf = Workflow::builder("w", "a")
    ///     .on("a", "go", "b")
    ///     .terminal(["b"])
    ///     .build()
    ///     .unwrap();
    /// assert!(wf.validate().is_ok());
    ///
    /// // A second edge for ("a", "go") makes the machine non-deterministic.
    /// wf.transitions.push(yoke_fsm::Transition::new("a", "go", "c"));
    /// let v = wf.validate();
    /// assert!(!v.is_ok());
    /// assert!(v.errors[0].contains("deterministic"));
    /// ```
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
    /// This is the whole state machine as a pure function:
    /// `(state, event, data) -> (state', actions)`. It performs no I/O and
    /// reads no clock, so the same inputs always give the same result, which
    /// makes it easy to test, to dry-run ("what would happen if..."), and to
    /// run on a client for instant feedback before the server commits.
    ///
    /// Steps, in order:
    ///
    /// 1. `state` must be a [known state](Workflow::known_states).
    /// 2. A transition for `(state, event)` must exist.
    /// 3. If it has a guard, `guards` evaluates it against `data`; it must
    ///    return `true`.
    ///
    /// # Errors
    ///
    /// - [`Error::UnknownState`] if `state` is not part of the workflow.
    /// - [`Error::NoTransition`] if no transition matches `(state, event)`.
    /// - [`Error::Guard`] if the guard could not be evaluated (for example it
    ///   reads a field `data` does not have, or exceeds its budget).
    /// - [`Error::GuardRejected`] if the guard evaluated to `false`.
    ///
    /// # Examples
    ///
    /// ```
    /// use yoke_fsm::{Error, JsonLogicGuards, Transition, Workflow};
    /// use serde_json::json;
    ///
    /// let wf = Workflow::builder("order", "placed")
    ///     .transition(
    ///         Transition::new("placed", "pay", "paid")
    ///             .guard(json!({ ">=": [{ "var": "amount" }, 40] })),
    ///     )
    ///     .terminal(["paid"])
    ///     .build()
    ///     .unwrap();
    /// let guards = JsonLogicGuards::default();
    ///
    /// let step = wf.step("placed", "pay", &json!({ "amount": 50 }), &guards).unwrap();
    /// assert_eq!(step.to, "paid");
    ///
    /// let refused = wf.step("placed", "pay", &json!({ "amount": 5 }), &guards);
    /// assert!(matches!(refused, Err(Error::GuardRejected { .. })));
    /// ```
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

    /// Render the state graph as a [Mermaid](https://mermaid.js.org)
    /// `stateDiagram-v2`, ready to paste into Markdown, a GitHub README or
    /// rustdoc.
    ///
    /// The initial state is drawn from `[*]`, each transition is labelled
    /// with its event (and `[guarded]` when it has a guard), and each
    /// declared terminal state leads to `[*]`.
    ///
    /// ```
    /// use yoke_fsm::Workflow;
    ///
    /// let wf = Workflow::builder("door", "closed")
    ///     .on("closed", "open", "open")
    ///     .on("open", "close", "closed")
    ///     .build()
    ///     .unwrap();
    /// assert_eq!(
    ///     wf.to_mermaid(),
    ///     "stateDiagram-v2\n    [*] --> closed\n    closed --> open : open\n    open --> closed : close\n"
    /// );
    /// ```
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

/// Builds a [`Workflow`] in code, validating it at the end.
///
/// Created by [`Workflow::builder`]. Each method consumes and returns the
/// builder, so calls chain; [`WorkflowBuilder::build`] runs
/// [`Workflow::validate`] and refuses a workflow with errors.
#[derive(Debug, Clone)]
pub struct WorkflowBuilder {
    /// The workflow under construction.
    wf: Workflow,
}

impl WorkflowBuilder {
    /// Add a transition, typically made with [`Transition::new`] and its
    /// `guard` / `action` methods.
    #[must_use]
    pub fn transition(mut self, t: Transition) -> Self {
        self.wf.transitions.push(t);
        self
    }

    /// Add an unguarded transition `from --event--> to` with no actions.
    #[must_use]
    pub fn on(self, from: &str, event: &str, to: &str) -> Self {
        self.transition(Transition::new(from, event, to))
    }

    /// Declare terminal states (appends to any already declared).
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

    /// Finish, validating the result. Warnings are ignored; call
    /// [`Workflow::validate`] on the result if you want to show them.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidWorkflow`] listing every validation error, joined
    /// with `"; "`.
    pub fn build(self) -> Result<Workflow, Error> {
        let v = self.wf.validate();
        if v.is_ok() {
            Ok(self.wf)
        } else {
            Err(Error::InvalidWorkflow(v.errors.join("; ")))
        }
    }
}
