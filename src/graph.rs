// SPDX-FileCopyrightText: 2026 FastYoke, Inc.
// SPDX-License-Identifier: MIT

//! Checks over a state graph given as plain edges.
//!
//! [`Workflow::validate`](crate::Workflow::validate) is built on these, and
//! they take borrowed `(from, event, to)` triples so that any other workflow
//! representation (your own schema type, raw JSON) can run the same checks
//! without converting to a [`Workflow`](crate::Workflow) first.
//!
//! Every function is pure, allocates only its result and a few sets, and
//! runs in time linear in the number of edges.
//!
//! ```
//! use yoke_fsm::graph::{duplicate_keys, Edge};
//! use serde_json::json;
//!
//! // Edges straight from a JSON document of your own shape.
//! let doc = json!({ "edges": [["a", "go", "b"], ["a", "go", "c"]] });
//! let edges = doc["edges"].as_array().unwrap().iter().map(|e| {
//!     Edge::new(e[0].as_str().unwrap(), e[1].as_str().unwrap(), e[2].as_str().unwrap())
//! });
//! assert_eq!(duplicate_keys(edges), vec![("a", "go")]);
//! ```

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

/// One edge of a state graph: `from --event--> to`, borrowed from whatever
/// holds the definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Edge<'a> {
    /// Source state.
    pub from: &'a str,
    /// Event name.
    pub event: &'a str,
    /// Target state.
    pub to: &'a str,
}

impl<'a> Edge<'a> {
    /// An edge `from --event--> to`.
    pub fn new(from: &'a str, event: &'a str, to: &'a str) -> Self {
        Self { from, event, to }
    }
}

/// `(from, event)` pairs declared more than once.
///
/// Two edges with the same source and event make the machine
/// non-deterministic: which one fires would depend on declaration order.
/// Returns each offending pair once, sorted. Edges with an empty `from` or
/// `event` are skipped (report those separately). An empty result means the
/// graph is deterministic.
pub fn duplicate_keys<'a, I>(edges: I) -> Vec<(&'a str, &'a str)>
where
    I: IntoIterator<Item = Edge<'a>>,
{
    let mut seen = HashSet::new();
    let mut dups = BTreeSet::new();
    for e in edges {
        if e.from.is_empty() || e.event.is_empty() {
            continue;
        }
        if !seen.insert((e.from, e.event)) {
            dups.insert((e.from, e.event));
        }
    }
    dups.into_iter().collect()
}

/// Declared terminal states that have an outgoing edge, in declaration order.
///
/// A terminal state means "nothing happens after this", so an edge leaving
/// one contradicts the declaration. An empty result means every declared
/// terminal is a true sink.
pub fn leaky_terminals<'a, I>(terminals: &[&'a str], edges: I) -> Vec<&'a str>
where
    I: IntoIterator<Item = Edge<'a>>,
{
    let froms: HashSet<&str> = edges.into_iter().map(|e| e.from).collect();
    terminals
        .iter()
        .copied()
        .filter(|t| froms.contains(t))
        .collect()
}

/// States that some edge leads to but that have no outgoing edge, are not
/// declared terminal and are not the initial state: probably a typo that
/// created a dead end. Sorted.
pub fn silent_terminals<'a, I>(initial: &str, terminals: &[&str], edges: I) -> Vec<&'a str>
where
    I: IntoIterator<Item = Edge<'a>>,
{
    let mut froms = HashSet::new();
    let mut tos = BTreeSet::new();
    for e in edges {
        froms.insert(e.from);
        tos.insert(e.to);
    }
    tos.into_iter()
        .filter(|s| !froms.contains(s) && !terminals.contains(s) && *s != initial)
        .collect()
}

/// The states reachable from `initial` by following edges, including
/// `initial` itself.
///
/// A known state missing from the result can never be entered by a
/// transition (only by an override).
pub fn reachable<'a, I>(initial: &'a str, edges: I) -> HashSet<&'a str>
where
    I: IntoIterator<Item = Edge<'a>>,
{
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in edges {
        adj.entry(e.from).or_default().push(e.to);
    }
    // Breadth-first search from the initial state.
    let mut seen = HashSet::new();
    let mut queue = VecDeque::from([initial]);
    while let Some(s) = queue.pop_front() {
        if seen.insert(s) {
            if let Some(next) = adj.get(s) {
                queue.extend(next.iter().copied());
            }
        }
    }
    seen
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shorthand for building an edge.
    fn e<'a>(f: &'a str, ev: &'a str, t: &'a str) -> Edge<'a> {
        Edge::new(f, ev, t)
    }

    #[test]
    fn duplicates_are_sorted_deduped_and_skip_blanks() {
        let edges = [
            e("b", "x", "c"),
            e("a", "go", "b"),
            e("a", "go", "c"),
            e("a", "go", "d"),
            e("b", "x", "a"),
            e("", "go", "a"),
            e("", "go", "b"),
            e("a", "", "b"),
            e("a", "", "c"),
        ];
        assert_eq!(duplicate_keys(edges), vec![("a", "go"), ("b", "x")]);
    }

    #[test]
    fn terminals() {
        let edges = [e("a", "go", "b"), e("b", "on", "c"), e("a", "skip", "d")];
        assert_eq!(leaky_terminals(&["c", "b"], edges), vec!["b"]);
        assert_eq!(silent_terminals("a", &["c"], edges), vec!["d"]);
        assert_eq!(
            silent_terminals("a", &[], [e("a", "loop", "a")]),
            Vec::<&str>::new()
        );
    }

    #[test]
    fn reachability() {
        let edges = [e("a", "go", "b"), e("c", "go", "d")];
        let r = reachable("a", edges);
        assert!(r.contains("a") && r.contains("b") && !r.contains("c"));
    }
}
