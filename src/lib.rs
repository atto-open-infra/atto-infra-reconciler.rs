//! Deterministic desired-state diff and resumable provider execution.
pub mod executor;
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Resource {
    pub revision: u64,
    pub dependencies: BTreeSet<String>,
}
pub type Graph = BTreeMap<String, Resource>;
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    MissingDependency(String),
    Cycle,
    InvalidRevision(String),
    RevisionRegression(String),
}
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub enum Action {
    Upsert(String),
    Delete(String),
}
fn order(graph: &Graph) -> Result<Vec<String>, Error> {
    let mut done = BTreeSet::new();
    let mut result = Vec::new();
    for (id, r) in graph {
        if r.revision == 0 {
            return Err(Error::InvalidRevision(id.clone()));
        }
        for d in &r.dependencies {
            if !graph.contains_key(d) {
                return Err(Error::MissingDependency(d.clone()));
            }
        }
    }
    while result.len() < graph.len() {
        let next = graph
            .iter()
            .find(|(id, r)| !done.contains(*id) && r.dependencies.is_subset(&done))
            .map(|(id, _)| id.clone());
        let id = next.ok_or(Error::Cycle)?;
        done.insert(id.clone());
        result.push(id);
    }
    Ok(result)
}
/// Update dependencies before dependents; delete in reverse old graph order.
/// If desired changes a dependency edge, upserts precede deletion of retired resources.
pub fn plan(desired: &Graph, observed: &Graph) -> Result<Vec<Action>, Error> {
    let desired_order = order(desired)?;
    let old_order = order(observed)?;
    let mut affected = BTreeSet::new();
    let mut actions = Vec::new();
    for id in desired_order {
        let r = &desired[&id];
        if let Some(old) = observed.get(&id) {
            if r.revision < old.revision {
                return Err(Error::RevisionRegression(id));
            }
        }
        if observed.get(&id) != Some(r) || r.dependencies.iter().any(|d| affected.contains(d)) {
            affected.insert(id.clone());
            actions.push(Action::Upsert(id));
        }
    }
    for id in old_order.into_iter().rev() {
        if !desired.contains_key(&id) {
            actions.push(Action::Delete(id));
        }
    }
    Ok(actions)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn resource(revision: u64, deps: &[&str]) -> Resource {
        Resource {
            revision,
            dependencies: deps.iter().map(|d| d.to_string()).collect(),
        }
    }
    #[test]
    fn incremental_update_only_affected_closure() {
        let mut old = Graph::new();
        old.insert("db".into(), resource(1, &[]));
        old.insert("app".into(), resource(1, &["db"]));
        old.insert("unrelated".into(), resource(1, &[]));
        let mut desired = old.clone();
        desired.get_mut("db").unwrap().revision = 2;
        assert_eq!(
            plan(&desired, &old).unwrap(),
            vec![Action::Upsert("db".into()), Action::Upsert("app".into())]
        );
        assert!(plan(&desired, &desired).unwrap().is_empty());
        assert_eq!(
            plan(&Graph::new(), &old).unwrap(),
            vec![
                Action::Delete("unrelated".into()),
                Action::Delete("app".into()),
                Action::Delete("db".into())
            ]
        );
    }
    #[test]
    fn reject_cycles_and_regression() {
        let mut graph = Graph::new();
        graph.insert("a".into(), resource(1, &["a"]));
        assert_eq!(plan(&graph, &Graph::new()), Err(Error::Cycle));
        graph.insert("a".into(), resource(2, &[]));
        let mut desired = graph.clone();
        desired.get_mut("a").unwrap().revision = 1;
        assert_eq!(
            plan(&desired, &graph),
            Err(Error::RevisionRegression("a".into()))
        );
    }
}
