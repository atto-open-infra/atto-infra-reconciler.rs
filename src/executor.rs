//! A run ID is permanently bound to an immutable desired and observed graph pair.
//! The provider must durably deduplicate (run, step) and enforce its own fencing.
//! Serialize different runs for the same deployment through the placement authority.
use super::*;
use atto_object_store::{Condition, Error as Storage, ObjectStore};
#[derive(Debug, PartialEq, Eq)]
pub enum Failure<E> {
    InvalidRun,
    InvalidGraph(Error),
    Conflict,
    Storage(Storage),
    Provider(E),
}
impl<E> From<Storage> for Failure<E> {
    fn from(e: Storage) -> Self {
        Self::Storage(e)
    }
}
pub trait Provider {
    type Error;
    /// Repeated calls with this run and step must return the same committed result.
    fn apply(
        &mut self,
        run: &str,
        step: usize,
        action: &Action,
        desired: Option<&Resource>,
    ) -> Result<(), Self::Error>;
}
/// Return the number of actions confirmed by this invocation. After any
/// ambiguous result, supply the original graphs and run ID on restart.
pub fn execute<P: Provider>(
    journal: &mut impl ObjectStore,
    provider: &mut P,
    run: &str,
    desired: &Graph,
    observed: &Graph,
) -> Result<usize, Failure<P::Error>> {
    if run.is_empty()
        || run.len() > 128
        || !run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Failure::InvalidRun);
    }
    let actions = plan(desired, observed).map_err(Failure::InvalidGraph)?;
    let key = format!("reconcile/v1/{run}");
    let identity =
        serde_json::to_vec(&(desired, observed, &actions)).map_err(|_| Failure::Conflict)?;
    let encode = |step: usize| {
        let mut bytes = (step as u64).to_be_bytes().to_vec();
        bytes.extend_from_slice(&identity);
        bytes
    };
    let (start, mut version) = match journal.get(&key)? {
        None => (0, journal.put(&key, encode(0), Condition::Absent)?),
        Some(record) => {
            let (prefix, body) = record.bytes.split_at_checked(8).ok_or(Failure::Conflict)?;
            if body != identity {
                return Err(Failure::Conflict);
            }
            let cursor = usize::try_from(u64::from_be_bytes(
                prefix.try_into().map_err(|_| Failure::Conflict)?,
            ))
            .map_err(|_| Failure::Conflict)?;
            if cursor > actions.len() {
                return Err(Failure::Conflict);
            }
            (cursor, record.version)
        }
    };
    for (step, action) in actions.iter().enumerate().skip(start) {
        let resource = match action {
            Action::Upsert(id) => desired.get(id),
            Action::Delete(_) => None,
        };
        provider
            .apply(run, step, action, resource)
            .map_err(Failure::Provider)?;
        version = journal.put(&key, encode(step + 1), Condition::Match(version))?;
    }
    Ok(actions.len() - start)
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_storage_sqlite::cas::SqliteCas;
    #[derive(Default)]
    struct Mock {
        seen: BTreeSet<(String, usize)>,
        changes: Vec<String>,
        lost: bool,
    }
    impl Provider for Mock {
        type Error = ();
        fn apply(
            &mut self,
            run: &str,
            step: usize,
            action: &Action,
            _: Option<&Resource>,
        ) -> Result<(), ()> {
            if self.seen.insert((run.into(), step)) {
                self.changes.push(match action {
                    Action::Upsert(id) => format!("+{id}"),
                    Action::Delete(id) => format!("-{id}"),
                });
            }
            if step == 1 && !self.lost {
                self.lost = true;
                return Err(());
            }
            Ok(())
        }
    }
    #[test]
    fn reopen_after_lost_reply_keeps_dependency_refresh_and_delete_order() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("journal.db");
        let mut provider = Mock::default();
        let mut journal = SqliteCas::open(&path).unwrap();
        let mut old = Graph::new();
        for id in ["db", "app", "retired", "unrelated"] {
            old.insert(
                id.into(),
                Resource {
                    revision: 1,
                    dependencies: BTreeSet::new(),
                },
            );
        }
        old.get_mut("app").unwrap().dependencies.insert("db".into());
        let mut desired = old.clone();
        desired.get_mut("db").unwrap().revision = 2;
        desired.remove("retired");
        assert_eq!(
            execute(&mut journal, &mut provider, "deploy-1", &desired, &old),
            Err(Failure::Provider(()))
        );
        drop(journal);
        let mut journal = SqliteCas::open(&path).unwrap();
        assert_eq!(
            execute(&mut journal, &mut provider, "deploy-1", &old, &old),
            Err(Failure::Conflict)
        );
        assert_eq!(
            execute(&mut journal, &mut provider, "deploy-1", &desired, &old),
            Ok(2)
        );
        assert_eq!(provider.changes, ["+db", "+app", "-retired"]);
        assert_eq!(
            execute(&mut journal, &mut provider, "deploy-1", &desired, &old),
            Ok(0)
        );
    }
}
