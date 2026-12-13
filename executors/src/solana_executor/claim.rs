//! Decide what a processing owner may do with a validated journal row
//! and the attempt captured by its own Redis claim. No RPC or storage I/O.

/// Only an already authenticated, non-quarantined admission reaches this rule.
pub(super) struct Admission<J, K> {
    pub journal: J,
    pub key: Option<K>,
    pub terminal: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Action<J, K, A> {
    Prepare(Option<J>),
    Rejected(J),
    Restore { journal: J, key: K, terminal: bool },
    Reconcile { attempt: A, terminal: bool },
}

/// A conflicting projection grants no action. Missing journal support is
/// only for embedded users. A missing *row* on the server is always an error.
pub(super) fn resolve<J, K: Eq, A>(
    admission: Option<Admission<J, K>>,
    stored: Option<A>,
    key_of: impl FnOnce(&A) -> K,
) -> Option<Action<J, K, A>> {
    use Action::*;
    let Some(Admission {
        journal,
        key,
        terminal,
    }) = admission
    else {
        return Some(match stored {
            None => Prepare(None),
            Some(attempt) => Reconcile {
                attempt,
                terminal: false,
            },
        });
    };
    match (key, stored) {
        (None, None) if terminal => Some(Rejected(journal)),
        (None, None) => Some(Prepare(Some(journal))),
        (Some(key), None) => Some(Restore {
            journal,
            key,
            terminal,
        }),
        (Some(key), Some(attempt)) if key == key_of(&attempt) => {
            Some(Reconcile { attempt, terminal })
        }
        _ => None,
    }
}
