//! Which settings stand once a transaction has ended. PostgreSQL: what `SET` did in a transaction is undone if the
//! transaction does not commit.
//!
//! `verification/verus/settings_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a transaction ended.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Ended {
    /// A COMMIT found nothing to write.
    Read,
    /// A rollback, a COMMIT of a failed transaction, or one that is refused before a writer has it.
    RolledBack,
    /// A writer may have the commit, and has not said what it decided.
    Undecided,
    Decided { committed: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ended is Read || ended == (Ended::Decided { committed: true }) ==> out == now,
    !(ended is Read) && ended != (Ended::Decided { committed: true }) ==> out == before,
))]
pub(super) fn stand_after<T>(before: T, now: T, ended: Ended) -> T {
    match ended {
        Ended::Read | Ended::Decided { committed: true } => now,
        Ended::RolledBack | Ended::Undecided | Ended::Decided { committed: false } => before,
    }
}

#[cfg(test)]
#[test]
fn only_a_known_commit_keeps_what_a_writing_transaction_set() {
    let stand = |ended| stand_after("before", "now", ended);
    assert_eq!((stand(Ended::Read), stand(Ended::Decided { committed: true })), ("now", "now"));
    for ended in [Ended::RolledBack, Ended::Undecided, Ended::Decided { committed: false }] { assert_eq!(stand(ended), "before", "{ended:?}"); }
}
