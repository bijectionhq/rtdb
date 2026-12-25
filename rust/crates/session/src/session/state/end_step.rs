//! What a session keeps once a transaction has ended: its settings, and the last decision that it can name.
//! PostgreSQL: what `SET` did in a transaction is undone if the transaction does not commit.
//!
//! `verification/verus/settings_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a transaction ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What the session heard of a transaction that it sent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Heard {
    Decided,
    /// It is certain that nothing was applied, and no decision was recorded.
    NotApplied,
    /// Its outcome is not known: no reply came, or the reply does not say.
    Unknown,
}

/// The decision that `SHOW latest_submitted_tx` names. A client asks it after a COMMIT whose outcome it was not told, so the
/// decision of an `earlier` transaction must not stand there as the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    heard is Decided ==> out == decided,
    heard is NotApplied ==> out == earlier,
    heard is Unknown ==> out is None,
))]
pub(super) fn last_decision<T>(earlier: Option<T>, decided: Option<T>, heard: Heard) -> Option<T> {
    match heard {
        Heard::Decided => decided,
        Heard::NotApplied => earlier,
        Heard::Unknown => None,
    }
}

#[cfg(test)]
#[test]
fn an_unknown_outcome_leaves_no_earlier_decision_to_be_taken_for_it() {
    assert_eq!(last_decision(Some(1), Some(2), Heard::Decided), Some(2));
    assert_eq!(last_decision(Some(1), None, Heard::NotApplied), Some(1));
    assert_eq!(last_decision(Some(1), None, Heard::Unknown), None);
}

#[cfg(test)]
#[test]
fn only_a_known_commit_keeps_what_a_writing_transaction_set() {
    let stand = |ended| stand_after("before", "now", ended);
    assert_eq!((stand(Ended::Read), stand(Ended::Decided { committed: true })), ("now", "now"));
    for ended in [Ended::RolledBack, Ended::Undecided, Ended::Decided { committed: false }] { assert_eq!(stand(ended), "before", "{ended:?}"); }
}
