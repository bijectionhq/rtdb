//! When a database may answer a fresh read at the head a round returned.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the round found: the database awake with its log through `target`, or parked at its root through `through`.
#[derive(Clone, Copy)]
pub(super) enum Round {
    Hot { target: u64 },
    Cold { through: u64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Confirm {
    /// The applied prefix holds the round's head.
    Answer,
    /// A reader applies the log through the head first, then asks again.
    CatchUp,
    /// The writer's own segment holds more than the writer applied.
    Uncommitted,
    /// The head moved past this writer.
    Superseded,
    /// The database is parked at a root this reader did not open.
    Parked,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Round {
    pub(super) open spec fn head(self) -> u64 {
        match self {
            Round::Hot { target } => target,
            Round::Cold { through } => through,
        }
    }
}

}

/// `owns` is `None` for a reader, and for a writer whether the round's segment is its own. `applied` is the position of
/// the last record applied. The caller relies on `Answer` alone: the state it then reads is never older than the head
/// the round returned, and a writer answers only while that head is its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Answer ==> (applied matches Some(at) && round.head() <= at),
        out is Answer && round is Cold ==> applied == Some(round.head()),
        out is Answer && owns is Some ==> owns == Some(true) && round is Hot,
        owns is Some && !(owns == Some(true) && round is Hot) ==> out is Superseded,
        out is Superseded ==> owns is Some,
        out is CatchUp ==> owns is None && round is Hot,
))]
pub(super) fn confirm(owns: Option<bool>, applied: Option<u64>, round: Round) -> Confirm {
    match (owns, round) {
        (Some(true), Round::Hot { target }) => match applied {
            Some(at) if target <= at => Confirm::Answer,
            _ => Confirm::Uncommitted,
        },
        (Some(_), _) => Confirm::Superseded,
        (None, Round::Hot { target }) => match applied {
            Some(at) if target <= at => Confirm::Answer,
            _ => Confirm::CatchUp,
        },
        (None, Round::Cold { through }) => match applied {
            Some(at) if at == through => Confirm::Answer,
            _ => Confirm::Parked,
        },
    }
}

/// The head a writer answers at with no round. `held` is its head lease, judged before it read `applied`. The caller
/// relies on an answer only under a held lease: then no successor has committed, and what this writer acknowledged it
/// has applied (`RTDB.Read.HeadLease.held_lease_covers`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if held { Some(applied) } else { None }))]
pub(super) fn leased(held: bool, applied: u64) -> Option<u64> {
    if held { Some(applied) } else { None }
}

#[test]
fn a_lapsed_lease_answers_nothing() {
    assert_eq!(leased(true, 7), Some(7));
    assert_eq!(leased(false, 7), None);
}

#[test]
fn a_database_answers_only_from_a_prefix_that_holds_the_head() {
    let hot = Round::Hot { target: 7 };
    let cold = Round::Cold { through: 7 };
    assert_eq!(confirm(Some(true), Some(7), hot), Confirm::Answer);
    assert_eq!(confirm(Some(true), Some(6), hot), Confirm::Uncommitted);
    assert_eq!(confirm(Some(false), Some(9), hot), Confirm::Superseded);
    assert_eq!(confirm(Some(true), Some(7), cold), Confirm::Superseded);
    assert_eq!(confirm(None, Some(8), hot), Confirm::Answer);
    assert_eq!(confirm(None, Some(6), hot), Confirm::CatchUp);
    assert_eq!(confirm(None, None, hot), Confirm::CatchUp);
    assert_eq!(confirm(None, Some(7), cold), Confirm::Answer);
    assert_eq!(confirm(None, Some(8), cold), Confirm::Parked);
}
