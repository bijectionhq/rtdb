//! When a database may answer a fresh read at the head a round returned.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_log::seat::HeadOwnedNow;
use rtdb_storage_encoding::coord::DatabaseId;

/// What the round found: the database awake with its log through `target`, or parked at its root through `through`.
#[derive(Clone, Copy)]
pub(super) enum Round {
    Hot { target: u64 },
    Cold { through: u64 },
}

/// A confirmed read: at one instant after the request arrived the head of `database` was at `through` or below, and this
/// database had applied its log through there. Only [`confirm`] and [`leased`] form it.
///
/// It stays true, because a log only grows. It answers the request it was taken for and is not `Clone`. An await can come
/// between it and the answer, so whoever then reads the prefix asks [`Self::held_by`] of that prefix.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ReadThrough {
    database: DatabaseId,
    through: u64,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Confirm {
    /// The applied prefix holds the round's head.
    Answer(ReadThrough),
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

impl ReadThrough {
    pub(crate) closed spec fn owner(self) -> DatabaseId { self.database }
    pub(crate) closed spec fn at(self) -> u64 { self.through }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadThrough {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(crate) fn through(&self) -> u64 { self.through }

    /// Whether a prefix of `database` applied through `applied` holds what was confirmed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner() == database && self.at() <= applied)))]
    pub(crate) fn held_by(&self, database: DatabaseId, applied: u64) -> bool {
        self.database.same(database) && self.through <= applied
    }
}

/// `owns` is `None` for a reader, and for a writer whether the round's segment is its own. `applied` is the position of
/// the last record of `database` applied. The caller relies on `Answer` alone: the state it then reads is never older than
/// the head the round returned, and a writer answers only while that head is its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Answer ==> (applied matches Some(at) && round.head() <= at),
        out matches Confirm::Answer(read) ==> read.owner() == database && read.at() == round.head(),
        out is Answer && round is Cold ==> applied == Some(round.head()),
        out is Answer && owns is Some ==> owns == Some(true) && round is Hot,
        owns is Some && !(owns == Some(true) && round is Hot) ==> out is Superseded,
        out is Superseded ==> owns is Some,
        (out is CatchUp) == (owns is None && round is Hot && !(applied matches Some(at) && round.head() <= at)),
        (out is Uncommitted) == (owns == Some(true) && round is Hot && !(applied matches Some(at) && round.head() <= at)),
        (out is Parked) == (owns is None && round is Cold && applied != Some(round.head())),
        (out is Superseded) == (owns is Some && !(owns == Some(true) && round is Hot)),
))]
pub(super) fn confirm(owns: Option<bool>, applied: Option<u64>, round: Round, database: DatabaseId) -> Confirm {
    match (owns, round) {
        (Some(true), Round::Hot { target }) => match applied {
            Some(at) if target <= at => Confirm::Answer(ReadThrough { database, through: target }),
            _ => Confirm::Uncommitted,
        },
        (Some(_), _) => Confirm::Superseded,
        (None, Round::Hot { target }) => match applied {
            Some(at) if target <= at => Confirm::Answer(ReadThrough { database, through: target }),
            _ => Confirm::CatchUp,
        },
        (None, Round::Cold { through }) => match applied {
            Some(at) if at == through => Confirm::Answer(ReadThrough { database, through }),
            _ => Confirm::Parked,
        },
    }
}

/// A hot reader needs a ready prefix. A cold reader may use a retained prefix at the exact parked root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        round is Hot ==> ((out is Answer) == (ready matches Some(at) && round.head() <= at)),
        round is Cold ==> ((out is Answer) == (prefix == Some(round.head()))),
        out matches Confirm::Answer(read) ==> read.owner() == database && read.at() == round.head(),
        (out is CatchUp) == (round is Hot && !(out is Answer)),
        (out is Parked) == (round is Cold && !(out is Answer)),
))]
pub(super) fn confirm_reader(ready: Option<u64>, prefix: Option<u64>, round: Round, database: DatabaseId) -> Confirm {
    let applied = match round {
        Round::Hot { .. } => ready,
        Round::Cold { .. } => prefix,
    };
    confirm(None, applied, round, database)
}

/// The head a writer answers at with no round. `head` is what its lease lent it before it read `applied`, the position
/// through which it applied `database`. The caller relies on an answer only under a held lease: then no successor has
/// committed, and what this writer acknowledged it has applied (`RTDB.Read.HeadLease.held_lease_covers`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (match head {
            Some(owned) => owned.owner_of() == database,
            None => false,
        }),
        out matches Some(read) ==> read.owner() == database && read.at() == applied,
))]
pub(super) fn leased(head: Option<HeadOwnedNow>, database: DatabaseId, applied: u64) -> Option<ReadThrough> {
    let Some(owned) = head else { return None };
    if owned.is_of(database) { Some(ReadThrough { database, through: applied }) } else { None }
}

#[test]
fn a_lapsed_lease_answers_nothing() {
    assert!(leased(None, DatabaseId([1; 16]), 7).is_none());
}

#[test]
fn a_database_answers_only_from_a_prefix_that_holds_the_head() {
    let database = DatabaseId([1; 16]);
    let hot = Round::Hot { target: 7 };
    let cold = Round::Cold { through: 7 };
    assert!(matches!(confirm_reader(None, Some(7), hot, database), Confirm::CatchUp));
    assert!(matches!(confirm_reader(None, Some(7), cold, database), Confirm::Answer(_)));
    assert!(matches!(confirm_reader(None, Some(8), cold, database), Confirm::Parked));
    let judge = |owns, applied, round| confirm(owns, applied, round, database);
    let answers = |step| matches!(step, Confirm::Answer(read) if read.held_by(database, 7) && !read.held_by(database, 6));
    assert!(answers(judge(Some(true), Some(7), hot)));
    assert!(matches!(judge(Some(true), Some(6), hot), Confirm::Uncommitted));
    assert!(matches!(judge(Some(false), Some(9), hot), Confirm::Superseded));
    assert!(matches!(judge(Some(true), Some(7), cold), Confirm::Superseded));
    assert!(answers(judge(None, Some(8), hot)));
    assert!(matches!(judge(None, Some(6), hot), Confirm::CatchUp));
    assert!(matches!(judge(None, None, hot), Confirm::CatchUp));
    assert!(answers(judge(None, Some(7), cold)));
    assert!(matches!(judge(None, Some(8), cold), Confirm::Parked));
}
