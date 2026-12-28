//! When a database may answer a fresh read at the end that its log answered.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::log_end::LedNow;
use rtdb_storage_encoding::coord::DatabaseId;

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
    /// The applied prefix holds the end that the log answered.
    Answer(ReadThrough),
    /// A reader applies the log through the head first, then asks again.
    CatchUp,
    /// The writer's own log holds more than the writer applied.
    Uncommitted,
    /// Another writer has the log.
    Superseded,
}

#[cfg(verus_keep_ghost)]
verus! {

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

/// `owns` is `None` for a reader, and for a writer whether it had the log after the log answered `end`. `applied` is the
/// position of the last record of `database` applied. The caller relies on `Answer` alone: the state it then reads is never
/// older than `end`, and a writer answers only while the log is its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Answer) == ((owns matches Some(own) ==> own) && (applied matches Some(at) && end <= at)),
        out matches Confirm::Answer(read) ==> read.owner() == database && read.at() == end,
        (out is CatchUp) == (owns is None && !(applied matches Some(at) && end <= at)),
        (out is Uncommitted) == (owns == Some(true) && !(applied matches Some(at) && end <= at)),
        (out is Superseded) == (owns == Some(false)),
))]
pub(super) fn confirm(owns: Option<bool>, applied: Option<u64>, end: u64, database: DatabaseId) -> Confirm {
    if let Some(false) = owns { return Confirm::Superseded; }
    match applied {
        Some(at) if end <= at => Confirm::Answer(ReadThrough { database, through: end }),
        _ => if owns.is_some() { Confirm::Uncommitted } else { Confirm::CatchUp },
    }
}

/// The position a writer answers at with no round. `led` is what the lease of its hold lent it before it read `applied`, the
/// position through which it applied `database`. The caller relies on an answer only under a held lease: then no successor has
/// committed, and what this writer acknowledged it has applied (`RTDB.Read.HeadLease.held_lease_covers`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (match led {
            Some(led) => led.owner_of() == database,
            None => false,
        }),
        out matches Some(read) ==> read.owner() == database && read.at() == applied,
))]
pub(super) fn leased(led: Option<LedNow>, database: DatabaseId, applied: u64) -> Option<ReadThrough> {
    let Some(led) = led else { return None };
    if led.is_of(database) { Some(ReadThrough { database, through: applied }) } else { None }
}

#[test]
fn only_a_held_lease_answers_without_a_round() {
    let database = DatabaseId([1; 16]);
    assert!(leased(None, database, 7).is_none());
    assert!(leased(Some(LedNow::shown(DatabaseId([2; 16]))), database, 7).is_none());
    assert_eq!(leased(Some(LedNow::shown(database)), database, 7).unwrap().through(), 7);
}

#[test]
fn a_database_answers_only_from_a_prefix_that_holds_the_end_of_its_log() {
    let database = DatabaseId([1; 16]);
    let judge = |owns, applied| confirm(owns, applied, 7, database);
    let answers = |step| matches!(step, Confirm::Answer(read) if read.held_by(database, 7) && !read.held_by(database, 6));
    assert!(answers(judge(Some(true), Some(7))));
    assert!(matches!(judge(Some(true), Some(6)), Confirm::Uncommitted));
    assert!(matches!(judge(Some(false), Some(9)), Confirm::Superseded));
    assert!(answers(judge(None, Some(8))));
    assert!(matches!(judge(None, Some(6)), Confirm::CatchUp));
    assert!(matches!(judge(None, None), Confirm::CatchUp));
}
