//! What becomes of the name of a database that ended. Verus area `ended_name`.
//!
//! A birth and an attach bind the name first and read the head again after it. A name that is free goes to the next create,
//! so only the proof of a drop frees it. A loss passes it to the successor, and every other ended database keeps it.
//! Disposal takes away what the pools say of a dropped database, but not while another pool still names it as its own.

#![allow(unexpected_cfgs)]

use rtdb_head_look::told_end::EndRead;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head of the database after its name was bound.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BoundHead<S> {
    /// Nothing was ever born under this id.
    Absent,
    Living,
    /// `successor` is what the End of a loss names.
    Ended { end: EndRead, successor: Option<S> },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NameNext<S> {
    /// The name serves the database.
    Serves,
    /// The next create may take the name.
    Free,
    PassOn(S),
    /// The ended database keeps the name until its drop.
    Keep,
}

/// What a pool says of a name of the database. `ours` says that the record is about this database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NameHeld {
    Unrecorded,
    Bound { ours: bool },
    Dropped { ours: bool },
    /// The database moved on to another pool.
    Moved,
    /// Its disposal in this pool began.
    Retiring,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What proves that nobody carries the database on.
pub open spec fn nobody_carries_on<S>(head: BoundHead<S>) -> bool {
    match head {
        BoundHead::Absent => true,
        BoundHead::Living => false,
        BoundHead::Ended { end, successor } => end is Dropped,
    }
}

/// The successor that the End of a loss names.
pub open spec fn carried_on_by<S>(head: BoundHead<S>) -> Option<S> {
    match head {
        BoundHead::Ended { end: EndRead::Lost, successor } => successor,
        _ => None,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Serves <==> head is Living,
    out is Free <==> nobody_carries_on(head),
    out is Keep <==> !(head is Living) && !nobody_carries_on(head) && carried_on_by(head) is None,
    out is PassOn <==> carried_on_by(head) is Some,
    out matches NameNext::PassOn(to) ==> carried_on_by(head) == Some(to),
))]
pub fn name_next<S>(head: BoundHead<S>) -> NameNext<S> {
    match head {
        BoundHead::Living => NameNext::Serves,
        BoundHead::Absent => NameNext::Free,
        BoundHead::Ended { end: EndRead::Dropped, .. } => NameNext::Free,
        BoundHead::Ended { end: EndRead::Lost, successor: Some(to) } => NameNext::PassOn(to),
        BoundHead::Ended { .. } => NameNext::Keep,
    }
}

/// Whether the pool still names the database as its own, bound or dropped there. Its cell binding then stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held == (NameHeld::Bound { ours: true }) || held == (NameHeld::Dropped { ours: true })),
))]
pub fn still_names(held: NameHeld) -> bool {
    match held {
        NameHeld::Bound { ours } | NameHeld::Dropped { ours } => ours,
        NameHeld::Unrecorded | NameHeld::Moved | NameHeld::Retiring => false,
    }
}

#[test]
fn only_a_drop_or_a_missing_birth_frees_a_name() {
    let ended = |end, successor| name_next(BoundHead::Ended { end, successor });
    assert_eq!(name_next(BoundHead::<u8>::Absent), NameNext::Free);
    assert_eq!(name_next(BoundHead::<u8>::Living), NameNext::Serves);
    assert_eq!(ended(EndRead::Dropped, None::<u8>), NameNext::Free);
    assert_eq!(ended(EndRead::Lost, Some(7u8)), NameNext::PassOn(7));
    for end in [EndRead::Ended, EndRead::Unexplained, EndRead::Silent, EndRead::Lost] {
        assert_eq!(ended(end, None::<u8>), NameNext::Keep);
    }
}
