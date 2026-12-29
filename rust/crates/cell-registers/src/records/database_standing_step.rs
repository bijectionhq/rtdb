//! Which event the standing of a database takes, and which record may stand or reserve a loss.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a record has to hold beside the end of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndNeeds {
    /// The database lives, or was never born.
    None,
    /// The order of a drop or of a terminal decision.
    Order,
    /// What the log gave for a declared loss.
    Proof,
}

/// Whether a standing takes an event that comes without evidence. A reserved loss admits no other decision, and no event alone
/// ends a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && !ends),
))]
pub(super) fn takes(reserved: bool, ends: bool) -> bool {
    !reserved && !ends
}

/// Whether a proof of `bytes` bytes, whose cursor ends at `through`, is of the loss that was reserved at `reserved`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && through == reserved && of_loss && bytes > 0),
))]
pub(super) fn proves_loss(same_database: bool, through: u64, reserved: u64, of_loss: bool, bytes: usize) -> bool {
    same_database && through == reserved && of_loss && bytes > 0
}

/// Whether a record holds exactly the evidence that its standing `needs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (proven == (needs is Proof) && ordered == (needs is Order)),
))]
pub(super) fn is_evidenced(needs: EndNeeds, proven: bool, ordered: bool) -> bool {
    match needs {
        EndNeeds::None => !proven && !ordered,
        EndNeeds::Order => !proven && ordered,
        EndNeeds::Proof => proven && !ordered,
    }
}

/// The revision after `revision`, `None` where none is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(next) => next == revision + 1, None => revision == u64::MAX },
))]
pub(super) fn next_revision(revision: u64) -> Option<u64> {
    if revision < u64::MAX { Some(revision + 1) } else { None }
}

/// Whether a record read under a database's key is that of the database. The first revision is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && revision > 0),
))]
pub(super) fn is_addressed(same_database: bool, revision: u64) -> bool {
    same_database && revision != 0
}

/// Whether a loss may be reserved: once, with an order of `order` bytes, and for a successor other than the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && order > 0 && !succeeds_itself),
))]
pub(super) fn may_reserve(reserved: bool, order: usize, succeeds_itself: bool) -> bool {
    !reserved && order > 0 && !succeeds_itself
}

/// Whether the writer that opened at `epoch` has the seat. Every opening of a log has an epoch of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seated == Some(epoch)))]
pub(super) fn has_seat(seated: Option<u64>, epoch: u64) -> bool {
    match seated {
        Some(seated) => seated == epoch,
        None => false,
    }
}

/// Whether what a writer recorded at the end `recorded` is of a log that is parked at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recorded == through))]
pub(super) fn is_parked_at(recorded: u64, through: u64) -> bool {
    recorded == through
}

/// Whether the writer at the epoch `next` may be recorded after the last one, at the epoch `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && last <= next),
))]
pub(super) fn may_seat(ended: bool, last: u64, next: u64) -> bool {
    !ended && last <= next
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriterBirth<T> { Fenced, Keep(T), FromOpening }

/// Only an admitted writer whose database has no recorded birth can supply the packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        WriterBirth::Fenced => ended || next < last,
        WriterBirth::Keep(packet) => !ended && last <= next && recorded == Some(packet),
        WriterBirth::FromOpening => !ended && last <= next && recorded is None,
    },
))]
pub(super) fn writer_birth<T>(ended: bool, last: u64, next: u64, recorded: Option<T>) -> WriterBirth<T> {
    if !may_seat(ended, last, next) { return WriterBirth::Fenced; }
    match recorded {
        Some(packet) => WriterBirth::Keep(packet),
        None => WriterBirth::FromOpening,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Replacement<T> { Ended(T), NeedsEvidence, Live }

/// An existing end is final. A new end must go through the order or loss path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Replacement::Ended(end) => current == Some(end),
        Replacement::NeedsEvidence => current is None && ends,
        Replacement::Live => current is None && !ends,
    },
))]
pub(super) fn replace_live<T>(current: Option<T>, ends: bool) -> Replacement<T> {
    match current {
        Some(end) => Replacement::Ended(end),
        None if ends => Replacement::NeedsEvidence,
        None => Replacement::Live,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retention<T> { Stands, Loss, Moving, Write(T) }

/// A no-op needs no revision. For a change the reserved loss has priority over the move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Retention::Stands => next is None,
        Retention::Loss => next is Some && reserved,
        Retention::Moving => next is Some && !reserved && moving,
        Retention::Write(record) => next == Some(record) && !reserved && !moving,
    },
))]
pub(super) fn retention<T>(next: Option<T>, reserved: bool, moving: bool) -> Retention<T> {
    match next {
        None => Retention::Stands,
        Some(_) if reserved => Retention::Loss,
        Some(_) if moving => Retention::Moving,
        Some(record) => Retention::Write(record),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Finish<T> { Other, Adopt(T), Release, Seat(T), Stands }

/// Only adoption of the recorded move can bypass ordinary seating.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Finish::Other => matches_id == Some(false),
        Finish::Adopt(writer) => matches_id == Some(true) && adopted == Some(writer),
        Finish::Release => matches_id == Some(true) && adopted is None,
        Finish::Seat(writer) => matches_id is None && adopted == Some(writer),
        Finish::Stands => matches_id is None && adopted is None,
    },
))]
pub(super) fn finish<T>(matches_id: Option<bool>, adopted: Option<T>) -> Finish<T> {
    match (matches_id, adopted) {
        (Some(false), _) => Finish::Other,
        (Some(true), Some(writer)) => Finish::Adopt(writer),
        (Some(true), None) => Finish::Release,
        (None, Some(writer)) => Finish::Seat(writer),
        (None, None) => Finish::Stands,
    }
}

/// An unrecorded move may be retired, but a recorded move fences every other id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded is None || recorded == Some(refused)),
))]
pub(super) fn may_refuse_move(recorded: Option<u128>, refused: u128) -> bool {
    match recorded {
        None => true,
        Some(id) => id == refused,
    }
}

#[test]
fn an_older_writer_never_replaces_a_newer_one() {
    assert!(may_seat(false, 4, 5) && may_seat(false, 4, 4) && may_seat(false, 0, 1));
    assert!(!may_seat(false, 5, 4) && !may_seat(true, 0, 1));
    assert!(has_seat(Some(4), 4) && !has_seat(Some(4), 5) && !has_seat(None, 0));
}

#[test]
fn only_the_first_admitted_birth_is_recorded() {
    assert_eq!(writer_birth(true, 4, 5, Some(1)), WriterBirth::Fenced);
    assert_eq!(writer_birth(false, 4, 3, Some(1)), WriterBirth::Fenced);
    assert_eq!(writer_birth(false, 4, 4, Some(1)), WriterBirth::Keep(1));
    assert_eq!(writer_birth(false, 4, 5, None::<u8>), WriterBirth::FromOpening);
}

#[test]
fn a_replacement_neither_reopens_nor_ends_a_database() {
    assert_eq!(replace_live(Some(7), false), Replacement::Ended(7));
    assert_eq!(replace_live(Some(7), true), Replacement::Ended(7));
    assert_eq!(replace_live(None::<u8>, true), Replacement::NeedsEvidence);
    assert_eq!(replace_live(None::<u8>, false), Replacement::Live);
}
