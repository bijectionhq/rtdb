//! What a deadline append does after the keepers or the head answered it.
//!
//! `verification/verus/deadline_append` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterFailure {
    /// The pipeline had no room, so nothing was sent: the reservation is cancelled and the group reserves again.
    Again,
    /// No keeper holds the group: the reservation is cancelled and the writes are reported as not applied.
    NotApplied,
    /// A keeper may hold the group, so the reservation stands until the log settles it.
    Unknown,
}

/// The answer to one try to replace the row deadlines of the head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Compared {
    Settled,
    /// Another call moved the head first.
    Moved,
    /// The database ended, and its deadlines with it.
    Ended,
    Failed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterCompare {
    Done,
    Again,
    Fail,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn failed(sent: bool, busy: bool, definite: bool) -> AfterFailure {
    if !definite {
        AfterFailure::Unknown
    } else if busy && !sent {
        AfterFailure::Again
    } else {
        AfterFailure::NotApplied
    }
}

pub(super) open spec fn compared(answer: Compared, end_settles: bool) -> AfterCompare {
    match answer {
        Compared::Settled => AfterCompare::Done,
        Compared::Moved => AfterCompare::Again,
        Compared::Ended => if end_settles { AfterCompare::Done } else { AfterCompare::Fail },
        Compared::Failed => AfterCompare::Fail,
    }
}

} // verus!

/// `sent` says that the group left for the keepers, `busy` that the refusal is `Busy`, and `definite` that no keeper holds
/// the group. Before a send `Busy` means a full pipeline, which empties. After one it means that every keeper refused, and
/// the writer has to roll before it appends again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == failed(sent, busy, definite)))]
pub(super) fn after_failure(sent: bool, busy: bool, definite: bool) -> AfterFailure {
    if !definite { return AfterFailure::Unknown; }
    if busy && !sent { AfterFailure::Again } else { AfterFailure::NotApplied }
}

/// Whether the reservation is cancelled, after which another record may take its position. The deadline roots of a cut are
/// read in the log at `rtdb_log` `roots_at_durable_point`, which takes a reserved position that is durable for the reserved
/// group. So a reservation goes before its position is used again, and only where no keeper holds the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(step is Unknown)))]
pub(super) fn frees_position(step: AfterFailure) -> bool {
    match step {
        AfterFailure::Again | AfterFailure::NotApplied => true,
        AfterFailure::Unknown => false,
    }
}

/// `end_settles` says that the end of the database leaves the caller nothing to do. It never stands for the settlement of an
/// append that the keepers acknowledged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == compared(answer, end_settles)))]
pub(super) fn after_compare(answer: Compared, end_settles: bool) -> AfterCompare {
    match answer {
        Compared::Settled => AfterCompare::Done,
        Compared::Moved => AfterCompare::Again,
        Compared::Ended => if end_settles { AfterCompare::Done } else { AfterCompare::Fail },
        Compared::Failed => AfterCompare::Fail,
    }
}

/// A failed group after any landed prefix leaves the whole batch unresolved.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GroupFailure<E> {
    First(E),
    Partial(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        empty ==> out == GroupFailure::First(error),
        !empty ==> out == GroupFailure::Partial(error),
))]
pub(super) fn group_failure<E>(empty: bool, error: E) -> GroupFailure<E> {
    if empty { GroupFailure::First(error) } else { GroupFailure::Partial(error) }
}
