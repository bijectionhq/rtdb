//! What a head does with the reservation of a deadline append, and which appends can be reserved.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a head answers to a new reservation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reserving {
    /// It holds this one already.
    Holds,
    /// Another one is not settled yet.
    Waits,
    Takes,
}

/// What a head answers to a cancellation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cancelling {
    /// It reserves nothing, so nothing is owed.
    Nothing,
    /// It holds the reservation of another append.
    Other,
    Clears,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Some byte is set.
pub open spec fn some_set(bytes: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
}

}

/// Whether a commitment is more than the empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> some_set(bytes@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn is_stated(bytes: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            return true;
        }
        at += 1;
    }
    false
}

/// Whether an append can be reserved: it has a place in the log, and says what stands there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at > 0 && stated))]
pub(super) fn names_group(at: u64, stated: bool) -> bool {
    at > 0 && stated
}

/// Whether a group of so many records is committed by the commitment of its one record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> records == 1))]
pub(super) fn commits_alone(records: usize) -> bool {
    records == 1
}

/// Whether the hot segment that begins at `base` can hold the position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> base <= at))]
pub(super) fn within_segment(at: u64, base: u64) -> bool {
    base <= at
}

/// `held` is none where the head reserves nothing, and else says whether it is the asked append.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Takes <==> held is None,
        out is Holds <==> held == Some(true),
        out is Waits <==> held == Some(false),
))]
pub(super) fn reserving(held: Option<bool>) -> Reserving {
    match held {
        None => Reserving::Takes,
        Some(true) => Reserving::Holds,
        Some(false) => Reserving::Waits,
    }
}

/// `held` is that of [`reserving`].
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> held is None,
        out is Clears <==> held == Some(true),
        out is Other <==> held == Some(false),
))]
pub(super) fn cancelling(held: Option<bool>) -> Cancelling {
    match held {
        None => Cancelling::Nothing,
        Some(true) => Cancelling::Clears,
        Some(false) => Cancelling::Other,
    }
}

/// Whether a settlement asks again. Only the writer's own acknowledged append is committed for certain, so only its commit
/// can still be on the way where the log shows none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> uncommitted && acknowledged))]
pub(super) fn awaits_commit(uncommitted: bool, acknowledged: bool) -> bool {
    uncommitted && acknowledged
}
