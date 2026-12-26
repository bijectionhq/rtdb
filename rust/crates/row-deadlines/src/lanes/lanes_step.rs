//! Pure decisions of keyed lanes: where one starts, what it holds, and which wakes are its own.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the progress of a lane comes from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LaneStart<T> {
    Stored(T),
    /// The lane starts with its enrollment.
    Enrollment,
    /// A wake is pending, and nothing says how far its place came.
    Lost,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn lowest(held: Option<u64>, after: u64) -> u64 {
    match held {
        Some(prior) => if prior <= after { prior } else { after },
        None => after,
    }
}

pub(crate) open spec fn above(held: Option<u64>, floor: u64) -> bool {
    held matches Some(at) ==> floor < at
}

} // verus!

/// `admitted` holds none for an enrollment that does not name its members.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && admitted != Some(false) && generation <= at),
))]
pub(crate) fn enrolled(same_table: bool, admitted: Option<bool>, generation: u64, at: u64) -> bool {
    let member = match admitted {
        Some(admitted) => admitted,
        None => true,
    };
    same_table && member && generation <= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match stored {
        Some(progress) => out == LaneStart::Stored(progress),
        None => if pending { out is Lost } else { out is Enrollment },
    },
))]
pub(crate) fn lane_start<T>(stored: Option<T>, pending: bool) -> LaneStart<T> {
    match stored {
        Some(progress) => LaneStart::Stored(progress),
        None => if pending { LaneStart::Lost } else { LaneStart::Enrollment },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guarded == generation,
))]
pub(crate) fn current_layout(guarded: u64, generation: u64) -> bool {
    guarded == generation
}

/// Adds the bytes of its next part to a key.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(key)@.len() == old(key)@.len() + part@.len(),
        forall|j: int| 0 <= j < old(key)@.len() ==> #[trigger] final(key)@[j] == old(key)@[j],
        forall|j: int| old(key)@.len() <= j < final(key)@.len() ==>
            #[trigger] final(key)@[j] == part@[j - old(key)@.len()],
))]
pub(crate) fn extend_key(key: &mut Vec<u8>, part: &[u8]) {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= part@.len(),
            key@.len() == old(key)@.len() + i,
            forall|j: int| 0 <= j < old(key)@.len() ==> #[trigger] key@[j] == old(key)@[j],
            forall|j: int| old(key)@.len() <= j < key@.len() ==> #[trigger] key@[j] == part@[j - old(key)@.len()],
        decreases part@.len() - i,
    ))]
    while i < part.len() {
        key.push(part[i]);
        i += 1;
    }
}

/// Whether a row of the superseded index is a wake of a keyed lane.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reaction && keyed),
))]
pub(crate) fn keyed_wake(reaction: bool, keyed: bool) -> bool {
    reaction && keyed
}

/// Whether the lane was already moved at `at` or later.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at <= revised,
))]
pub(crate) fn moved_by(revised: u64, at: u64) -> bool {
    revised >= at
}

/// The enrollment knew the definition of its own commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= after,
        out >= enrolled,
        out == after || out == enrolled,
))]
pub(crate) fn known_from(after: u64, enrolled: u64) -> u64 {
    if after < enrolled { enrolled } else { after }
}

/// Only an enrollment that was divided again can have a wake of an older layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> generation == enrolled,
))]
pub(crate) fn divided_again(generation: u64, enrolled: u64) -> bool {
    generation != enrolled
}

/// `same_place` holds none for a row that is of no reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending && same_place == Some(true)),
))]
pub(crate) fn waits_here(pending: bool, same_place: Option<bool>) -> bool {
    match same_place {
        Some(same) => pending && same,
        None => false,
    }
}

/// The start of a pending lane, or none for one of an older layout, which has no lane in this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        generation == current ==> out == Some(start),
        generation != current ==> out is None,
))]
pub(crate) fn lane_in_layout(generation: u64, current: u64, start: u32) -> Option<u32> {
    if generation == current { Some(start) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lowest(held, after),
))]
pub(crate) fn lower_hold(held: Option<u64>, after: u64) -> u64 {
    match held {
        Some(prior) => if prior <= after { prior } else { after },
        None => after,
    }
}

/// The search goes on while the hold stands above `floor`, since no lower one can hold more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> above(held, floor),
))]
pub(crate) fn above_floor(held: Option<u64>, floor: u64) -> bool {
    match held {
        Some(held) => held > floor,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> waiting <= alone,
))]
pub(crate) fn reads_alone(waiting: usize, alone: usize) -> bool {
    waiting <= alone
}

/// A search has more to read while its hold stands above the floor and a place still waits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (above && waiting > 0),
))]
pub(crate) fn search_on(above: bool, waiting: usize) -> bool {
    above && waiting > 0
}
