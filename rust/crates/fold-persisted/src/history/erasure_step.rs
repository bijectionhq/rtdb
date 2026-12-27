//! How a head counts, keeps and compacts what its erases left.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The count that is kept. A place without one kept nothing.
pub open spec fn kept(held: Option<u64>) -> u64 {
    match held { Some(rows) => rows, None => 0 }
}

/// The log coordinate `at` is not after `through`: the time decides, then the version.
pub open spec fn through_coordinate(at: (i64, u64), through: (i64, u64)) -> bool {
    at.0 < through.0 || (at.0 == through.0 && at.1 <= through.1)
}

/// `position` lies in the prefix whose erases are closed.
pub open spec fn is_closed(closed: Option<u64>, position: u64) -> bool {
    closed is Some && position <= closed->Some_0
}
}

/// What a head tells of the legal deadline of an erase.
#[derive(Clone, Copy)]
pub(super) enum Standing {
    Passed,
    Due(i64),
    Unknown,
}

/// Whether a history floor retires anything. The least time is no floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (floor == i64::MIN),
))]
pub(super) fn retires(floor: i64) -> bool {
    floor > i64::MIN
}

/// Whether what settled at `time` can never be presented again. What settled at the floor can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (time < floor),
))]
pub(super) fn settled_below(time: i64, floor: i64) -> bool {
    time < floor
}

/// Whether two identities are one, byte for byte.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ == right@),
))]
pub(super) fn same_identity(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - next,
    ))]
    while next < left.len() {
        if left[next] != right[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a masked row still counts for a group. A group that folds expired rows has counted one of them already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (expiry_folded && !unexpired),
))]
pub(super) fn counts_live(expiry_folded: bool, unexpired: bool) -> bool {
    !expiry_folded || unexpired
}

/// The kept count of a place once `count` more is kept there. `None` where it exceeds the domain of a count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> kept(held) + count <= u64::MAX,
        out is Some ==> out->Some_0 == kept(held) + count,
))]
pub(super) fn add_kept(held: Option<u64>, count: u64) -> Option<u64> {
    match held { Some(rows) => rows.checked_add(count), None => Some(count) }
}

/// The floor of a compaction, which passes no time that the head has not reached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= floor, out <= reached, out == floor || out == reached,
))]
pub(super) fn floor_within(floor: i64, reached: i64) -> i64 {
    if floor <= reached { floor } else { reached }
}

/// Whether a count admitted at `at` is seen by a read through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> through_coordinate(at, through),
))]
pub(super) fn admitted_through(at: (i64, u64), through: (i64, u64)) -> bool {
    if at.0 == through.0 { at.1 <= through.1 } else { at.0 < through.0 }
}

/// A first reflection can start at zero. Replays keep their original receiving version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous is None || previous->0 < through),
))]
pub(super) fn extends_prefix(previous: Option<u64>, through: u64) -> bool {
    match previous {
        None => true,
        Some(prefix) => through > prefix,
    }
}

/// Whether a reflection that this head took at `at` is news to a reader at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (at <= position),
))]
pub(super) fn reflected_after(at: u64, position: u64) -> bool {
    at > position
}

/// Whether `position` is in the prefix whose erases the head has closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_closed(closed, position),
))]
pub(super) fn closed_through(closed: Option<u64>, position: u64) -> bool {
    match closed { Some(closed) => position <= closed, None => false }
}

/// The deadline of the erase at `position`: passed once the head closed it, else the one that the head holds for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Passed <==> is_closed(closed, position),
        !is_closed(closed, position) && deadline is Some ==> out == Standing::Due(deadline->Some_0),
        !is_closed(closed, position) && deadline is None ==> out is Unknown,
))]
pub(super) fn standing(closed: Option<u64>, position: u64, deadline: Option<i64>) -> Standing {
    if closed_through(closed, position) {
        return Standing::Passed;
    }
    match deadline { Some(deadline) => Standing::Due(deadline), None => Standing::Unknown }
}
