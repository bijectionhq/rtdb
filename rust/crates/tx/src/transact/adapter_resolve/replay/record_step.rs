//! What the parts of a recorded decision must say of each other.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a declared placement asks of a record.
pub(super) enum Placing {
    /// The table lies there already.
    Stands,
    /// The next effect places the table.
    Records,
    /// A placed table never moves, and none is placed at Home again.
    Refused,
}

/// Whether the settlement of a stage only gives bytes back, and at no time of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (timed || predecessor <= next),
))]
pub(super) fn gives_back(timed: bool, next: u64, predecessor: u64) -> bool {
    !timed && next < predecessor
}

/// Whether an instant had been reached at `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> time < instant))]
pub(super) fn is_reached(instant: i64, time: i64) -> bool {
    instant <= time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> same,
        out is Records <==> !same && at_home && !to_home,
))]
pub(super) fn placing(same: bool, at_home: bool, to_home: bool) -> Placing {
    if same {
        Placing::Stands
    } else if at_home && !to_home {
        Placing::Records
    } else {
        Placing::Refused
    }
}

/// Whether a refusal says that a bound is full exactly where it has no headroom.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (full <==> headroom == 0)))]
pub(super) fn tells_room(full: bool, headroom: u64) -> bool {
    full == (headroom == 0)
}

/// Whether every ordinal of an ordered set names one of `length` operations. `greatest` is the last of the set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (greatest matches Some(last) ==> last < length),
))]
pub(super) fn ordinals_fit(greatest: Option<u32>, length: usize) -> bool {
    match greatest {
        Some(last) => (last as usize) < length,
        None => true,
    }
}

/// Whether a frame may count an event as expired: its deadline has come, and the frame ends its row or its version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (deadline <= time && (row_ended || version_erased)),
))]
pub(super) fn expiry_explained(deadline: i64, time: i64, row_ended: bool, version_erased: bool) -> bool {
    deadline <= time && (row_ended || version_erased)
}

/// Whether a result belongs to the operation at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordinal as int == at as int))]
pub(super) fn answers_operation(ordinal: u32, at: usize) -> bool {
    ordinal as usize == at
}

/// Whether a stored put has as many cells as its request, once the identity and the basis stand where the request left them out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == cells + (if has_id { 0int } else { 1int }) + (if has_basis { 0int } else { 1int }),
))]
pub(super) fn image_width(stored: usize, cells: usize, has_id: bool, has_basis: bool) -> bool {
    let id: usize = if has_id { 0 } else { 1 };
    let basis: usize = if has_basis { 0 } else { 1 };
    stored >= id + basis && stored - (id + basis) == cells
}

#[cfg(test)]
mod tests {
    use super::image_width;

    #[test]
    fn a_stored_put_adds_only_the_cells_that_its_request_left_out() {
        assert!(image_width(5, 3, false, false));
        assert!(image_width(4, 3, true, false));
        assert!(image_width(4, 3, false, true));
        assert!(image_width(3, 3, true, true));
        assert!(!image_width(4, 3, false, false));
        assert!(!image_width(6, 3, false, false));
        assert!(!image_width(1, 0, false, false));
        assert!(!image_width(1, usize::MAX, false, false));
    }
}
