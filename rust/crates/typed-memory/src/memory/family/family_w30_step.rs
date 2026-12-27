//! What the family directory reads off an origin, a preparation and a stored roster.
//!
//! `verification/verus/w30_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the directory shows a member. A member that no fork ordered has no attachment to wait for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing { Direct, Reserved, Attached }

/// What a stored fork says it copies. A continuation takes every row, so it selects none.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shape { Continue, Whole, Filtered }

#[cfg(verus_keep_ghost)]
verus! {

/// The milliseconds whose microseconds a stamp can state, rounded down at the lower end.
pub(super) open spec fn stampable(millis: int) -> bool {
    -9_223_372_036_854_776 <= millis <= 9_223_372_036_854_775
}

/// Position zero alone is the cut before any commit, and it alone has no time.
pub(super) open spec fn whole(position: u64, timed: bool) -> bool {
    position > 0 <==> timed
}

pub(super) open spec fn standing_of(attachment: Option<bool>) -> Standing {
    match attachment {
        None => Standing::Direct,
        Some(attached) => if attached { Standing::Attached } else { Standing::Reserved },
    }
}

/// A parent bears a retired birth that is not itself, in its own family, once it is attached and unless its fork was closed.
pub(super) open spec fn bears(own_parent: bool, same_root: bool, reserved: bool, closed: bool) -> bool {
    &&& !own_parent
    &&& same_root
    &&& !reserved
    &&& !closed
}

pub(super) open spec fn known(live: bool, same_root: bool, closed: bool) -> bool {
    live || (same_root && !closed)
}

}

/// `attachment` is `None` for a member without a fork order, and says of a fork whether its attach won.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing_of(attachment)))]
pub(super) fn standing(attachment: Option<bool>) -> Standing {
    match attachment {
        None => Standing::Direct,
        Some(true) => Standing::Attached,
        Some(false) => Standing::Reserved,
    }
}

/// Only a reservation is hidden from the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(standing is Reserved)))]
pub(super) fn shown(standing: Standing) -> bool {
    match standing {
        Standing::Direct | Standing::Attached => true,
        Standing::Reserved => false,
    }
}

/// Whether a preparation began at a time that the local clock can state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stampable(began as int)))]
pub(super) fn began_in_range(began: i64) -> bool {
    -9_223_372_036_854_776 <= began && began <= 9_223_372_036_854_775
}

/// Whether a preparation without a retry key still admits its attach at the witnessed time `lower`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (began <= lower && !lapsed)))]
pub(super) fn unkeyed_attach(lower: i64, began: i64, lapsed: bool) -> bool {
    lower >= began && !lapsed
}

/// Whether a stored parent cut has a time exactly where its position needs one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(position, timed)))]
pub(super) fn cut_is_whole(position: u64, timed: bool) -> bool {
    (position == 0) != timed
}

/// Whether a retired birth names a parent that it can have: never itself, and never as the root of its family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!is_root && !own_parent && whole(position, timed)),
))]
pub(super) fn has_parent(is_root: bool, own_parent: bool, position: u64, timed: bool) -> bool {
    !is_root && !own_parent && cut_is_whole(position, timed)
}

/// Whether a restore under the fence of one cut displaced the head at another. An inherited purge can have advanced the head
/// since, in position and in time together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_database && (same_cut || (later_position && later_time))),
))]
pub(super) fn displaces(same_database: bool, same_cut: bool, later_position: bool, later_time: bool) -> bool {
    same_database && (same_cut || (later_position && later_time))
}

/// Whether a walk lists a child under an ancestor: its parent, or any other once the parent has retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (direct || (orphaned && descends))))]
pub(super) fn listed(direct: bool, orphaned: bool, descends: bool) -> bool {
    direct || (orphaned && descends)
}

/// What a stored fork copies, or `None` where it both continues its parent and selects rows of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (continues && selects),
    out matches Some(shape) ==> ((shape is Continue) == continues && (shape is Filtered) == selects),
))]
pub(super) fn shape(continues: bool, selects: bool) -> Option<Shape> {
    match (continues, selects) {
        (true, true) => None,
        (true, false) => Some(Shape::Continue),
        (false, false) => Some(Shape::Whole),
        (false, true) => Some(Shape::Filtered),
    }
}

/// Whether a copy of a family took every member of its roster. A family without a roster has none to copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> roster == Some(copied)))]
pub(super) fn copies_roster(copied: usize, roster: Option<usize>) -> bool {
    match roster {
        Some(members) => members == copied,
        None => false,
    }
}

/// Whether a retired birth can stand under its parent. A reservation forks nothing, and a closed one never did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bears(own_parent, same_root, reserved, closed)))]
pub(super) fn bore(own_parent: bool, same_root: bool, reserved: bool, closed: bool) -> bool {
    !own_parent && same_root && !reserved && !closed
}

/// Whether the directory can account for an ancestor: a live member, or one of the family that retired after it was attached.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known(live, same_root, closed)))]
pub(super) fn known_ancestor(live: bool, same_root: bool, closed: bool) -> bool {
    live || (same_root && !closed)
}
