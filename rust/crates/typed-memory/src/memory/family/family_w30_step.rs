//! What the family directory reads off an origin, a preparation and a stored roster.
//!
//! `verification/verus/w30_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Position zero alone is the cut before any commit, and it alone has no time.
pub(super) open spec fn whole(position: u64, timed: bool) -> bool {
    position > 0 <==> timed
}

pub(super) open spec fn bears(own_parent: bool, same_root: bool) -> bool {
    &&& !own_parent
    &&& same_root
}

pub(super) open spec fn known(live: bool, same_root: bool) -> bool {
    live || same_root
}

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

/// Whether a copy of a family took every member of its roster. A family without a roster has none to copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> roster == Some(copied)))]
pub(super) fn copies_roster(copied: usize, roster: Option<usize>) -> bool {
    match roster {
        Some(members) => members == copied,
        None => false,
    }
}

/// Whether a retired birth can stand under its parent. A reservation forks nothing, and a closed one never did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bears(own_parent, same_root)))]
pub(super) fn bore(own_parent: bool, same_root: bool) -> bool {
    !own_parent && same_root
}

/// Whether the directory can account for an ancestor: a live member, or one of the family that retired after it was attached.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known(live, same_root)))]
pub(super) fn known_ancestor(live: bool, same_root: bool) -> bool {
    live || same_root
}
