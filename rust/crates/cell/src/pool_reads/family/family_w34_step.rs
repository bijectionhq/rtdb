//! How far the walk over a family may go, and whether a request names the root that it is routed to.
//!
//! `verification/verus/w34_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a routed request says of its root.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Asked {
    /// Nothing, so any root stands.
    Unnamed,
    /// The id of a database.
    Id(u128),
    /// A name. It says whether the root was born under it.
    Name(bool),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn names_root(asked: Asked, root: u128) -> bool {
    match asked {
        Asked::Unnamed => true,
        Asked::Id(id) => id == root,
        Asked::Name(own) => own,
    }
}

pub(crate) open spec fn past(pending: usize, members: usize, most: usize) -> bool {
    pending + members > most
}

pub(crate) open spec fn breaks(new: bool, seen: usize, most: usize) -> bool {
    !new || seen > most
}

}

/// Whether the climb over the ancestors ends without a root: it was at this one before, or `seen` are too many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == breaks(new, seen, most)))]
pub(crate) fn climb_breaks(new: bool, seen: usize, most: usize) -> bool {
    !new || seen > most
}

/// Whether a roster holds more databases than a scan may read, those that wait to be looked at included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == past(pending, members, most)))]
pub(crate) fn is_overfull(pending: usize, members: usize, most: usize) -> bool {
    if members > most {
        true
    } else {
        pending > most - members
    }
}

/// Whether the request means the root that it is routed to. An id is never taken for a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names_root(asked, root)))]
pub(crate) fn asks_for(asked: Asked, root: u128) -> bool {
    match asked {
        Asked::Unnamed => true,
        Asked::Id(id) => id == root,
        Asked::Name(own) => own,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_roster_is_full_at_its_last_place_and_no_sum_wraps() {
        assert!(!is_overfull(2, 3, 5));
        assert!(is_overfull(3, 3, 5));
        assert!(is_overfull(0, 6, 5));
        assert!(is_overfull(usize::MAX, 1, usize::MAX));
    }

    #[test]
    fn a_climb_breaks_at_an_ancestor_seen_before_or_past_the_most() {
        assert!(!climb_breaks(true, 5, 5));
        assert!(climb_breaks(true, 6, 5));
        assert!(climb_breaks(false, 1, 5));
    }

    #[test]
    fn a_request_names_its_root_by_id_or_by_name() {
        assert!(asks_for(Asked::Unnamed, 7));
        assert!(asks_for(Asked::Id(7), 7));
        assert!(!asks_for(Asked::Id(8), 7));
        assert!(!asks_for(Asked::Name(false), 7));
    }
}
