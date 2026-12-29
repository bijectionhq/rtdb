//! What a probe of the interval index reads and what a touched page asks of the postings. Verus area `interest_reach`.
//!
//! An interest that a page fails to find is a change that its reader never learns of. The index prunes, so each function here
//! says when a part of it may be left out, and the laws say that nothing is lost by it.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the intervals below a node all end before a key. `to_end` compares the key with the furthest end below the node, and
/// is absent if one of them has no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (to_end == Some(Ordering::Greater))))]
pub(super) fn all_end_before(to_end: Option<Ordering>) -> bool {
    matches!(to_end, Some(Ordering::Greater))
}

/// What a probe takes at one node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Reached {
    /// The interval of the node holds the key.
    pub(super) here: bool,
    /// Intervals that start later may hold it.
    pub(super) later: bool,
}

/// `to_start` compares the key with the exclusive start of the node and `to_end` with its inclusive end. Each is absent where
/// the interval is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.later == (to_start is None || to_start == Some(Ordering::Greater)),
    out.here == (out.later && to_end != Some(Ordering::Greater)),
))]
pub(super) fn reached(to_start: Option<Ordering>, to_end: Option<Ordering>) -> Reached {
    let later = match to_start { None | Some(Ordering::Greater) => true, Some(Ordering::Less | Ordering::Equal) => false };
    Reached { here: later && !matches!(to_end, Some(Ordering::Greater)), later }
}

/// The further of two ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Further {
    Held,
    Child,
    /// One of them is open, so both together are.
    Open,
}

/// `ends` compares the held end with the one of a child, and is absent if either is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> ends is None,
    out is Child <==> ends == Some(Ordering::Less),
))]
pub(super) fn further(ends: Option<Ordering>) -> Further {
    match ends {
        None => Further::Open,
        Some(Ordering::Less) => Further::Child,
        Some(Ordering::Equal | Ordering::Greater) => Further::Held,
    }
}

/// What a page touched of a table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Touch {
    Definition,
    /// The router of a place, on which only some witnesses depend.
    Router,
    Place,
}

/// Which postings of the table earlier touches of the page selected.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Told {
    pub(super) all: bool,
    pub(super) whole: bool,
    /// Those of the whole table that depend on a router.
    pub(super) routed: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Told {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.all, !out.whole, !out.routed,))]
    fn default() -> Self { Self { all: false, whole: false, routed: false } }
}

/// Which postings a touch selects.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Selects {
    pub(super) all: bool,
    pub(super) whole: bool,
    pub(super) place: bool,
}

/// The postings of the whole table are left out only if they were selected before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.all == (touch is Definition),
    out.place == !(touch is Definition),
    touch is Place ==> out.whole == (!told.all && !told.whole),
    touch is Router ==> out.whole == (!told.all && !told.whole && !told.routed),
))]
pub(super) fn selects(touch: Touch, told: Told) -> Selects {
    match touch {
        Touch::Definition => Selects { all: true, whole: false, place: false },
        Touch::Router => Selects { all: false, whole: !told.all && !told.whole && !told.routed, place: true },
        Touch::Place => Selects { all: false, whole: !told.all && !told.whole, place: true },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_start_is_exclusive_and_an_end_inclusive() {
        assert_eq!(reached(Some(Ordering::Equal), None), Reached { here: false, later: false });
        assert_eq!(reached(Some(Ordering::Greater), Some(Ordering::Equal)), Reached { here: true, later: true });
        assert_eq!(reached(None, Some(Ordering::Greater)), Reached { here: false, later: true });
        assert!(all_end_before(Some(Ordering::Greater)) && !all_end_before(Some(Ordering::Equal)) && !all_end_before(None));
    }

    #[test]
    fn an_open_end_is_the_furthest() {
        assert_eq!(further(None), Further::Open);
        assert_eq!(further(Some(Ordering::Less)), Further::Child);
        assert_eq!(further(Some(Ordering::Equal)), Further::Held);
    }

    #[test]
    fn the_first_touch_of_a_table_skips_no_postings() {
        let told = Told::default();
        let both = Selects { all: false, whole: true, place: true };
        assert_eq!(selects(Touch::Router, told), both);
        assert_eq!(selects(Touch::Place, told), both);
        assert_eq!(selects(Touch::Definition, told), Selects { all: true, whole: false, place: false });
    }

    #[test]
    fn a_router_touch_does_not_stand_for_a_place_touch() {
        let told = Told { all: false, whole: false, routed: true };
        assert!(selects(Touch::Place, told).whole);
        assert!(!selects(Touch::Router, told).whole);
        assert_eq!(selects(Touch::Place, Told { all: true, ..told }), Selects { all: false, whole: false, place: true });
    }
}
