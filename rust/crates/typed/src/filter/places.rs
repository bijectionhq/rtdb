//! Which places a selection takes, by the ways in which it names them.
//!
//! A caller who may not read a whole table decides only over places and keys that its request names, so what the request
//! says of the rows that it selects has to be true. The Verus area is `decision_support`.
//!
//! A read plans ranges at the places that it knows. The area `footprint_touch` says that a row at any other place that the
//! selection takes ends the answer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a selection names its places.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Places {
    /// It names none, and takes every place.
    Every,
    /// It lists them all.
    Listed,
    /// It lists some, and takes every member of its families.
    Families,
    /// A registry or a union names them. Its own lists count for nothing.
    Members,
}

/// Where a place stands beside the names of a selection.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Stands {
    pub(crate) listed: bool,
    pub(crate) in_family: bool,
    pub(crate) member: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn named(lists: bool, families: bool, members: bool) -> Places {
    if members { Places::Members } else if families { Places::Families } else if lists { Places::Listed } else { Places::Every }
}

pub(crate) open spec fn taken(by: Places, place: Stands) -> bool {
    match by {
        Places::Every => true,
        Places::Listed => place.listed,
        Places::Families => place.listed || place.in_family,
        Places::Members => place.member,
    }
}

/// Whether a read has a range at the place, where `stood` says that its enumeration found the place.
pub(crate) open spec fn planned(by: Places, place: Stands, stood: bool) -> bool {
    match by {
        Places::Listed => place.listed,
        Places::Families => place.listed || place.in_family && stood,
        Places::Every | Places::Members => taken(by, place) && stood,
    }
}

/// Whether the selection takes some place at which a read that did not find it has no range.
pub(crate) open spec fn joinable(by: Places) -> bool {
    exists|place: Stands| #[trigger] taken(by, place) && !planned(by, place, false)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(lists, families, members)))]
pub(crate) fn naming(lists: bool, families: bool, members: bool) -> Places {
    if members {
        Places::Members
    } else if families {
        Places::Families
    } else if lists {
        Places::Listed
    } else {
        Places::Every
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == taken(by, place)))]
pub(crate) fn takes(by: Places, place: Stands) -> bool {
    match by {
        Places::Every => true,
        Places::Listed => place.listed,
        Places::Families => place.listed || place.in_family,
        Places::Members => place.member,
    }
}

/// Whether a selection takes a place that its names take, where `clear` says that its reader may see it. A selection that
/// names no reader is clear at every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named && clear), !clear ==> !out))]
pub(crate) fn cleared(named: bool, clear: bool) -> bool { named && clear }

/// Whether a read has a range at the place, where `stood` says that its enumeration found the place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == planned(by, place, stood)))]
pub(crate) fn plans(by: Places, place: Stands, stood: bool) -> bool {
    takes(by, place) && (stood || match by {
        Places::Listed | Places::Families => place.listed,
        Places::Every | Places::Members => false,
    })
}

/// Whether a place that no read found can join the selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joinable(by)))]
pub(crate) fn joins(by: Places) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        let found_later = Stands { listed: false, in_family: true, member: true };
        assert(by != Places::Listed ==> taken(by, found_later) && !planned(by, found_later, false));
    }
    match by {
        Places::Every | Places::Families | Places::Members => true,
        Places::Listed => false,
    }
}

/// Whether the list of the selection holds every place that it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (by == Places::Listed)))]
pub(crate) fn is_closed(by: Places) -> bool {
    match by {
        Places::Listed => true,
        Places::Every | Places::Families | Places::Members => false,
    }
}

/// Whether `holds` is true of every id at every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|place: P, id: I| #[trigger] call_requires(holds, (&place, &id)),
    ensures
        out ==> forall|p: int, i: int| 0 <= p < places@.len() && 0 <= i < ids@.len()
            ==> #[trigger] call_ensures(holds, (&places@[p], &ids@[i]), true),
))]
pub(crate) fn each_pair<P, I, Holds: Fn(&P, &I) -> bool>(places: &[P], ids: &[I], holds: Holds) -> bool {
    let mut p: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            p <= places@.len(),
            forall|place: P, id: I| #[trigger] call_requires(holds, (&place, &id)),
            forall|q: int, i: int| 0 <= q < p && 0 <= i < ids@.len()
                ==> #[trigger] call_ensures(holds, (&places@[q], &ids@[i]), true),
        decreases places@.len() - p,
    ))]
    while p < places.len() {
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                p < places@.len(),
                i <= ids@.len(),
                forall|place: P, id: I| #[trigger] call_requires(holds, (&place, &id)),
                forall|j: int| 0 <= j < i ==> #[trigger] call_ensures(holds, (&places@[p as int], &ids@[j]), true),
            decreases ids@.len() - i,
        ))]
        while i < ids.len() {
            if !holds(&places[p], &ids[i]) { return false; }
            i += 1;
        }
        p += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_plain_list_of_places_is_closed() {
        let elsewhere = Stands { listed: false, in_family: true, member: true };
        assert!(takes(naming(false, false, false), Stands { listed: false, in_family: false, member: false }));
        assert!(is_closed(naming(true, false, false)) && !takes(naming(true, false, false), elsewhere));
        for (lists, families, members) in [(false, false, false), (true, true, false), (false, true, false), (true, false, true)] {
            let by = naming(lists, families, members);
            assert!(!is_closed(by) && takes(by, elsewhere));
        }
    }

    #[test]
    fn a_place_without_a_range_can_join_every_selection_but_a_plain_list() {
        let place = Stands { listed: false, in_family: true, member: true };
        for (lists, families, members) in [(false, false, false), (true, true, false), (false, true, false), (false, false, true)] {
            let by = naming(lists, families, members);
            assert!(joins(by) && plans(by, place, true) && !plans(by, place, false));
        }
        let by = naming(true, false, false);
        assert!(!joins(by) && !plans(by, place, true) && plans(by, Stands { listed: true, ..place }, false));
    }

    #[test]
    fn each_pair_asks_every_id_at_every_place() {
        assert!(each_pair(&[1, 2], &[10, 20], |place, id| place + id > 10));
        assert!(!each_pair(&[1, 2], &[10, 20], |place, id| place + id != 22));
        assert!(each_pair(&[1, 2], &[], |_, _: &i32| false));
    }
}
