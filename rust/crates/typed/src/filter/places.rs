//! Which places a selection takes, by the ways in which it names them.
//!
//! A caller who may not read a whole table decides only over places and keys that its request names, so what the request
//! says of the rows that it selects has to be true. The Verus area is `decision_clearance`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a selection names its places.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
    fn each_pair_asks_every_id_at_every_place() {
        assert!(each_pair(&[1, 2], &[10, 20], |place, id| place + id > 10));
        assert!(!each_pair(&[1, 2], &[10, 20], |place, id| place + id != 22));
        assert!(each_pair(&[1, 2], &[], |_, _: &i32| false));
    }
}
