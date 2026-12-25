//! The versions of one row that erases named exactly, among those of every row of a table.
//!
//! The masks hold them in one map, under the row and the place of the version. A question about a row is a question about the part
//! of the map between the lowest and the highest place of that row. [`first_named`] asks it and [`all_named`] lists the part. A
//! version that they passed over would count as never erased.
//!
//! Verus area `named_versions`. That the map is a map is its premise, as [`rtdb_value::keyed`] says.
#![allow(unexpected_cfgs)]

use rtdb_value::{id::Iid, keyed::Ascending, timestamp::Timestamp};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{byte_order_keys::{byte_order, two_byte_strings}, keyed::{Ordered, Shown, between}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::mark_step::EraseMark;

/// A named version: its row and its place.
pub(super) type NamedKey = (Iid, EraseMark);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The first place comes before the second: by time, then by version, then by ordinal.
pub open spec fn precedes(a: EraseMark, b: EraseMark) -> bool {
    a.time.0 < b.time.0 || (a.time.0 == b.time.0 && (a.version < b.version || (a.version == b.version && a.ordinal < b.ordinal)))
}

impl Ordered for NamedKey {
    open spec fn below(&self, other: &Self) -> bool {
        byte_order(self.0.0@, other.0.0@) == Ordering::Less || (self.0 == other.0 && precedes(self.1, other.1))
    }
}

/// The place comes after the one before which everything was seen. Without one, nothing was seen.
pub(super) open spec fn beyond(after: Option<EraseMark>, place: EraseMark) -> bool { after matches Some(after) ==> precedes(after, place) }

pub(super) open spec fn lowest() -> EraseMark { EraseMark { time: Timestamp(i64::MIN), version: 0, ordinal: 0 } }

pub(super) open spec fn highest() -> EraseMark { EraseMark { time: Timestamp(i64::MAX), version: u64::MAX, ordinal: u64::MAX } }

/// The bounds take every place of the row above `from`, and nothing of another row.
proof fn the_bounds_hold_one_row(iid: Iid, from: EraseMark, key: NamedKey)
    ensures between(Some(&(iid, from)), Some(&(iid, highest())), key) <==> key.0 == iid && precedes(from, key.1),
{
    two_byte_strings(iid.0@, iid.0@);
    two_byte_strings(iid.0@, key.0.0@);
    two_byte_strings(key.0.0@, iid.0@);
    if key.0 == iid && !precedes(key.1, highest()) {
        assert(key.1.time.0 == highest().time.0);
        assert(key.1 == highest());
    }
}

/// Every place comes after the lowest, but for the lowest itself.
proof fn nothing_precedes_the_lowest(place: EraseMark)
    ensures place == lowest() || precedes(lowest(), place),
{
    if !precedes(lowest(), place) { assert(place.time.0 == lowest().time.0); }
}

/// Of two versions of one row in the list, the one that comes first has the lower place.
pub(super) open spec fn ascends(list: Seq<(EraseMark, u64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < list.len() ==> precedes((#[trigger] list[i]).0, (#[trigger] list[j]).0)
}

pub(super) open spec fn tells_of(list: Seq<(EraseMark, u64)>, place: EraseMark, admitted: u64) -> bool {
    exists|i: int| 0 <= i < list.len() && #[trigger] list[i] == (place, admitted)
}

}

/// The first named version of `iid` beyond `after` that passes the test, with the version of the erase that named it. `None` only
/// where no named version of the row beyond `after` passes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|place: EraseMark, admitted: u64| #[trigger] call_requires(test, (place, admitted)),
    ensures match out {
        Some((place, admitted)) => {
            &&& versions.held((iid, place)) matches Some(erase) && erase.1 == admitted
            &&& beyond(after, place) && call_ensures(test, (place, admitted), true)
            &&& forall|other: EraseMark| #![trigger versions.held((iid, other))]
                versions.held((iid, other)) is Some && beyond(after, other) && precedes(other, place)
                    ==> call_ensures(test, (other, versions.held((iid, other))->Some_0.1), false)
        },
        None => forall|other: EraseMark| #![trigger versions.held((iid, other))]
            versions.held((iid, other)) is Some && beyond(after, other)
                ==> call_ensures(test, (other, versions.held((iid, other))->Some_0.1), false),
    },
))]
pub(super) fn first_named<M: Ascending<NamedKey, (Timestamp, u64)>, T: Fn(EraseMark, u64) -> bool>(
    versions: &M, iid: Iid, after: Option<EraseMark>, test: T,
) -> Option<(EraseMark, u64)> {
    let from = match after {
        Some(after) => after,
        None => {
            // The bound below leaves its own place out, so the lowest one is asked about by itself.
            let least = EraseMark { time: Timestamp(i64::MIN), version: 0, ordinal: 0 };
            if let Some(erase) = versions.get(&(iid, least)) {
                let admitted = erase.1;
                if test(least, admitted) {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! { assert forall|other: EraseMark| !#[trigger] precedes(other, least) by {} }
                    return Some((least, admitted));
                }
            }
            least
        }
    };
    let last = EraseMark { time: Timestamp(i64::MAX), version: u64::MAX, ordinal: u64::MAX };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let test_g: Ghost<T> = verus_exec_expr! { Ghost(test) };
    let passes = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(said => ensures call_ensures(test_g@, (key.1, erase.1), said)))]
        |key: &NamedKey, erase: &(Timestamp, u64)| -> bool { test(key.1, erase.1) }
    };
    let found = versions.first_where(Some(&(iid, from)), Some(&(iid, last)), passes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|other: EraseMark| #![trigger versions.held((iid, other))]
            versions.held((iid, other)) is Some && beyond(after, other)
                && (found matches Some((key, _)) ==> precedes(other, key.1))
            implies call_ensures(test, (other, versions.held((iid, other))->Some_0.1), false) by {
            nothing_precedes_the_lowest(other);
            if after is Some || other != lowest() {
                let key = (iid, other);
                the_bounds_hold_one_row(iid, from, key);
                if let Some((reached, _)) = found {
                    the_bounds_hold_one_row(iid, from, *reached);
                    assert(key.below(reached));
                }
                assert(call_ensures(passes, (&key, &versions.held(key)->Some_0), false));
            }
        }
    }
    match found {
        Some((key, erase)) => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                the_bounds_hold_one_row(iid, from, *key);
                assert(*key == (iid, key.1));
            }
            Some((key.1, erase.1))
        }
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out))]
pub(super) fn any(_place: EraseMark, _admitted: u64) -> bool { true }

/// The named versions of `iid`, ascending, each with the version of the erase that named it. Every one is listed, and each once.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    forall|place: EraseMark| #![trigger versions.held((iid, place))] versions.held((iid, place)) matches Some(erase)
        ==> tells_of(out@, place, erase.1),
    forall|i: int| 0 <= i < out@.len() ==> (versions.held((iid, (#[trigger] out@[i]).0)) matches Some(erase) && erase.1 == out@[i].1),
    ascends(out@),
))]
pub(super) fn all_named<M: Ascending<NamedKey, (Timestamp, u64)>>(versions: &M, iid: Iid) -> Vec<(EraseMark, u64)> {
    let mut list: Vec<(EraseMark, u64)> = Vec::new();
    let mut after: Option<EraseMark> = None;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall|place: EraseMark| #![trigger versions.held((iid, place))]
                (versions.held((iid, place)) matches Some(erase) ==> (!beyond(after, place) ==> tells_of(list@, place, erase.1))),
            forall|i: int| 0 <= i < list@.len() ==> (versions.held((iid, (#[trigger] list@[i]).0)) matches Some(erase) && erase.1 == list@[i].1),
            forall|i: int| 0 <= i < list@.len() ==> !beyond(after, (#[trigger] list@[i]).0),
            ascends(list@),
        decreases
            (match after { Some(_) => 0int, None => 1 }),
            (match after { Some(after) => i64::MAX - after.time.0, None => 0 }),
            (match after { Some(after) => u64::MAX - after.version, None => 0 }),
            (match after { Some(after) => u64::MAX - after.ordinal, None => 0 }),
    ))]
    loop {
        let (place, admitted) = match first_named(versions, iid, after, any) {
            Some(found) => found,
            None => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|place: EraseMark| #![trigger versions.held((iid, place))] versions.held((iid, place)) is Some
                        implies tells_of(list@, place, versions.held((iid, place))->Some_0.1) by {
                        if beyond(after, place) { assert(call_ensures(any, (place, versions.held((iid, place))->Some_0.1), false)); }
                    }
                }
                return list;
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost was = list@; }
        list.push((place, admitted));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(list@[was.len() as int] == (place, admitted));
            assert forall|other: EraseMark| #![trigger versions.held((iid, other))]
                versions.held((iid, other)) is Some && !beyond(Some(place), other)
                implies tells_of(list@, other, versions.held((iid, other))->Some_0.1) by {
                if !beyond(after, other) {
                    let i = choose|i: int| 0 <= i < was.len() && #[trigger] was[i] == (other, versions.held((iid, other))->Some_0.1);
                    assert(list@[i] == was[i]);
                } else if precedes(other, place) {
                    assert(call_ensures(any, (other, versions.held((iid, other))->Some_0.1), false));
                } else {
                    assert(other.time.0 == place.time.0);
                    assert(other == place);
                }
            }
            assert forall|i: int| 0 <= i < list@.len() implies !beyond(Some(place), (#[trigger] list@[i]).0) by {
                if i < was.len() { assert(list@[i] == was[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < list@.len()
                implies precedes((#[trigger] list@[i]).0, (#[trigger] list@[j]).0) by {
                assert(list@[i] == was[i]);
                if j < was.len() { assert(list@[j] == was[j]); }
            }
        }
        after = Some(place);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn a_row_is_told_all_its_named_versions_and_none_of_another_row() {
        let place = |time, version, ordinal| EraseMark { time: Timestamp(time), version, ordinal };
        let (least, last) = (place(i64::MIN, 0, 0), place(i64::MAX, u64::MAX, u64::MAX));
        let named = [(1, last, 1), (2, least, 2), (2, place(5, 1, 0), 3), (2, place(5, 1, 1), 4), (2, last, 5), (3, least, 6)];
        let versions: BTreeMap<_, _> = named.iter().map(|&(row, at, by)| ((Iid([row; 16]), at), (Timestamp(0), by))).collect();
        let told = |row: u8| all_named(&versions, Iid([row; 16])).iter().map(|(_, by)| *by).collect::<Vec<_>>();
        assert_eq!((told(0), told(1), told(2), told(3), told(4)), (vec![], vec![1], vec![2, 3, 4, 5], vec![6], vec![]));
        let first = |after, above: u64| first_named(&versions, Iid([2; 16]), after, |_, by| by > above).map(|(_, by)| by);
        assert_eq!((first(None, 0), first(Some(least), 0), first(None, 4), first(None, 5), first(Some(last), 0)), (Some(2), Some(3), Some(5), None, None));
    }
}
