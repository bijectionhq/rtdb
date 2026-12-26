//! The range of the storage keys of one place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::key::{is_at, one_row, row_key_spec};
use super::{key::{row_key_into, split_key}, place_step};
use crate::index_key::successor;
use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use crate::{byte_order_keys::byte_strings_are_ordered, index_key::{below_successor, extends, extension_is_not_before, successor_spec}, lex};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView};

#[cfg(verus_keep_ghost)]
verus! {
/// A range from its first key to below its end, without an end where it has none.
pub open spec fn holds(range: (Vec<u8>, Option<Vec<u8>>), key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && (range.1 matches Some(end) ==> lex::before(key, end@))
}

/// Both endpoints have a canonical representation, even where no key follows the prefix.
pub open spec fn whole_range(range: (Vec<u8>, Option<Vec<u8>>), place: Seq<u8>) -> bool {
    &&& place.len() <= 65535
    &&& range.0@ == row_key_spec(place, Seq::empty())
    &&& match range.1 {
        Some(end) => end@.len() > 0 && end@ == successor_spec(range.0@),
        None => successor_spec(range.0@).len() == 0,
    }
}

/// The keys that the length and the bytes of a place begin are the keys of its rows.
proof fn begins(key: Seq<u8>, place: Seq<u8>)
    ensures extends(key, row_key_spec(place, Seq::empty())) <==> is_at(key, place),
{
    let head = row_key_spec(place, Seq::empty());
    if extends(key, head) {
        let id = key.skip(head.len() as int);
        assert(key =~= row_key_spec(place, id)) by {
            assert forall|i: int| 0 <= i < key.len() implies key[i] == row_key_spec(place, id)[i] by {
                if i < head.len() { assert(key[i] == head[i]); }
            }
        }
    }
    if is_at(key, place) {
        let id = choose|id: Seq<u8>| key == #[trigger] row_key_spec(place, id);
        assert forall|i: int| 0 <= i < head.len() implies key[i] == head[i] by {}
    }
}
}

/// The storage-key range of every row of `place`, and of no row of another: `[start, end)` with the end the successor of the
/// place's length and bytes, unbounded where these are all `0xff`. `None` where no storage key can hold a place that long.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> place@.len() <= 65535,
        out matches Some(range) ==> whole_range(range, place@),
        out matches Some(range) ==> forall|key: Seq<u8>| #[trigger] holds(range, key) <==> is_at(key, place@),
))]
pub fn place_key_range(place: &[u8]) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    if place.len() > 65535 { return None; }
    let mut start = Vec::new();
    row_key_into(place, &[], &mut start);
    let above = successor(start.as_slice());
    let end = if above.is_empty() { None } else { Some(above) };
    let range = (start, end);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| #[trigger] holds(range, key) <==> is_at(key, place@) by {
            assert(range.0@ =~= row_key_spec(place@, Seq::empty()));
            below_successor(key, range.0@);
            if extends(key, range.0@) { extension_is_not_before(key, range.0@); }
            begins(key, place@);
        }
    }
    Some(range)
}

/// Recover a whole place only from its exact endpoints.
/// Once the id is known to be empty, the supplied start is already the canonical prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(place) ==> whole_range(*range, place@),
        forall|named: Seq<u8>| #[trigger] whole_range(*range, named) ==> (out matches Some(place) && place@ == named),
))]
pub(super) fn place_of_range(range: &(Vec<u8>, Option<Vec<u8>>)) -> Option<&[u8]> {
    let Some((place, id)) = split_key(range.0.as_slice()) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|named: Seq<u8>| !#[trigger] whole_range(*range, named) by {
                if whole_range(*range, named) {
                    assert(range.0@ == row_key_spec(named, Seq::empty()));
                }
            }
        }
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|named: Seq<u8>| #[trigger] whole_range(*range, named)
            implies place@ == named && id@ == Seq::<u8>::empty() by {
            one_row(place@, id@, named, Seq::empty());
        }
    }
    if !place_step::starts_at_place(id.len()) { return None; }
    let above = successor(range.0.as_slice());
    let expected = if above.is_empty() { None } else { Some(above.as_slice()) };
    let given = match &range.1 {
        Some(end) => Some(end.as_slice()),
        None => None,
    };
    let exact = place_step::ends_at_successor(expected, given);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(id@ =~= Seq::<u8>::empty());
        assert(exact == whole_range(*range, place@));
    }
    if exact { Some(place) } else { None }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn complete(range: (Vec<u8>, Option<Vec<u8>>)) -> bool {
    exists|place: Seq<u8>| #[trigger] whole_range(range, place)
}

/// The first `n` ranges include the whole of `place`.
pub open spec fn selected(ranges: Seq<(Vec<u8>, Option<Vec<u8>>)>, n: int, place: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < n && #[trigger] whole_range(ranges[i], place)
}

proof fn one_more_range(ranges: Seq<(Vec<u8>, Option<Vec<u8>>)>, at: int, place: Seq<u8>)
    requires 0 <= at < ranges.len(), whole_range(ranges[at], place),
    ensures forall|name: Seq<u8>| #[trigger] selected(ranges, at + 1, name) == (selected(ranges, at, name) || name == place),
{
    assert forall|name: Seq<u8>| #[trigger] selected(ranges, at + 1, name) == (selected(ranges, at, name) || name == place) by {
        if selected(ranges, at + 1, name) {
            let i = choose|i: int| 0 <= i < at + 1 && #[trigger] whole_range(ranges[i], name);
            if i == at {
                one_row(name, Seq::empty(), place, Seq::empty());
            } else {
                assert(selected(ranges, at, name));
            }
        }
        if selected(ranges, at, name) {
            let i = choose|i: int| 0 <= i < at && #[trigger] whole_range(ranges[i], name);
            assert(0 <= i < at + 1);
            assert(selected(ranges, at + 1, name));
        }
        if name == place { assert(whole_range(ranges[at], name)); }
    }
}

/// Place identity is byte equality, independent of the allocation used for the owned name.
proof fn places_are_ordered()
    ensures obeys_cmp::<Vec<u8>>(), obeys_cmp_deep_eq::<Vec<u8>>(),
{
    byte_strings_are_ordered();
    assert forall|name: Vec<u8>| #[trigger] name.deep_view() == name@ by {
        assert(name.deep_view() =~= name@);
    }
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_deep_eq);
}
}

/// A feed can restrict its owners only for a nonempty collection of whole places (SHARD-v2 R58).
/// Each distinct name appears once, including when its range occurs several times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ranges@.len() > 0 && forall|i: int| 0 <= i < ranges@.len() ==> complete(#[trigger] ranges@[i]),
        out matches Some(places) ==> {
            &&& btree_set_inv(&places)
            &&& forall|name: Seq<u8>| #[trigger] places.deep_view().contains(name) == selected(ranges@, ranges@.len() as int, name)
        },
))]
pub fn places_of_ranges(ranges: &[(Vec<u8>, Option<Vec<u8>>)]) -> Option<BTreeSet<Vec<u8>>> {
    if !place_step::has_ranges(ranges.len()) { return None; }
    let mut places = BTreeSet::<Vec<u8>>::new();
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        places_are_ordered();
        assert(places.deep_view() =~= Set::<Seq<u8>>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < ranges@.len(), at <= ranges@.len(),
            forall|i: int| 0 <= i < at ==> complete(#[trigger] ranges@[i]),
            btree_set_inv(&places), obeys_cmp::<Vec<u8>>(), obeys_cmp_deep_eq::<Vec<u8>>(),
            forall|name: Seq<u8>| #[trigger] places.deep_view().contains(name) == selected(ranges@, at as int, name),
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        let Some(place) = place_of_range(&ranges[at]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!complete(ranges@[at as int])); }
            return None;
        };
        let mut key = Vec::with_capacity(place.len());
        key.extend_from_slice(place);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = places; }
        let _fresh = places.insert(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(key.deep_view() =~= place@);
            lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &places, key, _fresh);
            assert(whole_range(ranges@[at as int], place@));
            assert(complete(ranges@[at as int]));
            one_more_range(ranges@, at as int, place@);
            assert forall|name: Seq<u8>| #[trigger] places.deep_view().contains(name) == selected(ranges@, at + 1, name) by {
                assert(before.deep_view().contains(name) == selected(ranges@, at as int, name));
            }
        }
        at += 1;
    }
    Some(places)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::place::row_key;

    #[test]
    fn only_a_complete_place_accepts_its_successor_and_only_the_last_has_no_end() {
        let last = vec![0xff; 65535];
        let mut range = place_key_range(&last).unwrap();
        assert_eq!(place_of_range(&range), Some(last.as_slice()));
        range.1 = Some(Vec::new());
        assert_eq!(place_of_range(&range), None);
        for place in [&b""[..], b"a", b"a\0\xff"] {
            let mut range = place_key_range(place).unwrap();
            assert_eq!(place_of_range(&range), Some(place));
            range.1 = None;
            assert_eq!(place_of_range(&range), None);
            range.1 = Some(successor(&range.0));
            range.0.push(0xff);
            assert_eq!(successor(&range.0), *range.1.as_ref().unwrap());
            assert_eq!(place_of_range(&range), None);
        }
    }

    #[test]
    fn the_range_of_a_place_ends_where_its_keys_do() {
        let held = |place: &[u8], key: &[u8]| {
            let (start, end) = place_key_range(place).unwrap();
            start.as_slice() <= key && end.is_none_or(|end| key < end.as_slice())
        };
        for place in [&b""[..], b"a", b"a\xff", b"\xff\xff"] {
            for id in [&b""[..], b"\0", b"\xff\xff\xff"] { assert!(held(place, &row_key(place, id)), "{place:?} {id:?}"); }
            for other in [&b"b"[..], b"a\0", b"\xff"] { assert!(!held(place, &row_key(other, b"id")), "{place:?} {other:?}"); }
        }
        assert_eq!(place_key_range(&vec![0xff; 65535]).unwrap().1, None);
        assert!(place_key_range(&vec![0; 65536]).is_none());
    }
}
