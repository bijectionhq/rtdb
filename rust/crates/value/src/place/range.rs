//! The range of the storage keys of one place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::key::{is_at, one_row, row_key_spec};
use super::{key::{row_key_into, split_key}, place_step};
use crate::index_key::successor;
#[cfg(verus_keep_ghost)]
use crate::{index_key::{below_successor, extends, extension_is_not_before, successor_spec}, lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
