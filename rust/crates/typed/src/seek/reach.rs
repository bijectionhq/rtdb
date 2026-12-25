//! The key ranges a predicate's reads seek hold every key they are sought for.

#![allow(unexpected_cfgs)]

use rtdb_value::{index_key::{KeyRange, ordered_place, successor}, place::row_key_into};

use super::posting::changes_key;
use super::row_postings::expires_key;
use crate::key_walk::{disjoint, unit_entry};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::posting::{changes_key_spec, position_spec};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::row_postings::{expires_spec, units_spec};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::key_walk::{apart, bytes};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::big_endian;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::index_key::{below_successor, extends, extension_is_not_before, ordered_spec, signed_spec, signed_words, split_extends, words_split};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::lex;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::place::row_key_spec;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A seek of the range returns the key. An empty end is unbounded.
pub open spec fn reaches(range: KeyRange, key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && (range.1@.len() == 0 || lex::before(key, range.1@))
}

/// The place is the family's own or one of its members. A family's name holds no zero byte.
pub open spec fn member(family: Seq<u8>, place: Seq<u8>) -> bool {
    &&& forall|i: int| 0 <= i < family.len() ==> #[trigger] family[i] != 0
    &&& place == family || extends(place, family.push(0))
}

/// A position's stamp is its big-endian word.
proof fn stamp_is_word(position: u64)
    ensures position_spec(position as nat) == big_endian::bytes(position),
{
    assert((position >> 56) == position / 72057594037927936u64) by(bit_vector);
    assert((position >> 48) == position / 281474976710656u64) by(bit_vector);
    assert((position >> 40) == position / 1099511627776u64) by(bit_vector);
    assert((position >> 32) == position / 4294967296u64) by(bit_vector);
    assert((position >> 24) == position / 16777216u64) by(bit_vector);
    assert((position >> 16) == position / 65536u64) by(bit_vector);
    assert((position >> 8) == position / 256u64) by(bit_vector);
    assert(position_spec(position as nat) =~= big_endian::bytes(position));
}

/// At one place, an entry lies before the least key of batch `from` exactly when its batch does.
proof fn stamps_sort(place: Seq<u8>, position: u64, id: Seq<u8>, from: u64)
    ensures
        lex::before(changes_key_spec(place, position, id), changes_key_spec(place, from, Seq::empty()))
            == (position < from),
{
    let prefix = ordered_spec(place);
    let none = Seq::<u8>::empty();
    let key = changes_key_spec(place, position, id);
    let least = changes_key_spec(place, from, none);
    stamp_is_word(position);
    stamp_is_word(from);
    if position == from {
        assert(least =~= prefix + position_spec(from as nat));
        assert(lex::shared(key, least, least.len() as int));
        extension_is_not_before(key, least);
    } else {
        let i = words_split(position, from);
        split_extends(prefix, big_endian::bytes(position), id, big_endian::bytes(from), none, i, position < from);
    }
}

/// At one place, an entry lies before the least key of the instant `from` exactly when it expires earlier.
proof fn instants_sort(place: Seq<u8>, at: i64, id: Seq<u8>, from: i64)
    ensures lex::before(expires_spec(place, at, id), expires_spec(place, from, Seq::empty())) == (at < from),
{
    let prefix = ordered_spec(place);
    let none = Seq::<u8>::empty();
    let key = expires_spec(place, at, id);
    let least = expires_spec(place, from, none);
    let (word, other) = (signed_spec(at), signed_spec(from));
    signed_words(at, from);
    if at == from {
        assert(least =~= prefix + big_endian::bytes(other));
        assert(lex::shared(key, least, least.len() as int));
        extension_is_not_before(key, least);
    } else {
        let i = words_split(word, other);
        split_extends(prefix, big_endian::bytes(word), id, big_endian::bytes(other), none, i, at < from);
    }
}

/// A unit's entry begins with the unit and the row key of a place without an id exactly if its row stands at that place.
/// The length of the place comes first in the key, so a longer name that begins with this one is another place.
proof fn place_begins(digest: Seq<u8>, at: Seq<u8>, place: Seq<u8>, id: Seq<u8>)
    requires at.len() <= 65535, place.len() <= 65535,
    ensures
        extends(units_spec(digest, row_key_spec(place, id)), units_spec(digest, row_key_spec(at, Seq::empty())))
            == (place == at),
{
    let key = units_spec(digest, row_key_spec(place, id));
    let front = units_spec(digest, row_key_spec(at, Seq::empty()));
    let n = digest.len() as int;
    if place == at {
        assert forall|i: int| 0 <= i < front.len() implies key[i] == front[i] by {}
    }
    if extends(key, front) {
        assert(key[n] == front[n]);
        assert(key[n + 1] == front[n + 1]);
        assert(place.len() == at.len());
        assert forall|i: int| 0 <= i < at.len() implies place[i] == at[i] by {
            assert(key[n + 2 + i] == front[n + 2 + i]);
        }
        assert(place =~= at);
    }
}

/// The ordered form of a member's place, whatever follows it, begins with the family's name and a zero byte.
proof fn member_begins(family: Seq<u8>, place: Seq<u8>, tail: Seq<u8>)
    requires member(family, place),
    ensures extends(ordered_spec(place) + tail, family.push(0)),
    decreases family.len(),
{
    reveal_with_fuel(ordered_spec, 2);
    let lead = family.push(0);
    let key = ordered_spec(place) + tail;
    if family.len() == 0 {
        if place.len() > 0 { assert(place[0] == lead[0]); }
        assert(key[0] == 0);
    } else {
        assert(place[0] == family[0]) by { assert(lead[0] == family[0]); }
        let rest = family.drop_first();
        let inner = place.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] != 0 by { assert(rest[i] == family[i + 1]); }
        if place == family {
            assert(inner =~= rest);
        } else {
            assert forall|i: int| 0 <= i < rest.push(0).len() implies inner[i] == rest.push(0)[i] by {
                assert(inner[i] == place[i + 1]);
                assert(place[i + 1] == lead[i + 1]);
            }
            assert(extends(inner, rest.push(0)));
        }
        member_begins(rest, inner, tail);
        let after = ordered_spec(inner) + tail;
        assert(key =~= seq![place[0]] + after);
        assert forall|i: int| 0 <= i < lead.len() implies key[i] == lead[i] by {
            if i > 0 {
                assert(key[i] == after[i - 1]);
                assert(after[i - 1] == rest.push(0)[i - 1]);
            }
        }
    }
}

}

/// The keys that `prefix` begins, and no other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.0@ == prefix@,
        forall|key: Seq<u8>| #[trigger] reaches(out, key) == extends(key, prefix@),
))]
pub(super) fn prefixed(prefix: Vec<u8>) -> KeyRange {
    let end = successor(&prefix);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|key: Seq<u8>| (#[trigger] lex::before(key, prefix@)
            || !(end@.len() == 0 || lex::before(key, end@))) == !extends(key, prefix@) by {
            below_successor(key, prefix@);
            if extends(key, prefix@) { extension_is_not_before(key, prefix@); }
        }
    }
    (prefix, end)
}

/// The `changes` entries at `place` of the batches after `since`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|position: u64, id: Seq<u8>| position > since
            ==> #[trigger] reaches(out, changes_key_spec(place@, position, id)),
        since < u64::MAX ==> forall|position: u64, id: Seq<u8>| position <= since
            ==> !#[trigger] reaches(out, changes_key_spec(place@, position, id)),
))]
pub fn changed_after(place: &[u8], since: u64) -> KeyRange {
    let from = since.saturating_add(1);
    let lo = changes_key(place, from, &[]);
    let (_prefix, hi) = prefixed(ordered_place(place));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(lo@ =~= changes_key_spec(place@, from, Seq::empty()));
        assert forall|position: u64, id: Seq<u8>| (#[trigger] reaches((lo, hi), changes_key_spec(place@, position, id)))
            == (position >= from) by {
            let key = changes_key_spec(place@, position, id);
            stamps_sort(place@, position, id, from);
            assert(extends(key, _prefix@));
            assert(reaches((_prefix, hi), key));
        }
    }
    (lo, hi)
}

/// The `expires` entries at `place` whose expiry lies in `[from, to)`, either end open where `None`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|at: i64, id: Seq<u8>| #[trigger] reaches(out, expires_spec(place@, at, id))
        == ((from matches Some(from) ==> from <= at) && (to matches Some(to) ==> at < to)),
))]
pub fn expiring_at(place: &[u8], from: Option<i64>, to: Option<i64>) -> KeyRange {
    let least = match from { Some(from) => from, None => i64::MIN };
    let lo = expires_key(place, least, &[]);
    let (_prefix, end) = prefixed(ordered_place(place));
    let hi = match to {
        Some(to) => expires_key(place, to, &[]),
        None => end,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(lo@ =~= expires_spec(place@, least, Seq::empty()));
        if let Some(to) = to { assert(hi@ =~= expires_spec(place@, to, Seq::empty())); }
        assert forall|at: i64, id: Seq<u8>| #[trigger] reaches((lo, hi), expires_spec(place@, at, id))
            == ((from matches Some(from) ==> from <= at) && (to matches Some(to) ==> at < to)) by {
            let key = expires_spec(place@, at, id);
            instants_sort(place@, at, id, least);
            match to {
                Some(to) => { instants_sort(place@, at, id, to); }
                None => {
                    assert(extends(key, _prefix@));
                    assert(reaches((_prefix, hi), key));
                }
            }
        }
    }
    (lo, hi)
}

/// The keys of an index led by the ordered form of any member of `family`, the family's own place included.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|place: Seq<u8>, tail: Seq<u8>| member(family@, place)
            ==> #[trigger] reaches(out, ordered_spec(place) + tail),
))]
pub fn family_entries(family: &[u8]) -> KeyRange {
    let mut lo = Vec::with_capacity(family.len().saturating_add(1));
    lo.extend_from_slice(family);
    lo.push(0);
    let mut hi = Vec::with_capacity(family.len().saturating_add(1));
    hi.extend_from_slice(family);
    hi.push(1);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(lo@ =~= family@.push(0));
        assert(hi@.len() == family@.len() + 1);
        assert forall|place: Seq<u8>, tail: Seq<u8>| member(family@, place)
            implies #[trigger] reaches((lo, hi), ordered_spec(place) + tail) by {
            let key = ordered_spec(place) + tail;
            member_begins(family@, place, tail);
            extension_is_not_before(key, lo@);
            assert(lex::shared(key, hi@, family@.len() as int));
            assert(key[family@.len() as int] == lo@[family@.len() as int]);
        }
    }
    (lo, hi)
}

/// The `units` entries of the unit `digest` at `places`: one range for each place, which holds the entry of a row exactly if
/// the row stands there. The ranges follow each other in the order of their keys, so a page can go on after its last key.
/// `None` where the places are not in the order of their row keys, one stands there twice, or no row key holds its name.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some(ranges) ==> ranges@.len() == places@.len(),
        out matches Some(ranges) ==> forall|n: int, place: Seq<u8>, id: Seq<u8>|
            0 <= n < places@.len() && place.len() <= 65535
                ==> #[trigger] reaches(ranges@[n], units_spec(digest@, row_key_spec(place, id))) == (place == places@[n]@),
        out matches Some(ranges) ==> forall|n: int|
            1 <= n < ranges@.len() ==> apart(false, bytes(ranges@[n - 1]), bytes(#[trigger] ranges@[n])),
))]
pub(super) fn unit_ranges(digest: &[u8], places: &[&[u8]]) -> Option<Vec<KeyRange>> {
    let mut ranges: Vec<KeyRange> = Vec::with_capacity(places.len());
    let mut index: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            index <= places@.len(),
            ranges@.len() == index,
            forall|n: int, place: Seq<u8>, id: Seq<u8>| 0 <= n < index && place.len() <= 65535
                ==> #[trigger] reaches(ranges@[n], units_spec(digest@, row_key_spec(place, id))) == (place == places@[n]@),
            forall|n: int| 1 <= n < index ==> apart(false, bytes(ranges@[n - 1]), bytes(#[trigger] ranges@[n])),
        decreases places@.len() - index,
    ))]
    while index < places.len() {
        let at: &[u8] = places[index];
        if at.len() > 65535 { return None; }
        let mut key = Vec::new();
        row_key_into(at, &[], &mut key);
        let range = prefixed(unit_entry(digest, &key));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(key@ =~= row_key_spec(at@, Seq::empty()));
            assert forall|place: Seq<u8>, id: Seq<u8>| place.len() <= 65535
                implies #[trigger] reaches(range, units_spec(digest@, row_key_spec(place, id))) == (place == at@) by {
                place_begins(digest@, at@, place, id);
            }
        }
        if index > 0 && !disjoint(&ranges[index - 1].1, &range.0) { return None; }
        ranges.push(range);
        index += 1;
    }
    Some(ranges)
}
