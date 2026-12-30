//! The key ranges a predicate's reads seek hold every key they are sought for.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{index_key::{KeyRange, ordered_component, successor}, row_key::row_key_into};

use super::posting::changes_key;
use super::row_postings::expires_key;
use rtdb_storage_encoding::key_span::{disjoint, unit_entry};

#[cfg(all(verus_keep_ghost, typed_area))]
use super::posting::{changes_key_spec, position_spec};
#[cfg(all(verus_keep_ghost, typed_area))]
use super::row_postings::{expires_spec, units_spec};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::key_span::{apart, bytes};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_value::big_endian;
#[cfg(all(verus_keep_ghost, typed_area))]
use {rtdb_storage_encoding::index_key::{below_successor, extends, extension_is_not_before, ordered_spec, split_extends, words_split}, rtdb_storage_encoding::signed_word::{signed_spec, signed_words}};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_scalar::lex;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::row_key::row_key_spec;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// A seek of the range returns the key. An empty end is unbounded.
pub open spec fn reaches(range: KeyRange, key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && (range.1@.len() == 0 || lex::before(key, range.1@))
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
/// The first key component ends in a reserved terminator, so a longer name that begins with this one is another place.
proof fn place_begins(digest: Seq<u8>, at: Seq<u8>, place: Seq<u8>, id: Seq<u8>)
    ensures
        extends(units_spec(digest, row_key_spec(place, id)), units_spec(digest, row_key_spec(at, Seq::empty())))
            == (place == at),
{
    let key = units_spec(digest, row_key_spec(place, id));
    let front = units_spec(digest, row_key_spec(at, Seq::empty()));
    if place == at {
        assert forall|i: int| 0 <= i < front.len() implies key[i] == front[i] by {}
    }
    if extends(key, front) {
        let suffix = key.skip(front.len() as int);
        assert(row_key_spec(place, id) =~= row_key_spec(at, suffix)) by {
            assert(row_key_spec(place, id).len() == row_key_spec(at, suffix).len());
            assert forall|j: int| 0 <= j < row_key_spec(place, id).len() implies
                row_key_spec(place, id)[j] == row_key_spec(at, suffix)[j] by {
                if j < ordered_spec(at).len() {
                    assert(key[digest.len() + j] == front[digest.len() + j]);
                }
            }
        };
        rtdb_storage_encoding::row_key::one_row(place, id, at, suffix);
        assert(place =~= at);
    }
}

/// Escaping a zero byte preserves the order and prefix of partition keys.
proof fn prefix_begins(prefix: Seq<u8>, key: Seq<u8>, tail: Seq<u8>)
    requires extends(key, prefix),
    ensures ordered_spec(prefix).len() >= 2,
        extends(ordered_spec(key) + tail, ordered_spec(prefix).take(ordered_spec(prefix).len() as int - 2)),
    decreases prefix.len(),
{
    reveal_with_fuel(ordered_spec, 2);
    if prefix.len() > 0 {
        assert(key[0] == prefix[0]);
        assert(extends(key.drop_first(), prefix.drop_first())) by {
            assert forall|i: int| 0 <= i < prefix.len() - 1 implies key.drop_first()[i] == prefix.drop_first()[i] by {
                assert(key[i+1] == prefix[i+1]);
            }
        }
        prefix_begins(prefix.drop_first(), key.drop_first(), tail);
        let head = if prefix[0] == 0 { seq![0u8, 255u8] } else { seq![prefix[0]] };
        let rest = ordered_spec(prefix.drop_first());
        assert(ordered_spec(prefix).take(ordered_spec(prefix).len() as int - 2) =~= head + rest.take(rest.len() as int - 2));
        assert(ordered_spec(key) + tail =~= head + (ordered_spec(key.drop_first()) + tail));
    }
}
}

/// The keys that `prefix` begins, and no other.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        out.0@ == prefix@,
        forall|key: Seq<u8>| #[trigger] reaches(out, key) == extends(key, prefix@),
))]
pub fn prefixed(prefix: Vec<u8>) -> KeyRange {
    let end = successor(&prefix);
    #[cfg(all(verus_keep_ghost, typed_area))]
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
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        forall|position: u64, id: Seq<u8>| position > since
            ==> #[trigger] reaches(out, changes_key_spec(place@, position, id)),
        since < u64::MAX ==> forall|position: u64, id: Seq<u8>| position <= since
            ==> !#[trigger] reaches(out, changes_key_spec(place@, position, id)),
))]
pub fn changed_after(place: &[u8], since: u64) -> KeyRange {
    let from = since.saturating_add(1);
    let lo = changes_key(place, from, &[]);
    let (_prefix, hi) = prefixed(ordered_component(place));
    #[cfg(all(verus_keep_ghost, typed_area))]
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
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures forall|at: i64, id: Seq<u8>| #[trigger] reaches(out, expires_spec(place@, at, id))
        == ((from matches Some(from) ==> from <= at) && (to matches Some(to) ==> at < to)),
))]
pub fn expiring_at(place: &[u8], from: Option<i64>, to: Option<i64>) -> KeyRange {
    let least = match from { Some(from) => from, None => i64::MIN };
    let lo = expires_key(place, least, &[]);
    let (_prefix, end) = prefixed(ordered_component(place));
    let hi = match to {
        Some(to) => expires_key(place, to, &[]),
        None => end,
    };
    #[cfg(all(verus_keep_ghost, typed_area))]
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

/// Match a binary partition prefix, keeping escaped zeroes and dropping only the field terminator.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        forall|key: Seq<u8>, tail: Seq<u8>| extends(key, prefix@)
            ==> #[trigger] reaches(out, ordered_spec(key) + tail),
))]
pub fn prefix_entries(prefix: &[u8]) -> KeyRange {
    let mut encoded = ordered_component(prefix);
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        prefix_begins(prefix@, prefix@, Seq::empty());
        assert forall|key: Seq<u8>, tail: Seq<u8>| extends(key, prefix@)
            implies #[trigger] extends(ordered_spec(key) + tail, encoded@.take(encoded@.len() as int - 2)) by {
            prefix_begins(prefix@, key, tail);
        }
    }
    encoded.truncate(encoded.len().saturating_sub(2));
    prefixed(encoded)
}

/// The `units` entries of the unit `digest` at `places`: one range for each place, which holds the entry of a row exactly if
/// the row stands there. The ranges follow each other in the order of their keys, so a page can go on after its last key.
/// `None` where the places are not in the order of their row keys, one stands there twice, or no row key holds its name.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        out matches Some(ranges) ==> ranges@.len() == places@.len(),
        out matches Some(ranges) ==> forall|n: int, place: Seq<u8>, id: Seq<u8>|
            0 <= n < places@.len()
                ==> #[trigger] reaches(ranges@[n], units_spec(digest@, row_key_spec(place, id))) == (place == places@[n]@),
        out matches Some(ranges) ==> forall|n: int|
            1 <= n < ranges@.len() ==> apart(false, bytes(ranges@[n - 1]), bytes(#[trigger] ranges@[n])),
))]
pub fn unit_ranges(digest: &[u8], places: &[&[u8]]) -> Option<Vec<KeyRange>> {
    let mut ranges: Vec<KeyRange> = Vec::with_capacity(places.len());
    let mut index: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            index <= places@.len(),
            ranges@.len() == index,
            forall|n: int, place: Seq<u8>, id: Seq<u8>| 0 <= n < index
                ==> #[trigger] reaches(ranges@[n], units_spec(digest@, row_key_spec(place, id))) == (place == places@[n]@),
            forall|n: int| 1 <= n < index ==> apart(false, bytes(ranges@[n - 1]), bytes(#[trigger] ranges@[n])),
        decreases places@.len() - index,
    ))]
    while index < places.len() {
        let at: &[u8] = places[index];
        let mut key = Vec::new();
        row_key_into(at, &[], &mut key);
        let range = prefixed(unit_entry(digest, &key));
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            assert(key@ =~= row_key_spec(at@, Seq::empty()));
            assert forall|place: Seq<u8>, id: Seq<u8>| #[trigger] reaches(range, units_spec(digest@, row_key_spec(place, id))) == (place == at@) by {
                place_begins(digest@, at@, place, id);
            }
        }
        if index > 0 && !disjoint(&ranges[index - 1].1, &range.0) { return None; }
        ranges.push(range);
        index += 1;
    }
    Some(ranges)
}
