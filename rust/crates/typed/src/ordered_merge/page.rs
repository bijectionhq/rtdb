#![allow(unexpected_cfgs)]

//! Where an ordered page stops and what its position keeps of each range.
//!
//! A continuation and a footprint clip the same planned ranges at one position, from its two sides.

use std::cmp::Ordering;

use rtdb_value::{index_key::successor, lex};

#[cfg(verus_keep_ghost)]
use super::selection::position_before;
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::successor_spec;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn within(range: (Vec<u8>, Vec<u8>), key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && lex::before(key, range.1@)
}

pub open spec fn extends(key: Seq<u8>, prefix: Seq<u8>) -> bool { lex::shared(key, prefix, prefix.len() as int) }

/// Neither key begins the other.
pub open spec fn apart(a: Seq<u8>, b: Seq<u8>) -> bool {
    exists|i: int| #[trigger] lex::shared(a, b, i) && i < a.len() && i < b.len() && a[i] != b[i]
}

/// A stored key: its range's fixed prefix, its suffix, then any version and valid slice.
pub open spec fn entry(prefix: Seq<u8>, suffix: Seq<u8>, tail: Seq<u8>) -> Seq<u8> { prefix + suffix + tail }

/// Whether a continuation at `cursor` still admits the entries at `suffix` in the range of `place`.
/// A cursor without a place excludes its whole suffix. `within_row` keeps the cursor's own row for its later slices.
pub open spec fn resumes(
    reverse: bool, cursor: (Seq<u8>, Option<Seq<u8>>), within_row: bool, suffix: Seq<u8>, place: Seq<u8>,
) -> bool {
    match cursor.1 {
        Some(at) => position_before(reverse, (cursor.0, at), (suffix, place)) || (within_row && suffix == cursor.0 && place == at),
        None => if reverse { lex::before(suffix, cursor.0) } else { lex::before(cursor.0, suffix) },
    }
}

pub open spec fn reversed(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// A comparison of position values so far, after the next pair compares as `next`.
pub open spec fn refined(settled: Ordering, next: Ordering, descending: bool) -> Ordering {
    if settled != Ordering::Equal { settled } else if descending { reversed(next) } else { next }
}

proof fn extension_is_not_before(key: Seq<u8>, prefix: Seq<u8>)
    requires extends(key, prefix),
    ensures !lex::before(key, prefix),
{
    assert(lex::shared(prefix, key, prefix.len() as int));
    lex::first_difference(prefix, key, prefix.len() as int);
    lex::order(key, prefix);
    if key.len() == prefix.len() { assert(key =~= prefix); }
}

/// The keys below a prefix's successor are the keys below the prefix and the keys it begins.
pub proof fn below_successor(key: Seq<u8>, prefix: Seq<u8>)
    ensures
        (successor_spec(prefix).len() == 0 || lex::before(key, successor_spec(prefix)))
            == (extends(key, prefix) || lex::before(key, prefix)),
    decreases prefix.len(),
{
    let end = successor_spec(prefix);
    if prefix.len() == 0 {
        assert(extends(key, prefix));
    } else {
        let n = prefix.len() - 1;
        let front = prefix.drop_last();
        if prefix.last() < 255 {
            assert(end == front.push((prefix.last() + 1) as u8));
            if extends(key, prefix) {
                assert(lex::shared(key, end, n));
                assert(lex::smaller(key, end, n));
            }
            if lex::before(key, prefix) {
                let i = choose|i: int| #[trigger] lex::shared(key, prefix, i) && lex::smaller(key, prefix, i);
                assert(lex::shared(key, end, i));
                assert(lex::smaller(key, end, i));
            }
            if lex::before(key, end) {
                let i = choose|i: int| #[trigger] lex::shared(key, end, i) && lex::smaller(key, end, i);
                assert(lex::shared(key, prefix, i));
                if !lex::smaller(key, prefix, i) {
                    assert(i == n && key[n] == prefix[n]);
                    assert(extends(key, prefix));
                }
            }
        } else {
            below_successor(key, front);
            if extends(key, prefix) { assert(extends(key, front)); }
            if lex::before(key, prefix) {
                let i = choose|i: int| #[trigger] lex::shared(key, prefix, i) && lex::smaller(key, prefix, i);
                assert(lex::shared(key, front, i));
                if i < n { assert(lex::smaller(key, front, i)); }
            }
            if extends(key, front) {
                assert(lex::shared(key, prefix, n));
                if !lex::smaller(key, prefix, n) {
                    assert(key[n] == prefix[n]);
                    assert(extends(key, prefix));
                }
            }
            if lex::before(key, front) {
                let i = choose|i: int| #[trigger] lex::shared(key, front, i) && lex::smaller(key, front, i);
                assert(lex::shared(key, prefix, i));
                assert(lex::smaller(key, prefix, i));
            }
        }
    }
}

/// An entry at another suffix lies on the side of the cursor its suffix does, whatever follows either.
proof fn suffix_decides(prefix: Seq<u8>, suffix: Seq<u8>, tail: Seq<u8>, cursor: Seq<u8>)
    requires suffix == cursor || apart(suffix, cursor),
    ensures
        extends(entry(prefix, suffix, tail), prefix + cursor) == (suffix == cursor),
        suffix != cursor ==> lex::before(prefix + cursor, entry(prefix, suffix, tail)) == lex::before(cursor, suffix),
{
    let key = entry(prefix, suffix, tail);
    let bound = prefix + cursor;
    if suffix != cursor {
        let i = choose|i: int| #[trigger] lex::shared(suffix, cursor, i) && i < suffix.len() && i < cursor.len() && suffix[i] != cursor[i];
        let at = prefix.len() + i;
        assert(key[at] == suffix[i] && bound[at] == cursor[i]);
        assert(lex::shared(bound, key, at));
        assert(lex::shared(cursor, suffix, i));
        lex::first_difference(bound, key, at);
        lex::first_difference(cursor, suffix, i);
    } else if apart(suffix, cursor) {
        assert(false);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|key: Seq<u8>| !(#[trigger] lex::before(key, out@)) == (!lex::before(key, a@) && !lex::before(key, b@)),
))]
fn later(a: Vec<u8>, b: Vec<u8>) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(a@, b@);
        assert forall|key: Seq<u8>| lex::before(a@, b@) && #[trigger] lex::before(key, a@) implies lex::before(key, b@) by {
            lex::transitive(key, a@, b@);
        }
        assert forall|key: Seq<u8>| lex::before(b@, a@) && #[trigger] lex::before(key, b@) implies lex::before(key, a@) by {
            lex::transitive(key, b@, a@);
        }
    }
    match lex::compare(&a, &b) {
        Ordering::Less => b,
        _ => a,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|key: Seq<u8>| #[trigger] lex::before(key, out@) == (lex::before(key, a@) && lex::before(key, b@)),
))]
fn earlier(a: Vec<u8>, b: Vec<u8>) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(a@, b@);
        assert forall|key: Seq<u8>| lex::before(a@, b@) && #[trigger] lex::before(key, a@) implies lex::before(key, b@) by {
            lex::transitive(key, a@, b@);
        }
        assert forall|key: Seq<u8>| lex::before(b@, a@) && #[trigger] lex::before(key, b@) implies lex::before(key, a@) by {
            lex::transitive(key, b@, a@);
        }
    }
    match lex::compare(&a, &b) {
        Ordering::Less => a,
        _ => b,
    }
}

/// Keeps the part of `range` above the bound or below it. `ties` keeps every key the bound begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|key: Seq<u8>| #[trigger] within(out, key) == (within(range, key)
            && (if extends(key, bound@) { ties } else { lex::before(bound@, key) == above })),
))]
fn clip(range: (Vec<u8>, Vec<u8>), bound: Vec<u8>, above: bool, ties: bool) -> (Vec<u8>, Vec<u8>) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| #[trigger] within(range, key) implies
            (extends(key, bound@) ==> !lex::before(key, bound@))
            && (!extends(key, bound@) ==> lex::before(bound@, key) == !lex::before(key, bound@))
            && (successor_spec(bound@).len() == 0 || lex::before(key, successor_spec(bound@)))
                == (extends(key, bound@) || lex::before(key, bound@)) by {
            lex::order(key, bound@);
            below_successor(key, bound@);
            if extends(key, bound@) { extension_is_not_before(key, bound@); }
        }
    }
    let (lo, hi) = range;
    if above == ties {
        // Above with its ties, or below without them: the bound itself is the edge.
        if above { (later(lo, bound), hi) } else { (lo, earlier(hi, bound)) }
    } else {
        let end = successor(&bound);
        if end.is_empty() {
            // No key lies above everything the bound begins.
            if above {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|key: Seq<u8>| !lex::before(key, Seq::<u8>::empty()) by {}
                }
                (hi, Vec::new())
            } else {
                (lo, hi)
            }
        } else if above {
            (later(lo, end), hi)
        } else {
            (lo, earlier(hi, end))
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == prefix@ + suffix@,
))]
fn position_key(prefix: &[u8], suffix: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len().saturating_add(suffix.len()));
    key.extend_from_slice(prefix);
    key.extend_from_slice(suffix);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= prefix@ + suffix@); }
    key
}

/// The part of a range the page after `cursor` reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == cursor.0@ || apart(suffix, cursor.0@) ==>
            #[trigger] within(out, entry(prefix@, suffix, tail)) == (within(range, entry(prefix@, suffix, tail))
                && resumes(reverse, (cursor.0@, match cursor.1 { Some(at) => Some(at@), None => None }), within_row, suffix, place@)),
))]
pub(crate) fn after(
    range: (Vec<u8>, Vec<u8>), prefix: &[u8], place: &[u8], reverse: bool, cursor: (&[u8], Option<&[u8]>), within_row: bool,
) -> (Vec<u8>, Vec<u8>) {
    let ties = match cursor.1 {
        Some(at) => match lex::compare(place, at) {
            Ordering::Greater => true,
            Ordering::Equal => within_row,
            Ordering::Less => false,
        },
        None => false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == cursor.0@ || apart(suffix, cursor.0@) implies
            extends(#[trigger] entry(prefix@, suffix, tail), prefix@ + cursor.0@) == (suffix == cursor.0@)
            && (suffix != cursor.0@ ==>
                lex::before(prefix@ + cursor.0@, entry(prefix@, suffix, tail)) == lex::before(cursor.0@, suffix)
                && lex::before(cursor.0@, suffix) == !lex::before(suffix, cursor.0@)) by {
            suffix_decides(prefix@, suffix, tail, cursor.0@);
            lex::order(suffix, cursor.0@);
        }
        lex::order(cursor.0@, cursor.0@);
        if let Some(at) = cursor.1 { lex::order(place@, at@); }
    }
    clip(range, position_key(prefix, cursor.0), !reverse, ties)
}

/// The part of a range at or before `last` in page order: what a page stopping there has observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == last.0@ || apart(suffix, last.0@) ==>
            #[trigger] within(out, entry(prefix@, suffix, tail)) == (within(range, entry(prefix@, suffix, tail))
                && !position_before(reverse, (last.0@, last.1@), (suffix, place@))),
))]
pub(crate) fn through(
    range: (Vec<u8>, Vec<u8>), prefix: &[u8], place: &[u8], reverse: bool, last: (&[u8], &[u8]),
) -> (Vec<u8>, Vec<u8>) {
    let ties = match lex::compare(place, last.1) {
        Ordering::Greater => false,
        _ => true,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == last.0@ || apart(suffix, last.0@) implies
            extends(#[trigger] entry(prefix@, suffix, tail), prefix@ + last.0@) == (suffix == last.0@)
            && (suffix != last.0@ ==>
                lex::before(prefix@ + last.0@, entry(prefix@, suffix, tail)) == lex::before(last.0@, suffix)
                && lex::before(last.0@, suffix) == !lex::before(suffix, last.0@)) by {
            suffix_decides(prefix@, suffix, tail, last.0@);
            lex::order(suffix, last.0@);
        }
        lex::order(last.0@, last.0@);
        lex::order(place@, last.1@);
    }
    clip(range, position_key(prefix, last.0), reverse, ties)
}

/// Extends the comparison of two positions by their next value. The first difference decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refined(settled, next, descending)))]
pub(crate) fn refine(settled: Ordering, next: Ordering, descending: bool) -> Ordering {
    match settled {
        Ordering::Equal => if descending {
            match next {
                Ordering::Less => Ordering::Greater,
                Ordering::Equal => Ordering::Equal,
                Ordering::Greater => Ordering::Less,
            }
        } else {
            next
        },
        decided => decided,
    }
}

/// Whether a row comes after a row cursor, given how its order values and id compare with the cursor's.
/// Tied rows follow by place and then by valid start, ascending in either page direction.
/// A cursor without a place or without a start excludes the whole tie at that point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (values == Ordering::Greater || (values == Ordering::Equal && match place.1 {
        None => false,
        Some(at) => lex::before(at@, place.0@)
            || (place.0@ == at@ && match start.1 { None => false, Some(from) => start.0 > from }),
    })),
))]
pub(crate) fn row_follows(values: Ordering, place: (&[u8], Option<&[u8]>), start: (i64, Option<i64>)) -> bool {
    match values {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => match place.1 {
            None => false,
            Some(at) => match lex::compare(place.0, at) {
                Ordering::Greater => true,
                Ordering::Less => false,
                Ordering::Equal => match start.1 {
                    None => false,
                    Some(from) => start.0 > from,
                },
            },
        },
    }
}

/// Whether a strict read stops: at its allowance of candidates or rows, whether or not candidates remain.
/// It differs from [`stops_short`] because a member exchange funds exactly that allowance, so the read returns its position
/// there and its caller takes an empty next page as the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (examined == work || rows == limit),
))]
pub(crate) fn stops_at_allowance(examined: usize, work: usize, rows: usize, limit: usize) -> bool {
    examined == work || rows == limit
}

/// Whether a page that examined its whole work allowance leaves candidates for a continuation.
/// A drained merge ends the read, even exactly at the allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (examined == work && pending > 0),
))]
pub(crate) fn stops_short(examined: usize, work: usize, pending: usize) -> bool { examined == work && pending > 0 }
