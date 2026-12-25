//! The key ranges that a page over rows walks: which are left after a cursor, whether a walk may take them one after the
//! other, and which rows of a window are the page's.
//!
//! The Verus area is `walk_ranges`.

#![allow(unexpected_cfgs)]

use crate::key_walk::{after, disjoint, open};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::key_walk::{apart, bytes, holds, leads, owed};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::lex::{self, before};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// One disjoint storage range, in the order in which the source must seek it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone))]
pub struct RowRange {
    pub place: Option<Vec<u8>>,
    pub keys: (Vec<u8>, Vec<u8>),
    pub reverse: bool,
}

/// Which rows of a window the page shows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) struct PageCut {
    /// How many rows of the window are on the page.
    pub(super) shown: usize,
    /// The last one of them.
    pub(super) last: Option<usize>,
    /// The first matching row that the page has no room for.
    pub(super) successor: Option<usize>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn in_range(range: RowRange, key: Seq<u8>) -> bool { holds(bytes(range.keys), key) }

pub open spec fn held(ranges: Seq<RowRange>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && #[trigger] in_range(ranges[i], key)
}

/// The walk still owes the key in this range, after the cursor.
pub open spec fn owed_in(range: RowRange, cursor: Seq<u8>, again: bool, key: Seq<u8>) -> bool {
    in_range(range, key) && owed(range.reverse, cursor, again, key)
}

pub open spec fn still_owed(ranges: Seq<RowRange>, cursor: Seq<u8>, again: bool, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && #[trigger] owed_in(ranges[i], cursor, again, key)
}

/// A walk over the ranges meets each key once, and each in its direction.
pub open spec fn in_order(ranges: Seq<RowRange>) -> bool {
    forall|i: int, j: int, a: Seq<u8>, b: Seq<u8>|
        0 <= i < j < ranges.len() && #[trigger] in_range(ranges[i], a) && #[trigger] in_range(ranges[j], b) ==>
            leads(ranges[i].reverse, a, b)
}

pub open spec fn is_open(range: RowRange) -> bool {
    range.keys.1@.len() == 0 || before(range.keys.0@, range.keys.1@)
}

pub open spec fn follows(first: RowRange, second: RowRange) -> bool {
    first.reverse == second.reverse && apart(first.reverse, bytes(first.keys), bytes(second.keys))
}

/// Each range can hold a key and lies wholly behind the one before it.
pub open spec fn strung(ranges: Seq<RowRange>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> is_open(#[trigger] ranges[i])
    &&& forall|i: int, j: int| 0 <= i && j == i + 1 && j < ranges.len() ==> follows(#[trigger] ranges[i], #[trigger] ranges[j])
}

pub open spec fn named(place: Option<Vec<u8>>) -> Option<Seq<u8>> {
    match place { Some(at) => Some(at@), None => None }
}

/// `out` is what the walk still owes of `range`.
pub open spec fn left_of(range: RowRange, cursor: Seq<u8>, again: bool, out: RowRange) -> bool {
    &&& out.reverse == range.reverse
    &&& named(out.place) == named(range.place)
    &&& is_open(out)
    &&& forall|key: Seq<u8>| #[trigger] in_range(out, key) == owed_in(range, cursor, again, key)
}

pub open spec fn comes_from(ranges: Seq<RowRange>, cursor: Seq<u8>, again: bool, out: RowRange) -> bool {
    exists|i: int| 0 <= i < ranges.len() && left_of(#[trigger] ranges[i], cursor, again, out)
}

/// Two ranges that a third one lies between are apart too.
proof fn a_later_range_follows(first: RowRange, middle: RowRange, last: RowRange)
    requires follows(first, middle), follows(middle, last), is_open(middle),
    ensures follows(first, last),
{
    if first.reverse {
        lex::leads(middle.keys.0@, middle.keys.1@, first.keys.0@);
        lex::order(last.keys.1@, middle.keys.0@);
        lex::order(first.keys.0@, middle.keys.0@);
        lex::chained(last.keys.1@, middle.keys.0@, first.keys.0@);
    } else {
        lex::leads(middle.keys.0@, middle.keys.1@, last.keys.0@);
        lex::order(first.keys.1@, middle.keys.0@);
        lex::order(last.keys.0@, middle.keys.0@);
        lex::chained(first.keys.1@, middle.keys.0@, last.keys.0@);
    }
}

proof fn ranges_that_follow_share_no_key(first: RowRange, second: RowRange, a: Seq<u8>, b: Seq<u8>)
    requires follows(first, second), in_range(first, a), in_range(second, b),
    ensures leads(first.reverse, a, b),
{
    if first.reverse {
        lex::leads(b, second.keys.1@, first.keys.0@);
        lex::leads(b, first.keys.0@, a);
    } else {
        lex::leads(a, first.keys.1@, second.keys.0@);
        lex::leads(a, second.keys.0@, b);
    }
}

proof fn no_key_leads_the_empty_one(key: Seq<u8>)
    ensures !before(key, Seq::<u8>::empty()),
{
}

pub open spec fn count(hits: Option<&[usize]>, rows: usize) -> int {
    match hits { Some(hits) => hits@.len() as int, None => rows as int }
}

/// The row that matches as number `i`.
pub open spec fn hit(hits: Option<&[usize]>, i: int) -> int {
    match hits { Some(hits) => hits@[i] as int, None => i }
}

pub open spec fn ascending(hits: Option<&[usize]>, rows: usize) -> bool {
    &&& forall|i: int| 0 <= i < count(hits, rows) ==> #[trigger] hit(hits, i) < rows
    &&& forall|i: int, j: int| 0 <= i < j < count(hits, rows) ==> #[trigger] hit(hits, i) < #[trigger] hit(hits, j)
}

impl PageCut {
    /// The page shows the matching rows below this one, and those alone.
    pub(super) open spec fn end(self, rows: usize) -> int {
        match self.successor { Some(next) => next as int, None => rows as int }
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// What a walk still owes of `ranges` after the key `cursor`. `again` keeps the cursor's own key, for its later valid slices.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        // No key is lost and none comes again.
        forall|key: Seq<u8>| #[trigger] held(out@, key) == still_owed(ranges@, cursor@, again, key),
        in_order(ranges@) ==> in_order(out@),
        forall|j: int| 0 <= j < out@.len() ==> comes_from(ranges@, cursor@, again, #[trigger] out@[j]),
))]
pub(crate) fn owed_ranges(ranges: &[RowRange], cursor: &[u8], again: bool) -> Vec<RowRange> {
    let mut out: Vec<RowRange> = Vec::new();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        // The range that each kept one is left of.
        let ghost mut from: Seq<int> = Seq::empty();
    }
    let mut next = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            next <= ranges@.len(),
            from.len() == out@.len(),
            forall|j: int| 0 <= j < out@.len() ==> 0 <= #[trigger] from[j] < next
                && left_of(ranges@[from[j]], cursor@, again, out@[j]),
            forall|i: int, j: int| 0 <= i < j < from.len() ==> #[trigger] from[i] < #[trigger] from[j],
            forall|i: int, key: Seq<u8>| 0 <= i < next && #[trigger] owed_in(ranges@[i], cursor@, again, key) ==>
                held(out@, key),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = &ranges[next];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost before_step = out@;
            let ghost mut kept: Option<RowRange> = None;
        }
        // A walk that descends to the empty key has nothing behind it.
        if cursor.len() > 0 || !range.reverse || again {
            let keys = after(range.reverse, (copied(&range.keys.0), copied(&range.keys.1)), cursor, again);
            if open(&keys.0, &keys.1) {
                let place = match &range.place {
                    Some(at) => Some(copied(at)),
                    None => None,
                };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost narrowed = keys; }
                let left = RowRange { place, keys, reverse: range.reverse };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    kept = Some(left);
                    from = from.push(next as int);
                    assert forall|key: Seq<u8>| #[trigger] in_range(left, key) == owed_in(*range, cursor@, again, key) by {
                        assert(bytes(left.keys) == bytes(narrowed));
                    }
                }
                out.push(left);
            } else {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|key: Seq<u8>| !#[trigger] owed_in(*range, cursor@, again, key) by {
                        assert(!holds(bytes(keys), key));
                    }
                }
            }
        } else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(cursor@ =~= Seq::<u8>::empty());
                assert forall|key: Seq<u8>| !#[trigger] owed_in(*range, cursor@, again, key) by {
                    no_key_leads_the_empty_one(key);
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int, key: Seq<u8>| 0 <= i < next + 1 && #[trigger] owed_in(ranges@[i], cursor@, again, key)
                implies held(out@, key) by {
                if i < next {
                    assert(held(before_step, key));
                    let j = choose|j: int| 0 <= j < before_step.len() && #[trigger] in_range(before_step[j], key);
                    assert(out@[j] == before_step[j]);
                    assert(in_range(out@[j], key));
                } else {
                    let last = before_step.len() as int;
                    assert(kept is Some && out@[last] == kept->0);
                    assert(in_range(out@[last], key));
                }
            }
        }
        next += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|key: Seq<u8>| #[trigger] held(out@, key) == still_owed(ranges@, cursor@, again, key) by {
            if held(out@, key) {
                let j = choose|j: int| 0 <= j < out@.len() && #[trigger] in_range(out@[j], key);
                assert(owed_in(ranges@[from[j]], cursor@, again, key));
            }
        }
        if in_order(ranges@) {
            assert forall|i: int, j: int, a: Seq<u8>, b: Seq<u8>|
                0 <= i < j < out@.len() && #[trigger] in_range(out@[i], a) && #[trigger] in_range(out@[j], b) implies
                    leads(out@[i].reverse, a, b) by {
                assert(from[i] < from[j]);
                assert(owed_in(ranges@[from[i]], cursor@, again, a));
                assert(owed_in(ranges@[from[j]], cursor@, again, b));
                assert(in_range(ranges@[from[i]], a) && in_range(ranges@[from[j]], b));
            }
        }
        assert forall|j: int| 0 <= j < out@.len() implies comes_from(ranges@, cursor@, again, #[trigger] out@[j]) by {
            assert(left_of(ranges@[from[j]], cursor@, again, out@[j]));
        }
    }
    out
}

/// Whether a walk may take the ranges one after the other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out == strung(ranges@),
        // It then meets no key twice and none out of its turn.
        out ==> in_order(ranges@),
))]
pub(super) fn walks_in_order(ranges: &[RowRange]) -> bool {
    let mut next = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            next <= ranges@.len(),
            strung(ranges@.take(next as int)),
            forall|i: int, j: int| 0 <= i < j < next ==> follows(#[trigger] ranges@[i], #[trigger] ranges@[j]),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = &ranges[next];
        let fits = if next == 0 {
            true
        } else {
            let earlier = &ranges[next - 1];
            earlier.reverse == range.reverse
                && if range.reverse { disjoint(&range.keys.1, &earlier.keys.0) } else { disjoint(&earlier.keys.1, &range.keys.0) }
        };
        let step = fits && open(&range.keys.0, &range.keys.1);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(is_open(ranges@[next as int]) == (range.keys.1@.len() == 0 || before(range.keys.0@, range.keys.1@)));
            if next > 0 { assert(follows(ranges@[next - 1], ranges@[next as int]) == fits); }
            if step {
                let (old, new) = (ranges@.take(next as int), ranges@.take(next + 1));
                assert forall|i: int| 0 <= i < new.len() implies is_open(#[trigger] new[i]) by {
                    if i < next { assert(new[i] == old[i]); }
                }
                assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < new.len() implies
                    follows(#[trigger] new[i], #[trigger] new[j]) by {
                    if j < next { assert(new[i] == old[i] && new[j] == old[j]); }
                }
                assert forall|i: int, j: int| 0 <= i < j < next + 1 implies
                    follows(#[trigger] ranges@[i], #[trigger] ranges@[j]) by {
                    if j == next && i < next - 1 {
                        assert(is_open(old[next - 1]));
                        a_later_range_follows(ranges@[i], ranges@[next - 1], ranges@[next as int]);
                    }
                }
            }
        }
        if !step { return false; }
        next += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(ranges@.take(next as int) =~= ranges@);
        assert forall|i: int, j: int, a: Seq<u8>, b: Seq<u8>|
            0 <= i < j < ranges@.len() && #[trigger] in_range(ranges@[i], a) && #[trigger] in_range(ranges@[j], b) implies
                leads(ranges@[i].reverse, a, b) by {
            ranges_that_follow_share_no_key(ranges@[i], ranges@[j], a, b);
        }
    }
    true
}

/// The rows of a window that a page with `room` rows left shows. `hits` are the matching rows in their order, or none where all
/// `rows` rows match.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.shown == if count(hits, rows) <= room { count(hits, rows) } else { room as int },
        out.last is None <==> out.shown == 0,
        out.last matches Some(last) ==> last == hit(hits, out.shown - 1),
        out.successor is None <==> count(hits, rows) <= room,
        out.successor matches Some(next) ==> next == hit(hits, room as int),
        // The rows before the end are the page. So none of them is left out, and the next page starts behind them.
        ascending(hits, rows) ==> out.end(rows) <= rows && forall|i: int| 0 <= i < count(hits, rows) ==>
            ((#[trigger] hit(hits, i)) < out.end(rows) <==> i < out.shown),
))]
pub(super) fn page_cut(hits: Option<&[usize]>, rows: usize, room: usize) -> PageCut {
    let matching = match hits {
        Some(hits) => hits.len(),
        None => rows,
    };
    let shown = if matching <= room { matching } else { room };
    let last = if shown == 0 {
        None
    } else {
        match hits {
            Some(hits) => Some(hits[shown - 1]),
            None => Some(shown - 1),
        }
    };
    let successor = if matching <= room {
        None
    } else {
        match hits {
            Some(hits) => Some(hits[room]),
            None => Some(room),
        }
    };
    let out = PageCut { shown, last, successor };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if ascending(hits, rows) {
            if matching > room { assert(hit(hits, room as int) < rows); }
            assert forall|i: int| 0 <= i < count(hits, rows) implies
                ((#[trigger] hit(hits, i)) < out.end(rows) <==> i < out.shown) by {
                if matching > room {
                    if i < room { assert(hit(hits, i) < hit(hits, room as int)); }
                    if room < i { assert(hit(hits, room as int) < hit(hits, i)); }
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(start: &[u8], end: &[u8], reverse: bool) -> RowRange {
        RowRange { place: None, keys: (start.to_vec(), end.to_vec()), reverse }
    }

    #[test]
    fn a_walk_takes_open_ranges_that_follow_each_other() {
        assert!(walks_in_order(&[]));
        assert!(walks_in_order(&[range(b"a", b"b", false), range(b"b", b"", false)]));
        assert!(walks_in_order(&[range(b"b", b"", true), range(b"a", b"b", true)]));
        assert!(!walks_in_order(&[range(b"a", b"c", false), range(b"b", b"d", false)]));
        assert!(!walks_in_order(&[range(b"a", b"b", false), range(b"b", b"c", true)]));
        // A closed range between two others would hide that they overlap.
        assert!(!walks_in_order(&[range(b"a", b"e", false), range(b"e", b"b", false), range(b"c", b"i", false)]));
    }

    #[test]
    fn a_cursor_leaves_the_keys_behind_it() {
        let ranges = [range(b"a", b"c", false), range(b"c", b"", false)];
        let left = |cursor: &[u8], again| owed_ranges(&ranges, cursor, again).into_iter().map(|range| range.keys).collect::<Vec<_>>();
        assert_eq!(left(b"b", true), [(b"b".to_vec(), b"c".to_vec()), (b"c".to_vec(), Vec::new())]);
        assert_eq!(left(b"b", false), [(b"b\0".to_vec(), b"c".to_vec()), (b"c".to_vec(), Vec::new())]);
        assert_eq!(left(b"x", false), [(b"x\0".to_vec(), Vec::new())]);
        assert!(owed_ranges(&[range(b"", b"c", true)], b"", false).is_empty());
    }

    #[test]
    fn a_page_ends_before_the_first_match_that_it_has_no_room_for() {
        let cut = |shown, last, successor| PageCut { shown, last, successor };
        assert_eq!(page_cut(Some(&[1, 4, 6]), 8, 2), cut(2, Some(4), Some(6)));
        assert_eq!(page_cut(Some(&[1, 4]), 8, 2), cut(2, Some(4), None));
        assert_eq!(page_cut(Some(&[3]), 8, 0), cut(0, None, Some(3)));
        assert_eq!(page_cut(None, 3, 2), cut(2, Some(1), Some(2)));
        assert_eq!(page_cut(None, 0, 2), cut(0, None, None));
    }
}
