//! The ranges of ids and of keys that a feed reads: what two ranges share, one range for two that meet, and what lies in one.
//!
//! A row that falls between two ranges is a change that no reader of the feed hears of.

#![allow(unexpected_cfgs)]

#[path = "spans_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spans_step;
use spans_step as step;

use std::cmp::Ordering;

use rtdb_format::key_bound::is_point;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::index_key::{ends_above, words_split}, rtdb_scalar::lex};
use rtdb_storage_encoding::{algebra::cut, id::Iid, index_key::KeySpan};
use rtdb_value::{big_endian, lex_native};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `id` lies in the inclusive `span`.
pub(in crate::persisted::read_set) open spec fn within(span: (Iid, Iid), id: Seq<u8>) -> bool {
    !lex::before(id, span.0.0@) && !lex::before(span.1.0@, id)
}

/// `key` lies in `[lo, hi)`. An empty `hi` is no end.
pub(super) open spec fn has(lo: Seq<u8>, hi: Seq<u8>, key: Seq<u8>) -> bool { !lex::before(key, lo) && ends_above(hi, key) }

/// Ranges that hold their starts, in ascending order, with a gap between two of them.
pub(super) open spec fn separated(spans: Seq<(&[u8], &[u8])>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> ends_above((#[trigger] spans[i]).1@, spans[i].0@)
    &&& forall|i: int, j: int| 0 <= i < j < spans.len()
        ==> (#[trigger] spans[i]).1@.len() > 0 && lex::before(spans[i].1@, (#[trigger] spans[j]).0@)
}

pub(super) open spec fn ascending<T>(rows: Seq<(Vec<u8>, T)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==> lex::before((#[trigger] rows[i]).0@, (#[trigger] rows[j]).0@)
}

/// One of `spans` passes `test`.
pub(super) open spec fn covered<T>(spans: Seq<T>, test: spec_fn(T) -> bool) -> bool {
    exists|i: int| 0 <= i < spans.len() && test(#[trigger] spans[i])
}

pub(super) closed spec fn holds_id(id: Seq<u8>) -> spec_fn((Iid, Iid)) -> bool { |span: (Iid, Iid)| within(span, id) }

pub(super) open spec fn holds_key<'a, 'b>(key: Seq<u8>) -> spec_fn((&'a [u8], &'b [u8])) -> bool {
    |span: (&'a [u8], &'b [u8])| has(span.0@, span.1@, key)
}

proof fn one_more<T>(spans: Seq<T>, next: T, test: spec_fn(T) -> bool)
    ensures covered(spans.push(next), test) == (covered(spans, test) || test(next)),
{
    let all = spans.push(next);
    if covered(all, test) {
        let i = choose|i: int| 0 <= i < all.len() && test(#[trigger] all[i]);
        if i < spans.len() { assert(spans[i] == all[i]); }
    }
    if covered(spans, test) {
        let i = choose|i: int| 0 <= i < spans.len() && test(#[trigger] spans[i]);
        assert(all[i] == spans[i]);
    }
    assert(all[spans.len() as int] == next);
}

/// Ranges in the order of their starts, each with a key in it.
pub(super) closed spec fn by_start(spans: Seq<(&[u8], &[u8])>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> ends_above((#[trigger] spans[i]).1@, spans[i].0@)
    &&& forall|i: int, j: int| 0 <= i < j < spans.len() ==> !lex::before((#[trigger] spans[j]).0@, (#[trigger] spans[i]).0@)
}

/// The order of two keys around a third one between them.
proof fn around(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    ensures
        !lex::before(b, a) && !lex::before(c, b) ==> !lex::before(c, a),
        lex::before(a, b) && !lex::before(c, b) ==> lex::before(a, c),
        !lex::before(b, a) && lex::before(b, c) ==> lex::before(a, c),
{
    if !lex::before(b, a) && !lex::before(c, b) { lex::chained(a, b, c); }
    if lex::before(a, b) && !lex::before(c, b) { lex::leads(a, b, c); }
    if !lex::before(b, a) && lex::before(b, c) { lex::trails(a, b, c); }
}

/// `head`, filled up to the length of an id.
spec fn filled(head: Seq<u8>, fill: u8) -> Seq<u8> { head + Seq::new((16 - head.len()) as nat, |i: int| fill) }

proof fn first_apart(h: Seq<u8>, t: Seq<u8>, g: Seq<u8>, s: Seq<u8>)
    requires h.len() == g.len(), lex::before(h, g),
    ensures lex::before(h + t, g + s),
{
    let (x, y) = (h + t, g + s);
    let i = choose|i: int| #[trigger] lex::shared(h, g, i) && lex::smaller(h, g, i);
    assert forall|j: int| 0 <= j < i implies x[j] == y[j] by { assert(h[j] == g[j]); }
    assert(x[i] == h[i] && y[i] == g[i]);
    assert(lex::shared(x, y, i));
    assert(lex::smaller(x, y, i));
}

/// Ids against the first and the last one with the head `head`: the head alone decides.
proof fn headed(id: Seq<u8>, head: Seq<u8>)
    requires id.len() == 16, head.len() <= 16,
    ensures
        lex::before(id, filled(head, 0)) == lex::before(id.take(head.len() as int), head),
        lex::before(filled(head, 255), id) == lex::before(head, id.take(head.len() as int)),
{
    let n = head.len() as int;
    let (h, t) = (id.take(n), id.skip(n));
    let low = Seq::new((16 - head.len()) as nat, |i: int| 0u8);
    let high = Seq::new((16 - head.len()) as nat, |i: int| 255u8);
    assert(id =~= h + t);
    assert(filled(head, 0) =~= head + low);
    assert(filled(head, 255) =~= head + high);
    lex::order(h, head);
    if h == head {
        lex::shifted(head, t, low);
        lex::shifted(head, high, t);
        if lex::before(t, low) {
            let i = choose|i: int| #[trigger] lex::shared(t, low, i) && lex::smaller(t, low, i);
            assert(low[i] == 0);
        }
        if lex::before(high, t) {
            let i = choose|i: int| #[trigger] lex::shared(high, t, i) && lex::smaller(high, t, i);
            assert(high[i] == 255);
        }
    } else {
        lex::order(id, head + low);
        lex::order(head + high, id);
        if lex::before(h, head) {
            first_apart(h, t, head, low);
            first_apart(h, t, head, high);
        } else {
            first_apart(head, low, h, t);
            first_apart(head, high, h, t);
        }
    }
}

/// The first eight bytes of an id order as the number of its cell.
proof fn cell_order(id: Seq<u8>, cell: u64)
    requires id.len() == 16,
    ensures
        lex::before(id.take(8), big_endian::bytes(cell)) == (big_endian::value(id) < cell),
        lex::before(big_endian::bytes(cell), id.take(8)) == (cell < big_endian::value(id)),
{
    let own = big_endian::value(id);
    let (a, b) = (big_endian::bytes(own), big_endian::bytes(cell));
    big_endian::bytes_value(id);
    lex::order(a, b);
    if own != cell {
        let i = words_split(own, cell);
        lex::first_difference(a, b, i);
        assert(a[i] != b[i]);
    }
}

/// Only `lo` lies between `lo` and the next key.
proof fn alone(lo: Seq<u8>, key: Seq<u8>)
    requires !lex::before(key, lo), lex::before(key, lo.push(0u8)),
    ensures key == lo,
{
    let next = lo.push(0u8);
    let n = lo.len() as int;
    let i = choose|i: int| #[trigger] lex::shared(key, next, i) && lex::smaller(key, next, i);
    assert forall|j: int| 0 <= j < i && j < n implies key[j] == lo[j] by { assert(key[j] == next[j] && next[j] == lo[j]); }
    if i < n {
        assert(next[i] == lo[i]);
        assert(lex::shared(key, lo, i));
        assert(lex::smaller(key, lo, i));
    } else {
        assert(next[n] == 0);
        assert(key.len() == n);
        assert(key =~= lo);
    }
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn below(left: &[u8], right: &[u8]) -> bool { matches!(lex_native::compare(left, right), Ordering::Less) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == filled(big_endian::bytes(cell), fill)))]
fn corner(cell: u64, fill: u8) -> Iid {
    let head = big_endian::encode(cell);
    let id = [
        head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
        fill, fill, fill, fill, fill, fill, fill, fill,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= filled(big_endian::bytes(cell), fill)); }
    Iid(id)
}

/// The ids of the rows in the cells `[start, end)`, and no other id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < end <= 0x1_0000_0000_0000_0000,
    ensures forall|id: Seq<u8>| id.len() == 16 ==> #[trigger] within(out, id) == (start <= big_endian::value(id) < end),
))]
pub(in crate::persisted::read_set) fn cells(start: u64, end: u128) -> (Iid, Iid) {
    let last = step::last_cell(end);
    let out = (corner(start, 0), corner(last, 255));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|id: Seq<u8>| id.len() == 16 implies
            #[trigger] within(out, id) == (start <= big_endian::value(id) < end) by {
            headed(id, big_endian::bytes(start));
            headed(id, big_endian::bytes(last));
            cell_order(id, start);
            cell_order(id, last);
        }
    }
    out
}

/// The ids that start with the four bytes of a place, and no other id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|id: Seq<u8>| id.len() == 16 ==> #[trigger] within(out, id) == (id.take(4) == prefix@),
))]
pub(super) fn place(prefix: [u8; 4]) -> (Iid, Iid) {
    let place = prefix;
    let first = Iid::placed(place, &Iid(step::place_extreme(0)));
    let last = Iid::placed(place, &Iid(step::place_extreme(255)));
    let out = (first, last);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out.0.0@ =~= filled(place@, 0));
        assert(out.1.0@ =~= filled(place@, 255));
        assert forall|id: Seq<u8>| id.len() == 16 implies #[trigger] within(out, id) == (id.take(4) == place@) by {
            headed(id, place@);
            lex::order(id.take(4), place@);
        }
    }
    out
}

/// Whether `[lo, hi)` holds the key `lo` and no other. An empty `hi` is no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> forall|key: Seq<u8>| #[trigger] has(lo@, hi@, key) ==> key == lo@,
    hi@ == lo@.push(0u8) ==> out,
))]
pub(super) fn one_key(lo: &[u8], hi: &[u8]) -> bool {
    let one = is_point(lo, hi);
    #[cfg(verus_keep_ghost)]
    proof! {
        if one {
            assert forall|key: Seq<u8>| #[trigger] has(lo@, hi@, key) implies key == lo@ by { alone(lo@, key); }
        }
    }
    one
}

/// Whether every key below `hi` is below `end`. An empty `hi` and no `end` leave the keys unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> (end matches Some(end) ==> forall|key: Seq<u8>| #[trigger] ends_above(hi@, key) ==> lex::before(key, end@)),
    end is None ==> out,
))]
pub(super) fn ends_within(hi: &[u8], end: Option<&[u8]>) -> bool {
    match end {
        None => true,
        Some(end) => {
            let inside = step::inside_limit(hi.len(), below(end, hi));
            #[cfg(verus_keep_ghost)]
            proof! {
                if inside {
                    assert forall|key: Seq<u8>| #[trigger] ends_above(hi@, key) implies lex::before(key, end@) by {
                        lex::leads(key, hi@, end@);
                    }
                }
            }
            inside
        }
    }
}

/// The ids that lie in both spans.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|id: Seq<u8>| #[trigger] within(left, id) && within(right, id) ==> (out matches Some(both) && within(both, id)),
    out matches Some(both) ==> !lex::before(both.1.0@, both.0.0@)
        && (forall|id: Seq<u8>| #[trigger] within(both, id) ==> within(left, id) && within(right, id)),
))]
pub(super) fn common(left: (Iid, Iid), right: (Iid, Iid)) -> Option<(Iid, Iid)> {
    let lower = step::later(left.0, right.0, below(left.0.0.as_slice(), right.0.0.as_slice()));
    let upper = step::earlier(left.1, right.1, below(right.1.0.as_slice(), left.1.0.as_slice()));
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(left.0.0@, right.0.0@);
        lex::order(left.1.0@, right.1.0@);
        assert forall|id: Seq<u8>| (within(left, id) && within(right, id)) == #[trigger] within((lower, upper), id) by {
            around(left.0.0@, right.0.0@, id);
            around(right.0.0@, left.0.0@, id);
            around(id, right.1.0@, left.1.0@);
            around(id, left.1.0@, right.1.0@);
        }
        assert forall|id: Seq<u8>| within((lower, upper), id) implies !lex::before(upper.0@, lower.0@) by {
            around(lower.0@, id, upper.0@);
        }
        assert forall|id: Seq<u8>| #[trigger] within(left, id) && within(right, id) implies !lex::before(upper.0@, lower.0@) by {
            assert(within((lower, upper), id));
        }
    }
    if below(upper.0.as_slice(), lower.0.as_slice()) { None } else { Some((lower, upper)) }
}

/// One span over `last` and `next`, where they meet. `next` does not start before `last`. Without one, `next` starts after
/// the end of `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !lex::before(next.0.0@, last.0.0@) ==> match out {
        Some(both) => both.0 == last.0
            && (forall|id: Seq<u8>| #[trigger] within(both, id) == (within(last, id) || within(next, id))),
        None => lex::before(last.1.0@, next.0.0@),
    },
))]
pub(super) fn joined(last: (Iid, Iid), next: (Iid, Iid)) -> Option<(Iid, Iid)> {
    if below(last.1.0.as_slice(), next.0.0.as_slice()) { return None; }
    let both = (last.0, step::later(last.1, next.1, below(last.1.0.as_slice(), next.1.0.as_slice())));
    #[cfg(verus_keep_ghost)]
    proof! {
        if !lex::before(next.0.0@, last.0.0@) {
            lex::order(last.1.0@, next.1.0@);
            assert forall|id: Seq<u8>| #[trigger] within(both, id) == (within(last, id) || within(next, id)) by {
                lex::order(next.0.0@, id);
                around(last.0.0@, next.0.0@, id);
                around(next.0.0@, last.1.0@, id);
                around(id, last.1.0@, next.1.0@);
                around(id, next.1.0@, last.1.0@);
            }
        }
    }
    Some(both)
}

/// [`joined`] for ranges `[lo, hi)` of keys. An empty `hi` is no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !lex::before(next.0@, last.0@) ==> match out {
        Some(both) => both.0@ == last.0@ && (forall|key: Seq<u8>|
            #[trigger] has(both.0@, both.1@, key) == (has(last.0@, last.1@, key) || has(next.0@, next.1@, key))),
        None => last.1@.len() > 0 && lex::before(last.1@, next.0@),
    },
))]
pub(super) fn joined_keys<'a, 'b>(last: (&'a [u8], &'b [u8]), next: (&'a [u8], &'b [u8])) -> Option<(&'a [u8], &'b [u8])> {
    if last.1.len() != 0 && below(last.1, next.0) { return None; }
    let stays = step::keep_end(last.1.len(), next.1.len(), below(last.1, next.1));
    let both = (last.0, if stays { last.1 } else { next.1 });
    #[cfg(verus_keep_ghost)]
    proof! {
        if !lex::before(next.0@, last.0@) {
            lex::order(last.1@, next.1@);
            assert forall|key: Seq<u8>| #[trigger] has(both.0@, both.1@, key)
                == (has(last.0@, last.1@, key) || has(next.0@, next.1@, key)) by {
                around(last.0@, next.0@, key);
                around(next.0@, last.1@, key);
                around(key, last.1@, next.1@);
                around(key, next.1@, last.1@);
            }
        }
    }
    Some(both)
}

/// The same ids in as few spans as meet: none is lost where two become one, and none is added. It holds in any order.
/// Ascending spans give the fewest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|id: Seq<u8>| #[trigger] covered(out@, holds_id(id)) == covered(spans@, holds_id(id)),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sum in range and the index in bounds.")]
pub(super) fn merged_ids(spans: &[(Iid, Iid)]) -> Vec<(Iid, Iid)> {
    let mut out: Vec<(Iid, Iid)> = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans@.take(0) =~= out@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= spans@.len(),
            forall|id: Seq<u8>| #[trigger] covered(out@, holds_id(id)) == covered(spans@.take(at as int), holds_id(id)),
        decreases spans@.len() - at,
    ))]
    while at < spans.len() {
        let next = spans[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let both = if out.len() == 0 { None } else {
            let last = out[step::predecessor(out.len())];
            if below(next.0.0.as_slice(), last.0.0.as_slice()) { None } else { joined(last, next) }
        };
        if both.is_some() { let _ = out.pop(); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = out@; }
        let grown = step::coalesced(both, next);
        out.push(grown);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(spans@.take(at + 1) =~= spans@.take(at as int).push(next));
            assert forall|id: Seq<u8>| #[trigger] covered(out@, holds_id(id))
                == covered(spans@.take(at + 1), holds_id(id)) by {
                let test = holds_id(id);
                assert(covered(before, test) == covered(spans@.take(at as int), test));
                one_more(spans@.take(at as int), next, test);
                one_more(rest, grown, test);
                if both is Some {
                    assert(before =~= rest.push(before.last()));
                    one_more(rest, before.last(), test);
                    assert(test(grown) == (test(before.last()) || test(next)));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans@.take(at as int) =~= spans@); }
    out
}

#[cfg(verus_keep_ghost)]
verus! {

/// Separated ranges stay so when the next one by start joins the last of them, or follows it behind a gap.
proof fn apart(spans: Seq<(&[u8], &[u8])>, next: (&[u8], &[u8]), both: Option<(&[u8], &[u8])>, out: Seq<(&[u8], &[u8])>)
    requires
        separated(spans), spans.len() > 0,
        ends_above(next.1@, next.0@), !lex::before(next.0@, spans.last().0@),
        match both {
            Some(both) => {
                &&& both.0@ == spans.last().0@
                &&& forall|key: Seq<u8>| #[trigger] has(both.0@, both.1@, key)
                    == (has(spans.last().0@, spans.last().1@, key) || has(next.0@, next.1@, key))
                &&& out == spans.drop_last().push(both)
            },
            None => spans.last().1@.len() > 0 && lex::before(spans.last().1@, next.0@) && out == spans.push(next),
        },
    ensures separated(out),
{
    let last = spans.len() - 1;
    let end = out.len() - 1;
    let start = spans.last().0@;
    assert(spans[last] == spans.last());
    if let Some(both) = both {
        lex::order(start, start);
        assert(has(start, spans.last().1@, start));
        assert(has(both.0@, both.1@, start));
        assert(out[end] == both);
    } else {
        assert(out[end] == next);
    }
    assert forall|i: int| 0 <= i < out.len() implies ends_above((#[trigger] out[i]).1@, out[i].0@) by {
        if i < end { assert(out[i] == spans[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < out.len()
        implies (#[trigger] out[i]).1@.len() > 0 && lex::before(out[i].1@, (#[trigger] out[j]).0@) by {
        assert(out[i] == spans[i]);
        if j < end {
            assert(out[j] == spans[j]);
        } else if i < last {
            assert(spans[i].1@.len() > 0 && lex::before(spans[i].1@, spans[last].0@));
            if both is None { lex::leads(spans[i].1@, start, next.0@); }
        }
    }
}

}

/// [`merged_ids`] for ranges `[lo, hi)` of keys. An empty `hi` is no end. Ranges by their starts, each with a key in it, come out
/// with a gap between two of them, as [`contains`] needs them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|key: Seq<u8>| #[trigger] covered(out@, holds_key(key)) == covered(spans@, holds_key(key)),
    by_start(spans@) ==> separated(out@),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sum in range and the index in bounds.")]
pub(super) fn merged_keys<'a, 'b>(spans: &[(&'a [u8], &'b [u8])]) -> Vec<(&'a [u8], &'b [u8])> {
    let mut out: Vec<(&'a [u8], &'b [u8])> = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans@.take(0) =~= out@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= spans@.len(),
            forall|key: Seq<u8>| #[trigger] covered(out@, holds_key(key)) == covered(spans@.take(at as int), holds_key(key)),
            by_start(spans@) ==> separated(out@),
            by_start(spans@) && out@.len() > 0
                ==> forall|j: int| at <= j < spans@.len() ==> !lex::before((#[trigger] spans@[j]).0@, out@.last().0@),
        decreases spans@.len() - at,
    ))]
    while at < spans.len() {
        let next = spans[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let both = if out.len() == 0 { None } else {
            let last = out[step::predecessor(out.len())];
            if below(next.0, last.0) { None } else { joined_keys(last, next) }
        };
        if both.is_some() { let _ = out.pop(); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = out@; }
        let grown = step::coalesced(both, next);
        out.push(grown);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(spans@.take(at + 1) =~= spans@.take(at as int).push(next));
            assert forall|key: Seq<u8>| #[trigger] covered(out@, holds_key(key))
                == covered(spans@.take(at + 1), holds_key(key)) by {
                let test = holds_key(key);
                assert(covered(before, test) == covered(spans@.take(at as int), test));
                one_more(spans@.take(at as int), next, test);
                one_more(rest, grown, test);
                if both is Some {
                    assert(before =~= rest.push(before.last()));
                    one_more(rest, before.last(), test);
                    assert(test(grown) == (test(before.last()) || test(next)));
                }
            }
            if by_start(spans@) {
                if before.len() > 0 {
                    if both is Some { assert(rest =~= before.drop_last()); }
                    apart(before, next, both, out@);
                }
                assert forall|j: int| at + 1 <= j < spans@.len() implies !lex::before((#[trigger] spans@[j]).0@, out@.last().0@) by {
                    assert(!lex::before(spans@[j].0@, spans@[at as int].0@));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans@.take(at as int) =~= spans@); }
    out
}

/// Whether one of `spans` holds `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    separated(spans@) ==> out == (exists|i: int| 0 <= i < spans@.len() && has((#[trigger] spans@[i]).0@, spans@[i].1@, key@)),
))]
pub(super) fn contains(spans: &[(&[u8], &[u8])], key: &[u8]) -> bool {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(started => ensures started == !lex::before(key@, span.0@)))]
        |span: &(&[u8], &[u8])| -> bool { step::started(below(key, span.0)) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost starts = |span: (&[u8], &[u8])| !lex::before(key@, span.0@); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(spans@) {
            assert forall|i: int, j: int| 0 <= i < j < spans@.len() && starts(#[trigger] spans@[j]) implies
                starts(#[trigger] spans@[i]) by {
                lex::transitive(spans@[i].0@, spans@[i].1@, spans@[j].0@);
                lex::order(spans@[i].0@, spans@[j].0@);
                around(spans@[i].0@, spans@[j].0@, key@);
            }
            assert(cut::descends(spans@, starts, 0, spans@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(starts) }
    let started = cut::partition_point(spans, test);
    let held = started > 0 && KeySpan::new(spans[started - 1].0, spans[started - 1].1).reaches(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(spans@) {
            if held {
                assert(starts(spans@[started - 1]));
                assert(has(spans@[started - 1].0@, spans@[started - 1].1@, key@));
            }
            if exists|i: int| 0 <= i < spans@.len() && has((#[trigger] spans@[i]).0@, spans@[i].1@, key@) {
                let i = choose|i: int| 0 <= i < spans@.len() && has((#[trigger] spans@[i]).0@, spans@[i].1@, key@);
                assert(starts(spans@[i]));
                if i < started - 1 {
                    assert(starts(spans@[started - 1]));
                    lex::order(key@, spans@[i].1@);
                    around(spans@[i].1@, spans@[started - 1].0@, key@);
                }
            }
        }
    }
    held
}

/// The rows whose keys lie in `[lo, hi)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ascending(rows@) ==> exists|from: int, to: int| {
        &&& 0 <= from <= to <= rows@.len()
        &&& out@ == #[trigger] rows@.subrange(from, to)
        &&& forall|i: int| 0 <= i < rows@.len() ==> (from <= i < to) == has(lo@, hi@, (#[trigger] rows@[i]).0@)
    },
))]
pub(super) fn selected<'a, T>(rows: &'a [(Vec<u8>, T)], lo: &[u8], hi: &[u8]) -> &'a [(Vec<u8>, T)] {
    let early = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(row.0@, lo@)))]
        |row: &(Vec<u8>, T)| -> bool { below(row.0.as_slice(), lo) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ahead = |row: (Vec<u8>, T)| lex::before(row.0@, lo@);
        let ghost under = |row: (Vec<u8>, T)| lex::before(row.0@, hi@);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(rows@) {
            assert forall|i: int, j: int| 0 <= i < j < rows@.len() && ahead(#[trigger] rows@[j]) implies ahead(#[trigger] rows@[i]) by {
                lex::transitive(rows@[i].0@, rows@[j].0@, lo@);
            }
            assert(cut::descends(rows@, ahead, 0, rows@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(ahead) }
    let first = cut::partition_point(rows, early);
    let rest = rows.split_at(first).1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= rows@.subrange(first as int, rows@.len() as int));
        if ascending(rows@) {
            assert forall|i: int| 0 <= i < rows@.len() implies (i < first) == lex::before((#[trigger] rows@[i]).0@, lo@) by {
                assert(ahead(rows@[i]) == (i < first));
            }
            assert forall|i: int, j: int| 0 <= i < j < rest@.len() && under(#[trigger] rest@[j]) implies under(#[trigger] rest@[i]) by {
                assert(rest@[i] == rows@[first + i] && rest@[j] == rows@[first + j]);
                lex::transitive(rest@[i].0@, rest@[j].0@, hi@);
            }
            assert(cut::descends(rest@, under, 0, rest@.len() as int));
        }
    }
    if step::unbounded(hi.len()) { return rest; }
    let inside = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(row.0@, hi@)))]
        |row: &(Vec<u8>, T)| -> bool { below(row.0.as_slice(), hi) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(under) }
    let end = cut::partition_point(rest, inside);
    let out = rest.split_at(end).0;
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(rows@) {
            assert(out@ =~= rows@.subrange(first as int, first + end));
            assert forall|i: int| 0 <= i < rows@.len() implies
                (first <= i < first + end) == has(lo@, hi@, (#[trigger] rows@[i]).0@) by {
                if first <= i {
                    assert(rest@[i - first] == rows@[i]);
                    assert(under(rest@[i - first]) == (i - first < end));
                }
            }
        }
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn id(last: u8) -> Iid {
        let mut id = [0; 16];
        id[15] = last;
        Iid(id)
    }

    #[test]
    fn a_span_for_two_holds_what_both_hold_or_what_either_holds() {
        let spans = (0..5).flat_map(|lo| (lo..5).map(move |hi| (id(lo), id(hi)))).collect::<Vec<_>>();
        let holds = |span: (Iid, Iid), at| span.0 <= id(at) && id(at) <= span.1;
        for &left in &spans {
            for &right in &spans {
                let both = common(left, right);
                let one = (left.0 <= right.0).then(|| joined(left, right));
                for at in 0..6 {
                    assert_eq!(both.is_some_and(|both| holds(both, at)), holds(left, at) && holds(right, at));
                    match one {
                        Some(Some(one)) => assert_eq!(holds(one, at), holds(left, at) || holds(right, at)),
                        Some(None) => assert!(left.1 < right.0),
                        None => {}
                    }
                }
            }
        }
    }

    #[test]
    fn the_ids_of_cells_and_of_a_place_end_with_their_last_one() {
        let id = |head: &[u8], fill: u8| {
            let mut id = [fill; 16];
            id[..head.len()].copy_from_slice(head);
            Iid(id)
        };
        assert_eq!(cells(u64::MAX, 1 << 64), (id(&[0xff; 8], 0), Iid([0xff; 16])));
        assert_eq!(cells(0x0102, 0x0104), (id(&[0, 0, 0, 0, 0, 0, 1, 2], 0), id(&[0, 0, 0, 0, 0, 0, 1, 3], 0xff)));
        assert_eq!(place([1, 2, 3, 0xff]), (id(&[1, 2, 3, 0xff], 0), id(&[1, 2, 3, 0xff], 0xff)));
    }

    #[test]
    fn only_the_next_key_ends_a_range_of_one_and_only_an_end_keeps_a_range_in_its_place() {
        assert!(one_key(b"a", b"a\0") && one_key(b"", b"\0"));
        assert!(!one_key(b"a", b"a\x01") && !one_key(b"a", b"b") && !one_key(b"a", b"") && !one_key(b"a", b"a"));
        assert!(ends_within(b"b", Some(b"b")) && ends_within(b"a", Some(b"b")) && ends_within(b"", None) && ends_within(b"z", None));
        assert!(!ends_within(b"c", Some(b"b")) && !ends_within(b"", Some(b"b")));
    }

    #[test]
    fn a_range_without_an_end_takes_every_later_one() {
        assert_eq!(joined_keys((b"a", b""), (b"c", b"d")), Some((&b"a"[..], &b""[..])));
        assert_eq!(joined_keys((b"a", b"c"), (b"c", b"")), Some((&b"a"[..], &b""[..])));
        assert_eq!(joined_keys((b"a", b"d"), (b"b", b"c")), Some((&b"a"[..], &b"d"[..])));
        assert_eq!(joined_keys((b"a", b"b"), (b"c", b"d")), None);
    }

    #[test]
    fn a_range_of_rows_starts_at_its_first_key_and_ends_before_its_last() {
        let rows = [b"a", b"b", b"c"].map(|key| (key.to_vec(), ()));
        let keys = |lo: &[u8], hi: &[u8]| selected(&rows, lo, hi).iter().map(|row| row.0[0]).collect::<Vec<_>>();
        assert_eq!((keys(b"b", b""), keys(b"a", b"c"), keys(b"", b"")), (b"bc".to_vec(), b"ab".to_vec(), b"abc".to_vec()));
        assert!(keys(b"c", b"a").is_empty() && keys(b"d", b"").is_empty());
        let spans: [(&[u8], &[u8]); 2] = [(b"a", b"b"), (b"c", b"")];
        let open: [(&[u8], &[u8]); 4] = [(b"a", b"b"), (b"b", b"c"), (b"d", b"f"), (b"e", b"")];
        assert_eq!(merged_keys(&open), [(&b"a"[..], &b"c"[..]), (&b"d"[..], &b""[..])]);
        let id = |n: u8| Iid([n; 16]);
        assert_eq!(merged_ids(&[(id(1), id(3)), (id(2), id(2)), (id(5), id(6))]), [(id(1), id(3)), (id(5), id(6))]);
        assert_eq!([&b""[..], b"a", b"b", b"c", b"d"].map(|key| contains(&spans, key)), [false, true, false, true, true]);
    }
}
