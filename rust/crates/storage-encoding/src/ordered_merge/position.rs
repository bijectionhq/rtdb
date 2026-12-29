//! What a row position carries, and the one order that a sort and a page continuation share.
//!
//! A position holds the values of the order and the id. Rows that tie there differ by place, and rows of one place by
//! valid start, so a position carries as many of the two as its read can meet. Both ascend, whatever the order's direction.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::page::refine;

#[cfg(verus_keep_ghost)]
use super::page::{comes_after, refined, reversed};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a position carries after its values and its id.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ties {
    /// Nothing: the id names one row.
    Row,
    /// The place.
    Place,
    /// The place and the valid start.
    PlaceAndStart,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn width(ties: Ties) -> nat {
    match ties {
        Ties::Row => 0,
        Ties::Place => 1,
        Ties::PlaceAndStart => 2,
    }
}

/// What a read keeps that spans places, or that meets several valid slices of a row.
pub open spec fn kept(places: bool, starts: bool) -> Ties {
    if starts { Ties::PlaceAndStart } else if places { Ties::Place } else { Ties::Row }
}

/// What a position of `len` values holds after its first `values`, where `place` and `start` say what kind the next two
/// have. No other length is a position.
pub open spec fn read_back(len: int, values: int, place: bool, start: bool) -> Option<Ties> {
    if len == values {
        Some(Ties::Row)
    } else if len == values + 1 && place {
        Some(Ties::Place)
    } else if len == values + 2 && place && start {
        Some(Ties::PlaceAndStart)
    } else {
        None
    }
}

/// The comparison of each key and whether that key descends.
pub type Steps = spec_fn(int) -> (Ordering, bool);

/// The first `len` steps settle as their first difference does. A step is a comparison and whether its key descends.
#[verifier::opaque]
pub open spec fn settled(steps: Steps, len: int) -> Ordering
    decreases len,
{
    if len <= 0 { Ordering::Equal } else { refined(settled(steps, len - 1), steps(len - 1).0, steps(len - 1).1) }
}

/// `step` answers each of the first `len` places as `steps` does.
pub open spec fn answers<F: Fn(usize) -> (Ordering, bool)>(step: F, len: int, steps: Steps) -> bool {
    forall|i: usize, said: (Ordering, bool)| i < len && #[trigger] step.ensures((i,), said) ==> said == steps(i as int)
}

pub proof fn a_difference_stays(steps: Steps, at: int, len: int)
    requires 0 <= at <= len, settled(steps, at) != Ordering::Equal,
    ensures settled(steps, len) == settled(steps, at),
    decreases len - at,
{
    reveal(settled);
    if at < len { a_difference_stays(steps, at, len - 1); }
}

/// The order of one value: mirrored, and transitive with its ties.
pub open spec fn lawful<V>(ord: spec_fn(V, V) -> Ordering) -> bool {
    &&& forall|a: V, b: V| #[trigger] ord(a, b) == reversed(ord(b, a))
    &&& forall|a: V, b: V, c: V| #[trigger] ord(a, b) != Ordering::Greater && #[trigger] ord(b, c) != Ordering::Greater ==>
        ord(a, c) != Ordering::Greater
        && (ord(a, c) == Ordering::Equal) == (ord(a, b) == Ordering::Equal && ord(b, c) == Ordering::Equal)
}

/// The order of the keys: how a value compares, and which keys descend.
#[verifier::reject_recursive_types(V)]
pub struct Keys<V> {
    pub ord: spec_fn(V, V) -> Ordering,
    pub down: spec_fn(int) -> bool,
    pub len: int,
}

/// A row: its values with the id, its place and its valid start.
pub struct Point<V> {
    pub values: Seq<V>,
    pub place: Seq<u8>,
    pub start: i64,
}

pub open spec fn beside<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>) -> Steps {
    |i: int| ((keys.ord)(a[i], b[i]), (keys.down)(i))
}

/// Whether `row` comes after the position of `at`, which carries `ties`.
pub open spec fn follows<V>(keys: Keys<V>, ties: Ties, row: Point<V>, at: Point<V>) -> bool {
    comes_after(
        settled(beside(keys, row.values, at.values), keys.len),
        (row.place, if ties is Row { None } else { Some(at.place) }),
        (row.start, if ties is PlaceAndStart { Some(at.start) } else { None }),
    )
}

pub proof fn a_mirrored_comparison<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>, len: int)
    requires lawful(keys.ord),
    ensures settled(beside(keys, a, b), len) == reversed(settled(beside(keys, b, a), len)),
    decreases len,
{
    reveal(settled);
    if len > 0 {
        a_mirrored_comparison(keys, a, b, len - 1);
        assert((keys.ord)(a[len - 1], b[len - 1]) == reversed((keys.ord)(b[len - 1], a[len - 1])));
    }
}

pub proof fn a_chained_comparison<V>(keys: Keys<V>, a: Seq<V>, b: Seq<V>, c: Seq<V>, len: int)
    requires
        lawful(keys.ord),
        settled(beside(keys, a, b), len) != Ordering::Less,
        settled(beside(keys, b, c), len) != Ordering::Less,
    ensures
        settled(beside(keys, a, c), len) != Ordering::Less,
        (settled(beside(keys, a, c), len) == Ordering::Equal)
            == (settled(beside(keys, a, b), len) == Ordering::Equal && settled(beside(keys, b, c), len) == Ordering::Equal),
    decreases len,
{
    reveal(settled);
    if len > 0 {
        a_chained_comparison(keys, a, b, c, len - 1);
        let (x, y, z) = (a[len - 1], b[len - 1], c[len - 1]);
        assert((keys.ord)(x, y) == reversed((keys.ord)(y, x)));
        assert((keys.ord)(y, z) == reversed((keys.ord)(z, y)));
        assert((keys.ord)(x, z) == reversed((keys.ord)(z, x)));
    }
}

proof fn no_two_rows_follow_each_other<V>(keys: Keys<V>, ties: Ties, a: Point<V>, b: Point<V>)
    requires lawful(keys.ord), follows(keys, ties, a, b),
    ensures !follows(keys, ties, b, a),
{
    a_mirrored_comparison(keys, a.values, b.values, keys.len);
    lex::order(a.place, b.place);
}

proof fn a_later_row_follows<V>(keys: Keys<V>, ties: Ties, a: Point<V>, b: Point<V>, c: Point<V>)
    requires lawful(keys.ord), follows(keys, ties, a, b), follows(keys, ties, b, c),
    ensures follows(keys, ties, a, c),
{
    a_chained_comparison(keys, a.values, b.values, c.values, keys.len);
    if lex::before(c.place, b.place) && lex::before(b.place, a.place) { lex::transitive(c.place, b.place, a.place); }
}

proof fn a_row_follows_every_earlier_one<V>(keys: Keys<V>, ties: Ties, rows: Seq<Point<V>>, at: int, later: int)
    requires
        lawful(keys.ord),
        forall|i: int| 0 < i < rows.len() ==> follows(keys, ties, #[trigger] rows[i], rows[i - 1]),
        0 <= at < later < rows.len(),
    ensures follows(keys, ties, rows[later], rows[at]),
    decreases later - at,
{
    assert(follows(keys, ties, rows[later], rows[later - 1]));
    if at < later - 1 {
        a_row_follows_every_earlier_one(keys, ties, rows, at, later - 1);
        a_later_row_follows(keys, ties, rows[later], rows[later - 1], rows[at]);
    }
}

// LAW READ-PAGE-11-KEYSET. In a sorted answer the rows that follow the position of a row are the rows after it. So the page
// that starts there neither skips nor repeats a row, for any directions of the keys.
pub proof fn consecutive_pages_meet<V>(keys: Keys<V>, ties: Ties, rows: Seq<Point<V>>, last: int)
    requires
        lawful(keys.ord),
        forall|i: int| 0 < i < rows.len() ==> follows(keys, ties, #[trigger] rows[i], rows[i - 1]),
        0 <= last < rows.len(),
    ensures forall|i: int| 0 <= i < rows.len() ==> follows(keys, ties, #[trigger] rows[i], rows[last]) == (last < i),
{
    assert forall|i: int| 0 <= i < rows.len() implies follows(keys, ties, #[trigger] rows[i], rows[last]) == (last < i) by {
        if last < i {
            a_row_follows_every_earlier_one(keys, ties, rows, last, i);
        } else if follows(keys, ties, rows[i], rows[last]) {
            if i < last { a_row_follows_every_earlier_one(keys, ties, rows, i, last); }
            no_two_rows_follow_each_other(keys, ties, rows[i], rows[last]);
        }
    }
}

pub open spec fn bytes_order(a: Seq<u8>, b: Seq<u8>) -> Ordering {
    if a == b { Ordering::Equal } else if lex::before(a, b) { Ordering::Less } else { Ordering::Greater }
}

pub open spec fn start_order(a: i64, b: i64) -> Ordering {
    if a == b { Ordering::Equal } else if a < b { Ordering::Less } else { Ordering::Greater }
}

// LAW READ-PAGE-12-ONE-ORDER. A sort compares the place and the start as two more ascending values, and it puts a row after a
// position exactly where the continuation admits the row.
pub proof fn a_sort_and_a_continuation_agree(values: Ordering, place: (Seq<u8>, Seq<u8>), start: (i64, i64))
    ensures ({
        let placed = refined(values, bytes_order(place.0, place.1), false);
        let started = refined(placed, start_order(start.0, start.1), false);
        &&& (values == Ordering::Greater) == comes_after(values, (place.0, None), (start.0, None))
        &&& (placed == Ordering::Greater) == comes_after(values, (place.0, Some(place.1)), (start.0, None))
        &&& (started == Ordering::Greater) == comes_after(values, (place.0, Some(place.1)), (start.0, Some(start.1)))
    }),
{
    lex::order(place.0, place.1);
}

/// A position reads back what its writer kept.
pub proof fn a_written_position_reads_back(values: nat, places: bool, starts: bool)
    ensures ({
        let ties = kept(places, starts);
        read_back((values + width(ties)) as int, values as int, !(ties is Row), ties is PlaceAndStart) == Some(ties)
    }),
{
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ties {
    /// What a position keeps of its row. A valid start never stands without its place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(places, starts)))]
    pub fn kept(places: bool, starts: bool) -> Self {
        if starts {
            Ties::PlaceAndStart
        } else if places {
            Ties::Place
        } else {
            Ties::Row
        }
    }

    /// What a position of `len` values carries after its first `values`. `place` says that a place comes next, and `start`
    /// that a valid start comes after it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_back(len as int, values as int, place, start)))]
    pub fn carried(len: usize, values: usize, place: bool, start: bool) -> Option<Self> {
        if len < values {
            return None;
        }
        match len - values {
            0 => Some(Ties::Row),
            1 => if place { Some(Ties::Place) } else { None },
            2 => if place && start { Some(Ties::PlaceAndStart) } else { None },
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub fn same(self, other: Self) -> bool {
        match self {
            Ties::Row => matches!(other, Ties::Row),
            Ties::Place => matches!(other, Ties::Place),
            Ties::PlaceAndStart => matches!(other, Ties::PlaceAndStart),
        }
    }
}

#[cfg(test)]
#[test]
fn a_temporal_position_needs_both_place_and_start_even_for_one_place() {
    let ties = Ties::kept(false, true);
    assert!(!ties.same(Ties::carried(3, 2, true, false).unwrap()));
    assert!(ties.same(Ties::carried(4, 2, true, true).unwrap()));
}

/// Compares two positions by their first `len` values. `step` compares one pair and says whether its key descends. No pair
/// after the first difference is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < len ==> #[trigger] step.requires((i,)),
    ensures forall|steps: Steps| #[trigger] answers(step, len as int, steps) ==> out == settled(steps, len as int),
))]
pub fn settle<F: Fn(usize) -> (Ordering, bool)>(len: usize, step: F) -> Ordering {
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|steps: Steps| #[trigger] settled(steps, 0) == Ordering::Equal by { reveal(settled); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|i: usize| i < len ==> #[trigger] step.requires((i,)),
            at <= len,
            forall|steps: Steps| #[trigger] answers(step, len as int, steps) ==> settled(steps, at as int) == Ordering::Equal,
        decreases len - at,
    ))]
    while at < len {
        let (next, descending) = step(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(step.ensures((at,), (next, descending)));
            assert forall|steps: Steps| #[trigger] answers(step, len as int, steps) implies
                settled(steps, at + 1) == refined(Ordering::Equal, next, descending) by {
                reveal(settled);
                assert(steps(at as int) == (next, descending));
            }
        }
        let reached = refine(Ordering::Equal, next, descending);
        at += 1;
        match reached {
            Ordering::Equal => {}
            decided => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|steps: Steps| #[trigger] answers(step, len as int, steps) implies
                        settled(steps, len as int) == settled(steps, at as int) by {
                        a_difference_stays(steps, at as int, len as int);
                    }
                }
                return decided;
            }
        }
    }
    Ordering::Equal
}
