//! The one join: raising what stands until it covers what was asked.
//!
//! Floors, masking marks, covered cuts and clock envelopes only rise. Each has an order that says what covers what, and a
//! join that is the least value covering two. An owner shows once that its pair is [`lawful`]. The rest is proved here for
//! every such pair: a value raised many times covers its start and every raise ([`raises_cover`]), it is no higher than it
//! must be ([`raises_are_least`]), and neither the order of the raises nor how often one repeats decides where it ends
//! ([`order_is_irrelevant`]).
//!
//! An optional mark is the case with callers of its own: [`reaches`] and [`raised`].
//!
//! Lean `RTDB.Algebra.Join` states the same laws.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// When a high value covers a low one, and how two values become one that covers both.
#[verifier::reject_recursive_types(T)]
pub ghost struct Join<T> {
    pub covers: spec_fn(T, T) -> bool,
    pub join: spec_fn(T, T) -> T,
}

pub open spec fn covers<T>(on: Join<T>, high: T, low: T) -> bool { (on.covers)(high, low) }

pub open spec fn join<T>(on: Join<T>, left: T, right: T) -> T { (on.join)(left, right) }

/// Covering is a preorder, and a join is the least value that covers both sides.
#[verifier::opaque]
pub open spec fn lawful<T>(on: Join<T>) -> bool {
    &&& forall|a: T| #[trigger] covers(on, a, a)
    &&& forall|a: T, b: T, c: T| #[trigger] covers(on, a, b) && #[trigger] covers(on, b, c) ==> covers(on, a, c)
    &&& forall|a: T, b: T| covers(on, #[trigger] join(on, a, b), a) && covers(on, join(on, a, b), b)
    &&& forall|a: T, b: T, c: T| covers(on, c, a) && covers(on, c, b) ==> #[trigger] covers(on, c, join(on, a, b))
}

/// Two values that cover each other. Where covering tells values apart, they are equal.
pub open spec fn level<T>(on: Join<T>, a: T, b: T) -> bool { covers(on, a, b) && covers(on, b, a) }

pub proof fn covers_itself<T>(on: Join<T>, a: T)
    requires lawful(on),
    ensures covers(on, a, a),
{
    reveal(lawful);
}

pub proof fn covers_through<T>(on: Join<T>, a: T, b: T, c: T)
    requires lawful(on), covers(on, a, b), covers(on, b, c),
    ensures covers(on, a, c),
{
    reveal(lawful);
}

pub proof fn join_covers<T>(on: Join<T>, a: T, b: T)
    requires lawful(on),
    ensures covers(on, join(on, a, b), a), covers(on, join(on, a, b), b),
{
    reveal(lawful);
}

pub proof fn join_is_least<T>(on: Join<T>, a: T, b: T, high: T)
    requires lawful(on), covers(on, high, a), covers(on, high, b),
    ensures covers(on, high, join(on, a, b)),
{
    reveal(lawful);
}

pub proof fn join_commutes<T>(on: Join<T>, a: T, b: T)
    requires lawful(on),
    ensures level(on, join(on, a, b), join(on, b, a)),
{
    join_covers(on, a, b);
    join_covers(on, b, a);
    join_is_least(on, a, b, join(on, b, a));
    join_is_least(on, b, a, join(on, a, b));
}

/// A join of higher sides is no lower.
pub proof fn join_rises<T>(on: Join<T>, a: T, b: T, more_a: T, more_b: T)
    requires lawful(on), covers(on, more_a, a), covers(on, more_b, b),
    ensures covers(on, join(on, more_a, more_b), join(on, a, b)),
{
    let more = join(on, more_a, more_b);
    join_covers(on, more_a, more_b);
    covers_through(on, more, more_a, a);
    covers_through(on, more, more_b, b);
    join_is_least(on, a, b, more);
}

/// What stands at `start` after each of `marks` raised it in turn.
#[verifier::opaque]
pub open spec fn raised_by<T>(on: Join<T>, start: T, marks: Seq<T>) -> T
    decreases marks.len(),
{
    if marks.len() == 0 { start } else { join(on, raised_by(on, start, marks.drop_last()), marks.last()) }
}

/// It never falls below its start or below any raise.
pub proof fn raises_cover<T>(on: Join<T>, start: T, marks: Seq<T>)
    requires lawful(on),
    ensures
        covers(on, raised_by(on, start, marks), start),
        forall|i: int| 0 <= i < marks.len() ==> covers(on, raised_by(on, start, marks), #[trigger] marks[i]),
    decreases marks.len(),
{
    reveal(raised_by);
    let top = raised_by(on, start, marks);
    if marks.len() == 0 {
        covers_itself(on, start);
    } else {
        let rest = marks.drop_last();
        let below = raised_by(on, start, rest);
        raises_cover(on, start, rest);
        join_covers(on, below, marks.last());
        covers_through(on, top, below, start);
        assert forall|i: int| 0 <= i < marks.len() implies covers(on, top, #[trigger] marks[i]) by {
            if i < rest.len() {
                assert(rest[i] == marks[i]);
                covers_through(on, top, below, marks[i]);
            }
        }
    }
}

/// Whatever covers the start and every raise covers what they leave.
pub proof fn raises_are_least<T>(on: Join<T>, start: T, marks: Seq<T>, high: T)
    requires
        lawful(on), covers(on, high, start),
        forall|i: int| 0 <= i < marks.len() ==> covers(on, high, #[trigger] marks[i]),
    ensures covers(on, high, raised_by(on, start, marks)),
    decreases marks.len(),
{
    reveal(raised_by);
    if marks.len() > 0 {
        let rest = marks.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies covers(on, high, #[trigger] rest[i]) by {
            assert(rest[i] == marks[i]);
        }
        raises_are_least(on, start, rest, high);
        assert(covers(on, high, marks[marks.len() - 1]));
        join_is_least(on, raised_by(on, start, rest), marks.last(), high);
    }
}

/// Raises that name the same marks end level, in any order and with any repeats.
pub proof fn order_is_irrelevant<T>(on: Join<T>, start: T, first: Seq<T>, second: Seq<T>)
    requires
        lawful(on),
        forall|i: int| 0 <= i < first.len() ==> second.contains(#[trigger] first[i]),
        forall|i: int| 0 <= i < second.len() ==> first.contains(#[trigger] second[i]),
    ensures level(on, raised_by(on, start, first), raised_by(on, start, second)),
{
    more_marks_cover(on, start, second, first);
    more_marks_cover(on, start, first, second);
}

/// Raises that name every one of `fewer` leave a value that covers what `fewer` leaves.
pub proof fn more_marks_cover<T>(on: Join<T>, start: T, fewer: Seq<T>, more: Seq<T>)
    requires lawful(on), forall|i: int| 0 <= i < fewer.len() ==> more.contains(#[trigger] fewer[i]),
    ensures covers(on, raised_by(on, start, more), raised_by(on, start, fewer)),
{
    let top = raised_by(on, start, more);
    raises_cover(on, start, more);
    assert forall|i: int| 0 <= i < fewer.len() implies covers(on, top, #[trigger] fewer[i]) by {
        assert(more.contains(fewer[i]));
        let at = choose|at: int| 0 <= at < more.len() && more[at] == fewer[i];
        assert(covers(on, top, more[at]));
    }
    raises_are_least(on, start, fewer, top);
}

/// A mark at `have` stands at or past `need`. Every mark covers no need at all.
pub open spec fn mark_covers(have: Option<u64>, need: Option<u64>) -> bool {
    match need {
        None => true,
        Some(need) => have matches Some(have) && need <= have,
    }
}

/// The higher of two marks.
pub open spec fn higher_mark(held: Option<u64>, to: Option<u64>) -> Option<u64> {
    if mark_covers(held, to) { held } else { to }
}

/// Optional marks, where no mark is the lowest.
pub open spec fn marks() -> Join<Option<u64>> {
    Join {
        covers: |have: Option<u64>, need: Option<u64>| mark_covers(have, need),
        join: |held: Option<u64>, to: Option<u64>| higher_mark(held, to),
    }
}

pub proof fn marks_are_lawful()
    ensures lawful(marks()),
{
    reveal(lawful);
}

}

/// Whether a mark at `have` stands at or past `need`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mark_covers(have, need)))]
pub fn reaches(have: Option<u64>, need: Option<u64>) -> bool {
    match (have, need) {
        (_, None) => true,
        (Some(have), Some(need)) => need <= have,
        (None, Some(_)) => false,
    }
}

/// The mark once it was asked to rise to `to`: it rises, or stays.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == higher_mark(held, to), mark_covers(out, held), mark_covers(out, to),
))]
pub fn raised(held: Option<u64>, to: Option<u64>) -> Option<u64> {
    if reaches(held, to) { held } else { to }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_mark_rises_to_the_higher_side_and_no_mark_is_the_lowest() {
        let marks = [None, Some(0), Some(7), Some(u64::MAX)];
        for held in marks {
            for to in marks {
                assert_eq!(raised(held, to), held.max(to));
                assert_eq!(reaches(held, to), to <= held);
            }
        }
    }
}
