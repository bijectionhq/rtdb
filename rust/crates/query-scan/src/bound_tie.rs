//! Which head of a merge is read next, and which of two order bounds with one key covers more unread rows.
//!
//! [`turn`] is the one choice of `BoundMerge`: the head it names is read next, and that head's bound is the bound of the
//! whole merge.
//!
//! A bound without an `_iid` covers every row at its key. The bound of a merge is the first of the bounds of its heads, so
//! a row that strictly precedes it precedes what every head can still give. `verification/verus/bound_tie` mounts this
//! file beside `bound_cutoff`, which takes that early stop.

#![allow(unexpected_cfgs)]

use rtdb_scalar::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a merge knows of one ordered head.
pub enum Head<B> {
    /// It has no further row.
    Spent,
    /// It is not read yet and has no bound.
    Unread,
    /// Its bound precedes each row that it can still give.
    Bounded(B),
}

/// What a merge reads next.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    /// A partition without an ordered head: its rows have no bound.
    Exact,
    /// This head, which has no bound yet.
    Unread(usize),
    /// This head, whose bound no other precedes. It is the bound of the merge.
    First(usize),
    /// Every row is given.
    Done,
}

#[cfg(verus_keep_ghost)]
verus! {

/// When the left bound strictly precedes the right one.
pub type Before<B> = spec_fn(B, B) -> bool;

/// `precedes` decides `before`.
pub open spec fn compares_bounds<B, P: Fn(&B, &B) -> bool>(precedes: P, before: Before<B>) -> bool {
    forall|left: &B, right: &B, yes: bool| #[trigger] call_ensures(precedes, (left, right), yes)
        ==> yes == before(*left, *right)
}

pub open spec fn strict<B>(before: Before<B>) -> bool {
    &&& forall|a: B| !#[trigger] before(a, a)
    &&& forall|a: B, b: B, c: B| #[trigger] before(a, b) && #[trigger] before(b, c) ==> before(a, c)
}

/// No bound of `heads` up to `end` is missing or precedes `bound`.
pub open spec fn leads<B>(before: Before<B>, bound: B, heads: Seq<Head<B>>, end: int) -> bool {
    forall|at: int| 0 <= at < end ==> match #[trigger] heads[at] {
        Head::Spent => true,
        Head::Unread => false,
        Head::Bounded(other) => !before(other, bound),
    }
}

/// Each row at the key that the right bound covers, the left one covers too.
pub open spec fn covers(descending: bool, left: Option<u128>, right: Option<u128>) -> bool {
    match left {
        None => true,
        Some(first) => match right {
            None => false,
            Some(second) => if descending { second <= first } else { first <= second },
        },
    }
}

}

/// The place of the left bound against the right one, both at one key: the one that covers more rows comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out != Order::Greater) == covers(descending, left, right),
        (out != Order::Less) == covers(descending, right, left),
))]
pub fn tie(descending: bool, left: Option<u128>, right: Option<u128>) -> Order {
    match left {
        None => match right {
            None => Order::Equal,
            Some(_) => Order::Less,
        },
        Some(first) => match right {
            None => Order::Greater,
            Some(second) => {
                if first == second {
                    Order::Equal
                } else if (second < first) == descending {
                    Order::Less
                } else {
                    Order::Greater
                }
            }
        },
    }
}

/// Whose turn it is. The rows of an exact read have no bound, so they are given first (`exact`), and a head without a bound
/// is read before any other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|left: &B, right: &B| #[trigger] call_requires(precedes, (left, right)),
    ensures
        (out is Exact) == exact,
        out matches Turn::Unread(at) ==> at < heads@.len() && heads@[at as int] is Unread,
        out matches Turn::First(at) ==> {
            &&& at < heads@.len()
            &&& match heads@[at as int] {
                Head::Bounded(bound) => forall|before: Before<B>|
                    #[trigger] compares_bounds(precedes, before) && strict(before)
                        ==> leads(before, bound, heads@, heads@.len() as int),
                Head::Spent | Head::Unread => false,
            }
        },
        out is Done ==> forall|at: int| 0 <= at < heads@.len() ==> #[trigger] heads@[at] is Spent,
))]
pub fn turn<B, P: Fn(&B, &B) -> bool>(exact: bool, heads: &[Head<B>], precedes: P) -> Turn {
    if exact { return Turn::Exact; }
    let mut first: Option<(usize, &B)> = None;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            !exact, at <= heads@.len(),
            forall|left: &B, right: &B| #[trigger] call_requires(precedes, (left, right)),
            match first {
                Some((place, bound)) => place < at && heads@[place as int] == Head::Bounded(*bound)
                    && forall|before: Before<B>| #[trigger] compares_bounds(precedes, before) && strict(before)
                        ==> leads(before, *bound, heads@, at as int),
                None => forall|past: int| 0 <= past < at ==> #[trigger] heads@[past] is Spent,
            },
        decreases heads@.len() - at,
    ))]
    while at < heads.len() {
        match &heads[at] {
            Head::Spent => {}
            Head::Unread => return Turn::Unread(at),
            Head::Bounded(bound) => {
                let leading = match first {
                    Some((_, held)) => precedes(bound, held),
                    None => true,
                };
                if leading { first = Some((at, bound)); }
            }
        }
        at += 1;
    }
    match first {
        Some((place, _)) => Turn::First(place),
        None => Turn::Done,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_merge_reads_exact_rows_then_unread_heads_then_the_first_bound() {
        use Head::{Bounded, Spent, Unread};
        let turn = |exact, heads: &[Head<u32>]| turn(exact, heads, |left, right| left < right);
        assert_eq!(turn(true, &[Bounded(1), Unread]), Turn::Exact);
        assert_eq!(turn(false, &[Bounded(1), Spent, Unread, Unread]), Turn::Unread(2));
        assert_eq!(turn(false, &[Bounded(7), Spent, Bounded(3), Bounded(3), Bounded(5)]), Turn::First(2));
        assert_eq!(turn(false, &[Spent, Spent]), Turn::Done);
        assert_eq!(turn(false, &[]), Turn::Done);
    }

    #[test]
    fn an_open_bound_comes_first_in_both_directions() {
        for descending in [false, true] {
            assert_eq!(tie(descending, None, Some(5)), Order::Less);
            assert_eq!(tie(descending, Some(5), None), Order::Greater);
            assert_eq!(tie(descending, None, None), Order::Equal);
            assert_eq!(tie(descending, Some(5), Some(5)), Order::Equal);
        }
        assert_eq!((tie(false, Some(1), Some(2)), tie(true, Some(1), Some(2))), (Order::Less, Order::Greater));
    }
}
