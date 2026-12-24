//! What a comparison means, and the expiries a conjunction of them admits.
//!
//! The row matcher ([`crate::filter::Compare`]) and the choice of an `expires` seek read one meaning here, so the seek
//! holds every row the matcher selects.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::truth::Relation;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::truth::{self, Order};

use crate::filter::Compare;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The comparison holds of operands ordered so.
pub open spec fn admits(op: Compare, ordering: Ordering) -> bool {
    match op {
        Compare::Eq => ordering == Ordering::Equal,
        Compare::Ne => ordering != Ordering::Equal,
        Compare::Lt => ordering == Ordering::Less,
        Compare::Le => ordering != Ordering::Greater,
        Compare::Gt => ordering == Ordering::Greater,
        Compare::Ge => ordering != Ordering::Less,
    }
}

pub open spec fn ordered(left: i64, right: i64) -> Ordering {
    if left < right { Ordering::Less } else if left == right { Ordering::Equal } else { Ordering::Greater }
}

/// The order that the value crate reads.
pub open spec fn order_of(ordering: Ordering) -> Order {
    match ordering {
        Ordering::Less => Order::Less,
        Ordering::Equal => Order::Equal,
        Ordering::Greater => Order::Greater,
    }
}

/// A row that expires at `expires` satisfies the term.
pub open spec fn satisfies(term: (Compare, i64), expires: i64) -> bool { admits(term.0, ordered(expires, term.1)) }

pub open spec fn satisfies_all(terms: Seq<(Compare, i64)>, expires: i64) -> bool {
    forall|t: int| 0 <= t < terms.len() ==> satisfies(#[trigger] terms[t], expires)
}

/// `[from, to)`, either end open where `None`.
pub open spec fn inside(window: (Option<i64>, Option<i64>), expires: i64) -> bool {
    (window.0 matches Some(from) ==> from <= expires) && (window.1 matches Some(to) ==> expires < to)
}

}

/// Whether `op` holds between operands ordered so.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == admits(op, ordering)))]
pub(crate) fn holds(op: Compare, ordering: Ordering) -> bool {
    match op {
        Compare::Eq => matches!(ordering, Ordering::Equal),
        Compare::Ne => !matches!(ordering, Ordering::Equal),
        Compare::Lt => matches!(ordering, Ordering::Less),
        Compare::Le => !matches!(ordering, Ordering::Greater),
        Compare::Gt => matches!(ordering, Ordering::Greater),
        Compare::Ge => !matches!(ordering, Ordering::Less),
    }
}

/// The comparison of the value crate that holds of the same operands.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|ordering: Ordering| #[trigger] admits(op, ordering) == truth::holds(out, order_of(ordering)),
))]
pub(crate) fn relation(op: Compare) -> Relation {
    match op {
        Compare::Eq => Relation::Eq,
        Compare::Ne => Relation::NotEq,
        Compare::Lt => Relation::Lt,
        Compare::Le => Relation::LtEq,
        Compare::Gt => Relation::Gt,
        Compare::Ge => Relation::GtEq,
    }
}

/// The comparison that holds exactly where `op` does not.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|ordering: Ordering| #[trigger] admits(out, ordering) == !admits(op, ordering),
))]
pub(crate) fn negated(op: Compare) -> Compare {
    match op {
        Compare::Eq => Compare::Ne,
        Compare::Ne => Compare::Eq,
        Compare::Lt => Compare::Ge,
        Compare::Ge => Compare::Lt,
        Compare::Gt => Compare::Le,
        Compare::Le => Compare::Gt,
    }
}

/// The instant after `at`. No instant follows the greatest one, so nothing excludes a row that expires at it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == if at < i64::MAX { Some((at + 1) as i64) } else { None },
))]
fn next(at: i64) -> Option<i64> {
    if at < i64::MAX { Some(at + 1) } else { None }
}

/// `window` without the expiries that fail `op` against `at`, where one end can say so.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|e: i64| #[trigger] inside(window, e) && satisfies((op, at), e) ==> inside(out, e),
        forall|e: i64| #[trigger] inside(out, e) ==> inside(window, e) && (op is Ne || at == i64::MAX || satisfies((op, at), e)),
))]
fn narrowed(window: (Option<i64>, Option<i64>), op: Compare, at: i64) -> (Option<i64>, Option<i64>) {
    let (lower, upper) = match op {
        Compare::Gt => (next(at), None),
        Compare::Ge => (Some(at), None),
        Compare::Lt => (None, Some(at)),
        Compare::Le => (None, next(at)),
        Compare::Eq => (Some(at), next(at)),
        Compare::Ne => (None, None),
    };
    let from = match (window.0, lower) {
        (Some(held), Some(new)) => Some(if held < new { new } else { held }),
        (Some(held), None) => Some(held),
        (None, new) => new,
    };
    let to = match (window.1, upper) {
        (Some(held), Some(new)) => Some(if new < held { new } else { held }),
        (Some(held), None) => Some(held),
        (None, new) => new,
    };
    (from, to)
}

/// The window `[from, to)` that holds the expiry of every row satisfying all of `terms`, where they bound it above.
/// A row without an expiry satisfies no comparison, so with a window no such row is selected.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some((from, to)) ==> {
            &&& terms@.len() > 0
            &&& forall|e: i64| #[trigger] satisfies_all(terms@, e) ==> inside((from, Some(to)), e)
        },
))]
pub(super) fn expiry_window(terms: &[(Compare, i64)]) -> Option<(Option<i64>, i64)> {
    let mut window: (Option<i64>, Option<i64>) = (None, None);
    let mut index: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            index <= terms@.len(),
            index == 0 ==> window.1 is None,
            forall|e: i64| #[trigger] satisfies_all(terms@, e) ==> inside(window, e),
        decreases terms@.len() - index,
    ))]
    while index < terms.len() {
        let (op, at) = terms[index];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|e: i64| #[trigger] satisfies_all(terms@, e) implies satisfies((op, at), e) by {
                assert(satisfies(terms@[index as int], e));
            }
        }
        window = narrowed(window, op, at);
        index += 1;
    }
    match window { (from, Some(to)) => Some((from, to)), (_, None) => None }
}
