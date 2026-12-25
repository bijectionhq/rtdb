//! What the terms of a filter ask of one column each, for a read that seeks its rows in an index.
//!
//! A seek takes bounds from the terms that every selected row satisfies. A term that is no such one, or a bound that says more
//! than its term, would lose rows without a word. And a read may leave a term out of the test of its rows only where the
//! ranges that it read already hold it.
//!
//! The Verus area is `filter_needs`.

#![allow(unexpected_cfgs)]

use crate::filter::{Column, Compare, Filter};
use crate::model::Value;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{leaf, meaning::{connectives, each_is, holds_value, null, one_more, truth}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::seek::term::admits;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What a term asks of its column.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq))]
pub(crate) enum Needs<'f> {
    Equal(&'f Value),
    OneOf(&'f [Value]),
    Null,
    /// Any comparison but equality.
    Compared(Compare, &'f Value),
}

/// How the ranges of a seek restrict a column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) enum Sought {
    /// They hold only values that every equality, membership and null test of the column takes.
    Pinned,
    /// They hold only values that every comparison of the column with a key takes. A `<>` cuts nothing.
    Window,
    Free,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The column of a row may hold `held`.
pub(crate) open spec fn meets(needs: Needs<'_>, held: Value) -> bool {
    match needs {
        Needs::Equal(value) => !null(held) && !null(*value) && leaf::order(held, *value) == Ordering::Equal,
        Needs::OneOf(values) => !null(held) && holds_value(values@, held),
        Needs::Null => null(held),
        Needs::Compared(op, value) => !null(held) && !null(*value) && admits(op, leaf::order(held, *value)),
    }
}

/// The ranges hold a row with `held` in the column, as far as one of its terms can say so.
pub(crate) open spec fn left(by: Sought, needs: Needs<'_>, keyed: bool, held: Value) -> bool {
    match by {
        Sought::Pinned => !(needs is Compared) ==> meets(needs, held),
        Sought::Window => keyed && (needs matches Needs::Compared(op, _) && !(op is Ne)) ==> meets(needs, held),
        Sought::Free => true,
    }
}

pub open spec fn all_true(terms: Seq<&Filter>, row: spec_fn(Column) -> Value) -> bool {
    forall|i: int| 0 <= i < terms.len() ==> truth(*(#[trigger] terms[i]), row) == Some(true)
}

proof fn one_term_more(terms: Seq<&Filter>, term: &Filter, row: spec_fn(Column) -> Value)
    ensures all_true(terms.push(term), row) == (all_true(terms, row) && truth(*term, row) == Some(true)),
{
    let more = terms.push(term);
    assert(more[terms.len() as int] == term);
    if all_true(more, row) {
        assert forall|i: int| 0 <= i < terms.len() implies truth(*(#[trigger] terms[i]), row) == Some(true) by {
            assert(more[i] == terms[i]);
        }
    }
}

}

/// The column that a term tests, and what it asks of it. `None` for a term that says nothing about one column alone.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some((column, needs)) ==> forall|row: spec_fn(Column) -> Value|
            (#[trigger] truth(*term, row) == Some(true)) == meets(needs, row(*column)),
        out is None ==> !(term is Compare) && !(term is In) && !(term is IsNull),
))]
pub(crate) fn needed(term: &Filter) -> Option<(&Column, Needs<'_>)> {
    match term {
        Filter::Compare { column, op, value } => match op {
            Compare::Eq => Some((column, Needs::Equal(value))),
            _ => Some((column, Needs::Compared(*op, value))),
        },
        Filter::In { column, values } => Some((column, Needs::OneOf(values.as_slice()))),
        Filter::IsNull(column) => Some((column, Needs::Null)),
        _ => None,
    }
}

/// Whether the ranges already hold what a term asks of its column, so that no row has to be tested for it. `keyed` says that
/// the value of a comparison has a key.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out ==> forall|held: Value| #[trigger] left(by, *needs, keyed, held) ==> meets(*needs, held),
))]
pub(crate) fn discharged(by: Sought, needs: &Needs<'_>, keyed: bool) -> bool {
    match by {
        Sought::Pinned => matches!(needs, Needs::Equal(_) | Needs::OneOf(_)),
        Sought::Window => match needs {
            Needs::Compared(op, _) => keyed && !matches!(op, Compare::Ne),
            _ => false,
        },
        Sought::Free => false,
    }
}

/// The terms of the top conjunction in order, also those of a conjunction within it. A row is selected exactly where each is
/// true of it. Disjunctions and negations stay whole.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] all_true(out@, row) == (truth(*filter, row) == Some(true)),
))]
pub fn conjuncts(filter: &Filter) -> Vec<&Filter> {
    let mut out = Vec::new();
    take_apart(filter, &mut out);
    out
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] all_true(final(out)@, row)
        == (all_true(old(out)@, row) && truth(*filter, row) == Some(true)),
    decreases *filter, 0nat,
))]
fn take_apart<'f>(filter: &'f Filter, out: &mut Vec<&'f Filter>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost earlier = out@; }
    if let Filter::And(terms) = filter {
        take_each_apart(terms, out);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(out@, row)
                == (all_true(earlier, row) && truth(*filter, row) == Some(true)) by {
                connectives(*terms, row, terms@.len());
            }
        }
    } else {
        out.push(filter);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(out@, row)
                == (all_true(earlier, row) && truth(*filter, row) == Some(true)) by {
                one_term_more(earlier, filter, row);
            }
        }
    }
}

// The contract speaks of the vector, whose terms are smaller than the vector itself.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] all_true(final(out)@, row)
        == (all_true(old(out)@, row) && each_is(terms@, row, terms@.len(), true)),
    decreases *terms, 1nat,
))]
fn take_each_apart<'f>(terms: &'f Vec<Filter>, out: &mut Vec<&'f Filter>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost earlier = out@; }
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= terms@.len(),
            forall|row: spec_fn(Column) -> Value| #[trigger] all_true(out@, row)
                == (all_true(earlier, row) && each_is(terms@, row, at as nat, true)),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost held = out@; }
        take_apart(&terms[at], out);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(out@, row)
                == (all_true(earlier, row) && each_is(terms@, row, (at + 1) as nat, true)) by {
                one_more(terms@, row, (at + 1) as nat, true);
                assert(all_true(held, row) == (all_true(earlier, row) && each_is(terms@, row, at as nat, true)));
            }
        }
        at += 1;
    }
}
