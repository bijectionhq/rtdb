//! What a page that ended early is held as: the whole answer to its query over the keys that it looked at.
//!
//! A held answer is asked for again after a commit, and it still stands where the second answer is the same. A page that ended
//! before its limit says nothing of the keys behind its cursor, so its query is narrowed to those before it. If the bound let a
//! key more or less through, the second answer would be compared with rows that the first never saw, and an old answer could
//! pass for a new one.
//!
//! The Verus area is `early_page`.

#![allow(unexpected_cfgs)]

use crate::filter::{Column, Compare, Filter};
use crate::model::Value;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{read::point_ids::ids_compare, filter::{leaf, meaning::{all_of, connectives, each_is, one_more, truth}}, key_walk::leads, seek::term::admits};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{lex, place::row_key_spec};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A slice of the cursor's own row that starts at `from` comes after the cursor. A cursor without a start is behind the row.
pub open spec fn later_slice(start: Option<i64>, from: i64) -> bool { start matches Some(at) && from > at }

/// A query with this filter selects the row, as far as its columns go.
pub open spec fn kept(filter: Option<Filter>, row: spec_fn(Column) -> Value) -> bool {
    filter matches Some(filter) ==> truth(filter, row) == Some(true)
}

/// Within one place the page walks its rows by their ids.
pub proof fn one_place_walks_by_id(descending: bool, place: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    ensures leads(descending, row_key_spec(place, a), row_key_spec(place, b)) == leads(descending, a, b),
{
    let head = row_key_spec(place, Seq::empty());
    assert(row_key_spec(place, a) =~= head + a);
    assert(row_key_spec(place, b) =~= head + b);
    lex::shifted(head, a, b);
    lex::shifted(head, b, a);
}

/// The bound is true of just the ids that the walk met up to `id`.
proof fn the_bound_holds_what_was_met(descending: bool, id: Vec<u8>, row: spec_fn(Column) -> Value, held: Vec<u8>)
    requires row(Column::Id) == Value::Id(held),
    ensures
        (truth(Filter::Compare {
            column: Column::Id, op: if descending { Compare::Ge } else { Compare::Le }, value: Value::Id(id),
        }, row) == Some(true)) == !leads(descending, id@, held@),
{
    let order = leaf::order(Value::Id(held), Value::Id(id));
    ids_compare(held, id);
    assert(admits(Compare::Le, order) == !lex::before(id@, held@));
    assert(admits(Compare::Ge, order) == !lex::before(held@, id@));
}

/// One more term of a conjunction takes away just the rows of which it is not true.
proof fn a_term_joins(terms: Vec<Filter>, more: Vec<Filter>, term: Filter, row: spec_fn(Column) -> Value)
    requires more@ == terms@.push(term),
    ensures
        (truth(Filter::And(more), row) == Some(true))
            == (truth(Filter::And(terms), row) == Some(true) && truth(term, row) == Some(true)),
{
    let n = terms@.len();
    connectives(terms, row, n);
    connectives(more, row, n + 1);
    one_more(more@, row, n + 1, true);
    assert(more@[n as int] == term);
    assert(forall|i: int| 0 <= i < n ==> #[trigger] more@[i] == terms@[i]);
    if each_is(terms@, row, n, true) {
        assert forall|i: int| 0 <= i < n implies truth(#[trigger] more@[i], row) == Some(true) by {
            assert(truth(terms@[i], row) == Some(true));
        }
    }
    if each_is(more@, row, n, true) {
        assert forall|i: int| 0 <= i < n implies truth(#[trigger] terms@[i], row) == Some(true) by {
            assert(truth(more@[i], row) == Some(true));
        }
    }
}

}

/// Whether the keys up to the cursor can be told by a bound on ids: the query is over one place, the cursor's own (`named`),
/// and no slice of the cursor's row comes after the cursor.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (places == 1 && named && forall|from: i64| !#[trigger] later_slice(start, from)),
))]
pub(super) fn ids_tell_how_far(places: usize, named: bool, start: Option<i64>) -> bool {
    let whole = match start { Some(at) => at == i64::MAX, None => true };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if !whole { assert(later_slice(start, i64::MAX)); }
    }
    places == 1 && named && whole
}

/// `filter`, and besides that only the keys which a page met that ended at the row `id` of its one place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|row: spec_fn(Column) -> Value| (row(Column::Id) matches Value::Id(held) ==>
            ((#[trigger] truth(out, row) == Some(true)) == (kept(filter, row) && !leads(descending, id@, held@)))),
))]
pub(super) fn through(filter: Option<Filter>, id: Vec<u8>, descending: bool) -> Filter {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost asked = filter; let ghost end = id; }
    let bound = Filter::Compare {
        column: Column::Id, op: if descending { Compare::Ge } else { Compare::Le }, value: Value::Id(id),
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost last = bound; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value| (row(Column::Id) matches Value::Id(held) ==>
            ((#[trigger] truth(last, row) == Some(true)) == !leads(descending, end@, held@))) by {
            if let Value::Id(held) = row(Column::Id) { the_bound_holds_what_was_met(descending, end, row, held); }
        }
    }
    let mut terms = match filter {
        None => return bound,
        Some(Filter::And(terms)) => terms,
        Some(term) => {
            let mut one: Vec<Filter> = Vec::new();
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost none = one; let ghost first = term; }
            one.push(term);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value|
                    (#[trigger] truth(Filter::And(one), row) == Some(true)) == (truth(first, row) == Some(true)) by {
                    a_term_joins(none, one, first, row);
                    assert(all_of(none, row, 0) == Some(true));
                }
            }
            one
        }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = terms; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value|
            (#[trigger] truth(Filter::And(before), row) == Some(true)) == kept(asked, row) by {}
    }
    terms.push(bound);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value| (row(Column::Id) matches Value::Id(held) ==>
            ((#[trigger] truth(Filter::And(terms), row) == Some(true))
                == (kept(asked, row) && !leads(descending, end@, held@)))) by {
            a_term_joins(before, terms, last, row);
            assert((truth(Filter::And(before), row) == Some(true)) == kept(asked, row));
        }
    }
    Filter::And(terms)
}
