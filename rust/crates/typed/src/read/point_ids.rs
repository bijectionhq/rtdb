//! The ids that the terms of a row query name, so that the read looks at the rows of these ids alone.
//!
//! A row whose id is not among them is never read, so each row that passes the terms has to have one of them.
//!
//! The Verus area is `id_bounds`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex;

use crate::{filter::{Column, Compare, Filter, needs::{Needs, needed}}, key_walk, model::Value};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::filter::{leaf, meaning::{each_is, holds_value, lists, truth}, needs::meets};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// A longer list of ids is read by its places instead.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
const MOST_IDS: usize = 4096;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Two ids stand in the order of their bytes.
pub proof fn ids_compare(a: Vec<u8>, b: Vec<u8>)
    ensures
        (leaf::order(Value::Id(a), Value::Id(b)) == Ordering::Less) == lex::before(a@, b@),
        (leaf::order(Value::Id(a), Value::Id(b)) == Ordering::Greater) == lex::before(b@, a@),
        (leaf::order(Value::Id(a), Value::Id(b)) == Ordering::Equal) == (a@ == b@),
{
    lex::order(a@, b@);
}

/// A row of which the term is true has one of the ids.
pub open spec fn holds_its_rows(term: Filter, ids: Seq<&Vec<u8>>, row: spec_fn(Column) -> Value) -> bool {
    row(Column::Id) matches Value::Id(held) ==> (truth(term, row) == Some(true) ==> lists(ids, held@))
}

/// A row of which every term is true has one of the ids.
pub open spec fn holds_all_rows(terms: Seq<Filter>, ids: Seq<&Vec<u8>>, row: spec_fn(Column) -> Value) -> bool {
    row(Column::Id) matches Value::Id(held) ==> (each_is(terms, row, terms.len(), true) ==> lists(ids, held@))
}

}

/// The ids that a term names, where it is an equality or a membership over ids and names no more than a read looks up.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Some(ids) ==> forall|row: spec_fn(Column) -> Value| #[trigger] holds_its_rows(*term, ids@, row),
))]
#[allow(clippy::len_zero, reason = "The contract speaks of the length.")]
fn ids_of(term: &Filter) -> Option<Vec<&Vec<u8>>> {
    let mut ids: Vec<&Vec<u8>> = Vec::new();
    match needed(term) {
        Some((Column::Id, Needs::Equal(Value::Id(id)))) => {
            ids.push(id);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] holds_its_rows(*term, ids@, row) by {
                    if let Value::Id(held) = row(Column::Id) {
                        if truth(*term, row) == Some(true) {
                            assert(meets(Needs::Equal(&Value::Id(*id)), row(Column::Id)));
                            ids_compare(held, *id);
                            assert(ids@[0]@ == held@);
                        }
                    }
                }
            }
            Some(ids)
        }
        Some((Column::Id, Needs::OneOf(values))) => {
            if values.len() == 0 || values.len() > MOST_IDS { return None; }
            let mut at = 0usize;
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                invariant
                    at <= values@.len(),
                    ids@.len() == at,
                    forall|i: int| 0 <= i < at ==> (#[trigger] values@[i] matches Value::Id(own) && own@ == ids@[i]@),
                decreases values@.len() - at,
            ))]
            while at < values.len() {
                match &values[at] {
                    Value::Id(id) => ids.push(id),
                    _ => return None,
                }
                at += 1;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] holds_its_rows(*term, ids@, row) by {
                    if let Value::Id(held) = row(Column::Id) {
                        if truth(*term, row) == Some(true) {
                            assert(meets(Needs::OneOf(values), row(Column::Id)));
                            assert(holds_value(values@, row(Column::Id)));
                            let i = choose|i: int| 0 <= i < values@.len()
                                && leaf::order(row(Column::Id), #[trigger] values@[i]) == Ordering::Equal;
                            if let Value::Id(own) = values@[i] { ids_compare(held, own); }
                            assert(ids@[i]@ == held@);
                        }
                    }
                }
            }
            Some(ids)
        }
        _ => None,
    }
}

/// The id at which a term bounds the ids of its rows: from that id on (`least`), or below it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Some(id) ==> forall|row: spec_fn(Column) -> Value|
        #[trigger] truth(*term, row) == Some(true) ==> (row(Column::Id) matches Value::Id(held) ==>
            (if least { !lex::before(held@, id@) } else { lex::before(held@, id@) })),
))]
fn bound(term: &Filter, least: bool) -> Option<&Vec<u8>> {
    match needed(term) {
        Some((Column::Id, Needs::Compared(op, Value::Id(id)))) => {
            let fits = match op { Compare::Ge => least, Compare::Lt => !least, _ => false };
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                if fits {
                    assert forall|row: spec_fn(Column) -> Value| #[trigger] truth(*term, row) == Some(true) implies
                        (row(Column::Id) matches Value::Id(held) ==>
                            (if least { !lex::before(held@, id@) } else { lex::before(held@, id@) })) by {
                        assert(meets(Needs::Compared(op, &Value::Id(*id)), row(Column::Id)));
                        if let Value::Id(held) = row(Column::Id) { ids_compare(held, *id); }
                    }
                }
            }
            if fits { Some(id) } else { None }
        }
        _ => None,
    }
}

/// The one id that the terms leave together: from an id on, and below that id followed by a zero byte. No other id lies
/// between the two.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Some(id) ==> forall|row: spec_fn(Column) -> Value| #[trigger] holds_all_rows(terms@, seq![id], row),
))]
pub(crate) fn one_id(terms: &[Filter]) -> Option<&Vec<u8>> {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= terms@.len(),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if let Some(id) = bound(&terms[at], true) {
            let end = key_walk::after_row(id.as_slice());
            let mut other = 0usize;
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                invariant
                    at < terms@.len(), other <= terms@.len(), end@ == id@.push(0u8),
                    forall|row: spec_fn(Column) -> Value|
                        #[trigger] truth(terms@[at as int], row) == Some(true) ==>
                            (row(Column::Id) matches Value::Id(held) ==> !lex::before(held@, id@)),
                decreases terms@.len() - other,
            ))]
            while other < terms.len() {
                let closes = match bound(&terms[other], false) {
                    Some(below) => matches!(lex::compare(below.as_slice(), end.as_slice()), Ordering::Equal),
                    None => false,
                };
                if closes {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        assert forall|row: spec_fn(Column) -> Value| #[trigger] holds_all_rows(terms@, seq![id], row) by {
                            if let Value::Id(held) = row(Column::Id) {
                                if each_is(terms@, row, terms@.len(), true) {
                                    assert(truth(terms@[at as int], row) == Some(true));
                                    assert(truth(terms@[other as int], row) == Some(true));
                                    key_walk::below_next(id@, held@);
                                    assert(seq![id][0]@ == held@);
                                }
                            }
                        }
                    }
                    return Some(id);
                }
                other += 1;
            }
        }
        at += 1;
    }
    None
}

/// The ids that the terms of a conjunction name together: those of its first term that names any, or the one id that two of
/// its bounds leave. Each row that passes all terms has one of them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Some(ids) ==> forall|row: spec_fn(Column) -> Value| #[trigger] holds_all_rows(terms@, ids@, row),
))]
pub(super) fn point_ids(terms: &[Filter]) -> Option<Vec<&Vec<u8>>> {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= terms@.len(),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if let Some(ids) = ids_of(&terms[at]) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] holds_all_rows(terms@, ids@, row) by {
                    assert(holds_its_rows(terms@[at as int], ids@, row));
                    if each_is(terms@, row, terms@.len(), true) { assert(truth(terms@[at as int], row) == Some(true)); }
                }
            }
            return Some(ids);
        }
        at += 1;
    }
    let mut ids: Vec<&Vec<u8>> = Vec::new();
    match one_id(terms) {
        Some(id) => {
            ids.push(id);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(ids@ =~= seq![id]); }
            Some(ids)
        }
        None => None,
    }
}
