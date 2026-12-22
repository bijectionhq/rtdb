//! What a filter means over one row, and the function that decides it.
//!
//! [`truth`] is the meaning: a test is true, false or unknown beside a null, and `And`, `Or` and `Not` follow SQL's
//! three-valued logic. [`decided`] answers whether that truth is known to be the value asked for, so a row is kept exactly
//! when the filter is true of it. The connectives are those of `rtdb_value::truth`, which link area `three_valued` equates
//! with Lean `RTDB.Query.Relational.{conj, disj, neg, membership}`. The Verus area is `filter_meaning`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::filter::{Column, Filter, KeysetSide};
use crate::model::Value;
use crate::seek::term::holds;
use super::leaf::{self, Cell};

#[cfg(verus_keep_ghost)]
use crate::seek::term::admits;
#[cfg(verus_keep_ghost)]
use rtdb_value::truth::{conjunction, disjunction, membership, negation};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn null(value: Value) -> bool { value is Null }

pub open spec fn holds_null(values: Seq<Value>) -> bool {
    exists|i: int| 0 <= i < values.len() && null(#[trigger] values[i])
}

/// One of `values` is `value` in the canonical order.
pub open spec fn holds_value(values: Seq<Value>, value: Value) -> bool {
    exists|i: int| 0 <= i < values.len() && leaf::order(#[trigger] values[i], value) == Ordering::Equal
}

/// The truth of `filter` over the row whose columns hold `row`. A place set is resolved before a row is tested, so it has
/// no truth here, and no row passes it.
pub open spec fn truth(filter: Filter, row: spec_fn(Column) -> Value) -> Option<bool>
    decreases filter, 0nat,
{
    match filter {
        Filter::Compare { column, op, value } =>
            if null(row(column)) || null(value) { None } else { Some(admits(op, leaf::order(row(column), value))) },
        Filter::In { column, values } =>
            membership(holds_null(values@), !null(row(column)), holds_value(values@, row(column))),
        Filter::Prefix { column, prefix } =>
            if null(row(column)) || null(prefix) { None } else { Some(leaf::prefixed(row(column), prefix)) },
        Filter::IsNull(column) => Some(null(row(column))),
        Filter::Contains { column, value } => match row(column) {
            Value::Null => None,
            Value::List(items) => membership(holds_null(items@), !null(value), holds_value(items@, value)),
            _ => if null(value) { None } else { Some(false) },
        },
        Filter::Keyset { order, key, side } => Some(match side {
            KeysetSide::After => leaf::placed(order@, key, row) == Ordering::Greater,
            KeysetSide::Through => leaf::placed(order@, key, row) != Ordering::Greater,
        }),
        Filter::And(terms) => all_of(terms, row, terms@.len()),
        Filter::Or(terms) => any_of(terms, row, terms@.len()),
        Filter::Not(term) => negation(truth(*term, row)),
        Filter::PlaceSet { .. } => None,
        Filter::PlaceSetUnion { .. } => None,
    }
}

/// The conjunction of the first `n` terms.
pub open spec fn all_of(terms: Vec<Filter>, row: spec_fn(Column) -> Value, n: nat) -> Option<bool>
    decreases terms, n,
{
    if n == 0 || n > terms@.len() {
        Some(true)
    } else {
        conjunction(all_of(terms, row, (n - 1) as nat), truth(terms@[n - 1], row))
    }
}

/// The disjunction of the first `n` terms.
pub open spec fn any_of(terms: Vec<Filter>, row: spec_fn(Column) -> Value, n: nat) -> Option<bool>
    decreases terms, n,
{
    if n == 0 || n > terms@.len() {
        Some(false)
    } else {
        disjunction(any_of(terms, row, (n - 1) as nat), truth(terms@[n - 1], row))
    }
}

pub open spec fn each_is(terms: Seq<Filter>, row: spec_fn(Column) -> Value, n: nat, want: bool) -> bool {
    forall|i: int| 0 <= i < n ==> truth(#[trigger] terms[i], row) == Some(want)
}

pub open spec fn one_is(terms: Seq<Filter>, row: spec_fn(Column) -> Value, n: nat, want: bool) -> bool {
    exists|i: int| 0 <= i < n && truth(#[trigger] terms[i], row) == Some(want)
}

/// Every one of the first `n` terms is `want` exactly when all but the last are and the last is. Dually for one of them.
proof fn one_more(terms: Seq<Filter>, row: spec_fn(Column) -> Value, n: nat, want: bool)
    requires 0 < n <= terms.len(),
    ensures
        each_is(terms, row, n, want) == (each_is(terms, row, (n - 1) as nat, want) && truth(terms[n - 1], row) == Some(want)),
        one_is(terms, row, n, want) == (one_is(terms, row, (n - 1) as nat, want) || truth(terms[n - 1], row) == Some(want)),
{
    let last = terms[n - 1];
    if one_is(terms, row, (n - 1) as nat, want) {
        let i = choose|i: int| 0 <= i < n - 1 && truth(#[trigger] terms[i], row) == Some(want);
        assert(truth(terms[i], row) == Some(want));
    }
    if one_is(terms, row, n, want) && truth(last, row) != Some(want) {
        let i = choose|i: int| 0 <= i < n && truth(#[trigger] terms[i], row) == Some(want);
        assert(i != n - 1);
        assert(truth(terms[i], row) == Some(want));
    }
}

/// A conjunction is true where every term is and false where one term is. A disjunction is its dual.
proof fn connectives(terms: Vec<Filter>, row: spec_fn(Column) -> Value, n: nat)
    requires n <= terms@.len(),
    ensures
        (all_of(terms, row, n) == Some(true)) == each_is(terms@, row, n, true),
        (all_of(terms, row, n) == Some(false)) == one_is(terms@, row, n, false),
        (any_of(terms, row, n) == Some(true)) == one_is(terms@, row, n, true),
        (any_of(terms, row, n) == Some(false)) == each_is(terms@, row, n, false),
    decreases n,
{
    if n > 0 {
        connectives(terms, row, (n - 1) as nat);
        one_more(terms@, row, n, true);
        one_more(terms@, row, n, false);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == null(*value)))]
fn is_null(value: &Value) -> bool {
    match value {
        Value::Null => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_null(values@)))]
fn any_null(values: &[Value]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= values@.len(),
            forall|i: int| 0 <= i < at ==> !null(#[trigger] values@[i]),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        if is_null(&values[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(null(values@[at as int])); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether a membership in `values` is known to be `want`. It looks for a null only where no value matched.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (membership(holds_null(values@), present, matched) == Some(want)),
))]
fn within(present: bool, matched: bool, values: &[Value], want: bool) -> bool {
    present && matched == want && (matched || !any_null(values))
}

/// Whether every term is known to be `want`.
// The contract speaks of the vector, whose terms are smaller than the vector itself.
#[allow(clippy::ptr_arg)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == each_is(terms@, leaf::shown::<V, R>(*read), terms@.len(), want),
    decreases *terms, 1nat,
))]
fn each<V: Cell, R: Fn(&Column) -> V>(terms: &Vec<Filter>, read: &R, want: bool) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= terms@.len(),
            each_is(terms@, leaf::shown::<V, R>(*read), at as nat, want),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if !decided(&terms[at], read, want) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(truth(terms@[at as int], leaf::shown::<V, R>(*read)) != Some(want)); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether some term is known to be `want`.
#[allow(clippy::ptr_arg)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == one_is(terms@, leaf::shown::<V, R>(*read), terms@.len(), want),
    decreases *terms, 1nat,
))]
fn one<V: Cell, R: Fn(&Column) -> V>(terms: &Vec<Filter>, read: &R, want: bool) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= terms@.len(),
            !one_is(terms@, leaf::shown::<V, R>(*read), at as nat, want),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if decided(&terms[at], read, want) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(truth(terms@[at as int], leaf::shown::<V, R>(*read)) == Some(want)); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether the truth of `filter` over the row that `read` shows is known to be `want`. An unknown truth is neither, so
/// `Not` asks its term for the other value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (truth(*filter, leaf::shown::<V, R>(*read)) == Some(want)),
    decreases *filter, 0nat,
))]
pub(super) fn decided<V: Cell, R: Fn(&Column) -> V>(filter: &Filter, read: &R, want: bool) -> bool {
    match filter {
        Filter::Compare { column, op, value } => {
            let cell = leaf::read(read, column);
            let left = cell.value();
            !is_null(left) && !is_null(value) && holds(*op, leaf::compare(left, value)) == want
        }
        Filter::In { column, values } => {
            let cell = leaf::read(read, column);
            let left = cell.value();
            within(!is_null(left), leaf::contains(values.as_slice(), left), values.as_slice(), want)
        }
        Filter::Prefix { column, prefix } => {
            let cell = leaf::read(read, column);
            let left = cell.value();
            !is_null(left) && !is_null(prefix) && leaf::starts_with(left, prefix) == want
        }
        Filter::IsNull(column) => {
            let cell = leaf::read(read, column);
            is_null(cell.value()) == want
        }
        Filter::Contains { column, value } => {
            let cell = leaf::read(read, column);
            match cell.value() {
                Value::Null => false,
                Value::List(items) => within(!is_null(value), leaf::contains(items.as_slice(), value), items.as_slice(), want),
                _ => !is_null(value) && !want,
            }
        }
        Filter::Keyset { order, key, side } => {
            let after = matches!(leaf::position(order.as_slice(), key, read), Ordering::Greater);
            want == match side {
                KeysetSide::After => after,
                KeysetSide::Through => !after,
            }
        }
        Filter::And(terms) => {
            #[cfg(verus_keep_ghost)]
            proof! { connectives(*terms, leaf::shown::<V, R>(*read), terms@.len()); }
            if want { each(terms, read, true) } else { one(terms, read, false) }
        }
        Filter::Or(terms) => {
            #[cfg(verus_keep_ghost)]
            proof! { connectives(*terms, leaf::shown::<V, R>(*read), terms@.len()); }
            if want { one(terms, read, true) } else { each(terms, read, false) }
        }
        Filter::Not(term) => decided(term, read, !want),
        Filter::PlaceSet { .. } | Filter::PlaceSetUnion { .. } => false,
    }
}
