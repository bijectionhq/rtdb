//! What a filter means over one row, and the function that decides it.
//!
//! [`truth`] is the meaning: a test is true, false or unknown beside a null, and `And`, `Or` and `Not` follow SQL's
//! three-valued logic. [`decided`] answers whether that truth is known to be the value asked for, and [`selected`] keeps a row
//! exactly when the filter is true of it. The connectives are those of `rtdb_scalar::truth`, which link area `three_valued` equates
//! with Lean `RTDB.Query.Relational.{conj, disj, neg, membership}`. The Verus area is `filter_meaning`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey};
use rtdb_schema::model::Value;
use rtdb_storage_encoding::ordered_merge::position::settle;
use crate::filter::term::holds;
use super::byte_match;
use super::leaf::{self, Cell};

#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::ordered_merge::{keyset::{by_length, shorter}, page::refined, position::{Steps, answers, settled}};
#[cfg(all(verus_keep_ghost, typed_area))]
use crate::filter::term::admits;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_scalar::truth::{conjunction, disjunction, membership, negation};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
pub open spec fn null(value: Value) -> bool { value is Null }

/// Place selection depends on the presence of a KeyIn node, regardless of the truth of any row test.
pub open spec fn selects_places(filter: Filter) -> bool
    decreases filter, 0nat,
{
    match filter {
        Filter::KeyIn { .. } => true,
        Filter::And(terms) | Filter::Or(terms) => keyed_prefix(terms, terms@.len()),
        Filter::Not(term) => selects_places(*term),
        _ => false,
    }
}

pub open spec fn keyed_prefix(terms: Vec<Filter>, n: nat) -> bool
    decreases terms, n,
{
    0 < n <= terms@.len() && (keyed_prefix(terms, (n - 1) as nat) || selects_places(terms@[n - 1]))
}

proof fn keyed_term_is_present(terms: Vec<Filter>, i: int, n: nat)
    requires 0 <= i < n <= terms@.len(), selects_places(terms@[i]),
    ensures keyed_prefix(terms, n),
    decreases n,
{
    reveal(keyed_prefix);
    if i < n - 1 { keyed_term_is_present(terms, i, (n - 1) as nat); }
}

pub open spec fn holds_null(values: Seq<Value>) -> bool {
    exists|i: int| 0 <= i < values.len() && null(#[trigger] values[i])
}

/// `value` is one of `values` in the canonical order.
pub open spec fn holds_value(values: Seq<Value>, value: Value) -> bool {
    exists|i: int| 0 <= i < values.len() && leaf::order(value, #[trigger] values[i]) == Ordering::Equal
}

/// `held` is a list that holds `value`.
pub open spec fn contained(held: Value, value: Value) -> Option<bool> {
    match held {
        Value::Null => None,
        Value::List(items) => membership(holds_null(items@), !null(value), holds_value(items@, value)),
        _ => if null(value) { None } else { Some(false) },
    }
}

/// `whole` starts with the elements of `start`.
pub open spec fn begins<T>(whole: Seq<T>, start: Seq<T>) -> bool {
    start.len() <= whole.len() && whole.subrange(0, start.len() as int) == start
}

/// A text begins a text, and bytes begin bytes or an id. Nothing else has a prefix.
pub open spec fn prefixed(value: Value, prefix: Value) -> bool {
    match (value, prefix) {
        (Value::Utf8(text), Value::Utf8(prefix)) => begins(text@, prefix@),
        (Value::Binary(bytes), Value::Binary(prefix)) => begins(bytes@, prefix@),
        (Value::Id(id), Value::Binary(prefix)) => begins(id@, prefix@),
        _ => false,
    }
}

/// The reader answers for every column, and each time with the value that `row` has there.
pub open spec fn shows<V: Cell, R: Fn(&Column) -> V>(read: R, row: spec_fn(Column) -> Value) -> bool {
    &&& forall|column: &Column| #[trigger] read.requires((column,))
    &&& forall|column: &Column, out: V| #[trigger] read.ensures((column,), out) ==> out.held() == row(*column)
}

/// The reader shows a row: however often it is asked for a column, it answers with one value. Each caller of [`selected`]
/// owes this of its closure.
pub open spec fn steady<V: Cell, R: Fn(&Column) -> V>(read: R) -> bool {
    exists|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(read, row)
}

/// A row beside a position: its value under each key of the order, then its id, which ascends.
pub open spec fn beside_key(order: Seq<OrderKey>, key: Seq<Value>, row: spec_fn(Column) -> Value) -> Steps {
    |i: int| if 0 <= i < order.len() {
        (leaf::order(row(order[i].column), key[i]), order[i].descending)
    } else {
        (leaf::order(row(Column::Id), key[i]), false)
    }
}

/// Where the row is beside the position `key`: as the first key says that tells them apart, and where none does, the shorter
/// of the two comes first. So it is the order of two positions, `keyset::between`, for the position of the row.
pub open spec fn placed(order: Seq<OrderKey>, key: Keyset, row: spec_fn(Column) -> Value) -> Ordering {
    by_length(
        settled(beside_key(order, key.0@, row), shorter((order.len() + 1) as int, key.0@.len() as int)),
        (order.len() + 1) as int, key.0@.len() as int,
    )
}

/// The truth of `filter` over the row whose columns hold `row`. An indexed IN is resolved before a row is tested, so it has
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
            if null(row(column)) || null(prefix) { None } else { Some(prefixed(row(column), prefix)) },
        Filter::IsNull(column) => Some(null(row(column))),
        Filter::Spatial { column, area } => {
            let value = row(Column::Field(column));
            if null(value) { None } else { leaf::spatial_truth(area, value) }
        },
        Filter::Contains { column, value } => contained(row(column), value),
        Filter::Keyset { order, key, side } => Some(match side {
            KeysetSide::After => placed(order@, key, row) == Ordering::Greater,
            KeysetSide::Through => placed(order@, key, row) != Ordering::Greater,
        }),
        Filter::And(terms) => all_of(terms, row, terms@.len()),
        Filter::Or(terms) => any_of(terms, row, terms@.len()),
        Filter::Not(term) => negation(truth(*term, row)),
        Filter::KeyIn { .. } => None,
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
pub proof fn one_more(terms: Seq<Filter>, row: spec_fn(Column) -> Value, n: nat, want: bool)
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
pub proof fn connectives(terms: Vec<Filter>, row: spec_fn(Column) -> Value, n: nat)
    requires n <= terms@.len(),
    ensures
        (all_of(terms, row, n) == Some(true)) == each_is(terms@, row, n, true),
        (all_of(terms, row, n) == Some(false)) == one_is(terms@, row, n, false),
        (any_of(terms, row, n) == Some(true)) == one_is(terms@, row, n, true),
        (any_of(terms, row, n) == Some(false)) == each_is(terms@, row, n, false),
    decreases n,
{
    reveal(all_of);
    reveal(any_of);
    if n > 0 {
        connectives(terms, row, (n - 1) as nat);
        one_more(terms@, row, n, true);
        one_more(terms@, row, n, false);
    }
}

/// `filter` is not true of `row` where the id of `row` is `held`.
pub open spec fn rejects(filter: Filter, held: Value, row: spec_fn(Column) -> Value) -> bool {
    row(Column::Id) == held ==> truth(filter, row) != Some(true)
}

/// `filter` is true of no row whose id is `held`.
pub open spec fn rejects_id(filter: Filter, held: Value) -> bool {
    forall|row: spec_fn(Column) -> Value| #[trigger] rejects(filter, held, row)
}

pub open spec fn is_id(value: Value, id: Seq<u8>) -> bool { value matches Value::Id(own) && own@ == id }

pub open spec fn lists_id(values: Seq<Value>, id: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < values.len() && is_id(#[trigger] values[i], id)
}

/// `id` is among `ids`.
pub open spec fn lists(ids: Seq<&Vec<u8>>, id: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ids.len() && (#[trigger] ids[i])@ == id
}

/// `term` tests `_id` for equality or membership among ids alone.
pub open spec fn pins(term: Filter) -> bool {
    match term {
        Filter::Compare { column: Column::Id, op: Compare::Eq, value } => value is Id,
        Filter::In { column: Column::Id, values } => forall|i: int| 0 <= i < values@.len() ==> (#[trigger] values@[i]) is Id,
        _ => false,
    }
}

/// `id` is among the ids that a pinning `term` names.
pub open spec fn names(term: Filter, id: Seq<u8>) -> bool {
    match term {
        Filter::Compare { value, .. } => is_id(value, id),
        Filter::In { values, .. } => lists_id(values@, id),
        _ => false,
    }
}

/// A row that a filter selects has an id that each pinning term of its top conjunction names. So a guard may leave out
/// every other row (`Filter::pinned_ids`, `Predicate::pinned_keys`, `ErasedAddresses`).
pub proof fn a_selected_row_has_a_named_id(filter: Filter, row: spec_fn(Column) -> Value, id: Vec<u8>)
    requires truth(filter, row) == Some(true), row(Column::Id) == Value::Id(id),
    ensures
        pins(filter) ==> names(filter, id@),
        filter matches Filter::And(terms) ==> forall|i: int| 0 <= i < terms@.len() && pins(#[trigger] terms@[i])
            ==> names(terms@[i], id@),
{
    if pins(filter) { a_true_test_names_its_id(filter, row, id); }
    if let Filter::And(terms) = filter {
        assert(all_of(terms, row, terms@.len()) == Some(true)) by { reveal(truth); }
        connectives(terms, row, terms@.len());
        assert forall|i: int| 0 <= i < terms@.len() && pins(#[trigger] terms@[i]) implies names(terms@[i], id@) by {
            assert(truth(terms@[i], row) == Some(true));
            a_true_test_names_its_id(terms@[i], row, id);
        }
    }
}

proof fn a_true_test_names_its_id(term: Filter, row: spec_fn(Column) -> Value, id: Vec<u8>)
    requires pins(term), truth(term, row) == Some(true), row(Column::Id) == Value::Id(id),
    ensures names(term, id@),
{
    reveal(truth);
    match term {
        Filter::Compare { value, .. } => leaf::ties(row(Column::Id), value),
        Filter::In { values, .. } => {
            assert(holds_value(values@, row(Column::Id)));
            let i = choose|i: int| 0 <= i < values@.len()
                && leaf::order(row(Column::Id), #[trigger] values@[i]) == Ordering::Equal;
            leaf::ties(row(Column::Id), values@[i]);
            assert(is_id(values@[i], id@));
        }
        _ => {}
    }
}
}

/// What an erase leaves of a row, beside a predicate.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, PartialEq, Eq))]
pub(crate) enum Address {
    /// The key names no place and no id.
    Unreadable,
    /// `placed`: the predicate selects the place. `named`: the filter pins no id, or the id is among those it pins.
    At { placed: bool, named: bool },
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// `id` is among the ids that `filter` pins, or `filter` pins none.
pub open spec fn keeps_id(filter: Filter, id: Seq<u8>) -> bool {
    &&& pins(filter) ==> names(filter, id)
    &&& filter matches Filter::And(terms) ==> forall|i: int| 0 <= i < terms@.len() && pins(#[trigger] terms@[i])
        ==> names(terms@[i], id)
}

/// An erase of a row that the predicate selected is evidence for its guard: the address of the row is admitted.
pub(crate) proof fn a_lost_row_is_admitted(filter: Filter, row: spec_fn(Column) -> Value, id: Vec<u8>, keyed: bool)
    requires truth(filter, row) == Some(true), row(Column::Id) == Value::Id(id),
    ensures may_have_held(true, Address::At { placed: true, named: keeps_id(filter, id@) }, keyed),
{
    a_selected_row_has_a_named_id(filter, row, id);
}

/// A row at this address may have been in the selection.
pub(crate) open spec fn may_have_held(valid: bool, address: Address, keyed: bool) -> bool {
    valid && match address {
        Address::Unreadable => !keyed,
        Address::At { placed, named } => placed && named,
    }
}
}

/// Whether an erased address may lie in a guard's selection. `valid` says that the selection takes its valid slice, and
/// `keyed` that the selection is a closed set of keys. An unreadable key says nothing about where its row was, so it is
/// admitted unless the selection is such a set, whose keys are all readable.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == may_have_held(valid, address, keyed)))]
pub(super) fn may_hold(valid: bool, address: Address, keyed: bool) -> bool {
    match address {
        Address::Unreadable => valid && !keyed,
        Address::At { placed, named } => valid && placed && named,
    }
}

#[cfg(test)]
#[test]
fn only_a_closed_key_set_rules_out_an_unreadable_address_on_a_valid_slice() {
    let address = Address::Unreadable;
    assert!(may_hold(true, address, false));
    assert!(!may_hold(true, address, true));
    assert!(!may_hold(false, address, false));
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Filter {
    /// Whether some part of the filter selects places, which no row test decides.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        ensures out == selects_places(*self),
        decreases *self, 0nat,
    ))]
    pub fn contains_key_in(&self) -> bool {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { reveal(selects_places); }
        match self {
            Self::KeyIn { .. } => true,
            Self::And(terms) | Self::Or(terms) => any_key_in(terms),
            Self::Not(term) => term.contains_key_in(),
            Self::Compare { .. } | Self::In { .. } | Self::Prefix { .. } | Self::IsNull(_)
            | Self::Contains { .. } | Self::Keyset { .. } | Self::Spatial { .. } => false,
        }
    }
}

#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == keyed_prefix(*terms, terms@.len()),
    decreases *terms, 1nat,
))]
fn any_key_in(terms: &Vec<Filter>) -> bool {
    let mut at = 0usize;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(!keyed_prefix(*terms, 0)) by { reveal(keyed_prefix); } }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= terms@.len(),
            !keyed_prefix(*terms, at as nat),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if terms[at].contains_key_in() {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { keyed_term_is_present(*terms, at as int, terms@.len()); }
            return true;
        }
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(!keyed_prefix(*terms, at as nat + 1)) by { reveal(keyed_prefix); } }
        at += 1;
    }
    false
}

/// The ids that `term` names, where it pins `_id` to them.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures
        out is Some == pins(*term),
        out matches Some(ids) ==> forall|id: Seq<u8>| #[trigger] names(*term, id) == lists(ids@, id),
))]
pub(super) fn named_ids(term: &Filter) -> Option<Vec<&Vec<u8>>> {
    let mut ids: Vec<&Vec<u8>> = Vec::new();
    match term {
        Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id) } => {
            ids.push(id);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert(ids@[0]@ == id@);
                assert forall|other: Seq<u8>| #[trigger] names(*term, other) == lists(ids@, other) by {
                    if names(*term, other) { assert(ids@[0]@ == other); }
                }
            }
            Some(ids)
        }
        Filter::In { column: Column::Id, values } => {
            let mut at = 0usize;
            #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
                invariant
                    *term == (Filter::In { column: Column::Id, values: *values }),
                    at <= values@.len(),
                    ids@.len() == at,
                    forall|i: int| 0 <= i < at ==> is_id(#[trigger] values@[i], ids@[i]@),
                decreases values@.len() - at,
            ))]
            while at < values.len() {
                match &values[at] {
                    Value::Id(id) => ids.push(id),
                    _ => {
                        #[cfg(all(verus_keep_ghost, typed_area))]
                        proof! { assert(!(values@[at as int] is Id)); }
                        return None;
                    }
                }
                at += 1;
            }
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|id: Seq<u8>| #[trigger] names(*term, id) == lists(ids@, id) by {
                    if names(*term, id) {
                        let i = choose|i: int| 0 <= i < values@.len() && is_id(#[trigger] values@[i], id);
                        assert(ids@[i]@ == id);
                    }
                    if lists(ids@, id) {
                        let i = choose|i: int| 0 <= i < ids@.len() && (#[trigger] ids@[i])@ == id;
                        assert(is_id(values@[i], id));
                    }
                }
            }
            Some(ids)
        }
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == null(*value)))]
pub fn is_null(value: &Value) -> bool {
    match value {
        Value::Null => true,
        _ => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == holds_null(values@)))]
pub fn any_null(values: &[Value]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= values@.len(),
            forall|i: int| 0 <= i < at ==> !null(#[trigger] values@[i]),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        if is_null(&values[at]) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(null(values@[at as int])); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether a membership in `values` is known to be `want`. It looks for a null only where no value matched.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (membership(holds_null(values@), present, matched) == Some(want)),
))]
fn within(present: bool, matched: bool, values: &[Value], want: bool) -> bool {
    present && matched == want && (matched || !any_null(values))
}

/// What the reader shows for `column`.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row) ==> out.held() == row(*column),
))]
fn shown<V: Cell, R: Fn(&Column) -> V>(read: &R, column: &Column) -> V {
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        let row = choose|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row);
        assert(shows::<V, R>(*read, row));
    }
    let out = read(column);
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(read.ensures((column,), out)); }
    out
}

/// Where the row that `read` shows is beside `key`. It reads no column after the one that decides.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row) ==> out == placed(order@, *key, row),
))]
fn position<V: Cell, R: Fn(&Column) -> V>(order: &[OrderKey], key: &Keyset, read: &R) -> Ordering {
    let (keys, given) = (order.len(), key.0.len());
    let both = if keys < given { keys } else { given };
    let step = {
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(said =>
            requires i < order@.len(), i < key.0@.len(),
            ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
                ==> said == beside_key(order@, key.0@, row)(i as int),
        ))]
        |i: usize| -> (Ordering, bool) {
            let cell = shown(read, &order[i].column);
            (leaf::compare(cell.value(), &key.0[i]), order[i].descending)
        }
    };
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
            implies answers(step, both as int, beside_key(order@, key.0@, row)) by {}
        assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row) implies placed(order@, *key, row) == ({
            let said = settled(beside_key(order@, key.0@, row), both as int);
            if said != Ordering::Equal {
                said
            } else if given <= keys {
                Ordering::Greater
            } else {
                by_length(leaf::order(row(Column::Id), key.0@[keys as int]), keys + 1, given as int)
            }
        }) by {
            let steps = beside_key(order@, key.0@, row);
            if given > keys {
                assert(settled(steps, keys + 1) == refined(settled(steps, keys as int), steps(keys as int).0, steps(keys as int).1))
                    by { reveal(settled); }
            }
        }
    }
    match settle(both, step) {
        // The row has one value more than the order has keys, its id.
        Ordering::Equal => if given <= keys {
            Ordering::Greater
        } else {
            let cell = shown(read, &Column::Id);
            match leaf::compare(cell.value(), &key.0[keys]) {
                Ordering::Equal => if given - keys == 1 { Ordering::Equal } else { Ordering::Less },
                decided => decided,
            }
        },
        decided => decided,
    }
}

/// Whether every term is known to be `want`.
// The contract speaks of the vector, whose terms are smaller than the vector itself.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
        ==> out == each_is(terms@, row, terms@.len(), want),
    decreases *terms, 1nat,
))]
fn each<V: Cell, R: Fn(&Column) -> V>(terms: &Vec<Filter>, read: &R, want: bool) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= terms@.len(),
            steady::<V, R>(*read),
            forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
                ==> each_is(terms@, row, at as nat, want),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if !decided(&terms[at], read, want) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
                    implies !each_is(terms@, row, terms@.len(), want) by { assert(truth(terms@[at as int], row) != Some(want)); }
            }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether some term is known to be `want`.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
        ==> out == one_is(terms@, row, terms@.len(), want),
    decreases *terms, 1nat,
))]
fn one<V: Cell, R: Fn(&Column) -> V>(terms: &Vec<Filter>, read: &R, want: bool) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= terms@.len(),
            steady::<V, R>(*read),
            forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
                ==> !one_is(terms@, row, at as nat, want),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if decided(&terms[at], read, want) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
                    implies one_is(terms@, row, terms@.len(), want) by { assert(truth(terms@[at as int], row) == Some(want)); }
            }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether the order of `left` and `right` is known to pass `op`, or known to fail it.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (!null(*left) && !null(*right) && admits(op, leaf::order(*left, *right)) == want),
))]
fn compared(left: &Value, op: Compare, right: &Value, want: bool) -> bool {
    !is_null(left) && !is_null(right) && holds(op, leaf::compare(left, right)) == want
}

/// Whether `value` is one of `values` in the canonical order.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == holds_value(values@, *value)))]
fn one_ties(values: &[Value], value: &Value) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= values@.len(),
            forall|i: int| 0 <= i < at ==> leaf::order(*value, #[trigger] values@[i]) != Ordering::Equal,
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        if matches!(leaf::compare(value, &values[at]), Ordering::Equal) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(leaf::order(*value, values@[at as int]) == Ordering::Equal); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether `left` is known to be among `values`, or known not to be.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (membership(holds_null(values@), !null(*left), holds_value(values@, *left)) == Some(want)),
))]
fn listed(left: &Value, values: &[Value], want: bool) -> bool {
    within(!is_null(left), one_ties(values, left), values, want)
}

/// Whether `prefix` begins `value` (`prefixed`).
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == prefixed(*value, *prefix)))]
fn starts_with(value: &Value, prefix: &Value) -> bool {
    match (value, prefix) {
        (Value::Utf8(text), Value::Utf8(prefix)) => leaf::text_begins(text.as_str(), prefix.as_str()),
        (Value::Binary(bytes), Value::Binary(prefix)) => byte_match::bytes_begin(bytes.as_slice(), prefix.as_slice()),
        (Value::Id(id), Value::Binary(prefix)) => byte_match::bytes_begin(id.as_slice(), prefix.as_slice()),
        _ => false,
    }
}

/// Whether `left` is known to begin with `prefix`, or known not to.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out == (!null(*left) && !null(*prefix) && prefixed(*left, *prefix) == want),
))]
fn begun(left: &Value, prefix: &Value, want: bool) -> bool {
    !is_null(left) && !is_null(prefix) && starts_with(left, prefix) == want
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
proof fn and_holds(terms: Vec<Filter>, row: spec_fn(Column) -> Value, want: bool, out: bool)
    requires
        want ==> out == each_is(terms@, row, terms@.len(), true),
        !want ==> out == one_is(terms@, row, terms@.len(), false),
    ensures
        out == (all_of(terms, row, terms@.len()) == Some(want)),
{
    connectives(terms, row, terms@.len());
}
}

/// Whether the conjunction of `terms` is known to be `want`.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
        ==> out == (all_of(*terms, row, terms@.len()) == Some(want)),
    decreases *terms, 2nat,
))]
fn decided_and<V: Cell, R: Fn(&Column) -> V>(terms: &Vec<Filter>, read: &R, want: bool) -> bool {
    let out = if want { each(terms, read, true) } else { one(terms, read, false) };
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row) implies
            out == (all_of(*terms, row, terms@.len()) == Some(want)) by {
            and_holds(*terms, row, want, out);
        }
    }
    out
}

/// Whether the truth of `filter` over the row that `read` shows is known to be `want`. An unknown truth is neither, so
/// `Not` asks its term for the other value.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
        ==> out == (truth(*filter, row) == Some(want)),
    decreases *filter, 0nat,
))]
fn decided<V: Cell, R: Fn(&Column) -> V>(filter: &Filter, read: &R, want: bool) -> bool {
    match filter {
        Filter::Compare { column, op, value } => {
            let cell = shown(read, column);
            compared(cell.value(), *op, value, want)
        }
        Filter::In { column, values } => {
            let cell = shown(read, column);
            listed(cell.value(), values.as_slice(), want)
        }
        Filter::Prefix { column, prefix } => {
            let cell = shown(read, column);
            begun(cell.value(), prefix, want)
        }
        Filter::IsNull(column) => {
            let cell = shown(read, column);
            is_null(cell.value()) == want
        }
        Filter::Spatial { column, area } => {
            let cell = shown(read, &leaf::field(column));
            !is_null(cell.value()) && match cell.spatial(area) {
                Some(hit) => hit == want,
                None => false,
            }
        }
        Filter::Contains { column, value } => {
            let cell = shown(read, column);
            match cell.value() {
                Value::Null => false,
                Value::List(items) => listed(value, items.as_slice(), want),
                _ => !is_null(value) && !want,
            }
        }
        Filter::Keyset { order, key, side } => {
            let after = matches!(position(order.as_slice(), key, read), Ordering::Greater);
            want == match side {
                KeysetSide::After => after,
                KeysetSide::Through => !after,
            }
        }
        Filter::And(terms) => decided_and(terms, read, want),
        Filter::Or(terms) => {
            let out = if want { one(terms, read, true) } else { each(terms, read, false) };
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row) implies
                    out == (truth(*filter, row) == Some(want)) by {
                    connectives(*terms, row, terms@.len());
                }
            }
            out
        }
        Filter::Not(term) => decided(term, read, !want),
        Filter::KeyIn { .. } => false,
    }
}

/// Whether `filter` keeps the row that `read` shows: only where it is true of the row. A filter that is false of the row, or
/// unknown, does not keep it.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires steady::<V, R>(*read),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] shows::<V, R>(*read, row)
        ==> out == (truth(*filter, row) == Some(true)),
))]
pub(super) fn selected<V: Cell, R: Fn(&Column) -> V>(filter: &Filter, read: &R) -> bool { decided(filter, read, true) }

/// Whether every term may be true of a row whose id is `held`.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures !out ==> exists|i: int| 0 <= i < terms@.len() && #[trigger] rejects_id(terms@[i], *held),
    decreases *terms, 1nat,
))]
fn each_may(terms: &Vec<Filter>, held: &Value) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant at <= terms@.len(),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if !may_select(&terms[at], held) {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! { assert(rejects_id(terms@[at as int], *held)); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether some term may be true of a row whose id is `held`.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures !out ==> forall|i: int| 0 <= i < terms@.len() ==> #[trigger] rejects_id(terms@[i], *held),
    decreases *terms, 1nat,
))]
fn one_may(terms: &Vec<Filter>, held: &Value) -> bool {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= terms@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] rejects_id(terms@[i], *held),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if may_select(&terms[at], held) { return true; }
        at += 1;
    }
    false
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
proof fn and_rejects_id(terms: Vec<Filter>, held: Value, i: int)
    requires 0 <= i < terms@.len(), rejects_id(terms@[i], held),
    ensures rejects_id(Filter::And(terms), held),
{
    assert forall|row: spec_fn(Column) -> Value| #[trigger] rejects(Filter::And(terms), held, row) by {
        connectives(terms, row, terms@.len());
        assert(rejects(terms@[i], held, row));
    }
}

proof fn or_rejects_id(terms: Vec<Filter>, held: Value)
    requires forall|i: int| 0 <= i < terms@.len() ==> #[trigger] rejects_id(terms@[i], held),
    ensures rejects_id(Filter::Or(terms), held),
{
    assert forall|row: spec_fn(Column) -> Value| #[trigger] rejects(Filter::Or(terms), held, row) by {
        connectives(terms, row, terms@.len());
        if truth(Filter::Or(terms), row) == Some(true) {
            let i = choose|i: int| 0 <= i < terms@.len() && truth(#[trigger] terms@[i], row) == Some(true);
            assert(rejects_id(terms@[i], held));
            assert(rejects(terms@[i], held, row));
        }
    }
}
}

/// Whether `filter` may be true of a row whose id is `held`, whatever its other columns hold. A filter that may not be
/// true selects no image of that row.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures !out ==> rejects_id(*filter, *held),
    decreases *filter, 0nat,
))]
pub(super) fn may_select(filter: &Filter, held: &Value) -> bool {
    match filter {
        Filter::Compare { column: Column::Id, op, value } => compared(held, *op, value, true),
        Filter::In { column: Column::Id, values } => listed(held, values.as_slice(), true),
        Filter::Prefix { column: Column::Id, prefix } => begun(held, prefix, true),
        Filter::IsNull(Column::Id) => is_null(held),
        Filter::And(terms) => {
            let may = each_may(terms, held);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                if !may {
                    let i = choose|i: int| 0 <= i < terms@.len() && #[trigger] rejects_id(terms@[i], *held);
                    and_rejects_id(*terms, *held, i);
                }
            }
            may
        }
        Filter::Or(terms) => {
            let may = one_may(terms, held);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                if !may { or_rejects_id(*terms, *held); }
            }
            may
        }
        // A term that may be true does not disprove its negation, and the id decides no other test.
        Filter::Not(_) | Filter::Compare { .. } | Filter::In { .. } | Filter::Prefix { .. } | Filter::IsNull(_)
        | Filter::Contains { .. } | Filter::Spatial { .. } | Filter::Keyset { .. } | Filter::KeyIn { .. } => true,
    }
}
