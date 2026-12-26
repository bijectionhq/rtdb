//! The tests of a filter over one column of a page.
//!
//! A kernel answers for each row what `meaning.rs` answers for the row alone, in the canonical order of values, or it
//! refuses. Where the cells and the value have one type, Arrow compares the whole column, and [`one_order`] says that its
//! order is the canonical one. Every other pair of numbers, a float and a valid start go cell by cell through the canonical
//! order. `cells.rs` reads the arrays. The Verus area is `filter_meaning`.

#![allow(unexpected_cfgs)]

use crate::filter::{Column, Compare};
use crate::model::{F64, Value};
use crate::seek::term::holds;
use super::cells::{self, Cells, Units};
use super::{byte_match, leaf, meaning::is_null};

pub(super) use super::cells::{Mask, Page, Result, both, either, filled, flipped, settled, unsupported};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
pub use super::cells::{row, rows};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::cells::{by_library, like, pairs, tells};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::meaning::{contained, holds_null, holds_value, null, prefixed};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{alike::integers_are_decimals, seek::term::admits};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::decimal_order::ten_to;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// LAW: the order in which Arrow compares two cells of one type and scale is the canonical order of the two values.
proof fn one_order(own: Value, right: Value)
    requires like(own, right),
    ensures leaf::order(own, right) == by_library(own, right),
{
    match (own, right) {
        (Value::Int64(a), Value::Int64(b)) => integers_are_decimals(a, b),
        (Value::Decimal { unscaled: a, .. }, Value::Decimal { unscaled: b, .. }) => {
            assert(ten_to(0) == 1);
            assert(b * ten_to(0) == b) by (nonlinear_arith) requires ten_to(0) == 1;
        }
        _ => {}
    }
}

/// The cells are compared with a value one by one.
pub open spec fn numbered(cells: Cells) -> bool {
    cells is Integers || cells is Decimals || cells is Floats || cells is Starts
}

/// The cells are texts or bytes, and `prefix` can begin them.
pub open spec fn lettered(cells: Cells, prefix: Value) -> bool {
    match cells {
        Cells::Texts(_) => prefix is Utf8,
        Cells::Bytes(_) => prefix is Binary,
        Cells::Ids(_) => prefix is Binary,
        _ => false,
    }
}

/// The members that a row lists are its units, so one of them has these bytes exactly where the row's list holds the value.
proof fn a_row_holds_what_it_lists(units: Units, items: Seq<Value>, at: int, unit: Vec<u8>)
    requires units.shows(items, at),
    ensures
        !holds_null(items),
        units.holds(at, unit@) == holds_value(items, Value::Binary(unit)),
{
    let start = units.spans@[at].0 as int;
    let value = Value::Binary(unit);
    if holds_null(items) {
        let i = choose|i: int| 0 <= i < items.len() && null(#[trigger] items[i]);
        assert(units.shows_one(items, start, i));
    }
    if units.holds(at, unit@) {
        let k = choose|k: int| start <= k < units.spans@[at].1 && #[trigger] units.is(k, unit@);
        assert(units.shows_one(items, start, k - start));
        assert(leaf::order(value, items[k - start]) == Ordering::Equal);
    }
    if holds_value(items, value) {
        let i = choose|i: int| 0 <= i < items.len() && leaf::order(value, #[trigger] items[i]) == Ordering::Equal;
        assert(units.shows_one(items, start, i));
        assert(units.is(start + i, unit@));
    }
}

}

/// The rows that hold a value for `column`. A row has no value for a column that the batch lacks.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out.bits() == Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column))),
))]
pub(super) fn present(page: &Page<'_>, column: &Column) -> Mask {
    let out = match column {
        // A row always has these. `_valid_from` is null on the wire for `ValidTime::ALWAYS`, which starts at `i64::MIN`.
        Column::Id | Column::Units | Column::ValidFrom => filled(page, true),
        _ => match cells::valid(page, column) {
            Some(valid) => valid,
            None => filled(page, false),
        },
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out.bits() =~= Seq::new(rows(*page), |i: int| !null(row(*page, i)(*column)))); }
    out
}

/// Whether the cells and `value` have one type and scale, so that Arrow compares them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == pairs(*cells, *value)))]
fn paired(cells: &Cells<'_>, value: &Value) -> bool {
    match (cells, value) {
        (Cells::Flags(_), Value::Bool(_)) => true,
        (Cells::Integers(_), Value::Int64(_)) => true,
        (Cells::Decimals { scale, .. }, Value::Decimal { scale: given, .. }) => *scale == *given,
        (Cells::Texts(_), Value::Utf8(_)) => true,
        (Cells::Bytes(_), Value::Binary(_)) => true,
        (Cells::Ids(_), Value::Id(_)) => true,
        (Cells::Instants(_), Value::Timestamp(_)) => true,
        _ => false,
    }
}

/// Whether the canonical order compares the cells with `value` one by one: two exact numbers of different types or scales, two
/// floats, whose order in Arrow is another one, and a valid start, whose null is an instant.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out ==> numbered(*cells) && !null(*value)))]
fn counted(cells: &Cells<'_>, value: &Value) -> bool {
    match (cells, value) {
        (Cells::Integers(_), Value::Decimal { .. }) => true,
        (Cells::Decimals { .. }, Value::Int64(_)) => true,
        (Cells::Decimals { .. }, Value::Decimal { .. }) => true,
        (Cells::Floats(_), Value::Float64(_)) => true,
        (Cells::Starts(_), Value::Timestamp(_)) => true,
        _ => false,
    }
}

/// The value of one cell among numbers.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires at < cells.count(), numbered(*cells),
    ensures out == cells.at(at as int),
))]
fn number(cells: &Cells<'_>, at: usize) -> Value {
    match cells {
        Cells::Integers(own) => match cells::read(*own, at) { Some(number) => Value::Int64(number), None => Value::Null },
        Cells::Decimals { own, scale, .. } => match cells::read(*own, at) {
            Some(unscaled) => Value::Decimal { scale: *scale, unscaled },
            None => Value::Null,
        },
        Cells::Floats(own) => match cells::read(*own, at) { Some(float) => Value::Float64(F64(float)), None => Value::Null },
        Cells::Starts(own) => match cells::read(*own, at) {
            Some(start) => Value::Timestamp(start),
            None => Value::Timestamp(i64::MIN),
        },
        _ => Value::Null,
    }
}

/// The rows whose value for `column` compares so with `value`, which is not null.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires !null(*value),
    ensures out matches Ok(mask) ==> mask.bits() == Seq::new(rows(*page), |i: int|
        !null(row(*page, i)(*column)) && admits(op, leaf::order(row(*page, i)(*column), *value))),
))]
pub(super) fn compare(page: &Page<'_>, column: &Column, op: Compare, value: &Value) -> Result<Mask> {
    let held = cells::of(page, column)?;
    if paired(&held, value) {
        let known = cells::compared(op, &held, value)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] known.bits()[i]
                == (!null(row(*page, i)(*column)) && admits(op, leaf::order(row(*page, i)(*column), *value))) by {
                assert(held.at(i) == row(*page, i)(*column));
                if !null(held.at(i)) { one_order(held.at(i), *value); }
            }
            assert(known.bits() =~= Seq::new(rows(*page), |i: int|
                !null(row(*page, i)(*column)) && admits(op, leaf::order(row(*page, i)(*column), *value))));
        }
        return Ok(known);
    }
    if !counted(&held, value) { return Err(unsupported()); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost meaning = |i: int| !null(held.at(i)) && admits(op, leaf::order(held.at(i), *value));
        let ghost count = held.count();
    }
    let test = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(said =>
            requires at < count,
            ensures said == meaning(at as int),
        ))]
        |at: usize| -> bool {
            let own = number(&held, at);
            !is_null(&own) && holds(op, leaf::compare(&own, value))
        }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(tells(test, rows(*page), meaning)); }
    let mask = cells::marked(page, test);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] mask.bits()[i]
            == (!null(row(*page, i)(*column)) && admits(op, leaf::order(row(*page, i)(*column), *value))) by {
            assert(held.at(i) == row(*page, i)(*column));
        }
        assert(mask.bits() =~= Seq::new(rows(*page), |i: int|
            !null(row(*page, i)(*column)) && admits(op, leaf::order(row(*page, i)(*column), *value))));
    }
    Ok(mask)
}

/// Whether `prefix` can begin the cells.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == lettered(*cells, *prefix)))]
fn beginnable(cells: &Cells<'_>, prefix: &Value) -> bool {
    match (cells, prefix) {
        (Cells::Texts(_), Value::Utf8(_)) => true,
        (Cells::Bytes(_), Value::Binary(_)) => true,
        (Cells::Ids(_), Value::Binary(_)) => true,
        _ => false,
    }
}

/// Whether one cell begins with `prefix`, and nothing for a null.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires at < cells.count(), lettered(*cells, *prefix),
    ensures out == if null(cells.at(at as int)) { None } else { Some(prefixed(cells.at(at as int), *prefix)) },
))]
fn beginning(cells: &Cells<'_>, at: usize, prefix: &Value) -> Option<bool> {
    match (cells, prefix) {
        (Cells::Texts(own), Value::Utf8(prefix)) => match cells::text(*own, at) {
            Some(text) => Some(leaf::text_begins(text, prefix.as_str())),
            None => None,
        },
        (Cells::Bytes(own), Value::Binary(prefix)) => match cells::bytes(*own, at) {
            Some(bytes) => Some(byte_match::bytes_begin(bytes, prefix.as_slice())),
            None => None,
        },
        (Cells::Ids(own), Value::Binary(prefix)) => match cells::bytes(*own, at) {
            Some(id) => Some(byte_match::bytes_begin(id, prefix.as_slice())),
            None => None,
        },
        _ => None,
    }
}

/// The rows that have a value for `column` which begins with `prefix`, or which does not.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Ok(mask) ==> !null(*prefix) && mask.bits() == Seq::new(rows(*page), |i: int|
        !null(row(*page, i)(*column)) && prefixed(row(*page, i)(*column), *prefix) == want),
))]
pub(super) fn starts_with(page: &Page<'_>, column: &Column, prefix: &Value, want: bool) -> Result<Mask> {
    let held = cells::of(page, column)?;
    if !beginnable(&held, prefix) { return Err(unsupported()); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost meaning = |i: int| !null(held.at(i)) && prefixed(held.at(i), *prefix) == want;
        let ghost count = held.count();
    }
    let test = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(said =>
            requires at < count,
            ensures said == meaning(at as int),
        ))]
        |at: usize| -> bool {
            match beginning(&held, at, prefix) { Some(begins) => begins == want, None => false }
        }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(tells(test, rows(*page), meaning)); }
    let mask = cells::marked(page, test);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] mask.bits()[i]
            == (!null(row(*page, i)(*column)) && prefixed(row(*page, i)(*column), *prefix) == want) by {
            assert(held.at(i) == row(*page, i)(*column));
        }
        assert(mask.bits() =~= Seq::new(rows(*page), |i: int|
            !null(row(*page, i)(*column)) && prefixed(row(*page, i)(*column), *prefix) == want));
    }
    Ok(mask)
}

/// Whether the units of a row hold `unit`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires units.well(), at < units.spans@.len(),
    ensures out == units.holds(at as int, unit@),
))]
fn lists(units: &Units<'_>, at: usize, unit: &[u8]) -> bool {
    let (start, end) = cells::span(units, at);
    let mut i = start;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            units.well(),
            at < units.spans@.len(),
            (start, end) == units.spans@[at as int],
            start <= i,
            forall|k: int| start <= k < i ==> !#[trigger] units.is(k, unit@),
        decreases end - i,
    ))]
    while i < end {
        if let Some(own) = cells::member(units, i) {
            if byte_match::same_bytes(own, unit) {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(units.is(i as int, unit@)); }
                return true;
            }
        }
        i += 1;
    }
    false
}

/// The rows whose list for `column` is known to hold `value`, or known not to. Only `_units` is read here.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out matches Ok(mask) ==> mask.bits() == Seq::new(rows(*page), |i: int|
        contained(row(*page, i)(*column), *value) == Some(want)),
))]
pub(super) fn contains(page: &Page<'_>, column: &Column, value: &Value, want: bool) -> Result<Mask> {
    let unit = match (column, value) {
        (Column::Units, Value::Binary(unit)) => unit,
        _ => return Err(unsupported()),
    };
    let units = cells::units(page)?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost meaning = |i: int| units.holds(i, unit@) == want; }
    let test = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(said =>
            requires at < units.spans@.len(),
            ensures said == meaning(at as int),
        ))]
        |at: usize| -> bool { lists(&units, at, unit.as_slice()) == want }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(tells(test, rows(*page), meaning)); }
    let mask = cells::marked(page, test);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|i: int| 0 <= i < rows(*page) implies #[trigger] mask.bits()[i]
            == (contained(row(*page, i)(*column), *value) == Some(want)) by {
            a_row_holds_what_it_lists(units, cells::units_of(*page, i)@, i, *unit);
        }
        assert(mask.bits() =~= Seq::new(rows(*page), |i: int| contained(row(*page, i)(*column), *value) == Some(want)));
    }
    Ok(mask)
}
