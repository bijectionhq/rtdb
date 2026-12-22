//! The parts of a filter's meaning that `meaning.rs` takes as given.
//!
//! The Verus area `filter_meaning` replaces this file with a specification of the same functions. So the proof takes from
//! production that a reader shows one value for a column however often it is asked, that `==` on values is a tie of their
//! canonical order, that a tie is mutual, that a null ties with a null alone and two ids
//! only where they are the same bytes, and what the order, a prefix and a keyset
//! position are.

use std::{borrow::Borrow, cmp::Ordering};

use super::{Column, Keyset, OrderKey};
use crate::model::Value;

/// What a reader returns for a column.
pub trait Cell {
    fn value(&self) -> &Value;
}

impl<V: Borrow<Value>> Cell for V {
    fn value(&self) -> &Value { self.borrow() }
}

pub(super) fn read<V: Cell, R: Fn(&Column) -> V>(read: &R, column: &Column) -> V { read(column) }

/// The canonical order of values.
pub(super) fn compare(left: &Value, right: &Value) -> Ordering { left.cmp(right) }

pub(super) fn contains(values: &[Value], value: &Value) -> bool { values.contains(value) }

/// A text begins a text, and bytes begin bytes or an id. Nothing else has a prefix.
pub(super) fn starts_with(value: &Value, prefix: &Value) -> bool {
    match (value, prefix) {
        (Value::Utf8(text), Value::Utf8(prefix)) => text.starts_with(prefix.as_str()),
        (Value::Binary(bytes) | Value::Id(bytes), Value::Binary(prefix)) => bytes.starts_with(prefix),
        _ => false,
    }
}

/// Where the row that `read` shows is beside `key`. It reads no column after the one that decides.
pub(super) fn position<V: Cell, R: Fn(&Column) -> V>(order: &[OrderKey], key: &Keyset, read: &R) -> Ordering {
    Keyset::compare_values(order, order.len() + 1, |index| {
        Shown(read(order.get(index).map_or(&Column::Id, |key| &key.column)))
    }, key)
}

struct Shown<V>(V);

impl<V: Cell> Borrow<Value> for Shown<V> {
    fn borrow(&self) -> &Value { self.0.value() }
}
