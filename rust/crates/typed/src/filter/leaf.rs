//! The parts of a filter's meaning that `meaning.rs` takes as given.
//!
//! The Verus area `filter_meaning` replaces this file with a specification of the same functions. So the proof takes from
//! production what the order of two values of one rank is, and what a prefix is. That two ids tie only where they are the same
//! bytes is a law of the area `typed_value_order`.

use std::{borrow::Borrow, cmp::Ordering};

use crate::{model::Value, query::tuple_expr::compare_values};

/// What a reader returns for a column.
pub trait Cell {
    fn value(&self) -> &Value;
}

impl<V: Borrow<Value>> Cell for V {
    fn value(&self) -> &Value { self.borrow() }
}

/// The canonical order of values, which a predicate between two tables and the keys of an ordered index follow too.
pub(super) fn compare(left: &Value, right: &Value) -> Ordering { compare_values(left, right) }

/// A text begins a text, and bytes begin bytes or an id. Nothing else has a prefix.
pub(super) fn starts_with(value: &Value, prefix: &Value) -> bool {
    match (value, prefix) {
        (Value::Utf8(text), Value::Utf8(prefix)) => text.starts_with(prefix.as_str()),
        (Value::Binary(bytes) | Value::Id(bytes), Value::Binary(prefix)) => bytes.starts_with(prefix),
        _ => false,
    }
}
