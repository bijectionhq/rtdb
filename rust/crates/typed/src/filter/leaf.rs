//! A reader's value, its canonical order and the standard library's text prefix test.
//! The Verus area `filter_meaning` supplies these contracts and mounts the byte predicates directly.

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

pub(super) fn text_begins(text: &str, prefix: &str) -> bool { text.starts_with(prefix) }
