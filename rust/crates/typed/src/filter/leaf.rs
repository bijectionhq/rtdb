//! The parts of a filter's meaning that `meaning.rs` takes from the library: the value behind a reader's answer, and whether
//! texts and bytes begin or equal each other. The Verus area `filter_meaning` replaces this file with a specification of the
//! same functions.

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

pub(super) fn bytes_begin(bytes: &[u8], prefix: &[u8]) -> bool { bytes.starts_with(prefix) }

pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool { left == right }
