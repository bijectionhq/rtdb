//! Schema and read parameters shared by the exhaustive page-operator cases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Field { Body, Number, Unindexed }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Index { Text, Ordered }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn textual(field: Field) -> bool {
    field is Body
}

pub(crate) open spec fn indexed_by(index: Index) -> Field {
    match index { Index::Text => Field::Body, Index::Ordered => Field::Number }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == textual(field),
))]
pub(super) fn is_text(field: Field) -> bool {
    match field { Field::Body => true, Field::Number | Field::Unindexed => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == indexed_by(index),
))]
pub(super) fn index_column(index: Index) -> Field {
    match index { Index::Ordered => Field::Number, Index::Text => Field::Body }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Field::Unindexed,
))]
pub(super) fn scalar_group() -> Field {
    Field::Unindexed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out.0 && out.1,
))]
pub(super) fn table_modes() -> (bool, bool) {
    (false, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 10,
))]
pub(super) fn page_limit() -> u32 {
    10
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (indexed_by(Index::Ordered), 0i64),
))]
pub(super) fn count_predicate() -> (Field, i64) {
    (index_column(Index::Ordered), 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match selected { Ok(value) => Some(value), Err(_) => None },
))]
pub(super) fn selection<T, E>(selected: Result<T, E>) -> Option<T> {
    match selected { Ok(operator) => Some(operator), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_spatial == Some(true)),
))]
pub(super) fn spatial_filter(has_spatial: Option<bool>) -> bool {
    match has_spatial { Some(spatial) => spatial, None => false }
}
