//! Column selection and schema reuse during projection and scan pruning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn selected<T>(column: T, keep: bool) -> Option<T> {
    if keep { Some(column) } else { None }
}

pub open spec fn unchanged(values: bool, nulls: bool) -> bool {
    values && nulls
}

pub open spec fn witness<T>(needed: bool, first: Option<T>) -> Option<T> {
    if !needed { None } else { first }
}

pub open spec fn same_width(kept: usize, original: usize) -> bool {
    kept == original
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(plan, same_schema),
))]
pub(crate) fn checked_plan<T>(plan: T, same_schema: bool) -> Option<T> {
    if same_schema { Some(plan) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(id, asked),
))]
pub(crate) fn input_column<T>(id: T, asked: bool) -> Option<T> {
    if asked { Some(id) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == witness(needed, first),
))]
pub(crate) fn row_witness<T>(needed: bool, first: Option<T>) -> Option<T> {
    if needed { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(expression, stays),
))]
pub(crate) fn projection_output<T>(expression: T, stays: bool) -> Option<T> {
    if stays { Some(expression) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_width(kept, original),
))]
pub(crate) fn reuse_projection(kept: usize, original: usize) -> bool {
    original == kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unchanged(values, nulls),
))]
pub(crate) fn reuse_scan(values: bool, nulls: bool) -> bool {
    nulls && values
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match ordinal {
        Some(number) => seq![element, number],
        None => seq![element],
    },
))]
pub(crate) fn unnest_fields<T>(element: T, ordinal: Option<T>) -> Vec<T> {
    let mut fields = Vec::new();
    fields.push(element);
    if let Some(number) = ordinal {
        fields.push(number);
    }
    fields
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match rewritten { Some(next) => next, None => original },
))]
pub(crate) fn with_child<T>(original: T, rewritten: Option<T>) -> T {
    match rewritten { Some(next) => next, None => original }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if needed != present || (needed && prior == usize::MAX) { None }
        else if needed { Some((prior + 1) as usize) } else { Some(prior) },
))]
pub(super) fn matched_field(prior: usize, needed: bool, present: bool) -> Option<usize> {
    if needed != present { return None; }
    if needed { prior.checked_add(1) } else { Some(prior) }
}
