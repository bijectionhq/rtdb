//! When a statement runs once over its whole page of arguments, and what that run charges.
//!
//! The batched run writes what the row-by-row run would write, or it writes nothing and leaves the statement to that run.
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `total` where a `usize` holds it, and none otherwise.
pub open spec fn charged(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes == total,
        None => total > usize::MAX,
    }
}

/// Every row of a column is null, or none is.
pub open spec fn one_kind(nulls: usize, rows: usize) -> bool {
    nulls == 0 || nulls == rows
}

/// A later batch is null where the first one is.
pub open spec fn kind_kept(initial: usize, nulls: usize, rows: usize) -> bool {
    (initial == 0 ==> nulls == 0) && (initial != 0 ==> nulls == rows)
}

}

/// A page of one row gains nothing by a batch. A nested field, or one that its execution type changes, is bound by row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (rows > 1 && plain_fields && same_types)))]
pub(crate) fn batches_page(rows: usize, plain_fields: bool, same_types: bool) -> bool {
    rows > 1 && plain_fields && same_types
}

/// The batch replaces every parameter by a column of the page, so the plan has to take them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && parameters == columns)))]
pub(crate) fn takes_columns(same_database: bool, parameters: usize, columns: usize) -> bool {
    same_database && parameters == columns
}

/// The first column id that no field of the plan has, where the plan is row-local and an id is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(column) ==> maximum is Some && column == maximum->Some_0 + 1,
    out is None <==> (maximum is None || maximum == Some(u32::MAX)),
))]
pub(crate) fn argument_column(maximum: Option<u32>) -> Option<u32> {
    match maximum {
        Some(highest) => highest.checked_add(1),
        None => None,
    }
}

/// The higher of two column ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= one, out >= other, out == one || out == other,
))]
pub(crate) fn higher(one: u32, other: u32) -> u32 {
    if one >= other { one } else { other }
}

/// Whether a plan node answers each argument row by itself. `values` is the number of rows of a list of values, and
/// `passes` says that the node only reshapes or filters the rows of its input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!changes && (values == Some(1usize) || (values is None && passes))),
))]
pub(crate) fn is_row_local(values: Option<usize>, passes: bool, changes: bool) -> bool {
    let alone = match values {
        Some(rows) => rows == 1,
        None => passes,
    };
    alone && !changes
}

/// What the parameter charges beside the page's own buffers: the plan's translation of the schema and the two offsets of the
/// list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * offset <= usize::MAX,
    ensures charged(out, schema + 2 * offset),
))]
pub(crate) fn parameter_bytes(schema: usize, offset: usize) -> Option<usize> {
    schema.checked_add(2 * offset)
}

/// The row-by-row run declares a column differently for a null and for a value, so a column that holds both is left to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_kind(nulls, rows)))]
pub(crate) fn has_one_kind(nulls: usize, rows: usize) -> bool {
    nulls == 0 || nulls == rows
}

/// Whether a column of a later batch is null exactly where the same column of the first batch is: everywhere or nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kind_kept(initial, nulls, rows)))]
pub(crate) fn keeps_kind(initial: usize, nulls: usize, rows: usize) -> bool {
    if initial == 0 { nulls == 0 } else { nulls == rows }
}

/// The bytes of the list of batches after the first. No batch is empty, so there are at most as many as rows, and a list
/// that grows holds at most twice its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == rows * (batch * 2),
    out is None ==> batch * 2 > usize::MAX || rows * (batch * 2) > usize::MAX,
))]
pub(crate) fn inventory_bytes(rows: usize, batch: usize) -> Option<usize> {
    let Some(each) = batch.checked_mul(2) else { return None; };
    rows.checked_mul(each)
}

/// Whether the row-by-row run may raise the error again with the row's index. A limit is the statement's own, and what is
/// not incorrect is no fault of a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (incorrect && !limited)))]
pub(crate) fn is_of_a_row(incorrect: bool, limited: bool) -> bool {
    incorrect && !limited
}

/// Derived keys and moves need the row writer, which stages the old IID first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (keyed || (placed && update)),
))]
pub(crate) fn batch_write(keyed: bool, placed: bool, update: bool) -> bool {
    !keyed && (!placed || !update)
}

/// Only a row-local error may be replayed to attach its argument index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if row_local { Ok(false) } else { Err(error) },
))]
pub(crate) fn page_failure<E>(row_local: bool, error: E) -> Result<bool, E> {
    if row_local { Ok(false) } else { Err(error) }
}
