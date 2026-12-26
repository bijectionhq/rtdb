//! A branch preserves both client orders and forbids declarations after writes to the same table.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same(a: Seq<char>, b: Seq<char>, c: Seq<char>, d: Seq<char>) -> bool {
    a == c && b == d
}

pub open spec fn allowed(written: bool) -> bool { !written }

pub open spec fn vacant(declarations: nat, rows: nat) -> bool {
    declarations == 0 && rows == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same(schema@, table@, other_schema@, other_table@),
))]
pub(crate) fn same_table(schema: &str, table: &str, other_schema: &str, other_table: &str) -> bool {
    schema == other_schema && table == other_table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if allowed(written) { Ok((table, change)) } else { Err(table) },
))]
pub(crate) fn declaration<T, C>(table: T, change: C, written: bool) -> Result<(T, C), T> {
    if written { Err(table) } else { Ok((table, change)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn has_rows(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declarations > 0,
))]
pub(crate) fn has_declarations(declarations: usize) -> bool {
    declarations != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == vacant(declarations as nat, rows as nat),
))]
pub(crate) fn empty(declarations: usize, rows: usize) -> bool {
    !has_declarations(declarations) && !has_rows(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(declarations)@ == old(declarations)@.push(item),
))]
pub(crate) fn append_declaration<D>(declarations: &mut Vec<D>, item: D) {
    declarations.push(item);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(rows)@ == old(rows)@.push(write),
))]
pub(crate) fn append_write<R>(rows: &mut Vec<R>, write: R) {
    rows.push(write);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == declarations@, out.1@ == rows@,
))]
pub(crate) fn parts<D, R>(declarations: Vec<D>, rows: Vec<R>) -> (Vec<D>, Vec<R>) {
    (declarations, rows)
}
