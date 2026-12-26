//! Pure decisions of SQL statements in a transaction: arguments, index declarations and the rounds of a patch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a statement's parameters say of its argument row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArgumentCount {
    Exact,
    Missing,
    /// The row has this many.
    Other(usize),
}

/// What an index statement does about an index of its name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NamedIndex {
    Declare,
    Keep,
    Refuse,
}

/// What a null field of a PATCH record means.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecordNulls {
    Absent,
    Stored,
    Unstated,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CellState {
    Undefined,
    Null,
    Value,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a record names the field of a cell, or none where nothing says so.
pub(crate) open spec fn named(cell: CellState, nulls: RecordNulls) -> Option<bool> {
    match cell {
        CellState::Undefined => Some(false),
        CellState::Value => Some(true),
        CellState::Null => match nulls {
            RecordNulls::Absent => Some(false),
            RecordNulls::Stored => Some(true),
            RecordNulls::Unstated => None,
        },
    }
}

pub(crate) open spec fn width_of(width: Option<usize>) -> usize {
    match width {
        Some(width) => width,
        None => 0,
    }
}

} // verus!

/// A statement whose plan reads and names no table cannot see the transaction's own writes. `planned` says whether an
/// earlier plan reads, and whether it names tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> planned == Some((false, false)),
))]
pub(crate) fn extends_snapshot(planned: Option<(bool, bool)>) -> bool {
    match planned {
        Some((reads, names)) => reads || names,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Missing <==> (width is None && expected != 0),
        out is Exact <==> width_of(width) == expected,
        out matches ArgumentCount::Other(given) ==> width == Some(given) && given != expected,
))]
pub(crate) fn argument_count(expected: usize, width: Option<usize>) -> ArgumentCount {
    match width {
        None => if expected == 0 { ArgumentCount::Exact } else { ArgumentCount::Missing },
        Some(given) => if given == expected { ArgumentCount::Exact } else { ArgumentCount::Other(given) },
    }
}

/// A page of one record holds a column only for a field that its record names. In a longer page a null also stands for
/// a field that only another record names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unstated <==> records > 1,
        out is Stored <==> records <= 1,
))]
pub(crate) fn unmarked_nulls(records: usize) -> RecordNulls {
    if records > 1 { RecordNulls::Unstated } else { RecordNulls::Stored }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(cell, nulls),
))]
pub(crate) fn field_named(cell: CellState, nulls: RecordNulls) -> Option<bool> {
    let said_of_null = match nulls {
        RecordNulls::Absent => Some(false),
        RecordNulls::Stored => Some(true),
        RecordNulls::Unstated => None,
    };
    match cell {
        CellState::Undefined => Some(false),
        CellState::Null => said_of_null,
        CellState::Value => Some(true),
    }
}

/// A cell of a column of nulls. One that can't be null holds nothing at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nullable ==> out is Null,
        !nullable ==> out is Undefined,
))]
pub(crate) fn empty_cell(nullable: bool) -> CellState {
    if nullable { CellState::Null } else { CellState::Undefined }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        null ==> out is Null,
        !null ==> out is Value,
))]
pub(crate) fn stored_cell(null: bool) -> CellState {
    if null { CellState::Null } else { CellState::Value }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Declare <==> !exists,
        out is Keep <==> (exists && if_not_exists),
        out is Refuse <==> (exists && !if_not_exists),
))]
pub(crate) fn named_index(exists: bool, if_not_exists: bool) -> NamedIndex {
    if !exists {
        NamedIndex::Declare
    } else if if_not_exists {
        NamedIndex::Keep
    } else {
        NamedIndex::Refuse
    }
}

/// The generation of an index declared in the transaction `tx`, zero for one before the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        tx >= 0 ==> out as int == tx as int,
        tx < 0 ==> out == 0,
))]
pub(crate) fn index_generation(tx: i64) -> u64 {
    if tx >= 0 { tx as u64 } else { 0 }
}

/// The interval that a patch covers: from the time of its transaction and without an end, unless it says otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (match from { Some(from) => from, None => now }),
        out.1 == (match to { Some(to) => to, None => end }),
))]
pub(crate) fn patch_bounds<T>(from: Option<T>, to: Option<T>, now: T, end: T) -> (T, T) {
    let from = match from {
        Some(from) => from,
        None => now,
    };
    let to = match to {
        Some(to) => to,
        None => end,
    };
    (from, to)
}

/// The charge of `rows` ids, `each` with its place in a set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> rows as int * each as int > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == rows as int * each as int,
))]
pub(crate) fn id_bytes(rows: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= rows as int * each as int) by (nonlinear_arith) requires rows >= 0, each >= 0;
    }
    rows.checked_mul(each)
}

/// How many groups there are once a row took `label`, which is the next free one for a group of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires groups < usize::MAX,
    ensures
        label == groups ==> out == groups + 1,
        label != groups ==> out == groups,
))]
pub(crate) fn groups_after(label: usize, groups: usize) -> usize {
    if label == groups { groups + 1 } else { groups }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sets <= limit,
))]
pub(crate) fn field_sets_fit(sets: usize, limit: usize) -> bool {
    sets <= limit
}

/// Documents that name one set of fields, each of another row, are patched as they came.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sets <= 1 && entities == rows),
))]
pub(crate) fn one_round(sets: usize, entities: usize, rows: usize) -> bool {
    sets < 2 && entities == rows
}
