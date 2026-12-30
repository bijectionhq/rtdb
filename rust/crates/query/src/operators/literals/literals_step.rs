//! Literal shape checks, Arrow offset limits and allocation bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_gather(rows: usize, width: usize) -> bool { rows > 1 && width > 0 }

pub open spec fn offsets(payload: usize) -> bool { payload <= i32::MAX }

pub open spec fn layout(count: usize, payload: usize) -> int { count * 256 + payload + 4096 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cells == width),
))]
pub(crate) fn row_width(cells: usize, width: usize) -> bool {
    cells == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_gather(rows, width),
))]
pub(crate) fn try_gather(rows: usize, width: usize) -> bool {
    rows > 1 && width != 0
}

/// Whole-page and per-column probes share the same eligibility check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires can_gather(rows, width) ==> call_requires(probe, ()),
    ensures
        can_gather(rows, width) ==> call_ensures(probe, (), out),
        !can_gather(rows, width) ==> out == Ok::<Option<T>, E>(None),
))]
pub(super) fn probe_step<T, E, F: FnOnce() -> Result<Option<T>, E>>(
    rows: usize, width: usize, probe: F,
) -> Result<Option<T>, E> {
    if try_gather(rows, width) { probe() } else { Ok(None) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> rows * size <= usize::MAX,
        out matches Some(bytes) ==> bytes == rows * size,
))]
pub(crate) fn value_bytes(rows: usize, size: usize) -> Option<usize> {
    rows.checked_mul(size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + more <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + more,
))]
pub(crate) fn plus(held: usize, more: usize) -> Option<usize> {
    held.checked_add(more)
}

/// Reserve the value slots and the fixed per-column overhead before probing the source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows * size + 256 <= usize::MAX,
    out matches Some(bytes) ==> bytes == rows * size + 256,
))]
pub(super) fn scratch_bytes_step(rows: usize, size: usize) -> Option<usize> {
    match value_bytes(rows, size) {
        Some(slots) => plus(slots, 256),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> layout(count, payload) <= usize::MAX,
        out matches Some(bytes) ==> bytes == layout(count, payload),
))]
pub(crate) fn inventory(count: usize, payload: usize) -> Option<usize> {
    let base = match count.checked_mul(256) { Some(n) => n, None => return None };
    match plus(base, payload) {
        Some(n) => plus(n, 4096),
        None => None,
    }
}

/// No rows means no page, even if the declared width would overflow.
/// A nonempty zero-column page still needs the fixed reservation for its row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows > 0 && layout(width, 0) > usize::MAX ==> call_requires(overflow, ()),
    ensures
        match out {
            Ok(None) => rows == 0,
            Ok(Some(bytes)) => rows > 0 && bytes == layout(width, 0),
            Err(error) => rows > 0 && layout(width, 0) > usize::MAX && call_ensures(overflow, (), error),
        },
))]
pub(super) fn table_inventory_step<E, F: FnOnce() -> E>(
    rows: usize, width: usize, overflow: F,
) -> Result<Option<usize>, E> {
    if rows == 0 { return Ok(None); }
    match inventory(width, 0) {
        Some(bytes) => Ok(Some(bytes)),
        None => Err(overflow()),
    }
}

/// Reserve exactly the column inventory before probing.
/// Only empty input skips the reservation. Neither overflow nor a budget refusal permits a fallback.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        rows > 0 && layout(width, 0) > usize::MAX ==> call_requires(overflow, ()),
        rows > 0 && layout(width, 0) <= usize::MAX ==> call_requires(reserve, (layout(width, 0) as usize,)),
    ensures
        if rows == 0 {
            out == Ok::<Option<R>, E>(None)
        } else if layout(width, 0) > usize::MAX {
            out matches Err(error) && call_ensures(overflow, (), error)
        } else {
            match out {
                Ok(Some(lease)) => call_ensures(reserve, (layout(width, 0) as usize,), Ok::<R, E>(lease)),
                Ok(None) => false,
                Err(error) => call_ensures(reserve, (layout(width, 0) as usize,), Err::<R, E>(error)),
            }
        },
))]
pub(super) fn reserve_table_step<R, E, O: FnOnce() -> E, F: FnOnce(usize) -> Result<R, E>>(
    rows: usize, width: usize, overflow: O, reserve: F,
) -> Result<Option<R>, E> {
    let Some(bytes) = table_inventory_step(rows, width, overflow)? else { return Ok(None); };
    Ok(Some(reserve(bytes)?))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn live_tables_reserve_the_exact_inventory_or_keep_the_first_refusal() {
    let skip = |_| -> Result<usize, u8> { panic!() };
    assert_eq!(reserve_table_step(0, usize::MAX, || panic!(), skip), Ok(None));
    assert_eq!(reserve_table_step(1, usize::MAX, || 3, skip), Err(3));
    assert_eq!(reserve_table_step(1, 0, || panic!(), Ok::<_, u8>), Ok(Some(4096)));
    assert_eq!(reserve_table_step(3, 2, || panic!(), Ok::<_, u8>), Ok(Some(4608)));
    assert_eq!(reserve_table_step(3, 2, || panic!(), |_| Err::<usize, _>(5)), Err(5));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + cell * 4 <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + cell * 4,
))]
pub(crate) fn copy_bound(held: usize, cell: usize) -> Option<usize> {
    match cell.checked_mul(4) {
        Some(n) => plus(held, n),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held + 512 + field <= usize::MAX,
        out matches Some(bytes) ==> bytes == held + 512 + field,
))]
pub(crate) fn field_bytes(held: usize, field: usize) -> Option<usize> {
    match plus(held, 512) {
        Some(n) => plus(n, field),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> payload <= remaining,
        out matches Some(left) ==> left + payload == remaining,
))]
pub(crate) fn offset_room(remaining: usize, payload: usize) -> Option<usize> {
    remaining.checked_sub(payload)
}

/// UTF-8 and binary VALUES columns use nonnegative signed 32-bit offsets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> used + added <= i32::MAX,
        out matches Some(end) ==> end == used + added,
))]
pub(crate) fn literal_offset(used: usize, added: usize) -> Option<usize> {
    match offset_room(i32::MAX as usize, used) {
        Some(room) if added <= room => Some(used + added),
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MeasureLimit {
    Offset,
    Allocation,
}

/// A null contributes one null and no bytes, even if its Arrow slot stores a payload.
/// The full gather checks the offset limit after measuring the entire allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match cell {
        None => (out is Some <==> nulls < usize::MAX)
            && (out matches Some((bytes, count)) ==> bytes == payload && count == nulls + 1),
        Some(size) => (out is Some <==> (payload + size <= usize::MAX
            && (limit is Allocation || payload + size <= i32::MAX)))
            && (out matches Some((bytes, count)) ==> bytes == payload + size && count == nulls),
    },
))]
pub(super) fn measure_cell(
    payload: usize, nulls: usize, cell: Option<usize>, limit: MeasureLimit,
) -> Option<(usize, usize)> {
    let Some(size) = cell else {
        return match nulls.checked_add(1) {
            Some(count) => Some((payload, count)),
            None => None,
        };
    };
    let end = match limit {
        MeasureLimit::Offset => literal_offset(payload, size),
        MeasureLimit::Allocation => plus(payload, size),
    };
    match end {
        Some(bytes) => Some((bytes, nulls)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Packing {
    Null,
    Utf8,
    Copy,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> rows == nulls,
    out is Utf8 <==> (rows != nulls && utf8),
    out is Copy <==> (rows != nulls && !utf8),
))]
pub(super) fn packing(rows: usize, nulls: usize, utf8: bool) -> Packing {
    if all_null(rows, nulls) { Packing::Null }
    else if utf8 { Packing::Utf8 }
    else { Packing::Copy }
}

/// Only a complete column can be packed.
/// Its field keeps the first cell's type unless every cell is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first is Some ==> call_requires(rest, ()),
    ensures match first {
        None => out is None,
        Some((source, utf8)) => match out {
            None => call_ensures(rest, (), false),
            Some((mode, ty)) => call_ensures(rest, (), true)
                && (mode is Null <==> rows == nulls)
                && (mode is Utf8 <==> (rows != nulls && utf8))
                && (mode is Copy <==> (rows != nulls && !utf8))
                && ty == (if rows == nulls { null } else { source }),
        },
    },
))]
pub(super) fn bound_column_step<T, F: FnOnce() -> bool>(
    rows: usize, nulls: usize, first: Option<(T, bool)>, null: T, rest: F,
) -> Option<(Packing, T)> {
    let (source, utf8) = first?;
    if !rest() { return None; }
    match packing(rows, nulls, utf8) {
        Packing::Null => Some((Packing::Null, null)),
        mode => Some((mode, source)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bound_columns_require_every_cell_and_use_the_packed_field_type() {
    assert_eq!(bound_column_step(0, 0, None, 0, || panic!()), None);
    assert_eq!(bound_column_step(2, 2, Some((7, true)), 0, || false), None);
    assert_eq!(bound_column_step(2, 2, Some((7, true)), 0, || true), Some((Packing::Null, 0)));
    assert_eq!(bound_column_step(2, 1, Some((7, true)), 0, || true), Some((Packing::Utf8, 7)));
    assert_eq!(bound_column_step(2, 0, Some((9, false)), 0, || true), Some((Packing::Copy, 9)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offsets(payload),
))]
pub(crate) fn fits_offsets(payload: usize) -> bool {
    payload <= i32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows == nulls),
))]
pub(crate) fn all_null(rows: usize, nulls: usize) -> bool {
    nulls == rows
}

/// A missing parameter or a physical type mismatch disqualifies the column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match candidate {
        Some((cell, same_type)) => out == if same_type { Some(cell) } else { None },
        None => out == None::<T>,
    },
))]
pub(super) fn gather_cell<T>(candidate: Option<(T, bool)>) -> Option<T> {
    match candidate {
        Some((cell, true)) => Some(cell),
        Some((_, false)) | None => None,
    }
}

/// A null has no payload. A fixed-width value and an empty variable-width value both use zero offset bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !is_null ==> call_requires(variable_length, ()),
    ensures
        out is None <==> is_null,
        out matches Some(bytes) ==> call_ensures(variable_length, (), Some(bytes))
            || (bytes == 0 && call_ensures(variable_length, (), None::<usize>)),
))]
pub(super) fn cell_payload_step<F: FnOnce() -> Option<usize>>(is_null: bool, variable_length: F) -> Option<usize> {
    if is_null { return None; }
    match variable_length() {
        Some(bytes) => Some(bytes),
        None => Some(0),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_null_cells_skip_the_payload_lookup_and_count_as_null() {
    assert_eq!(cell_payload_step(true, || panic!()), None);
    assert_eq!(cell_payload_step(false, || None), Some(0));
    assert_eq!(cell_payload_step(false, || Some(0)), Some(0));
    assert_eq!(cell_payload_step(false, || Some(7)), Some(7));
}

/// A missing or incompatible input declines the column without reading its payload.
/// An admitted null consumes one validity slot and no offset space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires candidate matches Some((cell, true)) ==> call_requires(read, (cell,)),
    ensures match candidate {
        Some((cell, true)) =>
            (call_ensures(read, (cell,), None::<usize>)
                && (out is Some <==> nulls < usize::MAX)
                && (out matches Some((end, count)) ==> end == used && count == nulls + 1))
            || (exists|size: usize| #[trigger] call_ensures(read, (cell,), Some(size))
                && (out is Some <==> used + size <= i32::MAX && used + size <= usize::MAX)
                && (out matches Some((end, count)) ==> end == used + size && count == nulls)),
        _ => out is None,
    },
))]
pub(super) fn bound_measure_step<T, F: FnOnce(T) -> Option<usize>>(
    used: usize, nulls: usize, candidate: Option<(T, bool)>, read: F,
) -> Option<(usize, usize)> {
    let cell = gather_cell(candidate)?;
    measure_cell(used, nulls, read(cell), MeasureLimit::Offset)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bound_measure_distinguishes_declined_cells_from_nulls_and_empty_values() {
    let full = i32::MAX as usize;
    assert_eq!(bound_measure_step(0, 0, None::<(u8, bool)>, |_| panic!()), None);
    assert_eq!(bound_measure_step(0, 0, Some((3, false)), |_| panic!()), None);
    assert_eq!(bound_measure_step(full, 2, Some((3, true)), |_| None), Some((full, 3)));
    assert_eq!(bound_measure_step(full, 2, Some((0, true)), Some), Some((full, 2)));
    assert_eq!(bound_measure_step(full, 2, Some((1, true)), Some), None);
    assert_eq!(bound_measure_step(full - 3, 2, Some((3, true)), Some), Some((full, 2)));
}

/// Decoded Arrow fields and prepared programs must agree with the same parameter slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < declared@.len() ==> call_requires(agrees, (&declared@[index as int],)),
    ensures
        index >= declared@.len() ==> !out,
        index < declared@.len() ==> call_ensures(agrees, (&declared@[index as int],), out),
))]
pub(super) fn parameter_type_step<T, F: FnOnce(&T) -> bool>(declared: &[T], index: usize, agrees: F) -> bool {
    index < declared.len() && agrees(&declared[index])
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn parameter_checks_use_the_declared_slot_and_decline_absent_slots() {
    assert!(parameter_type_step(&[3, 5], 1, |ty| *ty == 5));
    assert!(!parameter_type_step(&[3, 5], 0, |ty| *ty == 5));
    assert!(!parameter_type_step(&[3, 5], 2, |_| panic!()));
}

/// Only rectangular literal rows can be checked for a common type in each column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width matches Some(n) ==> call_requires(rows, (n,)) &&
        (call_ensures(rows, (n,), true) ==> call_requires(columns, (n,))),
    ensures match width {
        None => out,
        Some(n) => (!out && call_ensures(rows, (n,), false))
            || (call_ensures(rows, (n,), true) && call_ensures(columns, (n,), out)),
    },
))]
pub(super) fn literal_support_step<R: FnOnce(usize) -> bool, C: FnOnce(usize) -> bool>(
    width: Option<usize>, rows: R, columns: C,
) -> bool {
    match width {
        None => true,
        Some(n) => rows(n) && columns(n),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn empty_rows_skip_probes_and_bad_rows_preempt_column_inference() {
    assert!(literal_support_step(None, |_| panic!(), |_| panic!()));
    assert!(!literal_support_step(Some(2), |_| false, |_| panic!()));
    assert!(!literal_support_step(Some(2), |_| true, |_| false));
    assert!(literal_support_step(Some(2), |width| width == 2, |width| width == 2));
    assert!(literal_support_step(Some(0), |width| width == 0, |width| width == 0));
}

/// A decline and a refusal both stop the page probe at the first unaccepted row.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the row index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < rows@.len() ==> #[trigger] probe.requires((i, &rows@[i as int])),
    ensures
        out == Ok::<bool, E>(true) ==> forall|i: usize| i < rows@.len() ==>
            #[trigger] probe.ensures((i, &rows@[i as int]), Ok::<bool, E>(true)),
        out != Ok::<bool, E>(true) ==> exists|at: usize| at < rows@.len()
            && #[trigger] probe.ensures((at, &rows@[at as int]), out)
            && (forall|i: usize| i < at ==> #[trigger] probe.ensures((i, &rows@[i as int]), Ok::<bool, E>(true))),
))]
pub(super) fn probe_rows_step<T, E, F: Fn(usize, &T) -> Result<bool, E>>(rows: &[T], probe: F) -> Result<bool, E> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            forall|i: usize| i < rows@.len() ==> #[trigger] probe.requires((i, &rows@[i as int])),
            forall|i: usize| i < at ==> #[trigger] probe.ensures((i, &rows@[i as int]), Ok::<bool, E>(true)),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let answer = probe(at, &rows[at]);
        if !matches!(answer, Ok(true)) { return answer; }
        at += 1;
    }
    Ok(true)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn row_probes_preserve_the_first_decline_or_refusal() {
    for stop in [Ok(false), Err(7)] {
        let result = probe_rows_step(&[3, 5, 9], |at, row| match (at, *row) {
            (0, 3) => Ok(true),
            (1, 5) => stop,
            _ => panic!(),
        });
        assert_eq!(result, stop);
    }
    assert_eq!(probe_rows_step(&[3, 5], |_, _| Ok::<_, u8>(true)), Ok(true));
}

/// Reject ragged rows before probing any cell.
/// A declined row has a first incompatible column, even when the remaining columns are unreadable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < width ==> #[trigger] call_requires(compatible, (i,)),
    ensures
        out ==> cells == width,
        out ==> forall|i: usize| i < width ==> #[trigger] call_ensures(compatible, (i,), true),
        !out && cells == width ==> exists|at: usize| at < width
            && #[trigger] call_ensures(compatible, (at,), false)
            && (forall|i: usize| i < at ==> #[trigger] call_ensures(compatible, (i,), true)),
))]
pub(super) fn gather_row<F: Fn(usize) -> bool>(cells: usize, width: usize, compatible: F) -> bool {
    if !row_width(cells, width) { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cells == width,
            at <= width,
            forall|i: usize| i < width ==> #[trigger] call_requires(compatible, (i,)),
            forall|i: usize| i < at ==> #[trigger] call_ensures(compatible, (i,), true),
        decreases width - at,
    ))]
    while at < width {
        if !compatible(at) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ColumnInput<T> {
    Evaluate,
    Gather { nulls: usize },
    Borrow(T),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FinishedColumn<T> {
    Funded(T),
    Packed(T),
}

/// Only a borrowed cell arrives with backing that must survive the append.
/// Gathering and evaluation both produce a new column to charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        input matches ColumnInput::Borrow(cell) ==> call_requires(borrow, (cell,)),
        input matches ColumnInput::Gather { nulls } ==> call_requires(gather, (nulls,)),
        input is Evaluate ==> call_requires(pack, ()),
    ensures match (input, out) {
        (ColumnInput::Borrow(cell), Ok(FinishedColumn::Funded(value))) => call_ensures(borrow, (cell,), Ok::<T, E>(value)),
        (ColumnInput::Borrow(cell), Err(error)) => call_ensures(borrow, (cell,), Err::<T, E>(error)),
        (ColumnInput::Gather { nulls }, Ok(FinishedColumn::Packed(value))) => call_ensures(gather, (nulls,), Ok::<T, E>(value)),
        (ColumnInput::Gather { nulls }, Err(error)) => call_ensures(gather, (nulls,), Err::<T, E>(error)),
        (ColumnInput::Evaluate, Ok(FinishedColumn::Packed(value))) => call_ensures(pack, (), Ok::<T, E>(value)),
        (ColumnInput::Evaluate, Err(error)) => call_ensures(pack, (), Err::<T, E>(error)),
        _ => false,
    },
))]
pub(super) fn finish_column_step<C, T, E, B, G, P>(
    input: ColumnInput<C>, borrow: B, gather: G, pack: P,
) -> Result<FinishedColumn<T>, E>
where
    B: FnOnce(C) -> Result<T, E>,
    G: FnOnce(usize) -> Result<T, E>,
    P: FnOnce() -> Result<T, E>,
{
    Ok(match input {
        ColumnInput::Borrow(cell) => FinishedColumn::Funded(borrow(cell)?),
        ColumnInput::Gather { nulls } => FinishedColumn::Packed(gather(nulls)?),
        ColumnInput::Evaluate => FinishedColumn::Packed(pack()?),
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_borrowed_columns_use_funded_append_and_packing_errors_are_final() {
    use ColumnInput::{Borrow, Evaluate, Gather};
    use FinishedColumn::{Funded, Packed};
    let funded = finish_column_step(Borrow(5), Ok::<_, u8>, |_| panic!(), || panic!());
    assert!(matches!(funded, Ok(Funded(5))));
    let gathered = finish_column_step(Gather { nulls: 3 }, |_: u8| panic!(), Ok::<_, u8>, || panic!());
    assert!(matches!(gathered, Ok(Packed(3))));
    let evaluated = finish_column_step(Evaluate, |_: u8| panic!(), |_| panic!(), || Ok::<_, u8>(7));
    assert!(matches!(evaluated, Ok(Packed(7))));
    let failed = finish_column_step(Gather { nulls: 2 }, |_: u8| panic!(), Err::<u8, _>, || panic!());
    assert!(matches!(failed, Err(2)));
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PreparedCell { Ready, TryBorrow, Evaluate }

/// All expressions are prepared, even if an Arrow column supplies the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ready <==> ((*input) is Gather || (*input) is Borrow),
    out is TryBorrow <==> ((*input) is Evaluate && rows == 1),
    out is Evaluate <==> ((*input) is Evaluate && rows != 1),
))]
pub(super) fn prepared_step<T>(input: &ColumnInput<T>, rows: usize) -> PreparedCell {
    match input {
        ColumnInput::Gather { .. } | ColumnInput::Borrow(_) => PreparedCell::Ready,
        ColumnInput::Evaluate if rows == 1 => PreparedCell::TryBorrow,
        ColumnInput::Evaluate => PreparedCell::Evaluate,
    }
}

/// Keep an already funded column. Only a successful singleton probe replaces evaluation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (*old(input)) is Evaluate && rows == 1 ==> call_requires(probe, ()),
    ensures
        out <==> (*final(input)) is Evaluate,
        !((*old(input)) is Evaluate && rows == 1) ==> *final(input) == *old(input),
        (*old(input)) is Evaluate && rows == 1 ==> match *final(input) {
            ColumnInput::Borrow(cell) => call_ensures(probe, (), Some(cell)),
            ColumnInput::Evaluate => call_ensures(probe, (), None::<T>),
            ColumnInput::Gather { .. } => false,
        },
))]
pub(super) fn evaluate_step<T, F: FnOnce() -> Option<T>>(
    input: &mut ColumnInput<T>, rows: usize, probe: F,
) -> bool {
    match prepared_step(input, rows) {
        PreparedCell::Ready => false,
        PreparedCell::Evaluate => true,
        PreparedCell::TryBorrow => match probe() {
            Some(cell) => {
                *input = ColumnInput::Borrow(cell);
                false
            }
            None => true,
        },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn singleton_borrow_keeps_the_owner_and_a_miss_still_evaluates() {
    let mut input = ColumnInput::Evaluate;
    assert!(evaluate_step(&mut input, 2, || panic!()));
    assert!(evaluate_step(&mut input, 1, || None));
    assert!(!evaluate_step(&mut input, 1, || Some(7)));
    assert!(!evaluate_step(&mut input, 1, || panic!()));
    assert!(matches!(input, ColumnInput::Borrow(7)));
    let mut gathered = ColumnInput::<u8>::Gather { nulls: 2 };
    assert!(!evaluate_step(&mut gathered, 3, || panic!()));
    assert!(matches!(gathered, ColumnInput::Gather { nulls: 2 }));
}

/// A borrowed singleton has no nullable wrapper and must retain the adopted source reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if rows == 1 && plain && valid && same_type { owner } else { None },
))]
pub(super) fn singleton<R>(rows: usize, plain: bool, valid: bool, same_type: bool, owner: Option<R>) -> Option<R> {
    if rows == 1 && plain && valid && same_type { owner } else { None }
}

/// Offset overflow declines the whole gather before its allocation is considered.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Gather {
    Decline,
    Overflow,
    Null(usize),
    Copy(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Decline <==> !offsets(payload),
    out is Overflow <==> (offsets(payload) && layout(rows, payload) > usize::MAX),
    out is Null <==> (offsets(payload) && layout(rows, payload) <= usize::MAX && nulls == rows),
    out is Copy <==> (offsets(payload) && layout(rows, payload) <= usize::MAX && nulls != rows),
    out matches Gather::Null(bytes) ==> bytes == layout(rows, payload),
    out matches Gather::Copy(bytes) ==> bytes == layout(rows, payload),
))]
pub(super) fn plan_gather(rows: usize, nulls: usize, payload: usize) -> Gather {
    if !fits_offsets(payload) { return Gather::Decline; }
    match inventory(rows, payload) {
        None => Gather::Overflow,
        Some(bytes) if all_null(rows, nulls) => Gather::Null(bytes),
        Some(bytes) => Gather::Copy(bytes),
    }
}

/// Keep the initial copy allowance separate from the fixed null-array charge.
/// UTF-8 packing accounts for its own buffers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match packing {
        Packing::Null => call_requires(null, (256usize,)),
        Packing::Utf8 => call_requires(text, ()),
        Packing::Copy => call_requires(copy, (512usize,)),
    },
    ensures match packing {
        Packing::Null => call_ensures(null, (256usize,), out),
        Packing::Utf8 => call_ensures(text, (), out),
        Packing::Copy => call_ensures(copy, (512usize,), out),
    },
))]
pub(super) fn pack_step<T, N: FnOnce(usize) -> T, U: FnOnce() -> T, C: FnOnce(usize) -> T>(
    packing: Packing, null: N, text: U, copy: C,
) -> T {
    match packing {
        Packing::Null => null(256),
        Packing::Utf8 => text(),
        Packing::Copy => copy(512),
    }
}

/// A declined gather needs no allocation. Overflow and allocation errors remain distinct from a decline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match plan {
        Gather::Decline => true,
        Gather::Overflow => call_requires(overflow, ()),
        Gather::Null(bytes) => call_requires(null, (bytes,)),
        Gather::Copy(bytes) => call_requires(copy, (bytes,)),
    },
    ensures match plan {
        Gather::Decline => out == Ok::<Option<T>, E>(None),
        Gather::Overflow => out matches Err(error) && call_ensures(overflow, (), error),
        Gather::Null(bytes) => match out {
            Ok(Some(value)) => call_ensures(null, (bytes,), Ok::<T, E>(value)),
            Err(error) => call_ensures(null, (bytes,), Err::<T, E>(error)),
            Ok(None) => false,
        },
        Gather::Copy(bytes) => match out {
            Ok(Some(value)) => call_ensures(copy, (bytes,), Ok::<T, E>(value)),
            Err(error) => call_ensures(copy, (bytes,), Err::<T, E>(error)),
            Ok(None) => false,
        },
    },
))]
pub(super) fn gather_step<T, E, O: FnOnce() -> E, N: FnOnce(usize) -> Result<T, E>, C: FnOnce(usize) -> Result<T, E>>(
    plan: Gather, overflow: O, null: N, copy: C,
) -> Result<Option<T>, E> {
    match plan {
        Gather::Decline => Ok(None),
        Gather::Overflow => Err(overflow()),
        Gather::Null(bytes) => Ok(Some(null(bytes)?)),
        Gather::Copy(bytes) => Ok(Some(copy(bytes)?)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn packing_charges_only_the_selected_path() {
    assert_eq!(pack_step(Packing::Null, |bytes| bytes, || panic!(), |_| panic!()), 256);
    assert_eq!(pack_step(Packing::Utf8, |_| panic!(), || 7, |_| panic!()), 7);
    assert_eq!(pack_step(Packing::Copy, |_| panic!(), || panic!(), |bytes| bytes), 512);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn gathering_preserves_the_charge_and_distinguishes_decline_from_refusal() {
    let unused = |_| -> Result<usize, u8> { panic!() };
    assert_eq!(gather_step(Gather::Decline, || panic!(), unused, unused), Ok(None));
    assert_eq!(gather_step(Gather::Overflow, || 9, unused, unused), Err(9));
    assert_eq!(gather_step(Gather::Null(17), || panic!(), Ok, unused), Ok(Some(17)));
    assert_eq!(gather_step(Gather::Copy(23), || panic!(), unused, Ok), Ok(Some(23)));
    assert_eq!(gather_step(Gather::Copy(23), || panic!(), unused, |_| Err(3)), Err(3));
}

/// A decline abandons the page. Only a gathered column that passes cancellation may be appended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        gathered matches Ok(Some(column)) ==> call_requires(check, ()) && call_requires(append, (page, column)),
    ensures match gathered {
        Err(error) => out == Err::<Option<P>, E>(error),
        Ok(None) => out == Ok::<Option<P>, E>(None),
        Ok(Some(column)) => match out {
            Ok(Some(next)) => call_ensures(check, (), Ok::<(), E>(()))
                && call_ensures(append, (page, column), Ok::<P, E>(next)),
            Ok(None) => false,
            Err(error) => call_ensures(check, (), Err::<(), E>(error))
                || (call_ensures(check, (), Ok::<(), E>(()))
                    && call_ensures(append, (page, column), Err::<P, E>(error))),
        },
    },
))]
pub(super) fn append_gathered_step<P, T, E, C: FnOnce() -> Result<(), E>, A: FnOnce(P, T) -> Result<P, E>>(
    page: P, gathered: Result<Option<T>, E>, check: C, append: A,
) -> Result<Option<P>, E> {
    let Some(column) = gathered? else { return Ok(None); };
    check()?;
    Ok(Some(append(page, column)?))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn gathering_skips_append_on_decline_refusal_or_cancellation() {
    let skip = |_: u8, _: u8| -> Result<u8, u8> { panic!() };
    assert_eq!(append_gathered_step(2, Err(3), || panic!(), skip), Err(3));
    assert_eq!(append_gathered_step(2, Ok(None), || panic!(), skip), Ok(None));
    assert_eq!(append_gathered_step(2, Ok(Some(5)), || Err(7), skip), Err(7));
    assert_eq!(append_gathered_step(2, Ok(Some(5)), || Ok(()), |_, n| Err(n)), Err(5));
    assert_eq!(append_gathered_step(2, Ok(Some(5)), || Ok::<_, u8>(()), |p, n| Ok(p * 10 + n)), Ok(Some(25)));
}

/// Reject incompatible layouts before preparing any expressions.
/// Preparation may still decline a page or refuse it with its original error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires compatible ==> call_requires(prepare, ()),
    ensures
        !compatible ==> out == Ok::<bool, E>(false),
        compatible ==> call_ensures(prepare, (), out),
))]
pub(super) fn gather_ready_step<E, F: FnOnce() -> Result<bool, E>>(compatible: bool, prepare: F) -> Result<bool, E> {
    if compatible { prepare() } else { Ok(false) }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn gathered_prefix<T, E, F: Fn(usize, T) -> Result<Option<T>, E>>(
    initial: T, append: F, pages: Seq<T>, count: usize,
) -> bool {
    &&& pages.len() == count + 1
    &&& pages[0] == initial
    &&& forall|i: usize| i < count ==>
        #[trigger] append.ensures((i, pages[i as int]), Ok(Some(pages[i as int + 1])))
}
}

/// Only a complete page can leave the gather.
/// A decline or refusal belongs to the first column after the successful prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize, page: T| i < width ==> #[trigger] append.requires((i, page)),
    ensures match out {
        Ok(Some(page)) => exists|pages: Seq<T>| #[trigger] gathered_prefix(initial, append, pages, width)
            && pages.last() == page,
        Ok(None) | Err(_) => exists|at: usize, pages: Seq<T>| at < width
            && #[trigger] gathered_prefix(initial, append, pages, at)
            && append.ensures((at, pages.last()), out),
    },
))]
pub(super) fn gather_columns_step<T, E, F: Fn(usize, T) -> Result<Option<T>, E>>(
    initial: T, width: usize, append: F,
) -> Result<Option<T>, E> {
    let mut page = initial;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut pages = seq![initial]; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= width,
            gathered_prefix(initial, append, pages, at),
            pages.last() == page,
            forall|i: usize, prior: T| i < width ==> #[trigger] append.requires((i, prior)),
        decreases width - at,
    ))]
    while at < width {
        match append(at, page) {
            Ok(Some(next)) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let extended = pages.push(next);
                    assert forall|i: usize| i < at + 1 implies
                        #[trigger] append.ensures((i, extended[i as int]), Ok(Some(extended[i as int + 1]))) by {
                        if i < at {
                            assert(append.ensures((i, pages[i as int]), Ok(Some(pages[i as int + 1]))));
                        } else {
                            assert(append.ensures((at, page), Ok(Some(next))));
                        }
                    };
                    pages = extended;
                };
                page = next;
            }
            stopped => return stopped,
        }
        at += 1;
    }
    Ok(Some(page))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn column_gather_threads_the_page_and_stops_before_a_later_column() {
    assert_eq!(gather_columns_step(3, 0, |_, _| panic!()), Ok::<_, u8>(Some(3)));
    let append = |at, mut page: Vec<usize>| { page.push(at); Ok::<_, u8>(Some(page)) };
    assert_eq!(gather_columns_step(vec![], 3, append), Ok(Some(vec![0, 1, 2])));
    for stop in [Ok(None), Err(7)] {
        let result = gather_columns_step(3, 3, |at, page| match (at, page) {
            (0, 3) => Ok(Some(5)),
            (1, 5) => stop,
            _ => panic!(),
        });
        assert_eq!(result, stop);
    }
}

/// Only memory pressure permits retrying a failed gather column by column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match attempt {
        Ok(batch) => out == Ok::<Option<T>, E>(batch),
        Err((error, exhausted)) => out == if exhausted { Ok::<Option<T>, E>(None) } else { Err::<Option<T>, E>(error) },
    },
))]
pub(super) fn gather_result<T, E>(attempt: Result<Option<T>, (E, bool)>) -> Result<Option<T>, E> {
    match attempt {
        Ok(batch) => Ok(batch),
        Err((_, true)) => Ok(None),
        Err((error, false)) => Err(error),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Materialization<T, P> {
    Gathered(T),
    Pending(P),
}

/// Allocate column scratch only for a declined gather or a memory refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match attempt {
        Ok(None) | Err((_, true)) => call_requires(prepare, ()),
        Ok(Some(_)) | Err((_, false)) => true,
    },
    ensures match attempt {
        Ok(Some(page)) => out == Ok::<Materialization<T, P>, E>(Materialization::Gathered(page)),
        Err((error, false)) => out == Err::<Materialization<T, P>, E>(error),
        Ok(None) | Err((_, true)) => match out {
            Ok(Materialization::Pending(columns)) => call_ensures(prepare, (), Ok::<P, E>(columns)),
            Ok(Materialization::Gathered(_)) => false,
            Err(error) => call_ensures(prepare, (), Err::<P, E>(error)),
        },
    },
))]
pub(super) fn materialization_step<T, P, E, F: FnOnce() -> Result<P, E>>(
    attempt: Result<Option<T>, (E, bool)>, prepare: F,
) -> Result<Materialization<T, P>, E> {
    match gather_result(attempt)? {
        Some(page) => Ok(Materialization::Gathered(page)),
        None => Ok(Materialization::Pending(prepare()?)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_declined_or_memory_limited_gathers_prepare_columns() {
    use Materialization::{Gathered, Pending};
    let skip = || -> Result<u8, u8> { panic!() };
    assert!(matches!(materialization_step(Ok(Some(3)), skip), Ok(Gathered(3))));
    assert!(matches!(materialization_step::<u8, _, _, _>(Err((5, false)), skip), Err(5)));
    for attempt in [Ok(None::<u8>), Err((7, true))] {
        assert!(matches!(materialization_step(attempt, || Ok(9)), Ok(Pending(9))));
        assert!(matches!(materialization_step(attempt, || Err::<u8, _>(11)), Err(11)));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls > 0),
))]
pub(crate) fn nullable(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && !metadata && supported),
))]
pub(crate) fn plain_arrow(same_type: bool, metadata: bool, supported: bool) -> bool {
    same_type && !metadata && supported
}

/// An unsupported layout declines before reading the bitmap.
/// A null in a plain layout still reaches the consumer's nullability check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain ==> call_requires(valid, ()),
    ensures match out {
        Some(bit) => plain && call_ensures(valid, (), bit),
        None => !plain,
    },
))]
pub(super) fn plain_cell_step<F: FnOnce() -> bool>(plain: bool, valid: F) -> Option<bool> {
    if plain { Some(valid()) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unsupported_cells_and_plain_nulls_are_distinct() {
    assert_eq!(plain_cell_step(false, || panic!()), None);
    assert_eq!(plain_cell_step(true, || false), Some(false));
    assert_eq!(plain_cell_step(true, || true), Some(true));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid || nullable),
))]
pub(crate) fn cell_allowed(valid: bool, nullable: bool) -> bool {
    valid || nullable
}

/// An undecodable Arrow field declines the fast path just like a type mismatch.
/// A non-nullable null must decline before attempting to decode the field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (valid || nullable) ==> call_requires(check, ()),
    ensures
        out ==> (valid || nullable) && call_ensures(check, (), Ok::<bool, E>(true)),
        !out && (valid || nullable) ==> exists|res: Result<bool, E>|
            #[trigger] call_ensures(check, (), res) && (res == Ok::<bool, E>(false) || res is Err),
))]
pub(super) fn cell_type_step<E, F: FnOnce() -> Result<bool, E>>(valid: bool, nullable: bool, check: F) -> bool {
    if !cell_allowed(valid, nullable) { return false; }
    matches!(check(), Ok(true))
}

/// Preserve the exact source cell only for a plain, admissible value of the declared type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires validity matches Some(valid) && (valid || nullable) ==> call_requires(check, ()),
    ensures match validity {
        None => out is None,
        Some(valid) => match out {
            Some(kept) => kept == cell && (valid || nullable) && call_ensures(check, (), Ok::<bool, E>(true)),
            None => !(valid || nullable) || exists|res: Result<bool, E>|
                #[trigger] call_ensures(check, (), res) && (res == Ok::<bool, E>(false) || res is Err),
        },
    },
))]
pub(super) fn bound_cell_step<T, E, F: FnOnce() -> Result<bool, E>>(
    cell: T, validity: Option<bool>, nullable: bool, check: F,
) -> Option<T> {
    let valid = validity?;
    if cell_type_step(valid, nullable, check) { Some(cell) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bound_cells_preserve_the_source_and_row_only_after_admission() {
    let cell = (3, 5);
    let skipped = || -> Result<bool, u8> { panic!() };
    assert_eq!(bound_cell_step(cell, None, true, skipped), None);
    assert_eq!(bound_cell_step(cell, Some(false), false, skipped), None);
    assert_eq!(bound_cell_step(cell, Some(false), true, || Ok::<_, u8>(true)), Some(cell));
    assert_eq!(bound_cell_step(cell, Some(true), false, || Ok::<_, u8>(false)), None);
    assert_eq!(bound_cell_step(cell, Some(true), true, || Err(7)), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn arrow_type_checks_decline_invalid_cells_and_failed_decodes() {
    assert!(!cell_type_step::<u8, _>(false, false, || panic!()));
    assert!(cell_type_step(false, true, || Ok::<_, u8>(true)));
    assert!(cell_type_step(true, false, || Ok::<_, u8>(true)));
    assert!(!cell_type_step(true, true, || Ok::<_, u8>(false)));
    assert!(!cell_type_step(true, false, || Err(7)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if gathered { 0 } else { rows },
))]
pub(crate) fn scratch_capacity(rows: usize, gathered: bool) -> usize {
    if gathered { 0 } else { rows }
}

/// A gathered column retains its exact null count and needs no scratch values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match gathered {
        Some(nulls) => out == (0usize, ColumnInput::Gather { nulls }),
        None => out == (rows, ColumnInput::Evaluate),
    },
))]
pub(super) fn pending_step<T>(rows: usize, gathered: Option<usize>) -> (usize, ColumnInput<T>) {
    let capacity = scratch_capacity(rows, gathered.is_some());
    let input = match gathered {
        Some(nulls) => ColumnInput::Gather { nulls },
        None => ColumnInput::Evaluate,
    };
    (capacity, input)
}

/// Keep the page's schema backing whenever it exists, charging the full field bound either way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        owner matches Some(held) ==> call_requires(backed, (bytes, held)),
        owner is None ==> call_requires(plain, (bytes,)),
    ensures match owner {
        Some(held) => call_ensures(backed, (bytes, held), out),
        None => call_ensures(plain, (bytes,), out),
    },
))]
pub(super) fn page_reservation_step<O, R, B: FnOnce(usize, O) -> R, P: FnOnce(usize) -> R>(
    bytes: usize, owner: Option<O>, backed: B, plain: P,
) -> R {
    match owner {
        Some(held) => backed(bytes, held),
        None => plain(bytes),
    }
}

/// A selected page always emits a batch, including a zero-row page of the requested width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires batch matches Ok(None) ==> call_requires(empty, (width,)),
    ensures match batch {
        Ok(Some(page)) => out == Ok::<T, E>(page),
        Ok(None) => call_ensures(empty, (width,), out),
        Err(error) => out == Err::<T, E>(error),
    },
))]
pub(super) fn replay_batch_step<T, E, F: FnOnce(usize) -> Result<T, E>>(
    batch: Result<Option<T>, E>, width: usize, empty: F,
) -> Result<T, E> {
    match batch? {
        Some(page) => Ok(page),
        None => empty(width),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn page_replay_preserves_backing_charges_and_refusals() {
    assert_eq!(page_reservation_step(17, Some(3), |size, owner| (size, owner), |_| panic!()), (17, 3));
    assert_eq!(page_reservation_step(19, None::<u8>, |_, _| panic!(), |size| size), 19);
    assert_eq!(replay_batch_step(Ok::<_, u8>(Some(5)), 2, |_| panic!()), Ok(5));
    assert_eq!(replay_batch_step(Err::<Option<u8>, _>(7), 2, |_| panic!()), Err(7));
    assert_eq!(replay_batch_step(Ok(None), 2, Ok::<_, u8>), Ok(2));
    assert_eq!(replay_batch_step(Ok(None), 0, Err::<u8, _>), Err(0));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pages@.len(),
))]
pub(super) fn page_count<T>(pages: &[T]) -> usize {
    pages.len()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> page < pages@.len(),
    out matches Some(batch) ==> page < pages@.len() && *batch == pages@[page as int],
))]
pub(super) fn page_at<T>(pages: &[T], page: usize) -> Option<&T> {
    if page < page_count(pages) { Some(&pages[page]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    extent is None ==> out == 0,
    extent matches Some(n) ==> out == n,
))]
pub(super) fn page_extent(extent: Option<usize>) -> usize {
    match extent { Some(n) => n, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (column < fields@.len() && column < arrays@.len()),
    out matches Some((field, array)) ==> (
        column < fields@.len() && column < arrays@.len()
        && *field == fields@[column as int] && *array == arrays@[column as int]
    ),
))]
pub(super) fn page_column<'a, F, A>(
    fields: &'a [F], arrays: &'a [A], column: usize,
) -> Option<(&'a F, &'a A)> {
    if column < fields.len() && column < arrays.len() {
        Some((&fields[column], &arrays[column]))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires other matches Some(source) ==> call_requires(compare, (source,)),
    ensures
        other is None ==> !out,
        other matches Some(source) ==> call_ensures(compare, (source,), out),
))]
pub(super) fn same_pages_step<T, F: FnOnce(T) -> bool>(other: Option<T>, compare: F) -> bool {
    match other { Some(source) => compare(source), None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn missing_pages_have_zero_extent_and_no_cells() {
        let pages = [3, 7];
        assert_eq!(page_count(&pages), 2);
        assert_eq!(page_extent(page_at(&pages, 1).copied()), 7);
        assert_eq!(page_extent(page_at(&pages, 2).copied()), 0);
        assert_eq!(page_at(&pages, usize::MAX), None);
        assert_eq!(page_column(&pages, &[5, 9], 1), Some((&7, &9)));
        assert_eq!(page_column(&pages, &[5], 1), None);
        assert_eq!(page_column(&[3], &pages, 1), None);
    }

    #[test]
    fn only_funded_sources_reach_ordered_page_comparison() {
        assert!(!same_pages_step(None::<usize>, |_| panic!()));
        assert!(same_pages_step(Some([1, 2]), |pages| pages == [1, 2]));
        assert!(!same_pages_step(Some([2, 1]), |pages| pages == [1, 2]));
    }

    #[test]
    fn only_empty_input_skips_inventory_and_live_widths_must_fit() {
        let unused = || -> u8 { panic!() };
        assert_eq!(table_inventory_step(0, usize::MAX, unused), Ok(None));
        assert_eq!(table_inventory_step(3, 0, unused), Ok(Some(4096)));
        assert_eq!(table_inventory_step(3, 2, unused), Ok(Some(4608)));
        let last = (usize::MAX - 4096) / 256;
        assert_eq!(table_inventory_step(1, last, unused), Ok(Some(last * 256 + 4096)));
        assert_eq!(table_inventory_step(1, last + 1, || 7), Err(7));
    }

    #[test]
    fn only_compatible_rows_reach_preparation_and_its_refusals_propagate() {
        assert_eq!(gather_ready_step::<u8, _>(false, || panic!()), Ok(false));
        for answer in [Ok(false), Ok(true), Err(7)] {
            assert_eq!(gather_ready_step(true, || answer), answer);
        }
    }

    #[test]
    fn probes_skip_singletons_and_empty_widths_and_preserve_failures() {
        assert_eq!(probe_step::<u8, u8, _>(1, 2, || panic!()), Ok(None));
        assert_eq!(probe_step::<u8, u8, _>(2, 0, || panic!()), Ok(None));
        assert_eq!(probe_step::<u8, u8, _>(2, 1, || Ok(Some(3))), Ok(Some(3)));
        assert_eq!(probe_step::<u8, u8, _>(2, 1, || Err(4)), Err(4));
    }

    #[test]
    fn scratch_rejects_overflow_of_either_slots_or_overhead() {
        assert_eq!(scratch_bytes_step(usize::MAX - 256, 1), Some(usize::MAX));
        assert_eq!(scratch_bytes_step(usize::MAX - 255, 1), None);
        assert_eq!(scratch_bytes_step(usize::MAX, 2), None);
    }

    #[test]
    fn gathered_columns_keep_zero_and_nonzero_null_counts_without_scratch() {
        assert!(matches!(pending_step::<()>(3, None), (3, ColumnInput::Evaluate)));
        assert!(matches!(pending_step::<()>(3, Some(0)), (0, ColumnInput::Gather { nulls: 0 })));
        assert!(matches!(pending_step::<()>(3, Some(2)), (0, ColumnInput::Gather { nulls: 2 })));
    }

    #[test]
    fn a_width_mismatch_or_first_incompatible_cell_ends_the_probe() {
        assert!(gather_row(0, 0, |_| unreachable!()));
        assert!(!gather_row(1, 2, |_| unreachable!()));
        assert!(!gather_row(3, 2, |_| unreachable!()));
        assert!(gather_row(3, 3, |i| i < 3));
        assert!(!gather_row(3, 3, |i| { assert!(i <= 1); i == 0 }));
    }

    #[test]
    fn a_singleton_borrows_only_the_owner_of_a_valid_compatible_cell() {
        assert_eq!(singleton(1, true, true, true, Some(17)), Some(17));
        assert_eq!(singleton(2, true, true, true, Some(17)), None);
        assert_eq!(singleton(1, false, true, true, Some(17)), None);
        assert_eq!(singleton(1, true, false, true, Some(17)), None);
        assert_eq!(singleton(1, true, true, false, Some(17)), None);
        assert_eq!(singleton::<usize>(1, true, true, true, None), None);
    }

    #[test]
    fn gather_keeps_the_exact_parameter_and_row_only_for_matching_types() {
        assert_eq!(gather_cell(Some(((8, 3), true))), Some((8, 3)));
        assert_eq!(gather_cell(Some(((8, 3), false))), None);
        assert_eq!(gather_cell::<(usize, usize)>(None), None);
    }

    #[test]
    fn a_gather_preserves_the_page_or_the_original_non_memory_failure() {
        assert_eq!(gather_result::<_, u8>(Ok(Some(37))), Ok(Some(37)));
        assert_eq!(gather_result::<u8, u8>(Ok(None)), Ok(None));
        assert_eq!(gather_result::<u8, _>(Err((42, true))), Ok(None));
        assert_eq!(gather_result::<u8, _>(Err((43, false))), Err(43));
    }

    #[test]
    fn offsets_precede_allocation_and_nulls_keep_the_full_charge() {
        let last = i32::MAX as usize;
        assert_eq!(plan_gather(2, 1, last), Gather::Copy(last + 4608));
        assert_eq!(plan_gather(2, 2, 0), Gather::Null(4608));
        assert_eq!(plan_gather(usize::MAX, 0, last + 1), Gather::Decline);
        assert_eq!(plan_gather(usize::MAX, 0, last), Gather::Overflow);
    }

    #[test]
    fn a_null_and_an_empty_string_have_equal_cost_but_choose_different_encodings() {
        let last = i32::MAX as usize;
        assert_eq!(measure_cell(last, 1, None, MeasureLimit::Offset), Some((last, 2)));
        assert_eq!(measure_cell(last, 1, Some(0), MeasureLimit::Offset), Some((last, 1)));
        assert_eq!(packing(2, 2, true), Packing::Null);
        assert_eq!(packing(2, 1, true), Packing::Utf8);
        assert_eq!(packing(2, 1, false), Packing::Copy);
    }

    #[test]
    fn an_offset_overflow_can_still_be_measured_for_the_full_gather() {
        let last = i32::MAX as usize;
        assert_eq!(measure_cell(last, 2, Some(1), MeasureLimit::Offset), None);
        assert_eq!(measure_cell(last, 2, Some(1), MeasureLimit::Allocation), Some((last + 1, 2)));
        assert_eq!(measure_cell(usize::MAX, 2, Some(1), MeasureLimit::Allocation), None);
        assert_eq!(measure_cell(0, usize::MAX, None, MeasureLimit::Allocation), None);
    }

    #[test]
    fn values_offsets_and_reservation_limits_are_inclusive() {
        let last = i32::MAX as usize;
        assert_eq!(literal_offset(last - 1, 1), Some(last));
        assert_eq!(literal_offset(last, 1), None);
        assert_eq!(literal_offset(usize::MAX, 1), None);
        assert_eq!(inventory(1, usize::MAX - 4352), Some(usize::MAX));
        assert_eq!(inventory(1, usize::MAX - 4351), None);
        assert_eq!(inventory(usize::MAX / 256 + 1, 0), None);
        assert_eq!(field_bytes(256, usize::MAX - 768), Some(usize::MAX));
        assert_eq!(field_bytes(256, usize::MAX - 767), None);
    }

    #[test]
    fn only_a_plain_compatible_parameter_cell_can_skip_evaluation() {
        assert!(plain_arrow(true, false, true));
        assert!(!plain_arrow(false, false, true));
        assert!(!plain_arrow(true, true, true));
        assert!(!plain_arrow(true, false, false));
        assert!(!cell_allowed(false, false));
        assert!(cell_allowed(false, true));
        assert!(try_gather(2, 1));
        assert!(!try_gather(1, 1));
        assert!(!try_gather(2, 0));
        assert_eq!(scratch_capacity(2, true), 0);
        assert_eq!(scratch_capacity(2, false), 2);
    }
}
