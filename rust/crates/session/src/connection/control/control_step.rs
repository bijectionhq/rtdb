//! Pure control-admission, commit-rollback, COPY-target arity, SHOW memory-bound,
//! and EXECUTE Arrow argument layout state machines carved from `session::connection::control`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EXECUTE_SCRATCH_PER_EXPR: usize = 8192;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EXECUTE_SCHEMA_BASE_BYTES: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EXECUTE_SCHEMA_PER_EXPR: usize = 512;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const FLOAT_LIST_BASE_BYTES: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COMPACT_LIST_BASE_BYTES: usize = 1024;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COMPACT_LIST_PER_ELEM: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RETAINED_LIST_SLACK: usize = 512;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SHOW_DB_BASE_BYTES: usize = 8192;

/// Pure mirror of `txn::basis::Asks` for control-statement admission.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ControlAskKind {
    End,
    Inspection,
    Work,
}

/// Decision for `Session::commit_control` when a prior failure may already have been told.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitControlAction {
    RollbackToldFailure,
    CommitTransaction,
}

/// Arity classification of a `COPY IN` table identifier path.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopyTargetArity {
    TableOnly,
    SchemaAndTable,
    Invalid,
}

/// Element kind of a float list parameter span.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FloatListKind {
    F32,
    F64,
    Other,
}

/// Reservation and compaction decision for `selected_execute_list`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SelectedListStep {
    Admit { bound: usize, must_compact: bool },
    Overflow,
}

/// Eligibility and bound decision for `packed_execute_list`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PackedListStep {
    Use { bound: usize },
    Fallback,
    Overflow,
}

/// What one item of a COALESCE gives while its parameters are read in place.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoalesceStep {
    Select,
    Pass,
    Evaluate,
}

/// What an Arrow parameter gives for a string option.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum StringCell<T> {
    Null,
    Text(T),
    Evaluate,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn ceil_div8(len: usize) -> int {
    (len as int + 7) / 8
}

pub(crate) open spec fn float_width_spec(kind: FloatListKind) -> int {
    match kind {
        FloatListKind::F32 => 4,
        FloatListKind::F64 => 8,
        FloatListKind::Other => 16,
    }
}

} // verus!

/// Classifies what a control statement asks of the current transaction state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is End <==> is_commit_or_rollback,
    out is Inspection <==> (!is_commit_or_rollback && allow_failed_inspection && is_show && !requires_read_tx),
    out is Work <==> (!is_commit_or_rollback && !(allow_failed_inspection && is_show && !requires_read_tx)),
))]
pub(crate) fn control_asks_kind(
    is_commit_or_rollback: bool,
    allow_failed_inspection: bool,
    is_show: bool,
    requires_read_tx: bool,
) -> ControlAskKind {
    if is_commit_or_rollback {
        ControlAskKind::End
    } else if allow_failed_inspection && is_show && !requires_read_tx {
        ControlAskKind::Inspection
    } else {
        ControlAskKind::Work
    }
}

/// Computes `actual + name_len + 256` for reserving evaluated EXECUTE value arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == actual as int + name_len as int + EXECUTE_SCHEMA_BASE_BYTES as int,
    out is None <==> (actual as int + name_len as int + EXECUTE_SCHEMA_BASE_BYTES as int > usize::MAX as int),
))]
pub(crate) fn execute_values_reserve_bytes(actual: usize, name_len: usize) -> Option<usize> {
    if name_len > usize::MAX - EXECUTE_SCHEMA_BASE_BYTES {
        return None;
    }
    let named = name_len + EXECUTE_SCHEMA_BASE_BYTES;
    if actual > usize::MAX - named {
        return None;
    }
    Some(actual + named)
}

/// Decides whether `COMMIT` rolls back a previously told transaction failure or commits normally.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RollbackToldFailure <==> failure_is_told,
    out is CommitTransaction <==> !failure_is_told,
))]
pub(crate) fn commit_control_action(failure_is_told: bool) -> CommitControlAction {
    if failure_is_told {
        CommitControlAction::RollbackToldFailure
    } else {
        CommitControlAction::CommitTransaction
    }
}

/// Classifies a `COPY IN` table identifier list into 1-part, 2-part, or invalid arity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TableOnly <==> parts_len == 1,
    out is SchemaAndTable <==> parts_len == 2,
    out is Invalid <==> (parts_len != 1 && parts_len != 2),
))]
pub(crate) fn copy_target_arity(parts_len: usize) -> CopyTargetArity {
    match parts_len {
        1 => CopyTargetArity::TableOnly,
        2 => CopyTargetArity::SchemaAndTable,
        _ => CopyTargetArity::Invalid,
    }
}

/// Whether stopping a control statement may leave an in-flight write held (`COMMIT` alone).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_commit,
))]
pub(crate) fn control_stopped_write_maybe_held(is_commit: bool) -> bool {
    is_commit
}

/// Returns the byte width per element of a float list parameter span (`4`, `8`, or `16`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == float_width_spec(kind),
))]
pub(crate) fn float_list_elem_width(kind: FloatListKind) -> usize {
    match kind {
        FloatListKind::F32 => 4,
        FloatListKind::F64 => 8,
        FloatListKind::Other => 16,
    }
}

/// Computes the float-list payload reservation `256 + len * width + ceil(len / 8)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == FLOAT_LIST_BASE_BYTES as int + (len as int) * float_width_spec(kind) + ceil_div8(len),
    out is None <==> (FLOAT_LIST_BASE_BYTES as int + (len as int) * float_width_spec(kind) + ceil_div8(len) > usize::MAX as int),
))]
pub(crate) fn float_list_payload_bytes(len: usize, kind: FloatListKind) -> Option<usize> {
    let width = float_list_elem_width(kind);
    let data = if width == 4 {
        if len > usize::MAX / 4 {
            return None;
        }
        len * 4
    } else if width == 8 {
        if len > usize::MAX / 8 {
            return None;
        }
        len * 8
    } else {
        if len > usize::MAX / 16 {
            return None;
        }
        len * 16
    };
    let bitmap = (len / 8) + if len % 8 == 0 { 0 } else { 1 };
    if data > usize::MAX - bitmap {
        return None;
    }
    let body = data + bitmap;
    if body > usize::MAX - FLOAT_LIST_BASE_BYTES {
        return None;
    }
    Some(body + FLOAT_LIST_BASE_BYTES)
}

/// Computes the admission bound and compaction flag for `selected_execute_list`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ((len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int > usize::MAX as int || array_mem_bytes as int + RETAINED_LIST_SLACK as int > usize::MAX as int) ==> out is Overflow,
    ((len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int <= usize::MAX as int && array_mem_bytes as int + RETAINED_LIST_SLACK as int <= usize::MAX as int) ==> (
        out matches SelectedListStep::Admit { bound, must_compact }
        && bound as int == (
            if array_mem_bytes as int + RETAINED_LIST_SLACK as int <= (len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int {
                array_mem_bytes as int + RETAINED_LIST_SLACK as int
            } else {
                (len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int
            }
        )
        && must_compact == (has_nulls || array_mem_bytes as int + RETAINED_LIST_SLACK as int > (len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int)
    ),
))]
pub(crate) fn selected_list_bound_step(
    len: usize,
    array_mem_bytes: usize,
    has_nulls: bool,
) -> SelectedListStep {
    if len > usize::MAX / COMPACT_LIST_PER_ELEM {
        return SelectedListStep::Overflow;
    }
    let scaled = len * COMPACT_LIST_PER_ELEM;
    if scaled > usize::MAX - COMPACT_LIST_BASE_BYTES {
        return SelectedListStep::Overflow;
    }
    let compact = scaled + COMPACT_LIST_BASE_BYTES;
    if array_mem_bytes > usize::MAX - RETAINED_LIST_SLACK {
        return SelectedListStep::Overflow;
    }
    let retained = array_mem_bytes + RETAINED_LIST_SLACK;
    let bound = if retained <= compact { retained } else { compact };
    SelectedListStep::Admit {
        bound,
        must_compact: has_nulls || retained > compact,
    }
}

/// Checks eligibility and computes the admission bound for `packed_execute_list`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (!type_matches || !meta_matches || child_empty || (is_float && has_nulls)) ==> out is Fallback,
    (type_matches && meta_matches && !child_empty && !(is_float && has_nulls) && (
        array_mem_bytes as int + RETAINED_LIST_SLACK as int > usize::MAX as int
        || (is_float && (child_len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int > usize::MAX as int)
    )) ==> out is Overflow,
    (type_matches && meta_matches && !child_empty && !(is_float && has_nulls)
        && array_mem_bytes as int + RETAINED_LIST_SLACK as int <= usize::MAX as int
        && is_float
        && (child_len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int <= usize::MAX as int
        && array_mem_bytes as int + RETAINED_LIST_SLACK as int > (child_len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int) ==> out is Fallback,
    (type_matches && meta_matches && !child_empty && !(is_float && has_nulls)
        && array_mem_bytes as int + RETAINED_LIST_SLACK as int <= usize::MAX as int
        && (!is_float || (
            (child_len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int <= usize::MAX as int
            && array_mem_bytes as int + RETAINED_LIST_SLACK as int <= (child_len as int) * COMPACT_LIST_PER_ELEM as int + COMPACT_LIST_BASE_BYTES as int
        ))) ==> (
        out matches PackedListStep::Use { bound }
        && bound as int == array_mem_bytes as int + RETAINED_LIST_SLACK as int
    ),
))]
pub(crate) fn packed_list_step(
    type_matches: bool,
    meta_matches: bool,
    child_empty: bool,
    is_float: bool,
    has_nulls: bool,
    array_mem_bytes: usize,
    child_len: usize,
) -> PackedListStep {
    if !type_matches || !meta_matches || child_empty {
        return PackedListStep::Fallback;
    }
    if is_float && has_nulls {
        return PackedListStep::Fallback;
    }
    if array_mem_bytes > usize::MAX - RETAINED_LIST_SLACK {
        return PackedListStep::Overflow;
    }
    let bound = array_mem_bytes + RETAINED_LIST_SLACK;
    if is_float {
        if child_len > usize::MAX / COMPACT_LIST_PER_ELEM {
            return PackedListStep::Overflow;
        }
        let scaled = child_len * COMPACT_LIST_PER_ELEM;
        if scaled > usize::MAX - COMPACT_LIST_BASE_BYTES {
            return PackedListStep::Overflow;
        }
        let limit = scaled + COMPACT_LIST_BASE_BYTES;
        if bound > limit {
            return PackedListStep::Fallback;
        }
    }
    PackedListStep::Use { bound }
}

/// Whether `execute_scalar_cell` can forward a cell directly without full decoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (plain || has_extension),
))]
pub(crate) fn execute_scalar_eligible(plain: bool, has_extension: bool) -> bool {
    plain || has_extension
}

/// Whether a `FixedSizeList` width is positive and therefore usable in `execute_list_layout`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> width > 0i32,
))]
pub(crate) fn execute_list_fixed_width_valid(width: i32) -> bool {
    width > 0
}

/// Computes `arg_bound + expr_count * 8192` for `execute_prepared_control` scratch reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == arg_bound as int + (expr_count as int) * EXECUTE_SCRATCH_PER_EXPR as int,
    out is None <==> (arg_bound as int + (expr_count as int) * EXECUTE_SCRATCH_PER_EXPR as int > usize::MAX as int),
))]
pub(crate) fn execute_scratch_bytes(arg_bound: usize, expr_count: usize) -> Option<usize> {
    if expr_count > usize::MAX / EXECUTE_SCRATCH_PER_EXPR {
        return None;
    }
    let exprs = expr_count * EXECUTE_SCRATCH_PER_EXPR;
    if arg_bound > usize::MAX - exprs {
        return None;
    }
    Some(arg_bound + exprs)
}

/// Computes `256 + expr_count * 512` for `execute_arguments` schema reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == EXECUTE_SCHEMA_BASE_BYTES as int + (expr_count as int) * EXECUTE_SCHEMA_PER_EXPR as int,
    out is None <==> (EXECUTE_SCHEMA_BASE_BYTES as int + (expr_count as int) * EXECUTE_SCHEMA_PER_EXPR as int > usize::MAX as int),
))]
pub(crate) fn execute_schema_charge_bytes(expr_count: usize) -> Option<usize> {
    if expr_count > usize::MAX / EXECUTE_SCHEMA_PER_EXPR {
        return None;
    }
    let exprs = expr_count * EXECUTE_SCHEMA_PER_EXPR;
    if exprs > usize::MAX - EXECUTE_SCHEMA_BASE_BYTES {
        return None;
    }
    Some(exprs + EXECUTE_SCHEMA_BASE_BYTES)
}

/// Adds `text_len * 4` to a running `SHOW` reservation bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == acc as int + (text_len as int) * 4,
    out is None <==> (acc as int + (text_len as int) * 4 > usize::MAX as int),
))]
pub(crate) fn show_field_bound_add(acc: usize, text_len: usize) -> Option<usize> {
    if text_len > usize::MAX / 4 {
        return None;
    }
    let scaled = text_len * 4;
    if acc > usize::MAX - scaled {
        return None;
    }
    Some(acc + scaled)
}

/// Adds `8192 + name_len * 4` for one visible database entry in `SHOW latest_completed_txs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == acc as int + SHOW_DB_BASE_BYTES as int + (name_len as int) * 4,
    out is None <==> (acc as int + SHOW_DB_BASE_BYTES as int + (name_len as int) * 4 > usize::MAX as int),
))]
pub(crate) fn show_db_bound_add(acc: usize, name_len: usize) -> Option<usize> {
    if name_len > usize::MAX / 4 {
        return None;
    }
    let scaled = name_len * 4;
    if scaled > usize::MAX - SHOW_DB_BASE_BYTES {
        return None;
    }
    let entry = scaled + SHOW_DB_BASE_BYTES;
    if acc > usize::MAX - entry {
        return None;
    }
    Some(acc + entry)
}

/// Whether `SHOW TRANSACTION ISOLATION LEVEL` reports `"serializable"` (read-write) vs `"read committed"`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_read_write,
))]
pub(crate) fn show_isolation_is_serializable(is_read_write: bool) -> bool {
    is_read_write
}

/// Whether a COALESCE parameter cell is selected (not SQL NULL, or explicitly undefined).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(is_null && !is_undefined),
))]
pub(crate) fn parameter_cell_selected(is_null: bool, is_undefined: bool) -> bool {
    !(is_null && !is_undefined)
}

/// Adds `text_len * 4` for a part that the SHOW has, and nothing for one that it lacks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    text_len is None ==> out == Some(acc),
    text_len matches Some(len) ==> (out matches Some(bytes) ==> bytes as int == acc as int + (len as int) * 4),
    text_len matches Some(len) ==> (out is None <==> (acc as int + (len as int) * 4 > usize::MAX as int)),
))]
pub(crate) fn show_part_bound_add(acc: usize, text_len: Option<usize>) -> Option<usize> {
    match text_len {
        Some(len) => show_field_bound_add(acc, len),
        None => Some(acc),
    }
}

/// `cell` tells whether the item's parameter is null and whether it is undefined. An item without a parameter
/// is passed only when it is a null literal: every other expression has to be evaluated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Select <==> (cell matches Some((is_null, is_undefined)) && !(is_null && !is_undefined)),
    out is Evaluate <==> (cell is None && !null_literal),
))]
pub(crate) fn coalesce_step(cell: Option<(bool, bool)>, null_literal: bool) -> CoalesceStep {
    match cell {
        Some((is_null, is_undefined)) => {
            if parameter_cell_selected(is_null, is_undefined) { CoalesceStep::Select } else { CoalesceStep::Pass }
        }
        None => if null_literal { CoalesceStep::Pass } else { CoalesceStep::Evaluate },
    }
}

/// Null wins over the text beneath it, and a cell without text is evaluated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> (is_null && !is_undefined),
    out matches StringCell::Text(told) ==> text == Some(told),
    out is Evaluate <==> (!(is_null && !is_undefined) && text is None),
))]
pub(crate) fn string_cell<T>(is_null: bool, is_undefined: bool, text: Option<T>) -> StringCell<T> {
    if !parameter_cell_selected(is_null, is_undefined) { return StringCell::Null; }
    match text {
        Some(text) => StringCell::Text(text),
        None => StringCell::Evaluate,
    }
}

/// Whether the selected range of a list is forwarded: a plain float list with an element.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (plain && !empty && is_float),
))]
pub(crate) fn selected_list_forwards(plain: bool, empty: bool, is_float: bool) -> bool {
    plain && !empty && is_float
}
