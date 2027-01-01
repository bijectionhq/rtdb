//! Pure parameter-slot allocation, read-syntax cacheability, token-split,
//! ranked-table naming and XTQL arity/metadata state machines carved from `sql::parse`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CACHEABLE_READ_OVERHEAD: usize = 1024;

/// Outcome of allocating a SQL parameter slot (`?` anonymous or `$n` one-based).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParamAllocStep {
    Assigned { index: usize, next_anonymous: usize },
    InvalidZeroIndex,
    CountOverflow,
}

/// Arity verdict for an embedded `XTQL` function call.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum XtqlArityVerdict {
    NotFunction,
    Matched,
    Mismatch,
}

/// Dispatch decision when a tokenized SQL input is empty or non-empty after stripping trailing `;`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EmptyTokensAction {
    TrailingSemiError,
    EmptyBatch,
    SplitStatements,
}

/// Ordering of projection traversal in `OperandResolver::visit_select`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionOrder {
    BeforeFrom,
    AfterHaving,
}

/// A table function that ranks the stored rows of a table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RankedTable {
    Search,
    Nearest,
    Hybrid,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn sat_add_usize(a: usize, b: usize) -> usize {
    if a as int + b as int > usize::MAX as int {
        usize::MAX
    } else {
        (a as int + b as int) as usize
    }
}

} // verus!

/// Computes the cacheable read-syntax reservation `text_len * 4 + 1024`, or `None` if the
/// statement is not a plain full-input query without inline XTQL or overflows `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (!is_query || is_explain || !inline_xtql_empty || span_start != 0 || span_end != input_len) ==> out is None,
    (is_query && !is_explain && inline_xtql_empty && span_start == 0 && span_end == input_len && (text_len as int) * 4 + CACHEABLE_READ_OVERHEAD as int > usize::MAX as int) ==> out is None,
    (is_query && !is_explain && inline_xtql_empty && span_start == 0 && span_end == input_len && (text_len as int) * 4 + CACHEABLE_READ_OVERHEAD as int <= usize::MAX as int) ==> (
        out matches Some(bytes)
        && bytes as int == (text_len as int) * 4 + CACHEABLE_READ_OVERHEAD as int
    ),
))]
pub(crate) fn cacheable_read_bytes_step(
    is_query: bool,
    is_explain: bool,
    inline_xtql_empty: bool,
    span_start: usize,
    span_end: usize,
    input_len: usize,
    text_len: usize,
) -> Option<usize> {
    if !is_query || is_explain || !inline_xtql_empty || span_start != 0 || span_end != input_len {
        return None;
    }
    if text_len > usize::MAX / 4 {
        return None;
    }
    let scaled = text_len * 4;
    if scaled > usize::MAX - CACHEABLE_READ_OVERHEAD {
        return None;
    }
    Some(scaled + CACHEABLE_READ_OVERHEAD)
}

/// Allocates a zero-based parameter index from an anonymous `?` or explicit 1-based `$n` slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (slot is None && next_anonymous == usize::MAX) ==> out is CountOverflow,
    (slot is None && next_anonymous < usize::MAX) ==> (
        out matches ParamAllocStep::Assigned { index, next_anonymous: next }
        && index == next_anonymous
        && next == next_anonymous + 1
    ),
    slot matches Some(one_based) ==> {
        &&& (one_based == 0 ==> out is InvalidZeroIndex)
        &&& (one_based > 0 ==> (
            out matches ParamAllocStep::Assigned { index, next_anonymous: next }
            && index == one_based - 1
            && next == next_anonymous
        ))
    },
))]
pub(crate) fn allocate_param_step(next_anonymous: usize, slot: Option<usize>) -> ParamAllocStep {
    match slot {
        None => {
            if next_anonymous == usize::MAX {
                ParamAllocStep::CountOverflow
            } else {
                ParamAllocStep::Assigned {
                    index: next_anonymous,
                    next_anonymous: next_anonymous + 1,
                }
            }
        }
        Some(one_based) => {
            if one_based == 0 {
                ParamAllocStep::InvalidZeroIndex
            } else {
                ParamAllocStep::Assigned {
                    index: one_based - 1,
                    next_anonymous,
                }
            }
        }
    }
}

/// Updates the running SQL parameter count after claiming zero-based `claimed_index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        claimed_index < usize::MAX,
    ensures
        out >= current_count,
        out >= claimed_index + 1,
        (current_count >= claimed_index + 1) ==> out == current_count,
        (current_count < claimed_index + 1) ==> out == claimed_index + 1,
))]
pub(crate) fn claim_param_count(current_count: usize, claimed_index: usize) -> usize {
    let needed = claimed_index + 1;
    if current_count >= needed {
        current_count
    } else {
        needed
    }
}

/// Computes the exclusive end of anonymous parameter indices allocated for an XTQL function of `arity`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> end as int == next_anonymous as int + arity as int,
    out is None <==> (next_anonymous as int + arity as int > usize::MAX as int),
))]
pub(crate) fn xtql_anonymous_param_end(next_anonymous: usize, arity: usize) -> Option<usize> {
    if next_anonymous > usize::MAX - arity {
        None
    } else {
        Some(next_anonymous + arity)
    }
}

/// Checks whether the bound argument list length matches an embedded XTQL function's arity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotFunction <==> expected_arity is None,
    out is Matched <==> (expected_arity matches Some(e) && e == got_len),
    out is Mismatch <==> (expected_arity matches Some(e) && e != got_len),
))]
pub(crate) fn xtql_arity_verdict(expected_arity: Option<usize>, got_len: usize) -> XtqlArityVerdict {
    match expected_arity {
        None => XtqlArityVerdict::NotFunction,
        Some(expected) => {
            if expected == got_len {
                XtqlArityVerdict::Matched
            } else {
                XtqlArityVerdict::Mismatch
            }
        }
    }
}

/// Computes saturating metadata bytes `struct_size + text_len + params_bytes` for an `InlineXtql` entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == sat_add_usize(sat_add_usize(struct_size, text_len), params_bytes),
))]
pub(crate) fn xtql_metadata_bytes(
    struct_size: usize,
    text_len: usize,
    params_bytes: usize,
) -> usize {
    let a = if struct_size > usize::MAX - text_len {
        usize::MAX
    } else {
        struct_size + text_len
    };
    if a > usize::MAX - params_bytes {
        usize::MAX
    } else {
        a + params_bytes
    }
}

/// Decides how `parse_syntax_in` handles an input after stripping a single trailing semicolon.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TrailingSemiError <==> (tokens_empty && has_trailing_semi),
    out is EmptyBatch <==> (tokens_empty && !has_trailing_semi),
    out is SplitStatements <==> !tokens_empty,
))]
pub(crate) fn empty_tokens_action(
    tokens_empty: bool,
    has_trailing_semi: bool,
) -> EmptyTokensAction {
    if tokens_empty {
        if has_trailing_semi {
            EmptyTokensAction::TrailingSemiError
        } else {
            EmptyTokensAction::EmptyBatch
        }
    } else {
        EmptyTokensAction::SplitStatements
    }
}

/// Computes the saturating syntax memory scope limit `sql_len + token_storage`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == sat_add_usize(sql_len, token_storage),
))]
pub(crate) fn syntax_budget_limit(sql_len: usize, token_storage: usize) -> usize {
    if sql_len > usize::MAX - token_storage {
        usize::MAX
    } else {
        sql_len + token_storage
    }
}

/// Converts a 0-based byte offset to a 1-based error position without wrapping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == sat_add_usize(zero_based_start, 1usize),
))]
pub(crate) fn one_based_position(zero_based_start: usize) -> usize {
    if zero_based_start == usize::MAX {
        usize::MAX
    } else {
        zero_based_start + 1
    }
}

/// Converts a 1-based snapshot setting parameter index into a 0-based index, rejecting `$0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(idx) ==> (one_based > 0 && idx == one_based - 1),
    out is None <==> one_based == 0,
))]
pub(crate) fn snapshot_param_index(one_based: usize) -> Option<usize> {
    if one_based == 0 {
        None
    } else {
        Some(one_based - 1)
    }
}

/// Chooses whether `OperandResolver::visit_select` visits projection items before `FROM` or after `HAVING`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is AfterHaving <==> from_pipeline,
    out is BeforeFrom <==> !from_pipeline,
))]
pub(crate) fn select_projection_order(from_pipeline: bool) -> ProjectionOrder {
    if from_pipeline {
        ProjectionOrder::AfterHaving
    } else {
        ProjectionOrder::BeforeFrom
    }
}

/// The ranking that an unqualified table function of this normalized name asks for. A quoted name asks for none.
/// Every other table function computes its rows from its arguments alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if quoted { None }
        else if name@ == "rtdb_search"@ { Some(RankedTable::Search) }
        else if name@ == "rtdb_nearest"@ { Some(RankedTable::Nearest) }
        else if name@ == "rtdb_hybrid"@ { Some(RankedTable::Hybrid) }
        else { None },
    out is Some <==> !quoted
        && (name@ == "rtdb_search"@ || name@ == "rtdb_nearest"@ || name@ == "rtdb_hybrid"@),
))]
pub(crate) fn ranked_table_step(quoted: bool, name: &str) -> Option<RankedTable> {
    if quoted { return None; }
    if name == "rtdb_search" { return Some(RankedTable::Search); }
    if name == "rtdb_nearest" { return Some(RankedTable::Nearest); }
    if name == "rtdb_hybrid" { return Some(RankedTable::Hybrid); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_anonymous_parameters_advance_the_cursor() {
    use ParamAllocStep::{Assigned, CountOverflow, InvalidZeroIndex};

    assert_eq!(allocate_param_step(3, None), Assigned { index: 3, next_anonymous: 4 });
    assert_eq!(allocate_param_step(3, Some(4)), Assigned { index: 3, next_anonymous: 3 });
    assert_eq!(allocate_param_step(usize::MAX, None), CountOverflow);
    assert_eq!(allocate_param_step(usize::MAX, Some(0)), InvalidZeroIndex);
    assert_eq!(allocate_param_step(usize::MAX, Some(1)), Assigned { index: 0, next_anonymous: usize::MAX });
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_an_unquoted_ranking_name_ranks_stored_rows() {
    for (name, ranked) in [
        ("rtdb_search", Some(RankedTable::Search)),
        ("rtdb_nearest", Some(RankedTable::Nearest)),
        ("rtdb_hybrid", Some(RankedTable::Hybrid)),
        ("generate_series", None),
        ("RTDB_SEARCH", None),
        ("", None),
    ] {
        assert_eq!(ranked_table_step(false, name), ranked, "{name}");
        assert_eq!(ranked_table_step(true, name), None, "{name}");
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum RowAction {
    Erase,
    Modify,
    Insert(bool),
    Read,
    Metadata,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> action is Erase,
    out.1 <==> !(action is Erase || action is Read),
    out.2 == match action {
        RowAction::Insert(stored) => stored,
        RowAction::Metadata => false,
        _ => true,
    },
))]
pub(crate) fn row_rights(action: RowAction) -> (bool, bool, bool) {
    match action {
        RowAction::Erase => (true, false, true),
        RowAction::Modify => (false, true, true),
        RowAction::Insert(stored) => (false, true, stored),
        RowAction::Read => (false, false, true),
        RowAction::Metadata => (false, true, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    detail matches Some(message) ==> out == message,
    detail is None ==> out@ == "null"@,
))]
pub(crate) fn timestamp_detail(detail: Option<&str>) -> &str {
    match detail {
        Some(message) => message,
        None => "null",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if period { Some(name) } else { None },
))]
pub(crate) fn retain_period_name<T>(period: bool, name: T) -> Option<T> {
    if period { Some(name) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> index is None,))]
pub(crate) fn needs_slot(index: Option<usize>) -> bool {
    index.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum matches Some(i) ==> i < usize::MAX,
    ensures
        maximum is None ==> out == current,
        maximum matches Some(i) ==> out == if i < current { current as int } else { i + 1 },
))]
pub(crate) fn xtql_slot_count(current: usize, maximum: Option<usize>) -> usize {
    match maximum {
        None => current,
        Some(i) => claim_param_count(current, i),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn insert_rights_and_xtql_slots_depend_on_the_actual_inputs() {
    assert_eq!(row_rights(RowAction::Insert(false)), (false, true, false));
    assert_eq!(row_rights(RowAction::Insert(true)), (false, true, true));
    assert_eq!(row_rights(RowAction::Erase), (true, false, true));
    assert_eq!(xtql_slot_count(3, None), 3);
    assert_eq!(xtql_slot_count(3, Some(1)), 3);
    assert_eq!(xtql_slot_count(3, Some(3)), 4);
    assert!(!needs_slot(Some(0)));
    assert_eq!(timestamp_detail(None), "null");
    assert_eq!(retain_period_name(false, "x"), None);
}
