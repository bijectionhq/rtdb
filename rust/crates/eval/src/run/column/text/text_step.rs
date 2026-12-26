//! What the text operators decide for one row from the presence, the layout and the type of its operands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one cell of a direct column gives to a text operator.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellText {
    /// The physical layout is not one that is read directly.
    Unfamiliar,
    /// SQL NULL.
    Null,
    /// The array holds plain text.
    Text,
}

/// What a concatenation makes of one row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinedRow {
    /// An operand that is needed cannot be read directly.
    Decline,
    Null,
    Join,
}

/// How LIKE judges one row of a computed pattern.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LikeRow {
    Null,
    /// Both columns hold nothing but text.
    Text,
    /// The two values are read, and their types decide.
    Values,
}

/// What becomes of an error that an operand raised.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ErrorAct {
    /// The operand counts as absent.
    Absent,
    /// The operator says in its own words which type it asks for.
    Reword,
    Raise,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn joined(left: Option<bool>, right: Option<bool>) -> JoinedRow {
    if left == Some(false) || (left == Some(true) && right == Some(false)) {
        JoinedRow::Null
    } else if left == Some(true) && right == Some(true) {
        JoinedRow::Join
    } else {
        JoinedRow::Decline
    }
}

pub(super) open spec fn answered(matched: bool, negated: bool) -> bool {
    if negated { !matched } else { matched }
}
}

/// What a cell gives, whose array has `rows` rows, a field without metadata where it is `bare`, and the two types as told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Text <==> row < rows && bare && !null_type && text_type,
        out is Null <==> row < rows && bare && null_type,
))]
pub(super) fn cell_text(row: usize, rows: usize, bare: bool, null_type: bool, text_type: bool) -> CellText {
    if row >= rows || !bare {
        CellText::Unfamiliar
    } else if null_type {
        CellText::Null
    } else if text_type {
        CellText::Text
    } else {
        CellText::Unfamiliar
    }
}

/// What the concatenation of two operands gives. An operand says whether it has a text, or nothing where it cannot be read
/// directly. A null on the left decides before the right operand counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(left, right),
))]
pub(super) fn joined_row(left: Option<bool>, right: Option<bool>) -> JoinedRow {
    match (left, right) {
        (Some(false), _) => JoinedRow::Null,
        (Some(true), Some(true)) => JoinedRow::Join,
        (Some(true), Some(false)) => JoinedRow::Null,
        _ => JoinedRow::Decline,
    }
}

/// Whether a LIKE is null for each row without a look at its input. An input that selects a payload is evaluated first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null_pattern && !selects_input))]
pub(super) fn is_null_like(null_pattern: bool, selects_input: bool) -> bool {
    null_pattern && !selects_input
}

/// The answer of LIKE, or of NOT LIKE where it is `negated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answered(matched, negated),
))]
pub(super) fn like_holds(matched: bool, negated: bool) -> bool {
    matched != negated
}

/// Whether a score is asked for that no admitted statistics can give.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> probed && !admitted))]
pub(super) fn lacks_statistics(probed: bool, admitted: bool) -> bool {
    probed && !admitted
}

/// Whether both operands of LIKE are columns of text alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> input && pattern))]
pub(super) fn both_text(input: bool, pattern: bool) -> bool {
    input && pattern
}

/// How a row of LIKE is judged. A null operand answers before any type counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Null <==> !present,
        out is Text <==> present && text_only,
))]
pub(super) fn like_row(present: bool, text_only: bool) -> LikeRow {
    if !present {
        LikeRow::Null
    } else if text_only {
        LikeRow::Text
    } else {
        LikeRow::Values
    }
}

/// What becomes of an error. Only a mismatch of types is taken for an absent operand or told anew.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Raise <==> !mismatch,
        out is Absent <==> mismatch && optional,
))]
pub(super) fn error_act(mismatch: bool, optional: bool) -> ErrorAct {
    if !mismatch {
        ErrorAct::Raise
    } else if optional {
        ErrorAct::Absent
    } else {
        ErrorAct::Reword
    }
}
