//! Pure comparison-arity, equality-mode, arrow-fast-path, truth-column scratch, and quantified
//! `id_eq_any` fold state machines carved from `lang::functions::comparison`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Both list representations supply the collection and its logical length together.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IdEqArray<T> {
    Null,
    NonList,
    List { items: T, len: usize },
}

/// Only a nonempty array and a present needle can start a scan.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IdEqAnyStart<N, T> {
    NullArray,
    NonList,
    EmptyList,
    NullNeedle,
    Scan { needle: N, items: T },
}

/// One step of the 3-valued OR fold inside `_id_eq_any`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: quantified_membership
pub(crate) enum IdEqAnyStep {
    NoMatch,
    Unknown,
    Matched,
}

/// Whether a binary comparison or equality callable received its required 2 arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (arg_count == 2),
))]
pub(crate) fn binary_arity_valid(arg_count: usize) -> bool {
    arg_count == 2
}

/// Result of XTQL strict equality `===`: two sets are never equal; otherwise `values_equal`.
#[cfg_attr(verus_keep_ghost, verus_spec(eq =>
    ensures
        eq == (!both_sets && values_equal),
))]
pub(crate) fn strict_eq_result(both_sets: bool, values_equal: bool) -> bool {
    !both_sets && values_equal
}

/// Result of `_same_value`: true when both sides are absent/null or `Value::is_same` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == ((a_null && b_null) || is_same),
))]
pub(crate) fn same_value_result(a_null: bool, b_null: bool, is_same: bool) -> bool {
    (a_null && b_null) || is_same
}

/// Result of `IS DISTINCT FROM` as the exact negation of `IS NOT DISTINCT FROM`.
#[cfg_attr(verus_keep_ghost, verus_spec(distinct =>
    ensures
        distinct == !not_distinct,
))]
pub(crate) fn distinct_from_result(not_distinct: bool) -> bool {
    !not_distinct
}

/// Whether an ordered comparison short-circuits to unknown/null because either operand is null.
#[cfg_attr(verus_keep_ghost, verus_spec(short =>
    ensures
        short == (a_null || b_null),
))]
pub(crate) fn cmp_short_circuits_null(a_null: bool, b_null: bool) -> bool {
    a_null || b_null
}

/// Whether two Arrow operands share a supported comparison type for the direct columnar path.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (left_present && right_present && same_type),
))]
pub(crate) fn arrow_types_comparable(
    left_present: bool,
    right_present: bool,
    same_type: bool,
) -> bool {
    left_present && right_present && same_type
}

/// Whether a column field carries no custom logical metadata blocking the direct Arrow comparison path.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == metadata_empty,
))]
pub(crate) fn arrow_column_metadata_eligible(metadata_empty: bool) -> bool {
    metadata_empty
}

/// Converts a trichotomous ordering `(is_less, is_greater)` into `-1`, `0`, or `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(s =>
    requires
        !(is_less && is_greater),
    ensures
        is_less ==> s == -1i32,
        is_greater ==> s == 1i32,
        (!is_less && !is_greater) ==> s == 0i32,
))]
pub(crate) fn ordering_to_signum(is_less: bool, is_greater: bool) -> i32 {
    if is_less {
        -1
    } else if is_greater {
        1
    } else {
        0
    }
}

/// SQL truth tests treat both absence and non-booleans as unknown.
/// Only absence is a valid unknown operand for `NOT`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TruthInput {
    Absent,
    Boolean(bool),
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> !(input is Boolean),
        input matches TruthInput::Boolean(held) ==> out == Some(held),
))]
pub(crate) fn sql_truth(input: TruthInput) -> Option<bool> {
    match input {
        TruthInput::Boolean(held) => Some(held),
        TruthInput::Absent | TruthInput::Other => None,
    }
}

/// Result of XTQL `boolean(x)`: false only for absent, null, undefined, or `false`.
#[cfg_attr(verus_keep_ghost, verus_spec(truth =>
    ensures
        truth <==> (input is Other || input == TruthInput::Boolean(true)),
))]
pub(crate) fn boolean_truth_value(input: TruthInput) -> bool {
    !matches!(input, TruthInput::Absent | TruthInput::Boolean(false))
}

/// Whether `NOT` admits its operand (absent, null, undefined, or boolean).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (input is Absent || input is Boolean),
))]
pub(crate) fn not_operand_admissible(input: TruthInput) -> bool {
    !matches!(input, TruthInput::Other)
}

/// Computes `ceil(len / 8) * 2` scratch bytes for direct `BooleanArray` truth evaluation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == ((len as int + 7) / 8) * 2,
        out is None ==> ((len as int + 7) / 8) * 2 > usize::MAX as int,
))]
pub(crate) fn truth_column_scratch_bytes(len: usize) -> Option<usize> {
    let whole = len / 8;
    let rem = len % 8;
    let ceil_bytes = if rem == 0 { whole } else { whole + 1 };
    ceil_bytes.checked_mul(2)
}

/// Initial dispatch for `_id_eq_any(needle, array)` before scanning elements.
#[cfg_attr(verus_keep_ghost, verus_spec(start =>
    ensures match array {
        IdEqArray::Null => start is NullArray,
        IdEqArray::NonList => start is NonList,
        IdEqArray::List { items, len } => if len == 0 { start is EmptyList } else {
            match needle {
                None => start is NullNeedle,
                Some(key) => start == IdEqAnyStart::Scan { needle: key, items },
            }
        },
    },
))]
pub(crate) fn id_eq_any_start<N, T>(needle: Option<N>, array: IdEqArray<T>) -> IdEqAnyStart<N, T> {
    match array {
        IdEqArray::Null => IdEqAnyStart::NullArray,
        IdEqArray::NonList => IdEqAnyStart::NonList,
        IdEqArray::List { items, len } => {
            if len == 0 {
                return IdEqAnyStart::EmptyList;
            }
            match needle {
                None => IdEqAnyStart::NullNeedle,
                Some(needle) => IdEqAnyStart::Scan { needle, items },
            }
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// False preserves the prefix, true settles it, and unknown raises only a false prefix.
// lean-link: quantified_membership = RTDB.Query.Relational.disj
pub(crate) open spec fn id_eq_any_fold_step_spec(found: IdEqAnyStep, equal: Option<bool>) -> IdEqAnyStep {
    match equal {
        Some(true) => IdEqAnyStep::Matched,
        Some(false) => found,
        None => match found {
            IdEqAnyStep::NoMatch => IdEqAnyStep::Unknown,
            _ => found,
        },
    }
}

}

/// A match is terminal, even after an unknown comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        step == id_eq_any_fold_step_spec(found, equal),
        step is Matched <==> (found is Matched || equal == Some(true)),
        step is NoMatch <==> (found is NoMatch && equal == Some(false)),
        step is Unknown <==> ((found is Unknown && equal != Some(true)) || (found is NoMatch && equal is None)),
))]
pub(crate) fn id_eq_any_fold_step(found: IdEqAnyStep, equal: Option<bool>) -> IdEqAnyStep {
    match (found, equal) {
        (IdEqAnyStep::Matched, _) | (_, Some(true)) => IdEqAnyStep::Matched,
        (IdEqAnyStep::NoMatch, Some(false)) => IdEqAnyStep::NoMatch,
        (IdEqAnyStep::Unknown, Some(false)) | (_, None) => IdEqAnyStep::Unknown,
    }
}

/// Selects `IS TRUE` (`true`) vs `IS FALSE` (`false`) mode for `truth_column`.
#[cfg_attr(verus_keep_ghost, verus_spec(is_true_mode =>
    ensures
        is_true_mode == expected,
))]
pub(crate) fn truth_test_is_true_mode(expected: bool) -> bool {
    expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (found is Matched) <==> (out == Some(true)),
    (found is NoMatch) <==> (out == Some(false)),
    (found is Unknown) <==> (out is None),
))]
pub(crate) fn membership_truth(found: IdEqAnyStep) -> Option<bool> {
    match found {
        IdEqAnyStep::Matched => Some(true),
        IdEqAnyStep::NoMatch => Some(false),
        IdEqAnyStep::Unknown => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unknown_membership_is_distinct_from_a_completed_miss() {
    assert_eq!(membership_truth(IdEqAnyStep::Unknown), None);
    assert_eq!(membership_truth(IdEqAnyStep::NoMatch), Some(false));
    assert_eq!(membership_truth(IdEqAnyStep::Matched), Some(true));
}
