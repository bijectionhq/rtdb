//! Scalar membership for arithmetic widening and exact decimal SUM coercion.

use super::expression_step::{SumInputs, sum_widens};
use super::lowering_step::mixes_exact;
use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A union may contain both REAL and signed integer legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> (seen.0 || matches!(*scalar, ScalarType::F32)),
    out.1 <==> (seen.1 || matches!(*scalar, ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)),
))]
pub(super) fn numeric_leg_step(seen: (bool, bool), scalar: &ScalarType) -> (bool, bool) {
    match scalar {
        ScalarType::F32 => (true, seen.1),
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => (seen.0, true),
        _ => seen,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn arithmetic_membership_retains_both_kinds_in_either_order() {
    use ScalarType as S;
    let empty = (false, false);
    assert_eq!(numeric_leg_step(numeric_leg_step(empty, &S::F64), &S::U64), empty);
    for integer in [S::I8, S::I16, S::I32, S::I64] {
        assert_eq!(numeric_leg_step(numeric_leg_step(empty, &integer), &S::F32), (true, true));
        assert_eq!(numeric_leg_step(numeric_leg_step(empty, &S::F32), &integer), (true, true));
    }
}

/// A float, unsigned integer or nonnumeric leg ends exact decimal coercion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *scalar {
        ScalarType::Decimal { .. } => match seen {
            None | Some(SumInputs::Decimals) => Some(SumInputs::Decimals),
            _ => Some(SumInputs::Mixed),
        },
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => match seen {
            None | Some(SumInputs::Integers) => Some(SumInputs::Integers),
            _ => Some(SumInputs::Mixed),
        },
        _ => None,
    },
))]
pub(super) fn include_scalar(seen: Option<SumInputs>, scalar: &ScalarType) -> Option<SumInputs> {
    let next = match scalar {
        ScalarType::Decimal { .. } => SumInputs::Decimals,
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => SumInputs::Integers,
        _ => return None,
    };
    Some(match seen {
        Some(prior) => sum_widens(prior, next),
        None => next,
    })
}

/// Preserve the promoted precision and scale, including a negative scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (inputs, *promoted) {
        (SumInputs::Mixed, ScalarType::Decimal { precision, scale, .. }) => Some((precision, scale)),
        _ => None,
    },
))]
pub(super) fn cast_shape(inputs: SumInputs, promoted: &ScalarType) -> Option<(i32, i32)> {
    let decimal = match promoted {
        ScalarType::Decimal { precision, scale, .. } => Some((*precision, *scale)),
        _ => None,
    };
    mixes_exact(inputs, decimal)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_signed_integers_and_decimals_share_the_promoted_shape() {
    use ScalarType as S;
    let decimal = S::Decimal { precision: 42, scale: 7, bit_width: 256 };
    for integer in [S::I8, S::I16, S::I32, S::I64] {
        let both = include_scalar(include_scalar(None, &decimal), &integer);
        assert_eq!(both, Some(SumInputs::Mixed));
        assert_eq!(both, include_scalar(include_scalar(None, &integer), &decimal));
        assert_eq!(cast_shape(both.unwrap(), &decimal), Some((42, 7)));
        assert_eq!(cast_shape(both.unwrap(), &integer), None);
        assert_eq!(include_scalar(both, &S::U64), None);
        assert_eq!(include_scalar(both, &S::F32), None);
    }
    assert_eq!(cast_shape(SumInputs::Decimals, &decimal), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *scalar {
        ScalarType::I8 => Some(8u8),
        ScalarType::I16 => Some(16u8),
        ScalarType::I32 => Some(32u8),
        ScalarType::I64 => Some(64u8),
        _ => None,
    },
))]
pub(super) fn signed_width(scalar: &ScalarType) -> Option<u8> {
    match scalar {
        ScalarType::I8 => Some(8),
        ScalarType::I16 => Some(16),
        ScalarType::I32 => Some(32),
        ScalarType::I64 => Some(64),
        _ => None,
    }
}
