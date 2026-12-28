//! Which SQL SUM arguments require a common exact decimal before aggregation.

use super::expression_step::{SumInputs, sum_widens};
use super::lowering_step::mixes_exact;
use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
