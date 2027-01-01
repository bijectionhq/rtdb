//! Which aggregate runs over flat cells, by the types of its argument and its answer, and how an integer sum becomes one.
//!
//! [`kind_of`] gives an aggregate its kind and [`input_of`] the type of the cells that the kind reads. Both follow one table,
//! `computes`, so an aggregate never reads the cells of another type. [`integer_result`] narrows an exact sum once to the type
//! of the answer. Verus area `aggregate_types` checks the code.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::logical::ScalarType, rtdb_scalar::sum_total};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An aggregate that has a flat form for some types.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fold {
    Sum,
    /// Refuses a finite sum that no double holds.
    SqlSum,
    Average,
    Min,
    Max,
    Every,
    Any,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorizedKind {
    SumI64,
    AvgI64,
    SumF64,
    /// Refuses a finite sum that no double holds.
    SqlSumF64,
    AvgF64,
    MinI64,
    MaxI64,
    MinF64,
    MaxF64,
    MinUtf8,
    MaxUtf8,
    Every,
    Any,
}

/// An exact integer sum as the answer of an aggregate.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IntegerResult {
    I64(i64),
    I32(i32),
    /// The answer is a float of 64 bits, or of 32 where it is not `wide`, to which the sum rounds.
    Float { wide: bool },
    /// The type of the answer does not hold the sum.
    Overflow,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The aggregate of each kind with the types of its argument and its answer.
pub open spec fn computes(kind: VectorizedKind) -> (Fold, ScalarType, ScalarType) {
    match kind {
        VectorizedKind::SumI64 => (Fold::Sum, ScalarType::I64, ScalarType::I64),
        VectorizedKind::AvgI64 => (Fold::Average, ScalarType::I64, ScalarType::F64),
        VectorizedKind::SumF64 => (Fold::Sum, ScalarType::F64, ScalarType::F64),
        VectorizedKind::SqlSumF64 => (Fold::SqlSum, ScalarType::F64, ScalarType::F64),
        VectorizedKind::AvgF64 => (Fold::Average, ScalarType::F64, ScalarType::F64),
        VectorizedKind::MinI64 => (Fold::Min, ScalarType::I64, ScalarType::I64),
        VectorizedKind::MaxI64 => (Fold::Max, ScalarType::I64, ScalarType::I64),
        VectorizedKind::MinF64 => (Fold::Min, ScalarType::F64, ScalarType::F64),
        VectorizedKind::MaxF64 => (Fold::Max, ScalarType::F64, ScalarType::F64),
        VectorizedKind::MinUtf8 => (Fold::Min, ScalarType::Utf8, ScalarType::Utf8),
        VectorizedKind::MaxUtf8 => (Fold::Max, ScalarType::Utf8, ScalarType::Utf8),
        VectorizedKind::Every => (Fold::Every, ScalarType::Bool, ScalarType::Bool),
        VectorizedKind::Any => (Fold::Any, ScalarType::Bool, ScalarType::Bool),
    }
}

/// A sum of integers is one under both rules: it refuses what a BIGINT does not hold.
pub open spec fn same_fold(kind: VectorizedKind, fold: Fold) -> bool {
    computes(kind).0 == fold || (kind is SumI64 && fold is SqlSum)
}

} // verus!

/// `None` exactly where no kind computes the aggregate for these types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(kind) ==> same_fold(kind, fold) && computes(kind).1 == *input && computes(kind).2 == *output,
        out is None ==> forall|kind: VectorizedKind| !(#[trigger] same_fold(kind, fold)
            && computes(kind).1 == *input && computes(kind).2 == *output),
))]
pub fn kind_of(fold: Fold, input: &ScalarType, output: &ScalarType) -> Option<VectorizedKind> {
    match (input, output) {
        (ScalarType::I64, ScalarType::I64) => match fold {
            Fold::Sum | Fold::SqlSum => Some(VectorizedKind::SumI64),
            Fold::Min => Some(VectorizedKind::MinI64),
            Fold::Max => Some(VectorizedKind::MaxI64),
            Fold::Average | Fold::Every | Fold::Any => None,
        },
        (ScalarType::I64, ScalarType::F64) => match fold {
            Fold::Average => Some(VectorizedKind::AvgI64),
            _ => None,
        },
        (ScalarType::F64, ScalarType::F64) => match fold {
            Fold::Sum => Some(VectorizedKind::SumF64),
            Fold::SqlSum => Some(VectorizedKind::SqlSumF64),
            Fold::Average => Some(VectorizedKind::AvgF64),
            Fold::Min => Some(VectorizedKind::MinF64),
            Fold::Max => Some(VectorizedKind::MaxF64),
            Fold::Every | Fold::Any => None,
        },
        (ScalarType::Utf8, ScalarType::Utf8) => match fold {
            Fold::Min => Some(VectorizedKind::MinUtf8),
            Fold::Max => Some(VectorizedKind::MaxUtf8),
            _ => None,
        },
        (ScalarType::Bool, ScalarType::Bool) => match fold {
            Fold::Every => Some(VectorizedKind::Every),
            Fold::Any => Some(VectorizedKind::Any),
            _ => None,
        },
        _ => None,
    }
}

/// The type of the cells that the kind reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == computes(kind).1))]
pub fn input_of(kind: VectorizedKind) -> ScalarType {
    match kind {
        VectorizedKind::SumI64 | VectorizedKind::AvgI64 | VectorizedKind::MinI64 | VectorizedKind::MaxI64 => ScalarType::I64,
        VectorizedKind::SumF64 | VectorizedKind::SqlSumF64 | VectorizedKind::AvgF64 | VectorizedKind::MinF64
            | VectorizedKind::MaxF64 => ScalarType::F64,
        VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => ScalarType::Utf8,
        VectorizedKind::Every | VectorizedKind::Any => ScalarType::Bool,
    }
}

/// The sum as an answer of the type `output`, narrowed once. `None` for a type that no sum of integers has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(IntegerResult::I64(value)) => output is I64 && value == sum,
        Some(IntegerResult::I32(value)) => output is I32 && value == sum,
        Some(IntegerResult::Float { wide }) => if wide { output is F64 } else { output is F32 },
        Some(IntegerResult::Overflow) => (output is I64 && !(i64::MIN <= sum <= i64::MAX))
            || (output is I32 && !(i32::MIN <= sum <= i32::MAX)),
        None => !(output is I64 || output is I32 || output is F64 || output is F32),
    },
))]
pub fn integer_result(output: &ScalarType, sum: i128) -> Option<IntegerResult> {
    match output {
        ScalarType::I64 => Some(match sum_total::narrow(sum, i64::MIN as i128, i64::MAX as i128) {
            Some(sum) => IntegerResult::I64(sum as i64),
            None => IntegerResult::Overflow,
        }),
        ScalarType::I32 => Some(match sum_total::narrow(sum, i32::MIN as i128, i32::MAX as i128) {
            Some(sum) => IntegerResult::I32(sum as i32),
            None => IntegerResult::Overflow,
        }),
        ScalarType::F64 => Some(IntegerResult::Float { wide: true }),
        ScalarType::F32 => Some(IntegerResult::Float { wide: false }),
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_kind_reads_the_cells_of_its_argument() {
        for input in [ScalarType::I64, ScalarType::F64, ScalarType::Utf8, ScalarType::I32, ScalarType::Bool] {
            for output in [ScalarType::I64, ScalarType::F64, ScalarType::Utf8, ScalarType::Bool] {
                for fold in [Fold::Sum, Fold::SqlSum, Fold::Average, Fold::Min, Fold::Max, Fold::Every, Fold::Any] {
                    if let Some(kind) = kind_of(fold, &input, &output) { assert_eq!(input_of(kind), input); }
                }
            }
        }
        assert_eq!(kind_of(Fold::SqlSum, &ScalarType::I64, &ScalarType::I64), Some(VectorizedKind::SumI64));
        assert_eq!(kind_of(Fold::Sum, &ScalarType::Utf8, &ScalarType::Utf8), None);
        assert_eq!(kind_of(Fold::Every, &ScalarType::Bool, &ScalarType::Bool), Some(VectorizedKind::Every));
        assert_eq!(kind_of(Fold::Any, &ScalarType::Bool, &ScalarType::Bool), Some(VectorizedKind::Any));
        assert_eq!(kind_of(Fold::Any, &ScalarType::F64, &ScalarType::F64), None);
        assert_eq!(kind_of(Fold::Every, &ScalarType::Bool, &ScalarType::I64), None);
    }

    #[test]
    fn a_sum_that_its_type_does_not_hold_is_refused() {
        let most = i128::from(i32::MAX);
        assert!(matches!(integer_result(&ScalarType::I32, most), Some(IntegerResult::I32(i32::MAX))));
        assert!(matches!(integer_result(&ScalarType::I32, most + 1), Some(IntegerResult::Overflow)));
        assert!(matches!(integer_result(&ScalarType::I64, most + 1), Some(IntegerResult::I64(_))));
        assert!(integer_result(&ScalarType::Utf8, 0).is_none());
    }
}
