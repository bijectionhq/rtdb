#[path = "scalars_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalars_step;

use arrow_array::types::{
    BinaryType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Utf8Type,
};
use rtdb_budget::credit::Credit;
use rtdb_columnar::{
    FundedBooleanBuilder, FundedColumnBuilder, FundedGenericByteBuilder, FundedPrimitiveBuilder,
};

use super::*;

/// Fills the funded builder of one scalar type. A cell of another type is handed back, and widens the column.
macro_rules! typed {
    ($builder:expr, $variant:ident, $ty:expr, $len:expr, $ctx:expr, $evaluate:expr) => {
        evaluate_typed_rows($ty, $len, $ctx, $evaluate, $builder, |builder, value| match value {
            Value::$variant(value) => {
                builder.append_value(value)?;
                Ok(None)
            }
            Value::Null => {
                builder.append_null()?;
                Ok(None)
            }
            value => Ok(Some(value)),
        })
    };
}

pub(super) fn evaluate_rows(
    ty: &LogicalType,
    len: usize,
    ctx: &EvalContext<'_>,
    evaluate: impl FnMut(usize) -> Result<Value>,
) -> Result<BatchValue> {
    let scalar = match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    let credit = Credit::new(ctx.budget);
    let result = match scalar {
        LogicalType::Scalar(scalar) => evaluate_scalar_rows(scalar, ty, len, ctx, evaluate, &credit),
        _ => evaluate_chunked(ty, 0, len, ctx, evaluate, Vec::new(), None),
    };
    credit.flush_unused();
    result
}

fn evaluate_scalar_rows(
    scalar: &ScalarType,
    ty: &LogicalType,
    len: usize,
    ctx: &EvalContext<'_>,
    evaluate: impl FnMut(usize) -> Result<Value>,
    credit: &Credit,
) -> Result<BatchValue> {
    match scalar {
        ScalarType::Bool => typed!(FundedBooleanBuilder::new(credit), Bool, ty, len, ctx, evaluate),
        ScalarType::F32 => typed!(FundedPrimitiveBuilder::<Float32Type>::new(credit), F32, ty, len, ctx, evaluate),
        ScalarType::F64 => typed!(FundedPrimitiveBuilder::<Float64Type>::new(credit), F64, ty, len, ctx, evaluate),
        _ => evaluate_byte_rows(scalar, ty, len, ctx, evaluate, credit),
    }
}

fn evaluate_byte_rows(
    scalar: &ScalarType,
    ty: &LogicalType,
    len: usize,
    ctx: &EvalContext<'_>,
    evaluate: impl FnMut(usize) -> Result<Value>,
    credit: &Credit,
) -> Result<BatchValue> {
    match scalar {
        ScalarType::Utf8 => typed!(FundedGenericByteBuilder::<Utf8Type>::new(credit), Utf8, ty, len, ctx, evaluate),
        ScalarType::Binary => typed!(FundedGenericByteBuilder::<BinaryType>::new(credit), Binary, ty, len, ctx, evaluate),
        _ => evaluate_integer_rows(scalar, ty, len, ctx, evaluate, credit),
    }
}

/// The signed integers. Every scalar type without a funded builder is evaluated in chunks.
fn evaluate_integer_rows(
    scalar: &ScalarType,
    ty: &LogicalType,
    len: usize,
    ctx: &EvalContext<'_>,
    evaluate: impl FnMut(usize) -> Result<Value>,
    credit: &Credit,
) -> Result<BatchValue> {
    match scalar {
        ScalarType::I8 => typed!(FundedPrimitiveBuilder::<Int8Type>::new(credit), I8, ty, len, ctx, evaluate),
        ScalarType::I16 => typed!(FundedPrimitiveBuilder::<Int16Type>::new(credit), I16, ty, len, ctx, evaluate),
        ScalarType::I32 => typed!(FundedPrimitiveBuilder::<Int32Type>::new(credit), I32, ty, len, ctx, evaluate),
        ScalarType::I64 => typed!(FundedPrimitiveBuilder::<Int64Type>::new(credit), I64, ty, len, ctx, evaluate),
        _ => evaluate_chunked(ty, 0, len, ctx, evaluate, Vec::new(), None),
    }
}

fn evaluate_typed_rows<B: FundedColumnBuilder>(
    ty: &LogicalType,
    len: usize,
    ctx: &EvalContext<'_>,
    mut evaluate: impl FnMut(usize) -> Result<Value>,
    mut builder: B,
    mut append: impl FnMut(&mut B, Value) -> Result<Option<Value>>,
) -> Result<BatchValue> {
    for row in 0..len {
        if column_step::read_vector_cancel_due(row) {
            ctx.check_cancelled()?;
        }
        let value = evaluate(row)?;
        // A kernel can widen at runtime. Transfer the already evaluated prefix and
        // continue at the widening row without rerunning any argument or kernel.
        if let Some(value) = append(&mut builder, value)? {
            let prefix = widened_prefix(builder, row, ty, ctx)?;
            return evaluate_chunked(ty, row, len, ctx, evaluate, prefix, Some(value));
        }
    }
    typed_vector(builder.finish()?, ty, ctx).map(BatchValue::Array)
}

fn widened_prefix<B: FundedColumnBuilder>(builder: B, row: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Vec<Vector>> {
    if scalars_step::carries_prefix(row) {
        Ok(vec![typed_vector(builder.finish()?, ty, ctx)?])
    } else {
        Ok(Vec::new())
    }
}

fn typed_vector(column: FundedColumn, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Vector> {
    let logical = if column_step::field_is_nullable(column.array().logical_null_count()) {
        ty.clone().maybe()
    } else {
        ty.clone()
    };
    Vector::new(ChargedColumn::from_funded(column, ctx.budget)?, logical)
}
