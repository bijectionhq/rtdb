use arrow_array::types::{
    BinaryType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Utf8Type,
};
use rtdb_budget::credit::Credit;
use rtdb_columnar::{
    FundedBooleanBuilder, FundedColumnBuilder, FundedGenericByteBuilder, FundedPrimitiveBuilder,
};

use super::*;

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
    macro_rules! typed {
        ($builder:expr, $variant:ident) => {
            evaluate_typed_rows(
                ty,
                len,
                ctx,
                evaluate,
                $builder,
                |builder, value| match value {
                    Value::$variant(value) => {
                        builder.append_value(value)?;
                        Ok(None)
                    }
                    Value::Null => {
                        builder.append_null()?;
                        Ok(None)
                    }
                    value => Ok(Some(value)),
                },
            )
        };
    }
    use ScalarType as S;
    let result = match scalar {
        LogicalType::Scalar(S::Bool) => typed!(FundedBooleanBuilder::new(&credit), Bool),
        LogicalType::Scalar(S::I8) => typed!(FundedPrimitiveBuilder::<Int8Type>::new(&credit), I8),
        LogicalType::Scalar(S::I16) => {
            typed!(FundedPrimitiveBuilder::<Int16Type>::new(&credit), I16)
        }
        LogicalType::Scalar(S::I32) => {
            typed!(FundedPrimitiveBuilder::<Int32Type>::new(&credit), I32)
        }
        LogicalType::Scalar(S::I64) => {
            typed!(FundedPrimitiveBuilder::<Int64Type>::new(&credit), I64)
        }
        LogicalType::Scalar(S::F32) => {
            typed!(FundedPrimitiveBuilder::<Float32Type>::new(&credit), F32)
        }
        LogicalType::Scalar(S::F64) => {
            typed!(FundedPrimitiveBuilder::<Float64Type>::new(&credit), F64)
        }
        LogicalType::Scalar(S::Utf8) => {
            typed!(FundedGenericByteBuilder::<Utf8Type>::new(&credit), Utf8)
        }
        LogicalType::Scalar(S::Binary) => {
            typed!(FundedGenericByteBuilder::<BinaryType>::new(&credit), Binary)
        }
        _ => evaluate_chunked(ty, 0, len, ctx, evaluate, Vec::new(), None),
    };
    credit.flush_unused();
    result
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
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        let value = evaluate(row)?;
        // A kernel can widen at runtime. Transfer the already evaluated prefix and
        // continue at the widening row without rerunning any argument or kernel.
        if let Some(value) = append(&mut builder, value)? {
            let prefix = if row == 0 {
                Vec::new()
            } else {
                vec![typed_vector(builder.finish()?, ty, ctx)?]
            };
            return evaluate_chunked(ty, row, len, ctx, evaluate, prefix, Some(value));
        }
    }
    typed_vector(builder.finish()?, ty, ctx).map(BatchValue::Array)
}

fn typed_vector(column: FundedColumn, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Vector> {
    let logical = if column.array().logical_null_count() == 0 {
        ty.clone()
    } else {
        ty.clone().maybe()
    };
    Vector::new(ChargedColumn::from_funded(column, ctx.budget)?, logical)
}
