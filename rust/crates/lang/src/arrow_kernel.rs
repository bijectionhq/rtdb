//! Typed Arrow operands and funded output for monomorphic kernels.

#[path = "arrow_kernel_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_kernel_step;
use arrow_kernel_step as step;

use std::{panic::RefUnwindSafe, sync::Arc};

use arrow_array::{Array, ArrowPrimitiveType, PrimitiveArray, StringArray};
use arrow_schema::DataType;
use rtdb_budget::credit::Credit;
use rtdb_columnar::{ChargedColumn, FundedColumn, FundedColumnBuilder, FundedPrimitiveBuilder};
use {rtdb_storage_encoding::{coercion::Width, value::Value}, rtdb_value::error::Result};

use crate::lift::check_row;
use crate::{EvalContext, kernel::Operand, kernel_step::{self, ColumnRead}};

pub(crate) enum ArrowInput<'a, A, V> {
    Array(&'a A),
    Constant(Option<V>),
}

pub(crate) fn text_input(operand: Operand<'_>) -> Option<ArrowInput<'_, StringArray, &str>> {
    ArrowInput::new(operand, |value| match value {
        Value::Utf8(text) => Some(text.as_str()),
        _ => None,
    })
}

impl<'a, A: Array + 'static, V> ArrowInput<'a, A, V> {
    pub(crate) fn new(
        operand: Operand<'a>,
        constant: impl FnOnce(&'a Value) -> Option<V>,
    ) -> Option<Self> {
        match operand {
            Operand::Null => Some(Self::Constant(None)),
            Operand::Constant(value) => {
                let cell = kernel_step::constant_cell(value, value.is_null(), matches!(value, Value::Undefined));
                step::constant_result(cell.map(constant)).map(Self::Constant)
            }
            Operand::Column { array, field, .. } => Self::column(array, field.metadata().is_empty()),
        }
    }

    fn column(array: &'a dyn Array, plain: bool) -> Option<Self> {
        match kernel_step::column_read(array.data_type() == &DataType::Null, plain) {
            ColumnRead::Null => Some(Self::Constant(None)),
            ColumnRead::Downcast => array.as_any().downcast_ref().map(Self::Array),
            ColumnRead::Logical => None,
        }
    }

    pub(crate) fn get(&self, row: usize, read: impl FnOnce(&'a A, usize) -> V) -> Option<V>
    where
        V: Copy,
    {
        match *self {
            Self::Constant(value) => value,
            Self::Array(array) => step::array_row(row, array.is_null(row)).map(|at| read(array, at)),
        }
    }
}

pub(crate) fn primitive<T: ArrowPrimitiveType>(
    input: Operand<'_>,
    constant: impl FnOnce(&Value) -> Option<T::Native>,
) -> Option<ArrowInput<'_, PrimitiveArray<T>, T::Native>> {
    ArrowInput::new(input, constant)
}

pub(crate) fn filled_column(
    len: usize,
    ctx: &EvalContext<'_>,
    fill: impl FnOnce(&Credit) -> Result<FundedColumn>,
) -> Result<ChargedColumn> {
    ctx.check_cancelled()?;
    let credit = Credit::new(ctx.budget);
    let output = fill(&credit)?;
    credit.flush_unused();
    debug_assert_eq!(output.array().len(), len);
    ChargedColumn::from_funded(output, ctx.budget)
}

pub(crate) fn primitive_column<T: ArrowPrimitiveType>(
    len: usize,
    ctx: &EvalContext<'_>,
    mut cell: impl FnMut(usize) -> Result<Option<T::Native>>,
) -> Result<ChargedColumn>
where
    T::Native: Send + Sync + RefUnwindSafe + 'static,
{
    filled_column(len, ctx, |credit| {
        let mut builder = FundedPrimitiveBuilder::<T>::new(credit);
        let mut next = 0;
        while let Some((row, after)) = step::take_row(next, len) {
            check_row(row, ctx)?;
            builder.append_option(cell(row)?)?;
            next = after;
        }
        builder.finish()
    })
}

use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type};

pub(crate) enum SignedInput<'a> {
    I8(ArrowInput<'a, PrimitiveArray<Int8Type>, i8>),
    I16(ArrowInput<'a, PrimitiveArray<Int16Type>, i16>),
    I32(ArrowInput<'a, PrimitiveArray<Int32Type>, i32>),
    I64(ArrowInput<'a, PrimitiveArray<Int64Type>, i64>),
}

macro_rules! signed_input {
    ($input:expr, $variant:ident, $ty:ty) => {
        primitive::<$ty>($input, |value| match value {
            Value::$variant(value) => Some(*value),
            _ => None,
        })
        .map(SignedInput::$variant)
    };
}

impl<'a> SignedInput<'a> {
    pub(crate) fn new(input: Operand<'a>) -> Option<Self> {
        signed_input!(input, I8, Int8Type)
            .or_else(|| signed_input!(input, I16, Int16Type))
            .or_else(|| signed_input!(input, I32, Int32Type))
            .or_else(|| signed_input!(input, I64, Int64Type))
    }

    /// The width of the type. An operand that is always NULL counts as the shortest one.
    pub(crate) fn width(&self) -> Width {
        match self {
            Self::I8(_) => Width::W8,
            Self::I16(_) => Width::W16,
            Self::I32(_) => Width::W32,
            Self::I64(_) => Width::W64,
        }
    }

    pub(crate) fn get(&self, row: usize) -> Option<i64> {
        match self {
            Self::I8(input) => step::widen_i8(input.get(row, PrimitiveArray::value)),
            Self::I16(input) => step::widen_i16(input.get(row, PrimitiveArray::value)),
            Self::I32(input) => step::widen_i32(input.get(row, PrimitiveArray::value)),
            Self::I64(input) => input.get(row, PrimitiveArray::value),
        }
    }
}

pub(crate) enum NumericInput<'a> {
    Integer(SignedInput<'a>),
    F32(ArrowInput<'a, PrimitiveArray<Float32Type>, f32>),
    F64(ArrowInput<'a, PrimitiveArray<Float64Type>, f64>),
}

impl<'a> NumericInput<'a> {
    pub(crate) fn new(input: Operand<'a>) -> Option<Self> {
        let input = match step::prefer_input(SignedInput::new(input), input) {
            Ok(found) => return Some(Self::Integer(found)),
            Err(operand) => operand,
        };
        Self::floating(input)
    }

    fn floating(input: Operand<'a>) -> Option<Self> {
        let f32_input = primitive::<Float32Type>(input, |v| match v {
            Value::F32(v) => Some(*v),
            _ => None,
        });
        let input = match step::prefer_input(f32_input, input) {
            Ok(found) => return Some(Self::F32(found)),
            Err(operand) => operand,
        };
        primitive::<Float64Type>(input, |v| match v {
            Value::F64(v) => Some(*v),
            _ => None,
        })
        .map(Self::F64)
    }

    pub(crate) fn get(&self, row: usize) -> Option<f64> {
        match self {
            Self::Integer(input) => input.get(row).map(|v| v as f64),
            Self::F32(input) => input.get(row, PrimitiveArray::value).map(f64::from),
            Self::F64(input) => input.get(row, PrimitiveArray::value),
        }
    }
}
