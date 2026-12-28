//! Functions of one text that have a value for every text.
//!
//! The type of the function is the contract: it takes a text and returns no error, so it can fail for no row. The row form
//! and the column form both run the one function. A plan reads this through
//! [`ComputeHandle::total`](crate::ComputeHandle), and a function of any other kind counts as one that can fail.

use arrow_array::{StringArray, types::Int32Type};
use rtdb_columnar::{ChargedColumn, FundedColumnBuilder, FundedStringBuilder};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::arrow_kernel::{ArrowInput, check_row, filled_column, primitive_column};
use crate::context::EvalContext;
use crate::kernel::Operand;
use crate::kernel_step;

#[derive(Clone, Copy)]
pub enum TextFn {
    /// Gives a text of at most three characters for each character of its input.
    Text(fn(&str) -> String),
    Count(fn(&str) -> usize),
}

impl TextFn {
    /// NULL for NULL. The one error is for an argument that is no text, which the overload does not admit.
    pub fn eval_row(self, args: &[Value]) -> Result<Value> {
        let mismatch = || Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "This function takes one text");
        let [arg] = args else { return Err(mismatch()); };
        match kernel_step::constant_cell(arg, arg.is_null(), matches!(arg, Value::Undefined)) {
            None => Ok(Value::Null),
            Some(Value::Utf8(text)) => match self {
                Self::Text(convert) => Ok(Value::Utf8(convert(text))),
                Self::Count(count) => crate::functions::count(count(text)).map(Value::I32),
            },
            Some(_) => Err(mismatch()),
        }
    }

    pub fn eval_column(self, args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
        let Some(input) = kernel_step::argument(args, 0).copied().and_then(text_input) else {
            return crate::lift::lift_elementwise_column(|args, _| self.eval_row(args), args, len, ty, ctx);
        };
        match self {
            Self::Text(convert) => filled_column(len, ctx, |credit| {
                let mut output = FundedStringBuilder::new(credit);
                for row in 0..len {
                    check_row(row, ctx)?;
                    match input.get(row, StringArray::value) {
                        Some(text) => {
                            // Unicode case mapping can expand one scalar into as many as three.
                            let scratch = kernel_step::text_scratch(text.len()).ok_or_else(|| Anomaly::from_code(
                                rtdb_budget::errors::ALLOCATION_SIZE, "Expression allocation exceeds addressable memory",
                            ))?;
                            let _scratch = ctx.budget.reserve(scratch)?;
                            output.append_value(convert(text))?;
                        }
                        None => output.append_null()?,
                    }
                }
                output.finish()
            }),
            Self::Count(count) => primitive_column::<Int32Type>(len, ctx, |row| {
                input.get(row, StringArray::value).map(|text| crate::functions::count(count(text))).transpose()
            }),
        }
    }
}

pub(crate) fn text_input(operand: Operand<'_>) -> Option<ArrowInput<'_, StringArray, &str>> {
    ArrowInput::new(operand, |value| match value {
        Value::Utf8(text) => Some(text.as_str()),
        _ => None,
    })
}
