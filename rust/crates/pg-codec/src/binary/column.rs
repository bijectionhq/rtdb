use std::sync::Arc;

use arrow_array::{Array, NullArray, types::{ArrowPrimitiveType, Int16Type, Int32Type, Int64Type}};
use arrow_schema::Field;
use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_columnar::{
    FundedBooleanBuilder, FundedColumn, FundedColumnBuilder, FundedFixedSizeBinaryBuilder,
    FundedPrimitiveBuilder, FundedStringBuilder,
};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result};

use super::{Input, boolean, invalid, read_fixed};

/// Builds a direct binary column funded on `memory`.
pub fn read_source_binary_column<'a>(
    name: &str, oid: u32, count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a [u8]>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(Field, FundedColumn)>> {
    let text_bytes = if matches!(oid, 25 | 1043) {
        let payload = (0..count).try_fold(0usize, |size, row| {
            size.checked_add(cell(row)?.map_or(0, <[u8]>::len)).ok_or_else(overflow)
        })?;
        i32::try_from(payload).map_err(invalid)?;
        payload
    } else {
        0
    };
    let scalar = match oid {
        16 => ScalarType::Bool,
        21 => ScalarType::I16,
        23 => ScalarType::I32,
        20 => ScalarType::I64,
        25 | 1043 => ScalarType::Utf8,
        2950 => ScalarType::Uuid,
        _ => return Ok(None),
    };
    let credit = Credit::with_chunk(memory, 0);
    let column = match &scalar {
        ScalarType::Bool => {
            let mut builder = FundedBooleanBuilder::with_capacity(&credit, count)?;
            for row in 0..count {
                builder.append_option(cell(row)?.map(|bytes| read_fixed(bytes, boolean)).transpose()?)?;
            }
            builder.finish()?
        }
        ScalarType::I16 => primitive::<Int16Type>(count, cell, |input| input.i16(), &credit)?,
        ScalarType::I32 => primitive::<Int32Type>(count, cell, |input| input.i32(), &credit)?,
        ScalarType::I64 => primitive::<Int64Type>(count, cell, |input| input.i64(), &credit)?,
        ScalarType::Utf8 => {
            let mut builder = FundedStringBuilder::with_capacity(&credit, count, text_bytes)?;
            for row in 0..count {
                builder.append_option(cell(row)?.map(std::str::from_utf8).transpose().map_err(invalid)?)?;
            }
            builder.finish()?
        }
        ScalarType::Uuid => {
            let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(&credit, count, 16)?;
            for row in 0..count {
                if let Some(bytes) = cell(row)? {
                    let uuid = read_fixed(bytes, |input| input.take(16))?;
                    builder.append_value(uuid)?;
                } else {
                    builder.append_null()?;
                }
            }
            builder.finish()?
        }
        _ => unreachable!("direct binary column type"),
    };
    let column = if column.array().null_count() == count {
        FundedColumn::bufferless(Arc::new(NullArray::new(count)))?
    } else {
        column
    };
    let logical = match (count, column.array().logical_null_count()) {
        (0, _) => LogicalType::Nothing,
        (count, nulls) if count == nulls => LogicalType::Null,
        (_, 0) => LogicalType::Scalar(scalar),
        _ => LogicalType::Scalar(scalar).maybe(),
    };
    Ok(Some((rtdb_columnar::to_field(name, &logical)?, column)))
}

fn overflow() -> rtdb_value::error::Anomaly { invalid("PostgreSQL binary column allocation overflow") }

fn primitive<'a, T: ArrowPrimitiveType>(
    count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a [u8]>>,
    mut read: impl FnMut(&mut Input<'a>) -> Result<T::Native>,
    credit: &Credit,
) -> Result<FundedColumn>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    let mut builder = FundedPrimitiveBuilder::<T>::with_capacity(credit, count)?;
    for row in 0..count {
        builder.append_option(cell(row)?.map(|bytes| read_fixed(bytes, &mut read)).transpose()?)?;
    }
    builder.finish()
}
