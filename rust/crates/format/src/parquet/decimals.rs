//! How a decimal column is stored in Parquet.
//!
//! Parquet declares a decimal only with a scale from zero through its precision, and it sizes the column by the
//! precision. A column with other parameters is stored as whole coefficients in fixed-width binary. A declared column
//! refuses a coefficient that its size would cut.

#[path = "decimals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimals_step;
use decimals_step as step;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, PrimitiveArray,
    cast::AsArray,
    types::{
        ArrowPrimitiveType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType,
    },
};
use arrow_buffer::{NullBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Field};
use {rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY, rtdb_value::error::Result};

use super::{damaged, invalid};

/// The byte width of a decimal whose parameters Parquet cannot declare, or nothing for any other type.
///
/// A precision that Arrow cannot hold is stored as precision one beside an annotation of the field, and its
/// coefficients need the full width.
pub(super) fn undeclared_width(field: &Field) -> Option<i32> {
    // The Parquet writer has no column for a 32-bit decimal of precision one.
    let (precision, scale, least, digits, width) = match field.data_type() {
        DataType::Decimal32(precision, scale) => (*precision, *scale, 2, Decimal32Type::MAX_PRECISION, 4),
        DataType::Decimal64(precision, scale) => (*precision, *scale, 1, Decimal64Type::MAX_PRECISION, 8),
        DataType::Decimal128(precision, scale) => (*precision, *scale, 1, Decimal128Type::MAX_PRECISION, 16),
        DataType::Decimal256(precision, scale) => (*precision, *scale, 1, Decimal256Type::MAX_PRECISION, 32),
        _ => return None,
    };
    step::binary_width(
        step::precision_fits(precision, least, digits),
        step::scale_fits(precision, scale),
        field.metadata().contains_key(INTERNAL_DECIMAL_PRECISION_KEY),
        width,
    )
}

/// The bytes that a declared column gives each coefficient of `precision`.
fn column_width(precision: u8) -> usize {
    // The digits that always fit in n bytes are the whole part of (8n - 1) * log10(2).
    step::small_width(precision).unwrap_or_else(|| {
        (9..32).find(|bytes| step::holds_digits(*bytes, precision)).unwrap_or(32)
    })
}

pub(super) fn to_binary(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Decimal32(_, _) => coefficients_to_binary::<Decimal32Type, 4>(array, i32::to_le_bytes),
        DataType::Decimal64(_, _) => coefficients_to_binary::<Decimal64Type, 8>(array, i64::to_le_bytes),
        DataType::Decimal128(_, _) => coefficients_to_binary::<Decimal128Type, 16>(array, i128::to_le_bytes),
        DataType::Decimal256(_, _) => coefficients_to_binary::<Decimal256Type, 32>(array, i256::to_le_bytes),
        _ => Err(invalid("Expected a decimal column")),
    }
}

/// Whether a column of `logical` holds a decimal, at any depth, whose `stored` form is fixed-width binary.
///
/// A decimal that Parquet can declare may be stored so too: some files hold their one-digit decimals in that form.
/// The logical schema names the decimal, so the form has one reading.
pub(super) fn stored_as_binary(logical: &DataType, stored: &DataType) -> bool {
    match (logical, stored) {
        (
            DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _) | DataType::Decimal256(_, _),
            DataType::FixedSizeBinary(_),
        ) => true,
        (DataType::Struct(logical), DataType::Struct(stored)) => logical
            .iter()
            .zip(stored)
            .any(|(logical, stored)| stored_as_binary(logical.data_type(), stored.data_type())),
        (DataType::List(logical), DataType::List(stored))
        | (DataType::FixedSizeList(logical, _), DataType::FixedSizeList(stored, _))
        | (DataType::Map(logical, _), DataType::Map(stored, _)) => stored_as_binary(logical.data_type(), stored.data_type()),
        _ => false,
    }
}

/// Reads a stored column of the decimal `data_type`.
pub(super) fn from_stored(data_type: &DataType, array: &ArrayRef) -> Result<ArrayRef> {
    // A precision that Arrow cannot hold may be stored as a Parquet decimal of precision one.
    if array.data_type() == data_type {
        return Ok(Arc::clone(array));
    }
    match data_type {
        DataType::Decimal32(_, _) => binary_to_coefficients::<Decimal32Type, 4>(data_type, array, i32::from_le_bytes),
        DataType::Decimal64(_, _) => binary_to_coefficients::<Decimal64Type, 8>(data_type, array, i64::from_le_bytes),
        DataType::Decimal128(_, _) => binary_to_coefficients::<Decimal128Type, 16>(data_type, array, i128::from_le_bytes),
        DataType::Decimal256(_, _) => binary_to_coefficients::<Decimal256Type, 32>(data_type, array, i256::from_le_bytes),
        _ => Err(damaged("Expected a decimal column")),
    }
}

fn coefficients_to_binary<T: DecimalType, const N: usize>(
    array: &ArrayRef,
    bytes: fn(T::Native) -> [u8; N],
) -> Result<ArrayRef> {
    let src = decimals::<T>(array)?;
    let raw: Vec<u8> = src.values().iter().flat_map(|value| bytes(*value)).collect();
    let width = i32::try_from(N).map_err(invalid)?;
    let out = FixedSizeBinaryArray::try_new(width, raw.into(), src.nulls().cloned()).map_err(invalid)?;
    Ok(Arc::new(out))
}

fn binary_to_coefficients<T: DecimalType, const N: usize>(
    data_type: &DataType,
    array: &ArrayRef,
    read: fn([u8; N]) -> T::Native,
) -> Result<ArrayRef> {
    let src = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| damaged("Expected fixed-size binary decimal coefficients"))?;
    let mut values = Vec::with_capacity(src.len());
    for row in 0..src.len() {
        if src.is_null(row) {
            values.push(<T as ArrowPrimitiveType>::default_value());
        } else {
            let coefficient = <[u8; N]>::try_from(src.value(row))
                .map_err(|_| damaged("Decimal coefficient disagrees with its declared width"))?;
            values.push(read(coefficient));
        }
    }
    let out = PrimitiveArray::<T>::try_new(ScalarBuffer::from(values), src.nulls().cloned())
        .map_err(damaged)?;
    Ok(Arc::new(out.with_data_type(data_type.clone())))
}

fn decimals<T: DecimalType>(array: &ArrayRef) -> Result<&PrimitiveArray<T>> {
    array.as_primitive_opt::<T>().ok_or_else(|| invalid("Decimal column disagrees with its declared width"))
}

fn holds_decimal(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => true,
        DataType::Struct(children) => children.iter().any(|child| holds_decimal(child.data_type())),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => holds_decimal(child.data_type()),
        _ => false,
    }
}

/// Refuses a physical column with a coefficient that Parquet would cut, at any depth.
/// `shown` marks the rows that every parent shows, because a hidden cell is not written.
pub(super) fn refuse_cut(array: &ArrayRef, shown: Option<&NullBuffer>) -> Result<()> {
    if !holds_decimal(array.data_type()) {
        return Ok(());
    }
    let shown = NullBuffer::union(shown, array.nulls());
    let shown = shown.as_ref();
    match array.data_type() {
        DataType::Struct(_) => array.as_struct().columns().iter().try_for_each(|column| refuse_cut(column, shown)),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let items = shown_items(list.value_offsets(), shown, list.values().len())?;
            refuse_cut(list.values(), Some(&items))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let items = shown_items(map.value_offsets(), shown, entries.len())?;
            refuse_cut(&entries, Some(&items))
        }
        DataType::FixedSizeList(_, size) => {
            let size = usize::try_from(*size).map_err(invalid)?;
            let items = shown.map(|rows| rows.expand(size));
            refuse_cut(array.as_fixed_size_list().values(), items.as_ref())
        }
        _ => refuse_leaf(array, shown),
    }
}

fn refuse_leaf(array: &ArrayRef, shown: Option<&NullBuffer>) -> Result<()> {
    match array.data_type() {
        DataType::Decimal32(precision, _) => fits::<Decimal32Type, 4>(array, *precision, shown, i32::to_le_bytes),
        DataType::Decimal64(precision, _) => fits::<Decimal64Type, 8>(array, *precision, shown, i64::to_le_bytes),
        DataType::Decimal128(precision, _) => fits::<Decimal128Type, 16>(array, *precision, shown, i128::to_le_bytes),
        DataType::Decimal256(precision, _) => fits::<Decimal256Type, 32>(array, *precision, shown, i256::to_le_bytes),
        _ => Ok(()),
    }
}

fn shown_items(offsets: &[i32], shown: Option<&NullBuffer>, items: usize) -> Result<NullBuffer> {
    let mut marks = vec![false; items];
    for (row, bounds) in offsets.windows(2).enumerate() {
        let &[start, end] = bounds else { continue };
        if !step::visible(shown.map(|rows| rows.is_null(row))) {
            continue;
        }
        let start = usize::try_from(start).map_err(invalid)?;
        let end = usize::try_from(end).map_err(invalid)?;
        marks.get_mut(start..end).ok_or_else(|| invalid("List offsets pass their values"))?.fill(true);
    }
    Ok(NullBuffer::from(marks))
}

fn fits<T: DecimalType, const N: usize>(
    array: &ArrayRef,
    precision: u8,
    shown: Option<&NullBuffer>,
    bytes: fn(T::Native) -> [u8; N],
) -> Result<()> {
    let width = column_width(precision);
    if !step::needs_check(width, N) {
        return Ok(());
    }
    for (row, value) in decimals::<T>(array)?.values().iter().enumerate() {
        if !step::visible(shown.map(|rows| rows.is_null(row))) {
            continue;
        }
        let coefficient = bytes(*value);
        let (kept, cut) = coefficient.split_at(width);
        let sign = step::extension(kept.last().copied());
        if cut.iter().any(|byte| step::discards_value(*byte, sign)) {
            return Err(invalid(format!("A decimal coefficient does not fit a Parquet column of precision {precision}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_buffer::i256;

    use super::column_width;

    #[test]
    fn a_column_holds_every_coefficient_of_its_precision() {
        for precision in 1..=76_u8 {
            let width = column_width(precision);
            let largest = i256::from_i128(10).wrapping_pow(u32::from(precision)).wrapping_sub(i256::ONE);
            let bytes = largest.to_le_bytes();
            assert!(bytes[width - 1] < 0x80 && bytes[width..].iter().all(|byte| *byte == 0), "precision {precision}");
            if precision > 18 {
                assert!(bytes[width - 1] != 0 || bytes[width - 2] >= 0x80, "precision {precision}");
            }
        }
    }
}
