#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_step;

use std::sync::Arc;
use arrow_array::Array;
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, UnionFields};
use rtdb_value::error::{Anomaly, Result};

use crate::ArrowCell;

use decimal_step as step;
use rtdb_storage_encoding::decimal_arrow::decimal_parameters;

/// Validates the decimal coefficients of an Arrow column, including reachable nested cells.
pub fn validate_projected_decimals(field: &Field, array: &dyn Array) -> Result<()> {
    check_leaf_cells(field, array, |data_type| decimal_parameters(data_type).is_some(), &|cell| cell.validate_decimal_precision())
}

/// Applies `check` to every present leaf cell under a type that `wanted` names, in nested columns too. `check` can also
/// meet a leaf of another type.
pub(crate) fn check_leaf_cells(
    field: &Field, array: &dyn Array, wanted: fn(&DataType) -> bool, check: &impl Fn(ArrowCell<'_>) -> Result<()>,
) -> Result<()> {
    if !holds(field.data_type(), wanted) { return Ok(()); }
    (0..array.len()).try_for_each(|row| visit(ArrowCell { field, array, row }, wanted, check))
}

/// Whether `wanted` names a type at or under `data_type`.
fn holds(data_type: &DataType, wanted: fn(&DataType) -> bool) -> bool {
    match data_type {
        DataType::Struct(fields) => fields.iter().any(|field| holds(field.data_type(), wanted)),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| holds(field.data_type(), wanted)),
        other => holds_item(other, wanted),
    }
}

fn holds_item(data_type: &DataType, wanted: fn(&DataType) -> bool) -> bool {
    match data_type {
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => holds(field.data_type(), wanted),
        _ => wanted(data_type),
    }
}

/// Applies `check` to the present leaves of one cell.
fn visit(cell: ArrowCell<'_>, wanted: fn(&DataType) -> bool, check: &impl Fn(ArrowCell<'_>) -> Result<()>) -> Result<()> {
    if !holds(cell.field.data_type(), wanted) { return Ok(()); }
    let cell = cell.physical()?;
    if cell.is_null()? { return Ok(()); }
    if let Some(mut children) = cell.structure() { return children.try_for_each(|child| visit(child, wanted, check)); }
    if let Some(mut children) = cell.sequence() { return children.try_for_each(|child| visit(child, wanted, check)); }
    check(cell)
}

impl ArrowCell<'_> {
    /// Applies the computed-output precision check to the reached decimal cell.
    pub fn validate_decimal_precision(self) -> Result<()> {
        let Some((parameters, coefficient)) = self.decimal_coefficient()? else { return Ok(()); };
        let coefficient = step::projected_coefficient(coefficient, parameters.bit_width)
            .ok_or_else(crate::values::decimal_width)?;
        if fits_precision(i256::from_be_bytes(coefficient), precision_bound(parameters.precision)) {
            Ok(())
        } else {
            Err(precision_error())
        }
    }
}

pub(crate) fn precision_bound(precision: i32) -> Option<i256> {
    match step::bound_of(precision) {
        step::Bound::Zero => Some(i256::ZERO),
        step::Bound::PowerOfTen(digits) => Some(i256::from_i128(10).wrapping_pow(digits)),
        step::Bound::Unbounded => None,
    }
}

pub(crate) fn fits_precision(coefficient: i256, bound: Option<i256>) -> bool {
    step::inside_bounds(bound.map(|limit| (coefficient.cmp(&-limit), coefficient.cmp(&limit))))
}

pub(crate) fn precision_error() -> Anomaly {
    Anomaly::from_code(crate::errors::DECIMAL_PRECISION, "Decimal coefficient exceeds its declared precision")
}

/// Rebuilds a schema's fields bottom-up, preserving container layouts and schema metadata.
/// The caller reserves space for the cloned field tree before invoking this function.
pub fn map_schema_fields(schema: &Schema, mut map: impl FnMut(Field) -> Result<Field>) -> Result<Schema> {
    Ok(Schema::new_with_metadata(schema.fields().iter().map(|value| mapped_field(value, &mut map)).collect::<Result<Vec<_>>>()?, schema.metadata().clone()))
}

fn mapped_field(value: &Field, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<Field> {
    let data_type = mapped_type(value.data_type(), map)?;
    map(value.clone().with_data_type(data_type))
}

fn mapped_child(value: &Arc<Field>, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<Arc<Field>> {
    mapped_field(value.as_ref(), map).map(Arc::new)
}

fn mapped_type(value: &DataType, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<DataType> {
    Ok(match value {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|value| mapped_child(value, map)).collect::<Result<Vec<_>>>()?.into()),
        DataType::Union(fields, mode) => {
            let (ids, fields): (Vec<_>, Vec<_>) = fields.iter().map(|(id, value)| Ok((id, mapped_child(value, map)?))).collect::<Result<Vec<_>>>()?.into_iter().unzip();
            DataType::Union(UnionFields::try_new(ids, fields).map_err(crate::arrow_error)?, *mode)
        }
        other => mapped_encoding(other, map)?,
    })
}

fn mapped_encoding(value: &DataType, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<DataType> {
    Ok(match value {
        DataType::RunEndEncoded(ends, values) => DataType::RunEndEncoded(mapped_child(ends, map)?, mapped_child(values, map)?),
        DataType::Dictionary(key, value) => DataType::Dictionary(Box::new(mapped_type(key, map)?), Box::new(mapped_type(value, map)?)),
        value => mapped_list(value, map)?,
    })
}

/// The types with one child field. Any other type has none, and stays as it is.
fn mapped_list(value: &DataType, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<DataType> {
    Ok(match value {
        DataType::List(value) => DataType::List(mapped_child(value, map)?),
        DataType::LargeList(value) => DataType::LargeList(mapped_child(value, map)?),
        DataType::ListView(value) => DataType::ListView(mapped_child(value, map)?),
        DataType::LargeListView(value) => DataType::LargeListView(mapped_child(value, map)?),
        other => mapped_sized_list(other, map)?,
    })
}

fn mapped_sized_list(value: &DataType, map: &mut impl FnMut(Field) -> Result<Field>) -> Result<DataType> {
    Ok(match value {
        DataType::FixedSizeList(value, size) => DataType::FixedSizeList(mapped_child(value, map)?, *size),
        DataType::Map(value, sorted) => DataType::Map(mapped_child(value, map)?, *sorted),
        value => value.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_decimal_precision_limits_are_exclusive() {
        for (value, fits) in [(-10, false), (-9, true), (0, true), (9, true), (10, false)] {
            assert_eq!(fits_precision(i256::from_i128(value), precision_bound(1)), fits);
        }
        assert!(!fits_precision(i256::ZERO, precision_bound(0)));
        assert!(fits_precision(i256::MIN, precision_bound(77)));
    }
}
