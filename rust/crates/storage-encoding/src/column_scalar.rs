//! The type of the single values of an Arrow column, by the one table of `scalar_table`.

use arrow_schema::{DataType, Field};

use {crate::{
    column_type::ColumnKind, decimal_arrow::decimal_field_parameters, extension::ExtensionType, logical::ScalarType,
    scalar_table::{Stored, scalar_of},
}, rtdb_value::error::Result};

/// The type of the single values of a column, with or without an extension name. `None` where it holds none.
pub fn column_scalar(field: &Field, extension: Option<ExtensionType>) -> Result<Option<ScalarType>> {
    let Some(kind) = ColumnKind::of(field.data_type()) else { return Ok(None); };
    let zone = match field.data_type() { DataType::Timestamp(_, zone) => zone.as_ref().map(ToString::to_string), _ => None };
    let parameters = decimal_field_parameters(field)?;
    Ok(scalar_of(Stored { kind, extension }, zone, parameters.map(|own| (own.precision, own.scale))))
}
