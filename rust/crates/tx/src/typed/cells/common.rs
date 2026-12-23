//! Shared constants and scalar validation helpers for typed row cell codecs.

use rtdb_typed::model::{ColumnType, Value};
use rtdb_value::error::{Anomaly, Result};

pub(super) const LONGITUDE: &str = "lon";
pub(super) const LATITUDE: &str = "lat";
pub(super) const UTC: &str = "UTC";

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::STORED_ROW, message)
}

pub(super) fn type_mismatch(ty: &ColumnType) -> Anomaly {
    invalid(format!("A stored cell does not have its column's type {ty:?}"))
}

pub(super) fn decimal_value(ty: &ColumnType, scale: i32, unscaled: i128) -> Result<Value> {
    let value = Value::Decimal { scale: u8::try_from(scale).map_err(|_| type_mismatch(ty))?, unscaled };
    if !ty.admits(&value) { return Err(type_mismatch(ty)); }
    Ok(value)
}
