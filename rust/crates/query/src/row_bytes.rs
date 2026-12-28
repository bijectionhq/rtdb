//! The bytes that the fields of a typed row hold, as a query charges them: a sum that overflows refuses.
use std::collections::BTreeMap;
use rtdb_budget::workspace::{checked_add_bytes, exhausted};
use rtdb_schema::model::Value;
use rtdb_value::{error::Result, model::entry_bytes};

/// Checked bytes one named field holds in a row, refusing on overflow.
pub fn checked_field_bytes(name: &str, value: &Value) -> Result<u64> {
    let base = u64::try_from(entry_bytes::<String, Value>()).map_err(|_| exhausted())?;
    let name_len = u64::try_from(name.len()).map_err(|_| exhausted())?;
    let heap = u64::try_from(value.heap_bytes()).map_err(|_| exhausted())?;
    checked_add_bytes(checked_add_bytes(base, name_len)?, heap)
}

/// Checked bytes a lowered row holds across all fields, refusing on overflow.
pub fn checked_fields_bytes(fields: &BTreeMap<String, Value>) -> Result<u64> {
    fields.iter().try_fold(0u64, |acc, (name, value)| {
        checked_add_bytes(acc, checked_field_bytes(name, value)?)
    })
}
