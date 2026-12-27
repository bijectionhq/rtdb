//! Logical placement of a retention-hold copy and its source.

use rtdb_typed_model::model::TableName;
use rtdb_value::{id::TableRef, value::Value};

pub fn hold_source_cells(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<(TableRef, Vec<u8>)> {
    let Some(Value::Utf8(source)) = cells.get("source_table") else { return None };
    let source = TableName::try_from(source.clone()).ok()?.table_ref();
    match (cells.get("source_place"), cells.get("source_id")) {
        (Some(Value::Binary(place)), Some(Value::Binary(id))) => Some((source, rtdb_value::place::row_key(place, id))),
        _ => None,
    }
}
