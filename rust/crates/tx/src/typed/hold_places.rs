//! Logical placement of a legal-hold copy and its source.

use rtdb_typed::model::TableName;
use rtdb_value::{id::TableRef, value::Value};

/// Whether `table` is `sys.held` or one of its index tables (`sys.held$units`, `$places`, `$changes`, `$expires`): the tables
/// whose rows lie at a held copy's source row's cell.
pub fn is_legal_hold_storage(table: &TableRef) -> bool {
    let base = table.table.split_once('$').map_or(table.table.as_str(), |(base, _)| base);
    rtdb_value::id::matches_legal_hold_table(&table.schema, base)
}

pub fn hold_source_cells(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<(TableRef, Vec<u8>)> {
    let Some(Value::Utf8(source)) = cells.get("source_table") else { return None };
    let source = TableName::try_from(source.clone()).ok()?.table_ref();
    match (cells.get("source_place"), cells.get("source_id")) {
        (Some(Value::Binary(place)), Some(Value::Binary(id))) => Some((source, rtdb_value::place::row_key(place, id))),
        _ => None,
    }
}
