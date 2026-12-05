use arrow_schema::Schema;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};


/// Digest of the encoded checkpoint root, before encryption or packing.
pub fn publication_digest(bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).into()
}

pub fn legacy_table_ref(name: &str) -> Result<TableRef> {
    let (schema, table) = name.split_once('/').unwrap_or(("public", name));
    if schema.is_empty() || table.is_empty() || table.contains('/') {
        return Err(invalid(format!("Invalid recorded table name: {name}")));
    }
    Ok(TableRef::new(schema, table))
}

pub const DECLARED_COLUMNS: &str = "io.rtdb.sql.declared-columns.v1";

pub fn schema_with_declarations(
    schema: Schema, declarations: &rtdb_value::ordered::StructFields<rtdb_value::logical::LogicalType>,
) -> Result<Schema> {
    if schema.metadata().contains_key(DECLARED_COLUMNS) {
        return Err(invalid("The SQL declaration metadata is reserved"));
    }
    if declarations.is_empty() { return Ok(schema); }
    let mut metadata = schema.metadata().clone();
    metadata.insert(DECLARED_COLUMNS.into(), serde_json::to_string(declarations).map_err(invalid)?);
    Ok(schema.with_metadata(metadata))
}

pub fn schema_declarations(
    schema: &Schema,
) -> Result<rtdb_value::ordered::StructFields<rtdb_value::logical::LogicalType>> {
    schema.metadata().get(DECLARED_COLUMNS)
        .map(|declarations| serde_json::from_str(declarations).map_err(invalid))
        .transpose().map(Option::unwrap_or_default)
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-catalog", error.to_string())
}

pub mod entry;
