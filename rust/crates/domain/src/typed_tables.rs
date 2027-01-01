//! The names of the typed tables and of the index tables beside them, and what a name alone decides.
//!
//! A layer below the typed model reads these names from a stored page or a catalog entry, where it holds no definition.

use rtdb_storage_encoding::key_id::UNITS;
use rtdb_storage_encoding::id::TableRef;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_names;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod typed_tables_w40_step;

pub use table_name::{BOUND_PARENTS, TableName, is_parent_table};
pub use table_names::{MAX_NAME_BYTES, OWN, UNITS_SUFFIX, is_application_schema, is_own_table, typed_table};

/// The system cell of a typed row that holds its entity id.
pub const ID: &str = "_id";

/// A declared identifier: lowercase, at most [`MAX_NAME_BYTES`], and never starting with `_`.
pub fn declared_identifier(name: &str) -> bool {
    declared_name::is_declared(name.as_bytes(), MAX_NAME_BYTES)
}

impl TryFrom<String> for TableName {
    type Error = &'static str;

    fn try_from(qualified: String) -> Result<Self, Self::Error> {
        let (schema, name) = qualified.split_once('.').ok_or("A typed table is schema.name")?;
        Self::new(schema, name).ok_or("A typed table is <schema>.<name>, both lowercase identifiers, outside the reserved schemas")
    }
}

impl From<TableName> for String {
    fn from(table: TableName) -> Self { table.to_string() }
}

impl serde::Serialize for TableName {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut buf = [0u8; 256];
        let len = typed_tables_w40_step::inline_length(self.schema.len(), self.name.len(), buf.len());
        if let Some(dst) = len.and_then(|n| buf.get_mut(..n)) {
            let schema = self.schema.as_bytes();
            let name = self.name.as_bytes();
            if let Some((head, dot, tail)) = dst.split_at_mut_checked(schema.len())
                .and_then(|(head, rest)| rest.split_first_mut().map(|(dot, tail)| (head, dot, tail)))
            {
                head.copy_from_slice(schema);
                *dot = b'.';
                tail.copy_from_slice(name);
                if let Ok(text) = std::str::from_utf8(dst) {
                    return serializer.serialize_str(text);
                }
            }
        }
        serializer.serialize_str(&self.to_string())
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.schema, self.name)
    }
}

/// Whether `schema` holds typed tables: that of the engine's own, or one of an application.
pub fn is_typed_schema(schema: &str) -> bool {
    typed_tables_w40_step::is_typed(schema == OWN, is_application_schema(schema))
}

/// Whether only the engine writes `schema.name`, and it is no typed table, no index table of one and not their registry.
/// [`TableRef::engine_schema`] asks about the schema alone, and `rtdb` has tables of both kinds.
pub fn engine_table(schema: &str, name: &str) -> bool {
    let stem = name.split_once('$').map_or(name, |(stem, _)| stem);
    typed_tables_w40_step::is_engine_only(
        TableRef::engine_schema(schema), schema == OWN, table_names::is_typed_storage(stem), TableRef::retired_owned_schema(schema),
    )
}

/// Whether an untyped write may name `table`. The answer rests on the name alone: guards, erasure by unit and feeds read
/// the index entries of a typed table, and only the judge of a typed submission writes them beside each row.
pub fn untyped_may_write(table: &TableRef) -> bool {
    typed_tables_w40_step::admits_untyped(engine_table(&table.schema, &table.table), is_typed_schema(&table.schema))
}

/// Whether `table` holds the `units` entries of a typed table.
pub fn is_units(table: &TableRef) -> bool {
    table_names::is_units_suffix(table.table.rsplit_once('$').map(|(_, suffix)| suffix))
}

/// The columns required to match a stored put against a closure.
pub fn unit_columns(_table: &TableRef) -> &'static [&'static str] { &[UNITS] }

/// A one-shot expiry nomination. Its stamp binds the full staged projection and its lease.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IndexActivation {
    pub table: TableName,
    pub name: String,
    pub declared_at_micros: i64,
    pub stamp: [u8; 32],
}
