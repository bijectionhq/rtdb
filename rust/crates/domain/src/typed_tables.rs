//! The names of the typed tables and of the index tables beside them, and what a name alone decides.
//!
//! A layer below the typed model reads these names from a stored page or a catalog entry, where it holds no definition.

use rtdb_value::{id::{TableRef, matches_retention_hold_table}, key_id::UNITS};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod declared_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_names;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod typed_tables_w40_step;

pub use table_name::TableName;
pub use table_names::{MAX_NAME_BYTES, OWN, is_application_schema, is_own_table, typed_table};

/// The system cell of a typed row that holds its entity id.
pub const ID: &str = "_id";

/// The columns of a copy that a retention hold keeps, and of the unit postings beside it.
pub const HELD_IMAGE: &str = "image";
pub const HOLD_ID: &str = "hold";
pub const HELD_POSTING_UNITS: &str = "erasure_unit_digests";

/// The table of [`OWN`] that holds the parent of every bound.
pub const BOUND_PARENTS: &str = "bounds";

/// The suffix of the index table that holds the `units` entries of a typed table.
pub const UNITS_SUFFIX: &str = "units";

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

impl TableName {
    pub fn is_retention_hold(&self) -> bool { matches_retention_hold_table(&self.schema, &self.name) }

    pub fn new(schema: &str, name: &str) -> Option<Self> {
        rtdb_value::walks::run_where(typed_table(schema, name), || Self { schema: schema.to_owned(), name: name.to_owned() })
    }

    pub fn table_ref(&self) -> TableRef { TableRef::new(&self.schema, &self.name) }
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
    let typed_storage = name.starts_with('_') || is_own_table(name.split('$').next().unwrap_or(name));
    typed_tables_w40_step::is_engine_only(
        TableRef::engine_schema(schema), schema == OWN, typed_storage, TableRef::retired_owned_schema(schema),
    )
}

/// Whether an untyped write may name `table`. The answer rests on the name alone: guards, erasure by unit and feeds read
/// the index entries of a typed table, and only the judge of a typed submission writes them beside each row.
pub fn untyped_may_write(table: &TableRef) -> bool {
    !engine_table(&table.schema, &table.table) && !is_typed_schema(&table.schema)
}

/// Whether this reference names the intrinsic parent table of the bounds.
pub fn is_parent_table(table: &TableRef) -> bool { table.schema == OWN && table.table == BOUND_PARENTS }

/// Whether `table` holds the `units` entries of a typed table.
pub fn is_units(table: &TableRef) -> bool {
    table.table.rsplit_once('$').is_some_and(|(_, suffix)| suffix == UNITS_SUFFIX)
}

/// The held-image postings also carry the hold's erasure attachments.
pub fn is_held_units(table: &TableRef) -> bool {
    table.table.strip_suffix("$units").is_some_and(|name| matches_retention_hold_table(&table.schema, name))
}

/// The columns required to match a stored put against a closure.
pub fn unit_columns(table: &TableRef) -> &'static [&'static str] {
    erase_w29_step::matched_column(is_held_units(table), &[HELD_POSTING_UNITS], &[UNITS])
}

/// Every copy under a hold has the same independently erasable attachment.
pub fn hold_unit(hold: &[u8]) -> Vec<u8> {
    use sha2::Digest as _;
    let digest = sha2::Sha256::new_with_prefix(b"rtdb.retention-hold.unit/v1\0").chain_update(hold).finalize();
    [b"hold:".as_slice(), digest.as_slice()].concat()
}

/// A one-shot expiry nomination. Its stamp binds the full staged projection and its lease.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IndexStageExpiry {
    pub table: TableName,
    pub name: String,
    pub expires_at_micros: i64,
    pub stamp: [u8; 32],
}
