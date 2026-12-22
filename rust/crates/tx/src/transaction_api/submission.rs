use rtdb_budget::allocation::allocation_overflow;
use std::sync::Arc;

use {rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, timestamp::Timestamp, value::Value}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

/// The schemas no transaction writes. `rtdb` holds the retry receipts and the batch times, and `store` the counts of the
/// constraints: a write there would let a key decide twice, or a constraint count rows it does not have.
pub fn is_reserved_write_schema(schema: &str) -> bool {
    matches!(schema, "rtdb" | "store" | "xt" | "information_schema" | "pg_catalog") || TableRef::retired_owned_schema(schema)
}

/// Whether an untyped write, a SQL statement or a native Transact, is refused `schema` by its name alone.
/// Beside the schemas no transaction writes, those are the schemas of the typed tables. The judge of a typed submission
/// writes the index entries of each row it changes, and guards, erasure by unit and feeds read those entries instead of
/// the rows. An untyped write would leave none, so a guard would call its rows unchanged and an erase would miss them.
pub fn refuses_untyped_write(schema: &str) -> bool {
    is_reserved_write_schema(schema) || rtdb_typed::model::SCHEMAS.contains(&schema)
}

pub enum MetadataErasureUnit {
    Table { table: TableRef, id: EntityId },
}

impl MetadataErasureUnit {
    fn parse(value: &Value) -> Result<Option<Self>> {
        let Value::Struct(metadata) = value else { return Ok(None); };
        let Some(target) = metadata.get("rtdb_erasure_unit_v1") else { return Ok(None); };
        let invalid = || Anomaly::from_code(crate::errors::METADATA_ERASURE_UNIT,
            "Metadata erasure requires one table and an exact entity ID");
        let Value::Struct(fields) = target else { return Err(invalid()); };
        if fields.len() != 2 { return Err(invalid()); }
        let id = fields.get("id").ok_or_else(invalid)?;
        let target = fields.get("table");
        let id = id.entity_id()?;
        let unit = match target {
            Some(Value::Utf8(table)) => {
                let table = TableRef::parse(table)?;
                if is_reserved_write_schema(&table.schema) { return Err(invalid()); }
                Self::Table { table, id }
            }
            _ => return Err(invalid()),
        };
        Ok(Some(unit))
    }
}

#[derive(Clone, Debug)]
pub struct UserMetadata { value: Arc<Value>, _reservation: Arc<MemoryReservation> }
impl UserMetadata {
    pub fn new(mut value: Value, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !matches!(value, Value::Struct(_)) { return Err(Anomaly::from_code(crate::errors::INVALID_USER_METADATA, "Transaction metadata must be a document")); }
        value.admit_object_dates()?;
        MetadataErasureUnit::parse(&value)?;
        let reservation = memory.reserve(value.retained_bytes()?.checked_add(128).ok_or_else(allocation_overflow)?)?;
        Ok(Self { value: Arc::new(value), _reservation: reservation })
    }
    pub fn value(&self) -> &Value { &self.value }

    pub fn erasure_unit(&self) -> Result<Option<MetadataErasureUnit>> { MetadataErasureUnit::parse(self.value()) }
}

#[derive(Clone, Debug)]
pub struct SubmitOptions {
    pub default_tz: String,
    pub system_time: Option<Timestamp>,
    pub user: Option<String>,
    pub user_metadata: Option<UserMetadata>,
}
impl Default for SubmitOptions {
    fn default() -> Self { Self { default_tz: "UTC".into(), system_time: None, user: None, user_metadata: None } }
}
