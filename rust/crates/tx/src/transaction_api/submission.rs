#[path = "submission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_step;

use rtdb_budget::allocation::allocation_overflow;
use std::sync::Arc;

use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, value::Value}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

/// Whether a SQL statement may name a table for a write. The writer clears the same names again before it stages any.
pub use rtdb_typed::client_write::untyped_may_write;

#[derive(Clone, Debug)]
pub struct UserMetadata { value: Arc<Value>, _reservation: Arc<MemoryReservation> }
impl UserMetadata {
    pub fn new(mut value: Value, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !matches!(value, Value::Struct(_)) { return Err(Anomaly::from_code(crate::errors::INVALID_USER_METADATA, "Transaction metadata must be a document")); }
        value.admit_object_dates()?;
        let reservation = memory.reserve(submission_step::metadata_charge(value.retained_bytes()?).ok_or_else(allocation_overflow)?)?;
        Ok(Self { value: Arc::new(value), _reservation: reservation })
    }
    pub fn value(&self) -> &Value { &self.value }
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
