//! Shared row-deadline timer descriptor used by `rtdb-fold-persisted::row_deadlines` and Pass C's due runner
//! (binding Amendment 7).

use rtdb_value::id::TableRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowDeadlineTimer {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
}
