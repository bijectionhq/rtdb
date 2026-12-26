//! What one stored event does to the count of its row.
//!
//! A commit, a replay of its record and a decision that is moved to a later position measure a row here and apply it with
//! [`CensusFold::apply`](super::CensusFold::apply).

use rtdb_format::event::StoredOperation;
use rtdb_value::census::{COUNTER_FIELD, CensusRegister};
use rtdb_value::{error::Result, id::TableRef, ordered::StructFields, value::Value};

use super::{RowSize, counter_slots, measure};

/// The image of a put, measured. Which totals it counts in follows from its key ([`Self::counted`]), which can still change
/// where the key holds the position of the decision.
pub struct MeasuredImage {
    /// The storage key of the row.
    pub key: Vec<u8>,
    /// Only a binary id can name a counter, including one whose amount is zero.
    amount: Option<i64>,
    size: RowSize,
}

impl MeasuredImage {
    pub fn of(table: &TableRef, definition: Option<&crate::meta::BranchTable>, cells: StructFields<Value>) -> Result<Self> {
        let has_binary_id = matches!(cells.get("_id"), Some(Value::Binary(_) | Value::FixedSizeBinary(_)));
        let amount = counter_slots::amount(has_binary_id, match cells.get(COUNTER_FIELD) {
            Some(Value::I64(value)) => Some(*value),
            _ => None,
        });
        let (key, size) = measure(table, definition, cells)?;
        Ok(Self { key, amount, size })
    }

    /// The totals that the row counts in under `register`.
    pub fn counted(&self, register: &CensusRegister, table: &TableRef) -> CountedPut {
        let counters = register.counters();
        let (counter_slots, counter) = counter_slots::contribution(self.amount, counters.len(), |slot| {
            counters.get(slot).is_some_and(|counter| counter.table == *table && counter.key == self.key)
        });
        CountedPut { bucket: register.bucket(table, &self.key), counter_slots, counter, size: self.size }
    }
}

/// A put with the totals that it counts in.
pub struct CountedPut {
    pub(super) bucket: usize,
    pub(super) counter_slots: Vec<u8>,
    pub(super) counter: i64,
    pub(super) size: RowSize,
}

impl CountedPut {
    /// A row of the group `bucket` that no counter names.
    pub fn in_group(bucket: usize, size: RowSize) -> Self { Self { bucket, counter_slots: Vec::new(), counter: 0, size } }
}

pub enum CountedChange {
    Put(CountedPut),
    Delete,
    Erase,
}

impl CountedChange {
    pub fn of(
        register: &CensusRegister, table: &TableRef, definition: Option<&crate::meta::BranchTable>, operation: StoredOperation,
    ) -> Result<Self> {
        Ok(match operation {
            StoredOperation::Put(cells) => Self::Put(MeasuredImage::of(table, definition, cells)?.counted(register, table)),
            StoredOperation::Delete(_) | StoredOperation::Redacted => Self::Delete,
            StoredOperation::Erase => Self::Erase,
        })
    }
}
