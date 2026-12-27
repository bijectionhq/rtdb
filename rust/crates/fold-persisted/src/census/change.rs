//! What one stored event does to the count of its row.
//!
//! A commit, a replay of its record and a decision that is moved to a later position measure a row here and apply it with
//! [`CensusFold::apply`](super::CensusFold::apply).

use rtdb_format::event::StoredOperation;
use rtdb_value::census::CensusRegister;
use rtdb_value::{error::Result, id::TableRef, ordered::StructFields, value::Value};

use super::{RowSize, measure};

/// The image of a put, measured. Which group it counts in follows from its key ([`Self::counted`]), which can still change
/// where the key holds the position of the decision.
pub struct MeasuredImage {
    /// The storage key of the row.
    pub key: Vec<u8>,
    size: RowSize,
}

impl MeasuredImage {
    pub fn of(table: &TableRef, definition: Option<&crate::meta::BranchTable>, cells: StructFields<Value>) -> Result<Self> {
        let (key, size) = measure(table, definition, cells)?;
        Ok(Self { key, size })
    }

    /// The group that the row counts in under `register`.
    pub fn counted(&self, register: &CensusRegister, table: &TableRef) -> CountedPut {
        CountedPut::in_group(register.bucket(table, &self.key), self.size)
    }
}

/// A put with the group that it counts in.
pub struct CountedPut {
    pub(super) bucket: usize,
    pub(super) size: RowSize,
}

impl CountedPut {
    pub fn in_group(bucket: usize, size: RowSize) -> Self { Self { bucket, size } }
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
