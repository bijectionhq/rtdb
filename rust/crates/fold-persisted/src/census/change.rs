//! What one stored event does to the count of its row.
//!
//! A commit, a replay of its record and a decision that is moved to a later position measure a row here and apply it with
//! [`CensusFold::apply`](super::CensusFold::apply).

use rtdb_format::event::StoredOperation;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use super::{RowSize, measure};

#[derive(Clone, Copy)]
pub enum CountedChange {
    Put(RowSize),
    Delete,
    Erase,
}

impl CountedChange {
    pub fn of(table: &TableRef, definition: Option<&crate::branch_table::BranchTable>, operation: StoredOperation) -> Result<Self> {
        Ok(match operation {
            StoredOperation::Put(cells) => Self::Put(measure(table, definition, cells)?.1),
            StoredOperation::Delete(_) | StoredOperation::Redacted => Self::Delete,
            StoredOperation::Erase => Self::Erase,
        })
    }
}
