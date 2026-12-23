//! The control records as a call that orders nothing sees them.

use super::*;

/// The records behind an answer about one database. Its holder can change none of them, and reaches no other record.
#[derive(Clone, Copy)]
pub struct RecordReads<'a>(&'a ControlRecords);

impl ControlRecords {
    pub fn reads(&self) -> RecordReads<'_> { RecordReads(self) }
}

impl RecordReads<'_> {
    pub async fn binding(&self, cell: &Cell, db: Db) -> Result<Option<DatabaseBinding>> { self.0.binding(cell, db).await }

    pub async fn loss_record(&self, cell: &Cell, lost: Db) -> Result<Option<LossRecord>> { self.0.loss_record(cell, lost).await }
}
