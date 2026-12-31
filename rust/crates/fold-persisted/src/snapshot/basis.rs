use rtdb_storage_encoding::coord::TimedCut as Cut;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use crate::snapshot::Snapshot;

/// Supplies a captured head and loads the tables named by a read.
#[async_trait::async_trait]
pub trait ReadBasis: Send + Sync + Sized {
    fn snapshot(&self) -> &Snapshot;
    fn cut(&self) -> Cut;
    /// The first version whose rows a read of `table` at `cut` shows ([`crate::meta::DbHead::shown_from`]).
    fn shown_from(&self, table: &TableRef, cut: Cut) -> u64;
    fn check_not_undone(&self, position: u64) -> Result<()>;
    /// The cap of the restore that undid `position`, if one did.
    fn undone_cap(&self, position: u64) -> Option<u64>;
    /// The position of the newest restore record at or below `position`, or 0.
    fn restored_by(&self, position: u64) -> u64;
    fn all_resident(&self) -> bool { false }
    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef>;
    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self>;
}
