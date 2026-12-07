use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};

use crate::snapshot::Snapshot;

/// Supplies a captured head and loads the tables named by a read.
#[async_trait::async_trait]
pub trait ReadBasis: Send + Sync + Sized {
    fn snapshot(&self) -> &Snapshot;
    fn cut(&self) -> Cut;
    fn check_not_undone(&self, position: u64) -> Result<()>;
    fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64;
    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef>;
    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self>;
}
