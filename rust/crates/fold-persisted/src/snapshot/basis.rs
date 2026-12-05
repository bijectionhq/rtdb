use rtdb_types::applied_cut::Cut;
use rtdb_value::{error::Result, id::TableRef};

use crate::snapshot::Snapshot;

/// Supplies a captured head and loads the tables named by a read.
#[async_trait::async_trait]
pub trait ReadBasis: Send + Sync + Sized {
    fn snapshot(&self) -> &Snapshot;
    fn cut(&self) -> Cut;
    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef>;
    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self>;
}
