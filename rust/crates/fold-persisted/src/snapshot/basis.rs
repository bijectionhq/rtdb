use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{cell::Cell, error::Result, id::TableRef, timestamp::Timestamp, unit_digest::UnitAnchorKey};

use crate::{history::UnitAnchor, snapshot::Snapshot};

/// Supplies a captured head and loads the tables named by a read.
#[async_trait::async_trait]
pub trait ReadBasis: Send + Sync + Sized {
    fn snapshot(&self) -> &Snapshot;
    fn cut(&self) -> Cut;
    fn check_not_undone(&self, position: u64) -> Result<()>;
    fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64;
    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef>;
    /// The anchor row held at the captured decision basis (SHARD-v2 §5.1 K2).
    fn unit_anchor(&self, unit: &UnitAnchorKey) -> Option<&UnitAnchor>;
    /// Whether this head holds the unit's marker for this writing cell (SHARD-v2 §5.1 K3).
    fn unit_marked(&self, unit: &[u8; 32], cell: Cell) -> bool;
    /// The binding for the named point in this carrier's fold.
    fn binding_premise(&self, point: &BindingPoint, carrier: Cell) -> Option<BoundUnit>;
    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self>;
}
