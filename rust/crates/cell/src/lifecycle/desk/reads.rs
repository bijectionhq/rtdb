//! The desk as a call that orders nothing sees it.

use rtdb_cell_registers::records::RecordReads;

use super::*;

/// The questions about one database that a caller of the cell may ask. Its holder can give the desk no order. The node that
/// answers may first finish or take back a restore that another caller left pending, because it hides the head.
#[derive(Clone)]
pub struct DeskReads(Arc<LifecycleDesk>);

impl DeskReads {
    pub fn new(desk: Arc<LifecycleDesk>) -> Self { Self(desk) }

    pub fn cell(&self) -> &Cell { self.0.cell() }

    pub fn records(&self) -> RecordReads<'_> { self.0.records().reads() }

    /// The committed head of `db`, or `None` where it has none.
    pub async fn suspension(&self, caller: &CallerScope, pool: &Pool, db: Db) -> Result<Option<SealedView>> {
        let request = LifecycleReadRequest { pool: pool.clone(), read: LifecycleRead::Suspension { db } };
        match self.0.read(caller, request).await? {
            LifecycleReadAnswer::Suspension(head) => Ok(head),
            _ => Err(other_answer()),
        }
    }
}

fn other_answer() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "A node answered a lifecycle read with something else")
}
