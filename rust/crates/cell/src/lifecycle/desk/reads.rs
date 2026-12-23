//! The desk as a call that orders nothing sees it.

use rtdb_cell_records::records::RecordReads;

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
    pub async fn suspension(&self, caller: &CallerScope, name: DatabaseName, pool: &Pool, db: Db) -> Result<Option<HeadView>> {
        match self.ask(caller, name, pool, LifecycleRead::Suspension { db }).await? {
            LifecycleReadAnswer::Head(head) => Ok(head),
            _ => Err(other_answer()),
        }
    }

    /// One page of the databases born of `db`, or `None` where `db` has no head.
    pub async fn forks(
        &self, caller: &CallerScope, name: DatabaseName, pool: &Pool, db: Db, after: Option<Db>,
    ) -> Result<Option<ForksView>> {
        match self.ask(caller, name, pool, LifecycleRead::Forks { db, after }).await? {
            LifecycleReadAnswer::Forks(page) => Ok(page),
            _ => Err(other_answer()),
        }
    }

    /// How the decision about the holds on the lost `db` stands, or `None` where none is open.
    pub async fn loss_holds(&self, caller: &CallerScope, name: DatabaseName, pool: &Pool, db: Db) -> Result<Option<LossHolds>> {
        match self.ask(caller, name, pool, LifecycleRead::LossHolds { db }).await? {
            LifecycleReadAnswer::LossHolds(holds) => Ok(holds),
            _ => Err(other_answer()),
        }
    }

    async fn ask(&self, caller: &CallerScope, name: DatabaseName, pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        self.0.read(caller, LifecycleReadRequest { name, pool: pool.clone(), read }).await
    }
}

fn other_answer() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "A node answered a lifecycle read with something else")
}
