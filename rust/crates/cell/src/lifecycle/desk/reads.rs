//! The desk as a call that orders nothing sees it.

#[path = "reads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_step;
use reads_step as step;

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
    pub async fn suspension(&self, caller: &CallerScope, pool: &Pool, db: Db) -> Result<Option<HeadView>> {
        let reply = self.ask(caller, pool, step::suspension(db)).await?;
        step::accept(step::take_head(reply)).map_err(|()| other_answer())
    }

    /// One page of the databases born of `db`, or `None` where `db` has no head.
    pub async fn forks(
        &self, caller: &CallerScope, pool: &Pool, db: Db, after: Option<Db>,
    ) -> Result<Option<ForksView>> {
        let reply = self.ask(caller, pool, step::forks(db, after)).await?;
        step::accept(step::take_page(reply)).map_err(|()| other_answer())
    }

    /// How the decision about the holds on the lost `db` stands, or `None` where none is open.
    pub async fn loss_holds(&self, caller: &CallerScope, pool: &Pool, db: Db) -> Result<Option<LossHolds>> {
        let reply = self.ask(caller, pool, step::loss_holds(db)).await?;
        step::accept(step::take_holds(reply)).map_err(|()| other_answer())
    }

    async fn ask(
        &self, caller: &CallerScope, pool: &Pool, query: step::Query<Db>,
    ) -> Result<step::Reply<HeadView, ForksView, LossHolds>> {
        let (pool, query) = step::request(pool.clone(), query);
        let read = match query {
            step::Query::Suspension(db) => LifecycleRead::Suspension { db },
            step::Query::Forks(db, after) => LifecycleRead::Forks { db, after },
            step::Query::LossHolds(db) => LifecycleRead::LossHolds { db },
        };
        let answer = self.0.read(caller, LifecycleReadRequest { pool, read }).await?;
        Ok(match answer {
            LifecycleReadAnswer::Head(head) => step::Reply::Head(head),
            LifecycleReadAnswer::Forks(page) => step::Reply::Forks(page),
            LifecycleReadAnswer::LossHolds(holds) => step::Reply::LossHolds(holds),
            _ => step::Reply::Other,
        })
    }
}

fn other_answer() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "A node answered a lifecycle read with something else")
}
