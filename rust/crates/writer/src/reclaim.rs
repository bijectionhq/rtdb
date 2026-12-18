//! The writer's port to the domain's collection and erase passes (pass D owns the executors).

use std::sync::Arc;

use rtdb_value::error::Result;
use uuid::Uuid;

/// What one pass of disposing an ended database reported (SHARD-v2 R1): [`Self::Gone`] once every segment drop settled,
/// cleanup finished and its permanent disposal receipt is published with its key leases past; otherwise [`Self::Pending`],
/// which a later pass finishes (a deferred step, a lease or retention not yet past).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    Gone,
    Pending,
}



/// The collection and erase passes a writer asks for: after it raises its restorable floor, and once an erase it
/// admitted needs its pass.
#[async_trait::async_trait]
pub trait WriterReclaim: Send + Sync {
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows>;

    fn retires_erase_ledger(&self) -> bool { self.erase_retirement_windows().is_some() }

    /// Deletes what the roots of `log`'s database retired that nothing current in its lineage still reaches, as of
    /// `head`, the head the writer's floor raise returned.
    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;


    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11), which its writer's admission reads and its
    /// removal job writes: the database's own, so a throttle never reaches another database.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind>;

    /// Drives the disposal of `ended`, a database of `pool` whose log ended by a drop, through the one path every ended
    /// database takes: each segment dropped through the drop-intent journal, cleanup finished and the receipt published.
    /// Every step resumes after a crash, so the call is repeated until it answers [`DisposalProgress::Gone`].
    async fn dispose_ended(&self, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded) -> Result<DisposalProgress>;

}

/// The domain's collection and erase passes, as a writer asks for them through [`WriterReclaim`],
/// and the successors its erase jobs recorded, which every database's heads and jobs read its files
/// through. Each call supplies a standalone [`crate::parked_floor::ParkedFloor`] reader so
/// collection reads a parked database's floor independently of the writer opener.
#[async_trait::async_trait]
pub trait DomainReclaim: rtdb_maintenance::jobs::SuccessorSource {
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }

    fn retires_erase_ledger(&self) -> bool { self.erase_retirement_windows().is_some() }

    /// Deletes what `log`'s database's roots retired that nothing current in its lineage still reaches, as of `head`.
    async fn collect(
        &self, floor: &crate::parked_floor::ParkedFloor, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;


    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, floor: &crate::parked_floor::ParkedFloor, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11). A domain that runs no removal job keeps no
    /// standing, so every database of it is on track and none is throttled.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> {
        let _ = database;
        Arc::default()
    }

    /// [`WriterReclaim::dispose_ended`] over `floor`. A domain that disposes of no database leaves the disposal pending.
    async fn dispose_ended(
        &self, floor: &crate::parked_floor::ParkedFloor, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<DisposalProgress> {
        let _ = (floor, pool, ended);
        Ok(DisposalProgress::Pending)
    }

}
