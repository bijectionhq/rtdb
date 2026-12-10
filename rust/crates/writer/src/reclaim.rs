//! The writer's port to the domain's collection and erase passes (pass D owns the executors).

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Lsn, error::Result};
use uuid::Uuid;

/// What one shard of a database of more than one shard has collected, on home's position line (SHARD-v2 R1, A21): every
/// copy of the shard's stream strictly below `collected_before` is dropped and settled, in every storage incarnation of
/// the shard through `placement_epoch`. Collection joins them with its own bound for a history floor receipt; a shard
/// without one, or one at another epoch, leaves the receipt pending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardEvidence {
    pub shard: ShardId,
    pub placement_epoch: u64,
    pub collected_before: Lsn,
}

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
    /// Deletes what the roots of `log`'s database retired that nothing current in its lineage still reaches, as of
    /// `head`, the head the writer's floor raise returned.
    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// [`Self::collect`] of a database of more than one shard, which also names what each shard has collected: its history
    /// floor receipt settles only with the evidence of every shard (SHARD-v2 R1).
    async fn collect_with_shard_evidence(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, evidence: &[ShardEvidence],
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// Drives the disposal of `ended`, a database of `pool` whose log ended by a drop, through the one path every ended
    /// database takes: each segment dropped through the drop-intent journal, cleanup finished and the receipt published.
    /// Every step resumes after a crash, so the call is repeated until it answers [`DisposalProgress::Gone`].
    async fn dispose_ended(&self, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalProgress>;
}

/// The domain's collection and erase passes, as a [`crate::DatabaseOpener`]'s databases ask for them through
/// [`WriterReclaim`], and the successors its erase jobs recorded, which every database's heads and jobs read its files
/// through. Each call names the opener, through which collection opens a parked database to read its floor.
#[async_trait::async_trait]
pub trait DomainReclaim: rtdb_maintenance::jobs::SuccessorSource {
    /// Deletes what `log`'s database's roots retired that nothing current in its lineage still reaches, as of `head`.
    async fn collect(
        &self, opener: &crate::DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// [`Self::collect`] of a database of more than one shard, given what each shard has collected. A domain that certifies
    /// no shard's collection leaves `evidence` unused, so the history floor receipt of such a database stays pending.
    async fn collect_with_shard_evidence(
        &self, opener: &crate::DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, evidence: &[ShardEvidence],
    ) -> Result<()> {
        let _ = evidence;
        self.collect(opener, log, head).await
    }

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, opener: &crate::DatabaseOpener, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;

    /// [`WriterReclaim::dispose_ended`] over `opener`. A domain that disposes of no database leaves it pending, so the
    /// receipt of a sharded database's history floor stays pending too.
    async fn dispose_ended(
        &self, opener: &crate::DatabaseOpener, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded,
    ) -> Result<DisposalProgress> {
        let _ = (opener, pool, ended);
        Ok(DisposalProgress::Pending)
    }
}
