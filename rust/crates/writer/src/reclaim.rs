//! The writer's port to the domain's collection and erase passes (pass D owns the executors).

use rtdb_value::error::Result;
use uuid::Uuid;

/// The collection and erase passes a writer asks for: after it raises its restorable floor, and once an erase it
/// admitted needs its pass.
#[async_trait::async_trait]
pub trait WriterReclaim: Send + Sync {
    /// Deletes what the roots of `log`'s database retired that nothing current in its lineage still reaches, as of
    /// `head`, the head the writer's floor raise returned.
    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;
}
