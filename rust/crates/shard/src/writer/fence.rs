//! The owner's mask fence witness (SHARD-v2 R52, R53).
//!
//! An erase by unit is one family-level mask commit. Each owner database fences its writes against that committed mask
//! ([`ShardWriter::hold_committed`]) and its flush masks its files under it ([`crate::CatalogFlush`]), so it never waits for a
//! member's resolution of the erase. It witnesses the fence among the erase's progress records, under the database its own
//! stream lives in, once its writer applied the erase: the purge of the owner's storage waits for the witness.

use rtdb_fold_persisted::ledger::erase_ledger::OwnerFence;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::ShardWriter;

impl ShardWriter {
    /// The fence this shard owes an erase by unit at `erased_at`, named by `database`, the one this shard's stream lives in.
    /// It reads the committed family mask afresh and holds it for every later decision, and answers once it applied the erase;
    /// a shard that has not refuses retryably, and the purge waits for it. Asked again, it answers the same witness.
    pub async fn owner_fence_witness(&mut self, database: uuid::Uuid, erased_at: Version) -> Result<OwnerFence> {
        self.settle().await?;
        self.catch_up().await?;
        if self.applied_through() <= erased_at {
            return Err(Anomaly::from_code(rtdb_writer::errors::OWNER_FENCE_PENDING,
                "A shard has not applied the erase whose mask fence it owes"));
        }
        self.hold_committed().await?;
        Ok(OwnerFence { database: *database.as_bytes(), erased_at: erased_at.0 })
    }
}
