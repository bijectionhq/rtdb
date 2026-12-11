//! The place owner's carry confirmation (SHARD-v2 ix-guard, R28).
//!
//! An erase that kept payload-free totals (`keeps_erased`) leaves a count at each erased row's logical place, in the partial of
//! the shard that owns the row's cell (SHARD-v2 R57 §3.1): a place several shards own has one partial at each, summed at a cut,
//! and a partial moves only with its owner's last cell of the place, by its carry
//! ([`rtdb_tx::transact::ResolvedTransact::retaining_places`], [`crate::owner::writer::adoption`]). Each owner shard therefore
//! confirms, for the erase, that it folded the erase and holds the carries of the cells it owns, and names its own database; the purge receipt lists each shard's
//! totals and settles only once every shard database confirmed ([`rtdb_erasure::progress::EraseEvidence::confirmed_kept_totals`]).

use std::collections::BTreeSet;

use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::ShardWriter;

impl ShardWriter {
    /// The confirmation this shard owes an erase at `erased_at` that kept the `carried` totals, named by `database`, the
    /// one this shard's stream lives in: each total under this shard's own database. It publishes what the shard holds
    /// (its writer settled and caught up, so the carries it folded are in the state it published) and answers once it has
    /// applied the erase; a shard that has not refuses retryably, and the purge waits for it.
    pub async fn kept_total_witnesses(
        &mut self, database: uuid::Uuid, erased_at: Version, carried: &BTreeSet<KeptTotalIdentity>,
    ) -> Result<BTreeSet<KeptTotalIdentity>> {
        self.settle().await?;
        self.catch_up().await?;
        if !carried.is_empty() && self.applied_through() <= erased_at {
            return Err(Anomaly::from_code(rtdb_writer::errors::KEPT_TOTAL_UNCONFIRMED,
                "A shard has not applied the erase whose carry confirmation it owes"));
        }
        Ok(carried.iter().map(|total| KeptTotalIdentity { database: *database.as_bytes(), ..total.clone() }).collect())
    }
}
