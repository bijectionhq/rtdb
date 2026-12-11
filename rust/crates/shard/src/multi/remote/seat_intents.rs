//! The seam between a topology act that seats a shard on another node and the node's private seat journal
//! (SHARD-v2 R4).
//!
//! A node that restarts must find the shards placement seated on it without a nudge, so every act that commits a remote
//! seat appends the exact intent first: the database, the shard, the places moved, the node and the new seat epoch.
//! Home's placement, committed under its seat fence, stays authoritative: an intent alone grants no seat, and one an act
//! abandoned before its `Place` is ignored by the node until placement corroborates it. An exact retry of an intent
//! succeeds, so a repeated act records nothing new.

use uuid::Uuid;

use rtdb_fold_persisted::history::PlacedRange;
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

/// Where a node's seat intents are made durable. The cell implements it over the pool's private journal.
#[async_trait::async_trait]
pub trait SeatIntents: Send + Sync {
    /// Recovers a receiver chosen by a split before it committed its Place.
    async fn split_receiver(&self, database: Uuid, shard: ShardId) -> Result<Option<crate::SeatCandidate>>;

    /// Makes durable that `shard` of `database` is to be seated on `node` under `seat_epoch`, owning `places`.
    /// Idempotent for the exact same intent; another intent at the same epoch is a conflict.
    async fn record(&self, database: Uuid, shard: ShardId, places: Vec<PlacedRange>, node: &str, seat_epoch: u64, pool: Option<&Pool>) -> Result<()>;
}

/// The journal and the home database an act records its intent for.
#[derive(Clone, Copy)]
pub struct Seating<'a> {
    pub intents: &'a dyn SeatIntents,
    pub database: Uuid,
    pub pool: Option<&'a Pool>,
}

impl Seating<'_> {
    /// Records the intent. A topology act calls it before its `Place` commits and stops if it fails.
    pub(crate) async fn record(&self, shard: ShardId, places: Vec<PlacedRange>, node: &str, seat_epoch: u64) -> Result<()> {
        self.intents.record(self.database, shard, places, node, seat_epoch, self.pool).await
    }
}
