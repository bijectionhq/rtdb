//! Lets a pool retire once the databases that left it have left nothing there.
//!
//! A database that moves away or is declared lost writes a hold on the pool that it leaves, because segments of it stay on
//! record there. Whoever holds the database now trims or disposes of them: any node of the storage domain can. This job reads
//! how far that came, and destroys nothing. It ends a hold once Logkeeper has no segment of the database on record that this
//! pool wrote, or has nothing of the log at all. Logkeeper forgets a segment only when its key and every store of it are
//! settled.

use std::{sync::Arc, time::Duration};

use futures::{StreamExt, stream};
use rtdb_blob::ListingWalk;
use rtdb_cell_registers::records::{ControlRecords, HeldPoolSegments};
use rtdb_effects::Effects;
use rtdb_log::PoolLog;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_store::register::{Db, Pool};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use rtdb_cell_registers::passes::{Spaced, run_job};

/// The rest between two passes.
const REVIEW_EVERY: Duration = Duration::from_secs(30);

const HOLDS_PER_PAGE: usize = 256;

const JUDGED_AT_ONCE: usize = 16;

/// Passive: one node's part in ending the holds on its own pool.
pub struct PoolHolds {
    pool: Pool,
    log: PoolLog,
    store: Arc<UnitStore>,
    records: ControlRecords,
}

impl PoolHolds {
    /// `log` is the log of the node's own pool.
    pub fn new(pool: Pool, log: PoolLog, store: Arc<UnitStore>, records: ControlRecords) -> Self {
        Self { pool, log, store, records }
    }

    pub async fn run(self, effects: Effects, cancellation: CancellationToken) {
        let holds = &self;
        let review = Spaced::after_a_rest(effects.monotonic().as_ref(), REVIEW_EVERY, || async move {
            if let Err(error) = holds.pass().await {
                tracing::warn!(pool = %holds.pool, code = %error.code, "Could not list the holds on this pool");
            }
        });
        run_job(review, cancellation.cancelled()).await;
    }

    /// Judges every hold on the pool once. A listing that fails or repeats itself ends the pass, and the next one starts over.
    pub async fn pass(&self) -> Result<()> {
        let mut walk = ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let (held, next) = self.records.held_pool_segments(&self.pool, after, HOLDS_PER_PAGE).await?;
            stream::iter(held).for_each_concurrent(JUDGED_AT_ONCE, |held| async move { self.judge(&held).await }).await;
            walk.advance(next, None)?;
        }
        Ok(())
    }

    /// An error is no answer, so the hold stands. A database that came back meanwhile has written it anew, and that one stands too.
    async fn judge(&self, held: &HeldPoolSegments) {
        let database = held.database();
        let released = match self.left_nothing(database).await {
            Ok(false) => return,
            Ok(true) => self.records.release_pool_segments(held).await.map(drop),
            Err(error) => Err(error),
        };
        if let Err(error) = released {
            tracing::warn!(%database, pool = %self.pool, code = %error.code, "A hold on this pool stays until it can be judged");
        }
    }

    async fn left_nothing(&self, database: Db) -> Result<bool> {
        // The registers of a disposed database are gone, so its head can say nothing any more.
        if CollectionRecords::new(self.store.as_ref()).log_retirement(database.0).await?.is_gone() { return Ok(true); }
        self.log.database(database.0).is_on_record_here().await.map(|here| !here).map_err(rtdb_log::log_error)
    }
}
