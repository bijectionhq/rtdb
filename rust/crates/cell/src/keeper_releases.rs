//! Frees the disks of the pool's keepers from dropped segments.
//!
//! Every node of a pool runs this. It asks again, until each genesis member of a dropped segment answers, and it is the
//! only caller that settles what they owe: a segment's key can be destroyed from any pool of the domain, but only the
//! segment's own pool may tell its keepers to drop it. That holds after the database moved to another pool too, so the
//! pool a database left may retire only once nothing of the database remains on its keepers.

#[path = "keeper_releases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_releases_step;
use keeper_releases_step as step;

use std::sync::Arc;

use futures::{StreamExt, stream};
use rtdb_cell_records::records::{ControlRecords, HeldPoolSegments};
use rtdb_effects::Effects;
use rtdb_log::PoolLog;
use rtdb_reclaim_ledger::collection::{
    CollectionRecords,
    keeper_release::{KEEPER_RELEASE_RETRY, KEEPER_RELEASES_AT_ONCE, KEEPER_RELEASES_PER_PASS, keeper_release_passes},
};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::passes::{Due, Job, run_job};

/// One node's part in emptying the keepers of its own pool.
pub struct KeeperReleases {
    cell: Cell,
    pool: Pool,
    log: PoolLog,
    store: Arc<UnitStore>,
    records: ControlRecords,
}

/// What one pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReleasePass {
    /// Rows that settled.
    pub settled: usize,
    /// Rows of the pool that were there when the pass began.
    pub owed: usize,
    /// Where the next pass starts.
    pub next: usize,
}

/// The passes of one node, each from where the last one ended.
struct ReleaseRounds<'a> {
    releases: &'a KeeperReleases,
    effects: &'a Effects,
    start: usize,
}

impl Job for ReleaseRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let (releases, start) = (self.releases, self.start);
        let pass = async {
            let pass = releases.pass(start).await?;
            releases.release_holds().await?;
            Ok::<_, rtdb_value::error::Anomaly>(pass)
        };
        match pass.await {
            Ok(pass) => {
                self.start = pass.next;
                if let Some(owed) = step::outstanding(pass.owed, pass.settled) {
                    tracing::info!(pool = %releases.pool, owed, passes_to_visit = keeper_release_passes(owed), "Keeper releases remain outstanding");
                }
            }
            Err(error) => tracing::warn!(pool = %releases.pool, code = %error.code, "Could not release dropped segments"),
        }
    }
}

impl KeeperReleases {
    /// `log` is the log of the node's own pool, with its keepers.
    pub fn new(cell: Cell, pool: Pool, log: PoolLog, store: Arc<UnitStore>, records: ControlRecords) -> Self {
        Self { cell, pool, log, store, records }
    }

    /// Waits [`KEEPER_RELEASE_RETRY`] before each pass until `cancellation`.
    pub async fn run(self, effects: Effects, cancellation: CancellationToken) {
        let rounds = ReleaseRounds { releases: &self, effects: &effects, start: 0 };
        run_job(rounds, cancellation.cancelled()).await;
    }

    /// One attempt at up to [`KEEPER_RELEASES_PER_PASS`] rows from position `start` on, round the end. One row's failure
    /// leaves that row to a later pass.
    pub async fn pass(&self, start: usize) -> Result<ReleasePass> {
        let rows = CollectionRecords::new(self.store.as_ref()).keeper_release_keys(self.pool.as_str()).await?;
        let Some((first, taken)) = step::window(start, rows.len(), KEEPER_RELEASES_PER_PASS) else {
            return Ok(ReleasePass::default());
        };
        let selected: Vec<_> = rows.iter().cycle().skip(first).take(taken).cloned().collect();
        let settled = stream::iter(selected)
            .map(|(database, key)| async move {
                match self.settle(database, &key).await {
                    Ok(settled) => step::credit(Some(settled)),
                    Err(error) => {
                        tracing::warn!(%database, code = %error.code, "Could not release a dropped segment");
                        step::credit(None)
                    }
                }
            })
            .buffer_unordered(KEEPER_RELEASES_AT_ONCE)
            .fold(0, |settled, one| async move { step::accumulate(settled, one) }).await;
        // A settled row leaves the list, so the rows after it move down.
        Ok(ReleasePass { settled, owed: rows.len(), next: step::next_start(first, taken, settled) })
    }

    async fn settle(&self, database: Uuid, key: &rtdb_blob::key::ObjectKey) -> Result<bool> {
        let ledger = CollectionRecords::new(self.store.as_ref());
        let Some(row) = ledger.keeper_release(database, key).await? else { return Ok(true) };
        let mut destroyed = Vec::new();
        for member in row.owing() {
            if self.records.keeper_store_destroyed(&self.cell, &member).await? {
                destroyed.push(member);
            }
        }
        ledger.settle_keeper_release(&self.log.database(database), &row, &destroyed).await
    }

    /// Ends the pool's hold on each database that left and has nothing on its keepers any more. A segment with a live key
    /// has no row yet, so its database keeps the hold as well.
    pub async fn release_holds(&self) -> Result<()> {
        // Each hold is read before its pool is judged empty. A database that leaves again after that has written it anew,
        // and the release leaves it.
        for held in self.records.held_pool_segments(&self.pool).await? {
            if let Err(error) = self.release_hold(&held).await {
                tracing::warn!(database = %held.database(), code = %error.code, "Could not release the hold of a database that left the pool");
            }
        }
        Ok(())
    }

    async fn release_hold(&self, held: &HeldPoolSegments) -> Result<()> {
        if self.emptied(held.database()).await? {
            self.records.release_pool_segments(held).await?;
        }
        Ok(())
    }

    async fn emptied(&self, database: Db) -> Result<bool> {
        // The live segments first: a drop writes its row before it destroys the key, so a segment that leaves the first
        // read is in the second.
        let live = match self.log.database(database.0).keeps_segments_in_this_pool().await {
            Ok(live) => Some(live),
            Err(refusal) => {
                tracing::warn!(%database, %refusal, "Could not read whether a moved database left live segments");
                None
            }
        };
        if !step::inspect_ledger(live) { return Ok(false); }
        Ok(!CollectionRecords::new(self.store.as_ref()).pool_owes_keeper_releases(database.0, self.pool.as_str()).await?)
    }
}
