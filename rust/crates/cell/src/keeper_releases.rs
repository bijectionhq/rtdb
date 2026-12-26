//! Frees the disks of the pool's keepers from dropped segments.
//!
//! Every node of a pool runs this. It asks again until each genesis member of a dropped segment settles.
//! A segment's key can be destroyed from any pool of the domain, but only the
//! segment's own pool may tell its keepers to drop it. That holds after the database moved to another pool too, so the
//! pool a database left may retire only once nothing of the database remains on its keepers.

#[path = "keeper_releases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_releases_step;
use keeper_releases_step as step;

use std::sync::Arc;

use futures::{StreamExt, stream};
use rtdb_blob::key::ObjectKey;
use rtdb_cell_records::records::{ControlRecords, HeldPoolSegments};
use rtdb_effects::Effects;
use rtdb_log::PoolLog;
use rtdb_reclaim_ledger::collection::{
    CollectionRecords,
    keeper_release::{KEEPER_RELEASE_RETRY, KEEPER_RELEASES_AT_ONCE, keeper_release_passes},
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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReleasePass {
    /// Rows that settled.
    pub settled: usize,
    /// Valid pending names of the pool seen during the listing.
    pub owed: usize,
    /// The last name attempted in selection order, regardless of settlement or completion order.
    pub after: Option<ObjectKey>,
}

/// The passes of one node, each from where the last one ended.
struct ReleaseRounds<'a> {
    releases: &'a KeeperReleases,
    effects: &'a Effects,
    after: Option<ObjectKey>,
    journal_after: Option<rtdb_blob::ListContinuation>,
}

impl Job for ReleaseRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let releases = self.releases;
        match releases.pass(self.after.as_ref()).await {
            Ok(pass) => {
                self.after = pass.after;
                if let Some(owed) = step::outstanding(pass.owed, pass.settled) {
                    tracing::info!(pool = %releases.pool, owed, passes_to_visit = keeper_release_passes(owed), "Keeper releases remain outstanding");
                }
            }
            Err(error) => tracing::warn!(pool = %releases.pool, code = %error.code, "Could not release dropped segments"),
        }
        // Hold cleanup reads the live segments and outstanding rows for each database independently.
        // Its failure must not discard the cursor of a completed pass.
        if let Err(error) = releases.release_holds().await {
            tracing::warn!(pool = %releases.pool, code = %error.code, "Could not list holds of databases that left the pool");
        }
        let ledger = CollectionRecords::new(releases.store.as_ref());
        match ledger.sweep_late_keeper_journals(self.journal_after.as_ref()).await {
            Ok(next) => self.journal_after = next,
            Err(error) => tracing::warn!(pool = %releases.pool, code = %error.code, "Could not list late keeper journals"),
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
        let rounds = ReleaseRounds { releases: &self, effects: &effects, after: None, journal_after: None };
        run_job(rounds, cancellation.cancelled()).await;
    }

    /// Try one window of names strictly after `after`, wrapping at the end.
    /// A failed attempt leaves its row to a later pass.
    pub async fn pass(&self, after: Option<&ObjectKey>) -> Result<ReleasePass> {
        let ledger = CollectionRecords::new(self.store.as_ref());
        let (owed, selected) = ledger.keeper_release_window(self.pool.as_str(), after).await?;
        let after = step::last_attempted(&selected).cloned();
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
        Ok(ReleasePass { settled, owed, after })
    }

    async fn settle(&self, database: Uuid, key: &ObjectKey) -> Result<bool> {
        let ledger = CollectionRecords::new(self.store.as_ref());
        let Some(row) = ledger.keeper_release(database, key).await? else { return Ok(true) };
        let mut destroyed = Vec::new();
        for member in row.owing() {
            match self.records.keeper_store_destroyed(&self.cell, &member).await {
                Ok(true) => destroyed.push(member),
                Ok(false) => {}
                // Only a positive statement can stand in for an answer. Still ask every owing member.
                Err(error) => tracing::warn!(
                    %database, keeper = ?member.keeper, store = ?member.store, code = %error.code,
                    "Could not read the destruction statement for a keeper store. Requiring its signed release"
                ),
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
        let log = self.log.database(database.0);
        let live = match log.keeps_segments_in_this_pool().await {
            Ok(live) => Some(live),
            Err(refusal) => {
                tracing::warn!(%database, %refusal, "Could not read whether a moved database left live segments");
                None
            }
        };
        if !step::inspect_ledger(live) { return Ok(false); }
        CollectionRecords::new(self.store.as_ref()).pool_releases_complete(&log).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_contract::NoRoots;
    use logkeeper_testkit::{CountingSegmentKeys, MemorySegmentKeys};
    use rtdb_blob::{ReadContext, ReadContextSource, ReadLease};
    use rtdb_log::{CellLimits, memory::KeeperCell};
    use rtdb_reclaim_ledger::collection::{CollectionKey, keeper_release::KEEPER_RELEASES_PER_PASS};
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[tokio::test]
    async fn a_departing_roster_waits_for_both_regions_then_moves_to_pending_work() {
        use logkeeper_contract::SegmentKeyRetirement;

        let keys = Arc::new(MemorySegmentKeys::new());
        let keepers = KeeperCell::new(Duration::from_millis(100), keys.clone()).unwrap();
        let (log, heads) = keepers.scoped_handle(1, Arc::new(NoRoots), |_| Ok(None));
        let pool = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads).with_own_keepers(keepers.own_keepers(1));
        let served = pool.claims().own().unwrap();
        served.open().await.unwrap();
        let database = served.database();
        let segment = served.segment().await.unwrap().unwrap();
        let log = pool.database(database);
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let installed = log.installed_keepers().await.unwrap();
        let entry = installed.iter().find(|entry| entry.segment == segment).unwrap();
        for state in [SegmentKeyRetirement::Present, SegmentKeyRetirement::Absent, SegmentKeyRetirement::Unsettled] {
            keys.set_observe_override(entry.db.db, segment, Some(Ok(state)));
            assert!(!ledger.pool_releases_complete(&log).await.unwrap());
            assert_eq!(log.installed_keepers().await.unwrap(), installed);
            assert!(!ledger.owes_keeper_releases(database).await.unwrap());
        }
        keys.set_observe_override(entry.db.db, segment, Some(Ok(SegmentKeyRetirement::Retired)));
        assert!(!ledger.pool_releases_complete(&log).await.unwrap());
        assert!(log.installed_keepers().await.unwrap().iter().all(|other| other.segment != segment));
        assert!(ledger.pool_owes_keeper_releases(database, entry.db.pool.name.as_str()).await.unwrap());
    }

    #[tokio::test]
    async fn failed_hold_and_statement_reads_still_let_the_next_page_reach_logkeeper() {
        let keys = CountingSegmentKeys::new(Arc::new(MemorySegmentKeys::new()));
        let keepers = KeeperCell::new(Duration::from_millis(100), keys.clone()).unwrap();
        let (log, heads) = keepers.scoped_handle(1, Arc::new(NoRoots), |_| Ok(None));
        let log = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads).with_own_keepers(keepers.own_keepers(1));
        let served = log.claims().own().unwrap();
        served.open().await.unwrap();
        let database = served.database();
        let segment = served.segment().await.unwrap().unwrap();
        let pool = Pool::new(log.scope.pool.name.as_str());
        let store = Arc::new(rtdb_unit_store::memory::units());
        let ledger = CollectionRecords::new(&store);
        ledger.owe_listed(&log.database(database), segment).await.unwrap();
        assert!(ledger.owes_keeper_releases(database).await.unwrap());
        let pool_name = pool.as_str().to_owned();
        let missing = |id: usize| CollectionKey::KeeperRelease {
            database: Uuid::nil(), segment: Uuid::from_u128(id as u128), pool: pool_name.clone(),
        }.encode().unwrap();
        let capacity = KEEPER_RELEASES_PER_PASS;
        for id in capacity..2 * capacity {
            store.create(&missing(id), Bytes::new()).await.unwrap();
        }

        let expired = Arc::new(ReadLease::new(0, Arc::new(|| 0)));
        let context = ReadContextSource::fixed(ReadContext::background().with_lease(Some(expired)));
        let records = ControlRecords::on(RegisterStore::in_memory().with_read_context(context));
        let cell = Cell::new(log.scope.cell.as_str());
        let kept = log.database(database).installed_keepers().await.unwrap();
        let member = kept.iter().find(|entry| entry.segment == segment).unwrap().members.first().unwrap();
        assert!(records.keeper_store_destroyed(&cell, member).await.is_err());
        let releases = KeeperReleases::new(cell, pool, log, store.clone(), records);
        assert!(releases.release_holds().await.is_err());
        let effects = rtdb_effects::system::effects();
        let mut rounds = ReleaseRounds { releases: &releases, effects: &effects, after: None, journal_after: None };
        let _ = keys.counts.take();
        rounds.pass().await;
        assert_eq!(rounds.after, Some(missing(2 * capacity - 1)));
        assert_eq!(keys.counts.get("observe_retirement"), 0);
        for id in 0..capacity {
            store.create(&missing(id), Bytes::new()).await.unwrap();
        }
        rounds.pass().await;
        assert_eq!(keys.counts.get("observe_retirement"), 1);
        assert!(ledger.owes_keeper_releases(database).await.unwrap());
    }
}
