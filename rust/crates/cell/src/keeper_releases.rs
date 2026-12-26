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
use rtdb_blob::{ListContinuation, ListingWalk, key::ObjectKey};
use rtdb_cell_records::records::{ControlRecords, HeldPoolSegments};
use rtdb_effects::Effects;
use rtdb_log::PoolLog;
use rtdb_reclaim_ledger::collection::{
    CollectionRecords,
    keeper_release::{
        DEPARTURE_BATCH, DepartureProgress, KEEPER_RELEASE_RETRY, KEEPER_RELEASES_AT_ONCE, KEEPER_RELEASES_PER_PASS,
        KeeperIndex, PoolDeparture, keeper_release_passes,
    },
};
use rtdb_store::register::{Cell, Pool};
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
    /// Valid names attempted on this page, including stale index entries.
    pub visited: usize,
    /// Next page of this pool, or None to start a new traversal.
    pub after: Option<ListContinuation>,
}

#[derive(Clone, Copy, Debug)]
enum Task { Release, Journals, Index(KeeperIndex) }

/// A provider can reject an expired token with the same error as a transient outage.
/// Allow two retries at the same place before starting the directory over.
const CONTINUATION_FAILURE_LIMIT: u8 = 3;

/// One traversal spans many passes. Retain every token until the provider
/// finishes, so an alternating sequence cannot keep the worker on two pages.
struct Traversal {
    walk: ListingWalk,
    failures: u8,
}

impl Traversal {
    fn begin() -> Self { Self { walk: ListingWalk::begin(), failures: 0 } }

    fn after(&self) -> Option<&ListContinuation> { self.walk.asks().flatten() }

    /// False on an invalid traversal. A clean end and a refusal both start
    /// the next pass at the first page, but only a clean end completes a count.
    fn advance(&mut self, next: Option<ListContinuation>) -> bool {
        self.failures = 0;
        let accepted = self.walk.take(next).is_ok();
        if !accepted || self.walk.asks().is_none() {
            self.walk = ListingWalk::begin();
        }
        accepted
    }

    /// Whether a failed resume abandoned its cursor. There is no cursor
    /// to recover from when the very first page is unavailable.
    fn failed(&mut self) -> bool {
        if self.after().is_none() { return false; }
        self.failures = self.failures.saturating_add(1);
        if self.failures < CONTINUATION_FAILURE_LIMIT { return false; }
        *self = Self::begin();
        true
    }
}

/// Each job sleeps and advances independently. In particular a slow hold census
/// cannot delay release retries, or strand an index after the old pool retires.
struct ReleaseRounds<'a> {
    releases: &'a KeeperReleases,
    effects: &'a Effects,
    task: Task,
    traversal: Traversal,
    unsettled: usize,
}

impl Job for ReleaseRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let releases = self.releases;
        let ledger = CollectionRecords::new(releases.store.as_ref());
        let after = self.traversal.after();
        let result = match self.task {
            Task::Release => releases.pass(after).await.map(|page| {
                let left = step::outstanding(page.visited, page.settled).unwrap_or(0);
                self.unsettled = step::cycle_total(self.unsettled, left);
                if page.after.is_none() {
                    let unsettled = std::mem::take(&mut self.unsettled);
                    if unsettled > 0 {
                        tracing::info!(pool = %releases.pool, unsettled, full_pages = keeper_release_passes(unsettled),
                            "Keeper releases left unsettled during this traversal");
                    }
                }
                page.after
            }),
            Task::Journals => ledger.sweep_late_keeper_journals(after).await,
            Task::Index(index) => ledger.sweep_keeper_indexes(index, after).await,
        };
        match result {
            Ok(next) => {
                if !self.traversal.advance(next) {
                    self.unsettled = 0;
                    tracing::error!(target: "rtdb::incident", pool = %releases.pool, task = ?self.task,
                        "Keeper listing repeated a continuation. Restarting the traversal");
                }
            }
            Err(error) if self.traversal.failed() => {
                self.unsettled = 0;
                tracing::error!(target: "rtdb::incident", pool = %releases.pool, task = ?self.task, code = %error.code,
                    "Keeper listing repeatedly failed to resume. Restarting the traversal");
            }
            Err(error) => tracing::warn!(pool = %releases.pool, task = ?self.task, code = %error.code, "Keeper maintenance pass failed"),
        }
    }
}

/// Carry the observed tags and the progress of at most one page of holds.
/// A failed database waits for the next traversal without blocking its neighbours.
pub struct HoldSweep<'a> {
    releases: &'a KeeperReleases,
    traversal: Traversal,
    page: Vec<(HeldPoolSegments, PoolDeparture)>,
}

struct HoldRounds<'a> {
    sweep: HoldSweep<'a>,
    effects: &'a Effects,
}

impl Job for HoldRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        if let Err(error) = self.sweep.pass().await {
            tracing::warn!(pool = %self.sweep.releases.pool, code = %error.code, "Could not read departing pool holds");
        }
    }
}

impl HoldSweep<'_> {
    /// Each held database gets one bounded step. The final conditional delete
    /// uses the tag observed before any work, even over multiple rounds.
    pub async fn pass(&mut self) -> Result<()> {
        let releases = self.releases;
        let pool = &releases.pool;
        if self.page.is_empty() {
            let limit = KEEPER_RELEASES_PER_PASS / DEPARTURE_BATCH;
            let (held, next) = match releases.records.held_pool_segments(pool, self.traversal.after(), limit).await {
                Ok(page) => page,
                Err(error) => {
                    if self.traversal.failed() {
                        tracing::error!(target: "rtdb::incident", %pool, "Restarting the failed pool hold listing");
                    }
                    return Err(error);
                }
            };
            if !self.traversal.advance(next) {
                tracing::error!(target: "rtdb::incident", %pool, "Restarting a cyclic pool hold listing");
            }
            self.page = held.into_iter().map(|hold| {
                let departure = PoolDeparture::new(releases.log.database(hold.database().0));
                (hold, departure)
            }).collect();
        }
        let ledger = CollectionRecords::new(releases.store.as_ref());
        for (held, mut departure) in std::mem::take(&mut self.page) {
            let database = held.database();
            let live = match releases.log.database(database.0).keeps_segments_in_this_pool().await {
                Ok(live) => Some(live),
                Err(refusal) => {
                    tracing::warn!(%database, %refusal, "Could not read the public chain of a departing database");
                    None
                }
            };
            if !step::inspect_ledger(live) { continue; }
            match departure.advance(&ledger).await {
                Ok(DepartureProgress::More) => self.page.push((held, departure)),
                Ok(DepartureProgress::Waiting) => {}
                Ok(DepartureProgress::Complete) => {
                    if let Err(error) = releases.records.release_pool_segments(&held).await {
                        tracing::warn!(%database, code = %error.code, "Could not release a departing database hold");
                    }
                }
                Err(error) => tracing::error!(target: "rtdb::incident", %database, code = %error.code,
                    "Restarting a failed departure scan on the next pool traversal"),
            }
        }
        Ok(())
    }
}

impl KeeperReleases {
    /// `log` is the log of the node's own pool, with its keepers.
    pub fn new(cell: Cell, pool: Pool, log: PoolLog, store: Arc<UnitStore>, records: ControlRecords) -> Self {
        Self { cell, pool, log, store, records }
    }

    /// Waits [`KEEPER_RELEASE_RETRY`] before each pass until `cancellation`.
    pub async fn run(self, effects: Effects, cancellation: CancellationToken) {
        let rounds = |task| ReleaseRounds { releases: &self, effects: &effects, task, traversal: Traversal::begin(), unsettled: 0 };
        futures::join!(
            run_job(rounds(Task::Release), cancellation.cancelled()),
            run_job(HoldRounds { sweep: self.holds(), effects: &effects }, cancellation.cancelled()),
            run_job(rounds(Task::Journals), cancellation.cancelled()),
            run_job(rounds(Task::Index(KeeperIndex::Database)), cancellation.cancelled()),
            run_job(rounds(Task::Index(KeeperIndex::Pool)), cancellation.cancelled()),
        );
    }

    /// Try one pool page. A failed attempt leaves its row to a later traversal.
    pub async fn pass(&self, after: Option<&ListContinuation>) -> Result<ReleasePass> {
        let ledger = CollectionRecords::new(self.store.as_ref());
        let (after, selected) = ledger.keeper_release_window(self.pool.as_str(), after).await?;
        let visited = selected.len();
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
        Ok(ReleasePass { settled, visited, after })
    }

    async fn settle(&self, database: Uuid, key: &ObjectKey) -> Result<bool> {
        let ledger = CollectionRecords::new(self.store.as_ref());
        let Some(row) = ledger.keeper_release(database, key).await? else { return Ok(true) };
        let mut destroyed = Vec::new();
        for member in row.owing() {
            match self.records.destroyed_keeper_store(&self.cell, &member).await {
                Ok(Some(record)) => destroyed.push(record),
                Ok(None) => {}
                // Only a positive statement can stand in for an answer. Still ask every owing member.
                Err(error) => tracing::warn!(
                    %database, keeper = ?member.keeper, store = ?member.store, code = %error.code,
                    "Could not read the destruction statement for a keeper store. Requiring its signed release"
                ),
            }
        }
        ledger.settle_keeper_release(&self.log.database(database), &row, &destroyed).await
    }

    pub fn holds(&self) -> HoldSweep<'_> {
        HoldSweep { releases: self, traversal: Traversal::begin(), page: Vec::new() }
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
    use rtdb_unit_store::collection_kind::KeeperWork;
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_full_page_of_refusals_still_resumes_at_the_next_installation() {
        let keys = Arc::new(MemorySegmentKeys::new());
        let keepers = KeeperCell::new(Duration::from_millis(100), keys).unwrap();
        let (log, heads) = keepers.scoped_handle(1, Arc::new(NoRoots), |_| Ok(None));
        let pool = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads).with_own_keepers(keepers.own_keepers(1));
        let log = pool.database(Uuid::from_u128(594));
        let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
        let logkeeper_contract::Sealed::Hot { mut writer, .. } = log.seal_hot_decided(&cold).await.unwrap()
            else { panic!("a hot writer") };
        for _ in 0..DEPARTURE_BATCH {
            writer = writer.reseal(None).await.unwrap_or_else(|failure| panic!("{:?}", failure.error));
        }
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let name = log.db.pool.name.as_str();
        let mut departure = PoolDeparture::new(log.clone());
        // Exercise the refusal path directly. All keys still belong to the live chain.
        assert_eq!(departure.advance(&ledger).await.unwrap(), DepartureProgress::More);
        assert_eq!(ledger.keeper_release_window(name, None).await.unwrap().1.len(), DEPARTURE_BATCH);
        assert_eq!(departure.advance(&ledger).await.unwrap(), DepartureProgress::Waiting);
        assert_eq!(ledger.keeper_release_window(name, None).await.unwrap().1.len(), DEPARTURE_BATCH + 1);
        assert_eq!(log.installed_keepers().await.unwrap().len(), DEPARTURE_BATCH + 1);
    }

    #[tokio::test]
    async fn a_departing_roster_is_journaled_first_and_forgotten_only_after_both_regions() {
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
            assert_eq!(PoolDeparture::new(log.clone()).advance(&ledger).await.unwrap(), DepartureProgress::Waiting);
            assert_eq!(log.installed_keepers().await.unwrap(), installed);
            assert!(ledger.owes_keeper_releases(database).await.unwrap());
        }
        keys.set_observe_override(entry.db.db, segment, Some(Ok(SegmentKeyRetirement::Retired)));
        assert_eq!(PoolDeparture::new(log.clone()).advance(&ledger).await.unwrap(), DepartureProgress::Waiting);
        assert!(log.installed_keepers().await.unwrap().iter().all(|other| other.segment != segment));
        assert!(ledger.owes_keeper_releases(database).await.unwrap());
    }

    #[test]
    fn a_cycle_across_passes_restarts_only_the_listing_that_repeated_a_token() {
        let mut pool = Traversal::begin();
        let mut journals = Traversal::begin();
        let first = ListContinuation::new("one");
        assert!(pool.advance(Some(first.clone())));
        assert!(journals.advance(Some(first.clone())));
        assert!(pool.advance(Some(ListContinuation::new("two"))));
        assert!(!pool.advance(Some(first.clone())));
        assert_eq!(pool.after(), None);
        assert_eq!(journals.after(), Some(&first));
        assert!(pool.advance(Some(first.clone())));
        assert!(pool.advance(None));
        assert_eq!(pool.after(), None);
        assert!(pool.advance(Some(first)));
    }

    #[test]
    fn a_transient_failure_preserves_the_cursor_and_repeated_rejection_discards_it() {
        let mut traversal = Traversal::begin();
        let first = ListContinuation::new("one");
        assert!(!traversal.failed());
        assert!(traversal.advance(Some(first.clone())));
        assert!(!traversal.failed());
        assert!(!traversal.failed());
        assert_eq!(traversal.after(), Some(&first));
        assert!(traversal.advance(Some(ListContinuation::new("two"))));
        assert!(!traversal.failed());
        assert!(!traversal.failed());
        assert!(traversal.failed());
        assert_eq!(traversal.after(), None);
        assert!(traversal.advance(Some(first)));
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
        let missing = |id: usize| KeeperWork::key(&pool_name, Uuid::nil(), Uuid::from_u128(id as u128)).unwrap();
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
        assert!(records.destroyed_keeper_store(&cell, member).await.is_err());
        let releases = KeeperReleases::new(cell, pool, log, store.clone(), records);
        assert!(releases.holds().pass().await.is_err());
        let effects = rtdb_effects::system::effects();
        let mut rounds = ReleaseRounds {
            releases: &releases, effects: &effects, task: Task::Release, traversal: Traversal::begin(), unsettled: 0,
        };
        let _ = keys.counts.take();
        rounds.pass().await;
        assert!(rounds.traversal.after().is_some());
        assert_eq!(rounds.unsettled, capacity);
        assert_eq!(keys.counts.get("observe_retirement"), 0);
        for id in 0..capacity {
            store.create(&missing(id), Bytes::new()).await.unwrap();
        }
        rounds.pass().await;
        assert_eq!(keys.counts.get("observe_retirement"), 1);
        assert!(ledger.owes_keeper_releases(database).await.unwrap());
    }
}
