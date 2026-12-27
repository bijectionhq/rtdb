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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_releases_w32_step;
use keeper_releases_w32_step as bounds;

use std::sync::Arc;

use futures::{StreamExt, stream};
use rtdb_blob::{ListContinuation, ListingWalk, key::ObjectKey};
use rtdb_cell_registers::records::{ControlRecords, HeldPoolSegments};
use rtdb_effects::Effects;
use rtdb_log::PoolLog;
use rtdb_reclaim_ledger::collection::{
    CollectionRecords,
    keeper_release::{
        DEPARTURE_BATCH, DepartureProgress, KEEPER_RELEASE_RETRY, KEEPER_RELEASES_AT_ONCE, KEEPER_RELEASES_PER_PASS,
        KeeperIndex, LocalReconciliation, PoolDeparture, keeper_release_passes,
    },
};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_cell_registers::passes::{Due, Job, run_job};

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
        if bounds::starts_over(accepted, self.walk.asks().is_none()) {
            self.walk = ListingWalk::begin();
        }
        accepted
    }

    /// Whether a failed resume abandoned its cursor. There is no cursor
    /// to recover from when the very first page is unavailable.
    fn failed(&mut self) -> bool {
        if self.after().is_none() { return false; }
        self.failures = bounds::counted(self.failures);
        if !bounds::is_abandoned(self.failures, CONTINUATION_FAILURE_LIMIT) { return false; }
        *self = Self::begin();
        true
    }
}

fn issued_through(effects: &Effects) -> u64 {
    let now = rtdb_cell_registers::timing::wall_millis(effects.wall().as_ref());
    bounds::issued_cutoff(now, KEEPER_RELEASE_RETRY.as_millis() as u64)
}

/// Served and probe logs have neither routes nor pool holds. Give each of this
/// node's two logs its own cursor. Only the ended-node worker can end a log.
struct NodeLogRounds<'a> {
    releases: &'a KeeperReleases,
    effects: &'a Effects,
    database: Uuid,
    progress: LocalReconciliation,
}

impl Job for NodeLogRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let ledger = CollectionRecords::new(self.releases.store.as_ref());
        match self.progress.advance(&ledger, issued_through(self.effects)).await {
            Ok(true) => return,
            Ok(false) => {}
            Err(error) => tracing::warn!(database = %self.database, pool = %self.releases.pool, code = %error.code,
                "Retrying node log installation cleanup from the beginning"),
        }
        self.progress = LocalReconciliation::new(self.releases.log.database(self.database));
    }
}

/// A parked database can stay in its original pool forever. Route discovery
/// runs independently of pool holds and keeps only one bounded set of cursors.
struct CancellationRounds<'a> {
    releases: &'a KeeperReleases,
    effects: &'a Effects,
    routes: Traversal,
    active: Vec<(Uuid, LocalReconciliation)>,
}

impl Job for CancellationRounds<'_> {
    async fn due(&mut self) -> Due {
        self.effects.monotonic().sleep(KEEPER_RELEASE_RETRY).await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let free = bounds::free_slots(KEEPER_RELEASES_PER_PASS / DEPARTURE_BATCH, self.active.len());
        if free > 0 { self.list_parked(free).await; }
        let releases = self.releases;
        let pool = &releases.pool;
        let ledger = CollectionRecords::new(releases.store.as_ref());
        let cutoff = issued_through(self.effects);
        for (database, mut progress) in std::mem::take(&mut self.active) {
            match progress.advance(&ledger, cutoff).await {
                Ok(true) => self.active.push((database, progress)),
                Ok(false) => {}
                Err(error) => tracing::warn!(%database, %pool, code = %error.code,
                    "Retrying installation cleanup on the next route traversal"),
            }
        }
    }
}

impl CancellationRounds<'_> {
    /// Takes at most `free` databases of the next page of routes that are not under way.
    async fn list_parked(&mut self, free: usize) {
        let releases = self.releases;
        let pool = &releases.pool;
        match releases.records.pool_reference_page(&releases.cell, pool, self.routes.after(), free).await {
            Ok((databases, next)) => {
                if !self.routes.advance(next) {
                    tracing::error!(target: "rtdb::incident", %pool, "Restarting a cyclic parked database listing");
                }
                for db in databases {
                    if !self.active.iter().any(|(id, _)| *id == db.0) {
                        self.active.push((db.0, LocalReconciliation::new(releases.log.database(db.0))));
                    }
                }
            }
            Err(error) => {
                let restarted = self.routes.failed();
                tracing::warn!(%pool, restarted, code = %error.code, "Could not list database cleanup candidates");
            }
        }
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
        let result = self.visit().await;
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

impl ReleaseRounds<'_> {
    /// One page of the task, and where its listing goes on.
    async fn visit(&mut self) -> Result<Option<ListContinuation>> {
        let releases = self.releases;
        let ledger = CollectionRecords::new(releases.store.as_ref());
        let after = self.traversal.after();
        match self.task {
            Task::Release => {
                let page = releases.pass(after).await?;
                Ok(self.count_page(page))
            }
            Task::Journals => ledger.sweep_late_keeper_journals(after).await,
            Task::Index(index) => ledger.sweep_keeper_indexes(index, after).await,
        }
    }

    /// Adds what a page left unsettled to its traversal, and tells the total behind the last page.
    fn count_page(&mut self, page: ReleasePass) -> Option<ListContinuation> {
        let left = step::outstanding(page.visited, page.settled).unwrap_or(0);
        let unsettled = step::cycle_total(self.unsettled, left);
        let last = page.after.is_none();
        self.unsettled = bounds::carried_total(last, unsettled);
        if bounds::is_reported(last, unsettled) {
            tracing::info!(pool = %self.releases.pool, unsettled, full_pages = keeper_release_passes(unsettled),
                "Keeper releases left unsettled during this traversal");
        }
        page.after
    }
}

/// Seven scans keep their place through completion. The eighth step lets
/// later departures progress while all seven are busy.
const RETAINED_HOLDS: usize = KEEPER_RELEASES_PER_PASS / DEPARTURE_BATCH - 1;

/// Each name gets the same number of passes in a traversal. Increase it
/// only if a scan actually ran out, so repeatedly seeing just the retained
/// holds never builds up a long delay for new arrivals.
struct HoldLookahead {
    traversal: Traversal,
    allowance: usize,
    remaining: usize,
    exhausted: bool,
}

impl HoldLookahead {
    fn after(cursor: Option<ListContinuation>) -> Self {
        let mut traversal = Traversal::begin();
        traversal.advance(cursor);
        Self { traversal, allowance: 2, remaining: 0, exhausted: false }
    }

    fn advance(&mut self, next: Option<ListContinuation>) -> bool {
        if self.traversal.after().is_none() {
            self.allowance = if self.exhausted { self.allowance.saturating_mul(2) } else { 2 };
            self.exhausted = false;
        }
        self.remaining = self.allowance;
        self.traversal.advance(next)
    }

    /// The caller has just spent one step on this name and needs another.
    fn resume(&mut self) -> bool {
        self.remaining -= 1;
        if self.remaining == 0 { self.exhausted = true; }
        self.remaining > 0
    }
}

/// Admission advances only past holds that have room to keep their progress.
/// A temporary eighth scan always follows the guaranteed slots in `active`.
pub struct HoldSweep<'a> {
    releases: &'a KeeperReleases,
    admission: Traversal,
    overflow: HoldLookahead,
    active: Vec<(HeldPoolSegments, PoolDeparture)>,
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
    /// Fill free slots in listing order. A saturated pass looks ahead by one
    /// hold without advancing admission past work that needs multiple steps.
    async fn discover(&mut self) -> Result<()> {
        let releases = self.releases;
        let pool = &releases.pool;
        if self.active.len() > RETAINED_HOLDS { return Ok(()); }
        let free = RETAINED_HOLDS - self.active.len();
        let traversal = if free == 0 { &mut self.overflow.traversal } else { &mut self.admission };
        let (held, next) = match releases.records.held_pool_segments(pool, traversal.after(), free.max(1)).await {
            Ok(page) => page,
            Err(error) => {
                if traversal.failed() {
                    tracing::error!(target: "rtdb::incident", %pool, "Restarting the failed pool hold listing");
                }
                return Err(error);
            }
        };
        let accepted = if free == 0 {
            self.overflow.advance(next)
        } else {
            // If this page fills all slots, look ahead from its successor.
            let accepted = self.admission.advance(next);
            self.overflow = HoldLookahead::after(self.admission.after().cloned());
            accepted
        };
        if !accepted {
            tracing::error!(target: "rtdb::incident", %pool, "Restarting a cyclic pool hold listing");
        }
        self.admit(held);
        Ok(())
    }

    /// Begins a departure for each hold that has none under way.
    fn admit(&mut self, held: Vec<HeldPoolSegments>) {
        for hold in held {
            if self.active.iter().any(|(active, _)| active.database() == hold.database()) { continue; }
            let departure = PoolDeparture::new(self.releases.log.database(hold.database().0));
            self.active.push((hold, departure));
        }
    }

    /// One pass over the holds of this pool. A failed listing is the answer only after every departure had its turn.
    pub async fn pass(&mut self) -> Result<()> { self.advance_departures().await }

    /// Advance each retained database even on a failed listing. Only a
    /// complete traversal may delete against the originally observed tag.
    async fn advance_departures(&mut self) -> Result<()> {
        let discovered = self.discover().await;
        let releases = self.releases;
        let ledger = CollectionRecords::new(releases.store.as_ref());
        for (held, mut departure) in std::mem::take(&mut self.active) {
            let database = held.database();
            let live = releases.keeps_segments(database).await;
            if !step::inspect_ledger(live) { continue; }
            match departure.advance(&ledger).await {
                Ok(DepartureProgress::More) => {
                    self.keep_departure(held, departure);
                }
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
        discovered
    }

    /// A vacancy promotes the last scan with its original tag and cursor without spending a lookahead turn.
    fn keep_departure(&mut self, held: HeldPoolSegments, departure: PoolDeparture) {
        if bounds::free_slots(RETAINED_HOLDS, self.active.len()) > 0 || self.overflow.resume() {
            self.active.push((held, departure));
        }
    }
}

impl KeeperReleases {
    /// `log` is the log of the node's own pool, with its keepers.
    pub fn new(cell: Cell, pool: Pool, log: PoolLog, store: Arc<UnitStore>, records: ControlRecords) -> Self {
        Self { cell, pool, log, store, records }
    }

    fn node_log_rounds<'a>(&'a self, effects: &'a Effects) -> Option<[NodeLogRounds<'a>; 2]> {
        Some(self.log.node_log_databases()?.map(|database| NodeLogRounds {
            releases: self, effects, database, progress: LocalReconciliation::new(self.log.database(database)),
        }))
    }

    /// Waits [`KEEPER_RELEASE_RETRY`] before each pass until `cancellation`.
    pub async fn run(self, effects: Effects, cancellation: CancellationToken) {
        let rounds = |task| ReleaseRounds { releases: &self, effects: &effects, task, traversal: Traversal::begin(), unsettled: 0 };
        futures::join!(
            run_job(rounds(Task::Release), cancellation.cancelled()),
            async {
                if let Some([served, probe]) = self.node_log_rounds(&effects) {
                    futures::join!(
                        run_job(served, cancellation.cancelled()),
                        run_job(probe, cancellation.cancelled()),
                    );
                }
            },
            run_job(CancellationRounds {
                releases: &self, effects: &effects, routes: Traversal::begin(), active: Vec::new(),
            }, cancellation.cancelled()),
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

    /// Whether the public chain of a departing database still needs this pool. `None` where nobody could read it.
    async fn keeps_segments(&self, database: Db) -> Option<bool> {
        match self.log.database(database.0).keeps_segments_in_this_pool().await {
            Ok(live) => Some(live),
            Err(refusal) => {
                tracing::warn!(%database, %refusal, "Could not read the public chain of a departing database");
                None
            }
        }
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
        HoldSweep { releases: self, admission: Traversal::begin(), overflow: HoldLookahead::after(None), active: Vec::new() }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_testkit::{CountingSegmentKeys, MemorySegmentKeys};
    use rtdb_blob::{ReadContext, ReadContextSource, ReadLease};
    use rtdb_log::{CellLimits, memory::KeeperCell, terminal::LogEnding};
    use rtdb_unit_store::collection_kind::KeeperWork;
    use rtdb_store::register::RegisterStore;

    use super::*;

    #[test]
    fn lookahead_yields_to_the_next_hold_before_increasing_every_turn() {
        let mut lookahead = HoldLookahead::after(None);
        assert!(lookahead.advance(Some(ListContinuation::new("next"))));
        assert!(lookahead.resume());
        assert!(!lookahead.resume());
        assert!(lookahead.advance(None));
        assert!(lookahead.resume());
        assert!(!lookahead.resume());
        assert!(lookahead.advance(None));
        for _ in 0..3 { assert!(lookahead.resume()); }
        assert!(!lookahead.resume());
    }

    #[tokio::test(start_paused = true)]
    async fn a_two_page_departure_finishes_before_seven_busy_scans_and_a_longer_one_inherits_a_slot() {
        use rtdb_reclaim_ledger::collection::CollectionKey;
        use rtdb_store::register::Db;

        let keys = Arc::new(MemorySegmentKeys::new());
        let keepers = KeeperCell::new(Duration::from_millis(100), keys).unwrap();
        let (log, heads) = keepers.scoped_handle(1);
        let log = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads).with_own_keepers(keepers.own_keepers(1));
        let cell = Cell::new(log.scope.cell.as_str());
        let pool = Pool::new(log.scope.pool.name.as_str());
        let store = Arc::new(rtdb_unit_store::memory::units());
        let context = rtdb_blob::ReadContextSlot::new(ReadContext::background());
        let records = ControlRecords::on(RegisterStore::in_memory().with_read_context(ReadContextSource::dynamic(context.clone())));
        let first = Db(Uuid::from_u128(1));
        let short = Db(Uuid::from_u128(RETAINED_HOLDS as u128 + 1));
        let last = Db(Uuid::from_u128(short.0.as_u128() + 1));
        for id in 1..=last.0.as_u128() {
            let database = Uuid::from_u128(id);
            let db = log.database(database);
            let cold = db.create(Bytes::from_static(b"root")).await.unwrap();
            let evidence = Bytes::from(serde_json::json!({"predecessor": cold.version.0}).to_string());
            let origin = logkeeper_contract::Lsn(0);
            db.seal_terminal_at(cold.version, LogEnding::Drop { through: origin }, origin, evidence).await.unwrap();
            records.hold_pool_segments(&pool, Db(database)).await.unwrap();
            let pages = if Db(database) == short { 2 } else if Db(database) == last { 3 } else { 4 };
            for index in 0..=(pages - 1) * KEEPER_RELEASES_PER_PASS {
                let key = CollectionKey::KeeperRelease {
                    database, segment: Uuid::from_u128(index as u128), pool: "other".to_owned(),
                }.encode().unwrap();
                store.create(&key, Bytes::new()).await.unwrap();
            }
        }

        let releases = KeeperReleases::new(cell, pool.clone(), log, store, records.clone());
        let mut sweep = releases.holds();
        sweep.pass().await.unwrap();
        assert_eq!(sweep.active.len(), RETAINED_HOLDS);
        records.hold_pool_segments(&pool, first).await.unwrap();
        sweep.pass().await.unwrap();
        assert_eq!(sweep.active.len(), RETAINED_HOLDS + 1);
        sweep.pass().await.unwrap();
        let (held, _) = records.held_pool_segments(&pool, None, RETAINED_HOLDS + 2).await.unwrap();
        assert_eq!(held.len(), RETAINED_HOLDS + 1);
        assert!(!held.iter().any(|entry| entry.database() == short));
        assert_eq!(sweep.active.len(), RETAINED_HOLDS);

        sweep.pass().await.unwrap();
        let (held, _) = records.held_pool_segments(&pool, None, RETAINED_HOLDS + 2).await.unwrap();
        assert_eq!(held.iter().map(HeldPoolSegments::database).collect::<Vec<_>>(), vec![first, last]);
        assert_eq!(sweep.active.len(), 1);
        {
            let expired = Arc::new(ReadLease::new(0, Arc::new(|| 0)));
            let _guard = context.enter(ReadContext::background().with_lease(Some(expired)));
            assert!(sweep.pass().await.is_err());
        }
        sweep.pass().await.unwrap();
        let (held, _) = records.held_pool_segments(&pool, None, RETAINED_HOLDS + 2).await.unwrap();
        assert_eq!(held.iter().map(HeldPoolSegments::database).collect::<Vec<_>>(), vec![first]);
        for _ in 0..4 { sweep.pass().await.unwrap(); }
        assert!(!records.pool_holds_segments(&pool).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_page_of_refusals_still_resumes_at_the_next_installation() {
        let keys = Arc::new(MemorySegmentKeys::new());
        let keepers = KeeperCell::new(Duration::from_millis(100), keys).unwrap();
        let (log, heads) = keepers.scoped_handle(1);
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

    #[tokio::test(start_paused = true)]
    async fn parked_cancellations_are_recovered_from_the_route_without_a_move_or_hold() {
        use logkeeper_contract::{Next, Sealed};
        use rtdb_store::register::Db;

        let keys = Arc::new(MemorySegmentKeys::new());
        let quiet = Duration::from_millis(100);
        let keepers = KeeperCell::new(quiet, keys.clone()).unwrap();
        let (log, heads) = keepers.scoped_handle(1);
        let source = PoolLog::new(log, keepers.verifier(), CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads.clone()).with_own_keepers(keepers.own_keepers(1));
        let cell = Cell::new(source.scope.cell.as_str());
        let pool = Pool::new(source.scope.pool.name.as_str());
        let records = ControlRecords::on(RegisterStore::in_memory());
        let database = Uuid::from_u128(519);
        records.publish_unnamed_route(&cell, &pool, Db(database)).await.unwrap();
        let log = source.database(database);
        let cold = log.create(Bytes::from_static(b"root")).await.unwrap();
        let epoch = log.observe_head().await.unwrap().writer_epoch.0;
        let store = Arc::new(rtdb_unit_store::memory::units());
        let ledger = CollectionRecords::new(&store);
        let releases = KeeperReleases::new(cell, pool.clone(), source, store.clone(), records.clone());
        let effects = rtdb_effects::system::effects();
        let worker = || CancellationRounds {
            releases: &releases, effects: &effects, routes: Traversal::begin(), active: Vec::new(),
        };
        let mut ids = Vec::new();
        for rolls in [DEPARTURE_BATCH, 0] {
            let (_, _, claim) = heads.begin_restore(&log.db, cold.version, [7; 32], epoch).await.unwrap();
            let private = log.for_restore(&claim).unwrap();
            let wake = Next::Open { checkpoint: None, last_allowed: None };
            let Sealed::Hot { mut writer, .. } = private.seal(cold.version, wake).await.unwrap()
                else { panic!("private writer") };
            ids.push(writer.segment().id);
            for _ in 0..rolls {
                writer = writer.reseal(None).await.unwrap_or_else(|failure| panic!("{:?}", failure.error));
                ids.push(writer.segment().id);
            }
            let last = writer.segment().clone();
            drop(writer);
            worker().pass().await;
            assert!(!ledger.owes_keeper_releases(database).await.unwrap());
            assert!(ids.iter().all(|id| keys.has_live(*id)));
            tokio::time::sleep(2 * quiet).await;
            private.fence_restore(&last).await.unwrap().cancel_empty().await.unwrap();
        }
        // The later annex has passed both first comparisons. Only exact
        // exclusion can distinguish the cancelled rows from an exposed turn.
        let standing = rtdb_cell_registers::standing::Standing::at_birth().encode().unwrap();
        let cold = log.compare_control_annex(cold, standing).await.unwrap();
        assert!(!records.pool_holds_segments(&pool).await.unwrap());
        let mut first = worker();
        first.pass().await;
        assert_eq!(first.active.len(), 1);
        assert_eq!(log.installed_keepers().await.unwrap().len(), 2);
        drop(first);
        worker().pass().await;
        assert!(log.installed_keepers().await.unwrap().is_empty());
        assert!(ids.iter().all(|id| keys.is_deleted(*id)));
        assert_eq!(ledger.keeper_release_window(pool.as_str(), None).await.unwrap().1.len(), ids.len());
        assert_eq!(log.head().await.unwrap(), cold);
        assert!(!records.pool_holds_segments(&pool).await.unwrap());

        let epoch = log.observe_head().await.unwrap().writer_epoch.0;
        let (_, _, claim) = heads.begin_restore(&log.db, cold.version, [8; 32], epoch).await.unwrap();
        let private = log.for_restore(&claim).unwrap();
        let wake = Next::Open { checkpoint: None, last_allowed: None };
        let Sealed::Hot { writer, .. } = private.seal(cold.version, wake.clone()).await.unwrap() else { panic!("private") };
        let first = writer.segment().id;
        let writer = writer.reseal(None).await.unwrap_or_else(|failure| panic!("{:?}", failure.error));
        let last = writer.segment().clone();
        drop(writer);
        tokio::time::sleep(2 * quiet).await;
        private.fence_restore(&last).await.unwrap().cancel_empty().await.unwrap();
        let Sealed::Hot { head, writer } = log.seal(cold.version, wake).await.unwrap() else { panic!("public") };
        worker().pass().await;
        assert!(keys.is_deleted(first) && keys.is_deleted(last.id));
        assert!(keys.has_live(writer.segment().id));
        assert_eq!(log.head().await.unwrap(), head);
        assert_eq!(log.installed_keepers().await.unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn live_node_logs_reconcile_failed_swaps_without_a_route_or_a_departure() {
        use logkeeper::LogConfig;
        use logkeeper_contract::{Birth, Lsn, Next, NodeId, SealEnvelope, root_digest};
        use logkeeper_testkit::MemoryKeepers;
        use rtdb_log::{keeper::{KeeperBoundary, LogTier, Placement}, log_address, memory::{CutBeforeWrite, named}};

        let scope = named("cell", "pool");
        let cluster = log_address::cluster(&scope.cell);
        let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster.clone()).unwrap();
        let port = keepers.port([1; 32], NodeId(1), cluster, log_address::group_id(&scope.pool));
        let keys = Arc::new(MemorySegmentKeys::new());
        let registers = Arc::new(CutBeforeWrite::default());
        let effects = rtdb_effects::system::effects();
        let tier = LogTier::new(
            KeeperBoundary::standard(port, Placement::Static(keepers.members())), registers.clone(),
            scope.cell.clone(), scope.pool.clone(), 1000, LogConfig::new(Duration::from_secs(1)), keepers.identities(),
            keys.clone(), rtdb_log::keeper::node_ports(&effects),
        ).unwrap();
        let client = tier.log().unwrap();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let fixture = PoolLog::new(client.clone(), keepers.identities(), CellLimits::TEST_DEFAULT, scope.clone());
        let source = PoolLog::for_node(
            &tier, CellLimits::from_quiet_ms(1000, 64 << 20, 1 << 20), scope, fixture.claims().clone(),
        ).unwrap();
        let records = ControlRecords::on(RegisterStore::in_memory());
        let store = Arc::new(rtdb_unit_store::memory::units());
        let ledger = CollectionRecords::new(&store);
        let releases = KeeperReleases::new(cell, pool, source, store.clone(), records);
        let later = Effects::new(
            effects.monotonic().clone(), rtdb_effects::manual::FixedWall::at_micros(i64::MAX), effects.entropy().clone(), None,
        );
        let [served, probe] = releases.node_log_rounds(&later).unwrap();
        assert_ne!(served.database, probe.database);
        for (mut worker, last_allowed) in [(served, None), (probe, Some(Lsn(0)))] {
            let log = releases.log.database(worker.database);
            worker.pass().await;
            assert!(matches!(log.head().await, Err(logkeeper_contract::Refusal::NotFound)));
            let cold = client.birth(&log.log_ref(), Birth::empty(log.log_ref().log, root_digest(b"node"))).await.unwrap();
            let wake = || SealEnvelope::new(&log.log_ref(), cold.version, Next::Open { checkpoint: None, last_allowed });
            *registers.armed.lock().unwrap() = Some(logkeeper::locator::head_key(&log.log_ref()));
            assert!(client.seal(wake()).await.is_err());
            *registers.armed.lock().unwrap() = None;
            let lost = log.installed_keepers().await.unwrap();
            assert!(!lost.is_empty() && lost.iter().all(|row| keys.has_live(row.segment)));
            worker.pass().await;
            assert_eq!(log.head().await.unwrap(), cold);
            assert!(lost.iter().all(|row| keys.is_deleted(row.segment)));
            assert!(log.installed_keepers().await.unwrap().is_empty());
            assert!(ledger.owes_keeper_releases(worker.database).await.unwrap());
            let (winner, _writer) = client.seal(wake()).await.unwrap().into_parts();
            worker.pass().await;
            assert_eq!(log.head().await.unwrap(), winner);
            assert!(keys.has_live(winner.value.segment().unwrap().id));
        }
        assert!(!releases.records.pool_holds_segments(&releases.pool).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn a_corrupt_checkpoint_journal_cannot_block_a_cancelled_private_installation() {
        use logkeeper::{LogConfig, MemoryRegisters};
        use logkeeper_contract::{Lsn, Next, NodeId, Sealed, SegmentKeys};
        use logkeeper_testkit::MemoryKeepers;
        use rtdb_log::{ParkedRoot, keeper::{KeeperBoundary, LogTier, Placement}, log_address, memory::named, scoped_head::RecordedCut};
        use rtdb_reclaim_ledger::collection::CollectionKey;
        use rtdb_store::register::Db;

        let cluster = log_address::cluster(&named("cell", "source").cell);
        let quiet = Duration::from_secs(1);
        let keepers = MemoryKeepers::new(3, 3, 1000).in_cluster(cluster.clone()).unwrap();
        let registers = Arc::new(MemoryRegisters::new());
        let keys = Arc::new(MemorySegmentKeys::new());
        let open = |node: u8, name: &str| {
            let scope = named("cell", name);
            let port = keepers.port([node; 32], NodeId(node.into()), cluster.clone(), log_address::group_id(&scope.pool));
            let tier = LogTier::new(
                KeeperBoundary::standard(port.clone(), Placement::Static(keepers.members())),
                registers.clone(), scope.cell.clone(), scope.pool.clone(), 1000, LogConfig::new(quiet), keepers.identities(),
                keys.clone(), rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
            ).unwrap();
            PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, scope)
                .with_scoped_heads(tier.scoped_heads()).with_own_keepers(port)
        };
        let database = Uuid::from_u128(917);
        let source = open(1, "source");
        let old = source.database(database);
        let target = open(2, "target").database(database);
        let cold = old.create(Bytes::from_static(b"root")).await.unwrap();
        let epoch = old.observe_head().await.unwrap().writer_epoch.0;
        let heads = source.scoped_heads().unwrap();
        let (_, _, claim) = heads.begin_restore(&old.db, cold.version, [7; 32], epoch).await.unwrap();
        let private = old.for_restore(&claim).unwrap();
        let wake = Next::Open { checkpoint: None, last_allowed: None };
        let Sealed::Hot { mut writer, .. } = private.seal(cold.version, wake).await.unwrap() else { panic!("private writer") };
        let first = writer.segment().id;
        for _ in 0..8 {
            writer = writer.reseal(None).await.unwrap_or_else(|failed| panic!("{:?}", failed.error));
        }
        let abandoned = writer.segment().clone();
        drop(writer);
        tokio::time::sleep(2 * quiet).await;
        private.fence_restore(&abandoned).await.unwrap().cancel_empty().await.unwrap();

        let hot = old.seal_hot_decided(&cold).await.unwrap().into_head();
        tokio::time::sleep(2 * quiet).await;
        let segment = hot.value.segment().unwrap();
        let fence = old.fence(&segment).await.unwrap();
        let (end, chain) = rtdb_log::fenced_end(old.verifier.as_ref(), &segment, fence).unwrap();
        let root = ParkedRoot::assumed(Bytes::from_static(b"parked"), end, chain, Lsn(0));
        let pool = Pool::new("source");
        let records = ControlRecords::on(RegisterStore::in_memory());
        records.hold_pool_segments(&pool, Db(database)).await.unwrap();
        let id = Uuid::from_u128(918);
        old.seal_parked_for_move(hot.version, root, RecordedCut::default(), id, Bytes::from_static(b"move")).await.unwrap();
        target.adopt_move_at(&old.observe_head().await.unwrap(), id).await.unwrap();
        let parked = target.finish_move(&target.observe_head().await.unwrap(), id, Bytes::new()).await.unwrap();
        assert_eq!(parked.value.checkpoint().unwrap().genesis().id(), segment.id);
        keys.mark_unsettled_retirement(&old.log_ref(), segment.id);
        assert!(keys.follow_retirement(&old.log_ref().owner.scope, old.log_ref().log, segment.id).await.unwrap());
        assert!(keys.has_live(abandoned.id));

        let store = Arc::new(rtdb_unit_store::memory::units());
        let ledger = CollectionRecords::new(&store);
        let corrupt = CollectionKey::SegmentRetirement { database, segment: Uuid::from_u128(segment.id.0) }.encode().unwrap();
        store.create(&corrupt, Bytes::from_static(b"corrupt")).await.unwrap();
        assert!(ledger.segment_retirements(database).await.is_err());
        let releases = KeeperReleases::new(Cell::new("cell"), pool.clone(), source.clone(), store.clone(), records.clone());
        releases.holds().pass().await.unwrap();
        assert!(keys.is_deleted(first), "the oldest comparison is below the checkpoint and move");
        assert!(keys.is_deleted(abandoned.id));
        assert!(old.installed_keepers().await.unwrap().iter().all(|entry| entry.segment != abandoned.id));
        let owed = CollectionKey::KeeperRelease {
            database, segment: Uuid::from_u128(abandoned.id.0), pool: pool.as_str().to_owned(),
        }.encode().unwrap();
        assert!(ledger.keeper_release(database, &owed).await.unwrap().is_some());
        assert!(records.pool_holds_segments(&pool).await.unwrap());
        assert_eq!(target.head().await.unwrap(), parked);
    }

    #[tokio::test]
    async fn a_departing_roster_is_journaled_first_and_forgotten_only_after_both_regions() {
        use logkeeper_contract::SegmentKeyRetirement;

        let keys = Arc::new(MemorySegmentKeys::new());
        let keepers = KeeperCell::new(Duration::from_millis(100), keys.clone()).unwrap();
        let (log, heads) = keepers.scoped_handle(1);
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
            keys.set_observe_override(log.log_ref().log, segment, Some(Ok(state)));
            assert_eq!(PoolDeparture::new(log.clone()).advance(&ledger).await.unwrap(), DepartureProgress::Waiting);
            assert_eq!(log.installed_keepers().await.unwrap(), installed);
            assert!(ledger.owes_keeper_releases(database).await.unwrap());
        }
        keys.set_observe_override(log.log_ref().log, segment, Some(Ok(SegmentKeyRetirement::Retired)));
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
        let (log, heads) = keepers.scoped_handle(1);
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
