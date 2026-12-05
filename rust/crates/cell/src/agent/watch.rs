//! Node-local timers. None decides authority: the head register does.
//!
//! * The writer tick (IDEAL L9): one task over a deadline queue ([`super::deadlines`]) holding each written database's
//!   next deadline, which visits only the databases due, most unflushed bytes first (§9 Q7). A visit parks a database
//!   nobody used for `park_after` and whose source committed nothing in it (`Hot{me} → Cold`; then the pool's upstream observer
//!   watches for a cursor advance); self-seals one whose segment a member fenced, whose member was lost or whose segment nears its
//!   lifetime, onto fresh members (`CellLifecycle::reseal`); appends a `Beacon` that folds a keeper witness that waited β;
//!   runs a reclaim pass for a revoked custody group's key its writer failed to destroy; advances a Store closure scan
//!   its fold owes; and asks its job loop for a pass once its writer published a new root.
//!   A database is due within a step of an append, a use or a failed chore, β after its last append, when its segment
//!   comes due to roll, and at its park, or every `quiet_visit_every` when it parks on no timer: an idle database that
//!   parks on a timer is visited once, to park it. Every other timed obligation of an awake database is a pool `due/`
//!   marker (`cell::timers`), which fires without the writer tick.
//! * The certificate's renewal standing (SPEC P6): at `Expiring` every database moves to its `rank` successor and no
//!   wake is made until the standing returns to `Serving`; at `Expired` the node exits, since keepers refuse its key.

use std::{sync::Arc, time::Duration};

use rtdb_store::directory::Db;
use rtdb_identity::Standing;
use tokio_util::sync::CancellationToken;

use super::Agent;
use super::deadlines::{Left, MIN_TICK, next_visit};
use rtdb_types::lineage::LineageDbId;

#[cfg(test)]
mod drop_record_tests {
    use std::sync::Arc;

    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::directory::{Db, Pool, registers::{dropped::DropRecord}};
    use crate::registers::{Registers, due::DueKind};
    use rtdb_log::{SignedTime, WitnessSource};
    use rtdb_types::{Anomaly, Result, Timestamp};

    use crate::agent::{DISPOSAL_RETRY_MS, collect_drop_record, restore_drop_timer_page};
    use crate::control::RETRY_FOR;

    struct Witness(Option<Timestamp>);

    #[async_trait::async_trait]
    impl WitnessSource for Witness {
        async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
            let lower = self.0.ok_or_else(|| Anomaly::fault("rtdb.test/unwitnessed", "The clock is unavailable"))?;
            Ok(SignedTime { challenge, lower, upper: Timestamp(lower.0 + 1_000) })
        }
    }

    #[tokio::test]
    async fn a_drop_record_waits_for_the_witnessed_deadline_plus_the_retry_window() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
        let drops = registers.shared().drops();
        drops.record_drop(&pool, db, &record).await.unwrap();

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &Witness(None)).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &Witness(None)).await.is_err());
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &Witness(Some(Timestamp(retain_through)))).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));

        assert_eq!(collect_drop_record(&registers, &pool, db, next, &Witness(Some(Timestamp(retain_through + 1)))).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &Witness(None)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn restoring_drop_timers_pages_only_the_local_pools_records() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let other_pool = Pool::new("other");
        let [first, second, other] = [1, 2, 3].map(|id| Db(uuid::Uuid::from_u128(id)));
        let record = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
        for (pool, db) in [(&pool, first), (&pool, second), (&other_pool, other)] {
            registers.shared().drops().record_drop(pool, db, &record).await.unwrap();
        }
        let next = restore_drop_timer_page(&registers, &pool, "node", None, 1).await.unwrap();
        assert_eq!(next, Some(first));
        assert_eq!(restore_drop_timer_page(&registers, &pool, "node", next, 2).await.unwrap(), None);
        assert_eq!(restore_drop_timer_page(&registers, &pool, "node", None, 64).await.unwrap(), None);
        for db in [first, second] {
            let timers = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
            assert_eq!(timers.len(), 1);
            assert_eq!(timers[0].kind, DueKind::Dispose);
            assert_eq!(timers[0].at, 10 + crate::lifecycle::millis(RETRY_FOR) + 1);
        }
        assert!(registers.timers().markers_of(&other_pool, &other.to_string()).await.unwrap().is_empty());
    }
}

impl Agent {
    /// The writer tick, an Active Object: it chooses between cancellation, the earliest deadline and a database
    /// scheduled ahead of it ([`Agent::visit_soon`]), and visits the databases due.
    pub(crate) async fn run_writer_tick(self: Arc<Self>, cancellation: CancellationToken) {
        loop {
            let next = self.holdings.lock().next_due();
            let due_at = async move {
                match next {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.rescheduled.notified() => continue,
                () = due_at => {}
            }
            let due = self.holdings.lock().take_due(tokio::time::Instant::from_std(self.clock.runtime_now()));
            for db_id in self.storm_order(due) {
                if cancellation.is_cancelled() || self.exit.is_cancelled() { return; }
                self.visit(db_id).await;
            }
        }
    }

    /// `due`, most unflushed bytes first (§9 Q7).
    fn storm_order(&self, mut due: Vec<LineageDbId>) -> Vec<LineageDbId> {
        due.sort_by_cached_key(|db_id| {
            (std::cmp::Reverse(self.cell.writer(Db(db_id.0)).map_or(0, |writer| writer.seat.unflushed_bytes())), *db_id)
        });
        due
    }

    /// The writer tick's step: how soon after an append, a use or a failed chore a database is visited.
    fn tick(&self) -> Duration { writer_tick(self.options.reseal_every, self.options.witness_beacon_every) }

    /// Brings `db_id`'s visit forward to within a tick: a splice or call on it ended, or it appended.
    pub(crate) fn visit_soon(&self, db_id: LineageDbId) {
        let at = tokio::time::Instant::from_std(self.clock.runtime_now()) + self.tick();
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    pub(super) fn appended(&self, db_id: LineageDbId, version: u64) {
        let now = tokio::time::Instant::from_std(self.clock.runtime_now());
        let mut holdings = self.holdings.lock();
        let Some(tenancy) = holdings.get_mut(&db_id).filter(|tenancy| tenancy.version == version) else { return; };
        tenancy.appended = Some(now);
        if holdings.schedule(db_id, now + self.tick()) {
            self.rescheduled.notify_one();
        }
    }

    /// One visit to a database due: park it if idle, then its chores, then its next deadline. A database this node no
    /// longer holds is not scheduled again.
    ///
    /// An append whose outcome Logkeeper could not settle (`Unknown(Append)`, a post-send `Fenced` among them), or one
    /// refused `Expired` that the seat's own roll in place (`SeatWriter::append`) did not clear, leaves the writer's
    /// capability needing a reseal (`SeatWriter::needs_reseal`): the call's [`super::InUse`] reseals at once, and the
    /// reseal's recovered end decides what landed; a writer busy under its lock then, which reads as not needing a
    /// reseal, is caught by the visit its use scheduled. A segment that nears its lifetime is visited when it comes due
    /// to roll; one that loses a member while its database is idle is caught by the next append, whose refusal rolls
    /// it, or by the next visit.
    async fn visit(&self, db_id: LineageDbId) {
        let db = Db(db_id.0);
        if let Some(after) = self.options.park_after && self.idle_for(db_id, after) {
            if let Err(error) = self.park(db_id).await {
                tracing::warn!(%db_id, code = %error.code, "Parking failed; the holding keeps serving");
            }
            if self.holdings.lock().get(&db_id).is_none() { return; }
        }
        let again = self.chores(db).await | self.plan_jobs(db_id).await;
        let now = tokio::time::Instant::from_std(self.clock.runtime_now());
        let left = {
            let holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get(&db_id) else { return };
            // A writer busy under its lock is appending, and its append schedules the next visit.
            let roll = tenancy.serving.control().try_lock().ok().and_then(|database| database.seat_status().roll_due());
            Left {
                again,
                roll,
                appended: tenancy.appended,
                park: self.options.park_after.filter(|_| tenancy.usage == super::Usage::Serving(0)).map(|after| {
                    let due = tenancy.last_used + after;
                    // Due, yet not parked: its source is still committing, or the park failed.
                    if due <= now { now + after / 4 } else { due }
                }),
            }
        };
        let at = next_visit(now, left, self.tick(), self.options.witness_beacon_every, self.options.quiet_visit_every);
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    /// Starts job planning once a writer makes progress or takes over an unparked segment with a root.
    /// A busy writer gets another visit so a root published during this one is still planned.
    async fn plan_jobs(&self, db_id: LineageDbId) -> bool {
        let serving = self.holdings.lock().get(&db_id).filter(|tenancy| tenancy.jobs.wants_root(tenancy.appended.is_some()))
            .map(|tenancy| Arc::clone(&tenancy.serving));
        let Some(serving) = serving else { return false; };
        let root = {
            let Ok(database) = serving.control().try_lock() else { return true; };
            let Some(root) = database.flush_read().job_root() else { return false; };
            (root.through, root.digest)
        };
        let demand = {
            let mut holdings = self.holdings.lock();
            holdings.get_mut(&db_id).filter(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving))
                .and_then(|tenancy| tenancy.jobs.observe(root))
        };
        let Some(demand) = demand else {
            return false;
        };
        let _turn = self.cell.hold_turn(Db(db_id.0)).await;
        let current = self.holdings.lock().get(&db_id).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving));
        if current {
            self.run_jobs(db_id, &serving, demand).await;
        }
        false
    }

    /// Whether `db_id` is unused for `after` and its source committed nothing in it.
    fn idle_for(&self, db_id: LineageDbId, after: Duration) -> bool {
        self.holdings.lock().get(&db_id).is_some_and(|tenancy| {
            tenancy.usage == super::Usage::Serving(0) && tokio::time::Instant::from_std(self.clock.runtime_now()).saturating_duration_since(tenancy.last_used) >= after && tenancy.serving.source_quiet_for(after)
        })
    }

    /// The writer's chores: its self-seal, its witness beacon, its reclaim pass and its Store closure scan. Answers
    /// whether it wants another visit within a tick: a chore failed, or more may be owed. A failure is logged and never
    /// stops the others: a `Fenced` beacon leaves `needs_reseal` set, and the next visit reseals.
    async fn chores(&self, db: Db) -> bool {
        let mut again = false;
        let serving = self.holdings.lock().get(&LineageDbId(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
        if let Some(serving) = serving
            && let Err(error) = serving.control().lock().await.seat_status().observe_head().await
        {
            tracing::debug!(%db, code = %error.code, "A writer tick could not read the head");
        }
        if self.cell.writer(db).is_some_and(|writer| writer.seat.needs_reseal()) {
            self.reseal(db).await;
            again |= self.cell.writer(db).is_some_and(|writer| writer.seat.needs_reseal());
        }
        let Some(writer) = self.cell.writer(db) else { return again };
        if let Some(maintenance) = &writer.maintenance
            && maintenance.witness_beacon_due(self.options.witness_beacon_every)
            && let Err(error) = maintenance.witness_beacon().await
        {
            tracing::warn!(%db, code = %error.code, "A witness beacon failed; the next visit looks again");
            again = true;
        }
        if writer.disposal.reclaim_due()
            && let Err(error) = writer.disposal.reclaim().await
        {
            tracing::warn!(%db, code = %error.code, "A revoked custody group's key is still not destroyed; the next visit retries");
            again = true;
        }
        if let Some(maintenance) = &writer.maintenance {
            match maintenance.scan_store_closure().await {
                Ok(advanced) => again |= advanced,
                Err(error) => {
                    tracing::warn!(%db, code = %error.code, "A Store closure scan could not advance; the next visit retries");
                    again = true;
                }
            }
        }
        again
    }

    /// Follows the identity's renewal standing. `wake_verdict`, `take_over` and `seal_handoff` refuse to seal while the standing may not hold.
    pub(crate) async fn run_standing(self: Arc<Self>, cancellation: CancellationToken) {
        let mut standing = self.standing.clone();
        loop {
            let current = *standing.borrow_and_update();
            match current {
                Standing::Serving { .. } | Standing::Overdue { .. } => {}
                Standing::Expiring { .. } => {
                    tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
                    self.move_all().await;
                }
                Standing::Expired => {
                    tracing::error!("The node certificate expired; the node exits");
                    self.exit.cancel();
                    return;
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                changed = standing.changed() => if changed.is_err() { return },
            }
        }
    }
}

/// The writer tick's step: `reseal_every`, or β when shorter; never under [`MIN_TICK`].
fn writer_tick(reseal_every: Duration, beta: Duration) -> Duration { reseal_every.min(beta).max(MIN_TICK) }

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{CellId, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::MemoryLog;
    use crate::decide::Outcome;
    use crate::seam::Fut;
    use crate::timers::{Requests, Runner, TimerSink};
    use rtdb_store::directory::log_ended::LogEnded;
    use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet, ObligationSink};
    use crate::registers::due::{DueKind, DueMarker};
    use rtdb_store::directory::{Millis, Pool};
    use crate::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
use rtdb_identity::{Clock as _, SystemClock};
    use rtdb_log::PoolLog;
    use rtdb_types::Timestamp;

    /// The pool's acts as a fired timer asks them: only an erase job is expected, and any act that would reach the
    /// database fails the test.
    #[derive(Default)]
    struct ErasesOnly { erased: parking_lot::Mutex<Vec<(Db, Millis)>> }

    impl Requests for ErasesOnly {
        fn wake(&self, db: Db, _failover: bool) -> Fut<'_, Outcome> { unreachable!("an erase woke {db}") }
        fn end_unbound(&self, db: Db, _name: Option<String>) -> Fut<'_, Outcome> { unreachable!("{db}") }
        fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { unreachable!("{:?}", ended.db()) }
        fn erase(&self, db: Db) -> Fut<'_, ()> {
            self.erased.lock().push((db, SystemClock.unix_millis()));
            Box::pin(async { Ok(()) })
        }
        fn close_fork_edge(&self, parent: Db, _child: Db) -> Fut<'_, ()> { unreachable!("{parent}") }
        fn disposed(&self, db: Db) -> Fut<'_, bool> { unreachable!("{db}") }
        fn collect(&self, db: Db) -> Fut<'_, ()> { unreachable!("{db}") }
        fn reclaim(&self, db: Db) -> Fut<'_, ()> { unreachable!("{db}") }
    }

    fn pool_log() -> PoolLog {
        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
        PoolLog::new(Arc::new(handle), verifier, None, scope)
    }

    /// The erase an awake, idle database owes is an `Erasure` marker its writer armed before acknowledging the erase,
    /// and the pool's timer pass runs its job at the marker's time with no append, no wake and no writer tick.
    #[tokio::test]
    async fn an_awake_idle_database_owing_an_erase_gets_its_pass_at_its_time_without_an_append() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(7));
        let due = SystemClock.unix_millis() + 60_000;
        let set = ObligationSet { through: 3, obligations: vec![Obligation { at: Timestamp(due * 1_000), reason: ObligationReason::Erase }] };
        TimerSink::new(registers.clone(), pool.clone(), "writer").arm(db.0, &set).await.expect("armed with the erase");
        let requests = Arc::new(ErasesOnly::default());
        let runner = Runner {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64,
        };
        let prefix = DueMarker::of_db(pool.clone(), due, DueKind::Erasure, db).prefix();
        assert_eq!(runner.pass_prefix(prefix.clone(), due - 1).await.unwrap(), 0, "not before its time");
        assert!(requests.erased.lock().is_empty());
        assert_eq!(runner.pass_prefix(prefix.clone(), due).await.unwrap(), 1, "at its time");
        assert_eq!(requests.erased.lock().iter().map(|(erased, _)| *erased).collect::<Vec<_>>(), vec![db]);
        let left = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
        assert!(left.iter().all(|marker| marker.kind != DueKind::Erasure), "a pass that landed settles its marker");
    }

    #[tokio::test]
    async fn backlog_splits_a_shard_and_transfers_due_invitations() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(7));
        let first = DueMarker::of_db(pool.clone(), 20, DueKind::Erasure, db);
        let shard = first.prefix();
        let second = (21..).map(|at| DueMarker { at, ..first.clone() }).find(|marker| marker.prefix() == shard).unwrap();
        let timers = registers.timers();
        timers.arm(&first, "writer").await.unwrap();
        timers.arm(&second, "writer").await.unwrap();
        let runner = Runner {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::new(ErasesOnly::default()), awake: Duration::from_secs(300), batch: 1,
        };
        runner.pass_prefix(shard.clone(), second.at).await.unwrap();
        assert!(timers.due(&pool, &shard, Millis::MAX, 10).await.unwrap().is_empty());
        let shards = timers.shards(&pool).await.unwrap();
        assert!(shards.contains(&(shard.clone(), true)));
        let mut relocated = Vec::new();
        for (child, _) in shards.into_iter().filter(|(candidate, _)| *candidate != shard && candidate.as_str().starts_with(shard.as_str())) {
            relocated.extend(timers.due(&pool, &child, Millis::MAX, 10).await.unwrap().into_iter().map(|work| work.marker));
        }
        relocated.sort();
        assert_eq!(relocated, [first, second]);
    }

    #[tokio::test]
    async fn concurrent_fires_back_off_a_failure_and_settle_other_work_in_the_shard() {
        struct FailsOnce {
            failure: Db,
            first: std::sync::atomic::AtomicBool,
            rendezvous: tokio::sync::Barrier,
            inner: ErasesOnly,
        }
        impl Requests for FailsOnce {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { self.inner.dispose(ended) }
            fn erase(&self, db: Db) -> Fut<'_, ()> {
                Box::pin(async move {
                    if db == self.failure && !self.first.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        self.rendezvous.wait().await;
                        return Err(rtdb_types::Anomaly::fault("rtdb.test/erase", "The first erase failed"));
                    }
                    if db != self.failure { self.rendezvous.wait().await; }
                    self.inner.erase(db).await
                })
            }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(8));
        let due = SystemClock.unix_millis();
        let marker = DueMarker::of_db(pool.clone(), due, DueKind::Erasure, db);
        let prefix = marker.prefix();
        let other = (10..).map(|id| Db(uuid::Uuid::from_u128(id)))
            .map(|db| DueMarker::of_db(pool.clone(), due, DueKind::Erasure, db))
            .find(|other| other.prefix() == prefix).unwrap();
        let timers = registers.timers();
        timers.arm(&marker, "writer").await.unwrap();
        timers.arm(&other, "writer").await.unwrap();
        let requests = Arc::new(FailsOnce {
            failure: db, first: Default::default(), rendezvous: tokio::sync::Barrier::new(2), inner: Default::default(),
        });
        let runner = Runner {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64,
        };
        let fired = tokio::time::timeout(Duration::from_secs(2), runner.pass_prefix(prefix.clone(), due)).await.unwrap().unwrap();
        assert_eq!(fired, 1);
        assert!(timers.markers_of(&pool, &other.id).await.unwrap().is_empty());
        assert!(!timers.armed(&marker).await.unwrap());
        let retry = timers.markers_of(&pool, &marker.id).await.unwrap().pop().unwrap();
        assert_eq!(retry.at, due + 1_000);
        assert_eq!(timers.marker_deadline(&retry).await.unwrap(), due);
        assert_eq!(runner.pass_prefix(retry.prefix(), retry.at - 1).await.unwrap(), 0);
        assert_eq!(runner.pass_prefix(retry.prefix(), retry.at).await.unwrap(), 1);
        assert_eq!(requests.inner.erased.lock().len(), 2);

    }


    #[test]
    fn the_writer_tick_step_is_at_most_beta() {
        let second = Duration::from_secs(1);
        assert_eq!(writer_tick(second, second), second);
        assert_eq!(writer_tick(second, Duration::from_millis(250)), Duration::from_millis(250));
        assert_eq!(writer_tick(Duration::from_millis(200), second), Duration::from_millis(200));
        assert_eq!(writer_tick(second, Duration::ZERO), Duration::from_millis(100));
    }

    /// A pass within `DEADLINE_MARGIN` fails with its incident raised (rtdb-writer's
    /// `an_idle_writers_erase_pass_failing_within_the_margin_raises_its_incident_from_the_timers_act_and_appends_nothing`):
    /// each failure re-arms the marker after its backoff, with no wake and no append.
    #[tokio::test]
    async fn an_erase_pass_failing_within_the_margin_keeps_its_marker_armed_and_fires_again() {
        #[derive(Default)]
        struct AlwaysUnfinished { inner: ErasesOnly }
        impl Requests for AlwaysUnfinished {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { self.inner.dispose(ended) }
            fn erase(&self, db: Db) -> Fut<'_, ()> {
                self.inner.erased.lock().push((db, SystemClock.unix_millis()));
                Box::pin(async { Err(rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Busy,
                    "rtdb.multi/erase-audit-unfinished", "a pass within the margin, its incident raised")) })
            }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("pool");
        let db = Db(uuid::Uuid::from_u128(9));
        let due = SystemClock.unix_millis();
        let set = ObligationSet { through: 3, obligations: vec![Obligation { at: Timestamp(due * 1_000), reason: ObligationReason::Erase }] };
        TimerSink::new(registers.clone(), pool.clone(), "writer").arm(db.0, &set).await.expect("armed with the erase");
        let requests = Arc::new(AlwaysUnfinished::default());
        let runner = Runner {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64,
        };
        for (pass, now) in [due, due + 5_000, due + 10_000].into_iter().enumerate() {
            let marker = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap()
                .into_iter().find(|marker| marker.kind == DueKind::Erasure).unwrap();
            assert_eq!(runner.pass_prefix(marker.prefix(), now).await.unwrap(), 0, "the failing pass settles nothing");
            let armed = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
            assert!(armed.iter().any(|marker| marker.kind == DueKind::Erasure), "the marker stays armed after pass {pass}");
            assert_eq!(requests.inner.erased.lock().len(), pass + 1, "and fires again on each timer pass");
        }
    }

    /// A disposal that waits for its fork family's custody key destroy fires its `dispose` marker again
    /// [`DISPOSAL_RETRY_MS`](crate::agent::DISPOSAL_RETRY_MS) later, through the agent's own deferral
    /// ([`crate::agent::disposal_deferred`]), and goes ahead at that firing once the destroy is discharged.
    #[tokio::test]
    async fn a_deferred_disposal_fires_again_thirty_seconds_on_and_proceeds_once_the_destroy_is_discharged() {
        use logkeeper_contract::Heads;
        use rtdb_testkit::cell::{FakeStorage, SharedLog, key, node, pool as test_pool, registers as test_registers};
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Default)]
        struct DisposesOnceDischarged { discharged: AtomicBool, disposed: parking_lot::Mutex<Vec<Db>>, inner: ErasesOnly }
        impl Requests for DisposesOnceDischarged {
            fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { self.inner.wake(db, failover) }
            fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> { self.inner.end_unbound(db, name) }
            fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> {
                let disposed = if self.discharged.load(Ordering::SeqCst) {
                    self.disposed.lock().push(Db(ended.db()));
                    Ok(())
                } else {
                    Err(rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Busy, rtdb_erasure::DISPOSAL_AWAITS_DESTROY, "a destroy is owed"))
                };
                let retry = crate::agent::disposal_deferred(disposed, SystemClock.unix_millis());
                Box::pin(async move { retry })
            }
            fn erase(&self, db: Db) -> Fut<'_, ()> { self.inner.erase(db) }
            fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.inner.close_fork_edge(parent, child) }
            fn disposed(&self, db: Db) -> Fut<'_, bool> { self.inner.disposed(db) }
            fn collect(&self, db: Db) -> Fut<'_, ()> { self.inner.collect(db) }
            fn reclaim(&self, db: Db) -> Fut<'_, ()> { self.inner.reclaim(db) }
        }

        let registers = test_registers();
        let storage = Arc::new(FakeStorage::default());
        let p = test_pool("p");
        let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
        let db = Db(uuid::Uuid::new_v4());
        x.log.heads.create(&x.db(db).db, bytes::Bytes::from_static(b"empty")).await.expect("head");
        x.lifecycle.end_unbound(db, None).await.expect("a create abandoned before its name bound ends its head");
        let dispose = |registers: &Registers| {
            let (registers, p) = (registers.clone(), p.clone());
            async move {
                registers.timers().markers_of(&p, &db.to_string()).await.unwrap().into_iter()
                    .filter(|marker| marker.kind == DueKind::Dispose).collect::<Vec<_>>()
            }
        };
        let armed = dispose(&registers).await;
        assert_eq!(armed.len(), 1, "the End armed its disposal marker");
        let requests = Arc::new(DisposesOnceDischarged::default());
        let runner = Runner {
            registers: registers.clone(), pool: p.clone(), me: crate::rank::uncached("x"), log: x.log.clone(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64,
        };
        let prefix = armed[0].prefix();

        let first = SystemClock.unix_millis();
        assert_eq!(runner.pass_prefix(prefix.clone(), first).await.unwrap(), 1, "the deferral settles the marker that fired");
        let retry = dispose(&registers).await;
        assert_eq!(retry.len(), 1, "and arms the next one");
        assert!((first + crate::agent::DISPOSAL_RETRY_MS..=SystemClock.unix_millis() + crate::agent::DISPOSAL_RETRY_MS).contains(&retry[0].at),
            "thirty seconds on: {} after {first}", retry[0].at);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at - 1).await.unwrap(), 0, "not before then");

        requests.discharged.store(true, Ordering::SeqCst);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at).await.unwrap(), 1, "it fires again then");
        assert_eq!(*requests.disposed.lock(), vec![db], "and, the destroy discharged, the disposal goes ahead");
        assert!(dispose(&registers).await.is_empty(), "with no marker left");
    }
}
