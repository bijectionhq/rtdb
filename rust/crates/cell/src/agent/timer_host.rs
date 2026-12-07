use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

use rtdb_effects::{Monotonic, WallClock};
use tokio_util::sync::CancellationToken;

use crate::{lifecycle::DueTimers, registers::due::DueKind};

use super::{AgentOptions, disposal::DisposalRunner, member::MemberPresence, residency::Residency};

const FAILURE_BUCKETS: [&str; 2] = ["backoff", "capped"];
pub const TIMER_FAILURE_SERIES: usize = DueKind::ALL.len() * FAILURE_BUCKETS.len();

/// Owner-held failure counters for one node's timer runner.
pub struct TimerFailureCounters {
    totals: [AtomicU64; TIMER_FAILURE_SERIES],
}

impl Default for TimerFailureCounters {
    fn default() -> Self {
        Self { totals: [const { AtomicU64::new(0) }; TIMER_FAILURE_SERIES] }
    }
}

impl TimerFailureCounters {
    pub(crate) fn record(&self, kind: DueKind, attempt: u8) {
        let bucket = usize::from(attempt >= crate::registers::due::CAPPED_ATTEMPT);
        self.totals[kind as usize * FAILURE_BUCKETS.len() + bucket].fetch_add(1, Ordering::Relaxed);
    }

    pub fn totals(&self) -> impl Iterator<Item = (&'static str, &'static str, u64)> + '_ {
        DueKind::ALL.into_iter().flat_map(|kind| FAILURE_BUCKETS.into_iter().map(move |phase| (kind, phase)))
            .zip(&self.totals)
            .map(|((kind, phase), total)| (kind.as_str(), phase, total.load(Ordering::Relaxed)))
    }
}

pub struct TimerHost {
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    presence: Arc<MemberPresence>,
    residency: Arc<Residency>,
    disposal: Arc<DisposalRunner>,
    runner: DueTimers,
    timer_dialer: crate::peer::Dialer,
    every: Duration,
    audit_every: Duration,
    exit: CancellationToken,
}

impl TimerHost {
    pub(super) fn new(
        monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, presence: Arc<MemberPresence>, residency: Arc<Residency>,
        disposal: Arc<DisposalRunner>, retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>,
        options: &AgentOptions, exit: CancellationToken, timer_dialer: crate::peer::Dialer,
    ) -> Self {
        let cell = residency.cell();
        let control = crate::control::ControlDisposal {
            registers: cell.registers().clone(), dialer: timer_dialer.clone(), wall: Arc::clone(&wall),
        };
        let runner = cell.due_timers_as(presence.key(), 64, retries, Some(control));
        Self {
            monotonic, wall, presence, residency, disposal, runner, timer_dialer, exit,
            every: options.timers_every,
            audit_every: options.collection_every,
        }
    }

    pub fn runner(&self) -> &DueTimers { &self.runner }

    pub(super) async fn run(&self, cancellation: CancellationToken) {
        tokio::join!(
            self.runner.run(self.every, Arc::clone(&self.monotonic), Arc::clone(&self.wall), self.presence.membership(), &self.timer_dialer, cancellation.clone()),
            self.run_writer_tick(cancellation.clone()),
            self.run_audit(cancellation),
        );
    }

    async fn run_writer_tick(&self, cancellation: CancellationToken) {
        loop {
            let next = self.residency.next_deadline();
            let due_at = async move {
                match next {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.residency.rescheduled() => continue,
                () = due_at => {}
            }
            for db_id in self.residency.take_due() {
                if cancellation.is_cancelled() || self.exit.is_cancelled() { return; }
                self.residency.visit(db_id).await;
            }
        }
    }

    async fn run_audit(&self, cancellation: CancellationToken) {
        let every = jittered(self.audit_every);
        let mut cursor = None;
        loop {
            let delay = audit_delay(every, self.residency.holding_count());
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            if self.presence.is_draining() { return; }
            let next = self.residency.next_audit(cursor);
            cursor = next;
            let Some(id) = next else { continue };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.disposal.audit(id) => {}
            }
        }
    }
}

fn audit_delay(every: Duration, holdings: usize) -> Duration {
    let holdings = u32::try_from(holdings).unwrap_or(u32::MAX).max(1);
    (every / holdings).max(Duration::from_millis(1))
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so auditors of different pools do not list in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}

#[cfg(test)]
#[test]
fn the_audit_interval_is_spread_over_the_current_holdings() {
    let every = Duration::from_secs(60);
    assert_eq!(audit_delay(every, 0), every);
    assert_eq!(audit_delay(every, 3), Duration::from_secs(20));
    assert_eq!(audit_delay(every, usize::MAX), Duration::from_millis(1));
}

#[cfg(test)]
mod drop_record_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use logkeeper_contract::{BoxFuture, CellId, Clock, HeadReads, Heads, Maintenance, NodeId, NoRoots, PoolId, ReadResult, Refusal, Scope, SegmentReads, Witnessed as KeeperWitnessed};
    use logkeeper_testkit::MemoryLog;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::directory::{Db, Pool, registers::{dropped::DropRecord}};
    use crate::registers::{Registers, due::DueKind};
    use rtdb_log::{CellLimits, DatabaseLog, KeeperTime};

    use crate::agent::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use crate::control::RETRY_FOR;

    struct UnreachableClock(MemoryLog);

    impl Heads for UnreachableClock {
        fn birth<'a>(&'a self, db: &'a logkeeper_contract::DbRef, birth: logkeeper_contract::Birth) -> BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::Versioned<logkeeper_contract::Head>>> { self.0.birth(db, birth) }
        fn seal<'a>(&'a self, db: &'a logkeeper_contract::DbRef, expected: logkeeper_contract::HeadVersion, next: logkeeper_contract::Next) -> BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::Sealed>> { self.0.seal(db, expected, next) }
        fn retire_unborn<'a>(&'a self, request: logkeeper_contract::RetireUnborn) -> BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::RetireUnbornOutcome>> { self.0.retire_unborn(request) }
        fn writer_of<'a>(&'a self, db: &'a logkeeper_contract::DbRef, segment: &'a logkeeper_contract::SegmentRef) -> BoxFuture<'a, ReadResult<Box<dyn logkeeper_contract::Writer>>> { self.0.writer_of(db, segment) }
    }
    impl HeadReads for UnreachableClock {
        fn head<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, ReadResult<logkeeper_contract::Versioned<logkeeper_contract::Head>>> { self.0.head(db) }
        fn observe<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, ReadResult<logkeeper_contract::HeadObservation>> { self.0.observe(db) }
        fn feed<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, ReadResult<Box<dyn logkeeper_contract::Feed>>> { self.0.feed(db) }
    }
    impl SegmentReads for UnreachableClock {
        fn read<'a>(&'a self, segment: &'a logkeeper_contract::SegmentRef, from: logkeeper_contract::Lsn, to: logkeeper_contract::Lsn) -> BoxFuture<'a, ReadResult<Vec<logkeeper_contract::Record>>> { self.0.read(segment, from, to) }
        fn read_end<'a>(&'a self, segment: &'a logkeeper_contract::SegmentRef) -> BoxFuture<'a, ReadResult<Option<logkeeper_contract::Lsn>>> { self.0.read_end(segment) }
    }
    impl Maintenance for UnreachableClock {
        fn fence<'a>(&'a self, segment: &'a logkeeper_contract::SegmentRef) -> BoxFuture<'a, ReadResult<logkeeper_contract::FenceOutcome>> { self.0.fence(segment) }
        fn drop_segment<'a>(&'a self, segment: &'a logkeeper_contract::SegmentRef) -> BoxFuture<'a, ReadResult<()>> { self.0.drop_segment(segment) }
    }
    impl Clock for UnreachableClock {
        fn witness<'a>(&'a self, _scope: &'a Scope, _challenge: [u8; 32]) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Refusal::Unreachable) })
        }
        fn bounded_time<'a>(&'a self, _scope: &'a Scope) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Refusal::Unreachable) })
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

        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("p").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let make_handle = || MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
        let unavailable = KeeperTime::new(&DatabaseLog::open(Arc::new(UnreachableClock(make_handle())), verifier.clone(), CellLimits::TEST_DEFAULT, &scope, db.0));
        let keeper_time = KeeperTime::new(&DatabaseLog::open(Arc::new(make_handle()), verifier, CellLimits::TEST_DEFAULT, &scope, db.0));

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &unavailable).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.is_err());
        world.lock().unwrap().set_time(retain_through);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));
        let retire = crate::registers::due::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        world.lock().unwrap().set_time(retain_through + 1);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert!(registers.timers().armed(&retire).await.unwrap());
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &Witness(None)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn drop_expiry_marker_matches_collection_deadline_and_rebuilds_from_the_durable_shard_index() {
        let store = Arc::new(MemoryStore::default());
        let registers = Registers::new(store.clone());
        let pool = Pool::new("p");
        let other_pool = Pool::new("other");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
        registers.shared().drops().record_drop(&pool, db, &record).await.unwrap();
        let expiry = crate::timers::drop_expiry_marker(&pool, db, &record);
        registers.timers().arm(&expiry, "node").await.unwrap();

        let next = collect_drop_record(&registers, &pool, db, expiry.at - 1, &Witness(None)).await.unwrap();
        assert_eq!(next, Some(expiry.at));
        assert_eq!(expiry.at, 10 + crate::lifecycle::millis(RETRY_FOR) + 1);

        let restarted = Registers::new(store);
        let rebuilt = restarted.timers().rebuild(&pool, &expiry.prefix()).await.unwrap();
        assert_eq!(rebuilt.into_iter().map(|work| work.marker).collect::<Vec<_>>(), vec![expiry.clone()]);
        assert_eq!(restarted.timers().markers_of(&pool, &db.to_string()).await.unwrap(), vec![expiry]);
        assert!(restarted.timers().markers_of(&other_pool, &db.to_string()).await.unwrap().is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{CellId, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::MemoryLog;
    use crate::decide::Outcome;
    use crate::seam::Fut;
    use crate::timers::{Requests, TimerSink};
    use rtdb_store::directory::log_ended::LogEnded;
    use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet, ObligationSink};
    use crate::registers::due::{DueKind, DueMarker};
    use rtdb_store::directory::{Db, Millis, Pool};
    use crate::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_log::PoolLog;
    use rtdb_value::timestamp::Timestamp;

    /// The pool's acts as a fired timer asks them: only an erase job is expected, and any act that would reach the
    /// database fails the test.
    #[derive(Default)]
    struct ErasesOnly { erased: parking_lot::Mutex<Vec<(Db, Millis)>> }

    impl Requests for ErasesOnly {
        fn wake(&self, db: Db, _failover: bool) -> Fut<'_, Outcome> { unreachable!("an erase woke {db}") }
        fn end_unbound(&self, db: Db, _name: Option<String>) -> Fut<'_, Outcome> { unreachable!("{db}") }
        fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> { unreachable!("{:?}", ended.db()) }
        fn erase(&self, db: Db) -> Fut<'_, ()> {
            self.erased.lock().push((db, crate::wall_millis(rtdb_testkit::wall().as_ref())));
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
        PoolLog::new(Arc::new(handle), verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope)
    }

    #[test]
    fn owned_timer_shard_fires_rebuilt_and_new_deadlines_between_repairs() {
        use crate::membership::Membership;
        use crate::records::{MemberRecord, MemberRole, PoolSnapshotRecord};
        use rtdb_effects::{WallTime, deterministic::{DeterministicEffects, FaultPlan, Seed}};

        let det = DeterministicEffects::with_epoch(Seed(1), WallTime::from_micros(0), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let store = Arc::new(MemoryStore::default());
            let registers = Registers::new(store.clone());
            let pool = Pool::new("pool");
            let me = crate::rank::uncached("runner");
            let membership = Arc::new(Membership::default());
            let record = MemberRecord {
                node: me.node.clone(),
                zone: "zone".into(),
                role: MemberRole::Node {
                    writer_key: [0xaa; 32],
                    addr: "localhost:1".into(),
                    peer_cache: None,
                    cache: None,
                    reads_up_to: 1,
                    draining: false,
                    utilization: 0.0,
                },
                expires_at_millis: 20_000,
            };
            registers.control_records().put_snapshot(&pool, None, &PoolSnapshotRecord {
                version: 1, updated_at_millis: 0, refresh_by_millis: 20_000, members: vec![record],
            }).await.unwrap();
            membership.refresh_authority(&registers, &pool).await.unwrap();
            let recovered = DueMarker::of_db(pool.clone(), 150, DueKind::Erasure, Db(uuid::Uuid::from_u128(1)));
            let armed = DueMarker::of_db(pool.clone(), 80, DueKind::Erasure, Db(uuid::Uuid::from_u128(2)));
            let cancelled = DueMarker::of_db(pool.clone(), 90, DueKind::Erasure, Db(uuid::Uuid::from_u128(3)));
            let writer = Registers::new(store);
            let timers = writer.timers();
            timers.arm(&recovered, "writer").await.unwrap();
            let requests = Arc::new(ErasesOnly::default());
            let runner = DueTimers {
                registers: registers.clone(), pool: pool.clone(), me, log: pool_log(),
                requests: requests.clone(), awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
            };
            let monotonic = Arc::clone(effects.monotonic());
            let wall = Arc::clone(effects.wall());
            let worker = tokio::spawn(async move { runner.own_shards(Duration::from_secs(5), monotonic, wall, &membership).await });
            effects.monotonic().sleep(Duration::from_millis(1)).await;
            effects.monotonic().yield_now().await;

            let mut relay = writer.timer_notices().outbound().unwrap();
            timers.arm(&armed, "writer").await.unwrap();
            timers.arm(&cancelled, "writer").await.unwrap();
            timers.clear(&cancelled).await.unwrap();
            for _ in 0..3 {
                let (work, armed) = relay.try_recv().unwrap();
                registers.receive_timer_notice(&pool, &work.key(), armed).unwrap();
            }
            effects.monotonic().sleep(Duration::from_millis(78)).await;
            assert!(requests.erased.lock().is_empty());
            effects.monotonic().sleep(Duration::from_millis(1)).await;
            effects.monotonic().yield_now().await;
            assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db()]);
            effects.monotonic().sleep(Duration::from_millis(70)).await;
            effects.monotonic().yield_now().await;
            assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db(), recovered.db()]);
            worker.abort();
        });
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
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::new(ErasesOnly::default()), awake: Duration::from_secs(300), batch: 1, failures: Arc::default(),
        };
        runner.pass_prefix(shard.clone(), second.at).await.unwrap();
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
                        return Err(rtdb_value::error::Anomaly::fault("rtdb.test/erase", "The first erase failed"));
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
        let due = crate::wall_millis(rtdb_testkit::wall().as_ref());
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
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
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
                self.inner.erased.lock().push((db, crate::wall_millis(rtdb_testkit::wall().as_ref())));
                Box::pin(async { Err(rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Busy,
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
        let due = crate::wall_millis(rtdb_testkit::wall().as_ref());
        let set = ObligationSet {
            through: 3,
            obligations: vec![Obligation {
                due: rtdb_log::Due::By(rtdb_log::WitnessedDeadline::from_micros(due * 1_000)),
                reason: ObligationReason::Erase,
            }],
        };
        TimerSink::new(registers.clone(), pool.clone(), "writer").arm(db.0, &set).await.expect("armed with the erase");
        let requests = Arc::new(AlwaysUnfinished::default());
        let runner = DueTimers {
            registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached("runner"), log: pool_log(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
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
    /// [`DISPOSAL_RETRY_MS`](crate::agent::disposal::DISPOSAL_RETRY_MS) later, through the agent's own deferral
    /// ([`crate::agent::disposal::disposal_retry`]), and goes ahead at that firing once the destroy is discharged.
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
                use rtdb_writer::domain::DisposalStep;

                let step = if self.discharged.load(Ordering::SeqCst) {
                    self.disposed.lock().push(Db(ended.db()));
                    DisposalStep::Gone
                } else {
                    DisposalStep::Deferred
                };
                let retry = crate::agent::disposal::disposal_retry(step, crate::wall_millis(rtdb_testkit::wall().as_ref()));
                Box::pin(async move { Ok(retry) })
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
        x.log.heads.birth(&x.db(db).db, logkeeper_contract::Birth::empty(x.db(db).db.db, bytes::Bytes::from_static(b"empty"))).await.expect("head");
        x.lifecycle.end_unbound(db, None).await.expect("a create abandoned before its name bound ends its head");
        let record = registers.shared().drops().dropped(&p, db).await.unwrap().expect("the drop recorded its deadline");
        let expiry = crate::timers::drop_expiry_marker(&p, db, &record);
        let dispose = |registers: &Registers| {
            let (registers, p) = (registers.clone(), p.clone());
            async move {
                registers.timers().markers_of(&p, &db.to_string()).await.unwrap().into_iter()
                    .filter(|marker| marker.kind == DueKind::Dispose).collect::<Vec<_>>()
            }
        };
        let armed = dispose(&registers).await;
        assert_eq!(armed, vec![crate::timers::disposal_marker(&p, db), expiry.clone()], "the End armed its immediate and expiry disposal markers");
        let requests = Arc::new(DisposesOnceDischarged::default());
        let runner = DueTimers {
            registers: registers.clone(), pool: p.clone(), me: crate::rank::uncached("x"), log: x.log.clone(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64, failures: Arc::default(),
        };
        let prefix = armed[0].prefix();

        let first = crate::wall_millis(rtdb_testkit::wall().as_ref());
        assert_eq!(runner.pass_prefix(prefix.clone(), first).await.unwrap(), 1, "the deferral settles the marker that fired");
        let retry = dispose(&registers).await;
        assert_eq!(retry.len(), 2, "and arms the next one beside the expiry marker");
        assert!((first + crate::agent::disposal::DISPOSAL_RETRY_MS..=crate::wall_millis(rtdb_testkit::wall().as_ref()) + crate::agent::disposal::DISPOSAL_RETRY_MS).contains(&retry[0].at),
            "thirty seconds on: {} after {first}", retry[0].at);
        assert_eq!(retry[1], expiry);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at - 1).await.unwrap(), 0, "not before then");

        requests.discharged.store(true, Ordering::SeqCst);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at).await.unwrap(), 1, "it fires again then");
        assert_eq!(*requests.disposed.lock(), vec![db], "and, the destroy discharged, the disposal goes ahead");
        assert_eq!(dispose(&registers).await, vec![expiry], "with only the drop-expiry marker left");
    }

    #[test]
    fn timer_failure_counters_are_owner_held_and_isolated() {
        let first = TimerFailureCounters::default();
        let second = TimerFailureCounters::default();
        first.record(DueKind::Erasure, 1);
        first.record(DueKind::Erasure, crate::registers::due::CAPPED_ATTEMPT);
        let first_erasure: Vec<_> = first.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
        let second_erasure: Vec<_> = second.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
        assert_eq!(first_erasure, vec![("erasure", "backoff", 1), ("erasure", "capped", 1)]);
        assert_eq!(second_erasure, vec![("erasure", "backoff", 0), ("erasure", "capped", 0)]);
    }
}
