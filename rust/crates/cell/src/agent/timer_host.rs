use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

use rtdb_identity::Clock as _;
use rtdb_store::directory::{Db, Pool};
use rtdb_tx::external_source::SourceFactories;
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::runtime::HostClock};
use tokio_util::sync::CancellationToken;

use crate::{lifecycle::DueTimers, registers::{Registers, due::{DueKind, DueMarker}}};

use super::{AgentOptions, disposal::{DisposalRunner, drop_deadline_retained_through}, member::MemberPresence, residency::Residency};

const FAILURE_BUCKETS: [&str; 2] = ["backoff", "capped"];
pub const TIMER_FAILURE_SERIES: usize = DueKind::ALL.len() * FAILURE_BUCKETS.len();
static TIMER_FAILURES: [AtomicU64; TIMER_FAILURE_SERIES] = [const { AtomicU64::new(0) }; TIMER_FAILURE_SERIES];

pub(crate) fn record_timer_failure(kind: DueKind, attempt: u8) {
    let bucket = usize::from(attempt >= crate::registers::due::CAPPED_ATTEMPT);
    TIMER_FAILURES[kind as usize * FAILURE_BUCKETS.len() + bucket].fetch_add(1, Ordering::Relaxed);
}

pub fn timer_failure_totals() -> impl Iterator<Item = (&'static str, &'static str, u64)> {
    DueKind::ALL.into_iter().flat_map(|kind| FAILURE_BUCKETS.into_iter().map(move |phase| (kind, phase)))
        .zip(&TIMER_FAILURES)
        .map(|((kind, phase), total)| (kind.as_str(), phase, total.load(Ordering::Relaxed)))
}

#[derive(Clone, Copy)]
enum HeadRepair { Publication, Summary }

impl HeadRepair {
    fn ranges(self, prefix: &str, previous: &str, current: &str) -> Vec<(Option<String>, Option<String>)> {
        if previous == current { return vec![(None, None)]; }
        let bound = |point: &str| match self {
            // Both bounds sort after the point's marks, so the clockwise end is included.
            Self::Publication => Some(format!("{prefix}{point}0")),
            Self::Summary => Some(format!("{prefix}{}g", point.get(..2)?)),
        };
        let (Some(start), Some(end)) = (bound(previous), bound(current)) else { return Vec::new(); };
        if previous > current {
            vec![(Some(start), None), (None, Some(end))]
        } else if start < end {
            vec![(Some(start), Some(end))]
        } else {
            Vec::new()
        }
    }
}

pub struct TimerHost {
    clock: &'static dyn HostClock,
    presence: Arc<MemberPresence>,
    residency: Arc<Residency>,
    disposal: Arc<DisposalRunner>,
    runner: DueTimers,
    timer_dialer: crate::peer::Dialer,
    sources: SourceFactories,
    every: Duration,
    audit_every: Duration,
    exit: CancellationToken,
}

impl TimerHost {
    pub(super) fn new(
        clock: &'static dyn HostClock, presence: Arc<MemberPresence>, residency: Arc<Residency>,
        disposal: Arc<DisposalRunner>, sources: SourceFactories, retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>,
        options: &AgentOptions, exit: CancellationToken, timer_dialer: crate::peer::Dialer,
    ) -> Self {
        let cell = residency.cell();
        let control = crate::control::ControlDisposal {
            registers: cell.registers().clone(), dialer: timer_dialer.clone(), clock,
        };
        let runner = cell.due_timers_as(presence.key(), 64, retries, Some(control));
        Self {
            clock, presence, residency, disposal, runner, timer_dialer, sources, exit,
            every: options.timers_every,
            audit_every: options.collection_every,
        }
    }

    pub fn runner(&self) -> &DueTimers { &self.runner }

    pub(super) async fn run(&self, cancellation: CancellationToken) {
        tokio::join!(
            self.runner.run(self.every, self.clock, self.presence.membership(), &self.timer_dialer, cancellation.clone()),
            self.restore_drop_timers(cancellation.clone()),
            self.run_writer_tick(cancellation.clone()),
            self.run_head_repair(cancellation.clone(), HeadRepair::Publication),
            self.run_head_repair(cancellation.clone(), HeadRepair::Summary),
            self.run_head_merges(cancellation.clone()),
            self.run_audit(cancellation.clone()),
            crate::source_watch::run(
                self.runner.registers.clone(), self.residency.cell().cell().clone(), self.runner.pool.clone(), self.runner.me.clone(),
                self.sources.clone(), self.clock, &self.runner.log, self.presence.membership(), cancellation,
            ),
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

    async fn run_head_repair(&self, cancellation: CancellationToken, repair: HeadRepair) {
        use rtdb_log::head_feed::{repair_prefix, summary_repair_prefix};

        let Some(feed) = self.residency.cell().head_feed() else { return; };
        let objects = self.runner.registers.shared().objects();
        let scope = &self.runner.log.scope;
        let prefix = match repair {
            HeadRepair::Publication => repair_prefix(&scope.pool),
            HeadRepair::Summary => summary_repair_prefix(&scope.pool),
        };
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tick.tick() => {}
            }
            let Some(members) = self.presence.membership().pool(&self.runner.pool) else { continue; };
            let now = self.clock.unix_millis();
            let Some((previous, current)) = members.head_repair_interval(self.presence.node(), now) else { continue; };
            let ranges = repair.ranges(&prefix, previous, current);
            let sweep = futures::future::join_all(ranges.into_iter().map(|(mut after, end)| {
                let prefix = &prefix;
                let objects = &objects;
                let feed = &feed;
                async move {
                    const PAGE: usize = 64;
                    loop {
                        let mut keys = match objects.list(prefix, after.as_deref(), PAGE).await {
                            Ok(keys) => keys,
                            Err(error) => {
                                tracing::warn!(code = %error.code, %prefix, "Could not list pending head feed work");
                                return;
                            }
                        };
                        if let Some(end) = &end {
                            keys.truncate(keys.partition_point(|key| key < end));
                        }
                        if keys.is_empty() { return; }
                        let result = match repair {
                            HeadRepair::Publication => {
                                let second = u64::try_from(self.clock.unix_millis() / 1000).unwrap_or_default();
                                feed.repair(scope, &keys, second).await
                            }
                            HeadRepair::Summary => feed.repair_summary(&scope.pool, &keys).await,
                        };
                        if let Err(error) = result {
                            tracing::warn!(?error, %prefix, "Could not repair pending head feed work");
                        }
                        if keys.len() < PAGE { return; }
                        after = keys.pop();
                    }
                }
            }));
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = sweep => {}
            }
        }
    }

    async fn run_head_merges(&self, cancellation: CancellationToken) {
        let Some(feed) = self.residency.cell().head_feed() else { return; };
        let pool = &self.runner.log.scope.pool;
        let prefix = rtdb_log::head_feed::merge_repair_prefix(pool);
        let objects = self.runner.registers.shared().objects();
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tick.tick() => {}
            }
            let Some(members) = self.presence.membership().pool(&self.runner.pool) else { continue; };
            let millis = self.clock.unix_millis();
            if !members.ranks_first(self.presence.node(), &prefix, millis) { continue; }
            let mut after = None::<String>;
            loop {
                let batch = async {
                    let keys = objects.list(&prefix, after.as_deref(), 256).await?;
                    if let Err(error) = feed.repair_merges(pool, &keys, u64::try_from(millis / 1000).unwrap_or_default()).await {
                        tracing::warn!(?error, %prefix, "Could not finish head feed maintenance");
                    }
                    Ok::<_, Anomaly>(keys.into_iter().nth(255))
                };
                match tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = self.exit.cancelled() => return,
                    result = batch => result,
                } {
                    Ok(Some(last)) => after = Some(last),
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(code = %error.code, %prefix, "Could not list head feed maintenance work");
                        break;
                    }
                }
            }
        }
    }

    /// Restores timers for drop records left by nodes that cleared the timer as soon as the files went.
    async fn restore_drop_timers(&self, cancellation: CancellationToken) {
        let mut after = None;
        loop {
            let restored = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                result = restore_drop_timer_page(&self.runner.registers, &self.runner.pool, self.runner.me.node.as_str(), after, 64) => result,
            };
            match restored {
                Ok(Some(last)) => after = Some(last),
                Ok(None) => return,
                Err(error) => tracing::warn!(code = %error.code, "Could not restore a page of drop timers; retrying"),
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(self.every) => {}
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

async fn restore_drop_timer_page(
    registers: &Registers, pool: &Pool, node: &str, after: Option<Db>, limit: usize,
) -> Result<Option<Db>> {
    let drops = registers.shared().drops();
    let ids = drops.drop_ids(pool, after, limit).await?;
    for &db in &ids {
        let Some(record) = drops.dropped(pool, db).await? else { continue };
        let at = drop_deadline_retained_through(record).div_euclid(1_000) + 1;
        let marker = DueMarker::of_db(pool.clone(), at, DueKind::Dispose, db);
        registers.timers().arm(&marker, node).await?;
    }
    Ok(ids.last().copied().filter(|_| ids.len() == limit))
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

    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::directory::{Db, Pool, registers::{dropped::DropRecord}};
    use crate::registers::{Registers, due::DueKind};
    use rtdb_log::{SignedTime, WitnessSource};
    use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

    use crate::agent::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use super::restore_drop_timer_page;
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
        let retire = crate::registers::due::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        assert_eq!(collect_drop_record(&registers, &pool, db, next, &Witness(Some(Timestamp(retain_through + 1)))).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert!(registers.timers().armed(&retire).await.unwrap());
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
    use rtdb_store::directory::{Millis, Pool};
    use crate::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_identity::{Clock as _, SystemClock};
    use rtdb_log::PoolLog;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn head_repair_ranges_assign_each_shard_point_to_its_clockwise_node() {
        let prefix = "headfeed-pending/pool/v2/";
        let watches = [
            HeadRepair::Publication.ranges(prefix, "edffffffffffffff", "1fffffffffffffff"),
            HeadRepair::Publication.ranges(prefix, "1fffffffffffffff", "edffffffffffffff"),
        ];
        for (point, owner) in [
            ("0000000000000000", 0), ("1fffffffffffffff", 0),
            ("2000000000000000", 1), ("edffffffffffffff", 1),
            ("ee00000000000000", 0), ("ffffffffffffffff", 0),
        ] {
            let key = format!("{prefix}{point}/intent");
            let owners = watches.iter().enumerate().filter(|(_, intervals)| intervals.iter().any(|(start, end)| {
                start.as_ref().is_none_or(|start| start < &key) && end.as_ref().is_none_or(|end| &key < end)
            })).map(|(index, _)| index).collect::<Vec<_>>();
            assert_eq!(owners, [owner]);
        }
    }

    #[test]
    fn summary_repair_assigns_every_root_and_its_descendants_to_one_clockwise_node() {
        let prefix = "headfeed-summary/pool/pending/";
        let positions = [0x1f00_0000_0000_0000_u64, 0x1fff_ffff_ffff_ffff, 0xee00_0000_0000_0000];
        let nodes = positions.map(|point| format!("{point:016x}"));
        let repair = HeadRepair::Summary;
        let watches = [
            repair.ranges(prefix, &nodes[2], &nodes[0]),
            repair.ranges(prefix, &nodes[0], &nodes[1]),
            repair.ranges(prefix, &nodes[1], &nodes[2]),
        ];
        assert!(watches[1].is_empty());
        assert_eq!(repair.ranges(prefix, &nodes[0], &nodes[0]), [(None, None)]);
        for root in 0..=u8::MAX {
            let owner = positions.iter().position(|&point| point >= (u64::from(root) << 56)).unwrap_or(0);
            for shard_suffix in ["", "0", "101"] {
                let key = format!("{prefix}{root:02x}{shard_suffix}/00000000000000000001");
                let owners = watches.iter().enumerate().filter(|(_, intervals)| intervals.iter().any(|(start, end)| {
                    start.as_ref().is_none_or(|start| start < &key) && end.as_ref().is_none_or(|end| &key < end)
                })).map(|(index, _)| index).collect::<Vec<_>>();
                assert_eq!(owners, [owner]);
            }
        }
    }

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

    #[tokio::test(start_paused = true)]
    async fn owned_timer_shard_fires_rebuilt_and_new_deadlines_between_repairs() {
        struct Clock(tokio::time::Instant);

        impl HostClock for Clock {
            fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
            fn steady_now(&self) -> std::time::Instant { self.runtime_now() }
            fn wall_now(&self) -> std::time::SystemTime {
                std::time::UNIX_EPOCH + self.0.elapsed()
            }
        }

        use crate::membership::Membership;
        use crate::registers::member::{MemberRecord, MemberRole, MembershipSnapshot};

        let clock = Box::leak(Box::new(Clock(tokio::time::Instant::now())));
        let store = Arc::new(MemoryStore::default());
        let registers = Registers::new(store.clone());
        let pool = Pool::new("pool");
        let me = crate::rank::uncached("runner");
        let membership = Arc::new(Membership::default());
        let record = MemberRecord {
            role: MemberRole::Node, zone: "zone".into(), addr: "localhost:1".into(), key_digest: "aa".into(),
            peer_cache: None, cache: None, reads_up_to: 1, draining: false, utilization: 0.0, expires_at: 20_000,
        };
        registers.members().put_snapshot(&pool, None, &MembershipSnapshot {
            refresh_by: 20_000, members: vec![(me.clone(), record)],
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
            requests: requests.clone(), awake: Duration::from_secs(300), batch: 64,
        };
        let clock: &'static dyn HostClock = clock;
        let worker = tokio::spawn(async move { runner.own_shards(Duration::from_secs(5), clock, &membership).await });
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;

        let mut relay = writer.timer_notices().outbound().unwrap();
        timers.arm(&armed, "writer").await.unwrap();
        timers.arm(&cancelled, "writer").await.unwrap();
        timers.clear(&cancelled).await.unwrap();
        for _ in 0..3 {
            let (work, armed) = relay.try_recv().unwrap();
            registers.receive_timer_notice(&pool, &work.key(), armed).unwrap();
        }
        tokio::time::advance(Duration::from_millis(78)).await;
        assert!(requests.erased.lock().is_empty());
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db()]);
        tokio::time::advance(Duration::from_millis(70)).await;
        tokio::task::yield_now().await;
        assert_eq!(requests.erased.lock().iter().map(|(db, _)| Some(*db)).collect::<Vec<_>>(), [armed.db(), recovered.db()]);
        worker.abort();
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
            requests: Arc::new(ErasesOnly::default()), awake: Duration::from_secs(300), batch: 1,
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
        let runner = DueTimers {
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
        let due = SystemClock.unix_millis();
        let set = ObligationSet { through: 3, obligations: vec![Obligation { at: Timestamp(due * 1_000), reason: ObligationReason::Erase }] };
        TimerSink::new(registers.clone(), pool.clone(), "writer").arm(db.0, &set).await.expect("armed with the erase");
        let requests = Arc::new(AlwaysUnfinished::default());
        let runner = DueTimers {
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
                let retry = crate::agent::disposal::disposal_retry(step, SystemClock.unix_millis());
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
        let runner = DueTimers {
            registers: registers.clone(), pool: p.clone(), me: crate::rank::uncached("x"), log: x.log.clone(),
            requests: Arc::clone(&requests) as Arc<dyn Requests>, awake: Duration::from_secs(300), batch: 64,
        };
        let prefix = armed[0].prefix();

        let first = SystemClock.unix_millis();
        assert_eq!(runner.pass_prefix(prefix.clone(), first).await.unwrap(), 1, "the deferral settles the marker that fired");
        let retry = dispose(&registers).await;
        assert_eq!(retry.len(), 1, "and arms the next one");
        assert!((first + crate::agent::disposal::DISPOSAL_RETRY_MS..=SystemClock.unix_millis() + crate::agent::disposal::DISPOSAL_RETRY_MS).contains(&retry[0].at),
            "thirty seconds on: {} after {first}", retry[0].at);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at - 1).await.unwrap(), 0, "not before then");

        requests.discharged.store(true, Ordering::SeqCst);
        assert_eq!(runner.pass_prefix(retry[0].prefix(), retry[0].at).await.unwrap(), 1, "it fires again then");
        assert_eq!(*requests.disposed.lock(), vec![db], "and, the destroy discharged, the disposal goes ahead");
        assert!(dispose(&registers).await.is_empty(), "with no marker left");
    }
}
