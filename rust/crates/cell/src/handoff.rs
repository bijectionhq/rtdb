//! A pre-warmed handoff of a writer within a pool: the target stages the database's prefix while the source serves, and
//! activates it once the source is fenced. No process runs it: only the tests here drive its phases.

#[path = "handoff_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handoff_step;
use handoff_step as step;

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use bijection_effects::Monotonic;
use parking_lot::Mutex;
use rtdb_cell_registers::{pool_logs::ScopedLog, records::ControlRecords};
use rtdb_log::{Generation, RtdbLog, State, StorageRefusal, Writer};
use rtdb_store::register::{Cell, Db};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{DatabaseOpener, Opened, Role, SeatGrant, WriterHandle};
use tokio_util::sync::CancellationToken;

use crate::{head_evidence::observe, tenure};

/// Default maximum batch lag `ε` allowed before Target Node B signals `PreWarmReady`.
pub const DEFAULT_PREWARM_MAX_LAG_BATCHES: u64 = 8;
/// Default maximum lag duration target `ε_t` for Phase-1 convergence.
pub const DEFAULT_PREWARM_MAX_LAG_DURATION: Duration = Duration::from_millis(5);
/// Default maximum wall time Phase 1 may spend hydrating and catching up before aborting cleanly.
pub const DEFAULT_PREWARM_TIMEOUT: Duration = Duration::from_secs(15);
/// Default poll pause between incremental Phase-1 tail catch-up passes while Node A is actively committing.
pub const DEFAULT_PREWARM_POLL_INTERVAL: Duration = Duration::from_millis(2);

/// Convergence and timeout parameters for Phase 1 of a two-phase [`PreWarmedHandoff`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreWarmConfig {
    /// Maximum number of committed batches Target Node B may still lag behind the live head (`ε`)
    /// before declaring [`PreWarmReady`].
    pub max_lag_batches: u64,
    /// Target maximum time lag behind head once within `max_lag_batches`.
    pub max_lag_duration: Duration,
    /// Maximum wall time Phase 1 may spend hydrating and catching up before aborting without touching Node A.
    pub timeout: Duration,
    /// Pause between incremental catch-up passes while Node A continues committing batches.
    pub poll_interval: Duration,
}

impl Default for PreWarmConfig {
    fn default() -> Self {
        Self {
            max_lag_batches: DEFAULT_PREWARM_MAX_LAG_BATCHES,
            max_lag_duration: DEFAULT_PREWARM_MAX_LAG_DURATION,
            timeout: DEFAULT_PREWARM_TIMEOUT,
            poll_interval: DEFAULT_PREWARM_POLL_INTERVAL,
        }
    }
}

/// Phase-1 completion evidence from Target Node B: the cold root is hydrated and its read-only tail follower
/// has caught up to `through` within `head - ε` while Source Node A continued serving writes with zero downtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreWarmReady {
    pub db_id: DatabaseId,
    /// The revision of the standing that seated the source.
    pub version: u64,
    /// Writer epoch of the Phase-1 source tenure observed when pre-warm started.
    pub predecessor_epoch: u64,
    pub through: Lsn,
    pub head_at_ready: Lsn,
    pub lag_batches: u64,
    pub elapsed: Duration,
}

impl PreWarmReady {
    /// Whether `other` describes the exact same `(db_id, version, predecessor_epoch)` origin.
    pub fn matches_origin(&self, other: &Self) -> bool {
        step::origin(
            self.db_id == other.db_id,
            step::same_head(self.version, self.predecessor_epoch, other.version, other.predecessor_epoch),
        )
    }
}

/// Why Phase 1 of [`PreWarmedHandoff`] aborted before Phase 2 cutover.
///
/// In every abort variant Source Node A was never fenced or paused and continues serving writes undisturbed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreWarmAbort {
    Cancelled,
    TimedOut { through: Lsn, head: Lsn },
    NotHot,
    HeadMoved { expected: u64, observed: u64 },
    Failed(Anomaly),
}

impl PreWarmAbort {
    /// Converts a Phase-1 abort into a typed RTDB anomaly without fencing Source Node A.
    pub fn into_anomaly(self, db_id: DatabaseId) -> Anomaly {
        match self {
            Self::Cancelled => Anomaly::from_code(
                rtdb_cell_registers::errors::TAKEOVER,
                format!("Pre-warm for {db_id} was cancelled; source writer continues undisturbed"),
            ),
            Self::TimedOut { through, head } => Anomaly::from_code(
                rtdb_cell_registers::errors::TAKEOVER,
                format!("Pre-warm for {db_id} timed out at LSN {} behind head {}; source writer continues undisturbed", through.0, head.0),
            ),
            Self::NotHot => Anomaly::from_code(
                rtdb_cell_registers::errors::TAKEOVER,
                format!("Pre-warm for {db_id} found no active Hot writer head"),
            ),
            Self::HeadMoved { expected, observed } => Anomaly::from_code(
                rtdb_log::errors::HEAD_MOVED,
                format!("The standing of {db_id} moved during its pre-warm: expected revision {expected}, observed {observed}"),
            ),
            Self::Failed(error) => error,
        }
    }
}

/// End-to-end report of a completed two-phase [`PreWarmedHandoff`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CutoverReport {
    pub db_id: DatabaseId,
    pub prewarmed_through: Lsn,
    pub parked_cut: Lsn,
    pub delta_batches: u64,
    pub predecessor_epoch: u64,
    pub successor_epoch: WriterEpoch,
    pub phase1_duration: Duration,
    pub phase2_cutover_duration: Duration,
}

/// Only tests stage one: no process runs a pre-warmed handoff.
///
/// Phase-1 staged read-only seat on Target Node B (Passive Object).
///
/// Holds a read-only [`WriterHandle`] whose cold root is already hydrated and whose log prefix is caught up to
/// [`PreWarmReady::through`]. It holds no writer capability and refuses all writes until Phase 2 supplies the [`Writer`] that
/// took the log over from the source.
pub struct PreWarmedSeat {
    handle: Arc<WriterHandle>,
    ready: PreWarmReady,
    log: Arc<dyn RtdbLog>,
    clock: Arc<dyn Monotonic>,
}

impl PreWarmedSeat {
    pub fn ready(&self) -> PreWarmReady { self.ready }
    pub fn through(&self) -> Lsn { self.ready.through }
    pub fn handle(&self) -> &Arc<WriterHandle> { &self.handle }

    /// Always `false` while staged in Phase 1: Target Node B never accepts writes before Phase 2 fencing.
    pub fn is_writer(&self) -> bool {
        matches!(self.handle.status().role, Role::Writer(_))
    }

    /// Phase 2 activation: promotes the handle on the hold of `writer`, which took the log over after the source did its last
    /// commit. The reported delta is what the source committed above the staged cut. Branch verification can require rehydrating a
    /// larger prefix.
    ///
    /// The caller records the writer as seated before the handle serves anybody. Until then the record still names the source.
    pub async fn activate_after_fence(
        self,
        writer: Writer,
        grant: SeatGrant,
    ) -> Result<(Arc<WriterHandle>, Opened, CutoverReport)> {
        let clock = Arc::clone(&self.clock);
        let cutover_started = clock.now();
        let activated = self.activate_writer(writer, grant).await;
        let (parked_cut, opened) = match activated {
            Ok(activated) => activated,
            Err(error) => {
                let _ = self.handle.shutdown().await;
                return Err(error);
            }
        };
        let report = CutoverReport {
            db_id: self.ready.db_id,
            prewarmed_through: self.ready.through,
            parked_cut,
            delta_batches: parked_cut.0 - self.ready.through.0,
            predecessor_epoch: self.ready.predecessor_epoch,
            successor_epoch: opened.generation.epoch(),
            phase1_duration: self.ready.elapsed,
            phase2_cutover_duration: clock.now() - cutover_started,
        };
        Ok((self.handle, opened, report))
    }

    async fn require_successor(&self, generation: Generation) -> Result<()> {
        let writing = match self.log.state(self.ready.db_id).await.map_err(StorageRefusal::anomaly)? {
            Some(State::Writing(current)) => Some(current.segment().0),
            _ => None,
        };
        if step::successor_writing(writing, generation.segment().0) {
            Ok(())
        } else {
            Err(StorageRefusal::Fenced.anomaly())
        }
    }

    /// Sample the predecessor's end on the staged pool before opening can append a boundary.
    async fn fenced_cut(&self, writer: &Writer) -> Result<Lsn> {
        let refused = |why: String| Anomaly::from_code(
            rtdb_cell_registers::errors::TAKEOVER, format!("Refused pre-warmed writer activation for {}: {why}", self.ready.db_id),
        );
        if writer.database() != self.ready.db_id {
            return Err(refused(format!("the writer holds the log of {}", writer.database())));
        }
        let (won, predecessor) = (writer.generation().epoch().0, self.ready.predecessor_epoch);
        if !tenure::succeeds(predecessor, Some(won)) {
            return Err(refused(format!("successor epoch {won} is not above predecessor epoch {predecessor}")));
        }
        self.require_successor(writer.generation()).await?;
        let end = self.log.tip(self.ready.db_id).await.map_err(StorageRefusal::anomaly)?;
        if !step::contains_prefix(end.0, self.ready.through.0) {
            return Err(refused(format!("the log ends at {}, below the staged prefix {}", end.0, self.ready.through.0)));
        }
        Ok(end)
    }

    async fn activate_writer(&self, writer: Writer, grant: SeatGrant) -> Result<(Lsn, Opened)> {
        let parked_cut = self.fenced_cut(&writer).await?;
        let opened = self.handle.open_writer_with_grant(writer, grant).await?;
        self.require_successor(opened.generation).await?;
        let epoch = opened.generation.epoch();
        let status = self.handle.status();
        if !step::keeps_fenced_cut(
            opened.found.0, parked_cut.0, status.role == Role::Writer(epoch), status.occupancy.holds(epoch.0),
            self.handle.watch_applied().position().0,
        ) {
            return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::TAKEOVER,
                format!("Pre-warmed activation did not retain epoch {} through the fenced cut", epoch.0),
            ));
        }
        Ok((parked_cut, opened))
    }
}

/// Target Node B's Phase-1 pre-warm engine over the cell's records, its pool's log and its database opener (Passive Object).
#[derive(Clone)]
pub struct LocalPreWarmTarget {
    records: ControlRecords,
    cell: Cell,
    log: ScopedLog,
    opener: DatabaseOpener,
}

impl LocalPreWarmTarget {
    pub fn new(records: ControlRecords, cell: Cell, log: ScopedLog, opener: DatabaseOpener) -> Self {
        Self { records, cell, log, opener }
    }

    /// Phase 1: hydrates the cold root and tails `db_id`'s live log in read-only mode until
    /// `head - through <= config.max_lag_batches`, with zero write interruption on Source Node A.
    pub async fn pre_warm_seat(
        &self,
        db_id: DatabaseId,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> std::result::Result<PreWarmedSeat, PreWarmAbort> {
        let clock = Arc::clone(&self.opener.settings().monotonic);
        let started = clock.now();
        step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;
        let db = Db(db_id.uuid());
        let observed = observe(&self.records, &self.cell, &self.log, db).await.map_err(PreWarmAbort::Failed)?;
        if observed.left() { return Err(PreWarmAbort::Failed(StorageRefusal::NotFound.anomaly())); }
        observed.standing.require_unquarantined(db).map_err(PreWarmAbort::Failed)?;
        if observed.writer().is_none() { return Err(PreWarmAbort::NotHot); }
        let (expected_version, predecessor_epoch) = (observed.version(), observed.writer_epoch());
        step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;

        let handle = Arc::new(self.opener.latest_reader(db.0).await.map_err(PreWarmAbort::Failed)?);
        debug_assert_eq!(handle.status().role, Role::Follower);

        let result: std::result::Result<PreWarmReady, PreWarmAbort> = async {
            loop {
                step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;
                let current = observe(&self.records, &self.cell, &self.log, db).await.map_err(PreWarmAbort::Failed)?;
                let unchanged = step::same_head(current.version(), current.writer_epoch(), expected_version, predecessor_epoch);
                match step::observation(!current.left(), unchanged) {
                    None => return Err(PreWarmAbort::Failed(StorageRefusal::NotFound.anomaly())),
                    Some(false) => return Err(PreWarmAbort::HeadMoved {
                        expected: expected_version,
                        observed: current.version(),
                    }),
                    Some(true) => {}
                }
                handle.refresh().await.map_err(PreWarmAbort::Failed)?;
                let through = handle.watch_applied().position();
                let live_head = current.position(&self.log).await.map_err(PreWarmAbort::Failed)?;
                let lag_batches = step::lag(live_head.0, through.0);
                if step::ready(lag_batches, config.max_lag_batches) {
                    return Ok(PreWarmReady {
                        db_id,
                        version: expected_version,
                        predecessor_epoch,
                        through,
                        head_at_ready: live_head,
                        lag_batches,
                        elapsed: clock.now() - started,
                    });
                }
                if step::expired((clock.now() - started).as_nanos(), config.timeout.as_nanos()) {
                    return Err(PreWarmAbort::TimedOut { through, head: live_head });
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(PreWarmAbort::Cancelled),
                    () = clock.sleep(config.poll_interval) => {}
                }
            }
        }
        .await;
        match result {
            Ok(ready) => Ok(PreWarmedSeat { handle, ready, log: Arc::clone(&self.log.log), clock }),
            Err(abort) => {
                let _ = handle.shutdown().await;
                Err(abort)
            }
        }
    }
}

/// Narrow port implemented by a target node (or peer client) to execute Phase 1 pre-warming before Node A fences.
#[async_trait::async_trait]
pub trait PreWarmPort: Send + Sync {
    async fn pre_warm(
        &self,
        db_id: DatabaseId,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> std::result::Result<PreWarmReady, PreWarmAbort>;
}

/// Only tests build one: no process runs a pre-warmed handoff.
///
/// Target-side staging host implementing [`PreWarmPort`]: stages read-only [`PreWarmedSeat`]s from Phase 1
/// until Phase 2 claims them for delta-only writer activation or discards them on abort.
pub struct PreWarmedTargetHost {
    target: LocalPreWarmTarget,
    staged: Mutex<BTreeMap<DatabaseId, PreWarmedSeat>>,
}

impl PreWarmedTargetHost {
    pub fn new(records: ControlRecords, cell: Cell, log: ScopedLog, opener: DatabaseOpener) -> Self {
        Self {
            target: LocalPreWarmTarget::new(records, cell, log, opener),
            staged: Mutex::new(BTreeMap::new()),
        }
    }

    /// Takes the staged Phase-1 read-only seat ONLY if it still matches `ready`'s exact
    /// `(db_id, version, predecessor_epoch)` origin, preventing stale callbacks
    /// from stealing a newer staged seat.
    pub fn take_staged_for(&self, ready: &PreWarmReady) -> Option<PreWarmedSeat> {
        let mut staged = self.staged.lock();
        if step::claim(staged.get(&ready.db_id).map(|seat| seat.ready.matches_origin(ready))) {
            staged.remove(&ready.db_id)
        } else {
            None
        }
    }

    /// Discards the staged read-only seat ONLY if it still matches `ready`'s exact origin,
    /// returning whether a matching staged seat was removed.
    pub fn discard_for(&self, ready: &PreWarmReady) -> bool {
        let mut staged = self.staged.lock();
        if step::claim(staged.get(&ready.db_id).map(|seat| seat.ready.matches_origin(ready))) {
            staged.remove(&ready.db_id);
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub fn staged_ready(&self, db_id: DatabaseId) -> Option<PreWarmReady> {
        self.staged.lock().get(&db_id).map(PreWarmedSeat::ready)
    }
}

#[async_trait::async_trait]
impl PreWarmPort for PreWarmedTargetHost {
    async fn pre_warm(
        &self,
        db_id: DatabaseId,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> std::result::Result<PreWarmReady, PreWarmAbort> {
        let seat = self.target.pre_warm_seat(db_id, config, cancel).await?;
        let ready = seat.ready();
        let replaced = self.staged.lock().insert(db_id, seat);
        if let Some(previous) = replaced {
            let _ = previous.handle.shutdown().await;
        }
        Ok(ready)
    }
}

/// Two-phase live ownership transfer orchestrator (Passive Object).
///
/// Runs Phase 1 (`target.pre_warm`) while Source Node A continues serving writes with zero downtime; only once
/// Target Node B reports [`PreWarmReady`] (and cancellation has not fired) does it invoke Phase 2 atomic cutover.
pub struct PreWarmedHandoff<'a> {
    config: PreWarmConfig,
    target: &'a dyn PreWarmPort,
}

impl<'a> PreWarmedHandoff<'a> {
    pub fn new(target: &'a dyn PreWarmPort, config: PreWarmConfig) -> Self {
        Self { config, target }
    }

    /// Executes Phase 1 pre-warm followed by Phase 2 atomic `cutover`.
    ///
    /// If Phase 1 fails, times out, or is cancelled, `cutover` is never called and Source Node A remains live.
    pub async fn execute<F, Fut>(
        &self,
        db_id: DatabaseId,
        cancel: CancellationToken,
        cutover: F,
    ) -> std::result::Result<CutoverReport, PreWarmAbort>
    where
        F: FnOnce(PreWarmReady) -> Fut,
        Fut: Future<Output = Result<CutoverReport>>,
    {
        let ready = self.target.pre_warm(db_id, self.config, cancel.clone()).await?;
        step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;
        cutover(ready).await.map_err(PreWarmAbort::Failed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bijection_effects::WallClock;
    use parking_lot::Mutex;
    use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
    use rtdb_cell_registers::records::{MemberRecord, MemberRole};
    use rtdb_identity::NodeIdentity;
    use rtdb_net::Network;
    use rtdb_store::register::{Cell, NodeId as MemberNode, Pool};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::test_support::cell_logs::CellLogs;
    use crate::peer::{Answer, Dialer, Handler, Request, Verdict, write_frame};

    const SEAL_WITHIN: Duration = Duration::from_secs(30);

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Request>>);

    #[async_trait::async_trait]
    impl Handler for Recorded {
        async fn handle(&self, request: Request, mut channel: rtdb_identity::network_caps::CellChannel) {
            self.0.lock().push(request);
            let _ = write_frame(&mut channel, &Answer::Verdict(Verdict::Accept { scope: rtdb_cell_registers::records::ServingScope {
                r#ref: rtdb_store::register::ScopeRef {
                    database_id: rtdb_store::register::Db(uuid::Uuid::nil()), writer_epoch: 8,
                },
                pool: rtdb_store::register::Pool::new("p"), cell: rtdb_store::register::Cell::new("c"),
            } })).await;
        }
    }

    async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>, wall: &dyn WallClock, id: u128) -> NodeIdentity {
        let subject = rtdb_identity_records::NodeSubject::member(
            rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(id)).unwrap(),
            rtdb_identity_records::PoolAddress::new("cell", "pool").unwrap(),
        );
        NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
    }

    fn member(identity: &NodeIdentity, addr: String, expires_at_millis: i64) -> MemberRecord {
        MemberRecord {
            node: MemberNode::new(identity.node().to_string()),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key().digest(),
                addr,
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }

    #[tokio::test]
    async fn handoff_and_maintenance_frames_require_the_selected_live_writer() {
        use crate::maintenance::{due_runner::MaintenanceWork, due_store::DueStore};

        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall.clone(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let (source, target, other) = (certified(&authority, wall.as_ref(), 1).await, certified(&authority, wall.as_ref(), 2).await, certified(&authority, wall.as_ref(), 3).await);
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(crate::peer::serve(listener, Arc::default(), network.monotonic().clone(), target.clone(), wall.clone(), recorded.clone(), cancellation.clone()));

        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let membership = Membership::default();
        let records = DueStore::in_memory().control_records();
        let now = rtdb_cell_registers::timing::wall_millis(wall.as_ref());
        let cutoff = now + 60_000;
        let good = member(&target, addr.clone(), cutoff + 60_000);
        let wrong = member(&other, addr, cutoff + 60_000);
        let wrong_node = wrong.node.clone();
        let db_id = DatabaseId::from_log_number(7);
        let requests = [
            Request::SealHandoff { db_id, handed: 1, last_writer: source.key().digest() },
            Request::Maintain { db: Db(db_id.uuid()), work: MaintenanceWork::Pass },
        ];
        membership.install_fixture(&pool, None, rtdb_cell_membership::membership::PoolView::published(&pool, 1, now, cutoff, vec![good.clone(), wrong]));
        let wrong = membership.resolve_named_writer(&records, &cell, &pool, &wrong_node, wall.as_ref(), &DispatchBudget::within(network.monotonic(), SEAL_WITHIN)).await.unwrap();
        let correct = membership.published_writer_peer(&cell, &pool, good.writer_key().unwrap(), now).unwrap();
        let dialer = Dialer::new(network.clone(), source.clone(), SEAL_WITHIN, wall).unwrap();
        let at_cutoff = rtdb_effects::manual::FixedWall::at_micros(cutoff * 1_000);
        let stale_dialer = Dialer::new(network, source, SEAL_WITHIN, at_cutoff).unwrap();
        let budget = &DispatchBudget::within(dialer.monotonic(), SEAL_WITHIN);

        for request in &requests {
            assert_eq!(dialer.request_writer_peer(&wrong, request, budget).await.unwrap_err().code, rtdb_cell_registers::errors::WRITER_MOVING);
            assert_eq!(stale_dialer.request_writer_peer(&correct, request, budget).await.unwrap_err().code, rtdb_cell_registers::errors::WRITER_MOVING);
        }
        assert!(recorded.0.lock().is_empty());
        for request in &requests {
            assert!(matches!(dialer.request_writer_peer(&correct, request, budget).await.unwrap(), Answer::Verdict(Verdict::Accept { .. })));
        }
        assert_eq!(recorded.0.lock().as_slice(), requests.as_slice());

        cancellation.cancel();
        server.await.unwrap().unwrap();
    }

    fn put_row(id: i64) -> rtdb_tx::transact::GuardedWrite {
        use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
        GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            otherwise: Effects::default(),
            requires: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", "live_takeover"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    cells: [("v".into(), TxCell::Value(Value::Utf8(format!("v{id}"))))].into(),
                }],
                if_absent: false,
            }
            .into(),
        }
    }

    fn target(cell: &crate::test_support::hosted_cell::HostedCell) -> LocalPreWarmTarget {
        LocalPreWarmTarget::new(cell.records(), CellLogs::cell(), cell.logs().observer_pool(), cell.storage().clone())
    }

    fn target_host(cell: &crate::test_support::hosted_cell::HostedCell) -> PreWarmedTargetHost {
        PreWarmedTargetHost::new(cell.records(), CellLogs::cell(), cell.logs().observer_pool(), cell.storage().clone())
    }

    /// The hold of node 2 on the log of `db_id`, which it took over from the writer before it.
    async fn taken(cell: &crate::test_support::hosted_cell::HostedCell, db_id: DatabaseId) -> Writer {
        cell.logs().pool_log(2).log.open_writer(db_id).await.unwrap()
    }

    #[tokio::test]
    async fn prewarmed_handoff_catches_up_while_source_serves_and_replays_only_delta_on_cutover() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x701);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        for row in 1..=6 {
            writer_a.transact(put_row(row)).await.unwrap();
        }

        // Phase 1: Target Node B hydrates cold root and catches up to head - ε while Node A keeps serving.
        let target_b = target_host(&cell);
        let cancel = CancellationToken::new();
        let config = PreWarmConfig::default();
        let handoff = PreWarmedHandoff::new(&target_b, config);

        let report = handoff
            .execute(db_id, cancel, |ready| {
                let target_b = &target_b;
                let cell = &cell;
                let writer_a = &writer_a;
                async move {
                    assert!(ready.lag_batches <= config.max_lag_batches);
                    assert!(ready.through.0 >= 6);

                    // Strict safety: staged seat on Node B is strictly read-only and refuses writes before fencing!
                    let staged = target_b.take_staged_for(&ready).expect("Phase 1 staged the warm seat");
                    assert!(!staged.is_writer());
                    assert!(staged.handle().transact(put_row(99)).await.is_err());

                    // Source Node A is STILL live and serves 2 more writes cleanly before cutover!
                    writer_a.transact(put_row(7)).await.unwrap();
                    writer_a.transact(put_row(8)).await.unwrap();
                    let parked_cut = writer_a.watch_applied().position();
                    let delta = parked_cut.0 - ready.through.0;
                    assert!((2..=4).contains(&delta), "expected small cutover delta (2-4 records), got {delta}");

                    // Phase 2: Node B takes the log over from Node A and activates its pre-warmed seat, replaying ONLY the
                    // 2-batch delta (through..parked_cut].
                    writer_a.withdraw().await?;
                    let prior = cell.logs().standing(id).await?;
                    let hold = taken(cell, db_id).await;
                    let (writer_b, opened, report) = staged
                        .activate_after_fence(hold, SeatGrant::Serving { retired_through: 0 })
                        .await?;
                    cell.logs().record_writer(2, &prior, &opened).await?;

                    assert_eq!(report.parked_cut, parked_cut);
                    assert_eq!(report.delta_batches, delta);
                    // Node B now owns the successor epoch (at parked_cut + optional claim boundary cut)
                    // and serves new writes immediately.
                    let head_after_open = writer_b.watch_applied().position();
                    assert!(
                        head_after_open >= parked_cut && head_after_open.0 <= parked_cut.0 + 1,
                        "expected successor head at parked_cut ({parked_cut:?}) or +1 boundary cut, got {head_after_open:?}"
                    );
                    writer_b.transact(put_row(9)).await?;
                    assert!(writer_b.watch_applied().position() > head_after_open);
                    Ok(report)
                }
            })
            .await
            .unwrap();

        assert_eq!(report.db_id, db_id);
        assert_eq!(report.delta_batches, report.parked_cut.0 - report.prewarmed_through.0);
        assert!((2..=4).contains(&report.delta_batches));
        assert!(report.successor_epoch.0 > report.predecessor_epoch);
    }

    #[tokio::test]
    async fn prewarmed_handoff_abort_or_cancellation_leaves_source_serving_undisturbed() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        struct FailingPreWarm;
        #[async_trait::async_trait]
        impl PreWarmPort for FailingPreWarm {
            async fn pre_warm(
                &self,
                _: DatabaseId,
                _: PreWarmConfig,
                _: CancellationToken,
            ) -> std::result::Result<PreWarmReady, PreWarmAbort> {
                Err(PreWarmAbort::Failed(Anomaly::from_code(
                    rtdb_cell_registers::errors::TAKEOVER,
                    "target unavailable during phase 1",
                )))
            }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x702);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();
        let initial_role = writer_a.status().role;

        // 1. Cancellation during Phase 1 never touches Phase 2 or interrupts Node A.
        let target_b = target_host(&cell);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let cutover_called = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cutover_called);
        let abort = PreWarmedHandoff::new(&target_b, PreWarmConfig::default())
            .execute(db_id, cancelled, |_| async move {
                flag.store(true, Ordering::SeqCst);
                unreachable!("Phase 2 must not run after Phase 1 cancellation")
            })
            .await
            .unwrap_err();
        assert_eq!(abort, PreWarmAbort::Cancelled);
        assert!(!cutover_called.load(Ordering::SeqCst));
        assert!(target_b.staged_ready(db_id).is_none());

        // 2. Target failure during Phase 1 also leaves Node A serving undisturbed.
        let fail_abort = PreWarmedHandoff::new(&FailingPreWarm, PreWarmConfig::default())
            .execute(db_id, CancellationToken::new(), |_| async move {
                unreachable!("Phase 2 must not run after Phase 1 failure")
            })
            .await
            .unwrap_err();
        assert!(matches!(fail_abort, PreWarmAbort::Failed(_)));

        // Node A still holds its exact writer epoch and commits new writes with 0 ms downtime!
        assert_eq!(writer_a.status().role, initial_role);
        writer_a.transact(put_row(2)).await.unwrap();
        assert!(writer_a.watch_applied().position().0 >= 2);
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_a_superseded_writer_before_sampling_the_cut() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x712);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();
        let seat = target(&cell).pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new()).await.unwrap();
        let displaced = taken(&cell, db_id).await;
        let current = cell.logs().pool_log(1).log.open_writer(db_id).await.unwrap();

        assert_eq!(seat.fenced_cut(&displaced).await.unwrap_err().code, StorageRefusal::Fenced.anomaly().code);
        seat.require_successor(current.generation()).await.unwrap();
        seat.handle.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_a_log_that_ends_below_its_prefix() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x711);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = target(&cell);
        let mut seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let hold = taken(&cell, db_id).await;

        seat.ready.through = Lsn(cell.logs().committed(id).await.unwrap().0 + 1);
        let err = seat
            .activate_after_fence(hold, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("a regressed cut cannot be reported as zero lag");
        assert_eq!(err.code, rtdb_cell_registers::errors::TAKEOVER);
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_activation_for_another_database() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x704);
        let other = Uuid::from_u128(0x705);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        cell.create(other).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();
        let other_writer = cell.writer(other, 1).await;
        other_writer.transact(put_row(1)).await.unwrap();

        let target = target(&cell);
        let seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let hold = taken(&cell, DatabaseId::from(other)).await;

        let err = seat
            .activate_after_fence(hold, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("activation must refuse the writer of another database");
        assert_eq!(err.code, rtdb_cell_registers::errors::TAKEOVER);
    }

    #[tokio::test]
    async fn prewarmed_target_host_origin_checks_reject_stale_take_and_discard_callbacks() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x706);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = target_host(&cell);
        let stale_ready = target
            .pre_warm(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();

        // Takeover to B advances the revision of the standing and the writer epoch; target stages a fresh pre-warm for B.
        let writer_b = cell.writer(id, 2).await;
        writer_b.transact(put_row(2)).await.unwrap();
        let fresh_ready = target
            .pre_warm(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        assert!(fresh_ready.predecessor_epoch > stale_ready.predecessor_epoch);
        assert_ne!(fresh_ready.version, stale_ready.version);

        // Stale callbacks referencing A's PreWarmReady must neither discard nor steal B's staged seat.
        assert!(!target.discard_for(&stale_ready));
        assert!(target.take_staged_for(&stale_ready).is_none());
        assert_eq!(target.staged_ready(db_id), Some(fresh_ready));

        // Only the exact matching origin claims the staged seat.
        let claimed = target.take_staged_for(&fresh_ready).expect("fresh origin claims staged seat");
        assert_eq!(claimed.ready(), fresh_ready);
        let _ = claimed.handle().shutdown().await;
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_a_writer_that_opened_no_later_than_its_source() {
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x707);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = target(&cell);
        let mut seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let hold = taken(&cell, db_id).await;

        let handle_probe = Arc::clone(seat.handle());
        seat.ready.predecessor_epoch = hold.generation().epoch().0;
        let err = seat
            .activate_after_fence(hold, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("an epoch that is not newer is refused before the writer opens");
        assert_eq!(err.code, rtdb_cell_registers::errors::TAKEOVER);
        assert!(!matches!(handle_probe.status().role, Role::Writer(_)));
    }
}
