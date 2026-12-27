//! The adapter handoff's placement. Storage's handoff on this node fences and withdraws the writer
//! (`SeatLifecycle::adapter_handoff`); this hook then asks the database's `rank` successor in the pool to seal over it
//! (`Request::SealHandoff`, `LifecycleActs::handoff`), so the adapter client never chooses where it lands.

#[path = "handoff_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handoff_step;
use handoff_step as step;

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use logkeeper_contract::{Head, HeadVersion, KeyDigest, Lsn, Predecessor, SegmentId};
use parking_lot::Mutex;
use rtdb_cell_records::standing::Standing;
use bijection_effects::WallClock;
use rtdb_history::admission::AdmittedSchemas;
use rtdb_identity::NodeIdentity;
use rtdb_log::{FreshProbe, PoolLog, log_error};
use rtdb_store::register::{Cell, Db, NodeId as MemberNode, Pool};
use rtdb_value::{
    coord::{DatabaseId, WriterEpoch},
    error::{Anomaly, ConflictKind, Kind, Result},
};
use rtdb_writer::{DatabaseOpener, Role, SeatGrant, WriterHandle, recovery::Won};
use tokio_util::sync::CancellationToken;

use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
use crate::lifecycle::tenure;
use crate::peer::{Answer, Dialer, Request, Verdict};

const SEAL_WITHIN: Duration = Duration::from_secs(30);

/// Default maximum batch lag `ε` allowed before Target Node B signals `PreWarmReady`.
pub const DEFAULT_PREWARM_MAX_LAG_BATCHES: u64 = 8;
/// Default maximum lag duration target `ε_t` for Phase-1 convergence.
pub const DEFAULT_PREWARM_MAX_LAG_DURATION: Duration = Duration::from_millis(5);
/// Default maximum wall time Phase 1 may spend hydrating and catching up before aborting cleanly.
pub const DEFAULT_PREWARM_TIMEOUT: Duration = Duration::from_secs(15);
/// Default poll pause between incremental Phase-1 tail catch-up passes while Node A is actively committing.
pub const DEFAULT_PREWARM_POLL_INTERVAL: Duration = Duration::from_millis(2);

/// Asks a handed-off database's `rank` successor in this node's pool to seal over it. If it does not, the next request or due
/// for the database wakes it, on this node or on another one.
pub struct HandToSuccessor {
    wall: Arc<dyn WallClock>,
    membership: Arc<Membership>,
    pool: Pool,
    member: MemberNode,
    dialer: Dialer,
}

impl HandToSuccessor {
    pub fn new(network: Arc<dyn rtdb_net::Network>, identity: &NodeIdentity, membership: Arc<Membership>, wall: Arc<dyn WallClock>) -> Result<Self> {
        Ok(Self {
            membership,
            pool: crate::peer::own_pool(&identity.scope())?,
            member: MemberNode::new(identity.node().to_string()),
            dialer: Dialer::new(network, identity.clone(), SEAL_WITHIN, Arc::clone(&wall))?,
            wall,
        })
    }

    /// `schemas` are those that the database has admitted, so its successor reads them.
    pub async fn handed_off(&self, database: [u8; 16], version: u64, last_writer: KeyDigest, schemas: &AdmittedSchemas) {
        let database = DatabaseId(database);
        if let Err(error) = self.seal_successor(database, version, last_writer, schemas).await {
            tracing::warn!(code = %error.code.name, "A handoff's successor did not seal over it; the next request wakes the database");
        }
    }

    async fn seal_successor(&self, db_id: DatabaseId, handed: u64, last_writer: KeyDigest, schemas: &AdmittedSchemas) -> Result<()> {
        let budget = &DispatchBudget::within(self.dialer.monotonic(), SEAL_WITHIN);
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let successor = self.membership.handoff_successor(&cell, &self.pool, &key, &self.member, now, Some(schemas))
            .ok_or_else(|| Anomaly::from_code(
                rtdb_cell_records::errors::HANDOFF_SUCCESSOR, "No other node of the pool that reads its schemas ranks for the database",
            ))?;
        let request = Request::SealHandoff { db_id, handed, last_writer };
        match self.dialer.request_writer_peer(&successor, &request, budget).await? {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            other => Err(Anomaly::from_code(rtdb_cell_records::errors::HANDOFF_SEAL, format!("{} did not seal over {db_id} ({other:?})", successor.addr()))),
        }
    }
}

impl std::fmt::Debug for HandToSuccessor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("HandToSuccessor").field("pool", &self.pool).field("member", &self.member).finish_non_exhaustive()
    }
}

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
    pub head_version: HeadVersion,
    /// Writer epoch of the Phase-1 source tenure observed when pre-warm started.
    pub predecessor_epoch: u64,
    pub segment: SegmentId,
    pub through: Lsn,
    pub head_at_ready: Lsn,
    pub lag_batches: u64,
    pub elapsed: Duration,
}

impl PreWarmReady {
    /// Whether `other` describes the exact same `(db_id, head_version, predecessor_epoch, segment)` origin.
    pub fn matches_origin(&self, other: &Self) -> bool {
        step::origin(
            step::same_log(self.db_id == other.db_id, self.segment.0, other.segment.0),
            step::same_head(self.head_version.0, self.predecessor_epoch, other.head_version.0, other.predecessor_epoch),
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
    HeadMoved { expected: HeadVersion, observed: HeadVersion },
    SegmentFenced,
    Failed(Anomaly),
}

impl PreWarmAbort {
    fn from_read(fenced: bool, error: Anomaly) -> Self {
        match step::failure(fenced, error) {
            Some(error) => Self::Failed(error),
            None => Self::SegmentFenced,
        }
    }

    /// Converts a Phase-1 abort into a typed RTDB anomaly without fencing Source Node A.
    pub fn into_anomaly(self, db_id: DatabaseId) -> Anomaly {
        match self {
            Self::Cancelled => Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!("Pre-warm for {db_id} was cancelled; source writer continues undisturbed"),
            ),
            Self::TimedOut { through, head } => Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!("Pre-warm for {db_id} timed out at LSN {} behind head {}; source writer continues undisturbed", through.0, head.0),
            ),
            Self::NotHot => Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!("Pre-warm for {db_id} found no active Hot writer head"),
            ),
            Self::HeadMoved { expected, observed } => Anomaly::from_code(
                rtdb_log::errors::HEAD_MOVED,
                format!("Head moved during pre-warm for {db_id}: expected {}, observed {}", expected.0, observed.0),
            ),
            Self::SegmentFenced => Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!("Source segment for {db_id} was fenced during pre-warm"),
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
    pub predecessor_version: HeadVersion,
    pub successor_epoch: WriterEpoch,
    pub phase1_duration: Duration,
    pub phase2_cutover_duration: Duration,
}

/// Only tests stage one: no process runs a pre-warmed handoff.
///
/// Phase-1 staged read-only seat on Target Node B (Passive Object).
///
/// Holds a read-only [`WriterHandle`] whose cold root is already hydrated and whose log prefix is caught up to
/// [`PreWarmReady::through`]. It holds no writer capability and refuses all writes until Phase 2 supplies a
/// fenced successor [`Won`] with a strictly newer writer epoch.
pub struct PreWarmedSeat {
    handle: Arc<WriterHandle>,
    ready: PreWarmReady,
    predecessor_epoch: u64,
}

impl PreWarmedSeat {
    pub fn ready(&self) -> PreWarmReady { self.ready }
    pub fn through(&self) -> Lsn { self.ready.through }
    pub fn handle(&self) -> &Arc<WriterHandle> { &self.handle }

    /// Always `false` while staged in Phase 1: Target Node B never accepts writes before Phase 2 fencing.
    pub fn is_writer(&self) -> bool {
        matches!(self.handle.status().role, Role::Writer(_))
    }

    /// Phase 2 activation: verifies that `won` carries a strictly newer fenced writer epoch than the Phase-1
    /// predecessor and promotes the handle. The reported delta is the fenced interval above the staged
    /// cut. Branch verification can require rehydrating a larger prefix.
    pub async fn activate_after_fence(
        self,
        won: Won,
        grant: SeatGrant,
    ) -> Result<(Arc<WriterHandle>, CutoverReport)> {
        let clock = Arc::clone(won.log.monotonic());
        let cutover_started = clock.now();
        if won.log.database() != self.ready.db_id.uuid() || won.segment().genesis.db != won.log.db {
            let _ = self.handle.shutdown().await;
            return Err(Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!(
                    "Refused pre-warmed writer activation for {}: won head belongs to database {}",
                    self.ready.db_id, won.log.database()
                ),
            ));
        }
        let installed = won.writer.installed_head();
        let installed_mismatch = installed.pool != won.log.db.pool
            || won.version != installed.version
            || !won.segment().consistent()
            || installed.value != Head::hot(won.segment().genesis.clone());
        if installed_mismatch
            || won.version.0 <= self.ready.head_version.0
            || won.version.0 <= self.predecessor_epoch
        {
            let _ = self.handle.shutdown().await;
            return Err(Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!(
                    "Refused pre-warmed writer activation for {}: successor epoch {} is not strictly above predecessor version {} / epoch {}",
                    self.ready.db_id, won.version.0, self.ready.head_version.0, self.predecessor_epoch
                ),
            ));
        }
        // The successor can append its own boundary during open. Only its installed
        // predecessor fence measures the interval attributable to the source.
        let parked_cut = match &won.segment().genesis.predecessor {
            Predecessor::Segment { id, end, .. } if *id == self.ready.segment && *end >= self.ready.through => *end,
            _ => {
                let _ = self.handle.shutdown().await;
                return Err(Anomaly::from_code(
                    rtdb_cell_records::errors::TAKEOVER,
                    "The installed predecessor does not fence the staged segment through its applied prefix",
                ));
            }
        };
        // Verify the observed head carries a strictly newer writer epoch on this segment BEFORE calling
        // `open_writer_with_grant` so a same-epoch roll cannot open or mutate state on the target handle.
        let observed = match won.log.observe_head().await {
            Ok(observed) => observed,
            Err(error) => {
                let _ = self.handle.shutdown().await;
                return Err(log_error(error));
            }
        };
        if !tenure::begins_after(
            self.predecessor_epoch, observed.opened_by(won.writer.as_ref()),
        ) {
            let _ = self.handle.shutdown().await;
            return Err(Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!(
                    "Refused pre-warmed writer activation for {}: observed epoch {} does not strictly exceed predecessor epoch {} on the won segment",
                    self.ready.db_id, observed.writer_epoch.0, self.predecessor_epoch
                ),
            ));
        }
        let successor_epoch = observed.writer_epoch;
        let log = won.log.clone();
        if let Err(error) = self.handle.open_writer_with_grant(won, grant).await {
            let _ = self.handle.shutdown().await;
            return Err(error);
        }
        let current = match log.observe_head().await {
            Ok(current) => current,
            Err(error) => {
                let _ = self.handle.shutdown().await;
                return Err(log_error(error));
            }
        };
        if let Err(error) = rtdb_log::checked_head(&log, &current.head.value) {
            let _ = self.handle.shutdown().await;
            return Err(error);
        }
        let status = self.handle.status();
        if status.role != Role::Writer(successor_epoch)
            || tenure::Serving::read(
                status.occupancy.epoch(), self.handle.matches_observed_head(&current, successor_epoch.0),
            ).is_none()
            || self.handle.watch_applied().position() < parked_cut
        {
            let _ = self.handle.shutdown().await;
            return Err(Anomaly::from_code(
                rtdb_cell_records::errors::TAKEOVER,
                format!("Pre-warmed activation did not retain epoch {} through the fenced cut", successor_epoch.0),
            ));
        }
        let report = CutoverReport {
            db_id: self.ready.db_id,
            prewarmed_through: self.ready.through,
            parked_cut,
            delta_batches: parked_cut.0 - self.ready.through.0,
            predecessor_version: self.ready.head_version,
            successor_epoch,
            phase1_duration: self.ready.elapsed,
            phase2_cutover_duration: clock.now() - cutover_started,
        };
        Ok((self.handle, report))
    }
}

/// Target Node B's Phase-1 pre-warm engine over its pool log and database opener (Passive Object).
#[derive(Clone)]
pub struct LocalPreWarmTarget {
    log: PoolLog,
    opener: DatabaseOpener,
}

impl LocalPreWarmTarget {
    pub fn new(log: PoolLog, opener: DatabaseOpener) -> Self {
        Self { log, opener }
    }

    /// Phase 1: hydrates the cold root and tails `db_id`'s live Logkeeper segment in read-only mode until
    /// `head - through <= config.max_lag_batches`, with zero write interruption on Source Node A.
    pub async fn pre_warm_seat(
        &self,
        db_id: DatabaseId,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> std::result::Result<PreWarmedSeat, PreWarmAbort> {
        let clock = self.log.monotonic();
        let started = clock.now();
        step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;
        let db = Db(db_id.uuid());
        let read_log = self.log.database(db.0);
        let observed = read_log.observe_head().await.map_err(|e| PreWarmAbort::Failed(log_error(e)))?;
        let predecessor_epoch = observed.writer_epoch.0;
        let head = observed.into_head();
        if head.pool != read_log.db.pool {
            return Err(PreWarmAbort::Failed(log_error(logkeeper_contract::Refusal::NotInScope)));
        }
        rtdb_log::checked_head(&read_log, &head.value).map_err(PreWarmAbort::Failed)?;
        Standing::read_live(&read_log, &head)
            .await
            .map_err(PreWarmAbort::Failed)?
            .require_unquarantined(db)
            .map_err(PreWarmAbort::Failed)?;

        let expected_version = head.version;
        let segment = match &head.value {
            Head::Hot { segment, .. } => *segment,
            _ => return Err(PreWarmAbort::NotHot),
        };
        step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;

        let buffers = self.opener.buffers();
        let handle = Arc::new(
            self.opener
                .reader_at_head(read_log.clone(), head, buffers.object_store().as_ref())
                .await
                .map_err(|error| {
                    PreWarmAbort::from_read(error.code == rtdb_log::errors::HEAD_MOVED, error)
                })?,
        );
        debug_assert_eq!(handle.status().role, Role::Follower);
        let probe = FreshProbe::new(self.log.database(db.0));

        let result: std::result::Result<PreWarmReady, PreWarmAbort> = async {
            loop {
                step::proceed(cancel.is_cancelled()).map_err(|()| PreWarmAbort::Cancelled)?;
                let current_head = read_log.observe_head().await.map_err(|e| PreWarmAbort::Failed(log_error(e)))?;
                let unchanged = step::same_head(
                    current_head.head.version.0, current_head.writer_epoch.0, expected_version.0, predecessor_epoch,
                );
                match step::observation(current_head.head.pool == read_log.db.pool, unchanged) {
                    None => return Err(PreWarmAbort::Failed(log_error(logkeeper_contract::Refusal::NotInScope))),
                    Some(false) => return Err(PreWarmAbort::HeadMoved {
                        expected: expected_version,
                        observed: current_head.head.version,
                    }),
                    Some(true) => {}
                }
                handle.refresh().await.map_err(|error| {
                    PreWarmAbort::from_read(error.is(&Kind::Conflict(ConflictKind::Fenced)), error)
                })?;
                let through = handle.watch_applied().position();
                let live_head = probe
                    .cut()
                    .await
                    .map_err(PreWarmAbort::Failed)?
                    .position();
                let lag_batches = step::lag(live_head.0, through.0);
                if step::ready(lag_batches, config.max_lag_batches) {
                    return Ok(PreWarmReady {
                        db_id,
                        head_version: expected_version,
                        predecessor_epoch,
                        segment,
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
            Ok(ready) => Ok(PreWarmedSeat { handle, ready, predecessor_epoch }),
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
    staged: Mutex<HashMap<DatabaseId, PreWarmedSeat>>,
}

impl PreWarmedTargetHost {
    pub fn new(log: PoolLog, opener: DatabaseOpener) -> Self {
        Self {
            target: LocalPreWarmTarget::new(log, opener),
            staged: Mutex::new(HashMap::new()),
        }
    }

    /// Takes the staged Phase-1 read-only seat ONLY if it still matches `ready`'s exact
    /// `(db_id, head_version, predecessor_epoch, segment)` origin, preventing stale callbacks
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

    use parking_lot::Mutex;
    use rtdb_cell_records::records::{MemberRecord, MemberRole};
    use rtdb_net::Network;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::peer::{Handler, write_frame};

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Request>>);

    #[async_trait::async_trait]
    impl Handler for Recorded {
        async fn handle(&self, request: Request, mut channel: rtdb_identity::network_caps::CellChannel) {
            self.0.lock().push(request);
            let _ = write_frame(&mut channel, &Answer::Verdict(Verdict::Accept { scope: rtdb_cell_records::records::ServingScope {
                r#ref: rtdb_cell_records::records::ScopeRef {
                    database_id: rtdb_store::register::Db(uuid::Uuid::nil()), writer_epoch: 8,
                },
                pool: rtdb_store::register::Pool::new("p"), cell: rtdb_store::register::Cell::new("c"),
            } })).await;
        }
    }

    async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>, wall: &dyn WallClock, id: u128) -> NodeIdentity {
        let subject = rtdb_identity::NodeSubject::member(
            rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(id)).unwrap(),
            rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
        );
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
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
    async fn handoff_releases_the_pinned_frame_only_to_the_authenticated_rank_successor() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
        let (old, successor, other) = (certified(&authority, wall.as_ref(), 1).await, certified(&authority, wall.as_ref(), 2).await, certified(&authority, wall.as_ref(), 3).await);
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(crate::peer::serve(listener, Arc::default(), network.monotonic().clone(), successor.clone(), Arc::clone(&wall), Arc::clone(&recorded) as Arc<dyn Handler>, cancellation.clone()));

        let database = DatabaseId::from_log_number(0x77);
        let membership = Arc::new(Membership::default());
        let hook = HandToSuccessor::new(network, &old, Arc::clone(&membership), Arc::clone(&wall)).unwrap();
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
        let expires = now + 60_000;
        let pool = Pool::new("pool");
        let source = member(&old, "[::1]:1".into(), expires);
        let correct = member(&successor, addr.clone(), expires);
        let last_writer = old.key().digest();
        let mut wrong_key = correct.clone();
        let MemberRole::Node { writer_key, .. } = &mut wrong_key.role else { unreachable!() };
        *writer_key = other.key().digest();
        for (index, wrong) in [member(&other, addr, expires), wrong_key].into_iter().enumerate() {
            let held = membership.pool(&pool);
            let view = rtdb_cell_membership::membership::PoolView::published(&pool, index as u64 + 1, now, expires, vec![source.clone(), wrong]);
            membership.install_fixture(&pool, held.as_deref(), view);
            let error = hook.seal_successor(database, 7, last_writer, &AdmittedSchemas::default()).await.unwrap_err();
            assert_eq!(error.code, rtdb_cell_records::errors::WRITER_MOVING);
            assert!(recorded.0.lock().is_empty());
        }
        let held = membership.pool(&pool);
        let view = rtdb_cell_membership::membership::PoolView::published(&pool, 3, now, expires, vec![source, correct]);
        membership.install_fixture(&pool, held.as_deref(), view);
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let admission = AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap();
        let unread = AdmittedSchemas::default().apply(admission, &inventory).unwrap();
        let refused = hook.seal_successor(database, 7, last_writer, &unread).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_records::errors::HANDOFF_SUCCESSOR);
        assert!(recorded.0.lock().is_empty());
        hook.seal_successor(database, 7, last_writer, &AdmittedSchemas::default()).await.unwrap();
        assert_eq!(*recorded.0.lock(), vec![Request::SealHandoff { db_id: database, handed: 7, last_writer }]);

        cancellation.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn handoff_and_maintenance_frames_require_the_selected_live_writer() {
        use rtdb_cell_due::{due_runner::MaintenanceWork, due_store::DueStore};

        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(wall.clone(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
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
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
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
            assert_eq!(dialer.request_writer_peer(&wrong, request, budget).await.unwrap_err().code, rtdb_cell_records::errors::WRITER_MOVING);
            assert_eq!(stale_dialer.request_writer_peer(&correct, request, budget).await.unwrap_err().code, rtdb_cell_records::errors::WRITER_MOVING);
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
        use rtdb_value::{id::{EntityId, TableRef}, value::Value};
        GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: None,
            write_admission: None,
            anchor: Default::default(),
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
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

    #[tokio::test]
    async fn prewarmed_handoff_catches_up_while_source_serves_and_replays_only_delta_on_cutover() {
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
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
        let target_b = PreWarmedTargetHost::new(cell.logs().observer_pool(), cell.storage().clone());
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

                    // Phase 2: Source Node A fences its segment cleanly; Target Node B seals the successor epoch
                    // and activates its pre-warmed seat replaying ONLY the 2-batch delta (through..parked_cut].
                    let fenced = writer_a.fence_for_move(rtdb_writer::MoveBasis::Settled).await?.confirmed()?;
                    let log_b = cell.logs().database_log(Arc::new(cell.logs().handle(2)), id);
                    let sealed = log_b
                        .heads()
                        .seal(SealEnvelope::new(
                            &log_b.db,
                            fenced.version(),
                            Next::Hot { checkpoint: None, last_allowed: None },
                        ))
                        .await
                        .map_err(rtdb_log::write_error)?;
                    let Sealed::Hot { head, writer } = sealed else {
                        return Err(rtdb_log::no_writer());
                    };
                    let won = Won::failover(log_b, writer, cell.store().as_ref(), head).await?;
                    let (writer_b, report) = staged
                        .activate_after_fence(won, SeatGrant::Serving { retired_through: 0 })
                        .await?;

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
        assert!(report.successor_epoch.0 > report.predecessor_version.0);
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
                    rtdb_cell_records::errors::TAKEOVER,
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
        let target_b = PreWarmedTargetHost::new(cell.logs().observer_pool(), cell.storage().clone());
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
    async fn prewarmed_seat_refuses_activation_above_the_installed_predecessor_end() {
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x711);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = LocalPreWarmTarget::new(cell.logs().observer_pool(), cell.storage().clone());
        let mut seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let fenced = writer_a.fence_for_move(rtdb_writer::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
        let log_b = cell.logs().database_log(Arc::new(cell.logs().handle(2)), id);
        let sealed = log_b
            .heads()
            .seal(SealEnvelope::new(
                &log_b.db,
                fenced.version(),
                Next::Hot { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap();
        let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
        let won = Won::failover(log_b, writer, cell.store().as_ref(), head).await.unwrap();

        seat.ready.through = Lsn(won.writer.installed_head().value.recorded().0 + 1);
        let err = seat
            .activate_after_fence(won, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("a regressed cut cannot be reported as zero lag");
        assert_eq!(err.code, rtdb_cell_records::errors::TAKEOVER);
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_activation_without_strictly_newer_fenced_epoch() {
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x703);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = LocalPreWarmTarget::new(cell.logs().observer_pool(), cell.storage().clone());
        let mut seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let fenced = writer_a.fence_for_move(rtdb_writer::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
        let log_b = cell.logs().database_log(Arc::new(cell.logs().handle(2)), id);
        let sealed = log_b
            .heads()
            .seal(SealEnvelope::new(
                &log_b.db,
                fenced.version(),
                Next::Hot { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap();
        let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
        let won = Won::failover(log_b, writer, cell.store().as_ref(), head).await.unwrap();

        // Simulate a stale/non-advancing epoch by pinning ready.head_version >= won.version.
        seat.ready.head_version = won.version;
        let err = seat
            .activate_after_fence(won, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("activation must fail without strictly newer fenced epoch");
        assert_eq!(err.code, rtdb_cell_records::errors::TAKEOVER);
    }

    #[tokio::test]
    async fn prewarmed_seat_refuses_activation_for_another_database() {
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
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

        let target = LocalPreWarmTarget::new(cell.logs().observer_pool(), cell.storage().clone());
        let seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let fenced = other_writer.fence_for_move(rtdb_writer::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
        let log_other = cell.logs().database_log(Arc::new(cell.logs().handle(2)), other);
        let sealed = log_other
            .heads()
            .seal(SealEnvelope::new(
                &log_other.db,
                fenced.version(),
                Next::Hot { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap();
        let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
        let won = Won::failover(log_other, writer, cell.store().as_ref(), head).await.unwrap();

        let err = seat
            .activate_after_fence(won, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("activation must refuse a Won head belonging to another database");
        assert_eq!(err.code, rtdb_cell_records::errors::TAKEOVER);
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

        let target = PreWarmedTargetHost::new(cell.logs().observer_pool(), cell.storage().clone());
        let stale_ready = target
            .pre_warm(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();

        // Takeover to B advances head_version and writer_epoch; target stages a fresh pre-warm for B.
        let writer_b = cell.writer(id, 2).await;
        writer_b.transact(put_row(2)).await.unwrap();
        let fresh_ready = target
            .pre_warm(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        assert!(fresh_ready.predecessor_epoch > stale_ready.predecessor_epoch);
        assert_ne!(fresh_ready.segment, stale_ready.segment);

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
    async fn prewarmed_seat_refuses_same_epoch_observed_head_before_opening_writer() {
        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;
        use crate::test_support::hosted_cell::HostedCell;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x707);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer_a = cell.writer(id, 1).await;
        writer_a.transact(put_row(1)).await.unwrap();

        let target = LocalPreWarmTarget::new(cell.logs().observer_pool(), cell.storage().clone());
        let mut seat = target
            .pre_warm_seat(db_id, PreWarmConfig::default(), CancellationToken::new())
            .await
            .unwrap();
        let fenced = writer_a.fence_for_move(rtdb_writer::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
        let log_b = cell.logs().database_log(Arc::new(cell.logs().handle(2)), id);
        let sealed = log_b
            .heads()
            .seal(SealEnvelope::new(
                &log_b.db,
                fenced.version(),
                Next::Hot { checkpoint: None, last_allowed: None },
            ))
            .await
            .unwrap();
        let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
        let won = Won::failover(log_b, writer, cell.store().as_ref(), head).await.unwrap();

        // Even if `won.version > ready.head_version`, an observed head whose epoch does not exceed
        // `predecessor_epoch` (e.g. a same-epoch roll or superseded head) is refused before `open_writer_with_grant`.
        let handle_probe = Arc::clone(seat.handle());
        seat.predecessor_epoch = won.version.0;
        let err = seat
            .activate_after_fence(won, SeatGrant::Serving { retired_through: 0 })
            .await
            .err()
            .expect("same-epoch activation must be refused before opening writer");
        assert_eq!(err.code, rtdb_cell_records::errors::TAKEOVER);
        assert!(!matches!(handle_probe.status().role, Role::Writer(_)));
    }
}
