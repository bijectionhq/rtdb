//! One cell's databases over one storage domain, logged on in-process keepers, for the erasure tests.

use std::{future::Future, pin::Pin, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}, time::Duration};

use futures::future::BoxFuture;
use logkeeper::{
    Admin, ClusterId, KeeperId, Log, LogBackend, LogConfig, LogId, LogReader, LogRef, LogWriter, Refusal, ScopeId,
    StoreDestructionAuthority, StoreIncarnation, TrustedTime,
};
use logkeeper_contract::Signer;
use logkeeper_proto::{HeadReads, StoreDestroyed};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_domain::{names::CellName, write_fence::{CellWriteFence, WriteRefusal}};
use rtdb_fold_persisted::{domain_reclaim::EndedDatabase, durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootBasis}};
use rtdb_log::{Adapter, DurableRoot, Frame, RtdbLog, State, StorageRefusal};
use rtdb_reclaim_ledger::collection::DisposalEnd;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use rtdb_writer::{DatabaseOpener, WriterHandle};
use rtdb_writer_retention::standing::{End, memory::MemoryStandings};
use tokio::sync::Notify;
use uuid::Uuid;

/// A one-shot barrier before the child's next append to the log.
#[derive(Default)]
pub(crate) struct AppendBarrier {
    pub(crate) armed: AtomicBool,
    pub(crate) entered: Notify,
    pub(crate) release: Notify,
}

impl CellWriteFence for AppendBarrier {
    fn check(&self, _: &CellName) -> Pin<Box<dyn Future<Output = std::result::Result<(), WriteRefusal>> + Send + '_>> {
        if !self.armed.swap(false, Ordering::SeqCst) {
            return Box::pin(std::future::ready(Ok(())));
        }
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        })
    }

    fn region(&self) -> Option<rtdb_domain::region_answer::RegionAnswer> { None }
    fn coverage(&self, _: Uuid) -> Option<rtdb_domain::write_fence::RegionCoverage> { None }
}

/// The node that only reads: it opens no log.
const OBSERVER: u8 = 0;

/// The node [`CellLogs::end`] parks an awake database through.
const ENDING_NODE: u8 = 250;

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_millis(100);

/// The bounds on now that every round of the keepers proves.
#[derive(Default)]
struct ProvenTime(Mutex<(u64, u64)>);

struct Timed {
    log: Log,
    time: Arc<ProvenTime>,
}

impl LogBackend for Timed {
    fn client(&self) -> &Log { &self.log }

    fn trusted_time(&self) -> BoxFuture<'_, std::result::Result<TrustedTime, Refusal>> {
        let (lower, upper) = *self.time.0.lock().unwrap();
        Box::pin(async move { Ok(TrustedTime { bound_us: lower, skew_us: upper - lower }) })
    }

    fn log_ref_of(&self, id: LogId) -> LogRef { self.log.log_ref_of(id) }
    fn reader(&self) -> LogReader { LogBackend::reader(&self.log) }
    fn writer(&self) -> LogWriter { LogBackend::writer(&self.log) }
    fn admin(&self) -> Admin { LogBackend::admin(&self.log) }
}

struct Operator(Signer);

impl StoreDestructionAuthority for Operator {
    fn statement<'a>(
        &'a self, cluster: &'a ClusterId, _scope: &'a ScopeId, keeper: KeeperId, store: StoreIncarnation,
    ) -> BoxFuture<'a, std::result::Result<Vec<u8>, Refusal>> {
        Box::pin(async move { Ok(StoreDestroyed::sign(cluster.clone(), keeper, store, &self.0).bytes()) })
    }
}

fn operator() -> Signer { Signer::from_seed(&[45; 32]) }

/// Passive: the keepers of one cell, and the time that they prove.
#[derive(Clone)]
pub struct CellKeepers {
    cluster: Arc<TestCluster>,
    time: Arc<ProvenTime>,
}

impl CellKeepers {
    pub fn new() -> Self {
        let mut config = LogConfig::new(QUIET);
        config.operator_key = Some(operator().public_key());
        let cluster = TestCluster::builder().config(config).build();
        Self { cluster: Arc::new(cluster), time: Arc::default() }
    }

    /// A new process of node `node` over the logs of the cell.
    pub fn log(&self, node: u8) -> Arc<dyn RtdbLog> {
        Arc::new(Adapter::bind(Timed { log: self.cluster.log(Node(usize::from(node))), time: Arc::clone(&self.time) }))
    }

    /// The cluster itself.
    pub fn cluster(&self) -> &TestCluster { &self.cluster }

    /// Sets the bounds that a round proves from now on.
    pub fn set_interval(&self, lower: i64, upper: i64) {
        assert!(lower <= upper, "the keepers prove an interval");
        *self.time.0.lock().unwrap() = (lower.try_into().unwrap(), upper.try_into().unwrap());
    }
}

/// Passive: one cell's databases, their logs on in-process keepers and their objects in one storage domain.
#[derive(Clone)]
pub struct CellLogs {
    keepers: CellKeepers,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
    standings: Arc<MemoryStandings>,
    observer: Arc<dyn RtdbLog>,
    append_barrier: Option<Arc<AppendBarrier>>,
}

impl CellLogs {
    pub fn new(
        keepers: CellKeepers, storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>,
        standings: Arc<MemoryStandings>,
    ) -> Self {
        let observer = keepers.log(OBSERVER);
        Self { keepers, storage, jobs, store, standings, observer, append_barrier: None }
    }

    pub(crate) fn with_append_barrier(&self, append_barrier: Option<Arc<AppendBarrier>>) -> Self {
        Self { append_barrier, ..self.clone() }
    }

    pub fn with_storage(&self, storage: DatabaseOpener) -> Self {
        Self { storage, ..self.clone() }
    }

    pub fn keepers(&self) -> &CellKeepers { &self.keepers }
    pub fn storage(&self) -> &DatabaseOpener { &self.storage }
    pub fn standings(&self) -> &Arc<MemoryStandings> { &self.standings }
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }

    pub fn set_time(&self, micros: i64) { self.keepers.set_interval(micros, micros); }

    pub fn set_keeper_interval(&self, lower: i64, upper: i64) { self.keepers.set_interval(lower, upper); }

    pub fn observer_log(&self) -> Arc<dyn RtdbLog> { Arc::clone(&self.observer) }

    pub fn partitioned_log(&self) -> Arc<dyn RtdbLog> {
        let cluster = TestCluster::builder().build();
        let observer = Node(0);
        for replica in cluster.replicas() {
            cluster.partition(observer, replica);
        }
        Arc::new(Adapter::bind(cluster.log(observer)))
    }

    pub fn opener(&self, node: u8) -> DatabaseOpener {
        let opener = self.storage.over_log(self.keepers.log(node));
        match &self.append_barrier {
            Some(barrier) => opener.reattached(|ports| {
                ports.write_fence = Some(Arc::clone(barrier) as Arc<dyn CellWriteFence>);
            }),
            None => opener,
        }
    }

    pub async fn state(&self, db: Uuid) -> Result<State> {
        self.observer.state(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())
    }

    pub async fn epoch(&self, db: Uuid) -> Result<WriterEpoch> {
        match self.state(db).await? {
            State::Writing(generation) => Ok(generation.epoch()),
            other => Err(rtdb_value::error::Anomaly::gone(format!("expected writing state, got {other:?}"))),
        }
    }

    pub async fn committed(&self, db: Uuid) -> Result<Lsn> {
        self.observer.tip(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)
    }

    pub async fn durable_root(&self, db: Uuid) -> Result<Option<DurableRoot>> {
        self.observer.durable_root(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)
    }

    pub async fn create(&self, db: Uuid) -> Result<()> {
        self.create_windowed(db, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await
    }

    pub async fn create_windowed(&self, db: Uuid, window: Duration) -> Result<()> {
        self.bear(db, &ColdImage::empty(window, open_terms())?).await
    }

    pub async fn bear(&self, child: Uuid, cold: &ColdImage) -> Result<()> {
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), child, cold, None).await?;
        self.observer.birth(DatabaseId::from_uuid(child), cold.digest()).await.map_err(rtdb_log::MutationError::anomaly)?;
        self.standings.found(child);
        Ok(())
    }

    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cut: ForkCut, window: Duration) -> Result<ColdImage> {
        use rtdb_fold_persisted::durable_roots::{RootNamed, birth_window, object_at};

        let inherited = object_at(self.store.as_ref(), parent, Lsn(at), RootNamed::Catalog(root)).await?;
        let own = inherited.basis.own().copied().expect("a fork inherits a root that its parent published");
        let ColdRoot::Root(source) = inherited.decode()? else { panic!("a fork inherits a root that its parent published") };
        let frontier = source.root_publish.frontier;
        let depth = inherited.depth()? + 1;
        let birth_time = self.observer.time_window().await?.upper();
        let fork = ForkRoot {
            parent, at, frontier, root, cut, depth, window: birth_window(window)?, birth_time, terms: open_terms(), shared: None,
            owed: Vec::new(), witnessed_floor: None,
        };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), RootBasis::Fork { parent: own })?;
        self.bear(child, &cold).await?;
        Ok(cold)
    }

    pub async fn image_of(&self, db: Uuid) -> ColdImage {
        self.storage.newest_root(db).await.unwrap().expect("the database has a root")
    }

    /// Ends the log of `db` as a drop does, parking it first through a writer of node `ENDING_NODE` while it is awake.
    pub async fn end(&self, db: Uuid) -> Result<EndedDatabase> {
        self.end_retained(db, None).await
    }

    /// Ends the log of `db` as a drop does, carrying an optional terminal retention deadline.
    pub async fn end_retained(&self, db: Uuid, retain_until: Option<rtdb_value::timestamp::Timestamp>) -> Result<EndedDatabase> {
        if let State::Writing(_) = self.state(db).await? {
            self.writer(db, ENDING_NODE).await?.park_cold().await?;
        }
        let last_masking = self.image_of(db).await.last_masking;
        self.observer.admin().retire_log(DatabaseId::from_uuid(db)).await.map_err(rtdb_log::MutationError::anomaly)?;
        self.standings.end(db, End::Dropped);
        let state = self.state(db).await?;
        let State::Closed { through } = state else { panic!("a retired log is closed: {state:?}") };
        Ok(EndedDatabase::checked(db, Some(&state), DisposalEnd::Dropped { end: through.0 }, last_masking, retain_until)
            .expect("a closed log shows its drop"))
    }

    /// Declares the log of `db` lost at its installed durable root, records the standing with `successor`, and returns the
    /// verified [`rtdb_reclaim_ledger::collection::ContinuedLoss`].
    pub async fn declare_loss(&self, db: Uuid, successor: Uuid) -> Result<rtdb_reclaim_ledger::collection::ContinuedLoss> {
        let database = DatabaseId::from_uuid(db);
        let _opened = match self.state(db).await? {
            State::Writing(_) => None,
            State::Parked { .. } => Some(self.observer.open_writer(database).await.map_err(rtdb_log::MutationError::anomaly)?),
            State::Closed { .. } | State::Lost { .. } => {
                return Err(rtdb_value::error::Anomaly::gone("the log is already ended"));
            }
        };
        let client = self.keepers.cluster().log(Node(usize::from(OBSERVER)));
        let name = client.log_ref_of(LogId(db.as_u128()));
        let head = client.head(&name).await.map_err(|e| rtdb_value::error::Anomaly::gone(format!("{e:?}")))?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())?;
        let segment = head.value.segment().expect("writing log has an open segment").clone();
        let operated = client.clone().with_operator(Arc::new(Operator(operator())))
            .map_err(|e| StorageRefusal::from(e).anomaly())?;
        let destroyed: Vec<_> = segment.members().iter().take(2).cloned().collect();
        for member in &destroyed {
            let replica = self.keepers.cluster().replicas()
                .find(|replica| self.keepers.cluster().keeper_id(*replica) == member.keeper).unwrap();
            self.keepers.cluster().crash(replica);
            operated.declare_store_destroyed(&name.owner.scope, member.keeper, member.store).await
                .map_err(|e| rtdb_value::error::Anomaly::gone(format!("{e:?}")))?;
        }
        let lost = self.observer.admin().declare_loss(database).await.map_err(rtdb_log::MutationError::anomaly)?;
        drop(_opened);
        for replica in self.keepers.cluster().replicas() {
            if !self.keepers.cluster().is_up(replica) { self.keepers.cluster().wipe(replica); }
        }
        self.standings.end(db, End::Lost { successor, proof: lost.proof().clone() });
        rtdb_reclaim_ledger::collection::ContinuedLoss::new(&lost, successor)
    }

    pub async fn record_loss(&self, lost: rtdb_reclaim_ledger::collection::ContinuedLoss) -> Result<()> {
        let version = rtdb_fold_persisted::durable_roots::newest_cold(self.store.as_ref(), lost.database()).await?
            .map(|root| root.version_line()?.version(lost.end()))
            .transpose()?
            .unwrap_or(rtdb_storage_encoding::coord::Version(lost.end().0));
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .record_lost_cut(lost, version).await
    }

    pub async fn compact_all(&self, db_id: Uuid, writer: &WriterHandle) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.job_root().await? else { return Ok(()) };
        let worker = &self.jobs;
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in self.jobs.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                writer.accept_job(request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    pub async fn writer(&self, db: Uuid, node: u8) -> Result<WriterHandle> {
        self.open(self.opener(node), db, None).await
    }

    pub async fn writer_with_grant(&self, db: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> Result<WriterHandle> {
        self.open(self.opener(node), db, Some(grant)).await
    }

    async fn open(&self, opener: DatabaseOpener, db: Uuid, grant: Option<rtdb_writer::SeatGrant>) -> Result<WriterHandle> {
        let won = opener.log().open_writer(DatabaseId::from_uuid(db)).await.map_err(rtdb_log::MutationError::anomaly)?;
        let mut database = opener.writer_core(db).await?;
        match grant {
            Some(grant) => database.seat_lifecycle().open_writer_with_grant(won, grant).await?,
            None => database.seat_lifecycle().open_writer(won).await?,
        };
        Ok(WriterHandle::new(database))
    }

    pub async fn frame(&self, db: Uuid, at: Lsn) -> Result<Option<Frame>> {
        use futures::StreamExt;
        if at > self.committed(db).await? { return Ok(None); }
        let mut frames = self.observer.read(DatabaseId::from_uuid(db), at, at).map_err(StorageRefusal::anomaly)?;
        Ok(frames.next().await.transpose().map_err(StorageRefusal::anomaly)?.map(|(_, frame)| frame))
    }

    pub async fn reader(&self, db: Uuid) -> Result<WriterHandle> {
        self.opener(OBSERVER).latest_reader(db).await
    }
}

fn open_terms() -> rtdb_history::lineage::BirthTerms {
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};
    BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]))
}
