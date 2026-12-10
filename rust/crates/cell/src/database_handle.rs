//! Serving ports for a placed database and its captured reads.

pub mod delivery;
pub mod held_read;
pub mod history;
pub mod maintenance;
pub mod ordered_reads;
pub mod placement;
pub mod read_capture;
pub mod read_files;
pub mod read_progress;
pub mod read_selector;
pub mod read_tokens;
pub mod retained_batches;
pub mod sharded_read;
pub mod transaction;
pub mod visibility;

mod adapter;
pub use adapter::open_adapter_reader;
mod read;
pub use read::{MinCut, ReadAdmission, ReadConsistency, ReplicaCut, ReplicaRead};
#[cfg(test)]
mod read_residency_tests;
mod view_cache;
mod writes;

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::exact_mirror::ExactQuorumMirror;
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_unit_store::cache::BufferPool;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_tx::{ingest::{SourceRunHandle, SourceRuntime}, transact::Receipt};
use {
    rtdb_value::error::{Anomaly, Kind, RouteRefusal, Result},
    rtdb_source_state::{Cursor, SourceBinding},
};
use rtdb_maintenance::jobs::{JobDispatcher, JobPacing};
use rtdb_writer::{BindSourceRequest, Parked, Role, WriterHandle, start_source_ingest};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use self::{
    maintenance::DatabaseMaintenance,
    read_capture::CapturedHead,
    read_progress::{AppliedProgress, MirrorEvidence},
    read_selector::{ReadPoint, ReadSelector},
    view_cache::FreshViewCoalescer,
};

/// A local database's monitor. The log-confirmed head and write pipeline refer to the same placement.
pub struct DatabaseHandle {
    database_id: [u8; 16],
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    tokens: Arc<dyn TokenKeyRing>,
    features: &'static [&'static str],
    buffers: Arc<BufferPool>,
    exact_mirror: ExactQuorumMirror,
    heads: FreshViewCoalescer<Arc<CapturedHead>>,
    quorum_head: FreshViewCoalescer<MirrorEvidence>,
    jobs: std::sync::Mutex<Option<CancellationToken>>,
    source: std::sync::Mutex<Option<RunningSource>>,
    writes: Arc<WriterHandle>,
    reader: Option<adapter::ReaderScope>,
    /// The replica this handle reads from when it follows the database rather than writing it.
    follower: Option<Followed>,
}

/// A followed database: the replica its reads capture from, and the assignment that holds the read-only seat it was
/// opened from as that replica's follower, so the seat is never promoted under it.
struct Followed {
    owner: Arc<()>,
    replica: crate::replica::ReplicaHandle,
}

/// What an attachment's database reports to the node's health checks.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentHealth {
    /// This node writes the database under `writer_epoch`, with `unflushed_bytes` not yet in a flushed root.
    Writing { writer_epoch: u64, unflushed_bytes: u64 },
    /// This node only reads the database.
    Following,
    /// The database refuses to catch up again.
    Failed(Anomaly),
}

impl DatabaseHandle {
    pub fn open(writes: WriterHandle) -> Self {
        Self::assembled(writes, None, None)
    }

    /// Follows the database `writes` reads from a read-only seat: a replica it owns folds the database's log as the
    /// log grows, and every read of the handle captures the replica's applied head.
    pub async fn follow(writes: WriterHandle) -> Result<Self> {
        Self::followed(writes, None).await
    }

    async fn followed(writes: WriterHandle, reader: Option<adapter::ReaderScope>) -> Result<Self> {
        let owner = Arc::new(());
        let seed = writes.assign_follower(&owner).await?;
        let replica = crate::replica::ReplicaHandle::spawn(seed, writes.monotonic());
        Ok(Self::assembled(writes, reader, Some(Followed { owner, replica })))
    }

    fn assembled(writes: WriterHandle, reader: Option<adapter::ReaderScope>, follower: Option<Followed>) -> Self {
        let database_id = writes.database_id();
        let monotonic = writes.monotonic();
        let wall = writes.wall();
        let tokens = writes.token_keys();
        let features = writes.write_features();
        let buffers = writes.buffers();
        let exact_mirror = writes.exact_mirror();
        let writes = Arc::new(writes);
        Self {
            writes, database_id, tokens, features, buffers, monotonic, wall, exact_mirror, reader, follower,
            jobs: Default::default(), source: Default::default(),
            heads: FreshViewCoalescer::default(), quorum_head: FreshViewCoalescer::default(),
        }
    }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn rtdb_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn files(&self) -> self::read_files::DatabaseFiles { Arc::clone(&self.buffers).into() }

    pub(crate) fn buffers(&self) -> Arc<BufferPool> { Arc::clone(&self.buffers) }
    pub fn read_tokens(&self) -> self::read_tokens::ReadTokens {
        self::read_tokens::ReadTokens::new(Uuid::from_bytes(self.database_id), Arc::clone(&self.tokens))
    }
    pub fn write_features(&self) -> &'static [&'static str] { self.features }
    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    pub(crate) fn writer(&self) -> &WriterHandle { &self.writes }

    pub fn status(&self) -> AttachmentHealth {
        let status = self.writes.status();
        if let Some(failure) = status.failure { return AttachmentHealth::Failed(failure); }
        match status.role {
            Role::Writer(epoch) => AttachmentHealth::Writing {
                writer_epoch: epoch.0, unflushed_bytes: status.unflushed_bytes,
            },
            Role::Follower => AttachmentHealth::Following,
        }
    }

    pub async fn finish_block(&self) -> Result<bool> {
        if !self.is_writer().await { return Ok(false); }
        Ok(self.writes.flush().await?.is_some())
    }

    /// The writer's log-confirmed head, a followed database's replica's applied head, or a read-only seat's
    /// uncapped replay head.
    pub async fn current_head(&self) -> Result<CapturedHead> {
        if let Some(followed) = &self.follower {
            return followed.replica.head().map(CapturedHead::from);
        }
        match self.writes.confirmed_head().await {
            Err(error) if error.is(&Kind::Route(RouteRefusal::NoWriter)) => {
                self.writes.replayed_head().await.map(CapturedHead::from)
            }
            reply => reply.map(CapturedHead::from),
        }
    }

    pub async fn coalesced_head(&self) -> Result<Arc<CapturedHead>> {
        Box::pin(self.heads.run(false, |_| {
            Box::pin(async move { self.current_head().await.map(Arc::new) })
        })).await
    }

    /// The committed head, read without the database lock, for an `Exactly` or `AtLeast` read whose basis it covers.
    /// Rows written or floors raised past it leave its cuts as they were, but an erase, a custody revocation or
    /// transfer there, by this writer or a successor, changes them, and so does an erase an ancestor's ledger gained
    /// since the head read it, so the read then takes the confirmed path however old its basis.
    pub async fn mirrored_head(&self, selector: ReadSelector) -> Result<Option<CapturedHead>> {
        if !matches!(selector.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Ok(None);
        }
        let Some(basis) = selector.required_basis() else { return Ok(None) };
        let Some(mirrored) = self.exact_mirror.probe(basis) else { return Ok(None) };
        let live = self.quorum_head.run(false, |_| {
            let probe = mirrored.probe.clone();
            async move { MirrorEvidence::probe(&probe).await }
        }).await?;
        if !live.agrees_through(mirrored.committed_head)? || !mirrored.ledgers_unchanged().await? {
            return Ok(None);
        }
        Ok(Some(mirrored.head.into()))
    }

    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map(drop).map_err(not_held)
    }

    pub async fn linearizable_head(&self) -> Result<CapturedHead> {
        self.writes.confirmed_head().await.map(CapturedHead::from).map_err(not_held)
    }

    pub async fn written_stream(&self) -> Option<u128> {
        matches!(self.writes.status().role, Role::Writer(_)).then(|| u128::from_be_bytes(self.database_id))
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.writes.status().role {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    /// Wakes a waiter as the writer applies, or as a followed database's replica applies, a new log position.
    pub async fn watch_applied(&self) -> AppliedProgress {
        match &self.follower {
            Some(followed) => AppliedProgress::watch(followed.replica.watch_applied()),
            None => AppliedProgress::watch(self.writes.watch_applied()),
        }
    }

    /// Watches the restorable floor position the writer raises the head to; a followed database, whose floor its
    /// writer raises elsewhere, has none to watch here.
    pub fn watch_restorable_floor(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.follower.is_none().then(|| self.writes.watch_restorable_floor())
    }

    pub fn retained_log_bytes(&self) -> u64 {
        self.writes.status().retained_log_bytes
    }

    pub async fn shutdown_writer(&self) -> Result<()> {
        self.stop_source();
        self.stop_jobs();
        self.writes.shutdown().await
    }

    pub(crate) async fn fence_for_move(&self) -> Result<logkeeper_contract::Lsn> {
        self.stop_source();
        self.stop_jobs();
        self.writes.fence_for_move().await
    }

    /// Parks the database between ordered writes, after stopping its source and its job loop.
    pub async fn park(&self) -> Result<Parked> {
        self.stop_source();
        self.stop_jobs();
        self.writes.park().await
    }

    /// Plans and dispatches this writer's jobs now, then on each notification of `demand`, paced by `pacing`
    /// (`JobDispatcher::run`), until the writer shuts down or parks. A later call replaces the running loop.
    pub async fn run_jobs(&self, dispatcher: Arc<JobDispatcher>, pacing: JobPacing, demand: Arc<tokio::sync::Notify>) -> Result<()> {
        if !self.is_writer().await {
            return Err(no_writer());
        }
        let cancellation = CancellationToken::new();
        let (writes, db_id, token) = (Arc::clone(&self.writes), Uuid::from_bytes(self.database_id), cancellation.clone());
        tokio::spawn(async move { dispatcher.run(db_id, writes.as_ref(), pacing, &demand, token).await });
        if let Some(previous) = self.jobs.lock().expect("job loop lock").replace(cancellation) {
            previous.cancel();
        }
        Ok(())
    }

    pub(crate) async fn source_at_head(&self) -> Option<(SourceBinding, Option<Cursor>)> {
        self.writes.source_start().await.ok().flatten().map(|(binding, start)| (binding, start.cursor))
    }

    pub(crate) async fn source_at_newest_root(&self) -> Result<Option<(SourceBinding, Option<Cursor>)>> {
        Ok(self.writes.source_at_newest_root().await?.map(|(binding, start)| (binding, start.cursor)))
    }

    /// Starts supervising the database's running source, if it runs one, via the root-injected
    /// [`SourceRuntime`]. A later call replaces the running supervisor.
    pub(crate) async fn run_source(&self, runtime: &Arc<dyn SourceRuntime>) -> Result<bool> {
        let Some((binding, start)) = self.writes.writer_source_start().await? else {
            self.stop_source();
            return Ok(false);
        };
        let cancellation = CancellationToken::new();
        let handle = start_source_ingest(
            self.database_id,
            runtime,
            binding,
            start.cursor,
            Arc::clone(&self.writes),
            cancellation.clone(),
        );
        let running = RunningSource { cancellation, handle };
        if let Some(previous) = self.source.lock().expect("source lock").replace(running) {
            previous.cancellation.cancel();
        }
        Ok(true)
    }

    /// Whether the database's source committed no batch in the last `after`; true when it runs none.
    /// Idle parking waits for it, so a database parks only once upstream has gone quiet.
    pub(crate) fn source_quiet_for(&self, after: Duration) -> bool {
        self.source
            .lock()
            .expect("source lock")
            .as_ref()
            .is_none_or(|running| running.handle.status.quiet_for(after))
    }

    /// Validates the binding's kind, secret-free settings, and mapper via `runtime`, folds it
    /// through `Request::Source`, and starts supervising it.
    pub(crate) async fn bind_source(
        &self, runtime: &Arc<dyn SourceRuntime>, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<u64> {
        let bound_at = self.record_source_binding(runtime, retry_key, request).await?;
        self.run_source(runtime).await?;
        Ok(bound_at)
    }

    /// Validates the binding via `runtime` and folds it through `Request::Source`, starting no supervisor: a
    /// writer seated only for the binding parks next, and the park's report carries the source's watch.
    pub(crate) async fn record_source_binding(
        &self, runtime: &Arc<dyn SourceRuntime>, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<u64> {
        runtime.validate(request.kind, &request.settings, &request.mapper)?;
        let receipt = self.writes.bind_source(retry_key, request).await?;
        source_settled(&receipt)?;
        Ok(receipt.basis.position())
    }

    /// Stops the database's external source and its ingest; a refused command is the error.
    pub(crate) async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<()> {
        let receipt = self.writes.unbind_source(retry_key).await?;
        source_settled(&receipt)?;
        self.stop_source();
        Ok(())
    }

    fn stop_source(&self) {
        if let Some(source) = self.source.lock().expect("source lock").take() {
            source.cancellation.cancel();
        }
    }

    fn stop_jobs(&self) {
        if let Some(jobs) = self.jobs.lock().expect("job loop lock").take() {
            jobs.cancel();
        }
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.writes.status().role, Role::Writer(_))
    }
}

impl Drop for DatabaseHandle {
    fn drop(&mut self) {
        self.stop_source();
        self.stop_jobs();
    }
}

/// A source command's receipt: refused when the writer refused the command.
fn source_settled(receipt: &Receipt) -> Result<()> {
    match &receipt.outcome {
        Outcome::Then => Ok(()),
        Outcome::Refused { error } => Err(error.clone()),
        other => Err(Anomaly::from_code(crate::errors::SOURCE_COMMAND, format!("A source command settled {other:?}"))),
    }
}

/// A writer's running source supervisor: its cancellation token and handle (`SourceStatusView`).
struct RunningSource {
    cancellation: CancellationToken,
    handle: SourceRunHandle,
}

fn no_writer() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::NO_WRITER, "This node has no active writer epoch")
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(&Kind::Route(RouteRefusal::NoWriter)) {
        Anomaly::from_code(crate::errors::DATABASE_NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reports_the_writer_epoch_and_confirmed_basis() {
    let cell = crate::test_support::placed_cell::PlacedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let expected_stream = u128::from_be_bytes(writer.database_id());
    let expected_epoch = match writer.status().role {
        Role::Writer(epoch) => epoch.0,
        Role::Follower => panic!("test writer was opened as a follower"),
    };
    let buffers = writer.buffers();
    let handle = DatabaseHandle::open(writer);
    let files = handle.files();
    assert!(Arc::ptr_eq(files.engine_files(), &buffers));
    assert_eq!(handle.local_writer_epoch().await, Some(expected_epoch));
    assert_eq!(handle.written_stream().await, Some(expected_stream));
    assert!(matches!(handle.status(), AttachmentHealth::Writing { writer_epoch, .. } if writer_epoch == expected_epoch));
    let confirmed = handle.linearizable_head().await.unwrap();
    assert_eq!(confirmed.cut().basis.database_id(), *id.as_bytes());
    assert_eq!(read_capture::resolve(&confirmed, &files, ReadSelector::latest()).await.unwrap(), confirmed.cut());
}
