//! Serving ports for a placed database and its captured reads.

pub mod custody_reads;
pub mod decision_clock;
pub mod delivery;
pub mod history;
pub mod maintenance;
pub mod managed_workload;
pub mod ordered_reads;
pub mod read_capture;
pub mod read_files;
pub mod read_progress;
pub mod read_tokens;
pub mod retained_batches;
pub mod sharded_read;
pub mod store_append;
pub mod store_reads;
pub mod store_writer;
pub mod timed_store;
pub mod transaction;
pub mod visibility;

mod adapter;
mod read;
mod store;
mod view_cache;
mod writes;

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::exact_mirror::ExactQuorumMirror;
use rtdb_unit_store::{cache::BufferPool, crypt::tokens::TokenAuthority};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_tx::{external_source::{IngestPort, SourceFactories, unknown_source_kind}, transact::Receipt};
use {
    rtdb_value::error::{Anomaly, AnomalyCategory, AnomalyKind, Result},
    rtdb_budget::runtime::HostClock,
    rtdb_log::selection::At,
    rtdb_format::source::{SourceBinding, SourceCursor},
};
use rtdb_writer::{IngestActivity, JobDispatcher, JobPacing, MultiDatabase, Parked, Role, WritePipeline, run_source_ingest};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use self::{
    maintenance::DatabaseMaintenance,
    read_capture::CapturedHead,
    read_progress::{AppliedProgress, MirrorEvidence},
    view_cache::FreshViewCoalescer,
};

/// A local database's monitor. The log-confirmed head and write pipeline refer to the same placement.
pub struct DatabaseHandle {
    database_id: [u8; 16],
    clock: &'static dyn HostClock,
    tokens: TokenAuthority,
    features: &'static [&'static str],
    row_custody: bool,
    buffers: Arc<BufferPool>,
    exact_mirror: ExactQuorumMirror,
    heads: FreshViewCoalescer<Arc<CapturedHead>>,
    quorum_head: FreshViewCoalescer<MirrorEvidence>,
    jobs: std::sync::Mutex<Option<CancellationToken>>,
    source: std::sync::Mutex<Option<RunningSource>>,
    writes: Arc<WritePipeline>,
    reader: Option<adapter::ReaderScope>,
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
    pub fn open(database: MultiDatabase) -> Self {
        Self::open_with_reader(database, None)
    }

    fn open_with_reader(database: MultiDatabase, reader: Option<adapter::ReaderScope>) -> Self {
        let database_id = database.database_id();
        let clock = database.runtime_clock();
        let tokens = database.token_authority();
        let features = database.write_view().write_features();
        let row_custody = database.supports_row_custody();
        let buffers = database.buffers();
        let exact_mirror = database.exact_mirror();
        let writes = Arc::new(WritePipeline::new(database));
        Self {
            writes, database_id, clock, tokens, features, row_custody, buffers, exact_mirror, reader,
            jobs: Default::default(), source: Default::default(),
            heads: FreshViewCoalescer::default(), quorum_head: FreshViewCoalescer::default(),
        }
    }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn runtime_clock(&self) -> &'static dyn HostClock { self.clock }
    pub fn files(&self) -> self::read_files::DatabaseFiles { Arc::clone(&self.buffers).into() }

    pub(crate) fn buffers(&self) -> Arc<BufferPool> { Arc::clone(&self.buffers) }
    pub fn read_tokens(&self) -> self::read_tokens::ReadTokens { self.tokens.clone().into() }
    pub fn write_features(&self) -> &'static [&'static str] { self.features }
    pub fn supports_row_custody(&self) -> bool { self.row_custody }
    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    pub(crate) fn writer(&self) -> &WritePipeline { &self.writes }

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

    pub async fn reclaim_keys(&self) -> Result<Vec<rtdb_fold_persisted::custody_release::CustodyGroupId>> {
        self.writes.reclaim_keys().await.map(|reclaimed| reclaimed.custody_groups)
    }

    /// The writer's log-confirmed head, or the database's uncapped replay head while following.
    pub async fn current_head(&self) -> Result<CapturedHead> {
        match self.writes.confirmed_head().await {
            Err(error) if error.is(AnomalyKind::NoWriter) => {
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
    pub async fn mirrored_head(&self, at: At) -> Result<Option<CapturedHead>> {
        let (At::Exactly(basis) | At::AtLeast(basis)) = at else { return Ok(None) };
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

    pub async fn watch_applied(&self) -> AppliedProgress {
        AppliedProgress::watch(self.writes.watch_applied())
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

    /// Advances the Store closure scan by one step that progresses, between ordered writes; the writer tick drives it.
    pub async fn scan_store_closure(&self) -> Result<bool> {
        self.writes.scan_store_closure().await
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
        tokio::spawn(async move { dispatcher.run(db_id, &writes, pacing, &demand, token).await });
        if let Some(previous) = self.jobs.lock().expect("job loop lock").replace(cancellation) {
            previous.cancel();
        }
        Ok(())
    }

    pub(crate) async fn source_at_head(&self) -> Option<(SourceBinding, Option<SourceCursor>)> {
        self.writes.source_start().await.ok().flatten().map(|(binding, start)| (binding, start.cursor))
    }

    pub(crate) async fn source_at_newest_root(&self) -> Result<Option<(SourceBinding, Option<SourceCursor>)>> {
        Ok(self.writes.source_at_newest_root().await?.map(|(binding, start)| (binding, start.cursor)))
    }

    /// Starts ingesting the database's running source, if it runs one, with its kind from `kinds`. A later call replaces
    /// the running ingest. Refuses `rtdb/source-kind` when this node does not register the binding's kind.
    pub(crate) async fn run_source(&self, kinds: &SourceFactories) -> Result<bool> {
        let Some((binding, _)) = self.writes.writer_source_start().await? else {
            self.stop_source();
            return Ok(false);
        };
        kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
        let running = RunningSource { cancellation: CancellationToken::new(), activity: IngestActivity::new(Arc::clone(&self.writes), self.clock) };
        let port = Arc::clone(&running.activity) as Arc<dyn IngestPort>;
        tokio::spawn(run_source_ingest(
            Uuid::from_bytes(self.database_id), kinds.clone(), Arc::clone(&self.writes), port, running.cancellation.clone(),
        ));
        if let Some(previous) = self.source.lock().expect("source lock").replace(running) {
            previous.cancellation.cancel();
        }
        Ok(true)
    }

    /// Whether the database's source committed no batch in the last `after`; true when it runs none. Idle parking
    /// waits for it, so a database parks only once upstream has gone quiet.
    pub(crate) fn source_quiet_for(&self, after: Duration) -> bool {
        self.source.lock().expect("source lock").as_ref().is_none_or(|running| running.activity.quiet_for(after))
    }

    /// Binds the database's external source at `cursor`, or from upstream's start when `None`, and starts ingesting it;
    /// a database that already runs one is rebound, and a batch read under the old binding is refused. The binding's
    /// settings are checked by its kind before anything is folded, and a binding from upstream's start records the
    /// high-water mark its kind reads, below which it reads a snapshot. Answers the position of the record that bound
    /// it; a repeat under `retry_key` answers from its receipt, and a refused command is the error.
    pub(crate) async fn bind_source(
        &self, kinds: &SourceFactories, retry_key: Vec<u8>, binding: SourceBinding, cursor: Option<SourceCursor>,
    ) -> Result<u64> {
        let kind = kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
        kind.validate(&binding.settings)?;
        let snapshot_until = match cursor {
            None => kind.snapshot_until(&binding).await?,
            Some(_) => None,
        };
        let receipt = self.writes.bind_source(retry_key, SourceBinding { snapshot_until, ..binding }, cursor).await?;
        source_settled(&receipt)?;
        self.run_source(kinds).await?;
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

    pub async fn build_derived(
        &self, builders: &[Arc<dyn rtdb_fold_persisted::artefact_contracts::ArtefactBuilder<rtdb_fold_persisted::PartitionValue>>],
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if !self.is_writer().await { return Ok(()); }
        self.writes.build_derived(builders, cancellation).await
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
        other => Err(Anomaly::fault("rtdb/source-command", format!("A source command settled {other:?}"))),
    }
}

/// A writer's running source ingest: what stops it, and the port that remembers its last commit.
struct RunningSource {
    cancellation: CancellationToken,
    activity: Arc<IngestActivity>,
}

fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "This node has no active writer epoch").with_kind(AnomalyKind::NoWriter)
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(AnomalyKind::NoWriter) {
        Anomaly::new(AnomalyCategory::Unavailable, rtdb_value::error::NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reports_the_writer_epoch_and_confirmed_basis() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let expected_stream = writer.log_number();
    let expected_epoch = match writer.role() {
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
    assert_eq!(read_capture::resolve(&confirmed, &files, At::Latest).await.unwrap(), confirmed.cut());
}
