mod adapter;
mod store;
mod writes;

use std::{sync::Arc, time::Duration};

use rtdb_fold::HeadState;
use rtdb_keys::storage::crypt::tokens::TokenAuthority;
use rtdb_tx::{
    external_source::{IngestPort, SourceFactories, SourceStart, unknown_source_kind},
    transact::{Outcome, ROW_CUSTODY, Receipt},
};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, HostClock, Result, source::{SourceBinding, SourceCursor}};
use rtdb_writer::{
    IngestActivity, JobDispatcher, JobPacing, MultiDatabase, Parked, Role, WritePipeline, run_source_ingest,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::read_progress::AppliedProgress;

/// A local database's monitor. The log-confirmed head and write pipeline refer to the same placement.
pub struct DatabaseHandle {
    database: Arc<Mutex<MultiDatabase>>,
    database_id: [u8; 16],
    clock: &'static dyn HostClock,
    tokens: TokenAuthority,
    row_custody: bool,
    jobs: std::sync::Mutex<Option<CancellationToken>>,
    source: std::sync::Mutex<Option<RunningSource>>,
    writes: Arc<WritePipeline>,
}

impl DatabaseHandle {
    pub fn open(database: MultiDatabase) -> Self {
        let database_id = database.database_id();
        let clock = database.runtime_clock();
        let tokens = database.token_authority();
        let row_custody = database.write_view().write_features().contains(&ROW_CUSTODY);
        let database = Arc::new(Mutex::new(database));
        let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
        Self {
            database, writes, database_id, clock, tokens, row_custody, jobs: Default::default(), source: Default::default(),
        }
    }

    pub fn kernel(&self) -> &Arc<Mutex<MultiDatabase>> {
        &self.database
    }

    pub fn write_pipeline(&self) -> &Arc<WritePipeline> {
        &self.writes
    }

    /// The writer's log-confirmed head, or the database's uncapped replay head while following.
    pub async fn current_head(&self) -> Result<HeadState> {
        match self.writes.confirmed_head().await {
            Err(error) if error.is(AnomalyKind::NoWriter) => {
                let mut database = self.database.lock().await;
                let applied = database.head().cut();
                database.head_at(applied).await?;
                Ok(database.head())
            }
            reply => reply,
        }
    }

    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map(drop).map_err(not_held)
    }

    pub async fn linearizable_head(&self) -> Result<HeadState> {
        self.writes.confirmed_head().await.map_err(not_held)
    }

    pub async fn written_stream(&self) -> Option<u128> {
        let database = self.database.lock().await;
        matches!(database.role(), Role::Writer(_)).then(|| database.log_number())
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.database.lock().await.role() {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    pub async fn watch_applied(&self) -> AppliedProgress {
        let database = self.database.lock().await;
        AppliedProgress::watch(&database)
    }

    pub fn retained_log_bytes(&self) -> u64 {
        self.database.try_lock().ok().and_then(|database| database.retained_log_bytes()).unwrap_or_default()
    }

    pub async fn shutdown_writer(&self) -> Result<()> {
        self.stop_source();
        self.stop_jobs();
        self.writes.shutdown().await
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

    /// Starts ingesting the database's running source, if it runs one, with its kind from `kinds`. A later call replaces
    /// the running ingest. Refuses `rtdb/source-kind` when this node does not register the binding's kind.
    pub async fn run_source(&self, kinds: &SourceFactories) -> Result<bool> {
        if !self.is_writer().await {
            return Err(no_writer());
        }
        let Some((binding, _)) = SourceStart::running(&self.database.lock().await.head().meta) else {
            self.stop_source();
            return Ok(false);
        };
        kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
        let running = RunningSource { cancellation: CancellationToken::new(), activity: IngestActivity::new(Arc::clone(&self.writes), self.clock) };
        let port = Arc::clone(&running.activity) as Arc<dyn IngestPort>;
        tokio::spawn(run_source_ingest(
            Uuid::from_bytes(self.database_id), kinds.clone(), Arc::clone(&self.database), port, running.cancellation.clone(),
        ));
        if let Some(previous) = self.source.lock().expect("source lock").replace(running) {
            previous.cancellation.cancel();
        }
        Ok(true)
    }

    /// Whether the database's source committed no batch in the last `after`; true when it runs none. Idle parking
    /// waits for it, so a database parks only once upstream has gone quiet, and its `source` timer polls from there.
    pub fn source_quiet_for(&self, after: Duration) -> bool {
        self.source.lock().expect("source lock").as_ref().is_none_or(|running| running.activity.quiet_for(after))
    }

    /// Binds the database's external source at `cursor`, or from upstream's start when `None`, and starts ingesting it;
    /// a database that already runs one is rebound, and a batch read under the old binding is refused. The binding's
    /// settings are checked by its kind before anything is folded, and a binding from upstream's start records the
    /// high-water mark its kind reads, below which it reads a snapshot. Answers the position of the record that bound
    /// it; a repeat under `retry_key` answers from its receipt, and a refused command is the error.
    pub async fn bind_source(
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
    pub async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<()> {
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
        &self, builders: &[Arc<dyn rtdb_fold::artefact_contracts::ArtefactBuilder<rtdb_fold::PartitionValue>>],
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if !self.is_writer().await { return Ok(()); }
        self.writes.build_derived(builders, cancellation).await
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), Role::Writer(_))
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
        Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reports_the_writer_epoch_and_confirmed_basis() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| rtdb_types::Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let expected_stream = writer.log_number();
    let expected_epoch = match writer.role() {
        Role::Writer(epoch) => epoch.0,
        Role::Follower => panic!("test writer was opened as a follower"),
    };
    let handle = DatabaseHandle::open(writer);
    assert_eq!(handle.local_writer_epoch().await, Some(expected_epoch));
    assert_eq!(handle.written_stream().await, Some(expected_stream));
    assert_eq!(handle.linearizable_head().await.unwrap().cut().basis.database_id(), *id.as_bytes());
}
