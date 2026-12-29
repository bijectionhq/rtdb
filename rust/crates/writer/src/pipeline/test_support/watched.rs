//! A log whose questions a test counts and refuses.

use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering::Relaxed}};

use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_log::{
    Admin, AppendBatch, Claim, CommitProof, CommitStream, DurableRoot, Frames, LogCursor, LostCut, MutationError, RtdbLog, Settlement,
    SourceId, State, StorageRefusal, WriteReadiness, Writer,
};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};

/// The log of one node, which counts what is asked of it. The writers that it opens send past it.
pub(crate) struct Watched {
    inner: Arc<dyn RtdbLog>,
    pub(crate) states: AtomicUsize,
    pub(crate) tips: AtomicUsize,
    pub(crate) reads: AtomicUsize,
    pub(crate) times: AtomicUsize,
    /// What the next reads are refused with, one each.
    pub(crate) refused_reads: Mutex<Vec<StorageRefusal>>,
    /// What every question about a state or an end is refused with while it is set.
    pub(crate) refused_states: Mutex<Option<StorageRefusal>>,
}

impl Watched {
    pub(crate) fn new(inner: Arc<dyn RtdbLog>) -> Arc<Self> {
        Arc::new(Self {
            inner, states: AtomicUsize::new(0), tips: AtomicUsize::new(0), reads: AtomicUsize::new(0), times: AtomicUsize::new(0),
            refused_reads: Mutex::default(), refused_states: Mutex::default(),
        })
    }

    fn answers(&self) -> Result<(), StorageRefusal> { self.refused_states.lock().unwrap().map_or(Ok(()), Err) }
}

impl TimeOracle for Watched {
    fn time_window(&self) -> std::pin::Pin<Box<dyn Future<Output = rtdb_value::error::Result<TimeWindow>> + Send + '_>> {
        self.times.fetch_add(1, Relaxed);
        self.inner.time_window()
    }
}

#[async_trait::async_trait]
impl RtdbLog for Watched {
    async fn readiness(&self) -> WriteReadiness { self.inner.readiness().await }
    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError> { self.inner.birth(database, digest).await }
    async fn open_writer(&self, database: DatabaseId) -> Result<Writer, MutationError> { self.inner.open_writer(database).await }
    async fn adopt(&self, database: DatabaseId) -> Result<Writer, MutationError> { self.inner.adopt(database).await }

    async fn state(&self, database: DatabaseId) -> Result<Option<State>, StorageRefusal> {
        self.states.fetch_add(1, Relaxed);
        self.answers()?;
        self.inner.state(database).await
    }

    async fn tip(&self, database: DatabaseId) -> Result<Lsn, StorageRefusal> {
        self.tips.fetch_add(1, Relaxed);
        self.answers()?;
        self.inner.tip(database).await
    }

    async fn durable_root(&self, database: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal> {
        self.inner.durable_root(database).await
    }

    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal> { self.inner.settle(claim).await }

    fn read(&self, database: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal> {
        self.reads.fetch_add(1, Relaxed);
        if let Some(refused) = self.refused_reads.lock().unwrap().pop() { return Err(refused); }
        self.inner.read(database, first, through)
    }

    fn verify_commit_proof(&self, database: DatabaseId, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        self.inner.verify_commit_proof(database, proof)
    }

    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> {
        self.inner.verify_payloads(batch, proof)
    }

    fn verify_loss(&self, database: DatabaseId, proof: &CommitProof) -> Result<LostCut, StorageRefusal> {
        self.inner.verify_loss(database, proof)
    }

    fn commits(&self, source: SourceId) -> CommitStream { self.inner.commits(source) }
    fn admin(&self) -> Admin { self.inner.admin() }
}
