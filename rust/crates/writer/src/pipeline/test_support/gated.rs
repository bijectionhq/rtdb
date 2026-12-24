//! A segment writer whose appends land when a test says so.

use std::{collections::VecDeque, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}};

use futures::future::BoxFuture;
use logkeeper_contract::{
    BatchSeal, Checkpoint, Digest32, LeaseStart, Lsn, Pending, ReadResult, Record, Refusal, ResealFailed, SegmentRef, Stamps, TenureSigner,
    WriteError, WriteResult, Writer,
};
use tokio::sync::{oneshot, watch};

/// Holds the outcome of each append group that a [`GatedWriter`] sent, so a test decides when the group lands.
pub(crate) struct Gate {
    armed: AtomicBool,
    pub(crate) group_sizes: Mutex<Vec<usize>>,
    pub(crate) releases: Mutex<VecDeque<oneshot::Sender<()>>>,
    pub(crate) sent: watch::Sender<usize>,
    /// Whether the node has no room for another append.
    full: watch::Sender<bool>,
    /// Whether the next append takes the last room.
    fills: AtomicBool,
    /// The appends that were refused for want of room.
    pub(crate) busy: watch::Sender<usize>,
}

impl Gate {
    /// A gate that holds nothing until it is armed.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false), group_sizes: Mutex::default(), releases: Mutex::default(), sent: watch::channel(0).0,
            full: watch::channel(false).0, fills: AtomicBool::new(false), busy: watch::channel(0).0,
        })
    }

    pub(crate) fn arm(&self) { self.armed.store(true, Ordering::Release); }

    /// Whether the node's shared memory is full from now on.
    pub(crate) fn fill(&self, full: bool) { self.full.send_replace(full); }

    /// The next append takes the last room of the node.
    pub(crate) fn fill_after_next(&self) { self.fills.store(true, Ordering::Release); }

    /// Holds no later group, and lets those it holds land.
    pub(crate) fn open(&self) {
        self.armed.store(false, Ordering::Release);
        for release in self.releases.lock().unwrap().drain(..) { let _ = release.send(()); }
    }

    pub(crate) fn release_oldest(&self) {
        self.releases.lock().unwrap().pop_front().expect("a pending group to release").send(()).unwrap();
    }
}

/// Passive: a segment writer whose append outcomes wait at a [`Gate`].
pub(crate) struct GatedWriter {
    pub(crate) inner: Box<dyn Writer>,
    pub(crate) gate: Arc<Gate>,
}

impl Writer for GatedWriter {
    fn segment(&self) -> &SegmentRef { self.inner.segment() }
    fn installed_head(&self) -> &logkeeper_contract::Versioned<logkeeper_contract::Head> { self.inner.installed_head() }
    fn ready(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.gate.full.subscribe().wait_for(|full| !full).await;
            self.inner.ready().await;
        })
    }
    fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> {
        if *self.gate.full.borrow() {
            self.gate.busy.send_modify(|busy| *busy += 1);
            return Err(WriteError::Definite(Refusal::Busy));
        }
        let len = records.len();
        let pending = self.inner.append_with_ceiling(at, records, max_wall_us, start)?;
        if self.gate.fills.swap(false, Ordering::AcqRel) { self.gate.fill(true); }
        if !self.gate.armed.load(Ordering::Acquire) {
            return Ok(pending);
        }
        let (release_tx, release_rx) = oneshot::channel();
        let count = {
            let mut sizes = self.gate.group_sizes.lock().unwrap();
            sizes.push(len);
            self.gate.releases.lock().unwrap().push_back(release_tx);
            sizes.len()
        };
        self.gate.sent.send_replace(count);
        Ok(pending.map_outcome(|outcome| Box::pin(async move {
            let _ = release_rx.await;
            outcome.await
        })))
    }
    fn checkpoint(&self, through: Lsn, root: Digest32, last_masking: Lsn) -> ReadResult<Checkpoint> {
        self.inner.checkpoint(through, root, last_masking)
    }
    fn stamps(&self) -> BoxFuture<'_, ReadResult<Stamps>> { self.inner.stamps() }
    fn settle_live(&self) -> BoxFuture<'_, logkeeper_contract::WriteResult<logkeeper_contract::LiveSettlement>> {
        self.inner.settle_live()
    }
    fn tenure_signer(&self) -> ReadResult<TenureSigner> { self.inner.tenure_signer() }
    fn committed_seal(&self, through: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal(through) }
    fn committed_seal_holding(&self, at: Lsn) -> ReadResult<BatchSeal> { self.inner.committed_seal_holding(at) }
    fn crowded(&self) -> bool { self.inner.crowded() }
    fn needs_reseal(&self) -> bool { self.inner.needs_reseal() }
    fn reseal(self: Box<Self>, checkpoint: Option<Checkpoint>) -> BoxFuture<'static, std::result::Result<Box<dyn Writer>, ResealFailed>> {
        self.inner.reseal(checkpoint)
    }
}

/// Counts the append groups whose preparation starts after it is armed, and holds the first of them until it is released.
pub(crate) struct Preparations {
    armed: AtomicBool,
    pub(crate) started: watch::Sender<usize>,
    release: tokio::sync::Notify,
}

impl Preparations {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { armed: AtomicBool::new(false), started: watch::channel(0).0, release: tokio::sync::Notify::new() })
    }

    pub(crate) fn arm(&self) { self.armed.store(true, Ordering::Release); }

    pub(crate) fn release(&self) { self.release.notify_one(); }

    pub(crate) async fn enter(&self) {
        if !self.armed.load(Ordering::Acquire) { return; }
        let mut held = false;
        self.started.send_modify(|started| { held = *started == 0; *started += 1; });
        if held { self.release.notified().await; }
    }
}
