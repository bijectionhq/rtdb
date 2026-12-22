//! A segment writer whose appends land when a test says so.

use std::{collections::VecDeque, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}};

use futures::future::BoxFuture;
use logkeeper_contract::{
    BatchSeal, Checkpoint, Digest32, LeaseStart, Lsn, Pending, ReadResult, Record, ResealFailed, SegmentRef, Stamps, TenureSigner,
    WriteResult, Writer,
};
use tokio::sync::{oneshot, watch};

/// Holds the outcome of each append group that a [`GatedWriter`] sent, so a test decides when the group lands.
pub(crate) struct Gate {
    armed: AtomicBool,
    pub(crate) group_sizes: Mutex<Vec<usize>>,
    pub(crate) releases: Mutex<VecDeque<oneshot::Sender<()>>>,
    pub(crate) sent: watch::Sender<usize>,
}

impl Gate {
    /// A gate that holds nothing until it is armed.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false), group_sizes: Mutex::default(), releases: Mutex::default(), sent: watch::channel(0).0,
        })
    }

    pub(crate) fn arm(&self) { self.armed.store(true, Ordering::Release); }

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
    fn ready(&self) -> BoxFuture<'_, ()> { self.inner.ready() }
    fn append_with_ceiling(&self, at: Lsn, records: Vec<Record>, max_wall_us: Option<i64>, start: LeaseStart) -> WriteResult<Pending> {
        let len = records.len();
        let pending = self.inner.append_with_ceiling(at, records, max_wall_us, start)?;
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
