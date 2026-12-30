//! Poll-level witness for RTDB.Recovery.FencedScan at both refusal sites.

use std::{
    future::Future,
    sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}},
    task::{Context, Poll, Wake, Waker},
};

use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_log::{
    Admin, AppendBatch, Claim, CommitProof, CommitStream, DurableRoot, Frames, LogCursor, LostCut,
    MutationError, RtdbLog, Settlement, SourceId, State, StorageRefusal, WriteReadiness, Writer,
};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};

use super::{Born, Committed, WarmStop, WINDOW};

struct Fenced {
    reads: AtomicUsize,
    checks: AtomicUsize,
    root: Option<DurableRoot>,
}

impl TimeOracle for Fenced {
    fn time_window(&self) -> futures::future::BoxFuture<'_, rtdb_value::error::Result<TimeWindow>> { unreachable!() }
}

#[async_trait::async_trait]
impl RtdbLog for Fenced {
    fn read(&self, _: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal> {
        assert_eq!((first, through), (Lsn(1), Lsn(2)));
        let attempt = self.reads.fetch_add(1, SeqCst);
        assert_eq!(self.checks.load(SeqCst), attempt);
        assert!(attempt < 33);
        if attempt % 2 == 0 {
            Err(StorageRefusal::Fenced)
        } else {
            Ok(Box::pin(futures::stream::iter([Err(StorageRefusal::Fenced)])))
        }
    }

    async fn durable_root(&self, _: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal> {
        assert_eq!(self.checks.fetch_add(1, SeqCst) + 1, self.reads.load(SeqCst));
        Ok(self.root.clone())
    }

    async fn readiness(&self) -> WriteReadiness { unreachable!() }
    async fn birth(&self, _: DatabaseId, _: [u8; 32]) -> Result<(), MutationError> { unreachable!() }
    async fn open_writer(&self, _: DatabaseId) -> Result<Writer, MutationError> { unreachable!() }
    async fn adopt(&self, _: DatabaseId) -> Result<Writer, MutationError> { unreachable!() }
    async fn state(&self, _: DatabaseId) -> Result<Option<State>, StorageRefusal> { unreachable!() }
    async fn tip(&self, _: DatabaseId) -> Result<Lsn, StorageRefusal> { unreachable!() }
    async fn settle(&self, _: &Claim) -> Result<Settlement, StorageRefusal> { unreachable!() }
    fn verify_commit_proof(&self, _: DatabaseId, _: &CommitProof) -> Result<LogCursor, StorageRefusal> { unreachable!() }
    fn verify_payloads(&self, _: &AppendBatch, _: &CommitProof) -> Result<LogCursor, StorageRefusal> { unreachable!() }
    fn verify_loss(&self, _: DatabaseId, _: &CommitProof) -> Result<LostCut, StorageRefusal> { unreachable!() }
    fn commits(&self, _: SourceId) -> CommitStream { unreachable!() }
    fn admin(&self) -> Admin { unreachable!() }
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) { self.0.fetch_add(1, SeqCst); }
}

#[tokio::test]
async fn fenced_scan_yields_once_per_retry_until_trim_or_exhaustion() {
    let mut born = Born::new().await;
    let (append, _) = born.append(1).await;
    let mut state = Committed::read_through(born.log.as_ref(), &born.codec, &born.catalogs, WINDOW, Lsn(1), None)
        .await.map_err(|error| error.into_anomaly()).unwrap();
    let root = born.trim(&state, append.cursor()).await;
    for installed in [None, Some(root)] {
        let log = Fenced { reads: 0.into(), checks: 0.into(), root: installed };
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let mut verify = Some(Lsn(1));
        let mut scan = Box::pin(state.scan(&log, &born.codec, Lsn(2), &mut verify));
        let retries = if log.root.is_some() { 0 } else { 32 };
        for count in 1..=retries {
            assert!(scan.as_mut().poll(&mut cx).is_pending());
            assert_eq!(log.reads.load(SeqCst), count);
            assert_eq!(log.checks.load(SeqCst), count);
            assert_eq!(wakes.0.load(SeqCst), count);
        }
        let outcome = scan.as_mut().poll(&mut cx);
        if log.root.is_some() {
            assert!(matches!(outcome, Poll::Ready(Err(WarmStop::Trimmed(Lsn(2))))));
        } else {
            assert!(matches!(outcome, Poll::Ready(Err(WarmStop::Failed(e))) if e.code == rtdb_log::errors::WRITER_FENCED));
        }
        drop(scan);
        assert_eq!(log.reads.load(SeqCst), retries + 1);
        assert_eq!(log.checks.load(SeqCst), retries + 1);
        assert_eq!(wakes.0.load(SeqCst), retries);
        assert_eq!(verify, Some(Lsn(1)));
        assert_eq!(state.head, Lsn(1));
    }
}
