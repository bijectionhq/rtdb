use std::{sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}}, task::Poll};
use async_trait::async_trait;
use rtdb_format::{keys::TrieKey, log::proto::{self, publication}};
use rtdb_index::{TableCatalog, catalog::{BoundedCatalog, CatalogEvent, Decision, PageCache}};
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionExecutor, CompactionJob, CompactionPublisher, CycleDriver, CycleWorker, available_jobs};
use rtdb_storage::{MemoryStore, ObjectStore};
use rtdb_trie::metadata::{FileClass, FileMeta};
use rtdb_types::{Anomaly, Result, TableRef, kernel::{Incarnation, ObjectName, ObjectRef, Pos, Publication}};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

fn name(seq: u64) -> ObjectName { ObjectName { incarnation: Incarnation([7; 32]), seq } }

/// A catalog source whose catalog the test's publisher steps, as the writer folds read-back publications.
struct Catalogs { catalog: Mutex<Arc<BoundedCatalog>>, calls: AtomicUsize }

impl Catalogs {
    fn new() -> Arc<Self> {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(Incarnation([1; 32]), TableCatalog::default(), &store, PageCache::new(1 << 20));
        Arc::new(Self { catalog: Mutex::new(Arc::new(catalog)), calls: AtomicUsize::new(0) })
    }

    fn current(&self) -> Arc<BoundedCatalog> { Arc::clone(&self.catalog.lock().unwrap()) }

    fn step(&self, publication: Publication, files: Vec<FileMeta>) -> Decision {
        let mut catalog = self.catalog.lock().unwrap();
        let at = Pos(catalog.at().0 + 2);
        let decision = catalog.decide(at, &publication);
        if decision == Decision::Applied {
            *catalog = Arc::new(catalog.step(at, &CatalogEvent::Publish(publication, files)).unwrap());
        }
        decision
    }

    /// Flushes one level-0 file of `public.foo`.
    fn flush(&self, seq: u64) {
        let table = TableRef::new("public", "foo");
        let flushed = self.current().flushed(&table).unwrap_or(Pos(0));
        let file = FileMeta { object: ObjectRef { name: name(seq), digest: [seq as u8; 32] }, level: 0, part: Vec::new(), class: FileClass::L0 };
        let publication = Publication { table, base: flushed, inputs: Vec::new(), tail: Some((flushed, Pos(flushed.0 + 1))),
            outputs: vec![file.object], drop_markers_below: None, absorbs_erase: None };
        assert_eq!(self.step(publication, vec![file]), Decision::Applied);
    }
}

impl CatalogSource for Catalogs {
    fn catalog(&self) -> Arc<BoundedCatalog> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.current()
    }
}

struct FailingExecutor(AtomicUsize);
#[async_trait]
impl CompactionExecutor for FailingExecutor {
    async fn execute(&self, _: &CompactionJob, _: &CancellationToken) -> Result<proto::Publication> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(Anomaly::fault("test/job-failed", "job failed"))
    }
}
struct Publisher;
#[async_trait]
impl CompactionPublisher for Publisher {
    async fn publish(&self, _: proto::Publication) -> Result<Decision> { panic!("Failed jobs must not publish") }
}

#[tokio::test]
async fn later_compact_all_reports_the_same_failure_without_retrying_the_job() {
    let catalogs = Catalogs::new();
    catalogs.flush(1);
    let executor = Arc::new(FailingExecutor(AtomicUsize::new(0)));
    let (driver, handle) = CompactionDriver::new(catalogs, executor.clone(), Arc::new(Publisher), 2, 8, false).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    for _ in 0..2 { assert_eq!(handle.compact_all().await.unwrap_err().code, "test/job-failed"); }
    assert_eq!(executor.0.load(Ordering::SeqCst), 1);
    cancel.cancel();
    task.await.unwrap().unwrap();
}

/// Writes nothing: names one fresh level-1 output per job.
struct NamingExecutor(AtomicUsize);
#[async_trait]
impl CompactionExecutor for NamingExecutor {
    async fn execute(&self, job: &CompactionJob, _: &CancellationToken) -> Result<proto::Publication> {
        let seq = 1000 + self.0.fetch_add(1, Ordering::SeqCst) as u64;
        let mut wire = proto::Publication::from(Publication { table: job.table.clone(), base: job.base, inputs: job.names().collect(),
            tail: None, outputs: vec![ObjectRef { name: name(seq), digest: [1; 32] }], drop_markers_below: None, absorbs_erase: None });
        wire.outputs[0].trie_key = Some(job.output.to_string());
        Ok(wire)
    }
}

struct ApplyingPublisher(Arc<Catalogs>);
#[async_trait]
impl CompactionPublisher for ApplyingPublisher {
    async fn publish(&self, wire: proto::Publication) -> Result<Decision> {
        let files = wire.outputs.iter().map(|file: &publication::File| {
            let key: TrieKey = file.trie_key.as_deref().unwrap().parse()?;
            Ok(FileMeta { object: ObjectRef::try_from(file.clone())?, level: key.level() as u32, part: key.part().to_vec(), class: FileClass::Current })
        }).collect::<Result<Vec<_>>>()?;
        Ok(self.0.step(Publication::try_from(wire)?, files))
    }
}

#[tokio::test]
async fn manual_compaction_schedules_only_during_a_request() {
    let catalogs = Catalogs::new();
    catalogs.flush(1);
    assert_eq!(available_jobs(&catalogs.current()).await.unwrap().len(), 1);
    let (driver, handle) = CompactionDriver::new(catalogs.clone(), Arc::new(NamingExecutor(AtomicUsize::new(0))),
        Arc::new(ApplyingPublisher(Arc::clone(&catalogs))), 1, 1, true).unwrap();
    let cancel = CancellationToken::new();
    let mut run = Box::pin(driver.run(cancel.clone()));
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(catalogs.calls.load(Ordering::SeqCst), 0);
    handle.signal_block();
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(catalogs.calls.load(Ordering::SeqCst), 0);

    let mut request = Box::pin(handle.compact_all());
    assert!(futures::poll!(request.as_mut()).is_pending());
    // The requested job runs on a thread of its own, so the driver is driven until the request completes.
    let completed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Poll::Ready(result) = futures::poll!(request.as_mut()) { break result; }
            assert!(futures::poll!(run.as_mut()).is_pending());
            tokio::task::yield_now().await;
        }
    }).await.expect("the requested compaction completes");
    assert_eq!(completed, Ok(()));
    assert!(available_jobs(&catalogs.current()).await.unwrap().is_empty());
    let calls = catalogs.calls.load(Ordering::SeqCst);
    assert!(calls > 0);

    catalogs.flush(2);
    handle.signal_block();
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(catalogs.calls.load(Ordering::SeqCst), calls);
    assert_eq!(available_jobs(&catalogs.current()).await.unwrap().len(), 1);
    cancel.cancel();
    run.await.unwrap();
}

struct GatedCycle { started: Semaphore, release: Semaphore, calls: AtomicUsize }
#[async_trait]
impl CycleWorker for GatedCycle {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        tokio::select! {
            _ = cancellation.cancelled() => Err(Anomaly::fault("test/cancelled", "cancelled")),
            permit = self.release.acquire() => { permit.unwrap().forget(); Ok(()) }
        }
    }
}

#[tokio::test]
async fn concurrent_gc_awaiters_receive_a_cycle_started_after_their_arrival() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 8).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    handle.signal();
    worker.started.acquire().await.unwrap().forget();
    let mut first = Box::pin(handle.await_cycle());
    let mut second = Box::pin(handle.await_cycle());
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    worker.started.acquire().await.unwrap().forget();
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    first.await.unwrap(); second.await.unwrap();
    assert_eq!(worker.calls.load(Ordering::SeqCst), 2);
    cancel.cancel(); task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disabled_gc_accepts_admin_requests_and_cancellation_completes_waiters() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), false, 8).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut awaiter = Box::pin(handle.await_cycle());
    assert!(futures::poll!(awaiter.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    cancel.cancel();
    assert_eq!(awaiter.await.unwrap_err().code, "rtdb.maintenance/closed");
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn request_capacity_includes_awaiters_already_received_by_the_driver() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 1).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut first = Box::pin(handle.await_cycle());
    assert!(futures::poll!(first.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    let mut second = Box::pin(handle.await_cycle());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), first).await.unwrap().unwrap();
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    worker.release.add_permits(1);
    second.await.unwrap();
    cancel.cancel();
    task.await.unwrap().unwrap();
}
