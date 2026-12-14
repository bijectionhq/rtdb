use rtdb_unit_store::unit_store::UnitStore;
use std::{sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}}, task::Poll};
use async_trait::async_trait;
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
use rtdb_catalog::CatalogEvent;
use rtdb_catalog::Decision;
use rtdb_catalog::TableCatalog;
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionExecutor, CompactionJob, CompactionPublisher, CycleDriver, CycleWorker, available_jobs};
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::Version}, rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_catalog::publish::Publication};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([7; 32]), seq } }

/// The descriptor of a file named `seq` under `key`.
fn descriptor(seq: u64, key: &TrieKey) -> publication::File {
    let object = |seq: u64| publication::PhysicalObject { sealed: None, name: Some(name(seq).into()), sha256: Some(vec![seq as u8; 32]), length: Some(10), version: None };
    publication::File { data: Some(object(seq)), metadata: Some(object(seq + 10_000)), trie_key: Some(key.to_string()), ..Default::default() }
}

/// The `Publish` record of `publication`, whose outputs are `files`.
fn record(mut publication: Publication, files: Vec<publication::File>) -> PublishRecord {
    publication.outputs = files.iter().map(|file| ObjectRef::try_from(file).unwrap()).collect();
    PublishRecord::new(&publication, files).unwrap()
}

/// A catalog source whose catalog the test's publisher steps, as the writer folds read-back publications.
struct Catalogs { catalog: Mutex<Arc<BoundedCatalog>>, calls: AtomicUsize }

impl Catalogs {
    fn new() -> Arc<Self> {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let catalog = BoundedCatalog::empty(SpaceId([1; 32]), TableCatalog::default().with_entries_for([TableRef::new("public", "foo")]).unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
        Arc::new(Self { catalog: Mutex::new(Arc::new(catalog)), calls: AtomicUsize::new(0) })
    }

    fn current(&self) -> Arc<BoundedCatalog> { Arc::clone(&self.catalog.lock().unwrap()) }

    fn step(&self, record: PublishRecord) -> Decision {
        let mut catalog = self.catalog.lock().unwrap();
        let at = Version(catalog.at().0 + 2);
        let decision = catalog.decide(at, &record);
        if decision == Decision::Applied {
            *catalog = Arc::new(catalog.step(at, &CatalogEvent::Publish(record)).unwrap());
        }
        decision
    }

    /// Flushes one level-0 file of `public.foo`.
    fn flush(&self, seq: u64) {
        let table = TableRef::new("public", "foo");
        let flushed = self.current().flushed(&table).unwrap_or(Version(0));
        let table_oid = self.current().table_catalog().entry(&table).unwrap().oid;
        let publication = Publication { table_oid, base: rtdb_value::coord::Lsn(flushed.0), inputs: Vec::new(), tail: Some((flushed, Version(flushed.0 + 1))),
            outputs: Vec::new(), drop_markers_below: None, absorbs_erase: None, horizon: None };
        let file = descriptor(seq, &TrieKey::l0(Version(seq)).unwrap());
        assert_eq!(self.step(record(publication, vec![file])), Decision::Applied);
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
    async fn execute(&self, _: &CompactionJob, _: &CancellationToken) -> Result<PublishRecord> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(Anomaly::from_code(rtdb_value::error::Code::new("test/job-failed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "job failed"))
    }
}
struct Publisher;
#[async_trait]
impl CompactionPublisher for Publisher {
    async fn publish(&self, _: PublishRecord) -> Result<Decision> { panic!("Failed jobs must not publish") }
}

#[tokio::test]
async fn later_compact_all_reports_the_same_failure_without_retrying_the_job() {
    let catalogs = Catalogs::new();
    catalogs.flush(1);
    let executor = Arc::new(FailingExecutor(AtomicUsize::new(0)));
    let (driver, handle) = CompactionDriver::new(catalogs, executor.clone(), Arc::new(Publisher), 2, 8, false).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    for _ in 0..2 { assert_eq!(handle.compact_all().await.unwrap_err().code.name, "test/job-failed"); }
    assert_eq!(executor.0.load(Ordering::SeqCst), 1);
    cancel.cancel();
    task.await.unwrap().unwrap();
}

/// Writes nothing: names one fresh level-1 output per job.
struct NamingExecutor(AtomicUsize);
#[async_trait]
impl CompactionExecutor for NamingExecutor {
    async fn execute(&self, job: &CompactionJob, _: &CancellationToken) -> Result<PublishRecord> {
        let seq = 1000 + self.0.fetch_add(1, Ordering::SeqCst) as u64;
        let publication = Publication { table_oid: rtdb_format::catalog::entry::FIRST_TABLE_OID, base: rtdb_value::coord::Lsn(job.base().0), inputs: job.names().collect(),
            tail: None, outputs: Vec::new(), drop_markers_below: None, absorbs_erase: None, horizon: None };
        Ok(record(publication, vec![descriptor(seq, job.output())]))
    }
}

struct ApplyingPublisher(Arc<Catalogs>);
#[async_trait]
impl CompactionPublisher for ApplyingPublisher {
    async fn publish(&self, record: PublishRecord) -> Result<Decision> {
        Ok(self.0.step(record))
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
            _ = cancellation.cancelled() => Err(Anomaly::from_code(rtdb_value::error::Code::new("test/cancelled", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "cancelled")),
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
    assert_eq!(awaiter.await.unwrap_err().code.name, "rtdb.maintenance/closed");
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

#[tokio::test]
async fn automatic_follow_up_does_not_delay_completed_awaiters() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 1).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut request = Box::pin(handle.await_cycle());
    assert!(futures::poll!(request.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    handle.signal();
    worker.release.add_permits(1);
    worker.started.acquire().await.unwrap().forget();
    assert_eq!(futures::poll!(request.as_mut()), Poll::Ready(Ok(())));
    cancel.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disabled_cycles_ignore_signals_received_during_manual_collection() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), false, 1).unwrap();
    let cancel = CancellationToken::new();
    let mut run = Box::pin(driver.run(cancel.clone()));
    let mut request = Box::pin(handle.await_cycle());
    assert!(futures::poll!(request.as_mut()).is_pending());
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    handle.signal();
    worker.release.add_permits(1);
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(futures::poll!(request.as_mut()), Poll::Ready(Ok(())));
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    cancel.cancel();
    run.await.unwrap();
}
