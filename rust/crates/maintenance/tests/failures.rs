use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use rtdb_value::ordered::StructFields;
use std::{path::Path, sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}}};
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::build_event_batch, ipc::write_file, metadata::MetadataBuilder};
use rtdb_fold_persisted::catalog::{PublishRecord, proto::publication};
use rtdb_columnar::object_keys::{PhysicalObjectName, TrieKey, published_object_key};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogEvent, PageCache};
use rtdb_fold_persisted::catalog::TrieCatalog;
use rtdb_fold_persisted::catalog::Decision;
use rtdb_fold_persisted::catalog::TableCatalog;
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionExecutor, CompactionFailure, CompactionJob, CompactionObserver, CompactionPublisher, MergeConfig, SegmentCompactor};
use rtdb_store::memory::MemoryStore;
use rtdb_store::StoredObject;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::ReservedReads;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{Iid, TableRef}, time::Interval, logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value, coord::Version},
    rtdb_budget::kernel::{DatabaseId, ObjectName, ObjectRef, Publication},
};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Recorder(Mutex<Vec<CompactionFailure>>);
impl CompactionObserver for Recorder {
    fn failed(&self, failure: &CompactionFailure) { self.0.lock().unwrap().push(failure.clone()); }
}
impl Recorder { fn events(&self) -> Vec<CompactionFailure> { self.0.lock().unwrap().clone() } }

fn denied() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.storage/permission-denied", "https://user:secret@provider.invalid/object?token=secret")
        .with_context("key", "tables/foo/meta/l01-rc-b00.arrow".into()).with_context("operation", "put_file".into())
}

struct FixedCatalog(Arc<BoundedCatalog>);

impl CatalogSource for FixedCatalog {
    fn catalog(&self) -> Arc<BoundedCatalog> { Arc::clone(&self.0) }
}

fn input_name(sequence: u64) -> ObjectName {
    let database_id = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
    PhysicalObjectName { database_id, sequence }.history_name()
}

fn stored_object(name: ObjectName, bytes: &[u8]) -> publication::PhysicalObject {
    publication::PhysicalObject { sealed: None, name: Some(name.into()), sha256: Some(Sha256::digest(bytes).to_vec()),
        length: Some(bytes.len() as u64), version: None }
}

fn flushed_catalog(store: &Arc<dyn ObjectStore>, tables: TableCatalog, file: publication::File) -> Arc<FixedCatalog> {
    let table_oid = tables.entry(&TableRef::new("public", "foo")).unwrap().oid;
    let catalog = BoundedCatalog::empty(DatabaseId([1; 32]), tables, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let flush = Publication { table_oid, base: rtdb_value::coord::Lsn(1), inputs: Vec::new(),
        tail: Some((Version(0), Version(1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
        drop_markers_below: None, absorbs_erase: None, horizon: None };
    let record = PublishRecord::new(&flush, vec![file]).unwrap();
    Arc::new(FixedCatalog(Arc::new(catalog.step(Version(2), &CatalogEvent::Publish(record)).unwrap())))
}

fn one_flushed_job() -> Arc<FixedCatalog> {
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let file = publication::File { data: Some(stored_object(input_name(1), &[1])),
        metadata: Some(stored_object(input_name(2), &[2])),
        trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()), ..Default::default() };
    flushed_catalog(&store, TableCatalog::default().with_entries_for([TableRef::new("public", "foo")]).unwrap(), file)
}

struct FailedJob { error: Anomaly, calls: AtomicUsize }
#[async_trait]
impl CompactionExecutor for FailedJob {
    async fn execute(&self, _: &CompactionJob, _: &CancellationToken) -> Result<PublishRecord> {
        self.calls.fetch_add(1, Ordering::SeqCst); Err(self.error.clone())
    }
}

struct RejectPublication;
#[async_trait]
impl CompactionPublisher for RejectPublication {
    async fn publish(&self, _: PublishRecord) -> Result<Decision> { panic!("A failed executor cannot publish") }
}

#[test]
fn failure_json_has_typed_identity_and_sha256_without_raw_messages_or_arbitrary_context() {
    let table = TableRef::new("public", "foo"); let output: TrieKey = "l01-rc-b00".parse().unwrap();
    let error = denied().with_context("endpoint", "https://user:secret@provider.invalid".into());
    let event = CompactionFailure::new(&table, &output, &error);
    let mut bytes = Vec::new(); event.write_json_line(&mut bytes).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["event"], "compaction_failed"); assert_eq!(json["table"], "public/foo");
    assert_eq!(json["output_trie_key"], "l01-rc-b00");
    assert_eq!(json["anomaly_code"], "rtdb.storage/permission-denied"); assert_eq!(json["anomaly_category"], "forbidden");
    assert_eq!(json["operation"], "put_file"); assert_eq!(json["object_key"], "tables/foo/meta/l01-rc-b00.arrow");
    assert_eq!(json["permission_denied"], true);
    assert_eq!(json["message_sha256"].as_str().unwrap().len(), 64);
    assert_eq!(json.as_object().unwrap().len(), 9);
    let text = String::from_utf8(bytes).unwrap();
    assert!(!text.contains("secret")); assert!(!text.contains("provider.invalid")); assert!(!text.contains("endpoint"));
    let known = CompactionFailure::new(&table, &output, &Anomaly::fault("test/hash", "abc"));
    assert_eq!(known.message_sha256.as_deref(), Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    let misleading = Anomaly::new(AnomalyCategory::Forbidden, "test/other", "PermissionDenied");
    assert!(!CompactionFailure::new(&table, &output, &misleading).permission_denied);
    let invalid = misleading.with_context("operation", "https://secret.invalid".into()).with_context("key", "https://secret.invalid/object".into());
    let invalid = CompactionFailure::new(&table, &output, &invalid);
    assert!(invalid.operation.is_none()); assert!(invalid.object_key.is_none());
}

#[test]
fn absent_messages_have_no_digest_and_empty_messages_hash_empty_bytes() {
    let table = TableRef::new("public", "foo"); let output: TrieKey = "l01-rc-b00".parse().unwrap();
    let absent = CompactionFailure::new(&table, &output, &Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", None));
    assert!(absent.message_sha256.is_none());
    let json = serde_json::to_value(&absent).unwrap();
    assert_eq!(json.get("message_sha256"), Some(&serde_json::Value::Null));
    assert!(json.get("message").is_none());
    let empty = CompactionFailure::new(&table, &output, &Anomaly::fault("test/error", ""));
    assert_eq!(empty.message_sha256.as_deref(), Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"));
}

#[test]
fn json_sink_reports_write_errors_to_its_caller() {
    struct Broken;
    impl std::io::Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> { Err(std::io::Error::other("sink closed")) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let event = CompactionFailure::new(&TableRef::new("public", "foo"), &"l01-rc-b00".parse().unwrap(), &denied());
    assert!(event.write_json_line(Broken).is_err());
}

#[tokio::test]
async fn suppressed_job_failure_emits_once_across_later_signals_and_compact_all_requests() {
    let executor = Arc::new(FailedJob { error: denied(), calls: AtomicUsize::new(0) });
    let observer = Arc::new(Recorder::default());
    let (driver, handle) = CompactionDriver::new(one_flushed_job(), executor.clone(), Arc::new(RejectPublication), 1, 2, false).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
    for _ in 0..2 {
        handle.signal_block();
        assert_eq!(handle.compact_all().await.unwrap_err(), denied());
    }
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    assert_eq!(observer.events().len(), 1);
    cancel.cancel(); task.await.unwrap().unwrap();
    assert_eq!(observer.events().len(), 1);
}

struct CancelThenFail { started: Semaphore, cancelling: Semaphore, release: Semaphore, error: Anomaly }
#[async_trait]
impl CompactionExecutor for CancelThenFail {
    async fn execute(&self, _: &CompactionJob, cancellation: &CancellationToken) -> Result<PublishRecord> {
        self.started.add_permits(1);
        cancellation.cancelled().await;
        self.cancelling.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Err(self.error.clone())
    }
}

#[tokio::test]
async fn two_databases_share_a_slot_until_cancelled_uploads_finish() {
    let slots = Arc::new(Semaphore::new(1));
    let first = Arc::new(CancelThenFail {
        started: Semaphore::new(0), cancelling: Semaphore::new(0), release: Semaphore::new(0),
        error: Anomaly::new(AnomalyCategory::Interrupted, "test/cancelled", "The job was cancelled"),
    });
    let second = Arc::new(FailedJob { error: denied(), calls: AtomicUsize::new(0) });
    let (first_driver, _first_handle) = CompactionDriver::new(one_flushed_job(), first.clone(), Arc::new(RejectPublication), 2, 1, false).unwrap();
    let (second_driver, second_handle) = CompactionDriver::new(one_flushed_job(), second.clone(), Arc::new(RejectPublication), 2, 1, false).unwrap();
    let first_cancel = CancellationToken::new();
    let second_cancel = CancellationToken::new();
    let first_run = tokio::spawn(first_driver.with_job_slots(slots.clone()).run(first_cancel.clone()));
    let mut second_run = Box::pin(second_driver.with_job_slots(slots.clone()).run(second_cancel.clone()));

    let before_release = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        first.started.acquire().await.unwrap().forget();
        let waiting = futures::poll!(second_run.as_mut()).is_pending();
        let before_cancel = second.calls.load(Ordering::SeqCst);
        first_cancel.cancel();
        first.cancelling.acquire().await.unwrap().forget();
        let still_waiting = waiting && futures::poll!(second_run.as_mut()).is_pending();
        (waiting, still_waiting, before_cancel, second.calls.load(Ordering::SeqCst), slots.available_permits())
    }).await;

    first_cancel.cancel();
    first.release.add_permits(1);
    first_run.await.unwrap().unwrap();
    assert_eq!(before_release.unwrap(), (true, true, 0, 0, 0));
    let mut completion = Box::pin(second_handle.compact_all());
    assert!(futures::poll!(completion.as_mut()).is_pending());
    assert!(futures::poll!(second_run.as_mut()).is_pending());
    let (run, outcome) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(second_run, async {
            let outcome = completion.await;
            second_cancel.cancel();
            outcome
        })
    }).await.unwrap();
    run.unwrap();
    assert_eq!(outcome.unwrap_err(), denied());
    assert_eq!(second.calls.load(Ordering::SeqCst), 1);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn shutdown_reports_actual_worker_failure_after_joining_and_does_not_report_it_twice() {
    let executor = Arc::new(CancelThenFail { started: Semaphore::new(0), cancelling: Semaphore::new(0), release: Semaphore::new(0), error: denied() });
    let observer = Arc::new(Recorder::default());
    let (driver, handle) = CompactionDriver::new(one_flushed_job(), executor.clone(), Arc::new(RejectPublication), 1, 1, false).unwrap();
    let cancel = CancellationToken::new();
    let mut task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
    let mut request = Box::pin(handle.compact_all()); assert!(futures::poll!(request.as_mut()).is_pending());
    executor.started.acquire().await.unwrap().forget();
    cancel.cancel(); executor.cancelling.acquire().await.unwrap().forget();
    assert!(futures::poll!(&mut task).is_pending()); assert!(observer.events().is_empty());
    executor.release.add_permits(1); task.await.unwrap().unwrap();
    assert_eq!(request.await.unwrap_err().code, "rtdb.maintenance/closed");
    let events = observer.events(); assert_eq!(events.len(), 1);
    assert_eq!(events[0].anomaly_code, "rtdb.storage/permission-denied"); assert!(events[0].permission_denied);
}

#[tokio::test]
async fn cooperative_executor_cancellation_is_joined_without_a_failure_event() {
    for error in [Anomaly::fault("rtdb.maintenance/closed", "Maintenance scope ended"),
        Anomaly::new(AnomalyCategory::Interrupted, "test/interrupted", "Interrupted compaction")] {
        let executor = Arc::new(CancelThenFail { started: Semaphore::new(0), cancelling: Semaphore::new(0), release: Semaphore::new(0), error });
        let observer = Arc::new(Recorder::default());
        let (driver, handle) = CompactionDriver::new(one_flushed_job(), executor.clone(), Arc::new(RejectPublication), 1, 1, false).unwrap();
        let cancel = CancellationToken::new();
        let mut task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
        let mut request = Box::pin(handle.compact_all()); assert!(futures::poll!(request.as_mut()).is_pending());
        executor.started.acquire().await.unwrap().forget();
        cancel.cancel(); executor.cancelling.acquire().await.unwrap().forget();
        assert!(futures::poll!(&mut task).is_pending()); assert!(observer.events().is_empty());
        executor.release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
        assert_eq!(request.await.unwrap_err().code, "rtdb.maintenance/closed");
        assert!(observer.events().is_empty());
    }
}

struct SuccessfulJob;
#[async_trait]
impl CompactionExecutor for SuccessfulJob {
    async fn execute(&self, job: &CompactionJob, _: &CancellationToken) -> Result<PublishRecord> {
        PublishRecord::new(&Publication { table_oid: rtdb_format::catalog::entry::FIRST_TABLE_OID, base: rtdb_value::coord::Lsn(job.base().0), inputs: job.names().collect(),
            tail: None, outputs: Vec::new(), drop_markers_below: None, absorbs_erase: None, horizon: None }, Vec::new())
    }
}

struct PublicationScope(Arc<AtomicUsize>);
impl Drop for PublicationScope { fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); } }
struct PendingPublisher { started: Semaphore, dropped: Arc<AtomicUsize> }
#[async_trait]
impl CompactionPublisher for PendingPublisher {
    async fn publish(&self, _: PublishRecord) -> Result<Decision> {
        let _scope = PublicationScope(Arc::clone(&self.dropped));
        self.started.add_permits(1);
        futures::future::pending().await
    }
}

#[tokio::test]
async fn cancelling_pending_publication_releases_its_future_without_a_failure_event() {
    let publisher = Arc::new(PendingPublisher { started: Semaphore::new(0), dropped: Arc::new(AtomicUsize::new(0)) });
    let observer = Arc::new(Recorder::default());
    let (driver, handle) = CompactionDriver::new(one_flushed_job(), Arc::new(SuccessfulJob), publisher.clone(), 1, 1, false).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
    let mut request = Box::pin(handle.compact_all()); assert!(futures::poll!(request.as_mut()).is_pending());
    publisher.started.acquire().await.unwrap().forget();
    assert_eq!(publisher.dropped.load(Ordering::SeqCst), 0);
    cancel.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    assert_eq!(request.await.unwrap_err().code, "rtdb.maintenance/closed");
    assert_eq!(publisher.dropped.load(Ordering::SeqCst), 1); assert!(observer.events().is_empty());
}
struct FailedPublisher(AtomicUsize);
#[async_trait]
impl CompactionPublisher for FailedPublisher {
    async fn publish(&self, _: PublishRecord) -> Result<Decision> {
        self.0.fetch_add(1, Ordering::SeqCst); Err(Anomaly::fault("test/publication-failed", "append failed"))
    }
}

#[tokio::test]
async fn publication_failure_is_observed_as_its_own_actual_anomaly() {
    let observer = Arc::new(Recorder::default()); let publisher = Arc::new(FailedPublisher(AtomicUsize::new(0)));
    let (driver, handle) = CompactionDriver::new(one_flushed_job(), Arc::new(SuccessfulJob), publisher.clone(), 1, 1, false).unwrap();
    let cancel = CancellationToken::new(); let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
    assert_eq!(handle.compact_all().await.unwrap_err().code, "test/publication-failed");
    cancel.cancel(); task.await.unwrap().unwrap();
    assert_eq!(publisher.0.load(Ordering::SeqCst), 1);
    let events = observer.events(); assert_eq!(events.len(), 1);
    assert_eq!(events[0].anomaly_code, "test/publication-failed"); assert!(!events[0].permission_denied);
    assert!(events[0].operation.is_none()); assert!(events[0].object_key.is_none());
}

struct DenyUpload { inner: MemoryStore, local: bool, uploads: Mutex<Vec<ObjectKey>> }
#[async_trait]
impl rtdb_store::ObjectStore for DenyUpload {
    async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<StoredObject> { self.inner.head(key).await }
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
        match read {
            ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            read => self.inner.read_object(key, read).await,
        }
    }
    async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        self.inner.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, value: Bytes, precondition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> { self.inner.put_if(key, value, precondition, staging).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> {
        self.inner.put_file(key, source, staging).await
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> { self.inner.delete(key).await }
}

#[async_trait]
impl ObjectStore for DenyUpload {
    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let stored = rtdb_unit_store::StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }
    async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, form: rtdb_columnar::page_layout::ObjectForm, source: &Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let key = name.key();
        self.uploads.lock().unwrap().push(key.clone());
        if matches!(form, rtdb_columnar::page_layout::ObjectForm::Opaque) {
            return Err(if self.local {
                StorageError::Io { path: source.into(), source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "secret endpoint token").into() }
            } else {
                StorageError::PermissionDenied { key: key.to_string(), message: "secret endpoint token".into() }
            });
        }
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| StorageError::Task(error.to_string()))??;
        self.put_file(name.key(), source, rtdb_store::UploadStaging::Plain).await?;
        Ok(rtdb_unit_store::StoredUnit { sha256, length, sealed: None })
    }
}

#[async_trait::async_trait]
impl ReservedReads for DenyUpload {
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &rtdb_store::ExpectedObject) -> rtdb_blob::error::Result<()> { self.inner.prefetch_sealed(key, expected).await }
}

#[tokio::test]
async fn actual_metadata_upload_failure_preserves_storage_anomaly_and_emits_the_requested_relative_key() {
    for local in [false, true] {
        let temporary = tempfile::tempdir().unwrap();
        let table = TableRef::new("public", "foo");
        let input = TrieKey::l0(Version(1)).unwrap();
        let output = TrieKey::compacted(1, None, Vec::new(), [&input]).unwrap();
        let store = Arc::new(DenyUpload { inner: MemoryStore::default(), local, uploads: Mutex::new(Vec::new()) });
        let rows = [StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(1))])), recency: None }];
        let data = build_event_batch(&rows, Some(StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))])), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()); metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let data = Bytes::from(write_file(&data.schema(), &[data]).unwrap());
        let metadata = Bytes::from(metadata.write().unwrap());
        let file = publication::File { data: Some(stored_object(input_name(1), &data)),
            metadata: Some(stored_object(input_name(2), &metadata)),
            trie_key: Some(input.to_string()), ..Default::default() };
        store.put(&ObjectKey::new(published_object_key(input_name(1)).unwrap()).unwrap(), data).await.unwrap();
        store.put(&ObjectKey::new(published_object_key(input_name(2)).unwrap()).unwrap(), metadata).await.unwrap();
        let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
        let objects: Arc<dyn ObjectStore> = store.clone();
        let catalog = flushed_catalog(&objects, tables.clone(), file);
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys())));
        let memory = MemoryBudget::new(64 << 20);
        let executor = Arc::new(SegmentCompactor::new(objects, state, memory.clone(),
            MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() }).unwrap());
        let observer = Arc::new(Recorder::default());
        let (driver, handle) = CompactionDriver::new(catalog, executor, Arc::new(RejectPublication), 1, 1, false).unwrap();
        let cancel = CancellationToken::new(); let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
        let error = handle.compact_all().await.unwrap_err(); cancel.cancel(); task.await.unwrap().unwrap();
        assert_eq!(error.category(), AnomalyCategory::Forbidden); assert_eq!(error.code, "rtdb.storage/permission-denied");
        let uploads = store.uploads.lock().unwrap().clone();
        let [data_key, metadata_key] = uploads.as_slice() else { panic!("expected one data and one metadata upload") };
        assert_eq!(error.context["key"], metadata_key.to_string()); assert_eq!(error.context["operation"], "put_file");
        assert_eq!(error.context.contains_key("path"), local);
        assert!(error.message.as_deref().is_some_and(|message| message.contains("secret endpoint token")));
        assert!(store.head(data_key).await.is_ok()); assert!(matches!(store.head(metadata_key).await, Err(StorageError::MissingObject(_))));
        let events = observer.events(); assert_eq!(events.len(), 1);
        assert_eq!(events[0].table, "public/foo"); assert_eq!(events[0].output_trie_key, output.to_string());
        assert_eq!(events[0].object_key.as_deref(), Some(metadata_key.as_str())); assert_eq!(events[0].operation.as_deref(), Some("put_file"));
        assert!(events[0].permission_denied); assert_eq!(events[0].anomaly_category, AnomalyCategory::Forbidden);
        let mut encoded = Vec::new(); events[0].write_json_line(&mut encoded).unwrap();
        assert!(!String::from_utf8(encoded).unwrap().contains("secret"));
        assert_eq!(memory.used_bytes(), 0); assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0);
    }
}
