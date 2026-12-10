use rtdb_value::ordered::StructFields;
use std::sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}};
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::build_event_batch, ipc::write_file, metadata::MetadataBuilder};
use rtdb_fold_persisted::catalog::{PublishRecord, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_columnar::object_keys::{PhysicalObjectName, published_object_key};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogEvent, PageCache};
use rtdb_fold_persisted::catalog::TrieCatalog;
use rtdb_fold_persisted::catalog::Decision;
use rtdb_fold_persisted::catalog::TableCatalog;
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionExecutor, CompactionFailure, CompactionJob, CompactionObserver, CompactionPublisher, MergeConfig, SegmentCompactor};
use rtdb_blob::{BlobStore, ReadContext, StorageRoot, UNIT_SPACE_PREFIX, error::Error as StorageError, key::ObjectKey, memory::MemoryBlobStore};
use rtdb_unit_store::{StoredUnit, unit_name::UnitName, unit_store::{PlaintextTier, UnitStore}};
use rtdb_seal::layout::FIXED;
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{Iid, TableRef}, time::Interval, logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value, coord::Version},
    rtdb_budget::kernel::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_fold_persisted::catalog::publish::Publication,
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
    Anomaly::from_code(rtdb_value::error::Code::new("rtdb.storage/permission-denied", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "https://user:secret@provider.invalid/object?token=secret")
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

/// The descriptor of the unit `name` as its store recorded it: the digest of its stored bytes and its plaintext length.
fn stored_unit(name: ObjectName, stored: StoredUnit) -> publication::PhysicalObject {
    publication::PhysicalObject { sealed: None, name: Some(name.into()), sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length), version: None }
}

fn flushed_catalog(store: &Arc<UnitStore>, tables: TableCatalog, file: publication::File) -> Arc<FixedCatalog> {
    let table_oid = tables.entry(&TableRef::new("public", "foo")).unwrap().oid;
    let catalog = BoundedCatalog::empty(SpaceId([1; 32]), tables, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let flush = Publication { table_oid, base: rtdb_value::coord::Lsn(1), inputs: Vec::new(),
        tail: Some((Version(0), Version(1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
        drop_markers_below: None, absorbs_erase: None, horizon: None };
    let record = PublishRecord::new(&flush, vec![file]).unwrap();
    Arc::new(FixedCatalog(Arc::new(catalog.step(Version(2), &CatalogEvent::Publish(record)).unwrap())))
}

fn one_flushed_job() -> Arc<FixedCatalog> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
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
    let known = CompactionFailure::new(&table, &output, &Anomaly::from_code(rtdb_value::error::Code::new("test/hash", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "abc"));
    assert_eq!(known.message_sha256.as_deref(), Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    let misleading = Anomaly::from_code(rtdb_value::error::Code::new("test/other", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "PermissionDenied");
    assert!(!CompactionFailure::new(&table, &output, &misleading).permission_denied);
    let invalid = misleading.with_context("operation", "https://secret.invalid".into()).with_context("key", "https://secret.invalid/object".into());
    let invalid = CompactionFailure::new(&table, &output, &invalid);
    assert!(invalid.operation.is_none()); assert!(invalid.object_key.is_none());
}

#[test]
fn absent_messages_have_no_digest_and_empty_messages_hash_empty_bytes() {
    let table = TableRef::new("public", "foo"); let output: TrieKey = "l01-rc-b00".parse().unwrap();
    const TEST_ERROR: rtdb_value::error::Code =
        rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
    let absent = CompactionFailure::new(&table, &output, &Anomaly { message: None, ..Anomaly::from_code(TEST_ERROR, "") });
    assert!(absent.message_sha256.is_none());
    let json = serde_json::to_value(&absent).unwrap();
    assert_eq!(json.get("message_sha256"), Some(&serde_json::Value::Null));
    assert!(json.get("message").is_none());
    let empty = CompactionFailure::new(&table, &output, &Anomaly::from_code(rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), ""));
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
        error: Anomaly::from_code(rtdb_value::error::Code::new("test/cancelled", rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled)), "The job was cancelled"),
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
    assert_eq!(request.await.unwrap_err().code.name, "rtdb.maintenance/closed");
    let events = observer.events(); assert_eq!(events.len(), 1);
    assert_eq!(events[0].anomaly_code, "rtdb.storage/permission-denied"); assert!(events[0].permission_denied);
}

#[tokio::test]
async fn cooperative_executor_cancellation_is_joined_without_a_failure_event() {
    for error in [Anomaly::from_code(rtdb_unit_store::errors::MAINTENANCE_CLOSED, "Maintenance scope ended"),
        Anomaly::from_code(rtdb_value::error::Code::new("test/interrupted", rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled)), "Interrupted compaction")] {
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
        let closed = request.await.unwrap_err();
        assert_eq!(closed.code.name, "rtdb.maintenance/closed");
        assert!(closed.is(&rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled)));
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
    assert_eq!(request.await.unwrap_err().code.name, "rtdb.maintenance/closed");
    assert_eq!(publisher.dropped.load(Ordering::SeqCst), 1); assert!(observer.events().is_empty());
}
struct FailedPublisher(AtomicUsize);
#[async_trait]
impl CompactionPublisher for FailedPublisher {
    async fn publish(&self, _: PublishRecord) -> Result<Decision> {
        self.0.fetch_add(1, Ordering::SeqCst); Err(Anomaly::from_code(rtdb_value::error::Code::new("test/publication-failed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "append failed"))
    }
}

#[tokio::test]
async fn publication_failure_is_observed_as_its_own_actual_anomaly() {
    let observer = Arc::new(Recorder::default()); let publisher = Arc::new(FailedPublisher(AtomicUsize::new(0)));
    let (driver, handle) = CompactionDriver::new(one_flushed_job(), Arc::new(SuccessfulJob), publisher.clone(), 1, 1, false).unwrap();
    let cancel = CancellationToken::new(); let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
    assert_eq!(handle.compact_all().await.unwrap_err().code.name, "test/publication-failed");
    cancel.cancel(); task.await.unwrap().unwrap();
    assert_eq!(publisher.0.load(Ordering::SeqCst), 1);
    let events = observer.events(); assert_eq!(events.len(), 1);
    assert_eq!(events[0].anomaly_code, "test/publication-failed"); assert!(!events[0].permission_denied);
    assert!(events[0].operation.is_none()); assert!(events[0].object_key.is_none());
}

/// A provider that, once armed, accepts the first unit upload and refuses every later one, as a provider denying a
/// compaction's metadata upload after accepting its data; `local` refuses as a local disk does, naming a path.
struct DenyUpload { local: bool, armed: AtomicBool, uploads: Mutex<Vec<ObjectKey>> }

impl DenyUpload {
    fn upload(&self, stored: &ObjectKey) -> rtdb_blob::Result<()> {
        let Some(key) = stored.as_str().strip_prefix(UNIT_SPACE_PREFIX).and_then(|key| key.strip_prefix('/')) else { return Ok(()) };
        if !self.armed.load(Ordering::SeqCst) { return Ok(()) }
        let key = ObjectKey::new(key)?;
        let mut uploads = self.uploads.lock().unwrap();
        uploads.push(key.clone());
        if uploads.len() == 1 { return Ok(()) }
        Err(if self.local {
            StorageError::Io { path: key.as_str().into(), source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "secret endpoint token").into() }
        } else {
            StorageError::PermissionDenied { key: key.to_string(), message: "secret endpoint token".into() }
        })
    }
}

struct Denying { inner: Arc<dyn BlobStore>, deny: Arc<DenyUpload> }

#[async_trait]
impl BlobStore for Denying {
    fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_blob::Result<rtdb_blob::CreateOutcome> {
        self.deny.upload(key)?;
        self.inner.create(key, bytes).await
    }
    async fn replace(&self, key: &ObjectKey, tag: &rtdb_blob::Tag, bytes: Bytes) -> rtdb_blob::Result<rtdb_blob::ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_blob::Result<bool> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> rtdb_blob::Result<Bytes> { self.inner.read(key, range, ctx).await }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_blob::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_blob::Result<Option<(Bytes, rtdb_blob::Tag)>> { self.inner.get_tagged(key, ctx).await }
    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> rtdb_blob::Result<rtdb_blob::ListPage> { self.inner.list_page(prefix, continuation, limit, ctx).await }
    async fn stage(&self, key: &ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_blob::Result<rtdb_blob::UploadToken> {
        self.deny.upload(key)?;
        self.inner.stage(key, payload).await
    }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<()> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
}

/// A writer of the sealed units of a memory leaf whose every upload passes `deny`.
fn denying_units(deny: &Arc<DenyUpload>) -> Arc<UnitStore> {
    let leaf = MemoryBlobStore::new("deny-upload");
    let deny = Arc::clone(deny);
    let (opened, _) = leaf.open_decorated(&StorageRoot::root(), |inner| Arc::new(Denying { inner, deny }) as Arc<dyn BlobStore>).unwrap();
    let (units, _) = UnitStore::open_provider(opened, rtdb_keys::memory::boot_clock_keyrings(), PlaintextTier::Off).unwrap();
    rtdb_unit_store::memory::publisher(&units, rtdb_unit_store::memory::WRITER_LINEAGE)
}

#[tokio::test]
async fn actual_metadata_upload_failure_preserves_storage_anomaly_and_emits_the_requested_relative_key() {
    for local in [false, true] {
        let temporary = tempfile::tempdir().unwrap();
        let table = TableRef::new("public", "foo");
        let input = TrieKey::l0(Version(1)).unwrap();
        let output = TrieKey::compacted(1, None, Vec::new(), [&input]).unwrap();
        let deny = Arc::new(DenyUpload { local, armed: AtomicBool::new(false), uploads: Mutex::new(Vec::new()) });
        let store = denying_units(&deny);
        let rows = [StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(1))])), recency: None }];
        let data = build_event_batch(&rows, Some(StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))])), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()); metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let data = Bytes::from(write_file(&data.schema(), &[data]).unwrap());
        let metadata = Bytes::from(metadata.write().unwrap());
        let unit = |name: ObjectName| UnitName::new(ObjectKey::new(published_object_key(name).unwrap()).unwrap()).unwrap();
        let data = store.put_unit(&unit(input_name(1)), &ARROW_FILE, data).await.unwrap();
        let metadata = store.put_unit(&unit(input_name(2)), &FIXED, metadata).await.unwrap();
        let file = publication::File { data: Some(stored_unit(input_name(1), data)),
            metadata: Some(stored_unit(input_name(2), metadata)),
            trie_key: Some(input.to_string()), ..Default::default() };
        deny.armed.store(true, Ordering::SeqCst);
        let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
        let objects: Arc<UnitStore> = store.clone();
        let catalog = flushed_catalog(&objects, tables.clone(), file);
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys())));
        let memory = MemoryBudget::new(64 << 20);
        let executor = Arc::new(SegmentCompactor::new(objects, state, memory.clone(),
            MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() }).unwrap());
        let observer = Arc::new(Recorder::default());
        let (driver, handle) = CompactionDriver::new(catalog, executor, Arc::new(RejectPublication), 1, 1, false).unwrap();
        let cancel = CancellationToken::new(); let task = tokio::spawn(driver.with_observer(observer.clone()).run(cancel.clone()));
        let error = handle.compact_all().await.unwrap_err(); cancel.cancel(); task.await.unwrap().unwrap();
        assert_eq!(error.category(), AnomalyCategory::Forbidden); assert_eq!(error.code.name, "rtdb.storage/permission-denied");
        let uploads = deny.uploads.lock().unwrap().clone();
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
