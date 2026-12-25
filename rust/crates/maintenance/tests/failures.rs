use rtdb_value::ordered::StructFields;
use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::build_event_batch, ipc::write_file, metadata::MetadataBuilder, page_directory::PageDirectory};
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_value::object::{PhysicalObjectName, published_object_key};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
use rtdb_catalog::CatalogEvent;
use rtdb_catalog::TrieCatalog;
use rtdb_catalog::TableCatalog;
use rtdb_maintenance::{CompactionFailure, MergeConfig, SegmentCompactor, available_jobs};
use rtdb_blob::{BlobStore, FamilySpace, ReadContext, StorageRoot, error::Error as StorageError, key::ObjectKey, memory::MemoryBlobStore};
use rtdb_unit_store::{StoredUnit, unit_name::UnitName, unit_store::{PlaintextTier, UnitStore}};
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory}, id::{Iid, TableRef}, time::Interval, logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value, coord::Version},
    rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_catalog::publish::Publication,
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

fn denied() -> Anomaly {
    Anomaly::from_code(rtdb_value::error::Code::new("rtdb.storage/permission-denied", rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied)), "https://user:secret@provider.invalid/object?token=secret")
        .with_context("key", "tables/foo/meta/l01-rc-b00.arrow".into()).with_context("operation", "put_file".into())
}

fn input_name(sequence: u64) -> ObjectName {
    let database_id = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
    PhysicalObjectName { database_id, sequence }.history_name()
}

/// The descriptor of the unit `name` as its store recorded it: the digest of its stored bytes and its plaintext length.
fn stored_unit(name: ObjectName, stored: StoredUnit) -> publication::PhysicalObject {
    publication::PhysicalObject { sealed: None, name: Some(name.into()), sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length), version: None }
}

fn flushed_catalog(store: &Arc<UnitStore>, tables: TableCatalog, file: publication::File) -> BoundedCatalog {
    let table_oid = tables.entry(&TableRef::new("public", "foo")).unwrap().oid;
    let catalog = BoundedCatalog::empty(SpaceId([1; 32]), tables, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let flush = Publication { table_oid, base: rtdb_value::coord::Lsn(1), inputs: Vec::new(),
        tail: Some((Version(0), Version(1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
        drop_markers_below: None, absorbs_erase: None, horizon: None };
    let record = PublishRecord::fixture(&flush, vec![file]).unwrap();
    catalog.step(Version(2), &CatalogEvent::Publish(record)).unwrap()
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
    let misleading = Anomaly::from_code(rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), "PermissionDenied");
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

struct DenyUpload { local: bool, armed: AtomicBool, uploads: Mutex<Vec<ObjectKey>> }

impl DenyUpload {
    fn upload(&self, stored: &ObjectKey) -> rtdb_blob::Result<()> {
        let Some(key) = stored.as_str().strip_prefix(FamilySpace::Unit.prefix()).and_then(|key| key.strip_prefix('/')) else { return Ok(()) };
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
    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_blob::Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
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
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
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
        let rows = [StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(1))])), recency: None }];
        let data = build_event_batch(&rows, Some(StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))])), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()); metadata.write_leaf(&data).unwrap();
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let data = Bytes::from(write_file(&data.schema(), &[data], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        let directory = PageDirectory::capture_bytes(&data, &MemoryBudget::new(1 << 20)).unwrap();
        let metadata = Bytes::from(metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
        let unit = |name: ObjectName| UnitName::new(ObjectKey::new(published_object_key(name).unwrap()).unwrap()).unwrap();
        let data = store.put_unit(&unit(input_name(1)), &ARROW_FILE, data).await.unwrap();
        let metadata = store.put_unit(&unit(input_name(2)), &ARROW_FILE, metadata).await.unwrap();
        let file = publication::File { data: Some(stored_unit(input_name(1), data)),
            metadata: Some(stored_unit(input_name(2), metadata)),
            trie_key: Some(input.to_string()), ..Default::default() };
        deny.armed.store(true, Ordering::SeqCst);
        let tables = TableCatalog::default().with_seeded_table(table.clone(), ["value".into()]).unwrap();
        let objects: Arc<UnitStore> = store.clone();
        let catalog = flushed_catalog(&objects, tables.clone(), file);
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys())));
        let memory = MemoryBudget::new(64 << 20);
        let executor = Arc::new(SegmentCompactor::new(rtdb_value::coord::DatabaseId([1; 16]), objects, state, memory.clone(),
            MergeConfig { temporary_directory: temporary.path().into(), ..Default::default() }, rtdb_effects::system::monotonic()).unwrap());
        let job = available_jobs(&catalog).await.unwrap().pop().unwrap();
        let error = executor.execute(&job, &CancellationToken::new()).await.unwrap_err();
        assert_eq!(error.category(), AnomalyCategory::Forbidden); assert_eq!(error.code.name, "rtdb.storage/permission-denied");
        let uploads = deny.uploads.lock().unwrap().clone();
        let [data_key, metadata_key] = uploads.as_slice() else { panic!("expected one data and one metadata upload") };
        assert_eq!(error.context["key"], metadata_key.to_string()); assert_eq!(error.context["operation"], "put_file");
        assert_eq!(error.context.contains_key("path"), local);
        assert!(error.message.as_deref().is_some_and(|message| message.contains("secret endpoint token")));
        assert!(store.head(data_key).await.is_ok()); assert!(matches!(store.head(metadata_key).await, Err(StorageError::MissingObject(_))));
        let event = CompactionFailure::new(&table, &output, &error);
        assert_eq!(event.table, "public/foo"); assert_eq!(event.output_trie_key, output.to_string());
        assert_eq!(event.object_key.as_deref(), Some(metadata_key.as_str())); assert_eq!(event.operation.as_deref(), Some("put_file"));
        assert!(event.permission_denied); assert_eq!(event.anomaly_category, AnomalyCategory::Forbidden);
        let mut encoded = Vec::new(); event.write_json_line(&mut encoded).unwrap();
        assert!(!String::from_utf8(encoded).unwrap().contains("secret"));
        assert_eq!(memory.used_bytes(), 0); assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0);
    }
}
