use rtdb_unit_store::provider_publication::ProviderPublication;
use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use std::{fmt, future::{Future, poll_fn}, pin::Pin, sync::{Arc, atomic::{AtomicUsize, Ordering}}, task::Poll, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore as ProviderStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart, memory::InMemory, path::Path};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::position::S3ObjectNamespace};
use rtdb_store::{error::Error, key::ObjectKey};
use rtdb_unit_store::{IoRegion, ReadReservation, ReservedReads, publication_log::PublicationLog};
use rtdb_unit_store::remote::{CellPublication, CellWrites, ClassicUploadInventory, ProviderVersioning, PublicationMode, PublicationResult, PublicationUploads, RemoteStore};
use tokio::sync::Semaphore;

#[derive(Debug)]
struct Gate { entered: Semaphore, release: Semaphore }

impl Gate {
    fn new() -> Arc<Self> { Arc::new(Self { entered: Semaphore::new(0), release: Semaphore::new(0) }) }
    async fn enter(&self) {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
    async fn arrived(&self) { bounded(self.entered.acquire()).await.unwrap().forget(); }
    fn release(&self) { self.release.add_permits(1); }
}

#[derive(Debug, Default)]
struct Hooks {
    multipart_start: Option<Arc<Gate>>,
    copy: Option<Arc<Gate>>,
    abort: Option<Arc<Gate>>,
    delete: Option<Arc<Gate>>,
    read: Option<Arc<Gate>>,
    read_body: Option<Arc<Gate>>,
    fail_part: Option<usize>,
    fail_abort: bool,
    fail_delete: bool,
    fail_copy: bool,
    lose_put_reply: bool,
    fail_before_put: bool,
    forget_put_witness: bool,
    fail_first_publication_abort: bool,
    deny_list: bool,
    put_version: Option<&'static str>,
    read_version: Option<&'static str>,
    head_version: Option<&'static str>,
    put_etag: Option<&'static str>,
    read_etag: Option<&'static str>,
    head_etag: Option<&'static str>,
}

#[derive(Debug, Default)]
struct Observed {
    calls: AtomicUsize,
    publication_aborts: AtomicUsize,
    parts: AtomicUsize,
    completed: AtomicUsize,
    abort_calls: AtomicUsize,
    aborts_completed: AtomicUsize,
    deletes_completed: AtomicUsize,
    copies_completed: AtomicUsize,
}

#[derive(Debug)]
struct ControlledStore {
    inner: Arc<InMemory>,
    hooks: Arc<Hooks>,
    observed: Arc<Observed>,
    uploads: std::sync::Mutex<std::collections::BTreeMap<String, (Path, uuid::Uuid)>>,
}

impl ControlledStore {
    fn new(hooks: Hooks) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()), hooks: Arc::new(hooks), observed: Arc::new(Observed::default()),
            uploads: Default::default(),
        })
    }
    fn called(&self) { self.observed.calls.fetch_add(1, Ordering::SeqCst); }
}

impl fmt::Display for ControlledStore {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result { output.write_str("controlled in-memory provider") }
}

#[async_trait]
impl ProviderStore for ControlledStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, mut options: PutOptions) -> object_store::Result<PutResult> {
        self.called();
        if self.hooks.fail_before_put {
            return Err(injected("provider publication is unconfirmed"));
        }
        if self.hooks.forget_put_witness {
            options.attributes = Default::default();
        }
        let mut result = self.inner.put_opts(location, payload, options).await?;
        if let Some(version) = self.hooks.put_version { result.version = Some(version.into()); }
        if let Some(etag) = self.hooks.put_etag { result.e_tag = Some(etag.into()); }
        if self.hooks.lose_put_reply {
            return Err(injected("lost publication reply"));
        }
        Ok(result)
    }
    async fn put_multipart_opts(&self, location: &Path, options: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.called();
        let inner = self.inner.put_multipart_opts(location, options).await?;
        if let Some(gate) = &self.hooks.multipart_start { gate.enter().await; }
        Ok(Box::new(ControlledUpload { inner, hooks: Arc::clone(&self.hooks), observed: Arc::clone(&self.observed), next_part: 1 }))
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.called();
        if !options.head { if let Some(gate) = &self.hooks.read { gate.enter().await; } }
        let version = if options.head { self.hooks.head_version } else { self.hooks.read_version };
        let etag = if options.head { self.hooks.head_etag } else { self.hooks.read_etag };
        let gate = if options.head { None } else { self.hooks.read_body.clone() };
        let mut result = self.inner.get_opts(location, options).await?;
        if let Some(gate) = gate {
            let GetResultPayload::Stream(body) = result.payload else { unreachable!("in-memory provider returns a stream") };
            result.payload = GetResultPayload::Stream(futures::stream::once(async move {
                gate.enter().await;
                Ok::<_, object_store::Error>(body)
            }).try_flatten().boxed());
        }
        if let Some(version) = version { result.meta.version = Some(version.into()); }
        if let Some(etag) = etag { result.meta.e_tag = Some(etag.into()); }
        Ok(result)
    }
    fn delete_stream(&self, locations: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        let (inner, hooks, observed) = (Arc::clone(&self.inner), Arc::clone(&self.hooks), Arc::clone(&self.observed));
        locations.then(move |location| {
            let (inner, hooks, observed) = (Arc::clone(&inner), Arc::clone(&hooks), Arc::clone(&observed));
            async move {
                let location = location?;
                observed.calls.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &hooks.delete { gate.enter().await; }
                if hooks.fail_delete { return Err(injected("injected delete failure")); }
                inner.delete(&location).await?;
                observed.deletes_completed.fetch_add(1, Ordering::SeqCst);
                Ok(location)
            }
        }).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.called();
        if self.hooks.deny_list {
            let path = prefix.map(ToString::to_string).unwrap_or_default();
            return futures::stream::once(async move { Err(object_store::Error::PermissionDenied {
                path, source: Box::new(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "injected list denial")),
            }) }).boxed();
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.called(); self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.called();
        if let Some(gate) = &self.hooks.copy { gate.enter().await; }
        if self.hooks.fail_copy { return Err(injected("injected copy failure")); }
        self.inner.copy_opts(from, to, options).await?;
        self.observed.copies_completed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl PublicationUploads for ControlledStore {
    async fn reserve(&self, path: &Path, attempt: uuid::Uuid) -> rtdb_store::error::Result<String> {
        let upload = format!("upload-{attempt}");
        assert!(self.uploads.lock().unwrap().insert(upload.clone(), (path.clone(), attempt)).is_none());
        Ok(upload)
    }

    async fn complete(&self, path: &Path, upload: &str, bytes: Bytes) -> rtdb_store::error::Result<PublicationResult> {
        let (owner, attempt) = self.uploads.lock().unwrap().get(upload).unwrap().clone();
        assert_eq!(owner, *path);
        let mut options = PutOptions { mode: object_store::PutMode::Create, ..Default::default() };
        options.attributes.insert(object_store::Attribute::Metadata("rtdb-publication".into()), attempt.to_string().into());
        match self.put_opts(path, bytes.into(), options).await {
            Ok(written) => {
                self.uploads.lock().unwrap().remove(upload);
                Ok(PublicationResult::Published { version: written.version, etag: written.e_tag })
            }
            Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => Ok(PublicationResult::Conflict),
            Err(error) => Err(Error::Remote { key: path.to_string(), message: error.to_string() }),
        }
    }

    async fn abort(&self, path: &Path, upload: &str) -> rtdb_store::error::Result<()> {
        let aborts = self.observed.publication_aborts.fetch_add(1, Ordering::SeqCst);
        if self.hooks.fail_first_publication_abort && aborts == 0 {
            return Err(Error::Remote { key: path.to_string(), message: "provider did not confirm abort".into() });
        }
        if let Some((owner, _)) = self.uploads.lock().unwrap().remove(upload) {
            assert_eq!(owner, *path);
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ControlledUpload { inner: Box<dyn MultipartUpload>, hooks: Arc<Hooks>, observed: Arc<Observed>, next_part: usize }

#[async_trait]
impl MultipartUpload for ControlledUpload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        let part = self.next_part; self.next_part += 1;
        self.observed.parts.fetch_add(1, Ordering::SeqCst);
        if self.hooks.fail_part == Some(part) { return Box::pin(async { Err(injected("injected upload part failure")) }); }
        self.inner.put_part(payload)
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let result = self.inner.complete().await?;
        self.observed.completed.fetch_add(1, Ordering::SeqCst);
        Ok(result)
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.observed.abort_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.hooks.abort { gate.enter().await; }
        if self.hooks.fail_abort { return Err(injected("injected abort failure")); }
        self.inner.abort().await?;
        self.observed.aborts_completed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn injected(message: &'static str) -> object_store::Error {
    object_store::Error::Generic { store: "remote-lifetime-test", source: Box::new(std::io::Error::other(message)) }
}

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), future).await.expect("controlled I/O did not finish")
}

#[tokio::test]
async fn a_tail_read_answers_the_size_and_the_last_bytes_in_one_request() {
    let provider = ControlledStore::new(Hooks::default());
    provider.inner.put(&Path::from("trie"), Bytes::from((0..100u8).collect::<Vec<_>>()).into()).await.unwrap();
    let remote = RemoteStore::new(provider.clone(), None);
    let key = ObjectKey::new("trie").unwrap();
    let (size, tail) = bounded(remote.get_tail(&key, 10)).await.unwrap();
    assert_eq!((size, tail.as_ref()), (100, &(90..100u8).collect::<Vec<_>>()[..]));
    assert_eq!(provider.observed.calls.load(Ordering::SeqCst), 1);
    let (size, whole) = bounded(remote.get_tail(&key, 1000)).await.unwrap();
    assert_eq!((size, whole.len()), (100, 100), "a tail longer than the object is the whole object");
    assert!(matches!(bounded(remote.get_tail(&ObjectKey::new("absent").unwrap(), 10)).await, Err(Error::MissingObject(_))));
}

#[derive(Default)]
struct PublicationInventory {
    pending: std::sync::Mutex<std::collections::BTreeMap<uuid::Uuid, (ObjectKey, String)>>,
}

#[async_trait]
impl PublicationLog for PublicationInventory {
    async fn admit(&self, key: &ObjectKey, attempt: uuid::Uuid, upload: &str) -> rtdb_store::error::Result<()> {
        assert!(self.pending.lock().unwrap().insert(attempt, (key.clone(), upload.to_owned())).is_none());
        Ok(())
    }

    async fn settle(&self, key: &ObjectKey, attempt: uuid::Uuid, upload: &str, submitted: bool) -> rtdb_store::error::Result<()> {
        assert!(submitted);
        assert_eq!(self.pending.lock().unwrap().remove(&attempt), Some((key.clone(), upload.to_owned())));
        Ok(())
    }
}

fn logged_region() -> (Arc<IoRegion>, Arc<PublicationInventory>) {
    let mut io = IoRegion::new();
    let db_log = Arc::new(PublicationInventory::default());
    Arc::get_mut(&mut io).unwrap().track_publications(db_log.clone());
    (io, db_log)
}

struct TestVersioning(S3ObjectNamespace);

impl ProviderVersioning for TestVersioning {
    fn namespace(&self) -> &S3ObjectNamespace { &self.0 }

    fn address(&self, path: &Path) -> (S3ObjectNamespace, String) {
        (self.0.clone(), path.to_string())
    }

    fn is_retirement_marker(&self, _attributes: &object_store::Attributes) -> bool { false }
}

fn namespace() -> S3ObjectNamespace {
    S3ObjectNamespace { bucket: "objects".into(), endpoint: None, region: None }
}

fn cell_mode(uploads: Arc<dyn PublicationUploads>, publication: CellPublication) -> PublicationMode {
    PublicationMode::Cell {
        versioning: Arc::new(TestVersioning(namespace())),
        writes: CellWrites::Logged(uploads),
        publication,
    }
}

struct TestInventory { provider: Arc<ControlledStore>, prefix: Option<ObjectKey> }

#[async_trait]
impl ClassicUploadInventory for TestInventory {
    async fn settle_staging_upload(&self, upload: uuid::Uuid, _version: Option<&str>) -> rtdb_store::error::Result<()> {
        let prefix = self.prefix.as_ref().map_or_else(String::new, |prefix| format!("{prefix}/"));
        self.provider.inner.delete(&Path::from(format!("{prefix}.tmp/upload-{upload}"))).await
            .map_err(|error| Error::Task(error.to_string()))
    }
}

fn classic_mode(provider: Arc<ControlledStore>, prefix: Option<ObjectKey>) -> PublicationMode {
    PublicationMode::ClassicS3 {
        versioning: Arc::new(TestVersioning(namespace())),
        inventory: Arc::new(TestInventory { provider, prefix }),
    }
}

#[tokio::test]
async fn a_cached_read_accepts_only_the_publication_address_injected_at_open() {
    use rtdb_unit_store::{cache::BufferPool, disk_cache::DiskCache};

    let provider = ControlledStore::new(Hooks { put_version: Some("version-1"), ..Default::default() });
    let prefix = ObjectKey::new("cell").unwrap();
    let remote = Arc::new(RemoteStore::with_publication(
        provider.clone(), Some(prefix.clone()), IoRegion::new(), classic_mode(provider, Some(prefix)),
    ));
    let key = ObjectKey::new("data/page").unwrap();
    let bytes = Bytes::from_static(b"page");
    let written = remote.put_if(&key, bytes, rtdb_store::Condition::AbsentOrIdentical)
        .await.unwrap().publication(&key).unwrap().unwrap().into_version().unwrap();

    let directory = tempfile::tempdir().unwrap();
    let cache = DiskCache::open(directory.path(), 8 << 20, MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock).unwrap();
    let cached = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let pool = BufferPool::new(cached, 1 << 20, &rtdb_testkit::TestHostClock);
    assert!(!pool.serves_version(&key, &written));

    let pool = pool.with_provider_publication(remote);
    assert!(pool.serves_version(&key, &written));
    assert!(!pool.serves_version(&ObjectKey::new("data/another").unwrap(), &written));
    cache.close_and_wait().await;
}

#[tokio::test]
async fn publication_versions_come_from_the_acknowledgement_or_verified_existing_bytes() {
    let path = ObjectKey::new("data.arrow").unwrap();
    let contents = Bytes::from_static(b"sealed");
    for managed in [false, true] {
        let provider = ControlledStore::new(Hooks {
            put_version: Some("write-version"),
            read_version: Some("retried-version"),
            head_version: Some("unbound-current-version"),
            ..Default::default()
        });
        let prefix = ObjectKey::new("cell").unwrap();
        let (io, db_log) = logged_region();
        let mode = if managed {
            cell_mode(provider.clone(), CellPublication::Versioned)
        } else {
            classic_mode(provider.clone(), Some(prefix.clone()))
        };
        let store = RemoteStore::with_publication(provider, Some(prefix), io.clone(), mode);

        let written = store.put_if(&path, contents.clone(), rtdb_store::Condition::AbsentOrIdentical).await.unwrap().publication(&path).unwrap().unwrap().into_version().unwrap();
        assert_eq!(written.key, "cell/data.arrow");
        assert_eq!(written.version, "write-version", "the provider write acknowledgement supplies the version");
        let retried = store.put_if(&path, contents.clone(), rtdb_store::Condition::AbsentOrIdentical).await.unwrap().publication(&path).unwrap().unwrap().into_version().unwrap();
        assert_eq!(retried.version, "retried-version", "the same read must supply the body and version");
        assert_eq!(retried.namespace, written.namespace);
        assert_eq!(store.retirement_version(&path).await.unwrap().unwrap().version, "unbound-current-version");
        assert!(matches!(store.put_if(&path, Bytes::from_static(b"other"), rtdb_store::Condition::AbsentOrIdentical).await, Ok(rtdb_store::PutOutcome::Conflict)));
        io.close_and_wait().await;
        assert!(db_log.pending.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn multipart_file_publication_reports_the_version_whose_bytes_were_verified() {
    let provider = ControlledStore::new(Hooks {
        put_version: Some("write-version"),
        read_version: Some("verified-version"),
        head_version: Some("unverified-head-version"),
        ..Default::default()
    });
    let store = RemoteStore::with_publication(provider.clone(), None, IoRegion::new(), classic_mode(provider.clone(), None));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("data.arrow");
    let key = ObjectKey::new("data.arrow").unwrap();
    let mut contents = vec![17u8; 1024 * 1024 + 1];
    std::fs::write(&file, &contents).unwrap();

    for _ in 0..2 {
        let publication = store.put_file_with_publication(&key, &file).await.unwrap().publication(&key).unwrap().unwrap().into_version().unwrap();
        assert_eq!(publication.key, key.as_str());
        assert_eq!(publication.version, "verified-version");
    }
    assert_eq!(store.retirement_version(&key).await.unwrap().unwrap().version, "unverified-head-version");
    contents[1024 * 1024] = 29;
    std::fs::write(&file, &contents).unwrap();
    assert!(matches!(store.put_file_with_publication(&key, &file).await, Err(Error::ConflictingObject(_))));
    assert_eq!(paths(&provider.inner).await, ["data.arrow"]);

    let empty = ObjectKey::new("empty.arrow").unwrap();
    std::fs::write(&file, []).unwrap();
    let publication = store.put_file_with_publication(&empty, &file).await.unwrap().publication(&key).unwrap().unwrap().into_version().unwrap();
    assert_eq!(publication.version, "write-version");
}

#[tokio::test]
async fn terminal_publication_carries_the_tag_from_its_acknowledgement_or_confirmed_retry() {
    let path = ObjectKey::new("data.arrow").unwrap();
    let prefix = ObjectKey::new("terminal-root").unwrap();
    let contents = Bytes::from_static(b"sealed");
    let allocation = uuid::Uuid::new_v4();
    let namespace = namespace();
    for lose_put_reply in [false, true] {
        let (io, db_log) = logged_region();
        let provider = ControlledStore::new(Hooks {
            put_etag: Some("\"acknowledged\""), head_etag: Some("\"confirmed\""), read_etag: Some("\"retried\""),
            lose_put_reply, ..Default::default()
        });
        let store = RemoteStore::with_publication(
            provider.clone(), Some(prefix.clone()), io.clone(), cell_mode(provider, CellPublication::Terminal { allocation }),
        );
        let receipt = |etag: &str| Some(rtdb_value::position::PhysicalObjectPublication::Terminal(rtdb_value::position::TerminalObjectPublication {
            namespace: namespace.clone(), key: "terminal-root/data.arrow".into(), allocation, etag: etag.into(),
        }));
        let committed = store.put_if(&path, contents.clone(), rtdb_store::Condition::AbsentOrIdentical).await.unwrap().publication(&path).unwrap();
        assert_eq!(committed, receipt(if lose_put_reply { "\"confirmed\"" } else { "\"acknowledged\"" }));
        assert_eq!(store.put_if(&path, contents.clone(), rtdb_store::Condition::AbsentOrIdentical).await.unwrap().publication(&path).unwrap(), receipt("\"retried\""));
        io.close_and_wait().await;
        assert!(db_log.pending.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn managed_completion_recovers_exact_bytes_or_retires_the_upload() {
    let key = ObjectKey::new("data.arrow").unwrap();
    let contents = Bytes::from_static(b"sealed");
    let prefix = ObjectKey::new("cell").unwrap();
    let (io, db_log) = logged_region();
    let provider = ControlledStore::new(Hooks::default());
    let store = RemoteStore::with_publication(provider.clone(), Some(prefix.clone()), io.clone(), cell_mode(provider, CellPublication::Versioned));
    store.put(&key, contents.clone()).await.unwrap();
    assert!(matches!(
        store.put(&key, Bytes::from_static(b"other")).await,
        Err(Error::ConflictingObject(_))
    ));
    io.close_and_wait().await;
    assert!(db_log.pending.lock().unwrap().is_empty());

    let (io, db_log) = logged_region();
    let provider = ControlledStore::new(Hooks { lose_put_reply: true, head_version: Some("confirmed-attempt-version"), ..Default::default() });
    let store = RemoteStore::with_publication(provider.clone(), Some(prefix.clone()), io.clone(), cell_mode(provider.clone(), CellPublication::Versioned));
    let recovered = store.put_if(&key, contents.clone(), rtdb_store::Condition::AbsentOrIdentical).await.unwrap().publication(&key).unwrap().unwrap().into_version().unwrap();
    assert_eq!(recovered.version, "confirmed-attempt-version");
    io.close_and_wait().await;
    assert!(db_log.pending.lock().unwrap().is_empty());
    assert_eq!(paths(&provider.inner).await, ["cell/data.arrow"]);

    for (hooks, objects) in [
        (Hooks { fail_before_put: true, ..Default::default() }, Vec::<&str>::new()),
        (Hooks { lose_put_reply: true, forget_put_witness: true, ..Default::default() }, vec!["cell/data.arrow"]),
    ] {
        let (io, db_log) = logged_region();
        let provider = ControlledStore::new(hooks);
        let store = RemoteStore::with_publication(provider.clone(), Some(prefix.clone()), io.clone(), cell_mode(provider.clone(), CellPublication::Versioned));
        assert!(matches!(store.put(&key, contents.clone()).await, Err(Error::Remote { .. })));
        io.close_and_wait().await;
        assert!(db_log.pending.lock().unwrap().is_empty());
        assert!(provider.uploads.lock().unwrap().is_empty());
        assert_eq!(paths(&provider.inner).await, objects);
    }
}

#[tokio::test]
async fn expired_fork_uploads_observe_a_lost_reply_and_fence_a_missing_write() {
    use rtdb_store::directory::{Db, RegisterObjects, registers::fork_staging::{ForkStaging, ForkStagingPhase}};
    use rtdb_store::fork_upload::UploadOutcome;
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    for exists in [true, false] {
        let provider = ControlledStore::new(Hooks { lose_put_reply: exists, fail_before_put: !exists, ..Default::default() });
        let remote = RemoteStore::new(provider.clone(), None).with_fork_uploads(provider.clone());
        let registers = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let stages = ForkStaging::new(&registers, "test", Db(Uuid::from_u128(1))).unwrap();
        let attempt = Uuid::from_u128(2);
        let writing = stages.start(stages.prepare(attempt, 50).await.unwrap()).await.unwrap();
        let key = ObjectKey::new("db/fork-image").unwrap();
        assert!(writing.run(remote.put(&key, Bytes::from_static(b"fork"))).await.is_err());
        drop(writing);
        assert!(stages.close_expired(attempt, 50).await.is_err());
        stages.close_expired(attempt, 51).await.unwrap();

        let row = stages.observe(attempt).await.unwrap().unwrap();
        let ForkStagingPhase::Draining { uploads } = row.value else { panic!("expected a closed attempt"); };
        let upload = uploads.values().next().unwrap();
        let outcome = remote.settle_fork_upload(upload).await.unwrap();
        assert_eq!(outcome, if exists { UploadOutcome::Written } else { UploadOutcome::Abandoned });
        assert!(provider.uploads.lock().unwrap().is_empty());
        stages.drain(attempt, &remote).await.unwrap();
        assert!(!stages.has_writers().await.unwrap());
    }
}

#[tokio::test]
async fn a_replacement_can_abort_the_closed_writers_exact_upload() {
    let key = ObjectKey::new("data.arrow").unwrap();
    let prefix = ObjectKey::new("cell").unwrap();
    let (io, db_log) = logged_region();
    let provider = ControlledStore::new(Hooks {
        fail_before_put: true,
        fail_first_publication_abort: true,
        ..Default::default()
    });
    let old = RemoteStore::with_publication(provider.clone(), Some(prefix.clone()), io.clone(), cell_mode(provider.clone(), CellPublication::Versioned));
    assert!(matches!(old.put(&key, Bytes::from_static(b"sealed")).await, Err(Error::Remote { .. })));
    io.close_and_wait().await;
    let pending = db_log.pending.lock().unwrap().clone();
    assert_eq!(pending.len(), 1);
    let (_, (retained_key, upload)) = pending.first_key_value().unwrap();
    assert_eq!(retained_key, &key);
    drop(old);
    drop(io);

    let path = Path::from("cell/data.arrow");
    let other = provider.reserve(&path, uuid::Uuid::new_v4()).await.unwrap();
    provider.abort(&path, upload).await.unwrap();
    let open = provider.uploads.lock().unwrap();
    assert!(!open.contains_key(upload));
    assert!(open.contains_key(&other));
}

struct PublicationGate {
    admission: Arc<Gate>,
    refused: bool,
    settlements: AtomicUsize,
}

#[async_trait]
impl PublicationLog for PublicationGate {
    async fn admit(&self, _key: &ObjectKey, _attempt: uuid::Uuid, _upload: &str) -> rtdb_store::error::Result<()> {
        self.admission.enter().await;
        if self.refused {
            return Err(Error::Task("directory refused the publication".into()));
        }
        Ok(())
    }

    async fn settle(&self, _key: &ObjectKey, _attempt: uuid::Uuid, _upload: &str, submitted: bool) -> rtdb_store::error::Result<()> {
        assert_eq!(submitted, !self.refused);
        self.settlements.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn a_tracked_remote_put_waits_for_durable_admission_before_uploading_payload() {
    for refused in [false, true] {
        let gate = Gate::new();
        let db_log = Arc::new(PublicationGate { admission: gate.clone(), refused, settlements: AtomicUsize::new(0) });
        let mut io = IoRegion::new();
        Arc::get_mut(&mut io).unwrap().track_publications(db_log.clone());
        let provider = ControlledStore::new(Hooks::default());
        let store = RemoteStore::with_publication(provider.clone(), Some(ObjectKey::new("cell").unwrap()), io.clone(), cell_mode(provider.clone(), CellPublication::Versioned));
        let key = ObjectKey::new("data.arrow").unwrap();
        let mut write = Box::pin(store.put(&key, Bytes::from_static(b"sealed")));
        assert_pending(write.as_mut()).await;
        gate.arrived().await;
        assert_eq!(provider.observed.calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.uploads.lock().unwrap().len(), 1);
        gate.release();
        assert_eq!(bounded(write).await.is_err(), refused);
        io.close_and_wait().await;
        assert_eq!(db_log.settlements.load(Ordering::SeqCst), 1);
        assert!(provider.uploads.lock().unwrap().is_empty());
        assert_eq!(provider.observed.calls.load(Ordering::SeqCst), if refused { 0 } else { 1 });
    }
}

async fn assert_pending<F: Future + ?Sized>(mut future: Pin<&mut F>) {
    poll_fn(|context| { assert!(future.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
}

async fn paths(provider: &InMemory) -> Vec<String> {
    let mut paths = provider.list(None).map_ok(|object| object.location.to_string()).try_collect::<Vec<_>>().await.unwrap();
    paths.sort(); paths
}

fn source_file(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.arrow");
    std::fs::write(&path, bytes).unwrap();
    (directory, path)
}

#[tokio::test]
async fn list_denial_keeps_the_relative_requested_directory_under_a_provider_prefix() {
    let provider = ControlledStore::new(Hooks { deny_list: true, ..Default::default() });
    let store = RemoteStore::new(provider, Some(ObjectKey::new("provider/root").unwrap()));
    let directory = ObjectKey::new("tables/foo").unwrap();
    for requested in [Some(&directory), None] {
        let error = store.list(requested).await.unwrap_err();
        let expected = requested.map(ObjectKey::as_str).unwrap_or_default();
        assert!(matches!(&error, Error::PermissionDenied { key, .. } if key == expected));
        let anomaly = rtdb_value::error::Anomaly::from(error);
        assert_eq!(anomaly.category, rtdb_value::error::AnomalyCategory::Forbidden);
        assert_eq!(anomaly.context["key"], expected);
    }
    store.close_and_wait().await;
}

#[cfg(unix)]
#[tokio::test]
async fn cancelled_multipart_waiter_keeps_unlinked_source_and_drains_private_staging_cleanup() {
    let start = Gate::new(); let cleanup = Gate::new();
    let provider = ControlledStore::new(Hooks { multipart_start: Some(Arc::clone(&start)), delete: Some(Arc::clone(&cleanup)), ..Default::default() });
    let store = RemoteStore::new(provider.clone(), Some(ObjectKey::new("db").unwrap()));
    let key = ObjectKey::new("tables/a/data.arrow").unwrap();
    let mut data = vec![17; 5 * 1024 * 1024 + 31]; data[5 * 1024 * 1024] = 29;
    let (_directory, path) = source_file(&data);
    let mut request = Box::pin(store.put_file(&key, &path));
    assert_pending(request.as_mut()).await; start.arrived().await;
    drop(request); std::fs::remove_file(&path).unwrap(); assert!(!path.exists());
    let mut close = Box::pin(store.close_and_wait());
    assert_pending(close.as_mut()).await;
    start.release(); cleanup.arrived().await;
    assert_pending(close.as_mut()).await;
    assert_eq!(provider.observed.parts.load(Ordering::SeqCst), 2);
    assert_eq!(provider.observed.completed.load(Ordering::SeqCst), 1);
    let staged = paths(&provider.inner).await;
    assert_eq!(staged.len(), 2);
    assert!(staged.iter().any(|path| path.starts_with("db/.tmp/upload-")));
    assert_eq!(provider.inner.get(&Path::from("db/tables/a/data.arrow")).await.unwrap().bytes().await.unwrap().as_ref(), data.as_slice());
    cleanup.release(); bounded(close).await;
    assert_eq!(paths(&provider.inner).await, ["db/tables/a/data.arrow"]);
    assert_eq!(provider.observed.deletes_completed.load(Ordering::SeqCst), 1);
    assert_eq!(provider.observed.abort_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancelled_failed_multipart_upload_is_joined_through_abort() {
    let start = Gate::new(); let abort = Gate::new();
    let provider = ControlledStore::new(Hooks { multipart_start: Some(Arc::clone(&start)), abort: Some(Arc::clone(&abort)), fail_part: Some(2), ..Default::default() });
    let store = RemoteStore::new(provider.clone(), Some(ObjectKey::new("db").unwrap()));
    let key = ObjectKey::new("data.arrow").unwrap();
    let (_directory, path) = source_file(&vec![7; 5 * 1024 * 1024 + 1]);
    let mut request = Box::pin(store.put_file(&key, &path));
    assert_pending(request.as_mut()).await; start.arrived().await; drop(request);
    let mut close = Box::pin(store.close_and_wait());
    assert_pending(close.as_mut()).await;
    start.release(); abort.arrived().await;
    assert_pending(close.as_mut()).await;
    assert_eq!(provider.observed.parts.load(Ordering::SeqCst), 2);
    assert_eq!(provider.observed.completed.load(Ordering::SeqCst), 0);
    assert_eq!(provider.observed.abort_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.observed.aborts_completed.load(Ordering::SeqCst), 0);
    assert!(paths(&provider.inner).await.is_empty());
    abort.release(); bounded(close).await;
    assert_eq!(provider.observed.aborts_completed.load(Ordering::SeqCst), 1);
    assert!(paths(&provider.inner).await.is_empty());
}

#[tokio::test]
async fn cancelled_provider_copy_is_joined_by_both_root_regions() {
    let gate = Gate::new();
    let provider = ControlledStore::new(Hooks { copy: Some(Arc::clone(&gate)), ..Default::default() });
    provider.inner.put(&Path::from("source/data.arrow"), Bytes::from_static(b"copied bytes").into()).await.unwrap();
    let source_io = IoRegion::new(); let destination_io = IoRegion::new();
    let source = RemoteStore::new_in(provider.clone(), Some(ObjectKey::new("source").unwrap()), Arc::clone(&source_io));
    let destination = RemoteStore::new_in(provider.clone(), Some(ObjectKey::new("destination").unwrap()), Arc::clone(&destination_io));
    let key = ObjectKey::new("data.arrow").unwrap();
    let mut request = Box::pin(source.copy_to(&key, &destination, &key));
    assert_pending(request.as_mut()).await; gate.arrived().await; drop(request);
    let mut source_close = Box::pin(source_io.close_and_wait());
    let mut destination_close = Box::pin(destination_io.close_and_wait());
    assert_pending(source_close.as_mut()).await; assert_pending(destination_close.as_mut()).await;
    assert!(provider.inner.head(&Path::from("destination/data.arrow")).await.is_err());
    gate.release(); bounded(async { tokio::join!(source_close, destination_close); }).await;
    assert_eq!(provider.observed.copies_completed.load(Ordering::SeqCst), 1);
    assert_eq!(provider.inner.get(&Path::from("destination/data.arrow")).await.unwrap().bytes().await.unwrap().as_ref(), b"copied bytes");
    assert_eq!(paths(&provider.inner).await, ["destination/data.arrow", "source/data.arrow"]);
}

#[tokio::test]
async fn closed_regions_reject_all_requests_without_touching_the_provider() {
    let provider = ControlledStore::new(Hooks::default());
    let io = IoRegion::new(); io.close_and_wait().await;
    let store = RemoteStore::new_in(provider.clone(), None, Arc::clone(&io));
    let key = ObjectKey::new("data.arrow").unwrap();
    let directory = tempfile::tempdir().unwrap(); let missing = directory.path().join("never-opened.arrow");
    assert!(matches!(store.head(&key).await, Err(Error::Closed(_))));
    assert!(matches!(store.read_object(&key, ObjectRead::Whole).await, Err(Error::Closed(_))));
    assert!(matches!(store.read_object(&key, ObjectRead::Range(0..1)).await, Err(Error::Closed(_))));
    assert!(matches!(store.put(&key, Bytes::from_static(b"x")).await, Err(Error::Closed(_))));
    assert!(matches!(store.put_file(&key, &missing).await, Err(Error::Closed(_))));
    assert!(matches!(store.copy(&key, &key).await, Err(Error::Closed(_))));
    assert!(matches!(store.list(None).await, Err(Error::Closed(_))));
    assert!(matches!(store.delete(&key).await, Err(Error::Closed(_))));
    let memory = MemoryBudget::new(8);
    let reservation = ReadReservation::new(1, memory.reserve(1).unwrap());
    assert!(matches!(store.get_reserved_range(&key, 0..1, reservation).await, Err(Error::Closed(_))));
    assert_eq!(memory.used_bytes(), 0);
    let open_io = IoRegion::new();
    let open = RemoteStore::new_in(provider.clone(), None, Arc::clone(&open_io));
    assert!(matches!(store.copy_to(&key, &open, &key).await, Err(Error::Closed(_))));
    assert!(matches!(open.copy_to(&key, &store, &key).await, Err(Error::Closed(_))));
    bounded(open_io.close_and_wait()).await;
    assert_eq!(provider.observed.calls.load(Ordering::SeqCst), 0);
    assert!(!missing.exists());
}

#[tokio::test]
async fn cancelled_reserved_range_keeps_its_charge_until_the_provider_finishes() {
    let gate = Gate::new();
    let provider = ControlledStore::new(Hooks { read: Some(Arc::clone(&gate)), ..Default::default() });
    provider.inner.put(&Path::from("data.arrow"), Bytes::from_static(b"0123456789").into()).await.unwrap();
    let store = RemoteStore::new(provider, None);
    let key = ObjectKey::new("data.arrow").unwrap(); let memory = MemoryBudget::new(8);
    let reservation = ReadReservation::new(4, memory.reserve(4).unwrap());
    let mut request = Box::pin(store.get_reserved_range(&key, 2..6, reservation));
    assert_pending(request.as_mut()).await; gate.arrived().await; drop(request);
    assert_eq!(memory.used_bytes(), 4);
    let mut close = Box::pin(store.close_and_wait());
    assert_pending(close.as_mut()).await; assert_eq!(memory.used_bytes(), 4);
    gate.release(); bounded(close).await;
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn cancelled_remote_body_keeps_its_catalog_owner_until_the_provider_drains() {
    let gate = Gate::new();
    let provider = ControlledStore::new(Hooks { read_body: Some(Arc::clone(&gate)), ..Default::default() });
    provider.inner.put(&Path::from("data.arrow"), Bytes::from_static(b"catalog data").into()).await.unwrap();
    let root = IoRegion::new();
    let store = RemoteStore::new_in(provider, None, root.child());
    let key = ObjectKey::new("data.arrow").unwrap();
    let owner = Arc::new(());
    let held = Arc::downgrade(&owner);
    let mut request = Box::pin(IoRegion::retaining(owner, store.read_object(&key, ObjectRead::FreshExact(12))));
    assert_pending(request.as_mut()).await;
    gate.arrived().await;

    drop(request);
    let mut drain = Box::pin(root.close_and_wait());
    assert_pending(drain.as_mut()).await;
    assert!(held.upgrade().is_some(), "the response body still needs the catalog owner");
    assert!(matches!(store.head(&key).await, Err(Error::Closed(_))));

    gate.release();
    bounded(drain).await;
    assert!(held.upgrade().is_none(), "provider completion must release the last catalog owner");
}

#[tokio::test]
async fn successful_reserved_range_retains_the_charge_after_the_region_drains() {
    let gate = Gate::new();
    let provider = ControlledStore::new(Hooks { read: Some(Arc::clone(&gate)), ..Default::default() });
    provider.inner.put(&Path::from("data.arrow"), Bytes::from_static(b"0123456789").into()).await.unwrap();
    let store = RemoteStore::new(provider, None);
    let key = ObjectKey::new("data.arrow").unwrap(); let memory = MemoryBudget::new(8);
    let reservation = ReadReservation::new(4, memory.reserve(4).unwrap());
    let mut request = Box::pin(store.get_reserved_range(&key, 2..6, reservation));
    assert_pending(request.as_mut()).await; gate.arrived().await;
    assert_eq!(memory.used_bytes(), 4);
    gate.release(); let result = bounded(request).await.unwrap();
    bounded(store.close_and_wait()).await;
    assert_eq!(result.as_slice(), b"2345"); assert_eq!(memory.used_bytes(), 4);
    drop(result); assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn a_range_read_is_one_provider_request_and_still_reports_missing_and_out_of_range_reads() {
    let provider = ControlledStore::new(Hooks::default());
    provider.inner.put(&Path::from("data.arrow"), Bytes::from_static(b"0123456789").into()).await.unwrap();
    let store = RemoteStore::new(Arc::clone(&provider) as Arc<dyn ProviderStore>, None);
    let key = ObjectKey::new("data.arrow").unwrap();
    let calls = || provider.observed.calls.load(Ordering::SeqCst);

    assert_eq!(store.read_object(&key, ObjectRead::Range(2..6)).await.unwrap().as_ref(), b"2345");
    assert_eq!(calls(), 1);
    assert_eq!(store.read_object(&key, ObjectRead::Range(0..10)).await.unwrap().as_ref(), b"0123456789");
    assert_eq!(calls(), 2);

    assert!(matches!(store.read_object(&key, ObjectRead::Range(8..11)).await, Err(Error::InvalidRange { start: 8, end: 11, length: 10, .. })));
    assert!(matches!(store.read_object(&key, ObjectRead::Range(10..12)).await, Err(Error::InvalidRange { length: 10, .. })));
    assert!(matches!(store.read_object(&key, ObjectRead::Range(11..11)).await, Err(Error::InvalidRange { length: 10, .. })));
    assert!(store.read_object(&key, ObjectRead::Range(10..10)).await.unwrap().is_empty());
    let missing = ObjectKey::new("missing.arrow").unwrap();
    assert!(matches!(store.read_object(&missing, ObjectRead::Range(0..4)).await, Err(Error::MissingObject(_))));
}

#[tokio::test]
async fn publication_reports_staging_cleanup_failure_after_destination_is_visible() {
    let provider = ControlledStore::new(Hooks { fail_delete: true, ..Default::default() });
    let store = RemoteStore::new(provider.clone(), Some(ObjectKey::new("db").unwrap()));
    let key = ObjectKey::new("data.arrow").unwrap(); let (_directory, path) = source_file(b"published");
    let error = store.put_file(&key, &path).await.unwrap_err();
    assert!(matches!(error, Error::Remote { message, .. } if message.contains("injected delete failure")));
    assert_eq!(provider.inner.get(&Path::from("db/data.arrow")).await.unwrap().bytes().await.unwrap().as_ref(), b"published");
    let retained = paths(&provider.inner).await;
    assert_eq!(retained.len(), 2); assert!(retained.iter().any(|path| path.starts_with("db/.tmp/upload-")));
    assert_eq!(store.list(None).await.unwrap().iter().map(|object| object.key.as_str()).collect::<Vec<_>>(), ["data.arrow"]);
    bounded(store.close_and_wait()).await;
}

#[tokio::test]
async fn multipart_error_reports_the_abort_failure_and_publication_failure_still_cleans_staging() {
    let provider = ControlledStore::new(Hooks { fail_part: Some(1), fail_abort: true, ..Default::default() });
    let store = RemoteStore::new(provider.clone(), None);
    let key = ObjectKey::new("data.arrow").unwrap(); let (_directory, path) = source_file(b"payload");
    let error = store.put_file(&key, &path).await.unwrap_err();
    assert!(matches!(&error, Error::MultipartAbort { .. }));
    let message = error.to_string();
    assert!(message.contains("injected upload part failure") && message.contains("multipart abort also failed") && message.contains("injected abort failure"));
    assert_eq!(provider.observed.abort_calls.load(Ordering::SeqCst), 1);
    assert!(paths(&provider.inner).await.is_empty());
    bounded(store.close_and_wait()).await;
    let provider = ControlledStore::new(Hooks { fail_copy: true, ..Default::default() });
    let store = RemoteStore::new(provider.clone(), None);
    let error = store.put_file(&key, &path).await.unwrap_err();
    assert!(matches!(error, Error::Remote { message, .. } if message.contains("injected copy failure")));
    assert_eq!(provider.observed.completed.load(Ordering::SeqCst), 1);
    assert_eq!(provider.observed.deletes_completed.load(Ordering::SeqCst), 1);
    assert!(paths(&provider.inner).await.is_empty());
    bounded(store.close_and_wait()).await;
}
