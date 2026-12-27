use std::{
    ops::Range,
    sync::{Arc, Mutex, OnceLock, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bytes::Bytes;
use rtdb_blob::{
    BlobMeta, BlobStore, CreateOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken,
    ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome, StagePayload, StorageRoot, Tag, UploadToken,
    error::{Error, Result},
    key::ObjectKey,
    memory::{FORK_UPLOAD, MemoryBlobStore},
    probe::Probe,
    sha256,
};
use rtdb_keys::names::LineageId;
use rtdb_value::page_layout::FIXED;
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_fork_staging::{
    ForkObligation, ForkUpload, ForkUploadFence, ForkUploadSettler, UploadOutcome, UploadReceipt,
    staging::{ForkStaging, ForkStagingPhase},
};
use rtdb_store::{ObjectRead, register::{Db, RegisterStore}};
use rtdb_unit_store::{
    publication::UploadTag,
    unit_name::UnitName,
    unit_store::{PlaintextTier, UnitStore},
};
use rtdb_value::coord::WriterEpoch;
use tokio::sync::Notify;
use uuid::Uuid;

const LINEAGE: LineageId = LineageId([9; 16]);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    AttachRefused,
    Closed,
    LostAttachReply,
    RivalAttachment,
    Success,
    LostPayloadReply,
    LatePayloadReply,
    DrainedBeforeSend,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Payload {
    SealedBytes,
    SealedFile,
    Birth,
}

#[tokio::test]
async fn fork_payload_waits_for_durable_intent_and_admission() {
    for payload in [Payload::SealedBytes, Payload::SealedFile, Payload::Birth] {
        for scenario in [
            Scenario::AttachRefused, Scenario::Closed, Scenario::LostAttachReply, Scenario::RivalAttachment,
            Scenario::Success, Scenario::LostPayloadReply, Scenario::LatePayloadReply, Scenario::DrainedBeforeSend,
        ] {
            check_first_payload(payload, scenario).await;
        }
    }
}

async fn check_first_payload(payload: Payload, scenario: Scenario) {
    let blob = MemoryBlobStore::new("ns-fork-staging");
    let probe = Probe::new();
    let mut recording = None;
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, _) = blob.open_decorated(rtdb_effects::system::monotonic(), &root, |inner| {
        let provider = Arc::new(RecordingProvider {
            inner: probe.decorate(inner),
            scenario,
            attempt: OnceLock::new(),
            allocated: Notify::new(),
            release_allocation: Notify::new(),
            attaching: Notify::new(),
            rival_won: Notify::new(),
            transferring: Notify::new(),
            release_transfer: Notify::new(),
            payload_calls: AtomicUsize::new(0),
            lose_reply_after: AtomicUsize::new(0),
            token: Mutex::new(None),
            expected: Mutex::new(None),
        });
        recording = Some(provider.clone());
        provider
    }).unwrap();
    let provider = recording.unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();

    let registers = RegisterStore::new(spaces.registers.clone());
    let child = Uuid::from_u128(0x1111);
    let attempt = Uuid::from_u128(0x2222);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let prepared = staging.prepare(attempt, 50).await.unwrap();
    let writer = staging.start(prepared).await.unwrap();
    assert!(provider.attempt.set((staging.clone(), attempt)).is_ok());

    let birth = rtdb_unit_store::passthrough::Passthrough::root_object(
        child, "00000000000000000000/00000000000000000000",
    ).unwrap();
    let key = match payload {
        Payload::Birth => birth.key().clone(),
        Payload::SealedBytes | Payload::SealedFile => ObjectKey::new(format!("~objects/{child}/u0")).unwrap(),
    };
    let plaintext = Bytes::from_static(b"fork-staged-sealed-unit");
    let source = rtdb_scratch::ScratchRegion::new(&std::env::temp_dir(), u64::MAX).unwrap().seal_bytes(&plaintext).unwrap();

    let fork_units = units.clone().confined_to(LINEAGE).with_fork_staging(writer.clone());
    let tag = UploadTag::writer(Arc::new(units.clone()), child, WriterEpoch::GENESIS);
    let (_keys, publication) = fork_units.publication(tag);
    let staged = units.with_fork_staging(writer.clone());
    let write = async {
        if payload == Payload::Birth {
            let other = rtdb_unit_store::passthrough::Passthrough::root_object(
                Uuid::from_u128(0x1112), "00000000000000000000/00000000000000000000",
            ).unwrap();
            assert!(matches!(other.write(&staged, plaintext.clone()).await, Err(Error::InvalidKey(_))));
            return birth.write(&staged, plaintext.clone()).await.map(|()| plaintext.len() as u64);
        }
        let name = UnitName::new(key.clone()).unwrap();
        let stored = if payload == Payload::SealedFile {
            publication.put_unit_scratch(&name, &FIXED, &source).await
        } else {
            publication.put_unit(&name, &FIXED, plaintext.clone()).await
        };
        stored.map(|unit| unit.length)
    };
    let control = async {
        provider.allocated.notified().await;
        let token = provider.token.lock().unwrap().clone().unwrap();
        let phase = staging.observe(attempt).await.unwrap().unwrap().value;
        let ForkStagingPhase::Writing { uploads, .. } = phase else { panic!("attempt is closed"); };
        let unarmed = uploads.get(&token.id()).unwrap();
        assert_eq!(uploads.len(), 1);
        assert_eq!(unarmed.key, key);
        if payload == Payload::SealedFile {
            assert!(unarmed.length > plaintext.len() as u64);
            assert_ne!(unarmed.digest, rtdb_blob::sha256(&plaintext));
        }
        assert_eq!(unarmed.fence, ForkUploadFence::Unarmed);
        assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 0);
        match scenario {
            Scenario::AttachRefused => probe.fail_next_write("/fork-staging/"),
            Scenario::Closed => {
                staging.close_expired(attempt, 51).await.unwrap();
                staging.drain(attempt, &units).await.unwrap();
            }
            Scenario::LostAttachReply | Scenario::RivalAttachment => provider.lose_reply_after.store(2, Ordering::SeqCst),
            Scenario::Success | Scenario::LostPayloadReply | Scenario::LatePayloadReply | Scenario::DrainedBeforeSend => {}
        }
        provider.release_allocation.notify_one();

        if matches!(scenario, Scenario::AttachRefused | Scenario::Closed) { return; }
        if scenario == Scenario::RivalAttachment {
            provider.attaching.notified().await;
            let allocated = ForkUpload { fence: ForkUploadFence::Allocated(token), ..unarmed.clone() };
            writer.authorize(&allocated).await.unwrap();
            provider.rival_won.notify_one();
            provider.release_transfer.notify_one();
            return;
        }
        provider.transferring.notified().await;
        let phase = staging.observe(attempt).await.unwrap().unwrap().value;
        let ForkStagingPhase::Writing { uploads, .. } = phase else { panic!("attempt is closed"); };
        let armed = uploads.get(&token.id()).unwrap();
        let expected = provider.expected.lock().unwrap().unwrap();
        assert_eq!(expected.length, Some(armed.length));
        assert_eq!(expected.sha256, armed.digest);
        assert_eq!(armed, &ForkUpload { fence: ForkUploadFence::Attached(token), ..unarmed.clone() });
        assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 0);
        if matches!(scenario, Scenario::LatePayloadReply | Scenario::DrainedBeforeSend) {
            staging.close_expired(attempt, 51).await.unwrap();
        }
        if scenario == Scenario::DrainedBeforeSend {
            staging.drain(attempt, &units).await.unwrap();
            assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
            let observed = staging.observe_identified(attempt).await.unwrap().unwrap();
            staging.settle_identified(&observed).await.unwrap();
        }
        provider.release_transfer.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(write, control)
    }).await.unwrap();
    let ctx = ReadContext::foreground();
    match scenario {
        Scenario::AttachRefused | Scenario::Closed => {
            assert!(result.is_err());
            assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 0);
            if scenario == Scenario::AttachRefused {
                assert_eq!(probe.failures(), 1);
                let phase = staging.observe(attempt).await.unwrap().unwrap().value;
                let ForkStagingPhase::Writing { uploads, .. } = phase else { panic!("closed"); };
                let token = provider.token.lock().unwrap().clone().unwrap();
                assert_eq!(uploads[&token.id()].fence, ForkUploadFence::Allocated(token));
                staging.close_expired(attempt, 51).await.unwrap();
                staging.drain(attempt, &units).await.unwrap();
            }
        }
        Scenario::RivalAttachment => {
            assert!(result.is_err());
            assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 0);
            assert!(writer.clone().finish().await.is_err());
            writer.abort().await.unwrap();
            staging.drain(attempt, &units).await.unwrap();
            assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
        }
        Scenario::DrainedBeforeSend => {
            assert!(result.is_err());
            assert!(staging.observe(attempt).await.unwrap().is_none());
            assert!(matches!(units.read_object(&key, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
            if payload == Payload::Birth {
                assert!(birth.write(&staged, plaintext.clone()).await.is_err());
                assert!(matches!(spaces.immutable.head(&key, &ctx).await, Err(Error::MissingObject(_))));
            }
            return;
        }
        Scenario::LatePayloadReply => {
            assert!(result.is_err());
            assert!(writer.finish().await.is_err());
            assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 1);
            staging.drain(attempt, &units).await.unwrap();
        }
        Scenario::LostPayloadReply => {
            assert!(result.is_err());
            assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 1);
            staging.close_expired(attempt, 51).await.unwrap();
            let phase = staging.observe(attempt).await.unwrap().unwrap().value;
            let ForkStagingPhase::Draining { uploads } = phase else { panic!("attempt is open"); };
            let token = provider.token.lock().unwrap().clone().unwrap();
            assert_eq!(uploads[&token.id()].fence, ForkUploadFence::Attached(token));
            let reopened = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
            reopened.drain(attempt, &units).await.unwrap();
            assert_eq!(reopened.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap(), plaintext);
        }
        Scenario::Success | Scenario::LostAttachReply => {
            assert_eq!(result.unwrap(), plaintext.len() as u64);
            assert_eq!(provider.payload_calls.load(Ordering::SeqCst), 1);
            assert_eq!(provider.lose_reply_after.load(Ordering::SeqCst), 0);
            writer.finish().await.unwrap();
            assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap(), plaintext);
        }
    }
    assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
    let intents_dir = ObjectKey::new(format!("intents/{}", child.simple())).unwrap();
    let intents = spaces.immutable.list_all(Some(&intents_dir), &ctx).await.unwrap();
    assert!(intents.is_empty());
}

struct RecordingProvider {
    inner: Arc<dyn BlobStore>,
    scenario: Scenario,
    attempt: OnceLock<(ForkStaging, Uuid)>,
    allocated: Notify,
    release_allocation: Notify,
    attaching: Notify,
    rival_won: Notify,
    transferring: Notify,
    release_transfer: Notify,
    payload_calls: AtomicUsize,
    lose_reply_after: AtomicUsize,
    token: Mutex<Option<ForkUploadToken>>,
    expected: Mutex<Option<ExpectedObject>>,
}

#[async_trait::async_trait]
impl BlobStore for RecordingProvider {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.inner.create(key, bytes).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let lose = key.as_str().contains("/fork-staging/")
            && self.lose_reply_after.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)) == Ok(1);
        if lose && self.scenario == Scenario::RivalAttachment {
            self.attaching.notify_one();
            self.rival_won.notified().await;
            return Err(Error::Remote { key: key.to_string(), message: "attachment outcome unknown".into() });
        }
        let out = self.inner.replace(key, tag, bytes).await?;
        if lose {
            assert!(matches!(out, ReplaceOutcome::Replaced(_)));
            return Err(Error::Remote { key: key.to_string(), message: "lost attach reply".into() });
        }
        Ok(out)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> {
        self.inner.delete_tagged(key, tag).await
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.inner.read(key, range, ctx).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.inner.head(key, ctx).await
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.inner.get_tagged(key, ctx).await
    }

    async fn list_page(&self, prefix: Option<&ObjectKey>, cursor: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        self.inner.list_page(prefix, cursor, limit, ctx).await
    }

    async fn stage(&self, _: &ObjectKey, _: StagePayload) -> Result<UploadToken> {
        self.payload_calls.fetch_add(1, Ordering::SeqCst);
        panic!("fork publication called ordinary payload staging")
    }

    async fn complete(&self, _: &UploadToken) -> Result<CreateOutcome> { unreachable!() }
    async fn abort(&self, _: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { unreachable!() }
    async fn completed(&self, _: &UploadToken) -> Result<Option<BlobMeta>> { unreachable!() }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        let (staging, attempt) = self.attempt.get().unwrap();
        let phase = staging.observe(*attempt).await.unwrap().unwrap().value;
        let ForkStagingPhase::Writing { uploads, .. } = phase else { panic!("attempt is closed"); };
        let upload = &uploads[&id];
        let prefix = if upload.key.as_str().starts_with("db/") {
            "data/test-domain/immutable/"
        } else {
            "data/test-domain/units/"
        };
        assert_eq!(key.as_str().strip_prefix(prefix), Some(upload.key.as_str()));
        assert_eq!(upload.length, size);
        assert_eq!(upload.fence, ForkUploadFence::Unarmed);
        let token = self.inner.allocate_fork(key, id, size).await?;
        *self.token.lock().unwrap() = Some(token.clone());
        self.allocated.notify_one();
        self.release_allocation.notified().await;
        Ok(token)
    }

    async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
        *self.expected.lock().unwrap() = Some(expected);
        self.transferring.notify_one();
        self.release_transfer.notified().await;
        self.payload_calls.fetch_add(1, Ordering::SeqCst);
        let receipt = self.inner.transfer_fork(token, payload, expected).await?;
        if self.scenario == Scenario::LostPayloadReply {
            return Err(Error::Remote { key: token.key().to_string(), message: "lost payload reply".into() });
        }
        Ok(receipt)
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        self.inner.cancel_fork(token).await
    }

    async fn completed_fork(
        &self, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        self.inner.completed_fork(token, expected).await
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

#[tokio::test]
async fn provider_fork_staging_drain_fences_abandoned_upload_and_refuses_post_close_writes() {
    let blob = MemoryBlobStore::new("ns-fork-drain");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), &root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();

    let registers = RegisterStore::new(spaces.registers.clone());
    let child = Uuid::from_u128(0x3333);
    let attempt = Uuid::from_u128(0x4444);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let prepared = staging.prepare(attempt, 50).await.unwrap();
    let writer = staging.start(prepared).await.unwrap();

    let abandoned_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000003333/abandoned").unwrap();
    let full_abandoned = ObjectKey::new(format!("data/test-domain/units/{abandoned_key}")).unwrap();
    let raw_bytes = Bytes::from_static(b"never-completed-sealed-bytes");
    let upload = ForkUpload {
        id: ForkUploadId(Uuid::from_u128(0x5555)),
        key: abandoned_key.clone(),
        length: raw_bytes.len() as u64,
        digest: sha256(&raw_bytes),
        fence: ForkUploadFence::Unarmed,
    };
    writer.admit(&upload).await.unwrap();
    let token = blob.allocate_fork(&full_abandoned, upload.id, upload.length).await.unwrap();
    let allocated = writer.record_allocation(&upload, token.clone()).await.unwrap();
    writer.authorize(&allocated).await.unwrap();

    let late_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000003333/late").unwrap();
    let late_units = units.clone().confined_to(LINEAGE).with_fork_staging(writer.clone());
    let late_tag_store = Arc::new(units.with_fork_staging(writer));
    let other = Uuid::from_u128(0x3334);
    let other_tag = UploadTag::writer(late_tag_store.clone(), other, WriterEpoch::GENESIS).fresh_tracked();
    let (_, other_pub) = late_units.publication(other_tag.clone());
    let other_name = UnitName::new(ObjectKey::new(format!("~objects/{other}/foreign")).unwrap()).unwrap();
    assert!(other_pub.put_unit(&other_name, &FIXED, Bytes::from_static(b"foreign")).await.is_err());
    assert!(other_tag.claimed().unwrap().is_empty());

    staging.close_expired(attempt, 51).await.unwrap();
    let late_tag = UploadTag::writer(late_tag_store, child, WriterEpoch::GENESIS).fresh_tracked();
    let (_keys, late_pub) = late_units.publication(late_tag.clone());
    let refused = late_pub.put_unit(&UnitName::new(late_key.clone()).unwrap(), &FIXED, Bytes::from_static(b"too-late"))
        .await.unwrap_err();
    assert!(matches!(refused, Error::Anomaly(error) if error.code == rtdb_fork_staging::staging::staging_pending().code));
    assert!(late_tag.claimed().unwrap().is_empty());
    let ctx = ReadContext::foreground();
    assert!(matches!(
        blob.head(&ObjectKey::new(format!("data/test-domain/units/{late_key}")).unwrap(), &ctx).await,
        Err(Error::MissingObject(_))
    ));

    staging.drain(attempt, &units).await.unwrap();
    assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);

    let expected = ExpectedObject { sha256: upload.digest, length: Some(upload.length) };
    assert!(blob.transfer_fork(&token, StagePayload::Bytes(raw_bytes), expected).await.is_err());
    assert!(matches!(blob.head(&full_abandoned, &ctx).await, Err(Error::MissingObject(_))));
}

#[tokio::test]
async fn unconfirmed_fork_cancel_settles_owned_lost_success_and_keeps_absent_or_other_op_pending() {

    struct UnconfirmedCancelProvider {
        inner: Arc<dyn BlobStore>,
        denied: Arc<AtomicBool>,
        misdirect: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl BlobStore for UnconfirmedCancelProvider {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
            self.inner.allocate_fork(key, id, size).await
        }
        async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
            self.inner.transfer_fork(token, payload, expected).await
        }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
            if self.denied.load(Ordering::SeqCst) {
                return Err(Error::PermissionDenied { key: token.key().to_string(), message: "cancel denied".into() });
            }
            let _ = self.inner.cancel_fork(token).await?;
            Ok(token.reply((), ForkCancellation::Unconfirmed))
        }
        async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
            let mut observed = self.inner.completed_fork(token, expected).await?.open(token, expected)?;
            if self.misdirect.load(Ordering::SeqCst) && let Some(meta) = &mut observed {
                meta.key = ObjectKey::new("data/test-domain/units/other").unwrap();
            }
            Ok(token.reply(expected, observed))
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let blob = MemoryBlobStore::new("ns-fork-unconfirmed");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let denied = Arc::new(AtomicBool::new(false));
    let misdirect = Arc::new(AtomicBool::new(true));
    let (opened, _) = blob
        .open_decorated(rtdb_effects::system::monotonic(), &root, |inner| Arc::new(UnconfirmedCancelProvider {
            inner, denied: denied.clone(), misdirect: misdirect.clone(),
        }))
        .unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();

    let staging = ForkStaging::new(&RegisterStore::new(spaces.registers), "test-domain",
        Db(Uuid::from_u128(0x6666))).unwrap();
    let scope = |upload| staging.obligation(Uuid::from_u128(1), upload).unwrap();
    // 1. Lost success on an S3/Azure-like Unconfirmed provider: THIS exact upload landed,
    //    so completed_fork proves Owned -> settle_fork_upload resolves Committed (not stuck Pending).
    let owned_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000006666/owned").unwrap();
    let full_owned = ObjectKey::new(format!("data/test-domain/units/{owned_key}")).unwrap();
    let bytes = Bytes::from_static(b"s3-lost-success-sealed-bytes");
    let owned_id = ForkUploadId(Uuid::from_u128(0x6661));
    let owned_token = blob.allocate_fork(&full_owned, owned_id, bytes.len() as u64).await.unwrap();
    let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(bytes.len() as u64) };
    let transfer = blob.transfer_fork(&owned_token, StagePayload::Bytes(bytes.clone()), expected).await.unwrap();
    let other_native = blob.allocate_fork(&full_owned, owned_id, bytes.len() as u64).await.unwrap();
    assert!(matches!(transfer.open(&other_native, expected), Err(Error::CorruptUnit { .. })));
    assert!(blob.completed_fork(&other_native, expected).await.unwrap().open(&other_native, expected).unwrap().is_none());
    let wrong_op = ForkUploadToken::mint(ForkUploadId(Uuid::new_v4()), blob.namespace().clone(),
        full_owned.clone(), FORK_UPLOAD, other_native.body(FORK_UPLOAD).unwrap());
    assert!(blob.cancel_fork(&wrong_op).await.is_err());
    let wrong_content = ExpectedObject { sha256: [0; 32], ..expected };
    let reply = blob.completed_fork(&owned_token, expected).await.unwrap();
    assert!(matches!(reply.open(&owned_token, wrong_content), Err(Error::CorruptUnit { .. })));
    let reply = blob.completed_fork(&owned_token, expected).await.unwrap();
    assert!(matches!(reply.open(&other_native, expected), Err(Error::CorruptUnit { .. })));
    let reply = blob.cancel_fork(&other_native).await.unwrap();
    assert!(matches!(reply.open(&wrong_op, ()), Err(Error::CorruptUnit { .. })));
    assert_eq!(blob.cancel_fork(&other_native).await.unwrap().open(&other_native, ()).unwrap(), ForkCancellation::Fenced);
    let owned_upload = ForkUpload {
        id: owned_id,
        key: owned_key,
        length: bytes.len() as u64,
        digest: sha256(&bytes),
        fence: ForkUploadFence::Attached(owned_token),
    };
    let owned_upload = scope(owned_upload);
    assert!(matches!(units.settle_fork_upload(&owned_upload).await, Err(Error::CorruptUnit { .. })));
    misdirect.store(false, Ordering::SeqCst);
    let stale = ForkUpload { fence: ForkUploadFence::Attached(other_native), ..owned_upload.upload().clone() };
    let stale = scope(stale);
    assert!(units.settle_fork_upload(&owned_upload).await.unwrap().into_outcome(&stale).is_none());
    assert_eq!(
        units.settle_fork_upload(&owned_upload).await.unwrap().into_outcome(&owned_upload).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Committed),
    );

    // 2. Absent key with Unconfirmed cancel -> stays Pending (never fabricates Abandoned).
    let racing_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000006666/racing").unwrap();
    let full_racing = ObjectKey::new(format!("data/test-domain/units/{racing_key}")).unwrap();
    let racing_id = ForkUploadId(Uuid::from_u128(0x6662));
    let racing_token = blob.allocate_fork(&full_racing, racing_id, bytes.len() as u64).await.unwrap();
    let racing_upload = ForkUpload {
        id: racing_id,
        key: racing_key,
        length: bytes.len() as u64,
        digest: sha256(&bytes),
        fence: ForkUploadFence::Attached(racing_token),
    };
    let racing_upload = scope(racing_upload);
    assert_eq!(
        units.settle_fork_upload(&racing_upload).await.unwrap().into_outcome(&racing_upload).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Pending),
    );

    // 3. Identical bytes written by ANOTHER upload while our cancel is Unconfirmed -> STILL Pending
    //    so our unfenced upload cannot be dismissed and resurrect the key after erasure.
    blob.create(&full_racing, bytes.clone()).await.unwrap();
    assert_eq!(
        units.settle_fork_upload(&racing_upload).await.unwrap().into_outcome(&racing_upload).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Pending),
    );

    denied.store(true, Ordering::SeqCst);
    assert_eq!(
        units.settle_fork_upload(&owned_upload).await.unwrap().into_outcome(&owned_upload).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Committed),
    );
    assert!(matches!(units.settle_fork_upload(&racing_upload).await, Err(Error::PermissionDenied { .. })));
    denied.store(false, Ordering::SeqCst);

    // 4. Rival bytes at the key while our cancel is Unconfirmed -> STILL Pending (unfenced).
    let rival_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000006666/rival").unwrap();
    let full_rival = ObjectKey::new(format!("data/test-domain/units/{rival_key}")).unwrap();
    let rival_id = ForkUploadId(Uuid::from_u128(0x6663));
    let rival_token = blob.allocate_fork(&full_rival, rival_id, bytes.len() as u64).await.unwrap();
    let rival_upload = ForkUpload {
        id: rival_id,
        key: rival_key,
        length: bytes.len() as u64,
        digest: sha256(&bytes),
        fence: ForkUploadFence::Attached(rival_token),
    };
    let rival_upload = scope(rival_upload);
    blob.create(&full_rival, Bytes::from_static(b"rival-sealed-bytes-mismatch!")).await.unwrap();
    assert_eq!(
        units.settle_fork_upload(&rival_upload).await.unwrap().into_outcome(&rival_upload).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Pending),
    );
}

#[tokio::test]
async fn fenced_fork_settlement_distinguishes_committed_converged_other_conflict_and_abandoned() {

    let blob = MemoryBlobStore::without_native_sha256("ns-fork-fenced-matrix");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), &root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let staging = ForkStaging::new(&RegisterStore::new(spaces.registers), "test-domain",
        Db(Uuid::from_u128(0x8888))).unwrap();
    let scope = |upload| staging.obligation(Uuid::from_u128(1), upload).unwrap();
    let payload = Bytes::from_static(b"fenced-matrix-sealed-bytes");
    let expected = ExpectedObject { sha256: sha256(&payload), length: Some(payload.len() as u64) };

    // 1. Committed (THIS exact upload committed before cancel).
    let k1 = ObjectKey::new("~objects/00000000-0000-0000-0000-000000008888/committed").unwrap();
    let f1 = ObjectKey::new(format!("data/test-domain/units/{k1}")).unwrap();
    let id1 = ForkUploadId(Uuid::from_u128(0x8881));
    let t1 = blob.allocate_fork(&f1, id1, payload.len() as u64).await.unwrap();
    blob.transfer_fork(&t1, StagePayload::Bytes(payload.clone()), expected).await.unwrap();
    let u1 = ForkUpload { id: id1, key: k1, length: payload.len() as u64, digest: sha256(&payload), fence: ForkUploadFence::Attached(t1) };
    let u1 = scope(u1);
    assert_eq!(
        units.settle_fork_upload(&u1).await.unwrap().into_outcome(&u1).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Committed),
    );

    // 2. ConvergedOther (fenced cancellation + identical immutable bytes written by another op).
    let k2 = ObjectKey::new("~objects/00000000-0000-0000-0000-000000008888/other-op").unwrap();
    let f2 = ObjectKey::new(format!("data/test-domain/units/{k2}")).unwrap();
    let id2 = ForkUploadId(Uuid::from_u128(0x8882));
    let t2 = blob.allocate_fork(&f2, id2, payload.len() as u64).await.unwrap();
    blob.create(&f2, payload.clone()).await.unwrap();
    let u2 = ForkUpload { id: id2, key: k2, length: payload.len() as u64, digest: sha256(&payload), fence: ForkUploadFence::Attached(t2) };
    let u2 = scope(u2);
    assert_eq!(
        units.settle_fork_upload(&u2).await.unwrap().into_outcome(&u2).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::ConvergedOther),
    );

    // 3. Conflict (fenced cancellation + rival bytes at the key).
    let k3 = ObjectKey::new("~objects/00000000-0000-0000-0000-000000008888/conflict").unwrap();
    let f3 = ObjectKey::new(format!("data/test-domain/units/{k3}")).unwrap();
    let id3 = ForkUploadId(Uuid::from_u128(0x8883));
    let t3 = blob.allocate_fork(&f3, id3, payload.len() as u64).await.unwrap();
    blob.create(&f3, Bytes::from_static(b"different-length-rival")).await.unwrap();
    let u3 = ForkUpload { id: id3, key: k3, length: payload.len() as u64, digest: sha256(&payload), fence: ForkUploadFence::Attached(t3) };
    let u3 = scope(u3);
    assert_eq!(
        units.settle_fork_upload(&u3).await.unwrap().into_outcome(&u3).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Conflict),
    );

    // 4. Abandoned (fenced cancellation + absent key).
    let k4 = ObjectKey::new("~objects/00000000-0000-0000-0000-000000008888/abandoned").unwrap();
    let f4 = ObjectKey::new(format!("data/test-domain/units/{k4}")).unwrap();
    let id4 = ForkUploadId(Uuid::from_u128(0x8884));
    let t4 = blob.allocate_fork(&f4, id4, payload.len() as u64).await.unwrap();
    let u4 = ForkUpload { id: id4, key: k4, length: payload.len() as u64, digest: sha256(&payload), fence: ForkUploadFence::Attached(t4) };
    let u4 = scope(u4);
    assert_eq!(
        units.settle_fork_upload(&u4).await.unwrap().into_outcome(&u4).unwrap(),
        UploadOutcome::Transfer(rtdb_blob::CancelSettlement::Abandoned),
    );
}

#[tokio::test(start_paused = true)]
async fn interrupted_lookup_and_stalled_cancel_pay_only_the_late_exact_upload_after_restart() {
    struct UnfencedDelayedProvider {
        inner: Arc<dyn BlobStore>,
        stall: Arc<AtomicBool>,
        fence: Arc<AtomicBool>,
        reading: Arc<Notify>,
        foreign_completion: Arc<Mutex<Option<ForkUploadToken>>>,
        pause_payment: AtomicBool,
        lose_retry_reply: AtomicBool,
        paid: Arc<Notify>,
        before_payment: Arc<Notify>,
        resume_payment: Arc<Notify>,
        oversized: Arc<AtomicBool>,
        pause_page: Arc<AtomicBool>,
        between_pages: Arc<Notify>,
        resume_page: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl BlobStore for UnfencedDelayedProvider {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
            if self.pause_payment.swap(false, Ordering::SeqCst) {
                self.before_payment.notify_one();
                self.resume_payment.notified().await;
                assert!(matches!(self.inner.replace(key, tag, bytes).await?, ReplaceOutcome::Conflict));
                self.lose_retry_reply.store(true, Ordering::SeqCst);
                return Ok(ReplaceOutcome::Conflict);
            }
            let outcome = self.inner.replace(key, tag, bytes).await?;
            if self.lose_retry_reply.swap(false, Ordering::SeqCst) {
                assert!(matches!(outcome, ReplaceOutcome::Replaced(_)));
                self.paid.notify_one();
                return std::future::pending().await;
            }
            Ok(outcome)
        }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
            if continuation.is_some() && self.pause_page.swap(false, Ordering::SeqCst) {
                self.between_pages.notify_one();
                self.resume_page.notified().await;
            }
            let mut page = self.inner.list_page(prefix, continuation, limit.min(1), ctx).await?;
            if self.oversized.swap(false, Ordering::SeqCst) {
                let first = page.entries[0].clone();
                page.entries.resize(limit + 1, first);
                page.next = None;
            }
            Ok(page)
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
            self.inner.allocate_fork(key, id, size).await
        }
        async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
            self.inner.transfer_fork(token, payload, expected).await
        }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
            if self.stall.load(Ordering::SeqCst) {
                return std::future::pending().await;
            }
            if self.fence.load(Ordering::SeqCst) {
                return self.inner.cancel_fork(token).await;
            }
            if token.id().0 == Uuid::from_u128(0x9900) {
                self.inner.cancel_fork(token).await?;
            }
            Ok(token.reply((), ForkCancellation::AllocationReleased))
        }
        async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
            let foreign = self.foreign_completion.lock().unwrap().clone();
            if let Some(other) = foreign {
                return self.inner.completed_fork(&other, expected).await;
            }
            let observed = self.inner.completed_fork(token, expected).await?.open(token, expected)?;
            if self.stall.load(Ordering::SeqCst) && observed.is_none() {
                self.reading.notify_one();
                return std::future::pending().await;
            }
            if self.stall.load(Ordering::SeqCst) && observed.is_some() {
                self.pause_payment.store(true, Ordering::SeqCst);
            }
            Ok(token.reply(expected, observed))
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let blob = MemoryBlobStore::new("ns-fork-delayed-restart");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let stall = Arc::new(AtomicBool::new(false));
    let fence = Arc::new(AtomicBool::new(false));
    let reading = Arc::new(Notify::new());
    let foreign_completion = Arc::new(Mutex::new(None));
    let paid = Arc::new(Notify::new());
    let before_payment = Arc::new(Notify::new());
    let resume_payment = Arc::new(Notify::new());
    let between_pages = Arc::new(Notify::new());
    let resume_page = Arc::new(Notify::new());
    let oversized = Arc::new(AtomicBool::new(false));
    let pause_page = Arc::new(AtomicBool::new(false));
    let (opened, _) = blob
        .open_decorated(rtdb_effects::system::monotonic(), &root, |inner| Arc::new(UnfencedDelayedProvider {
            inner, stall: stall.clone(), fence: fence.clone(), reading: reading.clone(),
            foreign_completion: foreign_completion.clone(),
            pause_payment: AtomicBool::new(false), lose_retry_reply: AtomicBool::new(false), paid: paid.clone(),
            before_payment: before_payment.clone(), resume_payment: resume_payment.clone(),
            oversized: oversized.clone(),
            pause_page: pause_page.clone(), between_pages: between_pages.clone(), resume_page: resume_page.clone(),
        }))
        .unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let registers = RegisterStore::new(spaces.registers.clone());

    let child = Uuid::from_u128(0x9999);
    let attempt = Uuid::from_u128(0x9991);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let writer = staging.start(staging.prepare(attempt, 50).await.unwrap()).await.unwrap();

    let unarmed_upload = ForkUpload {
        id: ForkUploadId(Uuid::from_u128(0x9901)),
        key: ObjectKey::new("~objects/00000000-0000-0000-0000-000000009999/unarmed").unwrap(),
        length: 4,
        digest: sha256(b"none"),
        fence: ForkUploadFence::Unarmed,
    };
    writer.admit(&unarmed_upload).await.unwrap();

    let delayed_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000009999/delayed").unwrap();
    let full_delayed = ObjectKey::new(format!("data/test-domain/units/{delayed_key}")).unwrap();
    let delayed_bytes = Bytes::from_static(b"delayed-completion-after-cancel");
    let delayed_id = ForkUploadId(Uuid::from_u128(0x9902));
    let delayed_unarmed = ForkUpload {
        id: delayed_id,
        key: delayed_key,
        length: delayed_bytes.len() as u64,
        digest: sha256(&delayed_bytes),
        fence: ForkUploadFence::Unarmed,
    };
    writer.admit(&delayed_unarmed).await.unwrap();
    let token = blob.allocate_fork(&full_delayed, delayed_id, delayed_unarmed.length).await.unwrap();
    let allocated = writer.record_allocation(&delayed_unarmed, token.clone()).await.unwrap();
    let attached = writer.authorize(&allocated).await.unwrap();
    let empty = ForkUpload { id: ForkUploadId(Uuid::from_u128(0x9900)), ..delayed_unarmed.clone() };
    writer.admit(&empty).await.unwrap();
    let empty_token = blob.allocate_fork(&full_delayed, empty.id, empty.length).await.unwrap();
    let empty = writer.record_allocation(&empty, empty_token).await.unwrap();

    let sibling = ForkUpload { id: ForkUploadId(Uuid::from_u128(0x9903)), ..delayed_unarmed.clone() };
    writer.admit(&sibling).await.unwrap();
    let sibling_token = blob.allocate_fork(&full_delayed, sibling.id, sibling.length).await.unwrap();
    let allocated = writer.record_allocation(&sibling, sibling_token).await.unwrap();
    let sibling = writer.authorize(&allocated).await.unwrap();
    let sibling = staging.obligation(attempt, sibling).unwrap();
    let attached = staging.obligation(attempt, attached).unwrap();

    staging.close_expired(attempt, 51).await.unwrap();
    staging.drain(attempt, &units).await.unwrap();
    assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 2);

    assert!(writer.authorize(&empty).await.is_err());
    // Logical closure holds (no open writers, late admit/attach refused), while physical
    // reclamation obligation remains durable and visible (`has_writers() == true`, `settle` refused).
    assert!(!staging.has_open_writers().await.unwrap());
    assert!(staging.has_writers().await.unwrap());
    assert_eq!(staging.physical_obligations().await.unwrap(), vec![attached.clone(), sibling.clone()]);
    assert!(writer.admit(&ForkUpload {
        id: ForkUploadId(Uuid::from_u128(0x9904)),
        ..unarmed_upload.clone()
    }).await.is_err());
    let observed_closed = staging.observe_identified(attempt).await.unwrap().unwrap();
    assert!(observed_closed.value.is_logically_closed());
    assert!(observed_closed.value.has_physical_obligations());
    assert!(staging.settle_identified(&observed_closed).await.is_err());

    // 3. Simulate restart with a fresh ForkStaging handle: state remains LogicallyClosed,
    //    and a repeated drain while key is still absent stays LogicallyClosedPhysicalOwed.
    let restarted = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    restarted.drain(attempt, &units).await.unwrap();
    assert_eq!(restarted.observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 2);
    assert!(restarted.has_writers().await.unwrap());

    let first = Uuid::from_u128(0x9980);
    restarted.start(restarted.prepare(first, 50).await.unwrap()).await.unwrap().finish().await.unwrap();
    oversized.store(true, Ordering::SeqCst);
    assert!(restarted.has_writers().await.is_err());
    let behind = Uuid::from_u128(0x9971);
    pause_page.store(true, Ordering::SeqCst);
    let earlier = {
        let mut partial = std::pin::pin!(restarted.physical_obligations());
        tokio::select! {
            result = &mut partial => panic!("scan ended before interruption {result:?}"),
            _ = between_pages.notified() => {}
        }
        let writer = restarted.start(restarted.prepare(behind, 50).await.unwrap()).await.unwrap();
        let intent = ForkUpload { id: ForkUploadId(Uuid::from_u128(0x9905)), ..delayed_unarmed.clone() };
        writer.admit(&intent).await.unwrap();
        let native = blob.allocate_fork(&full_delayed, intent.id, intent.length).await.unwrap();
        let allocated = writer.record_allocation(&intent, native).await.unwrap();
        let earlier = writer.authorize(&allocated).await.unwrap();
        writer.abort().await.unwrap();
        restarted.drain(behind, &units).await.unwrap();
        assert_eq!(restarted.observe(behind).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
        restarted.obligation(behind, earlier).unwrap()
    };
    let reopened = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    assert_ne!(earlier.attempt(), attached.attempt());
    assert_eq!(reopened.physical_obligations().await.unwrap(),
        vec![earlier, attached.clone(), sibling.clone()]);
    fence.store(true, Ordering::SeqCst);
    reopened.drain(behind, &units).await.unwrap();
    assert_eq!(reopened.observe(behind).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
    fence.store(false, Ordering::SeqCst);
    let paid_earlier = reopened.observe_identified(behind).await.unwrap().unwrap();
    reopened.settle_identified(behind, &paid_earlier).await.unwrap();

    stall.store(true, Ordering::SeqCst);
    tokio::select! {
        result = restarted.drain(attempt, &units) => panic!("unexpected completed visit {result:?}"),
        _ = reading.notified() => {}
    }
    let resumed = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let closed = resumed.observe(attempt).await.unwrap().unwrap();
    assert!(matches!(closed.value, ForkStagingPhase::LogicallyClosed { after, .. } if after == sibling.upload().id));
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![attached.clone(), sibling.clone()]);

    let expected = ExpectedObject { sha256: sha256(&delayed_bytes), length: Some(delayed_bytes.len() as u64) };
    blob.transfer_fork(&token, StagePayload::Bytes(delayed_bytes), expected).await.unwrap();
    {
        let mut payment = std::pin::pin!(resumed.drain(attempt, &units));
        tokio::select! {
            result = &mut payment => panic!("payment did not pause {result:?}"),
            _ = before_payment.notified() => {}
        }
        stall.store(false, Ordering::SeqCst);
        restarted.drain(attempt, &units).await.unwrap();
        assert_eq!(restarted.observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 2);
        stall.store(true, Ordering::SeqCst);
        resume_payment.notify_one();
        tokio::select! {
            result = &mut payment => panic!("payment reply returned {result:?}"),
            _ = paid.notified() => {}
        }
    }
    let resumed = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let row = resumed.observe(attempt).await.unwrap().unwrap();
    assert!(matches!(row.value, ForkStagingPhase::LogicallyClosed { after, .. } if after == sibling.upload().id));
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![sibling.clone()]);
    assert!(resumed.drain(attempt, &units).await.is_err());
    stall.store(false, Ordering::SeqCst);

    *foreign_completion.lock().unwrap() = Some(token);
    assert!(resumed.drain(attempt, &units).await.is_err());
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![sibling.clone()]);
    *foreign_completion.lock().unwrap() = None;

    struct Misrouted<'a>(&'a UnitStore, &'a ForkObligation);
    #[async_trait::async_trait]
    impl ForkUploadSettler for Misrouted<'_> {
        async fn settle_fork_upload(&self, _: &ForkObligation) -> Result<UploadReceipt> {
            self.0.settle_fork_upload(self.1).await
        }
    }
    let foreign = Misrouted(&units, &attached);
    assert!(resumed.drain(attempt, &foreign).await.is_err());
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![sibling.clone()]);
    resumed.drain(attempt, &units).await.unwrap();
    assert_eq!(resumed.observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![sibling.clone()]);
    assert!(writer.finish().await.is_err());
    assert!(resumed.has_writers().await.unwrap());

    let old = resumed.observe_identified(first).await.unwrap().unwrap();
    pause_page.store(true, Ordering::SeqCst);
    let mut scan = std::pin::pin!(resumed.has_writers());
    tokio::select! {
        result = &mut scan => panic!("scan ended before the debt page {result:?}"),
        _ = between_pages.notified() => {}
    }
    restarted.settle_identified(first, &old).await.unwrap();
    let late = Uuid::from_u128(0x9970);
    let late_writer = restarted.start(restarted.prepare(late, 50).await.unwrap()).await.unwrap();
    resume_page.notify_one();
    assert!(scan.await.unwrap());
    fence.store(true, Ordering::SeqCst);
    let wrong_attempt = resumed.obligation(late, sibling.upload().clone()).unwrap();
    assert!(resumed.drain(attempt, &Misrouted(&units, &wrong_attempt)).await.is_err());
    assert_eq!(resumed.physical_obligations().await.unwrap(), vec![sibling]);
    resumed.drain(attempt, &units).await.unwrap();
    assert_eq!(resumed.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
    assert!(resumed.has_writers().await.unwrap());
    late_writer.finish().await.unwrap();
    assert!(!resumed.has_writers().await.unwrap());
    assert!(resumed.physical_obligations().await.unwrap().is_empty());
    let finished = resumed.observe_identified(attempt).await.unwrap().unwrap();
    assert_eq!(finished.value, ForkStagingPhase::Finished);
    resumed.settle_identified(&finished).await.unwrap();
    assert!(resumed.observe(attempt).await.unwrap().is_none());
}

#[tokio::test]
async fn fork_staged_pre_allocate_dedup_succeeds_without_handle_on_unconfirmed_provider() {
    struct CountingUnconfirmedProvider {
        inner: Arc<dyn BlobStore>,
        allocations: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl BlobStore for CountingUnconfirmedProvider {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
            self.allocations.fetch_add(1, Ordering::SeqCst);
            self.inner.allocate_fork(key, id, size).await
        }
        async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
            self.inner.transfer_fork(token, payload, expected).await
        }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
            let _ = self.inner.cancel_fork(token).await?;
            Ok(token.reply((), ForkCancellation::Unconfirmed))
        }
        async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
            self.inner.completed_fork(token, expected).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let blob = MemoryBlobStore::new("ns-fork-dedup");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let mut counter = None;
    let (opened, _) = blob
        .open_decorated(rtdb_effects::system::monotonic(), &root, |inner| {
            let p = Arc::new(CountingUnconfirmedProvider { inner, allocations: AtomicUsize::new(0) });
            counter = Some(p.clone());
            p
        })
        .unwrap();
    let counter = counter.unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let registers = RegisterStore::new(spaces.registers.clone());
    let child = Uuid::from_u128(0x7777);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();

    // Attempt 1 writes the sealed catalog page and finishes.
    let key = ObjectKey::new("catalog/00000000000000000000000000007777/page-dedup").unwrap();
    let name = UnitName::new(key.clone()).unwrap();
    let plaintext = Bytes::from_static(b"dedup-catalog-page-bytes");
    let attempt1 = Uuid::from_u128(0x7771);
    let writer1 = staging.start(staging.prepare(attempt1, 50).await.unwrap()).await.unwrap();
    let fork_units1 = units.clone().confined_to(LINEAGE).with_fork_staging(writer1.clone());
    let tag1 = UploadTag::writer(Arc::new(units.clone()), child, WriterEpoch::GENESIS);
    let (pub_keys1, pub1) = fork_units1.publication(tag1);
    let first = pub1.put_unit(&name, &FIXED, plaintext.clone()).await.unwrap();
    pub_keys1.publish().await.unwrap();
    assert_eq!(counter.allocations.load(Ordering::SeqCst), 1);
    // Same publication keyring + identical plaintext hits pre-allocate ImmutableSettlement::Won directly.
    let same_ring = pub1.put_unit(&name, &FIXED, plaintext.clone()).await.unwrap();
    assert_eq!(same_ring, first);
    assert_eq!(counter.allocations.load(Ordering::SeqCst), 1);
    writer1.finish().await.unwrap();

    // Attempt 2 retries the identical plaintext at the same key on the unfenced provider:
    // pre-allocate dedup succeeds (via identical ciphertext or plaintext existing_stream) with
    // ZERO new provider handle allocation and finishes cleanly.
    let attempt2 = Uuid::from_u128(0x7772);
    let writer2 = staging.start(staging.prepare(attempt2, 50).await.unwrap()).await.unwrap();
    let fork_units2 = units.clone().confined_to(LINEAGE).with_fork_staging(writer2.clone());
    let tag2 = UploadTag::writer(Arc::new(units.clone()), child, WriterEpoch::GENESIS);
    let (_pub_keys2, pub2) = fork_units2.publication(tag2);
    let second = pub2.put_unit(&name, &FIXED, plaintext).await.unwrap();
    assert_eq!(second.sha256, first.sha256);
    assert_eq!(second.length, first.length);
    assert_eq!(counter.allocations.load(Ordering::SeqCst), 1);
    writer2.finish().await.unwrap();

    // Rival plaintext at the same key refuses ConflictingObject with ZERO new handle allocation.
    let attempt3 = Uuid::from_u128(0x7773);
    let writer3 = staging.start(staging.prepare(attempt3, 50).await.unwrap()).await.unwrap();
    let fork_units3 = units.clone().confined_to(LINEAGE).with_fork_staging(writer3.clone());
    let tag3 = UploadTag::writer(Arc::new(units), child, WriterEpoch::GENESIS);
    let (_pub_keys3, pub3) = fork_units3.publication(tag3);
    assert!(matches!(
        pub3.put_unit(&name, &FIXED, Bytes::from_static(b"rival-catalog-page-bytes")).await,
        Err(Error::ConflictingObject(_))
    ));
    assert_eq!(counter.allocations.load(Ordering::SeqCst), 1);
    writer3.finish().await.unwrap();
}

#[tokio::test]
async fn fork_staged_pre_allocate_dedup_race_retains_debt_on_unfenced_and_converges_on_fenced() {
    #[derive(Clone, Copy)]
    enum OlderBytes {
        Identical,
        Rival,
    }

    struct RacingOlderCompletionProvider {
        inner: Arc<dyn BlobStore>,
        fenced_cancel: bool,
        inject_before_transfer: Mutex<Option<OlderBytes>>,
    }

    #[async_trait::async_trait]
    impl BlobStore for RacingOlderCompletionProvider {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
            self.inner.allocate_fork(key, id, size).await
        }
        async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
            let injection = self.inject_before_transfer.lock().unwrap().take();
            if let Some(mode) = injection {
                let older_bytes = match mode {
                    OlderBytes::Identical => match &payload {
                        StagePayload::Bytes(bytes) => bytes.clone(),
                        StagePayload::File(_) => panic!("expected bytes payload"),
                    },
                    OlderBytes::Rival => Bytes::from_static(b"rival-older-completion"),
                };
                let _ = self.inner.create(token.key(), older_bytes).await?;
            }
            self.inner.transfer_fork(token, payload, expected).await
        }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
            let _ = self.inner.cancel_fork(token).await?;
            Ok(token.reply((), if self.fenced_cancel { ForkCancellation::Fenced } else { ForkCancellation::Unconfirmed }))
        }
        async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
            self.inner.completed_fork(token, expected).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    // 1. Unfenced provider: an older identical completion lands between pre-allocate `head`
    //    (MissingObject) and `transfer_fork` (Occupied). `cancel_fork` returns Unconfirmed, so
    //    `transfer_fork` fails closed (`Error::Closed`), the attached handle stays in ForkStaging,
    //    and `drain` retains it durably in `LogicallyClosed { physical_obligations }`.
    let unfenced_blob = MemoryBlobStore::new("ns-dedup-race-unfenced");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened_u, _) = unfenced_blob
        .open_decorated(rtdb_effects::system::monotonic(), &root, |inner| {
            Arc::new(RacingOlderCompletionProvider {
                inner,
                fenced_cancel: false,
                inject_before_transfer: Mutex::new(Some(OlderBytes::Identical)),
            })
        })
        .unwrap();
    let keys_u = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units_u, spaces_u) = UnitStore::open_provider(&std::env::temp_dir(), opened_u, keys_u, PlaintextTier::Off).unwrap();
    let registers_u = RegisterStore::new(spaces_u.registers.clone());
    let child_u = Uuid::from_u128(0x8801);
    let staging_u = ForkStaging::new(&registers_u, "test-domain", Db(child_u)).unwrap();
    let attempt_u = Uuid::from_u128(0x8811);
    let writer_u = staging_u.start(staging_u.prepare(attempt_u, 50).await.unwrap()).await.unwrap();
    let fork_units_u = units_u.clone().confined_to(LINEAGE).with_fork_staging(writer_u.clone());
    let tag_u = UploadTag::writer(Arc::new(units_u.clone()), child_u, WriterEpoch::GENESIS);
    let (_pub_keys_u, pub_u) = fork_units_u.publication(tag_u);
    let key_u = ObjectKey::new("catalog/00000000000000000000000000008801/race-page").unwrap();
    let name_u = UnitName::new(key_u).unwrap();
    let err_u = pub_u.put_unit(&name_u, &FIXED, Bytes::from_static(b"raced-page-bytes")).await.unwrap_err();
    assert!(err_u.is_unknown_write(), "the transfer that was not fenced can still land: {err_u:?}");
    writer_u.abort().await.unwrap();
    staging_u.drain(attempt_u, &units_u).await.unwrap();
    assert_eq!(staging_u.observe(attempt_u).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
    assert!(staging_u.has_writers().await.unwrap());
    assert_eq!(staging_u.physical_obligations().await.unwrap().len(), 1);

    // 2. Fenced provider: identical older completion between `head` and `transfer_fork` fences
    //    the handle and converges cleanly via tag-stable `verify_occupied`, while rival bytes fail.
    let fenced_blob = MemoryBlobStore::new("ns-dedup-race-fenced");
    let mut controller = None;
    let (opened_f, _) = fenced_blob
        .open_decorated(rtdb_effects::system::monotonic(), &root, |inner| {
            let p = Arc::new(RacingOlderCompletionProvider {
                inner,
                fenced_cancel: true,
                inject_before_transfer: Mutex::new(Some(OlderBytes::Identical)),
            });
            controller = Some(p.clone());
            p
        })
        .unwrap();
    let controller = controller.unwrap();
    let keys_f = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (units_f, spaces_f) = UnitStore::open_provider(&std::env::temp_dir(), opened_f, keys_f, PlaintextTier::Off).unwrap();
    let registers_f = RegisterStore::new(spaces_f.registers.clone());
    let child_f = Uuid::from_u128(0x8802);
    let staging_f = ForkStaging::new(&registers_f, "test-domain", Db(child_f)).unwrap();

    let attempt_ok = Uuid::from_u128(0x8821);
    let writer_ok = staging_f.start(staging_f.prepare(attempt_ok, 50).await.unwrap()).await.unwrap();
    let fork_units_ok = units_f.clone().confined_to(LINEAGE).with_fork_staging(writer_ok.clone());
    let tag_ok = UploadTag::writer(Arc::new(units_f.clone()), child_f, WriterEpoch::GENESIS);
    let (_pub_keys_ok, pub_ok) = fork_units_ok.publication(tag_ok);
    let key_ok = ObjectKey::new("catalog/00000000000000000000000000008802/race-ok").unwrap();
    let name_ok = UnitName::new(key_ok).unwrap();
    pub_ok.put_unit(&name_ok, &FIXED, Bytes::from_static(b"fenced-converged-bytes")).await.unwrap();
    writer_ok.finish().await.unwrap();

    *controller.inject_before_transfer.lock().unwrap() = Some(OlderBytes::Rival);
    let attempt_rival = Uuid::from_u128(0x8822);
    let writer_rival = staging_f.start(staging_f.prepare(attempt_rival, 50).await.unwrap()).await.unwrap();
    let fork_units_rival = units_f.clone().confined_to(LINEAGE).with_fork_staging(writer_rival.clone());
    let tag_rival = UploadTag::writer(Arc::new(units_f.clone()), child_f, WriterEpoch::GENESIS);
    let (_pub_keys_rival, pub_rival) = fork_units_rival.publication(tag_rival);
    let key_rival = ObjectKey::new("catalog/00000000000000000000000000008802/race-rival").unwrap();
    let name_rival = UnitName::new(key_rival).unwrap();
    assert!(pub_rival.put_unit(&name_rival, &FIXED, Bytes::from_static(b"expected-bytes")).await.is_err());
    writer_rival.abort().await.unwrap();
    staging_f.drain(attempt_rival, &units_f).await.unwrap();
    assert_eq!(staging_f.observe(attempt_rival).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
}

#[tokio::test]
async fn a_valid_transfer_cannot_resolve_an_empty_sibling_attempt() {
    let blob = MemoryBlobStore::new("ns-fork-siblings");
    let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), &StorageRoot::root()).unwrap();
    let (space, spaces) = opened.open_units(|space, _, _, _| Ok::<_, Error>(space)).unwrap();
    let registers = RegisterStore::new(spaces.registers);
    let staging = ForkStaging::new(&registers, "test-domain", Db(Uuid::from_u128(41))).unwrap();
    let a = staging.start(staging.prepare(Uuid::from_u128(42), 50).await.unwrap()).await.unwrap();
    let b = staging.start(staging.prepare(Uuid::from_u128(43), 50).await.unwrap()).await.unwrap();
    let bytes = Bytes::from_static(b"same");
    let upload = ForkUpload {
        id: ForkUploadId(Uuid::from_u128(44)), key: ObjectKey::new("catalog/sibling").unwrap(),
        length: 4, digest: sha256(&bytes), fence: ForkUploadFence::Unarmed,
    };
    a.admit(&upload).await.unwrap();
    let space = space.fork_uploads();
    let token = space.allocate_fork(&upload.key, upload.id, 4).await.unwrap();
    let allocated = a.record_allocation(&upload, token.clone()).await.unwrap();
    let attached = a.authorize(&allocated).await.unwrap();
    let receipt = space.transfer_fork(&upload.key, upload.id, &token, StagePayload::Bytes(bytes),
        upload.digest, 4).await.unwrap();
    assert!(b.resolved(&attached, receipt).await.is_err());
    assert!(a.finish().await.is_err());
    b.finish().await.unwrap();
}

/// A provider that waits before each write lands and before it answers, and knows the uploads that nobody ended.
struct SlowUploads {
    inner: Arc<dyn BlobStore>,
    open: Arc<Mutex<std::collections::BTreeSet<ForkUploadId>>>,
}

async fn slow<T>(write: impl Future<Output = T>) -> T {
    tokio::task::yield_now().await;
    let answer = write.await;
    tokio::task::yield_now().await;
    answer
}

#[async_trait::async_trait]
impl BlobStore for SlowUploads {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { slow(self.inner.create(key, bytes)).await }
    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        slow(self.inner.replace(key, tag, bytes)).await
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> {
        slow(self.inner.delete_tagged(key, tag)).await
    }
    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        slow(async {
            let token = self.inner.allocate_fork(key, id, size).await?;
            self.open.lock().unwrap().insert(id);
            Ok(token)
        }).await
    }
    async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
        slow(async {
            let reply = self.inner.transfer_fork(token, payload, expected).await?;
            self.open.lock().unwrap().remove(&token.id());
            Ok(reply)
        }).await
    }
    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        slow(async {
            let reply = self.inner.cancel_fork(token).await?;
            self.open.lock().unwrap().remove(&token.id());
            Ok(reply)
        }).await
    }
    async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
        self.inner.completed_fork(token, expected).await
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

#[tokio::test]
async fn an_upload_dropped_at_any_await_is_ended_by_the_collection_and_a_finished_one_stays() {
    use rtdb_effects::cancel::{Cut, at_every_await};

    struct World {
        blob: MemoryBlobStore,
        open: Arc<Mutex<std::collections::BTreeSet<ForkUploadId>>>,
        units: UnitStore,
        staging: ForkStaging,
        writer: rtdb_fork_staging::staging::WritingForkStaging,
    }

    let child = Uuid::from_u128(0x7777);
    let attempt = Uuid::from_u128(0x8888);
    let birth = rtdb_unit_store::passthrough::Passthrough::root_object(
        child, "00000000000000000000/00000000000000000000",
    ).unwrap();
    let stored = ObjectKey::new(format!("data/test-domain/immutable/{}", birth.key())).unwrap();
    let mut unrecorded = 0;
    let awaits = at_every_await(
        async || {
            let blob = MemoryBlobStore::new("ns-fork-dropped");
            let open = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
            let (opened, _) = blob.open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::parse("data/test-domain").unwrap(), |inner| {
                Arc::new(SlowUploads { inner, open: open.clone() })
            }).unwrap();
            let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
            let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
            let staging = ForkStaging::new(&RegisterStore::new(spaces.registers), "test-domain", Db(child)).unwrap();
            let writer = staging.start(staging.prepare(attempt, 50).await.unwrap()).await.unwrap();
            World { blob, open, units, staging, writer }
        },
        async |world| {
            birth.write(&world.units.with_fork_staging(world.writer.clone()), Bytes::from_static(b"root")).await?;
            world.writer.clone().finish().await.map_err(Error::from)
        },
        async |world, cut| {
            // The provider alone knows an upload whose allocation the row never heard of.
            let row = world.staging.observe(attempt).await.unwrap().unwrap().value;
            let unheard = matches!(&row, ForkStagingPhase::Writing { uploads, .. }
                if uploads.values().any(|upload| upload.fence == ForkUploadFence::Unarmed))
                && !world.open.lock().unwrap().is_empty();
            if let Cut::Ended(answer) = &cut {
                assert!(answer.is_ok());
                assert_eq!(row, ForkStagingPhase::Finished);
            }
            world.staging.close_expired(attempt, 51).await.unwrap();
            world.staging.drain(attempt, &world.units).await.unwrap();
            assert_eq!(world.staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
            assert_eq!(world.open.lock().unwrap().is_empty(), !unheard);
            unrecorded += usize::from(unheard);
            if let Cut::Ended(_) = cut {
                world.blob.head(&stored, &ReadContext::foreground()).await.unwrap();
            }
        },
    ).await;
    assert!(awaits >= 12);
    assert_eq!(unrecorded, 2, "the allocation answered late, or its record had not landed");
}
