use std::sync::Arc;

use bytes::Bytes;
use rtdb_blob::{
    BlobStore as _, ReadContext, StagePayload, StorageRoot,
    error::Error,
    key::ObjectKey,
    memory::MemoryBlobStore,
    sha256,
};
use rtdb_budget::kernel::LineageId;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_store::{
    ObjectRead, ObjectStore as _,
    fork_upload::{
        ForkUpload, ForkUploadFence,
        staging::{ForkStaging, ForkStagingPhase},
    },
    register::{Db, RegisterStore},
    register_space::RegisterSpaceStore,
};
use rtdb_unit_store::{
    ForkStagedObjectStore, ObjectStore as _,
    collection::WriterUploadTag,
    publication::{
        Submission, TagOrigin, UploadIntent, WriterEpoch, intents_prefix, read_intent, write_intent,
    },
    unit_name::UnitName,
    unit_store::{PlaintextTier, UnitStore},
};
use uuid::Uuid;

const LINEAGE: LineageId = LineageId([9; 16]);

#[tokio::test]
async fn provider_fork_staging_records_intent_admits_completes_and_resolves_sealed_unit() {
    let blob = MemoryBlobStore::new("ns-fork-staging");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, _) = blob.open_with_retirement(&root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
    let (units, spaces) = UnitStore::open_provider(opened, keys, PlaintextTier::Off).unwrap();

    let registers = RegisterStore::new(Arc::new(RegisterSpaceStore::new(spaces.registers.clone())));
    let child = Uuid::from_u128(0x1111);
    let attempt = Uuid::from_u128(0x2222);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let prepared = staging.prepare(attempt, 100).await.unwrap();
    let writer = staging.start(prepared).await.unwrap();

    let key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000001111/u0").unwrap();
    let name = UnitName::new(key.clone()).unwrap();
    let plaintext = Bytes::from_static(b"fork-staged-sealed-unit");

    let fork_units = units.clone().confined_to(LINEAGE).with_fork_staging(writer.clone());
    let tag_store = ForkStagedObjectStore::new(Arc::new(units.clone()), writer.clone());
    let tag = WriterUploadTag::new(tag_store, child, WriterEpoch::GENESIS);
    let (_keys, publication) = fork_units.publication(tag);
    let stored = publication.put_unit(&name, ObjectForm::Opaque, plaintext.clone()).await.unwrap();
    assert_eq!(stored.length, plaintext.len() as u64);

    // The upload resolved cleanly so the staging attempt can finish.
    writer.finish().await.unwrap();
    assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);

    // An UploadIntent was recorded in ImmutableSpace for the child database at GENESIS epoch.
    let ctx = ReadContext::foreground();
    let intents = spaces.immutable.list_all(Some(&intents_prefix(child).unwrap()), &ctx).await.unwrap();
    assert_eq!(intents.len(), 1);
    let intent = read_intent(&spaces.immutable, &intents[0].key, &ctx).await.unwrap();
    assert_eq!(intent.database, child);
    assert_eq!(intent.origin, TagOrigin::Writer { epoch: WriterEpoch::GENESIS });
    assert_eq!(intent.key, key);
    assert_eq!(intent.digest, stored.sha256);
    assert!(intent.keyring.is_some());
    assert!(matches!(intent.submission, Submission::Staged(_)));

    // The sealed unit reads back through UnitStore to the original plaintext.
    assert_eq!(units.read_object(&key, ObjectRead::Whole).await.unwrap(), plaintext);
}

#[tokio::test]
async fn provider_fork_staging_drain_fences_abandoned_upload_and_refuses_post_close_writes() {
    let blob = MemoryBlobStore::new("ns-fork-drain");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, _) = blob.open_with_retirement(&root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
    let (units, spaces) = UnitStore::open_provider(opened, keys, PlaintextTier::Off).unwrap();

    let registers = RegisterStore::new(Arc::new(RegisterSpaceStore::new(spaces.registers.clone())));
    let child = Uuid::from_u128(0x3333);
    let attempt = Uuid::from_u128(0x4444);
    let staging = ForkStaging::new(&registers, "test-domain", Db(child)).unwrap();
    let prepared = staging.prepare(attempt, 50).await.unwrap();
    let writer = staging.start(prepared).await.unwrap();

    // Simulate a writer that staged a unit, recorded its intent, admitted it to fork staging,
    // and crashed before calling complete_staged.
    let abandoned_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000003333/abandoned").unwrap();
    let full_abandoned = ObjectKey::new(format!("data/test-domain/units/{abandoned_key}")).unwrap();
    let raw_bytes = Bytes::from_static(b"never-completed-sealed-bytes");
    let token = blob.stage(&full_abandoned, StagePayload::Bytes(raw_bytes.clone())).await.unwrap();
    let intent = UploadIntent {
        database: child,
        origin: TagOrigin::Writer { epoch: WriterEpoch::GENESIS },
        keyring: None,
        key: abandoned_key.clone(),
        digest: sha256(&raw_bytes),
        size: raw_bytes.len() as u64,
        submission: Submission::Staged(token.clone()),
    };
    let intent_key = write_intent(&spaces.immutable, &intent).await.unwrap();
    let upload = ForkUpload {
        id: Uuid::from_u128(0x5555),
        key: abandoned_key.clone(),
        length: raw_bytes.len() as u64,
        digest: sha256(&raw_bytes),
        fence: ForkUploadFence::Intent(intent_key),
    };
    writer.admit(&upload).await.unwrap();

    // Close expired admission and verify a late unit write is refused without landing bytes.
    staging.close_expired(attempt, 51).await.unwrap();
    let late_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000003333/late").unwrap();
    let late_units = units.clone().confined_to(LINEAGE).with_fork_staging(writer.clone());
    let late_tag_store = ForkStagedObjectStore::new(Arc::new(units.clone()), writer);
    let late_tag = WriterUploadTag::new(late_tag_store, child, WriterEpoch::GENESIS);
    let (_keys, late_pub) = late_units.publication(late_tag);
    assert!(
        late_pub
            .put_unit(&UnitName::new(late_key.clone()).unwrap(), ObjectForm::Opaque, Bytes::from_static(b"too-late"))
            .await
            .is_err()
    );
    let ctx = ReadContext::foreground();
    assert!(matches!(
        blob.head(&ObjectKey::new(format!("data/test-domain/units/{late_key}")).unwrap(), &ctx).await,
        Err(Error::MissingObject(_))
    ));

    // Drain settles the abandoned upload through UnitStore::settle_fork_upload -> settle_intent.
    staging.drain(attempt, &units).await.unwrap();
    assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);

    // Because drain fenced the staged token via abort(), completing it afterwards MUST fail.
    assert!(blob.complete(&token).await.is_err());
    assert!(matches!(blob.head(&full_abandoned, &ctx).await, Err(Error::MissingObject(_))));
}
