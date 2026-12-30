use std::sync::Arc;

use bytes::Bytes;
use rtdb_blob::{BlobStore as _, ReadContext, RetentionHolds as _, memory::MemoryBlobStore};
use rtdb_unit_contract::{StorageRoot, error::Error, key::ObjectKey};
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_unit_store::{retirement::{OBJECT_HELD, ObjectRetirement}, unit_store::{PlaintextTier, UnitStore}};
use rtdb_value::{error::AnomalyCategory, timestamp::Timestamp};

#[tokio::test]
async fn provider_retirement_erases_closed_units_and_immutable_objects_and_refuses_a_register() {
    let blob = MemoryBlobStore::new("test-ns");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, handle) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (store, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let retirement = ObjectRetirement::new(Arc::new(handle));
    let ctx = ReadContext::foreground();

    let unit_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000000001/u0").unwrap();
    let imm_key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/0001").unwrap();
    let reg_key = ObjectKey::new("collection/00000000-0000-0000-0000-000000000001/roots").unwrap();

    let full_unit = ObjectKey::new(format!("data/test-domain/units/{unit_key}")).unwrap();
    blob.create(&full_unit, Bytes::from_static(b"unit")).await.unwrap();
    spaces.immutable.create(&imm_key, Bytes::from_static(b"root")).await.unwrap();
    spaces.registers.create(&reg_key, Bytes::from_static(b"reg")).await.unwrap();

    assert_eq!(retirement.retire(&store, &unit_key).await.unwrap_err().code, OBJECT_HELD);
    assert!(blob.head(&full_unit, &ctx).await.is_ok());
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &unit_key).await.unwrap().close(&store).await.unwrap());
    assert_eq!(retirement.retire(&store, &unit_key).await.unwrap().object(), &unit_key);
    assert_eq!(retirement.retire(&store, &imm_key).await.unwrap_err().code, OBJECT_HELD);
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &imm_key).await.unwrap().close(&store).await.unwrap());
    retirement.retire(&store, &imm_key).await.unwrap();
    assert!(retirement.retire(&store, &reg_key).await.is_err(), "a register closes no name, so its deletion takes evidence");

    assert!(matches!(blob.head(&full_unit, &ctx).await, Err(Error::MissingObject(_))));
    assert!(matches!(spaces.immutable.read(&imm_key, None, &ctx).await, Err(Error::MissingObject(_))));
    assert!(spaces.registers.get_tagged(&reg_key, &ctx).await.unwrap().is_some());
}

#[tokio::test]
async fn provider_retirement_refuses_held_objects_as_unavailable() {
    let blob = MemoryBlobStore::new("test-ns");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, handle) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (store, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let retirement = ObjectRetirement::new(Arc::new(handle));
    let ctx = ReadContext::foreground();

    let unit_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000000001/held").unwrap();
    let full_unit = ObjectKey::new(format!("data/test-domain/units/{unit_key}")).unwrap();
    blob.create(&full_unit, Bytes::from_static(b"held")).await.unwrap();
    let meta = blob.head(&full_unit, &ctx).await.unwrap();
    blob.place_hold(&full_unit, meta.version.as_ref().unwrap(), Timestamp(999_999)).await.unwrap();

    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &unit_key).await.unwrap().close(&store).await.unwrap());
    let err = retirement.retire(&store, &unit_key).await.unwrap_err();
    assert_eq!(err.code, OBJECT_HELD);
    assert_eq!(err.category(), AnomalyCategory::Unavailable);
}

#[tokio::test]
async fn a_unit_store_cannot_delete_a_unit_that_only_the_retirement_erases() {
    let blob = MemoryBlobStore::new("test-ns");
    let root = StorageRoot::parse("data/test-domain").unwrap();
    let (opened, handle) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (store, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
    let ctx = ReadContext::foreground();

    let unit_key = ObjectKey::new("~objects/00000000-0000-0000-0000-000000000001/only").unwrap();
    let full_unit = ObjectKey::new(format!("data/test-domain/units/{unit_key}")).unwrap();
    blob.create(&full_unit, Bytes::from_static(b"unit")).await.unwrap();

    assert!(matches!(store.delete(&unit_key).await, Err(Error::Unsupported(_))));
    assert!(blob.head(&full_unit, &ctx).await.is_ok(), "the store's refusal leaves the unit");
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &unit_key).await.unwrap().close(&store).await.unwrap());
    ObjectRetirement::new(Arc::new(handle)).retire(&store, &unit_key).await.unwrap();
    assert!(matches!(blob.head(&full_unit, &ctx).await, Err(Error::MissingObject(_))));
}
