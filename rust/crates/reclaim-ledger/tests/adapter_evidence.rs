use std::sync::Arc;

use bytes::Bytes;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_keys::keyrings::PublicationKeys;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_unit_store::{publication::claims::Claimant, publication::UploadTag, unit_store::UnitStore};
use rtdb_storage_encoding::coord::{Version, WriterEpoch};
use rtdb_reclaim_ledger::{collection::CollectionRecords, receipt_seals};
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_keys::names::LineageId;
use rtdb_blob::{BlobStore as _, ReadContext, memory::MemoryBlobStore};
use rtdb_unit_contract::{StorageRoot, error::Error, key::ObjectKey};
use uuid::Uuid;

#[tokio::test]
async fn adapter_evidence_is_sealed_by_its_publication() {
    let raw = MemoryBlobStore::new("ns-adapter-evidence");
    let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
    let (store, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys.clone(), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let database = Uuid::from_u128(1);
    let retry = [7; 32];
    let key = ObjectKey::new(format!("{}/restores/{}", receipt_seals::prefix("d", database).unwrap(), "07".repeat(32))).unwrap();
    let evidence = Bytes::from_static(b"committed-frame-evidence");
    let at_rest = ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(&key).unwrap();
    let ctx = ReadContext::foreground();

    assert!(matches!(
        store.put_unit(&UnitName::new(key.clone()).unwrap(), &FIXED, evidence.clone()).await,
        Err(Error::UntaggedUpload { .. })
    ));
    assert!(matches!(raw.read(&at_rest, None, &ctx).await, Err(Error::MissingObject(_))));

    let publication = Arc::new(PublicationKeys::new(keys, LineageId([6; 16])));
    let writer = store.sealing(publication.clone(), UploadTag::writer(Arc::new(store.clone()), database, WriterEpoch(7)));
    receipt_seals::record_restore(writer.as_ref(), "d", database, &retry, evidence.clone()).await.unwrap();

    let claimed = CollectionRecords::new(&store).claims(database).await.unwrap();
    assert_eq!(
        claimed[&key].iter().map(|claim| (claim.claimant, claim.ring)).collect::<Vec<_>>(),
        [(Claimant::WriterEpoch { epoch: WriterEpoch(7), projected: Version(0), expires: 0 }, Some(publication.ring().unwrap()))],
    );
    assert_ne!(raw.read(&at_rest, None, &ctx).await.unwrap(), evidence);
    assert_eq!(receipt_seals::restore(&store, "d", database, &retry).await.unwrap(), Some(evidence));
}
