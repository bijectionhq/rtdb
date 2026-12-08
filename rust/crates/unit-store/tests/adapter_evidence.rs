use std::sync::Arc;

use bytes::Bytes;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_unit_store::{unit_name::UnitName, keyrings::PublicationKeys};
use rtdb_unit_store::{ObjectStore as _, collection::{Claimant, CollectionRecords, WriterUploadTag}, receipt_seals, unit_store::UnitStore};
use rtdb_store::{ObjectRead, ObjectStore as _};
use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
use rtdb_store::memory::MemoryStore;
use {rtdb_budget::kernel::LineageId, rtdb_blob::{error::Error, key::ObjectKey}};
use uuid::Uuid;

#[tokio::test]
async fn adapter_evidence_is_sealed_by_its_publication() {
    let raw = Arc::new(MemoryStore::default());
    let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
    let store = UnitStore::open(raw.clone(), keys.clone(), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
    let database = Uuid::from_u128(1);
    let retry = [7; 32];
    let key = ObjectKey::new(format!("{}/restores/{}", receipt_seals::prefix("d", database), "07".repeat(32))).unwrap();
    let evidence = Bytes::from_static(b"committed-frame-evidence");

    assert!(matches!(
        store.put_unit(&UnitName::new(key.clone()).unwrap(), ObjectForm::Opaque, evidence.clone()).await,
        Err(Error::UntaggedUpload { .. })
    ));
    assert!(matches!(raw.read_object(&key, ObjectRead::Whole).await, Err(Error::MissingObject(_))));

    let publication = Arc::new(PublicationKeys::new(keys, LineageId([6; 16])));
    let writer = store.sealing(publication.clone(), WriterUploadTag::new(raw.clone(), database, rtdb_unit_store::publication::WriterEpoch::new(7)));
    receipt_seals::record_restore(writer.as_ref(), "d", database, &retry, evidence.clone()).await.unwrap();

    let claimed = CollectionRecords::new(&store).claims(database).await.unwrap();
    assert_eq!(
        claimed[&key].iter().map(|claim| (claim.claimant, claim.ring)).collect::<Vec<_>>(),
        [(Claimant::WriterEpoch(7), Some(publication.ring()))],
    );
    assert_ne!(raw.read_object(&key, ObjectRead::Whole).await.unwrap(), evidence);
    assert_eq!(receipt_seals::restore(&store, "d", database, &retry).await.unwrap(), Some(evidence));
}
