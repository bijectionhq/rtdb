use rtdb_unit_contract::{ObjectKey, Error, collection_kind::{CollectionKind, OnDisposal::Kept}};
use uuid::Uuid;

const OWN: Uuid = Uuid::from_u128(1);

#[tokio::test]
async fn the_store_deletes_no_record_that_its_kind_keeps_and_none_of_an_unknown_kind() {
    let store = crate::memory::units();
    for &kind in CollectionKind::ALL {
        if kind == CollectionKind::HeldAnswerFloor { continue; }
        let key = kind.of(OWN).unwrap().into_key();
        store.put(&key, bytes::Bytes::from_static(b"record")).await.unwrap();
        let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        if matches!(kind.on_disposal(), Kept { .. }) {
            assert!(matches!(store.delete(&key).await, Err(Error::Unsupported(_))), "{key}");
            assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Unsupported(_))), "{key}");
            assert!(store.get_tagged(&key).await.unwrap().is_some(), "{key}");
        } else {
            assert!(store.delete_tagged(&key, &tag).await.unwrap().is_deleted(), "{key}");
        }
    }
    let unknown = ObjectKey::new(format!("collection/unknown/{}", OWN.simple())).unwrap();
    store.put(&unknown, bytes::Bytes::from_static(b"record")).await.unwrap();
    assert!(matches!(store.delete(&unknown).await, Err(Error::Unsupported(_))));
}
