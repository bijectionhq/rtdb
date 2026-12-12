use bytes::Bytes;
use rtdb_store::register::{CasOutcome, RegisterStore};

#[tokio::test]
async fn create_and_compare_and_swap_follow_the_observed_tag() {
    let store = RegisterStore::in_memory();
    let key = "head";
    let first = Bytes::from_static(b"v1");
    let second = Bytes::from_static(b"v2");
    let third = Bytes::from_static(b"v3");

    assert_eq!(store.get_tagged(key).await.unwrap(), None);
    let initial = store.create(key, first.clone()).await.unwrap().applied().unwrap();
    assert_eq!(store.create(key, first.clone()).await.unwrap(), CasOutcome::Conflict);
    assert_eq!(store.get_tagged(key).await.unwrap(), Some((first, initial.clone())));

    let current = store.cas(key, Some(&initial), second.clone()).await.unwrap().applied().unwrap();
    assert_eq!(store.cas(key, Some(&initial), third.clone()).await.unwrap(), CasOutcome::Conflict);
    assert!(matches!(store.read_tagged(key, &initial).await.unwrap(),
        rtdb_blob::TaggedObject::Changed(value, tag) if value == second && tag == current));

    let latest = store.cas(key, Some(&current), third.clone()).await.unwrap().applied().unwrap();
    assert!(!store.delete_tagged(key, &current).await.unwrap());
    assert_eq!(store.get_tagged(key).await.unwrap(), Some((third, latest.clone())));
    assert!(store.delete_tagged(key, &latest).await.unwrap());
    assert_eq!(store.get_tagged(key).await.unwrap(), None);
}
