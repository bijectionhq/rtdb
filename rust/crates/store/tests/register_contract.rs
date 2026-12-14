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

#[tokio::test]
async fn typed_register_mutations_require_the_declared_discipline_and_family() {
    use rtdb_store::register::{GrantClass, RegisterFamily, WriteDiscipline};

    let store = RegisterStore::in_memory();
    let owner = rtdb_store::register_owner!();
    for (name, policy, can_replace, can_delete) in [
        ("create", WriteDiscipline::CreateOnly, false, false),
        ("create-delete", WriteDiscipline::CreateThenDelete, false, true),
        ("cas", WriteDiscipline::Cas, true, false),
        ("cas-delete", WriteDiscipline::CasThenDelete, true, true),
    ] {
        let register = store.family(RegisterFamily::new(GrantClass::PoolMutable, policy, owner, name, 1));
        let key = register.key("pool", &["row"]).unwrap();
        let tag = register.create(&key, &1u32).await.unwrap().applied().unwrap();
        let replace = register.cas(&key, Some(&tag), &2).await;
        assert_eq!(replace.is_ok(), can_replace);
        let tag = replace.ok().and_then(CasOutcome::applied).unwrap_or(tag);
        assert_eq!(register.delete_tagged(&key, &tag).await.is_ok(), can_delete);
        let other = store.family(RegisterFamily::new(
            GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, owner, "other", 1,
        ));
        assert!(other.cas(&key, None, &3u32).await.is_err());
    }
}

#[tokio::test]
async fn a_full_register_inventory_starts_one_listing_and_carries_read_authority() {
    use std::sync::Arc;
    use rtdb_blob::{ObjectKey, ReadContext, ReadContextSource, ReadLease, StorageRoot, memory::MemoryBlobStore, probe::Probe};

    let probe = Probe::new();
    let (opened, _) = MemoryBlobStore::new("register-pages")
        .open_decorated(&StorageRoot::root(), |inner| probe.decorate(inner)).unwrap();
    let store = RegisterStore::new(opened.registers);
    for n in 0..2_001 {
        assert!(store.create(&format!("rows/{n:04}"), "value").await.unwrap().applied().is_some());
    }
    let keys = store.list_all("rows/").await.unwrap();
    assert_eq!(keys.len(), 2_001);
    assert_eq!(keys.last().unwrap(), "rows/2000");
    assert_eq!(probe.lists_of(&ObjectKey::new("registers/rows").unwrap()), 1);

    let lease = Arc::new(ReadLease::new(0, Arc::new(|| 0)));
    let scoped = store.with_read_context(ReadContextSource::fixed(ReadContext::background().with_lease(Some(lease))));
    assert_eq!(scoped.get_tagged("rows/0000").await.unwrap_err().code, rtdb_blob::error::READ_LEASE_EXPIRED);
    assert_eq!(scoped.list_all("rows/").await.unwrap_err().code, rtdb_blob::error::READ_LEASE_EXPIRED);
}
