use std::sync::Arc;

use bytes::Bytes;
use object_store::{ObjectStore as ProviderStore, ObjectStoreExt, memory::InMemory, path::Path};
use rtdb_keys::storage::ObjectStore as _;
use rtdb_keys::storage::ledger::{CasOutcome, LEDGER_KEY, Ledger, RevisionListing};
use rtdb_store::ObjectStore as _;
use rtdb_types::store::ObjectKey;
use rtdb_keys::storage::remote::RemoteStore;

async fn competing_ledger_snapshots(first: &Ledger, other: &Ledger) {
    let initial = first.read().await.unwrap();
    let competing = other.read().await.unwrap();
    assert_eq!(initial.revision(), 0);
    assert_eq!(initial.bytes(), None);
    let payload = Bytes::from_static(b"ledger contents");
    assert_eq!(
        initial.cas(payload.clone()).await.unwrap(),
        CasOutcome::Committed { revision: 1 }
    );
    assert_eq!(
        competing.cas(Bytes::new()).await.unwrap(),
        CasOutcome::Conflict
    );

    let before = first.read().await.unwrap();
    let repeat = other.read().await.unwrap();
    assert_eq!(repeat.bytes(), Some(&payload));
    assert_eq!(
        repeat.cas(payload.clone()).await.unwrap(),
        CasOutcome::Committed { revision: 2 }
    );
    assert_eq!(
        before.cas(Bytes::new()).await.unwrap(),
        CasOutcome::Conflict
    );
    assert_eq!(first.read().await.unwrap().bytes(), Some(&payload));
}

#[tokio::test]
async fn remote_ledger_compares_the_provider_version_captured_with_the_bytes() {
    let client: Arc<dyn ProviderStore> = Arc::new(InMemory::new());
    let root = ObjectKey::new("part").unwrap();
    let ledger = RemoteStore::new(client.clone(), Some(root))
        .reclamation_ledger()
        .unwrap();
    assert_eq!(
        ledger
            .read()
            .await
            .unwrap()
            .cas(Bytes::from_static(b"first"))
            .await
            .unwrap(),
        CasOutcome::Committed { revision: 1 }
    );
    let snapshot = ledger.read().await.unwrap();
    let path = Path::from(format!("part/.tmp/{LEDGER_KEY}"));
    let body = client.get(&path).await.unwrap().bytes().await.unwrap();
    client.put(&path, body.into()).await.unwrap();

    assert_eq!(
        snapshot
            .cas(Bytes::from_static(b"wrong writer"))
            .await
            .unwrap(),
        CasOutcome::Conflict
    );
    let fresh = ledger.read().await.unwrap();
    assert_eq!(fresh.revision(), 1);
    assert_eq!(fresh.bytes(), Some(&Bytes::from_static(b"first")));
    assert_eq!(
        fresh.cas(Bytes::from_static(b"second")).await.unwrap(),
        CasOutcome::Committed { revision: 2 }
    );
}

#[tokio::test]
async fn remote_ledger_rejects_stale_snapshots_across_opens() {
    let client: Arc<dyn ProviderStore> = Arc::new(InMemory::new());
    let root = ObjectKey::new("part").unwrap();
    let first = RemoteStore::new(client.clone(), Some(root.clone()))
        .reclamation_ledger()
        .unwrap();
    let second = RemoteStore::new(client.clone(), Some(root))
        .reclamation_ledger()
        .unwrap();
    competing_ledger_snapshots(&first, &second).await;

    let other_root = ObjectKey::new("other-part").unwrap();
    let other = RemoteStore::new(client, Some(other_root))
        .reclamation_ledger()
        .unwrap();
    assert_eq!(other.read().await.unwrap().revision(), 0);
}

#[tokio::test]
async fn store_ledger_conflicts_on_identical_competing_revisions() {
    let provider = Arc::new(object_store::memory::InMemory::new());
    let store = Arc::new(RemoteStore::new(provider, None));
    let ledger = Ledger::in_store(store, ObjectKey::new("ledger").unwrap(), RevisionListing::Scan);
    let first = ledger.read().await.unwrap();
    let competing = ledger.read().await.unwrap();
    let payload = Bytes::from_static(b"revision one");
    assert_eq!(
        first.cas(payload.clone()).await.unwrap(),
        CasOutcome::Committed { revision: 1 }
    );
    assert_eq!(competing.cas(payload).await.unwrap(), CasOutcome::Conflict);
}

#[tokio::test]
async fn store_ledger_finds_the_current_revision_after_legacy_pruning() {
    use futures::TryStreamExt;
    use object_store::{
        ListResult, ObjectStore as _,
        list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore},
        memory::InMemory,
        path::Path,
    };

    struct RevisionPages(Arc<InMemory>);

    #[async_trait::async_trait]
    impl PaginatedListStore for RevisionPages {
        async fn list_paginated(
            &self,
            prefix: Option<&str>,
            options: PaginatedListOptions,
        ) -> object_store::Result<PaginatedListResult> {
            assert_eq!(options.max_keys, Some(1));
            let directory = Path::from(prefix.unwrap().trim_end_matches('/'));
            let after = Path::from(options.offset.unwrap());
            let object = self
                .0
                .list_with_offset(Some(&directory), &after)
                .try_next()
                .await?;
            Ok(PaginatedListResult {
                result: ListResult {
                    objects: object.into_iter().collect(),
                    common_prefixes: Vec::new(),
                },
                page_token: None,
            })
        }
    }

    let provider = Arc::new(InMemory::new());
    let listing = Arc::new(RevisionPages(provider.clone()));
    let store =
        Arc::new(RemoteStore::new(provider, None).with_ledger_listing(listing));
    let ledger = Ledger::in_store(store.clone(), ObjectKey::new("ledger").unwrap(), RevisionListing::Indexed(store.clone()));
    for revision in 1..=12_u64 {
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(
            snapshot
                .cas(Bytes::from(revision.to_string()))
                .await
                .unwrap(),
            CasOutcome::Committed { revision },
        );
    }
    for revision in 1..11_u64 {
        let key = ObjectKey::new(format!("ledger/{revision:016x}")).unwrap();
        store.delete(&key).await.unwrap();
    }
    let snapshot = ledger.read().await.unwrap();
    assert_eq!(snapshot.revision(), 12);
    assert_eq!(snapshot.bytes(), Some(&Bytes::from_static(b"12")));
}
