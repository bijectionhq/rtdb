use rtdb_unit_store::collection::{CollectionRecords, FinalRetirement, Retirement};
use rtdb_unit_store::crypt::{lineage, lineage_secrets};
use rtdb_store::ObjectStore as _;
use std::collections::BTreeSet;

use bytes::Bytes;
use logkeeper_contract::{EndCause, Head};
use rtdb_log::lost_end::LostEnd;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, passthrough::delete_missing_ok};

use std::sync::Arc;
use uuid::Uuid;
use rtdb_store::memory::MemoryStore;
use super::{Collected, Reclamation};

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);

fn fixture() -> (crate::tests::Cell, Arc<MemoryStore>) {
    let cell = crate::tests::Cell::new();
    cell.set_keeper_interval(10, 10);
    let store = Arc::clone(&cell.store);
    (cell, store)
}

fn collector(cell: &crate::tests::Cell) -> crate::Collector {
    crate::Collector::over(&crate::tests::erasure_storage(&cell.storage), cell.keeper_time(Uuid::from_u128(1)))
}

#[tokio::test]
async fn collection_checks_for_children_without_listing_the_index() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let key = ObjectKey::new(format!("lineage/{}/children/invalid", DATABASE.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    let erasure = crate::tests::erasure_storage(&cell.storage);
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));

    assert!(lineage::children(store, DATABASE).await.is_err());
    assert!(!reclamation.has_lineage_holds(DATABASE).await.unwrap());
    lineage::record_child(store, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    assert!(reclamation.has_lineage_holds(DATABASE).await.unwrap());
    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    assert!(!reclamation.has_lineage_holds(DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_lost_head_fences_collection_before_the_release_marker() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/release-test", CHILD.simple())).unwrap();
    store.put(&object, Bytes::new()).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let lost = Head::End {
        end: logkeeper_contract::Lsn(0), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Lost { successor: None }, last_masking: logkeeper_contract::Lsn(0),
    };
    let erasure = crate::tests::erasure_storage(&cell.storage);
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));
    assert_eq!(reclamation.collect_after_head(CHILD, LostEnd::is_lost(&lost), None).await.unwrap(), Collected::default());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(store.head_fresh(&object).await.is_ok());
}

#[tokio::test]
async fn a_collection_pass_deletes_unreached_retired_objects_over_fresh_evidence() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/unreached", CHILD.simple())).unwrap();
    store.put(&object, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let collected = Reclamation::over(&crate::tests::erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_db(&cell.logs.observer(CHILD)).await.unwrap();
    assert_eq!(collected, Collected { deleted: 1, pending: 0 });
    assert!(store.head_fresh(&object).await.is_err());
}

#[tokio::test]
async fn disposal_collects_retired_objects_for_a_dropped_database() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(store.as_ref());
    let object = ObjectKey::new(format!("~objects/{}/disposal-retired", CHILD.simple())).unwrap();
    store.as_ref().put(&object, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let writer = cell.writer(CHILD, 1).await;
    drop(writer);
    let ended = cell.end(CHILD).await;
    collector(&cell).dispose(ended).await.unwrap();
    assert!(store.head_fresh(&object).await.is_err());
}

#[tokio::test]
async fn a_child_disposal_can_resume_after_removing_its_lineage_and_birth() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    lineage::record_child(store, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    lineage_secrets::write_birth(store, CHILD, DATABASE).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();

    // Tombstone remains while lineage or birth records still reference the child.
    collection.forget_left_child(DATABASE, CHILD).await.unwrap();
    assert!(collection.is_disposed(CHILD).await.unwrap());

    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    lineage::remove(store, CHILD).await.unwrap();
    lineage_secrets::forget_birth(store, CHILD).await.unwrap();
    Reclamation::over(&crate::tests::erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_child_disposal_resumes_its_parents_sweep_after_the_loss_marker_goes() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    collection.write_tombstone(DATABASE, None).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();

    Reclamation::over(&crate::tests::erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert!(!collection.is_disposed(DATABASE).await.unwrap());
}

#[tokio::test]
async fn collection_does_not_open_an_unshared_siblings_catalog() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let sibling = Uuid::from_u128(8);
    let birth = lineage::Birth::Fork { at: 1, as_of: None };
    lineage::record_child(store.as_ref(), DATABASE, CHILD, birth).await.unwrap();
    lineage::record_child(store.as_ref(), DATABASE, sibling, birth).await.unwrap();
    let corrupt = rtdb_fold_persisted::placed_roots::root_key(sibling, logkeeper_contract::Lsn(1)).unwrap();
    store.put(&corrupt, Bytes::from_static(b"bad root")).await.unwrap();

    let collection = CollectionRecords::new(store.as_ref());
    let upload = ObjectKey::new(format!("~objects/{}/isolated-retirement", CHILD.simple())).unwrap();
    store.as_ref().put(&upload, Bytes::new()).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [upload.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let result = Reclamation::over(&crate::tests::erasure_storage(&cell.storage), cell.keeper_time(DATABASE)).collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(result.pending, 0);
    assert!(matches!(store.head_fresh(&upload).await, Err(rtdb_blob::error::Error::MissingObject(_))));
}

#[tokio::test]
async fn a_stale_tombstone_observation_leaves_the_replacement_intact() {
    let store = rtdb_store::memory::MemoryStore::default();
    let collection = CollectionRecords::new(&store);
    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();
    let mut observed = collection.tombstones(CHILD).await.unwrap();
    let old = store.list(None).await.unwrap().pop().unwrap();
    delete_missing_ok(&store, &old.key).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();

    collection.delete_tombstone(observed.pop().unwrap()).await.unwrap();
    assert_eq!(collection.tombstones(CHILD).await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_unversioned_disposal_tombstone_is_refused() {
    let store = rtdb_store::memory::MemoryStore::default();
    let key = ObjectKey::new(format!("collection/tombstone/{}", CHILD.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    assert_eq!(CollectionRecords::new(&store).tombstones(CHILD).await.unwrap_err().code, "rtdb/collection-key");
}

#[tokio::test]
async fn certified_leaf_birth_release_withholds_until_disposed_and_leaf_is_clear() {
    let (cell, store) = fixture();
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    let erasure = crate::tests::erasure_storage(&cell.storage);
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));
    let grandchild = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let mut collected = Collected { pending: 1, ..Collected::default() };

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a database without an incoming birth reference never enters leaf birth release"
    );

    lineage::record_child(store_ref, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    lineage::reference_birth_root(store_ref, DATABASE, CHILD, 1, [4; 32]).await.unwrap();

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "an undisposed database never enters leaf birth release"
    );

    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();

    lineage::record_child(store_ref, CHILD, grandchild, lineage::Birth::Fork { at: 2, as_of: None }).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a member with a live child never enters leaf birth release"
    );
    lineage::forget_child(store_ref, CHILD, grandchild).await.unwrap();

    collection.write_root_register(CHILD, 1, [(1, [5; 32])], None).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a member with a pending live root registry never enters leaf birth release"
    );
}

#[tokio::test]
async fn a_fork_childs_objects_stay_claimed_until_it_publishes_its_own_roots() {
    use rtdb_unit_store::collection::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/fork-birth-object", CHILD.simple())).unwrap();
    store.put(&object, Bytes::from_static(b"birth-object")).await.unwrap();
    collection.claim(CHILD, Claimant::WriterEpoch(0), None, object.clone()).await.unwrap();

    let erasure = crate::tests::erasure_storage(&cell.storage);
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));
    assert_eq!(reclamation.collect_after_head(CHILD, false, None).await.unwrap(), Collected::default());
    assert!(store.head_fresh(&object).await.is_ok());
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [], None).await.unwrap();
    assert!(!collection.has_registered_root(CHILD).await.unwrap());
    assert_eq!(reclamation.collect_after_head(CHILD, false, None).await.unwrap(), Collected::default());
    assert!(store.head_fresh(&object).await.is_ok());
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [(1, [7; 32])], None).await.unwrap();
    assert!(collection.has_registered_root(CHILD).await.unwrap());
}

#[tokio::test]
async fn settle_retired_objects_refuses_foreign_database_records_and_objects() {
    use std::collections::BTreeMap;

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    cell.create(CHILD).await;
    let store_ref = store.as_ref();
    let foreign_root = rtdb_fold_persisted::placed_roots::root_key(DATABASE, logkeeper_contract::Lsn(1)).unwrap();
    store_ref.put(&foreign_root, Bytes::from_static(b"parent-root")).await.unwrap();

    let erasure = crate::tests::erasure_storage(&cell.storage);
    let reclamation = Reclamation::over(&erasure, cell.keeper_time(DATABASE));
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let claims = BTreeMap::new();

    let foreign_record = FinalRetirement::from_keys(DATABASE, [foreign_root.clone()]).unwrap();
    let err = reclamation
        .settle_final_retirement(&mut family, CHILD, &foreign_record, false)
        .await
        .unwrap_err();
    assert_eq!(err.code, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign record must not delete any object");

    let err = reclamation
        .settle_retired_objects(&mut family, CHILD, CHILD, None, vec![foreign_root.clone()], Vec::new(), &claims)
        .await
        .unwrap_err();
    assert_eq!(err.code, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign database object must not be deleted");
}

// Generation-range coverage over the stored roots and sealed packs (Pass D law 5).
#[test]
fn a_root_at_the_end_covers_the_whole_range() {
    let generations = super::coverage::StoredGenerations::from_evidence(Some(12), 0, &[(1, 8), (9, 12)]);
    assert_eq!(generations.stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(generations.through_end(12), rtdb_reclaim::Coverage::Known);
    assert_eq!(generations.through_end(13), rtdb_reclaim::Coverage::Unknown, "an unsealed generation past the newest root");
}

#[test]
fn contiguous_packs_past_the_root_extend_coverage_and_a_gap_is_unknown() {
    let contiguous = super::coverage::StoredGenerations::from_evidence(Some(10), 0, &[(5, 12), (13, 20)]);
    assert_eq!(contiguous.stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(contiguous.through_end(20), rtdb_reclaim::Coverage::Known);

    let gapped = super::coverage::StoredGenerations::from_evidence(Some(10), 0, &[(5, 12), (15, 20)]);
    assert_eq!(gapped.stored(), rtdb_reclaim::Coverage::Unknown, "generations 13 and 14 are neither rooted nor sealed");
    assert_eq!(gapped.through_end(20), rtdb_reclaim::Coverage::Unknown);
}

#[test]
fn without_roots_the_stored_generations_start_at_the_first_pack() {
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (61, 90)]).stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (70, 90)]).stored(), rtdb_reclaim::Coverage::Unknown);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[]).stored(), rtdb_reclaim::Coverage::Known, "nothing is stored");
}

#[test]
fn a_root_past_the_checked_end_is_unknown() {
    assert_eq!(super::coverage::StoredGenerations::from_evidence(Some(9), 0, &[]).through_end(5), rtdb_reclaim::Coverage::Unknown);
}

/// A declared loss whose volatile end lies past everything it sealed completes its disposal: the checked loss
/// evidence certifies the generations above its durable point dead, so the orphan its lost tail named is deleted. A
/// drop of the same shape keeps waiting for its range to be archived.
#[tokio::test]
async fn a_declared_loss_past_its_seals_disposes_its_dead_tail_while_a_drop_of_that_shape_waits() {
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, LossEvidence, Lsn, PoolId, RootBasis};
    use rtdb_store::directory::log_ended::{EndWitness, LogEnded};
    use rtdb_unit_store::collection::Claimant;

    const DROPPED: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    cell.create(DROPPED).await;
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    collection.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    let tail = ObjectKey::new(format!("~objects/{}/lost-tail", CHILD.simple())).unwrap();
    store_ref.put(&tail, Bytes::from_static(b"lost tail")).await.unwrap();
    collection.claim(CHILD, Claimant::LogTail(7), None, tail.clone()).await.unwrap();

    let named = rtdb_log::log_address::successor_ref(PoolId::new("pool").unwrap(), DATABASE);
    let lost = Head::End {
        end: Lsn(7), root: None, chain: [0; 32],
        basis: RootBasis::Lost { durable: DurablePoint::Empty, evidence: LossEvidence { keepers: Vec::new(), statement: Bytes::new() } },
        cause: EndCause::Lost { successor: Some(named) }, last_masking: Lsn(0),
    };
    let lost = LostEnd::checked(CHILD, &lost).unwrap();
    let erasure = crate::tests::erasure_storage(&cell.storage);
    Reclamation::over(&erasure, cell.keeper_time(CHILD)).release_lost(lost).await.unwrap();
    assert!(collection.has_final_retirement(CHILD).await.unwrap() || !collection.is_disposed(CHILD).await.unwrap());
    assert!(store_ref.head_fresh(&tail).await.is_err(), "the dead tail's orphan is collected");

    let dropped = Head::End {
        end: Lsn(7), root: None, chain: [0; 32], basis: RootBasis::Empty,
        cause: EndCause::Terminal { last: None, memo: Bytes::new() }, last_masking: Lsn(0),
    };
    let dropped = LogEnded::checked(DROPPED, EndWitness::Drop(&dropped)).unwrap();
    assert_eq!(collector(&cell).dispose(dropped).await.unwrap_err().code, "rtdb.reclaim/uncertified-coverage");
    assert!(!collection.is_disposed(DROPPED).await.unwrap(), "the drop waits for its range to be archived");
}
