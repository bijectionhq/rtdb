use rtdb_unit_store::collection::{CollectionRecords, FinalRetirement, Retirement};
use rtdb_unit_store::crypt::{lineage, lineage_secrets};
use rtdb_store::ObjectStore as _;
use std::collections::BTreeSet;

use bytes::Bytes;
use logkeeper_contract::{EndCause, Head};
use rtdb_log::lost_end::LostEnd;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, versioned::delete_missing_ok};

use std::sync::Arc;
use uuid::Uuid;
use rtdb_testkit::{memory_store::MemoryStore, placed::{FixedWitnesses, TestCell}};
use rtdb_value::timestamp::Timestamp;
use super::{Collected, Reclamation};

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);

fn fixture() -> (TestCell, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::default());
    let cell = TestCell::over(
        store.clone(),
        Arc::new(|| Timestamp(10)),
        Arc::new(FixedWitnesses { lower: Timestamp(10), upper: Timestamp(10) }),
    );
    (cell, store)
}

#[tokio::test]
async fn collection_checks_for_children_without_listing_the_index() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let key = ObjectKey::new(format!("lineage/{}/children/invalid", DATABASE.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    let reclamation = Reclamation::over(cell.storage());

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
    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_after_head(CHILD, LostEnd::is_lost(&lost), None, None).await.unwrap(), Collected::default());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(store.head_fresh(&object).await.is_ok());
}

#[tokio::test]
async fn a_collection_pass_keeps_a_final_retirement_pending_while_coverage_is_unknown() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let grandchild = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    lineage::record_child(store, CHILD, grandchild, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    let object = ObjectKey::new(format!("~objects/{}/final-pending", CHILD.simple())).unwrap();
    store.put(&object, Bytes::new()).await.unwrap();
    let record = FinalRetirement::from_keys(CHILD, [object.clone()]).unwrap();
    collection.write_final_retirement(&record).await.unwrap();

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap().pending, 1);
    assert_eq!(collection.final_retirement(CHILD).await.unwrap(), Some(record));
    assert!(store.head_fresh(&object).await.is_ok());
}

#[tokio::test]
async fn collection_reports_each_object_retained_by_unknown_coverage_once() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/unknown-coverage", CHILD.simple())).unwrap();
    store.put(&object, Bytes::from_static(b"pending")).await.unwrap();
    for at in [1, 2] {
        let record = Retirement::from_keys(at, [0; 32], [object.clone()], []).unwrap();
        collection.write_retirement(CHILD, &record).await.unwrap();
    }

    let collected = Reclamation::over(cell.storage()).collect_db(&cell.logs().observer(CHILD)).await.unwrap();
    assert_eq!(collected, Collected { deleted: 0, pending: 2, bytes_held_unknown: 7 });
    assert_eq!(store.head_fresh(&object).await.unwrap().size, 7);
}

#[tokio::test]
async fn collection_releases_bytes_after_a_certified_checkpoint() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/certified-coverage", CHILD.simple())).unwrap();
    store.put(&object, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap().bytes_held_unknown, 7);

    let writer = cell.writer(CHILD, 1).await;
    writer.park().await.unwrap();
    let collected = reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap();
    assert_eq!(collected.bytes_held_unknown, 0);
    assert!(store.head_fresh(&object).await.is_err());
}

#[tokio::test]
async fn disposal_uses_the_terminal_cuts_certification() {
    use rtdb_store::directory::log_ended::{EndWitness, LogEnded};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(store.as_ref());
    let object = ObjectKey::new(format!("~objects/{}/disposal-coverage", CHILD.simple())).unwrap();
    store.as_ref().put(&object, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let unverified = Head::End {
        end: logkeeper_contract::Lsn(999), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Terminal { last: None, memo: Bytes::new() }, last_masking: logkeeper_contract::Lsn(0),
    };
    let unverified = LogEnded::checked(CHILD, EndWitness::Drop(&unverified)).unwrap();
    assert_eq!(cell.collector().dispose(unverified).await.unwrap_err().code, "rtdb.storage/reclaim-uncertified");
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert!(store.head_fresh(&object).await.is_ok());

    let writer = cell.writer(CHILD, 1).await;
    drop(writer);
    let ended = cell.logs().end(CHILD).await.unwrap();
    cell.collector().dispose(ended).await.unwrap();
    assert!(store.head_fresh(&object).await.is_err());
}

#[tokio::test]
async fn a_loss_release_with_uncertified_coverage_records_disposal_before_retirement_and_removes_no_objects() {
    use logkeeper_contract::{Lsn, PoolId, RootBasis};
    use rtdb_budget::kernel::{LineageId, UnitSeal, log_database_id};
    use rtdb_reclaim::{
        collection::placed::{Coverage, DisposalCut, ReplicaFrame},
        erase::{arm::admit_erase_recorded, settlement::Erasure},
    };

    let (cell, store) = fixture();
    let store = store.as_ref();
    let untracked = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    cell.create(DATABASE).await;
    cell.create(untracked).await;
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(store);
    collection.write_root_register(CHILD, 1, [(1, [1; 32])], []).await.unwrap();

    let loss_at = |db: Uuid, end: u64| {
        let named = rtdb_log::log_address::successor_ref(PoolId::new("pool").unwrap(), CHILD);
        let head = Head::End {
            end: Lsn(end), root: None, chain: [0; 32], basis: RootBasis::Empty,
            cause: EndCause::Lost { successor: Some(named) }, last_masking: Lsn(0),
        };
        LostEnd::checked(db, &head).unwrap()
    };

    let object = ObjectKey::new(format!("~objects/{}/uncertified-loss", DATABASE.simple())).unwrap();
    store.put(&object, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(DATABASE, &record).await.unwrap();

    let frame = |position: u8| ReplicaFrame {
        digest: [position; 32],
        seal: UnitSeal { lineage: LineageId(DATABASE.into_bytes()), keyring: [position; 16], object: 0 },
        objects: BTreeSet::new(),
        is_restore: false,
    };
    let reclaim = cell.storage().placed_reclaim(DATABASE).unwrap();
    reclaim.install_writer(1).await.unwrap();
    let recorded = admit_erase_recorded(log_database_id(DATABASE.into_bytes()), 2, 1, 1, Some((2, Some(Erasure::Pending)))).unwrap();
    reclaim.record_readback(1, 1, &frame(1), None, None).await.unwrap();
    reclaim.record_readback(1, 3, &frame(3), None, Some(recorded)).await.unwrap();

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.release_lost(loss_at(DATABASE, 2)).await.unwrap_err().code, "rtdb.storage/reclaim-uncertified");
    assert!(reclaim.history().await.unwrap().unwrap().disposal().is_none());
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());
    assert!(!collection.is_disposed(DATABASE).await.unwrap());

    let collected = reclamation.release_lost(loss_at(DATABASE, 999)).await.unwrap();
    assert_eq!(
        reclaim.history().await.unwrap().unwrap().disposal(),
        Some(DisposalCut { through: 999, checkpoint: None, coverage: Coverage::Unknown }),
    );
    assert!(collection.has_final_retirement(DATABASE).await.unwrap());
    assert!(collection.is_disposed(DATABASE).await.unwrap());
    assert_eq!(collected.deleted, 0);
    assert!(collected.bytes_held_unknown >= 7);
    assert!(store.head_fresh(&object).await.is_ok());
    assert!(matches!(reclamation.collect_disposed(DATABASE).await.unwrap(), super::DisposalProgress::Remaining { .. }));
    assert!(store.head_fresh(&object).await.is_ok());

    let untracked_object = ObjectKey::new(format!("~objects/{}/uncertified-loss-empty", untracked.simple())).unwrap();
    store.put(&untracked_object, Bytes::from_static(b"pending")).await.unwrap();
    let untracked_record = Retirement::from_keys(1, [0; 32], [untracked_object.clone()], []).unwrap();
    collection.write_retirement(untracked, &untracked_record).await.unwrap();
    let untracked_collected = reclamation.release_lost(loss_at(untracked, 999)).await.unwrap();
    assert_eq!(
        cell.storage().placed_reclaim(untracked).unwrap().history().await.unwrap().unwrap().disposal(),
        Some(DisposalCut { through: 999, checkpoint: None, coverage: Coverage::Unknown }),
    );
    assert!(collection.has_final_retirement(untracked).await.unwrap());
    assert_eq!(untracked_collected.deleted, 0);
    assert!(untracked_collected.bytes_held_unknown >= 7);
    assert!(store.head_fresh(&untracked_object).await.is_ok());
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
    Reclamation::over(cell.storage()).forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_child_disposal_resumes_its_parents_sweep_after_the_loss_marker_goes() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    collection.write_tombstone(DATABASE, None).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE)).await.unwrap();

    Reclamation::over(cell.storage()).forget_ended(CHILD).await.unwrap();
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
    let result = Reclamation::over(cell.storage()).collect_after_head(CHILD, false, None, None).await.unwrap();
    assert_eq!(result.pending, 0);
    assert!(matches!(store.head_fresh(&upload).await, Err(rtdb_blob::error::Error::MissingObject(_))));
}

#[tokio::test]
async fn a_stale_tombstone_observation_leaves_the_replacement_intact() {
    let store = rtdb_testkit::memory_store::MemoryStore::default();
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
    let store = rtdb_testkit::memory_store::MemoryStore::default();
    let key = ObjectKey::new(format!("collection/tombstone/{}", CHILD.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    assert_eq!(CollectionRecords::new(&store).tombstones(CHILD).await.unwrap_err().code, "rtdb/collection-key");
}

#[tokio::test]
async fn certified_leaf_birth_release_withholds_until_disposal_is_certified_and_leaf_is_clear() {
    let (cell, store) = fixture();
    let store_ref = store.as_ref();
    let reclamation = Reclamation::over(cell.storage());
    let grandchild = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let mut collected = Collected { pending: 1, ..Collected::default() };

    let mut disposed_evidence = super::CollectionEvidence {
        store: store_ref,
        decision: super::RemovalDecision::Disposed,
        held: std::collections::BTreeMap::new(),
    };
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, &mut disposed_evidence, CHILD, &mut collected).await.unwrap(),
        "a database without an incoming birth reference never enters leaf birth release"
    );

    lineage::record_child(store_ref, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    lineage::reference_birth_root(store_ref, DATABASE, CHILD, 1, [4; 32]).await.unwrap();

    let mut unknown_evidence = super::CollectionEvidence {
        store: store_ref,
        decision: super::RemovalDecision::Unknown,
        held: std::collections::BTreeMap::new(),
    };
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, &mut unknown_evidence, CHILD, &mut collected).await.unwrap(),
        "uncertified disposal never enters leaf birth release"
    );

    lineage::record_child(store_ref, CHILD, grandchild, lineage::Birth::Fork { at: 2, as_of: None }).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, &mut disposed_evidence, CHILD, &mut collected).await.unwrap(),
        "a member with a live child never enters leaf birth release"
    );
    lineage::forget_child(store_ref, CHILD, grandchild).await.unwrap();

    CollectionRecords::new(store_ref).write_root_register(CHILD, 1, [(1, [5; 32])], []).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, &mut disposed_evidence, CHILD, &mut collected).await.unwrap(),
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

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_after_head(CHILD, false, None, None).await.unwrap(), Collected::default());
    assert!(store.head_fresh(&object).await.is_ok());
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [], None).await.unwrap();
    assert!(!collection.has_registered_root(CHILD).await.unwrap());
    assert_eq!(reclamation.collect_after_head(CHILD, false, None, None).await.unwrap(), Collected::default());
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

    let reclamation = Reclamation::over(cell.storage());
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let mut evidence = super::CollectionEvidence {
        store: store_ref,
        decision: super::RemovalDecision::Disposed,
        held: BTreeMap::new(),
    };
    let claims = BTreeMap::new();

    let foreign_record = FinalRetirement::from_keys(DATABASE, [foreign_root.clone()]).unwrap();
    let err = reclamation
        .settle_final_retirement(&mut family, &mut evidence, CHILD, &foreign_record, false)
        .await
        .unwrap_err();
    assert_eq!(err.code, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign record must not delete any object");

    let err = reclamation
        .settle_retired_objects(&mut family, &mut evidence, CHILD, CHILD, None, vec![foreign_root.clone()], Vec::new(), &claims)
        .await
        .unwrap_err();
    assert_eq!(err.code, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign database object must not be deleted");
}
