use rtdb_unit_store::disposal::{DisposalTombstone, disposed, forget_left_child};
use rtdb_unit_store::root_registry::{RegisteredPin, deregister_roots, read_registry, register_roots};
use rtdb_unit_store::crypt::{lineage, lineage_secrets};
use rtdb_store::ObjectStore as _;
use std::collections::BTreeSet;

use bytes::Bytes;
use logkeeper_contract::{EndCause, Head};
use rtdb_log::lost_end::LostEnd;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, passthrough::Passthrough, versioned::delete_missing_ok};

use rtdb_unit_store::retirements::{self, Retirement};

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
    let object = Passthrough::collection("release-test/object").unwrap();
    object.write(store, Bytes::new()).await.unwrap();
    for at in [1, retirements::DISPOSED_AT] {
        let record = Retirement::new(at, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
        retirements::record(store, CHILD, &record).await.unwrap();
    }
    let lost = Head::End {
        end: logkeeper_contract::Lsn(0), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Lost { successor: None }, last_masking: logkeeper_contract::Lsn(0),
    };
    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_after_head(CHILD, LostEnd::is_lost(&lost), None, None).await.unwrap(), Collected::default());
    assert_eq!(retirements::pending(store, CHILD).await.unwrap().len(), 2);
    assert!(store.head_fresh(object.key()).await.is_ok());
}

#[tokio::test]
async fn a_collection_pass_that_missed_the_lost_head_leaves_the_unmarked_final_record() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let object = Passthrough::collection("release-test/object").unwrap();
    object.write(store, Bytes::new()).await.unwrap();
    let record = Retirement::new(retirements::DISPOSED_AT, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
    retirements::record(store, CHILD, &record).await.unwrap();

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap().pending, 1);
    assert_eq!(retirements::pending(store, CHILD).await.unwrap()[0].1, record);
    assert!(store.head_fresh(object.key()).await.is_ok());
}

#[tokio::test]
async fn collection_reports_each_object_retained_by_unknown_coverage_once() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let object = Passthrough::collection("release-test/unknown-coverage").unwrap();
    object.write(store, Bytes::from_static(b"pending")).await.unwrap();
    for at in [1, 2] {
        let record = Retirement::new(at, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
        retirements::record(store, CHILD, &record).await.unwrap();
    }

    let collected = Reclamation::over(cell.storage()).collect_db(&cell.logs().observer(CHILD)).await.unwrap();
    assert_eq!(collected, Collected { deleted: 0, pending: 2, bytes_held_unknown: 7 });
    assert_eq!(store.head_fresh(object.key()).await.unwrap().size, 7);
}

#[tokio::test]
async fn collection_releases_bytes_after_a_certified_checkpoint() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let object = Passthrough::collection("release-test/certified-coverage").unwrap();
    object.write(store, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::new(1, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
    retirements::record(store, CHILD, &record).await.unwrap();

    let reclamation = Reclamation::over(cell.storage());
    assert_eq!(reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap().bytes_held_unknown, 7);

    let writer = cell.writer(CHILD, 1).await;
    writer.park().await.unwrap();
    let collected = reclamation.collect_db(&cell.logs().observer(CHILD)).await.unwrap();
    assert_eq!(collected.bytes_held_unknown, 0);
    assert!(store.head_fresh(object.key()).await.is_err());
}

#[tokio::test]
async fn disposal_uses_the_terminal_cuts_certification() {
    use rtdb_store::directory::log_ended::{EndWitness, LogEnded};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let object = Passthrough::collection("release-test/disposal-coverage").unwrap();
    object.write(store.as_ref(), Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::new(1, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
    retirements::record(store.as_ref(), CHILD, &record).await.unwrap();

    let unverified = Head::End {
        end: logkeeper_contract::Lsn(999), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Terminal { last: None, memo: Bytes::new() }, last_masking: logkeeper_contract::Lsn(0),
    };
    let unverified = LogEnded::checked(CHILD, EndWitness::Drop(&unverified)).unwrap();
    assert_eq!(cell.collector().dispose(unverified).await.unwrap_err().code, "rtdb.storage/reclaim-uncertified");
    assert!(!disposed(store.as_ref(), CHILD).await.unwrap());
    assert!(store.head_fresh(object.key()).await.is_ok());

    let writer = cell.writer(CHILD, 1).await;
    drop(writer);
    let ended = cell.logs().end(CHILD).await.unwrap();
    cell.collector().dispose(ended).await.unwrap();
    assert!(store.head_fresh(object.key()).await.is_err());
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
    register_roots(store, CHILD, 1, [(1, [1; 32])], None, Vec::new(), 0).await.unwrap();

    let loss_at = |db: Uuid, end: u64| {
        let named = rtdb_log::log_address::successor_ref(PoolId::new("pool").unwrap(), CHILD);
        let head = Head::End {
            end: Lsn(end), root: None, chain: [0; 32], basis: RootBasis::Empty,
            cause: EndCause::Lost { successor: Some(named) }, last_masking: Lsn(0),
        };
        LostEnd::checked(db, &head).unwrap()
    };

    let object = Passthrough::collection("release-test/uncertified-loss").unwrap();
    object.write(store, Bytes::from_static(b"pending")).await.unwrap();
    let record = Retirement::new(1, [0; 32], BTreeSet::from([object.key().clone()]), BTreeSet::new());
    retirements::record(store, DATABASE, &record).await.unwrap();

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
    assert!(!retirements::pending(store, DATABASE).await.unwrap().iter().any(|(_, record)| record.at == retirements::DISPOSED_AT));
    assert!(!rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    assert!(!disposed(store, DATABASE).await.unwrap());

    let collected = reclamation.release_lost(loss_at(DATABASE, 999)).await.unwrap();
    assert_eq!(
        reclaim.history().await.unwrap().unwrap().disposal(),
        Some(DisposalCut { through: 999, checkpoint: None, coverage: Coverage::Unknown }),
    );
    assert!(retirements::pending(store, DATABASE).await.unwrap().iter().any(|(_, record)| record.at == retirements::DISPOSED_AT));
    assert!(rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    assert!(disposed(store, DATABASE).await.unwrap());
    assert_eq!(collected.deleted, 0);
    assert!(collected.bytes_held_unknown >= 7);
    assert!(store.head_fresh(object.key()).await.is_ok());
    assert!(matches!(reclamation.collect_disposed(DATABASE).await.unwrap(), super::DisposalProgress::Remaining { .. }));
    assert!(store.head_fresh(object.key()).await.is_ok());

    let untracked_object = Passthrough::collection("release-test/uncertified-loss-empty").unwrap();
    untracked_object.write(store, Bytes::from_static(b"pending")).await.unwrap();
    let untracked_record = Retirement::new(1, [0; 32], BTreeSet::from([untracked_object.key().clone()]), BTreeSet::new());
    retirements::record(store, untracked, &untracked_record).await.unwrap();
    let untracked_collected = reclamation.release_lost(loss_at(untracked, 999)).await.unwrap();
    assert_eq!(
        cell.storage().placed_reclaim(untracked).unwrap().history().await.unwrap().unwrap().disposal(),
        Some(DisposalCut { through: 999, checkpoint: None, coverage: Coverage::Unknown }),
    );
    assert!(retirements::pending(store, untracked).await.unwrap().iter().any(|(_, record)| record.at == retirements::DISPOSED_AT));
    assert_eq!(untracked_collected.deleted, 0);
    assert!(untracked_collected.bytes_held_unknown >= 7);
    assert!(store.head_fresh(untracked_object.key()).await.is_ok());
}

#[tokio::test]
async fn a_child_disposal_can_resume_after_removing_its_lineage_and_birth() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    lineage::record_child(store, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }).await.unwrap();
    lineage_secrets::write_birth(store, CHILD, DATABASE).await.unwrap();
    DisposalTombstone::write(store, CHILD, Some(DATABASE)).await.unwrap();
    let pin = RegisteredPin { child: CHILD, root: (1, [1; 32]) };
    register_roots(store, DATABASE, 1, [], None, vec![pin.clone()], 0).await.unwrap();

    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    lineage::remove(store, CHILD).await.unwrap();
    lineage_secrets::forget_birth(store, CHILD).await.unwrap();
    Reclamation::over(cell.storage()).forget_ended(CHILD).await.unwrap();
    assert!(disposed(store, CHILD).await.unwrap());

    deregister_roots(store, DATABASE, &[pin]).await.unwrap();
    Reclamation::over(cell.storage()).forget_ended(CHILD).await.unwrap();
    assert!(!disposed(store, CHILD).await.unwrap());
}

#[tokio::test]
async fn a_child_disposal_resumes_its_parents_sweep_after_the_loss_marker_goes() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    DisposalTombstone::write(store, DATABASE, None).await.unwrap();
    DisposalTombstone::write(store, CHILD, Some(DATABASE)).await.unwrap();

    Reclamation::over(cell.storage()).forget_ended(CHILD).await.unwrap();
    assert!(!disposed(store, CHILD).await.unwrap());
    assert!(!disposed(store, DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_parent_disposal_recovers_the_child_tombstones_after_deregistering_its_roots() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    DisposalTombstone::write(store, CHILD, Some(DATABASE)).await.unwrap();
    let pin = RegisteredPin { child: CHILD, root: (1, [1; 32]) };
    register_roots(store, DATABASE, 1, [], None, vec![pin], 0).await.unwrap();
    let reclamation = Reclamation::over(cell.storage());
    let prefix = format!("released-pins/{}", DATABASE.simple());
    reclamation.deregister_disposal_roots(DATABASE, &prefix).await.unwrap();
    assert!(read_registry(store, DATABASE).await.unwrap().is_none());
    assert!(disposed(store, CHILD).await.unwrap());

    reclamation.finish_disposal(DATABASE).await.unwrap();
    assert!(!disposed(store, CHILD).await.unwrap());
    assert!(store.list(Some(&ObjectKey::new(format!("collection/{prefix}")).unwrap())).await.unwrap().is_empty());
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

    let upload = Passthrough::collection("isolated-retirement/object").unwrap();
    upload.write(store.as_ref(), Bytes::new()).await.unwrap();
    let record = Retirement::new(1, [0; 32], BTreeSet::from([upload.key().clone()]), BTreeSet::new());
    retirements::record(store.as_ref(), CHILD, &record).await.unwrap();
    let result = Reclamation::over(cell.storage()).collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(result.pending, 0);
    assert!(matches!(store.head_fresh(upload.key()).await, Err(rtdb_blob::error::Error::MissingObject(_))));
}

#[tokio::test]
async fn a_stale_tombstone_observation_leaves_the_replacement_intact() {
    let store = rtdb_testkit::memory_store::MemoryStore::default();
    DisposalTombstone::write(&store, CHILD, Some(DATABASE)).await.unwrap();
    let mut observed = DisposalTombstone::read(&store, CHILD).await.unwrap();
    let old = store.list(None).await.unwrap().pop().unwrap();
    delete_missing_ok(&store, &old.key).await.unwrap();
    DisposalTombstone::write(&store, CHILD, Some(DATABASE)).await.unwrap();

    observed.pop().unwrap().delete(&store).await.unwrap();
    assert_eq!(DisposalTombstone::read(&store, CHILD).await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_unversioned_disposal_tombstone_is_refused() {
    let store = rtdb_testkit::memory_store::MemoryStore::default();
    let key = ObjectKey::new(format!("disposed/{}", CHILD.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    assert_eq!(DisposalTombstone::read(&store, CHILD).await.unwrap_err().code, "rtdb/disposal-tombstone-format");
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

    register_roots(store_ref, CHILD, 1, [(1, [5; 32])], None, Vec::new(), 0).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, &mut disposed_evidence, CHILD, &mut collected).await.unwrap(),
        "a member with a pending live root registry never enters leaf birth release"
    );
}
