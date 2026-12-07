use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, receipt_id, receipts_columns};

use super::db_writer::{ReceiptRow, Version, visible};
use super::*;

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: key.to_vec(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: Some(Erasure::Pending), decision_clock: None, adapter: None, not_after: None,
    }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32].into(), receipt_namespace: Some([1; 32]), workload: None,
        workload_digest: None, installed: None, anchor: Default::default(),
    }
}

#[test]
fn an_unsettled_timed_write_blocks_a_new_decision() {
    state::Settlement::Ready.require_ready().unwrap();
    let error = state::Settlement::AwaitingTerminal.require_ready().unwrap_err();
    assert_eq!(error.code, "rtdb/transaction-pending");
}

#[test]
fn a_stored_receipt_survives_its_row_encoding() {
    let original = stored(&[4; 16]);
    let decoded = StoredReceipt::decode(&original.encode().unwrap()).unwrap();
    assert_eq!(decoded.receipt, original.receipt);
    assert!(decoded.fingerprint == [9; 32]);
    assert_eq!(decoded.receipt_namespace, Some([1; 32]));
}

#[test]
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_id() {
    let row = stored(&[4; 16]).row(Some([1; 32])).unwrap();
    let id = row.id();
    assert_eq!(id, receipt_id(Some([1; 32]), &[4; 16]));
    let cells = row.cells();
    assert_eq!(cells.get("_id"), Some(&id.as_value()));
    for column in receipts_columns().keys() {
        assert!(cells.contains_key(column), "missing {column}");
    }
    assert_eq!(cells.get(RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(vec![1; 32])));
    assert_eq!(cells.get(RECEIPT_KEY), Some(&Value::Binary(vec![4; 16])));
    assert!(matches!(cells.get(RECEIPT_BODY), Some(Value::Binary(_))));
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let row = ReceiptRow { namespace: None, key: vec![4; 16], encoded: vec![1], anchor: rtdb_value::id::Place::Home };
    assert_eq!(row.cells().get(RECEIPT_NAMESPACE), Some(&Value::Null));
}

/// SHARD-v1 §11 F8 vectors: the lineage secret is `0x5a` × 32, the namespace `[1; 32]`, the key `attempt`, and the
/// anchor `place("", "acme")`.
#[test]
fn a_receipt_anchored_at_a_place_takes_that_place_s_id_and_iid_and_a_home_receipt_keeps_its_own() {
    use rtdb_value::id::Place;
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    let anchor = Place::At(keys.place("", &EntityId::String("acme".into())));
    assert_eq!(anchor, Place::At([0x15, 0xb7, 0x45, 0x9a]));
    let row = |anchor| ReceiptRow { namespace: Some([1; 32]), key: b"attempt".to_vec(), encoded: vec![1], anchor };
    let table = keys.table(&rtdb_fold_core::temporal::time_map::receipts_table());

    let home = row(Place::Home);
    assert_eq!(home.id(), receipt_id(Some([1; 32]), b"attempt"), "a home receipt keeps today's id");
    assert_eq!(home.id(), EntityId::Binary(hex_bytes("74e028198f06e88021d28ad647cbaec8")));
    assert_eq!(hex(&table.at(Place::Home, &home.id()).0), "efe9e50224e952ffd7133032632018de");
    assert_eq!(table.at(Place::Home, &home.id()), table.of(&home.id()));

    let anchored = row(anchor);
    assert_eq!(anchored.id(), EntityId::Binary(hex_bytes("15b7459a74e028198f06e88021d28ad6")));
    assert_eq!(hex(&table.at(anchor, &anchored.id()).0), "15b7459ae8705bab445cb756a4612b4d");

    for row in [home, anchored] {
        let anchor = row.anchor;
        let cells = row.cells();
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a binary _id") };
        assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(id.clone()), Some([1; 32]), b"attempt"),
            Some(anchor), "staging reads the anchor back from the row's _id");
    }
    assert_eq!(rtdb_fold_core::temporal::time_map::receipt_anchor(&EntityId::Binary(vec![0; 16]), Some([1; 32]), b"attempt"), None);
}

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

#[test]
fn an_anchored_request_carries_its_anchor_in_its_canonical_encoding_and_a_home_request_keeps_its_bytes() {
    use rtdb_value::id::Place;
    let home = Transact {
        key: vec![4; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), ops: Vec::new(), otherwise: Vec::new(),
        requires: Vec::new(), request_digest: None, request_memory: None, anchor: Place::Home,
    };
    let bytes = home.canonical_request().unwrap();
    assert_eq!(bytes.as_bytes(), encoding::encode(&home).unwrap().as_slice(), "a home request's canonical bytes are its payload");
    assert_eq!(bytes.anchor(), Place::Home);

    let anchored = Transact { anchor: Place::At([0x15, 0xb7, 0x45, 0x9a]), ..home.clone() };
    let canonical = anchored.canonical_request().unwrap();
    assert!(canonical.as_bytes().ends_with(bytes.as_bytes()));
    assert_ne!(canonical, bytes, "the anchor is part of what the request's digest covers");
    assert_ne!(anchored.logical_sha256().unwrap(), home.logical_sha256().unwrap());
    assert_eq!(canonical.anchor(), anchored.anchor);
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.anchor, anchored.anchor);
    assert_eq!(decoded.key, anchored.key);
    assert_eq!(bytes.decode().unwrap().anchor, Place::Home);

    let truncated = &canonical.as_bytes()[..canonical.as_bytes().len() - bytes.as_bytes().len() - 1];
    assert!(Transact::decode_canonical_request(truncated).is_err());
}

#[test]
fn branch_operations_refuse_as_retired() {
    let error = branches_retired();
    assert_eq!(error.code, BRANCHES_RETIRED);
    assert_eq!(error.category, AnomalyCategory::Unsupported);
}

#[test]
fn an_expired_interval_reads_as_absent_while_the_put_interval_is_visible() {
    let put = Version {
        system_from: Timestamp(10), valid: Interval::new(Timestamp(10), Timestamp(20)).unwrap(),
        cells: Some(StructFields::from([("_id".into(), Value::Utf8("a".into()))])),
    };
    let expired = Version { system_from: Timestamp(10), valid: Interval::new(Timestamp(20), Timestamp::MAX).unwrap(), cells: None };
    let history = [expired, put];
    assert!(visible(&history, Timestamp(15)).is_some());
    assert!(visible(&history, Timestamp(25)).is_none());
}

#[test]
fn only_erasure_passes_a_suspension_and_only_its_effects_leave_it_unbroken() {
    let table = || TableRef::new("public", "notes");
    let request = |ops: Vec<Op>, otherwise: Vec<Op>| Transact {
        key: vec![5; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), ops, otherwise, requires: Vec::new(),
        request_digest: None, request_memory: None, anchor: Default::default(),
    };
    let erase = || Op::Erase { table: table(), ids: vec![EntityId::Binary(vec![1])], permit_digest: None };
    let scope = || Op::EraseScope { table: table(), permit_digest: None };
    let delete = || Op::Delete { table: table(), ids: vec![EntityId::Binary(vec![1])], valid: None };
    assert!(request(vec![erase()], Vec::new()).erasure_only());
    assert!(request(vec![scope()], vec![erase()]).erasure_only());
    assert!(!request(vec![erase(), delete()], Vec::new()).erasure_only(), "an erase beside a delete commits the delete");
    assert!(!request(vec![erase()], vec![delete()]).erasure_only(), "the other branch may commit");
    assert!(!request(Vec::new(), Vec::new()).erasure_only());

    let canonical = request(vec![erase()], Vec::new()).canonical_request().unwrap();
    let mut tx = ResolvedTransact {
        fingerprint: Sha256::digest(canonical.as_bytes()).into(), receipt: receipt(&[5; 16]), effects: Vec::new(), before: None,
        receipt_namespace: None, admitted_at: Timestamp(20), commit_ts: Timestamp(20), workload: None, workload_digest: None,
        request: Some(canonical), adapter_frame: None, receipt_elsewhere: false,
    };
    assert!(!tx.writes_beyond_erasure(), "a record with no effect commits nothing");
    tx.effects = vec![Effect::Erase { table: table(), id: EntityId::Binary(vec![1]) }, Effect::EraseScope { table: table() }];
    assert!(!tx.writes_beyond_erasure());
    tx.effects.push(Effect::Delete { table: table(), id: EntityId::Binary(vec![1]), valid: Interval::ALL });
    assert!(tx.writes_beyond_erasure());
}

/// SHARD-v1 §13 A4: a claim's basis above the head is refused unless the reads span shards, and then only at or below
/// the version below the decision's, of this database. `exact` itself still refuses every basis above the head, though
/// the batch-time lookup would answer one with the head's time. A basis an in-place restore undid is refused on every
/// path, a shard that restored only its global replica included (review counterexample 2).
#[tokio::test]
async fn a_claim_basis_above_the_head_needs_reads_across_shards_below_the_decision() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_fold_persisted::{meta::RestoreRecord, persisted::ReadKey};

    let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        rtdb_budget::kernel::DatabaseId([3; 32]), FoldMeta::new([1; 16]), &store,
        rtdb_fold_persisted::pages::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_testkit::keys::lineage_keys(),
    );
    let database_id = head.cut().basis.database_id();
    let basis = |position| Basis::new(database_id, position);
    for (position, time) in [(5, 10), (9, 20)] {
        let cut = Cut { basis: basis(position), system_time: Timestamp(time) };
        let write = rtdb_fold_persisted::live::TransactionBuffer::new(head.snapshot.clone(), db_writer::tx_key(cut)?, Arc::clone(&budget))?
            .stage()?;
        let live = head.live().apply(&write)?;
        let meta = Arc::new(head.meta.advance(cut)?);
        head = HeadState::from_parts((*head.catalog).clone(), meta, live, head.snapshot.lineage_keys().clone())?;
    }
    let cut = head.cut();
    let future = [10, 12, u64::MAX];
    let keys: BTreeSet<ReadKey> = [7].into_iter().chain(future).map(|pos| ReadKey::BatchTime { pos })
        .chain([5, 7, 10].map(|pos| ReadKey::CutTime { pos })).collect();
    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
    let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
    let mut prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
    {
        // N = 1: one shard's reads. The lookup answers every future position with the head's time; no claim takes it.
        let reads = db_writer::Reads::new(&prefetched, &head);
        assert_eq!(reads.batch_time(u64::MAX)?, Some(Timestamp(20)));
        for position in future {
            assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
            assert_eq!(state::exact(&reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
        }
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(7))?.system_time, Timestamp(10));
    }
    // Read across shards for a decision at 12: a basis at 10 is below it, at the newest batch time of every shard
    // read; 12 and above are not yet decided.
    prefetched.read_across(11);
    let reads = db_writer::Reads::new(&prefetched, &head);
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(10))?, Cut { basis: basis(10), system_time: Timestamp(20) });
    for position in [12, u64::MAX] {
        assert_eq!(state::claim_cut(&head.meta, &reads, cut, basis(position)).unwrap_err().code, "rtdb/unknown-basis", "{position}");
    }
    let mut other = database_id;
    other[0] ^= 0xff;
    assert_eq!(state::claim_cut(&head.meta, &reads, cut, Basis::new(other, 10)).unwrap_err().code, "rtdb/unknown-basis");
    // `exact` and every caller of it but a claim refuse a basis above the head as before.
    assert_eq!(state::exact(&reads, cut, basis(10)).unwrap_err().code, "rtdb/unknown-basis");

    // Home's restore to 5 at 11, folded as a replica restore: a basis in `(5, 11)` is refused before any lookup, on the
    // path across shards and on one shard's; 5 itself is not undone.
    let restored = head.meta.restored_global_replica(RestoreRecord {
        position: 5, cap: Timestamp(20), at: 11, through: 11, root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    });
    for position in [7, 10] {
        assert_eq!(state::claim_cut(&restored, &reads, cut, basis(position)).unwrap_err().code, rtdb_value::error::CUT_UNDONE, "{position}");
    }
    assert_eq!(state::claim_cut(&restored, &reads, cut, basis(5))?.basis, basis(5), "5 itself is not undone");
    Ok(())
}
