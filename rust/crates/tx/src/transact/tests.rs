use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, receipt_id, receipts_columns};

use super::db_writer::{ReceiptRow, Version, visible};
use super::*;

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: key.to_vec(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: Some(Erasure::Pending), decision_clock: None, store_reading: None, adapter: None,
    }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32].into(), receipt_namespace: Some([1; 32]), workload: None,
        workload_digest: None, timed_store: None, installed: None, anchor: Default::default(),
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
        requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Place::Home,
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
fn a_store_reading_is_an_effect_ahead_of_the_rows() {
    let mut receipt = receipt(&[4; 16]);
    receipt.store_reading = Some(Timestamp(5));
    let effects = state::with_store_reading(&receipt, &[Effect::Erase { table: store_table(), id: EntityId::Binary(vec![1]) }]);
    assert!(matches!(effects.as_slice(), [Effect::StoreReading(Timestamp(5)), Effect::Erase { .. }]));
}

fn store_record() -> (ResolvedTransact, FoldMeta) {
    let request = Transact {
        key: vec![5; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
        ops: vec![Op::Store(StoreAppend { writes: Vec::new(), bounds: Vec::new(), derives: Vec::new(), window: Window::default(), alternative: None })],
        otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
    };
    let canonical = request.canonical_request().unwrap();
    let mut receipt = receipt(&request.key);
    receipt.erasure = None;
    receipt.store_reading = Some(Timestamp(20));
    let tx = ResolvedTransact {
        fingerprint: Sha256::digest(canonical.as_bytes()).into(), receipt, effects: Vec::new(), before: None,
        receipt_namespace: None, admitted_at: Timestamp(20), commit_ts: Timestamp(20), workload: None, workload_digest: None,
        request: Some(canonical), timed_store: None, adapter_frame: None, receipt_elsewhere: false,
    };
    (tx, FoldMeta::new([7; 16]))
}

#[test]
fn a_store_record_is_bound_to_the_request_it_carries() {
    let (tx, meta) = store_record();
    state::check_store_binding(&meta, &tx).unwrap();
    let refused = |change: fn(&mut ResolvedTransact)| {
        let mut tx = tx.clone();
        change(&mut tx);
        state::check_store_binding(&meta, &tx).unwrap_err().code
    };
    let invalid = invalid_record().code;
    assert_eq!(refused(|tx| tx.fingerprint = [0; 32]), invalid, "a fingerprint of another request");
    assert_eq!(refused(|tx| tx.receipt.key = vec![6; 16]), invalid, "a receipt under another key");
    assert_eq!(refused(|tx| tx.receipt_namespace = Some([1; 32])), invalid, "a scoped namespace");
    assert_eq!(refused(|tx| tx.workload_digest = Some([1; 32])), invalid, "a workload authorization");
    assert_eq!(refused(|tx| tx.receipt.erasure = Some(Erasure::Pending)), invalid, "an erasure");
    assert_eq!(refused(|tx| tx.request = None), invalid, "no request");
}

#[test]
fn only_a_store_record_writes_receiver_owned_address_state() {
    let (mut tx, meta) = store_record();
    let owned = Effect::Erase { table: store_table(), id: EntityId::Binary(rtdb_fold_persisted::store::closure_fence::SCAN_ROUTES.to_vec()) };
    tx.effects = vec![owned];
    state::check_store_binding(&meta, &tx).unwrap();
    tx.receipt.store_reading = None;
    assert_eq!(state::check_store_binding(&meta, &tx).unwrap_err().code, invalid_record().code);
    tx.effects.clear();
    state::check_store_binding(&meta, &tx).unwrap();
    tx.receipt_namespace = Some(address_close::scan::receipt_namespace());
    assert_eq!(state::check_store_binding(&meta, &tx).unwrap_err().code, invalid_record().code,
        "an ordinary record cannot answer in the scan namespace");
}

#[test]
fn only_erasure_passes_a_suspension_and_only_its_effects_leave_it_unbroken() {
    let request = |ops: Vec<Op>, otherwise: Vec<Op>| Transact {
        key: vec![5; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), ops, otherwise, requires: Vec::new(),
        custody_request_digest: None, request_memory: None, anchor: Default::default(),
    };
    let erase = || Op::Erase { table: store_table(), ids: vec![EntityId::Binary(vec![1])], permit_digest: None };
    let scope = || Op::EraseScope { table: store_table(), permit_digest: None };
    let delete = || Op::Delete { table: store_table(), ids: vec![EntityId::Binary(vec![1])], valid: None };
    assert!(request(vec![erase()], Vec::new()).erasure_only());
    assert!(request(vec![scope()], vec![erase()]).erasure_only());
    assert!(!request(vec![erase(), delete()], Vec::new()).erasure_only(), "an erase beside a delete commits the delete");
    assert!(!request(vec![erase()], vec![delete()]).erasure_only(), "the other branch may commit");
    assert!(!request(Vec::new(), Vec::new()).erasure_only());
    let revoke = || Op::RevokeCustodyGroup { group: [1; 16], inventory_sha256: [2; 32] };
    assert!(request(vec![revoke()], Vec::new()).erasure_only(), "a revocation owes its key's destroy");
    assert!(!request(vec![revoke(), Op::CreateCustodyGroup { group: [3; 16] }], Vec::new()).erasure_only());

    let (mut tx, _) = store_record();
    assert!(!tx.writes_beyond_erasure(), "a record with no effect commits nothing");
    tx.effects = vec![Effect::Erase { table: store_table(), id: EntityId::Binary(vec![1]) }, Effect::EraseScope { table: store_table() }];
    assert!(!tx.writes_beyond_erasure());
    tx.effects.push(Effect::Meta(rtdb_fold_persisted::meta::FoldMetaEffect::RevokeCustodyGroup { group: [1; 16] }));
    assert!(!tx.writes_beyond_erasure(), "a revocation is erasure");
    let mut created = tx.clone();
    created.effects.push(Effect::Meta(rtdb_fold_persisted::meta::FoldMetaEffect::CreateCustodyGroup { group: [3; 16] }));
    assert!(created.writes_beyond_erasure(), "a custody group's creation is an ordinary write");
    tx.effects.push(Effect::StoreKey(vec![1]));
    assert!(tx.writes_beyond_erasure());
}
