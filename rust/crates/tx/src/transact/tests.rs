use rtdb_temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, receipt_iid, receipts_columns};

use super::holder::{ReceiptRow, Version, visible};
use super::*;

fn receipt(key: &[u8]) -> Receipt {
    Receipt {
        key: key.to_vec(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30), outcome: Outcome::Then,
        replayed: false, erasure: Some(Erasure::Pending), decision_clock: None, store_reading: None,
    }
}

fn stored(key: &[u8]) -> StoredReceipt {
    StoredReceipt {
        receipt: receipt(key), fingerprint: [9; 32].into(), receipt_namespace: Some([1; 32]), workload: None,
        workload_digest: None, timed_store: None, installed: None,
    }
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
fn a_receipt_row_fills_every_declared_receipts_column_under_its_lookup_iid() {
    let row = stored(&[4; 16]).row(Some([1; 32])).unwrap();
    let iid = row.iid();
    assert_eq!(iid, receipt_iid(Some([1; 32]), &[4; 16]));
    let cells = row.cells();
    assert_eq!(cells.get("_id"), Some(&Value::Binary(iid.0.to_vec())));
    for column in receipts_columns().keys() {
        assert!(cells.contains_key(column), "missing {column}");
    }
    assert_eq!(cells.get(RECEIPT_NAMESPACE), Some(&Value::FixedSizeBinary(vec![1; 32])));
    assert_eq!(cells.get(RECEIPT_KEY), Some(&Value::Binary(vec![4; 16])));
    assert!(matches!(cells.get(RECEIPT_BODY), Some(Value::Binary(_))));
}

#[test]
fn an_unscoped_receipt_row_has_a_null_namespace() {
    let row = ReceiptRow { namespace: None, key: vec![4; 16], encoded: vec![1] };
    assert_eq!(row.cells().get(RECEIPT_NAMESPACE), Some(&Value::Null));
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
