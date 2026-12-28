use rtdb_storage_encoding::position::{TxBasis, TxId};
use std::collections::BTreeMap;

#[test]
fn source_transaction_id_preserves_signed_message_id_bytes() {
    let id = rtdb_storage_encoding::position::TxId(-1);
    assert_eq!(serde_json::to_vec(&id).unwrap(), b"-1");
    assert_eq!(serde_json::from_slice::<rtdb_storage_encoding::position::TxId>(b"-1").unwrap(), id);
}

#[test]
fn await_basis_merge_keeps_each_database_and_partition() {
    let left = TxBasis { databases: BTreeMap::from([("a".into(), vec![TxId(2), TxId(9)])]) };
    let right = TxBasis { databases: BTreeMap::from([
        ("a".into(), vec![TxId(4), TxId(7)]), ("b".into(), vec![TxId(1)]),
    ]) };
    let merged = left.merge(&right).unwrap();
    assert_eq!(merged.databases["a"], vec![TxId(4), TxId(9)]);
    assert_eq!(merged.databases["b"], vec![TxId(1)]);
    assert!(left.merge(&TxBasis { databases: BTreeMap::from([("a".into(), vec![TxId(1)])]) }).is_err());
}
