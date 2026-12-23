#[test]
fn source_transaction_id_preserves_signed_message_id_bytes() {
    let id = rtdb_value::position::TxId(-1);
    assert_eq!(serde_json::to_vec(&id).unwrap(), b"-1");
    assert_eq!(serde_json::from_slice::<rtdb_value::position::TxId>(b"-1").unwrap(), id);
}
