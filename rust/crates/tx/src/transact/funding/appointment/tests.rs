use super::*;

fn table() -> TableRef { TableRef::new("public", "receipts") }

fn absent(id: EntityId) -> Guard {
    Guard::Version { table: table(), id, valid_at: Some(Timestamp(10)), expect: Version::Absent }
}

fn put_effect(id: EntityId, valid: Interval) -> Effect {
    Effect::Put { table: table(), valid, cells: StructFields::from([("_id".into(), id.as_value())]) }
}

#[test]
fn a_consume_must_write_its_receipt_point_once_at_the_point_valid_time() {
    let guard = absent(EntityId::Integer(1));
    let point = ReceiptPoint::decode(&guard).unwrap();
    assert!(point.check_effects(&[put_effect(EntityId::Integer(1), Interval::ALL)], true).is_ok());
    assert!(point.check_effects(&[], true).is_err());
    let before_point = Interval::new(Timestamp(0), Timestamp(5)).unwrap();
    assert!(point.check_effects(&[put_effect(EntityId::Integer(1), before_point)], true).is_err());
}

#[test]
fn an_activation_must_not_write_its_receipt_point() {
    let guard = absent(EntityId::Integer(1));
    let point = ReceiptPoint::decode(&guard).unwrap();
    assert!(point.check_effects(&[put_effect(EntityId::Integer(2), Interval::ALL)], false).is_ok());
    assert!(point.check_effects(&[put_effect(EntityId::Integer(1), Interval::ALL)], false).is_err());
}

#[test]
fn a_delete_of_the_receipt_point_is_refused() {
    let guard = absent(EntityId::Integer(1));
    let point = ReceiptPoint::decode(&guard).unwrap();
    let delete = Effect::Delete { table: table(), id: EntityId::Integer(1), valid: Interval::ALL };
    assert!(point.check_effects(&[delete], false).is_err());
}

#[test]
fn a_fresh_preparation_reads_its_address_marker() {
    let request = Transact::prepare_funded_appointment(vec![5; 16], absent(EntityId::Integer(1)), Timestamp(100)).unwrap();
    let address = ReceiptPoint::decode(&request.requires[0]).unwrap().address().unwrap();
    assert_eq!(address_read_key(&request), Some(db_writer::ReceiptRow::read_key(Some(APPOINTMENT_ADDRESS_NAMESPACE), &address)));
    let Effect::Put { table, cells, .. } = address_marker(address, &request.key) else { panic!("expected a marker put") };
    assert_eq!(table, receipts_table());
    assert_eq!(cells.get(rtdb_fold_core::temporal::time_map::RECEIPT_KEY), Some(&Value::Binary(address.to_vec())));
}
