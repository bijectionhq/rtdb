use super::*;
use rtdb_storage_encoding::position::TxId;

#[test]
fn row_address_receipts_skip_unaddressed_slots_without_renumbering() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 20);
    let meta = DbHead::genesis([4; 16]);
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), meta.clone(), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    );
    let mut buffer = TransactionBuffer::new(
        head.snapshot().clone(), TransactionKey { tx_id: TxId(8), system_time: Timestamp(10) }, memory,
    )?;
    let table = TableRef::new("public", "notes");
    let id = EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"place", b"key"));
    buffer.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL)?;
    buffer.delete(table.clone(), &id, Interval::ALL)?;
    let effect = Effect::Delete { table: table.clone(), id, valid: Interval::ALL, units: BTreeSet::new() };
    let (addressed_table, header) = addressed_event(&buffer, &effect)?.unwrap();
    let receipt = rtdb_format::event::writer_change_key(addressed_table, header);
    assert_eq!(header.ordinal(), 1);
    assert_eq!(receipt, rtdb_format::event::writer_change_key(&table, header));
    assert_eq!(&receipt[1..9], &1u64.to_be_bytes());
    assert_eq!(*addressed_table, table);
    Ok(())
}

#[test]
fn point_probe_matches_generation_filtered_history_at_delete_and_erase_edges() {
    let event = |from, to, operation| StoredEvent {
        position: None, origin: None, entity_key: None, iid: Iid([1; 16]),
        system_from: Timestamp(10), commit_position: 8, valid_time: Interval::from_micros(from, to).unwrap(),
        operation, recency: None,
    };
    let put = |at| StoredOperation::Put(StructFields::from([(
        SystemColumn::WrittenBasis.name().into(), Value::Binary(Basis::new([2; 16], at).to_bytes().to_vec()),
    )]));
    let events = [
        event(3, 5, StoredOperation::DELETE), event(6, 8, StoredOperation::Redacted),
        event(2, 9, put(2)), event(0, 10, put(1)), event(11, 12, StoredOperation::Erase),
        event(-1, 15, put(1)),
    ];
    for generation in 0..=3 {
        let mut history = versions(&events);
        history.retain(|version| version.in_generation(generation));
        for at in (-1..=15).map(Timestamp) {
            assert_eq!(Version::visible_event(&events, generation, at).as_ref(), visible(&history, at));
        }
    }
}

#[test]
fn every_row_change_that_an_interest_is_matched_with_signs_an_address_or_is_refused() {
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let key = rtdb_storage_encoding::row_key::row_key(b"input", b"x");
    let (id, iid) = (EntityId::Binary(key.clone()), Iid([5; 16]));
    let mark = rtdb_fold_core::erasure::EraseMark { time: Timestamp(10), version: 3, ordinal: 1 };
    let erase = |versions| Effect::EraseVersions {
        table: table.clone(), id: id.clone(), iid, versions, ends_visible: false, kept_counts: BTreeSet::new(),
    };
    let put = |id: Value| Effect::Put { table: table.clone(), valid: Interval::ALL, cells: StructFields::from([("_id".into(), id)]) };
    let changes = [
        put(Value::Binary(key.clone())),
        Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: BTreeSet::new() },
        Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid: Interval::ALL, units: BTreeSet::new() },
        Effect::Erase { table: table.clone(), id: id.clone() },
        Effect::EraseIid { table: table.clone(), id: id.clone(), iid },
        erase(vec![mark]),
    ];
    for change in &changes {
        assert_eq!(change.changed_row(), Some((&table, key.as_slice())), "{change:?}");
        let staged = keyed_slice(change) == Some((&table, key.as_slice()));
        let ledger = keyed_exact_erase_addresses(&keys, std::slice::from_ref(change)).unwrap().len() == 1;
        assert_eq!(owes_an_address(change), !ledger, "{change:?}");
        assert!(staged || ledger || erases_typed_row_whole(change), "nothing names {change:?}");
    }
    for silent in [
        erase(Vec::new()), put(Value::I64(1)), Effect::Place { table: table.clone(), placement: Default::default() },
        Effect::FamilyErase { issuer: [1; 16], position: 1, units: vec![[2; 32]], part: 0, more: false },
        Effect::RowsOwed { subjects: 1 },
    ] {
        assert_eq!(silent.changed_row(), None, "{silent:?}");
        assert!(!owes_an_address(&silent));
    }
}

#[test]
fn only_a_typed_row_is_never_erased_whole() {
    let id = EntityId::Binary(rtdb_storage_encoding::row_key::row_key(b"input", b"x"));
    let name = TableName::new("app", "jobs").unwrap();
    for (table, refused) in [
        (name.table_ref(), true), (rtdb_typed_index::seek::Index::Units.of(&name), false), (TableRef::new("public", "jobs"), false),
    ] {
        assert_eq!(erases_typed_row_whole(&Effect::Erase { table: table.clone(), id: id.clone() }), refused);
        assert_eq!(erases_typed_row_whole(&Effect::EraseIid { table, id: id.clone(), iid: Iid([5; 16]) }), refused);
    }
}

#[test]
fn keyed_exact_erasure_signs_the_ledger_and_repair_in_the_row_id_namespace() {
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let row = rtdb_storage_encoding::row_key::row_key(b"input", b"x");
    let iid = Iid([5; 16]);
    let erase = Effect::EraseVersions {
        table: table.clone(), id: EntityId::Binary(row.clone()), iid,
        versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(10), version: 3, ordinal: 1 }],
        ends_visible: false, kept_counts: BTreeSet::new(),
    };
    let effects = [erase.clone(), erase];
    let pairs = keyed_exact_erase_addresses(&keys, &effects).unwrap();
    let [(held, routes)] = pairs.as_slice() else { panic!("expected one erased row"); };
    assert_eq!(*held, &table);
    let receipts = [ChangeEventOrder::Ledger, ChangeEventOrder::ExactImage].map(|order| change_event_key(&table, order, &[&iid.0]));
    assert_eq!(routes.each_ref().map(|route| route.writer_receipt), receipts);
    for route in routes {
        assert_eq!(route.iid, iid);
        assert_eq!(route.place_digest, keys.change_place(&table, b"input"));
        assert_eq!(route.row_hash, keys.row_coordinate(&table, &row));
    }
}

#[test]
fn keyed_row_address_uses_the_logical_place_and_the_r73_row_coordinate() {
    let keys = LineageKeys::derive(&[8; 32]).unwrap();
    let table = TableRef::new("app", "jobs");
    let iid = Iid([5; 16]);
    for place in [b"input".as_slice(), b"in\0put", b""] {
        let row = rtdb_storage_encoding::row_key::row_key(place, b"x");
        let id = EntityId::Binary(row.clone());
        assert_eq!(key_place(&table, &id), Some(EntityId::Binary(place.to_vec())));
        let effect = Effect::Delete { table: table.clone(), id, valid: Interval::ALL, units: BTreeSet::new() };
        assert!(owes_an_address(&effect));
        let position = keyed_address_for_key(&keys, &table, keyed_slice(&effect).unwrap().1, iid, [4; 32]).unwrap().unwrap();
        assert_eq!(position.writer_receipt, [4; 32]);
        assert_eq!(position.iid, iid);
        assert_eq!(position.row_hash, keys.row_coordinate(&table, &row));
        assert_eq!(position.place_digest, keys.change_place(&table, place));
        assert_ne!(position.place_digest, keys.change_place(&table, b"output"));
    }
    for row in [b"".as_slice(), b"in\0", b"in\0\x02", b"in\0\xff"] {
        let id = EntityId::Binary(row.to_vec());
        assert_eq!(key_place(&table, &id), None);
        let effect = Effect::Delete { table: table.clone(), id, valid: Interval::ALL, units: BTreeSet::new() };
        assert!(!owes_an_address(&effect));
        assert!(keyed_address_for_key(&keys, &table, row, iid, [4; 32]).unwrap().is_none());
    }
}
