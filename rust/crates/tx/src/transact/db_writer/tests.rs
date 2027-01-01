use super::*;
use rtdb_storage_encoding::position::TxId;

fn empty_head(memory: Arc<MemoryBudget>) -> HeadState {
    HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([4; 16]), &rtdb_unit_store::memory::writer(),
        rtdb_fold_persisted::catalog::PageCache::new(memory),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    )
}

#[test]
fn borrowed_binary_lookups_use_the_same_catalog_class_and_errors_as_owned_ids() -> Result<()> {
    use rtdb_storage_encoding::id::{KEY_PREFIX_COLUMN, PlacementClass};
    let head = empty_head(MemoryBudget::new(1 << 20));
    let set = ReadSet::empty(head.cut());
    let table = TableRef::new("app", "jobs");
    let key = rtdb_storage_encoding::row_key::row_key(b"a\0b", b"id");
    for class in [
        PlacementClass::Home,
        PlacementClass::Group { name: "jobs".into(), column: "_id".into() },
        PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() },
        PlacementClass::PartitionBy { column: "region".into() },
    ] {
        let mut reads = Reads::new(&set, &head);
        reads.catalog = Arc::new(head.snapshot().table_catalog().with_placement(&table, &class)?);
        for bytes in [key.as_slice(), b"missing place", b""] {
            let owned = reads.entity_iid(&table, &EntityId::Binary(bytes.to_vec()));
            let borrowed = reads.binary_iid(&table, bytes);
            assert_eq!(borrowed, owned, "{class:?}");
        }
    }
    Ok(())
}

#[test]
fn borrowed_placement_keys_preserve_type_order_and_follow_a_move() -> Result<()> {
    let head = empty_head(MemoryBudget::new(1 << 20));
    let set = ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let ids = [
        EntityId::String("x".into()), EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name("x")),
        EntityId::Integer(i64::MIN), EntityId::Integer(0), EntityId::Uuid([3; 16]), EntityId::Binary(vec![]),
        EntityId::Binary(b"x".to_vec()), EntityId::Binary(b"x\0".to_vec()), EntityId::Binary(vec![3; 16]),
    ];
    let tables = [TableRef::new("app", "a"), TableRef::new("app", "b")];
    for (table, tag) in tables.iter().zip([10, 20]) {
        for (id, index) in ids.iter().zip(0u8..) {
            reads.note_placed(table, id, Iid([tag + index; 16]))?;
        }
    }
    for (table, tag) in tables.iter().zip([10, 20]) {
        for (id, index) in ids.iter().zip(0u8..) {
            let iid = Iid([tag + index; 16]);
            assert_eq!(reads.placed_iid(table, id), Some(iid));
            if let EntityId::Binary(key) = id {
                assert_eq!(reads.binary_iid(table, key)?, iid);
                reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;
                let next = Iid([tag + index + 40; 16]);
                reads.note_keyed(table, id, next, PlacedWrite::Put)?;
                assert_eq!(reads.binary_iid(table, key)?, next);
                assert_eq!(reads.vacated_iid(table, id), Some(iid));
            }
        }
    }
    Ok(())
}

#[test]
fn failed_lookups_request_each_prefetch_key_once() {
    let head = empty_head(MemoryBudget::new(1 << 20));
    let set = ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let table = TableRef::new("app", "jobs");
    let iid = Iid([5; 16]);
    let shown = ShownRead { table: table.clone(), iid, columns: BTreeSet::from(["owner".into(), "_id".into()]) };
    let carrier = CarrierRead {
        table: table.clone(), iid, units: Arc::new(BTreeSet::from([[2; 32]])),
        told: rtdb_fold_persisted::persisted::Told::Every, emptied: true, most: 5,
    };
    let count = ReadKey::Count { table, range: CountKey::Present { columns: vec!["owner".into()], valid_at: Some(Timestamp(42)) } };
    for _ in 0..2 {
        assert!(needs_reads(&reads.shown(&shown).unwrap_err()));
        assert!(needs_reads(&reads.carriers(carrier.clone()).unwrap_err()));
        assert!(needs_reads(&reads.count(count.clone()).unwrap_err()));
        assert!(needs_reads(&reads.batch_time(9).unwrap_err()));
    }
    assert_eq!(reads.misses(), BTreeSet::from([
        ReadKey::Shown(shown), ReadKey::Carriers(carrier), count, ReadKey::BatchTime { pos: 9 },
    ]));
    assert!(reads.misses().is_empty());
    assert!(needs_reads(&reads.batch_time(10).unwrap_err()));
    assert_eq!(reads.into_misses(), BTreeSet::from([ReadKey::BatchTime { pos: 10 }]));
}

#[test]
fn replay_checks_the_signed_rows_in_the_head_without_a_second_staged_copy() -> Result<()> {
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_storage_encoding::coord::Version;
    use crate::transact::MetadataSections;

    let cut = Cut { basis: Basis::new([2; 16], 1), system_time: Timestamp(10) };
    let admission = SchemaAdmitted::from_single(RowAddresses::NAME, RowAddresses::ID);
    let mut meta = DbHead::genesis([2; 16])
        .admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::base_inventory())?
        .advance(cut)?;
    let mut authored = MetadataSections::default();
    let mut replayed = MetadataSections::default();
    let mut author_head = meta.clone();
    let slot = RowSlot { table: TableRef::new("app", "jobs"), writer_receipt: [7; 32] };
    let keyed = KeyedRowAddress { writer_receipt: slot.writer_receipt, iid: Iid([4; 16]), place_digest: Iid([6; 16]), row_hash: 9 };
    publish_addresses(cut, RecordRowAddresses::Author, vec![slot], vec![keyed], &mut authored, &mut author_head)?;
    assert!(!authored.agrees_with_replay(&replayed, &meta));
    publish_addresses(
        cut, RecordRowAddresses::Replay(authored.row_addresses.as_ref()), Vec::new(), Vec::new(), &mut replayed, &mut meta,
    )?;
    assert!(replayed.row_addresses.is_none());
    assert!(authored.agrees_with_replay(&replayed, &meta));
    assert_eq!(meta.snapshots()?, author_head.snapshots()?);
    let mut other = authored.clone();
    other.row_addresses = Some(RowAddresses::from_local_slots([2; 16], Version(1), vec![
        RowSlot { table: TableRef::new("app", "jobs"), writer_receipt: [7; 32] },
    ])?);
    assert!(!other.agrees_with_replay(&replayed, &meta));
    replayed.routed = true;
    assert!(!authored.agrees_with_replay(&replayed, &meta));
    Ok(())
}

#[test]
fn row_address_receipts_skip_unaddressed_slots_without_renumbering() -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let head = empty_head(Arc::clone(&memory));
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
fn claimed_versions_agree_with_the_masked_history_through_the_first_erase() {
    use rtdb_storage_encoding::{key_id::KeyId, time::EventPosition};
    let table = TableRef::new("app", "jobs");
    let iid = Iid([5; 16]);
    let event = |time, operation| StoredEvent {
        position: Some(EventPosition { transaction: TxId(time), ordinal: 1 }), origin: None, entity_key: None, iid,
        system_from: Timestamp(time), commit_position: 0, valid_time: Interval::from_micros(time, time + 10).unwrap(),
        operation, recency: None,
    };
    let put = |unit: &[u8]| StoredOperation::Put(StructFields::from([
        (rtdb_schema::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
        ("payload".into(), Value::Binary(vec![4; 128])),
    ]));
    let events = [
        event(9, put(b"closed")), event(8, put(b"open")), event(7, StoredOperation::DELETE),
        event(6, put(b"exact")), event(5, StoredOperation::Redacted), event(4, put(b"old")),
        event(3, StoredOperation::Erase), event(2, put(b"earlier")),
    ];
    let mark = |event: &StoredEvent| {
        let version = event.header().version();
        EraseMark { time: event.system_from, version: version.transaction_version().0, ordinal: version.ordinal() }
    };
    let check = |masks: &LineageErasures| {
        let materialized: Vec<_> = events.iter().cloned()
            .filter_map(|event| rtdb_fold_persisted::erasure::masked_stored_event(masks, &table, event)).collect();
        let actual = masked_versions(masks, &table, &events);
        assert_eq!(actual, versions(&materialized));
        actual.into_iter().map(|version| (version.system_from.0, version.cells.is_some())).collect::<Vec<_>>()
    };
    let mut masks = LineageErasures::default();
    assert_eq!(check(&masks).len(), 6);
    masks.close_units([KeyId::of(b"closed").0], Timestamp(10));
    masks.erase_version(&table, iid, mark(&events[3]), (Timestamp(11), 11));
    assert_eq!(check(&masks), [(9, false), (8, true), (7, false), (6, false), (5, false), (4, true)]);
    masks.erase_through(&table, iid, mark(&events[5]));
    assert_eq!(check(&masks), [(9, false), (8, true), (7, false), (6, false), (5, false)]);
}

#[test]
fn schema_validation_takes_the_existing_cells_and_removes_only_the_basis() {
    let payload = vec![3; 128];
    let bytes = payload.as_ptr();
    let basis = Basis::new([2; 16], 4);
    let cells = StructFields::from([
        ("_id".into(), Value::I64(42)),
        (SystemColumn::WrittenBasis.name().into(), Value::Binary(basis.to_bytes().to_vec())),
        ("body".into(), Value::Binary(payload)),
    ]);
    let version = Version { system_from: Timestamp(5), position: Some(4), valid: Interval::ALL, cells: Some(cells) };
    assert_eq!(version.written(), Some(basis));
    let cells = version.into_application_cells().unwrap();
    assert_eq!(cells.len(), 2);
    assert_eq!(cells.get("_id"), Some(&Value::I64(42)));
    let Some(Value::Binary(body)) = cells.get("body") else { panic!() };
    assert_eq!(body.as_ptr(), bytes);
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
