use super::*;
use super::super::licence::Licence;
use adapter::Mutation;

#[test]
fn replay_requires_the_exact_put_scope_keys() {
    let table = TableName::new("app", "stock").unwrap();
    let ops = [Mutation::Put { table: table.clone(), row: rtdb_submit::submit::PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: [vec![0, 1]].into(), valid_from: None, valid_to: None,
        expires: None, columns: Default::default(),
    } }];
    let image = |unit| adapter::Write::Put { table: table.clone(), row: typed::Row {
        key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: [unit].into(), valid: typed::ValidTime::ALWAYS, expires: None,
        columns: Default::default(),
    } };
    assert!(check_put_images(&ops, &[image(vec![0, 1])], Timestamp(10)).is_ok());
    assert!(check_put_images(&ops, &[image(vec![0, 2])], Timestamp(10)).is_err());
}

#[test]
fn replay_needs_a_live_in_bounds_image_for_each_atomic_add() {
    let table = TableName::new("app", "stock").unwrap();
    let add = Mutation::AtomicAdd(rtdb_submit::submit::AtomicAdd {
        table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, column: "count".into(),
        delta: 1, min: Some(1), max: Some(5),
    });
    let put = Mutation::Put { table: table.clone(), row: rtdb_submit::submit::PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(), valid_from: None, valid_to: None,
        expires: None, columns: Default::default(),
    } };
    let image = |value, expires| adapter::Write::Put { table: table.clone(), row: typed::Row {
        key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![2] }, units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires,
        columns: [("count".into(), typed::Value::Int64(value))].into(),
    } };
    let at = Timestamp(10);
    assert!(check_put_images(std::slice::from_ref(&add), &[image(1, None)], at).is_ok());
    assert!(check_put_images(std::slice::from_ref(&add), &[image(0, None)], at).is_err());
    let ops = [put, add];
    assert!(check_put_images(&ops, &[image(4, None), image(5, None)], at).is_ok());
    assert!(check_put_images(&ops, &[image(4, None)], at).is_err());
    assert!(check_put_images(&ops, &[image(4, None), image(6, None)], at).is_err());
    assert!(check_put_images(&ops, &[image(4, None), image(5, Some(10))], at).is_err());
}

#[test]
fn a_change_that_no_operation_names_is_refused_before_its_append_and_reported_after() {
    let table = TableName::new("app", "stock").unwrap();
    let other = TableName::new("app", "orders").unwrap();
    let primary = |id: &[u8]| typed::PrimaryKey { prefix: b"place".to_vec(), suffix: id.to_vec() };
    let key = |id: &[u8]| primary(id).encoded();
    let none = BTreeSet::new();
    let erase = || Mutation::Erase(adapter::EraseScope { scope_keys: [b"unit".to_vec()].into() });
    let ops = [
        Mutation::Delete { table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: b"place".to_vec(), suffix: b"one".to_vec() }, units: BTreeSet::new() },
        Mutation::DropTable { table: other.clone(), permit: [7; 32] },
        erase(),
        Mutation::Erase(adapter::EraseScope { scope_keys: [b"other".to_vec()].into() }),
    ];
    let asked = Asked::by(&ops);
    let unasked = Asks::default();
    assert_eq!(unasked, Asks { row: false, table: false, units: false });
    assert_eq!(asked.puts(&table, &primary(b"one")), Asks { row: true, ..unasked });
    assert_eq!(asked.puts(&table, &primary(b"two")), unasked);
    assert_eq!(asked.puts(&other, &primary(b"two")), Asks { table: true, ..unasked });
    assert!(!names(Change::Put, unasked) && !names(Change::Erase, Asks { row: true, ..unasked }));
    assert!(asked.deletes(&table, &key(b"one"), &none) && !asked.deletes(&table, &key(b"two"), &none));
    assert!(asked.drops(&other) && !asked.drops(&table));
    assert!(asked.erases(&[b"unit".to_vec()].into()));
    assert!(!asked.erases(&[b"unit".to_vec(), b"other".to_vec()].into()));
    assert!(!asked.erases(&BTreeSet::new()) && !asked.erases(&[b"else".to_vec()].into()));

    let bounds = rtdb_bounds::bound::bounds_table().table;
    for change in [Change::Put, Change::Erase, Change::Drop, Change::RemoveFromCommit] {
        let licence = licensed(By::Batch, owner_of(&table), change, false, true);
        assert_eq!(ruling(Occasion::BeforeAppend, licence), Ruling::Refuse);
        assert_eq!(ruling(Occasion::Recorded, licence), Ruling::Report);
    }
    for (change, bare) in [(Change::RemoveFromCommit, false), (Change::RemoveAlways, true), (Change::RemoveInterval, true), (Change::EndExpiries, true), (Change::Fold, true)] {
        assert_eq!(ruling(Occasion::Recorded, licensed(By::Batch, owner_of(&table), change, false, bare)), Ruling::Refuse);
    }
    assert_eq!(licensed(By::Batch, owner_of(&bounds), Change::Put, false, true), Licence::Given);
    assert_eq!(licensed(By::Reclaim, owner_of(&bounds), Change::RemoveAlways, false, true), Licence::Given);
    assert_eq!(licensed(By::Reclaim, owner_of(&table), Change::RemoveAlways, true, true), Licence::Refused);
    for by in [By::Batch, By::Sweep, By::Refusal] {
        for end in [Change::RemoveFromCommit, Change::RemoveAlways] {
            assert_eq!(licensed(by, owner_of(&bounds), end, false, true), Licence::Given, "the old end of a ledger row and the new one");
        }
    }
    for refund in [Change::Put, Change::RemoveFromCommit] {
        assert_eq!(licensed(By::Sweep, owner_of(&bounds), refund, false, true), Licence::Given);
        assert_eq!(licensed(By::Sweep, owner_of(&table), refund, false, true), Licence::Refused);
    }
}

#[test]
fn borrowed_addresses_keep_every_removal_and_distinguish_escaped_places() {
    let table = TableName::new("app", "stock").unwrap();
    let key = typed::PrimaryKey { prefix: vec![1, 0], suffix: vec![0, 2] };
    let other = typed::PrimaryKey { prefix: vec![1], suffix: vec![0, 0, 2] };
    let ops = [
        Mutation::Delete { table: table.clone(), key: key.clone(), units: [vec![1]].into() },
        Mutation::Retract { table: table.clone(), key: key.clone(), units: [vec![2]].into(),
            from: Some(adapter::Instant::CommitTime { plus_micros: 1 }), to: Some(adapter::Instant::At(20)) },
        Mutation::Delete { table: table.clone(), key: key.clone(), units: [vec![3]].into() },
        Mutation::AtomicAdd(adapter::AtomicAdd {
            table: table.clone(), key: other.clone(), column: "count".into(), delta: 1, min: None, max: None,
        }),
    ];
    let asked = Asked::by(&ops);
    assert!(asked.pages.is_empty());
    assert!(asked.rows.iter().all(|row| ops.iter().any(|op| std::ptr::eq(row.op, op))));
    for primary in [&key, &other] {
        assert_eq!(asked.puts(&table, primary).row, adapter::row_addresses(&ops).contains(&(table.clone(), primary.encoded())));
    }
    let id = key.encoded();
    assert!(asked.deletes(&table, &id, &[vec![1]].into()));
    assert!(asked.deletes(&table, &id, &[vec![3]].into()));
    assert!(!asked.deletes(&table, &id, &[vec![2]].into()));
    assert!(!asked.deletes(&table, &other.encoded(), &[vec![1]].into()));
    assert!(!asked.deletes(&table, &[1, 0, 2], &[vec![1]].into()));
    let valid = typed::ValidTime::new(11, Some(20)).unwrap();
    assert!(asked.retracts(&table, &id, &[vec![2]].into(), valid, Timestamp(10)));
    assert!(!asked.retracts(&table, &id, &[vec![2]].into(), valid, Timestamp(11)));

    let page = [Mutation::SweepExpired(vec![adapter::ExpiryEntry { table: table.clone(), key: id, expires: 5 }])];
    let asked = Asked::by(&page);
    assert!(asked.rows.is_empty() && asked.puts(&table, &key).row && !asked.puts(&table, &other).row);
}

#[test]
fn replay_compares_nested_values_at_their_stored_width() {
    use typed::{F32, F64, Value as Cell};
    let point = Cell::Point { lon: F64(1.0), lat: F64(-0.0) };
    let vector = Cell::Vector(vec![F32(0.0), F32(1.0)]);
    let decimal = Cell::Decimal { scale: 2, unscaled: -125 };
    let list = Cell::List(vec![Cell::Null, Cell::Id(vec![1]), Cell::Utf8("ok".into()), Cell::Timestamp(17)]);
    let record = Cell::Struct([
        ("empty".into(), Cell::Null), ("point".into(), point.clone()), ("items".into(), list.clone()),
        ("weight".into(), decimal.clone()), ("embedding".into(), vector.clone()),
    ].into());
    for expected in [&point, &vector, &decimal, &list, &record] {
        let stored = cells::stored(expected).unwrap();
        assert!(same_typed_cell(&stored, expected));
        assert!(!same_typed_cell(&Value::Null, expected));
    }
    assert!(!same_typed_cell(&Value::list(vec![Value::F64(0.0), Value::F64(1.0)]), &vector));
    assert!(!same_typed_cell(&Value::list(vec![Value::F32(0.0), Value::Null]), &vector));
    assert!(!same_typed_cell(&cells::stored(&Cell::Decimal { scale: 3, unscaled: -125 }).unwrap(), &decimal));
    let Value::Struct(mut extra) = cells::stored(&record).unwrap() else { panic!() };
    extra.insert("empty".into(), Value::Null);
    assert!(!same_typed_cell(&Value::Struct(extra), &record));
}

#[test]
fn direct_replay_checks_each_part_of_the_postings_in_writer_order() {
    let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
    let head = HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    );
    let cut = Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) };
    let from_commit = Interval::new(cut.system_time, Timestamp::MAX).unwrap();
    let writes = [adapter::Write::Put { table: TableName::new("app", "stock").unwrap(), row: typed::Row {
        key: typed::PrimaryKey { prefix: vec![1, 0, 2], suffix: vec![0, 3] },
        units: [vec![2], vec![1]].into(), valid: typed::ValidTime::ALWAYS, expires: Some(23),
        columns: [("name".into(), typed::Value::Utf8("stock".into())), ("absent".into(), typed::Value::Null)].into(),
    } }];
    let position = cut.basis.position();
    let lowered = lower(&writes, &BTreeSet::new(), position, cut.system_time, &|_| false).unwrap();
    let effects: Vec<_> = lowered.into_iter().map(|op| {
        let LoweredOp::Put { table, id, valid, mut cells } = op else { panic!() };
        cells.insert("_id".into(), id.as_value());
        cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
        Effect::Put { table, valid: replay_interval(valid, from_commit).unwrap(), cells }
    }).collect();
    let agrees = |effects: &[Effect]| {
        let mut rows = effects.iter();
        direct_rows(&head, &writes, cut, from_commit, position, &mut rows) && rows.next().is_none()
    };
    assert_eq!(effects.len(), 6);
    assert!(agrees(&effects));
    for (i, _) in effects.iter().enumerate() {
        let mut altered = effects.clone();
        let Effect::Put { cells, .. } = altered.get_mut(i).unwrap() else { panic!() };
        let Value::Binary(bytes) = cells.get_mut("_id").unwrap() else { panic!() };
        bytes.push(0);
        assert!(!agrees(&altered));
        altered.remove(i);
        assert!(!agrees(&altered));
    }
    let mut reordered = effects.clone();
    reordered.swap(3, 4);
    assert!(!agrees(&reordered));
    let mut altered = effects;
    let Effect::Put { cells, .. } = altered.last_mut().unwrap() else { panic!() };
    cells.insert(index::ROW_CELL.into(), Value::Binary(vec![0]));
    assert!(!agrees(&altered));
}

#[test]
fn sweep_cannot_omit_or_duplicate_the_ends_of_a_deleted_row() {
    let table = TableName::new("app", "stock").unwrap();
    let key = rtdb_storage_encoding::row_key::row_key(b"place", b"id");
    let page = [1, 2].map(|expires| adapter::ExpiryEntry { table: table.clone(), key: key.clone(), expires });
    let delete = adapter::Write::Delete {
        table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::All, units: BTreeSet::new(),
    };
    let end = |expiries| adapter::Write::EndExpiries { table: table.clone(), key: key.clone(), expiries };
    assert!(check_sweep(&page, &[]).is_ok());
    assert!(check_sweep(&page, &[end([1].into())]).is_ok());
    assert!(check_sweep(&page, &[delete.clone(), end([1, 2].into())]).is_ok());
    assert!(check_sweep(&page, &[delete.clone()]).is_err());
    assert!(check_sweep(&page, &[delete.clone(), end([2].into())]).is_err());
    assert!(check_sweep(&page, &[end([1].into()), end([1].into())]).is_err());

    for valid in [adapter::DeleteValidTime::FromCommit, adapter::DeleteValidTime::All] {
        let refund = |table: TableName| adapter::Write::Delete { table, key: key.clone(), valid, units: BTreeSet::new() };
        let swept = |last| check_sweep(&page, &[delete.clone(), end([1, 2].into()), last]);
        assert!(swept(refund(rtdb_bounds::bound::bound_blocks_table().table)).is_ok());
        assert!(swept(refund(rtdb_bounds::bound::bounds_table().table)).is_ok());
        assert!(swept(refund(rtdb_bounds::bound::bound_seeds_table().table)).is_err());
        assert!(swept(refund(TableName::new("app", "other").unwrap())).is_err());
    }
}

#[test]
fn redeclaration_after_drop_does_not_inherit_the_old_ttl() {
    use super::super::super::candidate::{dropped_storage, typed_storage};
    let prior = BranchTable { ttl_micros: Some(5), ..BranchTable::default() };
    let evolved = typed_storage(prior, &StructFields::new()).unwrap();
    assert_eq!(evolved.ttl_micros, Some(5));
    let fresh = typed_storage(dropped_storage(evolved, 9), &StructFields::new()).unwrap();
    assert_eq!(fresh.generation, 9);
    assert_eq!(fresh.ttl_micros, None);
    assert!(!fresh.dropped);
}

#[test]
fn a_placed_delete_must_address_the_derived_row() {
    let table = TableRef::new("app", "stock");
    let id = entity_id(b"row");
    let units = BTreeSet::new();
    let iid = Iid([1; 16]);
    let placed = Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid: Interval::ALL, units: units.clone() };
    let check = |expected| check_delete(Some(&placed), &table, &id, expected, Interval::ALL, &units);
    assert!(check(Some(iid)).is_ok());
    assert!(check(Some(Iid([2; 16]))).is_err());
    assert!(check(None).is_err());
    let ordinary = Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: units.clone() };
    assert!(check_delete(Some(&ordinary), &table, &id, Some(iid), Interval::ALL, &units).is_err());
}
