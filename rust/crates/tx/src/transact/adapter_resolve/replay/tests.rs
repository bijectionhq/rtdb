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
    let key = |id: &[u8]| rtdb_storage_encoding::row_key::row_key(b"place", id);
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
    assert_eq!(asked.puts(&table, key(b"one")), Asks { row: true, ..unasked });
    assert_eq!(asked.puts(&table, key(b"two")), unasked);
    assert_eq!(asked.puts(&other, key(b"two")), Asks { table: true, ..unasked });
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
