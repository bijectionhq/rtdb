use std::sync::Arc;

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::head::HeadState;

use super::*;

fn head() -> HeadState {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let meta = DbHead::genesis([1; 16]);
    HeadState::empty(
        rtdb_storage_encoding::coord::SpaceId([3; 32]), meta, &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    )
}

#[test]
fn an_untyped_arm_cannot_write_or_redeclare_a_system_or_typed_table() {
    let typed = rtdb_schema::model::TableName::new("app", "docs").unwrap();
    for table in [
        rtdb_fold_core::temporal::time_map::receipts_table(),
        rtdb_fold_core::temporal::time_map::batches_table(), rtdb_fold_persisted::history::group_counts_table(),
        typed.table_ref(), rtdb_typed_index::seek::Index::Changes.of(&typed), TableRef::new("rtdb", "_tables"),
        TableRef::new("rtdb", "bounds"),
    ] {
        let write = Effects::rows(vec![RowEffect::Put { table: table.clone(), rows: vec![Row {
            id: EntityId::Binary(vec![1]), valid: None, cells: StructFields::default(),
        }], if_absent: false }]);
        let drop = Effects::catalog(vec![CatalogEffect::Declare { table, change: Declaration::Drop }]);
        for effects in [write, drop] {
            assert_eq!(ClearedArm::of(&effects).err().unwrap().code, crate::errors::SYSTEM_TABLE);
        }
    }
}

#[test]
fn an_untyped_put_cannot_name_a_unit() {
    let row = |units: Value| Row {
        id: EntityId::Integer(1), valid: None,
        cells: StructFields::from([(rtdb_schema::model::UNITS.to_owned(), Cell::Value(units))]),
    };
    let put = |rows| Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), rows, if_absent: false }]);
    assert!(ClearedArm::of(&put(vec![row(Value::Null)])).is_ok(), "a SQL update copies a null");
    assert!(ClearedArm::of(&put(vec![row(Value::Utf8("unit".into()))])).is_err(), "a cell that lists no units cannot be read back");
    let named = row(Value::list(vec![Value::Binary(b"unit/subject".to_vec())]));
    let effects = put(vec![named.clone()]);
    let reserved = rtdb_storage_encoding::key_id::require_application_column(rtdb_schema::model::UNITS).unwrap_err();
    let refused = ClearedArm::of(&effects).err().unwrap();
    assert_eq!(refused.code, reserved.code);
    assert!(refused.to_string().contains("delete it and put its content again through a typed submission"), "{refused}");
    let mixed = put(vec![Row { id: EntityId::Binary(vec![1]), valid: None, cells: StructFields::default() }, named]);
    assert_eq!(ClearedArm::of(&mixed).err().unwrap().code, reserved.code);
}

#[test]
fn an_untyped_put_cannot_name_a_byte_id() {
    let put = |id| Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), rows: vec![Row {
        id, valid: None, cells: StructFields::default(),
    }], if_absent: false }]);
    assert!(ClearedArm::of(&put(EntityId::Integer(1))).is_ok());
    let refused = ClearedArm::of(&put(EntityId::Binary(vec![1]))).err().unwrap();
    assert_eq!(refused.code, Value::Binary(vec![1]).entity_id().unwrap_err().code);
}


#[test]
fn unobserved_puts_borrow_the_catalog_and_keep_only_the_final_effects() {
    let head = head();
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let view = View { head: &head, cut: head.cut(), reads: &reads };
    let table = TableRef::new("public", "docs");
    let id = EntityId::String("repeat".into());
    let row = |v| Row {
        id: id.clone(), valid: Some(ValidTime::Literal(Interval::ALL)),
        cells: StructFields::from([("z".into(), Cell::Value(Value::I64(v))), ("a".into(), Cell::Value(Value::Bool(true)))]),
    };
    let effects = Effects::rows(vec![RowEffect::Put { table: table.clone(), rows: vec![row(1), row(2)], if_absent: false }]);
    let arm = ClearedArm::of(&effects).unwrap();
    let visibility = DecisionScope::unrestricted();
    let unobserved = Candidate::apply_arm(&view, head.cut(), &arm, &visibility, false).unwrap();
    let observed = Candidate::apply_arm(&view, head.cut(), &arm, &visibility, true).unwrap();
    assert!(matches!(&unobserved.meta, Cow::Borrowed(meta) if std::ptr::eq(*meta, view.meta())));
    assert!(matches!(unobserved.write_definition(&table).unwrap(), Cow::Borrowed(_)));
    assert!(unobserved.own.is_empty());
    assert!(unobserved.touched.is_empty());
    assert_eq!(observed.own[&table][&id].versions.len(), 2);
    assert_eq!(unobserved.effects, observed.effects);
    let [Effect::Put { cells: first, .. }, Effect::Put { cells: second, .. }] = unobserved.effects.as_slice() else { panic!() };
    assert_eq!(first.keys().map(String::as_str).collect::<Vec<_>>(), ["a", "z", "_id", SystemColumn::WrittenBasis.name()]);
    assert_eq!(first.get("z"), Some(&Value::I64(1)));
    assert_eq!(second.get("z"), Some(&Value::I64(2)));
    assert_eq!(second.get("_id"), Some(&id.as_value()));
}

#[test]
fn placed_puts_move_the_key_after_registering_the_address_and_any_local_version() {
    use rtdb_storage_encoding::id::PlacementClass;
    let head = head();
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
    let table = TableRef::new("app", "records");
    let class = PlacementClass::PartitionBy { column: "region".into() };
    for track in [false, true] {
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let mut candidate = Candidate::new(&view, head.cut()).unwrap();
        candidate.track_own = track;
        candidate.placements.insert(table.clone(), class.clone());
        let cells = StructFields::from([("region".into(), Value::Binary(b"north".to_vec()))]);
        let bytes = b"north\0\x01record".to_vec();
        let address = bytes.as_ptr();
        let expected = EntityId::Binary(bytes.clone());
        let iid = rtdb_fold_persisted::live::row_iid(
            head.snapshot().lineage_keys(), &table, &class, &expected, Some(&cells),
        ).unwrap();
        assert!(candidate.execute_adapter_put(
            table.clone(), EntityId::Binary(bytes), Some(ValidTime::Literal(Interval::ALL)), cells, head.cut(),
        ).is_ok());
        let [Effect::Put { cells, .. }] = candidate.effects.as_slice() else { panic!() };
        let Some(Value::Binary(stored)) = cells.get("_id") else { panic!() };
        assert_eq!(stored.as_ptr(), address);
        assert_eq!(cells.keys().map(String::as_str).collect::<Vec<_>>(), ["region", "_id", SystemColumn::WrittenBasis.name()]);
        assert_eq!(reads.placed_iid(&table, &expected), Some(iid));
        assert_eq!(candidate.own.get(&table).is_some_and(|rows| rows.contains_key(&expected)), track);
    }
}

#[test]
fn a_split_adapter_put_keeps_the_same_identity_in_the_live_and_expired_spans() {
    let head = head();
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let view = View { head: &head, cut: head.cut(), reads: &reads };
    let table = TableRef::new("app", "records");
    let id = EntityId::Binary(b"row".to_vec());
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    for end in [0, 5, 10] {
        let mut candidate = Candidate::new(&view, head.cut()).unwrap();
        let track = candidate.track_own;
        candidate.write_owned_put(table.clone(), id.clone(), span(0, 10), StructFields::new(), Some(Timestamp(end)), track).unwrap();
        let mut effects = candidate.effects.iter();
        if end > 0 {
            let Some(Effect::Put { cells, valid, .. }) = effects.next() else { panic!() };
            assert_eq!(cells.get("_id"), Some(&id.as_value()));
            assert_eq!(*valid, span(0, end));
        }
        if end < 10 {
            let Some(Effect::Delete { id: deleted, valid, .. }) = effects.next() else { panic!() };
            assert_eq!(deleted, &id);
            assert_eq!(*valid, span(end, 10));
        }
        assert!(effects.next().is_none());
    }
}

#[test]
fn consecutive_declarations_keep_their_own_predecessor_and_move_the_recorded_schema() {
    let head = head();
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let view = View { head: &head, cut: head.cut(), reads: &reads };
    let table = TableRef::new("public", "docs");
    let cut = Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) };
    let mut candidate = Candidate::new(&view, cut).unwrap();
    let first = BranchTable { primary_key: vec!["name".into()], ..BranchTable::default() };
    let key = first.primary_key.as_ptr();
    assert!(matches!(candidate.meta, Cow::Borrowed(prior) if std::ptr::eq(prior, view.meta())));
    candidate.fold_definition(&table, &first).unwrap();
    assert_eq!(candidate.meta.head(), cut);
    assert_eq!(candidate.meta.table(&table), Some(&first));
    candidate.record_definition(&table, first);
    let second = BranchTable { erasable: true, ..candidate.metadata.defines()[0].1.clone() };
    candidate.fold_definition(&table, &second).unwrap();
    assert_eq!(candidate.meta.head(), cut);
    assert_eq!(candidate.meta.table(&table), Some(&second));
    candidate.record_definition(&table, second);
    assert_eq!(candidate.declared.len(), 1);
    let [(_, first), (_, second)] = candidate.metadata.defines() else { panic!() };
    assert_eq!(first.primary_key.as_ptr(), key);
    assert!(second.erasable);
    assert_eq!(candidate.meta.table(&table), Some(second));
}

#[test]
fn one_clipped_span_keeps_only_the_newest_version_including_a_delete() {
    let version = |start, end| Version {
        system_from: Timestamp(10), position: Some(1), valid: Interval::from_micros(start, end).unwrap(),
        cells: Some(StructFields::new()),
    };
    let mut history = [version(-3, 0), version(0, 7), version(-2, 8), version(7, 9)];
    let span = Interval::from_micros(0, 7).unwrap();
    {
        let mut single = visible_segments(&history, span);
        assert!(matches!(single, VisibleSegments::Single(Some(_))));
        let (from, to, winner) = single.next().unwrap();
        assert_eq!((from, to), (Timestamp(0), Timestamp(7)));
        assert!(std::ptr::eq(winner, &history[1]));
        assert!(single.next().is_none());
    }
    history[1].cells = None;
    assert!(matches!(visible_segments(&history, span), VisibleSegments::Single(None)));
    assert!(matches!(visible_segments(&history[..1], span), VisibleSegments::Single(None)));
    history[3].valid = Interval::from_micros(2, 4).unwrap();
    assert_eq!(visible_segments(&history, span).count(), 0);
    history[1].cells = Some(StructFields::new());
    let ranges: Vec<_> = visible_segments(&history, span).map(|(from, to, winner)| {
        assert!(std::ptr::eq(winner, &history[1]));
        (from.0, to.0)
    }).collect();
    assert_eq!(ranges, [(0, 2), (2, 4), (4, 7)]);
}

#[test]
fn repeated_labels_share_storage_and_a_replaced_label_still_counts() {
    let definition = BranchTable {
        visibility: Some(ScopeTagColumn { column: "label".into() }), single_scope_per_tx: true,
        ..BranchTable::default()
    };
    let cells = |label| StructFields::from([("label".into(), Value::Binary(vec![label]))]);
    let history = [Version {
        system_from: Timestamp(1), position: Some(1), valid: Interval::ALL, cells: Some(cells(1)),
    }];
    let mut scope = WriteScope::default();
    scope.write(&definition, &history, Interval::ALL, Some(&cells(1))).unwrap();
    assert_eq!(scope.labels.len(), 1);
    let held = scope.labels.first().unwrap().as_ptr();
    scope.write(&definition, &history, Interval::ALL, None).unwrap();
    assert_eq!(scope.labels.first().unwrap().as_ptr(), held);
    let mut replacing = WriteScope::default();
    assert_eq!(replacing.write(&definition, &history, Interval::ALL, Some(&cells(2))).unwrap_err().code,
        crate::errors::MIXED_WRITE_SCOPES);
    let mut invalid = WriteScope::default();
    assert_eq!(invalid.write(&definition, &history, Interval::ALL, Some(&StructFields::new())).unwrap_err().code,
        crate::errors::SCOPE_LABEL);
}

#[test]
fn a_same_arm_closure_masks_a_unit_before_a_marker_is_available() {
    use rtdb_query::erase::ErasedUnits;

    let head = head();
    let unit = vec![0, 8];
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
    let reads = Reads::new(&set, &head);
    let view = View { head: &head, cut: head.cut(), reads: &reads };
    let mut candidate = Candidate::new(&view, head.cut()).unwrap();
    assert!(candidate.is_erased(&unit).is_err());
    candidate.closing.insert(rtdb_storage_encoding::key_id::KeyId::of(&unit).0);
    assert!(candidate.is_erased(&unit).unwrap());
}
