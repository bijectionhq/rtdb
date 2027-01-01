use super::*;

#[test]
fn a_put_refuses_a_lifetime_no_read_can_judge() {
    let expires = |value| StructFields::from([(rtdb_schema::model::EXPIRES.into(), value)]);
    let timestamp = Value::instant(7, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC");
    validate_cells(&BranchTable::default(), &expires(timestamp)).unwrap();
    let error = validate_cells(&BranchTable::default(), &expires(Value::I64(7))).unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::RESERVED_FIELD);
}

#[test]
fn range_counts_use_the_selected_instant_and_include_the_limit() {
    assert_eq!(state_step::range_time(Some(i64::MIN), 7), i64::MIN);
    assert_eq!(state_step::range_time(None, -1), -1);
    assert!(state_step::range_fits(0, 0));
    assert!(!state_step::range_fits(1, 0));
    let full = counted_row::recount(u64::MAX, false, false, true);
    assert_eq!(full, u64::MAX);
    assert!(state_step::range_fits(full, u64::MAX));
    assert_eq!(counted_row::recount(full, true, false, false), u64::MAX - 1);
    assert_eq!(counted_row::recount(0, false, true, false), 0);
}

#[test]
fn declared_numeric_index_counts_present_values_without_accepting_byte_bounds() {
    use rtdb_storage_encoding::logical::ScalarType;
    use rtdb_fold_persisted::persisted::{CountRange as CountKey, ReadKey};

    let index = IndexDefinition { name: "by_score".into(), column: "score".into(), additional_columns: vec![] };
    let mut definition = BranchTable::default();
    definition.indexes.insert(index.name.clone(), index.clone());
    let cells = StructFields::from([("score".into(), Value::I64(42))]);
    assert!(validate_cells(&definition, &cells).is_err());
    definition.schema = definition.schema.declare(&StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("score".into(), LogicalType::Scalar(ScalarType::I64)),
    ])).unwrap();
    validate_cells(&definition, &cells).unwrap();
    let mut range = CountRange {
        table: TableRef::new("public", "scores"), index: index.name.clone(),
        lower: None, upper: None, valid_at: None, n: 1,
    };
    range.check(&index, &definition.schema).unwrap();
    assert!(range.counts(&index, &cells));
    assert!(!range.counts(&index, &StructFields::from([("score".into(), Value::Null)])));
    assert!(matches!(db_writer::count_key(&range, &index, Timestamp(1)), ReadKey::Count {
        range: CountKey::Present { columns, .. }, ..
    } if columns == ["score"]));
    range.lower = Some(b"a".to_vec());
    assert!(range.check(&index, &definition.schema).is_err());
    range.check(&index, &Default::default()).unwrap();
    assert!(range.counts(&index, &StructFields::from([("score".into(), Value::Utf8("b".into()))])));
}

#[test]
fn read_valid_from_keeps_complete_history_unless_the_decision_bounds_it() {
    use rtdb_tx_contract::valid_time::ValidTimeBound;

    let table = TableRef::new("public", "docs");
    let cut = Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 10), system_time: Timestamp(1_000) };
    let meta = DbHead::genesis([1; 16]).advance(cut).unwrap();
    let request = |guards, then: Effects| GuardedWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(),
        require: Vec::new(),
        window: Window::default(),
        guards,
        then,
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None,
        anchor: Default::default(),
    };
    let put = |valid, if_absent| Effects::rows(vec![RowEffect::Put {
        table: table.clone(),
        rows: vec![Row { id: EntityId::Integer(1), valid, cells: StructFields::default() }],
        if_absent,
    }]);

    // Present-time put and present-time guard can soundly skip aged runs before cut.system_time.
    assert_eq!(read_valid_from(&meta, &request(vec![], put(None, false)), cut), Timestamp(1_000));
    assert_eq!(
        read_valid_from(
            &meta,
            &request(vec![Guard::Version { table: table.clone(), id: EntityId::Integer(1), valid_at: None, expect: crate::transact::Version::Absent }], Effects::default()),
            cut,
        ),
        Timestamp(1_000),
    );

    // Past valid-time guard lowers the bound to that instant.
    assert_eq!(
        read_valid_from(
            &meta,
            &request(vec![Guard::Version { table: table.clone(), id: EntityId::Integer(1), valid_at: Some(Timestamp(50)), expect: crate::transact::Version::Absent }], Effects::default()),
            cut,
        ),
        Timestamp(50),
    );

    // Insert-if-absent (or labelled write) over a past literal interval lowers the bound to interval.lower().
    let past = Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(20)), ValidTimeBound::Instant(Timestamp(40))).unwrap());
    assert_eq!(read_valid_from(&meta, &request(vec![], put(past, true)), cut), Timestamp(20));

    // Negative transaction-relative valid time lowers the bound conservatively against cut.system_time.
    let relative = Some(ValidTime::Relative {
        from: ValidTimeBound::TransactionMicros(-300),
        to: ValidTimeBound::TransactionMicros(0),
    });
    assert_eq!(read_valid_from(&meta, &request(vec![], put(relative, false)), cut), Timestamp(700));

    // Erase and visibility declarations require complete history (Timestamp::MIN).
    let erase = Effects::rows(vec![RowEffect::Erase { table: table.clone(), ids: vec![EntityId::Integer(1)] }]);
    assert_eq!(read_valid_from(&meta, &request(vec![], erase), cut), Timestamp::MIN);
    let declare_vis = Effects::catalog(vec![CatalogEffect::Declare {
        table: table.clone(),
        change: Declaration::Visibility(ScopeTagColumn { column: "label".into() }),
    }]);
    assert_eq!(read_valid_from(&meta, &request(vec![], declare_vis), cut), Timestamp::MIN);
}
