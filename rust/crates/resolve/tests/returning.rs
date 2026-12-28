use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::read::over_bare_snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_resolve::{ResolveContext, SqlResolve};
use rtdb_database::resolution::Resolver as _;
use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use rtdb_tx_contract::{values::SqlArguments, returned_rows::ReturnedRows};
use {rtdb_value::timestamp::Timestamp, rtdb_storage_encoding::value::Value};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn returning_projects_the_same_rows_that_the_transaction_changes() {
    let memory = MemoryBudget::new(1 << 28);
    {
        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), embedded: &rtdb_xtql::Xtql, side_indexes: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let resolver = Arc::new(SqlResolve::new(context.clone()));
        let mut batch = resolver.open(over_bare_snapshot(state.value().snapshot()), Timestamp(100), SubmitOptions::default(), rtdb_domain::scope::DecisionScope::unrestricted()).unwrap();
        let text = |value: &str| Value::Utf8(value.into());
        let cases = [
            ("INSERT INTO docs (_id,foo) VALUES (1,'bar') RETURNING * EXCLUDE foo",
             vec![vec![Value::I64(1)]]),
            ("INSERT INTO docs (_id,foo) VALUES (2,'bar'),(3,'wuf') RETURNING _id",
             vec![vec![Value::I64(2)], vec![Value::I64(3)]]),
            ("UPDATE docs SET foo='toto' WHERE _id=1 RETURNING _id+1,foo AS bar",
             vec![vec![Value::I64(2), text("toto")]]),
            ("DELETE FROM docs WHERE _id=3 RETURNING _id, foo",
             vec![vec![Value::I64(3), text("wuf")]]),
            ("INSERT INTO docs RECORDS {_id:4,foo:'records'} RETURNING foo",
             vec![vec![text("records")]]),
            ("UPDATE docs SET foo='bar' WHERE _id=2 RETURNING _id",
             vec![]),
        ];
        for (sql, expected) in cases {
            assert_eq!(returned_values(&batch.apply_returning(sql, &rtdb_tx_contract::values::SqlBinding::in_public(), None).await.unwrap()), expected, "{sql}");
        }
        let arguments = SqlArguments::from_rows(
            vec![vec![text("parameter"), Value::I64(4), text("returned")]], &memory,
        ).unwrap();
        let result = batch.apply_returning(
            "UPDATE docs SET foo=? WHERE _id=? RETURNING foo, ?", &rtdb_tx_contract::values::SqlBinding::in_public(), Some(&arguments),
        ).await.unwrap();
        assert_eq!(returned_values(&result), [vec![text("parameter"), text("returned")]]);
        let read = batch.read().unwrap();

        let catalog = CatalogSnapshot::new(
            "xtdb",
            BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![read], Arc::clone(&context.storage), rtdb_query::open_source))])).unwrap();
        let query_context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(101), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &context.cancellation).unwrap();
        let plan = rtdb_sql::prepare_in("SELECT _id,foo FROM docs ORDER BY _id", &rtdb_xtql::Xtql, &query_context.catalog, &Default::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
        let prepared = PreparedQuery::from_prepared(plan, &memory).unwrap();
        let mut cursor = prepared.execute(Arc::clone(&query_context), vec![]).await.unwrap();
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                rows.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<Vec<_>, _>>().unwrap());
            }
        }
        assert_eq!(rows, [vec![Value::I64(1), Value::Utf8("toto".into())], vec![Value::I64(2), Value::Utf8("bar".into())], vec![Value::I64(4), Value::Utf8("parameter".into())]]);
    }
    assert_eq!(memory.used_bytes(), 0);
}

/// Row 1 expired at 150 and no sweep removed it; row 2 has no lifetime. The database last committed at 100, before the
/// expiry, and each statement runs first in a transaction at 200, so the transaction's time judges it and not the cut.
#[tokio::test]
async fn a_statement_acts_on_no_expired_row_before_its_sweep() {
    let memory = MemoryBudget::new(1 << 28);
    let text = |value: &str| Value::Utf8(value.into());
    let expires = Value::instant(150, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC");
    let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let key = rtdb_storage_encoding::position::TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(100) };
    let mut write = rtdb_fold_persisted::live::TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    for (id, expires) in [(1, Some(expires)), (2, None)] {
        let mut cells = rtdb_storage_encoding::ordered::StructFields::from([("_id".into(), Value::I64(id)), ("foo".into(), text("old"))]);
        if let Some(expires) = expires { cells.insert("_expires".into(), expires); }
        write.put(table.clone(), cells, rtdb_value::time::Interval::ALL).unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();
    let cut = rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([0; 16], 1), system_time: Timestamp(100) };
    let head = over_bare_snapshot(state.value().snapshot()).into_head();
    let meta = head.meta.advance(cut).unwrap();
    let base = rtdb_fold_persisted::read::read(&head.with_meta(Arc::new(meta)), None, cut).unwrap();
    let resolver = Arc::new(SqlResolve::new(ResolveContext {
        database: "xtdb".into(),
        storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(), embedded: &rtdb_xtql::Xtql, side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(), execution_observer: None, tracer: None,
    }));
    for (sql, expected) in [
        ("UPDATE docs SET foo='new' WHERE TRUE RETURNING _id", vec![vec![Value::I64(2)]]),
        ("UPDATE docs SET foo='new' WHERE _id=1 RETURNING _id", vec![]),
        ("DELETE FROM docs WHERE TRUE RETURNING _id", vec![vec![Value::I64(2)]]),
        ("INSERT INTO copies (_id, foo) SELECT _id, foo FROM docs RETURNING _id", vec![vec![Value::I64(2)]]),
        ("INSERT INTO docs (_id, foo) VALUES (1, 'again') RETURNING foo", vec![vec![text("again")]]),
    ] {
        let mut batch = Arc::clone(&resolver).open(base.clone(), Timestamp(200), SubmitOptions::default(), rtdb_domain::scope::DecisionScope::unrestricted()).unwrap();
        assert_eq!(returned_values(&batch.apply_returning(sql, &rtdb_tx_contract::values::SqlBinding::in_public(), None).await.unwrap()), expected, "{sql}");
    }
}

/// The row lies at the place of `acme` before the transaction, and the transaction puts it there again. Its removal names
/// that place although the put comes later.
#[tokio::test]
async fn a_placed_row_removed_and_put_again_is_removed_at_its_place() {
    use rtdb_tx_contract::values::TxOp;
    use rtdb_tx::transact::{PlacedEntity, RowEffect};
    use rtdb_storage_encoding::id::PlacementClass;
    use rtdb_storage_encoding::id::{EntityId, TableRef};

    let memory = MemoryBudget::new(1 << 28);
    let table = TableRef::new("public", "orders");
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let key = rtdb_storage_encoding::position::TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(100) };
    let mut write = rtdb_fold_persisted::live::TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    write.declare_placement(table.clone(), PlacementClass::PartitionBy { column: "customer".into() }).unwrap();
    write.put(table.clone(), rtdb_storage_encoding::ordered::StructFields::from([
        ("_id".into(), Value::I64(1)), ("customer".into(), Value::Utf8("acme".into())),
    ]), rtdb_value::time::Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    let cut = rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([0; 16], 1), system_time: Timestamp(100) };
    let head = over_bare_snapshot(state.value().snapshot()).into_head();
    let meta = head.meta.advance(cut).unwrap();
    let base = rtdb_fold_persisted::read::read(&head.with_meta(Arc::new(meta)), None, cut).unwrap();
    let resolver = Arc::new(SqlResolve::new(ResolveContext {
        database: "xtdb".into(),
        storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(), embedded: &rtdb_xtql::Xtql, side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(), execution_observer: None, tracer: None,
    }));
    let removed = [PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }];
    for removal in ["DELETE FROM orders WHERE _id = 1", "ERASE FROM orders WHERE _id = 1"] {
        let mut batch = Arc::clone(&resolver).open(base.clone(), Timestamp(200), SubmitOptions::default(), rtdb_domain::scope::DecisionScope::unrestricted()).unwrap();
        for sql in [removal, "INSERT INTO orders (_id, customer) VALUES (1, 'acme')"] {
            batch.apply(TxOp::bound_sql(sql.into(), None, Arc::new(rtdb_tx_contract::values::SqlBinding::in_public()))).await.unwrap();
        }
        let resolved = batch.finish().await.unwrap();
        let [first, RowEffect::Put { .. }] = resolved.row_effects() else { panic!("{removal}: {:?}", resolved.row_effects()) };
        assert!(matches!(first, RowEffect::DeletePlaced { rows, .. } | RowEffect::ErasePlaced { rows, .. } if rows == &removed), "{removal}: {first:?}");
    }
}

fn returned_values(result: &ReturnedRows) -> Vec<Vec<Value>> {
    let mut values = Vec::new();
    for page in result.batches() {
        let batch = page.as_record_batch();
        for row in 0..batch.num_rows() {
            values.push(batch.schema_ref().fields().iter().zip(batch.columns())
                .map(|(field, array)| read_value(field, array.as_ref(), row))
                .collect::<Result<Vec<_>, _>>().unwrap());
        }
    }
    values
}
