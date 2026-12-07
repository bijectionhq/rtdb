
use rtdb_store::ObjectStore as _;
use std::{
    collections::BTreeMap,
    sync::Arc,
};

use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, SetOperator, TemporalFilter};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{id::{EntityId, Iid, TableRef}, time::Interval, logical::LogicalType, error::Result, ordered::StructFields, timestamp::Timestamp, coord::Version, position::{TransactionKey, TxId}, value::Value},
    rtdb_budget::kernel::{Cut, DatabaseId},
};
use tokio_util::sync::CancellationToken;

use super::{descriptor_scan, live_table};
use crate::{
    AdmittedDatabase, CatalogSnapshot, DatabaseSnapshot, ErasureWitness, PreparedQuery,
    QueryContext, QueryOptions, ReadAdmission, IndexAccess, ScanRequest,
};

struct LegacyAccelerator;

#[async_trait::async_trait]
impl IndexAccess for LegacyAccelerator {
    fn serves(&self, _: &crate::IndexAsk<'_>) -> crate::IndexSupport { crate::IndexSupport::Snapshot }

    async fn narrow<'a>(&'a self, _: ScanRequest<'a>, _: &crate::IndexAsk<'_>) -> Result<Option<crate::Narrowing<'a>>> {
        panic!("snapshot index called for a captured admission")
    }
}

#[test]
fn erased_under_view_admission_allows_control_positions_without_batch_times() -> Result<()> {
    let cut = |position| Cut {
        database_id: DatabaseId([3; 32]),
        through: Version(position),
    };
    let empty = ReadAdmission::from_capture(cut(1), None, Version(2), None, Arc::from([]))?;
    assert_eq!(empty.cut_time(), None);
    let batch = Some(Timestamp(100));
    let same_batch = ReadAdmission::from_capture(cut(3), batch, Version(4), batch, Arc::from([]))?;
    assert_eq!(same_batch.cut_time(), batch);
    assert_eq!(same_batch.seen_time(), batch);
    Ok(())
}

#[tokio::test]
async fn an_admitted_erasure_past_the_cut_masks_its_rows_and_keeps_the_others() -> Result<()> {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys())?;
    let table = TableRef::new("public", "docs");
    let iids = rtdb_testkit::keys::lineage_keys().table(&table);
    let keys = [iids.of(&EntityId::Integer(1)), iids.of(&EntityId::Integer(2))];
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let key = TransactionKey {
        tx_id: TxId(0),
        system_time: Timestamp(100),
    };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory)?;
    for value in [Value::I64(1), Value::I64(2)] {
        write.put(
            table.clone(),
            StructFields::from([("_id".into(), value.clone()), ("v".into(), value)]),
            Interval::ALL,
        )?;
    }
    state.apply(&write.stage()?)?;
    let snapshot = state.value().snapshot();
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let (scan, _, memory) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
    let cut = Cut {
        database_id: DatabaseId([3; 32]),
        through: Version(1),
    };
    let erase = ErasureWitness {
        table,
        iid: keys[1],
        at: Version(2),
        time: Timestamp(110),
        ordinal: 0,
    };
    let database = |seen, seen_time, erasures| -> Result<_> {
        Ok(AdmittedDatabase::from_capture(
            DatabaseSnapshot::from_read(
                rtdb_testkit::snapshot::over_bare_snapshot(snapshot.clone()),
                Arc::clone(&storage),
                crate::open_source,
            ),
            ReadAdmission::from_capture(
                cut,
                Some(Timestamp(100)),
                Version(seen),
                Some(Timestamp(seen_time)),
                erasures,
            )?,
        ))
    };
    let old = database(1, 100, Arc::from([erase.clone()]))?;
    let reopened = database(2, 110, Arc::from([erase]))?;
    let catalog = CatalogSnapshot::new_admitted("xtdb", BTreeMap::from([("xtdb".into(), old)]))?;
    let context = QueryContext::new(
        catalog,
        memory,
        Timestamp(100),
        "UTC",
        QueryOptions::default(),
        &CancellationToken::new(),
    )?
    .with_indexes(Arc::from([
        Arc::new(LegacyAccelerator) as Arc<dyn IndexAccess>
    ]));
    let mut unbounded = PreparedQuery::new(Arc::new(Relation::scan(scan.clone())?))?
        .execute(Arc::clone(&context), Vec::new())
        .await?;
    assert!(unbounded.next_batch().await?.is_some());
    let as_scan = |iid: Iid| -> Result<Arc<Relation>> {
        let mut scan = scan.clone();
        scan.access.restrict([iid].into());
        Ok(Arc::new(Relation::scan(scan)?))
    };
    let left = as_scan(keys[0])?;
    let right = as_scan(keys[1])?;
    let union = Arc::new(Relation::new(
        left.schema().clone(),
        RelationNode::Set {
            left: Arc::clone(&left),
            right,
            operator: SetOperator::Union,
            all: true,
        },
    )?);
    let query = PreparedQuery::new(union)?;
    let mut before = query
        .execute_columns(Arc::clone(&context), Vec::new())
        .await?;
    assert!(before.next_batch().await?.is_some());

    let catalog = CatalogSnapshot::new_admitted("xtdb", BTreeMap::from([("xtdb".into(), reopened)]))?;
    let after = QueryContext::new(
        catalog,
        Arc::clone(&context.memory),
        context.current_time,
        context.timezone.clone(),
        context.options.clone(),
        &CancellationToken::new(),
    )?;
    let mut unrelated = PreparedQuery::new(left)?
        .execute(Arc::clone(&after), Vec::new())
        .await?;
    assert!(unrelated.next_batch().await?.is_some());

    let filtered = |column, rhs| -> Result<PreparedQuery> {
        let mut scan = scan.clone();
        scan.valid_time = TemporalFilter::Default;
        scan.system_time = TemporalFilter::Default;
        let output = scan.columns[0].clone();
        let field = if column == "_id" {
            let id = Field { id: ColumnId(1), name: "_id".into(), data_type: scan.table.scan_column_type("_id"), ..output.clone() };
            scan.columns.push(id.clone());
            id
        } else {
            output.clone()
        };
        let input = Arc::new(Relation::scan(scan)?);
        let matches = Arc::new(input.filter(Expr::binary(BinaryOp::Eq, field.expression(), rhs))?);
        let projection = matches.project(vec![NamedExpr { field: output.clone(), expr: output.expression() }])?;
        PreparedQuery::new_in(Arc::new(projection), &after.memory)
    };
    let parameter = || Expr::Parameter { index: 0, data_type: LogicalType::Null };
    let mut unsigned = filtered("_id", parameter())?
        .execute(Arc::clone(&after), vec![Value::U8(1)])
        .await?;
    let row = unsigned.next_batch().await?.unwrap();
    assert_eq!(
        rtdb_columnar::read_value(
            row.batch().schema_ref().field(0),
            row.batch().column(0).as_ref(),
            0
        )?,
        Value::I64(1)
    );
    let capped = after
        .with_system_time_cap(Some(Timestamp(90)))?
        .with_clock(Timestamp(100).into(), false);
    assert_eq!(
        first_column(query.execute(capped, Vec::new()).await?).await?,
        vec![Value::I64(1)],
        "the capped union omits the erased row"
    );
    let table_scan = PreparedQuery::new(Arc::new(Relation::scan(scan.clone())?))?;
    assert_eq!(first_column(table_scan.execute(Arc::clone(&after), Vec::new()).await?).await?, vec![Value::I64(1)]);
    for (column, rhs, parameters) in [
        ("v", Expr::Literal(Value::I64(2)), vec![]),
        ("_id", parameter(), vec![Value::I64(2)]),
    ] {
        let matched = filtered(column, rhs)?.execute(Arc::clone(&after), parameters).await?;
        assert!(first_column(matched).await?.is_empty(), "{column} matches the erased value");
    }
    assert!(before.next_batch().await?.is_some());
    assert!(before.next_batch().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_captured_erase_masks_a_put_ordered_before_it_at_its_own_time_and_keeps_one_ordered_after() -> Result<()> {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys())?;
    let table = TableRef::new("public", "docs");
    let iids = rtdb_testkit::keys::lineage_keys().table(&table);
    let keys = [iids.of(&EntityId::Integer(1)), iids.of(&EntityId::Integer(2))];
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory)?;
    for value in [Value::I64(1), Value::I64(2)] {
        write.put(table.clone(), StructFields::from([("_id".into(), value.clone()), ("v".into(), value)]), Interval::ALL)?;
    }
    state.apply(&write.stage()?)?;
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let (scan, _, memory) = descriptor_scan(state.value().snapshot(), table.clone(), Arc::clone(&storage));
    let cut = Cut { database_id: DatabaseId([3; 32]), through: Version(1) };
    let erase = |iid, ordinal| ErasureWitness { table: table.clone(), iid, at: Version(1), time: Timestamp(100), ordinal };
    let erasures = Arc::from([erase(keys[0], 1), erase(keys[1], 0)]);
    let database = AdmittedDatabase::from_capture(
        DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot()), storage, crate::open_source),
        ReadAdmission::from_capture(cut, Some(Timestamp(100)), Version(1), Some(Timestamp(100)), erasures)?,
    );
    let catalog = CatalogSnapshot::new_admitted("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    let context = QueryContext::new(catalog, memory, Timestamp(100), "UTC", QueryOptions::default(), &CancellationToken::new())?;
    let query = PreparedQuery::new(Arc::new(Relation::scan(scan)?))?;
    assert_eq!(first_column(query.execute(context, Vec::new()).await?).await?, vec![Value::I64(2)],
        "the put at ordinal 0 is masked by the erase at ordinal 1, and the put at ordinal 1 re-inserts after the erase at ordinal 0");
    Ok(())
}

async fn first_column(mut rows: crate::QueryCursor) -> Result<Vec<Value>> {
    let mut values = Vec::new();
    while let Some(batch) = rows.next_batch().await? {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            values.push(rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), row)?);
        }
    }
    Ok(values)
}

#[tokio::test]
async fn erased_under_view_cap_cannot_mask_an_erasure_in_the_cut() -> Result<()> {
    let (state, table, events) = live_table();
    let before = state.value().snapshot();
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let (scan, _, memory) = descriptor_scan(before.clone(), table.clone(), Arc::clone(&storage));
    let erasure = ErasureWitness {
        table: table.clone(),
        iid: events[1].iid,
        at: Version(2),
        time: Timestamp(110),
        ordinal: 0,
    };
    let mut write = TransactionBuffer::new(
        before,
        TransactionKey {
            tx_id: TxId(1),
            system_time: erasure.time,
        },
        Arc::clone(&memory),
    )?;
    write.erase_iid(&table, erasure.iid)?;
    state.apply(&write.stage()?)?;

    let cut = Cut {
        database_id: DatabaseId([3; 32]),
        through: erasure.at,
    };
    let time = Some(erasure.time);
    let database = AdmittedDatabase::from_capture(
        DatabaseSnapshot::from_read(
            rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot()),
            storage,
            crate::open_source,
        ),
        ReadAdmission::from_capture(cut, time, cut.through, time, Arc::from([erasure]))?,
    );
    let catalog =
        CatalogSnapshot::new_admitted("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    let context = QueryContext::new(
        catalog,
        memory,
        Timestamp(110),
        "UTC",
        QueryOptions::default(),
        &CancellationToken::new(),
    )?
    .with_system_time_cap(Some(Timestamp(100)))?
    .with_clock(Timestamp(110).into(), false);

    for selection in [TemporalFilter::Default, TemporalFilter::All] {
        let mut scan = scan.clone();
        scan.access.restrict([events[0].iid, events[1].iid].into());
        scan.valid_time = selection.clone();
        scan.system_time = selection;
        let query = PreparedQuery::new(Arc::new(Relation::scan(scan)?))?;
        let mut rows = query.execute(Arc::clone(&context), Vec::new()).await?;
        let batch = rows.next_batch().await?.unwrap();
        assert_eq!(batch.batch().num_rows(), 1);
        assert_eq!(
            rtdb_columnar::read_value(
                batch.batch().schema_ref().field(0),
                batch.batch().column(0).as_ref(),
                0
            )?,
            Value::I64(1),
        );
        assert!(rows.next_batch().await?.is_none());
    }
    Ok(())
}
