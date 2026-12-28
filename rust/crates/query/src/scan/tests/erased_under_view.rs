use std::{
    collections::BTreeMap,
    sync::Arc,
};

use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, SetOperator, TemporalFilter};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use rtdb_storage_encoding::{id::Iid, position::{TransactionKey, TxId}};
use {rtdb_value::{
    error::Result,
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    logical::LogicalType,
    ordered::StructFields,
    value::Value,
}};
use tokio_util::sync::CancellationToken;

use super::{descriptor_scan, live_table};
use crate::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};

fn masked_snapshot(
    snapshot: rtdb_fold_persisted::snapshot::Snapshot,
    erasures: &[(TableRef, Iid, EraseMark)],
) -> rtdb_fold_persisted::snapshot::Snapshot {
    let mut masks = LineageErasures::clone(snapshot.lineage_erasures());
    for (table, iid, mark) in erasures {
        masks.erase_through(table, *iid, *mark);
    }
    snapshot.with_lineage_erasures(Arc::new(masks))
}

#[tokio::test]
async fn an_admitted_erasure_past_the_cut_masks_its_rows_and_keeps_the_others() -> Result<()> {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys())?;
    let table = TableRef::new("public", "docs");
    let iids = rtdb_keys::memory::lineage_keys().table(&table);
    let keys = [iids.of(&EntityId::Integer(1)), iids.of(&EntityId::Integer(2))];
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let key = TransactionKey {
        tx_id: TxId(0),
        system_time: Timestamp(80),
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
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, _, memory) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
    let erase_mark = EraseMark { time: Timestamp(110), version: 0, ordinal: 0 };

    let database = |erasures: &[(TableRef, Iid, EraseMark)]| {
        DatabaseSnapshot::from_read(
            rtdb_fold_persisted::read::over_bare_snapshot(masked_snapshot(snapshot.clone(), erasures)),
            Arc::clone(&storage),
            crate::open_source,
        )
    };
    let old = database(&[]);
    let reopened = database(&[(table.clone(), keys[1], erase_mark)]);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), old)]))?;
    let context = QueryContext::new(
        catalog,
        memory,
        Timestamp(100),
        "UTC",
        rtdb_domain::scope::ScopeFilter::Database,
        QueryOptions::default(),
        &CancellationToken::new(),
    )?;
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

    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), reopened)]))?;
    let after = QueryContext::new(
        catalog,
        Arc::clone(&context.memory),
        context.current_time,
        context.timezone.clone(),
        rtdb_domain::scope::ScopeFilter::Database,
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
            row.as_record_batch().schema_ref().field(0),
            row.as_record_batch().column(0).as_ref(),
            0
        )?,
        Value::I64(1)
    );
    let capped = Arc::clone(&after).settled(crate::StatementSettings {
        clock: Some((Timestamp(100).into(), false)), system_time_cap: Some(Timestamp(90)), ..Default::default()
    })?;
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
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys())?;
    let table = TableRef::new("public", "docs");
    let iids = rtdb_keys::memory::lineage_keys().table(&table);
    let keys = [iids.of(&EntityId::Integer(1)), iids.of(&EntityId::Integer(2))];
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory)?;
    for value in [Value::I64(1), Value::I64(2)] {
        write.put(table.clone(), StructFields::from([("_id".into(), value.clone()), ("v".into(), value)]), Interval::ALL)?;
    }
    state.apply(&write.stage()?)?;
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, _, memory) = descriptor_scan(state.value().snapshot(), table.clone(), Arc::clone(&storage));
    let snapshot = masked_snapshot(
        state.value().snapshot(),
        &[
            (table.clone(), keys[0], EraseMark { time: Timestamp(100), version: 0, ordinal: 1 }),
            (table.clone(), keys[1], EraseMark { time: Timestamp(100), version: 0, ordinal: 0 }),
        ],
    );
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        storage,
        crate::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    let context = QueryContext::new(catalog, memory, Timestamp(100), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new())?;
    let query = PreparedQuery::new(Arc::new(Relation::scan(scan)?))?;
    assert_eq!(first_column(query.execute(context, Vec::new()).await?).await?, vec![Value::I64(2)],
        "the put at ordinal 0 is masked by the erase at ordinal 1, and the put at ordinal 1 re-inserts after the erase at ordinal 0");
    Ok(())
}

async fn first_column(mut rows: crate::QueryCursor) -> Result<Vec<Value>> {
    let mut values = Vec::new();
    while let Some(batch) = rows.next_batch().await? {
        let batch = batch.as_record_batch();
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
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, _, memory) = descriptor_scan(before.clone(), table.clone(), Arc::clone(&storage));
    let erase_time = Timestamp(110);
    let mut write = TransactionBuffer::new(
        before,
        TransactionKey {
            tx_id: TxId(1),
            system_time: erase_time,
        },
        Arc::clone(&memory),
    )?;
    write.append_to(&table, rtdb_format::event::StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: events[1].iid, system_from: erase_time,
        valid_time: rtdb_value::time::Interval::ALL, operation: rtdb_format::event::StoredOperation::Erase, recency: None,
    })?;
    state.apply(&write.stage()?)?;

    let snapshot = masked_snapshot(
        state.value().snapshot(),
        &[(table.clone(), events[1].iid, EraseMark { time: erase_time, version: 0, ordinal: 0 })],
    );
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        storage,
        crate::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    let cancellation = CancellationToken::new();
    let context = QueryContext::hosted(
        catalog,
        crate::QueryHost::detached(),
        crate::Observation::unobserved(),
        crate::ReadSettings { system_time_cap: Some(Timestamp(100)), ..crate::ReadSettings::at(Timestamp(110), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)) },
        memory,
        QueryOptions::default(),
        &cancellation,
        &cancellation,
    )?;

    for selection in [TemporalFilter::Default, TemporalFilter::All] {
        let mut scan = scan.clone();
        scan.access.restrict([events[0].iid, events[1].iid].into());
        scan.valid_time = selection.clone();
        scan.system_time = selection;
        let query = PreparedQuery::new(Arc::new(Relation::scan(scan)?))?;
        let mut rows = query.execute(Arc::clone(&context), Vec::new()).await?;
        let batch = rows.next_batch().await?.unwrap();
        assert_eq!(batch.as_record_batch().num_rows(), 1);
        assert_eq!(
            rtdb_columnar::read_value(
                batch.as_record_batch().schema_ref().field(0),
                batch.as_record_batch().column(0).as_ref(),
                0
            )?,
            Value::I64(1),
        );
        assert!(rows.next_batch().await?.is_none());
    }
    Ok(())
}
