
use rtdb_store::ObjectStore as _;
use super::{bounds, descriptor_scan, live_table_with_values};

use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::MemoryBudget;
use rtdb_fold::live::TransactionBuffer;
use rtdb_plan::{Expr, TemporalFilter};
use rtdb_sql::PrepareOptions;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{
    Interval, Result, StructFields, TimeUnit, Timestamp, TransactionKey, TxId, Value,
};
use tokio_util::sync::CancellationToken;

use crate::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};

fn at(micros: i64) -> Expr {
    Expr::Literal(Value::Timestamp {
        value: micros,
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
}

#[tokio::test]
async fn scan_bounds_clamp_future_selectors_to_the_exact_cut() -> Result<()> {
    let (state, table, _) = live_table_with_values([Value::I64(1)]);
    let snapshot = state.snapshot();
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
    let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage);
    let cut = snapshot.tx_basis().unwrap().system_time;
    for selection in [
        TemporalFilter::Default,
        TemporalFilter::At(at(300)),
        TemporalFilter::FromTo {
            from: at(200),
            to: at(300),
        },
        TemporalFilter::Between {
            from: at(200),
            to: at(300),
        },
    ] {
        scan.system_time = selection;
        assert_eq!(
            bounds(&scan, &snapshot, &execution).await?.system_time,
            Interval::at(cut)?
        );
    }
    scan.system_time = TemporalFilter::All;
    assert_eq!(
        bounds(&scan, &snapshot, &execution).await?.system_time,
        Interval::new(Timestamp::MIN, cut.next()?)?
    );
    let upper = cut.next()?;
    for selection in [
        TemporalFilter::At(at(i64::MAX)),
        TemporalFilter::Between {
            from: at(300),
            to: at(200),
        },
    ] {
        scan.system_time = selection;
        assert_eq!(
            bounds(&scan, &snapshot, &execution).await?.system_time,
            Interval::new(upper, upper)?
        );
    }
    let uncapped = snapshot.with_system_time_cap(None)?;
    scan.system_time = TemporalFilter::Default;
    assert_eq!(
        bounds(&scan, &uncapped, &execution).await?.system_time,
        Interval::ALL
    );
    Ok(())
}

#[tokio::test]
async fn scan_resolves_each_database_at_its_captured_cut() -> Result<()> {
    let memory = MemoryBudget::new(1 << 24);
    let mut databases = BTreeMap::new();
    for (name, cap) in [("xtdb", Timestamp(100)), ("archive", Timestamp(200))] {
        let (state, table, _) = live_table_with_values([Value::I64(1)]);
        let key = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(200),
        };
        let mut write = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory))?;
        write.put(
            table,
            StructFields::from([("_id".into(), Value::I64(2)), ("v".into(), Value::I64(2))]),
            Interval::ALL,
        )?;
        state.apply(&write.stage()?)?;
        let snapshot = state.snapshot().with_system_time_cap(Some(cap))?;
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        databases.insert(
            name.to_owned(),
            DatabaseSnapshot::from_read(
                rtdb_testkit::snapshot::over_bare_snapshot(snapshot),
                storage,
                crate::open_source,
            ),
        );
    }
    let catalog = CatalogSnapshot::new("xtdb", databases, false)?;
    let sql = "SELECT (SELECT COUNT(*) FROM xtdb.public.docs) AS current_count, \
                       (SELECT COUNT(*) FROM archive.public.docs) AS archive_count";
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
    let context = QueryContext::new(
        catalog,
        Arc::clone(&memory),
        Timestamp(300),
        "UTC",
        QueryOptions::default(),
        &CancellationToken::new(),
    )?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?
        .execute(context, Vec::new())
        .await?;
    let result = cursor.next_batch().await?.unwrap();
    assert_eq!(result.batch().num_rows(), 1);
    for (index, expected) in [(0, 1), (1, 2)] {
        let value = rtdb_columnar::read_value(
            result.batch().schema_ref().field(index),
            result.batch().column(index).as_ref(),
            0,
        )?;
        assert_eq!(value, Value::I64(expected));
    }
    assert!(cursor.next_batch().await?.is_none());
    Ok(())
}
