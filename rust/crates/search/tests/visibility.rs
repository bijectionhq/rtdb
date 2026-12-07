use rtdb_store::ObjectStore as _;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions, ReaderScope};
use rtdb_sql::PrepareOptions;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{labels::LabelScope, id::{EntityId, TableRef}, time::Interval, error::Result, ordered::StructFields, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};
use tokio_util::sync::CancellationToken;

const SYSTEM: Timestamp = Timestamp(3);

fn docs() -> TableRef {
    TableRef::new("public", "docs")
}

fn history(include_hidden: bool) -> Result<Snapshot> {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
    let mut rows = vec![(1, 1, "audit report", 1)];
    if include_hidden {
        rows.push((2, 2, "report report report", 0));
    }
    for (id, label, body, divisor) in rows {
        let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id + 1) };
        let mut transaction = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24))?;
        transaction.put(docs(), StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("label".into(), Value::Binary(vec![label])),
            ("body".into(), Value::Utf8(body.into())),
            ("divisor".into(), Value::I64(divisor)),
        ]), Interval::ALL)?;
        state.apply(&transaction.stage()?)?;
    }
    Ok(state.value().snapshot())
}

async fn query(snapshot: &Snapshot, labels: impl IntoIterator<Item = u8>, sql: &str) -> Result<Vec<Vec<Value>>> {
    let memory = MemoryBudget::new(1 << 24);
    let scope = LabelScope {
        read: labels.into_iter().map(|label| vec![label]).collect::<BTreeSet<_>>(),
        ..LabelScope::default()
    };
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let governed = snapshot.clone().with_label_columns([(docs(), "label".into())].into());
    let catalog = CatalogSnapshot::new(
        "xtdb",
        BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![rtdb_testkit::snapshot::over_bare_snapshot(governed)], storage, rtdb_query::open_source))]),
        false,
    )?;
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
    let context = QueryContext::new(catalog, Arc::clone(&memory), SYSTEM, "UTC", QueryOptions::default(), &CancellationToken::new())?
        .with_reader_scope(ReaderScope::scoped(scope));
    let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.batch();
        for row in 0..batch.num_rows() {
            rows.push(
                batch.schema_ref().fields().iter().zip(batch.columns())
                    .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn label_visibility_precedes_expression_errors_and_keeps_ranked_scores_row_local() -> Result<()> {
    let visible = history(false)?;
    let mixed = history(true)?;
    let rank = "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs \
        WHERE MATCH(body, 'report') ORDER BY score DESC, _id LIMIT 1";
    let expected_rank = query(&visible, [1], rank).await?;
    assert_eq!(query(&mixed, [1], rank).await?, expected_rank);
    assert_eq!(expected_rank.len(), 1);
    assert_eq!(expected_rank[0][0], Value::I64(1));

    let divide = "SELECT _id, 100 / divisor FROM docs ORDER BY _id";
    let public = query(&visible, [1], divide).await?;
    assert_eq!(query(&mixed, [1], divide).await?, public);
    assert_eq!(query(&mixed, [1, 2], divide).await.unwrap_err().code, "xtdb.expression/division-by-zero");
    Ok(())
}

#[tokio::test]
async fn visibility_native_nearest_does_not_refuse_an_admitted_erasure() -> Result<()> {
    use rtdb_fold_persisted::meta::{RankedIndexDeclaration, RankedIndexDefinition, RankedIndexKind};
    use rtdb_query::{AdmittedDatabase, ErasureWitness, ReadAdmission};
    use rtdb_vector::{HeldVectorOverlay, NativeNearest, NearestQuery};
    use {rtdb_budget::kernel::{Cut, DatabaseId}, rtdb_value::coord::Version};

    let snapshot = history(false)?;
    let memory = MemoryBudget::new(1 << 24);
    let system = Timestamp(2);
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let table = TableRef::new("public", "docs");
    let cut = Cut {
        database_id: DatabaseId([3; 32]),
        through: Version(2),
    };
    let erased = ErasureWitness {
        table: table.clone(),
        iid: rtdb_testkit::keys::lineage_keys().table(&table).of(&EntityId::Integer(1)),
        at: Version(3),
        time: system.next()?,
        ordinal: 0,
    };
    let context = |observed: bool| -> Result<_> {
        let (seen, seen_time) = if observed {
            (erased.at, erased.time)
        } else {
            (cut.through, system)
        };
        let admission = ReadAdmission::from_capture(
            cut,
            Some(system),
            seen,
            Some(seen_time),
            Arc::from([erased.clone()]),
        )?;
        let database = DatabaseSnapshot::new(vec![rtdb_testkit::snapshot::over_bare_snapshot(snapshot.clone())], Arc::clone(&storage), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new_admitted(
            "xtdb",
            BTreeMap::from([(
                "xtdb".into(),
                AdmittedDatabase::from_capture(database, admission),
            )]),
        )?;
        QueryContext::new(
            catalog,
            Arc::clone(&memory),
            Timestamp::MAX,
            "UTC",
            QueryOptions::default(),
            &CancellationToken::new(),
        )
    };
    let declaration = RankedIndexDeclaration {
        definition: RankedIndexDefinition {
            columns: vec!["embedding".into()],
            kind: RankedIndexKind::Ivf {
                dimensions: 2,
                recall_bits: 1.0f64.to_bits(),
            },
        },
        position: cut.through.0,
    };
    let nearest = NativeNearest {
        table: &table,
        index: "ivf",
        declaration: &declaration,
        valid: system,
        filters: &[],
    };
    let params = NearestQuery::new(vec![1.0, 0.0], Vec::new(), 1)?;
    let overlay = HeldVectorOverlay::new(&memory)?;
    let mounted = rtdb_vector::mounted_native_definition(&table, nearest.index, &declaration, 16_390)?;
    let uncovered = nearest
        .query_mounted(context(false)?, &params, &overlay, &mounted)
        .await
        .err()
        .unwrap();
    assert_eq!(uncovered.code, "rtdb.vector/native-uncovered");
    let masked = nearest
        .query_mounted(context(true)?, &params, &overlay, &mounted)
        .await
        .err()
        .unwrap();
    assert_eq!(masked.code, "rtdb.vector/native-uncovered");
    Ok(())
}

#[tokio::test]
async fn a_match_on_an_admitted_erasures_value_returns_nothing() -> Result<()> {
    use rtdb_query::{AdmittedDatabase, ErasureWitness, ReadAdmission};
    use {rtdb_budget::kernel::{Cut, DatabaseId}, rtdb_value::coord::Version};

    let snapshot = history(false)?;
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic()));
    let cut = Cut { database_id: DatabaseId([3; 32]), through: Version(2) };
    let erased = ErasureWitness {
        table: docs(),
        iid: rtdb_testkit::keys::lineage_keys().table(&docs()).of(&EntityId::Integer(1)),
        at: Version(3),
        time: SYSTEM,
        ordinal: 0,
    };
    let sql = "SELECT _id FROM docs WHERE MATCH(body, 'report')";
    let run = |erasures: Arc<[ErasureWitness]>| {
        let snapshot = snapshot.clone();
        let storage = Arc::clone(&storage);
        async move {
            let memory = MemoryBudget::new(1 << 24);
            let admission = ReadAdmission::from_capture(cut, Some(Timestamp(2)), Version(3), Some(SYSTEM), erasures)?;
            let database = DatabaseSnapshot::new(vec![rtdb_testkit::snapshot::over_bare_snapshot(snapshot)], storage, rtdb_query::open_source);
            let catalog = CatalogSnapshot::new_admitted(
                "xtdb",
                BTreeMap::from([("xtdb".into(), AdmittedDatabase::from_capture(database, admission))]),
            )?;
            let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
            let context = QueryContext::new(catalog, Arc::clone(&memory), SYSTEM, "UTC", QueryOptions::default(), &CancellationToken::new())?;
            let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await? {
                let batch = page.batch();
                for row in 0..batch.num_rows() {
                    ids.push(rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), row)?);
                }
            }
            Result::Ok(ids)
        }
    };
    assert_eq!(run(Arc::from([])).await?, vec![Value::I64(1)]);
    assert!(run(Arc::from([erased])).await?.is_empty());
    Ok(())
}
