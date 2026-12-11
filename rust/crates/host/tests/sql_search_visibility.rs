use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{HeadState, catalog::PageCache, history::DbHead, meta::BranchTable, PartitionState, read};
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, PreparedQuery, QueryContext, QueryHost, QueryOptions, ReadSettings};
use rtdb_value::labels::ReaderScope;
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{labels::LabelScope, id::{EntityId, TableRef}, time::Interval, error::Result, ordered::StructFields, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};
use tokio_util::sync::CancellationToken;

const SYSTEM: Timestamp = Timestamp(3);

fn docs() -> TableRef {
    TableRef::new("public", "docs")
}

fn history(include_hidden: bool) -> Result<Snapshot> {
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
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
    let (cursor, _) = open(snapshot, labels, sql, false).await?;
    let mut cursor = cursor;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.as_record_batch();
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

async fn open(snapshot: &Snapshot, labels: impl IntoIterator<Item = u8>, sql: &str, publish: bool) -> Result<(rtdb_query::QueryCursor, Option<rtdb_query::TextStatisticsFootprint>)> {
    use rtdb_value::coord::{Cut, SpaceId, TimedCut};

    let memory = MemoryBudget::new(1 << 24);
    let scope = LabelScope {
        read: labels.into_iter().map(|label| vec![label]).collect::<BTreeSet<_>>(),
        ..LabelScope::default()
    };
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let units = rtdb_unit_store::memory::writer();
    let database = [1; 16];
    let head = HeadState::empty(SpaceId([1; 32]), DbHead::genesis(database), &units,
        PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let cut = TimedCut { basis: Cut::new(database, 2), system_time: SYSTEM };
    let declaration = rtdb_format::derived::IndexDeclaration {
        table: docs(), generation: 1, name: "by_body".into(),
        kind: rtdb_fold_persisted::index::sql::SEARCH_KIND, columns: vec!["body".into()], partition_columns: vec![],
        spec: rtdb_text::spec::SearchSpec { analyzer: rtdb_text::Analyzer::Simple, history: false }.encode(),
    };
    let key = rtdb_fold_persisted::index::sql::targets(&declaration, 0)?.remove(0).key;
    let definition = BranchTable {
        side_indexes: [(declaration.name.clone(), declaration)].into(),
        visibility: Some(rtdb_value::labels::Visibility { column: "label".into() }),
        ..BranchTable::default()
    };
    let mut meta = head.meta.advance(cut)?.define(docs(), definition, Timestamp::MIN)?;
    if publish {
        use rtdb_index::text::epochs::{CorpusDelta, PlaceEpochs};

        let lineage = snapshot.lineage_keys();
        let report = lineage.text_statistics_term(&key.identity, b"", b"report").to_vec();
        let partition = |label, documents, length| (
            Some(lineage.text_statistics_label(&[label])),
            CorpusDelta { documents, length, frequencies: BTreeMap::from([(report.clone(), documents)]) },
        );
        let epochs = PlaceEpochs::from_corpora(cut.basis.version(), Some("label"), BTreeMap::from([
            partition(1, 1, 2),
            partition(2, 1, 3),
        ]))?;
        meta.install_text_epochs(key, Vec::new(), epochs);
    }
    let governed = snapshot.clone().with_label_columns([(docs(), "label".into())].into());
    let read = read::read(&head.with_snapshot(governed).with_meta(Arc::new(meta)), None, cut)?;
    let catalog = CatalogSnapshot::new(
        "xtdb",
        BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![read], storage, rtdb_query::open_source))]))?;
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
    let cancellation = CancellationToken::new();
    let settings = ReadSettings { reader_scope: ReaderScope::scoped(scope), ..ReadSettings::at(SYSTEM, "UTC") };
    let context = QueryContext::hosted(catalog, QueryHost::detached(), Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation)?;
    let cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
    let footprint = cursor.text_statistics_footprint();
    Ok((cursor, footprint))
}

#[tokio::test]
async fn label_visibility_precedes_expression_errors_and_scopes_the_exact_corpus() -> Result<()> {
    let visible = history(false)?;
    let mixed = history(true)?;
    let rank = "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs \
        WHERE MATCH(body, 'report') ORDER BY score DESC, _id LIMIT 1";
    let expected_rank = query(&visible, [1], rank).await?;
    assert_eq!(query(&mixed, [1], rank).await?, expected_rank);
    assert_eq!(expected_rank.len(), 1);
    assert_eq!(expected_rank[0][0], Value::I64(1));
    assert_ne!(query(&mixed, [1, 2], rank).await?, expected_rank);
    let (ranked, footprint) = open(&mixed, [1], rank, true).await?;
    assert_eq!(footprint, Some(rtdb_query::TextStatisticsFootprint::default()));
    let mut ranked = ranked;
    let batch = ranked.next_batch().await?.unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.as_record_batch().schema_ref().field(1), batch.as_record_batch().column(1).as_ref(), 0)?, expected_rank[0][1]);
    let (_, footprint) = open(&mixed, 1..=65, rank, true).await?;
    assert_eq!(footprint, Some(rtdb_query::TextStatisticsFootprint {
        exact_statistics: true, text_statistics_partition_limit: true,
    }));

    let divide = "SELECT _id, 100 / divisor FROM docs ORDER BY _id";
    let public = query(&visible, [1], divide).await?;
    assert_eq!(query(&mixed, [1], divide).await?, public);
    assert_eq!(query(&mixed, [1, 2], divide).await.unwrap_err().code.name, "rtdb.lang/division-by-zero");
    Ok(())
}

#[tokio::test]
async fn a_new_statement_does_not_inherit_the_previous_text_footprint() -> Result<()> {
    let (ranked, footprint) = open(&history(true)?, [1], "SELECT SEARCH_SCORE(body, 'report') FROM docs", true).await?;
    assert!(footprint.is_some());
    let context = Arc::clone(ranked.context());
    let prepared = rtdb_sql::prepare_in("SELECT 1", &context.catalog, &PrepareOptions::default(), &context.memory)?;
    let cursor = PreparedQuery::from_prepared(prepared, &context.memory)?.execute(context, Vec::new()).await?;
    assert_eq!(cursor.text_statistics_footprint(), None);
    Ok(())
}

#[tokio::test]
async fn a_match_on_an_admitted_erasures_value_returns_nothing() -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};

    let snapshot = history(false)?;
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let erased_iid = rtdb_keys::memory::lineage_keys().table(&docs()).of(&EntityId::Integer(1));
    let sql = "SELECT _id FROM docs WHERE MATCH(body, 'report')";
    let run = |erase: bool| {
        let snapshot = snapshot.clone();
        let storage = Arc::clone(&storage);
        async move {
            let memory = MemoryBudget::new(1 << 24);
            let snap = if erase {
                let mut masks = LineageErasures::clone(snapshot.lineage_erasures());
                masks.erase_through(&docs(), erased_iid, EraseMark { time: SYSTEM, version: 0, ordinal: 0 });
                snapshot.with_lineage_erasures(Arc::new(masks))
            } else {
                snapshot
            };
            let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snap)], storage, rtdb_query::open_source);
            let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
            let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
            let context = QueryContext::new(catalog, Arc::clone(&memory), SYSTEM, "UTC", QueryOptions::default(), &CancellationToken::new())?;
            let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await? {
                let batch = page.as_record_batch();
                for row in 0..batch.num_rows() {
                    ids.push(rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), row)?);
                }
            }
            Result::Ok(ids)
        }
    };
    assert_eq!(run(false).await?, vec![Value::I64(1)]);
    assert!(run(true).await?.is_empty());
    Ok(())
}
