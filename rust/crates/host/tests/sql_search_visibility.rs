use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{HeadState, catalog::PageCache, history::DbHead, meta::BranchTable, PartitionState, read};
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, PreparedQuery, QueryContext, QueryHost, QueryOptions, ReadSettings};
use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_storage_encoding::position::{TransactionKey, TxId},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_value::{time::Interval, error::Result, timestamp::Timestamp},
};
use tokio_util::sync::CancellationToken;

const SYSTEM: Timestamp = Timestamp(3);

fn docs() -> TableRef {
    TableRef::new("public", "docs")
}

fn search_scalar_host() -> Result<QueryHost> {
    let functions = rtdb_engine::node_assembly::default_function_catalog()?;
    let side_indexes = rtdb_query::SideIndexes::empty().with_functions(functions);
    Ok(QueryHost { side_indexes: Arc::new(side_indexes), ..QueryHost::detached() })
}

fn history(include_hidden: bool) -> Result<Snapshot> {
    let mut rows = vec![(1, 1, "audit report", 1, None)];
    if include_hidden {
        rows.push((2, 2, "report report report", 0, None));
    }
    history_of(rows)
}

fn history_of(rows: Vec<(i64, u8, &str, i64, Option<Timestamp>)>) -> Result<Snapshot> {
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    for (id, label, body, divisor, expires) in rows {
        let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id + 1) };
        let mut transaction = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24))?;
        if id == 1 {
            let columns = [
                ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
                ("label".into(), Value::Binary(vec![1]).logical_type()),
                ("body".into(), LogicalType::Scalar(ScalarType::Utf8)),
                ("divisor".into(), LogicalType::Scalar(ScalarType::I64)),
            ];
            transaction.declare_table(docs(), columns.iter().map(|(name, _): &(String, LogicalType)| name.clone()))?;
            transaction.record_sql_declaration(&docs(), &columns)?;
        }
        let mut document = StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("label".into(), Value::Binary(vec![label])),
            ("body".into(), Value::Utf8(body.into())),
            ("divisor".into(), Value::I64(divisor)),
        ]);
        if let Some(expires) = expires {
            document.insert("_expires".into(), Value::instant(expires.0, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"));
        }
        if id == 2 { document.insert("hidden_only".into(), Value::Bool(true)); }
        transaction.put(docs(), document, Interval::ALL)?;
        state.apply(&transaction.stage()?)?;
    }
    Ok(state.value().snapshot())
}

async fn query(snapshot: &Snapshot, sql: &str) -> Result<Vec<Vec<Value>>> {
    let (cursor, _) = open(snapshot, sql, false).await?;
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

async fn open(snapshot: &Snapshot, sql: &str, publish: bool) -> Result<(rtdb_query::QueryCursor, Option<rtdb_query::TextStatisticsFootprint>)> {
    use rtdb_storage_encoding::coord::{Cut, SpaceId, TimedCut};

    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let units = rtdb_unit_store::memory::writer();
    let database = [1; 16];
    let head = HeadState::empty(SpaceId([1; 32]), DbHead::genesis(database), &units,
        PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let cut = TimedCut { basis: Cut::new(database, 2), system_time: SYSTEM };
    let declaration = rtdb_schema_vocab::index_declaration::IndexDeclaration {
        table: docs(), generation: 1, name: "by_body".into(),
        kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND, columns: vec!["body".into()], partition_columns: vec![],
        spec: rtdb_text::spec::SearchSpec { analyzer: rtdb_text::Analyzer::Simple, history: false }.encode(),
    };
    let key = rtdb_fold_persisted::index::sql::targets(&declaration, 0)?.remove(0).key;
    let definition = BranchTable {
        side_indexes: [(declaration.name.clone(), declaration)].into(),
        visibility: Some(rtdb_domain::scope::ScopeTagColumn { column: "label".into() }),
        ..BranchTable::default()
    };
    let mut meta = head.meta.advance(cut)?.define(docs(), definition, Timestamp::MIN)?;
    if publish {
        use rtdb_text_epochs::epochs::{CorpusDelta, PlaceEpochs};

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
    let governed = snapshot.clone().with_label_columns(Arc::new([(docs(), "label".into())].into()));
    let read = read::read(&head.with_snapshot(governed).with_meta(Arc::new(meta)), None, cut)?;
    let catalog = CatalogSnapshot::new(
        "rtdb",
        BTreeMap::from([("rtdb".into(), DatabaseSnapshot::new(vec![read], storage, rtdb_query::open_source))]))?;
    let cancellation = CancellationToken::new();
    let settings = ReadSettings::at(SYSTEM, "UTC", rtdb_query::Asker::nobody(), ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal));
    let context = QueryContext::hosted(catalog, search_scalar_host()?, Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation)?;
    let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &memory)?;
    let cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
    let footprint = cursor.text_statistics_footprint();
    Ok((cursor, footprint))
}


/// The expired document is neither a match nor part of the corpus that weighs one, with or without published statistics.
#[tokio::test]
async fn an_expired_document_changes_no_rank_and_no_corpus_statistic() -> Result<()> {
    let rank = "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs \
        WHERE MATCH(body, 'report') ORDER BY score DESC, _id";
    let expected = query(&history(false)?, rank).await?;
    let document = |expires| history_of(vec![(1, 1, "audit report", 1, None), (2, 1, "report report report", 0, Some(expires))]);
    let expired = document(SYSTEM)?;
    assert_eq!(query(&expired, rank).await?, expected);
    assert_eq!(query(&document(Timestamp(SYSTEM.0 + 1))?, rank).await?.len(), 2);

    let (mut ranked, footprint) = open(&expired, rank, true).await?;
    assert!(footprint.is_some_and(|footprint| footprint.exact_statistics));
    let batch = ranked.next_batch().await?.unwrap();
    let batch = batch.as_record_batch();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(rtdb_columnar::read_value(batch.schema_ref().field(1), batch.column(1).as_ref(), 0)?, expected[0][1]);
    Ok(())
}

#[tokio::test]
async fn label_selection_uses_an_ordinary_predicate() -> Result<()> {
    let mixed = history(true)?;
    let rows = query(&mixed, "SELECT _id FROM docs ORDER BY _id").await?;
    assert_eq!(rows.len(), 2);
    let filtered = query(&mixed, "SELECT _id FROM docs WHERE label IN (X'01')").await?;
    assert_eq!(filtered, rows[..1]);
    Ok(())
}

#[tokio::test]
async fn a_new_statement_does_not_inherit_the_previous_text_footprint() -> Result<()> {
    let (ranked, footprint) = open(&history(true)?, "SELECT SEARCH_SCORE(body, 'report') FROM docs", true).await?;
    assert!(footprint.is_some());
    let context = Arc::clone(ranked.context());
    let prepared = rtdb_sql::prepare_in("SELECT 1", &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &context.memory)?;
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
            let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)]))?;
            let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &catalog, &PrepareOptions::default(), &memory)?;
            let cancellation = CancellationToken::new();
            let settings = ReadSettings::at(SYSTEM, "UTC", rtdb_query::Asker::nobody(), ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal));
            let context = QueryContext::hosted(catalog, search_scalar_host()?, Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation)?;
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
