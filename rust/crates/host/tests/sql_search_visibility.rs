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
use rtdb_value::logical::{LogicalType, ScalarType};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::position::{TransactionKey, TxId}, rtdb_value::{id::{EntityId, TableRef}, time::Interval, error::Result, ordered::StructFields, timestamp::Timestamp, value::Value}};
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
            document.insert("_expires".into(), Value::instant(expires.0, rtdb_value::logical::TimeUnit::Microsecond, "UTC"));
        }
        if id == 2 { document.insert("hidden_only".into(), Value::Bool(true)); }
        transaction.put(docs(), document, Interval::ALL)?;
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
    use rtdb_storage_encoding::coord::{Cut, SpaceId, TimedCut};

    let memory = MemoryBudget::new(1 << 24);
    let scope = ScopeGrant {
        read: labels.into_iter().map(|label| vec![label]).collect::<BTreeSet<_>>(),
        ..ScopeGrant::default()
    };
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
    let governed = snapshot.clone().with_label_columns([(docs(), "label".into())].into());
    let read = read::read(&head.with_snapshot(governed).with_meta(Arc::new(meta)), None, cut)?;
    let catalog = CatalogSnapshot::new(
        "rtdb",
        BTreeMap::from([("rtdb".into(), DatabaseSnapshot::new(vec![read], storage, rtdb_query::open_source))]))?;
    let cancellation = CancellationToken::new();
    let settings = ReadSettings::at(SYSTEM, "UTC", rtdb_query::Asker::nobody(), ScopeFilter::scoped(scope), rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal));
    let context = QueryContext::hosted(catalog, search_scalar_host()?, Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation)?;
    let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &memory)?;
    let cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
    let footprint = cursor.text_statistics_footprint();
    Ok((cursor, footprint))
}

#[tokio::test]
async fn restricted_catalog_binding_excludes_hidden_fields_and_governed_identities_and_refuses_inventory() -> Result<()> {
    use rtdb_value::error::{ForbiddenKind, Kind};

    let (visible, _) = open(&history(false)?, [1], "SELECT * FROM docs", false).await?;
    let mixed = history(true)?;
    let (mixed_query, _) = open(&mixed, [1], "SELECT * FROM docs", false).await?;
    assert_eq!(mixed_query.schema(), visible.schema());
    let fields = mixed_query.schema().fields();
    assert!(fields.iter().any(|field| field.name == "body"));
    assert!(fields.iter().all(|field| field.name != "hidden_only"));
    let described = rtdb_session::PreparedSql::prepare("SELECT * FROM docs", mixed_query.context(), Default::default())?;
    let described_schema = described.result_schema(mixed_query.context(), &[])?;
    assert_eq!(described_schema.schema(), visible.schema());

    for sql in [
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'docs'",
        "SELECT table_name FROM information_schema.tables WHERE table_name = 'docs'",
        "SELECT relname FROM pg_catalog.pg_class WHERE relname = 'docs'",
        "SELECT name FROM xt.indexes",
        "SELECT name FROM xt.metrics_gauges",
    ] {
        assert_eq!(query(&history(false)?, [1], sql).await?, query(&mixed, [1], sql).await?, "{sql}");
        assert!(query(&mixed, [1], sql).await?.is_empty(), "{sql}");
    }
    for sql in ["SELECT * FROM xt.live_tables", "SELECT * FROM xt.live_columns", "SELECT * FROM xt.live_trie_artefacts", "SELECT * FROM xt.trie_stats"] {
        let error = open(&mixed, [1], sql, false).await.err().expect("restricted inventory must be refused");
        assert_eq!(error.code, Kind::Forbidden(ForbiddenKind::PermissionDenied).code());
    }
    Ok(())
}

/// The expired document is neither a match nor part of the corpus that weighs one, with or without published statistics.
#[tokio::test]
async fn an_expired_document_changes_no_rank_and_no_corpus_statistic() -> Result<()> {
    let rank = "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs \
        WHERE MATCH(body, 'report') ORDER BY score DESC, _id";
    let expected = query(&history(false)?, [1], rank).await?;
    let document = |expires| history_of(vec![(1, 1, "audit report", 1, None), (2, 1, "report report report", 0, Some(expires))]);
    let expired = document(SYSTEM)?;
    assert_eq!(query(&expired, [1], rank).await?, expected);
    assert_eq!(query(&document(Timestamp(SYSTEM.0 + 1))?, [1], rank).await?.len(), 2);

    let (mut ranked, footprint) = open(&expired, [1], rank, true).await?;
    assert!(footprint.is_some_and(|footprint| footprint.exact_statistics));
    let batch = ranked.next_batch().await?.unwrap();
    let batch = batch.as_record_batch();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(rtdb_columnar::read_value(batch.schema_ref().field(1), batch.column(1).as_ref(), 0)?, expected[0][1]);
    Ok(())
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
    let both_labels_rank = query(&mixed, [1, 2], rank).await?;
    assert_ne!(both_labels_rank, expected_rank);
    let exact = Some(rtdb_query::TextStatisticsFootprint {
        exact_statistics: true, text_statistics_partition_limit: false,
    });
    let (ranked, footprint) = open(&mixed, [1], rank, true).await?;
    assert_eq!(footprint, exact);
    let mut ranked = ranked;
    let batch = ranked.next_batch().await?.unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.as_record_batch().schema_ref().field(1), batch.as_record_batch().column(1).as_ref(), 0)?, expected_rank[0][1]);
    let (mut ranked, footprint) = open(&mixed, 1..=65, rank, true).await?;
    assert_eq!(footprint, exact);
    let batch = ranked.next_batch().await?.unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.as_record_batch().schema_ref().field(1), batch.as_record_batch().column(1).as_ref(), 0)?, both_labels_rank[0][1]);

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
            let settings = ReadSettings::at(SYSTEM, "UTC", rtdb_query::Asker::nobody(), ScopeFilter::Unrestricted, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal));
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
