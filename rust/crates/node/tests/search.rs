use rtdb_store::ObjectRead;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_session::node_runtime::{NodeOptions, NodeServices};
use rtdb_auth::{DatabaseAccess, SessionIdentity};
use rtdb_session::connection::AutonomousTxOptions;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::{TxOp};
use rtdb_fold_persisted::meta::{RankedIndexDefinition, RankedIndexKind};
use rtdb_tx::transact::{Cell, Declaration, Op, Receipt, Row, ValidTime};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{id::{EntityId, TableRef}, time::Interval, error::Result, ordered::StructFields, timestamp::Timestamp, value::Value};

#[path = "support/placed.rs"]
mod placed;
use placed::{Placed, TestClock};

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Authority {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct CatalogFixtures;
impl CatalogUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
struct SearchServices {
    node: NodeServices,
    artefacts: Vec<Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<rtdb_fold_persisted::PartitionValue>>>,
}

fn services() -> SearchServices {
    let (node, artefacts) = rtdb_host::node_assembly::local_services_with_artefacts(
        Arc::new(Authority), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures),
        rtdb_host::node_assembly::SearchFileFormat::Paged, &rtdb_metrics::ProcessClock,
    );
    SearchServices { node, artefacts }
}
fn options() -> NodeOptions { Placed::options() }

async fn placed(options: NodeOptions, services: SearchServices) -> Placed {
    let clock = TestClock::starting_at(1_000_000);
    let SearchServices { mut node, artefacts: kinds } = services;
    node.write_event_origins = kinds.iter().any(|kind| kind.enables_event_history());
    Placed::start_building(options, Placed::services(clock.clone(), node), clock, kinds).await
}

#[tokio::test]
async fn a_database_without_side_index_plugins_builds_entity_history() {
    let mut services = services();
    services.artefacts.clear();
    services.node.indexes.clear();
    let placed = placed(options(), services).await;
    let table = TableRef::new("public", "docs");
    assert!(committed(&placed.transact("xtdb", vec![
        put("docs", vec![doc(1, [("body", text("primary event"))])], None),
    ]).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let catalog = placed.trie_catalog("xtdb").await;
    let tries = catalog.current_tries(&table);
    assert!(!tries.is_empty());
    assert!(tries.iter().all(|trie| trie.artefact(
        rtdb_columnar::object_keys::ENTITY_HISTORY_KIND,
        &rtdb_columnar::object_keys::entity_history_id(),
        rtdb_columnar::object_keys::ENTITY_HISTORY_VERSION,
    ).is_some()));
    placed.stop().await;
}
async fn rows(mut cursor: QueryCursor) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.batch().schema();
        for row in 0..batch.batch().num_rows() {
            rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.batch().column(column).as_ref(), row).unwrap()).collect());
        }
    }
    rows
}
fn sql(statement: &str) -> TxOp { TxOp::Sql { sql: statement.into(), args: None } }
fn ids(rows: Vec<Vec<Value>>) -> Vec<i64> {
    let mut ids: Vec<i64> = rows.into_iter().map(|row| match row[0] { Value::I64(id) => id, ref other => panic!("unexpected id {other:?}") }).collect();
    ids.sort_unstable();
    ids
}

fn committed(receipt: &Receipt) -> bool { matches!(receipt.outcome, Outcome::Then) }
/// The document `id` with `fields`.
fn doc(id: i64, fields: impl IntoIterator<Item = (&'static str, Value)>) -> StructFields<Value> {
    let mut document = StructFields::from([("_id".into(), Value::I64(id))]);
    for (column, value) in fields { document.insert(column.into(), value); }
    document
}
fn text(value: &str) -> Value { Value::Utf8(value.into()) }
/// Midnight UTC of the date, `hour` hours on.
fn instant(year: i32, month: u32, day: u32, hour: u32) -> Timestamp {
    Timestamp(chrono::NaiveDate::from_ymd_opt(year, month, day).unwrap().and_hms_opt(hour, 0, 0).unwrap().and_utc().timestamp_micros())
}
/// Valid from `from`, until `to` or the end of time.
fn valid(from: Timestamp, to: Option<Timestamp>) -> Option<ValidTime> {
    Some(ValidTime::Literal(Interval::new(from, to.unwrap_or(Timestamp::MAX)).unwrap()))
}
fn put(table: &str, documents: Vec<StructFields<Value>>, valid: Option<ValidTime>) -> Op {
    Op::Put { table: TableRef::new("public", table), rows: documents.into_iter().map(|document| placed::row(document, valid)).collect(), if_absent: false }
}
/// The row of the UUID `id` with `fields`, valid from the transaction on.
fn uuid_row(id: u128, fields: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
    let cells = fields.into_iter().map(|(column, value)| (column.to_string(), Cell::Value(value))).collect();
    Row { id: EntityId::Uuid(id.to_be_bytes()), valid: None, cells, custody_group: None, protected_columns: Vec::new(), custody_payload: None }
}
/// Declares the search index `name` over `columns` of `public.<table>`, analysed `simple`.
fn search_index(table: &str, name: &str, columns: &[&str], history: bool) -> Op {
    let definition = RankedIndexDefinition {
        columns: columns.iter().map(|column| column.to_string()).collect(),
        kind: RankedIndexKind::Search { analyzer: "simple".into(), history },
    };
    Op::Declare { table: TableRef::new("public", table), change: Declaration::RankedIndex { name: name.into(), definition } }
}

#[tokio::test]
async fn match_selects_the_version_visible_at_the_queried_valid_time() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    for (document, from) in [
        (doc(1, [("body", text("The invoice is OVERDUE"))]), instant(2024, 1, 1, 0)),
        (doc(2, [("body", text("An overdue library book"))]), instant(2024, 1, 1, 0)),
        (doc(3, [("body", Value::I64(42))]), instant(2024, 1, 1, 0)),
        (doc(1, [("body", text("The invoice is paid"))]), instant(2024, 6, 1, 0)),
    ] {
        assert!(committed(&placed.put_valid("xtdb", "docs", vec![document], valid(from, None)).await));
    }
    let query = |at: &str| format!("SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '{at}' WHERE MATCH(body, 'overdue INVOICE')");
    assert_eq!(ids(rows(session.query_sql(&query("2024-03-01Z"), vec![]).await.unwrap()).await), [1]);
    assert!(ids(rows(session.query_sql(&query("2024-07-01Z"), vec![]).await.unwrap()).await).is_empty(), "the later version no longer matches");
    let any = "SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '2024-03-01Z' WHERE MATCH(body, 'overdue')";
    assert_eq!(ids(rows(session.query_sql(any, vec![]).await.unwrap()).await), [1, 2]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn search_index_definitions_are_documents_as_of_their_transaction() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let created = session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_text ON docs (title, body)").into()], AutonomousTxOptions::default()).await.unwrap();
    assert!(created.committed());
    let definitions = "SELECT _id, schema_name, table_name, columns, analyzer FROM xt.search_indexes";
    assert_eq!(rows(session.query_sql(definitions, vec![]).await.unwrap()).await, [vec![
        Value::Utf8("docs_text".into()), Value::Utf8("public".into()), Value::Utf8("docs".into()),
        Value::list(vec![Value::Utf8("title".into()), Value::Utf8("body".into())]), Value::Utf8("simple".into()),
    ]]);
    let version = rows(session.query_sql("SELECT version FROM xt.search_indexes", vec![]).await.unwrap()).await;
    assert_eq!(version, [vec![Value::I64(created.tx_key().tx_id.0)]], "the version is the defining transaction");
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX IF NOT EXISTS docs_text ON docs (body) WITH (history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    assert_eq!(rows(session.query_sql("SELECT version FROM xt.search_indexes", vec![]).await.unwrap()).await, version);
    assert!(session.state_mut().execute_tx(vec![sql("DROP SEARCH INDEX docs_text").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    assert!(rows(session.query_sql(definitions, vec![]).await.unwrap()).await.is_empty());
    let created_at = Value::Timestamp { value: created.tx_key().system_time.0, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let before_drop = "SELECT _id FROM xt.search_indexes FOR SYSTEM_TIME AS OF ?";
    assert_eq!(rows(session.query_sql(before_drop, vec![created_at]).await.unwrap()).await, [vec![Value::Utf8("docs_text".into())]]);
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_now ON docs (body) WITH (history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    let histories = rows(session.query_sql("SELECT _id, history FROM xt.search_indexes", vec![]).await.unwrap()).await;
    assert_eq!(histories, [vec![Value::Utf8("docs_now".into()), Value::Bool(false)]]);
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_stemmed ON docs (body) WITH (analyzer = 'english_stop', history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    let analyzers = rows(session.query_sql("SELECT _id, analyzer, history FROM xt.search_indexes WHERE _id = 'docs_stemmed'", vec![]).await.unwrap()).await;
    assert_eq!(analyzers, [vec![Value::Utf8("docs_stemmed".into()), Value::Utf8("english_stop".into()), Value::Bool(false)]]);
    for invalid in ["CREATE SEARCH INDEX docs_text ON docs ()",
        "CREATE SEARCH INDEX docs_text ON docs (body) WITH (analyzer = 'klingon')", "CREATE SEARCH INDEX docs_text ON docs (body) WITH (analyzer = english)",
        "CREATE SEARCH INDEX docs_text ON docs (body) WITH (analyzer = 'english', analyzer = 'french')", "CREATE SEARCH INDEX docs_text ON docs (_id)", "CREATE SEARCH INDEX docs_text ON docs (body, body)", "DROP SEARCH INDEX",
        "CREATE SEARCH INDEX docs_text ON docs (body) WITH (depth = false)", "CREATE SEARCH INDEX docs_text ON docs (body) WITH (history = maybe)", "CREATE SEARCH INDEX docs_text ON docs (body) WITH (history = false) extra"] {
        assert!(session.state_mut().execute_tx(vec![sql(invalid).into()], AutonomousTxOptions::default()).await.map(|result| !result.committed()).unwrap_or(true), "{invalid}");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn the_lane_records_a_search_file_on_every_settled_trie_of_an_indexed_table() {
    let options = options();
    let placed = placed(options, services()).await;
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..20 {
        let body = format!("document number {id} about {}", if id % 2 == 0 { "invoices" } else { "books" });
        assert!(committed(&placed.put("xtdb", "docs", vec![doc(id, [("body", text(&body))])]).await));
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let docs = TableRef::new("public", "docs");
    let catalog = placed.trie_catalog("xtdb").await;
    let settled: Vec<_> = catalog.current_tries(&docs).into_iter().filter(|trie| trie.key.level() > 0).collect();
    assert!(!settled.is_empty(), "compaction produced no settled trie");
    for trie in settled {
        let record = trie.artefacts.iter().find(|record| record.kind() == "search").unwrap_or_else(|| panic!("{} has no search file", trie.key));
        assert!(record.encoding().starts_with(&format!("{}.a", rtdb_text::Analyzer::default())), "{}", record.encoding());
    }
    placed.compact_all("xtdb").await;
    placed.stop().await;
}

struct Counting { inner: rtdb_search::SearchAccelerator, narrowed: std::sync::atomic::AtomicUsize }
#[async_trait]
impl IndexAccess for Counting {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        let narrowed = self.inner.narrow(request, ask).await?;
        if narrowed.is_some() { self.narrowed.fetch_add(1, Ordering::Relaxed); }
        Ok(narrowed)
    }
}

#[tokio::test]
async fn accelerated_match_returns_what_the_unaccelerated_predicate_returns_at_every_basis() {
    let options = options();
    let counting = Arc::new(Counting { inner: rtdb_search::SearchAccelerator::new(&rtdb_unit_store::artefact_io::LocalArtefactStager), narrowed: Default::default() });
    let mut services = services();
    services.node.indexes = vec![counting.clone()];
    let placed = placed(options, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "library", "red", "blue", "green", "late", "early", "lost", "found", "open", "closed", "spare", "sharp"];
    let mut systems = Vec::new();
    let mut seed = 7u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    for round in 0..4 {
        for id in 0..150 {
            let body: Vec<_> = (0..2).map(|_| words[next() % words.len()]).collect();
            let year = 2020 + (next() % 4) as i32;
            let operation = match next() % 6 {
                0 => Op::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: valid(instant(year, 1, 1, 0), Some(instant(year + 1, 1, 1, 0))) },
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], valid(instant(year, 1, 1, 0), None)),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], valid(instant(year, 1, 1, 0), Some(instant(year + 1, 6, 1, 0)))),
            };
            let result = placed.transact("xtdb", vec![operation]).await;
            if id == 0 { systems.push(result.system_time); }
            // Two blocks a round make four full level-1 tries by the second, which compact into a level-2 partition group.
            if id == 74 && round < 3 {
                placed.flush("xtdb").await;
            }
        }
        if round < 3 {
            placed.flush("xtdb").await;
            placed.compact_all("xtdb").await;
            if round < 2 { placed.compact_all("xtdb").await; }
        }
    }
    let ids = |rows: Vec<Vec<Value>>| { let mut ids: Vec<_> = rows.into_iter().map(|row| row[0].clone()).map(|value| match value { Value::I64(id) => id, other => panic!("{other:?}") }).collect(); ids.sort_unstable(); ids };
    let shared: Vec<_> = placed.trie_catalog("xtdb").await.current_tries(&TableRef::new("public", "docs")).into_iter()
        .filter(|trie| trie.artefacts.iter().any(|record| record.kind() == "search" && record.scope() == rtdb_format::log::proto::ArtefactScope::PartGroup))
        .map(|trie| trie.key.clone()).collect();
    let groups: std::collections::BTreeSet<_> = shared.iter().filter_map(|key| key.part_group()).collect();
    assert_eq!(shared.len(), groups.len() * 4, "every member of a group shares its file: {shared:?}");
    assert!(shared.iter().any(|key| key.level() == 2 && key.recency().is_none()), "the level-2 partition group's members share one search file: {shared:?}");
    let docs = TableRef::new("public", "docs");
    let snapshot = placed.head("xtdb").await.snapshot;
    let slug = &snapshot.table_entry(&docs).unwrap().slug;
    let mut expected_files = std::collections::BTreeMap::new();
    for trie in snapshot.trie_catalog().current_tries(&docs) {
        for record in trie.artefacts.iter().filter(|record| record.kind() == "search") {
            let key = rtdb_format::artefact_keys::recorded_artefact_key(&slug, &trie.key, record).unwrap();
            expected_files.insert(key, record.file_size.unwrap());
        }
    }
    let files = rows(session.query_sql(
        "SELECT object_key, file_size FROM xt.live_trie_artefacts WHERE schema_name = 'public' AND table_name = 'docs' AND kind = 'search'",
        vec![],
    ).await.unwrap()).await;
    assert_eq!(files.len(), expected_files.len(), "each live file is charged once");
    for file in files {
        let [Value::Utf8(key), Value::I64(size)] = file.as_slice() else { panic!("invalid file usage: {file:?}") };
        assert_eq!(expected_files.remove(key), Some(*size));
        let object = rtdb_store::key::ObjectKey::new(key.clone()).unwrap();
        assert_eq!(placed.cell.buffers.object_store().head_fresh(&object).await.unwrap().size, u64::try_from(*size).unwrap());
    }
    assert!(expected_files.is_empty());
    let mut compared = 0;
    let mut answers = std::collections::BTreeMap::<&str, std::collections::BTreeSet<Vec<i64>>>::new();
    for query in ["overdue", "invoice overdue", "red blue", "paid book", "absent", "\"red blue\"", "overdue \"late book\""] {
        for valid in ["2020-03-01Z", "2021-07-01Z", "2023-02-01Z"] {
            for system in [None, Some(systems[1]), Some(systems[3])] {
                let system_clause = system.map_or(String::new(), |time| format!(" FOR SYSTEM_TIME AS OF TIMESTAMP '{}'", chrono::DateTime::from_timestamp_micros(time.0).unwrap().to_rfc3339()));
                let accelerated = format!("SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '{valid}'{system_clause} WHERE MATCH(body, '{query}')");
                let oracle = format!("SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '{valid}'{system_clause} WHERE MATCH(body, '{query}') OR _id < -1");
                let expected = ids(rows(session.query_sql(&oracle, vec![]).await.unwrap()).await);
                assert_eq!(ids(rows(session.query_sql(&accelerated, vec![]).await.unwrap()).await), expected, "{accelerated}");
                answers.entry(query).or_default().insert(expected);
                compared += 1;
            }
        }
    }
    assert_eq!(compared, 63);
    assert!(answers["overdue"].len() > 2 && answers["overdue"].iter().any(|ids| !ids.is_empty()), "the bases disagree, so the test can tell versions apart: {answers:?}");
    assert_eq!(answers["absent"], std::collections::BTreeSet::from([Vec::new()]));
    assert!(counting.narrowed.load(Ordering::Relaxed) >= compared, "every MATCH scan was narrowed");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn search_scores_agree_across_plans_and_ignore_unselected_documents() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let writes = vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(100, [("body", text("common rare words"))])], None),
        put("docs", vec![doc(101, [("body", text("common common words"))])], None),
    ];
    assert!(committed(&placed.transact("xtdb", writes).await));
    let statement = |predicate: &str| format!("SELECT _id, SEARCH_SCORE(body, 'common rare') AS score FROM docs WHERE {predicate} ORDER BY score DESC, _id LIMIT 2");
    let indexed = statement("MATCH(body, 'common')");
    let expected = rows(session.query_sql(&indexed, vec![]).await.unwrap()).await;
    let scoring = rtdb_text::Query::parse("common rare");
    assert_eq!(expected, [(100, "common rare words"), (101, "common common words")].map(|(id, body)| {
        vec![Value::I64(id), Value::F64(rtdb_text::bm25(&scoring, &rtdb_text::Analyzer::Simple.tokens(body), None))]
    }));

    let unselected = (0..40).map(|id| doc(id, [("body", text("rare words"))])).collect();
    assert!(committed(&placed.put("xtdb", "docs", unselected).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let residual = statement("MATCH(body, 'common') OR _id = -1");
    assert_eq!(rows(session.query_sql(&indexed, vec![]).await.unwrap()).await, expected);
    assert_eq!(rows(session.query_sql(&residual, vec![]).await.unwrap()).await, expected);
    assert!(session.state_mut().execute_tx(
        vec![sql("DROP SEARCH INDEX docs_body").into()], AutonomousTxOptions::default(),
    ).await.unwrap().committed());
    assert_eq!(rows(session.query_sql(&indexed, vec![]).await.unwrap()).await, expected);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn compaction_publishes_each_trie_it_writes_with_its_search_file() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..20 {
        assert!(committed(&placed.put("xtdb", "docs", vec![doc(id, [("body", text(if id % 2 == 0 { "note overdue" } else { "note paid" }))])]).await));
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let docs = TableRef::new("public", "docs");
    let catalog = placed.trie_catalog("xtdb").await;
    let settled: Vec<_> = catalog.current_tries(&docs).into_iter().filter(|trie| trie.key.level() > 0).collect();
    assert!(!settled.is_empty());
    let store = Arc::clone(placed.cell.buffers.object_store());
    let slug = placed.head("xtdb").await.snapshot.table_entry(&docs).unwrap().slug.clone();
    for trie in settled {
        let record = trie.artefacts.iter().find(|record| record.kind() == "search").unwrap_or_else(|| panic!("{} was published without its search file", trie.key));
        let key = rtdb_store::key::ObjectKey::new(slug.artefact_key(&trie.key, "search", &record.artefact_id(), record.definition_version()).unwrap()).unwrap();
        assert!(store.head(&key).await.is_ok(), "{key} was uploaded before the trie was published");
    }
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'overdue')", vec![]).await.unwrap()).await), (0..20).step_by(2).collect::<Vec<_>>());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_search_file_a_scan_cannot_read_is_rebuilt_to_its_original_bytes() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..10 {
        assert!(committed(&placed.put("xtdb", "docs", vec![doc(id, [("body", text(if id % 2 == 0 { "note overdue" } else { "note paid" }))])]).await));
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let store = Arc::clone(placed.cell.buffers.object_store());
    let artefacts: Vec<_> = store.list(None).await.unwrap().into_iter().filter(|object| object.key.as_str().contains("/search/")).collect();
    assert!(!artefacts.is_empty());
    let key = artefacts[0].key.clone();
    let original = store.read_object(&key, ObjectRead::Whole).await.unwrap();
    store.delete(&key).await.unwrap();
    store.put(&key, b"not a search file".to_vec().into()).await.unwrap();
    let query = "SELECT _id FROM docs WHERE MATCH(body, 'overdue')";
    assert_eq!(ids(rows(session.query_sql(query, vec![]).await.unwrap()).await), [0, 2, 4, 6, 8], "an unreadable search file costs time, not rows");
    placed.compact_all("xtdb").await;
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), original, "the lane rebuilt the file it was told about, to the same bytes");
    assert_eq!(ids(rows(session.query_sql(query, vec![]).await.unwrap()).await), [0, 2, 4, 6, 8]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_dropped_index_leaves_no_search_file_and_no_record_behind() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..10 {
        assert!(committed(&placed.put("xtdb", "docs", vec![doc(id, [("body", text(&format!("note {id}")))])]).await));
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let store = Arc::clone(placed.cell.buffers.object_store());
    let artefacts = || async { store.list(None).await.unwrap().into_iter().map(|object| object.key).filter(|key| key.as_str().contains("/search/")).collect::<Vec<_>>() };
    let recorded = artefacts().await;
    assert!(!recorded.is_empty());
    let format = format!("f{}-v", rtdb_search::FORMAT_VERSION);
    let stray = rtdb_store::key::ObjectKey::new(recorded[0].as_str().replace(&format, "f0-v")).unwrap();
    store.put(&stray, b"uploaded by a builder that failed before publishing".to_vec().into()).await.unwrap();
    placed.compact_all("xtdb").await;
    assert!(artefacts().await.contains(&stray), "the lane looks again only when the table's definitions change");
    assert!(session.state_mut().execute_tx(vec![sql("DROP SEARCH INDEX docs_body").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    placed.compact_all("xtdb").await;
    assert_eq!(artefacts().await, Vec::new(), "the recorded files and the one left unpublished are deleted");
    let docs = TableRef::new("public", "docs");
    assert!(placed.trie_catalog("xtdb").await.current_tries(&docs).iter().all(|trie| trie.artefacts.iter().all(|record| record.kind() != "search")), "and no trie records them");
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'note')", vec![]).await.unwrap()).await), (0..10).collect::<Vec<_>>());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn live_rows_written_between_queries_are_found_as_the_live_index_grows() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let accelerated = "SELECT _id FROM docs WHERE MATCH(body, 'overdue')";
    let oracle = "SELECT _id FROM docs WHERE MATCH(body, 'overdue') OR _id < -1";
    let mut expected = Vec::new();
    for id in 0..6 {
        let body = if id % 2 == 0 { "an overdue note" } else { "a paid note" };
        assert!(committed(&placed.put("xtdb", "docs", vec![doc(id, [("body", text(body))])]).await));
        if id % 2 == 0 { expected.push(id); }
        assert_eq!(ids(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await), expected, "after row {id}");
        assert_eq!(ids(rows(session.query_sql(oracle, vec![]).await.unwrap()).await), expected);
    }
    assert!(committed(&placed.put("xtdb", "docs", vec![doc(0, [("body", text("now paid"))])]).await));
    assert_eq!(ids(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await), [2, 4], "a later version that no longer matches hides the earlier one");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn plain_match_scans_when_the_index_build_cannot_fit() {
    let mut options = options();
    options.execution_memory_bytes = 16 << 20;
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    assert!(committed(&placed.put("xtdb", "docs", vec![doc(1, [("body", text("invoice overdue"))]), doc(2, [("body", text("paid"))])]).await));
    placed.flush("xtdb").await;
    let actual = ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'invoice')", vec![]).await.unwrap()).await);
    assert_eq!(actual, [1]);
    let score = rtdb_text::bm25(&rtdb_text::Query::parse("invoice"), &rtdb_text::Analyzer::Simple.tokens("invoice overdue"), None);
    let scored = rows(session.query_sql("SELECT _id, SEARCH_SCORE(body, 'invoice') FROM docs WHERE MATCH(body, 'invoice')", vec![]).await.unwrap()).await;
    assert_eq!(scored, [vec![Value::I64(1), Value::F64(score)]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn plain_match_scans_historical_pages_with_independent_recency_order() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));

    let mut entities: Vec<i64> = (0..24).collect();
    let iids = rtdb_testkit::keys::lineage_keys().table(&rtdb_value::id::TableRef::new("public", "docs"));
    entities.sort_by_key(|id| iids.of(&rtdb_value::id::EntityId::Integer(*id)));
    let operations = entities.iter().enumerate().map(|(offset, id)| {
        let end = instant(1970, 1, 5, if offset % 2 == 1 { 1 } else { 12 });
        put("docs", vec![doc(*id, [("body", text("invoice"))])], valid(instant(1970, 1, 1, 0), Some(end)))
    }).collect();
    assert!(committed(&placed.transact("xtdb", operations).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let snapshot = placed.head("xtdb").await.snapshot;
    let table = TableRef::new("public", "docs");
    let entry = snapshot.table_entry(&table).unwrap();
    let history = snapshot.trie_entries(&table).into_iter().find(|trie| trie.key.recency().is_some()).unwrap();
    let key = rtdb_store::key::ObjectKey::new(entry.slug.data_key(&history.key)).unwrap();
    let lease = placed.cell.buffers.get(&key).await.unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let columns = ["body".to_string()];
    let physical_iids: Vec<_> = rtdb_search::search_pages(lease.as_slice(), &columns, rtdb_text::Analyzer::Simple, &cancellation).unwrap()
        .flat_map(|page| page.unwrap().into_iter().map(|row| row.iid)).collect();
    assert_eq!(physical_iids.len(), entities.len());
    assert!(physical_iids.windows(2).any(|pair| pair[0] > pair[1]));
    drop(lease);

    let query = "SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-05T00:00:00Z' WHERE MATCH(body, 'invoice')";
    assert_eq!(ids(rows(session.query_sql(query, vec![]).await.unwrap()).await), (0..24).collect::<Vec<_>>());
    let scored = "SELECT _id, SEARCH_SCORE(body, 'invoice') AS score FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-05T00:00:00Z' WHERE MATCH(body, 'invoice') ORDER BY score DESC, _id LIMIT 1";
    let score = rtdb_text::bm25(&rtdb_text::Query::parse("invoice"), &rtdb_text::Analyzer::Simple.tokens("invoice"), None);
    assert_eq!(rows(session.query_sql(scored, vec![]).await.unwrap()).await, [vec![Value::I64(0), Value::F64(score)]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_ranked_cutoff_counts_only_rows_that_pass_every_match() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let operations = vec![
        search_index("docs", "docs_headline", &["headline"], true),
        put("docs", vec![doc(1, [("headline", text("invoice priority")), ("status", text("unpaid"))])], None),
        put("docs", vec![doc(2, [("headline", text("invoice standard")), ("status", text("paid"))])], None),
    ];
    for operation in operations {
        assert!(committed(&placed.transact("xtdb", vec![operation]).await));
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let sql = "SELECT _id FROM docs WHERE MATCH(headline, 'invoice') AND MATCH(status, 'paid') ORDER BY SEARCH_SCORE(headline, 'priority') DESC, _id";
    let all = ids(rows(session.query_sql(sql, vec![]).await.unwrap()).await);
    let top = ids(rows(session.query_sql(&format!("{sql} LIMIT 1"), vec![]).await.unwrap()).await);
    assert_eq!(all, [2]);
    assert_eq!(top, all);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn explicit_search_statistics_rank_the_admitted_corpus() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(1, [("body", text("invoice paid invoice")), ("admitted", Value::Bool(true))])], None),
        put("docs", vec![doc(2, [("body", text("paid")), ("admitted", Value::Bool(true))])], None),
        put("docs", vec![doc(3, [("body", text("invoice paid secret")), ("admitted", Value::Bool(false))])], None),
    ]).await));
    let ranked = "
        WITH MATERIALIZED admitted_docs AS (SELECT _id, body FROM docs WHERE admitted),
        counts AS (
            SELECT COUNT(SEARCH_LENGTH(body)) AS n, SUM(SEARCH_LENGTH(body)) AS tokens,
                   COUNT(CASE WHEN MATCH(body, 'invoice') THEN 1 END) AS invoices,
                   COUNT(CASE WHEN MATCH(body, 'paid') THEN 1 END) AS paid
            FROM admitted_docs
        )
        SELECT d._id, SEARCH_SCORE(d.body, 'invoice paid', c.n, c.tokens, ARRAY[c.invoices, c.paid]) AS score
        FROM admitted_docs AS d CROSS JOIN counts AS c
        WHERE MATCH(d.body, 'invoice paid')
        ORDER BY score DESC, d._id LIMIT 1";
    let first = rows(session.query_sql(ranked, vec![]).await.unwrap()).await;
    let corpus = rtdb_text::Corpus {
        documents: 2,
        tokens: 4,
        frequencies: std::collections::BTreeMap::from([("invoice".into(), 1), ("paid".into(), 2)]),
    };
    let scorer = rtdb_text::Scorer::new(rtdb_text::Query::parse("invoice paid"), Some(&corpus));
    let score = scorer.bm25(&rtdb_text::Analyzer::Simple.tokens("invoice paid invoice"));
    assert_eq!(first, [vec![Value::I64(1), Value::F64(score)]]);
    let terms = rows(session.query_sql(
        r#"SELECT SEARCH_TERMS('"Invoice paid" invoice')"#,
        vec![],
    ).await.unwrap()).await;
    assert_eq!(terms, [vec![Value::list(vec![Value::Utf8("invoice".into()), Value::Utf8("paid".into())])]]);
    let long_document = r#"runners "café" "#.repeat(90);
    let analyzed = rows(session.query_sql(
        "SELECT SEARCH_TOKEN_COUNT($1, 'english_stop'), \
         SEARCH_TERM_MATCHES($1, $2, 'english_stop'), MATCH($1, $2, 'english_stop'), \
         SEARCH_TOKEN_COUNT(NULL), SEARCH_TERM_MATCHES(42, 'café')",
        vec![Value::Utf8(long_document), Value::Utf8(r#""café runners" absent"#.into())],
    ).await.unwrap()).await;
    assert_eq!(analyzed, [vec![
        Value::I64(180), Value::list(vec![Value::Bool(true), Value::Bool(true), Value::Bool(false)]),
        Value::Bool(false), Value::Null, Value::Null,
    ]]);
    let fingerprint = rows(session.query_sql(
        "SELECT SEARCH_LENGTH(42), SEARCH_LENGTH(''), \
         SEARCH_CORPUS_FINGERPRINT(ARRAY['1', '2'], ARRAY['a', 'b']) = \
         SEARCH_CORPUS_FINGERPRINT(ARRAY['1', '2'], ARRAY['a', 'b']), \
         SEARCH_CORPUS_FINGERPRINT(ARRAY['1', '2'], ARRAY['a', 'b']) = \
         SEARCH_CORPUS_FINGERPRINT(ARRAY['1', '2'], ARRAY['a', 'c'])",
        vec![],
    ).await.unwrap()).await;
    assert_eq!(fingerprint, [vec![Value::Null, Value::I64(0), Value::Bool(true), Value::Bool(false)]]);


    assert!(committed(&placed.put("xtdb", "docs", vec![
        doc(3, [("body", text("public list archived")), ("admitted", Value::Bool(false))]),
        doc(4, [("body", text("invoice paid another secret")), ("admitted", Value::Bool(false))]),
    ]).await));
    assert_eq!(rows(session.query_sql(ranked, vec![]).await.unwrap()).await, first);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_ranked_limit_returns_the_same_rows_as_ranking_everything_and_keeping_the_first() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "late", "red"];
    let mut seed = 11u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    let mut systems = Vec::new();
    for round in 0..3 {
        let mut operations = Vec::new();
        for id in 0..120 {
            let length = 1 + next() % 8;
            let body: Vec<_> = (0..length).map(|_| words[next() % words.len()]).collect();
            let year = 2020 + (next() % 3) as i32;
            operations.push(put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], valid(instant(year, 1, 1, 0), None)));
        }
        systems.push(placed.transact("xtdb", operations).await.system_time);
        if round < 2 {
            placed.flush("xtdb").await;
            placed.compact_all("xtdb").await;
            if round == 0 { placed.compact_all("xtdb").await; }
        }
    }
    let ranked = |rows: Vec<Vec<Value>>| rows.into_iter().map(|row| (row[0].clone(), row[1].clone())).collect::<Vec<_>>();
    for (filter, scoring) in [("MATCH(body, 'invoice')", "invoice overdue"), ("MATCH(body, 'overdue late')", "late"), ("MATCH(body, 'book')", "book red paid"),
        ("MATCH(body, '\"red paid\"')", "red paid"),
        ("MATCH(body, 'invoice') AND MATCH(body, 'paid')", "invoice overdue"), ("MATCH(body, 'book') AND _id % 3 = 0", "book")] {
        for valid in ["2020-06-01Z", "2022-06-01Z"] {
            for system in [None, Some(systems[0]), Some(systems[1])] {
                let system_clause = system.map_or(String::new(), |time| format!(" FOR SYSTEM_TIME AS OF TIMESTAMP '{}'", chrono::DateTime::from_timestamp_micros(time.0).unwrap().to_rfc3339()));
                let query = format!("SELECT _id, SEARCH_SCORE(body, '{scoring}') AS score FROM docs FOR VALID_TIME AS OF TIMESTAMP '{valid}'{system_clause} WHERE {filter} ORDER BY score DESC, _id");
                let everything = ranked(rows(session.query_sql(&query, vec![]).await.unwrap()).await);
                for k in [1, 5, 20] {
                    let limited = ranked(rows(session.query_sql(&format!("{query} LIMIT {k}"), vec![]).await.unwrap()).await);
                    assert_eq!(limited, everything.iter().take(k).cloned().collect::<Vec<_>>(), "{query} LIMIT {k}");
                }
                for unbounded in [format!("{query} LIMIT 9223372036854775807"), format!("{query} LIMIT 9223372036854775807 OFFSET 1")] {
                    let skip = usize::from(unbounded.ends_with("OFFSET 1"));
                    assert_eq!(ranked(rows(session.query_sql(&unbounded, vec![]).await.unwrap()).await), everything.iter().skip(skip).cloned().collect::<Vec<_>>(), "{unbounded}");
                }
                let offset = ranked(rows(session.query_sql(&format!("{query} LIMIT 3 OFFSET 4"), vec![]).await.unwrap()).await);
                assert_eq!(offset, everything.iter().skip(4).take(3).cloned().collect::<Vec<_>>(), "{query} LIMIT 3 OFFSET 4");
            }
        }
    }
    drop(session);
    placed.stop().await;
}

/// Records how many IIDs each narrowing named, to tell a ranked narrowing from an unranked one.
struct Recording { inner: Arc<rtdb_search::SearchAccelerator>, sizes: std::sync::Mutex<Vec<usize>>, retained: std::sync::Mutex<Vec<usize>> }
#[async_trait]
impl IndexAccess for Recording {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        let narrowed = self.inner.narrow(request, ask).await?;
        match &narrowed {
            Some(Narrowing::Candidates(iids)) => {
                self.sizes.lock().unwrap().push(iids.len());
                self.retained.lock().unwrap().push(0);
            }
            Some(Narrowing::Ranked(RankedNarrowing::Winners { iids, scores })) => {
                self.sizes.lock().unwrap().push(iids.len());
                self.retained.lock().unwrap().push(iids.iter().filter(|iid| scores.row(*iid).is_some()).count());
            }
            _ => {}
        }
        Ok(narrowed)
    }
}

#[tokio::test]
async fn an_integer_tie_break_prunes_persisted_hits_and_accounts_for_live_replacements() {
    verify_ranked_integer_ties(false).await;
}

#[tokio::test]
async fn the_arrow_tree_resolves_and_reuses_winning_rows_after_live_replacements() {
    verify_ranked_integer_ties(true).await;
}

async fn verify_ranked_integer_ties(tree: bool) {
    let settings = options();
    let runtime = if tree { rtdb_search::SearchRuntime::with_tree_files(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager) }
        else { rtdb_search::SearchRuntime::new(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager) };
    let mut accelerator = rtdb_search::SearchAccelerator::with_runtime(Arc::clone(&runtime));
    accelerator.max_candidates = 2400;
    let recording = Arc::new(Recording { inner: Arc::new(accelerator), sizes: Default::default(), retained: Default::default() });
    let mut services = services();
    services.node.indexes = vec![recording.clone()];
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let transactions = [-2048..0, 0..2048].into_iter().map(|ids| {
        let documents = ids.map(|id| doc(id, [("body", text(if id % 2 == 0 { "invoice audit audit" } else { "invoice about a library book audit" }))])).collect();
        put("docs", documents, valid(Timestamp(0), None))
    });
    let operations = std::iter::once(search_index("docs", "docs_body", &["body"], true)).chain(transactions).collect();
    let result = placed.transact("xtdb", operations).await;
    assert!(committed(&result), "{:?}", result.outcome);
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let query = "SELECT _id, body, SEARCH_SCORE(body, 'invoice') AS score FROM docs WHERE MATCH(body, 'invoice') ORDER BY score DESC, _id LIMIT 3";
    let oracle = "SELECT _id, body, SEARCH_SCORE(body, 'invoice') AS score FROM docs WHERE CASE WHEN MATCH(body, 'invoice') THEN TRUE ELSE FALSE END ORDER BY score DESC, _id LIMIT 3";
    for expected in [[-2048, -2047, -2046], [-3000, -2047, -2046]] {
        recording.sizes.lock().unwrap().clear();
        recording.retained.lock().unwrap().clear();
        let got = rows(session.query_sql(query, vec![]).await.unwrap()).await;
        assert_eq!(got, rows(session.query_sql(oracle, vec![]).await.unwrap()).await);
        assert_eq!(ids(got), expected);
        assert_eq!(*recording.sizes.lock().unwrap(), [3]);
        if tree { assert_eq!(*recording.retained.lock().unwrap(), [3]); }
        recording.sizes.lock().unwrap().clear();
        recording.retained.lock().unwrap().clear();
        let dense_order = |sql: &str| sql.replace("SEARCH_SCORE(body, 'invoice')", "SEARCH_SCORE(body, 'audit')")
            .replace("ORDER BY score DESC, _id", "ORDER BY score DESC, _id, _system_from");
        let dense = dense_order(query);
        let dense_oracle = dense_order(oracle);
        let got = rows(session.query_sql(&dense, vec![]).await.unwrap()).await;
        assert_eq!(got, rows(session.query_sql(&dense_oracle, vec![]).await.unwrap()).await);
        let expected = if expected[0] == -2048 { [-2048, -2046, -2044] } else { [-2046, -2044, -2042] };
        assert_eq!(ids(got), expected);
        assert_eq!(*recording.sizes.lock().unwrap(), [3]);
        if tree { assert_eq!(*recording.retained.lock().unwrap(), [3]); }
        if expected[0] == -2048 {
            assert!(committed(&placed.put("xtdb", "docs", vec![doc(-2048, [("body", text("paid"))]), doc(-3000, [("body", text("invoice"))])]).await));
        }
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn corruption_in_a_scoring_only_page_falls_back_and_queues_repair() {
    let settings = options();
    let runtime = rtdb_search::SearchRuntime::new(16 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.node.indexes = vec![runtime.accelerator()];
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let body = (0..96).map(|term| format!("token{term:03}")).collect::<Vec<_>>().join(" ");
    let created = placed.transact("xtdb", vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(1, [("body", text(&body))])], None),
    ]).await;
    assert!(committed(&created), "{:?}", created.outcome);
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let snapshot = placed.head("xtdb").await.snapshot;
    let table = TableRef::new("public", "docs");
    let slug = &snapshot.table_entry(&table).unwrap().slug;
    let (trie, record) = snapshot.trie_catalog().current_tries(&table).into_iter().find_map(|trie| {
        trie.artefacts.iter().find(|record| record.encoding().ends_with("f13")).map(|record| (trie, record))
    }).unwrap();
    let key = rtdb_store::key::ObjectKey::new(rtdb_format::artefact_keys::recorded_artefact_key(&slug, &trie.key, record).unwrap()).unwrap();
    let store = placed.cell.buffers.object_store();
    let original = store.read_object(&key, ObjectRead::Whole).await.unwrap();
    let trailer = original.len() - 10;
    let footer_len = arrow_ipc::reader::read_footer_length(original[trailer..].try_into().unwrap()).unwrap();
    let footer = arrow_ipc::root_as_footer(&original[trailer - footer_len..trailer]).unwrap();
    let block = footer.recordBatches().unwrap().get(6);
    let mut corrupted = original.to_vec();
    corrupted[(block.offset() + i64::from(block.metaDataLength())) as usize] ^= 1;
    store.delete(&key).await.unwrap();
    store.put(&key, corrupted.into()).await.unwrap();

    let statement = "SELECT _id, SEARCH_SCORE(body, 'token095') AS score FROM docs WHERE MATCH(body, 'token000') ORDER BY score DESC, _id LIMIT 1";
    assert_eq!(ids(rows(session.query_sql(statement, vec![]).await.unwrap()).await), [1]);
    assert_eq!(runtime.repairs().suspects("xtdb").len(), 1);
    placed.compact_all("xtdb").await;
    assert!(runtime.repairs().suspects("xtdb").is_empty());
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), original);
    drop(session);
    placed.stop().await;
}

#[test]
fn a_ranked_snapshot_combines_a_tree_and_an_older_search_format() {
    std::thread::Builder::new()
        .name("mixed-format search fixture".into())
        .stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(verify_ranked_snapshot_with_mixed_search_formats());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn verify_ranked_snapshot_with_mixed_search_formats() {
    use rtdb_fold_persisted::snapshot::Snapshot;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext};

    let settings = options();
    let runtime = rtdb_search::SearchRuntime::with_tree_files(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let table = TableRef::new("public", "docs");
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut older = std::collections::BTreeSet::new();
    for (phase, documents) in [
        vec![doc(-2, [("body", text("invoice invoice invoice"))]), doc(1, [("body", text("invoice"))])],
        vec![doc(-2, [("body", text("paid"))]), doc(-1, [("body", text("invoice invoice"))])],
    ].into_iter().enumerate() {
        let mut operations = vec![put("docs", documents, None)];
        if phase == 0 { operations.insert(0, search_index("docs", "docs_body", &["body"], true)); }
        assert!(committed(&placed.transact("xtdb", operations).await));
        placed.flush("xtdb").await;
        placed.compact_all("xtdb").await;
        if phase == 0 {
            older.extend(placed.trie_catalog("xtdb").await.current_tries(&table).into_iter().map(|trie| trie.key.clone()));
        }
    }
    let pinned = placed.head("xtdb").await.snapshot;
    let catalog = pinned.trie_catalog();
    let earlier = catalog.current_tries(&table).into_iter().find(|trie| older.contains(&trie.key)).unwrap();
    let record = earlier.artefacts.iter().find(|record| record.encoding().ends_with("f14")).unwrap();
    let catalog = catalog.without_artefacts(&table, [(earlier.key.clone(), record.clone())]);
    assert!(catalog.current_tries(&table).into_iter().any(|trie| trie.artefacts.iter().any(|record| record.encoding().ends_with("f14"))));
    let mixed = Snapshot::new(Arc::new(catalog), Arc::new(pinned.table_catalog().clone()),
        Arc::new(LiveIndex::new(pinned.tx_basis(), Default::default())), pinned.lineage_keys().clone());
    let input = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![rtdb_testkit::snapshot::over_bare_snapshot(mixed)], Arc::clone(&placed.cell.buffers), rtdb_query::open_source))]), false).unwrap();
    let memory = Arc::clone(node.memory());
    let recording = Arc::new(Recording { inner: runtime.accelerator(), sizes: Default::default(), retained: Default::default() });
    let context = QueryContext::new(input, Arc::clone(&memory), Timestamp(i64::MAX / 2), "UTC", Default::default(), &cancellation).unwrap()
        .with_indexes(Arc::from([recording.clone() as Arc<dyn rtdb_query::IndexAccess>]));
    let statement = "SELECT _id, body, SEARCH_SCORE(body, 'invoice') AS score FROM docs WHERE MATCH(body, 'invoice') ORDER BY score DESC, _id LIMIT 2";
    let selected = std::thread::Builder::new()
        .name("mixed-format ranked query".into())
        .stack_size(2 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
                let prepared = rtdb_sql::prepare_in(statement, &context.catalog, &Default::default(), &memory).unwrap();
                let cursor = PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, vec![]).await.unwrap();
                rows(cursor).await
            })
        })
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(ids(selected.clone()), [-1, 1]);
    assert_eq!(selected, rows(session.query_sql(statement, vec![]).await.unwrap()).await);
    assert_eq!(*recording.retained.lock().unwrap(), [2]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_uuid_tie_break_prunes_tied_posting_windows_and_preserves_the_sql_page() {
    let options = options();
    let runtime = rtdb_search::SearchRuntime::with_tree_files(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    let placed = placed(options, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("uuid_docs", "docs_body", &["body"], true)]).await));
    let rows = (0..900u128).rev().map(|id| uuid_row(id, [("body", text("invoice"))])).collect();
    assert!(committed(&placed.transact("xtdb", vec![Op::Put { table: TableRef::new("public", "uuid_docs"), rows, if_absent: false }]).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let query = "SELECT _id, SEARCH_SCORE(body, 'invoice') AS score FROM uuid_docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-02Z' FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-02Z' WHERE MATCH(body, 'invoice') ORDER BY score DESC, _id";
    let everything = rows(session.query_sql(query, vec![]).await.unwrap()).await;
    assert_eq!(everything.len(), 900);

    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 30);
    let mut accelerator = rtdb_search::SearchAccelerator::with_runtime(runtime);
    accelerator.max_candidates = 700;
    let recording = Arc::new(Recording { inner: Arc::new(accelerator), sizes: Default::default(), retained: Default::default() });
    let catalog = rtdb_query::CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), rtdb_query::DatabaseSnapshot::new(vec![rtdb_testkit::snapshot::over_bare_snapshot(placed.head("xtdb").await.snapshot)], Arc::clone(&placed.cell.buffers), rtdb_query::open_source))]), false).unwrap();
    let context = rtdb_query::QueryContext::new(catalog, Arc::clone(&memory), Timestamp(i64::MAX / 2), "UTC",
        rtdb_query::QueryOptions::default(), &tokio_util::sync::CancellationToken::new()).unwrap()
        .with_indexes(Arc::from([Arc::clone(&recording) as Arc<dyn rtdb_query::IndexAccess>]));
    for (bounds, parameters) in [
        ("LIMIT 3 OFFSET 4", vec![]),
        ("LIMIT $1 OFFSET $2", vec![Value::I64(3), Value::I64(4)]),
    ] {
        let page = format!("{query} {bounds}");
        let prepared = rtdb_sql::prepare_in(&page, &context.catalog, &rtdb_sql::PrepareOptions::default(), &memory).unwrap();
        let cursor = rtdb_query::PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(Arc::clone(&context), parameters).await.unwrap();
        assert_eq!(rows(cursor).await, everything[4..7]);
    }
    assert_eq!(*recording.sizes.lock().unwrap(), [7, 7]);
    assert_eq!(*recording.retained.lock().unwrap(), [7, 7]);

    drop(session);
    placed.stop().await;
}

struct FrontierProbe {
    search: Arc<rtdb_search::SearchAccelerator>,
    opened: AtomicUsize,
    fallback: AtomicUsize,
}

#[async_trait]
impl IndexAccess for FrontierProbe {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::RankedText | IndexAsk::Match(MatchAsk::Candidates) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        if matches!(ask, IndexAsk::Match(MatchAsk::Candidates)) && request.scan.access.ranked().is_some() {
            self.fallback.fetch_add(1, Ordering::Relaxed);
        }
        let narrowed = self.search.narrow(request, ask).await?;
        if matches!(narrowed, Some(Narrowing::Ranked(RankedNarrowing::Source(_)))) {
            self.opened.fetch_add(1, Ordering::Relaxed);
        }
        Ok(narrowed)
    }
}

async fn partition_search(
    partitions: &[rtdb_fold_persisted::snapshot::Snapshot], storage: &Arc<rtdb_unit_store::cache::BufferPool>,
    sql: &str, accelerator: Option<Arc<dyn rtdb_query::IndexAccess>>,
) -> Vec<Vec<Value>> {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 30);
    let catalog = rtdb_query::CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(),
        rtdb_query::DatabaseSnapshot::new(partitions.to_vec().into_iter().map(rtdb_testkit::snapshot::over_bare_snapshot).collect(), Arc::clone(storage), rtdb_query::open_source),
    )]), false).unwrap();
    let context = rtdb_query::QueryContext::new(catalog, Arc::clone(&memory), Timestamp(i64::MAX / 2), "UTC",
        rtdb_query::QueryOptions::default(), &tokio_util::sync::CancellationToken::new()).unwrap();
    let context = match accelerator {
        Some(accelerator) => context.with_indexes(Arc::from([accelerator])),
        None => context,
    };
    let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &rtdb_sql::PrepareOptions::default(), &memory).unwrap();
    let cursor = rtdb_query::PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, Vec::new()).await.unwrap();
    rows(cursor).await
}

#[tokio::test]
async fn randomized_ranked_windows_over_partitions_match_exhaustive_sql() {
    let options = options();
    let placed = placed(options, services()).await;
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "late", "red"];
    let mut seed = 23u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    let mut partitions = Vec::new();
    for round in 0..4 {
        let size = 60 + next() % 120;
        let documents = (0..size).map(|id| {
            let body: Vec<_> = (0..1 + next() % 8).map(|_| words[next() % words.len()]).collect();
            doc((id + 1000 * round) as i64, [
                ("body", text(&body.join(" "))), ("bucket", Value::I64((next() % 4) as i64)), ("payload", text(&format!("doc-{round}-{id}"))),
            ])
        }).collect();
        assert!(committed(&placed.put("xtdb", "docs", documents).await));
        placed.flush("xtdb").await;
        placed.compact_all("xtdb").await;
        partitions.push(placed.head("xtdb").await.snapshot);
    }
    let frontier = Arc::new(FrontierProbe {
        search: rtdb_search::SearchRuntime::new(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager).accelerator(), opened: Default::default(), fallback: Default::default(),
    });
    for (matching, scoring) in [("invoice", "invoice overdue"), ("overdue late", "late"), ("book", "book red paid")] {
        let query = format!("SELECT _id, payload, SEARCH_SCORE(body, '{scoring}') AS score FROM docs \
            WHERE MATCH(body, '{matching}') AND bucket <> 3 ORDER BY score DESC, _id");
        let everything = partition_search(&partitions, &placed.cell.buffers, &query, None).await;
        assert!(everything.len() > 20, "{query} matched only {}", everything.len());
        for (limit, offset) in [(1, 0), (5, 3), (20, 17)] {
            let statement = format!("{query} LIMIT {limit} OFFSET {offset}");
            let ranked = partition_search(&partitions, &placed.cell.buffers, &statement, Some(frontier.clone())).await;
            assert_eq!(ranked, everything.iter().skip(offset).take(limit).cloned().collect::<Vec<_>>(), "{statement}");
            assert_eq!(frontier.opened.swap(0, Ordering::Relaxed), partitions.len(), "{statement}");
            assert_eq!(frontier.fallback.load(Ordering::Relaxed), 0, "{statement}");
        }
    }
    let query = "SELECT _id, payload, SEARCH_SCORE(body, 'invoice overdue', 200, 800, ARRAY[90, 15]) AS score
        FROM docs WHERE MATCH(body, 'invoice') AND bucket <> 3 ORDER BY score DESC, _id";
    let everything = partition_search(&partitions, &placed.cell.buffers, query, None).await;
    let page = partition_search(&partitions, &placed.cell.buffers, &format!("{query} LIMIT 5 OFFSET 3"), Some(frontier.clone())).await;
    assert_eq!(page, everything[3..8]);
    assert_eq!(frontier.opened.load(Ordering::Relaxed), partitions.len());
    assert_eq!(frontier.fallback.load(Ordering::Relaxed), 0);
    placed.stop().await;
}

/// Counts the rows a scan's MATCH took from search files rather than from the row's own value.
struct Answered { inner: Arc<dyn FileMatches>, count: Arc<std::sync::atomic::AtomicUsize> }
impl FileMatches for Answered {
    fn value(&self, page: usize, row: usize) -> Result<Option<bool>> { self.count.fetch_add(1, Ordering::Relaxed); self.inner.value(page, row) }
}
struct Answering { inner: Arc<rtdb_search::SearchAccelerator>, answered: Arc<std::sync::atomic::AtomicUsize> }
#[async_trait]
impl IndexAccess for Answering {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates | MatchAsk::Answers { .. }) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        let narrowed = self.inner.narrow(request, ask).await?;
        let Some(Narrowing::Rows(RowNarrowing::Match(answers))) = narrowed else { return Ok(narrowed); };
        let mut counted = rtdb_query_scan::MatchAnswers::default();
        for (key, matches) in answers.iter() {
            counted.insert(&rtdb_store::key::ObjectKey::new(key).unwrap(), Arc::new(Answered { inner: Arc::clone(matches), count: Arc::clone(&self.answered) }));
        }
        Ok(Some(Narrowing::Rows(RowNarrowing::Match(counted))))
    }
}
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, MatchAsk, Narrowing, RankedNarrowing, RowNarrowing, ScanRequest};
use rtdb_query_scan::FileMatches;

#[tokio::test]
async fn not_match_count_and_null_matches_return_what_the_unpushed_predicate_returns() {
    let options = options();
    let answering = Arc::new(Answering { inner: Arc::new(rtdb_search::SearchAccelerator::new(&rtdb_unit_store::artefact_io::LocalArtefactStager)), answered: Default::default() });
    let mut services = services();
    services.node.indexes = vec![answering.clone()];
    let placed = placed(options, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "late", "red"];
    let mut seed = 5u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    let mut systems = Vec::new();
    for round in 0..3 {
        for id in 0..120 {
            let body: Vec<_> = (0..1 + next() % 4).map(|_| words[next() % words.len()]).collect();
            let year = 2020 + (next() % 3) as i32;
            let from = valid(instant(year, 1, 1, 0), None);
            let operation = match next() % 7 {
                0 => Op::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: valid(instant(year, 1, 1, 0), Some(instant(year + 1, 1, 1, 0))) },
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], from),
                2 => put("docs", vec![doc(id, [("title", text("untitled"))])], from),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], from),
            };
            let result = placed.transact("xtdb", vec![operation]).await;
            if id == 0 { systems.push(result.system_time); }
        }
        if round < 2 {
            placed.flush("xtdb").await;
            placed.compact_all("xtdb").await;
        }
    }
    let all = |rows: Vec<Vec<Value>>| { let mut rows: Vec<String> = rows.into_iter().map(|row| format!("{row:?}")).collect(); rows.sort(); rows };
    let mut nonempty = 0;
    for query in ["overdue", "invoice paid", "\"late book\"", "absent"] {
        for valid in ["2020-06-01Z", "2022-06-01Z"] {
            for system in [None, Some(systems[1])] {
                let at = format!("FOR VALID_TIME AS OF TIMESTAMP '{valid}'{}", system.map_or(String::new(), |time| format!(" FOR SYSTEM_TIME AS OF TIMESTAMP '{}'", chrono::DateTime::from_timestamp_micros(time.0).unwrap().to_rfc3339())));
                for (pushed, unpushed) in [
                    (format!("SELECT _id FROM docs {at} WHERE NOT MATCH(body, '{query}')"), format!("SELECT _id FROM docs {at} WHERE NOT MATCH(body, '{query}') OR _id < -1")),
                    (format!("SELECT count(*) FROM docs {at} WHERE MATCH(body, '{query}')"), format!("SELECT count(*) FROM docs {at} WHERE MATCH(body, '{query}') OR _id < -1")),
                    (format!("SELECT count(*) FROM docs {at} WHERE NOT MATCH(body, '{query}')"), format!("SELECT count(*) FROM docs {at} WHERE NOT MATCH(body, '{query}') OR _id < -1")),
                    (format!("SELECT _id, title FROM docs {at} WHERE MATCH(body, '{query}') IS NULL"), format!("SELECT _id, title FROM docs {at} WHERE MATCH(body, '{query}') IS NULL OR _id < -1")),
                ] {
                    let expected = all(rows(session.query_sql(&unpushed, vec![]).await.unwrap()).await);
                    assert_eq!(all(rows(session.query_sql(&pushed, vec![]).await.unwrap()).await), expected, "{pushed}");
                    if expected.len() > 1 { nonempty += 1; }
                }
            }
        }
    }
    assert!(nonempty > 10, "the queries find rows to compare");
    assert!(answering.answered.load(Ordering::Relaxed) > 100, "indexed rows were answered from search files");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_index_without_history_answers_past_queries_as_scanning_does_with_no_historical_file() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], false)]).await));
    let words = ["invoice", "overdue", "paid", "book"];
    let mut systems = Vec::new();
    for round in 0..3 {
        let operations = (0..60usize).flat_map(|id| [(1, 0), (7, 1)].map(|(month, half)| {
            let body = format!("{} {}", words[(id + round + half) % 4], words[(id * 3 + round) % 4]);
            put("docs", vec![doc(id as i64, [("body", text(&body))])], valid(instant(2020 + round as i32, month, 1, 0), None))
        })).collect();
        systems.push(placed.transact("xtdb", operations).await.system_time);
        placed.flush("xtdb").await;
        placed.compact_all("xtdb").await;
    }
    let docs = TableRef::new("public", "docs");
    let catalog = placed.trie_catalog("xtdb").await;
    let tries = catalog.current_tries(&docs);
    let recorded = |trie: &&rtdb_fold_persisted::inventory::CatalogTrie| trie.artefacts.iter().any(|record| record.kind() == "search");
    assert!(tries.iter().any(|trie| trie.key.recency().is_some()), "compaction wrote history to test against");
    assert!(tries.iter().filter(|trie| trie.key.recency().is_some()).all(|trie| !recorded(trie)), "no historical trie has a search file");
    assert!(tries.iter().any(|trie| trie.key.recency().is_none() && recorded(trie)), "the current side has search files");
    for valid in ["2020-03-01Z", "2020-09-01Z", "2021-06-01Z", "2022-09-01Z"] {
        for system in [Some(systems[0]), Some(systems[1]), None] {
            let at = format!("FOR VALID_TIME AS OF TIMESTAMP '{valid}'{}", system.map_or(String::new(), |time| format!(" FOR SYSTEM_TIME AS OF TIMESTAMP '{}'", chrono::DateTime::from_timestamp_micros(time.0).unwrap().to_rfc3339())));
            for query in ["invoice", "overdue paid"] {
                let pushed = format!("SELECT _id FROM docs {at} WHERE MATCH(body, '{query}')");
                let unpushed = format!("SELECT _id FROM docs {at} WHERE MATCH(body, '{query}') OR _id < -1");
                assert_eq!(ids(rows(session.query_sql(&pushed, vec![]).await.unwrap()).await), ids(rows(session.query_sql(&unpushed, vec![]).await.unwrap()).await), "{pushed}");
            }
        }
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn resolved_document_scores_are_unmoved_by_compaction() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "late", "red"];
    let mut seed = 41u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    for round in 0..3 {
        for id in 0..60 {
            let body: Vec<_> = (0..1 + next() % 5).map(|_| words[next() % words.len()]).collect();
            let operation = match next() % 8 {
                0 => Op::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: None },
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], None),
                2 => put("docs", vec![doc(id, [("title", text("untitled"))])], None),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], None),
            };
            assert!(committed(&placed.transact("xtdb", vec![operation]).await));
        }
        if round < 2 {
            placed.flush("xtdb").await;
            if round == 0 { placed.compact_all("xtdb").await; }
        }
    }
    let scoring = rtdb_text::Query::parse("invoice overdue");
    let query = "SELECT _id, body, SEARCH_SCORE(body, 'invoice overdue') AS score FROM docs WHERE MATCH(body, 'invoice') ORDER BY _id";
    let scored = rows(session.query_sql(query, vec![]).await.unwrap()).await;
    assert!(scored.len() > 5, "{scored:?}");
    for row in &scored {
        let Value::Utf8(body) = &row[1] else { panic!("{row:?}") };
        assert_eq!(row[2], Value::F64(rtdb_text::bm25(&scoring, &rtdb_text::Analyzer::Simple.tokens(body), None)), "{row:?}");
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, scored, "the same snapshot scores the same whatever search files exist");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn same_transaction_writes_score_only_the_visible_document() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();

    let operations = vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(1, [("body", text("superseded alpha"))])], None),
        put("docs", vec![doc(1, [("body", text("visible beta beta"))])], None),
        put("docs", vec![doc(2, [("body", text("other alpha"))])], None),
    ];
    let result = placed.transact("xtdb", operations).await;
    assert!(committed(&result), "{result:?}");

    let scoring = rtdb_text::Query::parse("beta");
    let statement = "SELECT _id, SEARCH_SCORE(body, 'beta') AS score FROM docs WHERE MATCH(body, 'visible') ORDER BY score DESC LIMIT 1";
    let expected = vec![vec![
        Value::I64(1),
        Value::F64(rtdb_text::bm25(&scoring, &rtdb_text::Analyzer::Simple.tokens("visible beta beta"), None)),
    ]];

    assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, expected);
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, expected);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn packed_search_preserves_rank_across_commit_flush_correction_and_restart() {

    let settings = options();
    let statement = "SELECT _id, body, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, '\"audit report\"') ORDER BY score DESC, _id ASC LIMIT 1";
    let exhaustive = "SELECT _id, body, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, '\"audit report\"') OR _id = -99 ORDER BY score DESC, _id ASC LIMIT 1";
    let table = TableRef::new("public", "docs");
    let runtime = rtdb_search::SearchRuntime::with_search_packs(16 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    for restart in [false, true] {
        if restart { placed.restart("xtdb").await; }
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        if !restart {
            for operation in [
                search_index("docs", "docs_body", &["body"], true),
                put("docs", vec![doc(1, [("body", text("audit report report report"))]), doc(2, [("body", text("audit report"))])], None),
            ] {
                assert!(committed(&placed.transact("xtdb", vec![operation]).await));
            }
            let before = rows(session.query_sql(exhaustive, vec![]).await.unwrap()).await;
            assert_eq!(before[0][0], Value::I64(1));
            assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, before);
            let pinned = session.query_sql(statement, vec![]).await.unwrap();
            placed.flush("xtdb").await;
            assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, before);
            assert!(committed(&placed.put("xtdb", "docs", vec![doc(1, [("body", text("report no longer under audit"))])]).await));
            assert_eq!(rows(pinned).await, before);
            let corrected = rows(session.query_sql(statement, vec![]).await.unwrap()).await;
            assert_eq!(corrected[0][0], Value::I64(2));
            placed.flush("xtdb").await;
        }
        let catalog = placed.trie_catalog("xtdb").await;
        assert_eq!(catalog.current_tries(&table).into_iter().filter(|trie| trie.key.level() == 0 &&
            trie.artefacts.iter().any(|record| record.encoding().ends_with("f15"))).count(), 2);
        let expected = rows(session.query_sql(exhaustive, vec![]).await.unwrap()).await;
        assert_eq!(expected[0][0], Value::I64(2));
        assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, expected);
    }
    placed.stop().await;
}

#[tokio::test]
async fn logical_postings_survive_compaction_while_pinned_history_keeps_its_payload() {

    let settings = options();
    let ranked = "SELECT _id, body, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, '\"audit report\"') ORDER BY score DESC, _id ASC LIMIT 1";
    let oracle = "SELECT _id, body, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, '\"audit report\"') OR _id = -99 ORDER BY score DESC, _id ASC LIMIT 1";
    let point = "SELECT body FROM docs WHERE _id = 1";
    let table = TableRef::new("public", "docs");
    let runtime = rtdb_search::SearchRuntime::with_logical_search(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    for restart in [false, true] {
        if restart { placed.restart("xtdb").await; }
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        if !restart {
            for operation in [
                search_index("docs", "docs_body", &["body"], true),
                put("plain_docs", vec![doc(7, [("body", text("ordinary entity point read"))])], None),
                put("docs", vec![
                    doc(1, [("body", text("audit report report report")), ("marks", Value::I64(1))]),
                    doc(2, [("body", text("audit report"))]), doc(3, [("body", Value::I64(42))]),
                ], None),
            ] {
                assert!(committed(&placed.transact("xtdb", vec![operation]).await));
            }
            let before = rows(session.query_sql(oracle, vec![]).await.unwrap()).await;
            assert_eq!(before[0][0], Value::I64(1));
            assert_eq!(rows(session.query_sql(ranked, vec![]).await.unwrap()).await, before);
            placed.flush("xtdb").await;
            let pinned = session.query_sql(ranked, vec![]).await.unwrap();
            let old_catalog = placed.trie_catalog("xtdb").await;
            assert_eq!(old_catalog.search_runs(&table).count(), 1);
            let plain = TableRef::new("public", "plain_docs");
            let plain_tries = old_catalog.current_tries(&plain);
            assert!(!plain_tries.is_empty());
            assert!(plain_tries.iter().all(|trie| trie.artefact(rtdb_columnar::object_keys::ENTITY_HISTORY_KIND,
                &rtdb_columnar::object_keys::entity_history_id(), rtdb_columnar::object_keys::ENTITY_HISTORY_VERSION).is_some()));
            let plain_snapshot = placed.head("xtdb").await.snapshot;
            let plain_entry = plain_snapshot.table_entry(&plain).unwrap();
            let primary_meta = rtdb_store::key::ObjectKey::new(plain_entry.slug.metadata_key(&plain_tries[0].key)).unwrap();
            let store = placed.cell.buffers.object_store();
            let metadata = store.read_object(&primary_meta, ObjectRead::Whole).await.unwrap();
            placed.cell.buffers.invalidate(&primary_meta).await.unwrap();
            store.delete(&primary_meta).await.unwrap();
            assert_eq!(rows(session.query_sql("SELECT body FROM plain_docs WHERE _id = 7", vec![]).await.unwrap()).await,
                [vec![Value::Utf8("ordinary entity point read".into())]]);
            store.put(&primary_meta, metadata).await.unwrap();
            for operation in [
                put("docs", vec![doc(1, [("body", text("AUDIT—report, report REPORT")), ("marks", Value::I64(2))])], None),
                put("docs", vec![doc(1, [("body", text("corrected text")), ("marks", Value::I64(3))])], None),
            ] {
                assert!(committed(&placed.transact("xtdb", vec![operation]).await));
            }
            placed.flush("xtdb").await;
            assert_eq!(placed.trie_catalog("xtdb").await.search_runs(&table).count(), 2);
            placed.compact_all("xtdb").await;
            let merged = placed.trie_catalog("xtdb").await;
            assert_eq!(merged.search_runs(&table).count(), 1);
            assert_eq!(merged.retired_search_runs(&table).count(), 2);
            assert_eq!(merged.search_runs(&table).next().unwrap().blocks.len(), 2);
            placed.compact_all("xtdb").await;
            assert!(placed.trie_catalog("xtdb").await.search_runs(&table).eq(merged.search_runs(&table)));
            assert_eq!(rows(pinned).await, before);
            placed.flush("xtdb").await;
        }
        let catalog = placed.trie_catalog("xtdb").await;
        assert_eq!(catalog.search_runs(&table).count(), 1);
        let merged = catalog.search_runs(&table).next().unwrap();
        assert_eq!(catalog.term_directory(&table, &merged.artefact_id(), merged.definition_version()).unwrap().runs(), 1);
        let expected = rows(session.query_sql(oracle, vec![]).await.unwrap()).await;
        assert_eq!(expected[0][0], Value::I64(2));
        let reads = runtime.logical_run_reads();
        assert_eq!(rows(session.query_sql(ranked, vec![]).await.unwrap()).await, expected);
        assert!(runtime.logical_run_reads() > reads, "ranking must consume logical runs after primary compaction and recovery");
        assert_eq!(rows(session.query_sql(point, vec![]).await.unwrap()).await, vec![vec![Value::Utf8("corrected text".into())]]);
        assert_eq!(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'audit')", vec![]).await.unwrap()).await,
            vec![vec![Value::I64(2)]]);
        if restart {
            let before_erase = placed.trie_catalog("xtdb").await;
            let erase = Op::Erase { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None };
            assert!(committed(&placed.transact("xtdb", vec![erase]).await));
            placed.flush("xtdb").await;
            placed.compact_all("xtdb").await;
            let erased = placed.trie_catalog("xtdb").await;
            assert!(erased.search_runs(&table).any(|run| run.has_erases()));
            assert!(erased.retired_search_runs(&table).count() > before_erase.retired_search_runs(&table).count());
            assert!(rows(session.query_sql(ranked, vec![]).await.unwrap()).await.is_empty());
            assert!(committed(&placed.put("xtdb", "docs", vec![doc(2, [("body", text("audit report"))])]).await));
            assert_eq!(rows(session.query_sql(ranked, vec![]).await.unwrap()).await, expected);
        }
    }
    placed.stop().await;
}

#[tokio::test]
async fn native_search_rebuilds_from_the_retained_log_after_loss_of_postings_and_source_tries() {
    use rtdb_store::key::ObjectKey;
    use rtdb_value::coord::Version;

    let settings = options();
    let runtime = rtdb_search::SearchRuntime::with_logical_search(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for document in [doc(1, [("body", text("audit report report"))]), doc(2, [("body", text("audit report"))])] {
        assert!(committed(&placed.put("xtdb", "docs", vec![document]).await));
        placed.flush("xtdb").await;
    }
    let table = TableRef::new("public", "docs");
    assert_eq!(placed.trie_catalog("xtdb").await.search_runs(&table).flat_map(|run| run.sources()).count(), 2);
    placed.compact_all("xtdb").await;
    let snapshot = placed.head("xtdb").await.snapshot;
    let entry = snapshot.table_entry(&table).unwrap();
    let removed = snapshot.trie_catalog().l0_source(&table, Version(0), Version(u64::MAX))
        .map(|trie| {
            assert!(matches!(trie.state, rtdb_fold_persisted::inventory::TrieState::Garbage { .. }));
            trie.key.clone()
        }).collect::<Vec<_>>();
    assert!(!removed.is_empty());
    let runs = snapshot.trie_catalog().search_runs(&table).collect::<Vec<_>>();
    assert!(!runs.is_empty());
    for trie in &removed {
        assert!(runs.iter().any(|run| run.sources().any(|source| source == trie.through())));
        for path in [entry.slug.data_key(trie), entry.slug.metadata_key(trie)] {
            let key = ObjectKey::new(path).unwrap();
            placed.cell.buffers.invalidate(&key).await.unwrap();
            placed.cell.buffers.object_store().delete(&key).await.unwrap();
        }
    }
    for run in runs {
        let key = ObjectKey::new(run.object_key().unwrap()).unwrap();
        placed.cell.buffers.object_store().head(&key).await.unwrap();
        placed.cell.buffers.invalidate(&key).await.unwrap();
        placed.cell.buffers.object_store().delete(&key).await.unwrap();
    }
    drop(snapshot);
    let ranked = "SELECT _id FROM docs WHERE MATCH(body, '\"audit report\"') ORDER BY SEARCH_SCORE(body, 'report') DESC, _id ASC LIMIT 1";
    assert_eq!(ids(rows(session.query_sql(ranked, vec![]).await.unwrap()).await), [1]);
    placed.compact_all("xtdb").await;
    let catalog = placed.trie_catalog("xtdb").await;
    for trie in &removed {
        let through = i64::try_from(trie.through().0).unwrap();
        assert!(catalog.search_runs(&table).any(|run| run.source_receipt.as_ref().is_some_and(|receipt|
            receipt.checkpoint_boundary() == -1 && receipt.blocks.contains(&through))));
    }
    let reads = runtime.logical_run_reads();
    assert_eq!(ids(rows(session.query_sql(ranked, vec![]).await.unwrap()).await), [1]);
    assert!(runtime.logical_run_reads() > reads);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_same_commit_reinsert_keeps_only_the_post_erase_search_revision() {
    let settings = options();
    let runtime = rtdb_search::SearchRuntime::with_logical_search(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    assert!(committed(&placed.transact("xtdb", vec![
        put("docs", vec![doc(1, [("body", text("oldrevision"))])], None),
        Op::Erase { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(1)], permit_digest: None },
        put("docs", vec![doc(1, [("body", text("newrevision"))])], None),
    ]).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let table = TableRef::new("public", "docs");
    let catalog = placed.trie_catalog("xtdb").await;
    let run = catalog.search_runs(&table).next().unwrap();
    assert!(run.has_erases());
    assert_eq!(run.source_rows(), 3);
    let root = catalog.term_directory(&table, &run.artefact_id(), run.definition_version()).unwrap()
        .page_root().unwrap().unwrap();
    let reads = runtime.logical_run_reads();
    assert!(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'oldrevision')", vec![]).await.unwrap()).await.is_empty());
    assert_eq!(runtime.logical_run_reads(), reads);
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'newrevision')", vec![]).await.unwrap()).await), [1]);
    assert!(runtime.logical_run_reads() > reads);
    let reads = runtime.logical_run_reads();
    let point = "SELECT _id FROM docs WHERE _id = 1 AND MATCH(body, 'newrevision') ORDER BY SEARCH_SCORE(body, 'newrevision') DESC LIMIT 1";
    assert_eq!(ids(rows(session.query_sql(point, vec![]).await.unwrap()).await), [1]);
    assert_eq!(runtime.logical_run_reads(), reads);
    let slug = placed.head("xtdb").await.snapshot.table_entry(&table).unwrap().slug.clone();
    let page = rtdb_store::key::ObjectKey::new(rtdb_format::cow_page::page_key(
        &rtdb_format::term_directory::page_prefix(&slug), root.digest)).unwrap();
    placed.cell.buffers.invalidate(&page).await.unwrap();
    placed.cell.buffers.object_store().delete(&page).await.unwrap();
    placed.cell.buffers.object_store().put(&page, bytes::Bytes::from_static(b"corrupt")).await.unwrap();
    let gaps = runtime.serving_gaps();
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'newrevision')", vec![]).await.unwrap()).await), [1]);
    assert!(runtime.serving_gaps() > gaps);
    drop(session);
    placed.stop().await;
}

#[test]
fn a_missing_logical_run_becomes_gap_work_while_healthy_runs_keep_ranking() {
    std::thread::Builder::new().stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).spawn(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_missing_logical_run_repair());
    }).unwrap().join().unwrap();
}

async fn check_missing_logical_run_repair() {

    let settings = options();
    let runtime = rtdb_search::SearchRuntime::with_logical_search(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let table = TableRef::new("public", "docs");
    assert!(committed(&placed.transact("xtdb", vec![
        search_index("docs", "docs_body", &["body"], true),
        search_index("uuid_docs", "uuid_docs_body", &["body"], true),
    ]).await));
    let mut partitions = Vec::new();
    for (batch, uuid_ids) in [
        (vec![(1, "audit report report"), (2, "audit memo"), (3, "report")], [1, 4]),
        (vec![(5, "audit report"), (2, "audit report memo")], [2, 3]),
        (vec![(4, "audit report report report")], [5, 6]),
    ] {
        let writes = vec![
            put("docs", batch.into_iter().map(|(id, body)| doc(id, [("body", text(body))])).collect(), None),
            Op::Put { table: TableRef::new("public", "uuid_docs"), rows: uuid_ids.map(|id| uuid_row(id, [("body", text("audit report"))])).to_vec(), if_absent: false },
        ];
        assert!(committed(&placed.transact("xtdb", writes).await));
        placed.flush("xtdb").await;
        partitions.push(placed.head("xtdb").await.snapshot);
    }
    placed.compact_all("xtdb").await;
    let catalog = placed.trie_catalog("xtdb").await;
    let mut runs: Vec<_> = catalog.search_runs(&table).cloned().collect();
    runs.sort_unstable_by_key(|run| std::cmp::Reverse(run.blocks.len()));
    assert_eq!(runs.len(), 2);
    let missing = rtdb_store::key::ObjectKey::new(runs[0].object_key().unwrap()).unwrap();
    placed.cell.buffers.invalidate(&missing).await.unwrap();
    placed.cell.buffers.object_store().delete(&missing).await.unwrap();

    let uuid_table = TableRef::new("public", "uuid_docs");
    let missing_uuid = catalog.search_runs(&uuid_table).next().unwrap().object_key().unwrap();
    let missing_uuid = rtdb_store::key::ObjectKey::new(missing_uuid).unwrap();
    placed.cell.buffers.invalidate(&missing_uuid).await.unwrap();
    placed.cell.buffers.object_store().delete(&missing_uuid).await.unwrap();

    assert!(committed(&placed.transact("xtdb", vec![
        put("docs", vec![doc(-1, [("body", text("audit report")), ("payload", text("live"))])], None),
        Op::Put { table: TableRef::new("public", "uuid_docs"), rows: vec![uuid_row(0, [("body", text("audit report")), ("payload", text("live"))])], if_absent: false },
    ]).await));
    partitions.push(placed.head("xtdb").await.snapshot);
    let frontier = Arc::new(FrontierProbe { search: runtime.accelerator(), opened: Default::default(), fallback: Default::default() });
    for table_name in ["docs", "uuid_docs"] {
        let query = format!("SELECT _id, body, payload, SEARCH_SCORE(body, 'absent') AS score FROM {table_name} \
            WHERE MATCH(body, 'audit report') ORDER BY score DESC, _id");
        let everything = partition_search(&partitions, &placed.cell.buffers, &query, None).await;
        assert!(everything.len() > 4, "{query}");
        for (limit, offset) in [(2, 0), (3, 2)] {
            let statement = format!("{query} LIMIT {limit} OFFSET {offset}");
            let ranked = partition_search(&partitions, &placed.cell.buffers, &statement, Some(frontier.clone())).await;
            assert_eq!(ranked, everything.iter().skip(offset).take(limit).cloned().collect::<Vec<_>>(), "{statement}");
            assert_eq!(frontier.opened.swap(0, Ordering::Relaxed), partitions.len(), "{statement}");
            assert_eq!(frontier.fallback.load(Ordering::Relaxed), 0, "{statement}");
        }
    }

    let explicit = "SELECT _id, body FROM docs WHERE _id = 1 AND MATCH(body, 'audit report') \
        ORDER BY SEARCH_SCORE(body, 'report') DESC LIMIT 2";
    let reads = runtime.logical_run_reads();
    let expected = partition_search(&partitions, &placed.cell.buffers, explicit, None).await;
    assert_eq!(partition_search(&partitions, &placed.cell.buffers, explicit, Some(frontier.clone())).await, expected);
    assert_eq!(frontier.opened.load(Ordering::Relaxed), partitions.len());
    assert_eq!(frontier.fallback.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.logical_run_reads(), reads);

    let queries = [
        ("SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, 'audit report') ORDER BY score DESC, _id ASC LIMIT 2",
         "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs WHERE MATCH(body, 'audit report') OR _id = -99 ORDER BY score DESC, _id ASC LIMIT 2"),
        ("SELECT _id FROM docs WHERE MATCH(body, 'audit report') ORDER BY _id",
         "SELECT _id FROM docs WHERE MATCH(body, 'audit report') OR _id = -99 ORDER BY _id"),
    ];
    for (accelerated, oracle) in queries {
        let reads = runtime.logical_run_reads();
        let expected = rows(session.query_sql(oracle, vec![]).await.unwrap()).await;
        assert!(!expected.is_empty());
        assert_eq!(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await, expected, "{accelerated}");
        assert!(runtime.logical_run_reads() > reads, "the healthy run still serves {accelerated}");
    }

    placed.compact_all("xtdb").await;
    let repaired = placed.trie_catalog("xtdb").await;
    let active: Vec<_> = repaired.search_runs(&table).map(|run| (run.blocks.clone(), run.object_key().unwrap())).collect();
    let replacement = repaired.search_runs(&table).find(|run| runs[0].blocks.iter().all(|block| run.blocks.contains(block)))
        .unwrap_or_else(|| panic!("the damaged extent is covered again: {active:?}"));
    assert_ne!(replacement.object_key().unwrap(), runs[0].object_key().unwrap());
    let directory = repaired.term_directory(&table, &replacement.artefact_id(), replacement.definition_version()).unwrap();
    assert_eq!(directory.runs(), active.len() as i64);
    assert!(placed.cell.buffers.object_store().head(&rtdb_store::key::ObjectKey::new(replacement.object_key().unwrap()).unwrap()).await.is_ok());
    for (accelerated, oracle) in queries {
        assert_eq!(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await, rows(session.query_sql(oracle, vec![]).await.unwrap()).await);
    }
    drop(session);
    placed.stop().await;
}

struct NarrowingProbe { search: Arc<rtdb_search::SearchAccelerator>, narrowed: AtomicUsize, declined: AtomicUsize }

#[async_trait]
impl IndexAccess for NarrowingProbe {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Match(MatchAsk::Candidates) => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        let narrowed = self.search.narrow(request, ask).await?;
        let counter = if narrowed.is_some() { &self.narrowed } else { &self.declined };
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(narrowed)
    }
}

#[tokio::test]
async fn gap_nomination_charges_only_uncovered_directory_rows() {

    let settings = options();
    let runtime = rtdb_search::SearchRuntime::with_logical_search(64 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
    let mut services = services();
    services.artefacts = vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)];
    services.node.indexes = vec![runtime.accelerator()];
    let placed = placed(settings, services).await;
    assert!(committed(&placed.transact("xtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let filler = (0..300).map(|id| doc(id, [("body", text("filler text"))])).collect();
    assert!(committed(&placed.put("xtdb", "docs", filler).await));
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert!(committed(&placed.put("xtdb", "docs", vec![doc(1000, [("body", text("audit"))])]).await));
    placed.flush("xtdb").await;

    let mut search = rtdb_search::SearchAccelerator::with_runtime(Arc::clone(&runtime));
    search.max_candidates = 4;
    let probe = Arc::new(NarrowingProbe { search: Arc::new(search), narrowed: Default::default(), declined: Default::default() });
    let query = "SELECT _id FROM docs WHERE MATCH(body, 'audit')";
    let partitions = [placed.head("xtdb").await.snapshot];
    assert_eq!(partition_search(&partitions, &placed.cell.buffers, query, Some(probe.clone())).await, vec![vec![Value::I64(1000)]]);
    assert_eq!((probe.narrowed.load(Ordering::Relaxed), probe.declined.load(Ordering::Relaxed)), (1, 0),
        "three hundred covered rows stay outside a budget of four candidates");
    placed.stop().await;
}
