#![recursion_limit = "256"]
use rtdb_store::ObjectRead;
use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_fold_persisted::index::{FileSection, file_section};
use rtdb_session::node_runtime::{NodeOptions, NodeServices};
use rtdb_session::session::AutonomousTxOptions;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx_contract::values::TxOp;
use rtdb_schema_vocab::index_declaration::KindId;
use rtdb_tx::transact::{CatalogEffect, Cell, Declaration, Effects, Row, RowEffect};
use rtdb_tx_contract::{receipt::Receipt, valid_time::ValidTime};
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}};

#[path = "support/placed.rs"]
mod placed;
use placed::{Placed, TestClock};
#[path = "fixtures/authz.rs"]
mod authz;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn services() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}
fn options() -> NodeOptions { Placed::options() }

async fn placed(options: NodeOptions, services: NodeServices) -> Placed {
    let clock = TestClock::starting_at(1_000_000);
    Placed::start_with(options, Placed::services(clock.clone(), services), clock).await
}

fn search_section(
    head: &rtdb_fold_persisted::HeadState, table: &TableRef, name: &str,
) -> rtdb_index::section::SectionKey {
    let definition = head.meta.definition_at(table, head.cut().system_time).unwrap();
    let declaration = definition.side_indexes.get(name).unwrap();
    rtdb_fold_persisted::index::sql::targets(declaration, definition.generation).unwrap()[0].key.clone()
}

#[tokio::test]
async fn a_database_without_side_index_plugins_builds_entity_history() {
    let mut services = services();
    services.side_indexes = Arc::new(rtdb_query::SideIndexes::empty());
    let placed = placed(options(), services).await;
    let table = TableRef::new("public", "docs");
    assert!(committed(&placed.transact("rtdb", vec![
        put("docs", vec![doc(1, [("body", text("primary event"))])], None),
    ]).await));
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let catalog = placed.trie_catalog("rtdb", &table).await;
    let tries = catalog.current_tries(&table);
    assert!(!tries.is_empty());
    assert!(tries.iter().all(|trie| trie.intrinsic_artefact(
        rtdb_catalog::derived::entity_history::DESCRIPTOR,
    ).is_some()));
    placed.stop().await;
}
async fn rows(mut cursor: QueryCursor) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.as_record_batch().schema();
        for row in 0..batch.as_record_batch().num_rows() {
            rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.as_record_batch().column(column).as_ref(), row).unwrap()).collect());
        }
    }
    rows
}
fn sql(statement: &str) -> TxOp { TxOp::sql(statement.into(), None) }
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
fn put(table: &str, documents: Vec<StructFields<Value>>, valid: Option<ValidTime>) -> Effects {
    RowEffect::Put { table: TableRef::new("public", table), rows: documents.into_iter().map(|document| placed::row(document, valid)).collect(), if_absent: false }.into()
}
/// Declares the search index `name` over `columns` of `public.<table>`, analysed `simple`.
fn search_index(table: &str, name: &str, columns: &[&str], history: bool) -> Effects {
    let spec = rtdb_text::spec::SearchSpec {
        analyzer: rtdb_text::Analyzer::Simple,
        history,
    }
    .encode();
    CatalogEffect::Declare {
        table: TableRef::new("public", table),
        change: Declaration::SideIndex(rtdb_tx::transact::SideIndexDeclaration {
            name: name.into(),
            kind: KindId::literal("search"),
            columns: columns.iter().map(|column| column.to_string()).collect(),
            partition_columns: Vec::new(),
            spec,
        }),
    }
    .into()
}

#[tokio::test]
async fn match_selects_the_version_visible_at_the_queried_valid_time() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    for (document, from) in [
        (doc(1, [("body", text("The invoice is OVERDUE"))]), instant(2024, 1, 1, 0)),
        (doc(2, [("body", text("An overdue library book"))]), instant(2024, 1, 1, 0)),
        (doc(3, [("body", Value::I64(42))]), instant(2024, 1, 1, 0)),
        (doc(1, [("body", text("The invoice is paid"))]), instant(2024, 6, 1, 0)),
    ] {
        assert!(committed(&placed.put_valid("rtdb", "docs", vec![document], valid(from, None)).await));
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
async fn search_index_definitions_are_catalog_declarations_in_xt_indexes() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", authz::catalog_principal(node.memory()).await).unwrap();
    let created = session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_text ON docs (title, body)").into()], AutonomousTxOptions::default()).await.unwrap();
    assert!(created.committed());
    let definitions = "SELECT \"table\", name, kind, columns, generation FROM xt.indexes WHERE kind = 'search'";
    assert_eq!(rows(session.query_sql(definitions, vec![]).await.unwrap()).await, [vec![
        Value::Utf8("public/docs".into()),
        Value::Utf8("docs_text".into()),
        Value::Utf8("search".into()),
        Value::list(vec![Value::Utf8("title".into()), Value::Utf8("body".into())]),
        Value::I64(created.tx_key().tx_id.0),
    ]]);
    let generation = rows(session.query_sql("SELECT generation FROM xt.indexes WHERE name = 'docs_text'", vec![]).await.unwrap()).await;
    assert_eq!(generation, [vec![Value::I64(created.tx_key().tx_id.0)]], "the generation is the defining transaction");
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX IF NOT EXISTS docs_text ON docs (body) WITH (history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    assert_eq!(rows(session.query_sql("SELECT generation FROM xt.indexes WHERE name = 'docs_text'", vec![]).await.unwrap()).await, generation);
    assert!(session.state_mut().execute_tx(vec![sql("DROP SEARCH INDEX docs_text").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    assert!(rows(session.query_sql(definitions, vec![]).await.unwrap()).await.is_empty());
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_now ON docs (body) WITH (history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    let now_rows = rows(session.query_sql("SELECT name, options FROM xt.indexes WHERE name = 'docs_now'", vec![]).await.unwrap()).await;
    assert_eq!(now_rows.len(), 1);
    assert_eq!(now_rows[0][0], Value::Utf8("docs_now".into()));
    assert_eq!(now_rows[0][1], Value::Map {
        entries: vec![
            (Value::Utf8("analyzer".into()), Value::Utf8("simple".into())),
            (Value::Utf8("history".into()), Value::Utf8("false".into())),
        ],
        sorted: false,
    });
    assert!(session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX docs_stemmed ON docs (body) WITH (analyzer = 'english_stop', history = false)").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    let stemmed = rows(session.query_sql("SELECT name, options FROM xt.indexes WHERE name = 'docs_stemmed'", vec![]).await.unwrap()).await;
    assert_eq!(stemmed.len(), 1);
    assert_eq!(stemmed[0][0], Value::Utf8("docs_stemmed".into()));
    assert_eq!(stemmed[0][1], Value::Map {
        entries: vec![
            (Value::Utf8("analyzer".into()), Value::Utf8("english_stop".into())),
            (Value::Utf8("history".into()), Value::Utf8("false".into())),
        ],
        sorted: false,
    });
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
async fn search_index_creation_refuses_reserved_schemas() {
    let node = placed(options(), services()).await;
    let mut session = node.node.session("rtdb", placed::principal().await).unwrap();
    for sql_text in [
        "CREATE SEARCH INDEX reserved ON information_schema.columns (column_name)",
        "CREATE SEARCH INDEX reserved ON pg_catalog.pg_class (relname)",
    ] {
        let error = match session.state_mut().execute_tx(vec![sql(sql_text).into()], AutonomousTxOptions::default()).await {
            Ok(result) => result.error().expect("reserved schema must abort").clone(),
            Err(error) => error,
        };
        assert_eq!(error.code, rtdb_resolve::errors::FORBIDDEN_TABLE);
    }
    drop(session);
    node.stop().await;
}

#[tokio::test]
async fn the_lane_records_a_signed_section_on_every_settled_search_trie() {
    let options = options();
    let placed = placed(options, services()).await;
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..20 {
        let body = format!("document number {id} about {}", if id % 2 == 0 { "invoices" } else { "books" });
        assert!(committed(&placed.put("rtdb", "docs", vec![doc(id, [("body", text(&body))])]).await));
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let key = search_section(&head, &docs, "docs_body");
    let settled: Vec<_> = head.snapshot().trie_catalog().current_tries(&docs).into_iter().filter(|trie| trie.key.level() > 0).collect();
    assert!(!settled.is_empty(), "compaction produced no settled trie");
    for trie in settled {
        assert!(matches!(file_section(trie, &key), FileSection::Advertised(_)), "{}", trie.key);
    }
    placed.compact_all("rtdb").await;
    placed.stop().await;
}

#[tokio::test]
async fn accelerated_match_returns_what_the_unaccelerated_predicate_returns_at_every_basis() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "library", "red", "blue", "green", "late", "early", "lost", "found", "open", "closed", "spare", "sharp"];
    let mut systems = Vec::new();
    let mut seed = 7u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    for round in 0..4 {
        for id in 0..150 {
            let body: Vec<_> = (0..2).map(|_| words[next() % words.len()]).collect();
            let year = 2020 + (next() % 4) as i32;
            let operation = match next() % 6 {
                0 => RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: valid(instant(year, 1, 1, 0), Some(instant(year + 1, 1, 1, 0))) }.into(),
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], valid(instant(year, 1, 1, 0), None)),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], valid(instant(year, 1, 1, 0), Some(instant(year + 1, 6, 1, 0)))),
            };
            let result = placed.transact("rtdb", vec![operation]).await;
            if id == 0 { systems.push(result.system_time); }
            // Two blocks a round make four full level-1 tries by the second, which compact into level-2 tries, each with its own signed section.
            if id == 74 && round < 3 {
                placed.flush("rtdb").await;
            }
        }
        if round < 3 {
            placed.flush("rtdb").await;
            placed.compact_all("rtdb").await;
            if round < 2 { placed.compact_all("rtdb").await; }
        }
    }
    let ids = |rows: Vec<Vec<Value>>| { let mut ids: Vec<_> = rows.into_iter().map(|row| row[0].clone()).map(|value| match value { Value::I64(id) => id, other => panic!("{other:?}") }).collect(); ids.sort_unstable(); ids };
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let key = search_section(&head, &docs, "docs_body");
    let tries = head.snapshot().trie_catalog().current_tries(&docs);
    assert!(tries.iter().any(|trie| trie.key.level() > 0));
    let mut charged = std::collections::BTreeSet::new();
    for trie in tries {
        let FileSection::Advertised(mut runs) = file_section(trie, &key) else {
            panic!("{} has no search section", trie.key);
        };
        let object = runs.next().unwrap();
        assert!(charged.insert(object.key.clone()));
        let observed = placed.cell.buffers.object_store().head_fresh(&object.key).await.unwrap();
        assert_eq!(object.expected.and_then(|expected| expected.length), Some(observed.size));
        assert!(trie.derived_files().iter().all(|(record, _)| record.kind() != "search"));
    }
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
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn search_scores_share_the_admitted_corpus_across_ordered_and_residual_plans() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    let writes = vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(100, [("body", text("common rare words"))])], None),
        put("docs", vec![doc(101, [("body", text("common common words"))])], None),
    ];
    assert!(committed(&placed.transact("rtdb", writes).await));
    let statement = |predicate: &str| format!("SELECT _id, SEARCH_SCORE(body, 'common rare') AS score FROM docs WHERE {predicate} ORDER BY score DESC, _id LIMIT 2");
    let indexed = statement("MATCH(body, 'common')");
    let expected = rows(session.query_sql(&indexed, vec![]).await.unwrap()).await;
    assert_eq!(expected, [(100, "common rare words"), (101, "common common words")].map(|(id, body)| {
        vec![Value::I64(id), Value::F64(corpus_score("common rare", body, 2, 6, [("common", 2), ("rare", 1)]))]
    }));

    let unselected = (0..40).map(|id| doc(id, [("body", text("rare words"))])).collect();
    assert!(committed(&placed.put("rtdb", "docs", unselected).await));
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let residual = statement("MATCH(body, 'common') OR _id = -1").replace("ORDER BY score ", "ORDER BY score + 0.0 ");
    let ranked = rows(session.query_sql(&indexed, vec![]).await.unwrap()).await;
    assert_eq!(rows(session.query_sql(&residual, vec![]).await.unwrap()).await, ranked);
    assert_eq!(ranked, [(101, "common common words"), (100, "common rare words")].map(|(id, body)| {
        vec![Value::I64(id), Value::F64(corpus_score("common rare", body, 42, 86, [("common", 2), ("rare", 41)]))]
    }));
    assert!(session.state_mut().execute_tx(
        vec![sql("DROP SEARCH INDEX docs_body").into()], AutonomousTxOptions::default(),
    ).await.unwrap().committed());
    assert!(session.query_sql(&indexed, vec![]).await.is_err());
    drop(session);
    placed.stop().await;
}

fn corpus_score<const N: usize>(query: &str, body: &str, documents: u64, tokens: u64, frequencies: [(&str, u64); N]) -> f64 {
    let corpus = rtdb_text::score::stability::TextStatistics {
        documents: i128::from(documents),
        length: i128::from(tokens),
        frequencies: frequencies.iter().map(|&(_, count)| i128::from(count)).collect(),
    };
    rtdb_text::score::Scorer::new(
        rtdb_text::query::Query::parse(query).unwrap(), frequencies.map(|(term, _)| term.to_owned()), &corpus,
    ).bm25_text(body)
}

#[tokio::test]
async fn sql_text_keeps_its_epoch_inside_the_drift_box_and_falls_back_at_a_valid_boundary() {
    let placed = placed(options(), services()).await;
    placed.clock.hold(true);
    placed.cell.set_keeper_interval(999_999, 1_000_000);
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let first = placed.transact("rtdb", vec![
        search_index("docs", "docs_body", &["body"], false),
        put("docs", (0..128).map(|id| doc(id, [("body", text("alpha"))])).collect(), None),
    ]).await;
    assert!(committed(&first));
    let future = Timestamp(first.system_time.0 + 1_000_000);
    let second = placed.transact("rtdb", vec![
        put("docs", vec![doc(128, [("body", text("alpha"))])], None),
        put("docs", vec![doc(129, [("body", text("beta"))])], valid(future, None)),
    ]).await;
    assert!(committed(&second));
    placed.clock.set(second.system_time.0);
    let statement = "SELECT SEARCH_SCORE(body, 'alpha') AS score FROM docs WHERE _id = 0 ORDER BY score DESC LIMIT 1";
    let cursor = session.query_sql(statement, vec![]).await.unwrap();
    assert_eq!(cursor.text_statistics_footprint(), Some(rtdb_query::TextStatisticsFootprint::default()));
    assert_eq!(rows(cursor).await, [vec![Value::F64(corpus_score("alpha", "alpha", 128, 128, [("alpha", 129)]))]]);

    placed.clock.set(future.0);
    let cursor = session.query_sql(statement, vec![]).await.unwrap();
    assert_eq!(cursor.text_statistics_footprint(), Some(rtdb_query::TextStatisticsFootprint {
        exact_statistics: true, text_statistics_partition_limit: false,
    }));
    assert_eq!(rows(cursor).await, [vec![Value::F64(corpus_score("alpha", "alpha", 130, 130, [("alpha", 129)]))]]);

    placed.cell.set_keeper_interval(future.0 - 1, future.0);
    let third = placed.put("rtdb", "docs", vec![doc(130, [("body", text("alpha"))])]).await;
    assert!(committed(&third));
    placed.clock.set(third.system_time.0);
    let cursor = session.query_sql(statement, vec![]).await.unwrap();
    assert_eq!(cursor.text_statistics_footprint(), Some(rtdb_query::TextStatisticsFootprint::default()));
    assert_eq!(rows(cursor).await, [vec![Value::F64(corpus_score("alpha", "alpha", 131, 131, [("alpha", 130)]))]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn compaction_publishes_each_trie_with_its_signed_search_section() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..20 {
        assert!(committed(&placed.put("rtdb", "docs", vec![doc(id, [("body", text(if id % 2 == 0 { "note overdue" } else { "note paid" }))])]).await));
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let key = search_section(&head, &docs, "docs_body");
    let settled: Vec<_> = head.snapshot().trie_catalog().current_tries(&docs).into_iter().filter(|trie| trie.key.level() > 0).collect();
    assert!(!settled.is_empty());
    let store = placed.cell.buffers.object_store();
    for trie in settled {
        let FileSection::Advertised(objects) = file_section(trie, &key) else {
            panic!("{} has no search section", trie.key);
        };
        for object in objects {
            assert!(store.head(&object.key).await.is_ok(), "{}", object.key);
        }
    }
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'overdue')", vec![]).await.unwrap()).await), (0..20).step_by(2).collect::<Vec<_>>());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_missing_signed_search_section_is_repaired_inside_the_capture() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..10 {
        assert!(committed(&placed.put("rtdb", "docs", vec![doc(id, [("body", text(if id % 2 == 0 { "note overdue" } else { "note paid" }))])]).await));
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let section = search_section(&head, &docs, "docs_body");
    let tries = head.snapshot().trie_catalog().current_tries(&docs);
    let key = tries.iter().find_map(|trie| match file_section(trie, &section) {
        FileSection::Advertised(mut runs) => runs.next(),
        FileSection::Predates | FileSection::Missing => None,
    }).unwrap().key.clone();
    placed.cell.lose_units(&std::collections::BTreeSet::from([key])).await;
    let query = "SELECT _id FROM docs WHERE MATCH(body, 'overdue')";
    assert_eq!(ids(rows(session.query_sql(query, vec![]).await.unwrap()).await), [0, 2, 4, 6, 8]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_dropped_index_leaves_no_active_search_declaration() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    for id in 0..10 {
        assert!(committed(&placed.put("rtdb", "docs", vec![doc(id, [("body", text(&format!("note {id}")))])]).await));
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let section = search_section(&head, &docs, "docs_body");
    assert!(head.snapshot().trie_catalog().current_tries(&docs).iter()
        .any(|trie| matches!(file_section(trie, &section), FileSection::Advertised(_))));
    assert!(session.state_mut().execute_tx(vec![sql("DROP SEARCH INDEX docs_body").into()], AutonomousTxOptions::default()).await.unwrap().committed());
    placed.compact_all("rtdb").await;
    let head = placed.head("rtdb").await;
    assert!(!head.meta.definition_at(&docs, head.cut().system_time).unwrap().side_indexes.contains_key("docs_body"));
    assert_eq!(ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'note')", vec![]).await.unwrap()).await), (0..10).collect::<Vec<_>>());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn live_rows_written_between_queries_are_found_as_the_live_index_grows() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let accelerated = "SELECT _id FROM docs WHERE MATCH(body, 'overdue')";
    let oracle = "SELECT _id FROM docs WHERE MATCH(body, 'overdue') OR _id < -1";
    let mut expected = Vec::new();
    for id in 0..6 {
        let body = if id % 2 == 0 { "an overdue note" } else { "a paid note" };
        assert!(committed(&placed.put("rtdb", "docs", vec![doc(id, [("body", text(body))])]).await));
        if id % 2 == 0 { expected.push(id); }
        assert_eq!(ids(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await), expected, "after row {id}");
        assert_eq!(ids(rows(session.query_sql(oracle, vec![]).await.unwrap()).await), expected);
    }
    assert!(committed(&placed.put("rtdb", "docs", vec![doc(0, [("body", text("now paid"))])]).await));
    assert_eq!(ids(rows(session.query_sql(accelerated, vec![]).await.unwrap()).await), [2, 4], "a later version that no longer matches hides the earlier one");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn signed_match_and_scores_fit_the_admitted_query_budget() {
    let mut options = options();
    options.execution_memory_bytes = 16 << 20;
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    assert!(committed(&placed.put("rtdb", "docs", vec![doc(1, [("body", text("invoice overdue"))]), doc(2, [("body", text("paid"))])]).await));
    placed.flush("rtdb").await;
    let actual = ids(rows(session.query_sql("SELECT _id FROM docs WHERE MATCH(body, 'invoice')", vec![]).await.unwrap()).await);
    assert_eq!(actual, [1]);
    let score = corpus_score("invoice", "invoice overdue", 2, 3, [("invoice", 1)]);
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
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));

    let mut entities: Vec<i64> = (0..24).collect();
    let iids = rtdb_keys::memory::lineage_keys().table(&rtdb_storage_encoding::id::TableRef::new("public", "docs"));
    entities.sort_by_key(|id| iids.of(&rtdb_storage_encoding::id::EntityId::Integer(*id)));
    let operations = entities.iter().enumerate().map(|(offset, id)| {
        let end = instant(1970, 1, 5, if offset % 2 == 1 { 1 } else { 12 });
        put("docs", vec![doc(*id, [("body", text("invoice"))])], valid(instant(1970, 1, 1, 0), Some(end)))
    }).collect::<Vec<_>>();
    assert!(committed(&placed.transact("rtdb", operations).await));
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;

    let query = "SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-05T00:00:00Z' WHERE MATCH(body, 'invoice')";
    assert_eq!(ids(rows(session.query_sql(query, vec![]).await.unwrap()).await), (0..24).collect::<Vec<_>>());
    let scored = "SELECT _id, SEARCH_SCORE(body, 'invoice') AS score FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-05T00:00:00Z' WHERE MATCH(body, 'invoice') ORDER BY score DESC, _id LIMIT 1";
    let score = corpus_score("invoice", "invoice", 24, 24, [("invoice", 24)]);
    assert_eq!(rows(session.query_sql(scored, vec![]).await.unwrap()).await, [vec![Value::I64(0), Value::F64(score)]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_ranked_cutoff_counts_only_rows_that_pass_every_match() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    let operations = vec![
        search_index("docs", "docs_headline", &["headline"], true),
        put("docs", vec![doc(1, [("headline", text("invoice priority")), ("status", text("unpaid"))])], None),
        put("docs", vec![doc(2, [("headline", text("invoice standard")), ("status", text("paid"))])], None),
    ];
    for operation in operations {
        assert!(committed(&placed.transact("rtdb", vec![operation]).await));
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let sql = "SELECT _id FROM docs WHERE MATCH(headline, 'invoice') AND MATCH(status, 'paid') ORDER BY SEARCH_SCORE(headline, 'priority') DESC, _id";
    let all = ids(rows(session.query_sql(sql, vec![]).await.unwrap()).await);
    let top = ids(rows(session.query_sql(&format!("{sql} LIMIT 1"), vec![]).await.unwrap()).await);
    assert_eq!(all, [2]);
    assert_eq!(top, all);
    let long = format!("priority {}", "invoice ".repeat(40));
    let short = format!("priority {}", "invoice ".repeat(39));
    let tied = put("docs", vec![
        doc(3, [("headline", text(&long)), ("status", text("paid"))]),
        doc(4, [("headline", text(&short)), ("status", text("paid"))]),
        doc(5, [("headline", text("priority priority")), ("status", text("unpaid"))]),
    ], None);
    assert!(committed(&placed.transact("rtdb", vec![tied]).await));
    let query = r#"SELECT _id FROM docs WHERE MATCH(headline, '"invoice invoice"') AND MATCH(status, 'paid')
        ORDER BY SEARCH_SCORE(headline, 'priority') DESC, _id"#;
    let first = format!("{query} LIMIT 1");
    assert_eq!(ids(rows(session.query_sql(&first, vec![]).await.unwrap()).await), [3]);
    let next = format!("{query} LIMIT 1 OFFSET 1");
    let mut response = session.query_sql(&next, vec![]).await.unwrap();
    drop(response.next_batch().await.unwrap().unwrap());
    drop(response);
    assert_eq!(ids(rows(session.query_sql(&next, vec![]).await.unwrap()).await), [4]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_text_scores_refuse_caller_supplied_corpus_statistics() {
    let placed = placed(options(), services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(1, [("body", text("invoice paid invoice")), ("admitted", Value::Bool(true))])], None),
        put("docs", vec![doc(2, [("body", text("paid")), ("admitted", Value::Bool(true))])], None),
        put("docs", vec![doc(3, [("body", text("invoice paid secret")), ("admitted", Value::Bool(false))])], None),
    ]).await));
    for sql in [
        "SELECT SEARCH_SCORE(body, 'invoice paid', 2, 4, ARRAY[1, 2]) FROM docs",
        "SELECT SEARCH_SCORE(body, 'invoice paid', 2, 4, ARRAY[1, 2], 'simple') FROM docs",
    ] {
        let Err(error) = session.query_sql(sql, vec![]).await else { panic!("caller statistics were admitted") };
        assert_eq!(error.code.name, "rtdb.lang/invalid-function-arity");
    }
    let ranked = "SELECT _id, SEARCH_SCORE(body, 'invoice paid') AS score FROM docs
        WHERE admitted AND MATCH(body, 'invoice paid')
        ORDER BY score DESC, _id LIMIT 1";
    let first = rows(session.query_sql(ranked, vec![]).await.unwrap()).await;
    assert_eq!(first[0][0], Value::I64(1));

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


    assert!(committed(&placed.put("rtdb", "docs", vec![
        doc(3, [("body", text("public list archived")), ("admitted", Value::Bool(false))]),
        doc(4, [("body", text("invoice paid another secret")), ("admitted", Value::Bool(false))]),
    ]).await));
    let after = rows(session.query_sql(ranked, vec![]).await.unwrap()).await;
    assert_eq!(after[0][0], first[0][0], "the filter still selects the same winning row");
    assert_ne!(after[0][1], first[0][1], "visible rows outside the hit filter still contribute corpus statistics");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_ranked_limit_returns_the_same_rows_as_ranking_everything_and_keeping_the_first() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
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
        systems.push(placed.transact("rtdb", operations).await.system_time);
        if round < 2 {
            placed.flush("rtdb").await;
            placed.compact_all("rtdb").await;
            if round == 0 { placed.compact_all("rtdb").await; }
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


#[tokio::test]
async fn not_match_count_and_null_matches_return_what_the_unpushed_predicate_returns() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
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
                0 => RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: valid(instant(year, 1, 1, 0), Some(instant(year + 1, 1, 1, 0))) }.into(),
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], from),
                2 => put("docs", vec![doc(id, [("title", text("untitled"))])], from),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], from),
            };
            let result = placed.transact("rtdb", vec![operation]).await;
            if id == 0 { systems.push(result.system_time); }
        }
        if round < 2 {
            placed.flush("rtdb").await;
            placed.compact_all("rtdb").await;
        }
    }
    let all = |rows: Vec<Vec<Value>>| { let mut rows: Vec<String> = rows.into_iter().map(|row| format!("{row:?}")).collect(); rows.sort(); rows };
    let mut nonempty = 0;
    for query in [
        "overdue", "invoice paid", "\"late book\"", "absent",
        "invoice OR overdue NOT paid", "invo* OR bok~1", "NOT overdue",
    ] {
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
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_signed_index_answers_past_queries_even_with_the_history_option_disabled() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], false)]).await));
    let words = ["invoice", "overdue", "paid", "book"];
    let mut systems = Vec::new();
    for round in 0..3 {
        let operations = (0..60usize).flat_map(|id| [(1, 0), (7, 1)].map(|(month, half)| {
            let body = format!("{} {}", words[(id + round + half) % 4], words[(id * 3 + round) % 4]);
            put("docs", vec![doc(id as i64, [("body", text(&body))])], valid(instant(2020 + round as i32, month, 1, 0), None))
        })).collect::<Vec<_>>();
        systems.push(placed.transact("rtdb", operations).await.system_time);
        placed.flush("rtdb").await;
        placed.compact_all("rtdb").await;
    }
    let docs = TableRef::new("public", "docs");
    let head = placed.head_with_table("rtdb", &docs).await;
    let section = search_section(&head, &docs, "docs_body");
    let tries = head.snapshot().trie_catalog().current_tries(&docs);
    let history: Vec<_> = tries.iter().filter(|trie| trie.key.recency().is_some()).collect();
    assert!(!history.is_empty());
    assert!(history.iter().all(|trie| matches!(file_section(trie, &section), FileSection::Advertised(_))));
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
    let mut session = node.session("rtdb", placed::principal().await).unwrap();
    assert!(committed(&placed.transact("rtdb", vec![search_index("docs", "docs_body", &["body"], true)]).await));
    let words = ["invoice", "overdue", "paid", "book", "late", "red"];
    let mut seed = 41u64;
    let mut next = || { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) as usize };
    for round in 0..3 {
        for id in 0..60 {
            let body: Vec<_> = (0..1 + next() % 5).map(|_| words[next() % words.len()]).collect();
            let operation = match next() % 8 {
                0 => RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], valid: None }.into(),
                1 => put("docs", vec![doc(id, [("body", Value::I64((next() % 100) as i64))])], None),
                2 => put("docs", vec![doc(id, [("title", text("untitled"))])], None),
                _ => put("docs", vec![doc(id, [("body", text(&body.join(" ")))])], None),
            };
            assert!(committed(&placed.transact("rtdb", vec![operation]).await));
        }
        if round < 2 {
            placed.flush("rtdb").await;
            if round == 0 { placed.compact_all("rtdb").await; }
        }
    }
    let query = "SELECT _id, body, SEARCH_SCORE(body, 'invoice overdue') AS score FROM docs WHERE MATCH(body, 'invoice') ORDER BY _id";
    let scored = rows(session.query_sql(query, vec![]).await.unwrap()).await;
    assert!(scored.len() > 5, "{scored:?}");
    for row in &scored {
        assert!(matches!((&row[1], &row[2]), (Value::Utf8(_), Value::F64(score)) if *score > 0.0), "{row:?}");
    }
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, scored, "the same snapshot scores the same whatever search files exist");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn same_transaction_writes_score_only_the_visible_document() {
    let options = options();
    let placed = placed(options, services()).await;
    let node = &placed.node;
    let mut session = node.session("rtdb", placed::principal().await).unwrap();

    let operations = vec![
        search_index("docs", "docs_body", &["body"], true),
        put("docs", vec![doc(1, [("body", text("superseded alpha"))])], None),
        put("docs", vec![doc(1, [("body", text("visible beta beta"))])], None),
        put("docs", vec![doc(2, [("body", text("other alpha"))])], None),
    ];
    let result = placed.transact("rtdb", operations).await;
    assert!(committed(&result), "{result:?}");

    let statement = "SELECT _id, SEARCH_SCORE(body, 'beta') AS score FROM docs WHERE MATCH(body, 'visible') ORDER BY score DESC LIMIT 1";
    let expected = vec![vec![
        Value::I64(1),
        Value::F64(corpus_score("beta", "visible beta beta", 2, 5, [("beta", 1)])),
    ]];

    assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, expected);
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, expected);
    drop(session);
    placed.stop().await;
}
