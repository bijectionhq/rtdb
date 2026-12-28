#![recursion_limit = "256"]
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_session::node_runtime::NodeServices;
use rtdb_session::session::Session;
use rtdb_session::session::AutonomousTxOptions;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx_contract::values::TxOp;
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{ordered::StructFields, id::TableRef, value::Value}};

#[path = "support/placed.rs"]
mod placed;
use placed::{Placed, TestClock};
#[path = "fixtures/authz.rs"]
mod authz;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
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
    rows.into_iter().map(|row| match row[0] { Value::I64(id) => id, ref other => panic!("unexpected id {other:?}") }).collect()
}

/// Puts `vecs` row `id` under `label` at `embedding`.
async fn put_vector(placed: &Placed, id: i64, label: &str, embedding: [f64; 2]) {
    let document = StructFields::from([
        ("_id".to_owned(), Value::I64(id)),
        ("label".to_owned(), Value::Utf8(label.into())),
        ("embedding".to_owned(), Value::List(embedding.map(Value::F64).to_vec().into())),
    ]);
    let receipt = placed.put("rtdb", "vecs", vec![document]).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
}

async fn commit(session: &mut Session, statement: &str) {
    assert!(session.state_mut().execute_tx(vec![sql(statement).into()], AutonomousTxOptions::default()).await.unwrap().committed(), "{statement}");
}

fn nearest(label: &str) -> String {
    format!("SELECT _id FROM vecs WHERE label = '{label}' ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.25]), _id LIMIT 3")
}

#[tokio::test]
async fn nearest_ranks_exactly_without_a_vector_index_and_approximate_nearest_is_no_function() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    for (id, x, y) in [(1, 1.0, 0.0), (2, 0.0, 1.0), (3, 0.9, 0.3), (4, -1.0, 0.0)] {
        put_vector(&placed, id, "a", [x, y]).await;
    }
    let exact = ids(rows(session.query_sql(&nearest("a"), vec![]).await.unwrap()).await);
    assert_eq!(exact, [3, 1, 2]);
    // k-NN is `ORDER BY cosine_distance(..) LIMIT k` alone (pass K K-14r): `approximate_nearest` has no row form.
    let opted_in = "SELECT _id FROM vecs WHERE APPROXIMATE_NEAREST(embedding, ARRAY[1.0, 0.25], 3) LIMIT 3";
    assert!(session.query_sql(opted_in, vec![]).await.is_err());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn vector_index_definitions_require_their_options_and_show_in_the_catalog() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", authz::catalog_principal(placed.node.memory()).await).unwrap();
    commit(&mut session, "INSERT INTO vecs RECORDS {_id: 1, label: 'a', embedding: [1.0, 0.0]}").await;
    for statement in [
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) PARTITION BY (label) WITH (dimensions = 2)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (_id) WITH (dimensions = 2)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'hnsw', recall = 0.9)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 1.5)",
    ] {
        let result = session.state_mut().execute_tx(vec![sql(statement).into()], AutonomousTxOptions::default()).await;
        assert!(result.map_or(true, |result| !result.committed()), "{statement}");
    }
    let declaration = "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.95)";
    let prepare = format!("{declaration} PREPARE OWNER 'fixture' UNTIL {}", i64::MAX);
    commit(&mut session, &prepare).await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    commit(&mut session, declaration).await;
    commit(&mut session, "CREATE VECTOR INDEX IF NOT EXISTS vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.5)").await;
    let definition = rows(session.query_sql("SELECT \"table\", name, kind, columns, partition_columns, options FROM xt.indexes WHERE name = 'vecs_embedding'", vec![]).await.unwrap()).await;
    assert_eq!(definition.len(), 1);
    assert_eq!(definition[0][0], Value::Utf8("public/vecs".into()));
    assert_eq!(definition[0][1], Value::Utf8("vecs_embedding".into()));
    assert_eq!(definition[0][2], Value::Utf8("vector".into()));
    assert_eq!(definition[0][3], Value::list(vec![Value::Utf8("embedding".into())]));
    assert_eq!(definition[0][4], Value::list(vec![]));
    assert_eq!(definition[0][5], Value::Map {
        entries: vec![
            (Value::Utf8("dimensions".into()), Value::Utf8("2".into())),
            (Value::Utf8("method".into()), Value::Utf8("ivf".into())),
            (Value::Utf8("recall".into()), Value::Utf8("0.95".into())),
        ],
        sorted: false,
    }, "IF NOT EXISTS leaves the first definition");
    commit(&mut session, "DROP VECTOR INDEX vecs_embedding").await;
    assert!(rows(session.query_sql("SELECT name FROM xt.indexes WHERE kind = 'vector'", vec![]).await.unwrap()).await.is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_index_dropped_and_created_in_one_transaction_is_the_one_last_written() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", authz::catalog_principal(placed.node.memory()).await).unwrap();
    commit(&mut session, "INSERT INTO vecs RECORDS {_id: 1, label: 'a', other: 'b', embedding: [1.0, 0.0], moved: [0.0, 1.0]}").await;
    let declared = |rows: Vec<Vec<Value>>| match rows.as_slice() {
        [row] => row.clone(),
        rows => panic!("one index has the name: {rows:?}"),
    };
    for (drop, create, column, changed) in [
        ("DROP INDEX x", "CREATE INDEX x ON vecs (label)", "label", "CREATE INDEX x ON vecs (other)"),
        ("DROP SEARCH INDEX x", "CREATE SEARCH INDEX x ON vecs (label)", "label", "CREATE SEARCH INDEX x ON vecs (other)"),
        ("DROP VECTOR INDEX x", "CREATE VECTOR INDEX x ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.95)", "embedding",
            "CREATE VECTOR INDEX x ON vecs (moved) WITH (dimensions = 2, method = 'ivf', recall = 0.95)"),
    ] {
        let definition = "SELECT columns, generation FROM xt.indexes WHERE name = 'x'";
        commit(&mut session, create).await;
        let first = declared(rows(session.query_sql(definition, vec![]).await.unwrap()).await);
        for (statement, kept) in [(create, true), (changed, false)] {
            let replaced = session.state_mut().execute_tx(vec![sql(drop).into(), sql(statement).into()], AutonomousTxOptions::default()).await.unwrap();
            assert!(replaced.committed(), "{drop}; {statement}");
            let now = declared(rows(session.query_sql(definition, vec![]).await.unwrap()).await);
            assert_eq!(now[0] == Value::list(vec![Value::Utf8(column.into())]), kept, "{drop}; {statement}");
            assert_ne!(now[1], first[1], "the index was declared anew: {drop}; {statement}");
        }
        let created = session.state_mut().execute_tx(vec![sql(drop).into(), sql(create).into(), sql(drop).into()], AutonomousTxOptions::default()).await.unwrap();
        assert!(created.committed());
        assert!(rows(session.query_sql(definition, vec![]).await.unwrap()).await.is_empty(), "{drop}");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_table_created_twice_in_one_transaction_keeps_the_types_of_its_columns() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    for (second, commits) in [("CREATE TABLE twice (_id BIGINT, a TEXT)", false), ("CREATE TABLE twice (_id BIGINT, a BIGINT, b TEXT)", true)] {
        let created = session.state_mut().execute_tx(
            vec![sql("CREATE TABLE twice (_id BIGINT, a BIGINT)").into(), sql(second).into()], AutonomousTxOptions::default(),
        ).await;
        assert_eq!(created.is_ok_and(|created| created.committed()), commits, "{second}");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_built_vector_index_ranks_compacted_and_live_rows_exactly_as_the_exact_route() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    commit(&mut session, "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 1.0)").await;
    for (id, x, y) in [(1, 1.0, 0.0), (2, 0.0, 1.0), (3, 0.9, 0.3), (4, -1.0, 0.0)] {
        put_vector(&placed, id, "a", [x, y]).await;
    }
    commit(&mut session, "INSERT INTO vecs RECORDS {_id: 5, label: 'a'}").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let vecs = TableRef::new("public", "vecs");
    let head = placed.head_with_table("rtdb", &vecs).await;
    let snapshot = head.snapshot();
    let definition = head.meta.definition_at_version(&vecs, head.applied_version()).unwrap();
    let declaration = definition.side_indexes.get("vecs_embedding").unwrap();
    let targets = rtdb_fold_persisted::index::sql::targets(declaration, definition.generation).unwrap();
    assert_eq!(targets.len(), 1);
    assert!(
        snapshot.trie_catalog_ref().current_tries(&vecs).into_iter()
            .any(|trie| trie.index_sections().runs(&targets[0].key).next().is_some()),
        "the writer published the signed vector section"
    );
    assert_eq!(ids(rows(session.query_sql(&nearest("a"), vec![]).await.unwrap()).await), [3, 1, 2]);

    put_vector(&placed, 6, "a", [1.0, 0.25]).await;
    assert_eq!(ids(rows(session.query_sql(&nearest("a"), vec![]).await.unwrap()).await), [6, 3, 1]);
    let all = "SELECT _id FROM vecs ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.25]), _id";
    assert_eq!(ids(rows(session.query_sql(all, vec![]).await.unwrap()).await), [6, 3, 1, 2, 4, 5]);
    let ranked = "SELECT _id FROM vecs ORDER BY COSINE_DISTANCE(embedding, $1), _id LIMIT 2";
    let probe = vec![Value::list(vec![Value::F64(1.0), Value::F64(0.25)])];
    assert_eq!(ids(rows(session.query_sql(ranked, probe.clone()).await.unwrap()).await), [6, 3]);
    let analyzed = rows(session.query_sql(&format!("EXPLAIN ANALYZE {ranked}"), probe).await.unwrap()).await;
    assert!(analyzed.iter().any(|row| matches!(&row[2], Value::Struct(scan)
        if scan.get("scan_access_path") == Some(&Value::Utf8("side-index".into())))), "{analyzed:?}");
    let wrong_dimensions = "SELECT _id FROM vecs ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.25, 0.5]) LIMIT 1";
    assert!(match session.query_sql(wrong_dimensions, vec![]).await {
        Ok(cursor) => {
            let mut cursor = cursor;
            let mut failed = false;
            while let Some(batch) = cursor.next_batch().await.transpose() {
                failed |= batch.is_err();
                if failed { break; }
            }
            failed
        }
        Err(_) => true,
    }, "a probe the kernel refuses is refused, never served by the index");
    put_vector(&placed, 7, "a", [1.0, 0.25]).await;
    assert_eq!(ids(rows(session.query_sql(&format!("{all} LIMIT 2"), vec![]).await.unwrap()).await), [6, 7]);
    put_vector(&placed, 6, "a", [-1.0, 0.0]).await;
    assert_eq!(ids(rows(session.query_sql(&format!("{all} LIMIT 2"), vec![]).await.unwrap()).await), [7, 3]);
    commit(&mut session, "DROP VECTOR INDEX vecs_embedding").await;
    commit(&mut session, "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, recall = 0.5)").await;
    assert_eq!(ids(rows(session.query_sql(&format!("{all} LIMIT 2"), vec![]).await.unwrap()).await), [7, 3]);
    drop(session);
    placed.stop().await;
}

/// The nearest row expired and no sweep removed it. The index still nominates it, so its place goes to the next row.
#[tokio::test]
async fn a_nearest_row_whose_lifetime_ended_takes_no_place_in_the_top_k() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let nearest = "SELECT _id FROM vecs ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.25]), _id LIMIT 2";
    let expires = Value::instant(30_000_000, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC");
    commit(&mut session, "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.95)").await;
    placed.clock.set(10_000_000);
    let document = StructFields::from([
        ("_id".to_owned(), Value::I64(1)),
        ("embedding".to_owned(), Value::List([1.0, 0.25].map(Value::F64).to_vec().into())),
        ("_expires".to_owned(), expires),
    ]);
    assert!(matches!(placed.put("rtdb", "vecs", vec![document]).await.outcome, Outcome::Then));
    for (id, x, y) in [(2, 0.9, 0.3), (3, 1.0, 0.0), (4, 0.0, 1.0)] {
        put_vector(&placed, id, "a", [x, y]).await;
    }
    assert_eq!(ids(rows(session.query_sql(nearest, vec![]).await.unwrap()).await), [1, 2]);
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(ids(rows(session.query_sql(nearest, vec![]).await.unwrap()).await), [1, 2]);

    placed.clock.set(40_000_000);
    put_vector(&placed, 5, "a", [-1.0, 0.0]).await;
    assert_eq!(ids(rows(session.query_sql(nearest, vec![]).await.unwrap()).await), [2, 3]);
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(ids(rows(session.query_sql(nearest, vec![]).await.unwrap()).await), [2, 3]);
    drop(session);
    placed.stop().await;
}
