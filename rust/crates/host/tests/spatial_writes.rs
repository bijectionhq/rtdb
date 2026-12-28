#![recursion_limit = "256"]

use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_format_keys::spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_session::node_runtime::NodeServices;
use rtdb_session::session::{AccessSettings, AutonomousTxOptions, ReadWriteSettings, Session, TransactionSettings};
use rtdb_tx_contract::values::{SqlArguments, TxOp};
use rtdb_tx::transact::{CatalogEffect, Declaration, SideIndexDeclaration};
use {rtdb_value::error::Result, rtdb_storage_encoding::{id::TableRef, ordered::StructFields, value::Value}};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}

/// An area whose stored cover lacks the cell that holds the whole of [`INSIDE`].
const AREA: [(f64, f64); 4] = [
    (-77.31808360525814, -19.91523451557318), (-77.31824315781819, -19.917199753832087),
    (-77.31616895641763, -19.917050249228406), (-77.31616895641763, -19.914933711395737),
];
const INSIDE: [(f64, f64); 4] = [
    (-77.31745536451068, -19.91583030754463), (-77.31745536451068, -19.916013470132818),
    (-77.31727586655781, -19.916000533025585), (-77.31727586655781, -19.915817370536566),
];
const ELSEWHERE: [(f64, f64); 4] = [(10.0, 10.0), (11.0, 10.0), (11.0, 11.0), (10.0, 11.0)];

/// The tagged WKB of the polygon with `ring`, which is closed here.
fn polygon(ring: &[(f64, f64); 4]) -> Vec<u8> {
    let mut wkb = vec![0, 1, 3, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0];
    for (longitude, latitude) in ring.iter().chain(&ring[..1]) {
        wkb.extend_from_slice(&longitude.to_le_bytes());
        wkb.extend_from_slice(&latitude.to_le_bytes());
    }
    wkb
}

fn region() -> String {
    polygon(&INSIDE).iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn ids(mut cursor: QueryCursor) -> Vec<i64> {
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() {
            match read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap() {
                Value::I64(id) => ids.push(id),
                other => panic!("unexpected id {other:?}"),
            }
        }
    }
    ids.sort_unstable();
    ids
}

async fn read(session: &mut Session, statement: &str) -> Vec<i64> {
    ids(session.query_sql(statement, vec![]).await.unwrap()).await
}

async fn commit(session: &mut Session, operation: TxOp) {
    assert!(session.state_mut().execute_tx(vec![operation], AutonomousTxOptions::default()).await.unwrap().committed());
}

/// A node whose `areas` holds [`AREA`] as 1 and [`ELSEWHERE`] as 2 under a spatial index, and whose `notes` names both.
async fn indexed_areas() -> (Placed, Session) {
    let placed = Placed::start(local()).await;
    let areas = [(1, &AREA), (2, &ELSEWHERE)].map(|(id, ring)| StructFields::from([
        ("_id".into(), Value::I64(id)), ("shape".into(), Value::Binary(polygon(ring))), ("seen".into(), Value::I64(0)),
    ]));
    placed.put("rtdb", "areas", areas.into()).await;
    let declared = placed.transact("rtdb", [CatalogEffect::Declare {
        table: TableRef::new("public", "areas"),
        change: Declaration::SideIndex(SideIndexDeclaration {
            name: "areas_shape".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
            partition_columns: Vec::new(), spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        }),
    }]).await;
    assert!(matches!(declared.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    commit(&mut session, TxOp::sql("INSERT INTO notes RECORDS {_id: 1}, {_id: 2}".into(), None)).await;
    (placed, session)
}

#[tokio::test]
async fn a_statement_that_writes_finds_each_stored_area_that_its_spatial_condition_selects() {
    let (placed, mut session) = indexed_areas().await;
    let met = format!("SPATIAL_MATCH(shape, X('{}'), 'intersects')", region());

    let absent = TxOp::sql(format!("ASSERT NOT EXISTS (SELECT 1 FROM areas WHERE {met})"), None);
    let refused = session.state_mut().execute_tx(vec![absent], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.resolve/assert-failed");

    commit(&mut session, TxOp::sql(format!("INSERT INTO found SELECT _id FROM areas WHERE {met}"), None)).await;
    assert_eq!(read(&mut session, "SELECT _id FROM found").await, [1]);
    commit(&mut session, TxOp::sql(format!("INSERT INTO named WITH hit AS (SELECT _id FROM areas WHERE {met}) SELECT _id FROM hit"), None)).await;
    assert_eq!(read(&mut session, "SELECT _id FROM named").await, [1]);

    commit(&mut session, TxOp::sql(format!("UPDATE areas SET seen = 1 WHERE {met}"), None)).await;
    assert_eq!(read(&mut session, "SELECT _id FROM areas WHERE seen = 1").await, [1]);
    commit(&mut session, TxOp::sql(format!("DELETE FROM notes WHERE _id IN (SELECT _id FROM areas WHERE {met})"), None)).await;
    assert_eq!(read(&mut session, "SELECT _id FROM notes").await, [2]);

    placed.cell.pass_writes();
    commit(&mut session, TxOp::sql(format!("ERASE FROM areas WHERE {met}"), None)).await;
    assert_eq!(read(&mut session, "SELECT DISTINCT _id FROM areas FOR ALL SYSTEM_TIME").await, [2]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_statement_with_a_bound_region_erases_each_area_that_the_region_selects() {
    let (placed, mut session) = indexed_areas().await;
    let arguments = SqlArguments::from_rows(vec![vec![Value::Binary(polygon(&INSIDE))]], placed.node.memory()).unwrap();
    placed.cell.pass_writes();
    commit(&mut session, TxOp::sql("ERASE FROM areas WHERE SPATIAL_MATCH(shape, ?, 'intersects')".into(), Some(arguments))).await;
    assert_eq!(read(&mut session, "SELECT DISTINCT _id FROM areas FOR ALL SYSTEM_TIME").await, [2]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_read_inside_a_read_write_transaction_finds_each_stored_area() {
    let (placed, mut session) = indexed_areas().await;
    let access = Some(AccessSettings::ReadWrite(ReadWriteSettings::default()));
    session.state_mut().begin_with(TransactionSettings { access, ..Default::default() }).unwrap();
    let inside = vec![Value::Binary(polygon(&INSIDE))];
    let cursor = session.query_sql("SELECT _id FROM areas WHERE SPATIAL_MATCH(shape, ?, 'intersects')", inside).await.unwrap();
    assert_eq!(ids(cursor).await, [1]);
    session.state_mut().rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn spatial_reads_seek_compacted_and_live_postings_with_any_subset_of_declared_filters() {
    let placed = Placed::start(local()).await;
    let table = TableRef::new("public", "areas");
    let declared = placed.transact("rtdb", [CatalogEffect::Declare {
        table: table.clone(),
        change: Declaration::SideIndex(SideIndexDeclaration {
            name: "areas_shape".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
            partition_columns: vec!["district".into(), "band".into()],
            spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        }),
    }]).await;
    assert!(matches!(declared.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
    let area = |id, district: &str, band, shape| StructFields::from([
        ("_id".into(), Value::I64(id)), ("district".into(), Value::Utf8(district.into())),
        ("band".into(), Value::I64(band)), ("shape".into(), shape),
    ]);
    let empty = Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]);
    placed.put("rtdb", "areas", vec![
        area(1, "a", 1, Value::Binary(polygon(&AREA))),
        area(2, "b", 2, Value::Binary(polygon(&AREA))),
        area(3, "a", 3, Value::Binary(polygon(&ELSEWHERE))),
        area(4, "a", 2, empty.clone()),
        area(5, "a", 2, Value::Null),
    ]).await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let head = placed.head_with_table("rtdb", &table).await;
    let definition = head.meta.definition_at_version(&table, head.applied_version()).unwrap();
    let declaration = definition.side_indexes.get("areas_shape").unwrap();
    let targets = rtdb_fold_persisted::index::sql::targets(declaration, definition.generation).unwrap();
    assert_eq!(targets[0].projection.filters, declaration.partition_columns);
    assert!(targets[0].projection.partitions.is_empty());
    assert!(head.snapshot().trie_catalog_ref().current_tries(&table).into_iter()
        .any(|trie| trie.index_sections().runs(&targets[0].key).next().is_some()));
    drop(head);

    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let met = format!("SPATIAL_MATCH(shape, X('{}'), 'intersects')", region());
    let select = format!("SELECT _id FROM areas WHERE {met}");
    assert_eq!(read(&mut session, &select).await, [1, 2]);
    assert_eq!(read(&mut session, &format!("{select} AND 'a' = district")).await, [1]);
    assert_eq!(read(&mut session, &format!("{select} AND band IN (2, 3)")).await, [2]);
    let disjoint = format!("SELECT _id FROM areas WHERE SPATIAL_MATCH(shape, X('{}'), 'disjoint') AND band = 3", region());
    assert_eq!(read(&mut session, &disjoint).await, [3]);
    assert_eq!(read(&mut session, &format!("{select} AND (district = 'a' OR band = 2)")).await, [1, 2]);
    let filtered = "SELECT _id FROM areas WHERE SPATIAL_MATCH(shape, ?, 'intersects') AND district = ? AND band IN (1, ?)";
    let args = || vec![Value::Binary(polygon(&INSIDE)), Value::Utf8("a".into()), Value::I64(2)];
    assert_eq!(ids(session.query_sql(filtered, args()).await.unwrap()).await, [1]);
    for relation in [
        "ST_Contains(shape, ?)", "ST_Within(?, shape)", "ST_Covers(shape, ?)", "ST_CoveredBy(?, shape)",
        "ST_Intersects(?, shape)",
    ] {
        let sql = format!("SELECT _id FROM areas WHERE {relation} AND district = ? AND band IN (1, ?)");
        assert_eq!(ids(session.query_sql(&sql, args()).await.unwrap()).await, [1], "{relation}");
    }
    let converse = "SELECT _id FROM areas WHERE ST_Contains(?, shape) AND district = ? AND band IN (1, ?)";
    assert!(ids(session.query_sql(converse, args()).await.unwrap()).await.is_empty());
    let equals = "SELECT _id FROM areas WHERE SPATIAL_MATCH(shape, ?, 'equals') AND band = 2";
    assert_eq!(ids(session.query_sql(equals, vec![empty.clone()]).await.unwrap()).await, [4]);
    let intersects = "SELECT _id FROM areas WHERE SPATIAL_MATCH(shape, ?, 'intersects')";
    assert!(ids(session.query_sql(intersects, vec![empty]).await.unwrap()).await.is_empty());

    // Band 3 exists in the same file, but only outside the cover.
    let mut explain = session.query_sql(&format!("EXPLAIN ANALYZE {select} AND band = 3"), vec![]).await.unwrap();
    let mut claimed = false;
    while let Some(batch) = explain.next_batch().await.unwrap() {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() {
            if let Value::Struct(scan) = read_value(batch.schema().field(2), batch.column(2).as_ref(), row).unwrap() {
                assert_eq!(scan.get("scan_access_path"), Some(&Value::Utf8("side-index".into())));
                assert_eq!(scan.get("scan_pages_used"), Some(&Value::I64(0)));
                claimed = true;
            }
        }
    }
    assert!(claimed);
    drop(explain);

    placed.put("rtdb", "areas", vec![
        area(1, "b", 2, Value::Binary(polygon(&AREA))),
        area(3, "a", 2, Value::Binary(polygon(&AREA))),
    ]).await;
    assert_eq!(ids(session.query_sql(filtered, args()).await.unwrap()).await, [3]);
    assert_eq!(read(&mut session, &format!("{select} AND district = 'b'")).await, [1, 2]);
    placed.delete("rtdb", "areas", vec![rtdb_storage_encoding::id::EntityId::Integer(2)], None).await;
    assert_eq!(read(&mut session, &select).await, [1, 3]);
    let history = format!("SELECT DISTINCT _id FROM areas FOR ALL SYSTEM_TIME WHERE {met} AND band = 1");
    assert_eq!(read(&mut session, &history).await, [1]);
    placed.cell.pass_writes();
    commit(&mut session, TxOp::sql("ERASE FROM areas WHERE _id = 1".into(), None)).await;
    assert!(read(&mut session, &history).await.is_empty());

    placed.put("rtdb", "areas", vec![area(6, "bad", 4, Value::Binary(vec![9]))]).await;
    assert_eq!(ids(session.query_sql(filtered, args()).await.unwrap()).await, [3]);
    let bad = format!("{select} AND district = 'bad'");
    let error = match session.query_sql(&bad, vec![]).await {
        Err(error) => error,
        Ok(mut cursor) => loop {
            match cursor.next_batch().await {
                Err(error) => break error,
                Ok(Some(_)) => continue,
                Ok(None) => panic!("a matching residual must reach exact geometry evaluation"),
            }
        },
    };
    assert_eq!(error.code, rtdb_value::errors::INVALID_GEOMETRY);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_spatial_orders_resolved_distances_then_nulls_and_rechecks_inline_filters() {
    let placed = Placed::start(local()).await;
    let declared = placed.transact("rtdb", [CatalogEffect::Declare {
        table: TableRef::new("public", "places"),
        change: Declaration::SideIndex(SideIndexDeclaration {
            name: "places_shape".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
            partition_columns: vec!["district".into()],
            spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        }),
    }]).await;
    assert!(matches!(declared.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
    let point = |x: f64| {
        let mut bytes = vec![0, 1, 1, 0, 0, 0];
        bytes.extend_from_slice(&x.to_le_bytes());
        bytes.extend_from_slice(&0f64.to_le_bytes());
        Value::Binary(bytes)
    };
    let row = |id, district, shape| StructFields::from([
        ("_id".into(), Value::I64(id)), ("district".into(), Value::I64(district)), ("shape".into(), shape),
    ]);
    let empty = Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]);
    placed.put("rtdb", "places", vec![
        row(1, 1, Value::Null), row(2, 1, point(10.)), row(3, 1, empty.clone()),
        row(4, 2, point(0.)), row(5, 1, point(0.01)),
    ]).await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    placed.put("rtdb", "places", vec![row(6, 1, point(0.01))]).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    async fn ordered(mut cursor: QueryCursor) -> Vec<i64> {
        let mut out = vec![];
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            let batch = batch.as_record_batch();
            for row in 0..batch.num_rows() {
                let Value::I64(id) = read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap()
                    else { panic!("expected an integer id") };
                out.push(id);
            }
        }
        out
    }
    for distance in ["ST_Distance(shape, ?)", "ST_Distance(?, shape)", "spatial_distance(shape, ?)", "spatial_distance(?, shape)"] {
        let all = format!("SELECT _id FROM places ORDER BY {distance} ASC NULLS LAST, _id LIMIT 8");
        assert_eq!(ordered(session.query_sql(&all, vec![point(0.)]).await.unwrap()).await, [4, 5, 6, 2, 1, 3]);
        let filtered = format!("SELECT _id FROM places WHERE district = ? ORDER BY {distance}, _id LIMIT 2");
        let args = || vec![Value::I64(1), point(0.)];
        assert_eq!(ordered(session.query_sql(&filtered, args()).await.unwrap()).await, [5, 6]);
        let mut explain = session.query_sql(&format!("EXPLAIN ANALYZE {filtered}"), args()).await.unwrap();
        let mut claimed = false;
        while let Some(batch) = explain.next_batch().await.unwrap() {
            let batch = batch.as_record_batch();
            for row in 0..batch.num_rows() {
                if let Value::Struct(scan) = read_value(batch.schema().field(2), batch.column(2).as_ref(), row).unwrap() {
                    claimed |= scan.get("scan_access_path") == Some(&Value::Utf8("side-index".into()));
                }
            }
        }
        assert!(claimed, "{filtered}");
    }
    for (order, expected) in [
        ("ASC NULLS FIRST", vec![1, 3]), ("DESC NULLS LAST", vec![2, 5]), ("ASC NULLS LAST", vec![4, 5]),
    ] {
        let sql = format!("SELECT _id FROM places ORDER BY ST_Distance(shape, ?) {order}, _id LIMIT 2");
        assert_eq!(ordered(session.query_sql(&sql, vec![point(0.)]).await.unwrap()).await, expected);
    }
    for (condition, args, expected) in [
        ("ST_Distance(shape, ST_MakePoint(0, 0)) <= 0", vec![], vec![4]),
        ("ST_Distance(ST_MakePoint(?, ?), shape) < ?", vec![Value::I64(0), Value::I64(0), Value::I64(1200)], vec![4, 5, 6]),
        ("0 >= ST_Distance(ST_GeomFromText(?), shape)", vec![Value::Utf8("POINT(0 0)".into())], vec![4]),
        ("? > ST_Distance(shape, ST_GeomFromGeoJSON(?))",
            vec![Value::F64(0.), Value::Utf8(r#"{"type":"Point","coordinates":[0,0]}"#.into())], vec![]),
        ("ST_Covers(ST_MakeEnvelope(?, ?, ?, ?), shape)",
            vec![Value::I64(-1), Value::I64(-1), Value::I64(1), Value::I64(1)], vec![4, 5, 6]),
        ("ST_Intersects(shape, ST_MakeEnvelope(-1, -1, 1, 1)) AND district = 1", vec![], vec![5, 6]),
    ] {
        let sql = format!("SELECT _id FROM places WHERE {condition}");
        assert_eq!(ids(session.query_sql(&sql, args.clone()).await.unwrap()).await, expected, "{sql}");
        let mut explain = session.query_sql(&format!("EXPLAIN ANALYZE {sql}"), args).await.unwrap();
        let mut paths = Vec::new();
        while let Some(batch) = explain.next_batch().await.unwrap() {
            let batch = batch.as_record_batch();
            for row in 0..batch.num_rows() {
                if let Value::Struct(scan) = read_value(batch.schema().field(2), batch.column(2).as_ref(), row).unwrap() {
                    paths.push(scan.get("scan_access_path").cloned().unwrap_or(Value::Null));
                }
            }
        }
        assert_eq!(paths, [Value::Utf8("side-index".into())], "{sql}");
    }
    for (condition, expected) in [
        ("ST_IsEmpty(shape) AND ST_GeometryType(shape) = 'ST_Polygon'", vec![3]),
        ("ST_X(shape) IS NULL AND ST_Y(shape) IS NULL", vec![1, 3]),
        ("ST_AsText(ST_GeomFromGeoJSON(ST_AsGeoJSON(shape))) = 'POINT(0 0)'", vec![4]),
        ("ST_X(ST_GeomFromText(ST_AsText(shape))) = 10 AND ST_Y(shape) = 0", vec![2]),
    ] {
        assert_eq!(read(&mut session, &format!("SELECT _id FROM places WHERE {condition}")).await, expected);
    }
    let Value::Binary(tagged) = point(0.) else { panic!() };
    let raw = Value::Binary(tagged[1..].to_vec());
    let by_distance = "ORDER BY ST_Distance(shape, ST_GeomFromWKB($1)), _id";
    for (condition, limit, expected, path) in [
        ("", 2, vec![4, 5], "side-index"),
        ("WHERE ST_DWithin(shape, ST_GeomFromWKB($1), 1200)", 20, vec![4, 5, 6], "side-index"),
        ("WHERE spatial_match(shape, ST_GeomFromWKB($1), 'within_distance', 0)", 20, vec![4], "side-index"),
        ("WHERE spatial_match(shape, 'within_distance', ST_GeomFromWKB($1), 1200)", 20, vec![4, 5, 6], "side-index"),
        ("WHERE ST_Intersects(shape, ST_GeomFromWKB($1))", 20, vec![4], "side-index"),
        ("WHERE _id = 1", 1, vec![1], "points"),
        ("WHERE _id = 4 AND ST_Intersects(shape, ST_GeomFromWKB($1))", 1, vec![4], "points"),
    ] {
        let sql = format!("SELECT _id FROM places {condition} {by_distance} LIMIT {limit}");
        assert_eq!(ordered(session.query_sql(&sql, vec![raw.clone()]).await.unwrap()).await, expected, "{sql}");
        let mut explain = session.query_sql(&format!("EXPLAIN ANALYZE {sql}"), vec![raw.clone()]).await.unwrap();
        let mut paths = Vec::new();
        while let Some(batch) = explain.next_batch().await.unwrap() {
            let batch = batch.as_record_batch();
            for row in 0..batch.num_rows() {
                if let Value::Struct(scan) = read_value(batch.schema().field(2), batch.column(2).as_ref(), row).unwrap() {
                    paths.push(scan.get("scan_access_path").cloned().unwrap_or(Value::Null));
                }
            }
        }
        assert_eq!(paths, [Value::Utf8(path.into())], "{sql}");
    }
    for (condition, order) in [
        ("WHERE ST_Intersects(shape, ST_GeomFromWKB($1))", ""),
        ("WHERE ST_Intersects(shape, ST_GeomFromWKB($1))", by_distance),
        ("WHERE _id = 4", by_distance),
        ("", by_distance),
    ] {
        let sql = format!("SELECT _id FROM places {condition} {order} LIMIT 0");
        assert!(ordered(session.query_sql(&sql, vec![raw.clone()]).await.unwrap()).await.is_empty());
        let mut explain = session.query_sql(&format!("EXPLAIN ANALYZE {sql}"), vec![raw.clone()]).await.unwrap();
        let mut scans = 0;
        while let Some(batch) = explain.next_batch().await.unwrap() {
            let batch = batch.as_record_batch();
            for row in 0..batch.num_rows() {
                if let Value::Struct(scan) = read_value(batch.schema().field(2), batch.column(2).as_ref(), row).unwrap() {
                    scans += 1;
                    assert_eq!(scan.get("scan_access_path"), Some(&Value::Null), "{sql}");
                    assert_eq!(scan.get("scan_pages_used"), Some(&Value::I64(0)), "{sql}");
                    assert_eq!(scan.get("scan_rows_read"), Some(&Value::I64(0)), "{sql}");
                }
            }
        }
        assert_eq!(scans, 1, "{sql}");
    }
    async fn malformed(session: &mut Session, sql: &str) -> rtdb_value::error::Anomaly {
        match session.query_sql(sql, vec![Value::Binary(vec![9])]).await {
            Err(error) => error,
            Ok(mut cursor) => loop {
                match cursor.next_batch().await {
                    Err(error) => break error,
                    Ok(Some(_)) => continue,
                    Ok(None) => panic!("missing ST_GeomFromWKB error for {sql}"),
                }
            },
        }
    }
    let failure = malformed(&mut session, "SELECT ST_GeomFromWKB(?)").await;
    for sql in [
        "SELECT _id FROM places WHERE ST_Intersects(shape, ST_GeomFromWKB(?))",
        "SELECT _id FROM places ORDER BY ST_Distance(shape, ST_GeomFromWKB(?)) LIMIT 2",
    ] {
        let error = malformed(&mut session, sql).await;
        assert_eq!(error.code, failure.code);
        assert_eq!(error.message, failure.message);
    }
    let all_null = "SELECT _id FROM places ORDER BY ST_Distance(shape, ?), _id LIMIT 3 OFFSET 1";
    assert_eq!(ordered(session.query_sql(all_null, vec![empty.clone()]).await.unwrap()).await, [2, 3, 4]);
    let near = "SELECT _id FROM places WHERE ST_DWithin(?, shape, ?) AND district = 1";
    assert_eq!(ids(session.query_sql(near, vec![point(0.), Value::F64(1200.)]).await.unwrap()).await, [5, 6]);
    let equals = "SELECT _id FROM places WHERE ST_Equals(?, shape)";
    assert_eq!(ids(session.query_sql(equals, vec![empty]).await.unwrap()).await, [3]);
    let negated = "SELECT _id FROM places WHERE NOT ST_Intersects(shape, ?) OR shape IS NULL";
    assert_eq!(ids(session.query_sql(negated, vec![point(0.)]).await.unwrap()).await, [1, 2, 3, 5, 6]);
    placed.put("rtdb", "places", vec![row(4, 1, Value::Null)]).await;
    let history = "SELECT _id, ST_Distance(shape, ?) AS d FROM places FOR ALL SYSTEM_TIME ORDER BY d, _id LIMIT 10";
    assert_eq!(ordered(session.query_sql(history, vec![point(0.)]).await.unwrap()).await, [4, 5, 6, 2, 1, 3, 4]);
    let current = "SELECT _id FROM places WHERE district = 1 ORDER BY spatial_distance(shape, ?), _id LIMIT 10";
    assert_eq!(ordered(session.query_sql(current, vec![point(0.)]).await.unwrap()).await, [5, 6, 2, 1, 3, 4]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_envelopes_keep_seam_samples_clamped_bands_and_maximal_parallels() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let covered = "SELECT 1 WHERE ST_Covers(ST_Envelope(ST_GeomFromText($1)), ST_GeomFromText($1))";
    for input in ["MULTIPOINT((170 30),(-170 30),(-0.1 40))", "MULTIPOINT((170 30),(-170 30),(-0.1 30))"] {
        assert_eq!(ids(session.query_sql(covered, vec![Value::Utf8(input.into())]).await.unwrap()).await, [1]);
    }
    for input in [
        "POLYGON((-180 1e-13,-90 1e-13,0 1e-13,90 1e-13,-180 1e-13))",
        "LINESTRING(180 -1e-13,90 -1e-13,0 -1e-13,-90 -1e-13,-180 -1e-13)",
    ] {
        let sql = "SELECT 1 FROM (SELECT ST_Envelope(ST_GeomFromText(?)) AS g) AS b
                   WHERE ST_Equals(g, ST_Envelope(g)) AND ST_AsWKB(g) = ST_AsWKB(ST_Envelope(g))";
        assert_eq!(ids(session.query_sql(sql, vec![Value::Utf8(input.into())]).await.unwrap()).await, [1]);
    }
    let members = (0..5).map(|part| {
        let points = (0..8192).map(|i| format!("{} 30", (part * 8192 + i) as f64 / 256.)).collect::<Vec<_>>();
        format!("MULTIPOINT({})", points.join(","))
    }).collect::<Vec<_>>();
    let input = Value::Utf8(format!("GEOMETRYCOLLECTION({})", members.join(",")));
    let sql = "SELECT 1 WHERE ST_Covers(ST_Envelope(ST_GeomFromText(?)), ST_MakePoint(80, 30))";
    assert_eq!(ids(session.query_sql(sql, vec![input]).await.unwrap()).await, [1]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_constructive_geometry_preserves_nulls_and_set_membership() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let sql = "SELECT 1 FROM (SELECT ST_MakePoint(179, 0) AS a, ST_MakePoint(-179, 0) AS b) AS p
               WHERE ST_Covers(ST_Buffer(a, 1000), a)
                 AND ST_IsEmpty(ST_Intersection(a, b))
                 AND ST_Covers(ST_Union(a, b), b)
                 AND ST_Equals(ST_Difference(a, b), a)
                 AND ST_IsEmpty(ST_SymDifference(b, b))
                 AND ST_Buffer(a, NULL) IS NULL
                 AND ST_Intersection(NULL, b) IS NULL
                 AND ST_Union(a, NULL) IS NULL
                 AND ST_Difference(NULL, b) IS NULL
                 AND ST_SymDifference(NULL, b) IS NULL";
    assert_eq!(read(&mut session, sql).await, [1]);
    let dissolved = "SELECT 1 FROM (
            SELECT ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))') AS a,
                   ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))') AS b
        ) AS squares
        WHERE ST_GeometryType(ST_Union(a, b)) = 'ST_Polygon'
          AND ABS(ST_Area(ST_Union(a, b)) + ST_Area(ST_Intersection(a, b))
                  - ST_Area(a) - ST_Area(b)) < 1000";
    assert_eq!(read(&mut session, dissolved).await, [1]);
    for (sql, arg) in [
        ("SELECT ST_Buffer(ST_MakePoint(0, 0), ?)", Value::I64(-1)),
        ("SELECT ST_Difference(?, ST_MakePoint(0, 0))", Value::Binary(vec![0])),
    ] {
        let error = match session.query_sql(sql, vec![arg]).await {
            Err(error) => error,
            Ok(mut cursor) => match cursor.next_batch().await {
                Err(error) => error,
                Ok(_) => panic!("expected invalid geometry for {sql}"),
            },
        };
        assert_eq!(error.code.name, "rtdb.spatial/invalid");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_spatial_aggregates_distinguish_missing_groups_empty_support_and_seam_crossings() {
    async fn rows(session: &mut Session, sql: &str) -> Vec<Vec<Value>> {
        let mut cursor = session.query_sql(sql, vec![]).await.unwrap();
        let mut output = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                output.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field, column)| {
                    read_value(field, column.as_ref(), row).unwrap()
                }).collect());
            }
        }
        output
    }

    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let mut values = rows(&mut session, "SELECT ST_MakePoint(179, 0), ST_MakePoint(-179, 0),
        ST_GeomFromText('POINT EMPTY'), ST_GeomFromText('POLYGON EMPTY'),
        ST_GeomFromText('LINESTRING(179 0,-179 0)'),
        ST_GeomFromText('GEOMETRYCOLLECTION(POINT(-179 0),POINT(179 0),POINT(179 0))'),
        ST_GeomFromText('GEOMETRYCOLLECTION(POINT EMPTY)'),
        ST_GeomFromText('GEOMETRYCOLLECTION(POINT(179 0))')").await;
    let [east, west, empty, empty_extent, seam, ordered, empty_collection, single]: [Value; 8] =
        values.remove(0).try_into().unwrap();
    let row = |id, zone, g| StructFields::from([
        ("_id".into(), Value::I64(id)), ("zone_id".into(), Value::I64(zone)), ("g".into(), g),
    ]);
    placed.put("rtdb", "samples", vec![
        row(1, 1, east.clone()), row(2, 1, Value::Null), row(3, 2, empty),
        row(4, 3, Value::Null), row(5, 1, east.clone()),
    ]).await;
    placed.flush("rtdb").await;
    placed.put("rtdb", "samples", vec![row(6, 1, west)]).await;
    let grouped = "SELECT zone_id, ST_Extent(g), ST_Collect(g ORDER BY _id DESC)
                   FROM samples GROUP BY zone_id ORDER BY zone_id";
    assert_eq!(rows(&mut session, grouped).await, [
        vec![Value::I64(1), seam.clone(), ordered.clone()],
        vec![Value::I64(2), empty_extent, empty_collection],
        vec![Value::I64(3), Value::Null, Value::Null],
    ]);
    let filtered = "SELECT ST_Extent(DISTINCT g) FILTER (WHERE zone_id = 1),
                           ST_Collect(g ORDER BY _id DESC) FILTER (WHERE zone_id = 1),
                           ST_Collect(DISTINCT g) FILTER (WHERE zone_id = 1 AND _id < 6),
                           ST_Extent(g) FILTER (WHERE FALSE), ST_Collect(g) FILTER (WHERE FALSE)
                    FROM samples";
    assert_eq!(rows(&mut session, filtered).await, [vec![seam, ordered, single.clone(), Value::Null, Value::Null]]);
    let global = "SELECT ST_Extent(g), ST_Collect(g) FROM samples";
    assert_eq!(rows(&mut session, &format!("{global} WHERE _id <= 2")).await, [vec![east, single]]);
    assert_eq!(rows(&mut session, &format!("{global} WHERE zone_id = 3")).await, [vec![Value::Null, Value::Null]]);
    commit(&mut session, TxOp::sql("DELETE FROM samples".into(), None)).await;
    assert_eq!(rows(&mut session, global).await, [vec![Value::Null, Value::Null]]);
    assert!(rows(&mut session, grouped).await.is_empty());
    // Grouped dissolving ST_Union(geom) alongside two-argument scalar ST_Union(a, b).
    let sq_a = rows(&mut session, "SELECT ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))')").await.remove(0).remove(0);
    let sq_b = rows(&mut session, "SELECT ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))')").await.remove(0).remove(0);
    let empty_pt = rows(&mut session, "SELECT ST_GeomFromText('POINT EMPTY')").await.remove(0).remove(0);
    placed.put("rtdb", "parcels", vec![
        row(1, 1, sq_a), row(2, 1, sq_b), row(3, 1, Value::Null),
        row(4, 2, empty_pt), row(5, 3, Value::Null),
    ]).await;
    let union_grouped = "SELECT zone_id,
                                ST_Equals(ST_Union(g), ST_Union(
                                    ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'),
                                    ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))')
                                )),
                                ST_IsEmpty(ST_Union(g)),
                                ST_GeometryType(ST_Union(g))
                         FROM parcels GROUP BY zone_id ORDER BY zone_id";
    assert_eq!(rows(&mut session, union_grouped).await, [
        vec![Value::I64(1), Value::Bool(true), Value::Bool(false), Value::Utf8("ST_Polygon".into())],
        vec![Value::I64(2), Value::Bool(false), Value::Bool(true), Value::Utf8("ST_GeometryCollection".into())],
        vec![Value::I64(3), Value::Null, Value::Null, Value::Null],
    ]);
    assert_eq!(rows(&mut session, "SELECT ST_Equals(ST_Union(DISTINCT g) FILTER (WHERE zone_id = 1), ST_Union(
        ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'),
        ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))')
    )) FROM parcels").await, [vec![Value::Bool(true)]]);
    // Pure read-only geometry accessors over SQL.
    assert_eq!(rows(&mut session, "SELECT
        ST_XMin(g), ST_YMin(g), ST_XMax(g), ST_YMax(g),
        ST_NumGeometries(g), ST_NPoints(g),
        ST_AsText(ST_GeometryN(g, 2)), ST_GeometryN(g, 3), ST_GeometryN(g, 0)
        FROM (VALUES (ST_GeomFromText('MULTIPOINT((170 10),(-170 20))'))) t(g)").await, [vec![
        Value::F64(170.0), Value::F64(10.0), Value::F64(-170.0), Value::F64(20.0),
        Value::I64(2), Value::I64(2),
        Value::Utf8("POINT(-170 20)".into()), Value::Null, Value::Null,
    ]]);
    assert_eq!(rows(&mut session, "SELECT
        ST_XMin(g), ST_YMin(g), ST_XMax(g), ST_YMax(g),
        ST_NumGeometries(g), ST_NPoints(g), ST_GeometryN(g, 1)
        FROM (VALUES (ST_GeomFromText('POINT EMPTY'))) t(g)").await, [vec![
        Value::Null, Value::Null, Value::Null, Value::Null,
        Value::I64(0), Value::I64(0), Value::Null,
    ]]);
    assert_eq!(rows(&mut session, "SELECT
        ST_GeometryType(ST_Boundary(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'))),
        ST_Equals(ST_Boundary(ST_GeomFromText('LINESTRING(0 0,1 0,1 1)')), ST_GeomFromText('MULTIPOINT((0 0),(1 1))')),
        ST_IsEmpty(ST_Boundary(ST_MakePoint(1, 2))),
        ST_Boundary(NULL)").await, [vec![
        Value::Utf8("ST_LineString".into()),
        Value::Bool(true),
        Value::Bool(true),
        Value::Null,
    ]]);
    drop(session);
    placed.stop().await;
}
