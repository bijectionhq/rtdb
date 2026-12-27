#![recursion_limit = "256"]

use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_format::spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_session::node_runtime::NodeServices;
use rtdb_session::session::{AccessSettings, AutonomousTxOptions, ReadWriteSettings, Session, TransactionSettings};
use rtdb_tx::{SqlArguments, TxOp, transact::{CatalogEffect, Declaration, SideIndexDeclaration}};
use rtdb_value::{error::Result, id::TableRef, ordered::StructFields, value::Value};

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
            prepare: None, name: "areas_shape".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
            partition_columns: Vec::new(), spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        }),
    }]).await;
    assert!(matches!(declared.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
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
