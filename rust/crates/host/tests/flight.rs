#![recursion_limit = "256"]
use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::{Action, FlightDescriptor, FlightInfo, flight_service_client::FlightServiceClient, sql::{Any, ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, ActionEndTransactionRequest, CommandGetCatalogs, CommandGetSqlInfo, CommandGetTables, CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementIngest, CommandStatementQuery, CommandStatementUpdate, EndTransaction, ProstMessageExt}};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use rtdb_auth::{AuthConfig, Authenticator, Secret};
use rtdb_budget::memory::MemoryBudget;
use rtdb_flight_sql::{FlightPorts, FlightTransport};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use tonic::{Request, Status, metadata::MetadataMap};

mod fixtures;

fn parallel_transport() -> FlightTransport {
    FlightTransport {
        analytical: rtdb_wire::analytical::AnalyticalSettings::ReadWrite { parallel_slices: 4, endpoints: Vec::new() },
        ..Default::default()
    }
}

#[path = "flight/adapter.rs"]
mod adapter;

#[path = "flight_support/multi.rs"]
mod support;
#[path = "support/storage_law.rs"]
mod storage_law;
use support::{DEFAULT_DATABASE, FlightServer, ManualClock, Metrics, Running, pool_sessions};

#[path = "flight_support/client.rs"]
mod flight_client;
use flight_client::Client;

impl Client {
    async fn connect(server: &FlightServer, basic: Option<&str>) -> Self {
        Self::connect_with_database(server, basic, None).await
    }
    async fn connect_with_database(server: &FlightServer, basic: Option<&str>, database: Option<&str>) -> Self {
        Self::connect_with_peer(server, basic, database, None).await
    }

    async fn connect_with_peer(server: &FlightServer, basic: Option<&str>, database: Option<&str>, proof: Option<&str>) -> Self {
        Self::handshake(server, basic, database, proof).await
    }

    async fn handshake(server: &FlightServer, basic: Option<&str>, database: Option<&str>, proof: Option<&str>) -> Self {
        let channel = server.channel().await;
        let client = FlightServiceClient::new(channel); let mut this = Self { client, headers: MetadataMap::new() };
        if let Some(basic) = basic { use base64::Engine; this.headers.insert("authorization", format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(basic)).parse().unwrap()); }
        this.headers.insert("x-rtdb-database", database.unwrap_or(DEFAULT_DATABASE).parse().unwrap());
        let mut request = this.request(futures::stream::iter(vec![arrow_flight::HandshakeRequest::default()]));
        if let Some(proof) = proof {
            request.metadata_mut().insert(rtdb_flight_sql::FORWARDED_PEER_HEADER, proof.parse().unwrap());
        }
        let response = this.client.handshake(request).await.unwrap();
        if let Some(cookie) = response.metadata().get("set-cookie") { this.headers.insert("cookie", cookie.clone()); }
        if let Some(auth) = response.metadata().get("authorization") { this.headers.insert("authorization", auth.clone()); }
        let _: Vec<_> = response.into_inner().try_collect().await.unwrap(); this
    }
    async fn begin(&mut self) -> Bytes {
        let response = self.action("BeginTransaction", ActionBeginTransactionRequest {}.as_any().encode_to_vec().into()).await.unwrap();
        Any::decode(response[0].body.as_ref()).unwrap().unpack::<ActionBeginTransactionResult>().unwrap().unwrap().transaction_id
    }
    async fn end(&mut self, handle: Bytes, commit: bool) -> std::result::Result<(), Status> {
        self.action("EndTransaction", ActionEndTransactionRequest { transaction_id: handle, action: if commit { EndTransaction::Commit } else { EndTransaction::Rollback } as i32 }.as_any().encode_to_vec().into()).await.map(|_| ())
    }
    async fn info(&mut self, sql: &str, transaction_id: Option<Bytes>) -> FlightInfo {
        let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery { query: sql.into(), transaction_id }.as_any().encode_to_vec());
        let request = self.request(descriptor); self.client.get_flight_info(request).await.unwrap().into_inner()
    }
    async fn redeem(&mut self, info: &FlightInfo) -> Vec<RecordBatch> {
        let request = self.request(info.endpoint[0].ticket.clone().unwrap()); let input = self.client.do_get(request).await.unwrap().into_inner();
        arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(input.map_err(Into::into)).try_collect().await.unwrap()
    }
    async fn query(&mut self, sql: &str) -> Vec<RecordBatch> { let info = self.info(sql, None).await; self.redeem(&info).await }
    async fn update(&mut self, sql: &str, tx: Option<Bytes>) {
        let descriptor = FlightDescriptor::new_cmd(CommandStatementUpdate { query: sql.into(), transaction_id: tx }.as_any().encode_to_vec());
        let data = arrow_flight::FlightData { flight_descriptor: Some(descriptor), ..Default::default() };
        let request = self.request(futures::stream::iter(vec![data])); let output: Vec<_> = self.client.do_put(request).await.unwrap().into_inner().try_collect().await.unwrap();
        assert_eq!(arrow_flight::sql::DoPutUpdateResult::decode(output[0].app_metadata.as_ref()).unwrap().record_count, -1);
    }
    async fn refused(&mut self, sql: &str, transaction_id: Option<Bytes>) -> Status {
        let command = CommandStatementUpdate { query: sql.into(), transaction_id };
        let data = arrow_flight::FlightData { flight_descriptor: Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec())), ..Default::default() };
        let request = self.request(futures::stream::iter(vec![data]));
        match self.client.do_put(request).await {
            Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        }
    }
    async fn shown(&mut self, name: &str) -> String {
        self.query(&format!("SHOW {name}")).await[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0).to_owned()
    }
    async fn prepare(&mut self, sql: &str, transaction_id: Option<Bytes>) -> ActionCreatePreparedStatementResult {
        let response = self.action("CreatePreparedStatement", ActionCreatePreparedStatementRequest { query: sql.into(), transaction_id }.as_any().encode_to_vec().into()).await.unwrap();
        Any::decode(response[0].body.as_ref()).unwrap().unpack().unwrap().unwrap()
    }
    async fn upload<M: ProstMessageExt>(&mut self, command: M, batches: Vec<RecordBatch>) {
        self.try_upload(command, batches).await.unwrap();
    }
    async fn try_upload<M: ProstMessageExt>(&mut self, command: M, batches: Vec<RecordBatch>) -> std::result::Result<(), Status> {
        let schema = batches[0].schema(); let mut data = arrow_flight::utils::batches_to_flight_data(schema.as_ref(), &batches).unwrap();
        data[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        let request = self.request(futures::stream::iter(data));
        self.client.do_put(request).await?.into_inner().try_collect::<Vec<_>>().await.map(drop)
    }
}
fn integer(batch: &RecordBatch, column: usize, row: usize) -> i64 { batch.column(column).as_any().downcast_ref::<Int64Array>().unwrap().value(row) }
fn arguments(values: Vec<i64>) -> RecordBatch { RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("any-client-name", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(values))]).unwrap() }

#[tokio::test]
async fn flight_sql_query_spans_follow_the_session_application_name() {
    let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(32, true, false).unwrap();
    let running = Running::start_with_tracer(None, FlightTransport::default(), &[], Some(tracer.clone())).await;
    let mut client = Client::connect(&running.server, None).await;
    let default_query = "SELECT 42::BIGINT AS flight_default";
    let named_query = "SELECT 43::BIGINT AS flight_named";
    assert_eq!(integer(&client.query(default_query).await[0], 0, 0), 42);
    client.update("SET application_name = 'flight-importer'", None).await;
    assert_eq!(integer(&client.query(named_query).await[0], 0, 0), 43);
    drop(client);
    running.stop().await;
    tracer.close();
    let mut names: Vec<String> = Vec::new();
    while let Some(span) = receiver.next().await {
        assert!(span.attributes().all(|(_, value)| !value.contains("BIGINT")), "a span names no statement text");
        if span.name == "rtdb.query" {
            names.extend(span.attributes().find_map(|(name, value)| (name == "application.name").then(|| value.to_owned())));
        }
    }
    names.dedup();
    assert_eq!(names, ["RTDB Flight SQL", "flight-importer"]);
}

#[tokio::test]
async fn zero_fetch_in_both_union_branches_leaves_the_cte_rows_unread() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO numbers (_id, n) VALUES (1, 0), (2, 1)", None).await;
    let batches = client.query("WITH cte AS (SELECT 1 / n AS v FROM numbers)
        (SELECT * FROM cte LIMIT 0) UNION ALL (SELECT * FROM cte LIMIT 0)").await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    drop(client);
    running.stop().await;
}

#[path = "support/placed.rs"]
mod spatial_fixture;

mod spatial_sql {
    use super::{Metrics, TableRef, spatial_fixture};
    use rtdb_columnar::read_value;
    use rtdb_format_keys::spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1};
    use rtdb_session::session::Session;
    use rtdb_tx::transact::{CatalogEffect, Declaration, SideIndexDeclaration};
    use rtdb_storage_encoding::{id::Keyword, ordered::StructFields, value::Value};
    use std::sync::Arc;

    fn point(x: f64) -> Value {
        let mut bytes = vec![0, 1, 1, 0, 0, 0];
        bytes.extend_from_slice(&x.to_le_bytes());
        bytes.extend_from_slice(&0f64.to_le_bytes());
        Value::Binary(bytes)
    }

    async fn fixture() -> (spatial_fixture::Placed, Session) {
        let services = rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(Metrics));
        let placed = spatial_fixture::Placed::start(services).await;
        let declaration = placed.transact("rtdb", [CatalogEffect::Declare {
            table: TableRef::new("public", "places"),
            change: Declaration::SideIndex(SideIndexDeclaration {
                name: "places_shape".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
                partition_columns: vec!["district".into()], spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
            }),
        }]).await;
        assert!(matches!(declaration.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
        let row = |id, shape| StructFields::from([
            ("_id".into(), Value::I64(id)), ("shape".into(), shape),
            ("district".into(), Value::I64(if id == 14 { 2 } else { 1 })),
            ("lon".into(), match id { 1 => Value::F64(0.), 2 => Value::F64(20.), _ => Value::Null }),
            ("lat".into(), if id <= 2 { Value::F64(0.) } else { Value::Null }),
        ]);
        let empty = Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]);
        placed.put("rtdb", "origins", vec![
            row(1, point(0.)), row(2, point(20.)), row(3, Value::Null), row(4, empty.clone()),
        ]).await;
        placed.put("rtdb", "places", vec![
            row(10, point(0.)), row(11, point(0.01)), row(12, Value::Null), row(13, empty),
        ]).await;
        placed.flush("rtdb").await;
        placed.compact_all("rtdb").await;
        placed.put("rtdb", "places", vec![row(14, point(0.))]).await;
        let session = placed.node.session("rtdb", spatial_fixture::eraser().await).unwrap();
        (placed, session)
    }

    async fn rows(session: &mut Session, sql: &str, args: Vec<Value>) -> Vec<Vec<Value>> {
        let mut cursor = session.query_sql(sql, args).await.unwrap();
        let mut result = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                result.push((0..batch.num_columns()).map(|col| {
                    read_value(batch.schema().field(col), batch.column(col).as_ref(), row).unwrap()
                }).collect());
            }
        }
        result
    }

    async fn paths(session: &mut Session, sql: &str, args: Vec<Value>, expected: &[&str], apply: Option<&str>) {
        for (command, key) in [("EXPLAIN", "access-path"), ("EXPLAIN ANALYZE", "scan_access_path")] {
            let report = rows(session, &format!("{command} {sql}"), args.clone()).await;
            let paths = report.iter().filter_map(|row| match &row[2] {
                Value::Struct(fields) => match fields.get(key) {
                    Some(Value::Utf8(path)) => Some(path.as_str()),
                    _ => None,
                },
                _ => None,
            }).collect::<Vec<_>>();
            assert_eq!(paths, expected, "{command} {sql}: {report:?}");
            if let Some(op) = apply {
                assert!(report.iter().any(|row| row[1] == Value::Keyword(Keyword::from_name(op))), "{report:?}");
            }
        }
    }

    #[tokio::test]
    async fn explain_follows_spatial_claims_and_literal_point_precedence() {
        let (placed, mut session) = fixture().await;
        for (suffix, args, expected) in [
            ("WHERE ST_Intersects(shape, $1)", vec![point(0.)], "side-index"),
            ("WHERE SPATIAL_DISTANCE(shape, $1) <= 1200", vec![point(0.)], "side-index"),
            ("WHERE 1200 > SPATIAL_DISTANCE($1, shape)", vec![point(0.)], "side-index"),
            ("ORDER BY ST_Distance(shape, $1) LIMIT 2", vec![point(0.)], "side-index"),
            ("ORDER BY ST_Distance(shape, $1) LIMIT $2", vec![point(0.), Value::I64(2)], "side-index"),
            ("ORDER BY SPATIAL_DISTANCE(shape, ST_MakePoint(0, 0)) ASC NULLS LAST LIMIT 2 OFFSET 1", vec![], "side-index"),
            ("WHERE district = 1 ORDER BY SPATIAL_DISTANCE(shape, $1) LIMIT 2", vec![point(0.)], "side-index"),
            ("WHERE _id > 10 ORDER BY ST_Distance(shape, $1) LIMIT 2", vec![point(0.)], "side-index"),
            ("WHERE _id = 10 AND ST_Intersects(shape, $1)", vec![point(0.)], "points"),
            ("WHERE _id = 10", vec![], "points"),
            ("ORDER BY ST_Distance(shape, $1)", vec![point(0.)], "table-scan"),
            ("ORDER BY ST_Distance(shape, $1) DESC NULLS LAST LIMIT 2", vec![point(0.)], "table-scan"),
            ("ORDER BY ST_Distance(shape, $1) ASC NULLS FIRST LIMIT 2", vec![point(0.)], "table-scan"),
        ] {
            paths(&mut session, &format!("SELECT _id FROM places {suffix}"), args, &[expected], None).await;
        }
        let sql = "SELECT _id FROM places ORDER BY ST_Distance(shape, $1), _id LIMIT $2";
        assert_eq!(rows(&mut session, sql, vec![point(0.), Value::I64(2)]).await,
                   [vec![Value::I64(10)], vec![Value::I64(14)]]);
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places WHERE SPATIAL_DISTANCE(shape, $1) <= 1200 ORDER BY _id", vec![point(0.)]).await,
            [10, 11, 14].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places WHERE 1200 > SPATIAL_DISTANCE($1, shape) ORDER BY _id", vec![point(0.)]).await,
            [10, 11, 14].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places ORDER BY ST_Distance(shape, $1), _id LIMIT 2 OFFSET 1", vec![point(0.)]).await,
            [14, 11].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places ORDER BY SPATIAL_DISTANCE(shape, ST_MakePoint(0, 0)), _id LIMIT 5", vec![]).await,
            [10, 14, 11, 12, 13].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places WHERE district = 1 ORDER BY SPATIAL_DISTANCE(shape, $1), _id LIMIT 2", vec![point(0.)]).await,
            [10, 11].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places WHERE _id > 10 ORDER BY ST_Distance(shape, $1), _id LIMIT 2", vec![point(0.)]).await,
            [14, 11].map(|id| vec![Value::I64(id)]),
        );
        let aliased = "SELECT _id, ST_Distance(shape, $1) AS d FROM places ORDER BY d, _id + 1 LIMIT 2";
        paths(&mut session, aliased, vec![point(0.)], &["side-index"], None).await;
        assert_eq!(
            rows(&mut session, aliased, vec![point(0.)]).await,
            [vec![Value::I64(10), Value::F64(0.)], vec![Value::I64(14), Value::F64(0.)]],
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places ORDER BY ST_Distance(shape, $1) ASC NULLS FIRST, _id LIMIT 2", vec![point(0.)]).await,
            [12, 13].map(|id| vec![Value::I64(id)]),
        );
        assert_eq!(
            rows(&mut session, "SELECT _id FROM places ORDER BY ST_Distance(shape, $1) DESC NULLS LAST, _id LIMIT 2", vec![point(0.)]).await,
            [11, 10].map(|id| vec![Value::I64(id)]),
        );
        placed.stop().await;
    }

    #[tokio::test]
    async fn malformed_geometry_still_errors_under_bounded_distance_order() {
        let (placed, mut session) = fixture().await;
        placed.put("rtdb", "places", vec![StructFields::from([
            ("_id".into(), Value::I64(15)),
            ("shape".into(), Value::Binary(vec![9])),
            ("district".into(), Value::I64(1)),
        ])]).await;
        placed.flush("rtdb").await;
        let sql = "SELECT _id FROM places ORDER BY ST_Distance(shape, $1) LIMIT 1";
        let report = rows(&mut session, &format!("EXPLAIN {sql}"), vec![point(0.)]).await;
        assert!(report.iter().any(|row| matches!(&row[2], Value::Struct(fields)
            if matches!(fields.get("access-path"), Some(Value::Utf8(path)) if path == "side-index"))), "{report:?}");
        let error = match session.query_sql(sql, vec![point(0.)]).await {
            Err(error) => error,
            Ok(mut cursor) => loop {
                match cursor.next_batch().await {
                    Err(error) => break error,
                    Ok(Some(_)) => continue,
                    Ok(None) => panic!("malformed stored geometry was skipped"),
                }
            },
        };
        assert_eq!(error.code.name, "rtdb.spatial/invalid");
        placed.stop().await;
    }

    #[tokio::test]
    async fn materialized_spatial_filter_is_claimed_once_and_replayed_by_both_references() {
        let (placed, mut session) = fixture().await;
        let sql = "WITH hits AS MATERIALIZED (SELECT _id AS place FROM places WHERE ST_Intersects(shape, $1)),
                        again AS MATERIALIZED (SELECT place FROM hits)
                   SELECT place FROM hits UNION ALL SELECT place FROM again ORDER BY place";
        paths(&mut session, sql, vec![point(0.)], &["side-index"], None).await;
        assert_eq!(rows(&mut session, sql, vec![point(0.)]).await, [10, 10, 14, 14].map(|id| vec![Value::I64(id)]));
        assert!(rows(&mut session, sql, vec![point(20.)]).await.is_empty());
        placed.stop().await;
    }

    #[tokio::test]
    async fn indexed_left_input_preserves_written_output_order_and_left_join_direction() {
        let (placed, mut session) = fixture().await;
        let sql = "SELECT b._id AS place, a._id AS origin FROM places b INNER JOIN origins a
                   ON ST_Intersects(b.shape, a.shape) ORDER BY place";
        assert_eq!(rows(&mut session, sql, vec![]).await, [10, 14].map(|id| vec![Value::I64(id), Value::I64(1)]));
        paths(&mut session, sql, vec![], &["table-scan", "side-index"], Some("apply-cross-join")).await;
        let left = sql.replace("INNER JOIN", "LEFT JOIN");
        paths(&mut session, &left, vec![], &["table-scan", "table-scan"], None).await;
        assert_eq!(rows(&mut session, &left, vec![]).await, [10, 11, 12, 13, 14].map(|id| {
            vec![Value::I64(id), if matches!(id, 10 | 14) { Value::I64(1) } else { Value::Null }]
        }));
        for (on, ids) in [
            ("ST_Intersects(b.shape, a.shape)", vec![10, 14]),
            ("SPATIAL_DISTANCE(b.shape, a.shape) <= 1200 AND b.district = 1", vec![10, 11]),
            ("1200 > SPATIAL_DISTANCE(a.shape, b.shape)", vec![10, 11, 14]),
        ] {
            let right = format!(
                "SELECT b._id AS place, a._id AS origin FROM places b RIGHT JOIN origins a ON {on} ORDER BY origin, place"
            );
            paths(&mut session, &right, vec![], &["table-scan", "side-index"], Some("apply-left-join")).await;
            let mut expected = ids.iter().map(|&id| vec![Value::I64(id), Value::I64(1)]).collect::<Vec<_>>();
            expected.extend((2..=4).map(|id| vec![Value::Null, Value::I64(id)]));
            assert_eq!(rows(&mut session, &right, vec![]).await, expected, "{right}");
        }
        placed.stop().await;
    }

    #[tokio::test]
    async fn distance_nulls_and_invalid_bounds_keep_the_scalar_outcome() {
        let (placed, mut session) = fixture().await;
        let sql = "SELECT _id FROM places WHERE ST_DWithin(shape, $1, $2)";
        assert!(rows(&mut session, sql, vec![point(0.), Value::Null]).await.is_empty());
        assert!(rows(&mut session, sql, vec![Value::Null, Value::I64(-1)]).await.is_empty());
        for radius in [Value::I64(-1), Value::F64(f64::NAN)] {
            let error = match session.query_sql(sql, vec![point(0.), radius]).await {
                Err(error) => error,
                Ok(mut cursor) => loop {
                    match cursor.next_batch().await {
                        Err(error) => break error,
                        Ok(Some(_)) => continue,
                        Ok(None) => panic!("invalid ST_DWithin radius was accepted"),
                    }
                },
            };
            assert_eq!(error.code.name, "rtdb.spatial/invalid");
        }
        placed.stop().await;
    }

    #[tokio::test]
    async fn spatial_probes_preserve_matches_residuals_and_left_null_extensions() {
        let (placed, mut session) = fixture().await;
        for (operation, args) in [("'disjoint'", vec![]), ("$1", vec![Value::Utf8("intersects".into())])] {
            let sql = format!("SELECT a._id FROM origins a JOIN places b ON SPATIAL_MATCH(b.shape, a.shape, {operation})");
            paths(&mut session, &sql, args, &["table-scan", "table-scan"], None).await;
        }
        for (on, args, ids) in [
            ("ST_Intersects(a.shape, b.shape)", vec![], vec![10, 14]),
            ("ST_DWithin(a.shape, b.shape, $1)", vec![Value::I64(1200)], vec![10, 11, 14]),
            ("ST_Distance(a.shape, b.shape) <= 1200", vec![], vec![10, 11, 14]),
            ("SPATIAL_DISTANCE(a.shape, b.shape) <= 1200", vec![], vec![10, 11, 14]),
            ("$1 > ST_Distance(b.shape, a.shape)", vec![Value::I64(1200)], vec![10, 11, 14]),
            ("$1 > SPATIAL_DISTANCE(b.shape, a.shape)", vec![Value::I64(1200)], vec![10, 11, 14]),
            ("ST_Distance(b.shape, a.shape) < 0", vec![], vec![]),
            ("0 >= ST_Distance(ST_MakePoint(a.lon, a.lat), b.shape)", vec![], vec![10, 14]),
            ("0 >= SPATIAL_DISTANCE(ST_MakePoint(a.lon, a.lat), b.shape)", vec![], vec![10, 14]),
            ("ST_Intersects(ST_MakePoint(a.lon, a.lat), b.shape)", vec![], vec![10, 14]),
            ("ST_Intersects(a.shape, b.shape) AND b.district = a.district", vec![], vec![10]),
            ("ST_Intersects(a.shape, b.shape) AND b.district = 2", vec![], vec![14]),
            ("SPATIAL_MATCH(a.shape, b.shape, 'intersects')", vec![], vec![10, 14]),
            ("ST_Intersects(b.shape, a.shape) AND b._id > a._id + 9", vec![], vec![14]),
        ] {
            for (join, op) in [("INNER", "apply-cross-join"), ("LEFT", "apply-left-join")] {
                let sql = format!("SELECT a._id AS origin, b._id AS place FROM origins a {join} JOIN places b ON {on} ORDER BY origin, place");
                let mut expected = ids.iter().map(|&id| vec![Value::I64(1), Value::I64(id)]).collect::<Vec<_>>();
                if join == "LEFT" {
                    expected.extend((2..=4).map(|id| vec![Value::I64(id), Value::Null]));
                }
                assert_eq!(rows(&mut session, &sql, args.clone()).await, expected, "{sql}");
                paths(&mut session, &sql, args.clone(), &["table-scan", "side-index"], Some(op)).await;
            }
        }
        placed.stop().await;
    }
}

#[tokio::test]
async fn a_flight_read_that_loses_a_file_before_its_first_batch_restarts_and_delivers_each_row_once() {
    let (files, side_indexes) = fixtures::lost_file::losing_search();
    let running = Running::start_with_side_indexes(side_indexes).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("CREATE SEARCH INDEX notes_title ON notes (title)", None).await;
    client.update("INSERT INTO notes (_id, title) VALUES (1, 'note one'), (2, 'note two')", None).await;
    running.flush(DEFAULT_DATABASE).await;
    let info = client.info("SELECT _id FROM notes WHERE MATCH(title, 'note') ORDER BY _id", None).await;
    files.arm();
    let batches = client.redeem(&info).await;
    assert_eq!(files.lost.load(Ordering::SeqCst), 1);
    let ids: Vec<i64> = batches.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| integer(batch, 0, row))).collect();
    assert_eq!(ids, [1, 2]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn routed_metadata_carries_the_origin_keeper_witness() {
    use rtdb_grpc::origin::DELEGATION_HEADER;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for command in [CommandGetCatalogs {}.as_any(), CommandGetTables::default().as_any()] {
        let request = client.request(FlightDescriptor::new_cmd(command.encode_to_vec()));
        let info = client.client.get_flight_info(request).await.unwrap().into_inner();
        let mut request = client.request(info.endpoint[0].ticket.clone().unwrap());
        request.metadata_mut().insert(DELEGATION_HEADER, "forward".parse().unwrap());
        let reply = client.client.do_get(request).await.unwrap();
        let witness = reply.metadata().get(DELEGATION_HEADER).unwrap().to_str().unwrap();
        assert!(rtdb_database::delivery::parse_relay_witness_header(witness).is_some());
        assert!(reply.into_inner().message().await.unwrap().is_some());
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn placed_flight_sessions_scope_catalogs_tickets_and_handles_to_their_attachment() {
    let running = Running::start_with_placements(None, FlightTransport::default(), &["first", "second"]).await;
    let mut first = Client::connect_with_database(&running.server, None, Some("first")).await;
    let mut second = Client::connect_with_database(&running.server, None, Some("second")).await;
    first.headers.remove("x-rtdb-database");
    second.headers.remove("x-rtdb-database");
    let catalogs = FlightDescriptor::new_cmd(CommandGetCatalogs {}.as_any().encode_to_vec());
    let first_catalogs = first.client.get_flight_info(first.request(catalogs.clone())).await.unwrap().into_inner();
    let batches = first.redeem(&first_catalogs).await;
    let names = batches[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(names.iter().collect::<Vec<_>>(), [Some("first")]);

    let mut switched = first.request(catalogs.clone());
    switched.metadata_mut().insert("x-rtdb-database", "second".parse().unwrap());
    assert_eq!(first.client.get_flight_info(switched).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    let info = first.info("SELECT 42::BIGINT AS n", None).await;
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    assert_eq!(second.client.do_get(second.request(ticket)).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(integer(&first.redeem(&info).await[0], 0, 0), 42);

    let transaction = first.begin().await;
    assert_eq!(second.end(transaction.clone(), false).await.unwrap_err().code(), tonic::Code::NotFound);
    first.end(transaction, false).await.unwrap();

    let prepared = first.prepare("SELECT 7::BIGINT AS n", None).await.prepared_statement_handle;
    let statement = FlightDescriptor::new_cmd(CommandPreparedStatementQuery { prepared_statement_handle: prepared.clone() }.as_any().encode_to_vec());
    assert_eq!(second.client.get_flight_info(second.request(statement.clone())).await.unwrap_err().code(), tonic::Code::NotFound);
    second.action("ClosePreparedStatement", ActionClosePreparedStatementRequest { prepared_statement_handle: prepared }.as_any().encode_to_vec().into()).await.unwrap();
    let result = first.client.get_flight_info(first.request(statement)).await.unwrap().into_inner();
    assert_eq!(integer(&first.redeem(&result).await[0], 0, 0), 7);

    running.detach("first").await;
    running.attach("first").await;
    assert_eq!(first.client.get_flight_info(first.request(catalogs)).await.unwrap_err().code(), tonic::Code::Unavailable);
    let mut replacement = Client::connect_with_database(&running.server, None, Some("first")).await;
    assert_eq!(integer(&replacement.query("SELECT 9::BIGINT AS n").await[0], 0, 0), 9);
    running.stop().await;
}

#[tokio::test]
async fn unsigned_parameters_and_documents_are_signed_and_refused_above_the_signed_range() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let unsigned = |value| RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("any-name", DataType::UInt64, true)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![value]))]).unwrap();
    let query = client.prepare("SELECT ? AS n", None).await;
    for value in [Some(7), None] {
        client.upload(CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle.clone() }, vec![unsigned(value)]).await;
        let descriptor = FlightDescriptor::new_cmd(CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle.clone() }.as_any().encode_to_vec());
        let request = client.request(descriptor);
        let info = client.client.get_flight_info(request).await.unwrap().into_inner();
        assert_eq!(info.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::UInt64);
        let rows = client.redeem(&info).await;
        assert_eq!(rows[0].schema().field(0).data_type(), &DataType::Int64);
        let expected = value.map(|_| rtdb_storage_encoding::value::Value::I64(7)).unwrap_or(rtdb_storage_encoding::value::Value::Null);
        assert_eq!(rtdb_columnar::read_value(rows[0].schema().field(0), rows[0].column(0).as_ref(), 0).unwrap(), expected);
    }
    let update = client.prepare("INSERT INTO docs (_id,v) VALUES (1,?)", None).await;
    client.upload(CommandPreparedStatementUpdate { prepared_statement_handle: update.prepared_statement_handle.clone() }, vec![unsigned(Some(7))]).await;
    assert_eq!(integer(&client.query("SELECT v FROM docs").await[0], 0, 0), 7);
    let bulk = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::UInt64, false), Field::new("v", DataType::UInt64, false)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![7])), Arc::new(arrow_array::UInt64Array::from(vec![7]))]).unwrap();
    client.upload(CommandStatementIngest { table: "bulk_unsigned".into(), ..Default::default() }, vec![bulk]).await;
    let rows = client.query("SELECT _id,v FROM bulk_unsigned").await;
    assert_eq!((integer(&rows[0], 0, 0), integer(&rows[0], 1, 0)), (7, 7));
    for (command, lost) in [
        (CommandPreparedStatementUpdate { prepared_statement_handle: update.prepared_statement_handle }.as_any(), unsigned(Some(u64::MAX))),
        (CommandStatementIngest { table: "bulk_unsigned".into(), ..Default::default() }.as_any(), RecordBatch::try_from_iter([
            ("_id", Arc::new(Int64Array::from(vec![8])) as arrow_array::ArrayRef), ("v", Arc::new(arrow_array::UInt64Array::from(vec![1 << 63])) as arrow_array::ArrayRef),
        ]).unwrap()),
    ] {
        let mut data = arrow_flight::utils::batches_to_flight_data(lost.schema().as_ref(), [&lost]).unwrap();
        data[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command.encode_to_vec()));
        let request = client.request(futures::stream::iter(data));
        let error = match client.client.do_put(request).await {
            Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("above the largest signed integer of 64 bits"), "{}", error.message());
    }
    assert_eq!(integer(&client.query("SELECT COUNT(*) AS n FROM bulk_unsigned").await[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn ticket_basis_is_immutable_and_update_ticket_redemption_is_effect_free() {
    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let update = client.info("INSERT INTO docs (_id,n) VALUES (1,10)", None).await; assert!(client.redeem(&update).await.is_empty()); assert!(client.redeem(&update).await.is_empty());
    let before = client.info("SELECT count(*) AS n FROM docs", None).await; client.update("INSERT INTO docs (_id,n) VALUES (2,20)", None).await;
    assert_eq!(integer(&client.redeem(&before).await[0], 0, 0), 1); assert_eq!(integer(&client.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 2);
    running.stop().await;
}

/// The copy is the first statement after the expiry, so its own transaction's time judges the row: the database last
/// committed while the row was alive. The count that follows reads at the copy's commit.
#[tokio::test]
async fn flight_sql_counts_and_copies_no_row_whose_lifetime_ended() {
    use rtdb_typed_model::{
        model::{ColumnDef, ColumnType, TableDef, TableName, Value}, submit::{Instant, Mutation, PutRow, Submit, Term},
    };

    let running = Running::start(None, parallel_transport()).await;
    let mut client = Client::connect(&running.server, None).await;
    let seat = running.seat(DEFAULT_DATABASE);
    let handle = seat.handle().as_ref();
    let epoch = handle.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "sessions").unwrap();
    let expires = running.node.now().0 + 60_000_000;
    let put = |id: &[u8], n, expires: Option<i64>| Mutation::Put { table: table.clone(), row: PutRow {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"home".to_vec(), suffix: id.to_vec() }, units: Default::default(),
        valid_from: None, valid_to: None, expires: expires.map(Instant::At),
        columns: [("n".to_owned(), Term::Value(Value::Int64(n)))].into(),
    } };
    let define = Mutation::Define(TableDef {
        table: table.clone(), columns: vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
    });
    for (key, ops) in [(1, vec![define]), (2, vec![put(b"brief", 1, Some(expires)), put(b"lasting", 2, None)])] {
        let submit = Submit {
            blinding: None, guards: vec![], within: None, ops,
            database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(running.database_id(DEFAULT_DATABASE))).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![key; 16]).unwrap(),
        };
        handle.adapter_submit(epoch, [7; 32], submit, None, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
    }
    assert_eq!(integer(&client.query("SELECT count(*) AS n FROM app.sessions").await[0], 0, 0), 2);
    let before = client.info("SELECT n FROM app.sessions", None).await;
    assert_eq!(before.endpoint.len(), 4);
    let mut held = endpoint_rows(&mut client, &before, 0).await;

    running.advance(Duration::from_secs(61));
    client.update("INSERT INTO copies (_id, n) SELECT _id, n FROM app.sessions", None).await;
    for endpoint in 1..4 { held.extend(endpoint_rows(&mut client, &before, endpoint).await); }
    held.sort_unstable();
    assert_eq!(held, [[1], [2]], "every endpoint judges a lifetime at the cut of the query");
    let copies = client.query("SELECT n FROM copies ORDER BY n").await;
    assert_eq!(copies.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(integer(&copies[0], 0, 0), 2);
    assert_eq!(integer(&client.query("SELECT count(*) AS n FROM app.sessions").await[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn sql_and_xtql_show_the_backfill_of_a_typed_column_from_its_definition_on() {
    use rtdb_typed_model::{
        model::{ColumnDef, ColumnType, TableDef, TableName, Value}, submit::{Mutation, PutRow, Submit, Term},
    };

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let seat = running.seat(DEFAULT_DATABASE);
    let handle = seat.handle().as_ref();
    let epoch = handle.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(running.database_id(DEFAULT_DATABASE))).bytes();
    let table = TableName::new("app", "notes").unwrap();
    let column = |name: &str, nullable, backfill| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable, backfill };
    let define = |columns| Mutation::Define(TableDef {
        table: table.clone(), columns, indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    let put = |id: &[u8], cells: &[(&str, Value)]| Mutation::Put { table: table.clone(), row: PutRow {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"home".to_vec(), suffix: id.to_vec() }, units: Default::default(),
        valid_from: None, valid_to: None, expires: None,
        columns: cells.iter().map(|(name, value)| ((*name).to_owned(), Term::Value(value.clone()))).collect(),
    } };
    let submit = async |key: u8, ops| {
        let submit = Submit {
            blinding: None, guards: vec![], within: None, ops, database_id,
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![key; 16]).unwrap(),
        };
        handle.adapter_submit(epoch, [7; 32], submit, None, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
    };
    client.update("INSERT INTO other (_id) VALUES (1)", None).await;
    let undefined = seat.maintenance().applied_head().await.unwrap().cut();
    submit(1, vec![define(vec![column("n", false, None)])]).await;
    submit(2, vec![put(b"a", &[("n", Value::Int64(1))]), put(b"b", &[("n", Value::Int64(2))])]).await;
    let before = seat.maintenance().applied_head().await.unwrap().cut();
    let every = "SELECT * FROM app.notes ORDER BY n";
    let (old, old_columns) = {
        let info = client.info(every, None).await;
        (client.redeem(&info).await, info.try_decode_schema().unwrap())
    };
    submit(3, vec![define(vec![
        column("n", false, None), column("late", false, Some(Value::Int64(7))), column("soft", true, Some(Value::Int64(9))),
    ])]).await;

    let all = "SELECT n, late, soft FROM app.notes ORDER BY n";
    let rows = |batches: &[RecordBatch]| -> Vec<Vec<Option<i64>>> {
        batches.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| (0..batch.num_columns()).map(|column| {
            let cells = batch.column(column);
            (!cells.is_null(row)).then(|| integer(batch, column, row))
        }).collect())).collect()
    };
    assert_eq!(rows(&client.query(all).await), [[Some(1), Some(7), Some(9)], [Some(2), Some(7), Some(9)]], "no row stores the columns");

    submit(4, vec![put(b"c", &[("n", Value::Int64(3)), ("late", Value::Int64(1)), ("soft", Value::Null)])]).await;
    let filled = [[Some(1), Some(7), Some(9)], [Some(2), Some(7), Some(9)], [Some(3), Some(1), None]];
    for stage in ["live", "flushed", "compacted"] {
        match stage {
            "flushed" => running.flush(DEFAULT_DATABASE).await,
            "compacted" => running.compact(DEFAULT_DATABASE).await,
            _ => {}
        }
        let info = client.info(all, None).await;
        let announced = info.clone().try_decode_schema().unwrap();
        assert!(!announced.field_with_name("late").unwrap().is_nullable(), "{stage}");
        let batches = client.redeem(&info).await;
        assert!(batches.iter().all(|batch| !batch.schema().field_with_name("late").unwrap().is_nullable()), "{stage}");
        assert_eq!(rows(&batches), filled, "{stage}");
        let prepared = client.prepare(all, None).await;
        let described = Schema::try_from(arrow_flight::IpcMessage(prepared.dataset_schema)).unwrap();
        assert!(!described.field_with_name("late").unwrap().is_nullable(), "{stage}");
        for (sql, expected) in [
            ("SELECT n FROM app.notes WHERE late = 7 ORDER BY n", vec![[Some(1)], [Some(2)]]),
            ("SELECT n FROM app.notes WHERE late IS NULL", vec![]),
            ("SELECT n FROM app.notes WHERE late = 1", vec![[Some(3)]]),
            ("SELECT n FROM app.notes WHERE late IN (2, 8)", vec![]),
            ("SELECT n FROM app.notes WHERE soft > 8 ORDER BY n", vec![[Some(1)], [Some(2)]]),
            ("SELECT n FROM app.notes WHERE soft IS NULL", vec![[Some(3)]]),
            ("SELECT n FROM app.notes WHERE n >= 2 AND soft = 9", vec![[Some(2)]]),
            ("SELECT CAST(SUM(late) AS BIGINT) FROM app.notes", vec![[Some(15)]]),
            ("SELECT a.n FROM app.notes a JOIN (VALUES (7)) AS v(k) ON a.late = v.k ORDER BY a.n", vec![[Some(1)], [Some(2)]]),
            ("SELECT late FROM app.notes ORDER BY late, n LIMIT 1", vec![[Some(1)]]),
            ("SELECT t.n FROM (XTQL ($$(-> (from :app/notes [n {:late 7}]) (return n))$$)) t ORDER BY t.n", vec![[Some(1)], [Some(2)]]),
        ] {
            assert_eq!(rows(&client.query(sql).await), expected, "{stage}: {sql}");
        }
        for (sql, nullable, count) in [
            ("SELECT late FROM app.notes WHERE n > 100", false, 0),
            ("SELECT late FROM app.notes UNION ALL SELECT late FROM app.notes", false, 6),
            ("SELECT late FROM app.notes UNION ALL SELECT soft FROM app.notes", true, 6),
            ("SELECT b.late FROM app.notes a LEFT JOIN app.notes b ON b.n = a.n + 1", true, 3),
        ] {
            let info = client.info(sql, None).await;
            let announced = info.clone().try_decode_schema().unwrap();
            assert_eq!(announced.field(0).is_nullable(), nullable, "{stage}: {sql}");
            let batches = client.redeem(&info).await;
            assert!(batches.iter().all(|batch| batch.schema().as_ref() == &announced), "{stage}: {sql}");
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), count, "{stage}: {sql}");
        }
    }
    client.update("INSERT INTO copies (_id, late, soft) SELECT n, late, soft FROM app.notes", None).await;
    assert_eq!(rows(&client.query("SELECT _id, late, soft FROM copies ORDER BY _id").await), filled);
    let first = seat.maintenance().applied_head().await.unwrap().cut();
    let written = client.query("SELECT _system_from FROM app.notes WHERE n = 3").await;
    let written = written[0].column(0).as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>().unwrap().value(0);
    let written = chrono::DateTime::from_timestamp_micros(written).unwrap().format("%Y-%m-%d %H:%M:%S%.6f+00:00");
    let past = |columns: &str| format!("SELECT {columns} FROM app.notes FOR SYSTEM_TIME AS OF TIMESTAMP '{written}' ORDER BY n");
    assert_eq!(rows(&client.query(&past("n, late, soft")).await), filled, "no table was dropped yet");
    let joined = |columns: &str| format!(
        "SELECT a.n, a.late, b.late FROM app.notes a JOIN (SELECT {columns} FROM app.notes FOR SYSTEM_TIME AS OF TIMESTAMP '{written}') b ON b.n = a.n - 1 ORDER BY a.n");
    assert_eq!(rows(&client.query(&joined("n, late")).await), [[Some(2), Some(7), Some(7)], [Some(3), Some(1), Some(7)]]);

    submit(5, vec![define(vec![
        column("n", true, None), column("late", true, Some(Value::Int64(7))), column("soft", true, Some(Value::Int64(9))),
    ])]).await;
    submit(6, vec![put(b"d", &[("n", Value::Null), ("late", Value::Null), ("soft", Value::Null)])]).await;
    submit(7, vec![Mutation::DropTable { table: table.clone(), permit: [7; 32] }]).await;
    submit(8, vec![define(vec![column("n", false, None)])]).await;
    submit(9, vec![put(b"e", &[("n", Value::Int64(5))])]).await;
    submit(10, vec![define(vec![column("n", false, None), column("late", false, Some(Value::Int64(8)))])]).await;
    let info = client.info("SELECT n, late FROM app.notes", None).await;
    assert!(info.clone().try_decode_schema().unwrap().fields().iter().all(|field| !field.is_nullable()));
    assert_eq!(rows(&client.redeem(&info).await), [[Some(5), Some(8)]], "no row of the dropped table is left");
    assert_eq!(rows(&client.query("SELECT n, late FROM app.notes FOR ALL SYSTEM_TIME").await), [[Some(5), Some(8)]]);
    let stored = [[Some(1), None], [Some(2), None], [Some(3), Some(1)]];
    assert_eq!(rows(&client.query(&past("n, late")).await), stored, "a row of the dropped table shows what it stores");

    assert_eq!(rows(&client.query(&joined("n + 3 AS n, late")).await), [[Some(5), Some(8), None]], "each scan takes the table of its own time");

    let text = || define(vec![column("n", false, None), ColumnDef { name: "late".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }]);
    submit(11, vec![Mutation::DropTable { table: table.clone(), permit: [7; 32] }]).await;
    submit(12, vec![text()]).await;
    submit(13, vec![put(b"f", &[("n", Value::Int64(6)), ("late", Value::Utf8("six".into()))])]).await;
    let second = client.query("SELECT _system_from FROM app.notes").await;
    let second = second[0].column(0).as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>().unwrap().value(0);
    let second = chrono::DateTime::from_timestamp_micros(second).unwrap().format("%Y-%m-%d %H:%M:%S%.6f+00:00");
    submit(14, vec![Mutation::DropTable { table: table.clone(), permit: [7; 32] }]).await;
    let info = client.info("SELECT * FROM app.notes", None).await;
    let dropped = info.clone().try_decode_schema().unwrap();
    assert!(dropped.field_with_name("late").is_ok() && dropped.field_with_name("soft").is_err(), "the columns of the last definition");
    assert_eq!(client.redeem(&info).await.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    submit(15, vec![text()]).await;
    let kept = client.query(&format!("SELECT n, late FROM app.notes FOR SYSTEM_TIME AS OF TIMESTAMP '{second}'")).await;
    assert_eq!(kept.iter().map(RecordBatch::num_rows).sum::<usize>(), 1, "the table of that time stored the same type");
    assert_eq!(rows(&client.query(&past("n")).await), [[Some(1)], [Some(2)], [Some(3)]]);
    for sql in [
        past("n, late"),
        format!("{} LIMIT 0", past("n, late")),
        format!("WITH cte AS ({}) (SELECT * FROM cte LIMIT 0) UNION ALL (SELECT * FROM cte LIMIT 0)", past("n, late")),
        format!("SELECT n, late FROM app.notes FOR SYSTEM_TIME AS OF TIMESTAMP '{written}' LIMIT 0"),
    ] {
        let info = client.info(&sql, None).await;
        assert_eq!(endpoint_refusal(&mut client, &info, 0).await, "rtdb.query/dropped-column-type");
    }

    let database: String = before.basis.database_id().iter().map(|byte| format!("{byte:02x}")).collect();
    client.headers.insert(rtdb_flight_sql::CUT_HEADER, format!("{database}:{}", first.basis.version().0).parse().unwrap());
    let info = client.info(all, None).await;
    let announced = info.clone().try_decode_schema().unwrap();
    assert_eq!(announced.fields().iter().map(|field| field.is_nullable()).collect::<Vec<_>>(), [false, false, true]);
    assert_eq!(rows(&client.redeem(&info).await), filled, "a cut before the drop has the cells and backfills of the first table");
    client.headers.insert(rtdb_flight_sql::CUT_HEADER, format!("{database}:{}", before.basis.version().0).parse().unwrap());
    let info = client.info(every, None).await;
    assert_eq!(info.clone().try_decode_schema().unwrap(), old_columns, "a definition later than the cut adds no column at it");
    assert_eq!(client.redeem(&info).await, old);
    let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery { query: "SELECT late FROM app.notes".into(), transaction_id: None }.as_any().encode_to_vec());
    let request = client.request(descriptor);
    assert!(client.client.get_flight_info(request).await.is_err());
    client.headers.insert(rtdb_flight_sql::CUT_HEADER, format!("{database}:{}", undefined.basis.version().0).parse().unwrap());
    let listed = client.query("SELECT table_name FROM information_schema.tables WHERE table_name IN ('notes', 'other')").await;
    assert_eq!(listed.iter().map(RecordBatch::num_rows).sum::<usize>(), 1, "a cut before the first definition has no such table");
    let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery { query: "SELECT * FROM app.notes".into(), transaction_id: None }.as_any().encode_to_vec());
    let request = client.request(descriptor);
    assert!(client.client.get_flight_info(request).await.is_err());
    running.stop().await;
}

#[tokio::test]
async fn flight_redeems_ordered_distinct_from_index_batches_at_the_ticket_basis() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("CREATE INDEX docs_candidates ON docs (world, key, label)", None).await;
    client.update("INSERT INTO docs RECORDS
        {_id: 1, world: 1, key: 'a', label: 'hidden'},
        {_id: 2, world: 1, key: 'b', label: 'public'},
        {_id: 3, world: 1, key: 'b', label: 'public'},
        {_id: 4, world: 1, key: 'c', label: 'public'}", None).await;
    running.flush(DEFAULT_DATABASE).await;

    let info = client.info("SELECT DISTINCT key FROM docs WHERE world = 1 AND label = 'public' ORDER BY key LIMIT 2", None).await;
    assert_eq!(info.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::Utf8);
    client.update("INSERT INTO docs RECORDS {_id: 5, world: 1, key: 'a', label: 'public'}", None).await;

    let batches = client.redeem(&info).await;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_columns(), 1);
    let keys = batches[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(keys.iter().collect::<Vec<_>>(), [Some("b"), Some("c")]);
    running.stop().await;
}

#[tokio::test]
async fn the_endpoints_of_a_query_give_each_row_once_and_in_order() {
    let running = Running::start(None, parallel_transport()).await;
    let mut client = Client::connect(&running.server, None).await;
    let rows: Vec<String> = (1..=40).map(|id| format!("{{_id: {id}, kind: {}}}", id % 7)).collect();
    client.update(&format!("INSERT INTO docs RECORDS {}", rows.join(", ")), None).await;
    let everything: Vec<i64> = (1..=40).collect();
    for (sql, endpoints, ordered, expected) in [
        ("SELECT _id FROM docs", 4, false, everything.clone()),
        ("SELECT _id, CAST('00000000-0000-0000-0000-000000000000' AS UUID) AS _iid FROM docs", 4, false, everything.clone()),
        ("SELECT _id FROM docs ORDER BY _id", 1, true, everything.clone()),
        ("SELECT _id FROM docs ORDER BY _id LIMIT 5", 1, true, vec![1, 2, 3, 4, 5]),
        ("SELECT kind FROM docs GROUP BY kind", 1, false, (0..7).collect()),
        ("SELECT DISTINCT kind FROM docs", 1, false, (0..7).collect()),
        ("SELECT a._id FROM docs a JOIN docs b ON a._id = b._id", 1, false, everything),
    ] {
        let info = client.info(sql, None).await;
        assert_eq!(info.endpoint.len(), endpoints, "{sql}");
        let mut actual = Vec::new();
        for endpoint in &info.endpoint {
            let slice = FlightInfo { endpoint: vec![endpoint.clone()], ..info.clone() };
            for batch in client.redeem(&slice).await { actual.extend((0..batch.num_rows()).map(|row| integer(&batch, 0, row))); }
        }
        if !ordered { actual.sort_unstable(); }
        assert_eq!(actual, expected, "{sql}");
    }
    running.stop().await;
}

/// The rows of one endpoint, each as its integers.
async fn endpoint_rows(client: &mut Client, info: &FlightInfo, endpoint: usize) -> Vec<Vec<i64>> {
    let slice = FlightInfo { endpoint: vec![info.endpoint[endpoint].clone()], ..info.clone() };
    let batches = client.redeem(&slice).await;
    batches.iter().flat_map(|batch| (0..batch.num_rows())
        .map(|row| (0..batch.num_columns()).map(|column| integer(batch, column, row)).collect())).collect()
}

/// The code that the node refuses one endpoint with.
async fn endpoint_refusal(client: &mut Client, info: &FlightInfo, endpoint: usize) -> String {
    let request = client.request(info.endpoint[endpoint].ticket.clone().unwrap());
    let refused = match client.client.do_get(request).await {
        Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
        Err(refused) => refused,
    };
    rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap().code.name.to_string()
}

#[tokio::test]
async fn the_endpoints_of_a_query_keep_its_cut_over_writes_flushes_and_compactions_between_them() {
    for named in [false, true] {
        let running = Running::start(None, parallel_transport()).await;
        let mut client = Client::connect(&running.server, None).await;
        let rows: Vec<String> = (1..=40).map(|id| format!("{{_id: {id}, n: {}}}", id * 10)).collect();
        client.update(&format!("INSERT INTO docs RECORDS {}", rows.join(", ")), None).await;
        if named {
            let cut = running.seat(DEFAULT_DATABASE).maintenance().applied_head().await.unwrap().cut();
            let database: String = cut.basis.database_id().iter().map(|byte| format!("{byte:02x}")).collect();
            client.update("UPDATE docs SET n = 1 WHERE _id > 30", None).await;
            client.headers.insert(rtdb_flight_sql::CUT_HEADER, format!("{database}:{}", cut.basis.version().0).parse().unwrap());
        }
        let parallel = client.info("SELECT _id, n FROM docs", None).await;
        let single = client.info("SELECT _id, n FROM docs ORDER BY _id", None).await;
        client.headers.remove(rtdb_flight_sql::CUT_HEADER);
        assert_eq!((parallel.endpoint.len(), single.endpoint.len()), (4, 1));

        let mut actual = endpoint_rows(&mut client, &parallel, 0).await;
        client.update("UPDATE docs SET n = 0 WHERE _id <= 20", None).await;
        client.update("DELETE FROM docs WHERE _id = 40", None).await;
        actual.extend(endpoint_rows(&mut client, &parallel, 1).await);
        client.update("INSERT INTO docs RECORDS {_id: 41, n: 410}, {_id: 42, n: 420}, {_id: 43, n: 430}", None).await;
        running.flush(DEFAULT_DATABASE).await;
        actual.extend(endpoint_rows(&mut client, &parallel, 2).await);
        client.update("DELETE FROM docs WHERE _id > 20", None).await;
        running.flush(DEFAULT_DATABASE).await;
        running.compact(DEFAULT_DATABASE).await;
        actual.extend(endpoint_rows(&mut client, &parallel, 3).await);

        actual.sort_unstable();
        assert_eq!(actual, (1..=40).map(|id| vec![id, id * 10]).collect::<Vec<_>>(), "named cut: {named}");
        assert_eq!(endpoint_rows(&mut client, &single, 0).await, actual, "named cut: {named}");
        drop(client);
        running.stop().await;
    }
}

#[tokio::test]
async fn an_erase_between_two_endpoints_refuses_the_later_ones() {
    let running = Running::start(None, parallel_transport()).await;
    let mut client = Client::connect(&running.server, None).await;
    let rows: Vec<String> = (1..=40).map(|id| format!("{{_id: {id}}}")).collect();
    client.update(&format!("INSERT INTO docs RECORDS {}", rows.join(", ")), None).await;
    let info = client.info("SELECT _id FROM docs", None).await;
    endpoint_rows(&mut client, &info, 0).await;
    client.update("ERASE FROM docs WHERE _id = 7", None).await;
    for endpoint in 1..4 {
        assert_eq!(endpoint_refusal(&mut client, &info, endpoint).await, "rtdb.error/conflict-ranked-continuation-stale");
    }
    let info = client.info("SELECT _id FROM docs", None).await;
    let mut actual = Vec::new();
    for endpoint in 0..4 { actual.extend(endpoint_rows(&mut client, &info, endpoint).await); }
    actual.sort_unstable();
    assert_eq!(actual, (1..=40).filter(|id| *id != 7).map(|id| vec![id]).collect::<Vec<_>>());
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_write_that_changes_a_column_of_the_answer_refuses_the_later_endpoints() {
    for (sql, write) in [
        ("SELECT * FROM docs", "INSERT INTO docs RECORDS {_id: 41, n: 41, added: 1}"),
        ("SELECT n FROM docs", "INSERT INTO docs RECORDS {_id: 41, n: 'text'}"),
    ] {
        let running = Running::start(None, parallel_transport()).await;
        let mut client = Client::connect(&running.server, None).await;
        let rows: Vec<String> = (1..=40).map(|id| format!("{{_id: {id}, n: {id}}}")).collect();
        client.update(&format!("INSERT INTO docs RECORDS {}", rows.join(", ")), None).await;
        let changed = client.info(sql, None).await;
        let kept = client.info("SELECT _id FROM docs", None).await;
        let whole = client.info(&format!("{sql} ORDER BY _id"), None).await;
        assert_eq!(whole.endpoint.len(), 1);
        let mut ids = endpoint_rows(&mut client, &kept, 0).await;
        endpoint_rows(&mut client, &changed, 0).await;
        client.update(write, None).await;
        assert_eq!(endpoint_refusal(&mut client, &whole, 0).await, "rtdb.flight-sql/columns-changed", "{sql}");
        for endpoint in 1..4 {
            assert_eq!(endpoint_refusal(&mut client, &changed, endpoint).await, "rtdb.flight-sql/columns-changed", "{sql}");
            ids.extend(endpoint_rows(&mut client, &kept, endpoint).await);
        }
        ids.sort_unstable();
        assert_eq!(ids, (1..=40).map(|id| vec![id]).collect::<Vec<_>>(), "{sql}");

        let again = client.info(sql, None).await;
        let announced = again.clone().try_decode_schema().unwrap();
        let mut count = 0;
        for endpoint in &again.endpoint {
            let slice = FlightInfo { endpoint: vec![endpoint.clone()], ..again.clone() };
            for batch in client.redeem(&slice).await {
                assert_eq!(batch.schema().as_ref(), &announced, "{sql}");
                count += batch.num_rows();
            }
        }
        assert_eq!(count, 41, "{sql}");
        drop(client);
        running.stop().await;
    }
}

#[tokio::test]
async fn prepared_update_info_buffers_the_bound_operation_once() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO docs (_id,n) VALUES (1,10), (2,20)", None).await;
    let transaction = client.begin().await;
    let prepared = client.prepare("UPDATE docs SET n = n + ? WHERE _id = ?", Some(transaction.clone())).await;
    let command = CommandPreparedStatementQuery { prepared_statement_handle: prepared.prepared_statement_handle };
    let schema = Arc::new(Schema::new(vec![Field::new("increment", DataType::Int64, false), Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![2, 4])), Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    client.upload(command.clone(), vec![batch]).await;
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let request = client.request(descriptor);
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    assert!(info.clone().try_decode_schema().unwrap().fields().is_empty());
    assert!(client.redeem(&info).await.is_empty());
    assert!(client.redeem(&info).await.is_empty());
    client.end(transaction, true).await.unwrap();
    let result = client.query("SELECT n FROM docs ORDER BY _id").await;
    let actual = result.iter().flat_map(|batch| (0..batch.num_rows()).map(|row| integer(batch, 0, row))).collect::<Vec<_>>();
    assert_eq!(actual, [12, 24]);
    running.stop().await;
}

#[tokio::test]
async fn query_info_pins_read_only_and_published_schema_matches_redeemed_rows() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await; let mut client = Client::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO docs (_id,n) VALUES (1,10)", None).await;
    let transaction = client.begin().await; let info = client.info("SELECT * FROM docs", Some(transaction.clone())).await;
    let root_published = info.clone().try_decode_schema().unwrap(); let rows = client.redeem(&info).await;
    assert_eq!(rows[0].schema().as_ref(), &root_published);
    let descriptor = FlightDescriptor::new_cmd(CommandStatementUpdate { query: "INSERT INTO docs (_id,n) VALUES (2,20)".into(), transaction_id: Some(transaction.clone()) }.as_any().encode_to_vec());
    let request = client.request(futures::stream::iter(vec![arrow_flight::FlightData { flight_descriptor: Some(descriptor), ..Default::default() }]));
    let result = match client.client.do_put(request).await { Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.map(|_| ()), Err(error) => Err(error) };
    assert!(result.is_err()); client.end(transaction, false).await.unwrap(); running.stop().await;
}

#[tokio::test]
async fn query_ticket_keeps_an_empty_cut_and_the_original_clock() {
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        support::Grpc { auth: Some(fixtures::authz::catalog_authentication()), ..Default::default() },
        &[],
    ).await;
    let basic = format!("rtdb:{}", fixtures::authz::CATALOG_PASSWORD);
    let mut client = Client::connect(&running.server, Some(&basic)).await;
    let clock = client.info("SELECT CURRENT_TIMESTAMP(6) AS held_clock", None).await;
    let before = client.redeem(&clock).await;
    let query = "SELECT count(*) AS n FROM xt.indexes WHERE name = 'ticket_docs_n'";
    let empty = client.info(query, None).await;
    client.update("CREATE INDEX ticket_docs_n ON docs (n)", None).await;
    let replayed = client.redeem(&clock).await;
    assert_eq!(before, replayed);
    assert_eq!(integer(&client.redeem(&empty).await[0], 0, 0), 0);
    assert_eq!(integer(&client.query(query).await[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn an_altered_sealed_query_ticket_is_refused() {
    use arrow_flight::{Ticket, sql::TicketStatementQuery};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let info = client.info("SELECT count(*) AS n FROM docs", None).await;
    let original = info.endpoint[0].ticket.as_ref().unwrap();
    let wrapped = Any::decode(original.ticket.as_ref()).unwrap();
    let mut run = wrapped.unpack::<TicketStatementQuery>().unwrap().unwrap();
    let mut altered = run.statement_handle.to_vec();
    *altered.last_mut().expect("a sealed ticket carries an authenticated payload") ^= 1;
    run.statement_handle = altered.into();
    let request = client.request(Ticket { ticket: run.as_any().encode_to_vec().into() });
    let error = client.client.do_get(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
    assert_eq!(anomaly.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    assert_eq!(anomaly.message.as_deref(), Some("invalid ticket"));
    assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn query_tickets_are_unbounded_by_concurrent_calls_and_redeem_repeatedly_at_their_basis() {
    let config = FlightTransport { maximum_concurrent_calls: 4, ..Default::default() };
    let running = Running::start(None, config).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO docs (_id,n) VALUES (0,0)", None).await;
    let mut infos = Vec::new();
    for n in 1..=40 {
        infos.push(client.info("SELECT count(*) AS n FROM docs", None).await);
        client.update(&format!("INSERT INTO docs (_id,n) VALUES ({n},{n})"), None).await;
    }
    // A socket carrying protected answers closes at its egress cutoff. The ordinary
    // tickets remain redeemable on fresh sessions and can be redeemed twice at each cut.
    for (index, info) in infos.iter().enumerate() {
        let mut reader = Client::connect(&running.server, None).await;
        let expected = i64::try_from(index).unwrap() + 1;
        assert_eq!(integer(&reader.redeem(info).await[0], 0, 0), expected);
        assert_eq!(integer(&reader.redeem(info).await[0], 0, 0), expected);
    }
    for _ in 0..20 {
        let mut reader = Client::connect(&running.server, None).await;
        for _ in 0..10 {
            assert_eq!(integer(&reader.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 41);
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn one_caller_leases_at_most_its_share_and_a_closed_handle_returns_its_place() {
    let running = Running::start(None, FlightTransport { maximum_leases: 4, ..Default::default() }).await;
    // The session is one lease of the caller's three.
    let mut client = Client::connect(&running.server, None).await;
    let first = client.begin().await;
    let _second = client.begin().await;
    let begin = || ActionBeginTransactionRequest {}.as_any().encode_to_vec().into();
    let refused = client.action("BeginTransaction", begin()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
    client.end(first, false).await.unwrap();
    client.begin().await;
    running.stop().await;
}

/// A transaction runs in a native session of its own, which starts from every setting of the client's session.
#[tokio::test]
async fn a_transaction_has_the_settings_of_the_session_that_began_it() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for set in ["SET search_path = 'app'", "SET statement_timeout = '30s'", "SET default_transaction_read_only = on", "SET TIME ZONE 'Europe/Paris'"] {
        client.update(set, None).await;
    }
    let transaction = client.begin().await;
    for (name, value) in [("search_path", "app"), ("statement_timeout", "30s"), ("default_transaction_read_only", "on"), ("timezone", "Europe/Paris")] {
        let info = client.info(&format!("SHOW {name}"), Some(transaction.clone())).await;
        let shown = client.redeem(&info).await;
        assert_eq!(shown[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), value, "{name}");
    }
    let error = client.refused("INSERT INTO docs (_id) VALUES (1)", Some(transaction.clone())).await;
    assert!(error.message().contains("read-only"), "{}", error.message());
    client.end(transaction, false).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn a_session_keeps_what_its_committed_transaction_set_and_nothing_of_one_that_was_rolled_back() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for (commit, path) in [(false, "public"), (true, "app")] {
        let transaction = client.begin().await;
        client.update("SET search_path = 'app'", Some(transaction.clone())).await;
        client.update("SET default_transaction_read_only = on", None).await;
        client.end(transaction, commit).await.unwrap();
        assert_eq!(client.shown("search_path").await, path);
        assert_eq!(client.shown("default_transaction_read_only").await, "on", "set by the session meanwhile");
    }
    running.stop().await;
}

/// A query that was described on one search path is answered on it, though the transaction has set another one since.
#[tokio::test]
async fn a_query_keeps_the_search_path_that_it_was_described_with() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let transaction = client.begin().await;
    let described = client.info("SELECT current_schema() AS name", Some(transaction.clone())).await;
    client.update("SET search_path = 'app'", Some(transaction.clone())).await;
    let after = client.info("SELECT current_schema() AS name", Some(transaction.clone())).await;
    for (info, schema) in [(described, "public"), (after, "app")] {
        let told = client.redeem(&info).await;
        assert_eq!(told[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), schema);
    }
    client.end(transaction, false).await.unwrap();
    running.stop().await;
}

/// A write reaches the table that its session's search path names, as a read of the same session does.
#[tokio::test]
async fn a_write_reaches_the_table_that_the_search_path_names() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO app.docs (_id, v) VALUES (1, 1), (2, 1)", None).await;
    client.update("INSERT INTO public.docs (_id, v) VALUES (1, 1), (2, 1)", None).await;
    client.update("SET search_path = 'app'", None).await;
    client.update("UPDATE docs SET v = 2 WHERE _id = 1", None).await;
    client.update("DELETE FROM docs WHERE _id = 2", None).await;
    client.update("INSERT INTO docs (_id, v) VALUES (3, 3)", None).await;
    let transaction = client.begin().await;
    client.update("INSERT INTO docs (_id, v) VALUES (4, 4)", Some(transaction.clone())).await;
    client.update("UPDATE docs SET v = v + 1 WHERE _id = 4", Some(transaction.clone())).await;
    client.end(transaction, true).await.unwrap();
    let prepared = client.prepare("UPDATE docs SET v = v + 10 WHERE _id = ?", None).await;
    client.upload(CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle }, vec![arguments(vec![3])]).await;
    let ingest = CommandStatementIngest { table: "docs".into(), ..Default::default() };
    let row = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("v", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![5])), Arc::new(Int64Array::from(vec![5]))]).unwrap();
    client.upload(ingest, vec![row]).await;
    let rows = |batches: Vec<RecordBatch>| batches.iter()
        .flat_map(|batch| (0..batch.num_rows()).map(|row| (integer(batch, 0, row), integer(batch, 1, row))).collect::<Vec<_>>()).collect::<Vec<_>>();
    let written = [(1, 2), (3, 13), (4, 5), (5, 5)];
    assert_eq!(rows(client.query("SELECT _id, v FROM app.docs ORDER BY _id").await), written);
    assert_eq!(rows(client.query("SELECT _id, v FROM docs ORDER BY _id").await), written);
    assert_eq!(rows(client.query("SELECT _id, v FROM public.docs ORDER BY _id").await), [(1, 1), (2, 1)], "the other schema is untouched");
    running.stop().await;
}

#[tokio::test]
async fn a_prepared_write_is_refused_once_its_name_reaches_another_table() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO public.docs (_id, v) VALUES (1, 1)", None).await;
    client.update("SET search_path = 'app, public'", None).await;
    let prepared = client.prepare("DELETE FROM docs WHERE _id = ?", None).await;
    client.update("INSERT INTO docs (_id, v) VALUES (1, 1)", None).await;
    let command = CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle };
    let refused = client.try_upload(command, vec![arguments(vec![1])]).await.unwrap_err();
    assert!(refused.message().contains("prepare it again"), "{}", refused.message());
    for table in ["app.docs", "public.docs"] {
        assert_eq!(integer(&client.query(&format!("SELECT count(*) AS n FROM {table}")).await[0], 0, 0), 1, "{table}");
    }
    running.stop().await;
}

/// Row 1 makes app.docs, which stands before public.docs on the path. Row 2 still reads public.docs.
#[tokio::test]
async fn a_write_means_one_table_for_all_its_argument_rows() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO public.docs (_id, v) VALUES (1, 1)", None).await;
    client.update("SET search_path = 'app, public'", None).await;
    let prepared = client.prepare("INSERT INTO docs (_id, v) SELECT _id + ?, v FROM docs WHERE _id = 1", None).await;
    let command = CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle };
    client.upload(command.clone(), vec![arguments(vec![10, 20])]).await;
    let refused = client.try_upload(command, vec![arguments(vec![30])]).await.unwrap_err();
    assert!(refused.message().contains("prepare it again"), "the table that it reads has moved: {}", refused.message());
    for (table, rows) in [("app.docs", 2), ("public.docs", 1)] {
        assert_eq!(integer(&client.query(&format!("SELECT count(*) AS n FROM {table}")).await[0], 0, 0), rows, "{table}");
    }
    running.stop().await;
}

#[tokio::test]
async fn prepared_parameters_are_positional_all_batches_update_and_old_ticket_keeps_old_bind() {
    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let update = client.prepare("INSERT INTO docs (_id) VALUES (?)", None).await;
    let command = CommandPreparedStatementUpdate { prepared_statement_handle: update.prepared_statement_handle };
    client.upload(command.clone(), vec![arguments(vec![1, 2]), arguments(vec![3])]).await;
    client.upload(command, vec![arguments(vec![4, 5])]).await;
    assert_eq!(integer(&client.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 5);
    let query = client.prepare("SELECT ? AS n", None).await;
    client.upload(CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle.clone() }, vec![arguments(vec![41])]).await;
    let descriptor = FlightDescriptor::new_cmd(CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle.clone() }.as_any().encode_to_vec());
    let request = client.request(descriptor.clone()); let old = client.client.get_flight_info(request).await.unwrap().into_inner();
    client.upload(CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle }, vec![arguments(vec![42])]).await;
    let request = client.request(descriptor); let current = client.client.get_flight_info(request).await.unwrap().into_inner();
    assert_eq!(integer(&client.redeem(&old).await[0], 0, 0), 41);
    let current_schema = current.clone().try_decode_schema().unwrap();
    let current = client.redeem(&current).await;
    assert_eq!(current[0].schema().as_ref(), &current_schema);
    assert_eq!(integer(&current[0], 0, 0), 42);
    running.stop().await;
}

#[tokio::test]
async fn a_bind_with_more_rows_than_the_statement_takes_is_refused_and_keeps_the_earlier_bind() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let refusal = |error: Status| rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().code;
    let bound = |handle: &Bytes| CommandPreparedStatementQuery { prepared_statement_handle: handle.clone() };
    let described = |handle: &Bytes| FlightDescriptor::new_cmd(bound(handle).as_any().encode_to_vec());

    let query = client.prepare("SELECT ? AS n", None).await.prepared_statement_handle;
    client.upload(bound(&query), vec![arguments(vec![]), arguments(vec![41])]).await;
    for batches in [vec![arguments(vec![1, 2])], vec![arguments(vec![1]), arguments(vec![2])]] {
        let error = client.try_upload(bound(&query), batches).await.unwrap_err();
        assert_eq!(refusal(error), rtdb_columnar::arguments::ARGUMENT_ROWS);
    }
    let request = client.request(described(&query));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 41);

    let insert = client.prepare("INSERT INTO docs (_id) VALUES (?)", None).await.prepared_statement_handle;
    let error = client.try_upload(bound(&insert), vec![arguments(vec![1]), arguments(vec![2])]).await.unwrap_err();
    assert_eq!(refusal(error), rtdb_columnar::arguments::ARGUMENT_ROWS);
    client.upload(bound(&insert), vec![arguments(vec![1, 2])]).await;
    let request = client.request(described(&insert));
    client.client.get_flight_info(request).await.unwrap();
    assert_eq!(integer(&client.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 2);

    let set = client.prepare("SET TIME ZONE ?", None).await.prepared_statement_handle;
    let update = CommandPreparedStatementUpdate { prepared_statement_handle: set };
    let zones = StringArray::from(vec!["Europe/Paris", "Europe/Rome"]);
    let zones = RecordBatch::try_from_iter([("zone", Arc::new(zones) as arrow_array::ArrayRef)]).unwrap();
    let error = client.try_upload(update, vec![zones]).await.unwrap_err();
    assert_eq!(refusal(error), rtdb_columnar::arguments::ARGUMENT_ROWS);
    running.stop().await;
}

#[tokio::test]
async fn inspection_ticket_issued_in_a_transaction_reads_that_transaction_connection() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let transaction = client.begin().await;
    let set = client.info("SET TIME ZONE 'Europe/Paris'", Some(transaction.clone())).await;
    assert!(client.redeem(&set).await.is_empty());
    let inside = client.info("SHOW TIME ZONE", Some(transaction.clone())).await;
    let outside = client.info("SHOW TIME ZONE", None).await;
    let timezone = |batches: Vec<RecordBatch>| batches[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0).to_owned();
    assert_eq!(timezone(client.redeem(&inside).await), "Europe/Paris");
    assert_ne!(timezone(client.redeem(&outside).await), "Europe/Paris");
    client.end(transaction, false).await.unwrap();
    let request = client.request(inside.endpoint[0].ticket.clone().unwrap());
    assert_eq!(client.client.do_get(request).await.unwrap_err().code(), tonic::Code::NotFound);
    running.stop().await;
}

#[tokio::test]
async fn ticket_carries_its_arrow_parameters_across_rebind() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let query = client.prepare("SELECT ? AS n FROM docs WHERE _id = 1", None).await;
    let command = CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle };
    client.upload(command.clone(), vec![arguments(vec![41])]).await;
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let request = client.request(descriptor.clone());
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();

    let text = RecordBatch::try_from_iter([("label", Arc::new(StringArray::from(vec!["new"])) as arrow_array::ArrayRef)]).unwrap();
    client.upload(command, vec![text]).await;
    let request = client.request(descriptor);
    let current = client.client.get_flight_info(request).await.unwrap().into_inner();
    assert_eq!(info.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::Int64);
    assert_eq!(current.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::Utf8);
    assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 41);
    let rows = client.redeem(&current).await;
    assert_eq!(rows[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "new");
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(integer(&other.redeem(&info).await[0], 0, 0), 41, "another session redeems the ticket with its original bound arguments");
    running.stop().await;
}

#[tokio::test]
async fn show_tickets_use_the_issuing_session_and_refuse_unsigned_handles() {
    use arrow_array::cast::AsArray;
    use arrow_flight::{Ticket, sql::TicketStatementQuery};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("SET application_name = 'ticket-issuer'", None).await;
    let application = client.info("SHOW application_name", None).await;
    client.update("SET application_name = 'ticket-redeemer'", None).await;
    let result = client.redeem(&application).await;
    assert_eq!(result[0].column(0).as_string::<i32>().value(0), "ticket-redeemer");

    let mut other = Client::connect(&running.server, None).await;
    let ticket = application.endpoint[0].ticket.clone().unwrap();
    let error = other.client.do_get(other.request(ticket)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);

    client.update("SET TIME ZONE 'Europe/Paris'", None).await;
    assert_eq!(client.shown("TRANSACTION ISOLATION LEVEL").await, "read committed");
    assert!(!client.shown("SNAPSHOT_TOKEN").await.is_empty());
    let clock = client.info("SHOW CLOCK_TIME", None).await;
    let result = client.redeem(&clock).await;
    assert_eq!(result[0].schema().field(0).name(), "clock_time");
    assert_eq!(result[0].schema().field(0).data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("Europe/Paris".into())));
    let timezone = client.info("SHOW TIME ZONE", None).await;
    let result = client.redeem(&timezone).await;
    assert_eq!(result[0].column(0).as_string::<i32>().value(0), "Europe/Paris");

    for sql in ["SHOW application_name", "SET application_name = 'changed'", "INSERT INTO docs (_id) VALUES (1)"] {
        let handle = serde_json::to_vec(&serde_json::json!({
            "type": "run", "dbName": "rtdb", "sql": sql, "params": null,
            "basis": {
                "currentTime": "1970-01-01T00:00:42.123Z", "defaultTz": "Europe/Paris",
                "snapshotToken": "", "snapshotTime": null,
            },
        })).unwrap();
        let ticket = TicketStatementQuery { statement_handle: handle.into() }.as_any().encode_to_vec();
        let error = client.client.do_get(client.request(Ticket { ticket: ticket.into() })).await.unwrap_err();
        assert_eq!((error.code(), error.message()), (tonic::Code::InvalidArgument, "invalid ticket"));
    }
    let result = client.redeem(&application).await;
    assert_eq!(result[0].column(0).as_string::<i32>().value(0), "ticket-redeemer");
    running.stop().await;
}

#[tokio::test]
async fn unnamed_duplicate_parameter_fields_bind_by_position_in_the_first_batch() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let prepared = client.prepare("SELECT ?::BIGINT AS first_arg, ?::BIGINT AS second_arg", None).await;
    let schema = rtdb_ipc::read_schema_message(&prepared.parameter_schema).unwrap();
    assert_eq!(schema.fields().len(), 2);
    assert!(schema.fields().iter().all(|field| field.name().is_empty() && field.data_type() == &DataType::Null));
    let schema = Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false); 2]));
    let batch = |left, right| RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![left])), Arc::new(Int64Array::from(vec![right])),
    ]).unwrap();
    let command = CommandPreparedStatementQuery { prepared_statement_handle: prepared.prepared_statement_handle };
    client.upload(command.clone(), vec![batch(10, 20), batch(30, 40)]).await;
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let result = client.redeem(&info).await;
    assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!((integer(&result[0], 0, 0), integer(&result[0], 1, 0)), (10, 20));
    running.stop().await;
}

#[tokio::test]
async fn prepared_query_projects_nullable_and_boolean_arrow_parameters() {
    use arrow_array::{Array, BooleanArray, cast::AsArray};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let query = client.prepare("SELECT $2 AS b, $1 AS n", None).await;
    let command = CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle };
    let schema = Arc::new(Schema::new(vec![
        Field::new("input_n", DataType::Int64, true),
        Field::new("input_b", DataType::Boolean, false),
    ]));
    let arguments = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![None])),
        Arc::new(BooleanArray::from(vec![true])),
    ]).unwrap();
    client.upload(command.clone(), vec![arguments]).await;
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let request = client.request(descriptor);
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let root_published = info.clone().try_decode_schema().unwrap();
    let batches = client.redeem(&info).await;

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].schema().as_ref(), &root_published);
    assert_eq!(batches[0].num_rows(), 1);
    assert!(batches[0].column(0).as_boolean().value(0));
    assert_eq!(batches[0].column(1).data_type(), &DataType::Int64);
    assert!(batches[0].column(1).is_null(0));
    running.stop().await;
}

#[tokio::test]
async fn prepared_query_computes_arrow_arguments_and_returns_a_nested_column() {
    use rtdb_columnar::{copy_array, read_value, to_field};
    use rtdb_storage_encoding::value::Value;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let prepared = client.prepare("SELECT $1 + $2 AS total, $3 AS payload", None).await;
    let command = CommandPreparedStatementQuery { prepared_statement_handle: prepared.prepared_statement_handle };
    let payload = Value::list(vec![Value::Utf8("kept".into()), Value::I64(7)]);
    let ty = payload.logical_type();
    let schema = Arc::new(Schema::new(vec![
        Field::new("left", DataType::Int64, false),
        Field::new("right", DataType::Int64, false),
        to_field("doc", &ty).unwrap(),
    ]));
    let arguments = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![20])),
        Arc::new(Int64Array::from(vec![22])),
        copy_array(&ty, std::slice::from_ref(&payload)).unwrap(),
    ]).unwrap();
    client.upload(command.clone(), vec![arguments]).await;
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let request = client.request(descriptor);
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let batches = client.redeem(&info).await;

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].schema().as_ref(), &info.try_decode_schema().unwrap());
    assert_eq!(integer(&batches[0], 0, 0), 42);
    assert_eq!(read_value(batches[0].schema_ref().field(1), batches[0].column(1).as_ref(), 0).unwrap(), payload);
    running.stop().await;
}

#[tokio::test]
async fn prepared_updates_keep_the_parameter_layout_of_each_upload() {
    use rtdb_storage_encoding::value::Value;

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO docs (_id,v) VALUES (1,0),(2,0),(3,0)", None).await;
    let transaction = client.begin().await;
    let prepared = client.prepare("UPDATE docs SET v = ? WHERE _id = ?", Some(transaction.clone())).await;
    let command = CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle };
    let arguments = |label: &str, value: Value, id| {
        let ty = value.logical_type();
        let schema = Arc::new(Schema::new(vec![
            rtdb_columnar::to_field(label, &ty).unwrap(),
            Field::new(format!("{label}_id"), DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![rtdb_columnar::build_array(&ty, &[value]).unwrap(), Arc::new(Int64Array::from(vec![id]))]).unwrap()
    };
    client.upload(command.clone(), vec![arguments("number", Value::U64(7), 1)]).await;
    client.upload(command.clone(), vec![arguments("text", Value::Utf8("changed".into()), 2)]).await;
    client.upload(command, vec![arguments("absent", Value::Null, 3)]).await;
    client.end(transaction, true).await.unwrap();

    let mut rows = client.query("SELECT _id, v FROM docs").await.iter().flat_map(|batch| {
        let schema = batch.schema();
        (0..batch.num_rows()).map(|row| {
            (integer(batch, 0, row), rtdb_columnar::read_value(schema.field(1), batch.column(1).as_ref(), row).unwrap())
        }).collect::<Vec<_>>()
    }).collect::<Vec<_>>();
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(rows, [(1, Value::I64(7)), (2, Value::Utf8("changed".into())), (3, Value::Null)]);
    running.stop().await;
}

#[tokio::test]
async fn prepared_update_with_non_ordinal_union_arguments_survives_writer_restart() {
    use arrow_array::{Array, ArrayRef, ListArray, UnionArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::UnionFields;
    use rtdb_storage_encoding::value::Value;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO docs (_id,v) VALUES (1,NULL),(2,NULL),(3,NULL)", None).await;
    let sql = "UPDATE docs SET v = ? WHERE _id = ?";
    let prepared = client.prepare(sql, None).await;
    let legs = UnionFields::try_new([42, 3], [
        Field::new("i64", DataType::Int64, false),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap();
    let page = |tags: Vec<i8>, offsets: Vec<i32>, ids: Vec<i64>| {
        let union = UnionArray::try_new(legs.clone(), tags.into(), Some(offsets.into()), vec![
            Arc::new(Int64Array::from(vec![7, 9])),
            Arc::new(StringArray::from(vec!["tag"])),
        ]).unwrap();
        let item = Arc::new(Field::new("item", union.data_type().clone(), true));
        let list_offsets = (0..=ids.len() as i32).collect::<Vec<_>>();
        let values = ListArray::new(item, OffsetBuffer::new(list_offsets.into()), Arc::new(union), None);
        RecordBatch::try_from_iter([
            ("client", Arc::new(values) as ArrayRef),
            ("client", Arc::new(Int64Array::from(ids))),
        ]).unwrap()
    };
    client.upload(
        CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle },
        vec![page(vec![3], vec![0], vec![2]), page(vec![42, 42], vec![0, 1], vec![1, 3])],
    ).await;

    drop(client);
    let running = running.restart().await;
    let mut client = Client::connect(&running.server, None).await;
    let result = client.query("SELECT v FROM docs ORDER BY _id").await;
    let rows = result.iter().flat_map(|batch| (0..batch.num_rows()).map(move |row| {
        rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), row).unwrap()
    })).collect::<Vec<_>>();
    assert_eq!(rows, [
        Value::list(vec![Value::I64(7)]),
        Value::list(vec![Value::Utf8("tag".into())]),
        Value::list(vec![Value::I64(9)]),
    ]);
    running.stop().await;
}

#[tokio::test]
async fn authenticated_handles_require_the_original_session_but_query_tickets_do_not() {
    let running = Running::start(Some("correct"), FlightTransport::default()).await;
    let mut first = Client::connect(&running.server, Some("rtdb:correct")).await; let mut second = Client::connect(&running.server, Some("rtdb:correct")).await;
    let handle = first.begin().await; assert_eq!(second.end(handle.clone(), true).await.unwrap_err().code(), tonic::Code::NotFound);
    first.end(handle, false).await.unwrap(); let info = first.info("SELECT 1::bigint AS n", None).await;
    assert_eq!(integer(&second.redeem(&info).await[0], 0, 0), 1);
    assert_eq!(integer(&first.redeem(&info).await[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn retrying_close_confirms_the_original_drain_without_reopening_the_session() {
    let running = Running::start(Some("correct"), FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, Some("rtdb:correct")).await;
    for _ in 0..2 {
        let reply = client.action("CloseSession", Bytes::new()).await.unwrap();
        let [result] = reply.as_slice() else { panic!("one confirmation per close") };
        assert_eq!(result.body.as_ref(), &[8, 1]);
    }
    let error = client.action("GetSessionOptions", Bytes::new()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    running.stop().await;
}

#[tokio::test]
async fn anonymous_transaction_survives_issuer_session_close_and_can_be_claimed_once() {
    let running = Running::start(None, FlightTransport::default()).await; let mut first = Client::connect(&running.server, None).await; let mut second = Client::connect(&running.server, None).await;
    let handle = first.begin().await; first.update("INSERT INTO docs (_id) VALUES (1)", Some(handle.clone())).await;
    first.action("CloseSession", Bytes::new()).await.unwrap(); second.end(handle.clone(), true).await.unwrap();
    assert_eq!(second.end(handle, true).await.unwrap_err().code(), tonic::Code::NotFound); assert_eq!(integer(&second.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 1); running.stop().await;
}

#[tokio::test]
async fn handle_expiry_is_checked_during_lookup_before_sweeper_runs() {
    let config = FlightTransport { transaction_idle_timeout: Duration::from_millis(1), sweep_interval: Duration::from_secs(3600), ..Default::default() };
    let running = Running::start(None, config).await; let mut client = Client::connect(&running.server, None).await; let tx = client.begin().await;
    running.clock.0.store(1000, Ordering::Relaxed); let error = client.end(tx, true).await.unwrap_err(); assert_eq!(error.code(), tonic::Code::NotFound); assert!(error.message().contains("PT0.001S")); running.stop().await;
}

#[tokio::test]
async fn bulk_ingestion_uses_each_arrow_batch_and_catalog_metadata_uses_dense_union_offsets() {
    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false)]));
    let batches = [1, 2].into_iter().map(|id| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()).collect();
    client.upload(CommandStatementIngest { table: "docs".into(), ..Default::default() }, batches).await;
    assert_eq!(integer(&client.query("SELECT count(*) AS n FROM docs").await[0], 0, 0), 2);
    let request = client.request(FlightDescriptor::new_cmd(CommandGetTables { catalog: Some("rtdb".into()), db_schema_filter_pattern: Some("public".into()), table_name_filter_pattern: Some("docs".into()), table_types: Vec::new(), include_schema: true }.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner(); let tables = client.redeem(&info).await; assert_eq!(tables[0].num_rows(), 1); assert_eq!(tables[0].num_columns(), 5);
    let request = client.request(FlightDescriptor::new_cmd(CommandGetSqlInfo { info: Vec::new() }.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner(); let batches = client.redeem(&info).await;
    let union = batches[0].column(1).as_any().downcast_ref::<arrow_array::UnionArray>().unwrap(); assert_eq!(union.type_ids().as_ref(), &[0, 0, 3, 3, 3]); assert_eq!(union.offsets().unwrap().as_ref(), &[0, 1, 0, 1, 2]); running.stop().await;
}

#[tokio::test]
async fn sql_info_reports_the_server_version_that_sql_version_reports() {
    use arrow_array::cast::AsArray;

    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let request = client.request(FlightDescriptor::new_cmd(CommandGetSqlInfo { info: vec![arrow_flight::sql::SqlInfo::FlightSqlServerVersion as u32] }.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner(); let batches = client.redeem(&info).await;
    let union = batches[0].column(1).as_any().downcast_ref::<arrow_array::UnionArray>().unwrap();
    assert_eq!(union.child(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some(rtdb_lang::env::version::runtime_version())]);
    running.stop().await;
}

#[tokio::test]
async fn selected_sql_info_uses_compact_offsets_and_reports_timeouts_in_milliseconds() {
    use arrow_array::{Int32Array, UInt32Array, UnionArray};
    use arrow_flight::sql::{SqlInfo, SqlSupportedTransaction};

    let config = FlightTransport {
        prepared_statement_idle_timeout: Duration::from_millis(12_345),
        transaction_idle_timeout: Duration::from_millis(23_456),
        ..Default::default()
    };
    let running = Running::start(None, config).await;
    let mut client = Client::connect(&running.server, None).await;
    let transaction = SqlInfo::FlightSqlServerTransaction as u32;
    let statement_timeout = SqlInfo::FlightSqlServerStatementTimeout as u32;
    let transaction_timeout = SqlInfo::FlightSqlServerTransactionTimeout as u32;
    let command = CommandGetSqlInfo { info: vec![transaction_timeout, statement_timeout, transaction, u32::MAX, transaction_timeout] };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let batches = client.redeem(&info).await;
    let batch = &batches[0];
    let names = batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(names.values().as_ref(), &[transaction, statement_timeout, transaction_timeout]);
    let values = batch.column(1).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(values.type_ids().as_ref(), &[3, 3, 3]);
    assert_eq!(values.offsets().unwrap().as_ref(), &[0, 1, 2]);
    let integers = values.child(3).as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(integers.values().as_ref(), &[SqlSupportedTransaction::Transaction as i32, 12_345, 23_456]);
    running.stop().await;
}

#[tokio::test]
async fn table_metadata_preserves_flight_filters_order_and_selected_schemas() {
    use arrow_array::cast::AsArray;
    use arrow_flight::sql::CommandGetDbSchemas;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO doc_b (_id, label) VALUES (1, 'b')", None).await;
    client.update("INSERT INTO doc_a (_id, amount) VALUES (1, 42)", None).await;
    client.update("INSERT INTO docxa (_id) VALUES (1)", None).await;
    client.update("INSERT INTO doc_more (_id) VALUES (1)", None).await;

    let filter = CommandGetTables {
        catalog: Some("rtdb".into()),
        db_schema_filter_pattern: Some("p_bl%".into()),
        table_name_filter_pattern: Some(r"doc\__".into()),
        table_types: vec!["VIEW".into(), "TABLE".into()],
        include_schema: true,
    };
    for (command, matches) in [
        (filter.clone(), true),
        (CommandGetTables { include_schema: false, ..filter.clone() }, true),
        (CommandGetTables { catalog: Some("XTDB".into()), ..filter.clone() }, false),
        (CommandGetTables { catalog: Some(String::new()), ..filter.clone() }, false),
        (CommandGetTables { table_types: vec!["table".into()], ..filter }, false),
    ] {
        let include_schema = command.include_schema;
        let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        let info = client.client.get_flight_info(request).await.unwrap().into_inner();
        let batch = &client.redeem(&info).await[0];
        assert_eq!(batch.schema().as_ref(), &info.try_decode_schema().unwrap());
        assert_eq!(batch.num_columns(), if include_schema { 5 } else { 4 });
        if matches {
            assert_eq!(batch.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("rtdb"), Some("rtdb")]);
            assert_eq!(batch.column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("public"), Some("public")]);
            assert_eq!(batch.column(2).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("doc_a"), Some("doc_b")]);
            assert_eq!(batch.column(3).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("TABLE"), Some("TABLE")]);
            if include_schema {
                let encoded = batch.column(4).as_binary::<i32>();
                let first = rtdb_ipc::read_schema_message(encoded.value(0)).unwrap();
                let second = rtdb_ipc::read_schema_message(encoded.value(1)).unwrap();
                assert!(first.field_with_name("amount").is_ok());
                assert!(first.field_with_name("label").is_err());
                assert!(second.field_with_name("label").is_ok());
                assert!(second.field_with_name("amount").is_err());
            }
        } else {
            assert_eq!(batch.num_rows(), 0);
        }
    }

    let command = CommandGetDbSchemas {
        catalog: Some("rtdb".into()),
        db_schema_filter_pattern: Some("p%".into()),
    };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let batch = &client.redeem(&info).await[0];
    assert_eq!(batch.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("rtdb"), Some("rtdb")]);
    assert_eq!(batch.column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("pg_catalog"), Some("public")]);
    running.stop().await;
}

#[tokio::test]
async fn a_bulk_load_tells_its_rows_and_after_a_failure_those_that_stayed() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false)]));
    let load = |ids: [Vec<i64>; 2]| {
        let batches = ids.map(|ids| RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))]).unwrap());
        let mut data = arrow_flight::utils::batches_to_flight_data(&schema, &batches).unwrap();
        let command = CommandStatementIngest { table: "docs".into(), ..Default::default() };
        data[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        data
    };

    let request = client.request(futures::stream::iter(load([vec![1, 2, 3], vec![4]])));
    let output: Vec<_> = client.client.do_put(request).await.unwrap().into_inner().try_collect().await.unwrap();
    assert_eq!(arrow_flight::sql::DoPutUpdateResult::decode(output[0].app_metadata.as_ref()).unwrap().record_count, 4);

    let mut broken = load([vec![5, 6], vec![7]]);
    broken.last_mut().unwrap().data_header = Bytes::from_static(b"no message");
    let request = client.request(futures::stream::iter(broken));
    let error = match client.client.do_put(request).await {
        Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
        Err(error) => error,
    };
    assert!(error.message().contains("committed rows of the batches before: 2)"), "{}", error.message());
    assert!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().prior_use_unknown());
    assert_eq!(integer(&client.query("SELECT count(*) FROM docs").await[0], 0, 0), 6);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn bulk_ingest_refuses_dictionary_and_view_columns_before_submission() {
    use arrow_array::{ArrayRef, StringViewArray, builder::StringDictionaryBuilder, types::Int8Type};
    use arrow_flight::FlightData;
    use arrow_ipc::writer::{IpcWriteContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let seat = running.seat(DEFAULT_DATABASE);
    let maintenance = seat.maintenance();
    let before = maintenance.applied_head().await.unwrap().applied_version();
    let mut dictionary = StringDictionaryBuilder::<Int8Type>::new();
    dictionary.append("dictionary").unwrap();
    let columns: [ArrayRef; 2] = [Arc::new(dictionary.finish()), Arc::new(StringViewArray::from(vec!["view"]))];
    for label in columns {
        let batch = RecordBatch::try_from_iter([("_id", Arc::new(Int64Array::from(vec![1])) as ArrayRef), ("label", label)]).unwrap();
        let encoder = IpcDataGenerator::default();
        let options = IpcWriteOptions::default();
        let mut dictionaries = DictionaryTracker::new(false);
        let mut schema: FlightData = encoder.schema_to_bytes_with_dictionary_tracker(batch.schema_ref(), &mut dictionaries, &options).into();
        let (dictionaries, record) = encoder.encode(&batch, &mut dictionaries, &options, &mut IpcWriteContext::default()).unwrap();
        let command = CommandStatementIngest { table: "docs".into(), ..Default::default() };
        schema.flight_descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        let records = dictionaries.into_iter().chain(std::iter::once(record)).map(FlightData::from);
        let request = client.request(futures::stream::iter(std::iter::once(schema).chain(records)));
        let error = match client.client.do_put(request).await {
            Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert!(error.message().starts_with("Unsupported XTDB Arrow type:"));
    }
    assert_eq!(maintenance.applied_head().await.unwrap().applied_version(), before);
    running.stop().await;
}

#[tokio::test]
async fn bulk_ingest_preserves_nested_arrow_lists_with_signed_execution_values() {
    use arrow_array::{Array, ListArray, types::UInt64Type};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let items = ListArray::from_iter_primitive::<UInt64Type, _, _>([
        Some(vec![Some(7), None]),
        Some(vec![Some(9)]),
    ]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("items", items.data_type().clone(), false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])), Arc::new(items),
    ]).unwrap();
    client.upload(CommandStatementIngest { table: "docs".into(), ..Default::default() }, vec![batch]).await;

    let actual = client.query("SELECT items FROM docs ORDER BY _id").await;

    let lists: Vec<_> = actual.iter().flat_map(|batch| {
        let column = batch.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        column.iter().map(|value| value.unwrap().as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>())
    }).collect();
    assert_eq!(lists, [vec![Some(7), None], vec![Some(9)]]);
    running.stop().await;
}

#[tokio::test]
async fn mixed_nested_ingest_returns_arrow_unions_from_cold_persisted_pages() {
    use arrow_array::{Array, UInt64Array, UnionArray};
    use arrow_schema::UnionFields;
    use rtdb_storage_encoding::{logical::LogicalType, ordered::StructFields, value::Value};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let record = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
    let list = Value::list(vec![Value::Utf8("list".into())]);
    let fixed = Value::FixedSizeList(vec![Value::I64(13), Value::I64(21)].into());
    let uuid = Value::Uuid([3; 16]);
    let upload = |ids: Vec<i64>, logical: LogicalType, values: &[Value]| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Int64, false),
            rtdb_columnar::to_field("v", &logical).unwrap(),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(ids)),
            rtdb_columnar::build_array(&logical, values).unwrap(),
        ]).unwrap()
    };
    let tx = client.begin().await;
    let command = CommandStatementIngest { table: "docs".into(), transaction_id: Some(tx.clone()), ..Default::default() };
    client.upload(command.clone(), vec![upload(vec![1, 2], record.logical_type().maybe(), &[record.clone(), Value::Null])]).await;
    client.upload(command.clone(), vec![upload(vec![3], list.logical_type(), std::slice::from_ref(&list))]).await;
    let aliases = UnionFields::try_new([3, 8], [Field::new("u", DataType::UInt64, false), Field::new("s", DataType::Int64, false)]).unwrap();
    let aliases = UnionArray::try_new(aliases, vec![3i8, 8].into(), Some(vec![0i32, 0].into()),
        vec![Arc::new(UInt64Array::from(vec![4])), Arc::new(Int64Array::from(vec![9]))]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("v", aliases.data_type().clone(), false)]));
    let aliases = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![4, 5])), Arc::new(aliases)]).unwrap();
    client.upload(command.clone(), vec![aliases]).await;
    client.upload(command.clone(), vec![upload(vec![6], fixed.logical_type(), std::slice::from_ref(&fixed))]).await;
    client.upload(command, vec![upload(vec![7], uuid.logical_type(), std::slice::from_ref(&uuid))]).await;
    client.end(tx, true).await.unwrap();

    running.flush(DEFAULT_DATABASE).await;

    let mut rows: Vec<_> = client.query("SELECT _id, v FROM docs").await.iter().flat_map(|batch| {
        let schema = batch.schema();
        let field = schema.field(1);
        assert!(matches!(rtdb_columnar::from_field(field).unwrap(), LogicalType::Union(_)));
        let array = batch.column(1).as_any().downcast_ref::<UnionArray>().unwrap();
        (0..batch.num_rows()).map(|row| (integer(batch, 0, row), rtdb_columnar::read_value(field, array, row).unwrap())).collect::<Vec<_>>()
    }).collect();
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(rows, [(1, record), (2, Value::Null), (3, list), (4, Value::I64(4)), (5, Value::I64(9)), (6, fixed), (7, uuid)]);
    running.stop().await;
}

#[tokio::test]
async fn arrow_ingest_batches_and_sql_deletes_keep_transaction_order() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("score", DataType::UInt64, true),
    ]));
    let batch = |ids, scores| RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(arrow_array::UInt64Array::from(scores)),
    ]).unwrap();
    let tx = client.begin().await;
    let put = CommandStatementIngest { table: "docs".into(), transaction_id: Some(tx.clone()), ..Default::default() };
    client.upload(put.clone(), vec![batch(vec![1i64, 2], vec![Some(99u64), None])]).await;
    client.update("DELETE FROM docs WHERE _id = 1", Some(tx.clone())).await;
    client.upload(put, vec![batch(vec![1i64], vec![Some(100)])]).await;
    client.end(tx, true).await.unwrap();

    let rows = client.query("SELECT _id, score FROM docs ORDER BY _id").await;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let first = &rows[0];
    assert_eq!(integer(first, 0, 0), 1);
    assert_eq!(integer(first, 1, 0), 100);
    let (last, row) = if first.num_rows() == 2 { (first, 1) } else { (&rows[1], 0) };
    assert_eq!(integer(last, 0, row), 2);
    assert!(last.column(1).is_null(row));
    running.stop().await;
}

#[tokio::test]
async fn shutdown_joins_a_call_waiting_for_its_first_upload_message() {
    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let request = client.request(futures::stream::pending::<arrow_flight::FlightData>()); let upload = tokio::spawn(async move { client.client.do_put(request).await });
    tokio::task::yield_now().await; running.stop().await;
    assert!(tokio::time::timeout(Duration::from_secs(2), upload).await.unwrap().unwrap().is_err());
}

#[tokio::test]
async fn bearer_cookie_disagreement_and_replayed_different_basic_header_are_rejected_without_leaking_calls() {
    let running = Running::start(Some("correct"), FlightTransport::default()).await;
    let mut first = Client::connect(&running.server, Some("rtdb:correct")).await; let second = Client::connect(&running.server, Some("rtdb:correct")).await;
    let descriptor = FlightDescriptor::new_cmd(CommandGetCatalogs {}.as_any().encode_to_vec());
    let mut request = first.request(descriptor.clone()); request.metadata_mut().insert("cookie", second.headers.get("cookie").unwrap().clone());
    assert_eq!(first.client.get_flight_info(request).await.unwrap_err().code(), tonic::Code::Unauthenticated);
    let mut request = first.request(descriptor); use base64::Engine;
    request.metadata_mut().insert("authorization", format!("basic {}", base64::engine::general_purpose::STANDARD.encode("rtdb:correct")).parse().unwrap());
    assert_eq!(first.client.get_flight_info(request).await.unwrap_err().code(), tonic::Code::Unauthenticated);
    assert_eq!(integer(&first.query("SELECT 42::bigint AS n").await[0], 0, 0), 42); running.stop().await;
}

fn assert_sql_diagnostic(error: &Status, span: std::ops::Range<usize>, token: &str) {
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let message = format!("Errors parsing SQL statement:\n  - Syntax error at byte {}..{}: expected SELECT, FROM, VALUES, RECORDS, or parenthesized query, found '{token}'", span.start, span.end);
    assert_eq!(error.message(), message);
    let detail = rtdb_wire::grpc::decode_status_anomaly(error).unwrap();
    assert_eq!(detail.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    assert_eq!(detail.code, detail.code.public_code(), "no code name crosses the wire");
    assert_eq!(detail.message.as_deref(), Some(error.message()));
    assert!(detail.context.is_empty());
}

#[tokio::test]
async fn initial_statement_reports_use_direct_parser_anomaly_metadata_on_remote_flight() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, diagnostic) in [
        ("SELEC 1", "SELEC"),
        ("extra SELECT 1", "extra"),
    ] {
        let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
        let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
        let request = client.request(descriptor);
        let error = client.client.get_flight_info(request).await.unwrap_err();
        assert_sql_diagnostic(&error, 0..diagnostic.len(), diagnostic);
    }
    assert_eq!(integer(&client.query("SELECT 42::bigint AS answer").await[0], 0, 0), 42);
    running.stop().await;
}

#[tokio::test]
async fn schema_and_prepare_report_direct_parser_errors_and_keep_the_flight_session() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, diagnostic) in [
        ("SELEC 1", "SELEC"),
        ("extra SELECT 1", "extra"),
    ] {
        let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
        let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        let error = client.client.get_schema(request).await.unwrap_err();
        assert_sql_diagnostic(&error, 0..diagnostic.len(), diagnostic);

        let request = ActionCreatePreparedStatementRequest { query: sql.into(), transaction_id: None };
        let error = client.action("CreatePreparedStatement", request.as_any().encode_to_vec().into()).await.unwrap_err();
        assert_sql_diagnostic(&error, 0..diagnostic.len(), diagnostic);
    }

    let sql = "SELECT 42::bigint AS answer";
    let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let schema = Schema::try_from(client.client.get_schema(request).await.unwrap().into_inner()).unwrap();
    assert_eq!(schema.fields()[0].name(), "answer");
    assert_eq!(schema.fields()[0].data_type(), &DataType::Int64);
    assert!(!client.prepare(sql, None).await.prepared_statement_handle.is_empty());
    running.stop().await;
}

#[tokio::test]
async fn flight_reports_reached_window_binding_and_exposes_only_public_window_fields() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let sql = "SELECT RANK() OVER (ORDER BY missing)";
    let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let describe_error = client.client.get_schema(request).await.unwrap_err();
    let request = ActionCreatePreparedStatementRequest { query: sql.into(), transaction_id: None };
    let prepare_error = client.action("CreatePreparedStatement", request.as_any().encode_to_vec().into()).await.unwrap_err();
    for error in [describe_error, prepare_error] {
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(error.message(), "Window function rank");
        let detail = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
        assert_eq!(detail.kind, rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported));
        assert_eq!(detail.code, detail.code.public_code());
        assert_eq!(detail.message.as_deref(), Some("Window function rank"));
    }

    let sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY id + 1) AS rn FROM (VALUES (2), (1)) AS t(id) ORDER BY rn";
    let prepared = client.prepare(sql, None).await;
    let command = CommandPreparedStatementQuery { prepared_statement_handle: prepared.prepared_statement_handle };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let schema = info.clone().try_decode_schema().unwrap();
    let fields = schema.fields().iter().map(|field| (field.name().as_str(), field.data_type())).collect::<Vec<_>>();
    assert_eq!(fields, [("id", &DataType::Int64), ("rn", &DataType::Int64)]);
    let mut result = Vec::new();
    for batch in client.redeem(&info).await {
        assert_eq!(batch.schema().as_ref(), &schema);
        result.extend((0..batch.num_rows()).map(|row| (integer(&batch, 0, row), integer(&batch, 1, row))));
    }
    assert_eq!(result, [(1, 1), (2, 2)]);
    running.stop().await;
}

#[tokio::test]
async fn uploaded_statement_errors_keep_direct_diagnostics_and_allow_the_next_update() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, diagnostic) in [
        ("SELEC 1", "SELEC"),
        ("extra SELECT 1", "extra"),
    ] {
        let command = CommandStatementUpdate { query: sql.into(), transaction_id: None };
        let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
        let data = arrow_flight::FlightData { flight_descriptor: Some(descriptor), ..Default::default() };
        let request = client.request(futures::stream::iter([data]));
        let error = client.client.do_put(request).await.unwrap_err();
        assert_sql_diagnostic(&error, 0..diagnostic.len(), diagnostic);
    }
    client.update("INSERT INTO docs (_id,n) VALUES (1,42)", None).await;
    assert_eq!(integer(&client.query("SELECT n FROM docs WHERE _id = 1").await[0], 0, 0), 42);
    running.stop().await;
}

#[tokio::test]
async fn get_schema_reports_a_later_statement_under_the_direct_grammar() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let command = CommandStatementQuery { query: "SELECT 1; SELEC 1".into(), transaction_id: None };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let error = client.client.get_schema(request).await.unwrap_err();
    assert_sql_diagnostic(&error, 10..15, "SELEC");
    running.stop().await;
}

#[tokio::test]
async fn commented_controls_set_and_report_the_flight_session_timezone() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("/* outer /* nested */ comment */ SET TIME ZONE 'America/New_York';", None).await;

    let show = "SHOW TIME -- ;\n ZONE;";
    let command = CommandStatementQuery { query: show.into(), transaction_id: None };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let schema = Schema::try_from(client.client.get_schema(request).await.unwrap().into_inner()).unwrap();
    assert_eq!(schema.field(0).name(), "timezone");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    let info = client.info(show, None).await;
    assert_eq!(info.clone().try_decode_schema().unwrap(), schema);
    let timezone = |batches: &[RecordBatch]| {
        assert_eq!(batches[0].num_rows(), 1);
        let column = batches[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
        column.value(0).to_owned()
    };
    assert_eq!(timezone(&client.redeem(&info).await), "America/New_York");

    let update = client.info("SET TIME ZONE /* zone */ 'UTC';", None).await;
    assert!(client.redeem(&update).await.is_empty());
    let command = CommandStatementQuery { query: "SET TIME ZONE 'Asia/Tokyo' TRAILING".into(), transaction_id: None };
    let request = client.request(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let error = client.client.get_flight_info(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    assert_eq!(timezone(&client.query(show).await), "UTC");
    running.stop().await;
}

#[tokio::test]
async fn write_transaction_reads_its_writes_and_sql_transaction_control_names_the_api() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, Some("rtdb:secret")).await;
    let mut other = Client::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO docs (_id, n) VALUES (0, 0)", None).await;
    let tx = client.begin().await;
    client.update("INSERT INTO docs (_id, n) VALUES (1, 42)", Some(tx.clone())).await;
    let query = "SELECT n::BIGINT FROM docs WHERE _id = 1";
    let info = client.info(query, Some(tx.clone())).await;
    assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 42);
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    assert_eq!(other.client.do_get(other.request(ticket.clone())).await.unwrap_err().code(), tonic::Code::NotFound);
    client.end(tx, false).await.unwrap();
    assert_eq!(client.client.do_get(client.request(ticket)).await.unwrap_err().code(), tonic::Code::NotFound);
    assert_eq!(client.query(query).await.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

    let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery {
        query: "BEGIN".into(), transaction_id: None,
    }.as_any().encode_to_vec());
    let error = client.client.get_flight_info(client.request(descriptor)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("BeginTransaction"));
    assert!(rtdb_wire::grpc::decode_status_anomaly(&error).is_some());
    running.stop().await;
}

#[tokio::test]
async fn malformed_end_transaction_leaves_the_handle_available_to_commit() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let tx = client.begin().await;
    client.update("INSERT INTO docs (_id) VALUES (1)", Some(tx.clone())).await;
    for action in [0, i32::MAX] {
        let body = ActionEndTransactionRequest { transaction_id: tx.clone(), action }.as_any().encode_to_vec();
        let error = client.action("EndTransaction", body.into()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    client.end(tx, true).await.unwrap();
    let page = client.query("SELECT _id::BIGINT FROM docs").await;
    assert_eq!(integer(&page[0], 0, 0), 1);
    running.stop().await;
}

#[tokio::test]
async fn end_transaction_returns_a_typed_error_for_a_refused_commit() {
    use rtdb_value::error::{ConflictKind, Kind};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, Some("rtdb:secret")).await;
    let mut other = Client::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO docs (_id, n) VALUES (1, 10)", None).await;
    let tx = client.begin().await;
    client.update("INSERT INTO docs (_id, n) VALUES (3, 30)", Some(tx.clone())).await;
    let query = "SELECT n::BIGINT FROM docs WHERE _id = 2";
    let snapshot = client.info(query, Some(tx.clone())).await;
    assert_eq!(client.redeem(&snapshot).await.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    other.update("INSERT INTO docs (_id, n) VALUES (2, 100)", None).await;
    assert_eq!(integer(&other.query(query).await[0], 0, 0), 100);

    let error = client.end(tx.clone(), true).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
    assert_eq!(anomaly.kind, Kind::Conflict(ConflictKind::SerializationFailure));
    assert_eq!(client.end(tx, false).await.unwrap_err().code(), tonic::Code::NotFound);
    assert_eq!(integer(&client.query(query).await[0], 0, 0), 100);
    assert_eq!(client.query("SELECT n::BIGINT FROM docs WHERE _id = 3").await.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    running.stop().await;
}

#[tokio::test]
async fn update_routes_return_the_adbc_not_an_update_anomaly_for_queries() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let prepared = client.prepare("SELECT 1", None).await;
    let commands = [
        CommandStatementUpdate { query: "SELECT 1".into(), transaction_id: None }.as_any(),
        CommandStatementUpdate { query: "SHOW application_name".into(), transaction_id: None }.as_any(),
        CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle }.as_any(),
    ];
    for command in commands {
        let descriptor = FlightDescriptor::new_cmd(command.encode_to_vec());
        let data = arrow_flight::FlightData { flight_descriptor: Some(descriptor), ..Default::default() };
        let request = client.request(futures::stream::iter([data]));
        let error = match client.client.do_put(request).await {
            Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        };
        assert_eq!((error.code(), error.message()), (tonic::Code::InvalidArgument, "not an update"));
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    }
    running.stop().await;
}

#[tokio::test]
async fn a_prepared_patch_reads_its_nulls_as_the_uploaded_schema_states() {
    use arrow_array::{Array, StructArray};
    use arrow_schema::Fields;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO marked RECORDS {_id: 1, a: 1}, {_id: 2, a: 2}", None).await;
    let prepared = client.prepare("PATCH INTO marked RECORDS ?", None).await;
    let command = || CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle.clone() };
    let page = |nulls: Option<&str>, values: [Option<i64>; 2]| {
        let fields: Fields = ["_id", "a"].into_iter().map(|name| Field::new(name, DataType::Int64, true)).collect();
        let records = StructArray::new(fields.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Int64Array::from(values.to_vec()))], None);
        let marker = nulls.map(|nulls| ("rtdb.record_nulls".to_owned(), nulls.to_owned()));
        let schema = Schema::new(vec![Field::new("record", DataType::Struct(fields), false)]).with_metadata(marker.into_iter().collect::<arrow_schema::Metadata>());
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(records)]).unwrap()
    };
    async fn stored(client: &mut Client) -> Vec<Option<i64>> {
        client.query("SELECT a FROM marked ORDER BY _id").await.iter()
            .flat_map(|batch| (0..batch.num_rows()).map(|row| (!batch.column(0).is_null(row)).then(|| integer(batch, 0, row))).collect::<Vec<_>>())
            .collect()
    }

    client.upload(command(), vec![page(Some("absent"), [None, Some(20)])]).await;
    assert_eq!(stored(&mut client).await, [Some(1), Some(20)]);
    client.upload(command(), vec![page(Some("stored"), [Some(10), None])]).await;
    assert_eq!(stored(&mut client).await, [Some(10), None]);

    let unmarked = page(None, [None, Some(30)]);
    let mut data = arrow_flight::utils::batches_to_flight_data(unmarked.schema().as_ref(), [&unmarked]).unwrap();
    data[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command().as_any().encode_to_vec()));
    let request = client.request(futures::stream::iter(data));
    let refused = match client.client.do_put(request).await {
        Ok(response) => response.into_inner().try_collect::<Vec<_>>().await.unwrap_err(),
        Err(refused) => refused,
    };
    assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap().code.name, "rtdb.tx/patch-null");
    assert_eq!(stored(&mut client).await, [Some(10), None]);
    running.stop().await;
}

#[tokio::test]
async fn uuid_and_fixed_size_binary_results_keep_their_arrow_storage_and_extension() {
    use arrow_array::{Array, FixedSizeBinaryArray};
    use std::collections::HashMap;
    let running = Running::start(None, FlightTransport::default()).await; let mut client = Client::connect(&running.server, None).await;
    let uuid_metadata = HashMap::from([("ARROW:extension:name".to_owned(), "arrow.uuid".to_owned()), ("ARROW:extension:metadata".to_owned(), String::new())]);
    let uuids: [Option<[u8; 16]>; 2] = [Some(std::array::from_fn(|index| 0xf0 | index as u8)), None];
    let fixed: [Option<[u8; 4]>; 2] = [None, Some([0xde, 0xad, 0xbe, 0xef])];
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(uuid_metadata.clone()),
        Field::new("b", DataType::FixedSizeBinary(4), true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids.iter().map(|value| value.as_ref().map(|bytes| bytes.as_slice())), 16).unwrap()),
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(fixed.iter().map(|value| value.as_ref().map(|bytes| bytes.as_slice())), 4).unwrap()),
    ]).unwrap();
    client.upload(CommandStatementIngest { table: "docs".into(), ..Default::default() }, vec![batch]).await;
    let info = client.info("SELECT u, b, UUID 'f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff' AS literal FROM docs ORDER BY _id", None).await;
    let root_published = info.clone().try_decode_schema().unwrap();
    let rows = client.redeem(&info).await;
    assert_eq!(rows[0].schema().as_ref(), &root_published);
    let field = |name: &str| root_published.field_with_name(name).unwrap().clone();
    for name in ["u", "literal"] {
        assert_eq!(field(name).data_type(), &DataType::FixedSizeBinary(16));
        assert_eq!(field(name).metadata(), &uuid_metadata);
    }
    assert_eq!(field("b").data_type(), &DataType::FixedSizeBinary(4));
    assert!(field("b").metadata().get("ARROW:extension:name").is_none());
    let column = |name: &str| rows.iter().flat_map(|page| {
        let array = page.column_by_name(name).unwrap().as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().clone();
        (0..array.len()).map(move |row| array.is_valid(row).then(|| array.value(row).to_vec()))
    }).collect::<Vec<_>>();
    assert_eq!(column("u"), uuids.iter().map(|value| value.map(|bytes| bytes.to_vec())).collect::<Vec<_>>());
    assert_eq!(column("b"), fixed.iter().map(|value| value.map(|bytes| bytes.to_vec())).collect::<Vec<_>>());
    assert_eq!(column("literal"), vec![uuids[0].map(|bytes| bytes.to_vec()); 2]);
    running.stop().await;
}

#[tokio::test]
async fn transactional_record_inserts_with_many_parameter_rows_release_their_memory() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let baseline = running.node.memory().used_bytes();
    for batch in 0..2i64 {
        let transaction = client.begin().await;
        let prepared = client.prepare(r#"INSERT INTO docs RECORDS {"_id": ?, "num": ?}"#, Some(transaction.clone())).await;
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false), Field::new("b", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from_iter_values((0..1000).map(|i| batch * 1000 + i))), Arc::new(Int64Array::from_iter_values(0..1000))]).unwrap();
        client.upload(CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle }, vec![rows]).await;
        client.end(transaction, true).await.unwrap();
    }
    assert_eq!(integer(&client.query("SELECT COUNT(*) FROM docs").await[0], 0, 0), 2000);
    assert!(running.node.memory().used_bytes() - baseline < 16 << 20);
    running.stop().await;
}

#[tokio::test]
async fn bulk_ingest_and_insert_select_preserve_fixed_float_embeddings() {
    use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array};
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    let vectors = FixedSizeListArray::try_new(item, 2, Arc::new(Float32Array::from(vec![2.0, 0.0, 0.0, 3.0])), None).unwrap();
    let schema = Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("embedding", vectors.data_type().clone(), false)]);
    let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(vectors)]).unwrap();
    client.upload(CommandStatementIngest { table: "vectors".into(), ..Default::default() }, vec![batch]).await;
    client.update("INSERT INTO vectors_copy (_id, embedding) SELECT _id, embedding FROM vectors", None).await;
    for table in ["vectors", "vectors_copy"] {
        let sql = format!("SELECT embedding, COSINE_DISTANCE(embedding, ARRAY[1,0]) AS d FROM {table} ORDER BY _id");
        let results = client.query(&sql).await;
        let vectors = results[0].column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        let values = vectors.values().as_any().downcast_ref::<Float32Array>().unwrap();
        let distances = results[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(values.values().as_ref(), &[2.0, 0.0, 0.0, 3.0]);
        assert_eq!(distances.values().as_ref(), &[0.0, 1.0]);
    }
    let query = client.prepare("SELECT _id, embedding, COSINE_DISTANCE(embedding, ?) AS d FROM vectors_copy ORDER BY d, _id LIMIT 1", None).await;
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    let value = FixedSizeListArray::try_new(item, 2, Arc::new(Float32Array::from(vec![0.0, 1.0])), None).unwrap();
    let schema = Schema::new(vec![Field::new("", value.data_type().clone(), false)]);
    let args = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(value)]).unwrap();
    let command = CommandPreparedStatementQuery { prepared_statement_handle: query.prepared_statement_handle };
    let descriptor = CommandPreparedStatementQuery { prepared_statement_handle: command.prepared_statement_handle.clone() };
    client.upload(command, vec![args]).await;
    let request = client.request(FlightDescriptor::new_cmd(descriptor.as_any().encode_to_vec()));
    let info = client.client.get_flight_info(request).await.unwrap().into_inner();
    let result = client.redeem(&info).await;
    assert_eq!(integer(&result[0], 0, 0), 2);
    let output = result[0].column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(output.values().as_any().downcast_ref::<Float32Array>().unwrap().values().as_ref(), &[0.0, 3.0]);
    running.stop().await;
}

#[tokio::test]
async fn a_header_without_effect_is_refused_by_its_name() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let query = FlightDescriptor::new_cmd(CommandStatementQuery { query: "SELECT 1".into(), transaction_id: None }.as_any().encode_to_vec());
    for header in ["x-rtdb-valid_at", "x-rtdb-valid-form", "x-rtdb-require"] {
        let mut request = client.request(query.clone());
        request.metadata_mut().insert(header, "5".parse().unwrap());
        let refused = client.client.get_flight_info(request).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{header}");
        assert!(refused.message().contains(header), "{}", refused.message());
    }
    client.headers.insert(rtdb_flight_sql::VALID_AT_HEADER, "5".parse().unwrap());
    let refused = client.refused("INSERT INTO docs (_id) VALUES (1)", None).await;
    assert!(refused.message().contains(rtdb_flight_sql::VALID_AT_HEADER), "{}", refused.message());
    client.headers.remove(rtdb_flight_sql::VALID_AT_HEADER);
    client.update("INSERT INTO docs (_id) VALUES (2)", None).await;
    assert_eq!(client.query("SELECT _id FROM docs").await.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    running.stop().await;
}

#[tokio::test]
async fn retired_owned_actions_are_not_served() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let request = client.request(arrow_flight::Empty {});
    let actions: Vec<_> = client.client.list_actions(request).await.unwrap().into_inner().try_collect().await.unwrap();
    assert!(actions.iter().all(|action| !action.r#type.starts_with("rtdb.owned.")));
    assert!(actions.iter().all(|action| !action.r#type.starts_with("rtdb.store.")));
    assert!(actions.iter().all(|action| action.r#type != "rtdb.v1.Transact"));
    assert!(actions.iter().any(|action| action.r#type == "BeginTransaction"));
    for name in ["rtdb.owned.OpenRead.v3", "rtdb.owned.DecideHosted.v4", "rtdb.owned.OfferFundedMutationClock.v1", "rtdb.store.v1.Read", "rtdb.store.v1.Append", "rtdb.v1.Transact"] {
        assert_eq!(client.action(name, Bytes::new()).await.unwrap_err().code(), tonic::Code::Unimplemented);
    }
    let exchange = client.request(futures::stream::empty::<arrow_flight::FlightData>());
    assert_eq!(client.client.do_exchange(exchange).await.unwrap_err().code(), tonic::Code::Unimplemented);
    let mut upload = client.request(futures::stream::empty::<arrow_flight::FlightData>());
    upload.metadata_mut().insert("x-rtdb-owned-write", "rtdb.owned.DecideHostedStream.v1".parse().unwrap());
    assert_eq!(client.client.do_exchange(upload).await.unwrap_err().code(), tonic::Code::InvalidArgument, "a retired header");
    running.stop().await;
}

#[tokio::test]
async fn prepared_control_uses_the_first_uploaded_arrow_parameter_row() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let control = client.prepare("SET TIME ZONE CASE WHEN CARDINALITY(?) = 3 THEN 'Europe/Paris' ELSE 'UTC' END", None).await;
    let list = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Float64Type, _, _>([
        Some([Some(-0.0), None, Some(1.25)]),
        None,
    ]);
    let batch = RecordBatch::try_from_iter([("vector", Arc::new(list) as arrow_array::ArrayRef)]).unwrap();
    client.upload(CommandPreparedStatementUpdate { prepared_statement_handle: control.prepared_statement_handle }, vec![batch]).await;
    let rows = client.query("SHOW TIME ZONE").await;
    let timezone = rows[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(timezone.value(0), "Europe/Paris");
    running.stop().await;
}

#[tokio::test]
async fn do_action_decodes_bodies_within_the_message_limit_and_refuses_bodies_past_it() {
    let running = Running::start(None, FlightTransport { maximum_message_bytes: 64 * 1024, ..Default::default() }).await;
    let mut client = Client::connect(&running.server, None).await;
    let handle = client.begin().await;
    client.end(handle, false).await.unwrap();
    let within = client.action("rtdb.test.Unknown", vec![7; 32 * 1024].into()).await.unwrap_err();
    assert_ne!(within.code(), tonic::Code::OutOfRange, "{within:?}");
    let beyond = client.action("rtdb.test.Unknown", vec![7; 128 * 1024].into()).await.unwrap_err();
    assert_eq!(beyond.code(), tonic::Code::OutOfRange, "{beyond:?}");
    running.stop().await;
}

#[tokio::test]
async fn run_tickets_redeem_on_a_restarted_server_at_their_basis_while_inspection_tickets_do_not() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let run = client.info("SELECT COUNT(*) AS n FROM docs", None).await;
    let inspection = client.info("SHOW search_path", None).await;
    client.update("INSERT INTO docs (_id) VALUES (2)", None).await;

    // A second server on the node has no sessions, as a restarted one does, and seals under the pool's one key.
    let auth = Authenticator::open(AuthConfig::InsecureLocalRoot, MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
    let config = FlightTransport::default();
    let (restarted, driver, listener) = support::bind_flight(config, FlightPorts::default(), pool_sessions(&running.node), auth, Arc::new(ManualClock(AtomicI64::new(0))), None).await.unwrap();
    let restarted_task = tokio::spawn(support::run_flight(restarted.clone(), driver, listener, rtdb_grpc::router::GrpcPathRouter::new(rtdb_effects::system::monotonic())));
    let mut later = Client::connect(&restarted, None).await;
    assert_eq!(integer(&later.redeem(&run).await[0], 0, 0), 1, "the run ticket reads at the basis it was described at");
    let ticket = inspection.endpoint[0].ticket.clone().unwrap();
    assert_eq!(later.client.do_get(later.request(ticket)).await.unwrap_err().code(), tonic::Code::NotFound);
    restarted.shutdown();
    tokio::time::timeout(Duration::from_secs(10), restarted_task).await.unwrap().unwrap().unwrap();
    running.stop().await;
}

#[tokio::test]
async fn prepared_get_schema_returns_empty_for_updates_and_rejects_tx_control_sql() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = Client::connect(&running.server, None).await;

    for sql in ["INSERT INTO docs (_id) VALUES (1)", "SET TIME ZONE 'UTC'"] {
        let prepared = client.prepare(sql, None).await;
        let request = client.request(FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery { prepared_statement_handle: prepared.prepared_statement_handle }.as_any().encode_to_vec(),
        ));
        let schema = Schema::try_from(client.client.get_schema(request).await.unwrap().into_inner()).unwrap();
        assert!(schema.fields().is_empty(), "{sql}: {schema:?}");

        let adhoc = client.request(FlightDescriptor::new_cmd(
            CommandStatementQuery { query: sql.into(), transaction_id: None }.as_any().encode_to_vec(),
        ));
        let error = client.client.get_schema(adhoc).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{sql}");
        assert!(error.message().contains("only supports queries"), "{sql}: {}", error.message());
    }

    for sql in ["BEGIN", "START TRANSACTION", "COMMIT", "ROLLBACK"] {
        let prepare = ActionCreatePreparedStatementRequest { query: sql.into(), transaction_id: None };
        let error = client.action("CreatePreparedStatement", prepare.as_any().encode_to_vec().into()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "prepare {sql}");
        assert!(error.message().contains("BeginTransaction"), "prepare {sql}: {}", error.message());
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid), "prepare {sql}");

        let adhoc = client.request(FlightDescriptor::new_cmd(
            CommandStatementQuery { query: sql.into(), transaction_id: None }.as_any().encode_to_vec(),
        ));
        let error = client.client.get_schema(adhoc).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "schema {sql}");
        assert!(error.message().contains("BeginTransaction"), "schema {sql}: {}", error.message());
    }
    running.stop().await;
}

#[path = "flight/v1_contract.rs"]
mod v1_contract;

/// A Flight SQL server on virtual time, its network in memory, with `notes` in a search index whose next read takes as long
/// as a test says.
async fn long_reads(effects: rtdb_effects::Effects) -> (Running, Arc<fixtures::lost_file::TakesLong>) {
    let (reads, side_indexes) = fixtures::lost_file::long_search();
    let running = Running::start_simulated(effects, side_indexes).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("CREATE SEARCH INDEX notes_title ON notes (title)", None).await;
    client.update("INSERT INTO notes (_id, title) VALUES (1, 'note one'), (2, 'note two')", None).await;
    running.flush(DEFAULT_DATABASE).await;
    (running, reads)
}

fn on_virtual_time<F: std::future::Future<Output = ()>>(test: impl FnOnce(rtdb_effects::Effects) -> F) {
    use rtdb_effects::deterministic::{DEFAULT_EPOCH, DeterministicEffects, FaultPlan, Seed};
    let det = DeterministicEffects::with_host_sockets(Seed(14), DEFAULT_EPOCH, FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(Box::pin(test(effects)));
}

const LONG_READ: &str = "SELECT _id FROM notes WHERE MATCH(title, 'note') ORDER BY _id";

#[test]
fn a_flight_statement_longer_than_a_held_read_goes_unjudged_passes_and_its_transaction_commits() {
    on_virtual_time(|effects| async move {
        let monotonic = Arc::clone(effects.monotonic());
        let (running, reads) = long_reads(effects).await;
        let mut client = Client::connect(&running.server, None).await;
        let transaction = client.begin().await;
        let info = client.info("SELECT count(*) FROM notes", Some(transaction.clone())).await;
        assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 2);
        let long = 3 * rtdb_session::HeldJudgement::UNJUDGED;
        reads.next_takes(long);
        let started = monotonic.now();
        let info = client.info(LONG_READ, Some(transaction.clone())).await;
        let batches = client.redeem(&info).await;
        assert_eq!(reads.begun.load(Ordering::SeqCst), 1, "the statement took the long read");
        assert!(monotonic.now().saturating_duration_since(started) >= long);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        client.update("INSERT INTO notes (_id, title) VALUES (3, 'later')", Some(transaction.clone())).await;
        client.end(transaction, true).await.unwrap();
        assert_eq!(integer(&client.query("SELECT count(*) FROM notes").await[0], 0, 0), 3);
        drop(client);
        running.stop().await;
    });
}

#[test]
fn an_erase_that_runs_out_during_a_long_flight_statement_cancels_it_and_fails_its_transaction() {
    on_virtual_time(|effects| async move {
        let monotonic = Arc::clone(effects.monotonic());
        let (running, reads) = long_reads(effects).await;
        let mut client = Client::connect(&running.server, None).await;
        let mut eraser = Client::connect(&running.server, None).await;
        let transaction = client.begin().await;
        let info = client.info("SELECT count(*) FROM notes", Some(transaction.clone())).await;
        assert_eq!(integer(&client.redeem(&info).await[0], 0, 0), 2);
        reads.next_takes(Duration::from_secs(3600));
        let started = monotonic.now();
        let read = async {
            let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery { query: LONG_READ.into(), transaction_id: Some(transaction.clone()) }.as_any().encode_to_vec());
            let request = client.request(descriptor);
            let info = client.client.get_flight_info(request).await?.into_inner();
            let request = client.request(info.endpoint[0].ticket.clone().unwrap());
            client.client.do_get(request).await?.into_inner().try_collect::<Vec<_>>().await
        };
        let erase = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(reads.begun.load(Ordering::SeqCst), 1, "the statement is in the long read");
            eraser.update("ERASE FROM notes WHERE _id = 1", None).await;
            let erased = running.seat(DEFAULT_DATABASE).maintenance().applied_head().await.unwrap().cut().system_time;
            let cutoff = fixtures::lineage::erase_serve_cutoff(erased).0;
            running.cell.set_keeper_interval(cutoff, cutoff + 1);
        };
        let (answer, ()) = tokio::join!(read, erase);
        assert!(answer.is_err(), "the statement is cancelled");
        assert!(monotonic.now().saturating_duration_since(started) < rtdb_session::HeldJudgement::UNJUDGED);
        let refused = client.end(transaction, true).await.err().expect("its transaction has failed");
        let refused = rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap();
        assert!(refused.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::SerializationFailure)), "{refused:?}");
        drop((client, eraser));
        running.stop().await;
    });
}

/// A client that opens an answer larger than HTTP/2 takes at once and does not read it. Once an erase has run out the node
/// drops the rest, and what the client then reads ends in an error: Flight SQL has no other mark of a whole answer.
#[test]
fn an_erase_that_runs_out_while_a_flight_client_does_not_read_ends_its_answer_with_an_error() {
    // More than the 2 MiB that the client's HTTP/2 stream takes unread, and no two titles alike.
    const NOTES: i64 = 6_000;
    const TITLE: usize = 1 << 10;
    on_virtual_time(|effects| async move {
        let (running, _) = long_reads(effects).await;
        let mut eraser = Client::connect(&running.server, None).await;
        let ids: Vec<i64> = (10..10 + NOTES).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("title", DataType::Utf8, false)]));
        for part in ids.chunks(500) {
            let titles = StringArray::from_iter_values(part.iter().map(|id| format!("{id:0TITLE$}")));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(part.to_vec())), Arc::new(titles)]).unwrap();
            let ingest = CommandStatementIngest { table: "notes".into(), ..Default::default() };
            eraser.upload(ingest, vec![batch]).await;
        }

        let mut client = Client::connect(&running.server, None).await;
        let info = client.info("SELECT _id, title FROM notes", None).await;
        let request = client.request(info.endpoint[0].ticket.clone().unwrap());
        let mut answer = client.client.do_get(request).await.unwrap().into_inner();
        assert!(answer.message().await.unwrap().is_some(), "the answer has begun");

        eraser.update("ERASE FROM notes WHERE _id = 1", None).await;
        let erased = running.seat(DEFAULT_DATABASE).maintenance().applied_head().await.unwrap().cut().system_time;
        let cutoff = fixtures::lineage::erase_serve_cutoff(erased).0;
        running.cell.set_keeper_interval(cutoff, cutoff + 1);
        tokio::time::sleep(rtdb_grpc::egress::UNPULLED + rtdb_grpc::egress::UNSENT + Duration::from_secs(10)).await;

        let mut taken = 0;
        let end = loop {
            match answer.message().await {
                Ok(Some(data)) => taken += data.data_body.len(),
                Ok(None) => break None,
                Err(cut) => break Some(cut),
            }
        };
        assert!(taken < NOTES as usize * TITLE, "the rest of the answer was dropped");
        assert!(end.is_some(), "a cut answer never ends in order");

        let mut again = Client::connect(&running.server, None).await;
        assert_eq!(integer(&again.query("SELECT count(*) FROM notes").await[0], 0, 0), NOTES + 1);
        drop((client, eraser, again));
        running.stop().await;
    });
}

/// The rows of a prepared statement's upload whose client leaves in the middle are no arguments, however many had arrived.
#[test]
fn an_upload_that_its_client_cancels_writes_nothing() {
    on_virtual_time(|effects| async move {
        let (running, _) = long_reads(effects).await;
        let mut client = Client::connect(&running.server, None).await;
        let prepared = client.prepare("INSERT INTO notes (_id, title) VALUES (?, 'uploaded')", None).await;
        let command = CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle.clone() };
        let batches = vec![arguments(vec![3, 4])];
        let mut data = arrow_flight::utils::batches_to_flight_data(batches[0].schema().as_ref(), &batches).unwrap();
        data[0].flight_descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
        let request = client.request(futures::stream::iter(data).chain(futures::stream::pending()));
        let upload = tokio::time::timeout(Duration::from_secs(5), client.client.do_put(request)).await;
        assert!(upload.is_err(), "the server waits for the rest of the upload");

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(integer(&client.query("SELECT count(*) FROM notes").await[0], 0, 0), 2);
        client.upload(CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle }, vec![arguments(vec![3, 4])]).await;
        assert_eq!(integer(&client.query("SELECT count(*) FROM notes").await[0], 0, 0), 4);
        drop(client);
        running.stop().await;
    });
}
