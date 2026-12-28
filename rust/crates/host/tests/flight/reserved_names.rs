//! No caller of the listener writes a table that RTDB or a typed submission writes, whichever call it uses and however
//! it spells the name.

use rtdb_value::error::Anomaly;

use super::*;

/// One table of each kind the engine reads as its own: the receipts, times and deadlines of the log, the constraint
/// counts, the typed registry, a hold, a bound, a typed table and the index beside it.
const OWNED: [&str; 8] = [
    "rtdb.receipts", "rtdb.batches", "store.group_counts", "xt.txs", "rtdb._tables",
    "rtdb.bounds", "app.docs", "app.docs$changes",
];

fn refused(name: &str, error: &Anomaly) {
    assert!(matches!(error.code.name, "rtdb/system-table" | "rtdb.tx/forbidden-table"), "{name}: {error:?}");
}

fn status_refused(name: &str, status: Status) {
    refused(name, &rtdb_wire::grpc::decode_status_anomaly(&status).unwrap_or_else(|| panic!("{name}: an untyped refusal: {status:?}")));
}

async fn put<M: ProstMessageExt>(client: &mut Client, command: M, batches: Vec<RecordBatch>) -> std::result::Result<(), Status> {
    let descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let mut data = match batches.first() {
        Some(batch) => arrow_flight::utils::batches_to_flight_data(batch.schema().as_ref(), &batches).unwrap(),
        None => vec![arrow_flight::FlightData::default()],
    };
    data[0].flight_descriptor = descriptor;
    let request = client.request(futures::stream::iter(data));
    client.client.do_put(request).await?.into_inner().try_collect::<Vec<_>>().await.map(drop)
}

fn write(n: i64) -> rtdb_adapter_api::v1::TransactRequest {
    rtdb_adapter_api::v1::TransactRequest {
        within: support::any_time(),
        retry_identity: v1_retry_key(1),
        mutations: vec![rtdb_adapter_api::v1::tables::Mutation { op: Some(rtdb_adapter_api::v1::tables::mutation::Op::PutRows(v1::Put {
            table: "public.docs".into(),
            rows: vec![v1::Row { cells: [("_id".into(), integer_cell(1)), ("n".into(), integer_cell(n))].into(), ..Default::default() }],
            if_absent: Some(false),
        })) }],
        ..Default::default()
    }
}

/// Every operation of a native Transact that names a table, over `table` and `id`.
fn operations(table: &str, id: &v1::Cell) -> Vec<rtdb_adapter_api::v1::tables::mutation::Op> {
    let declare = |change| rtdb_adapter_api::v1::tables::mutation::Op::Declare(v1::Declare { table: table.into(), change: Some(change) });
    vec![
        rtdb_adapter_api::v1::tables::mutation::Op::PutRows(v1::Put {
            table: table.into(), rows: vec![v1::Row { cells: [("_id".into(), id.clone())].into(), ..Default::default() }], if_absent: Some(false),
        }),
        rtdb_adapter_api::v1::tables::mutation::Op::DeleteRows(v1::Delete { table: table.into(), ids: vec![id.clone()], ends: Some(v1::delete::Ends::FromCommit(())) }),
        rtdb_adapter_api::v1::tables::mutation::Op::EraseRows(v1::Erase { table: table.into(), ids: vec![id.clone()] }),
        declare(v1::declare::Change::Drop(())),
        declare(v1::declare::Change::Erasable(())),
        declare(v1::declare::Change::Ttl(v1::Ttl { duration_micros: Some(1) })),
        declare(v1::declare::Change::Visibility(v1::Visibility { column: "label".into() })),
    ]
}

/// The retry key decides once: after every attempt on the receipt that holds its answer, its retry still replays it.
async fn still_decided(client: &mut V1, first: &rtdb_adapter_api::v1::Receipt) {
    let again = client.transact(write(10)).await.unwrap();
    assert_eq!(again, rtdb_adapter_api::v1::Receipt { replayed: true, ..first.clone() });
    assert_eq!(integer(&client.query("SELECT n FROM docs").await[0], 0, 0), 10);
}

#[tokio::test]
async fn a_native_transact_writes_no_owned_table_in_either_arm() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, None).await;
    let first = client.transact(write(10)).await.unwrap();
    let receipt = rtdb_fold_core::temporal::time_map::receipt_id(None, &[1; 16]);
    let rtdb_storage_encoding::id::EntityId::Binary(receipt) = receipt else { panic!("a receipt has a binary id") };
    let id = scalar_cell(Arc::new(arrow_array::BinaryArray::from_vec(vec![receipt.as_slice()])));

    let mut key = 2u8;
    for table in OWNED {
        for op in operations(table, &id) {
            for alternative in [false, true] {
                let op = vec![rtdb_adapter_api::v1::tables::Mutation { op: Some(op.clone()) }];
                let mut request = rtdb_adapter_api::v1::TransactRequest { within: support::any_time(), retry_identity: v1_retry_key(key), ..Default::default() };
                key += 1;
                if alternative {
                    // The guard fails, so the second arm is the one that would run.
                    request.conditions = 1;
                    request.guards = vec![rtdb_adapter_api::v1::tables::Guard { guard: Some(rtdb_adapter_api::v1::tables::guard::Guard::Version(v1::Version {
                        table: "public.docs".into(), id: Some(integer_cell(1)), valid_at: Some(v1::ValidAt { at: Some(v1::valid_at::At::TransactionTime(())) }), expect: Some(v1::version::Expect::Absent(())),
                    })) }];
                    request.otherwise = op;
                } else {
                    request.mutations = op;
                }
                let name = format!("{table} alternative={alternative}");
                match client.transact(request).await {
                    Err(status) => status_refused(&name, status),
                    Ok(rtdb_adapter_api::v1::Receipt { outcome: Some(rtdb_adapter_api::v1::receipt::Outcome::Refusal(reason)), .. }) =>
                        refused(&name, &rtdb_wire::error_codec::decode_anomaly(reason.error.as_ref().unwrap())),
                    Ok(receipt) => panic!("{name}: {receipt:?}"),
                }
            }
        }
    }
    still_decided(&mut client, &first).await;
    running.stop().await;
}

#[tokio::test]
async fn a_flight_statement_prepared_update_or_bulk_load_writes_no_owned_table() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, None).await;
    let first = client.transact(write(10)).await.unwrap();
    for table in OWNED {
        let (schema, name) = table.split_once('.').unwrap();
        let quoted = format!("\"{schema}\".\"{name}\"");
        let update = CommandStatementUpdate { query: format!("DELETE FROM {quoted}"), transaction_id: None };
        status_refused(table, put(&mut client, update, Vec::new()).await.unwrap_err());

        // The name is refused where the statement is prepared or where it runs, and never writes.
        let statement = ActionCreatePreparedStatementRequest { query: format!("INSERT INTO {quoted} (_id) VALUES (?)"), transaction_id: None };
        match client.action("CreatePreparedStatement", statement.as_any().encode_to_vec().into()).await {
            Err(status) => status_refused(table, status),
            Ok(prepared) => {
                let prepared: ActionCreatePreparedStatementResult = Any::decode(prepared[0].body.as_ref()).unwrap().unpack().unwrap().unwrap();
                let command = CommandPreparedStatementUpdate { prepared_statement_handle: prepared.prepared_statement_handle };
                status_refused(table, put(&mut client, command, vec![arguments(vec![1])]).await.unwrap_err());
            }
        }

        let batch = RecordBatch::try_from_iter([("_id", Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef)]).unwrap();
        let ingest = CommandStatementIngest { table: name.into(), schema: Some(schema.into()), ..Default::default() };
        status_refused(table, put(&mut client, ingest, vec![batch]).await.unwrap_err());
    }
    still_decided(&mut client, &first).await;
    running.stop().await;
}

#[tokio::test]
async fn a_bulk_load_that_fails_after_a_batch_has_committed_may_have_applied() {
    use rtdb_value::error::OutcomeEffect;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, None).await;
    let batch = |id: Option<i64>| {
        let ids: arrow_array::ArrayRef = Arc::new(Int64Array::from(vec![id]));
        RecordBatch::try_from_iter_with_nullable([("_id", ids, true)]).unwrap()
    };
    let ingest = || CommandStatementIngest { table: "docs".into(), ..Default::default() };
    for (batches, effect) in [
        (vec![batch(None)], OutcomeEffect::NotApplied),
        (vec![batch(Some(1)), batch(None)], OutcomeEffect::MayHaveApplied),
    ] {
        let status = put(&mut client, ingest(), batches).await.unwrap_err();
        let error = rtdb_wire::grpc::decode_status_anomaly(&rtdb_grpc::status::map_status(status)).unwrap();
        assert_eq!(error.effect(), effect, "{error:?}");
    }
    assert_eq!(integer(&client.query("SELECT _id FROM docs").await[0], 0, 0), 1);
    running.stop().await;
}
