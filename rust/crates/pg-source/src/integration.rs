use std::{collections::BTreeSet, sync::Arc, time::Duration};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::source::{PgPosition, SourceCursor, SourcePosition};
use rtdb_tx::external_source::{IngestBatch, IngestPort, Ingested, SourceStart, SourceWrite};
use rtdb_value::value::Value;
use crate::{ConfirmationState, Remote, SourceConfig, SslMode, snapshot::SnapshotReader, stream::ChangeStream, wire::Connection};

fn mirror_config(slot: &str, publication: &str) -> SourceConfig {
    SourceConfig {
        slot_name: slot.into(),
        publication_name: publication.into(),
        indexer: prost_types::Any { type_url: crate::DIRECT_MIRROR_TYPE.into(), value: Vec::new() },
        ignore_tables: BTreeSet::new(),
    }
}

#[tokio::test]
#[ignore = "requires an explicitly configured PostgreSQL 17+ server with wal_level=logical and replication credentials"]
async fn exported_snapshot_and_copyboth_preserve_concurrent_updates_and_full_toast() {
    let mut remote = Remote::new(std::env::var("RTDB_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()), std::env::var("RTDB_PG_DATABASE").expect("RTDB_PG_DATABASE"), std::env::var("RTDB_PG_USER").expect("RTDB_PG_USER"), std::env::var("RTDB_PG_PASSWORD").unwrap_or_default());
    remote.port = std::env::var("RTDB_PG_PORT").unwrap_or_else(|_| "5432".into()).parse().unwrap();
    remote.ssl = SslMode::Disable;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let table = format!("rtdb_cdc_{suffix}"); let publication = format!("rtdb_pub_{suffix}"); let slot = format!("rtdb_slot_{suffix}");
    let memory = MemoryBudget::new(256 << 20);
    let mut control = Connection::open(&remote, false, Arc::clone(&memory)).await.unwrap();
    control.query(&format!("CREATE TABLE {table} (_id integer PRIMARY KEY, value text, toast text)")).await.unwrap();
    control.query(&format!("ALTER TABLE {table} REPLICA IDENTITY FULL")).await.unwrap();
    control.query(&format!("INSERT INTO {table} VALUES (1, 'before', repeat(md5(random()::text), 1000))")).await.unwrap();
    control.query(&format!("CREATE PUBLICATION {publication} FOR TABLE {table}")).await.unwrap();
    let config = mirror_config(&slot, &publication);
    let mut snapshot = SnapshotReader::open(&remote, &config, Arc::clone(&memory)).await.unwrap();
    let start = snapshot.lsn;
    control.query(&format!("UPDATE {table} SET value = 'after' WHERE _id = 1")).await.unwrap();
    let batch = snapshot.next_batch().await.unwrap().unwrap();
    assert_eq!(batch.row_count(), 1); assert_eq!(change_cell(&batch, "value"), Value::Utf8("before".into()));
    let toast = change_cell(&batch, "toast");
    assert!(snapshot.next_batch().await.unwrap().is_none()); snapshot.finish().await.unwrap();
    wait_for_slot_release(&mut control, &slot).await;
    let mut stream = ChangeStream::open(&remote, &config, start, Arc::clone(&memory)).await.unwrap();
    let changed = tokio::time::timeout(Duration::from_secs(20), async { loop { if let Some(transaction) = stream.read().await.unwrap().transaction { break transaction; } } }).await.unwrap();
    assert!(changed.lsn > start); assert_eq!(change_cell(&changed, "value"), Value::Utf8("after".into())); assert_eq!(change_cell(&changed, "toast"), toast);
    let feedback = ConfirmationState::new(changed.lsn, Some(changed.lsn)).acknowledgement();
    stream.acknowledge(&feedback).await.unwrap();
    drop(stream);
    wait_for_slot_release(&mut control, &slot).await;
    let mut resumed = ChangeStream::open(&remote, &config, changed.lsn, Arc::clone(&memory)).await.unwrap();
    control.query(&format!("DELETE FROM {table} WHERE _id = 1")).await.unwrap();
    let deleted = tokio::time::timeout(Duration::from_secs(20), async { loop { if let Some(transaction) = resumed.read().await.unwrap().transaction { if transaction.lsn > changed.lsn { break transaction; } } } }).await.unwrap();
    assert_eq!(deleted.batches[0].kind, crate::RowKind::Delete); assert_eq!(change_cell(&deleted, "_id"), Value::I32(1));
    drop(resumed);
    wait_for_slot_release(&mut control, &slot).await;
    control.query(&format!("SELECT pg_drop_replication_slot('{slot}')")).await.unwrap();
    control.query(&format!("DROP PUBLICATION {publication}")).await.unwrap();
    control.query(&format!("DROP TABLE {table}")).await.unwrap();
}

fn change_cell(transaction: &crate::decoder::DecodedTransaction, field: &str) -> Value {
    let batch = transaction.batches[0].rows.batch();
    let column = batch.schema_ref().index_of(field).unwrap();
    rtdb_columnar::read_value(batch.schema_ref().field(column), batch.column(column).as_ref(), 0).unwrap()
}

async fn wait_for_slot_release(control: &mut Connection, slot: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let result = control.query(&format!("SELECT active::text FROM pg_replication_slots WHERE slot_name = '{slot}'")).await.unwrap();
            assert_eq!(result.rows.len(), 1);
            if result.rows[0].cell(0).unwrap() == Some("false") { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
}
async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async { while !predicate() { tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
}

/// The writer's port as a driver sees it: it records each batch and answers with the batch's end.
#[derive(Default)]
struct RecordingPort {
    batches: std::sync::Mutex<Vec<IngestBatch>>,
    restarts: std::sync::Mutex<Vec<u64>>,
}

#[async_trait::async_trait]
impl IngestPort for RecordingPort {
    async fn ingest(&self, batch: IngestBatch) -> rtdb_value::error::Result<Ingested> {
        let cursor = batch.end.clone();
        self.batches.lock().unwrap().push(batch);
        Ok(Ingested::AlreadyIngested { cursor })
    }

    async fn restart(&self, bound_at: u64, _: Option<SourceCursor>) -> rtdb_value::error::Result<SourceStart> {
        self.restarts.lock().unwrap().push(bound_at);
        Ok(SourceStart { bound_at: bound_at + 1, cursor: None })
    }
}

impl RecordingPort {
    fn ends(&self) -> Vec<(u64, SourceCursor)> {
        self.batches.lock().unwrap().iter().map(|batch| (batch.bound_at, batch.end.clone())).collect()
    }
}

#[tokio::test]
async fn a_committed_change_maps_through_the_indexer_to_rows_at_its_lsn() {
    let memory = MemoryBudget::new(1 << 26);
    let (actual, _) = crate::decoder::tests::transactions(&memory);
    let mut remote = Remote::new("unused.invalid".into(), "db".into(), "user".into(), "password".into());
    remote.ssl = SslMode::Disable;
    let driver = crate::SourceDriver::new(remote, mirror_config("slot", "publication"), Arc::clone(&memory), None).unwrap();
    let rows = driver.rows(&actual, PgPosition::Stream { lsn: actual.lsn.0 }).unwrap();
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().all(|row| row.position == SourcePosition::Pg(PgPosition::Stream { lsn: actual.lsn.0 })));
    assert!(matches!(rows[3].write, SourceWrite::Delete { .. }));
    let SourceWrite::Put { valid_from, ref doc, .. } = rows[0].write else { panic!("a put") };
    assert_eq!(valid_from, rtdb_value::timestamp::Timestamp(1_577_836_800_000_000), "the row's own _valid_from");
    assert!(!doc.contains_key("_id") && !doc.contains_key("_valid_from"));
}

fn remote_from_env() -> Remote {
    let mut remote = Remote::new(std::env::var("RTDB_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()), std::env::var("RTDB_PG_DATABASE").expect("RTDB_PG_DATABASE"), std::env::var("RTDB_PG_USER").expect("RTDB_PG_USER"), std::env::var("RTDB_PG_PASSWORD").unwrap_or_default());
    remote.port = std::env::var("RTDB_PG_PORT").unwrap_or_else(|_| "5432".into()).parse().unwrap();
    remote.ssl = SslMode::Disable;
    remote.status_interval = Duration::from_millis(50);
    remote
}

#[tokio::test]
#[ignore = "requires an explicitly configured PostgreSQL 17+ server with wal_level=logical and replication credentials"]
async fn a_driver_ingests_its_snapshot_batch_by_batch_then_the_stream_and_restarts_a_snapshot_it_lost() {
    use rtdb_tx::external_source::SourceDriver as _;
    use tokio_util::sync::CancellationToken;
    let remote = remote_from_env();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let table = format!("rtdb_flow_{suffix}"); let publication = format!("rtdb_pub_{suffix}"); let slot = format!("rtdb_slot_{suffix}");
    let memory = MemoryBudget::new(1 << 28);
    let mut control = Connection::open(&remote, false, Arc::clone(&memory)).await.unwrap();
    control.query(&format!("CREATE TABLE {table} (_id integer PRIMARY KEY, value text)")).await.unwrap();
    control.query(&format!("INSERT INTO {table} VALUES (2, 'snapshot'), (1, 'snapshot')")).await.unwrap();
    control.query(&format!("CREATE PUBLICATION {publication} FOR TABLE {table}")).await.unwrap();

    let port = Arc::new(RecordingPort::default());
    let driver = Box::new(crate::SourceDriver::new(remote.clone(), mirror_config(&slot, &publication), Arc::clone(&memory), None).unwrap());
    let cancellation = CancellationToken::new();
    let lost = SourceStart { bound_at: 7, cursor: Some(SourceCursor::Pg(PgPosition::Snapshot { lsn: 1, batch_seq: 3 })) };
    let job = tokio::spawn(driver.run(lost, port.clone() as Arc<dyn IngestPort>, cancellation.clone()));
    wait_for(|| port.ends().iter().any(|(_, end)| matches!(end, SourceCursor::Pg(PgPosition::Stream { .. })))).await;
    assert_eq!(*port.restarts.lock().unwrap(), vec![7], "a snapshot the driver did not finish is read afresh under a new binding");
    let ends = port.ends();
    assert!(ends.iter().all(|(bound_at, _)| *bound_at == 8));
    let SourceCursor::Pg(PgPosition::Snapshot { lsn, batch_seq: 1 }) = ends[0].1 else { panic!("the first batch ends at the second: {ends:?}") };
    assert_eq!(ends.last().unwrap().1, SourceCursor::Pg(PgPosition::Stream { lsn: lsn + 1 }));
    let first = port.batches.lock().unwrap()[0].rows.iter().map(|row| match &row.write {
        SourceWrite::Put { id, .. } => id.clone(),
        SourceWrite::Delete { .. } => panic!("a snapshot reads puts"),
    }).collect::<Vec<_>>();
    assert_eq!(first, vec![rtdb_value::id::EntityId::Integer(1), rtdb_value::id::EntityId::Integer(2)], "a snapshot reads by primary key");

    control.query(&format!("INSERT INTO {table} VALUES (3, 'streamed')")).await.unwrap();
    wait_for(|| port.batches.lock().unwrap().iter().any(|batch| batch.rows.iter().any(|row| matches!(row.position, SourcePosition::Pg(PgPosition::Stream { .. }))))).await;
    cancellation.cancel();
    job.await.unwrap().unwrap();
    wait_for_slot_release(&mut control, &slot).await;
    control.query(&format!("SELECT pg_drop_replication_slot('{slot}')")).await.unwrap();
    control.query(&format!("DROP PUBLICATION {publication}")).await.unwrap();
    control.query(&format!("DROP TABLE {table}")).await.unwrap();
}

#[tokio::test]
#[ignore = "requires an explicitly configured PostgreSQL server"]
async fn pg_source_arrow_snapshot_fetch_requests_binary_and_preserves_unknown_types_as_text() {
    use rtdb_pg_codec::Format;
    let mut remote = Remote::new(
        std::env::var("RTDB_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
        std::env::var("RTDB_PG_DATABASE").expect("RTDB_PG_DATABASE"),
        std::env::var("RTDB_PG_USER").expect("RTDB_PG_USER"),
        std::env::var("RTDB_PG_PASSWORD").unwrap_or_default(),
    );
    remote.port = std::env::var("RTDB_PG_PORT").unwrap_or_else(|_| "5432".into()).parse().unwrap();
    remote.ssl = SslMode::Disable;
    let memory = MemoryBudget::new(128 << 20);
    let mut query = Connection::open(&remote, false, memory).await.unwrap();
    query.query("BEGIN").await.unwrap();
    query.query("CREATE TYPE pg_temp.rtdb_test_enum AS ENUM ('active')").await.unwrap();
    query.query("DECLARE rtdb_rows NO SCROLL CURSOR FOR SELECT n, 'active'::pg_temp.rtdb_test_enum FROM generate_series(1, 1001) n").await.unwrap();
    let statement = query.prepare_snapshot_fetch().await.unwrap();
    let first = query.snapshot_fetch(&statement).await.unwrap();
    assert_eq!(first.columns.iter().map(|column| column.format).collect::<Vec<_>>(), [Format::Binary, Format::Text]);
    assert_eq!(first.rows.len(), 1000);
    assert_eq!(first.rows[0].cell_bytes(0).unwrap(), Some(1i32.to_be_bytes().as_slice()));
    assert_eq!(first.rows[0].cell(1).unwrap(), Some("active"));
    let second = query.snapshot_fetch(&statement).await.unwrap();
    assert_eq!(second.rows.len(), 1);
    assert_eq!(second.rows[0].cell_bytes(0).unwrap(), Some(1001i32.to_be_bytes().as_slice()));
    assert!(query.snapshot_fetch(&statement).await.unwrap().rows.is_empty());
    query.query("ROLLBACK").await.unwrap();
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17+ server with pgvector, wal_level=logical and replication credentials"]
async fn vector_types_and_domains_have_the_same_arrow_layout_in_snapshot_and_wal() {
    use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array, ListArray};
    use arrow_schema::DataType;

    let mut remote = Remote::new(
        std::env::var("RTDB_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
        std::env::var("RTDB_PG_DATABASE").expect("RTDB_PG_DATABASE"),
        std::env::var("RTDB_PG_USER").expect("RTDB_PG_USER"),
        std::env::var("RTDB_PG_PASSWORD").unwrap_or_default(),
    );
    remote.port = std::env::var("RTDB_PG_PORT").unwrap_or_else(|_| "5432".into()).parse().unwrap();
    remote.ssl = SslMode::Disable;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let table = format!("rtdb_vector_{suffix}");
    let fixed_domain = format!("rtdb_fixed_{suffix}");
    let nested_domain = format!("rtdb_nested_{suffix}");
    let variable_domain = format!("rtdb_variable_{suffix}");
    let reals_domain = format!("rtdb_reals_{suffix}");
    let doubles_domain = format!("rtdb_doubles_{suffix}");
    let publication = format!("rtdb_pub_{suffix}");
    let slot = format!("rtdb_slot_{suffix}");
    let memory = MemoryBudget::new(256 << 20);
    let mut control = Connection::open(&remote, false, Arc::clone(&memory)).await.unwrap();
    for (domain, base) in [
        (&fixed_domain, "vector(2)"), (&nested_domain, fixed_domain.as_str()),
        (&variable_domain, "halfvec"), (&reals_domain, "real[]"), (&doubles_domain, "double precision[]"),
    ] {
        control.query(&format!("CREATE DOMAIN {domain} AS {base}")).await.unwrap();
    }
    control.query(&format!("CREATE TABLE {table} (_id integer PRIMARY KEY, embedding vector(2), half halfvec, reals real[], doubles double precision[], domain_fixed {nested_domain}, domain_variable {variable_domain}, domain_reals {reals_domain}, domain_doubles {doubles_domain})")).await.unwrap();
    control.query(&format!("INSERT INTO {table} VALUES (1, '[-0,1.5]', '[1,2,3]', '{{-0,NULL}}', '{{5.25,NULL}}', '[-0,1.5]', '[1,2,3]', '{{-0,NULL}}', '{{5.25,NULL}}')")).await.unwrap();
    control.query(&format!("CREATE PUBLICATION {publication} FOR TABLE {table}")).await.unwrap();
    let config = mirror_config(&slot, &publication);
    let mut snapshot = SnapshotReader::open(&remote, &config, Arc::clone(&memory)).await.unwrap();
    let start = snapshot.lsn;
    let snapshot_tx = snapshot.next_batch().await.unwrap().unwrap();
    assert!(snapshot.next_batch().await.unwrap().is_none());
    snapshot.finish().await.unwrap();
    wait_for_slot_release(&mut control, &slot).await;
    let mut stream = ChangeStream::open(&remote, &config, start, Arc::clone(&memory)).await.unwrap();
    control.query(&format!("UPDATE {table} SET _id = 2")).await.unwrap();
    let wal_tx = tokio::time::timeout(Duration::from_secs(20), async {
        loop { if let Some(transaction) = stream.read().await.unwrap().transaction { break transaction; } }
    }).await.unwrap();
    drop(stream);
    wait_for_slot_release(&mut control, &slot).await;
    control.query(&format!("SELECT pg_drop_replication_slot('{slot}')")).await.unwrap();
    control.query(&format!("DROP PUBLICATION {publication}")).await.unwrap();
    control.query(&format!("DROP TABLE {table}")).await.unwrap();

    for domain in [nested_domain, fixed_domain, variable_domain, reals_domain, doubles_domain] {
        control.query(&format!("DROP DOMAIN {domain}")).await.unwrap();
    }

    let snapshot = snapshot_tx.batches[0].rows.batch();
    let wal = wal_tx.batches[0].rows.batch();
    assert_eq!(snapshot.schema(), wal.schema());
    for column in 1..9 {
        assert_eq!(snapshot.column(column).to_data(), wal.column(column).to_data());
    }
    for column in 1..5 {
        assert_eq!(wal.column(column).to_data(), wal.column(column + 4).to_data());
    }
    let vector = wal.column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(vector.value_length(), 2);
    assert_eq!(vector.values().as_any().downcast_ref::<Float32Array>().unwrap().value(0).to_bits(), (-0.0_f32).to_bits());
    let half = wal.column(2).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(half.value_length(0), 3);
    assert_eq!(half.values().data_type(), &DataType::Float32);
    let reals = wal.column(3).as_any().downcast_ref::<ListArray>().unwrap();
    assert!(reals.values().as_any().is::<Float32Array>());
    assert!(reals.values().is_null(1));
    let doubles = wal.column(4).as_any().downcast_ref::<ListArray>().unwrap();
    assert!(doubles.values().as_any().is::<Float64Array>());
    assert!(doubles.values().is_null(1));
}
