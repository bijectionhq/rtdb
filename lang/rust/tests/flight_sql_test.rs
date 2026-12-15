use adbc_core::options::{AdbcVersion, IngestMode, OptionDatabase, OptionStatement, OptionValue};
use adbc_core::{Connection, Database, Driver, Optionable, Statement, LOAD_FLAG_DEFAULT};
use adbc_driver_manager::{ManagedConnection, ManagedDriver};
use anyhow::Result;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use std::env;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use uuid::Uuid;

fn connect() -> Result<ManagedConnection> {
    static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(1);
    let db_name = if env::var("RTDB_ACCEPTANCE_ISOLATION").as_deref() == Ok("1") {
        format!("rtdb_case_{}", NEXT_DATABASE.fetch_add(1, Ordering::Relaxed))
    } else {
        Uuid::new_v4().to_string()
    };
    let mut options = vec![(
        OptionDatabase::Other("adbc.flight.sql.rpc.call_header.x-rtdb-database".to_string()),
        OptionValue::String(db_name),
    )];
    let uri = if let Ok(local) = env::var("RTDB_LOCAL_GRPC") {
        let address: std::net::SocketAddr = local.parse()?;
        anyhow::ensure!(address.ip().is_loopback(), "RTDB_LOCAL_GRPC must be loopback");
        format!("grpc://{address}")
    } else {
        let host = env::var("PG_HOST")?;
        let port = env::var("PG_PORT").unwrap_or_else(|_| "5432".to_owned()).parse::<u16>()?;
        let pool = host.split('.').next().unwrap().to_ascii_lowercase();
        anyhow::ensure!(pool.is_ascii() && (1..=63).contains(&pool.len()), "Expected a pool DNS label");
        // PoolTarget.pool is protobuf field 1, with a one-byte length for a DNS label.
        options.push((
            OptionDatabase::Other("adbc.flight.sql.rpc.call_header.x-rtdb-pool-target-bin".into()),
            OptionValue::String(format!("\x0a{}{pool}", char::from(pool.len() as u8))),
        ));
        for (option, name) in [("tls_root_certs", "CA"), ("mtls_cert_chain", "CERT"), ("mtls_private_key", "KEY")] {
            options.push((
                OptionDatabase::Other(format!("adbc.flight.sql.client_option.{option}")),
                OptionValue::String(std::fs::read_to_string(env::var(format!("RTDB_CLIENT_{name}"))?)?),
            ));
        }
        format!("grpc+tls://{host}:{port}")
    };
    options.push((OptionDatabase::Uri, OptionValue::String(uri)));
    let mut driver = ManagedDriver::load_from_name("flightsql", None, AdbcVersion::default(), LOAD_FLAG_DEFAULT, None)?;
    let database = driver.new_database_with_opts(options)?;

    Ok(database.new_connection()?)
}

#[test]
fn test_ingest_creates_a_table_on_a_fresh_database() -> Result<()> {
    let mut conn = connect()?;

    let mut ingest = conn.new_statement()?;
    ingest.set_option(OptionStatement::TargetTable, OptionValue::String("foo".to_string()))?;
    ingest.set_option(OptionStatement::IngestMode, IngestMode::CreateAppend.into())?;
    ingest.bind(RecordBatch::try_from_iter([
        ("_id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("v", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
    ])?)?;
    ingest.execute_update()?;

    let mut query = conn.new_statement()?;
    query.set_sql_query("SELECT _id, v FROM foo ORDER BY _id")?;

    let mut rows = Vec::new();
    for batch in query.execute()? {
        let batch = batch?;
        let ids = batch.column_by_name("_id").unwrap().as_primitive::<Int64Type>();
        let vs = batch.column_by_name("v").unwrap().as_string::<i32>();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), vs.value(i).to_string()));
        }
    }

    assert_eq!(rows, vec![(1, "a".to_string()), (2, "b".to_string())]);

    Ok(())
}

#[test]
fn test_an_ad_hoc_insert_sent_as_a_query_lands() -> Result<()> {
    let mut conn = connect()?;

    let mut insert = conn.new_statement()?;
    insert.set_sql_query("INSERT INTO foo (_id, v) VALUES (1, 'a')")?;
    let batches = insert.execute()?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

    let mut query = conn.new_statement()?;
    query.set_sql_query("SELECT _id, v FROM foo")?;

    let mut rows = Vec::new();
    for batch in query.execute()? {
        let batch = batch?;
        let ids = batch.column_by_name("_id").unwrap().as_primitive::<Int64Type>();
        let vs = batch.column_by_name("v").unwrap().as_string::<i32>();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), vs.value(i).to_string()));
        }
    }

    assert_eq!(rows, vec![(1, "a".to_string())]);

    Ok(())
}
