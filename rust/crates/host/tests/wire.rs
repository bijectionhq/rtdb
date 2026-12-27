#![recursion_limit = "256"]

mod fixtures;
use rtdb_trust::rights::{Right, RightSet};
#[path = "wire_support/mod.rs"]
mod support;
#[path = "wire_support/commit_metrics.rs"]
mod commit_metrics;

use std::sync::Arc;
use std::time::Duration;
use rtdb_auth::AuthConfig;
use rtdb_budget::memory::MemoryBudget;
use rtdb_crypto::signed::Signed;
use rtdb_pgwire::ServerConfig;
use rtdb_trust::capability::{Chain, Coverage, Delegation, Leaf, PoolSigner, RootRef};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_domain::{names::{CellName, RootId}};
use support::{Client, Running, Served, cstring, error_fields, rows, tags};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use rustls::pki_types::CertificateDer;

fn assert_sql_span(detail: &serde_json::Value, start: usize, token_len: usize) {
    let end = start + token_len;
    assert_eq!(detail["category"], "incorrect");
    assert_eq!(detail["code"], "rtdb.sql/sql-error");
    assert_eq!(detail["data"]["position"], start + 1);
    assert_eq!(detail["data"]["span"], serde_json::json!({ "start": start, "end": end }));
}

fn assert_statement_token(message: &str, detail: &serde_json::Value, source: &str, token: &str) {
    let start = source.trim_start().find(token).unwrap();
    let end = start + token.len();
    let expected = format!("Errors parsing SQL statement:\n  - Syntax error at byte {start}..{end}: expected SELECT, FROM, VALUES, RECORDS, or parenthesized query, found '{token}'");
    assert_eq!(message, expected);
    assert_eq!(detail["category"], "incorrect");
    assert_eq!(detail["code"], "rtdb.sql/sql-error");
    assert_eq!(detail["message"], expected);
    assert_eq!(detail["data"], serde_json::json!({"position": start + 1, "span": {"start": start, "end": end}}));
}

#[tokio::test]
async fn date64_arrow_copy_can_be_read_as_binary_postgres_dates() {
    use arrow_array::{ArrayRef, Date64Array, Int64Array, RecordBatch};
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let batch = RecordBatch::try_from_iter([
        ("_id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("d", Arc::new(Date64Array::from(vec![Some(-1), Some(86_400_000), None])) as ArrayRef),
    ]).unwrap();
    let mut ipc = Vec::new();
    {
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc, batch.schema().as_ref()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    client.send(b'Q', &cstring("COPY dates FROM STDIN WITH (FORMAT 'arrow-stream')")).await;
    assert_eq!(client.receive().await.0, b'G');
    client.send(b'd', &ipc).await;
    client.send(b'c', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"CZ");

    client.parse("dates", "SELECT d FROM dates ORDER BY _id", &[]).await;
    client.bind_formats("dates", "dates", &[1]).await;
    client.execute("dates", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DDDCZ");
    assert_eq!(rows(&frames), [vec![Some((-10_958i32).to_be_bytes().to_vec())], vec![Some((-10_956i32).to_be_bytes().to_vec())], vec![None]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn query_spans_follow_pgwire_application_name_across_entry_points() {
    let (recorder, mut receiver) = rtdb_observe::recording::trace_recording(128, true, false).unwrap();
    let running = Running::start_with_services(ServerConfig::default(), AuthConfig::InsecureLocalRoot, |services| {
        services.tracer = Some(recorder.clone());
    }).await;
    let mut default_client = Client::connect(&running.server, None).await;
    assert_eq!(rows(&default_client.query("SELECT 101 AS app_probe").await), [vec![Some(b"101".to_vec())]]);
    let mut client = Client::connect_named(&running.server, None, Some("startup-app")).await;
    assert_eq!(rows(&client.query("SELECT 102 AS app_probe").await), [vec![Some(b"102".to_vec())]]);
    assert_eq!(tags(&client.query("SET application_name = 'live-app'").await), b"SCZ");
    client.parse("app", "SELECT 103 AS app_probe", &[]).await;
    client.bind("app", "app").await;
    client.execute("app", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(rows(&client.through(b'Z').await), [vec![Some(b"103".to_vec())]]);
    assert!(!tags(&client.query("DISCARD ALL").await).contains(&b'E'));
    assert_eq!(rows(&client.query("SELECT 104 AS app_probe").await), [vec![Some(b"104".to_vec())]]);
    drop((default_client, client));
    running.stop().await;
    recorder.close();

    let mut names: Vec<String> = Vec::new();
    while let Some(span) = receiver.next().await {
        assert!(span.attributes().all(|(_, value)| !value.contains("app_probe")), "a span names no statement text");
        if span.name == "rtdb.query" {
            names.extend(span.attributes().find_map(|(name, value)| (name == "application.name").then(|| value.to_owned())));
        }
    }
    names.dedup();
    assert_eq!(names, ["RTDB PGWire", "startup-app", "live-app"]);
}

#[tokio::test]
async fn copy_to_arrow_stream_uses_the_original_read_transaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut writer = Client::connect(&running.server, None).await;
    let mut reader = Client::connect(&running.server, None).await;
    assert_eq!(tags(&writer.query("INSERT INTO payloads (_id, val) VALUES (1, X('6162'))").await), b"CZ");
    assert_eq!(tags(&reader.query("BEGIN READ ONLY").await), b"CZ");
    let first = reader.query("SELECT COUNT(*) FROM payloads").await;
    assert_eq!(rows(&first), [vec![Some(b"1".to_vec())]]);
    assert_eq!(tags(&writer.query("INSERT INTO payloads (_id, val) VALUES (2, X('6364'))").await), b"CZ");

    reader.parse("arrow", "COPY (SELECT val FROM (
        SELECT 0::BIGINT AS probe, _id, val FROM payloads WHERE _id <= 1
        UNION ALL
        SELECT 1::BIGINT AS probe, _id, val FROM payloads WHERE _id > 1
    ) AS probes ORDER BY probe, _id) TO STDOUT WITH (FORMAT 'arrow-stream')", &[]).await;
    reader.send(b'H', &[]).await;
    assert_eq!(reader.receive().await.0, b'1');
    reader.bind("transfer", "arrow").await;
    reader.send(b'H', &[]).await;
    assert_eq!(reader.receive().await.0, b'2');
    reader.execute("transfer", 0).await;
    reader.send(b'S', &[]).await;
    let frames = reader.through(b'Z').await;
    assert_eq!(frames[0].0, b'H');
    assert_eq!(&frames[frames.len() - 3..].iter().map(|frame| frame.0).collect::<Vec<_>>(), b"cCZ");
    assert_eq!(frames[frames.len() - 2].1, b"COPY 1\0");
    assert_eq!(frames.last().unwrap().1, b"T");
    let ipc = frames.into_iter().filter(|frame| frame.0 == b'd').flat_map(|(_, bytes)| bytes).collect::<Vec<_>>();
    let batches = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None).unwrap()
        .collect::<std::result::Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.len(), 1);
    let array = batches[0].column(0).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap();
    assert_eq!(array.value(0), b"ab");
    assert_eq!(tags(&reader.query("COMMIT").await), b"CZ");
    running.stop().await;
}

#[tokio::test]
async fn copy_to_arrow_stream_streams_plain_utf8_at_the_original_cut() {
    use arrow_array::{Int64Array, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::DataType;

    let running = Running::start(ServerConfig::default(), None).await;
    let mut writer = Client::connect(&running.server, None).await;
    let mut reader = Client::connect(&running.server, None).await;
    assert_eq!(tags(&writer.query(r#"INSERT INTO effects (_id, label) VALUES
        (1, '[]'), (2, '["org:tenant:é"]'), (3, 'top'), (4, '[]')"#).await), b"CZ");
    assert_eq!(tags(&reader.query("BEGIN READ ONLY").await), b"CZ");
    assert_eq!(rows(&reader.query("SELECT COUNT(*) FROM effects").await), [vec![Some(b"4".to_vec())]]);
    assert_eq!(tags(&writer.query("INSERT INTO effects (_id, label) VALUES (5, '[]')").await), b"CZ");

    let expected = ["[]", r#"["org:tenant:é"]"#, "top"];
    let sql = "COPY (SELECT _id, label FROM effects ORDER BY _id) TO STDOUT WITH (FORMAT 'arrow-stream')";
    reader.parse("plain", sql, &[]).await;
    reader.bind("plain", "plain").await;
    reader.execute("plain", 0).await;
    reader.send(b'S', &[]).await;
    let frames = reader.through(b'Z').await;
    assert_eq!(tags(&frames[..3]), b"12H");
    assert_eq!(frames[frames.len() - 2].1, b"COPY 4\0");
    assert_eq!(frames.last().unwrap().1, b"T");
    let ipc = frames.into_iter().filter(|frame| frame.0 == b'd').flat_map(|(_, bytes)| bytes).collect::<Vec<_>>();
    let batches = StreamReader::try_new(std::io::Cursor::new(ipc), None).unwrap();
    let mut count = 0;
    for batch in batches {
        let batch = batch.unwrap();
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let array = batch.column(1);
        for row in 0..batch.num_rows() {
            let spelling = expected[count % 3];
            count += 1;
            assert_eq!(ids.value(row), count as i64);
            assert_eq!(array.data_type(), &DataType::Utf8);
            assert_eq!(array.as_any().downcast_ref::<StringArray>().unwrap().value(row), spelling);
        }
    }
    assert_eq!(count, 4);
    assert_eq!(tags(&reader.query("COMMIT").await), b"CZ");
    running.stop().await;
}

#[tokio::test]
async fn duration_literals_use_the_native_temporal_range() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;

    let frames = client.query("SELECT DURATION 'PT9223372037S'").await;
    assert_eq!(tags(&frames), b"TDCZ");
    assert_eq!(rows(&frames), [vec![Some(b"PT2562047H47M17S".to_vec())]]);

    let frames = client.query("SELECT DURATION 'PT9223372037S' WHERE FALSE").await;
    assert_eq!(tags(&frames), b"TCZ");
    assert!(rows(&frames).is_empty());

    let frames = client.query("SET application_name = DURATION 'PT9223372037S'").await;
    assert_eq!(tags(&frames), b"SCZ");
    let frames = client.query("SHOW application_name").await;
    assert_eq!(tags(&frames), b"TDCZ");
    assert_eq!(rows(&frames), [vec![Some(b"PT2562047H47M17S".to_vec())]]);
    running.stop().await;
}

#[tokio::test]
async fn sql_parse_failures_return_anomaly_details_and_an_idle_connection() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for sql in ["SELEC 1", "extra SELECT 1"] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"EZ");
        assert_eq!(frames[1].1, b"I");
        let body = &frames[0].1;
        assert!(body.ends_with(b"\0\0"));
        let mut fields = body.split(|&byte| byte == 0);
        assert_eq!(fields.next(), Some(b"SERROR".as_slice()));
        assert_eq!(fields.next(), Some(b"VERROR".as_slice()));
        assert_eq!(fields.next(), Some(b"C08P01".as_slice()));
        let message = fields.next().unwrap().strip_prefix(b"M").unwrap();
        let message = std::str::from_utf8(message).unwrap();
        assert!(!message.is_empty());
        let detail = fields.next().unwrap().strip_prefix(b"D").unwrap();
        let detail: serde_json::Value = serde_json::from_slice(detail).unwrap();
        assert_eq!(detail["category"], "incorrect");
        assert_eq!(detail["code"], "rtdb.sql/sql-error");
        assert_eq!(detail["message"], message);
        assert!(detail.get("cause").is_none());
        assert!(fields.all(|field| field.is_empty()));
    }
    assert_eq!(rows(&client.query("SELECT 42 AS answer").await), vec![vec![Some(b"42".to_vec())]]);
    drop(client);
    running.stop().await;
}

async fn send_cancel(address: std::net::SocketAddr, process: i32, secret: i32) -> std::io::Result<Vec<u8>> {
    let mut socket = TcpStream::connect(address).await?;
    for word in [16, 80877102, process, secret] { socket.write_i32(word).await?; }
    socket.flush().await?;
    let mut rest = Vec::new();
    let _ = socket.read_to_end(&mut rest).await;
    Ok(rest)
}

async fn cancel_request(address: std::net::SocketAddr, process: i32, secret: i32) {
    // The server answers a cancel request only by closing.
    assert!(send_cancel(address, process, secret).await.unwrap().is_empty());
}

/// The answer to the statement that `client` sent, which is cancelled until it ends: a cancel request that comes before
/// the statement runs stops nothing.
async fn answer_while_cancelling(client: &mut Client, address: std::net::SocketAddr) -> Vec<(u8, Vec<u8>)> {
    let (process, secret) = (client.process, client.secret);
    let cancelling = async {
        loop {
            let _ = send_cancel(address, process, secret).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        frames = client.through(b'Z') => frames,
        () = cancelling => unreachable!("the statement is cancelled until it ends"),
    }
}

/// Ends only by a cancel or a timeout, and takes no CPU.
const WAITING: &str = "SELECT PG_SLEEP(3600.0)";

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_request_without_the_sessions_secret_stops_nothing() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let (address, process, secret) = (running.server.address().as_tcp().unwrap(), client.process, client.secret);
    client.send(b'Q', &cstring("SELECT PG_SLEEP(1.0)")).await;
    for wrong in [secret.wrapping_add(1), !secret] { cancel_request(address, process, wrong).await; }
    let frames = client.through(b'Z').await;
    assert!(frames.iter().all(|frame| frame.0 != b'E'), "a stranger cancelled the query");
    drop(client); running.stop().await;
}

/// Peers that connect and prove nothing take no session, and a query can be cancelled while every session is taken.
#[tokio::test(flavor = "multi_thread")]
async fn sessions_belong_to_the_authenticated_and_cancels_pass_a_full_server() {
    let config = ServerConfig { maximum_connections: 1, pending_connections: 3, session_wait: Duration::from_millis(50), ..ServerConfig::default() };
    let running = Running::start(config, None).await;
    let address = running.server.address().as_tcp().unwrap();
    let silent = [TcpStream::connect(address).await.unwrap(), TcpStream::connect(address).await.unwrap()];
    let mut client = Client::connect(&running.server, None).await;
    let refused = match Client::startup(&running.server, "rtdb", "rtdb", None, None).await { Err(error) => error, Ok(_) => panic!("a second session was served") };
    assert!(refused.split(|&byte| byte == 0).any(|field| field == b"C53300"), "{}", String::from_utf8_lossy(&refused));
    client.send(b'Q', &cstring(WAITING)).await;
    let frames = answer_while_cancelling(&mut client, address).await;
    assert!(frames.iter().any(|(tag, body)| *tag == b'E' && body.split(|&byte| byte == 0).any(|field| field == b"C57014")));
    drop((client, silent)); running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_request_stops_a_large_sorted_query() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("", "FROM GENERATE_SERIES(1,10000000) AS system(_id) ORDER BY _id", &[]).await;
    client.bind("", "").await;
    let mut describe = vec![b'P']; describe.extend_from_slice(&cstring("")); client.send(b'D', &describe).await;
    client.execute("", 0).await; client.send(b'S', &[]).await;
    let frames = answer_while_cancelling(&mut client, running.server.address().as_tcp().unwrap()).await;
    let error = frames.iter().find(|frame| frame.0 == b'E').expect("an error");
    assert!(error.1.split(|&byte| byte == 0).any(|field| field == b"C57014"), "{}", String::from_utf8_lossy(&error.1));
    drop(client); running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_timeout_ends_the_statement_and_not_the_session() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET statement_timeout = '500ms'").await), b"SCZ");
    let simple = client.query(WAITING).await;
    client.parse("", WAITING, &[]).await;
    client.bind("", "").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let extended = client.through(b'Z').await;
    for frames in [simple, extended] {
        let error = frames.iter().find(|frame| frame.0 == b'E').expect("an error");
        let (state, message, _) = error_fields(&error.1);
        assert_eq!((state.as_str(), message.as_str()), ("57014", "canceling statement due to statement timeout"));
    }
    let mut waiting = client.query("BEGIN").await;
    waiting.extend(client.query(WAITING).await);
    assert_eq!(waiting.last().unwrap().1, b"E", "the transaction has failed");
    assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");

    assert_eq!(tags(&client.query("SET statement_timeout = 0").await), b"SCZ");
    assert_eq!(rows(&client.query("SELECT 1 AS one").await), [vec![Some(b"1".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn begin_syntax_errors_report_the_grammar_diagnostic() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, token, expected) in [
        ("BEGIN not valid sql!", "!", "Invalid character in SQL source"),
        ("BEGIN SERIALIZABLE", "SERIALIZABLE", "transaction option"),
    ] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"EZ", "{sql}");
        let (_, message, detail) = error_fields(&frames[0].1);
        assert_sql_span(&detail, sql.find(token).unwrap(), token.len());
        assert!(message.contains(expected), "{sql}: {message}");
        client.parse("", sql, &[]).await; client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        assert_eq!(tags(&frames), b"EZ", "extended {sql}");
        let (_, message, detail) = error_fields(&frames[0].1);
        assert_sql_span(&detail, sql.find(token).unwrap(), token.len());
        assert!(message.contains(expected), "extended {sql}: {message}");
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn first_simple_query_report_preserves_an_open_transaction_and_a_plain_detail_under_json_ld() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET fallback_output_format = 'json-ld'").await), b"SCZ");
    assert_eq!(client.query("BEGIN READ ONLY").await.last().unwrap().1, b"T");

    let sql = "  SELEC 1; SELECT 2; ";
    let frames = client.query(sql).await;
    assert_eq!(tags(&frames), b"EZ");
    assert_eq!(frames[1].1, b"T");
    let fields = frames[0].1.split(|&byte| byte == 0).filter_map(|field| field.split_first()).collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(fields[&b'C'], b"08P01");
    let message = std::str::from_utf8(fields[&b'M']).unwrap();
    let detail: serde_json::Value = serde_json::from_slice(fields[&b'D']).unwrap();
    assert_statement_token(message, &detail, sql, "SELEC");
    assert!(detail.get("@type").is_none());

    let resumed = client.query("SELECT 42 AS answer").await;
    assert_eq!(resumed.last().unwrap().1, b"T");
    assert_eq!(rows(&resumed), [vec![Some(b"42".to_vec())]]);
    assert_eq!(client.query("ROLLBACK").await.last().unwrap().1, b"I");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn min_max_incomparable_default_json_pgwire() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 12)").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (2, TIMESTAMP '2022-08-01T13:34:00+01:00[Europe/London]')").await), b"CZ");

    let frames = client.query("SELECT MAX(v) AS m FROM docs").await;
    assert_eq!(tags(&frames), b"EZ");
    assert_eq!(frames[1].1, b"I");
    let fields = frames[0].1.split(|&byte| byte == 0).filter_map(|field| field.split_first()).collect::<std::collections::BTreeMap<_, _>>();
    let message = std::str::from_utf8(fields[&b'M']).unwrap();
    assert!(message.contains("Incomparable types in min/max aggregate"));
    assert!(message.contains("#xt/type"));
    let detail: serde_json::Value = serde_json::from_slice(fields[&b'D']).unwrap();
    assert_eq!(detail["category"], "incorrect");
    assert_eq!(detail["code"], "rtdb.query-operators/incomparable-min-max-types");
    assert_eq!(detail["message"], message);
    assert!(detail["data"]["from-type"].as_str().unwrap().contains("#xt/type"));
    assert_eq!(rows(&client.query("SELECT 42 AS answer").await), vec![vec![Some(b"42".to_vec())]]);

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn min_max_incomparable_error_detail_is_plain_json_under_json_ld() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 12)").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (2, TIMESTAMP '2022-08-01T13:34:00+01:00[Europe/London]')").await), b"CZ");
    let setting = client.query("SET fallback_output_format = 'json-ld'").await;
    assert_eq!(tags(&setting), b"SCZ");
    assert_eq!(setting[0].1, b"fallback_output_format\0json-ld\0");

    let frames = client.query("SELECT MAX(v) AS m FROM docs").await;
    assert_eq!(tags(&frames), b"EZ");
    let fields = frames[0].1.split(|&byte| byte == 0).filter_map(|field| field.split_first()).collect::<std::collections::BTreeMap<_, _>>();
    let message = std::str::from_utf8(fields[&b'M']).unwrap();
    assert!(message.contains("Incomparable types in min/max aggregate"));
    let detail: serde_json::Value = serde_json::from_slice(fields[&b'D']).unwrap();
    assert_eq!(detail["category"], "incorrect");
    assert_eq!(detail["code"], "rtdb.query-operators/incomparable-min-max-types");
    assert_eq!(detail["message"], message);
    assert!(detail["data"]["from-type"].as_str().unwrap().contains("#xt/type"));
    assert!(detail.get("@type").is_none());

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn percentile_planning_warning_precedes_simple_and_extended_results_without_repeating_at_bind() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let sql = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v NULLS FIRST) AS p FROM (VALUES (1), (3)) AS t(v)";
    let expected = b"SWARNING\0VWARNING\0C01000\0MNULL ordering is ignored for percentile_cont (nulls are excluded from ordered-set aggregates)\0\0";
    let simple = client.query(sql).await;
    assert_eq!(tags(&simple), b"NTDCZ");
    assert_eq!(simple[0].1, expected);
    client.parse("percentile", sql, &[]).await;
    client.bind("first", "percentile").await;
    client.execute("first", 0).await;
    client.send(b'S', &[]).await;
    let extended = client.through(b'Z').await;
    assert_eq!(tags(&extended), b"N12DCZ");
    assert_eq!(extended[0].1, expected);
    client.bind("second", "percentile").await;
    client.execute("second", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"2DCZ");
    let prepared = client.query(&format!("PREPARE named AS {sql}")).await;
    assert_eq!(tags(&prepared), b"NCZ");
    assert_eq!(prepared[0].1, expected);
    assert_eq!(tags(&client.query("EXECUTE named").await), b"TDCZ");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn system_table_endpoint_retains_timestamp_description_and_emits_null() {
    let (running, mut client) = start_catalog_wire().await;
    client.parse("endpoint", "SELECT _valid_from FROM pg_catalog.pg_namespace LIMIT 1", &[]).await;
    client.bind("endpoint", "endpoint").await;
    let mut description = vec![b'P']; description.extend_from_slice(&cstring("endpoint")); client.send(b'D', &description).await;
    client.execute("endpoint", 0).await; client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12TDCZ");
    assert_eq!(rows(&frames), vec![vec![None]]);
    let description = &frames.iter().find(|frame| frame.0 == b'T').unwrap().1;
    let name_end = 2 + description[2..].iter().position(|byte| *byte == 0).unwrap();
    assert_eq!(i32::from_be_bytes(description[name_end + 7..name_end + 11].try_into().unwrap()), 1184);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn a_read_write_transaction_reads_its_own_writes_at_its_snapshot_and_commits_them() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (2, 20)").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs ORDER BY _id").await), vec![vec![Some(b"10".to_vec())], vec![Some(b"20".to_vec())]],
        "a read sees the snapshot and the transaction's own write");
    assert_eq!(tags(&client.query("UPDATE docs SET v = v + 1 WHERE _id = 2").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 2").await), vec![vec![Some(b"21".to_vec())]]);
    assert_eq!(rows(&other.query("SELECT v FROM docs ORDER BY _id").await), vec![vec![Some(b"10".to_vec())]], "no other session sees them before commit");
    let committed = client.query("COMMIT").await;
    assert_eq!(tags(&committed), b"CZ");
    assert_eq!(committed.last().unwrap().1, b"I");
    assert_eq!(rows(&other.query("SELECT v FROM docs ORDER BY _id").await), vec![vec![Some(b"10".to_vec())], vec![Some(b"21".to_vec())]]);
    drop((client, other)); running.stop().await;
}

#[tokio::test]
async fn a_transaction_that_read_is_refused_40001_at_commit_when_its_dml_row_changed() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10), (2, 20)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 2").await), vec![vec![Some(b"20".to_vec())]]);
    assert_eq!(tags(&other.query("UPDATE docs SET v = 100 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&client.query("UPDATE docs SET v = 11 WHERE _id = 1").await), b"CZ");
    let applied = running.copy_applied_version().await;
    let commit = client.query("COMMIT").await;
    assert_eq!(tags(&commit), b"EZ");
    let (state, _, detail) = error_fields(&commit[0].1);
    assert_eq!(state, "40001");
    assert_eq!(detail["code"], "rtdb.session/serialization-failure");
    assert_eq!(running.copy_applied_version().await, applied, "a missed resolution orders no receipt");
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 1").await), vec![vec![Some(b"100".to_vec())]], "the transaction wrote nothing over the change it did not see");
    drop((client, other)); running.stop().await;
}

#[tokio::test]
async fn a_transaction_that_read_can_commit_across_changes_to_other_rows_and_tables() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10), (2, 20)").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO notes (_id, v) VALUES (1, 30)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 1").await), vec![vec![Some(b"10".to_vec())]]);
    assert_eq!(tags(&client.query("UPDATE docs SET v = v + 1 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&other.query("UPDATE docs SET v = v + 100 WHERE _id = 2").await), b"CZ");
    assert_eq!(tags(&other.query("UPDATE notes SET v = v + 100 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    assert_eq!(rows(&other.query("SELECT v FROM docs ORDER BY _id").await),
        vec![vec![Some(b"11".to_vec())], vec![Some(b"120".to_vec())]]);
    drop((client, other)); running.stop().await;
}

#[tokio::test]
async fn a_transaction_that_read_is_refused_40001_when_a_dml_scan_gains_a_matching_row() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT 1").await), vec![vec![Some(b"1".to_vec())]]);
    assert_eq!(tags(&client.query("UPDATE docs SET v = v + 1 WHERE v >= 100").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO notes (_id, v) VALUES (1, 10)").await), b"CZ");
    assert_eq!(tags(&other.query("INSERT INTO docs (_id, v) VALUES (2, 100)").await), b"CZ");
    let commit = client.query("COMMIT").await;
    assert_eq!(tags(&commit), b"EZ");
    assert_eq!(error_fields(&commit[0].1).0, "40001");
    drop((client, other)); running.stop().await;
}

#[tokio::test]
async fn a_transaction_that_read_is_refused_40001_when_an_absent_point_read_gains_a_row() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert!(rows(&client.query("SELECT v FROM docs WHERE _id = 2").await).is_empty());
    assert_eq!(tags(&client.query("UPDATE docs SET v = v + 1 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&other.query("INSERT INTO docs (_id, v) VALUES (2, 100)").await), b"CZ");
    let commit = client.query("COMMIT").await;
    assert_eq!(tags(&commit), b"EZ");
    assert_eq!(error_fields(&commit[0].1).0, "40001");
    drop((client, other)); running.stop().await;
}

#[tokio::test]
async fn a_transaction_that_never_read_is_resolved_again_over_a_concurrent_write() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let mut other = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(tags(&client.query("UPDATE docs SET v = v + 1 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&other.query("UPDATE docs SET v = v + 100 WHERE _id = 1").await), b"CZ");
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 1").await), vec![vec![Some(b"111".to_vec())]], "both increments apply, serially");
    drop((client, other)); running.stop().await;
}

/// Mutations of the typed table `app.notes`, whose column `late` was added with a backfill where it has one.
mod typed_notes {
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName, Value}, submit::{Mutation, PutRow, Term}};

    fn name() -> TableName { TableName::new("app", "notes").unwrap() }

    pub fn define(late: Option<i64>) -> Mutation {
        let column = |name: &str, backfill| ColumnDef { name: name.into(), ty: ColumnType::Int64, nullable: false, backfill };
        let mut columns = vec![column("n", None)];
        columns.extend(late.map(|late| column("late", Some(Value::Int64(late)))));
        Mutation::Define(TableDef {
            table: name(), columns, indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
        })
    }

    pub fn put(n: i64) -> Mutation {
        Mutation::Put { table: name(), row: PutRow {
            bound_debits: Default::default(), id: n.to_be_bytes().to_vec(), place: b"home".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None, columns: [("n".to_owned(), Term::Value(Value::Int64(n)))].into(),
        } }
    }

    /// Drops the table and defines it again with one row, over which `late` is added.
    pub async fn replace(running: &super::Running, retry: u8, late: i64) {
        running.submit_typed(retry, vec![Mutation::DropTable { table: name(), permit: [7; 32] }]).await;
        running.submit_typed(retry + 1, vec![define(None)]).await;
        running.submit_typed(retry + 2, vec![put(1)]).await;
        running.submit_typed(retry + 3, vec![define(Some(late))]).await;
    }
}

#[tokio::test]
async fn a_transaction_writes_the_backfill_of_a_later_definition_or_is_refused_40001() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let copied = |value: &str| vec![vec![Some(value.as_bytes().to_vec())]];
    running.submit_typed(1, vec![typed_notes::define(None)]).await;
    running.submit_typed(2, vec![typed_notes::put(1)]).await;
    running.submit_typed(3, vec![typed_notes::define(Some(7))]).await;
    let copy = "INSERT INTO copies (_id, late) SELECT n, late FROM app.notes";
    assert_eq!(tags(&client.query(copy).await), b"CZ");
    assert_eq!(rows(&client.query("SELECT late FROM copies").await), copied("7"));

    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(tags(&client.query(copy).await), b"CZ");
    typed_notes::replace(&running, 4, 8).await;
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT late FROM copies").await), copied("8"), "it never read, so it is resolved again");

    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT late FROM app.notes").await), copied("8"));
    assert_eq!(tags(&client.query(copy).await), b"CZ");
    typed_notes::replace(&running, 8, 9).await;
    let commit = client.query("COMMIT").await;
    assert_eq!(tags(&commit), b"EZ");
    assert_eq!(error_fields(&commit[0].1).0, "40001");
    assert_eq!(rows(&client.query("SELECT late FROM copies").await), copied("8"));
    drop(client); running.stop().await;
}

#[tokio::test]
async fn a_prepared_statement_shows_the_backfill_of_a_later_definition_or_is_out_of_date() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    running.submit_typed(1, vec![typed_notes::define(None)]).await;
    running.submit_typed(2, vec![typed_notes::put(1)]).await;
    client.parse("every", "SELECT * FROM app.notes", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");
    running.submit_typed(3, vec![typed_notes::define(Some(7))]).await;
    client.parse("late", "SELECT late FROM app.notes", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");
    for (retry, late) in [(None, "7"), (Some(4), "8")] {
        if let Some(retry) = retry { typed_notes::replace(&running, retry, 8).await; }
        client.bind("", "late").await;
        client.execute("", 0).await;
        client.send(b'S', &[]).await;
        assert_eq!(rows(&client.through(b'Z').await), vec![vec![Some(late.as_bytes().to_vec())]]);
    }
    client.bind("", "every").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let refused = client.through(b'Z').await;
    assert_eq!(tags(&refused), b"EZ", "the statement was described without the new column");
    let (state, _, detail) = error_fields(&refused[0].1);
    assert_eq!((state.as_str(), detail["code"].as_str()), ("0A000", Some("rtdb.pgwire/prepared-query-out-of-date")));
    drop(client); running.stop().await;
}

#[tokio::test]
async fn simple_queries_and_transaction_visibility() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let frames = client.query("BEGIN READ WRITE; INSERT INTO docs (_id, n) VALUES (1, 10); COMMIT;").await;
    assert_eq!(tags(&frames), b"CCCZ");
    let frames = client.query("SELECT n FROM docs WHERE _id = 1").await;
    assert_eq!(tags(&frames), b"TDCZ"); assert_eq!(rows(&frames), vec![vec![Some(b"10".to_vec())]]);
    let frames = client.query("BEGIN READ WRITE; INSERT INTO docs (_id, n) VALUES (2, 20); ROLLBACK;").await;
    assert_eq!(tags(&frames), b"CCCZ");
    let frames = client.query("SELECT n FROM docs ORDER BY _id").await;
    assert_eq!(rows(&frames), vec![vec![Some(b"10".to_vec())]]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn portal_limit_equal_to_remaining_rows_suspends_then_reports_cumulative_count() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("s", "SELECT 1 AS n UNION ALL SELECT 2 AS n", &[]).await; client.bind("p", "s").await;
    let mut description = vec![b'P']; description.extend_from_slice(&cstring("p")); client.send(b'D', &description).await;
    client.execute("p", 1).await; client.send(b'H', &[]).await;
    let first = client.through(b's').await; assert_eq!(tags(&first), b"12TDs"); assert_eq!(rows(&first), vec![vec![Some(b"1".to_vec())]]);
    client.execute("p", 1).await; client.send(b'H', &[]).await;
    let second = client.through(b's').await; assert_eq!(tags(&second), b"Ds"); assert_eq!(rows(&second), vec![vec![Some(b"2".to_vec())]]);
    client.execute("p", 0).await; client.send(b'S', &[]).await;
    let complete = client.through(b'Z').await; assert_eq!(tags(&complete), b"CZ"); assert_eq!(complete[0].1, b"SELECT 2\0");
    drop(client); running.stop().await;
}

#[tokio::test]
async fn a_read_only_session_refuses_a_write_on_both_protocols() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (reads, writes) in [
        ("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", "RESET default_transaction_read_only"),
        ("SET default_transaction_read_only = on", "SET default_transaction_read_only TO off"),
    ] {
        let set = client.query(reads).await;
        assert!(set.iter().any(|(tag, body)| *tag == b'S' && body == b"default_transaction_read_only\0on\0"), "{reads}");
        for name in ["default_transaction_read_only", "transaction_read_only"] {
            assert_eq!(rows(&client.query(&format!("SHOW {name}")).await), [vec![Some(b"on".to_vec())]], "{reads}: {name}");
        }
        assert!(tags(&client.query("INSERT INTO docs (_id) VALUES (1)").await).contains(&b'E'), "{reads}");
        client.parse("", "INSERT INTO docs (_id) VALUES (1)", &[]).await; client.bind("", "").await;
        client.execute("", 0).await; client.send(b'S', &[]).await;
        assert!(tags(&client.through(b'Z').await).contains(&b'E'), "{reads}");
        client.query(writes).await;
        assert_eq!(rows(&client.query("SHOW transaction_read_only").await), [vec![Some(b"off".to_vec())]], "{writes}");
    }
    assert!(!tags(&client.query("INSERT INTO docs (_id) VALUES (2)").await).contains(&b'E'));
    assert_eq!(rows(&client.query("SELECT _id FROM docs").await), vec![vec![Some(b"2".to_vec())]]);
    for sql in ["SET row_security = off", "SET DateStyle = 'German'", "SET standard_conforming_strings = off", "SET transaction_read_only = on",
        "SET default_transaction_read_onyl = on", "SET fallback_output_format = 'jsonld'", "SET server_version = '9.6'"] {
        assert_eq!(tags(&client.query(sql).await), b"EZ", "{sql}");
    }
    drop(client); running.stop().await;
}

#[tokio::test]
async fn extended_error_discards_messages_through_sync_and_simple_query_recovers() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("bad", "SELECT FROM", &[]).await; client.send(b'Q', &cstring("SELECT 1")).await; client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"EZ");
    assert_eq!(tags(&client.query("SELECT 1").await), b"TDCZ");
    drop(client); running.stop().await;
}

#[tokio::test]
async fn transit_copy_fragments_normalize_keyword_ids_and_copy_fail_discards_the_file() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.send(b'Q', &cstring("COPY docs FROM STDIN WITH (FORMAT 'transit-json')")).await;
    assert_eq!(client.receive().await, (b'G', vec![0, 0, 1, 0, 0]));
    let bytes = br#"["^ ","~:xt/id",1,"~:n",10]["^ ","_id",2,"n",20]"#;
    for chunk in bytes.chunks(7) { client.send(b'd', chunk).await; }
    client.send(b'c', &[]).await; let complete = client.through(b'Z').await;
    assert_eq!(tags(&complete), b"CZ"); assert_eq!(complete[0].1, b"COPY 2\0");
    assert_eq!(rows(&client.query("SELECT n FROM docs ORDER BY _id").await), vec![vec![Some(b"10".to_vec())], vec![Some(b"20".to_vec())]]);
    client.send(b'Q', &cstring("COPY docs FROM STDIN WITH (FORMAT 'transit-json')")).await; assert_eq!(client.receive().await.0, b'G');
    client.send(b'd', br#"["^ ","_id",3,"n",30]"#).await; client.send(b'f', &cstring("cancelled by client")).await;
    let cancelled = client.through(b'Z').await;
    assert_eq!(tags(&cancelled), b"EZ");
    assert_eq!(error_fields(&cancelled[0].1).0, "57014");
    assert_eq!(cancelled[1].1, b"I");
    assert_eq!(rows(&client.query("SELECT n FROM docs ORDER BY _id").await).len(), 2);
    drop(client); running.stop().await;
}

/// A statement is refused an engine's or a typed table however it spells the name and wherever it runs.
#[tokio::test]
async fn no_spelling_of_a_reserved_table_is_written_by_a_statement_or_a_copy() {
    let refused = |sql: &str, frames: &[(u8, Vec<u8>)]| {
        let body = &frames.iter().find(|frame| frame.0 == b'E').unwrap_or_else(|| panic!("{sql}: {:?}", tags(frames))).1;
        let detail = error_fields(body).2;
        assert!(matches!(detail["code"].as_str(), Some("rtdb.tx/forbidden-table" | "rtdb/system-table")), "{sql}: {detail}");
    };
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, n) VALUES (1, 10)").await), b"CZ");

    let names = [
        "rtdb.receipts", "RTDB.Receipts", "\"rtdb\".\"receipts\"", "\"rtdb\".RECEIPTS", "rtdb.batches", "rtdb.row_deadlines",
        "store.group_counts", "xt.txs", "rtdb._tables", "rtdb.held", "rtdb.bounds", "app.docs", "\"app\".\"docs$changes\"",
    ];
    for name in names {
        for sql in [
            format!("INSERT INTO {name} (_id) VALUES (1)"),
            format!("INSERT INTO {name} RECORDS {{_id: 1}}"),
            format!("INSERT INTO {name} (_id) SELECT _id FROM docs"),
            format!("PATCH INTO {name} RECORDS {{_id: 1}}"),
            format!("UPDATE {name} SET n = 1"),
            format!("UPDATE {name} AS d SET n = 1 WHERE d._id = 1"),
            format!("DELETE FROM {name}"),
            format!("DELETE FROM {name} AS d WHERE d._id = 1"),
            format!("ERASE FROM {name}"),
            format!("CREATE TABLE {name} (_id BIGINT)"),
            format!("CREATE INDEX by_n ON {name} (n)"),
        ] {
            refused(&sql, &client.query(&sql).await);
            client.parse("", &sql, &[]).await;
            client.bind("", "").await;
            client.execute("", 0).await;
            client.send(b'S', &[]).await;
            refused(&sql, &client.through(b'Z').await);
        }
        let copy = format!("COPY {name} FROM STDIN WITH (FORMAT 'transit-json')");
        client.send(b'Q', &cstring(&copy)).await;
        let (tag, body) = client.receive().await;
        if tag == b'G' {
            client.send(b'd', br#"["^ ","_id",1]"#).await;
            client.send(b'c', &[]).await;
            refused(&copy, &client.through(b'Z').await);
        } else {
            refused(&copy, &[(tag, body)]);
            client.through(b'Z').await;
        }
    }

    // A transaction block refuses the statement or its commit.
    client.query("BEGIN READ WRITE").await;
    let mut block = client.query("DELETE FROM rtdb.receipts").await;
    block.extend(client.query("COMMIT").await);
    refused("a transaction block", &block);
    client.query("ROLLBACK").await;

    // The first schema of the search path is the schema of an unqualified target.
    assert_eq!(tags(&client.query("SET search_path = 'rtdb, public'").await), b"SCZ");
    for sql in ["DELETE FROM receipts", "INSERT INTO receipts (_id) VALUES (1)", "ERASE FROM RECEIPTS"] {
        refused(sql, &client.query(sql).await);
    }
    assert_eq!(tags(&client.query("SET search_path = 'public'").await), b"SCZ");

    // No statement defines a view or a foreign key, so neither can name a table a write then reaches.
    for sql in [
        "CREATE VIEW mine AS SELECT * FROM rtdb.receipts",
        "CREATE TABLE child (_id BIGINT, parent BIGINT REFERENCES rtdb.receipts (_id) ON DELETE CASCADE)",
        "CREATE TABLE child (_id BIGINT, FOREIGN KEY (_id) REFERENCES rtdb.receipts (_id) ON DELETE CASCADE)",
        "TRUNCATE rtdb.receipts",
        "ALTER TABLE rtdb.receipts RENAME TO mine",
        "MERGE INTO rtdb.receipts USING docs ON true WHEN MATCHED THEN DELETE",
        "DELETE FROM rtdb.rtdb.receipts",
    ] {
        assert!(tags(&client.query(sql).await).contains(&b'E'), "{sql}");
    }
    assert_eq!(rows(&client.query("SELECT n FROM docs").await), [vec![Some(b"10".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_copy_fail_reports_cancellation_once_and_fails_the_transaction_until_rollback() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(client.query("BEGIN READ WRITE").await.last().unwrap().1, b"T");
    client.parse("copy_stmt", "COPY docs FROM STDIN WITH (FORMAT 'transit-json')", &[]).await;
    client.bind("copy_portal", "copy_stmt").await;
    client.execute("copy_portal", 0).await;
    client.send(b'H', &[]).await;
    assert_eq!(tags(&client.through(b'G').await), b"12G");
    client.send(b'f', &cstring("cancelled by client")).await;
    let (tag, body) = client.receive().await;
    assert_eq!(tag, b'E');
    assert_eq!(error_fields(&body).0, "57014");
    client.send(b'S', &[]).await;
    assert_eq!(client.receive().await, (b'Z', b"E".to_vec()));
    assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
    assert_eq!(tags(&client.query("SELECT 1").await), b"TDCZ");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn copy_limit_aborts_both_protocol_modes_and_drains_the_queued_copy_tail() {
    let running = Running::start(ServerConfig { maximum_copy_bytes: 32, ..Default::default() }, None).await;
    let mut client = Client::connect(&running.server, None).await;
    let sql = "COPY docs FROM STDIN WITH (FORMAT 'transit-json')";
    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (10)").await), b"CZ");

    for extended in [false, true] {
        if extended {
            assert_eq!(client.query("BEGIN READ WRITE").await.last().unwrap().1, b"T");
            client.parse("copy_stmt", sql, &[]).await;
            client.bind("copy_portal", "copy_stmt").await;
            client.execute("copy_portal", 0).await;
            client.send(b'S', &[]).await;
            assert_eq!(tags(&client.through(b'G').await), b"12G");
        } else {
            client.send(b'Q', &cstring(sql)).await;
            assert_eq!(client.receive().await.0, b'G');
        }

        client.send(b'd', br#"["^ ","_id",11]"#).await;
        client.send(b'd', &[b' '; 32]).await;
        let (tag, body) = client.receive().await;
        assert_eq!(tag, b'E');
        let (state, _, detail) = error_fields(&body);
        assert_eq!(state, "55000");
        assert_eq!(detail["code"], "rtdb.pgwire/copy-limit");
        if !extended {
            assert_eq!(client.receive().await, (b'Z', b"I".to_vec()));
        }
        client.send(b'd', b"ignored").await;
        client.send(b'c', &[]).await;
        client.send(b'f', &cstring("already failed")).await;
        if extended {
            client.send(b'S', &[]).await;
            assert_eq!(client.receive().await, (b'Z', b"E".to_vec()));
            assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
        }

        let result = client.query("SELECT _id FROM docs ORDER BY _id").await;
        assert_eq!(tags(&result), b"TDCZ");
        assert_eq!(rows(&result), [vec![Some(b"10".to_vec())]]);
    }

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn transit_copy_msgpack_decodes_across_pages_and_rejects_a_truncated_tail_atomically() {
    use rtdb_pg_codec::transit::{TransitValue as T, wire::encode_msgpack};

    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let sql = "COPY docs FROM STDIN WITH (FORMAT 'transit-msgpack')";
    for start in [0, 130] {
        client.send(b'Q', &cstring(sql)).await;
        assert_eq!(client.receive().await, (b'G', vec![1, 0, 1, 0, 1]));
        let mut bytes = (start..start + 130).flat_map(|id| {
            let mut fields = vec![(T::String("_id".into()), T::Integer(id))];
            if id >= 128 { fields.push((T::String("late".into()), T::Integer(id + 1))); }
            encode_msgpack(&T::Map(fields)).unwrap()
        }).collect::<Vec<_>>();
        if start != 0 { bytes.extend_from_slice(&[0xdd, 0]); }
        for chunk in bytes.chunks(19) { client.send(b'd', chunk).await; }
        client.send(b'c', &[]).await;
        let result = client.through(b'Z').await;
        if start == 0 {
            assert_eq!(tags(&result), b"CZ");
            assert_eq!(result[0].1, b"COPY 130\0");
        } else {
            assert_eq!(tags(&result), b"EZ");
        }
        assert_eq!(rows(&client.query("SELECT COUNT(*) FROM docs").await), vec![vec![Some(b"130".to_vec())]]);
    }
    assert_eq!(rows(&client.query("SELECT _id, late FROM docs WHERE _id >= 127 ORDER BY _id").await), [
        vec![Some(b"127".to_vec()), None],
        vec![Some(b"128".to_vec()), Some(b"129".to_vec())],
        vec![Some(b"129".to_vec()), Some(b"130".to_vec())],
    ]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn ssl_decline_can_continue_to_startup_and_oversized_preauth_frame_is_rejected() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut stream = TcpStream::connect(running.server.address().as_tcp().unwrap()).await.unwrap();
    stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap(); assert_eq!(stream.read_u8().await.unwrap(), b'N');
    stream.write_i32(10_005).await.unwrap();
    let mut client = Client { stream, process: 0, secret: 0 }; assert_eq!(client.receive().await.0, b'E');
    let mut byte = [0]; assert_eq!(tokio::time::timeout(Duration::from_secs(5), client.stream.read(&mut byte)).await.unwrap().unwrap(), 0);
    running.stop().await;
}

#[tokio::test]
async fn a_placed_server_refuses_unknown_rtdb_startup_parameters() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut stream = TcpStream::connect(running.server.address().as_tcp().unwrap()).await.unwrap();
    let mut startup = 196608i32.to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0rtdb\0database\0rtdb\0");
    startup.extend_from_slice(&cstring("rtdb.gateway_await_token"));
    startup.extend_from_slice(b"bounded-replay-v1\0\0");
    stream.write_i32((startup.len() + 4) as i32).await.unwrap();
    stream.write_all(&startup).await.unwrap();

    let mut client = Client { stream, process: 0, secret: 0 };
    let (tag, body) = client.receive().await;
    assert_eq!(tag, b'E');
    assert!(body.split(|byte| *byte == 0).any(|field| field == b"C08P01"));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn shutdown_joins_connections_waiting_for_authentication_and_extended_sync() {
    let config = ServerConfig { drain_timeout: Duration::from_millis(1), ..Default::default() };
    let running = Running::start(config, None).await;
    let _unauthenticated = TcpStream::connect(running.server.address().as_tcp().unwrap()).await.unwrap();
    let mut client = Client::connect(&running.server, None).await;
    client.parse("s", "SELECT 1", &[]).await; client.send(b'H', &[]).await; assert_eq!(client.receive().await.0, b'1');
    running.stop().await;
    let mut byte = [0]; assert_eq!(client.stream.read(&mut byte).await.unwrap(), 0);
}

#[tokio::test]
async fn a_client_that_waits_is_told_that_the_server_stops() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("BEGIN").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (1)").await), b"CZ");
    running.stop().await;
    let (tag, body) = client.receive().await;
    let (state, _, detail) = error_fields(&body);
    assert_eq!((tag, state.as_str(), &detail["code"]), (b'E', "57P01", &serde_json::json!("rtdb.pgwire/server-stopping")));
    let mut byte = [0]; assert_eq!(client.stream.read(&mut byte).await.unwrap(), 0);
}

#[tokio::test]
async fn bound_portal_executes_the_same_expression_as_a_simple_query() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let simple = client.query("SELECT CAST(40 AS BIGINT) + 2 AS n").await;
    assert_eq!(rows(&simple), vec![vec![Some(b"42".to_vec())]]);

    client.parse("s", "SELECT CAST($1 AS BIGINT) + 2 AS n", &[20]).await;
    let mut bind = cstring("p");
    bind.extend_from_slice(&cstring("s"));
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&1u16.to_be_bytes());
    bind.extend_from_slice(&2i32.to_be_bytes());
    bind.extend_from_slice(b"40");
    bind.extend_from_slice(&0u16.to_be_bytes());
    client.send(b'B', &bind).await;
    client.execute("p", 0).await;
    client.send(b'S', &[]).await;
    let extended = client.through(b'Z').await;
    assert_eq!(tags(&extended), b"12DCZ");
    assert_eq!(rows(&extended), rows(&simple));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn pgwire_returns_inserted_updated_and_deleted_rows_and_resumes_a_returning_portal() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, fields, completion) in [
        ("INSERT INTO docs (_id, value) VALUES (1, 'old') RETURNING _id, value", ["1", "old"], "INSERT 0 1"),
        ("UPDATE docs SET value='new' WHERE _id=1 RETURNING _id, value", ["1", "new"], "UPDATE 1"),
        ("DELETE FROM docs WHERE _id=1 RETURNING _id, value", ["1", "new"], "DELETE 1"),
    ] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"TDCZ");
        assert_eq!(rows(&frames), [fields.into_iter().map(|text| Some(text.as_bytes().to_vec())).collect::<Vec<_>>()]);
        assert!(frames.iter().any(|(tag, payload)| *tag == b'C' && *payload == cstring(completion)));
    }

    client.parse("s", "INSERT INTO docs (_id) VALUES (2), (3) RETURNING _id", &[]).await;
    client.bind("p", "s").await;
    client.execute("p", 1).await;
    client.execute("p", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DsDCZ");
    assert_eq!(rows(&frames), [vec![Some(b"2".to_vec())], vec![Some(b"3".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn placed_sql_indexes_activate_with_complete_coverage_on_an_empty_table() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let create = client.query("CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)").await;
    assert_eq!(tags(&create), b"CZ");
    let index = client.query("CREATE SEARCH INDEX orders_note ON orders (note)").await;
    assert_eq!(tags(&index), b"CZ");
    let ranked = client.query("SELECT _id FROM orders ORDER BY SEARCH_SCORE(note, 'fox') DESC LIMIT 1").await;
    assert!(!tags(&ranked).contains(&b'E'));
    assert!(rows(&ranked).is_empty());
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn update_returning_moves_each_placed_row_from_its_own_iid() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let create = client.query("CREATE TABLE orders (_id BIGINT, customer BIGINT) PLACE BY (customer)").await;
    assert_eq!(tags(&create), b"CZ");
    let insert = client.query("INSERT INTO orders (_id, customer) VALUES (1, 10), (2, 20)").await;
    assert_eq!(tags(&insert), b"CZ");

    let moved = client.query(
        "UPDATE orders SET customer = 30 WHERE _id IN (1, 2) RETURNING _id AS doc, customer AS read_at",
    ).await;
    assert!(!tags(&moved).contains(&b'E'));
    let expected = [
        vec![Some(b"1".to_vec()), Some(b"30".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"30".to_vec())],
    ];
    let mut returned = rows(&moved);
    returned.sort();
    assert_eq!(returned, expected);

    let stored = client.query("SELECT _id, customer FROM orders ORDER BY _id, customer").await;
    assert!(!tags(&stored).contains(&b'E'));
    assert_eq!(rows(&stored), expected);

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn an_insert_that_names_one_id_twice_returns_both_rows_and_keeps_the_last() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let text = |fields: [&str; 2]| fields.map(|field| Some(field.as_bytes().to_vec())).to_vec();
    let inserted = client.query("INSERT INTO docs (_id, value) VALUES (1, 'first'), (2, 'other'), (1, 'last') RETURNING _id, value").await;
    assert_eq!(rows(&inserted), [text(["1", "first"]), text(["2", "other"]), text(["1", "last"])]);
    assert!(inserted.iter().any(|(tag, payload)| *tag == b'C' && *payload == cstring("INSERT 0 3")));
    let stored = client.query("SELECT _id, value FROM docs ORDER BY _id").await;
    assert_eq!(rows(&stored), [text(["1", "last"]), text(["2", "other"])]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn an_update_reads_each_row_as_it_was_before_the_statement_also_in_a_column_that_it_sets() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let text = |fields: [&str; 3]| fields.map(|field| Some(field.as_bytes().to_vec())).to_vec();
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, a, b) VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)").await), b"CZ");
    let updated = client.query("UPDATE docs SET a = a + 1, b = a WHERE a < 3 RETURNING _id, a, b").await;
    let mut returned = rows(&updated);
    returned.sort();
    assert_eq!(returned, [text(["1", "2", "1"]), text(["2", "3", "2"])]);
    assert!(updated.iter().any(|(tag, payload)| *tag == b'C' && *payload == cstring("UPDATE 2")));
    let stored = client.query("SELECT _id, a, b FROM docs ORDER BY _id").await;
    assert_eq!(rows(&stored), [text(["1", "2", "1"]), text(["2", "3", "2"]), text(["3", "3", "30"])]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_transaction_deletes_a_placed_row_and_puts_it_again() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for sql in [
        "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)",
        "INSERT INTO orders (_id, customer, note) VALUES (1, 10, 'old')",
        "BEGIN READ WRITE",
        "DELETE FROM orders WHERE _id = 1",
        "INSERT INTO orders (_id, customer, note) VALUES (1, 10, 'new')",
        "COMMIT",
    ] {
        assert!(!tags(&client.query(sql).await).contains(&b'E'), "{sql}");
    }
    let stored = client.query("SELECT customer, note FROM orders").await;
    assert_eq!(rows(&stored), [vec![Some(b"10".to_vec()), Some(b"new".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn binary_bind_parameters_and_result_formats_use_declared_oids() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("s", "SELECT $1 AS n", &[23]).await;
    let mut bind = cstring("p"); bind.extend_from_slice(&cstring("s"));
    bind.extend_from_slice(&1u16.to_be_bytes()); bind.extend_from_slice(&1u16.to_be_bytes());
    bind.extend_from_slice(&1u16.to_be_bytes()); bind.extend_from_slice(&4i32.to_be_bytes()); bind.extend_from_slice(&42i32.to_be_bytes());
    bind.extend_from_slice(&1u16.to_be_bytes()); bind.extend_from_slice(&1u16.to_be_bytes());
    client.send(b'B', &bind).await; client.execute("p", 0).await; client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await; assert_eq!(tags(&frames), b"12DCZ");
    assert_eq!(rows(&frames), vec![vec![Some(42i32.to_be_bytes().to_vec())]]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn binary_float_bind_and_result_preserve_same_width_bits() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("floats", "SELECT $1 AS real_value, $2 AS double_value", &[700, 701]).await;

    let real = 0x7fa0_0042u32.to_be_bytes();
    let double = 0xfff0_0000_0000_0042u64.to_be_bytes();
    let mut bind = cstring("p");
    bind.extend_from_slice(&cstring("floats"));
    bind.extend_from_slice(&[0, 1, 0, 1, 0, 2]);
    for payload in [real.as_slice(), double.as_slice()] {
        bind.extend_from_slice(&(payload.len() as i32).to_be_bytes());
        bind.extend_from_slice(payload);
    }
    bind.extend_from_slice(&[0, 1, 0, 1]);
    client.send(b'B', &bind).await;
    client.execute("p", 0).await;
    client.send(b'S', &[]).await;

    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
    assert_eq!(rows(&frames), [vec![Some(real.to_vec()), Some(double.to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn text_float_bind_round_trips_native_values_as_binary() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("floats", "SELECT $1 AS real_value, $2 AS double_value", &[700, 701]).await;

    let mut bind = cstring("p");
    bind.extend_from_slice(&cstring("floats"));
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&2u16.to_be_bytes());
    for payload in [b"1.00000011920928955078125".as_slice(), b"\t-0.0 "] {
        bind.extend_from_slice(&(payload.len() as i32).to_be_bytes());
        bind.extend_from_slice(payload);
    }
    bind.extend_from_slice(&[0, 1, 0, 1]);
    client.send(b'B', &bind).await;
    client.execute("p", 0).await;
    client.send(b'S', &[]).await;

    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
    assert_eq!(rows(&frames), [vec![
        Some(0x3f80_0001u32.to_be_bytes().to_vec()),
        Some((-0.0f64).to_be_bytes().to_vec()),
    ]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn bind_reports_a_result_format_count_mismatch_and_leaves_the_statement_available() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("one", "SELECT 1 AS value", &[]).await;
    client.bind_formats("result", "one", &[0, 1]).await;
    client.execute("result", 0).await;
    client.send(b'S', &[]).await;

    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"1EZ");
    let (state, message, detail) = error_fields(&frames[1].1);
    assert_eq!(state, "08P01");
    assert_eq!(message, "invalid result-format for query");
    assert_eq!(detail["code"], "rtdb.pgwire/invalid-result-format");
    assert_eq!(detail["data"], serde_json::json!({"result-format": ["text", "binary"], "type-count": 1}));
    assert_eq!(frames[2].1, b"I");

    client.bind("result", "one").await;
    client.execute("result", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"2DCZ");
    assert_eq!(rows(&frames), [vec![Some(b"1".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn numeric_parameters_keep_numeric_result_types_through_integer_arithmetic() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("numeric", "SELECT $1 AS d, $2 + 1 AS e, 1 AS i", &[1700, 1700]).await;
    let mut description = vec![b'S']; description.extend_from_slice(&cstring("numeric"));
    client.send(b'D', &description).await; client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), vec![b'1', b't', b'T', b'Z']);
    let fields = &frames[2].1;
    let mut offset = 2; let mut oids = Vec::new();
    for _ in 0..u16::from_be_bytes(fields[..2].try_into().unwrap()) {
        offset += fields[offset..].iter().position(|&byte| byte == 0).unwrap() + 1 + 6;
        oids.push(i32::from_be_bytes(fields[offset..offset + 4].try_into().unwrap())); offset += 12;
    }
    assert_eq!(oids, [1700, 1700, 20]);

    use rtdb_pg_codec::{Format, SessionEnvironment, encode_value, read_value};
    use rtdb_value::pg_type::PgType;
    for (portal, format, inputs, expected) in [
        ("binary", Format::Binary, ["1.5", "2.5"], ["1.5", "3.5"]),
        ("text", Format::Text, ["123456789012345678901234567890123.001", "-2.005"], ["123456789012345678901234567890123.001", "-1.005"]),
    ] {
        let mut bind = cstring(portal);
        bind.extend_from_slice(&cstring("numeric"));
        let format_code = match format { Format::Text => 0u16, Format::Binary => 1 };
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&format_code.to_be_bytes());
        bind.extend_from_slice(&2u16.to_be_bytes());
        for input in inputs {
            let value = read_value(PgType::Numeric, Format::Text, input.as_bytes()).unwrap();
            let payload = encode_value(PgType::Numeric, format, &value, &SessionEnvironment::default()).unwrap();
            bind.extend_from_slice(&(payload.len() as i32).to_be_bytes());
            bind.extend_from_slice(&payload);
        }
        bind.extend_from_slice(&0u16.to_be_bytes());
        client.send(b'B', &bind).await;
        client.execute(portal, 0).await;
        client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        assert_eq!(tags(&frames), b"2DCZ", "{frames:?}");
        assert_eq!(rows(&frames), [vec![Some(expected[0].as_bytes().to_vec()), Some(expected[1].as_bytes().to_vec()), Some(b"1".to_vec())]]);
    }
    drop(client); running.stop().await;
}

#[tokio::test]
async fn describe_sends_parameter_oids_only_for_the_reference_statement_kinds() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 0)").await), b"CZ");
    for (name, sql, supplied, expected, result) in [
        ("dml_missing", "UPDATE docs SET v=$2", vec![], Some(vec![]), b'n'),
        ("dml_extra", "DELETE FROM docs", vec![23, 0], Some(vec![23, 25]), b'n'),
        ("control_missing", "SET TIME ZONE $1", vec![], None, b'n'),
        ("control_extra", "SET TIME ZONE 'UTC'", vec![25], None, b'n'),
        ("begin", "BEGIN", vec![23], Some(vec![23]), b'n'),
        ("set_tx", "SET TRANSACTION READ ONLY", vec![23], Some(vec![23]), b'n'),
        ("copy_input", "COPY docs FROM STDIN WITH (FORMAT 'transit-json')", vec![], Some(vec![]), b'n'),
        ("show", "SHOW TIME ZONE", vec![23], Some(vec![]), b'T'),
        ("query_extra", "SELECT $1 AS value", vec![23, 999_999], Some(vec![23]), b'T'),
        ("query_missing", "SELECT $2 AS value", vec![23], Some(vec![23, 25]), b'T'),
    ] {
        client.parse(name, sql, &supplied).await;
        let mut description = vec![b'S']; description.extend_from_slice(&cstring(name));
        client.send(b'D', &description).await; client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        if let Some(expected) = expected {
            assert_eq!(tags(&frames), vec![b'1', b't', result, b'Z'], "{name}");
            let mut bytes = (expected.len() as u16).to_be_bytes().to_vec();
            for oid in expected { bytes.extend_from_slice(&i32::to_be_bytes(oid)); }
            assert_eq!(frames[1].1, bytes, "{name}");
        } else {
            assert_eq!(tags(&frames), vec![b'1', result, b'Z'], "{name}");
        }
    }
    drop(client); running.stop().await;
}

#[tokio::test]
async fn dml_missing_sql_arguments_fail_their_statement_in_a_read_write_transaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id,v) VALUES (1,10)").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    client.parse("missing", "UPDATE docs SET v=$1", &[]).await;
    client.bind("missing", "missing").await; client.execute("missing", 0).await; client.send(b'S', &[]).await;
    let failed = client.through(b'Z').await;
    assert_eq!(tags(&failed), b"12EZ");
    assert!(String::from_utf8_lossy(&failed[2].1).contains("Arguments list was expected but not provided"));
    assert_eq!(failed.last().unwrap().1, b"E");
    assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM docs").await), vec![vec![Some(b"10".to_vec())]]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn two_patch_binds_with_different_fields_keep_what_each_record_omits() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs RECORDS {_id: 1, a: 1, b: 1}, {_id: 2, a: 2, b: 2}").await), b"CZ");
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    client.parse("patch", "PATCH INTO docs RECORDS $1", &[16384]).await;
    for record in [r#"["^ ","_id",1,"a",10]"#, r#"["^ ","_id",2,"b",20]"#] {
        let mut bind = cstring("patch");
        bind.extend_from_slice(&cstring("patch"));
        bind.extend_from_slice(&0u16.to_be_bytes());
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&(record.len() as i32).to_be_bytes());
        bind.extend_from_slice(record.as_bytes());
        bind.extend_from_slice(&0u16.to_be_bytes());
        client.send(b'B', &bind).await;
        client.execute("patch", 0).await;
        client.send(b'C', &cstring("Ppatch")).await;
    }
    client.send(b'S', &[]).await;
    let patched = client.through(b'Z').await;
    assert!(!tags(&patched).contains(&b'E'), "{patched:?}");
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT a, b FROM docs ORDER BY _id").await), [
        vec![Some(b"10".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"2".to_vec()), Some(b"20".to_vec())],
    ]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn sql_execute_binds_derived_dml_arguments_without_wire_oid_descriptors() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("PREPARE insert_doc AS INSERT INTO docs (_id,v) VALUES ($1,$2)").await), b"CZ");
    assert_eq!(tags(&client.query("EXECUTE insert_doc(1,42)").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT _id,v FROM docs").await), vec![vec![Some(b"1".to_vec()), Some(b"42".to_vec())]]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn unprepared_controls_consume_actual_arguments_independently_of_description_width() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("zone", "SET TIME ZONE 'UTC'", &[25]).await;
    client.bind("zone", "zone").await; client.execute("zone", 0).await; client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12SCZ");
    client.parse("show", "SHOW TIME ZONE", &[]).await;
    let mut bind = cstring("show"); bind.extend_from_slice(&cstring("show"));
    bind.extend_from_slice(&0u16.to_be_bytes()); bind.extend_from_slice(&1u16.to_be_bytes()); bind.extend_from_slice(&(-1i32).to_be_bytes()); bind.extend_from_slice(&0u16.to_be_bytes());
    client.send(b'B', &bind).await; client.execute("show", 0).await; client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DCZ");
    assert_eq!(rows(&frames), vec![vec![Some(b"UTC".to_vec())]]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn control_bind_distinguishes_an_omitted_oid_from_oid_zero() {
    use rtdb_auth::{Method, MethodRule, PolicyGrant};

    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    let authentication = AuthConfig::UserList {
        users: Default::default(),
        rules: vec![MethodRule::any(Method::Trust)],
        grants: [("rtdb".into(), [("rtdb".into(), PolicyGrant::rights(rights))].into())].into(),
    };
    let running = Running::start_with(ServerConfig::default(), authentication).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (1)").await), b"CZ");
    let response = client.query("SHOW await_token").await;
    assert_eq!(tags(&response), b"TDCZ");
    let await_token = rows(&response)[0][0].clone().unwrap();

    for (sql, value, describes_parameters, completion, ready) in [
        ("BEGIN READ ONLY WITH (TIMEZONE = $1)", b"Europe/Paris".as_slice(), true, b"2CZ".as_slice(), b'T'),
        ("SET TIME ZONE $1", b"Europe/Paris".as_slice(), false, b"2SCZ".as_slice(), b'I'),
        ("SET AWAIT_TOKEN = $1", await_token.as_slice(), false, b"2CZ".as_slice(), b'I'),
    ] {
        let mut bind = b"\0control\0\0\0\0\x01".to_vec();
        bind.extend_from_slice(&(value.len() as i32).to_be_bytes());
        bind.extend_from_slice(value);
        bind.extend_from_slice(&[0; 2]);

        client.parse("control", sql, &[]).await;
        client.send(b'D', b"Scontrol\0").await;
        client.send(b'B', &bind).await;
        client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        let expected = if describes_parameters { b"1tnEZ".as_slice() } else { b"1nEZ".as_slice() };
        assert_eq!(tags(&frames), expected, "{sql}");
        if describes_parameters {
            assert_eq!(frames[1].1, b"\0\0");
        }
        let (state, message, detail) = error_fields(&frames[frames.len() - 2].1);
        assert_eq!(state, "XX000", "{sql}");
        assert!(message.is_empty(), "{sql}");
        assert_eq!(detail["code"], "rtdb.pgwire/unknown", "{sql}");
        assert_eq!(frames.last().unwrap().1, b"I", "{sql}");

        client.parse("control", sql, &[0]).await;
        client.send(b'D', b"Scontrol\0").await;
        client.send(b'B', &bind).await;
        client.execute("", 0).await;
        client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        let prefix = if describes_parameters { b"1tn".as_slice() } else { b"1n".as_slice() };
        assert_eq!(tags(&frames), [prefix, completion].concat(), "{sql}");
        if describes_parameters {
            assert_eq!(frames[1].1, b"\0\x01\0\0\0\x19");
        }
        assert_eq!(frames.last().unwrap().1, [ready], "{sql}");
        if ready == b'T' {
            assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
        }
    }

    drop(client);
    running.stop().await;
}

fn arrow_copy_bytes(file: bool, offset: i64) -> Vec<u8> {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    let batch = |id, value| RecordBatch::try_from_iter(vec![("_id", Arc::new(Int64Array::from(vec![id])) as ArrayRef), ("n", Arc::new(Int64Array::from(vec![value])) as ArrayRef)]).unwrap();
    let first = batch(1 + offset, 10); let second = batch(2 + offset, 20); let mut bytes = Vec::new();
    if file { let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, first.schema().as_ref()).unwrap(); writer.write(&first).unwrap(); writer.write(&second).unwrap(); writer.finish().unwrap(); }
    else { let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, first.schema().as_ref()).unwrap(); writer.write(&first).unwrap(); writer.write(&second).unwrap(); writer.finish().unwrap(); }
    bytes
}

#[tokio::test]
async fn arrow_copy_reads_unsigned_values_as_signed_and_refuses_those_above_the_signed_range() {
    use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let batch = |value: u64| RecordBatch::try_from_iter(vec![("_id", Arc::new(UInt64Array::from(vec![7])) as ArrayRef), ("v", Arc::new(UInt64Array::from(vec![value])) as ArrayRef)]).unwrap();
    for (table, file) in [("unsigned_stream", false), ("unsigned_file", true)] {
        for (value, answer) in [(1 << 63, &b"EZ"[..]), (i64::MAX as u64, &b"CZ"[..])] {
            let batch = batch(value);
            let bytes = if file { rtdb_format::ipc::write_file(batch.schema().as_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() } else { rtdb_format::ipc::write_stream(batch.schema().as_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() };
            client.send(b'Q', &cstring(&format!("COPY {table} FROM STDIN WITH (FORMAT '{}')", if file { "arrow-file" } else { "arrow-stream" }))).await;
            assert_eq!(client.receive().await.0, b'G');
            client.send(b'd', &bytes).await; client.send(b'c', &[]).await;
            let end = client.through(b'Z').await;
            assert_eq!(tags(&end), answer);
            if value > i64::MAX as u64 { assert_eq!(error_fields(&end[0].1).0, "22003"); }
        }
        let frames = client.query(&format!("SELECT _id,v FROM {table}")).await;
        assert_eq!(rows(&frames), vec![vec![Some(b"7".to_vec()), Some(i64::MAX.to_string().into_bytes())]]);
    }
    drop(client); running.stop().await;
}

#[tokio::test]
async fn arrow_copy_batches_autocommit_separately_and_share_an_explicit_transaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (table, file) in [("stream_docs", false), ("file_docs", true)] {
        client.send(b'Q', &cstring(&format!("COPY {table} FROM STDIN WITH (FORMAT '{}')", if file { "arrow-file" } else { "arrow-stream" }))).await;
        assert_eq!(client.receive().await, (b'G', vec![1, 0, 1, 0, 1]));
        for chunk in arrow_copy_bytes(file, 0).chunks(11) { client.send(b'd', chunk).await; }
        client.send(b'c', &[]).await; let copied = client.through(b'Z').await;
        assert_eq!(tags(&copied), b"CZ"); assert_eq!(copied[0].1, b"COPY 2\0");
        let frames = client.query(&format!("SELECT n FROM {table} ORDER BY _id")).await;
        assert_eq!(rows(&frames), vec![vec![Some(b"10".to_vec())], vec![Some(b"20".to_vec())]]);
        let times = rows(&client.query(&format!("SELECT _valid_from FROM {table} ORDER BY _id")).await);
        assert_ne!(times[0], times[1]);
    }
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    client.send(b'Q', &cstring("COPY stream_docs FROM STDIN WITH (FORMAT 'arrow-stream')")).await; assert_eq!(client.receive().await.0, b'G');
    client.send(b'd', &arrow_copy_bytes(false, 2)).await; client.send(b'c', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"CZ"); assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
    let frames = client.query("SELECT n FROM stream_docs ORDER BY _id").await; assert_eq!(tags(&frames), b"TDDCZ"); assert_eq!(rows(&frames).len(), 2);
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    client.send(b'Q', &cstring("COPY stream_docs FROM STDIN WITH (FORMAT 'arrow-stream')")).await;
    assert_eq!(client.receive().await.0, b'G');
    client.send(b'd', &arrow_copy_bytes(false, 2)).await;
    client.send(b'c', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"CZ");
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    let times = rows(&client.query("SELECT _valid_from FROM stream_docs ORDER BY _id").await);
    assert_eq!(times.len(), 4);
    assert_eq!(times[2], times[3]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn arrow_stream_copy_preflights_the_tail_before_any_commit_and_keeps_decode_errors_in_batch_order() {
    use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};

    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (table, payload) in [
        ("docs", vec![]),
        ("retained_docs", vec![7; 8192]),
        ("spooled_docs", vec![7; 128 * 1024]),
    ] {
        assert_eq!(tags(&client.query(&format!("INSERT INTO {table} (_id) VALUES (0)")).await), b"CZ");
        let batch = |id| RecordBatch::try_from_iter([
            ("_id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            ("payload", Arc::new(BinaryArray::from(vec![Some(payload.as_slice())])) as ArrayRef),
        ]).unwrap();
        let first = batch(1i64);
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), first.schema_ref()).unwrap();
        writer.write(&first).unwrap();
        let mut bytes = std::mem::take(writer.get_mut());
        writer.write(&batch(2)).unwrap();
        let mut last = writer.into_inner().unwrap();
        let length = i32::from_le_bytes(last[4..8].try_into().unwrap()) as usize;
        let message = arrow_ipc::root_as_message(&last[8..8 + length]).unwrap();
        let node = message.header_as_record_batch().unwrap().nodes().unwrap().get(0);
        let null_count = node.0.as_ptr() as usize - last.as_ptr() as usize + 8;
        last[null_count..null_count + 8].copy_from_slice(&(-2i64).to_le_bytes());
        assert_eq!(last[last.len() - 8..], [255, 255, 255, 255, 0, 0, 0, 0]);
        bytes.extend_from_slice(&last);

        for (input, message, count) in [
            (&bytes[..bytes.len() - 9], "IPC body exceeds file", 1),
            (bytes.as_slice(), "Arrow null count is below the unknown-count sentinel", 2),
        ] {
            client.send(b'Q', &cstring(&format!("COPY {table} FROM STDIN WITH (FORMAT 'arrow-stream')"))).await;
            assert_eq!(client.receive().await.0, b'G');
            for chunk in input.chunks(127) { client.send(b'd', chunk).await; }
            client.send(b'c', &[]).await;
            let result = client.through(b'Z').await;
            assert_eq!(tags(&result), b"EZ");
            assert!(String::from_utf8_lossy(&result[0].1).contains(message));
            assert_eq!(rows(&client.query(&format!("SELECT _id FROM {table} ORDER BY _id")).await),
                (0..count).map(|id| vec![Some(id.to_string().into_bytes())]).collect::<Vec<_>>());
        }
    }
    drop(client);
    running.stop().await;
}

fn arrow_copy_string_pages(file: bool, second: &str) -> Vec<u8> {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

    let batch = |id, text| RecordBatch::try_from_iter([
        ("_id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
        ("text", Arc::new(StringArray::from(vec![text])) as ArrayRef),
    ]).unwrap();
    let first = batch(1i64, "first");
    let last = batch(2i64, second);
    if file {
        let mut writer = arrow_ipc::writer::FileWriter::try_new(Vec::new(), first.schema_ref()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&last).unwrap();
        writer.into_inner().unwrap()
    } else {
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), first.schema_ref()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&last).unwrap();
        writer.into_inner().unwrap()
    }
}

async fn start_arrow_copy(client: &mut Client, table: &str, format: &str) {
    client.send(b'Q', &cstring(&format!("COPY {table} FROM STDIN WITH (FORMAT '{format}')"))).await;
    assert_eq!(client.receive().await.0, b'G');
}

async fn finish_arrow_copy(client: &mut Client, bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    for chunk in bytes.chunks(32 * 1024) { client.send(b'd', chunk).await; }
    client.send(b'c', &[]).await;
    client.through(b'Z').await
}

#[tokio::test]
async fn arrow_copy_reserves_before_submission_and_before_footer_agreement() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let payload = "x".repeat(512 * 1024);
    let stream = arrow_copy_string_pages(false, &payload);
    let mut file = arrow_copy_string_pages(true, &payload);
    let footer_end = file.len() - 10;
    let footer_len = i32::from_le_bytes(file[footer_end..footer_end + 4].try_into().unwrap()) as usize;
    let footer = arrow_ipc::root_as_footer(&file[footer_end - footer_len..footer_end]).unwrap();
    let block = footer.recordBatches().unwrap().get(1);
    let length_offset = block.0.as_ptr() as usize - file.as_ptr() as usize + 16;
    let short = (block.bodyLength() - 1).to_le_bytes();
    file[length_offset..length_offset + 8].copy_from_slice(&short);

    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (0)").await), b"CZ");
    let applied = running.copy_applied_version().await;
    for (format, bytes, low_credit, expected) in [
        ("arrow-stream", stream.as_slice(), true, "53000"),
        ("arrow-file", file.as_slice(), true, "53000"),
        ("arrow-file", file.as_slice(), false, "Arrow block and message body lengths differ"),
        ("arrow-stream", &stream[..stream.len() - 9], false, "IPC body exceeds file"),
    ] {
        start_arrow_copy(&mut client, "docs", format).await;
        let memory = running.node.memory();
        let held = low_credit.then(|| memory.reserve(memory.limit_bytes() - memory.used_bytes() - (1 << 20)).unwrap());
        let reply = finish_arrow_copy(&mut client, bytes).await;
        drop(held);

        assert_eq!(tags(&reply), b"EZ");
        let (state, message, _) = error_fields(&reply[0].1);
        if low_credit { assert_eq!(state, expected, "{format}: {message}"); }
        else { assert_eq!(message, expected, "{format}: {state}"); }
        assert_eq!(running.copy_applied_version().await, applied);
        assert_eq!(rows(&client.query("SELECT _id FROM docs ORDER BY _id").await), [vec![Some(b"0".to_vec())]]);
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn arrow_copy_bad_second_utf8_keeps_autocommit_prefix_and_fails_explicit_transaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let payload = "second".repeat(64 * 1024);
    let mut bytes = arrow_copy_string_pages(false, &payload);
    let offset = bytes.windows(b"secondsecond".len()).position(|value| value == b"secondsecond").unwrap();
    bytes[offset] = 0xff;

    start_arrow_copy(&mut client, "autocommit_docs", "arrow-stream").await;
    let reply = finish_arrow_copy(&mut client, &bytes).await;
    assert_eq!(tags(&reply), b"EZ");
    let (state, message, _) = error_fields(&reply[0].1);
    assert_eq!(state, "40003");
    assert!(message.contains("committed rows of the batches before: 1)"), "{message}");
    assert_eq!(reply[1].1, b"I");
    assert_eq!(rows(&client.query("SELECT _id FROM autocommit_docs ORDER BY _id").await), [vec![Some(b"1".to_vec())]]);

    assert_eq!(tags(&client.query("INSERT INTO explicit_docs (_id) VALUES (0)").await), b"CZ");
    let applied = running.copy_applied_version().await;
    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    assert_eq!(tags(&client.query("INSERT INTO explicit_docs (_id) VALUES (3)").await), b"CZ");
    start_arrow_copy(&mut client, "explicit_docs", "arrow-stream").await;
    let reply = finish_arrow_copy(&mut client, &bytes).await;
    assert_eq!(tags(&reply), b"EZ");
    assert_eq!(reply[1].1, b"E");
    assert_eq!(tags(&client.query("INSERT INTO explicit_docs (_id) VALUES (4)").await), b"EZ");
    let commit = client.query("COMMIT").await;
    assert_eq!(tags(&commit), b"CZ");
    assert_eq!(commit[0].1, b"ROLLBACK\0");
    assert_eq!(commit[1].1, b"I");
    assert_eq!(running.copy_applied_version().await, applied);
    assert_eq!(rows(&client.query("SELECT _id FROM explicit_docs ORDER BY _id").await), [vec![Some(b"0".to_vec())]]);

    drop(client);
    running.stop().await;
}

#[derive(Debug)]
struct PinnedCertificate(rustls::pki_types::CertificateDer<'static>);
impl rustls::client::danger::ServerCertVerifier for PinnedCertificate {
    fn verify_server_cert(&self, certificate: &rustls::pki_types::CertificateDer<'_>, _: &[rustls::pki_types::CertificateDer<'_>], _: &rustls::pki_types::ServerName<'_>, _: &[u8], _: rustls::pki_types::UnixTime) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if certificate.as_ref() != self.0.as_ref() { return Err(rustls::Error::General("Unexpected certificate".into())); }
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, message: &[u8], certificate: &rustls::pki_types::CertificateDer<'_>, signature: &rustls::DigitallySignedStruct) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, certificate, signature, &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, message: &[u8], certificate: &rustls::pki_types::CertificateDer<'_>, signature: &rustls::DigitallySignedStruct) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, certificate, signature, &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> { rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms.supported_schemes() }
}

fn tls_for_wire() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
    use rustls::pki_types::{PrivateKeyDer, pem::PemObject};
    let certificate = CertificateDer::from_pem_slice(include_bytes!("wire_fixtures/xtdb.example.com.crt")).unwrap();
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("wire_fixtures/xtdb.example.com.key")).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions().unwrap()
        .with_no_client_auth().with_single_cert(vec![certificate.clone()], key).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions().unwrap()
        .dangerous().with_custom_certificate_verifier(Arc::new(PinnedCertificate(certificate)))
        .with_no_client_auth();
    (Arc::new(server), Arc::new(client))
}

async fn direct_tls(server: &Served, client: Arc<rustls::ClientConfig>) -> rtdb_net::NetStream {
    use rustls::pki_types::ServerName;
    let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
    let timeout = Duration::from_secs(5);
    let socket = rtdb_net::Network::dial(&network, server.address(), timeout).await.unwrap();
    socket.secure_client(ServerName::try_from("xtdb.example.com").unwrap(), client, timeout).await.unwrap()
}

async fn start_catalog_wire() -> (Running, Client<rtdb_net::NetStream>) {
    let (tls, client) = tls_for_wire();
    let running = Running::start_behind_tls(ServerConfig::default(), tls, fixtures::authz::catalog_authentication(), None).await;
    let socket = direct_tls(&running.server, client).await;
    let client = Client::startup_on(socket, "rtdb", "rtdb", Some(fixtures::authz::CATALOG_PASSWORD), None)
        .await.unwrap_or_else(|error| panic!("Catalog startup failed: {}", String::from_utf8_lossy(&error)));
    (running, client)
}

#[tokio::test]
async fn pgwire_authenticates_and_queries_behind_a_direct_tls_front() {
    let (tls, client) = tls_for_wire();
    let running = Running::start_behind_tls(ServerConfig::default(), tls, AuthConfig::InsecureLocalRoot, None).await;
    let mut socket = direct_tls(&running.server, client).await;
    let mut startup = 196608i32.to_be_bytes().to_vec(); startup.extend_from_slice(b"user\0rtdb\0database\0rtdb\0\0");
    socket.write_i32(startup.len() as i32 + 4).await.unwrap(); socket.write_all(&startup).await.unwrap();
    async fn receive<S: tokio::io::AsyncRead + Unpin>(socket: &mut S) -> (u8, Vec<u8>) { let tag = socket.read_u8().await.unwrap(); let length = socket.read_i32().await.unwrap(); let mut bytes = vec![0; (length - 4) as usize]; socket.read_exact(&mut bytes).await.unwrap(); (tag, bytes) }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop { let frame = receive(&mut socket).await; assert_ne!(frame.0, b'E'); if frame.0 == b'Z' { break; } }
        let query = cstring("SELECT 42 AS n"); socket.write_u8(b'Q').await.unwrap(); socket.write_i32(query.len() as i32 + 4).await.unwrap(); socket.write_all(&query).await.unwrap(); socket.flush().await.unwrap();
        let mut frames = Vec::new(); loop { let frame = receive(&mut socket).await; let ready = frame.0 == b'Z'; frames.push(frame); if ready { break; } }
        assert_eq!(tags(&frames), b"TDCZ"); assert_eq!(rows(&frames), vec![vec![Some(b"42".to_vec())]]);
    }).await.unwrap();
    drop(socket); running.stop().await;
}

#[tokio::test]
async fn simple_batch_lexical_failure_precedes_session_effects_and_recovers() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET application_name = 'before'").await), b"SCZ");
    let frames = client.query("SET application_name = 'changed'; SELECT @").await;
    assert_eq!(tags(&frames), b"EZ");
    assert_eq!(frames[1].1, b"I");
    let fields = frames[0].1.split(|&byte| byte == 0).filter_map(|field| field.split_first()).collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(std::str::from_utf8(fields[&b'M']).unwrap(), "Invalid character in SQL source");
    let detail: serde_json::Value = serde_json::from_slice(fields[&b'D']).unwrap();
    assert_eq!(detail["code"], "rtdb.sql/sql-error");
    let unchanged = client.query("SHOW application_name").await;
    assert_eq!(tags(&unchanged), b"TDCZ");
    assert_eq!(rows(&unchanged), vec![vec![Some(b"before".to_vec())]]);
    let recovered = client.query("SELECT 42 AS answer").await;
    assert_eq!(tags(&recovered), b"TDCZ");
    assert_eq!(rows(&recovered), vec![vec![Some(b"42".to_vec())]]);
    assert_eq!(recovered.last().unwrap().1, b"I");
    drop(client); running.stop().await;
}

#[tokio::test]
async fn simple_comments_and_separators_keep_protocol_shapes() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let empty = client.query(" -- idle\n -- still idle ; ;").await;
    assert_eq!(tags(&empty), b"IZ");
    assert!(empty[0].1.is_empty());
    assert_eq!(empty[1].1, b"I");
    let block = client.query(" -- idle\n /* ; */ ; ;").await;
    assert_eq!(tags(&block), b"EZ");
    assert_eq!(block[1].1, b"I");
    let semicolon = client.query("; SELECT 42; ;").await;
    assert_eq!(semicolon, vec![(b'n', vec![]), (b'C', b" 0\0".to_vec()), (b'Z', b"I".to_vec())]);
    drop(client); running.stop().await;
}

#[tokio::test]
async fn simple_batch_rejects_sql_grammar_before_session_effects() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for sql in [
        "SET TIME ZONE 'America/New_York'; SELEC 7",
        "SET TIME ZONE 'America/New_York'; BEGIN READ ONLY, CLOCK_TIME = )",
        "SET TIME ZONE 'America/New_York'; PREPARE p AS PREPARE q AS SELEC 7",
        "SET TIME ZONE 'America/New_York'; PREPARE SELECT AS SELECT 7",
        "SET TIME ZONE 'America/New_York'; PREPARE p AS PREPARE SELECT AS SELECT 7",
        "SET TIME ZONE 'America/New_York';; SELECT 7",
        "SET TIME ZONE 'America/New_York'; XTQL $$($$; SELEC 7",
    ] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"EZ", "{sql}");
        assert_eq!(frames[1].1, b"I");
        assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"UTC".to_vec())]]);
    }
    for sql in ["SELECT 1;;", "SELECT 1; /* tail */"] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"TDCZ", "{sql}");
        assert_eq!(rows(&frames), [vec![Some(b"1".to_vec())]]);
    }
    for sql in ["SELECT 1;;;", "SELECT 1;; /* tail */"] {
        assert_eq!(tags(&client.query(sql).await), b"EZ", "{sql}");
    }
    running.stop().await;
}

#[tokio::test]
async fn simple_batch_binds_each_statement_and_continues_after_reached_errors() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for source in [
        "SET TIME ZONE 'America/New_York'; XTQL $$($$; SELECT 7",
        "SET TIME ZONE 'America/New_York'; PREPARE p AS SELECT unknown_combo(); SELECT 7",
    ] {
        let frames = client.query(source).await;
        assert_eq!(tags(&frames), b"SCETDCSZ", "{source}");
        assert_eq!(rows(&frames), [vec![Some(b"7".to_vec())]]);
        assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"UTC".to_vec())]]);
    }
    let frames = client.query("PREPARE first_query AS SELECT 7; EXECUTE first_query;").await;
    assert_eq!(tags(&frames), b"CTDCZ");
    assert_eq!(rows(&frames), [vec![Some(b"7".to_vec())]]);
    for name in ["\"BEGIN\"", "ordinary_name"] {
        let frames = client.query(&format!("PREPARE {name} AS SELECT 5; EXECUTE {name};")).await;
        assert_eq!(tags(&frames), b"CTDCZ", "{name}");
        assert_eq!(rows(&frames), [vec![Some(b"5".to_vec())]]);
    }
    let frames = client.query("PREPARE outer_q AS PREPARE inner_q AS SELECT 5; EXECUTE outer_q;").await;
    assert_eq!(tags(&frames), b"CEZ");
    let message = frames[1].1.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(b"M"));
    assert_eq!(message, Some(b"EXECUTE only supports a prepared query or DML statement".as_slice()));
    running.stop().await;
}

#[tokio::test]
async fn window_callable_refusal_reaches_simple_batch_and_extended_prepare_at_their_existing_phases() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let sql = "SELECT RANK() OVER (ORDER BY missing)";

    let syntax_failure = client.query("SELECT 'é' AS prefix; SELEC 7").await;
    assert_eq!(tags(&syntax_failure), b"EZ");
    assert_eq!(syntax_failure[1].1, b"I");

    let simple = client.query(&format!("SELECT 'é' AS prefix; {sql}; SELECT 7 AS suffix")).await;
    assert_eq!(tags(&simple), b"TDCETDCZ");
    assert_eq!(simple[7].1, b"I");
    assert_eq!(rows(&simple), [vec![Some("é".as_bytes().to_vec())], vec![Some(b"7".to_vec())]]);
    let (state, message, detail) = error_fields(&simple[3].1);
    assert_eq!(state, "0A000");
    assert_eq!(message, "Window function rank");
    assert_eq!(detail["code"], "rtdb.sql/sql-unsupported");

    for source in [sql.to_owned(), format!("COPY ({sql}) TO STDOUT WITH (FORMAT 'arrow-stream')")] {
        client.parse("window", &source, &[]).await;
        client.send(b'S', &[]).await;
        let extended = client.through(b'Z').await;
        assert_eq!(tags(&extended), b"EZ", "{source}");
        assert_eq!(extended[1].1, b"I");
        assert_eq!(error_fields(&extended[0].1), (state.clone(), message.clone(), detail.clone()), "{source}");
    }

    client.parse("window", &format!("PREPARE win AS {sql}"), &[]).await;
    client.bind("", "window").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let prepared = client.through(b'Z').await;
    assert_eq!(tags(&prepared), b"12EZ");
    assert_eq!(prepared[3].1, b"I");
    assert_eq!(error_fields(&prepared[2].1), (state, message, detail));

    let sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY id + 1) AS rn FROM (VALUES (2), (1)) AS t(id) ORDER BY rn";
    client.parse("window_rows", sql, &[]).await;
    let mut describe = vec![b'S'];
    describe.extend_from_slice(&cstring("window_rows"));
    client.send(b'D', &describe).await;
    client.bind("", "window_rows").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"1tT2DDCZ");
    assert_eq!(frames[1].1, [0, 0]);
    let mut description = 2u16.to_be_bytes().to_vec();
    for field in ["id", "rn"] {
        description.extend(cstring(field));
        description.extend(0u32.to_be_bytes());
        description.extend(0i16.to_be_bytes());
        description.extend(20u32.to_be_bytes());
        description.extend(8i16.to_be_bytes());
        description.extend((-1i32).to_be_bytes());
        description.extend(0i16.to_be_bytes());
    }
    assert_eq!(frames[2].1, description);
    assert_eq!(rows(&frames), [vec![Some(b"1".to_vec()); 2], vec![Some(b"2".to_vec()); 2]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn whole_simple_markers_bypass_tokenization_and_preserve_transaction_status() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET application_name = 'before'").await), b"SCZ");

    let empty = client.query("\u{1c}\u{2003}-- idle\r -- end").await;
    assert_eq!(empty, vec![(b'I', vec![]), (b'Z', b"I".to_vec())]);
    let semicolon = client.query("\u{1c} ; SET application_name = 'changed'; SELECT @").await;
    assert_eq!(semicolon, vec![(b'n', vec![]), (b'C', b" 0\0".to_vec()), (b'Z', b"I".to_vec())]);
    assert_eq!(rows(&client.query("SHOW application_name").await), vec![vec![Some(b"before".to_vec())]]);

    let begun = client.query("BEGIN").await;
    assert_eq!(tags(&begun), b"CZ");
    assert_eq!(begun[1].1, b"T");
    let semicolon = client.query(";;").await;
    assert_eq!(semicolon, vec![(b'n', vec![]), (b'C', b" 0\0".to_vec()), (b'Z', b"T".to_vec())]);
    let failed = client.query("BEGIN").await;
    assert_eq!(tags(&failed), b"EZ");
    assert_eq!(failed[1].1, b"E");
    let semicolon = client.query("; SELECT @").await;
    assert_eq!(semicolon, vec![(b'n', vec![]), (b'C', b" 0\0".to_vec()), (b'Z', b"E".to_vec())]);
    let empty = client.query(";\u{b}\u{2028}").await;
    assert_eq!(empty, vec![(b'I', vec![]), (b'Z', b"E".to_vec())]);
    let rolled_back = client.query("ROLLBACK").await;
    assert_eq!(tags(&rolled_back), b"CZ");
    assert_eq!(rolled_back[1].1, b"I");
    drop(client); running.stop().await;
}

#[tokio::test]
async fn namespace_catalog_uses_the_authored_projection() {
    let (running, mut client) = start_catalog_wire().await;
    let duplicate = "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass ORDER BY nspname";
    let query = duplicate.replace("n.oid,n.*", "n.oid,n.nspname,n.nspowner,n.nspacl");
    let single = client.query(duplicate).await;
    assert_eq!(tags(&single), b"EZ");
    assert_eq!(error_fields(&single[0].1).1, "Duplicate column projection: oid");
    let normalized = format!("\u{1c}\u{2003}{query};\t\r\n");
    for source in [query.as_str(), normalized.as_str()] {
        let frames = client.query(source).await;
        assert_eq!(tags(&frames), b"TDDDDDCZ");
        let (count, mut fields) = frames[0].1.split_at(2);
        assert_eq!(count, &5u16.to_be_bytes());
        for name in ["oid", "nspname", "nspowner", "nspacl", "description"] {
            let end = fields.iter().position(|&byte| byte == 0).unwrap();
            assert_eq!(&fields[..end], name.as_bytes());
            fields = &fields[end + 19..];
        }
        assert!(fields.is_empty());
        let rows = rows(&frames);
        for (row, name) in rows.iter().zip(["information_schema", "pg_catalog", "public", "rtdb", "xt"]) {
            assert_eq!(row.len(), 5);
            assert_eq!(row[1].as_deref(), Some(name.as_bytes()));
            assert!(row[3].is_none() && row[4].is_none());
        }
        assert_eq!(frames[6].1, b"SELECT 5\0");
        assert_eq!(frames[7].1, b"I");
    }

    let frames = client.query(&format!("SELECT 42 AS answer; {duplicate}")).await;
    assert_eq!(tags(&frames), b"TDCEZ");
    assert_eq!(rows(&frames), vec![vec![Some(b"42".to_vec())]]);
    let message = frames[3].1.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(b"M"));
    assert_eq!(message, Some(b"Duplicate column projection: oid".as_slice()));
    assert_eq!(frames[4].1, b"I");
    drop(client); running.stop().await;
}

#[tokio::test]
async fn extended_namespace_preserves_registration_after_an_invalid_projection() {
    let (running, mut client) = start_catalog_wire().await;
    let duplicate = "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass ORDER BY nspname";
    let query = duplicate.replace("n.oid,n.*", "n.oid,n.nspname,n.nspowner,n.nspacl");
    let describe = b"Snamespace\0";
    client.parse("namespace", &query, &[]).await;
    client.send(b'D', describe).await;
    client.send(b'S', &[]).await;
    let prepared = client.through(b'Z').await;
    assert_eq!(tags(&prepared), b"1tTZ");
    assert_eq!(prepared[1].1, b"\0\0");
    assert_eq!(prepared[3].1, b"I");
    let (count, mut fields) = prepared[2].1.split_at(2);
    assert_eq!(count, &5u16.to_be_bytes());
    for name in ["oid", "nspname", "nspowner", "nspacl", "description"] {
        let end = fields.iter().position(|&byte| byte == 0).unwrap();
        assert_eq!(&fields[..end], name.as_bytes());
        fields = &fields[end + 19..];
    }
    assert!(fields.is_empty());

    client.parse("namespace", duplicate, &[]).await;
    client.send(b'S', &[]).await;
    let rejected = client.through(b'Z').await;
    assert_eq!(tags(&rejected), b"EZ");
    let message = rejected[0].1.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(b"M"));
    assert_eq!(message, Some(b"Duplicate column projection: oid".as_slice()));
    assert_eq!(rejected[1].1, b"I");

    client.send(b'D', describe).await;
    client.send(b'S', &[]).await;
    let retained = client.through(b'Z').await;
    assert_eq!(retained.as_slice(), &prepared[1..]);
    drop(client);
    running.stop().await;
}


#[tokio::test]
async fn later_keyword_text_in_a_simple_batch_reaches_ordinary_table_binding() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let frames = client.query("SELECT 42 AS answer; SELECT string_agg(word, ',') FROM pg_catalog.pg_get_keywords()").await;
    assert_eq!(tags(&frames), b"TDCEZ");
    assert_eq!(rows(&frames), vec![vec![Some(b"42".to_vec())]]);
    let fields = frames[3].1.split(|&byte| byte == 0).filter_map(|field| field.split_first()).collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(fields[&b'M'], b"Unknown function: pg_get_keywords");
    let detail: serde_json::Value = serde_json::from_slice(fields[&b'D']).unwrap();
    assert_eq!(detail["code"], "rtdb.sql/sql-error");
    assert_eq!(frames[4].1, b"I");
    drop(client); running.stop().await;
}


#[tokio::test]
async fn simple_batch_grammar_errors_preserve_transactions_and_reached_errors_fail_them() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let source = "-- début\r\nSELEC 42 /* tail */ ;  ";

    let idle = client.query(source).await;
    assert_eq!(tags(&idle), b"EZ");
    assert_eq!(idle[1].1, b"I");
    let (state, message, detail) = error_fields(&idle[0].1);
    assert_eq!(state, "08P01");
    assert_statement_token(&message, &detail, source, "SELEC");

    let begun = client.query("BEGIN").await;
    assert_eq!(tags(&begun), b"CZ");
    assert_eq!(begun[1].1, b"T");
    let malformed = client.query(source).await;
    assert_eq!(tags(&malformed), b"EZ");
    assert_eq!(malformed[0], idle[0]);
    assert_eq!(malformed[1].1, b"T");
    let valid = client.query("SELECT 42").await;
    assert_eq!(tags(&valid), b"TDCZ");
    assert_eq!(rows(&valid), [vec![Some(b"42".to_vec())]]);
    assert_eq!(valid[3].1, b"T");
    assert_eq!(client.query("ROLLBACK").await.last().unwrap().1, b"I");

    let error_detail = |body: &[u8]| {
        let detail = body.split(|byte| *byte == 0).find_map(|field| field.strip_prefix(b"D")).unwrap();
        serde_json::from_slice::<serde_json::Value>(detail).unwrap()
    };
    for (sql, code) in [("XTQL $$[$$", "xtql/edn-reader"), ("SELECT $0", "rtdb.sql/sql-error")] {
        assert_eq!(client.query("BEGIN").await.last().unwrap().1, b"T");
        let failed = client.query(sql).await;
        assert_eq!(tags(&failed), b"EZ");
        assert_eq!(failed[1].1, b"E");
        assert_eq!(error_detail(&failed[0].1)["code"], code);
        let context = client.query("SELECT 42").await;
        assert_eq!(tags(&context), b"EZ");
        assert_eq!(context[1].1, b"E");
        assert_eq!(error_detail(&context[0].1)["code"], "rtdb.session/tx-failed");
        assert_eq!(client.query("ROLLBACK").await.last().unwrap().1, b"I");
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn single_range_grammar_error_keeps_an_extended_transaction_open_until_sync() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("scalar", "SELECT 42", &[]).await;
    client.bind("scalar", "scalar").await;
    client.execute("scalar", 0).await;
    client.send(b'H', &[]).await;
    let extended = client.through(b'C').await;
    assert_eq!(tags(&extended), b"12DC");
    assert_eq!(rows(&extended), [vec![Some(b"42".to_vec())]]);

    let malformed = client.query("SELEC 42").await;
    assert_eq!(tags(&malformed), b"EZ");
    assert_eq!(malformed[1].1, b"T");

    client.send(b'S', &[]).await;
    assert_eq!(client.through(b'Z').await, vec![(b'Z', b"I".to_vec())]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn simple_batch_reports_the_first_statement_grammar_error_after_lexing() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (source, marker, token_len, message_fragment) in [
        ("SELEC 7; SELECT 1 LIMIT ALL", "SELEC", 5, "expected SELECT"),
        ("SELECT 1 LIMIT ALL; SELEC 7", "ALL", 3, "LIMIT requires an unsigned integer or parameter"),
        ("SELEC 7; SELECT @", "@", 1, "Invalid character in SQL source"),
        ("SELECT 1;\n  INSERT INTO docs (_id) VALUES (1)\n  RETURNING CAST(a /* gap */ AS );\nSELECT 2", ");", 1, "identifier"),
        ("SELECT '🙂'; DELETE FROM docs RETURNING CAST(a AS ); UPDATE docs SET a 1", ");", 1, "identifier"),
    ] {
        let frames = client.query(source).await;
        assert_eq!(tags(&frames), b"EZ", "{source}");
        assert_eq!(frames[1].1, b"I");
        let (state, message, detail) = error_fields(&frames[0].1);
        assert_eq!(state, "08P01");
        assert!(message.contains(message_fragment), "{source}: {message}");
        assert_sql_span(&detail, source.find(marker).unwrap(), token_len);
    }
    drop(client);
    running.stop().await;
}


#[tokio::test]
async fn extended_parse_and_sql_prepare_children_use_ordinary_catalog_sql() {
    let (running, mut client) = start_catalog_wire().await;
    let keywords = "SELECT string_agg(word, ',') FROM pg_catalog.pg_get_keywords()";
    let namespace = "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass ORDER BY nspname";
    let cases = [
        (keywords, "rtdb.sql/sql-error", "Unknown function: pg_get_keywords"),
        (namespace, "rtdb.sql/sql-error", "Duplicate column projection: oid"),
    ];
    let assert_prepare_error = |frames: &[(u8, Vec<u8>)], expected_tags: &[u8], code: &str, message: &str| {
        assert_eq!(tags(frames), expected_tags);
        assert_eq!(frames.last().unwrap().1, b"I");
        let body = &frames[frames.len() - 2].1;
        let detail = body.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(b"D")).unwrap();
        let anomaly: serde_json::Value = serde_json::from_slice(detail).unwrap();
        assert_eq!(anomaly["code"], code);
        assert_eq!(anomaly["message"], message);
    };

    for (index, (probe, code, message)) in cases.into_iter().enumerate() {
        let direct = format!("probe_{index}");
        client.parse(&direct, probe, &[]).await;
        client.send(b'S', &[]).await;
        assert_prepare_error(&client.through(b'Z').await, b"EZ", code, message);

        let statement = format!("prepare_{index}");
        let portal = format!("direct_portal_{index}");
        client.parse(&statement, &format!("PREPARE child_{index} AS {probe}"), &[]).await;
        client.bind(&portal, &statement).await;
        client.execute(&portal, 0).await;
        client.send(b'S', &[]).await;
        assert_prepare_error(&client.through(b'Z').await, b"12EZ", code, message);

        let outer = format!("outer_{index}");
        let portal = format!("nested_portal_{index}");
        let prepared = client.query(&format!("PREPARE {outer} AS PREPARE inner_{index} AS {probe}")).await;
        assert_eq!(prepared, vec![(b'C', b"PREPARE\0".to_vec()), (b'Z', b"I".to_vec())]);
        client.bind(&portal, &outer).await;
        client.execute(&portal, 0).await;
        client.send(b'S', &[]).await;
        assert_prepare_error(&client.through(b'Z').await, b"2EZ", code, message);
    }
    drop(client);
    running.stop().await;
}

fn prepare_error_detail(frame: &(u8, Vec<u8>)) -> serde_json::Value {
    assert_eq!(frame.0, b'E');
    let detail = frame.1.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(b"D")).unwrap();
    serde_json::from_slice(detail).unwrap()
}

#[tokio::test]
async fn simple_query_reports_the_initial_unexpected_token_at_its_byte_span() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (sql, token) in [
        ("SELEC 1", "SELEC"),
        ("  -- comment\n extra SELECT 1 ;", "extra"),
    ] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"EZ");
        assert_eq!(frames[1].1, b"I");
        let (state, message, detail) = error_fields(&frames[0].1);
        assert_eq!(state, "08P01");
        assert_statement_token(&message, &detail, sql, token);
    }
    assert_eq!(rows(&client.query("SELECT 42::bigint AS answer").await), [vec![Some(b"42".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_control_errors_preserve_coordinates_and_the_registered_statement() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("zone", "SET TIME ZONE 'Europe/Paris'", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");

    let bounded = "SET TIME ZONE /* café */ 'UTC' TRAILING";
    let control_error = format!("-- début\r\n; ; {bounded}; ;");
    let lexical_error = "-- début\r\n; SET TIME ZONE 'UTC'; SELECT @; ;";
    let trailing = bounded.find("TRAILING").unwrap();
    let control_message = format!(
        "Errors parsing SQL statement:
  - Syntax error at byte {trailing}..{}: expected 'end of input', found 'TRAILING'",
        bounded.len(),
    );
    for (source, message, start, end) in [
        (control_error.as_str(), control_message.as_str(), trailing, bounded.len()),
        (lexical_error, "Invalid character in SQL source", lexical_error.find('@').unwrap(), lexical_error.find('@').unwrap() + 1),
    ] {
        client.parse("zone", source, &[]).await;
        client.bind("", "zone").await;
        client.send(b'S', &[]).await;
        let rejected = client.through(b'Z').await;
        assert_eq!(tags(&rejected), b"EZ");
        assert_eq!(rejected[1].1, b"I");
        let detail = prepare_error_detail(&rejected[0]);
        assert_eq!(detail["code"], "rtdb.sql/sql-error");
        assert_eq!(detail["message"], message);
        assert_eq!(detail["data"]["position"], serde_json::json!(start + 1));
        assert_eq!(detail["data"]["span"], serde_json::json!({"start": start, "end": end}));
    }

    client.bind("", "zone").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"2SCZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"Europe/Paris".to_vec())]]);

    client.parse("zone", "SET TIME ZONE 'UTC'", &[]).await;
    client.bind("", "zone").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"12SCZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"UTC".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn simple_query_and_extended_parse_reject_non_xtdb_control_forms() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET TIME ZONE 'Europe/Paris'").await), b"SCZ");

    client.parse("control", "SHOW TIME ZONE", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");

    for sql in [
        "BEGIN WORK",
        "COMMIT WORK",
        "ROLLBACK AND NO CHAIN",
        "BEGIN READ ONLY,",
        "SET TIME ZONE = 'UTC'",
        "SET LOCAL foo = 'bar'",
        "SHOW a b c",
    ] {
        let simple = client.query(sql).await;
        assert_eq!(tags(&simple), b"EZ", "{sql}");
        assert_eq!(error_fields(&simple[0].1).0, "08P01", "{sql}");
        assert_eq!(simple[1].1, b"I", "{sql}");

        client.parse("control", sql, &[]).await;
        client.bind("control", "control").await;
        client.send(b'S', &[]).await;
        let extended = client.through(b'Z').await;
        assert_eq!(tags(&extended), b"EZ", "{sql}");
        assert_eq!(error_fields(&extended[0].1).0, "08P01", "{sql}");
        assert_eq!(extended[1].1, b"I", "{sql}");
    }

    client.bind("control", "control").await;
    client.execute("control", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"2DCZ");
    assert_eq!(rows(&frames), [vec![Some(b"Europe/Paris".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn invalid_set_time_zone_leaves_the_session_usable_in_both_protocol_modes() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET TIME ZONE 'Europe/Paris'").await), b"SCZ");

    let sql = "SET TIME ZONE 'Mars/Olympus'";
    let simple = client.query(sql).await;
    assert_eq!(tags(&simple), b"EZ");
    let (state, message, detail) = error_fields(&simple[0].1);
    assert_eq!(state, "08P01");
    assert_eq!(message, "Unknown time-zone ID: Mars/Olympus");
    assert_eq!(detail["code"], rtdb_value::errors::INVALID_TIMEZONE.name);
    assert_eq!(simple[1].1, b"I");

    client.parse("bad_zone", sql, &[]).await;
    client.bind("bad_zone", "bad_zone").await;
    client.execute("bad_zone", 0).await;
    client.send(b'S', &[]).await;
    let extended = client.through(b'Z').await;
    assert_eq!(tags(&extended), b"12EZ");
    assert_eq!(error_fields(&extended[2].1), (state, message, detail));
    assert_eq!(extended[3].1, b"I");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"Europe/Paris".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_prepare_rejects_nested_grammar_before_acknowledgment_and_keeps_the_registration() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("retained", "SELECT 42 AS n", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");

    let source = "-- début\r\nPREPARE parent AS PREPARE child AS SELEC 7";
    let start = source.find("SELEC").unwrap();
    for in_transaction in [false, true] {
        if in_transaction {
            assert_eq!(client.query("BEGIN READ WRITE").await.last().unwrap().1, b"T");
        }
        client.parse("retained", source, &[]).await;
        client.bind("skipped", "retained").await;
        client.send(b'S', &[]).await;
        let rejected = client.through(b'Z').await;
        assert_eq!(tags(&rejected), b"EZ");
        assert_eq!(rejected[1].1, if in_transaction { b"E" } else { b"I" });
        let error = prepare_error_detail(&rejected[0]);
        assert_eq!(error["code"], "rtdb.sql/sql-error");
        assert!(error["message"].as_str().unwrap().contains("SELEC"));
        assert_eq!(error["data"]["position"], serde_json::json!(start + 1));
        assert_eq!(error["data"]["span"], serde_json::json!({"start": start, "end": start + 5}));
        if in_transaction {
            assert_eq!(client.query("ROLLBACK").await.last().unwrap().1, b"I");
        }
        client.bind("", "retained").await;
        client.execute("", 0).await;
        client.send(b'S', &[]).await;
        let retained = client.through(b'Z').await;
        assert_eq!(tags(&retained), b"2DCZ");
        assert_eq!(rows(&retained), [vec![Some(b"42".to_vec())]]);
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_prepare_reports_a_reached_leaf_error_at_its_original_input_span() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let source = "-- début\r\nPREPARE parent AS PREPARE child AS\n  XTQL $$($$";
    client.parse("wire", source, &[23]).await;
    let mut describe = vec![b'S'];
    describe.extend_from_slice(&cstring("wire"));
    client.send(b'D', &describe).await;
    client.send(b'S', &[]).await;
    let parsed = client.through(b'Z').await;
    assert_eq!(tags(&parsed), b"1nZ");
    assert_eq!(parsed[2].1, b"I");

    client.bind("", "wire").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let outer = client.through(b'Z').await;
    assert_eq!(tags(&outer), b"2CZ");
    assert_eq!(outer[1].1, b"PREPARE\0");
    assert_eq!(outer[2].1, b"I");

    client.bind("", "parent").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let reached = client.through(b'Z').await;
    assert_eq!(tags(&reached), b"2EZ");
    assert_eq!(reached[2].1, b"I");
    let start = source.find("$$").unwrap();
    let error = prepare_error_detail(&reached[1]);
    assert_eq!(error["code"], "xtql/edn-reader");
    assert_eq!(error["data"]["position"], serde_json::json!(start + 1));
    assert_eq!(error["data"]["span"], serde_json::json!({"start": start, "end": start + "$$($$".len()}));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_prepare_portals_keep_their_body_across_name_replacement_and_repeated_execution() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (portal, sql) in [
        ("first", "PREPARE first_child AS SELECT 7 AS n"),
        ("second", "PREPARE second_child AS SELECT 9 AS n"),
    ] {
        client.parse("wire", sql, &[]).await;
        client.bind(portal, "wire").await;
        client.send(b'S', &[]).await;
        assert_eq!(tags(&client.through(b'Z').await), b"12Z");
    }
    for portal in ["first", "second", "first"] {
        client.execute(portal, 0).await;
    }
    client.send(b'S', &[]).await;
    let installed = client.through(b'Z').await;
    assert_eq!(tags(&installed), b"CCCZ");
    assert!(installed[..3].iter().all(|(_, body)| body == b"PREPARE\0"));
    for (sql, value) in [("EXECUTE first_child", b"7"), ("EXECUTE second_child", b"9")] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"TDCZ");
        assert_eq!(rows(&frames), [vec![Some(value.to_vec())]]);
    }

    client.parse("zone", "PREPARE zone_child AS SET TIME ZONE 'America/New_York'", &[]).await;
    client.bind("", "zone").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"12CZ");
    client.bind("", "zone_child").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"2SCZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"America/New_York".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_portal_that_read_before_a_transaction_shows_no_row_inside_it() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    for (name, sql) in [("read", "SELECT v FROM docs"), ("write", "INSERT INTO docs (_id, v) VALUES (2, 20)")] {
        client.parse(name, sql, &[]).await;
        client.bind(name, name).await;
        client.send(b'S', &[]).await;
        assert_eq!(tags(&client.through(b'Z').await), b"12Z");
    }
    assert_eq!(client.query("BEGIN READ WRITE").await.last().unwrap().1, b"T");
    client.execute("write", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"CZ", "a portal that has read nothing runs in the transaction");
    client.execute("read", 0).await;
    client.send(b'S', &[]).await;
    let refused = client.through(b'Z').await;
    assert_eq!(tags(&refused), b"EZ");
    assert_eq!(error_fields(&refused[0].1).1, "no such portal");
    assert_eq!(client.query("ROLLBACK").await.last().unwrap().1, b"I");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_rolled_back_setting_does_not_reach_the_next_user_of_the_connection() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("SET application_name = 'before'").await), b"SCZ");
    for (statement, end, answer) in [(None, "ROLLBACK", b"CSZ".as_slice()), (Some("SELECT * FROM never_written"), "COMMIT", b"ESZ".as_slice())] {
        client.query("BEGIN").await;
        assert_eq!(tags(&client.query("SET application_name = 'inside'").await), b"SCZ");
        assert_eq!(rows(&client.query("SHOW application_name").await), [vec![Some(b"inside".to_vec())]]);
        if let Some(statement) = statement { assert_eq!(client.query(statement).await.last().unwrap().1, b"E"); }
        let ended = client.query(end).await;
        assert_eq!(tags(&ended), answer, "{end}");
        let told = ended.iter().find(|frame| frame.0 == b'S').unwrap();
        assert_eq!(told.1, b"application_name\0before\0", "the client is told what stands");
        assert_eq!(rows(&client.query("SHOW application_name").await), [vec![Some(b"before".to_vec())]]);
    }
    client.query("BEGIN").await;
    client.query("SET application_name = 'inside'").await;
    assert_eq!(tags(&client.query("COMMIT").await), b"CZ");
    assert_eq!(rows(&client.query("SHOW application_name").await), [vec![Some(b"inside".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn what_a_pooler_sends_between_two_users_is_answered_and_gives_no_rights_away() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect_named(&running.server, None, Some("startup-app")).await;
    let own = String::from_utf8(rows(&client.query("SELECT CURRENT_USER AS name").await)[0][0].clone().unwrap()).unwrap();
    async fn shown(client: &mut Client, name: &str) -> Option<String> {
        rows(&client.query(&format!("SHOW {name}")).await)[0][0].clone().map(|value| String::from_utf8(value).unwrap())
    }
    let timeout = shown(&mut client, "statement_timeout").await;
    let zone = shown(&mut client, "timezone").await;
    for sql in [
        "RESET ROLE".to_owned(), "SET ROLE NONE".into(), "SET ROLE DEFAULT".into(), format!("SET ROLE \"{own}\""),
        "RESET SESSION AUTHORIZATION".into(), "SET SESSION AUTHORIZATION DEFAULT".into(), format!("SET SESSION AUTHORIZATION '{own}'"),
        format!("SET role = '{own}'"), "RESET ALL".into(), "DISCARD ALL".into(), "RESET ROLE; RESET ALL".into(),
    ] {
        for change in ["SET application_name = 'other'", "SET statement_timeout = '5s'", "SET TIME ZONE 'Asia/Tokyo'"] { client.query(change).await; }
        let simple = client.query(&sql).await;
        assert!(tags(&simple).contains(&b'C') && !tags(&simple).contains(&b'E'), "{sql}: {:?}", tags(&simple));
        if sql.contains("ALL") {
            assert_eq!(shown(&mut client, "statement_timeout").await, timeout, "{sql}");
            assert_eq!(shown(&mut client, "timezone").await, zone, "{sql}");
        }
        if sql.contains("RESET ALL") {
            assert_eq!(shown(&mut client, "application_name").await.as_deref(), Some("startup-app"), "{sql}");
            assert!(simple.iter().any(|(tag, body)| *tag == b'S' && body == b"application_name\0startup-app\0"), "{sql}");
        }
        if sql.contains(';') { continue; }
        client.parse("", &sql, &[]).await;
        client.bind("", "").await;
        client.execute("", 0).await;
        client.send(b'S', &[]).await;
        let extended = client.through(b'Z').await;
        assert!(tags(&extended).contains(&b'C') && !tags(&extended).contains(&b'E'), "{sql}: {:?}", tags(&extended));
    }
    for sql in ["SET ROLE somebody_else", "SET SESSION AUTHORIZATION somebody_else", "SET role = 'somebody_else'"] {
        let refused = client.query(sql).await;
        assert_eq!(tags(&refused), b"EZ", "{sql}");
        assert_eq!(error_fields(&refused[0].1).0, "0A000", "{sql}");
    }
    drop(client);
    running.stop().await;
}

/// What pools send to a connection that goes to another user, as they send it.
#[tokio::test]
async fn the_reset_query_of_each_pool_leaves_nothing_of_the_last_user() {
    const ASYNCPG: &str = "SELECT pg_advisory_unlock_all();\nCLOSE ALL;\nUNLISTEN *;\nRESET ALL;";
    const NPGSQL_KEEPS_STATEMENTS: &str = "SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;SELECT pg_advisory_unlock_all();DISCARD SEQUENCES;DISCARD TEMP";
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect_named(&running.server, None, Some("startup-app")).await;
    client.query("INSERT INTO docs (_id, v) VALUES (1, 10), (2, 20), (3, 30)").await;
    let timeout = rows(&client.query("SHOW statement_timeout").await);
    // A pool that finds an open transaction rolls it back first. pgbouncer, npgsql and pgx send DISCARD ALL, and SQLAlchemy
    // what its documentation proposes for a reset.
    let pools: [(&str, &[&str], &[&str]); 4] = [
        ("asyncpg", &[ASYNCPG], &["SELECT 1", "CLOSE CURSOR ALL", "UNLISTEN", "RESET"]),
        ("npgsql with prepared statements", &[NPGSQL_KEEPS_STATEMENTS], &["SET", "RESET", "CLOSE CURSOR ALL", "UNLISTEN", "SELECT 1", "DISCARD SEQUENCES", "DISCARD TEMP"]),
        ("pgbouncer, npgsql and pgx", &["DISCARD ALL"], &["DISCARD ALL"]),
        ("SQLAlchemy", &["CLOSE ALL", "RESET ALL", "DISCARD TEMP"], &["CLOSE CURSOR ALL", "RESET", "DISCARD TEMP"]),
    ];
    for (pool, resets, ended) in pools {
        client.query("SET statement_timeout = '5s'").await;
        client.query("BEGIN").await;
        client.query("SET statement_timeout = '7s'").await;
        assert_eq!(tags(&client.query("ROLLBACK").await).last(), Some(&b'Z'), "{pool}");
        let mut answered = Vec::new();
        for reset in resets {
            let answers = client.query(reset).await;
            assert!(!tags(&answers).contains(&b'E'), "{pool}: {:?}", tags(&answers));
            assert_eq!(answers.last().unwrap().1, b"I", "{pool}");
            answered.extend(answers.into_iter().filter(|frame| frame.0 == b'C').map(|frame| String::from_utf8(frame.1).unwrap().trim_end_matches('\0').to_owned()));
        }
        assert_eq!(answered, ended, "{pool}");
        assert_eq!(rows(&client.query("SHOW statement_timeout").await), timeout, "{pool}");
    }

    client.query("BEGIN").await;
    client.parse("", "SELECT v FROM docs", &[]).await;
    client.bind("held", "").await;
    client.execute("held", 1).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"12DsZ");
    assert_eq!(tags(&client.query("CLOSE ALL").await), b"CZ");
    client.execute("held", 1).await;
    client.send(b'S', &[]).await;
    let closed = client.through(b'Z').await;
    assert_eq!(error_fields(&closed[0].1).1, "no such portal");
    client.query("ROLLBACK").await;
    assert_eq!(tags(&client.query("LISTEN orders").await), b"EZ", "UNLISTEN has nothing to leave because this is refused");
    drop(client);
    running.stop().await;
}

/// PostgreSQL runs the statements between two Syncs as one transaction, also those that only change settings.
#[tokio::test]
async fn a_setting_of_a_pipeline_stays_only_if_the_pipeline_does() {
    const SET: &str = "SET application_name = 'inside'";
    const WRITE: &str = "INSERT INTO docs (_id, v) VALUES (1, 10)";
    const FAILS: &str = "SELECT * FROM docs WHERE";
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    async fn pipeline(client: &mut Client, statements: &[&str]) -> Vec<(u8, Vec<u8>)> {
        for sql in statements {
            client.parse("", sql, &[]).await;
            client.bind("", "").await;
            client.execute("", 0).await;
        }
        client.send(b'S', &[]).await;
        client.through(b'Z').await
    }
    async fn name(client: &mut Client) -> Vec<u8> { rows(&client.query("SHOW application_name").await)[0][0].clone().unwrap() }

    let cases: [(&[&str], bool); 8] = [
        (&[SET], true),
        (&[SET, WRITE], true),
        (&[SET, FAILS], false),
        (&[SET, WRITE, FAILS], false),
        (&[WRITE, SET, FAILS], false),
        (&[SET, "ROLLBACK"], false),
        (&[SET, "BEGIN", "COMMIT", FAILS], true),
        (&["RESET ALL", SET, FAILS], false),
    ];
    for (statements, stays) in cases {
        client.query("SET application_name = 'before'").await;
        let answers = pipeline(&mut client, statements).await;
        assert_eq!(tags(&answers).contains(&b'E'), statements.contains(&FAILS), "{statements:?}");
        assert_eq!(answers.last().unwrap().1, b"I", "{statements:?}");
        let told = answers.iter().rfind(|(tag, body)| *tag == b'S' && body.starts_with(b"application_name\0")).unwrap();
        let stands: &[u8] = if stays { b"inside" } else { b"before" };
        assert_eq!(told.1, [b"application_name\0", stands, b"\0"].concat(), "{statements:?}");
        assert_eq!(name(&mut client).await, stands, "{statements:?}");
    }

    client.query("SET application_name = 'before'").await;
    let begun = pipeline(&mut client, &[SET, "BEGIN"]).await;
    assert_eq!(begun.last().unwrap().1, b"T");
    client.query("ROLLBACK").await;
    assert_eq!(name(&mut client).await, b"before", "BEGIN took over the transaction that the SET had started");

    pipeline(&mut client, &[SET]).await;
    pipeline(&mut client, &[FAILS]).await;
    assert_eq!(name(&mut client).await, b"inside", "a failure after the Sync is another transaction's");
    assert!(tags(&client.query(&format!("RESET ALL; {SET}; SELECT unknown_combo()")).await).contains(&b'E'));
    assert_eq!(name(&mut client).await, b"inside");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_local_time_zone_ends_with_its_transaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let before = rows(&client.query("SHOW TIME ZONE").await);
    for reset in ["SET TIME ZONE DEFAULT", "SET TIME ZONE LOCAL"] {
        client.query("SET TIME ZONE 'Asia/Tokyo'").await;
        assert!(!tags(&client.query(reset).await).contains(&b'E'), "{reset}");
        assert_eq!(rows(&client.query("SHOW TIME ZONE").await), before, "{reset}");
    }
    client.query("BEGIN").await;
    assert_eq!(tags(&client.query("SET LOCAL TIME ZONE 'Asia/Tokyo'").await), b"CZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"Asia/Tokyo".to_vec())]]);
    client.query("COMMIT").await;
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), before);
    assert!(tags(&client.query("SET LOCAL TIME ZONE 'Asia/Tokyo'").await).contains(&b'E'), "it has no transaction to belong to");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), before);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_portal_that_read_before_the_write_of_its_pipeline_shows_no_row_after_it() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 10)").await), b"CZ");
    for (name, sql) in [("read", "SELECT v FROM docs"), ("write", "INSERT INTO docs (_id, v) VALUES (2, 20)")] {
        client.parse(name, sql, &[]).await;
        client.bind(name, name).await;
    }
    client.execute("write", 0).await;
    client.execute("read", 0).await;
    client.send(b'S', &[]).await;
    let refused = client.through(b'Z').await;
    assert_eq!(tags(&refused), b"1212CEZ");
    assert_eq!(error_fields(&refused[5].1).1, "no such portal");
    client.bind("write", "write").await;
    client.execute("write", 0).await;
    client.bind("read", "read").await;
    client.execute("read", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"2C2DDCZ", "a read that is bound after the write is in its transaction");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn nested_simple_prepare_reports_a_later_execute_error_in_the_normalized_message() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let normalized = "SELECT 'café';\r\n/* ☕ */ PREPARE err_root AS PREPARE err_leaf AS XTQL $$($$";
    let source = format!("\u{2003}{normalized}; ");
    let outer = client.query(&source).await;
    assert_eq!(tags(&outer), b"TDCCZ");
    assert_eq!(rows(&outer), [vec![Some("café".as_bytes().to_vec())]]);
    assert_eq!(outer[3].1, b"PREPARE\0");
    assert_eq!(outer[4].1, b"I");

    client.bind("", "err_root").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let reached = client.through(b'Z').await;
    assert_eq!(tags(&reached), b"2EZ");
    assert_eq!(reached[2].1, b"I");
    let error = prepare_error_detail(&reached[1]);
    let start = normalized.find("$$").unwrap();
    assert_eq!(error["code"], "xtql/edn-reader");
    assert_eq!(error["data"]["position"], serde_json::json!(start + 1));
    assert_eq!(error["data"]["span"], serde_json::json!({"start": start, "end": start + "$$($$".len()}));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn two_nested_simple_prepare_roots_keep_their_bound_bodies_through_replacement() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let begun = client.query("BEGIN").await;
    assert_eq!(tags(&begun), b"CZ");
    assert_eq!(begun[1].1, b"T");

    for (sql, alpha, beta) in [
        ("PREPARE alpha AS PREPARE alpha_q AS SELECT 7 AS n; PREPARE beta AS PREPARE beta_q AS SELECT 9 AS n", "old_alpha", "old_beta"),
        ("PREPARE alpha AS PREPARE new_alpha_q AS SELECT 17 AS n; PREPARE beta AS PREPARE new_beta_q AS SELECT 19 AS n", "new_alpha", "new_beta"),
    ] {
        let prepared = client.query(sql).await;
        assert_eq!(tags(&prepared), b"CCZ");
        assert_eq!(prepared[0].1, b"PREPARE\0");
        assert_eq!(prepared[1].1, b"PREPARE\0");
        assert_eq!(prepared[2].1, b"T");
        client.bind(alpha, "alpha").await;
        client.bind(beta, "beta").await;
        client.send(b'S', &[]).await;
        let bound = client.through(b'Z').await;
        assert_eq!(tags(&bound), b"22Z");
        assert_eq!(bound[2].1, b"T");
    }
    for portal in ["old_alpha", "old_beta", "new_alpha", "new_beta", "old_beta"] {
        client.execute(portal, 0).await;
    }
    client.send(b'S', &[]).await;
    let reached = client.through(b'Z').await;
    assert_eq!(tags(&reached), b"CCCCCZ");
    assert!(reached[..5].iter().all(|(_, body)| body == b"PREPARE\0"));
    assert_eq!(reached[5].1, b"T");

    let mut close = vec![b'P'];
    close.extend_from_slice(&cstring("old_alpha"));
    client.send(b'C', &close).await;
    client.bind("old_alpha", "beta").await;
    client.execute("old_alpha", 0).await;
    client.send(b'S', &[]).await;
    let rebound = client.through(b'Z').await;
    assert_eq!(tags(&rebound), b"32CZ");
    assert_eq!(rebound[2].1, b"PREPARE\0");
    assert_eq!(rebound[3].1, b"T");

    for (sql, value) in [
        ("EXECUTE alpha_q", "7"), ("EXECUTE beta_q", "9"),
        ("EXECUTE new_alpha_q", "17"), ("EXECUTE new_beta_q", "19"),
    ] {
        let frames = client.query(sql).await;
        assert_eq!(tags(&frames), b"TDCZ");
        assert_eq!(rows(&frames), [vec![Some(value.as_bytes().to_vec())]]);
        assert_eq!(frames[3].1, b"T");
    }
    client.execute("old_beta", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(client.through(b'Z').await, vec![(b'C', b"PREPARE\0".to_vec()), (b'Z', b"T".to_vec())]);
    let rolled_back = client.query("ROLLBACK").await;
    assert_eq!(tags(&rolled_back), b"CZ");
    assert_eq!(rolled_back[1].1, b"I");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn nested_simple_prepare_emits_terminal_planning_warnings_when_the_child_is_prepared() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let query = "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v NULLS FIRST) AS p FROM (VALUES (1), (3)) AS t(v)";
    let outer = client.query(&format!("PREPARE warn_root AS PREPARE warn_leaf AS {query}")).await;
    assert_eq!(tags(&outer), b"CZ");
    assert_eq!(outer[0].1, b"PREPARE\0");
    assert_eq!(outer[1].1, b"I");

    client.bind("", "warn_root").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let reached = client.through(b'Z').await;
    assert_eq!(tags(&reached), b"2NCZ");
    assert_eq!(reached[1].1, b"SWARNING\0VWARNING\0C01000\0MNULL ordering is ignored for percentile_cont (nulls are excluded from ordered-set aggregates)\0\0");
    assert_eq!(reached[2].1, b"PREPARE\0");
    assert_eq!(reached[3].1, b"I");
    assert_eq!(tags(&client.query("EXECUTE warn_leaf").await), b"TDCZ");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_parse_reports_native_syntax_before_refusing_multiple_statements() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    for (source, marker, token_len, message_fragment) in [
        ("SELEC 7", "SELEC", 5, "expected SELECT"),
        ("SELECT '🙂';\nSELECT 1 LIMIT ALL; DELETE docs", "ALL", 3, "LIMIT requires an unsigned integer or parameter"),
        ("SELECT 1; UPDATE docs SET a 1; DELETE docs", "1;", 1, "expected '='"),
    ] {
        client.parse("broken", source, &[]).await;
        client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        assert_eq!(tags(&frames), b"EZ");
        let (_, message, detail) = error_fields(&frames[0].1);
        assert!(message.contains(message_fragment), "{source}: {message}");
        assert_sql_span(&detail, source.rfind(marker).unwrap(), token_len);
    }
    client.parse("multiple", "SELECT 1; SELECT 2", &[]).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"EZ");
    assert_eq!(error_fields(&frames[0].1).1, "A prepared statement must contain exactly one statement");
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn an_extended_execute_describes_the_rows_of_the_statement_it_names() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("PREPARE foo AS SELECT $1::bigint forty_two").await), b"CZ");
    client.parse("", "EXECUTE foo ($1)", &[20]).await;
    client.send(b'D', b"S\0").await;
    client.send(b'S', &[]).await;
    let described = client.through(b'Z').await;
    assert_eq!(tags(&described), b"1tTZ");
    assert!(described[2].1.windows(9).any(|name| name == b"forty_two"));
    drop(client);
    running.stop().await;
}

/// A trusted startup as `user` on the primary database: the client, or the error the startup was refused with.
async fn start_as(server: &Served, user: &str) -> std::result::Result<Client, String> {
    let mut stream = TcpStream::connect(server.address().as_tcp().unwrap()).await.unwrap();
    let mut bytes = 196608i32.to_be_bytes().to_vec();
    for field in ["user", user, "database", "rtdb"] { bytes.extend_from_slice(&cstring(field)); }
    bytes.push(0);
    stream.write_i32((bytes.len() + 4) as i32).await.unwrap(); stream.write_all(&bytes).await.unwrap();
    let mut client = Client { stream, process: 0, secret: 0 };
    loop {
        match client.receive().await {
            (b'Z', _) => return Ok(client),
            (b'E', body) => return Err(String::from_utf8_lossy(&body).into_owned()),
            _ => (),
        }
    }
}

#[tokio::test]
async fn pgwire_refuses_login_without_an_authentication_rule_even_with_a_grant() {
    let config = rtdb_host::config::NodeConfiguration::from_yaml_with_environment(
        "authn: !UserList\n  users: {alice: {incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt fixture}}\n  grants: {alice: {rtdb: {access: READ_WRITE, labels: {all: true}}}}",
        &|_| None, false, std::time::UNIX_EPOCH,
    ).unwrap();
    let running = Running::start_with(ServerConfig::default(), config.auth).await;
    let refused = start_as(&running.server, "alice").await.err().unwrap();
    assert!(refused.contains("no-matching-rule"), "{refused}");
    running.stop().await;
}

#[tokio::test]
async fn a_user_limited_by_grants_uses_only_the_databases_it_is_granted() {
    use std::collections::BTreeMap;
    use rtdb_auth::{Method, MethodRule, PolicyGrant};
    let grants = BTreeMap::from([
        ("rtdb".to_owned(), BTreeMap::from([("rtdb".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write)))])),
        ("reader".to_owned(), BTreeMap::from([("rtdb".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read)))])),
        ("labelled".to_owned(), BTreeMap::from([("rtdb".to_owned(), PolicyGrant::scoped(
            RightSet::only(Right::Read).with(Right::ReadProtected),
            rtdb_domain::scope::ScopeGrant { read: [b"private".to_vec()].into(), ..Default::default() },
        ))])),
        ("outsider".to_owned(), BTreeMap::from([
            ("*".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write))),
            ("rtdb".to_owned(), PolicyGrant::scoped(RightSet::NONE, Default::default())),
        ])),
        ("ordinary".to_owned(), BTreeMap::from([("*".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read)))])),
    ]);
    let running = Running::start_with(ServerConfig::default(), AuthConfig::UserList { users: BTreeMap::new(), rules: vec![MethodRule::any(Method::Trust)], grants }).await;
    let mut writer = start_as(&running.server, "rtdb").await.unwrap();
    assert!(!tags(&writer.query("INSERT INTO docs (_id) VALUES (1)").await).contains(&b'E'));
    let ungranted = start_as(&running.server, "ungranted").await.err().unwrap();
    assert!(ungranted.contains("database-not-granted"), "{ungranted}");
    let mut labelled = start_as(&running.server, "labelled").await.unwrap();
    assert_eq!(rows(&labelled.query("SELECT _id FROM docs").await).len(), 1);
    let mut reader = start_as(&running.server, "reader").await.unwrap();
    assert_eq!(rows(&reader.query("SELECT _id FROM docs").await).len(), 1, "a read grant reads");
    let refused = reader.query("INSERT INTO docs (_id) VALUES (2)").await;
    assert!(refused.iter().any(|(tag, body)| *tag == b'E' && String::from_utf8_lossy(body).contains("read-only-grant")), "and does not write: {refused:?}");
    for format in ["arrow-stream", "transit-json", "transit-msgpack"] {
        let refused = reader.query(&format!("COPY docs FROM STDIN WITH (FORMAT '{format}')")).await;
        assert_eq!(tags(&refused), b"EZ", "a read grant's COPY is refused before the server asks for input");
        assert!(String::from_utf8_lossy(&refused[0].1).contains("read-only-grant"), "{refused:?}");
    }
    let mut ordinary = start_as(&running.server, "ordinary").await.unwrap();
    assert_eq!(rows(&ordinary.query("SELECT _id FROM docs").await).len(), 1);
    let outsider = start_as(&running.server, "outsider").await.err().expect("explicit denial takes precedence over a default write grant");
    assert!(outsider.contains("database-not-granted"), "{outsider}");
    drop((writer, reader, ordinary));
    running.stop().await;
}

#[tokio::test]
async fn ordered_index_ddl_and_keyset_queries_use_the_pgwire_entry_point() {
    let (running, mut client) = start_catalog_wire().await;
    let statements = [
        ("/* define access path */ CREATE INDEX orders_customer_priority ON orders (customer, priority, _id)", "CREATE INDEX"),
        ("INSERT INTO orders RECORDS {_id: 10, customer: 'a', priority: 1}, {_id: 11, customer: 'a', priority: 1}, {_id: 12, customer: 'a', priority: 3}", "INSERT 0 0"),
    ];
    for (statement, tag) in statements {
        let frames = client.query(statement).await;
        assert_eq!(tags(&frames), b"CZ");
        assert_eq!(frames[0].1, cstring(tag));
    }
    running.flush().await;

    let page = client.query(
        "SELECT _id FROM orders WHERE customer = 'a' AND (priority > 1 OR (priority = 1 AND _id > 10)) ORDER BY priority, _id LIMIT 2",
    ).await;
    assert_eq!(rows(&page), [vec![Some(b"11".to_vec())], vec![Some(b"12".to_vec())]]);

    client.parse("drop_orders_index", "DROP INDEX orders_customer_priority", &[]).await;
    client.bind("drop_orders_index", "drop_orders_index").await;
    client.execute("drop_orders_index", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12CZ");
    assert_eq!(frames[2].1, cstring("DROP INDEX"));
    assert!(rows(&client.query("SELECT name FROM xt.indexes WHERE kind = 'ordered-index'").await).is_empty());
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn arrow_copy_vectors_rank_after_flush_for_both_ipc_formats() {
    use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field};

    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    let embedding = FixedSizeListArray::try_new(item, 2, Arc::new(Float32Array::from(vec![0.0, 1.0, 1.0, 0.0])), None).unwrap();
    let batch = RecordBatch::try_from_iter([
        ("_id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("embedding", Arc::new(embedding) as ArrayRef),
    ]).unwrap();
    for (table, file) in [("stream_vectors", false), ("file_vectors", true)] {
        let bytes = if file { rtdb_format::ipc::write_file(batch.schema().as_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() }
            else { rtdb_format::ipc::write_stream(batch.schema().as_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap() };
        let format = if file { "arrow-file" } else { "arrow-stream" };
        client.send(b'Q', &cstring(&format!("COPY {table} FROM STDIN WITH (FORMAT '{format}')"))).await;
        assert_eq!(client.receive().await.0, b'G');
        client.send(b'd', &bytes).await;
        client.send(b'c', &[]).await;
        assert_eq!(tags(&client.through(b'Z').await), b"CZ");
        running.flush().await;

        let results = client.query(&format!(
            "SELECT _id FROM {table} ORDER BY COSINE_DISTANCE(embedding, ARRAY[1,0]), _id LIMIT 2"
        )).await;
        assert_eq!(rows(&results), vec![vec![Some(b"2".to_vec())], vec![Some(b"1".to_vec())]]);
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn text_integer_array_bind_preserves_null_elements() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;

    for (portal, oid, payload) in [
        ("int4", 1007, b"{NULL,-12,NULL,37}".as_slice()),
        ("int8", 1016, b"{9223372036854775807,NULL,-9223372036854775808}".as_slice()),
        ("all_null", 1007, b"{NULL,NULL}".as_slice()),
    ] {
        client.parse(portal, "SELECT $1 AS value", &[oid]).await;
        let mut bind = cstring(portal);
        bind.extend_from_slice(&cstring(portal));
        bind.extend_from_slice(&[0, 0, 0, 1]);
        bind.extend_from_slice(&(payload.len() as i32).to_be_bytes());
        bind.extend_from_slice(payload);
        bind.extend_from_slice(&[0, 0]);
        client.send(b'B', &bind).await;
        client.execute(portal, 0).await;
        client.send(b'S', &[]).await;

        let frames = client.through(b'Z').await;
        assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
        assert_eq!(rows(&frames), [vec![Some(payload.to_vec())]]);
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn binary_text_array_bind_round_trips_nullable_elements() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let expected: Vec<u8> = [1i32, 0, 25, 3, 1, -1, 0, 4]
        .into_iter().flat_map(i32::to_be_bytes).chain(*b"NULL").collect();

    for (portal, flags) in [("legacy", 0i32), ("nullable", 1)] {
        client.parse(portal, "SELECT $1 AS value", &[1009]).await;
        let mut payload = expected.clone();
        payload[4..8].copy_from_slice(&flags.to_be_bytes());
        let mut bind = cstring(portal);
        bind.extend_from_slice(&cstring(portal));
        bind.extend_from_slice(&[0, 1, 0, 1, 0, 1]);
        bind.extend_from_slice(&(payload.len() as i32).to_be_bytes());
        bind.extend_from_slice(&payload);
        bind.extend_from_slice(&[0, 1, 0, 1]);
        client.send(b'B', &bind).await;
        client.execute(portal, 0).await;
        client.send(b'S', &[]).await;

        let frames = client.through(b'Z').await;
        assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
        assert_eq!(rows(&frames), [vec![Some(expected.clone())]]);
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn float_array_bind_round_trips_through_queries_and_dml() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;

    let binary = [1, 1, 700, 3, 1, 4, i32::MIN, -1, 4, 0x7fa0_0042]
        .into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
    for (statement, sql, oid, input_format, output_format, payload, result) in [
        ("float4", "SELECT $1 AS value", 1021, 1u16, 1u16, Some(binary.as_slice()), Some(binary.clone())),
        ("float8", "SELECT $1 AS value", 1022, 0, 0, Some(b"{-0,NULL,Infinity}".as_slice()), Some(b"{-0.0,NULL,Infinity}".to_vec())),
        ("empty", "SELECT $1 AS value", 1022, 0, 0, Some(b"{}".as_slice()), Some(b"{}".to_vec())),
        ("null", "SELECT $1 AS value", 1021, 0, 0, None, None),
        ("insert", "INSERT INTO vectors (_id, value) VALUES (1, $1)", 1021, 1, 0, Some(binary.as_slice()), None),
    ] {
        client.parse(statement, sql, &[oid]).await;
        let mut bind = cstring(statement);
        bind.extend_from_slice(&cstring(statement));
        for size in [1u16, input_format, 1] { bind.extend_from_slice(&size.to_be_bytes()); }
        match payload {
            Some(bytes) => {
                bind.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                bind.extend_from_slice(bytes);
            }
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
        }
        bind.extend_from_slice(&1u16.to_be_bytes());
        bind.extend_from_slice(&output_format.to_be_bytes());
        client.send(b'B', &bind).await;
        client.execute(statement, 0).await;
        client.send(b'S', &[]).await;
        let frames = client.through(b'Z').await;
        if statement == "insert" {
            assert_eq!(tags(&frames), b"12CZ", "{frames:?}");
        } else {
            assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
            assert_eq!(rows(&frames), vec![vec![result]]);
        }
    }

    assert_eq!(tags(&client.query("PREPARE bound AS INSERT INTO vectors (_id, value) VALUES (2, $1)").await), b"CZ");
    client.parse("rebind", "EXECUTE bound ($1)", &[1021]).await;
    let mut bind = cstring("rebind");
    bind.extend_from_slice(&cstring("rebind"));
    bind.extend_from_slice(&[0, 1, 0, 1, 0, 1]);
    bind.extend_from_slice(&(binary.len() as i32).to_be_bytes());
    bind.extend_from_slice(&binary);
    bind.extend_from_slice(&[0, 1, 0, 1]);
    client.send(b'B', &bind).await;
    client.execute("rebind", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12CZ", "{frames:?}");

    client.parse("stored", "SELECT value FROM vectors ORDER BY _id", &[]).await;
    client.bind_formats("stored", "stored", &[1]).await;
    client.execute("stored", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DDCZ", "{frames:?}");
    assert_eq!(rows(&frames), vec![vec![Some(binary.clone())], vec![Some(binary)]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn sql_execute_binds_an_untyped_id_parameter_as_the_integer_it_is_given() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 'ann'), (2, 'bob'), (3, 'cy')").await), b"CZ");
    assert_eq!(tags(&client.query("UPDATE docs SET v = 'dee' WHERE _id = 3").await), b"CZ");
    assert_eq!(tags(&client.query("PREPARE by_id AS SELECT v FROM docs WHERE _id = $1").await), b"CZ");
    assert_eq!(rows(&client.query("EXECUTE by_id (2)").await), [vec![Some(b"bob".to_vec())]]);
    assert_eq!(rows(&client.query("SELECT v FROM docs WHERE _id = 2").await), [vec![Some(b"bob".to_vec())]]);
    assert_eq!(tags(&client.query("PREPARE by_cast AS SELECT v FROM docs WHERE _id = CAST($1 AS BIGINT)").await), b"CZ");
    assert_eq!(rows(&client.query("EXECUTE by_cast (2)").await), [vec![Some(b"bob".to_vec())]]);

    // R1 was seen over persisted blocks, after session statements and a DISCARD ALL, as a driver sends each statement:
    // the point lookup then reads the entity directory and the persisted tries rather than the live index alone.
    running.flush().await;
    assert!(!tags(&client.query("SET TIME ZONE 'Europe/Paris'").await).contains(&b'E'));
    assert!(!tags(&client.query("DISCARD ALL").await).contains(&b'E'));
    assert_eq!(tags(&client.query("PREPARE by_id AS SELECT v FROM docs WHERE _id = $1").await), b"CZ");
    assert_eq!(rows(&client.query("EXECUTE by_id (2)").await), [vec![Some(b"bob".to_vec())]]);
    assert_eq!(rows(&client.query("EXECUTE by_id (3)").await), [vec![Some(b"dee".to_vec())]]);
    assert_eq!(rows(&client.query("EXECUTE by_id (4)").await), Vec::<Vec<Option<Vec<u8>>>>::new());
    client.parse("", "EXECUTE by_id (2)", &[]).await;
    client.bind("", "").await;
    client.send(b'D', b"P\0").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12TDCZ", "{frames:?}");
    assert_eq!(rows(&frames), [vec![Some(b"bob".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn extended_sql_execute_binds_an_untyped_id_parameter_from_a_literal_or_an_int8_argument() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id, v) VALUES (1, 'ann'), (2, 'bob'), (3, 'cy')").await), b"CZ");
    assert_eq!(tags(&client.query("UPDATE docs SET v = 'dee' WHERE _id = 3").await), b"CZ");
    assert_eq!(tags(&client.query("PREPARE by_id AS SELECT v FROM docs WHERE _id = $1").await), b"CZ");

    client.parse("", "EXECUTE by_id (2)", &[]).await;
    client.bind("", "").await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
    assert_eq!(rows(&frames), [vec![Some(b"bob".to_vec())]]);

    // An int8 argument in binary format, as a driver sends an integer for `EXECUTE by_id ($1)`.
    client.parse("", "EXECUTE by_id ($1)", &[20]).await;
    let mut bind = cstring("");
    bind.extend_from_slice(&cstring(""));
    bind.extend_from_slice(&[0, 1, 0, 1, 0, 1]);
    bind.extend_from_slice(&8i32.to_be_bytes());
    bind.extend_from_slice(&2i64.to_be_bytes());
    bind.extend_from_slice(&[0, 0]);
    client.send(b'B', &bind).await;
    client.execute("", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"12DCZ", "{frames:?}");
    assert_eq!(rows(&frames), [vec![Some(b"bob".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_server_default_timezone_starts_each_session_in_that_zone() {
    let mut config = ServerConfig::default();
    config.parameters.insert("timezone".into(), "Europe/Paris".into());
    let running = Running::start(config, None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"Europe/Paris".to_vec())]]);
    let cast = rows(&client.query("SELECT CAST(TIMESTAMP '2020-01-01 12:00:00+02:00' AS TIMESTAMP), CAST(DATE '2020-01-01' AS TIMESTAMP WITH TIME ZONE)").await);
    let text = |cell: &Option<Vec<u8>>| String::from_utf8(cell.clone().unwrap()).unwrap();
    assert!(text(&cast[0][0]).contains("11:00:00"), "{}", text(&cast[0][0]));
    assert!(text(&cast[0][1]).contains("00:00:00+01:00"), "{}", text(&cast[0][1]));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn show_transaction_isolation_reads_session_parameter_unlike_isolation_level() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;

    let level = client.query("SHOW TRANSACTION ISOLATION LEVEL").await;
    assert_eq!(tags(&level), b"TDCZ");
    assert_eq!(rows(&level), [vec![Some(b"read committed".to_vec())]]);

    let variable = client.query("SHOW transaction_isolation").await;
    assert_eq!(tags(&variable), b"TDCZ");
    assert_eq!(rows(&variable), [vec![None]]);

    assert_eq!(tags(&client.query("SET transaction_isolation = 'serializable'").await), b"SCZ");
    assert_eq!(rows(&client.query("SHOW transaction_isolation").await), [vec![Some(b"serializable".to_vec())]]);
    assert_eq!(rows(&client.query("SHOW TRANSACTION ISOLATION LEVEL").await), [vec![Some(b"read committed".to_vec())]]);

    assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
    let in_rw = client.query("SHOW transaction_isolation").await;
    assert_eq!(tags(&in_rw), b"TDCZ");
    assert_eq!(rows(&in_rw), [vec![Some(b"serializable".to_vec())]]);
    assert_eq!(in_rw.last().unwrap().1, b"T");
    assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn startup_sends_default_application_name_before_server_parameters() {
    async fn connect_params(server: &Served, extra: &[(&str, &str)]) -> (Client, Vec<(String, String)>) {
        let mut stream = TcpStream::connect(server.address().as_tcp().unwrap()).await.unwrap();
        let mut bytes = 196608i32.to_be_bytes().to_vec();
        for (key, value) in [("user", "rtdb"), ("database", "rtdb")].into_iter().chain(extra.iter().copied()) {
            bytes.extend_from_slice(&cstring(key));
            bytes.extend_from_slice(&cstring(value));
        }
        bytes.push(0);
        stream.write_i32((bytes.len() + 4) as i32).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
        let mut client = Client { stream, process: 0, secret: 0 };
        let frames = client.through(b'Z').await;
        assert_eq!(frames[0], (b'R', 0i32.to_be_bytes().to_vec()));
        let params: Vec<(String, String)> = frames.iter().filter(|(tag, _)| *tag == b'S').map(|(_, body)| {
            let mut parts = body.split(|&byte| byte == 0);
            let key = std::str::from_utf8(parts.next().unwrap()).unwrap().to_owned();
            let value = std::str::from_utf8(parts.next().unwrap()).unwrap().to_owned();
            (key, value)
        }).collect();
        (client, params)
    }

    let running = Running::start(ServerConfig::default(), None).await;
    let (mut default_client, default_params) = connect_params(&running.server, &[("TimeZone", "+00:00")]).await;
    assert_eq!(default_params.first().map(|(k, v)| (k.as_str(), v.as_str())), Some(("application_name", "RTDB PGWire")));
    assert_eq!(default_params.iter().filter(|(k, _)| k == "application_name").count(), 1);
    assert!(default_params.iter().any(|(k, v)| k == "TimeZone" && v == "Z"), "{default_params:?}");

    let discard = default_client.query("DISCARD ALL").await;
    assert!(!discard.iter().any(|(tag, body)| *tag == b'S' && body.starts_with(b"application_name\0")));

    let (custom_client, custom_params) = connect_params(&running.server, &[("application_name", "custom-client")]).await;
    let custom_apps: Vec<(&str, &str)> = custom_params.iter().filter(|(k, _)| k == "application_name").map(|(k, v)| (k.as_str(), v.as_str())).collect();
    assert_eq!(custom_apps, [("application_name", "custom-client")]);
    assert!(!custom_params.iter().any(|(_, v)| v == "RTDB PGWire"));

    let own = String::from_utf8(rows(&default_client.query("SELECT CURRENT_USER AS name").await)[0][0].clone().unwrap()).unwrap();
    let (mut own_client, _) = connect_params(&running.server, &[("role", &own), ("session_authorization", &own)]).await;
    assert_eq!(tags(&own_client.query("SELECT 1 AS one").await), b"TDCZ", "a startup option that names the user who connects");
    drop(own_client);

    let options = r"-c application_name=option\ worker --timezone=Europe/London";
    let (mut option_client, option_params) = connect_params(&running.server, &[("options", options)]).await;
    assert!(option_params.iter().all(|(key, _)| key != "options"));
    assert!(option_params.iter().any(|(key, value)| key == "application_name" && value == "option worker"));
    assert_eq!(rows(&option_client.query("SHOW TIME ZONE").await), [vec![Some(b"Europe/London".to_vec())]]);
    drop((default_client, custom_client, option_client));
    running.stop().await;
}

#[tokio::test]
async fn describe_on_extended_execute_reads_the_current_prepared_statement() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;

    client.parse("exec_stmt", "EXECUTE target ($1)", &[20]).await;
    let mut describe = vec![b'S'];
    describe.extend_from_slice(&cstring("exec_stmt"));
    client.send(b'D', &describe).await;
    client.send(b'S', &[]).await;
    let before = client.through(b'Z').await;
    assert_eq!(tags(&before), b"1tnZ");

    assert_eq!(tags(&client.query("PREPARE target AS SELECT $1::bigint AS first_col").await), b"CZ");
    client.send(b'D', &describe).await;
    client.send(b'S', &[]).await;
    let first = client.through(b'Z').await;
    assert_eq!(tags(&first), b"tTZ");
    assert!(first[1].1.windows(9).any(|name| name == b"first_col"));

    assert_eq!(tags(&client.query("PREPARE target AS SELECT $1::bigint AS second_col").await), b"CZ");
    client.send(b'D', &describe).await;
    client.send(b'S', &[]).await;
    let second = client.through(b'Z').await;
    assert_eq!(tags(&second), b"tTZ");
    assert!(second[1].1.windows(10).any(|name| name == b"second_col"));
    assert!(!second[1].1.windows(9).any(|name| name == b"first_col"));

    for (stmt, sql, expected) in [
        ("tz_stmt", "SHOW TIME ZONE", b"UTC".as_slice()),
        ("iso_stmt", "SHOW TRANSACTION ISOLATION LEVEL", b"read committed".as_slice()),
    ] {
        client.parse(stmt, sql, &[]).await;
        for _ in 0..2 {
            client.bind("reused_portal", stmt).await;
            client.execute("reused_portal", 0).await;
            client.send(b'S', &[]).await;
            let frames = client.through(b'Z').await;
            assert!(tags(&frames).ends_with(b"2DCZ"), "{stmt}: {frames:?}");
            assert_eq!(rows(&frames), [vec![Some(expected.to_vec())]]);
        }
    }

    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn closing_a_statement_closes_only_portals_bound_from_that_registration() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("PREPARE target AS SELECT $1::bigint AS value").await), b"CZ");

    client.parse("first", "EXECUTE target (1)", &[]).await;
    client.parse("second", "EXECUTE target (2)", &[]).await;
    client.bind("first_portal", "first").await;
    client.bind("second_portal", "second").await;
    client.send(b'C', b"Starget\0").await;
    client.send(b'C', b"Sfirst\0").await;
    client.send(b'D', b"Pfirst_portal\0").await;
    client.execute("second_portal", 0).await;
    client.send(b'S', &[]).await;

    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"112233nDCZ");
    assert_eq!(rows(&frames), [vec![Some(b"2".to_vec())]]);
    drop(client);
    running.stop().await;
}


struct FixedRoots(Arc<rtdb_trust::trust_roots::TrustRootFreshness>);

impl std::fmt::Debug for FixedRoots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FixedRoots")
    }
}

#[async_trait::async_trait]
impl rtdb_auth::TrustRootLookup for FixedRoots {
    async fn roots_for(&self, _: &str, _: rtdb_trust::capability::RootVersions) -> Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        Ok(Arc::clone(&self.0))
    }

    fn configured_position(&self, _: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
        self.0.observed()?.configured_position(digest)
    }
}

/// The self-signed key container a chain startup's client presents.
#[derive(Clone, Copy, PartialEq)]
enum ClientKey {
    /// The key the chain's leaf binds by SPKI digest.
    Bound,
    /// Another self-signed key the leaf does not bind.
    Other,
    /// No client certificate.
    Absent,
}

fn client_issuer_root() -> RootId {
    RootId::try_from("client-issuer".to_owned()).unwrap()
}

/// A TLS listener configured like a multi cell node, with a registered root and no ordinary authentication rules.
async fn start_chain_server(registered: &PoolSigner) -> (Running, CertificateDer<'static>) {
    use rustls::{self, pki_types::{PrivateKeyDer, pem::PemObject}};
    use rtdb_trust::{
        capability::{PoolRoots, RootCeiling, RootRule, RootSet, RootTransition},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_domain::names::PoolName;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let certificate = CertificateDer::from_pem_slice(include_bytes!("wire_fixtures/xtdb.example.com.crt")).unwrap();
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("wire_fixtures/xtdb.example.com.key")).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider)).with_safe_default_protocol_versions().unwrap()
        .with_client_cert_verifier(rtdb_net::tls::validation::optional_client_possession(&provider))
        .with_single_cert(vec![certificate.clone()], key).unwrap();
    let ceiling = RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected) };
    let set = RootSet::genesis().apply(RootTransition::Register {
        id: client_issuer_root(),
        ceiling,
        rule: RootRule::Single { key: registered.slot().key().clone() },
    }).unwrap();
    let authentication = AuthConfig::UserList { users: Default::default(), rules: Vec::new(), grants: Default::default() };
    let monotonic = rtdb_effects::system::monotonic();
    let freshness = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    freshness.install(PoolRoots::new(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from("pool".to_owned()).unwrap(), set, None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
    let running = Running::start_behind_tls(
        ServerConfig::default(), Arc::new(tls), authentication, Some(Arc::new(FixedRoots(freshness))),
    ).await;
    (running, certificate)
}

/// Opens a real pgwire socket carrying `rtdb.capability_chain` in its TLS startup.
async fn chain_client(
    server: &Served, certificate: CertificateDer<'static>, client: ClientKey,
    chain_for_key: impl FnOnce(rtdb_crypto::KeyDigest) -> Chain,
) -> std::result::Result<Client<rtdb_net::NetStream>, (u8, Vec<u8>)> {
    use rtdb_crypto::ConnectionProof;
    use rustls::{self, pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName}};
    let self_signed = || {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap().self_signed(&key).unwrap();
        (key, certificate)
    };
    let (bound_key, bound_certificate) = self_signed();
    let ConnectionProof::Keyed(holder) = ConnectionProof::from_x509_der(bound_certificate.der()).unwrap() else { panic!("a certificate proves a key") };
    let (client_key, client_certificate) = match client {
        ClientKey::Other => self_signed(),
        ClientKey::Bound | ClientKey::Absent => (bound_key, bound_certificate),
    };
    let chain = chain_for_key(holder);

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .dangerous().with_custom_certificate_verifier(Arc::new(PinnedCertificate(certificate)));
    let client = if client != ClientKey::Absent {
        let der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(client_key.serialize_der()));
        builder.with_client_auth_cert(vec![client_certificate.der().clone()], der).unwrap()
    } else {
        builder.with_no_client_auth()
    };
    let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
    let socket = rtdb_net::Network::dial(&network, server.address(), Duration::from_secs(5)).await.unwrap();
    let mut socket = socket.secure_client(ServerName::try_from("xtdb.example.com").unwrap(), Arc::new(client), Duration::from_secs(5)).await.unwrap();
    let mut startup = 196608i32.to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0workload\0database\0rtdb\0rtdb.capability_chain\0");
    startup.extend_from_slice(&cstring(&chain.encode_base64url()));
    startup.push(0);
    socket.write_i32(startup.len() as i32 + 4).await.unwrap();
    socket.write_all(&startup).await.unwrap();
    let mut client = Client { stream: socket, process: 0, secret: 0 };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match client.receive().await {
                (b'K', body) => client.process = i32::from_be_bytes(body[..4].try_into().unwrap()),
                (b'Z', body) => {
                    assert_eq!(body, b"I");
                    assert!(client.process > 0);
                    return Ok(client);
                }
                error @ (b'E', _) => return Err(error),
                _ => {}
            }
        }
    }).await.unwrap()
}

async fn chain_startup(registered_seed: u8, client: ClientKey, leaf_micros: i64) -> Vec<(u8, Vec<u8>)> {
    let registered = PoolSigner::new(1, &[registered_seed; 32]);
    let issuer = PoolSigner::new(1, &[0x31; 32]);
    let (running, certificate) = start_chain_server(&registered).await;
    let expires_at = Timestamp(running.node.now().0 + leaf_micros);
    let frames = match chain_client(&running.server, certificate, client, |subject_key| {
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: CellName::try_from("cell".to_owned()).unwrap(),
            root: RootRef::Operator(client_issuer_root()),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key,
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::Read),
            expires_at,
            access: None,
        };
        let signed = Signed::sign(&leaf, &issuer).unwrap();
        Chain::single_leaf(leaf.cell.clone(), leaf.root.clone(), 1, signed).unwrap()
    }).await {
        Ok(mut client) => client.query("SELECT 42 AS n").await,
        Err(error) => vec![error],
    };
    running.stop().await;
    frames
}

const MINUTE_MICROS: i64 = 60_000_000;

#[tokio::test]
async fn a_chain_from_a_registered_root_logs_in_on_a_node_with_no_authn_rules() {
    let frames = chain_startup(0x31, ClientKey::Bound, MINUTE_MICROS).await;
    assert!(!frames.iter().any(|frame| frame.0 == b'E'), "{:?}", frames.iter().map(|frame| String::from_utf8_lossy(&frame.1).into_owned()).collect::<Vec<_>>());
    assert_eq!(rows(&frames), vec![vec![Some(b"42".to_vec())]]);
}

#[tokio::test]
async fn pgwire_filters_queries_and_refuses_decisions_when_a_delegated_leaf_omits_read_protected() {
    use rtdb_tx::transact::{CatalogEffect, Cell, Effects, GuardedWrite, Row, RowEffect};
    use rtdb_tx_contract::transaction_api::settlement::Outcome;
    use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value};

    let issuer = PoolSigner::new(1, &[0x31; 32]);
    let delegate = PoolSigner::new(1, &[0x32; 32]);
    let (running, certificate) = start_chain_server(&issuer).await;
    let protected_rows = TableRef::new("public", "protected_rows");
    let put = |table, n, label| {
        let mut cells = StructFields::from([("n".into(), Cell::Value(Value::I64(n)))]);
        if let Some(label) = label {
            cells.insert("label".into(), Cell::Value(Value::Binary(label)));
        }
        RowEffect::Put {
            table,
            rows: vec![Row { id: EntityId::Integer(1), valid: Some(rtdb_value::time::Interval::ALL.into()), cells }],
            if_absent: false,
        }
    };
    let setup = GuardedWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(),
        then: Effects {
            catalog: vec![CatalogEffect::Declare {
                table: protected_rows.clone(), change: fixtures::fold::label_visibility("label"),
            }],
            rows: vec![
                put(protected_rows, 13, Some(b"red".to_vec())),
                put(TableRef::new("public", "public_rows"), 21, None),
            ],
        },
        require: Vec::new(),
        window: Default::default(),
        guards: Vec::new(),
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None,
        anchor: Default::default(),
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let receipt = running.multi.write().transact(setup.into(), &cancel).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);

    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let root = RootRef::Operator(client_issuer_root());
    let expires_at = Timestamp(running.node.now().0 + MINUTE_MICROS);
    let read = RightSet::only(Right::Read);
    let protected = read.with(Right::ReadProtected);
    let parent = Delegation {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32],
        delegate: delegate.slot().key().clone(), coverage: Coverage::Cell, rights: protected.with(Right::Write),
        expires_at, access: None,
    };
    let parent_digest = Chain::link_digest(&parent);
    let parent = Signed::sign(&parent, &issuer).unwrap();
    for rights in [read, protected, read.with(Right::Write), protected.with(Right::Write)] {
        let expected = rights.contains(Right::ReadProtected)
            .then(|| vec![vec![Some(b"1".to_vec())]]).unwrap_or_default();
        let mut client = chain_client(&running.server, certificate.clone(), ClientKey::Bound, |subject_key| {
            let leaf = Leaf {
                pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
                cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest, subject_key,
                coverage: Coverage::Cell, rights, expires_at, access: None,
            };
            let leaf = Signed::sign(&leaf, &delegate).unwrap();
            Chain::delegated(cell.clone(), root.clone(), 1, parent.clone(), Vec::new(), leaf).unwrap()
        }).await.unwrap();
        let frames = client.query("SELECT n FROM public_rows").await;
        assert_eq!(rows(&frames), vec![vec![Some(b"21".to_vec())]]);

        // A constant projection counts admitted rows without depending on their inferred schema.
        let sql = "SELECT 1::BIGINT FROM protected_rows";
        let simple = client.query(sql).await;
        assert!(!tags(&simple).contains(&b'E'), "{simple:?}");
        assert!(tags(&simple).contains(&b'C'), "{simple:?}");
        assert_eq!(rows(&simple), expected);

        client.parse("protected", sql, &[]).await;
        client.bind("protected", "protected").await;
        client.execute("protected", 0).await;
        client.send(b'S', &[]).await;
        let extended = client.through(b'Z').await;
        assert!(!tags(&extended).contains(&b'E'), "{extended:?}");
        assert!(tags(&extended).contains(&b'C'), "{extended:?}");
        assert_eq!(rows(&extended), expected);

        if rights.contains(Right::Write) {
            if rights.contains(Right::ReadProtected) {
                let update = client.query("UPDATE protected_rows FOR PORTION OF VALID_TIME FROM DATE '2020-01-01' SET n = n + 1 WHERE n = 13 RETURNING n").await;
                assert!(!tags(&update).contains(&b'E'), "{update:?}");
                assert_eq!(rows(&update), vec![vec![Some(b"14".to_vec())]]);
            } else {
                let update = client.query("UPDATE protected_rows SET n = 14 RETURNING 1").await;
                let (_, body) = update.iter().find(|frame| frame.0 == b'E').expect("protected update refused");
                let (state, _, detail) = error_fields(body);
                assert_eq!(state, "42501", "{detail}");
                assert_eq!(detail["code"], "rtdb.error/forbidden-protected-row-unreadable");
                assert!(rows(&update).is_empty());

                assert_eq!(tags(&client.query("BEGIN READ WRITE").await), b"CZ");
                let read = client.query(sql).await;
                let (_, body) = read.iter().find(|frame| frame.0 == b'E').expect("protected OCC basis refused");
                assert_eq!(error_fields(body).2["code"], "rtdb.error/forbidden-protected-row-unreadable");
                assert_eq!(tags(&client.query("ROLLBACK").await), b"CZ");
            }
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn a_chain_on_a_connection_that_proved_no_key_is_refused() {
    let frames = chain_startup(0x31, ClientKey::Absent, MINUTE_MICROS).await;
    assert_eq!(frames.last().unwrap().0, b'E');
}

#[tokio::test]
async fn a_chain_from_an_unregistered_root_is_refused() {
    let frames = chain_startup(0x32, ClientKey::Bound, MINUTE_MICROS).await;
    assert_eq!(frames.last().unwrap().0, b'E');
}

#[tokio::test]
async fn a_chain_presented_under_another_self_signed_key_is_refused() {
    let frames = chain_startup(0x31, ClientKey::Other, MINUTE_MICROS).await;
    assert_eq!(frames.last().unwrap().0, b'E');
}

#[tokio::test]
async fn a_chain_whose_leaf_lives_past_five_minutes_is_refused() {
    let frames = chain_startup(0x31, ClientKey::Bound, 6 * MINUTE_MICROS).await;
    assert_eq!(frames.last().unwrap().0, b'E');
}

/// A server-side transport over an in-memory pipe that can be made to refuse writes and records the node's
/// used memory at every flush.
struct ProbedTransport {
    inner: tokio::io::DuplexStream,
    memory: Arc<MemoryBudget>,
    refuse_writes: Arc<std::sync::atomic::AtomicBool>,
    flushes: Arc<std::sync::Mutex<Vec<usize>>>,
}

impl tokio::io::AsyncRead for ProbedTransport {
    fn poll_read(mut self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>, buffer: &mut tokio::io::ReadBuf<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(context, buffer)
    }
}

impl tokio::io::AsyncWrite for ProbedTransport {
    fn poll_write(mut self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>, bytes: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        if self.refuse_writes.load(std::sync::atomic::Ordering::SeqCst) {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        std::pin::Pin::new(&mut self.inner).poll_write(context, bytes)
    }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        let used = self.memory.used_bytes();
        self.flushes.lock().unwrap().push(used);
        std::pin::Pin::new(&mut self.inner).poll_flush(context)
    }
    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(context)
    }
}

struct Probed {
    client: Client<tokio::io::DuplexStream>,
    refuse_writes: Arc<std::sync::atomic::AtomicBool>,
    flushes: Arc<std::sync::Mutex<Vec<usize>>>,
}

async fn probed_client(running: &Running) -> Probed {
    let (near, far) = tokio::io::duplex(1 << 16);
    let refuse_writes = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flushes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let transport = ProbedTransport {
        inner: far, memory: Arc::clone(running.node.memory()),
        refuse_writes: Arc::clone(&refuse_writes), flushes: Arc::clone(&flushes),
    };
    let peer = rtdb_net::NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 5432).into());
    running.server.serve_connection(rtdb_net::NetStream::plain(transport, peer, rtdb_effects::system::monotonic())).unwrap();
    let client = Client::startup_on(near, "rtdb", "rtdb", None, None).await
        .unwrap_or_else(|error| panic!("Startup failed: {}", String::from_utf8_lossy(&error)));
    Probed { client, refuse_writes, flushes }
}

async fn connections_closed(running: &Running) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while running.server.status().active_connections != 0 { tokio::time::sleep(Duration::from_millis(5)).await; }
    }).await.expect("the connection closes");
}

/// Room for the error frame a refusal under memory pressure still has to write.
const ERROR_ROOM: usize = 64 << 10;

/// Holds every byte of `memory` but `room`.
fn hold_all_but(memory: &Arc<MemoryBudget>, room: usize) -> Arc<rtdb_budget::memory::MemoryReservation> {
    memory.reserve(memory.limit_bytes() - memory.used_bytes() - room).unwrap()
}

/// Runs `exchange` with every byte but `room` held and returns its reply with the exact bytes it needed: the
/// budget's peak above the held floor, which no earlier peak passed.
async fn measured<T>(memory: &Arc<MemoryBudget>, room: usize, exchange: impl std::future::Future<Output = T>) -> (T, usize) {
    let held = hold_all_but(memory, room);
    let floor = memory.used_bytes();
    assert!(memory.peak_bytes() <= floor,"an earlier peak ({}) would hide the exchange's own above {floor}", memory.peak_bytes());
    let reply = exchange.await;
    assert_eq!(memory.used_bytes(), floor, "the exchange releases everything it held");
    let need = memory.peak_bytes() - floor;
    drop(held);
    (reply, need)
}

/// Runs `exchange` with exactly `need` bytes free and checks it used every one of them.
async fn at_exact_budget<T>(memory: &Arc<MemoryBudget>, need: usize, exchange: impl std::future::Future<Output = T>) -> T {
    let held = hold_all_but(memory, need);
    let floor = memory.used_bytes();
    let reply = exchange.await;
    assert_eq!(memory.peak_bytes(), memory.limit_bytes(), "the exchange needed every one of its {need} bytes");
    assert_eq!(memory.used_bytes(), floor, "the exchange releases everything it held");
    drop(held);
    reply
}

/// The refused reservation's own size, without the budget's state at the time.
fn refused_request(message: &str) -> &str {
    message.split_once(" from budget ").expect("a memory budget refusal").0
}

async fn synced(client: &mut Client, frames: &[(u8, &[u8])]) -> Vec<(u8, Vec<u8>)> {
    for (tag, body) in frames { client.send(*tag, body).await; }
    client.send(b'S', &[]).await;
    client.through(b'Z').await
}

fn bind_body(portal: &str, statement: &str, formats: &[u16], arguments: &[Option<&[u8]>]) -> Vec<u8> {
    let mut body = cstring(portal);
    body.extend_from_slice(&cstring(statement));
    body.extend_from_slice(&(formats.len() as u16).to_be_bytes());
    for format in formats { body.extend_from_slice(&format.to_be_bytes()); }
    body.extend_from_slice(&(arguments.len() as u16).to_be_bytes());
    for argument in arguments {
        match argument {
            Some(bytes) => { body.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes()); body.extend_from_slice(bytes); }
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    body.extend_from_slice(&0u16.to_be_bytes());
    body
}

#[tokio::test]
async fn a_single_autocommit_write_reports_success_only_after_commit() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    let refused = client.query("INSERT INTO docs (_id, value) VALUES (NULL, 'invalid')").await;
    assert_eq!(tags(&refused), b"EZ");
    assert_eq!(refused[1].1, b"I");
    let written = client.query("INSERT INTO docs (_id, value) VALUES (1, 'valid')").await;
    assert_eq!(tags(&written), b"CZ");
    assert_eq!(rows(&client.query("SELECT value FROM docs").await), [vec![Some(b"valid".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_scalar_membership_over_null_is_described_and_returned_as_a_null_text_column() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    client.parse("null_in", "SELECT NULL IN (1) AS m", &[]).await;
    let mut describe = vec![b'S'];
    describe.extend_from_slice(&cstring("null_in"));
    client.send(b'D', &describe).await;
    client.bind("p", "null_in").await;
    client.execute("p", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"1tT2DCZ");
    assert_eq!(frames[1].1, b"\0\0");
    let description = &frames[2].1;
    assert_eq!(&description[..4], b"\0\x01m\0");
    assert_eq!(i32::from_be_bytes(description[10..14].try_into().unwrap()), 25);
    assert_eq!(rows(&frames), [vec![None]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn a_large_bind_holds_its_arguments_and_not_its_frame() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let baseline = memory.used_bytes();
    let mut client = Client::connect(&running.server, None).await;
    // A write portal decodes the argument at Bind and produces no result batch before Execute.
    client.parse("large", "INSERT INTO docs (_id, v) VALUES (1, $1)", &[25]).await;
    client.send(b'H', &[]).await;
    assert_eq!(client.receive().await.0, b'1');
    let statement = memory.used_bytes();

    let argument = vec![b'x'; 4 << 20];
    client.send(b'B', &bind_body("", "large", &[], &[Some(&argument)])).await;
    client.send(b'H', &[]).await;
    assert_eq!(client.receive().await.0, b'2');
    let portal = memory.used_bytes() - statement;
    assert!(portal >= argument.len() && portal < 2 * argument.len(), "the portal keeps its decoded argument, not the Bind frame: {portal}");
    drop(client);
    connections_closed(&running).await;
    assert!(memory.used_bytes() - baseline < argument.len(), "closing releases the bound arguments: {}", memory.used_bytes() - baseline);
    running.stop().await;
}

#[tokio::test]
async fn a_prepared_statement_charges_its_retained_text_not_a_multiple_of_it() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let mut client = Client::connect(&running.server, None).await;
    let baseline = memory.used_bytes();
    let sql = format!("SELECT /*{}*/ 1 AS v", "x".repeat(1 << 20));
    let bound = sql.len() + sql.len() / 2 + 4096;
    client.parse("s", &sql, &[]).await;
    client.send(b'H', &[]).await;
    assert_eq!(client.receive().await.0, b'1');
    let registered = memory.used_bytes() - baseline;
    let mut close = vec![b'S'];
    close.extend_from_slice(&cstring("s"));
    client.send(b'C', &close).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"3Z");
    let cached = memory.used_bytes() - baseline;
    assert!(cached < bound, "{cached} retained for the shared plan");
    let retained = registered - cached;
    assert!(retained >= sql.len() && retained < bound, "{retained} for {} bytes of SQL", sql.len());
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn sync_answers_before_the_finished_transaction_releases_its_portals() {
    let running = Running::start(ServerConfig::default(), None).await;
    let Probed { mut client, flushes, .. } = probed_client(&running).await;
    let argument = vec![b'x'; 256 << 10];
    client.parse("one", "SELECT $1 IS NOT NULL AS n", &[25]).await;
    for round in 0..2 {
        client.send(b'B', &bind_body("", "one", &[], &[Some(&argument)])).await;
        client.execute("", 0).await;
        client.send(b'H', &[]).await;
        let executed = client.through(b'C').await;
        assert_eq!(tags(&executed), if round == 0 { b"12DC".as_slice() } else { b"2DC".as_slice() });
        client.send(b'S', &[]).await;
        assert_eq!(client.through(b'Z').await, [(b'Z', b"I".to_vec())]);
        let answered = *flushes.lock().unwrap().last().unwrap();
        client.send(b'S', &[]).await;
        assert_eq!(tags(&client.through(b'Z').await), b"Z");
        let released = *flushes.lock().unwrap().last().unwrap();
        assert!(answered.saturating_sub(released) >= argument.len(),
            "ReadyForQuery flushes with the bound argument held ({answered}), then releases it ({released})");
    }
    drop(client);
    running.stop().await;
}

#[test]
fn canonical_pgwire_arguments_fingerprint_as_their_rows() {
    use rtdb_columnar::FundedBatch;
    use rtdb_pg_codec::Format;
    use rtdb_value::pg_type::PgType;
    use rtdb_tx_contract::{write_intent::WriteIntent, values::{SqlArguments, TxOp}};
    use rtdb_tx_contract::transaction_api::submission::SubmitOptions;

    let memory = MemoryBudget::new(16 << 20);
    let nan = 0x7fa0_0001u32.to_be_bytes();
    let binary_array = [1i32, 0, 23, 1, 1, 4, -9].into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
    let binary_numeric = [2i16, 0, 0x4000, 3, 42, 1250].into_iter().flat_map(i16::to_be_bytes).collect::<Vec<_>>();
    let inputs = [
        (PgType::Int8, Format::Text, b"42".as_slice()),
        (PgType::Float4, Format::Binary, nan.as_slice()),
        (PgType::Int4s, Format::Text, b"{4,NULL,8}".as_slice()),
        (PgType::Numeric, Format::Text, b"1.25".as_slice()),
        (PgType::Json, Format::Text, br#"{"value":[1.5,null,2.5]}"#.as_slice()),
        (PgType::Int8s, Format::Text, b"{NULL,-32,NULL,7}".as_slice()),
        (PgType::Int4s, Format::Text, b"{NULL,NULL}".as_slice()),
        (PgType::Int8s, Format::Text, b"{}".as_slice()),
        (PgType::Int8s, Format::Binary, binary_array.as_slice()),
        (PgType::Texts, Format::Text, br#"{NULL,"x,y",""}"#.as_slice()),
        (PgType::Numeric, Format::Binary, binary_numeric.as_slice()),
        (PgType::Numeric, Format::Text, b"-123456789012345678901234567890123e-200".as_slice()),
    ];
    let mut values = Vec::new();
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for (index, (ty, format, payload)) in inputs.into_iter().enumerate() {
        let decoded = rtdb_pg_codec::decode(ty, format, payload, &memory).unwrap();
        values.push(decoded.into_parts().0);
        let (field, array, _) = rtdb_pg_codec::decode_argument(&format!("?_{index}"), ty, format, payload, &memory).unwrap();
        fields.push(field);
        arrays.push(array);
    }
    let batch = arrow_array::RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays).unwrap();
    let page = FundedBatch::admit_raw(batch, &memory).unwrap();
    let bound = rtdb_session::BoundSqlArguments::from_canonical_row(page, &memory).unwrap();
    let typed = SqlArguments::from_canonical_arrow_row(bound.page().clone(), &memory).unwrap();
    assert_eq!(bound.types(), typed.types());
    let rows = SqlArguments::from_rows(vec![values], &memory).unwrap();
    let fingerprint = |sql: &str, args| {
        WriteIntent::new(vec![TxOp::sql(sql.into(), Some(args))], SubmitOptions::default())
            .fingerprint(&memory).unwrap()
    };
    let sql = "UPDATE docs SET v = $2 WHERE _id = $1";
    assert_eq!(fingerprint(sql, typed.clone()), fingerprint(sql, rows.clone()));
    let (mut typed_pair, mut row_pair) = (typed.clone(), rows.clone());
    typed_pair.append(typed.clone()).unwrap();
    row_pair.append(rows.clone()).unwrap();
    assert_eq!(fingerprint(sql, typed_pair), fingerprint(sql, row_pair));
}

#[tokio::test]
async fn a_refused_delivery_ends_the_connection_and_releases_its_memory() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    drop(probed_client(&running).await);
    connections_closed(&running).await;
    let baseline = memory.used_bytes();
    let mut probed = probed_client(&running).await;
    probed.refuse_writes.store(true, std::sync::atomic::Ordering::SeqCst);
    probed.client.send(b'Q', &cstring("SELEC 1")).await;
    let mut byte = [0];
    let read = tokio::time::timeout(Duration::from_secs(10), probed.client.stream.read(&mut byte)).await.unwrap();
    assert!(matches!(read, Ok(0) | Err(_)), "nothing reaches the client: {read:?}");
    connections_closed(&running).await;
    assert_eq!(memory.used_bytes(), baseline);
    running.stop().await;
}

#[tokio::test]
async fn a_bind_refused_for_its_argument_slots_publishes_no_portal_and_keeps_its_statement() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let mut client = Client::connect(&running.server, None).await;
    client.parse("zone", "SET TIME ZONE 'UTC'", &[]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");
    let nulls = vec![None; 8192];
    let bind = bind_body("candidate", "zone", &[], &nulls);
    let before = memory.used_bytes();
    let (refused, need) = measured(&memory, bind.len() + ERROR_ROOM, synced(&mut client, &[(b'B', &bind)])).await;
    assert_eq!(tags(&refused), b"EZ");
    let (state, message, detail) = error_fields(&refused[0].1);
    assert_eq!((state.as_str(), detail["code"].as_str()), ("53000", Some("rtdb/memory-budget-exceeded")));
    assert_eq!(memory.used_bytes(), before);

    let exact = at_exact_budget(&memory, need, synced(&mut client, &[(b'B', &bind)])).await;
    assert_eq!(tags(&exact), b"EZ");
    let (exact_state, exact_message, _) = error_fields(&exact[0].1);
    assert_eq!((exact_state, refused_request(&exact_message)), (state, refused_request(&message)),
        "the frame and its refusal fit exactly the {need} bytes they were measured to need");
    assert_eq!(memory.used_bytes(), before);

    client.execute("candidate", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"EZ", "the refused Bind published no portal");

    client.send(b'B', &bind).await;
    client.send(b'H', &[]).await;
    assert_eq!(client.receive().await.0, b'2', "the statement survived the refusal");
    let slots = nulls.len() * std::mem::size_of::<rtdb_value::value::Value>();
    assert!(memory.used_bytes() - before >= slots, "the portal holds its {} argument slots: {}", nulls.len(), memory.used_bytes() - before);
    let mut close = vec![b'P'];
    close.extend_from_slice(&cstring("candidate"));
    assert_eq!(tags(&synced(&mut client, &[(b'C', &close)]).await), b"3Z");
    assert_eq!(memory.used_bytes(), before);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn bind_distinguishes_argument_memory_exhaustion_from_malformed_input() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let mut client = Client::connect(&running.server, None).await;
    client.parse("p", "SELECT $1 AS v", &[1016]).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"1Z");
    let text = format!("{{{}1}}", "1,".repeat(1999));
    let mut binary = [1i32, 0, 23, 2000, 1].into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
    for value in 0..2000i32 { binary.extend_from_slice(&4i32.to_be_bytes()); binary.extend_from_slice(&value.to_be_bytes()); }
    for (format, valid, malformed, sqlstate, code) in [
        (0u16, text.as_bytes(), b"{x}".as_slice(), "22P02", "rtdb.pgwire/invalid-arg-text"),
        (1u16, binary.as_slice(), b"\x2a".as_slice(), "22P03", "rtdb.pgwire/invalid-arg-binary"),
    ] {
        let valid = bind_body("candidate", "p", &[format], &[Some(valid)]);
        let blocked = memory.reserve(memory.limit_bytes() - memory.used_bytes() - valid.len() - ERROR_ROOM).unwrap();
        client.send(b'B', &valid).await;
        client.send(b'S', &[]).await;
        let refused = client.through(b'Z').await;
        assert_eq!(tags(&refused), b"EZ");
        let (state, _, detail) = error_fields(&refused[0].1);
        assert_eq!((state.as_str(), detail["code"].as_str()), ("53000", Some("rtdb/memory-budget-exceeded")));
        drop(blocked);

        client.send(b'B', &bind_body("candidate", "p", &[format], &[Some(malformed)])).await;
        client.send(b'S', &[]).await;
        let refused = client.through(b'Z').await;
        assert_eq!(tags(&refused), b"EZ");
        let (state, _, detail) = error_fields(&refused[0].1);
        assert_eq!((state.as_str(), detail["code"].as_str()), (sqlstate, Some(code)));
        assert_eq!(detail["data"]["arg-idx"], 0);

        client.send(b'B', &valid).await;
        client.execute("candidate", 0).await;
        client.send(b'S', &[]).await;
        assert_eq!(tags(&client.through(b'Z').await), b"2DCZ");
    }
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn simple_control_reaches_execution_at_a_budget_for_one_lowered_command() {
    use rtdb_sql::{BatchStatement, ExecutableSyntax};

    let sql = format!("SET TIME ZONE /*{}*/ COALESCE($1, REGEXP_REPLACE('UTC', 'U', 'U'))", "x".repeat(512));
    let source = format!("-- début\r\n{sql} /* ignored */;  ");
    let parse_probe = MemoryBudget::new(1 << 20);
    let mut batch = rtdb_sql::parse_statement_batch(rtdb_pgwire::compat::normalized_simple_text(&source).0, &parse_probe).unwrap();
    let BatchStatement { command, allocation, preparations } = batch.next().unwrap();
    assert!(batch.next().is_none());
    assert!(preparations.is_empty());
    assert_eq!(command.source(), sql);
    let syntax_bytes = parse_probe.used_bytes();
    let ExecutableSyntax::Control(syntax) = command else { panic!("control syntax"); };
    let control = syntax.bind(&Default::default()).unwrap();
    assert!(matches!(control, rtdb_plan::ControlStatement::SetTimeZone(_)));
    assert_eq!(control.parameter_count(), 1);
    assert_eq!(parse_probe.used_bytes(), syntax_bytes, "binding uses the admitted command allocation");
    drop(control);
    drop(allocation);
    drop(batch);
    assert_eq!(parse_probe.used_bytes(), 0);
    // One lowered command: its syntax, one retained statement and its reply; never a multiple of the batch.
    let execution_peak = parse_probe.peak_bytes().max(syntax_bytes + sql.len() + 8192) + ERROR_ROOM;

    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let mut client = Client::connect(&running.server, None).await;
    let initial = client.query("SHOW TIME ZONE").await;
    let unconstrained = client.query(&source).await;
    let baseline = memory.used_bytes();
    let (refused, need) = measured(&memory, (source.len() + 1) + execution_peak, client.query(&source)).await;
    assert_eq!(refused, unconstrained, "the command reaches execution within one lowered command's budget");
    assert_eq!(tags(&refused), b"EZ");
    assert_eq!(refused[1].1, b"I");
    let (_, _, detail) = error_fields(&refused[0].1);
    assert_eq!(detail["code"], "rtdb.plan/missing-parameter");
    let exact = at_exact_budget(&memory, need, client.query(&source)).await;
    assert_eq!(exact, refused, "the command reaches execution with exactly the {need} bytes it was measured to need");
    assert_eq!(memory.used_bytes(), baseline);
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), rows(&initial));
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn an_extended_control_parse_refused_for_memory_keeps_the_registration_it_would_replace() {
    let running = Running::start(ServerConfig::default(), None).await;
    let memory = Arc::clone(running.node.memory());
    let mut client = Client::connect(&running.server, None).await;
    client.parse("zone", "SET TIME ZONE 'Europe/Paris'", &[]).await;
    client.bind("old", "zone").await;
    client.send(b'H', &[]).await;
    assert_eq!(tags(&[client.receive().await, client.receive().await]), b"12");

    // The comment makes the parse's own reservations large enough that, once released, they leave the refusal room
    // for its reply.
    let replacement = format!("SET TIME ZONE /*{}*/ 'UTC'", "x".repeat(1 << 20));
    let calibration = MemoryBudget::new(64 << 20);
    let classified = rtdb_sql::parse_extended_statement(&replacement, &calibration).unwrap();
    assert!(matches!(&classified.statement, rtdb_sql::ExtendedStatement::Ordinary(source) if *source == replacement));
    let classification_bytes = calibration.used_bytes();
    drop(classified);
    assert_eq!(calibration.used_bytes(), 0);
    let control_budget = MemoryBudget::new(64 << 20);
    let control = rtdb_sql::parse_admitted_control_in(&replacement, &Default::default(), &control_budget).unwrap().unwrap();
    let short_bytes = control_budget.peak_bytes() - 1;
    drop(control);
    let short = MemoryBudget::new(short_bytes);
    let expected = rtdb_sql::parse_admitted_control_in(&replacement, &Default::default(), &short).unwrap_err();
    assert_eq!(expected.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(short.used_bytes(), 0);

    let mut parse = cstring("zone");
    parse.extend_from_slice(&cstring(&replacement));
    parse.extend_from_slice(&0u16.to_be_bytes());
    let retained = memory.used_bytes();
    let held = hold_all_but(&memory, parse.len() + classification_bytes + short_bytes);
    let refused = synced(&mut client, &[(b'P', &parse)]).await;
    assert_eq!(tags(&refused), b"EZ");
    let (state, message, detail) = error_fields(&refused[0].1);
    assert_eq!((state.as_str(), detail["code"].as_str()), ("53000", Some("rtdb/memory-budget-exceeded")));
    assert_eq!(refused_request(&message), refused_request(expected.message.as_deref().unwrap()),
        "with its frame and classification held, the control parse is refused exactly where one short of its peak is");
    assert_eq!(memory.used_bytes(), retained + held.bytes(), "the refused Parse releases its frame and probes");
    drop(held);

    client.bind("kept", "zone").await;
    client.execute("kept", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"2SCZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"Europe/Paris".to_vec())]]);

    client.send(b'P', &parse).await;
    client.bind("new", "zone").await;
    client.execute("new", 0).await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"12SCZ");
    assert_eq!(rows(&client.query("SHOW TIME ZONE").await), [vec![Some(b"UTC".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn an_extended_prepare_replaces_the_sql_definition_only_when_executed() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("PREPARE target AS SELECT 'old' AS value").await), b"CZ");
    client.parse("wire", "PREPARE target AS SELECT 'new' AS value", &[]).await;
    client.bind("portal", "wire").await;
    client.send(b'S', &[]).await;
    assert_eq!(tags(&client.through(b'Z').await), b"12Z");
    let original = client.query("EXECUTE target").await;
    assert_eq!(tags(&original), b"TDCZ");
    assert_eq!(rows(&original), [vec![Some(b"old".to_vec())]]);

    client.bind("portal", "wire").await;
    client.execute("portal", 0).await;
    let mut close = vec![b'S'];
    close.extend_from_slice(&cstring("wire"));
    client.send(b'C', &close).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert_eq!(tags(&frames), b"2C3Z");
    assert_eq!(frames[1].1, b"PREPARE\0");
    let replacement = client.query("EXECUTE target").await;
    assert_eq!(tags(&replacement), b"TDCZ");
    assert_eq!(rows(&replacement), [vec![Some(b"new".to_vec())]]);
    drop(client);
    running.stop().await;
}

/// Whole batches of an Arrow COPY and whole messages of a pipeline had arrived, but not the message that ends them.
#[tokio::test]
async fn a_client_that_leaves_before_copy_done_or_sync_writes_nothing() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (10)").await), b"CZ");
    let applied = running.copy_applied_version().await;

    let mut copies = Client::connect(&running.server, None).await;
    start_arrow_copy(&mut copies, "docs", "arrow-stream").await;
    copies.send(b'd', &arrow_copy_string_pages(false, "second")).await;
    drop(copies);

    let mut pipelines = Client::connect(&running.server, None).await;
    pipelines.parse("", "INSERT INTO docs (_id) VALUES (11)", &[]).await;
    pipelines.bind("", "").await;
    pipelines.execute("", 0).await;
    pipelines.send(b'H', &[]).await;
    assert_eq!(tags(&pipelines.through(b'C').await), b"12C");
    drop(pipelines);

    tokio::time::timeout(Duration::from_secs(10), async {
        while running.server.status().active_connections != 1 { tokio::time::sleep(Duration::from_millis(10)).await; }
    }).await.expect("both connections end");
    assert_eq!(running.copy_applied_version().await, applied);
    assert_eq!(rows(&client.query("SELECT _id FROM docs").await), [vec![Some(b"10".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test]
async fn copy_fail_discards_arrow_input_and_leaves_the_connection_usable() {
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO docs (_id) VALUES (10)").await), b"CZ");

    client.send(b'Q', &cstring("COPY docs FROM STDIN WITH (FORMAT 'arrow-stream')")).await;
    assert_eq!(client.receive().await, (b'G', vec![1, 0, 1, 0, 1]));
    client.send(b'd', &arrow_copy_bytes(false, 0)).await;
    client.send(b'f', &cstring("cancelled by client")).await;
    let cancelled = client.through(b'Z').await;
    assert_eq!(tags(&cancelled), b"EZ");
    assert_eq!(error_fields(&cancelled[0].1).0, "57014");
    assert_eq!(cancelled[1].1, b"I");
    assert_eq!(rows(&client.query("SELECT _id FROM docs").await), [vec![Some(b"10".to_vec())]]);
    drop(client);
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit loopback commit profile with Python and psycopg"]
async fn profile_commits_with_compaction() {
    let running = Running::start(ServerConfig::default(), None).await;
    for args in [
        &["temporal_compare.py", "LOOPBACK", "--clients", "1", "4", "8", "--writes", "80"][..],
        &["commit_profile.py", "LOOPBACK", "--rounds", "4", "--writes", "192", "--samples", "24"][..],
    ] {
        run_profile(&running, args, Duration::from_secs(600)).await;
    }
    running.stop().await;
}

async fn run_profile(running: &Running, args: &[&str], timeout: Duration) {
    use tokio::io::AsyncBufReadExt;
    let phases = std::env::var_os("RTDB_PROFILE_PHASES").map(|_| commit_metrics::CommitMetrics::install());
    let address = running.server.address().as_tcp().unwrap();
    let scripts = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../bench/scripts");
    let mut command = tokio::process::Command::new("python3");
    command.current_dir(&scripts).args(args);
    let cases = phases.filter(|_| args.contains(&"--fixed-table"));
    if cases.is_some() {
        command.arg("--host-phases").stdin(std::process::Stdio::piped());
    }
    let mut client = command
        .env("LOOPBACK", format!("postgresql://rtdb@{address}/rtdb?sslmode=disable"))
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn().unwrap();
    let mut output = tokio::io::BufReader::new(client.stdout.take().unwrap()).lines();
    let reports = async {
        let mut round = commit_metrics::Fields::default();
        let mut start = None;
        while let Some(line) = output.next_line().await.unwrap() {
            if let Some(metrics) = cases {
                let reply = match line.as_str() {
                    "begin-case" => {
                        assert!(start.replace(running.wal_sample()).is_none());
                        metrics.take();
                        Some(serde_json::Value::Null)
                    }
                    "end-case" => {
                        let mut case = metrics.take();
                        let previous = start.take().expect("profile case started");
                        case.wal(running.wal_sample().since(&previous).expect("keeper restarted during measurement"));
                        round.merge(&case);
                        Some(case.report())
                    }
                    _ => None,
                };
                if let Some(reply) = reply {
                    let input = client.stdin.as_mut().unwrap();
                    input.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                    continue;
                }
            }
            println!("{line}");
            if let Some(metrics) = phases {
                let report: serde_json::Value = serde_json::from_str(&line).unwrap();
                let snapshot = if cases.is_some() { std::mem::take(&mut round) } else { metrics.take() };
                let mut summary = snapshot.report();
                summary["client"] = args[0].into();
                summary["round"] = report["round"].clone();
                eprintln!("commit phases {summary}");
            }
        }
        client.wait().await.unwrap()
    };
    tokio::pin!(reports);
    let status = tokio::time::timeout(timeout, async {
        loop {
            tokio::select! {
                result = &mut reports => break result,
                _ = tokio::time::sleep(Duration::from_secs(1)) => running.compact_once().await,
            }
        }
    }).await.expect("loopback profile timed out");
    assert!(status.success(), "profile client exited with {status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire profile with Python and psycopg"]
async fn profile_fixed_table() {
    fixed_table_profile(ServerConfig::default(), "4", "192", &["1", "2", "4", "8", "16", "32"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire profile with the connection limit raised to 64"]
async fn profile_fixed_table_64() {
    let config = ServerConfig { maximum_connections: 64, ..ServerConfig::default() };
    fixed_table_profile(config, "4", "192", &["1", "2", "4", "8", "16", "32", "64"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "sustained fixed-table pgwire profile in ascending and descending client order"]
async fn profile_fixed_table_sustained() {
    let config = ServerConfig { maximum_connections: 64, ..ServerConfig::default() };
    fixed_table_profile(config, "1", "1024", &["8", "16", "32", "64", "64", "32", "16", "8"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire saturation profile through 256 clients"]
async fn profile_fixed_table_saturation() {
    let config = ServerConfig { maximum_connections: 256, ..ServerConfig::default() };
    fixed_table_profile(config, "1", "1024", &["64", "128", "256", "256", "128", "64"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire fine sweep from 1 through 256 clients"]
async fn profile_fixed_table_fine() {
    qualify_fixed_table("fine").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire inserts over a common duration"]
async fn profile_fixed_table_duration() {
    qualify_fixed_table("duration").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire point reads concurrent with counter updates"]
async fn profile_fixed_table_mixed() {
    qualify_fixed_table("mixed").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire updates on disjoint keys"]
async fn profile_fixed_table_disjoint() {
    qualify_fixed_table("disjoint").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fixed-table pgwire updates contending for one key"]
async fn profile_fixed_table_hot_key() {
    qualify_fixed_table("hot-key").await;
}

async fn qualify_fixed_table(workload: &str) {
    let config = ServerConfig { maximum_connections: 256, ..ServerConfig::default() };
    let args = ["writer_qualification.py", "LOOPBACK", "--fixed-table", workload];
    run_fixed_table(config, &args, Duration::from_secs(2 * 60 * 60)).await;
}

async fn fixed_table_profile(config: ServerConfig, rounds: &str, writes: &str, clients: &[&str]) {
    let mut args = vec![
        "commit_profile.py", "LOOPBACK", "--fixed-table", "--rounds", rounds, "--writes", writes, "--samples", "24", "--clients",
    ];
    args.extend_from_slice(clients);
    run_fixed_table(config, &args, Duration::from_secs(600)).await;
}

async fn run_fixed_table(config: ServerConfig, args: &[&str], timeout: Duration) {
    let clock = rtdb_effects::system::wall();
    let cell = fixtures::hosted_cell::HostedCell::placed(Arc::clone(&clock));
    let running = Running::start_on(
        clock, cell, config, support::Front::Plain, AuthConfig::InsecureLocalRoot, None, |_| {}, 0,
    ).await;
    let start = rtdb_effects::system::wall().now().as_micros();
    let elapsed = tokio::time::Instant::now();
    tokio::select! {
        () = run_profile(&running, args, timeout) => {}
        () = async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                running.advance_keeper_clock(start + i64::try_from(elapsed.elapsed().as_micros()).unwrap());
            }
        } => unreachable!(),
    }
    running.stop().await;
}

/// A server on virtual time over a cell on it, with a client on a stream in memory, and `notes` with two rows in a search
/// index whose next read takes as long as a test says.
async fn long_reads(effects: &rtdb_effects::Effects) -> (Running, Arc<fixtures::lost_file::TakesLong>) {
    let wall = Arc::clone(effects.wall());
    let cell = fixtures::hosted_cell::HostedCell::simulated(
        Arc::new({ let wall = Arc::clone(&wall); move || Timestamp(wall.now().as_micros()) }),
        effects, fixtures::hosted_cell::DEFAULT_MEMORY_BYTES, None,
    );
    let (reads, side_indexes) = fixtures::lost_file::long_search();
    let running = Running::start_on(wall, cell, ServerConfig::default(), support::Front::Plain, AuthConfig::InsecureLocalRoot, None, |services| {
        services.monotonic = Arc::clone(effects.monotonic());
        services.entropy = Some(Arc::clone(effects.entropy()));
        services.cpu = effects.cpu().cloned();
        services.side_indexes = Arc::new(side_indexes);
    }, 0).await;
    let mut client = in_memory_client(&running).await;
    for sql in ["CREATE SEARCH INDEX notes_title ON notes (title)", "INSERT INTO notes (_id, title) VALUES (1, 'note one'), (2, 'note two')"] {
        assert_eq!(tags(&client.query(sql).await), b"CZ", "{sql}");
    }
    running.flush().await;
    (running, reads)
}

async fn in_memory_client(running: &Running) -> Client<tokio::io::DuplexStream> { client_over(running, 1 << 16).await }

/// A client whose stream holds `capacity` bytes each way.
async fn client_over(running: &Running, capacity: usize) -> Client<tokio::io::DuplexStream> {
    let (near, far) = tokio::io::duplex(capacity);
    let peer = rtdb_net::NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 5432).into());
    running.server.serve_connection(rtdb_net::NetStream::plain(far, peer, running.node.monotonic())).unwrap();
    Client::startup_on(near, "rtdb", "rtdb", None, None).await
        .unwrap_or_else(|error| panic!("Startup failed: {}", String::from_utf8_lossy(&error)))
}

fn on_virtual_time<F: std::future::Future<Output = ()>>(test: impl FnOnce(rtdb_effects::Effects) -> F) {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    let epoch = logkeeper_effects::WallTime::from_micros(1_000_000);
    let det = DeterministicEffects::with_host_sockets(Seed(14), epoch, FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(Box::pin(test(effects)));
}

const LONG_READ: &str = "SELECT _id FROM notes WHERE MATCH(title, 'note') ORDER BY _id";

#[test]
fn a_statement_longer_than_a_held_read_goes_unjudged_passes_and_its_transaction_commits() {
    on_virtual_time(|effects| async move {
        let (running, reads) = long_reads(&effects).await;
        let mut client = in_memory_client(&running).await;
        assert_eq!(tags(&client.query("BEGIN").await), b"CZ");
        assert_eq!(rows(&client.query("SELECT count(*) FROM notes").await), [[Some(b"2".to_vec())]]);
        let long = 3 * rtdb_session::HeldJudgement::UNJUDGED;
        reads.next_takes(long);
        let started = effects.monotonic().now();
        client.send(b'Q', &cstring(LONG_READ)).await;
        tokio::time::sleep(long + Duration::from_secs(5)).await;
        let answer = client.through(b'Z').await;
        assert_eq!(reads.begun.load(std::sync::atomic::Ordering::SeqCst), 1, "the statement took the long read");
        assert!(effects.monotonic().now().saturating_duration_since(started) >= long);
        assert_eq!(rows(&answer), [[Some(b"1".to_vec())], [Some(b"2".to_vec())]]);
        assert_eq!(answer.last().unwrap().1, b"T", "the transaction is open after it");
        assert_eq!(tags(&client.query("INSERT INTO notes (_id, title) VALUES (3, 'later')").await), b"CZ");
        let committed = client.query("COMMIT").await;
        assert_eq!((tags(&committed), committed.last().unwrap().1.as_slice()), (b"CZ".to_vec(), b"I".as_slice()));
        assert_eq!(rows(&client.query("SELECT count(*) FROM notes").await), [[Some(b"3".to_vec())]]);
        drop(client);
        running.stop().await;
    });
}

#[test]
fn an_erase_that_runs_out_during_a_long_statement_ends_it_and_asks_for_a_new_transaction() {
    on_virtual_time(|effects| async move {
        let (running, reads) = long_reads(&effects).await;
        let mut client = in_memory_client(&running).await;
        let mut eraser = in_memory_client(&running).await;
        assert_eq!(tags(&client.query("BEGIN").await), b"CZ");
        assert_eq!(rows(&client.query("SELECT count(*) FROM notes").await), [[Some(b"2".to_vec())]]);
        reads.next_takes(Duration::from_secs(3600));
        client.send(b'Q', &cstring(LONG_READ)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(reads.begun.load(std::sync::atomic::Ordering::SeqCst), 1, "the statement is in the long read");
        assert_eq!(tags(&eraser.query("ERASE FROM notes WHERE _id = 1").await), b"CZ");
        let erased_by = Timestamp(effects.wall().now().as_micros());
        running.advance_keeper_clock(fixtures::lineage::erase_serve_cutoff(erased_by).0);
        tokio::time::sleep(rtdb_session::HeldJudgement::EVERY + Duration::from_secs(5)).await;
        let answer = client.through(b'Z').await;
        let (_, refusal) = answer.iter().find(|frame| frame.0 == b'E').expect("the statement is ended");
        assert_eq!(error_fields(refusal).0, "40001");
        assert!(rows(&answer).is_empty());
        assert_eq!(answer.last().unwrap().1, b"E", "its transaction has failed");
        let ended = client.query("ROLLBACK").await;
        assert_eq!((tags(&ended), ended.last().unwrap().1.as_slice()), (b"CZ".to_vec(), b"I".as_slice()));
        drop((client, eraser));
        running.stop().await;
    });
}

#[test]
fn a_repeatable_read_that_an_erase_overtook_is_told_once_to_begin_a_new_transaction() {
    on_virtual_time(|effects| async move {
        const COUNT: &str = "SELECT count(*) FROM notes";
        let (running, _) = long_reads(&effects).await;
        let mut asks = in_memory_client(&running).await;
        let mut waits = in_memory_client(&running).await;
        let mut commits = in_memory_client(&running).await;
        let mut eraser = in_memory_client(&running).await;
        for client in [&mut asks, &mut waits, &mut commits] {
            assert_eq!(tags(&client.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await), b"CZ");
            assert_eq!(rows(&client.query(COUNT).await), [[Some(b"2".to_vec())]]);
        }
        assert_eq!(tags(&commits.query("INSERT INTO notes (_id, title) VALUES (3, 'refused')").await), b"CZ");
        assert_eq!(tags(&eraser.query("ERASE FROM notes WHERE _id = 1").await), b"CZ");
        let erased_by = Timestamp(effects.wall().now().as_micros());
        running.advance_keeper_clock(fixtures::lineage::erase_serve_cutoff(erased_by).0);

        let refused = |answer: Vec<(u8, Vec<u8>)>, phase: &[u8]| {
            assert_eq!((tags(&answer), answer.last().unwrap().1.as_slice()), (b"EZ".to_vec(), phase));
            let (state, message, detail) = error_fields(&answer[0].1);
            assert_eq!((state.as_str(), &detail["code"]), ("40001", &serde_json::json!("rtdb.session/serialization-failure")));
            assert!(message.contains("begin a new one"), "{message}");
        };
        refused(asks.query(COUNT).await, b"E");
        let aborted = asks.query(COUNT).await;
        assert_eq!(error_fields(&aborted[0].1).2["code"], "rtdb.session/tx-failed", "the client was told already");
        let ended = asks.query("COMMIT").await;
        assert_eq!((tags(&ended), ended[0].1.as_slice()), (b"CZ".to_vec(), b"ROLLBACK\0".as_slice()));
        assert_eq!(tags(&asks.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await), b"CZ");
        assert_eq!(rows(&asks.query(COUNT).await), [[Some(b"1".to_vec())]], "a new transaction reads on");
        assert_eq!(asks.query("COMMIT").await[0].1, b"COMMIT\0");

        tokio::time::sleep(rtdb_session::HeldJudgement::EVERY + Duration::from_secs(5)).await;
        refused(waits.query(";").await, b"E");
        assert_eq!(tags(&waits.query(";").await), b"IZ", "the client was told already");
        assert_eq!(waits.query("ROLLBACK").await.last().unwrap().1, b"I");
        refused(commits.query("COMMIT").await, b"I");
        assert_eq!(rows(&commits.query(COUNT).await), [[Some(b"1".to_vec())]], "nothing of it was written");
        drop((asks, waits, commits, eraser));
        running.stop().await;
    });
}

/// The client keeps its transaction open and the server busy, so the server never waits for its next message. It waits for
/// the client to take an answer, and the read goes at its next judgement and not after the time that an unread answer has.
#[test]
fn an_erase_that_runs_out_while_a_client_sends_and_never_reads_ends_its_connection() {
    on_virtual_time(|effects| async move {
        let (running, _) = long_reads(&effects).await;
        let mut client = client_over(&running, 1 << 10).await;
        let mut eraser = in_memory_client(&running).await;
        assert_eq!(tags(&client.query("BEGIN").await), b"CZ");
        assert_eq!(rows(&client.query("SELECT count(*) FROM notes").await), [[Some(b"2".to_vec())]]);
        let text = cstring("SET TIME ZONE 'UTC'");
        let mut statement = vec![b'Q'];
        statement.extend_from_slice(&(text.len() as i32 + 4).to_be_bytes());
        statement.extend_from_slice(&text);
        let sends = async {
            while client.stream.write_all(&statement).await.is_ok() {}
            effects.monotonic().now()
        };
        let erases = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(tags(&eraser.query("ERASE FROM notes WHERE _id = 1").await), b"CZ");
            let erased_by = Timestamp(effects.wall().now().as_micros());
            running.advance_keeper_clock(fixtures::lineage::erase_serve_cutoff(erased_by).0);
            assert_eq!(running.server.status().active_connections, 2, "nothing ended the client before");
            effects.monotonic().now()
        };
        let (ended, run_out) = tokio::join!(sends, erases);
        assert!(ended.saturating_duration_since(run_out) <= rtdb_session::HeldJudgement::EVERY + Duration::from_secs(1));
        let mut unread = Vec::new();
        let _ = client.stream.read_to_end(&mut unread).await;
        assert!(unread.len() <= 1 << 10, "only what the stream already held");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(running.server.status().active_connections, 1, "its session went with its connection");
        assert_eq!(rows(&eraser.query("SELECT _id FROM notes").await), [[Some(b"2".to_vec())]]);
        drop((client, eraser));
        running.stop().await;
    });
}
