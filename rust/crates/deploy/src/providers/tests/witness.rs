//! Recovery over the deployment's DynamoDB register adapter.

use std::num::NonZeroU64;

use aws_sdk_dynamodb::Client;
use crate::aws_dr::witness_registers::DynamoWitnessRegisters;
use rtdb_value::error::Result;

/// What the table does with the first write it receives. It answers every other request as DynamoDB does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FirstWrite {
    /// It applies, and the connection closes before the answer.
    AppliedReplyLost,
    /// It applies, and the answer is a server error.
    AppliedServerError,
    /// It does not apply, and the answer is a server error.
    DroppedServerError,
}

/// The one register of the table, and how often it was written and read.
#[derive(Default)]
struct Table {
    item: Option<serde_json::Value>,
    puts: usize,
    gets: usize,
}

/// The status and body that answer one request, or `None` where its reply is lost.
fn answer(table: &std::sync::Mutex<Table>, first: FirstWrite, head: &str, body: &[u8]) -> Option<(&'static str, String)> {
    const SERVER_ERROR: (&str, &str) = ("500 Internal Server Error", r#"{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"lost"}"#);
    let mut table = table.lock().unwrap();
    let request: serde_json::Value = serde_json::from_slice(body).unwrap();
    if head.contains("dynamodb_20120810.getitem") {
        table.gets += 1;
        assert_eq!(request["ConsistentRead"], true);
        let found = table.item.as_ref().map_or_else(|| serde_json::json!({}), |item| serde_json::json!({ "Item": item }));
        return Some(("200 OK", found.to_string()));
    }
    assert!(head.contains("dynamodb_20120810.putitem"), "{head}");
    table.puts += 1;
    let scripted = (table.puts == 1).then_some(first);
    let held = table.item.as_ref().map(|item| item["version"]["N"].clone());
    let admitted = match request["ConditionExpression"].as_str().unwrap() {
        "attribute_not_exists(#key)" => held.is_none(),
        _ => held.as_ref() == Some(&request["ExpressionAttributeValues"][":expected"]["N"]),
    };
    if !admitted {
        return Some(("400 Bad Request",
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"The conditional request failed"}"#.to_owned()));
    }
    if scripted != Some(FirstWrite::DroppedServerError) { table.item = Some(request["Item"].clone()); }
    match scripted {
        None => Some(("200 OK", "{}".to_owned())),
        Some(FirstWrite::AppliedReplyLost) => None,
        Some(FirstWrite::AppliedServerError | FirstWrite::DroppedServerError) => Some((SERVER_ERROR.0, SERVER_ERROR.1.to_owned())),
    }
}

/// Enrolls one Cell through a table that treats the first write as `first` says, twice where the first call fails.
/// Returns the first outcome with the writes and reads it took, and the writes of both calls.
async fn enrolled(first: FirstWrite) -> (Result<()>, (usize, usize), usize) {
    use std::{sync::{Arc, Mutex}, time::Duration};
    use aws_sdk_dynamodb::config::{BehaviorVersion, Region};
    use rtdb_dr_recovery::family_head::recovery::witness::{RecoveryWitness, WitnessTime};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut listener, acceptance, http, origin) = rtdb_outbound::test_support::memory_origin("dynamodb.example").await;
    let table = Arc::new(Mutex::new(Table::default()));
    let serve = async {
        let acceptance = Arc::new(acceptance);
        let mut connections = tokio::task::JoinSet::new();
        while let Ok(accepted) = listener.accept().await {
            let (acceptance, table) = (Arc::clone(&acceptance), Arc::clone(&table));
            connections.spawn(async move {
                let mut connection = accepted.secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
                loop {
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") {
                        let Ok(byte) = connection.read_u8().await else { return };
                        head.push(byte);
                    }
                    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                    let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                    let mut body = vec![0; size];
                    connection.read_exact(&mut body).await.unwrap();
                    let Some((status, body)) = answer(&table, first, &head, &body) else { return };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: {}\r\n\r\n{body}", body.len(),
                    );
                    connection.write_all(response.as_bytes()).await.unwrap();
                }
            });
        }
    };
    let enroll = async {
        let client = Client::from_conf(aws_sdk_dynamodb::config::Builder::new()
            .behavior_version(BehaviorVersion::latest()).region(Region::new("us-east-1")).endpoint_url(origin).http_client(http)
            .credentials_provider(aws_credential_types::Credentials::new("fixture", "test-secret", None, None, "test"))
            .build());
        let witness = RecoveryWitness::new(
            Arc::new(DynamoWitnessRegisters::new(client, "witness")),
            WitnessTime::new(rtdb_effects::manual::FixedWall::at_micros(1_000_000), Duration::ZERO),
        );
        let generation = NonZeroU64::MIN;
        let outcome = witness.enroll_cell("cell", uuid::Uuid::from_u128(7), generation).await;
        let used = { let table = table.lock().unwrap(); (table.puts, table.gets) };
        // The record is there in the end, whatever the first call could say.
        witness.enroll_cell("cell", uuid::Uuid::from_u128(7), generation).await.unwrap();
        assert!(table.lock().unwrap().item.is_some());
        (outcome, used)
    };
    let (outcome, used) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! { () = serve => unreachable!("the table keeps listening"), done = enroll => done }
    }).await.unwrap();
    let puts = table.lock().unwrap().puts;
    (outcome, used, puts)
}

/// The write applies and its reply is lost. The put is sent once, and the read that follows finds these exact bytes, so
/// the caller hears that the record stands. A resend would be refused by its own condition.
#[tokio::test]
async fn a_witness_put_whose_reply_is_lost_is_sent_once_and_settled_by_reading_it_back() {
    for first in [FirstWrite::AppliedReplyLost, FirstWrite::AppliedServerError] {
        let (outcome, used, puts) = enrolled(first).await;
        assert!(outcome.is_ok(), "{first:?}: {outcome:?}");
        assert_eq!(used, (1, 2), "{first:?}: one write, the read before it and the read that settles it");
        assert_eq!(puts, 1, "{first:?}: a repeated call finds the record");
    }
}

/// The same error over a write that did not apply. The read finds nothing, which proves nothing about a write that may
/// still land, so the outcome stays unknown and the caller repeats the call.
#[tokio::test]
async fn a_witness_put_that_is_not_found_afterwards_stays_unknown() {
    let (outcome, used, puts) = enrolled(FirstWrite::DroppedServerError).await;
    assert!(outcome.unwrap_err().prior_use_unknown());
    assert_eq!((used, puts), ((1, 2), 2));
}
