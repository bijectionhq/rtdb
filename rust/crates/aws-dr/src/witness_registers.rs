//! The recovery witness registers on an Amazon DynamoDB global table in multi-Region strong consistency.
//!
//! One item per register: the string partition key `key`, the numeric `version` and the binary `value`.
//! Reads are `GetItem` with `ConsistentRead`, so a replica that cannot reach another region refuses rather than
//! answering an older item. Writes are single-item `PutItem` under a condition on the item's version.
//! The adapter never issues transactions, never relies on TTL and keeps no local index, none of which MRSC supports.
//! A failed condition is a definitive refusal. Every other write failure, including `ReplicatedWriteConflictException`
//! from a concurrent write in another region, leaves the outcome unknown for the protocol to settle by reading.

#![allow(clippy::disallowed_types, reason = "DynamoDB returns a hash map. Admission reads named fields and the count only.")]

#[path = "witness_registers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_registers_step;
use witness_registers_step as step;

use std::{collections::HashMap, num::NonZeroU64};

use async_trait::async_trait;
use aws_sdk_dynamodb::{Client, operation::put_item::PutItemError, primitives::Blob, types::AttributeValue};
use rtdb_domain::witness_key::WitnessKey;
use rtdb_dr_recovery::family_head::recovery::witness::{Put, Stored, WitnessRegisters};
use rtdb_value::error::{Anomaly, Result};

use crate::acts;

const KEY: &str = "key";
const VERSION: &str = "version";
const VALUE: &str = "value";

/// The witness table as one region's replica serves it. The client must be configured for that region.
pub struct DynamoWitnessRegisters {
    client: Client,
    table: String,
}

impl DynamoWitnessRegisters {
    pub fn new(client: Client, table: impl rtdb_value::error::Wording) -> Self {
        Self { client, table: table.worded() }
    }
}

#[async_trait]
impl WitnessRegisters for DynamoWitnessRegisters {
    async fn get(&self, key: &WitnessKey) -> Result<Option<Stored>> {
        let output = acts::get_item(&self.client)
            .table_name(&self.table)
            .key(KEY, AttributeValue::S(key.as_str().to_owned()))
            .consistent_read(true)
            .send()
            .await
            .map_err(|error| Anomaly::from_code(crate::errors::WITNESS, format!("Witness read failed: {error}")))?;
        output.item().map(|item| decode_item(key.as_str(), item)).transpose()
    }

    async fn put(&self, key: &WitnessKey, expected: Option<NonZeroU64>, value: &[u8]) -> Result<Put> {
        let next = step::next(expected.map(NonZeroU64::get)).and_then(NonZeroU64::new)
            .ok_or_else(|| Anomaly::from_code(crate::errors::WITNESS_ANSWER, "Witness version exhausted"))?;
        let request = acts::put_item(&self.client)
            .table_name(&self.table)
            .item(KEY, AttributeValue::S(key.as_str().to_owned()))
            .item(VERSION, AttributeValue::N(next.get().to_string()))
            .item(VALUE, AttributeValue::B(Blob::new(value.to_vec())))
            .expression_attribute_names("#key", KEY);
        let request = match expected {
            None => request.condition_expression("attribute_not_exists(#key)"),
            Some(version) => request
                .condition_expression("#version = :expected")
                .expression_attribute_names("#version", VERSION)
                .expression_attribute_values(":expected", AttributeValue::N(version.get().to_string())),
        };
        // One send. The SDK resends after a timeout or a `5xx`, when the first send may have landed. The resend then fails its
        // own condition, and the landed write would be reported as refused.
        let once = aws_sdk_dynamodb::config::Builder::new()
            .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled());
        match request.customize().config_override(once).send().await {
            Ok(_) => Ok(Put::Applied),
            Err(error) if matches!(error.as_service_error(), Some(PutItemError::ConditionalCheckFailedException(_))) => {
                Ok(Put::Refused)
            }
            Err(error) => Err(Anomaly::from_code(crate::errors::WITNESS, format!("Witness write outcome unknown: {error}"))
                .with_prior_use_unknown()),
        }
    }
}

fn item_version(field: Option<&AttributeValue>) -> Option<NonZeroU64> {
    let digits = field?.as_n().ok()?;
    if !step::version_syntax(digits.as_bytes().first().copied(), digits.bytes().all(step::digit)) {
        return None;
    }
    NonZeroU64::new(digits.parse().ok()?)
}

/// Decode one item the witness wrote: its own key, a positive decimal version and a binary value.
fn decode_item(key: &str, item: &HashMap<String, AttributeValue>) -> Result<Stored> {
    let answer = |message: &'static str| Anomaly::from_code(crate::errors::WITNESS_ANSWER, message);
    let stored_key = item.get(KEY).and_then(|stored| stored.as_s().ok()).map(String::as_str);
    if !step::shape(item.len(), stored_key == Some(key)) {
        return Err(answer("A witness item has another key or unknown attributes"));
    }
    let version = item_version(item.get(VERSION))
        .ok_or_else(|| answer("A witness item has no positive version"))?;
    let value = step::binary(item.get(VALUE).and_then(|stored| stored.as_b().ok()))
        .map_err(|()| answer("A witness item has no binary value"))?;
    Ok(Stored { version, value: value.as_ref().to_vec() })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(key: &str, version: &str) -> HashMap<String, AttributeValue> {
        HashMap::from([
            (KEY.to_owned(), AttributeValue::S(key.to_owned())),
            (VERSION.to_owned(), AttributeValue::N(version.to_owned())),
            (VALUE.to_owned(), AttributeValue::B(Blob::new(b"record".to_vec()))),
        ])
    }

    #[test]
    fn only_the_exact_witness_item_shape_decodes() {
        let key = "cell/00";
        assert_eq!(decode_item(key, &item("cell/00", "7")).unwrap(), Stored {
            version: NonZeroU64::new(7).unwrap(), value: b"record".to_vec(),
        });
        for (stored_key, version) in [("cell/01", "7"), ("cell/00", "0"), ("cell/00", "07"), ("cell/00", "-1"), ("cell/00", "1.5")] {
            assert!(decode_item(key, &item(stored_key, version)).is_err());
        }
        let mut extra = item("cell/00", "7");
        extra.insert("ttl".to_owned(), AttributeValue::N("1".to_owned()));
        assert!(decode_item(key, &extra).is_err());
    }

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
}
