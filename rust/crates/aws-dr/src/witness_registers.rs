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
use rtdb_domain::witness::{Put, Stored, WitnessRegisters};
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
}
