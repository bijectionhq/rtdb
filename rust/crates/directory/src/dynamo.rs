//! The production table: one DynamoDB table in one region, on-demand capacity.
//!
//! Item layout:
//! - partition key `pk`, sort key `sk`. A member `member#<pool>#<node>` is stored at
//!   `pk = member#<pool>`, `sk = <node>`, so a pool's members are one query. Every other key is stored
//!   whole in `pk`, with `sk = "-"`. Every `pk` therefore starts with the class and then the pool or the
//!   storage domain, which is what IAM leading-key conditions match;
//! - `record`: the value as JSON; `version`: bumped by every applied put;
//! - routes add `epoch`, the condition attribute of `Condition::Epoch`;
//! - due items add `due_shard = <domain>#<bucket>` and `due_at`, the keys of the sparse `due` index, and `Owed` items
//!   add `through`, the condition attribute of `Condition::Through` (an item written without it reads as 0);
//! - members add `ttl` in seconds, so DynamoDB removes lapsed advertisements. That is cleanup only:
//!   readers filter on `expires_at` by their own clock.
//!
//! Single-key writes are one conditional `UpdateItem` or `DeleteItem`; batches are one
//! `TransactWriteItems`. A failed condition returns the stored item.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, Delete, GlobalSecondaryIndex, IndexStatus, KeySchemaElement, KeyType, Projection,
    ProjectionType, ReturnValue, ReturnValuesOnConditionCheckFailure, ScalarAttributeType, TableStatus, TimeToLiveSpecification,
    TransactWriteItem, Update,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::{
    Condition, Domain, DueItem, DueKey, Key, Millis, MemberItem, NodeId, Obligation, Pool, Read, Stored, Table, Transacted, Value,
    Versioned, Write, Written, check_write, outcome_unknown,
};

type Item = HashMap<String, AttributeValue>;

const PK: &str = "pk";
const SK: &str = "sk";
const WHOLE: &str = "-";
const RECORD: &str = "record";
const VERSION: &str = "version";
const EPOCH: &str = "epoch";
const DUE_SHARD: &str = "due_shard";
const DUE_AT: &str = "due_at";
const THROUGH: &str = "through";
const TTL: &str = "ttl";
/// The sparse index over due items: partition `due_shard`, sort `due_at`.
pub const DUE_INDEX: &str = "due";

/// How many times a batch is retried when DynamoDB cancels it for a concurrent transaction.
const TRANSACTION_RETRIES: usize = 8;

pub struct DynamoTable {
    client: Client,
    table: String,
}

impl DynamoTable {
    pub fn new(client: Client, table: impl Into<String>) -> Self { Self { client, table: table.into() } }

    pub fn from_sdk_config(config: &aws_types::SdkConfig, table: impl Into<String>) -> Self { Self::new(Client::new(config), table) }

    /// A table on DynamoDB Local at `endpoint`, with static dummy credentials.
    pub fn local(endpoint: &str, table: impl Into<String>) -> Self { Self::new(Self::local_client(endpoint), table) }

    /// A client for DynamoDB Local at `endpoint`, with static dummy credentials.
    pub fn local_client(endpoint: &str) -> Client {
        use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url(endpoint)
            .credentials_provider(Credentials::new("local", "local", None, None, "rtdb-directory"))
            .build();
        Client::from_conf(config)
    }

    pub fn table(&self) -> &str { &self.table }

    /// Creates the table, its due index and its TTL if missing, then waits until they are active.
    /// For tests and local cells; production tables belong to the cell's infrastructure code.
    pub async fn create_table(&self) -> Result<()> {
        let range = |name: &str| KeySchemaElement::builder().attribute_name(name).key_type(KeyType::Range).build().map_err(build_fault);
        let hash = |name: &str| KeySchemaElement::builder().attribute_name(name).key_type(KeyType::Hash).build().map_err(build_fault);
        let due = GlobalSecondaryIndex::builder().index_name(DUE_INDEX)
            .key_schema(hash(DUE_SHARD)?).key_schema(range(DUE_AT)?)
            .projection(Projection::builder().projection_type(ProjectionType::All).build())
            .build().map_err(build_fault)?;
        let created = self.client.create_table().table_name(&self.table)
            .attribute_definitions(attribute_definition(PK, ScalarAttributeType::S)?)
            .attribute_definitions(attribute_definition(SK, ScalarAttributeType::S)?)
            .attribute_definitions(attribute_definition(DUE_SHARD, ScalarAttributeType::S)?)
            .attribute_definitions(attribute_definition(DUE_AT, ScalarAttributeType::N)?)
            .key_schema(hash(PK)?).key_schema(range(SK)?)
            .global_secondary_indexes(due)
            .billing_mode(BillingMode::PayPerRequest)
            .send().await;
        match created {
            Ok(_) => {}
            Err(error) if error.as_service_error().is_some_and(|service| service.is_resource_in_use_exception()) => {}
            Err(error) => return Err(sdk_anomaly("CreateTable", error)),
        }
        self.await_active().await?;
        let ttl = TimeToLiveSpecification::builder().enabled(true).attribute_name(TTL).build().map_err(build_fault)?;
        match self.client.update_time_to_live().table_name(&self.table).time_to_live_specification(ttl).send().await {
            Ok(_) => Ok(()),
            // Already enabled.
            Err(error) if error.as_service_error().and_then(|service| service.code()) == Some("ValidationException") => Ok(()),
            Err(error) => Err(sdk_anomaly("UpdateTimeToLive", error)),
        }
    }

    async fn await_active(&self) -> Result<()> {
        for _ in 0..600 {
            let described = self.client.describe_table().table_name(&self.table).send().await.map_err(|error| sdk_anomaly("DescribeTable", error))?;
            let description = described.table();
            let table_active = description.and_then(|table| table.table_status()) == Some(&TableStatus::Active);
            let indexes_active = description.map(|table| table.global_secondary_indexes()).unwrap_or_default().iter()
                .all(|index| index.index_status() == Some(&IndexStatus::Active));
            if table_active && indexes_active { return Ok(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/table-not-active", format!("DynamoDB table {} did not become active", self.table)))
    }
}

// ---------------------------------------------------------------------------------------------
// Item encoding

fn primary_key(key: &Key) -> Result<Item> {
    let encoded = key.encode()?;
    let (pk, sk) = match key {
        Key::Member { node, .. } | Key::Worker { node, .. } => {
            let pk = encoded.strip_suffix(&format!("#{node}")).expect("a member key ends with its node").to_owned();
            (pk, node.as_str().to_owned())
        }
        _ => (encoded, WHOLE.to_owned()),
    };
    Ok(HashMap::from([(PK.to_owned(), AttributeValue::S(pk)), (SK.to_owned(), AttributeValue::S(sk))]))
}

fn decode_key(item: &Item) -> Result<Key> {
    let pk = string_attribute(item, PK)?;
    match string_attribute(item, SK)? {
        sk if pk.starts_with("member#") || pk.starts_with("worker#") => Key::parse(&format!("{pk}#{sk}")),
        WHOLE => Key::parse(pk),
        sk => Key::parse(&format!("{pk}#{sk}")),
    }
}

fn decode_stored(item: &Item) -> Result<Stored> {
    let value = serde_json::from_str(string_attribute(item, RECORD)?).map_err(|error| Anomaly::fault("rtdb.directory/decode", error.to_string()))?;
    Ok(Stored { value, version: number_attribute(item, VERSION)? })
}

fn string_attribute<'a>(item: &'a Item, name: &str) -> Result<&'a str> {
    match item.get(name) {
        Some(AttributeValue::S(value)) => Ok(value),
        _ => Err(Anomaly::fault("rtdb.directory/item", format!("A table item has no string attribute {name}"))),
    }
}

fn number_attribute(item: &Item, name: &str) -> Result<u64> {
    match item.get(name) {
        Some(AttributeValue::N(value)) => value.parse().map_err(|_| Anomaly::fault("rtdb.directory/item", format!("A table item's {name} is not a u64: {value}"))),
        _ => Err(Anomaly::fault("rtdb.directory/item", format!("A table item has no number attribute {name}"))),
    }
}

fn number(value: impl ToString) -> AttributeValue { AttributeValue::N(value.to_string()) }

/// One expression with its placeholders. DynamoDB refuses unused or empty placeholder maps.
#[derive(Default)]
struct Expression {
    update: Option<String>,
    condition: Option<String>,
    names: HashMap<String, String>,
    values: Item,
}

impl Expression {
    fn name(&mut self, placeholder: &str, attribute: &str) -> &mut Self {
        self.names.insert(placeholder.to_owned(), attribute.to_owned());
        self
    }

    fn value(&mut self, placeholder: &str, value: AttributeValue) -> &mut Self {
        self.values.insert(placeholder.to_owned(), value);
        self
    }

    fn names(&self) -> Option<HashMap<String, String>> { (!self.names.is_empty()).then(|| self.names.clone()) }

    fn values(&self) -> Option<Item> { (!self.values.is_empty()).then(|| self.values.clone()) }
}

fn put_expression(key: &Key, condition: Condition, value: &Value) -> Result<Expression> {
    check_write(key, condition, Some(value))?;
    let record = serde_json::to_string(value).map_err(|error| Anomaly::fault("rtdb.directory/encode", error.to_string()))?;
    let mut expression = Expression::default();
    expression.name("#record", RECORD).name("#v", VERSION)
        .value(":record", AttributeValue::S(record)).value(":zero", number(0)).value(":one", number(1));
    let mut update = String::from("SET #record = :record, #v = if_not_exists(#v, :zero) + :one");
    match value {
        Value::Route(route) => {
            expression.name("#epoch", EPOCH).value(":epoch", number(route.epoch));
            update.push_str(", #epoch = :epoch");
        }
        Value::Due(due) => {
            let Key::Due(due_key) = key else { unreachable!("check_write matched the classes") };
            expression.name("#shard", DUE_SHARD).name("#due", DUE_AT)
                .value(":shard", AttributeValue::S(format!("{}#{}", due_key.domain, due_key.bucket)))
                .value(":due", number(due.due_at));
            update.push_str(", #shard = :shard, #due = :due");
            if let Obligation::Owed { through, .. } = &due.obligation {
                expression.name("#through", THROUGH).value(":written_through", number(*through));
                update.push_str(", #through = :written_through");
            }
        }
        Value::Member(member) => {
            expression.name("#ttl", TTL).value(":ttl", number(ttl_seconds(member.expires_at)));
            update.push_str(", #ttl = :ttl");
        }
        Value::Name(_) => {}
    }
    expression.update = Some(update);
    expression.condition = condition_expression(&mut expression, condition);
    Ok(expression)
}

fn delete_expression(key: &Key, condition: Condition) -> Result<Expression> {
    check_write(key, condition, None)?;
    let mut expression = Expression::default();
    expression.condition = condition_expression(&mut expression, condition);
    Ok(expression)
}

fn condition_expression(expression: &mut Expression, condition: Condition) -> Option<String> {
    match condition {
        Condition::Absent => {
            expression.name("#pk", PK);
            Some("attribute_not_exists(#pk)".to_owned())
        }
        Condition::Version(version) => {
            expression.name("#v", VERSION).value(":expected", number(version));
            Some("#v = :expected".to_owned())
        }
        // `:epoch` and `#epoch` come from the route's SET clause.
        Condition::Epoch => {
            expression.name("#pk", PK);
            Some("attribute_not_exists(#pk) OR #epoch <= :epoch".to_owned())
        }
        // An item written before `through` existed has no such attribute and reads as 0.
        Condition::Through(through) => {
            expression.name("#pk", PK).name("#through", THROUGH).value(":through", number(through));
            Some("attribute_not_exists(#pk) OR attribute_not_exists(#through) OR #through <= :through".to_owned())
        }
        Condition::Always => None,
    }
}

fn ttl_seconds(expires_at: Millis) -> i64 { expires_at.div_euclid(1000) + 1 }

// ---------------------------------------------------------------------------------------------
// Errors

fn attribute_definition(name: &str, kind: ScalarAttributeType) -> Result<AttributeDefinition> {
    AttributeDefinition::builder().attribute_name(name).attribute_type(kind).build().map_err(build_fault)
}

fn build_fault(error: aws_sdk_dynamodb::error::BuildError) -> Anomaly { Anomaly::fault("rtdb.directory/dynamodb-request", error.to_string()) }

/// Whether the write may have applied although the call failed.
fn write_error_is_unknown<E: ProvideErrorMetadata, R>(error: &SdkError<E, R>) -> bool {
    match error {
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_) => true,
        SdkError::ServiceError(service) => matches!(service.err().code(), Some("InternalServerError" | "ServiceUnavailable") | None),
        SdkError::ConstructionFailure(_) => false,
        _ => true,
    }
}

fn write_anomaly<E, R>(operation: &str, error: SdkError<E, R>) -> Anomaly
where E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static, R: std::fmt::Debug {
    if write_error_is_unknown(&error) {
        outcome_unknown(format!("DynamoDB {operation} may have applied: {}", DisplayErrorContext(&error)))
    } else {
        sdk_anomaly(operation, error)
    }
}

fn sdk_anomaly<E, R>(operation: &str, error: SdkError<E, R>) -> Anomaly
where E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static, R: std::fmt::Debug {
    let category = match &error {
        SdkError::ServiceError(service) => match service.err().code() {
            Some("ThrottlingException" | "ProvisionedThroughputExceededException" | "RequestLimitExceeded" | "TransactionConflictException"
                | "TransactionInProgressException") => AnomalyCategory::Busy,
            Some("InternalServerError" | "ServiceUnavailable") => AnomalyCategory::Unavailable,
            Some("ResourceNotFoundException") => AnomalyCategory::Incorrect,
            _ => AnomalyCategory::Fault,
        },
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_) => AnomalyCategory::Unavailable,
        _ => AnomalyCategory::Fault,
    };
    Anomaly::new(category, "rtdb.directory/dynamodb", format!("DynamoDB {operation} failed: {}", DisplayErrorContext(&error)))
}

fn conflict(item: Option<&Item>) -> Result<Option<Stored>> { item.map(decode_stored).transpose() }

// ---------------------------------------------------------------------------------------------
// The register interface

#[async_trait]
impl Table for DynamoTable {
    async fn get(&self, key: &Key, read: Read) -> Result<Option<Stored>> {
        let output = self.client.get_item().table_name(&self.table).set_key(Some(primary_key(key)?))
            .consistent_read(read == Read::Consistent).send().await
            .map_err(|error| sdk_anomaly("GetItem", error))?;
        output.item.as_ref().map(decode_stored).transpose()
    }

    async fn put_if(&self, key: &Key, condition: Condition, value: Value) -> Result<Written> {
        use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
        let expression = put_expression(key, condition, &value)?;
        let sent = self.client.update_item().table_name(&self.table).set_key(Some(primary_key(key)?))
            .set_update_expression(expression.update.clone())
            .set_condition_expression(expression.condition.clone())
            .set_expression_attribute_names(expression.names())
            .set_expression_attribute_values(expression.values())
            .return_values(ReturnValue::UpdatedNew)
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .send().await;
        match sent {
            Ok(output) => {
                let attributes = output.attributes.unwrap_or_default();
                Ok(Written::Applied(number_attribute(&attributes, VERSION)?))
            }
            Err(error) => match error.as_service_error() {
                Some(UpdateItemError::ConditionalCheckFailedException(failed)) => Ok(Written::Conflict(conflict(failed.item.as_ref())?)),
                _ => Err(write_anomaly("UpdateItem", error)),
            },
        }
    }

    async fn delete_if(&self, key: &Key, condition: Condition) -> Result<Written> {
        use aws_sdk_dynamodb::operation::delete_item::DeleteItemError;
        let expression = delete_expression(key, condition)?;
        let sent = self.client.delete_item().table_name(&self.table).set_key(Some(primary_key(key)?))
            .set_condition_expression(expression.condition.clone())
            .set_expression_attribute_names(expression.names())
            .set_expression_attribute_values(expression.values())
            .return_values(ReturnValue::AllOld)
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .send().await;
        match sent {
            Ok(output) => match output.attributes {
                Some(removed) if !removed.is_empty() => Ok(Written::Applied(number_attribute(&removed, VERSION)?)),
                _ => Ok(Written::Applied(0)),
            },
            Err(error) => match error.as_service_error() {
                Some(DeleteItemError::ConditionalCheckFailedException(failed)) => Ok(Written::Conflict(conflict(failed.item.as_ref())?)),
                _ => Err(write_anomaly("DeleteItem", error)),
            },
        }
    }

    async fn transact(&self, writes: Vec<Write>) -> Result<Transacted> {
        use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
        if writes.is_empty() { return Ok(Transacted::Applied); }
        let mut items = Vec::with_capacity(writes.len());
        for write in &writes {
            let key = primary_key(write.key())?;
            let item = match write {
                Write::Put { key: logical, condition, value } => {
                    let expression = put_expression(logical, *condition, value)?;
                    let update = Update::builder().table_name(&self.table).set_key(Some(key))
                        .set_update_expression(expression.update.clone())
                        .set_condition_expression(expression.condition.clone())
                        .set_expression_attribute_names(expression.names())
                        .set_expression_attribute_values(expression.values())
                        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
                        .build().map_err(build_fault)?;
                    TransactWriteItem::builder().update(update).build()
                }
                Write::Delete { key: logical, condition } => {
                    let expression = delete_expression(logical, *condition)?;
                    let delete = Delete::builder().table_name(&self.table).set_key(Some(key))
                        .set_condition_expression(expression.condition.clone())
                        .set_expression_attribute_names(expression.names())
                        .set_expression_attribute_values(expression.values())
                        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
                        .build().map_err(build_fault)?;
                    TransactWriteItem::builder().delete(delete).build()
                }
            };
            items.push(item);
        }
        for _ in 0..TRANSACTION_RETRIES {
            match self.client.transact_write_items().set_transact_items(Some(items.clone())).send().await {
                Ok(_) => return Ok(Transacted::Applied),
                Err(error) => match error.as_service_error() {
                    Some(TransactWriteItemsError::TransactionCanceledException(cancelled)) => {
                        let reasons = cancelled.cancellation_reasons();
                        if let Some((index, reason)) = reasons.iter().enumerate().find(|(_, reason)| reason.code() == Some("ConditionalCheckFailed")) {
                            return Ok(Transacted::Conflict { index, current: conflict(reason.item())? });
                        }
                        if !reasons.iter().any(|reason| reason.code() == Some("TransactionConflict")) {
                            return Err(write_anomaly("TransactWriteItems", error));
                        }
                    }
                    _ => return Err(write_anomaly("TransactWriteItems", error)),
                },
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/transaction-contended", "Concurrent transactions kept cancelling this batch"))
    }

    async fn query_due(&self, domain: &Domain, bucket: u16, until: Millis, limit: usize) -> Result<Vec<(DueKey, Versioned<DueItem>)>> {
        let mut due = Vec::new();
        let mut start = None;
        while due.len() < limit {
            let page = (limit - due.len()).min(i32::MAX as usize) as i32;
            let output = self.client.query().table_name(&self.table).index_name(DUE_INDEX)
                .key_condition_expression("#shard = :shard AND #due <= :until")
                .expression_attribute_names("#shard", DUE_SHARD).expression_attribute_names("#due", DUE_AT)
                .expression_attribute_values(":shard", AttributeValue::S(format!("{domain}#{bucket}")))
                .expression_attribute_values(":until", number(until))
                .limit(page).set_exclusive_start_key(start.take())
                .send().await.map_err(|error| sdk_anomaly("Query", error))?;
            for item in output.items.unwrap_or_default() {
                let (Key::Due(key), Stored { value: Value::Due(value), version }) = (decode_key(&item)?, decode_stored(&item)?) else {
                    return Err(Anomaly::fault("rtdb.directory/item", "The due index holds an item that is not a due item"));
                };
                due.push((key, Versioned { value, version }));
            }
            match output.last_evaluated_key {
                Some(next) if !next.is_empty() => start = Some(next),
                _ => break,
            }
        }
        due.truncate(limit);
        Ok(due)
    }

    async fn query_members(&self, pool: &Pool, read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>> {
        // Validates the pool as a key component.
        Key::member(pool.clone(), NodeId::new("-")).encode()?;
        let partition = format!("member#{pool}");
        let mut pages = self.client.query().table_name(&self.table)
            .key_condition_expression("#pk = :pk")
            .expression_attribute_names("#pk", PK)
            .expression_attribute_values(":pk", AttributeValue::S(partition))
            .consistent_read(read == Read::Consistent)
            .into_paginator().send();
        let mut members = Vec::new();
        while let Some(page) = pages.next().await {
            for item in page.map_err(|error| sdk_anomaly("Query", error))?.items.unwrap_or_default() {
                let (Key::Member { node, .. }, Stored { value: Value::Member(value), version }) = (decode_key(&item)?, decode_stored(&item)?) else {
                    return Err(Anomaly::fault("rtdb.directory/item", "A pool's member partition holds an item that is not a member"));
                };
                members.push((node, Versioned { value, version }));
            }
        }
        Ok(members)
    }

    async fn query_workers(&self, domain: &Domain, read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>> {
        // Validates the domain as a key component.
        Key::worker(domain.clone(), NodeId::new("-")).encode()?;
        let partition = format!("worker#{domain}");
        let mut pages = self.client.query().table_name(&self.table)
            .key_condition_expression("#pk = :pk")
            .expression_attribute_names("#pk", PK)
            .expression_attribute_values(":pk", AttributeValue::S(partition))
            .consistent_read(read == Read::Consistent)
            .into_paginator().send();
        let mut workers = Vec::new();
        while let Some(page) = pages.next().await {
            for item in page.map_err(|error| sdk_anomaly("Query", error))?.items.unwrap_or_default() {
                let (Key::Worker { node, .. }, Stored { value: Value::Member(value), version }) = (decode_key(&item)?, decode_stored(&item)?) else {
                    return Err(Anomaly::fault("rtdb.directory/item", "A domain's worker partition holds an item that is not a worker"));
                };
                workers.push((node, Versioned { value, version }));
            }
        }
        Ok(workers)
    }
}
