//! The production directory: DynamoDB, single region, on-demand capacity.
//!
//! One table per record kind, keyed by id, plus a names table that makes deployment names unique.
//! Each item carries a versioned record beside the attributes DynamoDB uses for lookups, conditions and the holder index.
//! Replacements compare the observed version and update occupancy atomically when it changes. Secondary index queries are eventually consistent.
//! The deployments table streams its new images, which the directory follows as its change feed.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, ConditionCheck, GlobalSecondaryIndex, IndexStatus, KeySchemaElement, KeyType, Projection, ProjectionType, Put,
    ReturnValuesOnConditionCheckFailure, ScalarAttributeType, StreamSpecification, StreamViewType, TableStatus, TransactWriteItem, Update,
};
use aws_sdk_dynamodbstreams::Client as StreamsClient;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Cas, ChangeFeed, DeploymentRecord, DeploymentWrite, Directory, ReplaceOutcome, MemberId, MemberRecord, MemberState, Version, WriterAdmission, WriterAssignment, WriterHandoffPin, exists, pinned_handoff, require_deployment_name, writer_handoff_update};
use crate::{OCCUPANCY_KEY, reserved_deployment_name};
use crate::require_deployment_update;

mod application_work;
mod capacity;
mod parked;
mod slots;
mod streams;

use super::ApplicationWork;

type Item = HashMap<String, AttributeValue>;

enum PutConditional {
    Applied,
    Conflict(Option<Item>),
    Refused(Anomaly),
    Unknown(Anomaly),
}

fn shard_full() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/shard-full", "The deployment's preferred slot shard is full")
}

fn slot_contended() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/occupancy-contention", "The deployment and its occupancy slot are busy")
}

fn slot_format_changed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/admission-format-changed", "Reconnect to the directory's installed admission slot format")
}

const ID: &str = "id";
const VERSION: &str = "version";
const EXACT_VERSION: &str = "#v = :expected";
const NEW_ITEM: &str = "attribute_not_exists(#id)";
const NAME: &str = "name";
const OCCUPANCY: &str = "occupancy";
const CLOSED_CREATION: &str = "closed_creation";
const OCCUPIES_SLOT: &str = "occupies_slot";
const EPOCH: &str = "epoch";
const HOLDER: &str = "holder";
const RECORD: &str = "record";
/// The index on the deployments table answering `deployments_held_by`; it projects only keys, since every hit is re-read strongly.
pub const HOLDER_INDEX: &str = "holder";

/// The cell's directory tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamoTables {
    pub deployments: String,
    /// One item per deployment name, written in the same transaction as the deployment it names.
    pub deployment_names: String,
    pub members: String,
}

impl DynamoTables {
    /// The deployment, name and member tables for the cell.
    pub fn with_prefix(prefix: &str) -> Self {
        Self {
            deployments: format!("{prefix}-deployments"), deployment_names: format!("{prefix}-deployment-names"),
            members: format!("{prefix}-members"),
        }
    }
}

pub struct DynamoDirectory {
    client: Client,
    streams: StreamsClient,
    tables: DynamoTables,
    admission_slots: Option<u64>,
    sharded_capacity: std::sync::OnceLock<(Version, u64, crate::PlacementResources)>,
    /// The deployments table's stream, followed from the first `deployment_changes` until the directory is dropped.
    changes: Arc<ChangeFeed>,
    following: Mutex<bool>,
}

impl DynamoDirectory {
    pub fn new(client: Client, streams: StreamsClient, tables: DynamoTables) -> Self {
        Self { client, streams, tables, admission_slots: None, sharded_capacity: Default::default(),
            changes: Arc::new(ChangeFeed::new()), following: Mutex::new(false) }
    }

    pub fn from_sdk_config(config: &aws_types::SdkConfig, tables: DynamoTables) -> Self { Self::new(Client::new(config), StreamsClient::new(config), tables) }

    /// A directory on DynamoDB Local at `endpoint`, with static dummy credentials.
    pub fn local(endpoint: &str, tables: DynamoTables) -> Self {
        Self::new(Self::local_client(endpoint), Self::local_streams_client(endpoint), tables)
    }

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

    /// A DynamoDB Streams client for DynamoDB Local at `endpoint`, with static dummy credentials.
    pub fn local_streams_client(endpoint: &str) -> StreamsClient {
        use aws_sdk_dynamodbstreams::config::{BehaviorVersion, Credentials, Region};
        let config = aws_sdk_dynamodbstreams::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url(endpoint)
            .credentials_provider(Credentials::new("local", "local", None, None, "rtdb-directory"))
            .build();
        StreamsClient::from_conf(config)
    }

    pub fn tables(&self) -> &DynamoTables { &self.tables }

    /// Learns the persisted admission format before accepting any hosted installs.
    pub async fn follow_admission_slots(mut self) -> Result<Self> {
        self.admission_slots = self.installed_slot_limit().await?;
        Ok(self)
    }

    /// Creates missing tables with their indexes, then waits until they are active.
    /// For tests and local cells; production tables belong to the cell's infrastructure code.
    pub async fn create_tables(&self) -> Result<()> {
        self.create_table(&self.tables.deployments, ID).await?;
        self.create_table(&self.tables.deployment_names, NAME).await?;
        self.create_table(&self.tables.members, ID).await?;
        for table in [&self.tables.deployments, &self.tables.deployment_names, &self.tables.members] { self.await_active(table).await?; }
        Ok(())
    }

    async fn create_table(&self, table: &str, key: &str) -> Result<()> {
        let mut request = self.client.create_table().table_name(table)
            .attribute_definitions(attribute_definition(key, ScalarAttributeType::S)?)
            .key_schema(key_schema(key)?)
            .billing_mode(BillingMode::PayPerRequest);
        if table == self.tables.deployments {
            let index = GlobalSecondaryIndex::builder().index_name(HOLDER_INDEX).key_schema(key_schema(HOLDER)?)
                .projection(Projection::builder().projection_type(ProjectionType::KeysOnly).build())
                .build().map_err(build_fault)?;
            let stream = StreamSpecification::builder().stream_enabled(true).stream_view_type(StreamViewType::NewImage).build().map_err(build_fault)?;
            request = request.attribute_definitions(attribute_definition(HOLDER, ScalarAttributeType::S)?)
                .global_secondary_indexes(index).stream_specification(stream);
            for work in [application_work::CHECKPOINTS, application_work::RETIREMENTS] {
                let due = KeySchemaElement::builder().attribute_name(work.due).key_type(KeyType::Range).build().map_err(build_fault)?;
                let index = GlobalSecondaryIndex::builder().index_name(work.name)
                    .key_schema(key_schema(work.scope)?).key_schema(due)
                    .projection(Projection::builder().projection_type(ProjectionType::KeysOnly).build())
                    .build().map_err(build_fault)?;
                request = request.attribute_definitions(attribute_definition(work.scope, ScalarAttributeType::B)?)
                    .attribute_definitions(attribute_definition(work.due, ScalarAttributeType::B)?)
                    .global_secondary_indexes(index);
            }
        }
        if table == self.tables.deployment_names {
            let deployment = KeySchemaElement::builder().attribute_name(capacity::WARM_DEPLOYMENT).key_type(KeyType::Range).build().map_err(build_fault)?;
            let index = GlobalSecondaryIndex::builder().index_name(capacity::WARM_PLACEMENT_INDEX)
                .key_schema(key_schema(capacity::WARM_WORKER)?).key_schema(deployment)
                .projection(Projection::builder().projection_type(ProjectionType::KeysOnly).build())
                .build().map_err(build_fault)?;
            request = request.attribute_definitions(attribute_definition(capacity::WARM_WORKER, ScalarAttributeType::S)?)
                .attribute_definitions(attribute_definition(capacity::WARM_DEPLOYMENT, ScalarAttributeType::S)?)
                .global_secondary_indexes(index);
        }
        match request.send().await {
            Ok(_) => Ok(()),
            Err(error) if error.as_service_error().is_some_and(|service| service.is_resource_in_use_exception()) => Ok(()),
            Err(error) => Err(sdk_anomaly("CreateTable", error)),
        }
    }

    async fn await_active(&self, table: &str) -> Result<()> {
        for _ in 0..600 {
            let described = self.client.describe_table().table_name(table).send().await.map_err(|error| sdk_anomaly("DescribeTable", error))?;
            let description = described.table();
            let table_active = description.and_then(|table| table.table_status()) == Some(&TableStatus::Active);
            let indexes_active = description.map(|table| table.global_secondary_indexes()).unwrap_or_default().iter()
                .all(|index| index.index_status() == Some(&IndexStatus::Active));
            if table_active && indexes_active { return Ok(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/table-not-active", format!("DynamoDB table {table} did not become active")))
    }

    async fn get(&self, table: &str, key: &str, value: &str) -> Result<Option<Item>> { get_item(&self.client, table, key, value).await }

    async fn scan(&self, table: &str) -> Result<Vec<Item>> { scan_items(&self.client, table).await }

    async fn put_new(&self, table: &str, item: Item) -> Result<bool> {
        let written = self.client.put_item().table_name(table).set_item(Some(item))
            .condition_expression(NEW_ITEM).expression_attribute_names("#id", ID).send().await;
        match written {
            Ok(_) => Ok(true),
            Err(error) if error.as_service_error().is_some_and(|service| service.is_conditional_check_failed_exception()) => Ok(false),
            Err(error) => Err(sdk_anomaly("PutItem", error)),
        }
    }

    /// Writes the item only if its version equals the strongly observed version.
    /// On a failed condition, returns the stored item, if there is one.
    async fn put_conditional(&self, table: &str, item: Item, expected: Version, member: Option<&MemberRecord>) -> PutConditional {
        let Some(key) = item.get(ID).cloned() else {
            return PutConditional::Refused(Anomaly::fault("rtdb.directory/item", "A directory item has no id"));
        };
        let assignment = item.get(WRITER_ASSIGNMENT).cloned();
        let admission = item.get(WRITER_ADMISSION).cloned();
        let request = self.client.put_item().table_name(table).set_item(Some(item))
            .expression_attribute_names("#v", VERSION)
            .expression_attribute_values(":expected", number(expected))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld);
        let request = match (member, assignment, admission) {
            (None, _, _) => request.condition_expression(EXACT_VERSION),
            (Some(member), Some(assignment), Some(admission)) => {
                let request = request.expression_attribute_names("#assignment", WRITER_ASSIGNMENT)
                    .expression_attribute_names("#admission", WRITER_ADMISSION)
                    .expression_attribute_values(":assignment", assignment)
                    .expression_attribute_values(":admission", admission);
                if let Some(previous) = member.assigned_writer.as_ref().and_then(|writer| writer.admission.previous()) {
                    request.condition_expression("#v = :expected AND #assignment = :assignment AND #admission IN (:admission, :previous)")
                        .expression_attribute_values(":previous", AttributeValue::S(previous.projected()))
                } else {
                    request.condition_expression("#v = :expected AND #assignment = :assignment AND #admission = :admission")
                }
            }
            (Some(_), _, _) => request.condition_expression("#v = :expected AND attribute_not_exists(#assignment)")
                .expression_attribute_names("#assignment", WRITER_ASSIGNMENT),
        };
        match request.send().await {
            Ok(_) => PutConditional::Applied,
            Err(error) => match error.as_service_error() {
                Some(service) if service.is_conditional_check_failed_exception() => {
                    let returned = match service { aws_sdk_dynamodb::operation::put_item::PutItemError::ConditionalCheckFailedException(failed) => failed.item.clone(), _ => None };
                    let current = match returned {
                        Some(item) => Some(item),
                        None => {
                            let AttributeValue::S(id) = &key else {
                                return PutConditional::Refused(Anomaly::fault("rtdb.directory/item", "A directory item's id is not a string"));
                            };
                            match self.get(table, ID, id).await {
                                Ok(item) => item,
                                Err(error) => return PutConditional::Refused(error),
                            }
                        }
                    };
                    PutConditional::Conflict(current)
                }
                _ if write_error_is_unknown(&error) => PutConditional::Unknown(sdk_anomaly("PutItem", error)),
                _ => PutConditional::Refused(sdk_anomaly("PutItem", error)),
            },
        }
    }
}

async fn scan_items(client: &Client, table: &str) -> Result<Vec<Item>> {
    let mut pages = client.scan().table_name(table).consistent_read(true).into_paginator().send();
    let mut items = Vec::new();
    while let Some(page) = pages.next().await {
        items.extend(page.map_err(|error| sdk_anomaly("Scan", error))?.items.unwrap_or_default());
    }
    Ok(items)
}

async fn get_item(client: &Client, table: &str, key: &str, value: &str) -> Result<Option<Item>> {
    let output = client.get_item().table_name(table).key(key, AttributeValue::S(value.to_owned())).consistent_read(true).send().await
        .map_err(|error| sdk_anomaly("GetItem", error))?;
    Ok(output.item)
}

fn attribute_definition(name: &str, kind: ScalarAttributeType) -> Result<AttributeDefinition> {
    AttributeDefinition::builder().attribute_name(name).attribute_type(kind).build().map_err(build_fault)
}

fn key_schema(name: &str) -> Result<KeySchemaElement> {
    KeySchemaElement::builder().attribute_name(name).key_type(KeyType::Hash).build().map_err(build_fault)
}

fn build_fault(error: aws_sdk_dynamodb::error::BuildError) -> Anomaly { Anomaly::fault("rtdb.directory/dynamodb-request", error.to_string()) }

fn write_error_is_unknown<E, R>(error: &SdkError<E, R>) -> bool
where
    E: ProvideErrorMetadata,
{
    match error {
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_) => true,
        SdkError::ServiceError(service) => matches!(
            service.err().code(),
            Some("InternalServerError" | "ServiceUnavailable") | None
        ),
        SdkError::ConstructionFailure(_) => false,
        _ => true,
    }
}

fn write_sdk_outcome<E, R, T>(operation: &str, error: SdkError<E, R>) -> ReplaceOutcome<T>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
    R: std::fmt::Debug,
{
    if write_error_is_unknown(&error) {
        ReplaceOutcome::Unknown(sdk_anomaly(operation, error))
    } else {
        ReplaceOutcome::Refused(sdk_anomaly(operation, error))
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
        .with_context("operation", operation.into())
}

fn number(value: u64) -> AttributeValue { AttributeValue::N(value.to_string()) }

fn string_attribute<'a>(item: &'a Item, name: &str) -> Result<&'a str> {
    match item.get(name) {
        Some(AttributeValue::S(value)) => Ok(value),
        _ => Err(Anomaly::fault("rtdb.directory/item", format!("A directory item has no string attribute {name}"))),
    }
}

fn number_attribute(item: &Item, name: &str) -> Result<u64> {
    match item.get(name) {
        Some(AttributeValue::N(value)) => value.parse().map_err(|_| Anomaly::fault("rtdb.directory/item", format!("A directory item's {name} is not a u64: {value}"))),
        _ => Err(Anomaly::fault("rtdb.directory/item", format!("A directory item has no number attribute {name}"))),
    }
}

fn blob<T: Serialize>(record: &T) -> Result<AttributeValue> {
    serde_json::to_string(record).map(AttributeValue::S).map_err(|error| Anomaly::fault("rtdb.directory/encode", error.to_string()))
}

fn decode_record<T: DeserializeOwned>(item: &Item) -> Result<T> {
    serde_json::from_str(string_attribute(item, RECORD)?).map_err(|error| Anomaly::fault("rtdb.directory/decode", error.to_string()))
}

fn decode_json_deployment(json: &str) -> Result<DeploymentRecord> {
    let record = serde_json::from_str(json)
        .map_err(|error| Anomaly::fault("rtdb.directory/decode", error.to_string()))?;
    if parked::encode(&record).is_some() {
        return Err(Anomaly::fault("rtdb.directory/parked-record", "This deployment requires a packed directory item"));
    }
    Ok(record)
}

fn decode_deployment(item: &Item) -> Result<DeploymentRecord> {
    let id = string_attribute(item, ID)?;
    let name = string_attribute(item, NAME)?;
    let epoch = number_attribute(item, EPOCH)?;
    let version = number_attribute(item, VERSION)?;
    let record = match item.get(RECORD) {
        Some(AttributeValue::B(bytes)) => parked::decode(bytes.as_ref(), id, name, epoch, version)?,
        _ => decode_json_deployment(string_attribute(item, RECORD)?)?,
    };
    let holder = record.holder.as_ref().map(|holder| AttributeValue::S(holder.0.clone()));
    if record.id != id || record.name != name || record.epoch != epoch || record.version != version
        || item.get(HOLDER) != holder.as_ref()
        || item.get(OCCUPIES_SLOT) != Some(&AttributeValue::Bool(crate::occupies_slot(&record)))
    {
        return Err(Anomaly::fault("rtdb.directory/decode", "Deployment fields differ from their indexed attributes"));
    }
    Ok(record)
}

const WRITER_ASSIGNMENT: &str = "writer_assignment";
const WRITER_ADMISSION: &str = "writer_admission";
const WRITER_CLAIM_UNTIL: &str = "writer_claim_until";

fn decode_member(item: &Item) -> Result<MemberRecord> {
    let record: MemberRecord = decode_record(item)?;
    record.validate_writer_record()?;
    let projected = member_item(&record)?;
    if item.len() != projected.len() || record.id.as_str() != string_attribute(item, ID)?
        || record.version != number_attribute(item, VERSION)?
        || item.get(WRITER_ASSIGNMENT) != projected.get(WRITER_ASSIGNMENT)
        || item.get(WRITER_ADMISSION) != projected.get(WRITER_ADMISSION)
        || item.get(WRITER_CLAIM_UNTIL) != projected.get(WRITER_CLAIM_UNTIL)
    {
        return Err(Anomaly::fault("rtdb.directory/decode", "Invalid member directory item"));
    }
    Ok(record)
}

fn deployment_item(record: &DeploymentRecord) -> Result<Item> {
    let body = match parked::encode(record) { Some(bytes) => AttributeValue::B(Blob::new(bytes)), None => blob(record)? };
    let mut item = Item::from([
        (ID.to_owned(), AttributeValue::S(record.id.clone())),
        (NAME.to_owned(), AttributeValue::S(record.name.clone())),
        (VERSION.to_owned(), number(record.version)),
        (EPOCH.to_owned(), number(record.epoch)),
        (RECORD.to_owned(), body),
        (OCCUPIES_SLOT.to_owned(), AttributeValue::Bool(crate::occupies_slot(record))),
    ]);
    // Absent rather than null, so an unheld deployment is not in the sparse holder index at all.
    if let Some(holder) = &record.holder { item.insert(HOLDER.to_owned(), AttributeValue::S(holder.0.clone())); }
    application_work::index_placement(&mut item, record);
    Ok(item)
}

fn member_item(record: &MemberRecord) -> Result<Item> {
    let mut item = Item::from([
        (ID.to_owned(), AttributeValue::S(record.id.0.clone())),
        (VERSION.to_owned(), number(record.version)),
        (RECORD.to_owned(), blob(record)?),
    ]);
    if let Some(writer) = &record.assigned_writer {
        item.insert(WRITER_ASSIGNMENT.to_owned(), blob(&writer.assignment)?);
        item.insert(WRITER_ADMISSION.to_owned(), AttributeValue::S(writer.admission.projected()));
        if writer.admission == WriterAdmission::Used && record.state == MemberState::Eligible {
            item.insert(WRITER_CLAIM_UNTIL.to_owned(), AttributeValue::N(record.lease_expires_at_ms.to_string()));
        }
    }
    Ok(item)
}

impl DynamoDirectory {
    fn occupancy_update(&self, delta: i64, limit: Option<u64>) -> Result<Option<TransactWriteItem>> {
        if delta == 0 { return Ok(None); }
        let update = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(OCCUPANCY_KEY.to_owned()))
            .update_expression("ADD #count :delta")
            .expression_attribute_names("#count", OCCUPANCY)
            .expression_attribute_names("#slot_limit", slots::LIMIT)
            .expression_attribute_values(":delta", AttributeValue::N(delta.to_string()));
        let update = if delta < 0 {
            update.condition_expression("attribute_not_exists(#slot_limit) AND #count > :zero")
                .expression_attribute_values(":zero", number(0))
        } else if let Some(limit) = limit {
            if limit == 0 { return Err(crate::cell_full()); }
            update.condition_expression("attribute_not_exists(#slot_limit) AND (attribute_not_exists(#count) OR #count < :limit)")
                .expression_attribute_values(":limit", number(limit))
        } else {
            update.condition_expression("attribute_not_exists(#slot_limit)")
        };
        Ok(Some(TransactWriteItem::builder().update(update.build().map_err(build_fault)?).build()))
    }

    async fn insert_deployment(&self, record: DeploymentRecord, limit: Option<u64>, attempt: Option<NonZeroU64>) -> Result<DeploymentRecord> {
        if self.admission_slots.is_none() || !crate::occupies_slot(&record) {
            return self.insert_at(record, limit, attempt, None).await;
        }
        self.require_slot_limit(limit)?;
        let mut shard = slots::home(&record.id);
        for _ in 0..8 {
            match self.insert_at(record.clone(), limit, attempt, Some(shard)).await {
                Err(error) if error.code == "rtdb.directory/shard-full" => {
                    shard = self.available_slot(shard).await?;
                }
                Err(error) if error.code == "rtdb.directory/occupancy-contention" => {}
                result => return result,
            }
        }
        Err(slot_contended())
    }

    fn require_slot_limit(&self, limit: Option<u64>) -> Result<()> {
        if let (Some(installed), Some(requested)) = (self.admission_slots, limit) && installed != requested {
            return Err(Anomaly::incorrect("rtdb.directory/admission-limit", "The requested deployment limit differs from the enrolled cell capacity"));
        }
        Ok(())
    }

    async fn available_slot(&self, after: u8) -> Result<u8> {
        self.slot_snapshot().await?.1.into_iter()
            .min_by_key(|(index, _)| index.wrapping_sub(after.wrapping_add(1)) % slots::SHARDS)
            .map(|(index, _)| index).ok_or_else(crate::cell_full)
    }

    async fn insert_at(&self, mut record: DeploymentRecord, limit: Option<u64>, attempt: Option<NonZeroU64>, shard: Option<u8>) -> Result<DeploymentRecord> {
        if record.writer_handoff_pin.is_some() { return Err(pinned_handoff()); }
        require_deployment_name(&record.name)?;
        let capacity_guard = if record.holder.is_some() {
            let (_, capacity) = self.load_capacity().await?;
            if capacity.default_demand.is_some() {
                return Err(crate::placement_capacity::contended());
            }
            Some(self.check_unprotected_capacity()?)
        } else {
            None
        };
        record.require_install_attempt(attempt)?;
        record.version = 1;
        let deployment = Put::builder().table_name(&self.tables.deployments).set_item(Some(deployment_item(&record)?))
            .condition_expression(NEW_ITEM).expression_attribute_names("#id", ID).build().map_err(build_fault)?;
        let mut name_item = Item::from([(NAME.to_owned(), AttributeValue::S(record.name.clone())), (ID.to_owned(), AttributeValue::S(record.id.clone()))]);
        if let Some(shard) = shard { Self::allocate_in_name(&mut name_item, shard); }
        let name = Put::builder().table_name(&self.tables.deployment_names).set_item(Some(name_item))
            .expression_attribute_names("#id", ID);
        let name = if let Some(attempt) = attempt {
            name.condition_expression("attribute_not_exists(#id) AND (attribute_not_exists(#closed) OR #closed < :attempt)")
                .expression_attribute_names("#closed", CLOSED_CREATION)
                .expression_attribute_values(":attempt", number(attempt.get()))
        } else {
            name.condition_expression("attribute_not_exists(#id)")
        }.build().map_err(build_fault)?;
        let mut items = vec![TransactWriteItem::builder().put(deployment).build(), TransactWriteItem::builder().put(name).build()];
        let capacity_index = capacity_guard.as_ref().map(|_| items.len());
        items.extend(capacity_guard);
        let occupancy_index = items.len();
        let occupancy = match shard {
            Some(shard) => Some(self.charge_shard(shard, true)?),
            None => self.occupancy_update(crate::occupancy_changed(None, &record), limit)?,
        };
        let has_occupancy_update = occupancy.is_some();
        items.extend(occupancy);
        let transaction = self.client.transact_write_items().set_transact_items(Some(items));
        match transaction.send().await {
            Ok(_) => Ok(record),
            Err(error) => {
                let refused = |index: usize, reasons: &[aws_sdk_dynamodb::types::CancellationReason]| reasons.get(index).and_then(|reason| reason.code()) == Some("ConditionalCheckFailed");
                if let Some(aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError::TransactionCanceledException(cancelled)) = error.as_service_error() {
                    let reasons = cancelled.cancellation_reasons();
                    if refused(0, reasons) { return Err(exists("Deployment", &record.id)); }
                    if refused(1, reasons) {
                        if let Some(attempt) = attempt && self.fleet_creation_closed(&record.name, attempt).await? {
                            return Err(crate::creation_closed());
                        }
                        return Err(exists("Deployment name", &record.name));
                    }
                    if capacity_index.is_some_and(|index| refused(index, reasons)) {
                        return Err(crate::placement_capacity::contended());
                    }
                    if has_occupancy_update && refused(occupancy_index, reasons) {
                        if shard.is_some() { return Err(shard_full()); }
                        if self.installed_slot_limit().await?.is_some() { return Err(slot_format_changed()); }
                        if limit.is_some() { return Err(crate::cell_full()); }
                    }
                    if shard.is_some() && reasons.iter().any(|reason| reason.code() == Some("TransactionConflict")) {
                        return Err(slot_contended());
                    }
                }
                Err(sdk_anomaly("TransactWriteItems", error))
            }
        }
    }

    async fn close_fleet_creation(&self, name: &str, attempt: NonZeroU64) -> Result<()> {
        // This condition and the name put serialize even when the failed admission's reply was delayed.
        let result = self.client.update_item().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(name.to_owned()))
            .condition_expression("attribute_not_exists(#id) AND (attribute_not_exists(#closed) OR #closed < :attempt)")
            .update_expression("SET #closed = :attempt")
            .expression_attribute_names("#id", ID)
            .expression_attribute_names("#closed", CLOSED_CREATION)
            .expression_attribute_values(":attempt", number(attempt.get())).send().await;
        match result {
            Ok(_) => Ok(()),
            Err(error) if error.as_service_error().is_some_and(|error| error.is_conditional_check_failed_exception()) => {
                if self.fleet_creation_closed(name, attempt).await? { return Ok(()); }
                Err(exists("Deployment name", name))
            }
            Err(error) => Err(sdk_anomaly("UpdateItem", error)),
        }
    }

    fn check_writer_claim(&self, record: &DeploymentRecord, writer: &WriterAssignment) -> Result<TransactWriteItem> {
        let member = writer.member();
        if record.holder.as_ref() != Some(&member) {
            return Err(crate::writer::claim_closed());
        }
        let guard = ConditionCheck::builder().table_name(&self.tables.members)
            .key(ID, AttributeValue::S(member.0))
            .condition_expression("#assignment = :assignment AND #claim_until > :now")
            .expression_attribute_names("#assignment", WRITER_ASSIGNMENT)
            .expression_attribute_names("#claim_until", WRITER_CLAIM_UNTIL)
            .expression_attribute_values(":assignment", blob(writer)?)
            .expression_attribute_values(":now", AttributeValue::N(crate::now_ms().to_string()))
            .build().map_err(build_fault)?;
        Ok(TransactWriteItem::builder().condition_check(guard).build())
    }

    async fn check_writer_pin_departure(&self, current: &DeploymentRecord, next: &DeploymentRecord) -> Result<Option<TransactWriteItem>> {
        let Some(pin) = current.displaced_writer_pin(next) else { return Ok(None); };
        let member = self.member(&pin.target).await?;
        if member.as_ref().is_some_and(|member| current.may_hold_on(member, crate::now_ms())) {
            return Err(pinned_handoff());
        }
        let check = ConditionCheck::builder().table_name(&self.tables.members)
            .key(ID, AttributeValue::S(pin.target.0.clone()));
        let check = if let Some(member) = member {
            check.condition_expression(EXACT_VERSION).expression_attribute_names("#v", VERSION)
                .expression_attribute_values(":expected", number(member.version))
        } else {
            check.condition_expression(NEW_ITEM).expression_attribute_names("#id", ID)
        };
        Ok(Some(TransactWriteItem::builder().condition_check(check.build().map_err(build_fault)?).build()))
    }

    async fn replace_record(&self, record: DeploymentRecord, expected: Version, write: DeploymentWrite<'_>) -> ReplaceOutcome<DeploymentRecord> {
        if self.admission_slots.is_none() {
            return self.replace_at(record, expected, write, None).await;
        }
        if let Err(error) = self.require_slot_limit(write.limit()) { return ReplaceOutcome::Refused(error); }
        let mut shard = slots::home(&record.id);
        for _ in 0..8 {
            match self.replace_at(record.clone(), expected, write, Some(shard)).await {
                ReplaceOutcome::Refused(error) if error.code == "rtdb.directory/shard-full" => {
                    match self.available_slot(shard).await {
                        Ok(next) => shard = next,
                        Err(error) => return ReplaceOutcome::Refused(error),
                    }
                }
                result => return result,
            }
        }
        ReplaceOutcome::Refused(slot_contended())
    }

    async fn replace_at(&self, mut record: DeploymentRecord, expected: Version, write: DeploymentWrite<'_>, shard: Option<u8>) -> ReplaceOutcome<DeploymentRecord> {
        let current = match self.deployment(&record.id).await {
            Ok(Some(current)) => current,
            Ok(None) => return ReplaceOutcome::Conflict(None),
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        if current.version != expected { return ReplaceOutcome::Conflict(Some(current)); }
        if current.name != record.name {
            return ReplaceOutcome::Refused(Anomaly::incorrect("rtdb.directory/rename", "A deployment's name never changes"));
        }
        if let Err(error) = require_deployment_update(&current, &record, write) {
            return ReplaceOutcome::Refused(error);
        }
        let opens_holder = (record.holder != current.holder || record.epoch > current.epoch)
            && record.holder.is_some() && record.resident_idle.is_none();
        let capacity_checks = match write {
            DeploymentWrite::CapacityClaim(revision) => match self.check_capacity_claim(&current, &record, revision).await {
                Ok(checks) => checks,
                Err(error) => return ReplaceOutcome::Refused(error),
            },
            _ if opens_holder => match self.load_capacity().await {
                Ok((_, capacity)) if capacity.default_demand.is_some() => {
                    return ReplaceOutcome::Refused(crate::placement_capacity::contended());
                }
                Ok(_) => match self.check_unprotected_capacity() {
                    Ok(check) => vec![check],
                    Err(error) => return ReplaceOutcome::Refused(error),
                },
                Err(error) => return ReplaceOutcome::Refused(error),
            },
            _ => Vec::new(),
        };
        let limit = write.limit();
        let writer = write.writer();
        let delta = crate::occupancy_changed(Some(&current), &record);
        if limit.is_some() && delta != 1 {
            return ReplaceOutcome::Refused(crate::replacement_without_new_slot());
        }
        let occupancy = match self.replacement_charge(&record, delta, limit, shard).await {
            Ok(update) => update,
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        let pin_departure = match self.check_writer_pin_departure(&current, &record).await {
            Ok(check) => check,
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        record.version = expected + 1;
        let item = match deployment_item(&record) {
            Ok(item) => item,
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        if occupancy.is_empty() && writer.is_none() && pin_departure.is_none() && capacity_checks.is_empty() {
            return match self.put_conditional(&self.tables.deployments, item, expected, None).await {
                PutConditional::Applied => ReplaceOutcome::Applied(record),
                PutConditional::Refused(error) => ReplaceOutcome::Refused(error),
                PutConditional::Unknown(error) => ReplaceOutcome::Unknown(error),
                PutConditional::Conflict(current) => match current.as_ref().map(decode_deployment).transpose() {
                    Ok(current) => ReplaceOutcome::Conflict(current),
                    Err(error) => ReplaceOutcome::Refused(error),
                },
            };
        }

        use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
        let put = match Put::builder().table_name(&self.tables.deployments).set_item(Some(item))
            .condition_expression(EXACT_VERSION).expression_attribute_names("#v", VERSION)
            .expression_attribute_values(":expected", number(expected)).build().map_err(build_fault)
        {
            Ok(put) => put,
            Err(error) => return ReplaceOutcome::Refused(error),
        };
        let mut items = vec![TransactWriteItem::builder().put(put).build()];
        if let Some(writer) = writer {
            match self.check_writer_claim(&record, writer) {
                Ok(guard) => items.push(guard),
                Err(error) => return ReplaceOutcome::Refused(error),
            }
        }
        let pin_index = pin_departure.as_ref().map(|_| items.len());
        items.extend(pin_departure);
        let capacity_range = items.len()..(items.len() + capacity_checks.len());
        items.extend(capacity_checks);
        let occupancy_index = items.len();
        items.extend(occupancy);
        for _ in 0..8 {
            match self.client.transact_write_items().set_transact_items(Some(items.clone())).send().await {
                Ok(_) => return ReplaceOutcome::Applied(record),
                Err(error) => match error.as_service_error() {
                    Some(TransactWriteItemsError::TransactionCanceledException(cancelled)) => {
                        let reasons = cancelled.cancellation_reasons();
                        let reason = |index: usize| reasons.get(index).and_then(|reason| reason.code());
                        if reason(0) == Some("ConditionalCheckFailed") {
                            return match self.deployment(&record.id).await {
                                Ok(current) => ReplaceOutcome::Conflict(current),
                                Err(error) => ReplaceOutcome::Refused(error),
                            };
                        }
                        if writer.is_some() && reason(1) == Some("ConditionalCheckFailed") {
                            return ReplaceOutcome::Refused(crate::writer::claim_closed());
                        }
                        if pin_index.is_some_and(|index| reason(index) == Some("ConditionalCheckFailed")) {
                            return ReplaceOutcome::Refused(pinned_handoff());
                        }
                        if capacity_range.clone().any(|index| reason(index) == Some("ConditionalCheckFailed")) {
                            return ReplaceOutcome::Refused(crate::placement_capacity::contended());
                        }
                        if reason(occupancy_index) == Some("ConditionalCheckFailed") {
                            if shard.is_some() && delta > 0 { return ReplaceOutcome::Refused(shard_full()); }
                            if shard.is_none() && delta != 0 {
                                match self.installed_slot_limit().await {
                                    Ok(Some(_)) => return ReplaceOutcome::Refused(slot_format_changed()),
                                    Ok(None) if limit.is_some() => return ReplaceOutcome::Refused(crate::cell_full()),
                                    Ok(None) => {}
                                    Err(error) => return ReplaceOutcome::Refused(error),
                                }
                            }
                        }
                        if !reasons.iter().any(|reason| reason.code() == Some("TransactionConflict")) {
                            return write_sdk_outcome("TransactWriteItems", error);
                        }
                    }
                    _ => return write_sdk_outcome("TransactWriteItems", error),
                },
            }
        }
        ReplaceOutcome::Refused(slot_contended())
    }

    async fn replacement_charge(&self, record: &DeploymentRecord, delta: i64, limit: Option<u64>, shard: Option<u8>) -> Result<Vec<TransactWriteItem>> {
        let Some(shard) = shard else { return Ok(self.occupancy_update(delta, limit)?.into_iter().collect()); };
        match delta {
            1 => Ok(vec![
                self.charge_shard(shard, true)?,
                self.change_allocation(&record.name, &record.id, None, Some(shard))?,
            ]),
            -1 => match self.admitted_shard(&record.name, &record.id).await? {
                slots::Occupied::Legacy => Ok(self.return_legacy_credit(shard)?.into()),
                slots::Occupied::Shard(index) => Ok(vec![
                    self.charge_shard(index, false)?,
                    self.change_allocation(&record.name, &record.id, Some(index), None)?,
                ]),
            },
            0 => Ok(Vec::new()),
            _ => unreachable!("one deployment uses at most one slot"),
        }
    }
}

#[async_trait]
impl Directory for DynamoDirectory {
    async fn warm_placements(&self, member: &MemberId, after: Option<&str>) -> Result<crate::WarmPlacementPage> {
        self.warm_placements_page(member, after).await
    }

    async fn capacity_worker_is_draining(&self, member: &MemberId) -> Result<bool> {
        let (_, state) = self.load_capacity().await?;
        if state.is_sharded() { return self.sharded_worker_is_draining(member).await; }
        Ok(state.draining.contains(member))
    }

    async fn sharded_capacity_signal(&self) -> Result<Option<[u64; crate::CAPACITY_SIGNAL_SHARDS]>> {
        let (_, state) = self.load_capacity().await?;
        if !state.is_sharded() { return Ok(None); }
        self.read_capacity_signals().await.map(Some)
    }

    async fn capacity_state(&self) -> Result<crate::PlacementCapacityState> {
        let (_, state) = self.load_capacity().await?;
        if state.sharded.is_some() { return self.sharded_placement_snapshot(state).await; }
        Ok(state)
    }

    async fn committed_placement(&self, deployment: &str, incarnation: u64) -> Result<Option<crate::CommittedPlacement>> {
        self.committed_placement_for(deployment, incarnation).await
    }

    async fn warm_candidates(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        self.warm_candidates_for(deployment, incarnation).await
    }

    async fn change_capacity(&self, change: crate::CapacityChange) -> Result<bool> {
        self.apply_capacity_change(change).await
    }

    async fn capacity_admission(&self, deployment: &str, incarnation: u64, member: &MemberId) -> Result<Option<crate::PlacementAdmission>> {
        self.capacity_admission_for(deployment, incarnation, member).await
    }

    async fn claim_with_capacity(&self, record: DeploymentRecord, expected: Version, revision: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::CapacityClaim(revision)).await
    }

    async fn receiver_clock(&self, domain: uuid::Uuid) -> Result<Option<crate::ReceiverClockSample>> {
        let name = format!("{}{domain}", crate::CLOCK_PREFIX);
        get_item(&self.client, &self.tables.deployment_names, NAME, &name).await?.map(|item| {
            let sample: crate::ReceiverClockSample = serde_json::from_str(string_attribute(&item, RECORD)?)
                .map_err(|error| Anomaly::fault("rtdb.directory/clock-record", error.to_string()))?;
            if sample.domain != domain || sample.sequence != number_attribute(&item, VERSION)? {
                return Err(Anomaly::fault("rtdb.directory/clock-record", "Receiver clock record differs from its identity"));
            }
            Ok(sample)
        }).transpose()
    }

    async fn publish_receiver_clock(&self, domain: uuid::Uuid, publisher: uuid::Uuid, observation: rtdb_types::Timestamp) -> Result<()> {
        let previous = self.receiver_clock(domain).await?;
        let Some(sample) = crate::ReceiverClockSample::advance(previous, domain, publisher, observation)? else {
            return Ok(());
        };
        let name = format!("{}{domain}", crate::CLOCK_PREFIX);
        let request = self.client.put_item().table_name(&self.tables.deployment_names)
            .item(NAME, AttributeValue::S(name))
            .item(VERSION, number(sample.sequence))
            .item(RECORD, blob(&sample)?);
        let request = match previous {
            Some(last) => request.condition_expression("#version = :last")
                .expression_attribute_names("#version", VERSION)
                .expression_attribute_values(":last", number(last.sequence)),
            None => request.condition_expression("attribute_not_exists(#name)").expression_attribute_names("#name", NAME),
        };
        match request.send().await {
            Ok(_) => Ok(()),
            Err(error) if error.as_service_error().is_some_and(|service| service.is_conditional_check_failed_exception()) => Ok(()),
            Err(error) => Err(sdk_anomaly("PutItem", error)),
        }
    }

    async fn create_deployment(&self, record: DeploymentRecord) -> Result<DeploymentRecord> {
        self.insert_deployment(record, None, None).await
    }

    async fn deployment_occupancy(&self) -> Result<u64> {
        if self.admission_slots.is_some() {
            return self.slot_snapshot().await.map(|(count, _)| count);
        }
        let header = self.get(&self.tables.deployment_names, NAME, OCCUPANCY_KEY).await?;
        if header.as_ref().is_some_and(|item| item.contains_key(slots::LIMIT)) {
            return self.slot_snapshot().await.map(|(count, _)| count);
        }
        header.as_ref().map(|item| number_attribute(item, OCCUPANCY)).transpose().map(Option::unwrap_or_default)
    }

    async fn admit_deployment(&self, record: DeploymentRecord, limit: u64) -> Result<DeploymentRecord> {
        self.insert_deployment(record, Some(limit), None).await
    }

    async fn admit_fleet_deployment(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        let name = record.name.clone();
        match self.insert_deployment(record, Some(limit), Some(attempt)).await {
            Err(error) if error.code == "rtdb.multi/cell-full" => {
                self.close_fleet_creation(&name, attempt).await?;
                Err(crate::creation_closed())
            }
            result => result,
        }
    }

    async fn admit_archive_alias(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        self.insert_deployment(record, Some(limit), Some(attempt)).await
    }

    async fn fleet_creation_closed(&self, name: &str, attempt: NonZeroU64) -> Result<bool> {
        if reserved_deployment_name(name) { return Ok(false); }
        let Some(named) = self.get(&self.tables.deployment_names, NAME, name).await? else { return Ok(false); };
        Ok(!named.contains_key(ID) && number_attribute(&named, CLOSED_CREATION)? >= attempt.get())
    }

    async fn deployment(&self, id: &str) -> Result<Option<DeploymentRecord>> {
        self.get(&self.tables.deployments, ID, id).await?.as_ref().map(decode_deployment).transpose()
    }

    async fn deployment_by_name(&self, name: &str) -> Result<Option<DeploymentRecord>> {
        if reserved_deployment_name(name) { return Ok(None); }
        let Some(named) = self.get(&self.tables.deployment_names, NAME, name).await? else { return Ok(None) };
        if named.contains_key(CLOSED_CREATION) && !named.contains_key(ID) {
            number_attribute(&named, CLOSED_CREATION)?;
            return Ok(None);
        }
        self.deployment(string_attribute(&named, ID)?).await
    }

    async fn deployments(&self) -> Result<Vec<DeploymentRecord>> {
        self.scan(&self.tables.deployments).await?.iter().map(decode_deployment).collect()
    }

    async fn take_application_checkpoint_probes(&self, namespaces: crate::StorageNamespaces, now: i64) -> Result<Vec<crate::ApplicationCheckpointProbe>> {
        self.take_due_application_work(ApplicationWork::Checkpoint, namespaces, now).await
            .map(|work| work.into_iter().map(|(record, claim)| crate::ApplicationCheckpointProbe { record, claim }).collect())
    }

    async fn complete_application_checkpoint_probe(&self, id: &str, expected: Version, claim: uuid::Uuid, activation_revision: u64) -> Result<bool> {
        self.complete_checkpoint_probe(id, expected, claim, activation_revision).await
    }

    async fn take_application_retirements(&self, namespaces: crate::StorageNamespaces, now: i64) -> Result<Vec<DeploymentRecord>> {
        self.take_due_application_work(ApplicationWork::Retirement, namespaces, now).await
            .map(|work| work.into_iter().map(|(record, _)| record).collect())
    }

    /// The index lags writes, so a deployment claimed a moment ago may be missing; every hit is re-read strongly, so none is stale.
    async fn deployments_held_by(&self, member: &MemberId) -> Result<Vec<DeploymentRecord>> {
        const CONCURRENT_POINT_READS: usize = 16;
        let mut pages = self.client.query().table_name(&self.tables.deployments).index_name(HOLDER_INDEX)
            .key_condition_expression("#h = :holder").expression_attribute_names("#h", HOLDER)
            .expression_attribute_values(":holder", AttributeValue::S(member.0.clone()))
            .into_paginator().send();
        let mut ids = Vec::new();
        while let Some(page) = pages.next().await {
            for item in page.map_err(|error| sdk_anomaly("Query", error))?.items.unwrap_or_default() { ids.push(string_attribute(&item, ID)?.to_owned()); }
        }
        let mut ids = ids.into_iter();
        let mut reads = tokio::task::JoinSet::new();
        let mut held = Vec::new();
        loop {
            for id in ids.by_ref().take(CONCURRENT_POINT_READS - reads.len()) {
                let (client, table) = (self.client.clone(), self.tables.deployments.clone());
                reads.spawn(async move { get_item(&client, &table, ID, &id).await?.as_ref().map(decode_deployment).transpose() });
            }
            let Some(read) = reads.join_next().await else { break; };
            let read = read.map_err(|error| Anomaly::fault("rtdb.directory/task", error.to_string()))?;
            held.extend(read?.filter(|record| record.holder.as_ref() == Some(member)));
        }
        held.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(held)
    }

    async fn admit_replacement(&self, record: DeploymentRecord, expected: Version, limit: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::FillSlot(limit)).await
    }

    async fn replace_deployment(&self, record: DeploymentRecord, expected: Version) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::Ordinary).await
    }

    async fn claim_owned_deployment(&self, record: DeploymentRecord, expected: Version, writer: &WriterAssignment) -> ReplaceOutcome<DeploymentRecord> {
        self.replace_record(record, expected, DeploymentWrite::OwnedClaim(writer)).await
    }

    async fn clear_writer_handoff_pin(&self, deployment: &str, expected: Version, pin: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        match writer_handoff_update(self.deployment(deployment).await, expected, pin, None) {
            Ok(record) => self.replace_record(record, expected, DeploymentWrite::UpdateWriterPin).await,
            Err(outcome) => outcome,
        }
    }

    async fn repin_writer_handoff(&self, deployment: &str, expected: Version, previous: &WriterHandoffPin, replacement: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        match writer_handoff_update(self.deployment(deployment).await, expected, previous, Some(replacement)) {
            Ok(record) => self.replace_record(record, expected, DeploymentWrite::UpdateWriterPin).await,
            Err(outcome) => outcome,
        }
    }

    async fn register_member(&self, mut record: MemberRecord) -> Result<MemberRecord> {
        record.validate_writer_registration()?;
        record.version = 1;
        if self.put_new(&self.tables.members, member_item(&record)?).await? { Ok(record) } else { Err(exists("Member", record.id.as_str())) }
    }

    async fn member(&self, id: &MemberId) -> Result<Option<MemberRecord>> {
        self.get(&self.tables.members, ID, id.as_str()).await?.as_ref().map(decode_member).transpose()
    }

    async fn members(&self) -> Result<Vec<MemberRecord>> {
        self.scan(&self.tables.members).await?.iter().map(decode_member).collect()
    }

    async fn replace_member(&self, mut record: MemberRecord, expected: Version) -> Result<Cas<MemberRecord>> {
        record.validate_writer_record()?;
        let Some(current) = self.member(&record.id).await? else { return Ok(Cas::Conflict(None)); };
        if current.version != expected { return Ok(Cas::Conflict(Some(current))); }
        record.validate_replacement(&current)?;
        if matches!(record.state, MemberState::Draining | MemberState::Retired) {
            let (item_version, capacity) = self.load_capacity().await?;
            if capacity.default_demand.is_some() {
                if current.state != record.state {
                    if capacity.uses(&record.id) || !self.deployments_held_by(&record.id).await?.is_empty() {
                        return Err(crate::placement_capacity::contended());
                    }
                    record.version = expected + 1;
                    let put = Put::builder().table_name(&self.tables.members).set_item(Some(member_item(&record)?))
                        .condition_expression(EXACT_VERSION).expression_attribute_names("#v", VERSION)
                        .expression_attribute_values(":expected", number(expected)).build().map_err(build_fault)?;
                    let guard = if capacity.sharded.is_some() {
                        self.check_worker_has_no_capacity_reservation(&record.id).await?
                    } else {
                        self.check_capacity_item_version(item_version.ok_or_else(crate::placement_capacity::contended)?)?
                    };
                    let items = vec![TransactWriteItem::builder().put(put).build(), guard];
                    return match self.client.transact_write_items().set_transact_items(Some(items)).send().await {
                        Ok(_) => Ok(Cas::Applied(record)),
                        Err(error) => match error.as_service_error() {
                            Some(aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError::TransactionCanceledException(cancelled)) => {
                                let reasons = cancelled.cancellation_reasons();
                                if reasons.first().and_then(|reason| reason.code()) == Some("ConditionalCheckFailed") {
                                    return Ok(Cas::Conflict(self.member(&record.id).await?));
                                }
                                Err(crate::placement_capacity::contended())
                            }
                            _ => Err(sdk_anomaly("TransactWriteItems", error)),
                        },
                    };
                }
            }
        }
        record.version = expected + 1;
        match self.put_conditional(&self.tables.members, member_item(&record)?, expected, Some(&record)).await {
            PutConditional::Applied => Ok(Cas::Applied(record)),
            PutConditional::Refused(error) | PutConditional::Unknown(error) => Err(error),
            PutConditional::Conflict(current) => {
                let current = current.as_ref().map(decode_member).transpose()?;
                if let Some(current) = &current && current.version == expected {
                    record.validate_replacement(current)?;
                }
                Ok(Cas::Conflict(current))
            }
        }
    }

    /// Outside a Tokio runtime there is nothing to follow the stream on, so there is no feed.
    fn deployment_changes(&self) -> Option<tokio::sync::broadcast::Receiver<DeploymentRecord>> {
        let receiver = self.changes.subscribe();
        self.change_feed()?;
        Some(receiver)
    }

    fn change_feed(&self) -> Option<&ChangeFeed> {
        let mut following = self.following.lock();
        if !*following {
            let runtime = tokio::runtime::Handle::try_current().ok()?;
            let follower = streams::Follower { client: self.client.clone(), streams: self.streams.clone(), table: self.tables.deployments.clone(),
                changes: Arc::downgrade(&self.changes) };
            runtime.spawn(follower.run());
            *following = true;
        }
        Some(&self.changes)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use tokio::sync::broadcast;

    use super::*;
    use crate::contract;

    /// DynamoDB Local's endpoint, e.g. `http://localhost:8000`; the tests are skipped without it.
    const ENDPOINT: &str = "RTDB_DYNAMODB_ENDPOINT";

    pub(super) async fn local() -> Option<DynamoDirectory> {
        let Ok(endpoint) = std::env::var(ENDPOINT) else {
            eprintln!("skipped: set {ENDPOINT} (e.g. http://localhost:8000) to run the DynamoDB directory tests against DynamoDB Local");
            return None;
        };
        let prefix = format!("rtdb-test-{}", uuid::Uuid::new_v4().simple());
        let directory = DynamoDirectory::local(&endpoint, DynamoTables::with_prefix(&prefix));
        directory.create_tables().await.expect("create tables");
        Some(directory)
    }

    #[tokio::test]
    async fn dynamodb_directory_meets_the_contract() {
        let Some(directory) = local().await else { return };
        contract::run(&directory).await;
    }

    #[tokio::test]
    async fn sharded_admission_keeps_legacy_and_replacement_charges_inside_one_cap() {
        let Some(legacy) = local().await else { return };
        use crate::{Lifecycle, RegionalPlacement};
        let make = |name| DeploymentRecord::new(name, "acme", 0);
        let mut original = legacy.create_deployment(make("legacy")).await.unwrap();
        legacy.enable_admission_slots(2).await.unwrap();
        legacy.enable_admission_slots(2).await.unwrap();
        let refusal = legacy.admit_deployment(make("stale-gateway"), 2).await.unwrap_err();
        assert_eq!(refusal.code, "rtdb.directory/admission-format-changed");
        let directory = DynamoDirectory::new(legacy.client.clone(), legacy.streams.clone(), legacy.tables.clone())
            .follow_admission_slots().await.unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        assert_eq!(directory.admit_deployment(make("mismatch"), 3).await.unwrap_err().code, "rtdb.directory/admission-limit");
        let (left, right) = tokio::join!(
            directory.admit_deployment(make("left"), 2),
            directory.admit_deployment(make("right"), 2),
        );
        let mut kept = match (left, right) {
            (Ok(kept), Err(full)) | (Err(full), Ok(kept)) => {
                assert_eq!(full.code, "rtdb.multi/cell-full");
                kept
            }
            results => panic!("expected exactly one admitted deployment: {results:?}"),
        };
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 2);

        original.lifecycle = Lifecycle::Vacant;
        let version = original.version;
        let mut vacant = directory.replace_deployment(original, version).await.into_cas().unwrap().applied().unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        vacant.lifecycle = Lifecycle::Restoring;
        vacant.regional_placement = Some(RegionalPlacement { epoch: NonZeroU64::MIN, operation: uuid::Uuid::new_v4() });
        let version = vacant.version;
        directory.admit_replacement(vacant.clone(), version, 2).await.into_cas().unwrap().applied().unwrap();
        assert!(matches!(directory.admit_replacement(vacant, version, 2).await, ReplaceOutcome::Conflict(_)));
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 2);

        kept.lifecycle = Lifecycle::Vacant;
        let version = kept.version;
        directory.replace_deployment(kept, version).await.into_cas().unwrap().applied().unwrap();
        directory.admit_deployment(make("one-returned-slot"), 2).await.unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn atomic_owned_writer_claim_on_dynamodb() {
        let Some(directory) = local().await else { return };
        contract::atomic_owned_writer_claim(&directory).await;
    }

    #[tokio::test]
    async fn installed_writer_handoff_pin_on_dynamodb() {
        let Some(directory) = local().await else { return };
        contract::installed_writer_handoff_pin(&directory).await;
    }

    #[tokio::test]
    async fn dynamodb_archive_admission_retains_closed_attempts_and_retries_full_cells() {
        let Some(directory) = local().await else { return };
        let mut filler = directory.create_deployment(DeploymentRecord::new("filler", "acme", 0)).await.unwrap();
        let attempt = NonZeroU64::MIN;
        let mut archive = DeploymentRecord::new("archive", "acme", 0);
        archive.install_attempt = Some(attempt);
        archive.lifecycle = crate::Lifecycle::Restoring;
        let mut closed = archive.clone();
        closed.name = "closed".into();
        closed.id = uuid::Uuid::new_v4().to_string();
        assert_eq!(directory.admit_fleet_deployment(closed.clone(), 1, attempt).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert_eq!(directory.admit_archive_alias(archive.clone(), 1, attempt).await.unwrap_err().code, "rtdb.multi/cell-full");
        assert!(!directory.fleet_creation_closed(&archive.name, attempt).await.unwrap());
        filler.lifecycle = crate::Lifecycle::Vacant;
        let version = filler.version;
        directory.replace_deployment(filler, version).await.applied().unwrap();
        assert_eq!(directory.admit_archive_alias(closed, 1, attempt).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert!(directory.admit_archive_alias(archive, 1, attempt).await.is_ok());
    }

    #[tokio::test]
    async fn dynamodb_fleet_creation_refusal_fences_an_old_attempt_after_capacity_reopens() {
        let Some(directory) = local().await else { return };
        let filler = directory.create_deployment(DeploymentRecord::new("filler", "acme", 0)).await.unwrap();
        let mut request = DeploymentRecord::new("shop", "acme", 0);
        let first = NonZeroU64::MIN;
        request.install_attempt = Some(first);
        assert_eq!(directory.admit_fleet_deployment(request.clone(), 1, first).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert!(directory.fleet_creation_closed("shop", first).await.unwrap());
        assert!(directory.deployment_by_name("shop").await.unwrap().is_none());

        let mut deleted = filler.clone();
        deleted.lifecycle = crate::Lifecycle::Deleted;
        directory.replace_deployment(deleted, filler.version).await.applied().unwrap();
        assert_eq!(directory.admit_fleet_deployment(request.clone(), 1, first).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        let next = first.checked_add(1).unwrap();
        let mut retried = request.clone();
        retried.install_attempt = Some(next);
        let installed = directory.admit_fleet_deployment(retried, 1, next).await.unwrap();
        assert_eq!(installed.id, request.id);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        assert_eq!(directory.admit_fleet_deployment(request, 0, first).await.unwrap_err().code, "rtdb.directory/exists");
        let mut read_back = directory.deployment_by_name("shop").await.unwrap().unwrap();
        assert_eq!(read_back.install_attempt, Some(next));
        read_back.install_attempt = Some(first);
        let version = read_back.version;
        assert_eq!(directory.replace_deployment(read_back, version).await.refused().unwrap().code, "rtdb.directory/install-attempt");
    }

    #[tokio::test]
    async fn dynamodb_replacement_admission_checks_headroom() {
        let Some(directory) = local().await else { return };
        contract::replacement_admission(&directory).await;
    }

    fn parked_record() -> DeploymentRecord {
        DeploymentRecord::new("parked-999999", "bench", 1_795_224_375_000)
    }

    #[test]
    fn common_parked_items_round_trip_below_the_record_budget() {
        let pristine = parked_record();
        let mut reopened = pristine.clone();
        reopened.epoch = 17;
        reopened.version = 65;
        reopened.engine_pin = Some("rtdb-2026.11.2".into());
        let namespaces = crate::StorageNamespaces { objects: uuid::Uuid::new_v4(), keys: [42; 32] };
        reopened.storage_namespaces = Some(namespaces);
        reopened.completed_application_checkpoint = Some(crate::CompletedApplicationCheckpoint {
            incarnation: reopened.slot_generation, epoch: reopened.epoch, namespaces,
        });
        for record in [pristine, reopened] {
            let compact = deployment_item(&record).unwrap();
            let AttributeValue::B(bytes) = &compact[RECORD] else { panic!("expected a packed item"); };
            assert!(bytes.as_ref().len() < 150);
            assert_eq!(decode_deployment(&compact).unwrap(), record);
            let mut json = compact.clone();
            json.insert(RECORD.to_owned(), blob(&record).unwrap());
            assert!(decode_deployment(&json).is_err());
        }
    }

    #[test]
    fn regional_standbys_use_the_current_json_form() {
        let mut record = parked_record();
        record.lifecycle = crate::Lifecycle::Restoring;
        record.install_attempt = NonZeroU64::new(8);
        let item = deployment_item(&record).unwrap();
        assert!(matches!(item[RECORD], AttributeValue::S(_)));
        assert_eq!(decode_deployment(&item).unwrap(), record);
    }

    #[test]
    fn regional_placement_round_trips_in_a_packed_serving_slot() {
        let mut record = parked_record();
        record.regional_placement = Some(crate::RegionalPlacement {
            epoch: NonZeroU64::MIN, operation: uuid::Uuid::new_v4(),
        });
        let item = deployment_item(&record).unwrap();
        assert_eq!(decode_deployment(&item).unwrap(), record);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn deployment_layout_follows_parking_across_reads_and_the_change_feed() {
        let Some(directory) = local().await else { return };
        let mut feed = directory.deployment_changes().unwrap();

        let packed = directory.create_deployment(parked_record()).await.unwrap();
        await_versions(&mut feed, std::slice::from_ref(&packed)).await;
        let raw = directory.get(&directory.tables.deployments, ID, &packed.id).await.unwrap().unwrap();
        assert!(matches!(raw[RECORD], AttributeValue::B(_)));
        assert_eq!(directory.deployment_by_name(&packed.name).await.unwrap().as_ref(), Some(&packed));
        let mut next = packed.clone();
        let holder = MemberId::fresh();
        next.holder = Some(holder.clone());
        next.epoch = 1;
        let held = directory.replace_deployment(next, packed.version).await.applied().unwrap();
        let raw = directory.get(&directory.tables.deployments, ID, &held.id).await.unwrap().unwrap();
        assert!(matches!(raw[RECORD], AttributeValue::S(_)));
        assert_eq!(directory.deployments_held_by(&holder).await.unwrap(), [held.clone()]);
        let parked = crate::park(&held, &holder, held.epoch).unwrap();
        let parked = directory.replace_deployment(parked, held.version).await.applied().unwrap();
        await_versions(&mut feed, std::slice::from_ref(&parked)).await;
        assert_eq!(directory.deployment(&parked.id).await.unwrap().as_ref(), Some(&parked));
        assert!(matches!(directory.replace_deployment(packed, held.version).await, ReplaceOutcome::Conflict(Some(current)) if current == parked));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_claims_on_dynamodb_have_one_winner_per_epoch() {
        let Some(directory) = local().await else { return };
        let directory: Arc<dyn Directory> = Arc::new(directory);
        contract::concurrent_claims(&[directory], 8, 10).await;
    }

    #[tokio::test]
    async fn an_unheld_deployment_leaves_the_holder_index() {
        let Some(directory) = local().await else { return };
        let holder = MemberId(format!("m-{}", uuid::Uuid::new_v4().simple()));
        let created = directory.create_deployment(DeploymentRecord::new(format!("held-{}", holder.0), "acme", 0)).await.unwrap();
        let mut held = created.clone();
        held.holder = Some(holder.clone());
        held.epoch = 1;
        let held = directory.replace_deployment(held, created.version).await.applied().unwrap();
        assert_eq!(directory.deployments_held_by(&holder).await.unwrap(), vec![held.clone()]);
        let parked = crate::park(&held, &holder, held.epoch).unwrap();
        directory.replace_deployment(parked, held.version).await.applied().unwrap();
        assert_eq!(directory.deployments_held_by(&holder).await.unwrap(), vec![]);
    }

    /// Waits until `receiver` has seen every one of `records`, which shows the follower has reached the stream.
    async fn await_versions(receiver: &mut broadcast::Receiver<DeploymentRecord>, records: &[DeploymentRecord]) {
        let mut awaited = records.iter().map(|record| (record.id.clone(), record.version)).collect::<HashMap<_, _>>();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !awaited.is_empty() {
                let seen = receiver.recv().await.expect("the feed runs");
                if awaited.get(&seen.id).is_some_and(|version| seen.version >= *version) { awaited.remove(&seen.id); }
            }
        }).await.expect("the records arrive");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_dynamodb_stream_delivers_every_change_in_version_order() {
        let Some(directory) = local().await else { return };
        let directory = Arc::new(directory);
        let mut records = Vec::new();
        for index in 0..3 { records.push(directory.create_deployment(DeploymentRecord::new(format!("shop-{index}"), "acme", 0)).await.unwrap()); }
        let mut receiver = directory.deployment_changes().expect("the DynamoDB directory follows its stream");
        await_versions(&mut receiver, &records).await;

        let seen = records.iter().map(|record| (record.id.clone(), record.version)).collect::<std::collections::BTreeMap<_, _>>();
        let last = crate::feed::tests::replace_concurrently(directory.clone(), records, 10).await;
        crate::feed::tests::expect_every_change(&mut receiver, seen, &last).await;

        let created = directory.create_deployment(DeploymentRecord::new("shop-late", "acme", 0)).await.unwrap();
        await_versions(&mut receiver, std::slice::from_ref(&created)).await;
    }

    #[derive(Debug)]
    struct CountScans(Arc<std::sync::atomic::AtomicUsize>);

    impl aws_sdk_dynamodb::config::Intercept for CountScans {
        fn name(&self) -> &'static str { "CountScans" }
        fn read_before_transmit(
            &self,
            context: &aws_sdk_dynamodb::config::interceptors::BeforeTransmitInterceptorContextRef<'_>,
            _: &aws_sdk_dynamodb::config::RuntimeComponents,
            _: &mut aws_sdk_dynamodb::config::ConfigBag,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            if context.request().headers().get("x-amz-target").is_some_and(|target| target.ends_with(".Scan")) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        }
    }

    #[derive(Debug)]
    struct HoldIterator(Arc<std::sync::atomic::AtomicBool>);

    impl aws_sdk_dynamodbstreams::config::Intercept for HoldIterator {
        fn name(&self) -> &'static str { "HoldIterator" }
        fn read_before_transmit(
            &self,
            context: &aws_sdk_dynamodbstreams::config::interceptors::BeforeTransmitInterceptorContextRef<'_>,
            _: &aws_sdk_dynamodbstreams::config::RuntimeComponents,
            _: &mut aws_sdk_dynamodbstreams::config::ConfigBag,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            if context.request().headers().get("x-amz-target").is_some_and(|target| target.ends_with(".GetShardIterator"))
                && !self.0.load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err("the stream iterator is held until the first update commits".into());
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_keyed_dynamodb_watch_recovers_an_update_during_startup_without_scanning_the_table() {
        let Some(writer) = local().await else { return };
        let mut record = writer.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = Client::from_conf(writer.client.config().to_builder().interceptor(CountScans(scans.clone())).build());
        let streams = StreamsClient::from_conf(writer.streams.config().to_builder().interceptor(HoldIterator(ready.clone())).build());
        let reader = Arc::new(DynamoDirectory::new(client, streams, writer.tables.clone()));
        let mut watched = crate::watch_deployment(reader, record.id.clone(), Duration::from_secs(60));
        drop(watched.wait_for(|current| current.is_some()).await.unwrap());

        record.epoch = 1;
        let version = record.version;
        writer.replace_deployment(record, version).await.applied().unwrap();
        ready.store(true, std::sync::atomic::Ordering::Relaxed);
        drop(tokio::time::timeout(Duration::from_secs(10), watched.wait_for(|record| {
            record.as_ref().is_some_and(|record| record.epoch == 1)
        })).await.unwrap().unwrap());
        assert_eq!(scans.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_watch_over_the_dynamodb_stream_sees_a_change_long_before_the_next_poll() {
        let Some(directory) = local().await else { return };
        let directory = Arc::new(directory);
        let created = directory.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let mut probe = directory.deployment_changes().unwrap();
        await_versions(&mut probe, std::slice::from_ref(&created)).await;
        let mut watched = crate::watch_deployment(directory.clone(), created.id.clone(), Duration::from_secs(60));
        tokio::time::timeout(Duration::from_secs(5), watched.changed()).await.unwrap().unwrap();

        let mut changed = created.clone();
        changed.epoch = 1;
        let changed = directory.replace_deployment(changed, created.version).await.applied().unwrap();
        tokio::time::timeout(Duration::from_secs(5), watched.changed()).await.expect("the change arrives long before the next poll").unwrap();
        assert_eq!(watched.borrow().as_ref().unwrap().version, changed.version);
    }

    #[test]
    fn write_error_classification_distinguishes_refusals_from_unknown_outcomes() {
        use aws_sdk_dynamodb::error::ErrorMetadata;
        use aws_sdk_dynamodb::operation::put_item::PutItemError;
        use aws_sdk_dynamodb::types::error::{InternalServerError, ProvisionedThroughputExceededException, ResourceNotFoundException};

        let meta = |code: &str| ErrorMetadata::builder().code(code).build();

        let internal: SdkError<PutItemError, ()> = SdkError::service_error(
            PutItemError::InternalServerError(InternalServerError::builder().meta(meta("InternalServerError")).build()),
            (),
        );
        assert!(write_error_is_unknown(&internal));

        let throttled: SdkError<PutItemError, ()> = SdkError::service_error(
            PutItemError::ProvisionedThroughputExceededException(
                ProvisionedThroughputExceededException::builder().meta(meta("ProvisionedThroughputExceededException")).build(),
            ),
            (),
        );
        assert!(!write_error_is_unknown(&throttled));

        let missing_table: SdkError<PutItemError, ()> = SdkError::service_error(
            PutItemError::ResourceNotFoundException(
                ResourceNotFoundException::builder().meta(meta("ResourceNotFoundException")).build(),
            ),
            (),
        );
        assert!(!write_error_is_unknown(&missing_table));

        let construction: SdkError<PutItemError, ()> = SdkError::construction_failure("bad request");
        assert!(!write_error_is_unknown(&construction));

        let timeout: SdkError<PutItemError, ()> = SdkError::timeout_error("timed out");
        assert!(write_error_is_unknown(&timeout));
    }

    #[tokio::test]
    async fn dynamodb_protected_capacity_fences_claims_drains_and_persists_moves() {
        use std::collections::BTreeMap;
        use uuid::Uuid;
        use crate::{CapacityChange, MemberPool, MemberRole, PlacementMove, PlacementPair, PlacementResources, RouteOutcome, StorageNamespaces, claim, now_ms, park};

        let Some(directory) = local().await else { return };
        let vector = |bytes: u64| PlacementResources { memory_bytes: bytes, cpu_millis_per_second: bytes, replay_bytes: bytes };
        directory.change_capacity(CapacityChange::Initialize { demand: vector(50) }).await.unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let mut members = BTreeMap::new();
        for (index, zone) in ["a", "b", "c"].into_iter().enumerate() {
            let id = MemberId(zone.into());
            let record = MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("127.0.0.1:810{index}")), availability_zone: zone.into(),
                engine_version: "test".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            };
            let record = directory.register_member(record).await.unwrap();
            directory.change_capacity(CapacityChange::Enroll { member: id.clone(), capacity: vector(100) }).await.unwrap();
            members.insert(id, record);
        }
        let [a, b, c] = ["a", "b", "c"].map(|id| MemberId(id.into()));
        let mut moved = members[&a].clone();
        moved.availability_zone = "unknown".into();
        assert_eq!(directory.replace_member(moved, members[&a].version).await.unwrap_err().code, "rtdb.directory/member-zone");
        let mut unguarded = DeploymentRecord::new("unguarded", "test", now_ms());
        unguarded.holder = Some(a.clone());
        assert_eq!(directory.create_deployment(unguarded).await.unwrap_err().code, "rtdb.directory/placement-revision");

        let mut app = DeploymentRecord::new("one", "test", now_ms());
        app.storage_namespaces = Some(namespaces);
        app.serving_residences = Some(Vec::new());
        let installed = directory.create_deployment(app).await.unwrap();
        let pair = |primary: &MemberId, backup: &MemberId, amount| PlacementPair {
            incarnation: installed.slot_generation, primary: primary.clone(), backup: backup.clone(), demand: vector(amount),
        };
        let revision = directory.capacity_state().await.unwrap().route_revision(&installed.id);
        assert!(directory.change_capacity(CapacityChange::Propose {
            revision, deployment: installed.id.clone(), pair: pair(&a, &b, 101), operation: Uuid::new_v4(),
        }).await.is_err());
        directory.change_capacity(CapacityChange::Propose {
            revision, deployment: installed.id.clone(), pair: pair(&a, &b, 50), operation: Uuid::new_v4(),
        }).await.unwrap();
        let admission = directory.capacity_admission(&installed.id, installed.slot_generation, &a).await.unwrap().unwrap();
        let open = claim(&installed, &a, &members, now_ms()).unwrap();
        assert!(directory.replace_deployment(open.clone(), installed.version).await.into_cas().is_err());
        assert!(directory.claim_with_capacity(open.clone(), installed.version, revision).await.into_cas().is_err());
        let mut held = directory.claim_with_capacity(open, installed.version, admission.revision)
            .await.into_applied().unwrap().unwrap();
        let page = directory.warm_placements(&b, None).await.unwrap();
        assert_eq!(page.placements.iter().map(|warm| warm.record.id.as_str()).collect::<Vec<_>>(), [held.id.as_str()]);
        assert!(page.after.is_none());
        assert!(directory.warm_placements(&a, None).await.unwrap().placements.is_empty());

        let operation = Uuid::new_v4();
        directory.change_capacity(CapacityChange::Propose {
            revision: admission.revision, deployment: held.id.clone(), pair: pair(&c, &b, 50), operation,
        }).await.unwrap();
        let pending = directory.capacity_state().await.unwrap();
        let transition = pending.transitions().next().unwrap();
        assert_eq!(pending.routes[&held.id].primary, a);
        assert!(directory.capacity_admission(&held.id, held.slot_generation, &c).await.unwrap().is_none());
        let mut draining = members[&a].clone();
        draining.state = MemberState::Draining;
        assert_eq!(directory.replace_member(draining.clone(), members[&a].version).await.unwrap_err().code, "rtdb.directory/placement-revision");
        assert!(directory.change_capacity(pending.settle(transition, RouteOutcome::Confirm { epoch: held.epoch })).await.is_err());

        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        assert_eq!(reopened.capacity_state().await.unwrap().transitions().next().unwrap().operation, operation);
        assert_eq!(reopened.warm_placements(&b, None).await.unwrap().placements.len(), 1);
        assert_eq!(reopened.warm_placements(&c, None).await.unwrap().placements.len(), 1);

        held.placement_move = Some(PlacementMove { request: operation, target: c.clone(), expires_at_ms: now_ms() + 60_000 });
        let version = held.version;
        let held = reopened.replace_deployment(held, version).await.into_applied().unwrap().unwrap();
        assert!(reopened.change_capacity(pending.settle(transition, RouteOutcome::Discard)).await.is_err());
        let parked = park(&held, &a, held.epoch).unwrap();
        let parked = reopened.replace_deployment(parked, held.version).await.into_applied().unwrap().unwrap();
        let open = claim(&parked, &c, &members, now_ms()).unwrap();
        let ready = reopened.claim_with_capacity(open, parked.version, pending.route_revision(&held.id)).await.into_applied().unwrap().unwrap();
        reopened.change_capacity(pending.settle(transition, RouteOutcome::Confirm { epoch: ready.epoch })).await.unwrap();
        let settled = reopened.capacity_state().await.unwrap();
        assert!(settled.transitions().next().is_none());
        assert_eq!(settled.routes[&held.id].primary, c);
        assert!(!settled.uses(&a));
        assert!(reopened.warm_placements(&c, None).await.unwrap().placements.is_empty());
        assert_eq!(reopened.warm_placements(&b, None).await.unwrap().placements.len(), 1);

        assert!(matches!(reopened.replace_member(draining, members[&a].version).await.unwrap(), Cas::Applied(_)));
        let forget_a = CapacityChange::ForgetWorker { member: a.clone() };
        assert!(reopened.change_capacity(forget_a.clone()).await.is_err());
        let mut retired = reopened.member(&a).await.unwrap().unwrap();
        let version = retired.version;
        retired.state = MemberState::Retired;
        assert!(matches!(reopened.replace_member(retired, version).await.unwrap(), Cas::Applied(_)));
        assert!(reopened.change_capacity(forget_a.clone()).await.unwrap());
        assert!(!reopened.change_capacity(forget_a).await.unwrap());
        let capacity = directory.capacity_state().await.unwrap();
        assert!(!capacity.workers.contains_key(&a));
        assert_eq!(capacity.route_revision(&held.id), settled.route_revision(&held.id));
    }

    #[tokio::test]
    async fn dynamodb_independent_route_revisions_and_shared_worker_capacity() {
        use std::collections::BTreeMap;
        use uuid::Uuid;
        use crate::{CapacityChange, MemberPool, MemberRole, PlacementPair, PlacementResources, StorageNamespaces, now_ms};

        let Some(directory) = local().await else { return };
        let vector = |amount| PlacementResources { memory_bytes: amount, cpu_millis_per_second: amount, replay_bytes: amount };
        directory.change_capacity(CapacityChange::Initialize { demand: vector(1) }).await.unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [8; 32] };
        let [a, b, c, d] = ["a", "b", "c", "d"].map(|id| MemberId(id.into()));
        for id in [&a, &b, &c, &d] {
            let record = MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("worker-{id}")), availability_zone: id.0.clone(),
                engine_version: "test".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            };
            directory.register_member(record).await.unwrap();
            directory.change_capacity(CapacityChange::Enroll { member: id.clone(), capacity: vector(100) }).await.unwrap();
        }
        let mut deployments = Vec::new();
        for name in ["north", "south", "extra-a", "extra-b"] {
            let mut record = DeploymentRecord::new(name, "test", now_ms());
            record.storage_namespaces = Some(namespaces);
            deployments.push(directory.create_deployment(record).await.unwrap());
        }
        let propose = |record: &DeploymentRecord, primary: &MemberId, backup: &MemberId, demand| CapacityChange::Propose {
            revision: 0, deployment: record.id.clone(), operation: Uuid::new_v4(),
            pair: PlacementPair { incarnation: record.slot_generation, primary: primary.clone(), backup: backup.clone(), demand: vector(demand) },
        };
        let (north, south) = tokio::join!(
            directory.change_capacity(propose(&deployments[0], &a, &b, 35)),
            directory.change_capacity(propose(&deployments[1], &c, &d, 35)),
        );
        assert!(north.unwrap());
        assert!(south.unwrap());
        let settled = directory.capacity_state().await.unwrap();
        assert_eq!(settled.route_revision(&deployments[0].id), 1);
        assert_eq!(settled.route_revision(&deployments[1].id), 1);
        let (first, second) = tokio::join!(
            directory.change_capacity(propose(&deployments[2], &a, &b, 40)),
            directory.change_capacity(propose(&deployments[3], &a, &b, 40)),
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let settled = directory.capacity_state().await.unwrap();
        assert_eq!(settled.routes.len(), 3);
        assert_eq!(settled.route_revision(&deployments[1].id), 1);
        let admitted = directory.capacity_admission(&deployments[1].id, deployments[1].slot_generation, &c).await.unwrap().unwrap();
        assert_eq!(admitted.revision, 1);

        let application = &deployments[0];
        let mut primary = directory.member(&a).await.unwrap().unwrap();
        let backup = directory.member(&b).await.unwrap().unwrap();
        primary.state = MemberState::Dead;
        primary = directory.replace_member(primary.clone(), primary.version).await.unwrap().applied().unwrap();
        let backup_claim = crate::claim(application, &b, &BTreeMap::from([(b.clone(), backup)]), now_ms()).unwrap();
        let held = directory.claim_with_capacity(backup_claim, application.version, settled.route_revision(&application.id))
            .await.into_applied().unwrap().unwrap();
        primary.state = MemberState::Eligible;
        primary = directory.replace_member(primary.clone(), primary.version).await.unwrap().applied().unwrap();
        let stale_claim = crate::claim(&held, &a, &BTreeMap::from([(a.clone(), primary)]), now_ms()).unwrap();
        assert!(directory.claim_with_capacity(stale_claim, held.version, settled.route_revision(&application.id)).await.into_cas().is_err());
    }

    #[tokio::test]
    async fn dynamodb_warm_placements_pages_through_the_worker_index_without_scanning() {
        use std::collections::{BTreeMap, BTreeSet};
        use uuid::Uuid;
        use crate::{CapacityChange, MemberPool, MemberRole, PlacementPair, PlacementResources, StorageNamespaces, claim, now_ms};

        let Some(directory) = local().await else { return };
        let vector = |bytes: u64| PlacementResources { memory_bytes: bytes, cpu_millis_per_second: bytes, replay_bytes: bytes };
        directory.change_capacity(CapacityChange::Initialize { demand: vector(10) }).await.unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [9; 32] };
        let mut members = BTreeMap::new();
        for (index, zone) in ["a", "b"].into_iter().enumerate() {
            let id = MemberId(zone.into());
            let record = MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("127.0.0.1:820{index}")), availability_zone: zone.into(),
                engine_version: "test".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            };
            let record = directory.register_member(record).await.unwrap();
            directory.change_capacity(CapacityChange::Enroll { member: id.clone(), capacity: vector(1_000) }).await.unwrap();
            members.insert(id, record);
        }
        let [a, b] = ["a", "b"].map(|id| MemberId(id.into()));
        let mut expected_ids = BTreeSet::new();
        for index in 0..10 {
            let mut app = DeploymentRecord::new(format!("app-{index:02}"), "test", now_ms());
            app.storage_namespaces = Some(namespaces);
            app.serving_residences = Some(Vec::new());
            let installed = directory.create_deployment(app).await.unwrap();
            let revision = directory.capacity_state().await.unwrap().route_revision(&installed.id);
            let pair = PlacementPair {
                incarnation: installed.slot_generation, primary: a.clone(), backup: b.clone(), demand: vector(10),
            };
            directory.change_capacity(CapacityChange::Propose {
                revision, deployment: installed.id.clone(), pair, operation: Uuid::new_v4(),
            }).await.unwrap();
            let admission = directory.capacity_admission(&installed.id, installed.slot_generation, &a).await.unwrap().unwrap();
            let open = claim(&installed, &a, &members, now_ms()).unwrap();
            directory.claim_with_capacity(open, installed.version, admission.revision).await.into_applied().unwrap().unwrap();
            expected_ids.insert(installed.id);
        }

        let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let client = Client::from_conf(directory.client.config().to_builder().interceptor(CountScans(scans.clone())).build());
        let reader = DynamoDirectory::new(client, directory.streams.clone(), directory.tables.clone());
        let first = reader.warm_placements(&b, None).await.unwrap();
        assert_eq!(first.placements.len(), 8);
        let cursor = first.after.expect("more than one warm placement page");
        let second = reader.warm_placements(&b, Some(&cursor)).await.unwrap();
        assert_eq!(second.placements.len(), 2);
        assert!(second.after.is_none());
        let observed: BTreeSet<_> = first.placements.into_iter().chain(second.placements)
            .map(|warm| warm.record.id).collect();
        assert_eq!(observed, expected_ids);
        assert_eq!(scans.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
