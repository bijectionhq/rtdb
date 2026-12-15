//! Whole-Cell recovery providers: the witness on the Cell's DynamoDB multi-Region strongly consistent table, and the
//! declared-loss source that reads a lost Cell's history in the partner region through a scoped reader session.
//! Both stay behind `RecoveryActivation`, which refuses until the owner qualifies E2.

use std::{sync::Arc, time::{Duration, SystemTime}};

use async_trait::async_trait;
use aws_credential_types::{Credentials, provider::SharedCredentialsProvider};
use aws_sdk_sts::primitives::{DateTime, DateTimeFormat};
use logkeeper_contract::CellId;
use rtdb_cell::lifecycle::region_recovery::{
    CellWriterEnrollment, NodeRecoveryPorts, RegionalOpening, RegionalSource, RegionalSourceCut,
};
use rtdb_domain::names::CellName;
use rtdb_effects::WallClock;
use rtdb_identity_aws::network::{Aws, AwsService, sdk_config};
use rtdb_keys::{
    StorageDomain,
    family_head::{
        FamilyAddress, FamilyMaterialRead,
        recovery::{
            RecoveryActivation, RecoveryAuthority, RecoveryRead, RegionalFamilyRead,
            cell::{WriterGeneration, WriterJournal},
            witness::{RecoveryWitness, WitnessTime},
        },
    },
};
use rtdb_outbound::AwsScope;
use rtdb_s3::witness_registers::DynamoWitnessRegisters;
use rtdb_value::error::{Anomaly, ConflictKind, ForbiddenKind, Kind, NotFoundKind, Result};

use super::Bound;
use crate::deployment::{Deployment, RecoveryWitnessTable};

/// STS session bounds for `AssumeRole`.
const MIN_SESSION_SECONDS: i64 = 900;
const MAX_SESSION_SECONDS: i64 = 3_600;

/// The witness through this process's own regional replica of the Cell's table.
pub(super) fn witness(aws: &Aws, wall: Arc<dyn WallClock>, table: &RecoveryWitnessTable) -> Result<Arc<RecoveryWitness>> {
    let client = aws_sdk_dynamodb::Client::new(&aws.sdk_config(AwsService::DynamoDb, aws.region()?)?);
    let registers = Arc::new(DynamoWitnessRegisters::new(client, table.table.clone()));
    let time = WitnessTime::new(wall, Duration::from_millis(table.clock_error_bound_ms));
    Ok(Arc::new(RecoveryWitness::new(registers, time)))
}

/// A cloud node's writer enrollment and coverage read, mounted only once the recovery activation opens.
pub(super) async fn node_ports(bound: &Bound<'_>, cell: &CellName) -> Result<Option<NodeRecoveryPorts>> {
    let Deployment::Cloud(cloud) = bound.deployment() else { return Ok(None) };
    let Ok(active) = RecoveryActivation::require() else { return Ok(None) };
    let witness = witness(bound.aws()?, Arc::clone(bound.effects().wall()), &cloud.recovery_witness)?;
    let generation = match WriterJournal::read_generation(witness.as_ref(), cell.as_str()).await? {
        WriterGeneration::Serving { generation, .. } => generation,
        WriterGeneration::Retired(_) => {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The Cell's writer generation is retired"));
        }
    };
    let cell = CellId::new(cell.as_str())
        .ok_or_else(|| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
    Ok(Some(NodeRecoveryPorts {
        writer: Arc::new(CellWriterEnrollment::new(Arc::new(active), witness.clone(), cell, generation)),
        coverage: witness,
    }))
}

/// The admitted loss's dedicated reader role and the lost Cell's history bucket in the partner region.
pub struct DeclaredLossReader {
    pub role_arn: String,
    pub bucket: String,
    pub region: String,
}

/// Opens a declared loss in the partner region: the history reader is an STS session of the dedicated reader role
/// whose session policy grants only `s3:GetObject` and `s3:ListBucket` under the manifest prefix and `kms:Decrypt`
/// through that bucket, all before the reader expiry. The family chain reads the surviving witness replica and partner material.
pub struct DeclaredLossSource {
    reader: DeclaredLossReader,
    sts: aws_sdk_sts::Client,
    history: AwsScope,
    clock: Arc<dyn WallClock>,
    witness: Arc<RecoveryWitness>,
    material: Arc<dyn FamilyMaterialRead>,
    authority: Arc<dyn RecoveryAuthority>,
}

impl DeclaredLossSource {
    pub fn new(
        aws: &Aws, reader: DeclaredLossReader, clock: Arc<dyn WallClock>, witness: Arc<RecoveryWitness>,
        material: Arc<dyn FamilyMaterialRead>, authority: Arc<dyn RecoveryAuthority>,
    ) -> Result<Self> {
        if material.region() != reader.region || !reader.role_arn.contains(":role/rtdb-loss/") {
            return Err(out_of_scope("The declared-loss reader must use the partner region and a dedicated rtdb-loss role"));
        }
        let sts = aws_sdk_sts::Client::new(&aws.sdk_config(AwsService::Sts, &reader.region)?);
        let history = aws.scope(AwsService::S3 { bucket: &reader.bucket }, &reader.region)?;
        Ok(Self { reader, sts, history, clock, witness, material, authority })
    }

    async fn history_reader(&self, cut: &RegionalSourceCut<'_>) -> Result<HistoryReader> {
        let now = self.clock.now().as_micros();
        let remaining = cut.expires_at.0.saturating_sub(now).div_euclid(1_000_000);
        if remaining <= 0 {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The scoped recovery reader has expired"));
        }
        let expires_at = DateTime::from_secs(cut.expires_at.0.div_euclid(1_000_000)).fmt(DateTimeFormat::DateTime)
            .map_err(|_| out_of_scope("The reader expiry has no RFC 3339 form"))?;
        let seconds = i32::try_from(remaining.clamp(MIN_SESSION_SECONDS, MAX_SESSION_SECONDS))
            .map_err(|_| out_of_scope("Invalid reader session duration"))?;
        let output = self.sts.assume_role()
            .role_arn(&self.reader.role_arn)
            .role_session_name(format!("rtdb-loss-{}", cut.fence.loss.operation.simple()))
            .policy(session_policy(&self.reader, cut.prefix.as_str(), &expires_at)?)
            .duration_seconds(seconds)
            .send()
            .await
            .map_err(|error| reader_unavailable(format!("The declared-loss reader session was not issued: {error}")))?;
        let issued = output.credentials()
            .ok_or_else(|| reader_unavailable("STS issued no declared-loss reader credentials".to_owned()))?;
        let credentials = Credentials::new(
            issued.access_key_id(), issued.secret_access_key(), Some(issued.session_token().to_owned()),
            SystemTime::try_from(*issued.expiration()).ok(), "rtdb-declared-loss-reader",
        );
        let scope = AwsScope::new(
            self.history.http().clone(), self.history.region().to_owned(), SharedCredentialsProvider::new(credentials),
        );
        Ok(HistoryReader { client: aws_sdk_s3::Client::new(&sdk_config(&scope)), bucket: self.reader.bucket.clone() })
    }
}

#[async_trait]
impl RegionalSource for DeclaredLossSource {
    async fn open(&self, cut: RegionalSourceCut<'_>) -> Result<RegionalOpening> {
        if cut.region != self.reader.region || cut.fence.loss.partner_region != self.reader.region
            || cut.fence.loss.source_cell != cut.source_cell
        {
            return Err(out_of_scope("The declared-loss source serves only its admitted partner region and Cell"));
        }
        let read = self.history_reader(&cut).await?;
        let family = FamilyAddress { domain: StorageDomain::new(cut.domain)?, founder: cut.founder };
        Ok(RegionalOpening {
            family: RegionalFamilyRead::new(family, self.witness.clone(), Arc::clone(&self.material)),
            authority: Arc::clone(&self.authority),
            read: Box::new(read),
        })
    }
}

/// Exact object reads of one assumed reader session.
/// A denied read is settled by one strongly consistent listing of exactly that key, which the session may make only
/// under its admitted prefix: S3 answers a `GetObject` for a missing key with 403 unless the caller may list the
/// whole bucket, so the listing alone tells a definitively missing object from a denial or an outage.
struct HistoryReader {
    client: aws_sdk_s3::Client,
    bucket: String,
}

/// What a failed history read says before any listing.
#[derive(Debug, Eq, PartialEq)]
enum Unread {
    Missing,
    /// A denial, which may hide a missing object: the exact listing decides.
    Denied,
    Unavailable,
}

fn unread(status: Option<u16>, no_such_key: bool) -> Unread {
    match (status, no_such_key) {
        (_, true) => Unread::Missing,
        (Some(403), false) => Unread::Denied,
        _ => Unread::Unavailable,
    }
}

/// A listing under `locator` returns keys in order, so the exact key, if present, is the first one listed.
fn listed_exactly<'a>(mut keys: impl Iterator<Item = &'a str>, locator: &str) -> bool {
    keys.next() == Some(locator)
}

impl HistoryReader {
    async fn listed(&self, locator: &str) -> Result<bool> {
        let output = self.client.list_objects_v2().bucket(&self.bucket).prefix(locator).max_keys(1).send().await
            .map_err(|error| reader_unavailable(format!("Declared-loss history listing failed: {error}")))?;
        Ok(listed_exactly(output.contents().iter().filter_map(|object| object.key()), locator))
    }
}

#[async_trait]
impl RecoveryRead for HistoryReader {
    async fn get(&self, locator: &str) -> Result<Vec<u8>> {
        let error = match self.client.get_object().bucket(&self.bucket).key(locator).send().await {
            Ok(output) => {
                let body = output.body.collect().await
                    .map_err(|error| reader_unavailable(format!("Declared-loss history body failed: {error}")))?;
                return Ok(body.into_bytes().to_vec());
            }
            Err(error) => error,
        };
        let no_such_key = matches!(error.as_service_error(), Some(aws_sdk_s3::operation::get_object::GetObjectError::NoSuchKey(_)));
        let status = error.raw_response().map(|response| response.status().as_u16());
        match unread(status, no_such_key) {
            Unread::Missing => Err(missing(locator)),
            Unread::Denied if !self.listed(locator).await? => Err(missing(locator)),
            Unread::Denied | Unread::Unavailable => {
                Err(reader_unavailable(format!("Declared-loss history read failed: {error}")))
            }
        }
    }
}

/// The exact session policy for one admitted prefix and expiry: object reads and listings under the prefix, and
/// decryption only through S3 for this bucket in the partner region, all strictly before the reader expiry.
fn session_policy(reader: &DeclaredLossReader, prefix: &str, expires_at: &str) -> Result<String> {
    let partition = reader.role_arn.split(':').nth(1).filter(|partition| !partition.is_empty())
        .ok_or_else(|| out_of_scope("The declared-loss reader role ARN names no partition"))?;
    let bucket = format!("arn:{partition}:s3:::{}", reader.bucket);
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": "s3:GetObject",
                "Resource": format!("{bucket}/{prefix}/*"),
                "Condition": { "DateLessThan": { "aws:CurrentTime": expires_at } },
            },
            {
                "Effect": "Allow",
                "Action": "s3:ListBucket",
                "Resource": bucket,
                "Condition": {
                    "StringLike": { "s3:prefix": format!("{prefix}/*") },
                    "DateLessThan": { "aws:CurrentTime": expires_at },
                },
            },
            {
                "Effect": "Allow",
                "Action": "kms:Decrypt",
                "Resource": "*",
                "Condition": {
                    "StringLike": { "kms:ViaService": format!("s3.{}.*", reader.region) },
                    "StringEquals": { "kms:EncryptionContext:aws:s3:arn": bucket },
                    "DateLessThan": { "aws:CurrentTime": expires_at },
                },
            },
        ],
    });
    Ok(policy.to_string())
}

fn out_of_scope(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::OutOfScope).code(), message)
}

fn missing(locator: &str) -> Anomaly {
    Anomaly::from_code(
        crate::errors::RECOVERY_OBJECT_MISSING, format!("The declared-loss history holds no object at {locator}"),
    )
}

fn reader_unavailable(message: String) -> Anomaly {
    Anomaly::from_code(crate::errors::RECOVERY_READER, message)
}

#[cfg(test)]
mod tests;
