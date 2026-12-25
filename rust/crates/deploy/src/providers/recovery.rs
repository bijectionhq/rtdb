//! Whole-Cell recovery providers: the witness on the Cell's DynamoDB multi-Region strongly consistent table, and the
//! declared-loss source that reads a lost Cell's history in the partner region through a scoped reader session.
//! Both stay behind `RecoveryActivation`, which refuses until the owner qualifies E2.

use std::{sync::Arc, time::{Duration, SystemTime}};

use async_trait::async_trait;
use aws_credential_types::{Credentials, provider::SharedCredentialsProvider};
use aws_sdk_sts::primitives::{DateTime, DateTimeFormat};
use logkeeper_contract::CellId;
use logkeeper_contract::EvidenceVerifier;
use rtdb_cell::lifecycle::region_recovery::{
    CellWriterEnrollment, ControlRecoveryPorts, NodeRecoveryPorts, RegionalOpening, RegionalSource, RegionalSourceCut,
    assembly::{PartnerOpeningPorts, ShippingRecoveryPorts, ShippingRole, SourceRecoveryPorts},
    barrier::BarrierPlacement,
    enrollment::ShippedCuts,
};
use rtdb_host::KeyHomeMedia;
use rtdb_identity::PoolAddress;
use logkeeper_net::S3Objects;
use rtdb_domain::names::CellName;
use logkeeper_contract::effects::WallClock;
use rtdb_identity_aws::network::{Aws, AwsService, sdk_config};
use rtdb_keys::{
    StorageDomain,
    bucket::RegionalGenerations,
    keyrings::ReplicaLineageKeys,
    family_head::{
        FamilyAddress, FamilyMaterialRead,
        recovery::{
            RecoveryActivation, RecoveryAuthority, RecoveryRead, RegionalFamilyRead, Window,
            buckets::{BucketGenerations, BucketSchedule},
            cell::JournalWriterAuthority,
            custody::RegionalCustody,
            family_state::{FamilyHeads, RegionalFamilyMaterial, RegionalMedium},
            witness::{
                RecoveryWitness, WitnessTime,
                authority::{KeyHomeRecoveryKeys, MaterialEvidence, ReplicaRecoveryKeys, WitnessRecoveryAuthority},
                tenure::KeeperTenures,
            },
        },
    },
};
use rtdb_outbound::AwsScope;
use rtdb_s3::witness_registers::DynamoWitnessRegisters;
use rtdb_value::error::{Anomaly, ForbiddenKind, Kind, NotFoundKind, Result};

use super::Bound;
use crate::deployment::{Cloud, Deployment, KmsKeyArn, RecoveryPartner, RecoveryShipping, RecoveryWitnessTable};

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

/// The activation of whole-Cell recovery, or `None` while its gate is closed. A deployment that configures recovery then
/// runs without it, so the process says so at error level: an operator must not count on a recovery that does not run.
fn activation(role: &'static str, configured: bool) -> Option<RecoveryActivation> {
    let refused = match RecoveryActivation::require() {
        Ok(active) => return Some(active),
        Err(refused) => refused,
    };
    if configured {
        tracing::error!(
            role, code = %refused.code.name, reason = %refused,
            "This deployment configures region recovery, but this build does not run it: no database survives the loss of its region"
        );
    }
    None
}

/// A cloud node's writer enrollment and coverage read, mounted only once the recovery activation opens, and, in a Cell
/// with `recoveryShipping`, its shipping ports: every node ships the databases whose writer seat it holds, and the one
/// node of `recoveryShipping.pool` is the designated recovery node. `keepers` verifies this Cell's keepers' tenure
/// evidence under its own trust anchors.
pub(super) async fn node_ports(
    bound: &Bound<'_>, cell: &CellName, key_home: &KeyHomeMedia, scope: &PoolAddress, keepers: Arc<dyn EvidenceVerifier>,
) -> Result<Option<NodeRecoveryPorts>> {
    let Deployment::Cloud(cloud) = bound.deployment() else { return Ok(None) };
    let Some(active) = activation("node", cloud.recovery_shipping.is_some()) else { return Ok(None) };
    let witness = witness(bound.aws()?, Arc::clone(bound.effects().wall()), &cloud.recovery_witness)?;
    let cell = CellId::new(cell.as_str())
        .ok_or_else(|| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
    let active = Arc::new(active);
    let shipped = cloud.recovery_shipping.as_ref().map(|shipping| ShippedCuts {
        cuts: witness.clone(), max_uncovered_commits: shipping.max_uncovered_commits,
    });
    let writer = Arc::new(
        CellWriterEnrollment::enroll(active.clone(), witness.clone(), cell, Arc::clone(bound.effects().monotonic()), shipped).await?,
    );
    let shipping = match &cloud.recovery_shipping {
        Some(shipping) => {
            let keeper = Arc::new(KeeperTenures::new(witness.clone(), keepers));
            let source = source_ports(bound, shipping, key_home, scope, active.clone(), witness.clone(), keeper).await?;
            let role = if scope.pool.as_str() == shipping.pool {
                let partner = match &cloud.recovery_partner {
                    Some(partner) => Some(partner_ports(bound, cloud, partner, active.clone()).await?),
                    None => None,
                };
                ShippingRole::Designated { partner }
            } else {
                ShippingRole::Holder
            };
            Some(ShippingRecoveryPorts { source, role })
        }
        None => None,
    };
    Ok(Some(NodeRecoveryPorts {
        writer,
        coverage: witness,
        shipping,
    }))
}

/// A partner Cell's Control ports, mounted only once the recovery activation opens: the source Cell's witness replica
/// in this region as its view and the journal its loss fence commits through, and the designated recovery node's pool.
pub(super) fn control_ports(bound: &Bound<'_>) -> Result<Option<ControlRecoveryPorts>> {
    let Deployment::Cloud(cloud) = bound.deployment() else { return Ok(None) };
    let (Some(partner), Some(shipping)) = (&cloud.recovery_partner, &cloud.recovery_shipping) else { return Ok(None) };
    let Some(active) = activation("control", true) else { return Ok(None) };
    let active = Arc::new(active);
    let witness = witness(bound.aws()?, Arc::clone(bound.effects().wall()), &partner.source_witness)?;
    Ok(Some(ControlRecoveryPorts {
        active: active.clone(),
        region: cloud.keys.kms_key_arn.region().to_owned(),
        view: witness.clone(),
        writer: Arc::new(JournalWriterAuthority::new(active, witness)),
        pool: rtdb_store::register::Pool::new(shipping.pool.as_str()),
    }))
}

/// The designated recovery node's partner-side ports over the source Cell's media in this region alone: the source
/// witness replica, its keepers' tenure evidence under the source's trust anchors, its family material and history in
/// its history bucket, its bucket generations and lineage keys read from its key-home replica bucket under the source
/// domain key's regional replica, and the declared-loss reader. The host adds this Cell's own storage plane.
async fn partner_ports(
    bound: &Bound<'_>, cloud: &Cloud, partner: &RecoveryPartner, active: Arc<RecoveryActivation>,
) -> Result<PartnerOpeningPorts> {
    let aws = bound.aws()?;
    let wall = Arc::clone(bound.effects().wall());
    let region = cloud.keys.kms_key_arn.region().to_owned();
    let key = &partner.source_replica_kms_key_arn;
    let witness = witness(aws, Arc::clone(&wall), &partner.source_witness)?;
    let trust = rtdb_identity::Trust::from_pem(
        partner.source_trust_pem.as_bytes(), Arc::new(rtdb_identity::UrnSubjectCodec::logkeeper()),
    )?;
    let evidence = super::keepers::ca_verifier(&trust, &partner.source_retired_trust, wall.as_ref())?;
    let keeper = Arc::new(KeeperTenures::new(witness.clone(), evidence));
    let domain = StorageDomain::new(partner.source_domain.as_str())?;
    let generations = Arc::new(RegionalGenerations::open(domain.clone(), super::key_home::medium(aws, &partner.source_replica_key_bucket, key)?, bound.effects()));
    let replica = keyhome::RecoveryReplica::open(domain.as_str(), super::key_home::bucket(aws, &partner.source_replica_key_bucket, key).await?)
        .map_err(|error| Anomaly::from_code(crate::errors::KEY_HOME, format!("The source key-home replica does not open: {error}")))?;
    let kms: Arc<dyn keyhome::Kms> = Arc::new(keyhome::AwsKms::new(super::key_home::kms_client(aws, key)?, key.as_str().to_owned(), domain.as_str()));
    let keys = Arc::new(ReplicaRecoveryKeys::new(region.clone(), generations, Arc::new(ReplicaLineageKeys::new(replica, kms)))?);
    let medium = RegionalMedium::new(region.clone(), Arc::new(S3Objects::new(
        super::key_home::s3_client(aws, &partner.source_history_bucket, key)?, &partner.source_history_bucket,
    )))?;
    let material = Arc::new(RegionalFamilyMaterial::new(medium));
    let evidence = Arc::new(MaterialEvidence::new(keeper, material.clone()));
    let authority: Arc<dyn RecoveryAuthority> = Arc::new(WitnessRecoveryAuthority::new(
        witness.clone(), partner.source_cell.clone(), region.clone(), keys, evidence,
    ));
    let reader = DeclaredLossReader {
        role_arn: partner.reader_role_arn.clone(), bucket: partner.source_history_bucket.clone(), region: region.clone(),
    };
    let source = DeclaredLossSource::new(aws, reader, Arc::clone(&wall), witness.clone(), material, authority)?;
    Ok(PartnerOpeningPorts {
        active,
        region,
        view: witness,
        source: Arc::new(source),
    })
}

/// The source Cell's shipping and bucket ports: the serving region's copies in `servingBucket` under the domain key, the
/// recovery region's in the history bucket under the domain key's replica, family material in both, the bucket keys
/// from this region's key home and the bucket generations through the domain's key retirement. Writer tenure evidence
/// is read through `keeper`; the host lends signers only for the seats this node holds, so each node seals only the
/// databases it holds and the designated node reads every region's copy back.
async fn source_ports(
    bound: &Bound<'_>, shipping: &RecoveryShipping, key_home: &KeyHomeMedia, scope: &PoolAddress,
    active: Arc<RecoveryActivation>, witness: Arc<RecoveryWitness>, keeper: Arc<KeeperTenures>,
) -> Result<SourceRecoveryPorts> {
    let Deployment::Cloud(cloud) = bound.deployment() else {
        return Err(out_of_scope("Recovery shipping needs a cloud deployment"));
    };
    let aws = bound.aws()?;
    let serving_region = cloud.keys.kms_key_arn.region().to_owned();
    let partner_region = cloud.keys.replica_kms_key_arn.region().to_owned();
    let medium = |region: &str, bucket: &str, key: &KmsKeyArn| -> Result<RegionalMedium> {
        RegionalMedium::new(region.to_owned(), Arc::new(S3Objects::new(super::key_home::s3_client(aws, bucket, key)?, bucket)))
    };
    let serving = medium(&serving_region, &shipping.serving_bucket, &cloud.keys.kms_key_arn)?;
    let recovery = medium(&partner_region, &cloud.recovery_history_bucket, &cloud.keys.replica_kms_key_arn)?;
    let custody = Arc::new(RegionalCustody::new(serving.clone(), recovery.clone())?);
    let serving_material = Arc::new(RegionalFamilyMaterial::new(serving));
    let heads = Arc::new(FamilyHeads::new(
        witness.clone(), serving_material.clone(), Arc::new(RegionalFamilyMaterial::new(recovery)),
    )?);
    let domain = key_home.domain().clone();
    let (generations, retirement) = super::key_home::key_service(bound).await?.with_retirement();
    let lineages = Arc::clone(key_home.keyrings(scope).await?.lineages());
    let keys = Arc::new(KeyHomeRecoveryKeys::new(serving_region.clone(), generations, lineages)?);
    let evidence = Arc::new(MaterialEvidence::new(keeper.clone(), serving_material));
    let authority = Arc::new(WitnessRecoveryAuthority::new(
        witness.clone(), scope.cell.to_string(), serving_region.clone(), keys, evidence,
    ));
    let micros = |seconds: u64| {
        seconds.checked_mul(1_000_000).and_then(std::num::NonZeroU64::new)
            .ok_or_else(|| out_of_scope("recoveryShipping periods must be positive and bounded"))
    };
    let window = Window { width_micros: micros(shipping.width_seconds)?, window_micros: micros(shipping.window_seconds)? };
    let schedule = BucketSchedule::new(domain.clone(), shipping.class.clone(), window, [serving_region.clone(), partner_region.clone()])?;
    Ok(SourceRecoveryPorts {
        active,
        witness,
        authority,
        custody,
        heads,
        generations: Arc::new(BucketGenerations::new(domain.clone(), Arc::new(retirement))),
        keeper,
        domain,
        schedule,
        class: shipping.class.clone(),
        placement: BarrierPlacement { source_region: serving_region, partner_region, root: shipping.history_root.clone() },
        designated: rtdb_store::register::Pool::new(shipping.pool.as_str()),
        shipper_period: Duration::from_secs(shipping.shipper_period_seconds),
        bucket_period: Duration::from_secs(shipping.bucket_period_seconds),
    })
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
        (Some(404), true) => Unread::Missing,
        (Some(403), _) => Unread::Denied,
        _ => Unread::Unavailable,
    }
}

/// A listing under `locator` returns keys in order, so the exact key, if present, is the first one listed.
fn listed_exactly(page: &logkeeper_net::Page, locator: &str) -> Result<bool> {
    match page.keys_with_metadata.as_slice() {
        [first] if first.key.starts_with(locator) => Ok(first.key == locator),
        [] if page.next.is_none() => Ok(false),
        _ => Err(reader_unavailable("Declared-loss history listing did not establish the first key".into())),
    }
}

impl HistoryReader {
    async fn listed(&self, locator: &str) -> Result<bool> {
        let page = logkeeper_net::list_page(&self.client, &self.bucket, locator, None, 1).await
            .map_err(|error| reader_unavailable(format!("Declared-loss history listing failed: {error}")))?;
        listed_exactly(&page, locator)
    }
}

#[async_trait]
impl RecoveryRead for HistoryReader {
    async fn get(&self, locator: &str) -> Result<Vec<u8>> {
        let error = match rtdb_s3::acts::get_object(&self.client).bucket(&self.bucket).key(locator)
            .customize().interceptor(logkeeper_net::CompleteS3Read).send().await
        {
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
