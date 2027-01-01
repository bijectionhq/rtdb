//! The media and services of a process's sealed [`Deployment`] (Pass O §2, §3.3), cloud or local.
//! In-memory media are supplied by code through `rtdb_host::memory::MemoryMedia`.
//!
//! A cloud deployment keeps its keys under KMS and requires a CloudWatch destination for its nodes' metrics.
//! A local deployment keeps its keys on disk.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_crypto::{PublicKey, SignatureAlgorithm};
use rtdb_dr_recovery::family_head::recovery::witness::tenure::PoolSignerKeys;
use rtdb_identity::{Trust, UrnSubjectCodec};
use rtdb_identity_records::issuer_records::{MediaNames, StorageBinding};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;
use rtdb_deploy_config::{CertificateFiles, ClockBoundsConfig, Keepers, Local};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deployment_step;
use deployment_step::{self as step, Alphabet, BucketIssue};

/// The media of one cell's processes.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Deployment {
    Cloud(Cloud),
    Local(Local),
}

/// A cell in the cloud: registers in an S3 bucket, the storage domain's objects in S3, Azure Blob or GCS, its key home in key
/// buckets under a multi-Region AWS KMS key, Logkeeper's own media, and the CloudWatch namespace its nodes publish their
/// metrics to.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Cloud {
    /// The cell CA's anchors, PEM. They decide who may connect, and they certify evidence of any time.
    pub trust: PathBuf,
    /// The CAs that the cell no longer trusts to connect, whose evidence it still retains.
    #[serde(default)]
    pub retired_trust: Vec<RetiredCa>,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub identity: IdentitySource,
    /// RTDB's control registers.
    pub registers: RegistersBucket,
    pub keepers: Keepers,
    /// The buckets and the KMS key that belong to Logkeeper.
    pub log: LogMedia,
    pub domain: String,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub objects: CloudObjects,
    /// RTDB's own keys: lineages, keyrings, tokens, due signing and session state.
    pub keys: KmsKeyHome,
    pub recovery_history_bucket: String,
    pub recovery_witness: RecoveryWitnessTable,
    /// Present on every process of a Cell that ships recovery images: every node ships the databases whose writer seat
    /// it holds, and the one node of `pool`, the Cell's designated recovery node, coordinates the passes, owns the
    /// recovery buckets and, in a partner Cell, bears its replacements.
    #[serde(default)]
    pub recovery_shipping: Option<RecoveryShipping>,
    /// Present on every process of a Cell commissioned as the partner of a source Cell, beside `recoveryShipping`.
    #[serde(default)]
    pub recovery_partner: Option<RecoveryPartner>,
    pub metrics: CloudMetrics,
    /// The process's AWS settings, read from the root's environment snapshot when the document is decoded.
    #[serde(skip)]
    pub(crate) aws: rtdb_identity_aws::network::AwsSettings,
}

/// A former CA of a cell. It certifies evidence that was signed no later than its retirement, and no connection.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetiredCa {
    /// The former CA's anchors, PEM.
    pub ca_pem: String,
    /// When the last process of the cell gave up its certificate of this CA.
    pub retired_at: RetiredAt,
}

/// The instant at which a CA was retired, written with a time and an offset, such as `2026-03-01T12:00:00Z`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct RetiredAt(u64);

impl TryFrom<String> for RetiredAt {
    type Error = String;

    fn try_from(text: String) -> std::result::Result<Self, String> {
        rtdb_storage_encoding::instant_text::Instant::parse_iso(&text).and_then(|at| at.as_micros()).ok()
            .and_then(|at| step::epoch_millis(at.0))
            .map(Self)
            .ok_or_else(|| format!("{text:?} is not a time after 1970 with an offset, such as 2026-03-01T12:00:00Z"))
    }
}

impl RetiredAt {
    pub(crate) fn epoch_ms(self) -> u64 { self.0 }

    #[cfg(test)]
    pub(crate) fn from_epoch_ms(epoch_ms: u64) -> Self { Self(epoch_ms) }
}

/// Each role needs its own bucket for its rights, versioning and deletion policy.
fn own_buckets(roles: &[(&str, &str)]) -> Result<()> {
    match step::bucket_issue(roles) {
        None => Ok(()),
        Some(BucketIssue::Empty(role)) => Err(invalid(format!("{role} names no bucket"))),
        Some(BucketIssue::Shared { first, second, bucket }) => {
            Err(invalid(format!("{first} and {second} both name the bucket {bucket}. Each needs its own")))
        }
    }
}

/// The anchors of each retired CA, with its retirement.
pub(crate) fn retired_anchors(retired: &[RetiredCa]) -> Result<Vec<(Trust, RetiredAt)>> {
    retired.iter().map(|ca| {
        let anchors = Trust::from_pem(ca.ca_pem.as_bytes(), Arc::new(UrnSubjectCodec::rtdb()))
            .map_err(|refusal| invalid(format!("caPem of a retired CA: {}", refusal.message.unwrap_or_default())))?;
        Ok((anchors, ca.retired_at))
    }).collect()
}

/// The Cell's recovery witness: a DynamoDB global table in multi-Region strong consistency across the serving region,
/// the recovery region and a third witness region. Each process uses the replica in its own AWS region.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoveryWitnessTable {
    pub table: String,
    /// The bound on the host clock's error that witness time adds to every local reading.
    pub clock_error_bound_ms: u64,
}

/// The public half of a pool's signer, written as the `pool_signer` operation of Control answers it: the standard Base64 of
/// its SubjectPublicKeyInfo.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct PoolSignerKey(PublicKey);

impl TryFrom<String> for PoolSignerKey {
    type Error = String;

    fn try_from(text: String) -> std::result::Result<Self, String> {
        let malformed = || format!("{text:?} is not the Base64 SubjectPublicKeyInfo of an Ed25519 pool signer");
        let spki = STANDARD.decode(&text).map_err(|_| malformed())?;
        let key = PublicKey::from_spki(&spki).map_err(|_| malformed())?;
        let ed25519 = key.algorithm() == SignatureAlgorithm::Ed25519;
        step::signer(key, ed25519).map(Self).ok_or_else(malformed)
    }
}

/// The keys of one pool's signer that readers of its recovery certificates accept.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PoolSigners {
    pub present: PoolSignerKey,
    /// The former keys whose certificates can still be opened. A key stays here until the last bucket of its time expired,
    /// and one that became known to others leaves at once.
    #[serde(default)]
    pub former: Vec<PoolSignerKey>,
}

/// The accepted keys of every pool of one Cell. It refuses no key at all, and a key named twice: a pool that takes a
/// new key must not leave a compromised one accepted in another place.
pub(crate) fn pool_signer_keys(field: &str, pools: &BTreeMap<String, PoolSigners>) -> Result<PoolSignerKeys> {
    let mut named = BTreeSet::new();
    let mut keys = pools.values().flat_map(|pool| std::iter::once(&pool.present).chain(&pool.former)).map(|PoolSignerKey(key)| key);
    if !keys.clone().all(|key| named.insert(key.spki())) {
        return Err(invalid(format!("{field} names one key twice")));
    }
    let first = keys.next().ok_or_else(|| invalid(format!("{field} names no pool")))?;
    Ok(PoolSignerKeys::new(first.clone(), keys.cloned()))
}

/// A source Cell's recovery shipping: its designated recovery node's pool, its certified bucket class, its cadence and
/// its serving-region recovery bucket.
/// The recovery region's copies go to `recoveryHistoryBucket`; the serving region's to `servingBucket`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoveryShipping {
    /// The pool of the Cell's designated recovery node, which runs exactly one node.
    pub pool: String,
    pub class: String,
    pub width_seconds: u64,
    pub window_seconds: u64,
    pub shipper_period_seconds: u64,
    pub bucket_period_seconds: u64,
    pub serving_bucket: String,
    /// The literal history root every barrier prefix `<root>/<cell>/<barrier>` lies under.
    pub history_root: String,
    /// The signers of this Cell's own pools, by pool. A node signs no certificate with a key that is not here.
    pub pool_signers: BTreeMap<String, PoolSigners>,
    /// How many commits of one database the loss of the region may cost. A user write past it is refused
    /// (`rtdb/region-uncovered`) until a newer image covers more. Without it nothing bounds the loss. It must exceed what a
    /// database commits in a shipping period and one pass, and it must be off in a cell whose recovery region is lost,
    /// since no image is certified there.
    #[serde(default)]
    pub max_uncovered_commits: Option<std::num::NonZeroU64>,
}

impl RecoveryShipping {
    fn validate(&self) -> Result<()> {
        if !step::shipping_named(self.pool.len(), self.class.len(), self.history_root.len(), self.history_root.ends_with('/'))
            || !step::periods_hold(self.width_seconds, self.window_seconds, self.shipper_period_seconds, self.bucket_period_seconds)
        {
            return Err(invalid("recoveryShipping needs its designated pool, a class, a history root, positive periods and a window at least its width"));
        }
        pool_signer_keys("recoveryShipping.poolSigners", &self.pool_signers)?;
        Ok(())
    }
}

/// The source Cell this Cell is the commissioned partner of, in that Cell's recovery region (this Cell's own region).
/// Control reads and fences the source through the source's witness replica here, and dials the designated recovery
/// node, the one node of `recoveryShipping.pool`, to open the source and bear replacements.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoveryPartner {
    pub source_cell: String,
    pub source_domain: String,
    /// The source Cell's recovery witness; this process reads its replica in this region.
    pub source_witness: RecoveryWitnessTable,
    /// The source Cell's recovery history bucket in this region.
    pub source_history_bucket: String,
    /// The source domain's key-home replica bucket in this region, under the source domain key's regional replica.
    pub source_replica_key_bucket: String,
    pub source_replica_kms_key_arn: KmsKeyArn,
    /// The source Cell's dedicated declared-loss reader role (`role/rtdb-loss/...`).
    pub reader_role_arn: String,
    /// The signers of the source Cell's pools, by pool, which its writer tenures and its recovery certificates open under.
    pub source_pool_signers: BTreeMap<String, PoolSigners>,
}

impl RecoveryPartner {
    fn validate(&self, cloud: &Cloud) -> Result<()> {
        let region = cloud.keys.kms_key_arn.region();
        if cloud.recovery_shipping.is_none() {
            return Err(invalid("recoveryPartner needs recoveryShipping, whose designated node bears the replacements"));
        }
        let named = step::source_named(
            self.source_cell.len(), self.source_domain.len(), self.source_history_bucket.len(), self.source_replica_key_bucket.len(),
        );
        step::partner_source(named, self.reader_role_arn.contains(":role/rtdb-loss/"), self.source_replica_kms_key_arn.region() == region)
            .map_err(|issue| match issue {
                step::SourceIssue::Unnamed => invalid("recoveryPartner names the source Cell, its media and dedicated reader role"),
                step::SourceIssue::Foreign => invalid("recoveryPartner reads the source's media in this Cell's own region"),
            })?;
        if !step::another_cell(self.source_domain == cloud.domain, self.source_witness.table == cloud.recovery_witness.table) {
            return Err(invalid("recoveryPartner names another Cell's domain and witness"));
        }
        pool_signer_keys("recoveryPartner.sourcePoolSigners", &self.source_pool_signers)?;
        self.source_witness.validate()
    }
}

/// The CloudWatch destination every cloud node uses for its metrics, including its pool's read demand.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CloudMetrics {
    pub namespace: MetricNamespace,
}

/// A custom CloudWatch namespace for a cloud deployment.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct MetricNamespace(String);

impl TryFrom<String> for MetricNamespace {
    type Error = String;

    fn try_from(namespace: String) -> std::result::Result<Self, String> {
        let custom = step::custom_namespace(namespace.trim().is_empty(), namespace.starts_with(':'), namespace.starts_with("AWS/"));
        if !custom || !step::spells(Alphabet::Namespace, namespace.as_bytes(), 1, 255) {
            return Err(format!("Invalid custom CloudWatch namespace {namespace:?}"));
        }
        Ok(Self(namespace))
    }
}

impl MetricNamespace {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// How a process, or an operator, obtains its node certificate. A node presents that identity to its clients too
/// (`NodeIdentity::client_listener_config`): a data pool's certificate names the pool's client hostname, so no
/// deployment carries a separate client certificate or key.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum IdentitySource {
    /// Issued, and renewed for the process's life, by the cell's issuance function at `url`.
    Issued { url: String, #[serde(rename = "caCertificate")] ca_certificate: String },
    /// A certificate that is never renewed: its standing turns `Expiring` one lead before `not_after`.
    Certificate(CertificateFiles),
}

/// Logkeeper's own media. The keepers hold rights on these buckets, and RTDB keeps nothing of its own in them.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LogMedia {
    /// The head of each log, the pools' directories and the keepers' hints.
    pub registers: RegistersBucket,
    /// The segment keys, and the pools' keys that wrap them.
    pub keys: KmsKeyHome,
}

/// A bucket of registers, whose owner mounts its namespace at the root.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistersBucket {
    pub bucket: String,
}

/// An S3 bucket and an optional key prefix within it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct S3Location {
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
}

trait ClockBounds {
    fn to_bounds(self) -> Result<rtdb_domain::lapse::ClockBounds>;
}

impl ClockBounds for ClockBoundsConfig {
    fn to_bounds(self) -> Result<rtdb_domain::lapse::ClockBounds> {
        rtdb_domain::lapse::ClockBounds::new(self.max_behind_us, self.max_ahead_us, self.max_rate_ppm)
            .ok_or_else(|| {
                invalid(
                    "keepers.clockBounds requires maxBehindUs <= maxAheadUs <= MAX_CLOCK_BOUND_US \
                     and maxRatePpm <= MAX_CLOCK_RATE_PPM",
                )
            })
    }
}

pub(crate) trait KeeperBounds {
    fn resolved_clock_bounds(&self) -> Result<rtdb_domain::lapse::ClockBounds>;
    fn resolved_operator_key(&self) -> Result<Option<[u8; 32]>>;
}

impl KeeperBounds for Keepers {
    /// Resolved X-7 clock bounds floor (defaulting to [`rtdb_domain::lapse::ClockBounds::DEFAULT`]).
    fn resolved_clock_bounds(&self) -> Result<rtdb_domain::lapse::ClockBounds> {
        match self.clock_bounds {
            Some(cfg) => cfg.to_bounds(),
            None => Ok(rtdb_domain::lapse::ClockBounds::DEFAULT),
        }
    }

    fn resolved_operator_key(&self) -> Result<Option<[u8; 32]>> {
        self.operator_key.as_deref().map(|key| {
            rtdb_storage_encoding::ordered_hex::parse_hex_bytes(key)
                .ok_or_else(|| invalid("keepers.operatorKey must be an Ed25519 public key in 64 lowercase hex digits"))
        }).transpose()
    }
}

/// Where a cloud storage domain's objects live.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum CloudObjects {
    S3(S3Location),
    #[serde(rename_all = "camelCase")]
    Azure { storage_account: String, container: String, prefix: Option<String>, token_file: PathBuf, ca_certificate: String },
    #[serde(rename_all = "camelCase")]
    Gcs { project_id: String, bucket: String, prefix: Option<String>, token_file: PathBuf, ca_certificate: String },
}

/// A cloud key home: two key buckets, each beside a replica of the home's multi-Region KMS key; each medium's S3 and
/// KMS clients use the region its key's ARN names.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KmsKeyHome {
    pub primary_bucket: String,
    pub replica_bucket: String,
    pub kms_key_arn: KmsKeyArn,
    pub replica_kms_key_arn: KmsKeyArn,
}

/// A KMS key ARN, `arn:<partition>:kms:<region>:<account>:key/<id>`, with its region parsed out.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct KmsKeyArn {
    arn: String,
    region: String,
}

impl TryFrom<String> for KmsKeyArn {
    type Error = String;

    fn try_from(arn: String) -> std::result::Result<Self, String> {
        let region = match arn.splitn(6, ':').collect::<Vec<_>>().as_slice() {
            ["arn", partition, "kms", region, account, resource]
                if step::names_key(partition.len(), region.len(), account.len(), resource.len(), resource.starts_with("key/")) =>
                (*region).to_owned(),
            _ => return Err(format!("{arn} is not a KMS key ARN naming its region: arn:<partition>:kms:<region>:<account>:key/<id>")),
        };
        Ok(Self { arn, region })
    }
}

impl CloudObjects {
    /// The key prefix of the domain's objects. An empty one is none, as the providers read it.
    fn prefix(&self) -> Option<&str> {
        let (Self::S3(S3Location { prefix, .. }) | Self::Azure { prefix, .. } | Self::Gcs { prefix, .. }) = self;
        prefix.as_deref().filter(|prefix| !prefix.is_empty())
    }

    /// The S3 bucket that holds the objects. Azure and Google keep their buckets under names of their own.
    fn s3_bucket(&self) -> Option<&str> {
        if let Self::S3(s3) = self { Some(&s3.bucket) } else { None }
    }

    /// Refuses a provider outside AWS without what a process needs to reach it.
    fn reached(&self) -> Result<()> {
        let (reached, needs) = match self {
            Self::S3(_) => return Ok(()),
            Self::Azure { storage_account, container, token_file, ca_certificate, .. } => (
                step::provider_reached(
                    step::spells(Alphabet::Account, storage_account.as_bytes(), 3, 24), provider_name(container),
                    token_file.is_absolute(), ca_certificate.trim().is_empty(),
                ),
                "Azure needs an account, a container in lowercase, an absolute token file and a CA bundle",
            ),
            Self::Gcs { project_id, bucket, token_file, ca_certificate, .. } => (
                step::provider_reached(
                    !project_id.is_empty(), provider_name(bucket), token_file.is_absolute(), ca_certificate.trim().is_empty(),
                ),
                "GCS needs a project, a bucket in lowercase, an absolute token file and a CA bundle",
            ),
        };
        if reached { Ok(()) } else { Err(invalid(needs)) }
    }

    fn validate(&self) -> Result<()> {
        self.reached()?;
        if let Some(prefix) = self.prefix() {
            rtdb_unit_contract::ObjectKey::new(prefix).map_err(|_| invalid(format!(
                "The object prefix {prefix} must be a key without a slash at either end")))?;
        }
        Ok(())
    }
}

/// Whether `name` is spelled as Azure and GCS spell a container or a bucket. They hold none in another spelling.
fn provider_name(name: &str) -> bool {
    step::spells(Alphabet::Bucket, name.as_bytes(), 1, usize::MAX)
}

/// The one name of the absolute `path`: every link on the way is followed, as the process that opens it would. The part
/// that does not exist yet is taken as written, which is how the process creates it.
fn resolved(path: &Path) -> Result<PathBuf> {
    let mut place = PathBuf::new();
    for part in path.components() {
        match part {
            std::path::Component::ParentDir => { place.pop(); }
            std::path::Component::CurDir => {}
            part => {
                place.push(part);
                canonical_part(&mut place)?;
            }
        }
    }
    Ok(place)
}

fn canonical_part(place: &mut PathBuf) -> Result<()> {
    let result = std::fs::canonicalize(place.as_path())
        .map_err(|error| (error.kind() == std::io::ErrorKind::NotFound, error));
    if let Some(real) = step::resolved_part(result)
        .map_err(|error| Anomaly::from_code(crate::errors::IO, format!("{}: {error}", place.display())))?
    {
        *place = real;
    }
    Ok(())
}

impl KmsKeyArn {
    pub fn as_str(&self) -> &str { &self.arn }

    pub fn region(&self) -> &str { &self.region }
}

impl Cloud {
    /// The buckets of the document, each with the field that names it.
    fn bucket_roles(&self) -> Vec<(&'static str, &str)> {
        let mut roles = vec![
            ("registers.bucket", self.registers.bucket.as_str()),
            ("log.registers.bucket", self.log.registers.bucket.as_str()),
            ("log.keys.primaryBucket", self.log.keys.primary_bucket.as_str()),
            ("log.keys.replicaBucket", self.log.keys.replica_bucket.as_str()),
            ("keys.primaryBucket", self.keys.primary_bucket.as_str()),
            ("keys.replicaBucket", self.keys.replica_bucket.as_str()),
            ("recoveryHistoryBucket", self.recovery_history_bucket.as_str()),
        ];
        roles.extend(self.objects.s3_bucket().map(|bucket| ("objects.s3.bucket", bucket)));
        roles.extend(self.recovery_shipping.as_ref().map(|shipping| ("recoveryShipping.servingBucket", shipping.serving_bucket.as_str())));
        roles
    }

    fn validate(&self) -> Result<()> {
        self.objects.validate()?;
        own_buckets(&self.bucket_roles())?;
        if !step::separate_keys(
            self.log.keys.kms_key_arn == self.keys.kms_key_arn,
            self.log.keys.replica_kms_key_arn == self.keys.replica_kms_key_arn,
        ) {
            return Err(invalid("log.keys and keys both name one KMS key. Each needs its own"));
        }
        retired_anchors(&self.retired_trust)?;
        self.recovery_witness.validate()?;
        if let Some(shipping) = &self.recovery_shipping {
            shipping.validate()?;
        }
        if let Some(partner) = &self.recovery_partner {
            partner.validate(self)?;
        }
        Ok(())
    }
}

fn place(scheme: &str, parts: &[&str], prefix: Option<&str>) -> String {
    let mut name = format!("{scheme}://{}", parts.join("/"));
    if let Some(prefix) = prefix {
        name.push('/');
        name.push_str(prefix);
    }
    name
}

fn object_place(objects: &CloudObjects) -> String {
    match objects {
        CloudObjects::S3(s3) => place("s3", &[&s3.bucket], objects.prefix()),
        CloudObjects::Azure { storage_account, container, .. } =>
            place("azure", &[storage_account, container], objects.prefix()),
        CloudObjects::Gcs { bucket, .. } => place("gs", &[bucket], objects.prefix()),
    }
}

impl Deployment {
    /// The checks the field types cannot carry: a local deployment's directories are absolute, a cloud key home is not
    /// its objects' bucket, and keepers have a positive `q` and enough distinct zones for the deployment.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Cloud(cloud) => cloud.validate()?,
            Self::Local(local) => local.validate_paths().map_err(invalid)?,
        }
        self.validate_log_policy()
    }

    /// The storage domain's name.
    pub fn domain(&self) -> &str {
        match self {
            Self::Cloud(cloud) => &cloud.domain,
            Self::Local(local) => &local.domain,
        }
    }

    /// The storage domain with the names of its media, which a process compares with the records of its pool and the domain.
    /// One medium has one name: [`Self::validate`] admits one spelling of a cloud name, and a local path is resolved here.
    ///
    /// A local cell keeps its registers beside its objects, so its names are relative to the directory of both, and the
    /// cell can be moved as a whole.
    pub fn binding(&self) -> Result<StorageBinding> {
        let media = match self {
            Self::Cloud(cloud) => MediaNames {
                objects: object_place(&cloud.objects),
                primary_keys: place("s3", &[&cloud.keys.primary_bucket], None),
                replica_keys: place("s3", &[&cloud.keys.replica_bucket], None),
                log_registers: place("s3", &[&cloud.log.registers.bucket], None),
                log_primary_keys: place("s3", &[&cloud.log.keys.primary_bucket], None),
                log_replica_keys: place("s3", &[&cloud.log.keys.replica_bucket], None),
            },
            Self::Local(local) => {
                let (cell, keys) = (resolved(&local.directory)?, resolved(&local.keys.directory)?);
                let keys = step::key_path_step(keys.strip_prefix(&cell), keys.as_path());
                let copy = |name: &str| format!("file:{}", keys.join(name).display());
                MediaNames {
                    objects: "file:objects".into(), primary_keys: copy("primary"), replica_keys: copy("secondary"),
                    log_registers: "file:logkeeper".into(), log_primary_keys: copy("log/primary"), log_replica_keys: copy("log/secondary"),
                }
            }
        };
        Ok(StorageBinding { domain: rtdb_store::register::Domain::new(self.domain()), media })
    }

    /// Whether both documents name the registers that hold one set of bindings and one set of log heads.
    pub fn same_registers(&self, other: &Self) -> Result<bool> {
        Ok(match (self, other) {
            (Self::Cloud(one), Self::Cloud(other)) => one.registers == other.registers && one.log.registers == other.log.registers,
            (Self::Local(one), Self::Local(other)) => resolved(&one.directory)? == resolved(&other.directory)?,
            _ => false,
        })
    }

    /// The cell CA's anchors.
    pub fn trust(&self) -> &Path {
        match self {
            Self::Cloud(cloud) => &cloud.trust,
            Self::Local(local) => &local.trust,
        }
    }

    /// The CAs whose retained evidence still counts, and whose certificates do not connect. A local cell has none.
    pub fn retired_trust(&self) -> &[RetiredCa] {
        match self {
            Self::Cloud(cloud) => &cloud.retired_trust,
            Self::Local(_) => &[],
        }
    }

    pub fn keepers(&self) -> &Keepers {
        match self {
            Self::Cloud(cloud) => &cloud.keepers,
            Self::Local(local) => &local.keepers,
        }
    }

    fn validate_log_policy(&self) -> Result<()> {
        let keepers = self.keepers();
        keepers.resolved_operator_key()?;
        validate_quiet(keepers.quiet_ms)?;
        keepers.resolved_clock_bounds()?;
        let zones = keepers.zones.iter().map(|name| {
            rtdb_domain::names::AvailabilityZoneId::parse(name)
                .map(|_| name).ok_or_else(|| invalid("Invalid Availability Zone ID"))
        }).collect::<Result<std::collections::BTreeSet<_>>>()?;
        let minimum_zones = step::least_zones(matches!(self, Self::Local(_)), keepers.zones.len());
        if !step::zones_suffice(zones.len(), minimum_zones) {
            return Err(invalid(format!("keepers.zones must name at least {minimum_zones} distinct zones")));
        }
        Ok(())
    }
}

fn validate_quiet(millis: u64) -> Result<()> {
    if !step::quiet_window(millis) {
        return Err(invalid("keepers.quietMs must be positive"));
    }
    rtdb_cell::decide::QuietWindow::admit(std::time::Duration::from_millis(millis))
        .map_err(|refusal| invalid(format!("keepers.quietMs: {}", refusal.message.unwrap_or_default())))?;
    Ok(())
}

impl RecoveryWitnessTable {
    fn validate(&self) -> Result<()> {
        let table = &self.table;
        if !step::spells(Alphabet::Table, table.as_bytes(), 3, 255) {
            return Err(invalid("recoveryWitness.table must be a DynamoDB table name"));
        }
        if self.clock_error_bound_ms == 0 {
            return Err(invalid("recoveryWitness.clockErrorBoundMs must be positive"));
        }
        Ok(())
    }
}

pub(crate) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_DEPLOYMENT, message)
}
