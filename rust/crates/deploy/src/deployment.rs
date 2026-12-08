//! Which real media a process runs on (Pass O §2, §3.3): a sealed [`Deployment`], cloud or local, with no memory
//! variant. Memory media are code-built (`rtdb_host::memory::MemoryMedia`), never selected by a document.
//!
//! "A cloud deployment keeps its keys under KMS" is a type: [`Cloud::keys`] is a [`KmsKeyHome`], and [`Local::keys`] a
//! [`FileKeyHome`]; there is no field combination to refuse at run time.

use std::path::{Path, PathBuf};

use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;

/// The media of one cell's processes.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Deployment {
    Cloud(Cloud),
    Local(Local),
}

/// A cell in the cloud: registers in an S3 bucket, the storage domain's objects at a provider, its key home in key
/// buckets under a multi-Region AWS KMS key.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Cloud {
    /// The cell CA's anchors, PEM.
    pub trust: PathBuf,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub identity: IdentitySource,
    pub registers: S3Location,
    pub keepers: Keepers,
    pub domain: String,
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub objects: CloudObjects,
    pub keys: KmsKeyHome,
    /// The cell's client certificate, a SAN per pool hostname or a wildcard for the cell, and its PEM private key: what
    /// a node presents to clients. Never the node identity.
    pub client_tls: CertificateFiles,
}

/// A cell on one machine's disk: registers, objects and keys under absolute local directories, and a pre-issued
/// identity.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Local {
    /// The cell's registers under `registers/`, and the storage domain's objects under `objects/<domain>/`.
    pub directory: PathBuf,
    /// The cell CA's anchors, PEM.
    pub trust: PathBuf,
    pub identity: CertificateFiles,
    pub keepers: Keepers,
    pub domain: String,
    pub keys: FileKeyHome,
    /// The cell's client certificate and its private key, as [`Cloud::client_tls`].
    pub client_tls: CertificateFiles,
}

/// How a process, or an operator, obtains its node certificate.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum IdentitySource {
    /// Issued, and renewed for the process's life, by the cell's issuance function at `url`.
    Issued { url: String },
    /// A certificate that is never renewed: its standing turns `Expiring` one lead before `not_after`.
    Certificate(CertificateFiles),
}

/// A PEM certificate and its private key: PKCS#8 DER for a node identity, PEM for the client certificate.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CertificateFiles {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

/// An S3 bucket and an optional key prefix within it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct S3Location {
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
}

/// The cell's keepers: the zones whose hints a node reads, and their writer silence `q`, which must equal every
/// keeper's `[segments].quiet_ms`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Keepers {
    pub zones: Vec<String>,
    pub quiet_ms: u64,
}

/// Where a cloud storage domain's objects live.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum CloudObjects {
    S3(S3Location),
    Azure(AzureObjects),
    Gcs(GcsObjects),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AzureObjects {
    pub storage_account: String,
    pub container: String,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub user_managed_identity_client_id: Option<String>,
    #[serde(default)]
    pub storage_account_endpoint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GcsObjects {
    pub project_id: String,
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
}

/// A cloud key home: two key buckets, each beside a replica of the domain's multi-Region KMS key; each medium's S3 and
/// KMS clients use the region its key's ARN names.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KmsKeyHome {
    pub primary_bucket: String,
    pub replica_bucket: String,
    pub kms_key_arn: KmsKeyArn,
    pub replica_kms_key_arn: KmsKeyArn,
}

/// A local key home: both key media and the file KMS in directories under one absolute path, durable on that one disk
/// only.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileKeyHome {
    pub directory: PathBuf,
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
                if !partition.is_empty() && !region.is_empty() && !account.is_empty() && resource.len() > "key/".len() && resource.starts_with("key/") =>
                (*region).to_owned(),
            _ => return Err(format!("{arn} is not a KMS key ARN naming its region: arn:<partition>:kms:<region>:<account>:key/<id>")),
        };
        Ok(Self { arn, region })
    }
}

impl KmsKeyArn {
    pub fn as_str(&self) -> &str { &self.arn }

    pub fn region(&self) -> &str { &self.region }
}

/// A deployment whose fields do not fit together.
pub const INVALID_DEPLOYMENT: &str = "rtdb.deploy/invalid-deployment";

impl Deployment {
    /// The checks the field types cannot carry: a local deployment's directories are absolute, a cloud key home is not
    /// its objects' bucket, and the cell's keepers are in at least one zone with a positive `q`.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Cloud(cloud) => {
                if let CloudObjects::S3(objects) = &cloud.objects
                    && (objects.bucket == cloud.keys.primary_bucket || objects.bucket == cloud.keys.replica_bucket)
                {
                    return Err(invalid("The key home's buckets must not be the domain's object bucket"));
                }
                cloud.keepers.validate()
            }
            Self::Local(local) => {
                for (field, path) in [
                    ("deployment.local.directory", &local.directory),
                    ("deployment.local.keys.directory", &local.keys.directory),
                    ("deployment.local.trust", &local.trust),
                    ("deployment.local.identity.certificate", &local.identity.certificate),
                    ("deployment.local.identity.privateKey", &local.identity.private_key),
                    ("deployment.local.clientTls.certificate", &local.client_tls.certificate),
                    ("deployment.local.clientTls.privateKey", &local.client_tls.private_key),
                ] {
                    if !path.is_absolute() {
                        return Err(invalid(format!("{field} must be an absolute path")));
                    }
                }
                local.keepers.validate()
            }
        }
    }

    /// The storage domain's name.
    pub fn domain(&self) -> &str {
        match self {
            Self::Cloud(cloud) => &cloud.domain,
            Self::Local(local) => &local.domain,
        }
    }

    /// The cell CA's anchors.
    pub fn trust(&self) -> &Path {
        match self {
            Self::Cloud(cloud) => &cloud.trust,
            Self::Local(local) => &local.trust,
        }
    }

    pub fn keepers(&self) -> &Keepers {
        match self {
            Self::Cloud(cloud) => &cloud.keepers,
            Self::Local(local) => &local.keepers,
        }
    }

    /// The cell's client certificate files.
    pub fn client_tls(&self) -> &CertificateFiles {
        match self {
            Self::Cloud(cloud) => &cloud.client_tls,
            Self::Local(local) => &local.client_tls,
        }
    }
}

impl Keepers {
    fn validate(&self) -> Result<()> {
        if self.quiet_ms == 0 {
            return Err(invalid("keepers.quietMs must be positive"));
        }
        Ok(())
    }
}

pub(crate) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect(INVALID_DEPLOYMENT, message.into())
}
