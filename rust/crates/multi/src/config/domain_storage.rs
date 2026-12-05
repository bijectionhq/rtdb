use std::{path::PathBuf, time::Duration};

use rtdb_unit_store::crypt::StorageDomain;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_value::error::Result;

use super::{duration, invalid};

/// `domainStorage`: the storage domain whose objects and keys a placed node's databases live in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainStorageSettings {
    pub objects: DomainObjects,
    pub domain: StorageDomain,
    /// The collector's cadence, which also paces passes over a disposal still in progress; the server itself runs no
    /// collection loop.
    pub collection_interval: Duration,
    /// How often a writer plans and dispatches its jobs (`DatabaseHandle::run_jobs`).
    pub job_interval: Duration,
    /// `T_INFLIGHT`: how long past an erase's admission work opened before it is still served
    /// (`rtdb_fold_persisted::meta::erase_inflight`).
    pub erase_inflight: Duration,
    pub key_service: KeyServiceSettings,
    pub plaintext_cache: Option<PlaintextCacheSettings>,
}

/// The domain's persisted object medium, paired with the matching key medium.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DomainObjects {
    S3 { bucket: String, prefix: Option<String> },
    Cloud(CloudObjects),
    Files(PathBuf),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CloudObjects {
    Azure {
        storage_account: String,
        container: String,
        prefix: Option<String>,
        user_managed_identity_client_id: Option<String>,
        storage_account_endpoint: Option<String>,
    },
    Gcs {
        project_id: String,
        bucket: String,
        prefix: Option<String>,
    },
}

/// `domainStorage.plaintextCache`: the node's cache of opened units (DEC-E6), `memoryBytes` of them locked in memory,
/// spilling up to `spillBytes` under `spillPath`, sealed under a key that dies with the process.
/// `swapEncrypted` declares the node's swap encrypted, which lets the cache run where it cannot lock its memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaintextCacheSettings {
    pub memory_bytes: usize,
    pub spill_path: Option<PathBuf>,
    pub spill_bytes: u64,
    pub swap_encrypted: bool,
}

/// The domain's two key media.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyServiceSettings {
    /// Each medium a key bucket beside a replica of the domain's multi-Region KMS key; each medium's S3 and KMS clients
    /// use the region its key's ARN names.
    Buckets {
        primary_bucket: String,
        replica_bucket: String,
        kms_key: KmsKeyArn,
        replica_kms_key: KmsKeyArn,
    },
    /// `files`: both media in directories under one local path, durable on that one disk only.
    Files(PathBuf),
}

/// A KMS key ARN, `arn:<partition>:kms:<region>:<account>:key/<id>`, with its region parsed out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KmsKeyArn {
    arn: String,
    region: String,
}

impl KmsKeyArn {
    pub fn parse(arn: String, field: &str) -> Result<Self> {
        let region = match arn.splitn(6, ':').collect::<Vec<_>>().as_slice() {
            ["arn", partition, "kms", region, account, resource]
                if !partition.is_empty() && !region.is_empty() && !account.is_empty() && resource.len() > "key/".len() && resource.starts_with("key/") =>
                (*region).to_owned(),
            _ => return Err(invalid(format!("{field} must be a KMS key ARN naming its region: arn:<partition>:kms:<region>:<account>:key/<id>"))),
        };
        Ok(Self { arn, region })
    }

    pub fn as_str(&self) -> &str { &self.arn }

    pub fn region(&self) -> &str { &self.region }
}

impl DomainStorageSettings {
    pub(super) fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage")?;
        let bucket = fields.string("bucket")?;
        let prefix = fields.string("prefix")?;
        let azure = fields.take_nullable("azure");
        let gcs = fields.take_nullable("gcs");
        let domain = StorageDomain::new(fields.required_string("domain")?)?;
        let collection_interval = duration(&mut fields, "collectionInterval", 10 * 60)?;
        let job_interval = duration(&mut fields, "jobInterval", 30)?;
        let erase_inflight = duration(&mut fields, "eraseInflight", 60 * 60)?;
        let key_service = KeyServiceSettings::decode(fields.require("keyService")?)?;
        let plaintext_cache = fields.take_nullable("plaintextCache").map(PlaintextCacheSettings::decode).transpose()?;
        fields.finish()?;
        if collection_interval.is_zero() {
            return Err(invalid("domainStorage.collectionInterval must be positive"));
        }
        if job_interval.is_zero() {
            return Err(invalid("domainStorage.jobInterval must be positive"));
        }
        #[cfg(feature = "multi")]
        rtdb_fold_persisted::meta::erase_inflight::EraseInflight::new(erase_inflight, rtdb_fold_persisted::meta::erase_inflight::ERASE_REWRITE_BOUND)
            .map_err(|error| invalid(format!("domainStorage.eraseInflight: {}", error.message.unwrap_or_default())))?;
        let objects = match (&key_service, bucket, prefix, azure, gcs) {
            (KeyServiceSettings::Buckets { primary_bucket, replica_bucket, .. }, Some(bucket), prefix, None, None) => {
                if *primary_bucket == bucket || *replica_bucket == bucket {
                    return Err(invalid("domainStorage.keyService buckets must not be domainStorage.bucket"));
                }
                DomainObjects::S3 { bucket, prefix }
            }
            (KeyServiceSettings::Buckets { .. }, None, None, Some(azure), None) => {
                let mut fields = YamlFields::new(azure, "domainStorage.azure")?;
                let objects = CloudObjects::Azure {
                    storage_account: fields.required_string("storageAccount")?,
                    container: fields.required_string("container")?,
                    prefix: fields.string("prefix")?,
                    user_managed_identity_client_id: fields.string("userManagedIdentityClientId")?,
                    storage_account_endpoint: fields.string("storageAccountEndpoint")?,
                };
                fields.finish()?;
                DomainObjects::Cloud(objects)
            }
            (KeyServiceSettings::Buckets { .. }, None, None, None, Some(gcs)) => {
                let mut fields = YamlFields::new(gcs, "domainStorage.gcs")?;
                let objects = CloudObjects::Gcs {
                    project_id: fields.required_string("projectId")?,
                    bucket: fields.required_string("bucket")?,
                    prefix: fields.string("prefix")?,
                };
                fields.finish()?;
                DomainObjects::Cloud(objects)
            }
            (KeyServiceSettings::Files(path), None, None, None, None) => DomainObjects::Files(path.clone()),
            (KeyServiceSettings::Buckets { .. }, None, _, None, None) => {
                return Err(invalid("domainStorage.bucket is required with KMS keys"));
            }
            (KeyServiceSettings::Files(_), _, _, None, None) => return Err(invalid("A file domain uses no bucket or prefix")),
            (KeyServiceSettings::Buckets { .. }, _, _, _, _) => {
                return Err(invalid("domainStorage requires exactly one of bucket, azure or gcs with KMS keys; prefix belongs to the selected backend"));
            }
            (KeyServiceSettings::Files(_), _, _, _, _) => return Err(invalid("A file domain uses no bucket, prefix, azure or gcs settings")),
        };
        Ok(Self { objects, domain, collection_interval, job_interval, erase_inflight, key_service, plaintext_cache })
    }
}

impl PlaintextCacheSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.plaintextCache")?;
        let bytes = |fields: &mut YamlFields, key: &str| -> Result<Option<u64>> {
            fields.string(key)?.map(|value| value.parse::<u64>().ok().filter(|bytes| *bytes > 0)
                .ok_or_else(|| invalid(format!("domainStorage.plaintextCache.{key} must be a positive integer")))).transpose()
        };
        let memory_bytes = bytes(&mut fields, "memoryBytes")?
            .ok_or_else(|| invalid("domainStorage.plaintextCache.memoryBytes is required"))?;
        let memory_bytes = usize::try_from(memory_bytes).map_err(|_| invalid("domainStorage.plaintextCache.memoryBytes is too large"))?;
        let spill_path = fields.string("spillPath")?.map(PathBuf::from);
        let spill_bytes = bytes(&mut fields, "spillBytes")?.unwrap_or(0);
        if spill_path.is_some() != (spill_bytes > 0) {
            return Err(invalid("domainStorage.plaintextCache.spillPath and spillBytes go together"));
        }
        let swap_encrypted = fields.boolean("swapEncrypted")?.unwrap_or(false);
        fields.finish()?;
        Ok(Self { memory_bytes, spill_path, spill_bytes, swap_encrypted })
    }
}

impl KeyServiceSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.keyService")?;
        let settings = match fields.string("files")? {
            Some(path) if path.is_empty() => return Err(invalid("domainStorage.keyService.files must name a directory")),
            Some(path) => Self::Files(PathBuf::from(path)),
            None => Self::Buckets {
                primary_bucket: fields.required_string("primaryBucket")?,
                replica_bucket: fields.required_string("replicaBucket")?,
                kms_key: KmsKeyArn::parse(fields.required_string("kmsKeyArn")?, "domainStorage.keyService.kmsKeyArn")?,
                replica_kms_key: KmsKeyArn::parse(fields.required_string("replicaKmsKeyArn")?, "domainStorage.keyService.replicaKmsKeyArn")?,
            },
        };
        fields.finish()?;
        Ok(settings)
    }
}
