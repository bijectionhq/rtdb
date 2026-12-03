use std::{path::PathBuf, time::Duration};

use rtdb_crypt::StorageDomain;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_types::Result;

use super::{duration, invalid};

/// `domainStorage`: the storage domain whose objects and keys a placed node's databases live in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainStorageSettings {
    pub bucket: String,
    pub prefix: Option<String>,
    pub domain: StorageDomain,
    /// The collector's cadence, which `collection_grace` must cover twice; the server itself runs no collection loop.
    pub collection_interval: Duration,
    pub collection_grace: Duration,
    /// How long past its retirement deadline a key generation stays before the holder destroys it.
    pub retired_generation_grace: Duration,
    /// How often a holder plans and dispatches its jobs (`MultiServing::run_jobs`).
    pub job_interval: Duration,
    pub key_service: KeyServiceSettings,
    pub plaintext_cache: Option<PlaintextCacheSettings>,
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
        let bucket = fields.required_string("bucket")?;
        let prefix = fields.string("prefix")?;
        let domain = StorageDomain::new(fields.required_string("domain")?)?;
        let collection_interval = duration(&mut fields, "collectionInterval", 10 * 60)?;
        let collection_grace = duration(&mut fields, "collectionGrace", 60 * 60)?;
        let retired_generation_grace = duration(&mut fields, "retiredGenerationGrace", 7 * 24 * 60 * 60)?;
        let job_interval = duration(&mut fields, "jobInterval", 30)?;
        let key_service = KeyServiceSettings::decode(fields.require("keyService")?)?;
        let plaintext_cache = fields.take_nullable("plaintextCache").map(PlaintextCacheSettings::decode).transpose()?;
        fields.finish()?;
        if collection_interval.is_zero() {
            return Err(invalid("domainStorage.collectionInterval must be positive"));
        }
        if job_interval.is_zero() {
            return Err(invalid("domainStorage.jobInterval must be positive"));
        }
        if collection_grace < collection_interval.saturating_mul(2) {
            return Err(invalid("domainStorage.collectionGrace must be at least twice collectionInterval"));
        }
        Ok(Self { bucket, prefix, domain, collection_interval, collection_grace, retired_generation_grace, job_interval, key_service, plaintext_cache })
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
