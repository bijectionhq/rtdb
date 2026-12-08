use std::{path::PathBuf, time::Duration};

use rtdb_format::config::{Yaml, YamlFields};
use rtdb_value::error::Result;

use super::{duration, invalid};

/// `domainStorage`: how a process runs its storage domain's databases. Which domain, and the media its objects and
/// keys live on, are the deployment's (`rtdb-deploy`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainStorageSettings {
    /// The collector's cadence, which also paces passes over a disposal still in progress; the server itself runs no
    /// collection loop.
    pub collection_interval: Duration,
    /// How often a writer plans and dispatches its jobs (`DatabaseHandle::run_jobs`).
    pub job_interval: Duration,
    /// `T_INFLIGHT`: how long past an erase's admission work opened before it is still served
    /// (`rtdb_fold_core::erasure::policy`).
    pub erase_inflight: Duration,
    pub plaintext_cache: Option<PlaintextCacheSettings>,
}

impl Default for DomainStorageSettings {
    fn default() -> Self {
        Self {
            collection_interval: Duration::from_secs(COLLECTION_INTERVAL_SECS),
            job_interval: Duration::from_secs(JOB_INTERVAL_SECS),
            erase_inflight: Duration::from_secs(ERASE_INFLIGHT_SECS),
            plaintext_cache: None,
        }
    }
}

const COLLECTION_INTERVAL_SECS: u64 = 10 * 60;
const JOB_INTERVAL_SECS: u64 = 30;
const ERASE_INFLIGHT_SECS: u64 = 60 * 60;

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

impl DomainStorageSettings {
    pub(super) fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage")?;
        let collection_interval = duration(&mut fields, "collectionInterval", COLLECTION_INTERVAL_SECS)?;
        let job_interval = duration(&mut fields, "jobInterval", JOB_INTERVAL_SECS)?;
        let erase_inflight = duration(&mut fields, "eraseInflight", ERASE_INFLIGHT_SECS)?;
        let plaintext_cache = fields.take_nullable("plaintextCache").map(PlaintextCacheSettings::decode).transpose()?;
        fields.finish()?;
        if collection_interval.is_zero() {
            return Err(invalid("domainStorage.collectionInterval must be positive"));
        }
        if job_interval.is_zero() {
            return Err(invalid("domainStorage.jobInterval must be positive"));
        }
        #[cfg(feature = "multi")]
        rtdb_fold_core::erasure::EraseInflight::new(erase_inflight, rtdb_fold_core::erasure::ERASE_REWRITE_BOUND)
            .map_err(|error| invalid(format!("domainStorage.eraseInflight: {}", error.message.unwrap_or_default())))?;
        Ok(Self { collection_interval, job_interval, erase_inflight, plaintext_cache })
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
