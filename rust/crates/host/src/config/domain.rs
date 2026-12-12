use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use super::yaml::{Yaml, YamlFields};
use rtdb_value::error::Result;

use super::{duration, integer, invalid};

/// `domainStorage`: how a process runs its storage domain's databases. Which domain, and the media its objects and
/// keys live on, are the deployment's (`rtdb-deploy`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainSettings {
    /// The collector's cadence, which also paces passes over a disposal still in progress; the server itself runs no
    /// collection loop.
    pub collection_interval: Duration,
    /// How often a writer plans and dispatches its jobs (`DatabaseHandle::run_jobs`).
    pub job_interval: Duration,
    /// `T_INFLIGHT`: how long past an erase's admission work opened before it is still served
    /// (`rtdb_fold_core::erasure::policy`).
    pub erase_inflight: Duration,
    /// `LEGAL_ERASURE_BOUND`: how long after an erase's admission every version of its units may remain in the database's data
    /// and derived files (SHARD-v2 §5.1 K11, X20). A stated setting per regime; the default is 30 days.
    pub legal_erasure_bound: Duration,
    /// How long a rewrite may take: the physical-removal job takes up every file holding a closed unit by the erase's legal
    /// deadline less this. The default is 28 days.
    pub erase_rewrite_bound: Duration,
    /// `W`: the deadline window the removal job runs once per, reading each file's Bloom filter. The default is one day.
    pub erase_window: Duration,
    /// Bytes per second the removal job rewrites at, as its projection of whether it finishes in time assumes. The default is
    /// 64 MiB/s.
    pub erase_rewrite_throughput: u64,
    pub erase_retirement: Option<EraseRetirementSettings>,
    pub plaintext_cache: Option<PlaintextCacheSettings>,
}

impl Default for DomainSettings {
    fn default() -> Self {
        Self {
            collection_interval: Duration::from_secs(COLLECTION_INTERVAL_SECS),
            job_interval: Duration::from_secs(JOB_INTERVAL_SECS),
            erase_inflight: Duration::from_secs(ERASE_INFLIGHT_SECS),
            legal_erasure_bound: Duration::from_secs(LEGAL_ERASURE_BOUND_SECS),
            erase_rewrite_bound: Duration::from_secs(ERASE_REWRITE_BOUND_SECS),
            erase_window: Duration::from_secs(ERASE_WINDOW_SECS),
            erase_rewrite_throughput: ERASE_REWRITE_THROUGHPUT,
            erase_retirement: None,
            plaintext_cache: None,
        }
    }
}

const COLLECTION_INTERVAL_SECS: u64 = 10 * 60;
const JOB_INTERVAL_SECS: u64 = 30;
const ERASE_INFLIGHT_SECS: u64 = 60 * 60;
const LEGAL_ERASURE_BOUND_SECS: u64 = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_secs();
const ERASE_REWRITE_BOUND_SECS: u64 = 28 * 24 * 60 * 60;
const ERASE_WINDOW_SECS: u64 = 24 * 60 * 60;
const ERASE_REWRITE_THROUGHPUT: u64 = 64 << 20;

/// Authoritative window bounds for a domain whose producers mint a new unit for each incarnation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseRetirementSettings {
    pub witness_window: Duration,
    pub decision_lease: Duration,
    pub skew: Duration,
    pub producers: BTreeSet<String>,
}

impl EraseRetirementSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.eraseRetirement")?;
        let witness_window = duration(&mut fields, "witnessWindow", 0)?;
        let decision_lease = duration(&mut fields, "decisionLease", 0)?;
        let skew = fields.string("skew")?.ok_or_else(|| invalid("domainStorage.eraseRetirement.skew is required"))?;
        let skew = super::parse_duration(&skew)?;
        let producers = fields.sequence("producers")?.unwrap_or_default().into_iter()
            .map(|value| super::yaml::scalar_string(&value, "domainStorage.eraseRetirement.producers"))
            .collect::<Result<BTreeSet<_>>>()?;
        fields.finish()?;
        if witness_window.is_zero() || decision_lease.is_zero() {
            return Err(invalid("domainStorage.eraseRetirement requires positive witnessWindow and decisionLease"));
        }
        Ok(Self { witness_window, decision_lease, skew, producers })
    }

    pub(crate) fn authorize(&self) -> Result<rtdb_fold_persisted::ledger::retirement::EnabledRetirement> {
        use rtdb_fold_persisted::ledger::retirement::{EnabledRetirement, Windows};
        EnabledRetirement::authorize(Windows {
            witness: self.witness_window, decision: self.decision_lease, skew: self.skew,
        }, &self.producers)
    }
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

impl DomainSettings {
    pub(super) fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage")?;
        let collection_interval = duration(&mut fields, "collectionInterval", COLLECTION_INTERVAL_SECS)?;
        let job_interval = duration(&mut fields, "jobInterval", JOB_INTERVAL_SECS)?;
        let erase_inflight = duration(&mut fields, "eraseInflight", ERASE_INFLIGHT_SECS)?;
        let legal_erasure_bound = duration(&mut fields, "legalErasureBound", LEGAL_ERASURE_BOUND_SECS)?;
        let erase_rewrite_bound = duration(&mut fields, "eraseRewriteBound", ERASE_REWRITE_BOUND_SECS)?;
        let erase_window = duration(&mut fields, "eraseWindow", ERASE_WINDOW_SECS)?;
        let erase_rewrite_throughput = u64::try_from(integer(&mut fields, "eraseRewriteThroughput", i64::try_from(ERASE_REWRITE_THROUGHPUT).unwrap_or(i64::MAX))?)
            .map_err(|_| invalid("domainStorage.eraseRewriteThroughput must not be negative"))?;
        let plaintext_cache = fields.take_nullable("plaintextCache").map(PlaintextCacheSettings::decode).transpose()?;
        let erase_retirement = fields.take_nullable("eraseRetirement");
        rtdb_fold_persisted::ledger::retirement::check_erase_retirement(erase_retirement.is_some())?;
        let erase_retirement = erase_retirement.map(EraseRetirementSettings::decode).transpose()?;
        if let Some(retirement) = &erase_retirement { retirement.authorize()?; }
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
        #[cfg(feature = "multi")]
        rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::new(erase_inflight, rtdb_fold_core::erasure::ERASE_REWRITE_BOUND)
            .map_err(|error| invalid(format!("domainStorage.eraseInflight: {}", error.message.unwrap_or_default())))?)
            .with_bounds(legal_erasure_bound, erase_rewrite_bound, erase_window, erase_rewrite_throughput)
            .map_err(|error| invalid(format!("domainStorage: {}", error.message.unwrap_or_default())))?;
        Ok(Self {
            collection_interval, job_interval, erase_inflight, legal_erasure_bound, erase_rewrite_bound, erase_window,
            erase_rewrite_throughput, erase_retirement, plaintext_cache,
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_requires_each_domain_bound() {
        let decode = |yaml| EraseRetirementSettings::decode(super::super::yaml::parse_yaml(yaml).unwrap());
        let retirement = decode("{witnessWindow: P2D, decisionLease: PT1H, skew: PT3S}").unwrap();
        assert_eq!(retirement.witness_window, Duration::from_secs(2 * 24 * 60 * 60));
        assert_eq!(retirement.decision_lease, Duration::from_secs(3600));
        assert_eq!(retirement.skew, Duration::from_secs(3));
        assert!(decode("{witnessWindow: P2D, decisionLease: PT1H}").is_err());
        assert!(decode("{witnessWindow: P2D, skew: PT3S}").is_err());
        assert!(decode("{decisionLease: PT1H, skew: PT3S}").is_err());
    }

    #[test]
    fn retirement_decodes_the_declared_producers() {
        let yaml = super::super::yaml::parse_yaml(
            "{witnessWindow: P2D, decisionLease: PT1H, skew: PT3S, producers: [typed.family-subject-scan, typed.unit-binding-adoption]}",
        ).unwrap();
        let settings = EraseRetirementSettings::decode(yaml).unwrap();
        assert!(settings.producers.contains("typed.family-subject-scan"));
        assert!(settings.producers.contains("typed.unit-binding-adoption"));
    }

    #[test]
    fn startup_requires_both_erase_retirement_producers() {
        let engine = |yaml: &str| {
            let value = super::super::yaml::parse_yaml(yaml).unwrap();
            super::super::NodeConfiguration::from_engine(value, std::time::UNIX_EPOCH)
        };
        let configured = |producers| {
            engine(&format!(
                "domainStorage: {{eraseRetirement: {{witnessWindow: P2D, decisionLease: PT1H, skew: PT3S, producers: [{producers}]}}}}"
            ))
        };
        assert_eq!(engine("{}").unwrap().domain_storage.erase_retirement, None);
        assert_eq!(engine("domainStorage: {eraseRetirement: null}").unwrap().domain_storage.erase_retirement, None);
        for producers in ["", "typed.family-subject-scan", "typed.unit-binding-adoption"] {
            let refused = configured(producers).unwrap_err();
            assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        }
        let configuration = configured("typed.family-subject-scan, typed.unit-binding-adoption").unwrap();
        let authority = configuration.domain_storage.erase_retirement.unwrap().authorize().unwrap();
        assert_eq!(authority.windows().witness, Duration::from_secs(2 * 24 * 60 * 60));
    }
}
