#[path = "domain_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_step;
use domain_step as step;
#[path = "domain_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_w29_step;
use domain_w29_step::{Pace, signed_rate, stated_rate, unpaced};

use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use super::yaml::{Yaml, YamlFields};
use rtdb_value::error::{Anomaly, Result};

use super::{duration, integer, invalid};

/// `domainStorage`: how a process runs its storage domain's databases. Which domain, and the media its objects and
/// keys live on, are the deployment's (`rtdb-deploy`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainSettings {
    /// Paces retries while a disposal still owes collection.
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
    /// `WriterOptions::erase_ledger_bytes`: the node memory that one database's erases may fill. Unset, it is
    /// `DEFAULT_ERASE_LEDGER_BYTES`, or a quarter of the node's execution memory where that is less.
    pub erase_ledger_bytes: Option<u64>,
    /// `eraseRetirement`: lets old erases leave the ledger. The default is unset, and then no erase ever leaves it.
    /// Older feed cursors and guards expire with it ([`EraseRetirementSettings`]).
    pub erase_retirement: Option<EraseRetirementSettings>,
    pub plaintext_cache: Option<PlaintextCacheSettings>,
    pub(crate) cold_tier: ColdTierSettings,
    /// Cold-tier Parquet promotion policy active when `domainStorage.coldTier.enabled` is true.
    pub cold_tier_policy: Option<rtdb_maintenance::ColdTierPolicy>,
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
            erase_ledger_bytes: None,
            erase_retirement: None,
            plaintext_cache: None,
            cold_tier: ColdTierSettings::default(),
            cold_tier_policy: None,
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
const DEFAULT_COLD_WARM_WINDOW_DAYS: u32 = 14;

/// `domainStorage.coldTier`: cold-tier Parquet promotion settings for aged historical `r<date>` runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ColdTierSettings {
    pub enabled: bool,
    pub warm_window_days: u32,
    pub indexed_row_group_rows: usize,
    pub archive_row_group_rows: usize,
    pub max_patch_ratio_bps: u16,
}

impl Default for ColdTierSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            warm_window_days: DEFAULT_COLD_WARM_WINDOW_DAYS,
            indexed_row_group_rows: rtdb_maintenance::INDEXED_COLD_ROW_GROUP_ROWS,
            archive_row_group_rows: rtdb_maintenance::ARCHIVE_COLD_ROW_GROUP_ROWS,
            max_patch_ratio_bps: rtdb_maintenance::DEFAULT_MAX_PATCH_RATIO_BPS as u16,
        }
    }
}

fn group_rows(fields: &mut YamlFields, key: &str, default: usize) -> Result<usize> {
    let Some(text) = fields.string(key)? else { return Ok(default); };
    text.parse::<usize>().ok().filter(|rows| step::row_count(*rows))
        .ok_or_else(|| invalid(format!("domainStorage.coldTier.{key} must be positive")))
}

fn patch_budget(fields: &mut YamlFields, default: u16) -> Result<u16> {
    let Some(text) = fields.string("maxPatchRatioBps")? else { return Ok(default); };
    text.parse::<u16>().ok().filter(|bps| step::patch_ratio(*bps))
        .ok_or_else(|| invalid("domainStorage.coldTier.maxPatchRatioBps must be between 0 and 10000"))
}

impl ColdTierSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.coldTier")?;
        let defaults = Self::default();
        let enabled = fields.boolean("enabled")?.unwrap_or(defaults.enabled);
        let warm_window_days = match fields.string("warmWindowDays")? {
            Some(text) => text
                .parse::<u32>()
                .map_err(|_| invalid("domainStorage.coldTier.warmWindowDays must be a non-negative 32-bit integer"))?,
            None => defaults.warm_window_days,
        };
        let indexed_row_group_rows = group_rows(&mut fields, "indexedRowGroupRows", defaults.indexed_row_group_rows)?;
        let archive_row_group_rows = group_rows(&mut fields, "archiveRowGroupRows", defaults.archive_row_group_rows)?;
        let max_patch_ratio_bps = patch_budget(&mut fields, defaults.max_patch_ratio_bps)?;
        fields.finish()?;
        let settings = Self {
            enabled,
            warm_window_days,
            indexed_row_group_rows,
            archive_row_group_rows,
            max_patch_ratio_bps,
        };
        settings.build_validated_policy()?;
        Ok(settings)
    }

    pub(crate) fn build_validated_policy(&self) -> Result<rtdb_maintenance::ColdTierPolicy> {
        if !step::row_count(self.indexed_row_group_rows) {
            return Err(invalid("domainStorage.coldTier.indexedRowGroupRows must be positive"));
        }
        if !step::row_count(self.archive_row_group_rows) {
            return Err(invalid("domainStorage.coldTier.archiveRowGroupRows must be positive"));
        }
        if !step::patch_ratio(self.max_patch_ratio_bps) {
            return Err(invalid("domainStorage.coldTier.maxPatchRatioBps must not exceed 10000"));
        }
        let warm_secs = step::warm_seconds(self.warm_window_days);
        let policy = rtdb_maintenance::ColdTierPolicy {
            warm_window: Duration::from_secs(warm_secs),
            max_patch_ratio_bps: u32::from(self.max_patch_ratio_bps),
            indexed_row_group_rows: self.indexed_row_group_rows,
            archive_row_group_rows: self.archive_row_group_rows,
            ..rtdb_maintenance::ColdTierPolicy::default()
        };
        policy
            .validate()
            .map_err(|error| invalid(format!("domainStorage.coldTier: {}", error.message.unwrap_or_default())))?;
        Ok(policy)
    }

    pub(crate) fn to_policy(&self) -> Result<Option<rtdb_maintenance::ColdTierPolicy>> {
        let policy = self.build_validated_policy()?;
        Ok(step::active_policy(self.enabled, policy))
    }
}

/// `domainStorage.eraseRetirement`: authoritative window bounds for a domain whose producers mint a new unit for each
/// incarnation. Unset by default, and a start that sets it is refused while a condition of `EnabledRetirement` is open.
///
/// The units of a retired erase stay refused in every database of the family. A fork cut before the erase, or a database
/// restored to a cut before it, may have to read a page first and then refuses the first write that names such a unit as
/// retryable. Every feed cursor and guard from before the newest retired erase expires. Unsetting this later brings no retired
/// erase back.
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
        if !step::retirement_windows(witness_window.is_zero(), decision_lease.is_zero()) {
            return Err(invalid("domainStorage.eraseRetirement requires positive witnessWindow and decisionLease"));
        }
        Ok(Self { witness_window, decision_lease, skew, producers })
    }

    pub(crate) fn authorize(&self) -> Result<rtdb_erase_ledger::retirement::EnabledRetirement> {
        use rtdb_erase_ledger::retirement::{EnabledRetirement, Windows};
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

fn rewrite_throughput(fields: &mut YamlFields) -> Result<u64> {
    stated_rate(integer(fields, "eraseRewriteThroughput", signed_rate(ERASE_REWRITE_THROUGHPUT))?)
        .ok_or_else(|| invalid("domainStorage.eraseRewriteThroughput must not be negative"))
}

fn ledger_bytes(fields: &mut YamlFields) -> Result<Option<u64>> {
    fields.string("eraseLedgerBytes")?.map(|value| value.parse::<u64>().ok().filter(|bytes| *bytes > 0)
        .ok_or_else(|| invalid("domainStorage.eraseLedgerBytes must be a positive integer"))).transpose()
}

fn require_paces(collection_interval: Duration, job_interval: Duration) -> Result<()> {
    match unpaced(collection_interval.is_zero(), job_interval.is_zero()) {
        Some(Pace::Collection) => Err(invalid("domainStorage.collectionInterval must be positive")),
        Some(Pace::Jobs) => Err(invalid("domainStorage.jobInterval must be positive")),
        None => Ok(()),
    }
}

fn erase_inflight_of(erase_inflight: Duration) -> Result<rtdb_fold_core::erasure::EraseInflight> {
    rtdb_fold_core::erasure::EraseInflight::new(erase_inflight, rtdb_fold_core::erasure::ERASE_REWRITE_BOUND)
        .map_err(|error| refused_by("domainStorage.eraseInflight", error))
}

/// `error` as a refusal of the setting `key`.
fn refused_by(key: &str, error: Anomaly) -> Anomaly {
    invalid(format!("{key}: {}", error.message.unwrap_or_default()))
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
        let erase_rewrite_throughput = rewrite_throughput(&mut fields)?;
        let erase_ledger_bytes = ledger_bytes(&mut fields)?;
        let plaintext_cache = fields.take_nullable("plaintextCache").map(PlaintextCacheSettings::decode).transpose()?;
        let cold_tier = fields.take_nullable("coldTier").map(ColdTierSettings::decode).transpose()?.unwrap_or_default();
        let cold_tier_policy = cold_tier.to_policy()?;
        let erase_retirement = fields.take_nullable("eraseRetirement").map(EraseRetirementSettings::decode).transpose()?;
        if let Some(retirement) = &erase_retirement { retirement.authorize()?; }
        fields.finish()?;
        require_paces(collection_interval, job_interval)?;
        let inflight = erase_inflight_of(erase_inflight)?;
        rtdb_fold_core::erasure::ErasurePolicy::new(inflight)
            .with_bounds(legal_erasure_bound, erase_rewrite_bound, erase_window, erase_rewrite_throughput)
            .map_err(|error| refused_by("domainStorage", error))?;
        Ok(Self {
            collection_interval, job_interval, erase_inflight, legal_erasure_bound, erase_rewrite_bound, erase_window,
            erase_rewrite_throughput, erase_ledger_bytes, erase_retirement, plaintext_cache, cold_tier, cold_tier_policy,
        })
    }
}

impl DomainSettings {
    /// The bytes that one database's erases may fill on a node of `execution_memory` bytes. A stated value above half of it is
    /// refused: a chain that filled it would leave the node too little memory to serve the reads that need the ledgers.
    pub(crate) fn erase_ledger_bytes(&self, execution_memory: usize) -> Result<u64> {
        let execution_memory = execution_memory as u64;
        let Some(stated) = self.erase_ledger_bytes else {
            return Ok(step::default_ledger(execution_memory, rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES));
        };
        if !step::stated_ledger(execution_memory, stated) {
            return Err(invalid(format!(
                "domainStorage.eraseLedgerBytes is {stated}, above half of the {execution_memory} bytes of execution memory of this node. Give the node more memory first")));
        }
        Ok(stated)
    }
}

fn cache_size(fields: &mut YamlFields, key: &str) -> Result<Option<u64>> {
    fields.string(key)?.map(|value| value.parse::<u64>().ok().filter(|bytes| step::cache_bytes(*bytes))
        .ok_or_else(|| invalid(format!("domainStorage.plaintextCache.{key} must be a positive integer")))).transpose()
}

impl PlaintextCacheSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.plaintextCache")?;
        let memory_bytes = cache_size(&mut fields, "memoryBytes")?
            .ok_or_else(|| invalid("domainStorage.plaintextCache.memoryBytes is required"))?;
        let memory_bytes = usize::try_from(memory_bytes).map_err(|_| invalid("domainStorage.plaintextCache.memoryBytes is too large"))?;
        let spill_path = fields.string("spillPath")?.map(PathBuf::from);
        let spill_bytes = cache_size(&mut fields, "spillBytes")?.unwrap_or(0);
        if !step::spill_bound(spill_path.is_some(), spill_bytes) {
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
    fn the_erase_ledger_takes_what_the_node_can_hold() {
        let decode = |yaml| DomainSettings::decode(super::super::yaml::parse_yaml(yaml).unwrap());
        let unset = decode("{}").unwrap();
        assert_eq!(unset.erase_ledger_bytes(8 << 30).unwrap(), rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES);
        assert_eq!(unset.erase_ledger_bytes(400).unwrap(), 100);
        let stated = decode("{eraseLedgerBytes: 1000}").unwrap();
        assert_eq!(stated.erase_ledger_bytes(2000).unwrap(), 1000);
        assert!(stated.erase_ledger_bytes(1998).is_err());
        for refused in ["{eraseLedgerBytes: 0}", "{eraseLedgerBytes: -1}", "{eraseLedgerBytes: 1GiB}"] { assert!(decode(refused).is_err()); }
    }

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
    fn startup_refuses_erase_retirement_with_and_without_its_producers() {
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
        // Both producers are not enough while a condition is open, and the refusal names what is.
        let both = "typed.family-subject-scan, typed.unit-binding-adoption";
        let refused = configured(both).unwrap_err().to_string();
        for open in ["windows are over", "restores are refused", "recovery image", "only declared"] {
            assert!(refused.contains(open), "{refused}");
        }
        for producers in ["", "typed.family-subject-scan", "typed.unit-binding-adoption", both] {
            let refused = configured(producers).unwrap_err();
            assert_eq!(refused.code, rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED);
        }
    }

    #[test]
    fn cold_tier_config_validates_defaults_enabled_policy_and_rejects_invalid_bounds() {
        let engine = |yaml: &str| {
            let value = super::super::yaml::parse_yaml(yaml).unwrap();
            super::super::NodeConfiguration::from_engine(value, std::time::UNIX_EPOCH)
        };
        let defaults = engine("{}").unwrap();
        assert!(!defaults.domain_storage.cold_tier.enabled);
        assert_eq!(defaults.domain_storage.cold_tier.warm_window_days, 14);
        assert_eq!(defaults.domain_storage.cold_tier.indexed_row_group_rows, rtdb_maintenance::INDEXED_COLD_ROW_GROUP_ROWS);
        assert_eq!(defaults.domain_storage.cold_tier.archive_row_group_rows, rtdb_maintenance::ARCHIVE_COLD_ROW_GROUP_ROWS);
        assert_eq!(defaults.domain_storage.cold_tier.max_patch_ratio_bps, 2_500);
        assert_eq!(defaults.domain_storage.cold_tier_policy, None);

        let enabled = engine(
            "domainStorage: {coldTier: {enabled: true, warmWindowDays: 7, indexedRowGroupRows: 8192, archiveRowGroupRows: 32768, maxPatchRatioBps: 1500}}",
        ).unwrap();
        let policy = enabled.domain_storage.cold_tier_policy.expect("enabled cold tier builds policy");
        assert_eq!(policy.warm_window, Duration::from_secs(7 * 86_400));
        assert_eq!(policy.indexed_row_group_rows, 8_192);
        assert_eq!(policy.archive_row_group_rows, 32_768);
        assert_eq!(policy.max_patch_ratio_bps, 1_500);

        for bad in [
            "domainStorage: {coldTier: {enabled: true, indexedRowGroupRows: 0}}",
            "domainStorage: {coldTier: {enabled: false, indexedRowGroupRows: 0}}",
            "domainStorage: {coldTier: {enabled: true, archiveRowGroupRows: 0}}",
            "domainStorage: {coldTier: {enabled: true, maxPatchRatioBps: 10001}}",
            "domainStorage: {coldTier: {enabled: true, warmWindowDays: -1}}",
            "domainStorage: {coldTier: {enabled: true, unknownKey: 1}}",
        ] {
            let error = engine(bad).unwrap_err();
            assert_eq!(error.code, crate::errors::INVALID_NODE_CONFIG, "{bad}");
        }
    }
}
