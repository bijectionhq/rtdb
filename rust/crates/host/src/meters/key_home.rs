#[path = "key_home_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_w42_step;
use key_home_step as step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

use crate::NodeKeyHome;
use rtdb_cell_custody::second_key_bucket::SecondKeyBucket;

const SECONDARY_REPAIR_STUCK_TOTAL: &str = "keyhome_secondary_repair_stuck_total";
/// `monitoring/rtdb-alerts.yml` names both series.
const SECONDARY_FAILURES_TOTAL: &str = "rtdb_key_home_secondary_failures_total";
const SECONDARY_SILENT_SECONDS: &str = "rtdb_key_home_secondary_silent_seconds";

fn counter_series(counter: step::Counter) -> Vec<rtdb_observe::registry::ObservedSeries> {
    let name = step::counter_name(counter, SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS);
    step::single_row(rtdb_observe::registry::ObservedSeries { name, tags: Default::default() })
}

/// Exports what this process sees of the second bucket of each of its key homes. One series counts for all of them: while a
/// second bucket does not answer, no key is retired and each new key has its one copy in the first region, so the longest silence
/// is the one that matters.
pub(crate) fn register_key_homes(
    metrics: &rtdb_telemetry::metrics::Registry, homes: &[NodeKeyHome],
) -> Result<Vec<rtdb_observe::registry::MetricRegistration>> {
    if homes.is_empty() { return Ok(Vec::new()); }
    let stuck = homes.iter().map(|home| Arc::clone(&home.home)).collect::<Vec<_>>();
    let seconds: Arc<[Arc<SecondKeyBucket>]> = homes.iter().map(|home| Arc::clone(&home.second)).collect();
    let counted = Arc::clone(&seconds);
    let repairs = metrics.register_observed_counters(
        counter_series(step::repair_counter()),
        Arc::new(move || step::sample(total(stuck.iter().map(|home| home.stuck_secondary_repairs()))).into()),
        rtdb_observe::registry::MetricScope::Process,
    )?;
    let failures = metrics.register_observed_counters(
        counter_series(step::failure_counter()),
        Arc::new(move || step::sample(total(counted.iter().map(|second| second.reading().failures))).into()),
        rtdb_observe::registry::MetricScope::Process,
    )?;
    let silence = SecondBucketSilence { seconds, memory: Arc::clone(metrics.memory()) };
    let provider = metrics.register_provider(Arc::new(silence), rtdb_observe::registry::MetricScope::Process)?;
    Ok(std::iter::once(repairs).chain(step::registrations(failures, provider)).collect())
}

fn total(counts: impl Iterator<Item = u64>) -> u64 { counts.fold(0, key_home_w41_step::added) }

struct SecondBucketSilence {
    seconds: Arc<[Arc<SecondKeyBucket>]>,
    memory: Arc<MemoryBudget>,
}

impl CatalogMetrics for SecondBucketSilence {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(step::silence_charge())?;
        let name = step::series_name(
            step::Series::Silence, SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS,
        );
        let (seconds, nanos) = self.seconds.iter().map(|second| {
            let silent = second.reading().silent;
            (silent.as_secs(), silent.subsec_nanos())
        }).fold((0, 0), key_home_w42_step::longer);
        Ok(CatalogRows::new(step::single_row(CatalogMetric::Gauge {
            name: name.into(), tags: BTreeMap::new(), unit: None,
            value: std::time::Duration::new(seconds, nanos).as_secs_f64(),
        }), reservation))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn silence_compares_seconds_before_fractional_seconds() {
        let samples = [(2, 1), (1, 999_999_999), (2, 5), (2, 3)];
        assert_eq!(samples.into_iter().fold((0, 0), key_home_w42_step::longer), (2, 5));
    }

    #[test]
    fn the_host_registers_what_it_sees_of_the_second_key_bucket() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = rtdb_telemetry::metrics::Registry::new("node-1", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        det.block_on(async {
            let mut homes = Vec::new();
            for name in ["rtdb", "log"] {
                let home = keyhome::KeyHome::open(name,
                    Arc::new(keyhome::MemoryKeyBucket::new("primary")),
                    Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
                    keyhome::ReplicaPolicy::DeferredFollow,
                    keyhome::KeyRuntime::host(),
                ).await.unwrap();
                homes.push(NodeKeyHome {
                    home: Arc::new(home),
                    second: Arc::new(SecondKeyBucket::new(
                        Arc::new(keyhome::MemoryKeyBucket::new("secondary")), Arc::clone(det.effects().monotonic()),
                    )),
                });
            }
            assert!(register_key_homes(&registry, &[]).unwrap().is_empty());
            let _registrations = register_key_homes(&registry, &homes).unwrap();
            let rows = registry.metrics().unwrap();
            for name in [SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS] {
                assert_eq!(rows.rows().iter().filter(|metric| metric.name() == name).count(), 1, "{name}");
            }
        });
    }
}
