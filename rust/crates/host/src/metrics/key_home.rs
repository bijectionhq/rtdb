#[path = "key_home_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_step;
use key_home_step as step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

use crate::SecondKeyBucket;

const SECONDARY_REPAIR_STUCK_TOTAL: &str = "keyhome_secondary_repair_stuck_total";
/// `monitoring/rtdb-alerts.yml` names both series.
const SECONDARY_FAILURES_TOTAL: &str = "rtdb_key_home_secondary_failures_total";
const SECONDARY_SILENT_SECONDS: &str = "rtdb_key_home_secondary_silent_seconds";

fn counter_series(counter: step::Counter) -> Vec<crate::metrics::ObservedSeries> {
    let name = step::counter_name(counter, SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS);
    step::single_row(crate::metrics::ObservedSeries { name, tags: Default::default() })
}

pub(crate) fn register_key_home(
    metrics: &crate::metrics::Registry, home: Arc<keyhome::KeyHome>,
) -> Result<crate::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        counter_series(step::repair_counter()),
        Arc::new(move || step::sample(home.stuck_secondary_repairs()).into()),
        crate::metrics::MetricScope::Process,
    )
}

/// Exports how many requests the second bucket of the key home failed, and how long it has given this process no answer.
pub(crate) fn register_second_key_bucket(
    metrics: &crate::metrics::Registry, second: &Arc<SecondKeyBucket>,
) -> Result<[crate::metrics::MetricRegistration; 2]> {
    let counted = Arc::clone(second);
    let failures = metrics.register_observed_counters(
        counter_series(step::failure_counter()),
        Arc::new(move || step::sample(counted.reading().failures).into()),
        crate::metrics::MetricScope::Process,
    )?;
    let silence = SecondBucketSilence { second: Arc::clone(second), memory: Arc::clone(metrics.memory()) };
    let provider = metrics.register_provider(Arc::new(silence), crate::metrics::MetricScope::Process)?;
    Ok(step::registrations(failures, provider))
}

struct SecondBucketSilence {
    second: Arc<SecondKeyBucket>,
    memory: Arc<MemoryBudget>,
}

impl CatalogMetrics for SecondBucketSilence {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(step::silence_charge())?;
        let name = step::series_name(
            step::Series::Silence, SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS,
        );
        Ok(CatalogRows::new(step::single_row(CatalogMetric::Gauge {
            name: name.into(), tags: BTreeMap::new(), unit: None,
            value: self.second.reading().silent.as_secs_f64(),
        }), reservation))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_registers_what_it_sees_of_the_second_key_bucket() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = crate::metrics::Registry::new("node-1", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        det.block_on(async {
            let home = keyhome::KeyHome::open("test",
                Arc::new(keyhome::MemoryKeyBucket::new("primary")),
                Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
                keyhome::KeyRuntime::host(),
            ).await.unwrap();
            let _registration = register_key_home(&registry, Arc::new(home)).unwrap();
            let second = Arc::new(SecondKeyBucket::new(
                Arc::new(keyhome::MemoryKeyBucket::new("secondary")), Arc::clone(det.effects().monotonic()),
            ));
            let _registrations = register_second_key_bucket(&registry, &second).unwrap();
            let rows = registry.metrics().unwrap();
            for name in [SECONDARY_REPAIR_STUCK_TOTAL, SECONDARY_FAILURES_TOTAL, SECONDARY_SILENT_SECONDS] {
                assert!(rows.rows().iter().any(|metric| metric.name() == name), "{name}");
            }
        });
    }
}
