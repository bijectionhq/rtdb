use std::sync::Arc;
use rtdb_value::error::Result;

const SECONDARY_REPAIR_STUCK_TOTAL: &str = "keyhome_secondary_repair_stuck_total";

pub(crate) fn register_key_home(
    metrics: &crate::metrics::Registry, home: Arc<keyhome::KeyHome>,
) -> Result<crate::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        vec![crate::metrics::ObservedSeries { name: SECONDARY_REPAIR_STUCK_TOTAL, tags: Default::default() }],
        Arc::new(move || vec![home.stuck_secondary_repairs()]),
        crate::metrics::MetricScope::Process,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_observe::CatalogMetrics;

    #[test]
    fn host_registers_keyhome_secondary_repair_counter() {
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
            let rows = registry.metrics().unwrap();
            assert!(rows.rows().iter().any(|metric| metric.name() == SECONDARY_REPAIR_STUCK_TOTAL));
        });
    }
}
