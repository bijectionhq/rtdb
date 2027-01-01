use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use crate::SharedPlans;
use rtdb_value::error::{Anomaly, Result};
use rtdb_database::attached::LocalCatalog;
use super::{Database, database::DatabaseFactory};

#[path = "metrics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod metrics_step;

/// Transactions refused `rtdb/serialization-failure` at commit after their client read inside them.
pub(crate) const INTERACTIVE_CONFLICTS: &str = "rtdb.sql.interactive.conflict";

/// The commits that the loss of the region would cost each database that this node writes, at most.
pub(crate) const REGION_UNCOVERED: &str = "rtdb.region.uncovered.commits";
/// The newest certified cut holds whatever was committed by this time of the keepers, as a Unix time.
pub(crate) const REGION_COVERED_TIMESTAMP: &str = "rtdb.region.covered.timestamp.seconds";

pub(crate) struct NodeMetrics {
    catalog: Weak<LocalCatalog<Database>>,
    factory: Weak<DatabaseFactory>,
    shared_plans: Weak<SharedPlans>,
    memory: Arc<MemoryBudget>,
    _reservation: Arc<MemoryReservation>,
}
impl NodeMetrics {
    pub fn new(catalog: Weak<LocalCatalog<Database>>, factory: Weak<DatabaseFactory>, shared_plans: Weak<SharedPlans>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(metrics_step::node_bytes())?;
        Ok(Self { catalog, factory, shared_plans, memory, _reservation: reservation })
    }

    fn reserve_rows(&self, databases: &CatalogRows<Arc<Database>>) -> Result<Arc<MemoryReservation>> {
        let bound = databases.rows().iter().try_fold(metrics_step::base_reservation(), |bytes, database| {
            metrics_step::reserve_database(bytes, database.name().len()).ok_or_else(overflow)
        })?;
        self.memory.reserve(bound)
    }
}
impl CatalogMetrics for NodeMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let (Some(catalog), Some(factory)) = (self.catalog.upgrade(), self.factory.upgrade()) else { return Ok(CatalogRows::new(Vec::new(), self.memory.reserve(0)?)); };
        let databases = catalog.open_database_snapshot(&self.memory)?;
        let reservation = self.reserve_rows(&databases)?;
        let capacity = metrics_step::row_capacity(databases.rows().len()).ok_or_else(overflow)?;
        let mut rows = Vec::with_capacity(capacity);
        rows.push(CatalogMetric::Counter {
            name: INTERACTIVE_CONFLICTS.into(), tags: BTreeMap::new(),
            count: factory.interactive_conflicts.count() as f64,
        });
        for database in databases.rows() {
            push_database(&mut rows, database);
        }
        push_allocator(&mut rows, "query", "", factory.query_memory.used_bytes(), factory.query_memory.limit_bytes());
        if let Some(plans) = self.shared_plans.upgrade() {
            push_cache(&mut rows, &plans);
        }
        Ok(CatalogRows::new(rows, reservation))
    }
}

fn push_allocator(rows: &mut Vec<CatalogMetric>, allocator: &str, database: &str, allocated: usize, limit: usize) {
    let tags = BTreeMap::from([("allocator".into(), allocator.into()), ("database".into(), database.into())]);
    rows.push(CatalogMetric::Gauge {
        name: "rtdb.allocator.memory.allocated".into(), tags: tags.clone(),
        unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value: allocated as f64,
    });
    if let Some(limit) = metrics_step::finite_limit(limit) {
        rows.push(CatalogMetric::Gauge {
            name: "rtdb.allocator.memory.limit".into(), tags,
            unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value: limit as f64,
        });
    }
}

fn push_database(rows: &mut Vec<CatalogMetric>, database: &Database) {
    push_allocator(rows, "buffer-pool", database.name(), database.storage.pool_retained_bytes(), database.storage.scan_byte_limit());
    let Some(exposure) = database.serving().placed().health().region_exposure() else { return };
    let tags = BTreeMap::from([("database".into(), database.name().into())]);
    if let Some(census_us) = exposure.census_us {
        rows.push(CatalogMetric::Gauge {
            name: REGION_COVERED_TIMESTAMP.into(), tags: tags.clone(), unit: None, value: census_us as f64 / 1e6,
        });
    }
    rows.push(CatalogMetric::Gauge {
        name: REGION_UNCOVERED.into(), tags, unit: None, value: exposure.versions as f64,
    });
}

fn push_cache(rows: &mut Vec<CatalogMetric>, plans: &SharedPlans) {
    let stats = plans.stats();
    for (name, count) in [
        ("rtdb.query.cache.read.preparations", stats.read_preparations),
        ("rtdb.query.cache.plan.misses", stats.plan_misses),
        ("rtdb.query.cache.syntax.hits", stats.syntax_hits),
        ("rtdb.query.cache.syntax.misses", stats.syntax_misses),
    ] {
        rows.push(CatalogMetric::Counter { name: name.into(), tags: BTreeMap::new(), count: count as f64 });
    }
    for (name, bytes) in [
        ("rtdb.query.cache.plan.charged.bytes", stats.plan_charged_bytes),
        ("rtdb.query.cache.syntax.retained.bytes", stats.syntax_retained_bytes),
    ] {
        rows.push(CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value: bytes as f64 });
    }
}

fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::METRIC_ALLOCATION, "Node metric allocation exceeds addressable memory") }
