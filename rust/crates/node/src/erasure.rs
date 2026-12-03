use std::collections::BTreeMap;

use parking_lot::Mutex;
use rtdb_plan::CatalogMetric;
use uuid::Uuid;

pub(crate) const FORCED_UNREADABLE: &str = "rtdb.erasure.forced_unreadable";

/// Per incarnation, how many erasure deadlines on this node destroyed a key generation its roots still named.
#[derive(Default)]
pub(crate) struct ForcedUnreadable(Mutex<BTreeMap<Uuid, u64>>);

impl ForcedUnreadable {
    pub(crate) fn record(&self, database: &str, generation: Option<u64>, incarnations: &[Uuid]) {
        {
            let mut counts = self.0.lock();
            for inc in incarnations { *counts.entry(*inc).or_default() += 1; }
        }
        for inc in incarnations {
            tracing::error!(
                metric = "rtdb_erasure_forced_unreadable", db = database, inc = %inc, generation = ?generation,
                "The erasure deadline destroyed a key generation this incarnation's roots still name; its reads of those units refuse rtdb/unit-erased",
            );
        }
    }

    pub(crate) fn len(&self) -> usize { self.0.lock().len() }

    pub(crate) fn rows(&self) -> Vec<CatalogMetric> {
        self.0.lock().iter().map(|(inc, count)| CatalogMetric::Counter {
            name: FORCED_UNREADABLE.into(),
            tags: BTreeMap::from([("inc".into(), inc.to_string())]),
            count: *count as f64,
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_listed_incarnation_raises_its_forced_unreadable_counter_once_per_pass() {
        let forced = ForcedUnreadable::default();
        let (child, parent) = (Uuid::from_u128(1), Uuid::from_u128(2));
        forced.record("xtdb", Some(1), &[child, parent]);
        forced.record("xtdb", Some(2), &[child]);
        forced.record("xtdb", None, &[]);
        let rows = forced.rows();
        let count = |inc: Uuid| rows.iter().find_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == FORCED_UNREADABLE && tags.get("inc") == Some(&inc.to_string()) => Some(*count),
            _ => None,
        });
        assert_eq!(count(child), Some(2.0));
        assert_eq!(count(parent), Some(1.0));
        assert_eq!(rows.len(), 2, "an empty pass adds no series");
    }
}
