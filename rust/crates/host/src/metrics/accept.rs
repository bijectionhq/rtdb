//! Publishes a listener's accept-loop totals ([`AcceptMetrics`]) as this process's counters, tagged by listener.

use std::{collections::BTreeMap, sync::{Arc, atomic::Ordering}};

use rtdb_net::listen::AcceptMetrics;
use rtdb_value::error::Result;

use crate::metrics::{MetricRegistration, MetricScope, ObservedSeries, Registry};

/// The counter names, in the order [`totals`] reads them.
const SERIES: [&str; 7] = [
    "rtdb.net.accept.accepted",
    "rtdb.net.accept.refused_permits",
    "rtdb.net.accept.errors",
    "rtdb.net.accept.handshake_failures",
    "rtdb.net.accept.alpn_mismatches",
    "rtdb.net.accept.silent",
    "rtdb.net.accept.unread",
];

fn totals(accept: &AcceptMetrics) -> Vec<u64> {
    vec![
        accept.accepted(),
        accept.refused_permits(),
        accept.accept_errors.load(Ordering::Relaxed),
        accept.handshake_failures(),
        accept.alpn_mismatches(),
        accept.silent(),
        accept.unread(),
    ]
}

impl Registry {
    /// Publishes `accept`'s totals tagged `listener=<listener>` for as long as the returned registration is kept.
    pub(crate) fn register_accept(&self, listener: &str, accept: Arc<AcceptMetrics>) -> Result<MetricRegistration> {
        let series = SERIES.into_iter()
            .map(|name| ObservedSeries { name, tags: BTreeMap::from([("listener".to_owned(), listener.to_owned())]) })
            .collect();
        self.register_observed_counters(series, Arc::new(move || totals(&accept)), MetricScope::Process)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    use super::*;

    #[test]
    fn accept_totals_are_listed_per_listener_until_the_registration_drops() {
        let registry = Registry::new("node", MemoryBudget::new(1 << 22), rtdb_effects::system::monotonic()).unwrap();
        let pgwire = Arc::new(AcceptMetrics::default());
        let probe = Arc::new(AcceptMetrics::default());
        let pgwire_registration = registry.register_accept("pgwire", Arc::clone(&pgwire)).unwrap();
        let _probe_registration = registry.register_accept("probe", Arc::clone(&probe)).unwrap();
        pgwire.accepted.fetch_add(3, Ordering::Relaxed);
        pgwire.refused_permits.fetch_add(2, Ordering::Relaxed);
        pgwire.accept_errors.fetch_add(1, Ordering::Relaxed);
        probe.alpn_mismatches.fetch_add(4, Ordering::Relaxed);
        probe.silent.fetch_add(5, Ordering::Relaxed);
        probe.unread.fetch_add(6, Ordering::Relaxed);
        let count = |rows: &[CatalogMetric], name: &str, listener: &str| rows.iter().find_map(|row| match row {
            CatalogMetric::Counter { name: row_name, tags, count } if row_name == name && tags["listener"] == listener => Some(*count),
            _ => None,
        });
        let rows = registry.metrics().unwrap();
        assert_eq!(count(rows.rows(), "rtdb.net.accept.accepted", "pgwire"), Some(3.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.refused_permits", "pgwire"), Some(2.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.errors", "pgwire"), Some(1.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.handshake_failures", "pgwire"), Some(0.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.alpn_mismatches", "probe"), Some(4.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.silent", "probe"), Some(5.0));
        assert_eq!(count(rows.rows(), "rtdb.net.accept.unread", "probe"), Some(6.0));
        drop(rows);
        drop(pgwire_registration);
        let rows = registry.metrics().unwrap();
        assert_eq!(count(rows.rows(), "rtdb.net.accept.accepted", "pgwire"), None);
        assert_eq!(count(rows.rows(), "rtdb.net.accept.accepted", "probe"), Some(0.0));
    }
}
