//! Publishes a listener's accept-loop totals ([`AcceptMetrics`]) as this process's counters, tagged by listener.

use std::{collections::BTreeMap, sync::{Arc, atomic::Ordering}};

use rtdb_net::listen::AcceptMetrics;
use rtdb_value::error::Result;

use rtdb_observe::registry::{MetricRegistration, MetricScope, ObservedSeries};
use crate::metrics::{Registry};

#[path = "accept_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod accept_step;
use accept_step::Total;

/// The totals in the one order of the names and the values.
fn listed() -> impl Iterator<Item = Total> { (0..).map_while(accept_step::total_at) }

fn name(total: Total) -> &'static str {
    match total {
        Total::Accepted => "rtdb.net.accept.accepted",
        Total::RefusedPermits => "rtdb.net.accept.refused_permits",
        Total::Errors => "rtdb.net.accept.errors",
        Total::HandshakeFailures => "rtdb.net.accept.handshake_failures",
        Total::AlpnMismatches => "rtdb.net.accept.alpn_mismatches",
        Total::Silent => "rtdb.net.accept.silent",
        Total::Unread => "rtdb.net.accept.unread",
    }
}

fn counted(accept: &AcceptMetrics, total: Total) -> u64 {
    match total {
        Total::Accepted => accept.accepted(),
        Total::RefusedPermits => accept.refused_permits(),
        Total::Errors => accept.accept_errors.load(Ordering::Relaxed),
        Total::HandshakeFailures => accept.handshake_failures(),
        Total::AlpnMismatches => accept.alpn_mismatches(),
        Total::Silent => accept.silent(),
        Total::Unread => accept.unread(),
    }
}

fn totals(accept: &AcceptMetrics) -> Vec<u64> {
    listed().map(|total| counted(accept, total)).collect()
}

impl Registry {
    /// Publishes `accept`'s totals tagged `listener=<listener>` for as long as the returned registration is kept.
    pub fn register_accept(&self, listener: &str, accept: Arc<AcceptMetrics>) -> Result<MetricRegistration> {
        let series = listed()
            .map(|total| ObservedSeries { name: name(total), tags: BTreeMap::from([("listener".to_owned(), listener.to_owned())]) })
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
