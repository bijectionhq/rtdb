//! The records of the logs that hold a change which no operation explains, by the kind of the change.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_observe::registry::{ObservedCounters, ObservedSeries};

const UNEXPLAINED_CHANGES_TOTAL: &str = "rtdb_unexplained_changes_total";

/// Every process that exports metrics reports it, so an incident reaches an operator whatever part of the process found
/// it.
pub(crate) fn unexplained_changes(reports: Arc<rtdb_tx_contract::unexplained::Reports>) -> ObservedCounters {
    ObservedCounters {
        series: reports.totals()
            .map(|(kind, _)| ObservedSeries {
                name: UNEXPLAINED_CHANGES_TOTAL,
                tags: BTreeMap::from([("kind".into(), kind.into())]),
            })
            .into(),
        totals: Arc::new(move || reports.totals().map(|(_, total)| total).into()),
    }
}
