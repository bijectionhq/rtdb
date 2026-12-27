//! The records of the logs that hold a change which no operation explains, by the kind of the change.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_telemetry::metrics::{ObservedCounters, ObservedSeries};

const UNEXPLAINED_CHANGES_TOTAL: &str = "rtdb_unexplained_changes_total";

/// Every process that exports metrics reports it, so an incident reaches an operator whatever part of the process found
/// it.
pub(crate) fn unexplained_changes() -> ObservedCounters {
    ObservedCounters {
        series: rtdb_tx::unexplained::totals()
            .map(|(kind, _)| ObservedSeries {
                name: UNEXPLAINED_CHANGES_TOTAL,
                tags: BTreeMap::from([("kind".into(), kind.into())]),
            })
            .into(),
        totals: Arc::new(|| rtdb_tx::unexplained::totals().map(|(_, total)| total).into()),
    }
}
