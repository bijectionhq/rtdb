//! Tells an operator of the lifecycle receipts that no node can read.

#[path = "damaged_receipts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod damaged_receipts_step;
use damaged_receipts_step as step;

use rtdb_cell_registers::records::DamagedReceipt;
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::Code;

/// `monitoring/rtdb-alerts.yml` names this series.
pub const RECEIPT_DAMAGED_TOTAL: &str = "rtdb_receipt_damaged_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 2] = [
    (RECEIPT_DAMAGED_TOTAL, rtdb_store::errors::CODEC),
    (RECEIPT_DAMAGED_TOTAL, rtdb_store::errors::FORMAT_UNSUPPORTED),
];

/// Raises one incident for each receipt.
#[allow(clippy::indexing_slicing, reason = "Both cursor steps return only positions in this receipt slice.")]
pub fn tell(incidents: &dyn IncidentSink, damaged: &[DamagedReceipt]) {
    let mut pending = step::first(damaged.len());
    while let Some(index) = pending {
        let receipt = &damaged[index];
        let (read, remove) = remedy(&receipt.error.code);
        let detail = format!(
            "The lifecycle receipt {} cannot be read, and its order gets no answer: {}. {read} {remove} \
             delete the object once a node starts and does not tell it any more, and not before",
            receipt.key, receipt.error,
        );
        incidents.record(Incident::new(RECEIPT_DAMAGED_TOTAL, receipt.error.code.name, detail));
        pending = step::following(index, damaged.len());
    }
}

/// What makes the receipt readable and when it can go.
fn remedy(code: &Code) -> (&'static str, &'static str) {
    let unsupported = rtdb_store::errors::FORMAT_UNSUPPORTED;
    let format = step::unknown_format(code.name, unsupported.name, code.kind == unsupported.kind && code.detail == unsupported.detail);
    step::advice(
        format,
        ("A build that knows its format reads it.", "Put back an earlier version of the object at this key to make it readable."),
        ("Where its key names no time, no order needs it, and the object can be deleted. Otherwise", "If there is none,"),
    )
}
