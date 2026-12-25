//! Tells an operator of the lifecycle receipts that no node can read.

use rtdb_cell_records::records::DamagedReceipt;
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
pub fn tell(incidents: &dyn IncidentSink, damaged: &[DamagedReceipt]) {
    for receipt in damaged {
        let detail = format!(
            "The lifecycle receipt {} cannot be read, and its order gets no answer: {}. {}", receipt.key, receipt.error,
            remedy(receipt.error.code.clone()),
        );
        incidents.record(Incident::new(RECEIPT_DAMAGED_TOTAL, receipt.error.code.name, detail));
    }
}

/// What makes the receipt readable, and when it can go. No sweep deletes one that it cannot read, and a start of a node tells
/// none that the pool has forgotten.
fn remedy(code: Code) -> &'static str {
    if code == rtdb_store::errors::FORMAT_UNSUPPORTED {
        "A build that knows its format reads it. Where its key names no time, no order needs it, and the object can be deleted. \
         Otherwise delete the object once a node starts and does not tell it any more, and not before"
    } else {
        "Put back an earlier version of the object at this key to make it readable. If there is none, delete the object once a \
         node starts and does not tell it any more, and not before"
    }
}
