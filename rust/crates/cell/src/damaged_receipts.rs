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
        let detail = format!("The lifecycle receipt {} cannot be read, and its order gets no answer: {}", receipt.key, receipt.error);
        incidents.record(Incident::new(RECEIPT_DAMAGED_TOTAL, receipt.error.code.name, detail));
    }
}
