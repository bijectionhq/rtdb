//! Operational incident metrics emitted by writer.

use rtdb_value::error::Code;

/// Appends a keeper answered as equivocation (Logkeeper's `Refusal::Equivocated` or `UnknownCause::Equivocated`).
pub const WRITER_EQUIVOCATED_TOTAL: &str = "rtdb_writer_equivocated_total";
/// Records past a suspension's fence that commit more than erasure, which no write path admits.
pub const SUSPENSION_NON_ERASE_RECORD_TOTAL: &str = "rtdb_suspension_non_erase_record_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 2] = [
    (WRITER_EQUIVOCATED_TOTAL, crate::errors::WRITER_EQUIVOCATED),
    (SUSPENSION_NON_ERASE_RECORD_TOTAL, crate::errors::SUSPENSION_NON_ERASE_RECORD),
];
