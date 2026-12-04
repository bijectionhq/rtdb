use rtdb_observe::{TraceSpan, TraceValue};

#[allow(dead_code, reason = "Operator producer changes land independently of the trace contract")]
pub enum OperatorCounter {
    PeakMemoryBytes,
    InnerExecutions,
    LeftUnnestCandidates,
    LeftUnnestSurvivors,
    PredicateScalarFallbacks,
    ProjectionScalarFallbacks,
    ScanDecodedBytes,
    ScanGatheredBytes,
    ScanSelectedRows,
    JoinFilterBuildDistinctKeys,
    JoinFilterBuildDistinctKeysComplete,
    JoinFilterAdmittedIids,
    JoinFilterCheckedHeaders,
    JoinFilterRejectedHeaders,
    SpillBytesWritten,
    WindowInputOrderReused,
    WindowRowNumberLimit,
}

impl OperatorCounter {
    pub fn record(self, span: &mut dyn TraceSpan, value: u64) {
        let name = match self {
            Self::PeakMemoryBytes => "cursor.peak_memory_bytes",
            Self::InnerExecutions => "cursor.apply.inner_executions",
            Self::LeftUnnestCandidates => "cursor.left_unnest.candidates",
            Self::LeftUnnestSurvivors => "cursor.left_unnest.survivors",
            Self::PredicateScalarFallbacks => "cursor.predicate.scalar_fallbacks",
            Self::ProjectionScalarFallbacks => "cursor.projection.scalar_fallbacks",
            Self::ScanDecodedBytes => "cursor.scan.decoded_bytes",
            Self::ScanGatheredBytes => "cursor.scan.gathered_bytes",
            Self::ScanSelectedRows => "cursor.scan.selected_rows",
            Self::JoinFilterBuildDistinctKeys => "cursor.join_filter.build_distinct_keys",
            Self::JoinFilterBuildDistinctKeysComplete => "cursor.join_filter.build_distinct_keys_complete",
            Self::JoinFilterAdmittedIids => "cursor.join_filter.admitted_iids",
            Self::JoinFilterCheckedHeaders => "cursor.join_filter.checked_headers",
            Self::JoinFilterRejectedHeaders => "cursor.join_filter.rejected_headers",
            Self::SpillBytesWritten => "cursor.spill.bytes_written",
            Self::WindowInputOrderReused => "cursor.window.input_order_reused",
            Self::WindowRowNumberLimit => "cursor.window.row_number_limit",
        };
        span.attribute(name, TraceValue::Unsigned(value));
    }
}
