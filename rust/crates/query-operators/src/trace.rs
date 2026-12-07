use std::{sync::{Arc, OnceLock}, time::Duration};

use rtdb_observe::{TraceSpan, TraceValue};
use rtdb_value::error::Result;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperatorCounter {
    PeakMemoryBytes,
    InnerExecutions,
    LeftUnnestCandidates,
    LeftUnnestSurvivors,
    PredicateScalarFallbacks,
    ProjectionScalarFallbacks,
    SpillBytesWritten,
    InputOrderReused,
    RowNumberLimit,
    JoinSpillBuildReplayFrames,
    JoinSpillProbeReplayFrames,
    JoinSpillPeakBuildPartitionRows,
    MarkSpillCandidateReplayFrames,
}

impl OperatorCounter {
    pub fn name(self) -> &'static str {
        match self {
            Self::PeakMemoryBytes => "cursor.peak_memory_bytes",
            Self::InnerExecutions => "cursor.apply.inner_executions",
            Self::LeftUnnestCandidates => "cursor.left_unnest.candidates",
            Self::LeftUnnestSurvivors => "cursor.left_unnest.survivors",
            Self::PredicateScalarFallbacks => "cursor.predicate.scalar_fallbacks",
            Self::ProjectionScalarFallbacks => "cursor.projection.scalar_fallbacks",
            Self::SpillBytesWritten => "cursor.spill.bytes_written",
            Self::InputOrderReused => "cursor.window.input_order_reused",
            Self::RowNumberLimit => "cursor.window.row_number_limit",
            Self::JoinSpillBuildReplayFrames => "cursor.join_spill.build_replay_frames",
            Self::JoinSpillProbeReplayFrames => "cursor.join_spill.probe_replay_frames",
            Self::JoinSpillPeakBuildPartitionRows => "cursor.join_spill.peak_build_partition_rows",
            Self::MarkSpillCandidateReplayFrames => "cursor.mark_spill.candidate_replay_frames",
        }
    }

    pub fn record(self, span: &mut dyn TraceSpan, value: u64) {
        span.attribute(self.name(), TraceValue::Unsigned(value));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperatorFlag {
    UnionAllColumnar,
    SortColumnar,
    SortArrowKeys,
    SortColumnarSpill,
}

impl OperatorFlag {
    pub fn name(self) -> &'static str {
        match self {
            Self::UnionAllColumnar => "union_all_columnar",
            Self::SortColumnar => "sort_columnar",
            Self::SortArrowKeys => "sort_arrow_keys",
            Self::SortColumnarSpill => "sort_columnar_spill",
        }
    }

    pub fn record(self, span: &mut dyn TraceSpan, value: bool) {
        span.attribute(self.name(), TraceValue::Boolean(value));
    }
}

/// Passive port through which an operator reports counters, flags, and fused stage timings to its plan node.
pub trait OperatorObservation: Send + Sync {
    fn observe_stage(&self, _elapsed: Duration, _rows: Option<usize>) -> Result<()> {
        Ok(())
    }

    fn add_counter(&self, _counter: OperatorCounter, _delta: u64) {}

    fn set_max_counter(&self, _counter: OperatorCounter, _value: u64) {}

    fn set_value(&self, _counter: OperatorCounter, _value: u64) {}

    fn set_flag(&self, _flag: OperatorFlag, _value: bool) {}
}

/// Stateless discarding [`OperatorObservation`] used when nothing observes the operator.
pub struct DiscardingOperatorObservation;

impl OperatorObservation for DiscardingOperatorObservation {}

pub fn discarding_operator_observation() -> Arc<dyn OperatorObservation> {
    static DISCARDING: OnceLock<Arc<dyn OperatorObservation>> = OnceLock::new();
    Arc::clone(DISCARDING.get_or_init(|| Arc::new(DiscardingOperatorObservation)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discarding_operator_observation_accepts_every_report() {
        let obs = discarding_operator_observation();
        obs.observe_stage(Duration::from_millis(1), Some(4)).unwrap();
        obs.add_counter(OperatorCounter::SpillBytesWritten, 128);
        obs.set_max_counter(OperatorCounter::JoinSpillPeakBuildPartitionRows, 32);
        obs.set_value(OperatorCounter::InputOrderReused, 1);
        obs.set_flag(OperatorFlag::SortColumnarSpill, true);
    }
}
