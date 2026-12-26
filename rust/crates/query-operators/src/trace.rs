#[path = "trace_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trace_step;

use std::{sync::{Arc, OnceLock}, time::Duration};

use rtdb_observe::{TraceSpan, TraceValue};
use rtdb_value::error::Result;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperatorCounter {
    PeakMemoryBytes,
    InnerExecutions,
    LeftUnnestCandidates,
    LeftUnnestSurvivors,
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
            Self::PeakMemoryBytes | Self::SpillBytesWritten => {
                trace_step::byte_counter(self == Self::SpillBytesWritten)
            }
            Self::InnerExecutions => trace_step::inner_executions(),
            Self::LeftUnnestCandidates | Self::LeftUnnestSurvivors => {
                trace_step::unnest_counter(self == Self::LeftUnnestSurvivors)
            }
            Self::InputOrderReused | Self::RowNumberLimit => {
                trace_step::window_counter(self == Self::RowNumberLimit)
            }
            Self::JoinSpillBuildReplayFrames | Self::JoinSpillProbeReplayFrames => {
                trace_step::join_replay(self == Self::JoinSpillProbeReplayFrames)
            }
            Self::JoinSpillPeakBuildPartitionRows => trace_step::peak_partition(),
            Self::MarkSpillCandidateReplayFrames => trace_step::mark_replay(),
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
    SortColumnarSpill,
}

impl OperatorFlag {
    pub fn name(self) -> &'static str {
        match self {
            Self::UnionAllColumnar => trace_step::union_flag(),
            Self::SortColumnar | Self::SortColumnarSpill => {
                trace_step::sort_flag(self == Self::SortColumnarSpill)
            }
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
