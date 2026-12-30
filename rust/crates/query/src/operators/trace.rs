#[path = "trace_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trace_step;

use std::{sync::{Arc, OnceLock}, time::Duration};

use rtdb_observe::{TraceSpan, TraceValue};
use rtdb_value::error::Result;

pub use trace_step::{OperatorCounter, OperatorFlag};

impl OperatorCounter {
    pub fn name(self) -> &'static str {
        trace_step::counter_name(self)
    }

    pub fn record(self, span: &mut dyn TraceSpan, value: u64) {
        span.attribute(self.name(), TraceValue::Unsigned(value));
    }
}

impl OperatorFlag {
    pub fn name(self) -> &'static str {
        trace_step::flag_name(self)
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
    fn paired_operator_observations_keep_their_own_attribute_names() {
        use OperatorCounter::*;
        use OperatorFlag::*;

        assert_eq!(PeakMemoryBytes.name(), "cursor.peak_memory_bytes");
        assert_eq!(SpillBytesWritten.name(), "cursor.spill.bytes_written");
        assert_eq!(LeftUnnestCandidates.name(), "cursor.left_unnest.candidates");
        assert_eq!(LeftUnnestSurvivors.name(), "cursor.left_unnest.survivors");
        assert_eq!(InputOrderReused.name(), "cursor.window.input_order_reused");
        assert_eq!(RowNumberLimit.name(), "cursor.window.row_number_limit");
        assert_eq!(JoinSpillBuildReplayFrames.name(), "cursor.join_spill.build_replay_frames");
        assert_eq!(JoinSpillProbeReplayFrames.name(), "cursor.join_spill.probe_replay_frames");
        assert_eq!(SortColumnar.name(), "sort_columnar");
        assert_eq!(SortColumnarSpill.name(), "sort_columnar_spill");
    }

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
