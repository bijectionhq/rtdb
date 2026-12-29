#[path = "observation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observation_step;

use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_data::ArrayData;

use crate::scan_counts::{JoinFilterBuild, JoinFilterHeaders, ScanCounts};

impl ScanCounts {
    pub fn record_decoded(&mut self, batch: &RecordBatch) {
        for column in batch.columns() {
            visit_arrow_buffers(&column.to_data(), &mut |buffer| {
                self.decoded_bytes = observation_step::decoded(self.decoded_bytes, buffer.len());
            });
        }
    }
}

#[allow(clippy::indexing_slicing, reason = "The traversal steps return indices below the corresponding slice length.")]
pub(crate) fn visit_arrow_buffers(data: &ArrayData, visit: &mut impl FnMut(&Buffer)) {
    use observation_step::Visit;
    let values = data.buffers();
    let validity = data.nulls();
    let children = data.child_data();
    let mut at = observation_step::start(values.len(), validity.is_some(), children.len());
    loop {
        at = match at {
            Visit::Value(index) => {
                visit(&values[index]);
                observation_step::after_value(index, values.len(), validity.is_some(), children.len())
            }
            Visit::Validity => {
                if let Some(bitmap) = validity { visit(bitmap.buffer()); }
                observation_step::first_child(children.len())
            }
            Visit::Child(index) => {
                visit_arrow_buffers(&children[index], visit);
                observation_step::after_child(index, children.len())
            }
            Visit::Done => return,
        };
    }
}

/// Passive handle returned by [`ScanObservation::record_join_filter_build`] only when the build admitted IIDs.
pub trait JoinFilterObservation: Send + Sync {
    fn record_headers(&self, delta: JoinFilterHeaders);
}

/// Passive port through which a scan reports counts and join-filter build evidence to its plan node.
pub trait ScanObservation: Send + Sync {
    fn observes_projection(&self) -> bool {
        false
    }

    fn record_scan(&self, delta: ScanCounts);

    fn record_join_filter_build(&self, build: JoinFilterBuild) -> Option<Arc<dyn JoinFilterObservation>>;
}

/// Stateless discarding [`ScanObservation`] used when nothing observes the scan.
pub struct DiscardingScanObservation;

impl ScanObservation for DiscardingScanObservation {
    fn record_scan(&self, _delta: ScanCounts) {}

    fn record_join_filter_build(&self, _build: JoinFilterBuild) -> Option<Arc<dyn JoinFilterObservation>> {
        None
    }
}

pub fn discarding_scan_observation() -> Arc<dyn ScanObservation> {
    static DISCARDING: OnceLock<Arc<dyn ScanObservation>> = OnceLock::new();
    Arc::clone(DISCARDING.get_or_init(|| Arc::new(DiscardingScanObservation)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_counts_add_is_commutative_and_saturating() {
        let mut a = ScanCounts {
            files_pruned: 1,
            files_used: 2,
            pages_pruned: 3,
            pages_used: 4,
            rows_read: u64::MAX - 1,
            decoded_bytes: 10,
            gathered_bytes: 20,
            selected_rows: 5,
        };
        let b = ScanCounts {
            files_pruned: 7,
            files_used: 8,
            pages_pruned: 9,
            pages_used: 10,
            rows_read: 5,
            decoded_bytes: 30,
            gathered_bytes: 40,
            selected_rows: 6,
        };
        let mut initial = ScanCounts::default();
        initial.add(a);
        assert_eq!(initial, a);
        a.add(ScanCounts::default());
        assert_eq!(a, initial);
        let mut ba = b;
        ba.add(a);
        a.add(b);
        assert_eq!(a, ba);
        assert_eq!(a.rows_read, u64::MAX);
        assert_eq!((a.decoded_bytes, a.gathered_bytes, a.selected_rows), (40, 60, 11));
    }

    #[test]
    fn empty_header_counts_preserve_the_other_part() {
        let part = JoinFilterHeaders { checked: 13, rejected: 4 };
        let mut total = JoinFilterHeaders::default();
        total.add(part);
        assert_eq!(total, part);
        total.add(JoinFilterHeaders::default());
        assert_eq!(total, part);
    }

    #[test]
    fn join_filter_build_adds_saturating_and_conjoins_completeness() {
        let mut build = JoinFilterBuild { distinct_keys: 2, complete: true, admitted: 3 };
        build.add(JoinFilterBuild { distinct_keys: 4, complete: true, admitted: 5 });
        assert_eq!(build, JoinFilterBuild { distinct_keys: 6, complete: true, admitted: 8 });
        build.add(JoinFilterBuild { distinct_keys: u64::MAX, complete: false, admitted: 1 });
        assert_eq!(build, JoinFilterBuild { distinct_keys: u64::MAX, complete: false, admitted: 9 });
    }

    #[test]
    fn discarding_scan_observation_returns_no_join_filter_handle() {
        let obs = discarding_scan_observation();
        assert!(!obs.observes_projection());
        assert!(obs.record_join_filter_build(JoinFilterBuild { distinct_keys: 3, complete: true, admitted: 3 }).is_none());
    }
}
