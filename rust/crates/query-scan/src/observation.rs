use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::ArrayData;

/// Delta counters reported by a scan to its plan node's [`ScanObservation`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanCounts {
    pub files_pruned: u64,
    pub files_used: u64,
    pub pages_pruned: u64,
    pub pages_used: u64,
    pub rows_read: u64,
    pub decoded_bytes: u64,
    pub gathered_bytes: u64,
    pub selected_rows: u64,
}

impl ScanCounts {
    pub fn add(&mut self, other: Self) {
        self.files_pruned = self.files_pruned.saturating_add(other.files_pruned);
        self.files_used = self.files_used.saturating_add(other.files_used);
        self.pages_pruned = self.pages_pruned.saturating_add(other.pages_pruned);
        self.pages_used = self.pages_used.saturating_add(other.pages_used);
        self.rows_read = self.rows_read.saturating_add(other.rows_read);
        self.decoded_bytes = self.decoded_bytes.saturating_add(other.decoded_bytes);
        self.gathered_bytes = self.gathered_bytes.saturating_add(other.gathered_bytes);
        self.selected_rows = self.selected_rows.saturating_add(other.selected_rows);
    }

    pub fn record_decoded(&mut self, batch: &RecordBatch) {
        for column in batch.columns() {
            visit_arrow_buffers(&column.to_data(), &mut |buffer| {
                self.decoded_bytes = self.decoded_bytes.saturating_add(buffer.len() as u64);
            });
        }
    }
}

pub(crate) fn visit_arrow_buffers(data: &ArrayData, visit: &mut impl FnMut(&Buffer)) {
    for buffer in data.buffers().iter().chain(data.nulls().map(NullBuffer::buffer)) {
        visit(buffer);
    }
    for child in data.child_data() {
        visit_arrow_buffers(child, visit);
    }
}

/// Build-side join-filter evidence reported once per scan open outside [`ScanCounts`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinFilterBuild {
    pub distinct_keys: u64,
    pub complete: bool,
    pub admitted: u64,
}

impl JoinFilterBuild {
    pub fn add(&mut self, other: Self) {
        self.distinct_keys = self.distinct_keys.saturating_add(other.distinct_keys);
        self.complete &= other.complete;
        self.admitted = self.admitted.saturating_add(other.admitted);
    }
}

/// Header probe counters reported through [`JoinFilterObservation`] when a join filter admitted IIDs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JoinFilterHeaders {
    pub checked: u64,
    pub rejected: u64,
}

impl JoinFilterHeaders {
    pub fn add(&mut self, other: Self) {
        self.checked = self.checked.saturating_add(other.checked);
        self.rejected = self.rejected.saturating_add(other.rejected);
    }
}

/// Passive handle returned by [`ScanObservation::record_join_filter_build`] only when the build admitted IIDs.
pub trait JoinFilterObservation: Send + Sync {
    fn record_headers(&self, delta: JoinFilterHeaders);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderedScanMode {
    Covered,
    PayloadBatches,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrderedScanCounts {
    pub seek: bool,
    pub mode: Option<OrderedScanMode>,
    pub sliced_rows: u64,
    pub gathered_rows: u64,
}

impl OrderedScanCounts {
    pub fn add(&mut self, other: Self) {
        self.seek |= other.seek;
        if other.mode.is_some() {
            self.mode = other.mode;
        }
        self.sliced_rows = self.sliced_rows.saturating_add(other.sliced_rows);
        self.gathered_rows = self.gathered_rows.saturating_add(other.gathered_rows);
    }
}

/// Passive port through which a scan reports counts and join-filter build evidence to its plan node.
pub trait ScanObservation: Send + Sync {
    fn observes_projection(&self) -> bool {
        false
    }

    fn record_scan(&self, delta: ScanCounts);

    fn record_join_filter_build(&self, build: JoinFilterBuild) -> Option<Arc<dyn JoinFilterObservation>>;

    fn record_restoring_indexes(&self, _count: u64) {}

    fn record_ordered(&self, _counts: OrderedScanCounts) {}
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
        let mut ba = b;
        ba.add(a);
        a.add(b);
        assert_eq!(a, ba);
        assert_eq!(a.rows_read, u64::MAX);
        assert_eq!((a.decoded_bytes, a.gathered_bytes, a.selected_rows), (40, 60, 11));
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
