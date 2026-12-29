//! What a scan counts for its plan node. Several threads and shards report parts, and the sum is the same in every order. The
//! Verus area is `work_counts`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::counter::saturated;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Parts may be added in any order and any grouping.
pub proof fn parts_add_in_any_order(first: u64, second: u64, third: u64)
    ensures
        saturated(first + second) == saturated(second + first),
        saturated(saturated(first + second) + third) == saturated(first + saturated(second + third)),
{
}

}

/// Delta counters reported by a scan to its plan node's [`crate::ScanObservation`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ScanCounts {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.files_pruned == 0, out.files_used == 0,
        out.pages_pruned == 0, out.pages_used == 0,
        out.rows_read == 0, out.decoded_bytes == 0,
        out.gathered_bytes == 0, out.selected_rows == 0,
    ))]
    fn default() -> Self {
        Self {
            files_pruned: 0,
            files_used: 0,
            pages_pruned: 0,
            pages_used: 0,
            rows_read: 0,
            decoded_bytes: 0,
            gathered_bytes: 0,
            selected_rows: 0,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ScanCounts {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).files_pruned == saturated(old(self).files_pruned + other.files_pruned),
        final(self).files_used == saturated(old(self).files_used + other.files_used),
        final(self).pages_pruned == saturated(old(self).pages_pruned + other.pages_pruned),
        final(self).pages_used == saturated(old(self).pages_used + other.pages_used),
        final(self).rows_read == saturated(old(self).rows_read + other.rows_read),
        final(self).decoded_bytes == saturated(old(self).decoded_bytes + other.decoded_bytes),
        final(self).gathered_bytes == saturated(old(self).gathered_bytes + other.gathered_bytes),
        final(self).selected_rows == saturated(old(self).selected_rows + other.selected_rows),
    ))]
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
}

/// Build-side join-filter evidence reported once per scan open outside [`ScanCounts`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinFilterBuild {
    pub distinct_keys: u64,
    pub complete: bool,
    pub admitted: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl JoinFilterBuild {
    /// The evidence of both parts. It is complete only if both are.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).distinct_keys == saturated(old(self).distinct_keys + other.distinct_keys),
        final(self).admitted == saturated(old(self).admitted + other.admitted),
        final(self).complete == (old(self).complete && other.complete),
    ))]
    pub fn add(&mut self, other: Self) {
        self.distinct_keys = self.distinct_keys.saturating_add(other.distinct_keys);
        self.complete = self.complete && other.complete;
        self.admitted = self.admitted.saturating_add(other.admitted);
    }
}

/// Header probe counters reported through [`crate::JoinFilterObservation`] when a join filter admitted IIDs.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinFilterHeaders {
    pub checked: u64,
    pub rejected: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for JoinFilterHeaders {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.checked == 0, out.rejected == 0))]
    fn default() -> Self { Self { checked: 0, rejected: 0 } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl JoinFilterHeaders {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).checked == saturated(old(self).checked + other.checked),
        final(self).rejected == saturated(old(self).rejected + other.rejected),
    ))]
    pub fn add(&mut self, other: Self) {
        self.checked = self.checked.saturating_add(other.checked);
        self.rejected = self.rejected.saturating_add(other.rejected);
    }
}
