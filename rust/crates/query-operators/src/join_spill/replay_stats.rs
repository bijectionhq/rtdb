//! What a spilled join counts while it reads its partitions back. The Verus area is `work_counts`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::counter::saturated;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReplayStats {
    pub(super) build_frames: u64,
    pub(super) probe_frames: u64,
    pub(super) build_partition_rows: u64,
    pub(super) peak_build_partition_rows: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ReplayStats {
    /// The build frames, the probe frames, the rows of the partition being read and those of the largest one.
    pub closed spec fn counts(self) -> (u64, u64, u64, u64) {
        (self.build_frames, self.probe_frames, self.build_partition_rows, self.peak_build_partition_rows)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ReplayStats {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.counts() == (0u64, 0u64, 0u64, 0u64)))]
    fn default() -> Self {
        Self {
            build_frames: 0,
            probe_frames: 0,
            build_partition_rows: 0,
            peak_build_partition_rows: 0,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReplayStats {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).counts() == (old(self).counts().0, old(self).counts().1, 0u64, old(self).counts().3),
    ))]
    pub fn start_build_partition(&mut self) { self.build_partition_rows = 0; }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).counts().0 == saturated(old(self).counts().0 + 1),
        final(self).counts().1 == old(self).counts().1,
        final(self).counts().2 == saturated(old(self).counts().2 + rows as u64),
        final(self).counts().3 >= old(self).counts().3 && final(self).counts().3 >= final(self).counts().2,
        final(self).counts().3 == old(self).counts().3 || final(self).counts().3 == final(self).counts().2,
    ))]
    pub fn build_frame(&mut self, rows: usize) {
        self.build_frames = self.build_frames.saturating_add(1);
        self.build_partition_rows = self.build_partition_rows.saturating_add(rows as u64);
        if self.peak_build_partition_rows < self.build_partition_rows { self.peak_build_partition_rows = self.build_partition_rows; }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).counts() == (old(self).counts().0, saturated(old(self).counts().1 + 1), old(self).counts().2, old(self).counts().3),
    ))]
    pub fn probe_frame(&mut self) { self.probe_frames = self.probe_frames.saturating_add(1); }
}

#[test]
fn the_largest_build_partition_stays_over_the_next_one() {
    let mut stats = ReplayStats::default();
    assert_eq!((stats.build_frames, stats.probe_frames, stats.build_partition_rows, stats.peak_build_partition_rows), (0, 0, 0, 0));
    for frames in [&[3, 4][..], &[5]] {
        stats.start_build_partition();
        for rows in frames { stats.build_frame(*rows); }
    }
    stats.probe_frame();
    assert_eq!((stats.build_frames, stats.probe_frames, stats.build_partition_rows, stats.peak_build_partition_rows), (3, 1, 5, 7));
}
