//! How many threads work on a batch and how its rows are cut for them.
//!
//! Both are guesses about speed. A batch that is not worth it stays on one thread, and every cut keeps each row once. The Verus
//! area is `row_tiles`.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use crate::row_tiles::tiles;
#[cfg(verus_keep_ghost)]
use crate::row_tiles::tiled;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Default row count per morsel (chosen to keep per-morsel state L2-cache hot
/// and word-aligned for 64-bit bitmasks).
pub const DEFAULT_MORSEL_ROWS: usize = 16_384;

/// Default minimum batch row count required before spawning scoped workers.
/// Batches smaller than this stay strictly on the single-threaded fast path.
pub const DEFAULT_MIN_PARALLEL_ROWS: usize = 32_768;

/// Configuration governing morsel-driven intra-query parallelism.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct MorselConfig {
    /// Maximum worker threads (including the calling thread). `1` forces serial execution.
    pub max_threads: usize,
    /// Target number of rows per work-stealing morsel.
    pub morsel_rows: usize,
    /// Minimum batch row count required to engage parallel workers.
    pub min_parallel_rows: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn at_least_one(value: usize) -> usize { if value == 0 { 1 } else { value } }

/// The rows stand in ranges of one length, each row in one of them.
pub open spec fn is_cut(ranges: Seq<Range<usize>>, rows: usize) -> bool {
    exists|step: int| step > 0 && #[trigger] tiled(ranges, step, rows as int)
}

}

/// How many pieces of `step` rows hold `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step > 0,
    ensures out <= rows, rows > 0 ==> out >= 1, out > 1 <==> rows > step,
))]
fn pieces(rows: usize, step: usize) -> usize {
    if rows == 0 { return 0; }
    let others = rows - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(others as int / step as int <= others) by (nonlinear_arith) requires step >= 1, others >= 0;
        assert((others as int / step as int >= 1) == (others >= step)) by (nonlinear_arith) requires step >= 1, others >= 0;
    }
    others / step + 1
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MorselConfig {
    /// Strictly single-threaded execution with zero thread spawning.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.max_threads == 1))]
    pub fn serial() -> Self { Self::with_threads(1) }

    /// Parallel execution capped at `max_threads` (minimum 1) using default thresholds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.max_threads == at_least_one(max_threads)))]
    pub fn with_threads(max_threads: usize) -> Self {
        Self {
            max_threads: if max_threads == 0 { 1 } else { max_threads },
            morsel_rows: DEFAULT_MORSEL_ROWS,
            min_parallel_rows: DEFAULT_MIN_PARALLEL_ROWS,
        }
    }

    /// Overrides the target morsel size in rows (minimum 1).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.morsel_rows == at_least_one(morsel_rows),
        out.max_threads == self.max_threads,
        out.min_parallel_rows == self.min_parallel_rows,
    ))]
    pub fn with_morsel_rows(self, morsel_rows: usize) -> Self {
        Self {
            max_threads: self.max_threads,
            morsel_rows: if morsel_rows == 0 { 1 } else { morsel_rows },
            min_parallel_rows: self.min_parallel_rows,
        }
    }

    /// Overrides the minimum row count required to engage parallel workers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.min_parallel_rows == min_parallel_rows,
        out.max_threads == self.max_threads,
        out.morsel_rows == self.morsel_rows,
    ))]
    pub fn with_min_parallel_rows(self, min_parallel_rows: usize) -> Self {
        Self { max_threads: self.max_threads, morsel_rows: self.morsel_rows, min_parallel_rows }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_least_one(self.morsel_rows)))]
    fn step(&self) -> usize { if self.morsel_rows == 0 { 1 } else { self.morsel_rows } }

    /// Number of morsels needed to cover `total_rows`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= total_rows,
        out > 1 <==> total_rows > at_least_one(self.morsel_rows),
    ))]
    #[inline]
    pub fn morsel_count(&self, total_rows: usize) -> usize { pieces(total_rows, self.step()) }

    /// Effective number of worker threads to use for a batch of `total_rows`.
    /// Returns `1` whenever serial execution should be used.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        1 <= out <= at_least_one(self.max_threads),
        out > 1 <==> self.max_threads > 1 && total_rows >= self.min_parallel_rows && total_rows > at_least_one(self.morsel_rows),
        out > 1 ==> out <= total_rows,
    ))]
    #[inline]
    pub fn effective_threads(&self, total_rows: usize) -> usize {
        if self.max_threads <= 1 || total_rows < self.min_parallel_rows {
            return 1;
        }
        let morsels = self.morsel_count(total_rows);
        if morsels <= 1 {
            return 1;
        }
        if self.max_threads < morsels { self.max_threads } else { morsels }
    }

    /// Returns `true` iff `total_rows` should execute across multiple scoped workers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> self.max_threads > 1 && total_rows >= self.min_parallel_rows && total_rows > at_least_one(self.morsel_rows),
    ))]
    #[inline]
    pub fn should_parallelize(&self, total_rows: usize) -> bool {
        self.effective_threads(total_rows) > 1
    }

    /// Splits `0..total_rows` into contiguous uniform morsel row ranges.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        tiled(out@, at_least_one(self.morsel_rows) as int, total_rows as int),
        is_cut(out@, total_rows),
    ))]
    pub fn morsel_ranges(&self, total_rows: usize) -> Vec<Range<usize>> { tiles(total_rows, self.step()) }

    /// Splits `0..total_rows` into contiguous morsel ranges, scaling chunk size
    /// up above `self.morsel_rows` when `total_rows` is large so each worker
    /// processes roughly `chunks_per_thread` cache-friendly morsels with
    /// minimal `MemoryBudget` and cursor contention.
    ///
    /// When `self.morsel_rows` is explicitly configured smaller than
    /// [`DEFAULT_MORSEL_ROWS`], `self.morsel_rows` is honored verbatim.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_cut(out@, total_rows)))]
    pub fn balanced_morsel_ranges(&self, total_rows: usize, chunks_per_thread: usize, align: usize) -> Vec<Range<usize>> {
        if self.morsel_rows < DEFAULT_MORSEL_ROWS {
            return self.morsel_ranges(total_rows);
        }
        let workers = self.effective_threads(total_rows);
        let chunks = workers.saturating_mul(if chunks_per_thread == 0 { 1 } else { chunks_per_thread });
        let share = pieces(total_rows, if chunks == 0 { 1 } else { chunks });
        let rows = if share < self.morsel_rows { self.morsel_rows } else { share };
        let align = if align == 0 { 1 } else { align };
        let units = pieces(rows, align);
        #[cfg(verus_keep_ghost)]
        proof! { assert(units * align >= 1) by (nonlinear_arith) requires units >= 1, align >= 1; }
        let step = units.saturating_mul(align);
        let ranges = tiles(total_rows, step);
        #[cfg(verus_keep_ghost)]
        proof! { assert(tiled(ranges@, step as int, total_rows as int)); }
        ranges
    }
}
