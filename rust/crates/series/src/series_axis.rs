//! Instants of a series: which pane holds one, which samples a frame has, and which samples decide a reading.
//!
//! [`crate::series_buckets`], [`crate::series_frames`] and [`crate::series_resample`] fold samples. Each of these decisions
//! says which sample counts where. A sample in the wrong pane, or one left out of a range, changes an answer without a refusal.
//!
//! `verification/verus/series_axis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

/// The most panes one range spans.
pub const MAX_PANES: usize = 8192;
/// The most samples one frame holds.
pub const MAX_FRAME_SAMPLES: usize = 8192;

/// One range cut into consecutive half-open panes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cut {
    Even { from: i64, every: i64, count: usize },
    /// One more edge than panes, strictly ascending.
    Edges(Vec<i64>),
}

/// Why a range is not cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NoCut {
    Uneven,
    TooMany,
}

/// How a frame's samples follow its start, in microseconds.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Spacing {
    /// One sample every step, above zero.
    Step(i64),
    /// Each sample's own offset: zero first, strictly ascending.
    Offsets(Vec<i64>),
}

/// Why a frame is not one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Misplaced {
    Uneven,
    /// The last sample lies at or past `i64::MAX`. That is no instant: no half-open range of `i64` ends holds it.
    OffAxis,
}

/// How an instant between samples is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Method {
    Previous,
    Next,
    Linear,
}

/// How a reading was made. The samples it used are [`crate::series_resample::Reading::before`] and
/// [`crate::series_resample::Reading::after`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Basis {
    /// The series holds a sample at the instant.
    Observed,
    /// The sample before, held forward.
    Previous,
    /// The sample after, held back.
    Next,
    /// On the line between the samples on each side.
    Linear,
    /// No sample decides the instant within the gap.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ascends(at: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < at.len() ==> #[trigger] at[i] < #[trigger] at[j]
}

/// How far apart two instants lie.
pub open spec fn apart(a: int, b: int) -> int { if a < b { b - a } else { a - b } }

impl Cut {
    pub(crate) open spec fn panes(self) -> int {
        match self { Cut::Even { count, .. } => count as int, Cut::Edges(edges) => edges@.len() - 1 }
    }

    /// The start of a pane, or the end of the range behind the last one.
    pub(crate) open spec fn at(self, index: int) -> int {
        match self { Cut::Even { from, every, .. } => from + every * index, Cut::Edges(edges) => edges@[index] as int }
    }

    pub(crate) open spec fn made(self) -> bool {
        &&& 0 <= self.panes() <= MAX_PANES
        &&& match self {
            Cut::Even { every, .. } => every > 0 && self.at(self.panes()) <= i64::MAX,
            Cut::Edges(edges) => edges@.len() >= 2 && ascends(edges@),
        }
    }

    /// A pane holds its start and not its end, which the pane behind it holds.
    pub(crate) open spec fn holds(self, index: int, at: int) -> bool {
        0 <= index < self.panes() && self.at(index) <= at < self.at(index + 1)
    }
}

/// The offset of a sample from the start of its frame.
pub open spec fn offset_of(spacing: Spacing, index: int) -> int {
    match spacing { Spacing::Step(step) => step * index, Spacing::Offsets(offsets) => offsets@[index] as int }
}

pub open spec fn spaced(samples: usize, spacing: Spacing) -> bool {
    match spacing {
        Spacing::Step(step) => step > 0,
        Spacing::Offsets(offsets) => offsets@.len() == samples && offsets@[0] == 0 && ascends(offsets@),
    }
}

pub open spec fn framed(at: i64, samples: usize, spacing: Spacing) -> bool {
    0 < samples <= MAX_FRAME_SAMPLES && spaced(samples, spacing) && at + offset_of(spacing, samples - 1) < i64::MAX
}

/// What decides a reading at `at`, where `before` is the nearest sample below it and `next` the nearest at or above it.
pub open spec fn decided(method: Method, gap: i64, at: i64, before: Option<i64>, next: Option<i64>) -> Basis {
    if next == Some(at) { Basis::Observed } else {
        match method {
            Method::Previous => if before is Some && at - before->0 < gap { Basis::Previous } else { Basis::Missing },
            Method::Next => if next is Some && next->0 - at < gap { Basis::Next } else { Basis::Missing },
            Method::Linear => if before is Some && next is Some && next->0 - before->0 <= gap { Basis::Linear }
                else { Basis::Missing },
        }
    }
}

/// The sample where the range has it.
pub open spec fn kept(range: (i64, i64), sample: Option<i64>) -> Option<i64> {
    if sample is Some && range.0 <= sample->0 < range.1 { sample } else { None }
}

/// A later index stands at a later instant.
proof fn steps_rise(step: int, low: int, high: int)
    requires step > 0, low <= high,
    ensures step * low <= step * high, low < high ==> step * low + step <= step * high,
{
    assert(step * high == step * low + step * (high - low)) by (nonlinear_arith);
    assert(step * (high - low) >= 0) by (nonlinear_arith) requires step > 0, high >= low;
    if low < high {
        assert(step * (high - low) >= step) by (nonlinear_arith) requires step > 0, high - low >= 1;
    }
}

pub(crate) proof fn offsets_rise(at: i64, samples: usize, spacing: Spacing, low: int, high: int)
    requires framed(at, samples, spacing), 0 <= low <= high < samples,
    ensures
        0 <= offset_of(spacing, low) <= offset_of(spacing, high), low < high ==> offset_of(spacing, low) < offset_of(spacing, high),
        at + offset_of(spacing, high) < i64::MAX,
{
    if let Spacing::Step(step) = spacing {
        assert(step * 0 == 0) by (nonlinear_arith);
        steps_rise(step as int, 0, low);
        steps_rise(step as int, low, high);
        steps_rise(step as int, high, samples - 1);
    }
}
}

/// The most instants one resampling answers.
pub const MAX_RESAMPLE_INSTANTS: usize = 8192;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NoGrid {
    Invalid,
    Empty,
    TooMany,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (from < to && every > 0)))]
// lean-link: series_axis = RTDB.Read.SeriesInstant.Sampling.gridRange
fn grid_range(from: i64, to: i64, every: i64) -> bool {
    every > 0 && from < to
}

#[cfg(verus_keep_ghost)]
verus! {
/// Distance to the first aligned instant, using a nonnegative dividend on either side of the origin.
pub open spec fn grid_shift(from: int, origin: int, width: int) -> int {
    let rem = apart(from, origin) % width;
    if origin >= from || rem == 0 { rem } else { width - rem }
}
}

/// Count the aligned instants before allocating, including the first and excluding the range end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Err(NoGrid::Invalid) => from >= to || every <= 0,
        Err(NoGrid::Empty) => from < to && every > 0 &&
            from + grid_shift(from as int, origin as int, every as int) >= to,
        Err(NoGrid::TooMany) => from < to && every > 0 &&
            from + grid_shift(from as int, origin as int, every as int) + every * MAX_RESAMPLE_INSTANTS < to,
        Ok((first, count)) => from <= first < to && every > 0 && 0 < count <= MAX_RESAMPLE_INSTANTS &&
            first == from + grid_shift(from as int, origin as int, every as int) &&
            first < from + every && first + every * (count - 1) < to <= first + every * count,
    },
))]
#[allow(clippy::arithmetic_side_effects, clippy::integer_division, reason = "The step is positive and differences are wide.")]
pub(crate) fn grid_plan(from: i64, to: i64, every: i64, origin: i64) -> Result<(i64, usize), NoGrid> {
    if !grid_range(from, to, every) { return Err(NoGrid::Invalid); }
    let width = every as u64;
    let distance = if origin >= from { (origin as i128 - from as i128) as u64 } else { (from as i128 - origin as i128) as u64 };
    let rem = distance % width;
    #[cfg(verus_keep_ghost)]
    proof! { lemma_mod_pos_bound(distance as int, width as int); }
    let shift = if origin >= from || rem == 0 { rem } else { width - rem };
    let first = from as i128 + shift as i128;
    if first >= to as i128 { return Err(NoGrid::Empty); }
    let span = (to as i128 - 1 - first) as u64;
    let last = span / width;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(span as int, width as int);
        lemma_mod_pos_bound(span as int, width as int);
        assert(every * (last + 1) == every * last + every) by (nonlinear_arith);
        if last >= MAX_RESAMPLE_INSTANTS { steps_rise(every as int, MAX_RESAMPLE_INSTANTS as int, last as int); }
    }
    if last >= MAX_RESAMPLE_INSTANTS as u64 { return Err(NoGrid::TooMany); }
    Ok((first as i64, last as usize + 1))
}

/// Materialize a planned grid. Each index names exactly one instant below the axis end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires every > 0, 0 < count <= MAX_RESAMPLE_INSTANTS, first + every * (count - 1) < i64::MAX,
    ensures
        out@.len() == count, ascends(out@),
        forall|i: int| 0 <= i < count ==> #[trigger] out@[i] == first + every * i && first <= out@[i] < i64::MAX,
))]
#[allow(clippy::arithmetic_side_effects, reason = "The plan bounds the last instant, and every intermediate fits i128.")]
pub(crate) fn grid_times(first: i64, every: i64, count: usize) -> Vec<i64> {
    let mut times: Vec<i64> = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            every > 0, 0 < count <= MAX_RESAMPLE_INSTANTS, first + every * (count - 1) < i64::MAX,
            times@.len() <= count,
            forall|i: int| 0 <= i < times@.len() ==> #[trigger] times@[i] == first + every * i && first <= times@[i] < i64::MAX,
        decreases count - times@.len(),
    ))]
    while times.len() < count {
        let index = times.len();
        #[cfg(verus_keep_ghost)]
        proof! {
            steps_rise(every as int, 0, index as int);
            steps_rise(every as int, index as int, count - 1);
            assert(every * 0 == 0) by (nonlinear_arith);
        }
        let instant = first as i128 + every as i128 * index as i128;
        times.push(instant as i64);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < times@.len() implies #[trigger] times@[i] < #[trigger] times@[j] by {
            steps_rise(every as int, i, j);
        }
    }
    times
}

/// A listed grid is checked before any sample is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Listed {
    TooMany,
    Unordered,
    OffAxis,
    Ready,
}

/// The size limit takes precedence even for a malformed grid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if times@.len() > MAX_RESAMPLE_INSTANTS { Listed::TooMany }
        else if times@.len() == 0 || !ascends(times@) { Listed::Unordered }
        else if times@[times@.len() - 1] == i64::MAX { Listed::OffAxis }
        else { Listed::Ready }),
))]
#[allow(clippy::arithmetic_side_effects, reason = "The empty grid returns before subtraction.")]
pub(crate) fn listed_grid(times: &[i64]) -> Listed {
    if times.len() > MAX_RESAMPLE_INSTANTS { return Listed::TooMany; }
    if times.is_empty() || !ascending(times) { return Listed::Unordered; }
    if times[times.len() - 1] == i64::MAX { return Listed::OffAxis; }
    Listed::Ready
}

/// Whether each instant is after the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ascends(at@)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn ascending(at: &[i64]) -> bool {
    let mut next: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next >= 1,
            forall|i: int, j: int| 0 <= i < j < next && j < at@.len() ==> #[trigger] at@[i] < #[trigger] at@[j],
        decreases at@.len() - next,
    ))]
    while next < at.len() {
        if at[next - 1] >= at[next] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(at@[next - 1] < at@[next as int])); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < next implies #[trigger] at@[i] < at@[next as int] by {
                if i < next - 1 { assert(at@[i] < at@[next - 1]); }
            }
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::arithmetic_side_effects, clippy::integer_division, reason = "Verus proves the sums in range and the width above zero.")]
impl Cut {
    /// The panes of `every` microseconds in `[from, to)`, whose bounds lie a multiple of `every` from `origin`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Ok(cut) => cut.made() && cut.at(0) == from && cut.at(cut.panes()) == to && apart(from as int, origin as int) % (every as int) == 0,
            Err(NoCut::Uneven) => every <= 0 || from > to || apart(from as int, origin as int) % (every as int) != 0
                || (to - from) % (every as int) != 0,
            Err(NoCut::TooMany) => every > 0 && to - from > every * MAX_PANES,
        },
    ))]
    pub(crate) fn every(from: i64, to: i64, every: i64, origin: i64) -> Result<Self, NoCut> {
        if every <= 0 || from > to { return Err(NoCut::Uneven); }
        // Differences are taken wide: two instants can lie further apart than an i64 holds.
        let off = if from < origin { (origin as i128 - from as i128) as u64 } else { (from as i128 - origin as i128) as u64 };
        let width = every as u64;
        let long = (to as i128 - from as i128) as u64;
        if off % width != 0 || long % width != 0 { return Err(NoCut::Uneven); }
        let count = long / width;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fundamental_div_mod(long as int, width as int);
            assert(every * 0 == 0) by (nonlinear_arith);
            if count > MAX_PANES { steps_rise(every as int, MAX_PANES as int, count as int); }
        }
        if count > MAX_PANES as u64 { return Err(NoCut::TooMany); }
        Ok(Self::Even { from, every, count: count as usize })
    }

    /// The panes between consecutive edges.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Ok(cut) => cut.made() && cut == Cut::Edges(edges),
            Err(NoCut::Uneven) => edges@.len() < 2 || !ascends(edges@),
            Err(NoCut::TooMany) => edges@.len() - 1 > MAX_PANES,
        },
    ))]
    pub(crate) fn edges(edges: Vec<i64>) -> Result<Self, NoCut> {
        if edges.len() < 2 || !ascending(edges.as_slice()) { return Err(NoCut::Uneven); }
        if edges.len() - 1 > MAX_PANES { return Err(NoCut::TooMany); }
        Ok(Self::Edges(edges))
    }

    /// The panes of the range, empty ones included.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.made(), ensures out == self.panes()))]
    pub(crate) fn count(&self) -> usize {
        match self {
            Self::Even { count, .. } => *count,
            Self::Edges(edges) => edges.len() - 1,
        }
    }

    /// The start of pane `index`, or the range's end behind the last pane.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.made(), index <= self.panes(), ensures out == self.at(index as int)))]
    pub(crate) fn edge(&self, index: usize) -> i64 {
        match self {
            Self::Even { from, every, count } => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    steps_rise(*every as int, 0, index as int);
                    steps_rise(*every as int, index as int, *count as int);
                    assert(*every * 0 == 0) by (nonlinear_arith);
                    assert(*every * index <= 0x7fff_ffff_ffff_ffff * 8192) by (nonlinear_arith)
                        requires 0 < *every <= 0x7fff_ffff_ffff_ffff, 0 <= index <= 8192;
                }
                (*from as i128 + *every as i128 * index as i128) as i64
            },
            Self::Edges(edges) => edges[index],
        }
    }

    /// The pane holding `at`, or none outside the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.made(),
        ensures match out {
            Some(index) => self.holds(index as int, at as int),
            None => at < self.at(0) || self.at(self.panes()) <= at,
        },
    ))]
    pub(crate) fn pane(&self, at: i64) -> Option<usize> {
        match self {
            Self::Even { from, every, count } => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(*every * 0 == 0) by (nonlinear_arith); }
                if at < *from { return None; }
                let far = (at as i128 - *from as i128) as u64;
                let index = far / *every as u64;
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_fundamental_div_mod(far as int, *every as int);
                    lemma_mod_pos_bound(far as int, *every as int);
                    assert(*every * (index + 1) == *every * index + *every) by (nonlinear_arith);
                    if index >= *count { steps_rise(*every as int, *count as int, index as int); }
                }
                if index < *count as u64 { Some(index as usize) } else { None }
            },
            Self::Edges(edges) => {
                let last = edges.len() - 1;
                if at < edges[0] || edges[last] <= at { return None; }
                let mut low = 0;
                let mut high = last;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant low < high < edges@.len(), edges@[low as int] <= at < edges@[high as int],
                    decreases high - low,
                ))]
                while high - low > 1 {
                    let mid = low + (high - low) / 2;
                    if edges[mid] <= at { low = mid; } else { high = mid; }
                }
                Some(low)
            },
        }
    }
}

/// The cardinality needed before placing a frame's last sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < samples <= MAX_FRAME_SAMPLES)))]
pub(crate) fn frame_size_valid(samples: usize) -> bool {
    samples != 0 && samples <= MAX_FRAME_SAMPLES
}

/// A present column and the frame must have exactly the same valid indices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (entries == samples)))]
// lean-link: series_axis = RTDB.Read.SeriesInstant.Sampling.columnAligned
pub(crate) fn column_aligned(entries: usize, samples: usize) -> bool {
    entries == samples
}

/// Whether the samples of a frame ascend from its start and stay on the axis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < samples <= MAX_FRAME_SAMPLES,
    ensures
        out is Ok == framed(at, samples, *spacing),
        out matches Err(why) ==> (why is Uneven == !spaced(samples, *spacing)),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn place(at: i64, samples: usize, spacing: &Spacing) -> Result<(), Misplaced> {
    let length = match spacing {
        Spacing::Step(step) => {
            if *step <= 0 { return Err(Misplaced::Uneven); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(0 <= *step * (samples - 1) <= 0x7fff_ffff_ffff_ffff * 8192) by (nonlinear_arith)
                    requires 0 < *step <= 0x7fff_ffff_ffff_ffff, 0 < samples <= 8192;
            }
            *step as i128 * (samples as i128 - 1)
        },
        Spacing::Offsets(offsets) => {
            if offsets.len() != samples || offsets[0] != 0 || !ascending(offsets.as_slice()) { return Err(Misplaced::Uneven); }
            offsets[samples - 1] as i128
        },
    };
    if at as i128 + length >= i64::MAX as i128 { return Err(Misplaced::OffAxis); }
    Ok(())
}

/// The instant of one sample of a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires framed(at, samples, *spacing), index < samples,
    ensures out == at + offset_of(*spacing, index as int),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn instant(at: i64, samples: usize, spacing: &Spacing, index: usize) -> i64 {
    #[cfg(verus_keep_ghost)]
    proof! { offsets_rise(at, samples, *spacing, 0, index as int); }
    match spacing {
        // A frame that starts below zero can be longer than an i64 holds, though each of its instants fits.
        Spacing::Step(step) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(0 <= *step * index <= 0x7fff_ffff_ffff_ffff * 8192) by (nonlinear_arith)
                    requires 0 < *step <= 0x7fff_ffff_ffff_ffff, 0 <= index <= 8192;
            }
            (at as i128 + *step as i128 * index as i128) as i64
        },
        Spacing::Offsets(offsets) => at + offsets[index],
    }
}

/// How many samples of a frame lie before `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires framed(at, samples, *spacing),
    ensures out <= samples, forall|i: int| 0 <= i < samples ==> (i < out) == (at + #[trigger] offset_of(*spacing, i) < end),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn before(at: i64, samples: usize, spacing: &Spacing, end: i64) -> usize {
    let mut low = 0;
    let mut high = samples;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            framed(at, samples, *spacing), low <= high <= samples,
            forall|i: int| 0 <= i < low ==> at + #[trigger] offset_of(*spacing, i) < end,
            forall|i: int| high <= i < samples ==> at + #[trigger] offset_of(*spacing, i) >= end,
        decreases high - low,
    ))]
    while low < high {
        let mid = low + (high - low) / 2;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i <= mid implies #[trigger] offset_of(*spacing, i) <= offset_of(*spacing, mid as int) by {
                offsets_rise(at, samples, *spacing, i, mid as int);
            }
            assert forall|i: int| mid <= i < samples implies #[trigger] offset_of(*spacing, i) >= offset_of(*spacing, mid as int) by {
                offsets_rise(at, samples, *spacing, mid as int, i);
            }
        }
        if instant(at, samples, spacing, mid) < end { low = mid + 1; } else { high = mid; }
    }
    low
}

/// The next visible frame and the requested range both cut off this frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires framed(at, samples, *spacing),
    ensures
        out.0 <= samples, out.1 <= samples,
        forall|i: int| 0 <= i < samples ==> (out.0 <= i < out.1) ==
            (from <= at + #[trigger] offset_of(*spacing, i) < to && at + offset_of(*spacing, i) < next),
))]
pub(crate) fn frame_bounds(
    at: i64, samples: usize, spacing: &Spacing, from: i64, to: i64, next: i64,
) -> (usize, usize) {
    let end = if next < to { next } else { to };
    (before(at, samples, spacing, from), before(at, samples, spacing, end))
}

/// Split pending readings at the first instant strictly beyond the incoming sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (instant <= sample)))]
// lean-link: series_axis = RTDB.Read.SeriesInstant.Sampling.due
pub(crate) fn reading_due(instant: i64, sample: i64) -> bool {
    instant <= sample
}

/// What decides the reading at `at`. `before` is the nearest sample below it, `next` the nearest at or above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decided(method, gap, at, before, next)))]
pub(crate) fn basis(method: Method, gap: i64, at: i64, before: Option<i64>, next: Option<i64>) -> Basis {
    if let Some(next) = next {
        if next == at { return Basis::Observed; }
    }
    // Distances of two `i64` instants always fit `i128`.
    match (method, before, next) {
        (Method::Previous, Some(before), _) => if at as i128 - (before as i128) < gap as i128 { Basis::Previous } else { Basis::Missing },
        (Method::Next, _, Some(next)) => if next as i128 - (at as i128) < gap as i128 { Basis::Next } else { Basis::Missing },
        (Method::Linear, Some(before), Some(next)) => if next as i128 - before as i128 <= gap as i128 { Basis::Linear } else { Basis::Missing },
        _ => Basis::Missing,
    }
}

/// The half-open range of sample instants that can decide a reading from `first` to `last`. A sample outside it changes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires gap > 0, first <= last < i64::MAX,
    ensures forall|at: i64, before: Option<i64>, next: Option<i64>|
        first <= at <= last && (before is Some ==> before->0 < at) && (next is Some ==> at <= next->0 < i64::MAX)
            ==> #[trigger] decided(method, gap, at, before, next) == decided(method, gap, at, kept(out, before), kept(out, next)),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(crate) fn support(method: Method, gap: i64, first: i64, last: i64) -> (i64, i64) {
    // The ends of the axis hold no sample further out.
    let from = match method {
        Method::Next => first,
        Method::Previous | Method::Linear => if first < i64::MIN + (gap - 1) { i64::MIN } else { first - (gap - 1) },
    };
    let to = match method {
        Method::Previous => last + 1,
        Method::Next | Method::Linear => if last > i64::MAX - gap { i64::MAX } else { last + gap },
    };
    (from, to)
}
