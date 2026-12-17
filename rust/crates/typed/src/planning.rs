//! Physical choices over already admitted inputs. No plan is part of a logical cursor.

use std::{cell::Cell, ops::Range};

/// How a binary equality probe finds the right slots equal to one left key.
/// Every strategy yields a left slot's matches in ascending right ordinal,
/// so the operator's left-major order never depends on the choice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinStrategy {
    /// Compare every right slot. No workspace.
    Nested,
    /// Binary search an already ordered right vector. No workspace.
    Seek,
    /// Advance one cursor over an ordered right vector while the left keys
    /// ascend, then search the run end. No workspace.
    Merge,
    /// Sort the right ordinals by key and ordinal, then binary search them.
    Sorted,
}

/// The most right ordinals `Sorted` keeps. The enclosing operator caps each
/// input at its own window, which bounds this workspace.
pub const JOIN_SCRATCH_BYTES: usize = crate::query::equijoin::SIDE_LIMIT * size_of::<usize>();

/// Exact properties of two admitted vectors, including duplicates and nulls.
/// An ordered right vector is non-decreasing with nulls first. An ordered left
/// vector is non-decreasing over its present keys. Nulls never probe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinInputs {
    pub left: usize,
    pub right: usize,
    pub left_ordered: bool,
    pub right_ordered: bool,
}

impl JoinInputs {
    pub fn of<K: Ord>(left: &[Option<K>], right: &[Option<K>]) -> Self {
        let mut present = left.iter().flatten();
        let left_ordered = present.next().is_none_or(|first| {
            present.try_fold(first, |last, key| (last <= key).then_some(key)).is_some()
        });
        Self {
            left: left.len(),
            right: right.len(),
            left_ordered,
            right_ordered: right.is_sorted(),
        }
    }
}

/// Bytes of ordinal workspace `Sorted` allocates for this right length.
pub const fn sorted_workspace(right: usize) -> usize {
    right.saturating_mul(size_of::<usize>())
}

/// The most bytes matching against this right length holds at once, whichever
/// strategy runs: the sorted ordinals, or one direct scan's list, which at
/// most triples its final size while it grows.
pub const fn run_workspace(right: usize) -> usize {
    sorted_workspace(right).saturating_mul(3).saturating_add(4 * size_of::<usize>())
}

/// Compare search costs over the exact admitted lengths. Emitting matches
/// costs up to left * right for every strategy, independently of the search
/// cost. Never reserve output from a uniform-key assumption. The checks for
/// order are linear and are part of every choice.
pub fn join_strategy(inputs: JoinInputs, scratch_bytes: usize) -> JoinStrategy {
    let JoinInputs { left, right, left_ordered, right_ordered } = inputs;
    if left == 0 || right == 0 {
        return JoinStrategy::Nested;
    }
    // Two partition points per probe. This models comparisons, not a CPU
    // ceiling.
    let depth = (usize::BITS - right.leading_zeros()) as usize;
    let direct = left.saturating_mul(right);
    let seek = left.saturating_mul(2 * depth);
    let mut best = (direct, JoinStrategy::Nested);
    let mut consider = |cost: usize, strategy| if cost < best.0 { best = (cost, strategy) };
    if right_ordered {
        consider(seek, JoinStrategy::Seek);
        if left_ordered {
            consider(right.saturating_add(left.saturating_mul(depth)), JoinStrategy::Merge);
        }
    } else if scratch_bytes >= sorted_workspace(right) {
        consider(right.saturating_mul(depth).saturating_add(seek), JoinStrategy::Sorted);
    }
    best.1
}

/// How an equality join reads its right relation for one batch of distinct
/// probes. Every access yields the same pairs in the same left-major,
/// right-ascending order, observes every probe (absent ones included) and
/// leaves the same predicate in the read set, so the choice never enters a
/// cursor, a seal or an answer. Admission and disclosure are the caller's:
/// it decides the facts in [`JoinAccessInputs`], this chooses the read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinAccess {
    /// One grouped read counting matches per probe at the held cut. It
    /// settles every probe in one window and needs no right row, so only a
    /// join that emits no right row (semi, anti) may use it.
    Existence,
    /// One unique point lookup per probe. A relation that discloses rows one
    /// at a time admits each point by itself; a unique index holds at most
    /// one row per probe, so the probes are complete.
    Points,
    /// Exact-prefix index reads, one probe at a time. A per-row protected
    /// relation refuses unordered membership ranges (`anyOf`), so a non-unique
    /// index or a residual predicate reads each probe's own exact-prefix run
    /// with ordinary per-row admission, staged overlays and residual filtering.
    Runs,
    /// One ordered membership range over the probes, truncated at the
    /// window. A truncated window settles every probe below its last key.
    Batch,
}

/// Exact facts about one join's right side, decided by the caller's
/// admission over the frame that reads it. No estimate enters: a fact the
/// caller cannot establish exactly is stated as its conservative value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinAccessInputs {
    /// The join emits right rows (inner, left), not only whether a probe
    /// matched (semi, anti).
    pub rows: bool,
    /// The right relation discloses rows only one at a time.
    pub per_row: bool,
    /// The probed index is unique and its only unbound field is the join key.
    pub unique_point: bool,
    /// The reading transaction staged writes to the right relation. A
    /// grouped read measures committed facts only, so it would miss them.
    pub staged: bool,
    /// The store may measure the join key per group for this reader: the
    /// relation is an ordinary committed table and the key is readable in
    /// the clear by the frame.
    pub measurable: bool,
    /// The right side carries a residual predicate. A point lookup tests
    /// none, and a grouped read tests one only over its covering index, so
    /// a clear side reads the batched range and a per-row side reads exact-prefix runs.
    pub residual: bool,
}

impl JoinAccessInputs {
    /// Derive physical access inputs directly from delivered right-side algebra properties.
    /// Per-row disclosure and non-clear keys conservatively disable [`JoinAccess::Existence`].
    pub const fn from_properties(
        mode: crate::query::equijoin::Mode,
        right: &crate::algebra::Properties,
        unique_point: bool,
        staged: bool,
        residual: bool,
    ) -> Self {
        use crate::query::equijoin::Mode;
        Self {
            rows: matches!(mode, Mode::Inner | Mode::Left),
            per_row: right.disclosure.per_row_admitted,
            unique_point,
            staged,
            measurable: right.disclosure.clear_fields_only && !right.disclosure.per_row_admitted,
            residual,
        }
    }
}

/// Choose the right side's access. Per-row disclosure never uses membership
/// batches (`anyOf`) or grouped existence: a unique key without a residual
/// predicate reads points, and a non-unique key or residual predicate reads
/// exact-prefix runs. On a clear relation, a residual predicate reads the
/// batched range; a semi or anti join over a measurable, unstaged relation
/// reads grouped existence, which keeps one entry per matched probe however
/// hot the key, so fanout never changes its work; everything else reads the
/// batched range, whose staged overlay and truncation rules are the
/// operator's. Changing fanout, staging or authority between two calls may
/// change the choice; it never changes pairs, order or refusals.
pub fn join_access(inputs: JoinAccessInputs) -> JoinAccess {
    let JoinAccessInputs { rows, per_row, unique_point, staged, measurable, residual } = inputs;
    if per_row {
        if unique_point && !residual {
            JoinAccess::Points
        } else {
            JoinAccess::Runs
        }
    } else if residual {
        JoinAccess::Batch
    } else if !rows && !staged && measurable {
        JoinAccess::Existence
    } else {
        JoinAccess::Batch
    }
}

/// How a [`JoinAccess::Batch`] right side reads the next probe of a left
/// window that no batched right window has settled. Either access returns the probe's run in right
/// index order, so the choice changes reads, never pairs, their order, a
/// resume position or the probes the read set covers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeAccess {
    /// One batched window over the unsettled probes of the left window,
    /// in ascending key order from the least of them. It settles each
    /// strictly below its last key, so it settles its least probe or proves
    /// that probe's run alone fills the window. Successive windows advance
    /// in key order whatever the left order, so no probe is batched twice.
    Batch,
    /// This probe's run alone, as resumable pages.
    Run,
}

/// What the caller observed about an unsettled probe, all from admitted
/// reads of this request. No statistic is consulted, so an absent or stale
/// estimate cannot steer the choice and a scoped reader learns nothing that
/// its own reads did not return. Nothing here enters a position or seal: a
/// resumed request starts again from `ProbeInputs::fresh`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProbeInputs {
    /// Distinct present probes from this one to the end of the left window.
    pub unsettled: usize,
    /// Pairs this request may still emit.
    pub room: usize,
    /// Consecutive batched windows of this request that settled no probe,
    /// because the run at their first probe alone filled the window.
    pub misses: u32,
    /// Runs read since the last batched window.
    pub runs: usize,
}

impl ProbeInputs {
    pub fn fresh(unsettled: usize, room: usize) -> Self { Self { unsettled, room, misses: 0, runs: 0 } }

    /// Records a batched window. It settled at least one probe, or it
    /// proved its first probe hot.
    pub fn batched(&mut self, settled_any: bool) {
        self.misses = if settled_any { 0 } else { self.misses.saturating_add(1) };
        self.runs = 0;
    }

    /// Records a settled run.
    pub fn ran(&mut self) { self.runs = self.runs.saturating_add(1); }
}

/// Replans after every settled run, so one hot key does not turn every
/// later probe of the window into its own read. A batch either settles its
/// first probe or proves it hot, and a hot first probe is then read as a
/// run. After `m` consecutive batches that proved hot keys, the next batch
/// waits for `2^m - 1` runs, so a window of only hot keys wastes at most
/// `log2(probes) + 1` batches beyond its runs, while a single hot key costs
/// one batch, its run and one batch for everything after it. A single probe
/// or a single pair of room reads the run, whose page is no wider than the
/// room.
pub fn probe_access(inputs: ProbeInputs) -> ProbeAccess {
    let ProbeInputs { unsettled, room, misses, runs } = inputs;
    let backoff = 1usize.checked_shl(misses).map_or(usize::MAX, |runs| runs - 1);
    if unsettled < 2 || room < 2 || runs < backoff { ProbeAccess::Run } else { ProbeAccess::Batch }
}

/// Exact disclosed inputs for sizing one right-side equality join window.
/// Consults no hidden rows or global statistics, and never enters a cursor or seal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RightWindowInputs {
    /// Remaining disclosed memory headroom in the request's account.
    pub remaining_bytes: u64,
    /// Caller's maximum row count for this read (clamped to `1..=SIDE_LIMIT`).
    pub max_rows: usize,
    /// Mean disclosed bytes per right row observed earlier in this request, if any.
    pub observed_row_bytes: Option<u64>,
    /// Maximum scan/read byte cap for one side read (e.g., `PageWork::DEFAULT_BYTES`).
    pub max_read_bytes: u64,
}

/// Adaptive row limit and disclosed-row byte target for one right-side read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RightWindow {
    /// Row limit for the right side read (`1..=SIDE_LIMIT`).
    pub rows: usize,
    /// Disclosed-row byte target at which a multi-row window stops early with `done = false`.
    /// Row 0 is always admitted if it fits remaining memory, even when wider than `target_bytes`.
    pub target_bytes: u64,
}

/// Size one right-side batch or run page from disclosed request headroom and observed row width.
/// Reserves half the remaining account (and at most half the side-read byte budget) so keys,
/// lowering and output rows retain room beside the window. Always admits at least one row so a
/// caller either makes progress or refuses `ResourceExhausted` on that row.
pub fn adaptive_right_window(inputs: RightWindowInputs) -> RightWindow {
    let cap = inputs.max_rows.clamp(1, crate::query::equijoin::SIDE_LIMIT);
    let read_half = inputs.max_read_bytes / 2;
    let mem_half = inputs.remaining_bytes / 2;
    let target_bytes = match (read_half > 0, mem_half > 0) {
        (true, true) => mem_half.min(read_half),
        (false, true) => mem_half,
        (true, false) => inputs.remaining_bytes.min(read_half).max(inputs.remaining_bytes.min(1)),
        (false, false) => inputs.remaining_bytes.min(1),
    };
    let rows = match inputs.observed_row_bytes.filter(|&bytes| bytes > 0) {
        Some(width) => usize::try_from((target_bytes / width).clamp(1, cap as u64)).unwrap_or(cap),
        None => cap,
    };
    RightWindow { rows, target_bytes }
}

/// The right ordinals equal to one left key, ascending.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Run<'a> {
    /// Contiguous ordinals of an ordered right vector.
    Slots(Range<usize>),
    /// A slice of the sorted ordinal workspace.
    Ordinals(&'a [usize]),
    /// Ordinals found by direct comparison.
    Listed(Vec<usize>),
}

impl Run<'_> {
    pub fn len(&self) -> usize {
        match self {
            Run::Slots(slots) => slots.len(),
            Run::Ordinals(ordinals) => ordinals.len(),
            Run::Listed(ordinals) => ordinals.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The `nth` match in ascending right order.
    pub fn get(&self, nth: usize) -> Option<usize> {
        match self {
            Run::Slots(slots) => slots.clone().nth(nth),
            Run::Ordinals(ordinals) => ordinals.get(nth).copied(),
            Run::Listed(ordinals) => ordinals.get(nth).copied(),
        }
    }
}

/// A request-local probe over admitted slots. Null never equals null.
/// Only `Sorted` allocates workspace. The others borrow their inputs.
pub struct JoinMatches<'a, K> {
    left: &'a [Option<K>],
    right: &'a [Option<K>],
    strategy: JoinStrategy,
    order: Vec<usize>,
    // Merge only: no right slot below this one equals a later left key.
    cursor: Cell<usize>,
}

impl<'a, K: Ord> JoinMatches<'a, K> {
    pub fn new(left: &'a [Option<K>], right: &'a [Option<K>], scratch_bytes: usize) -> Self {
        let strategy = join_strategy(JoinInputs::of(left, right), scratch_bytes);
        let mut order = Vec::new();
        if strategy == JoinStrategy::Sorted {
            order.extend((0..right.len()).filter(|&slot| right[slot].is_some()));
            order.sort_unstable_by(|&a, &b| right[a].cmp(&right[b]).then(a.cmp(&b)));
        }
        Self { left, right, strategy, order, cursor: Cell::new(0) }
    }

    pub fn strategy(&self) -> JoinStrategy {
        self.strategy
    }

    /// Workspace this request allocated, independent of allocator overhead.
    pub fn workspace_bytes(&self) -> usize {
        sorted_workspace(self.order.capacity())
    }

    /// Matches of one left slot. `Merge` expects ascending left ordinals
    /// across calls and stays correct, only slower, when they restart.
    pub fn run(&self, left_ordinal: usize) -> Run<'_> {
        let Some(key) = self.left.get(left_ordinal).and_then(Option::as_ref) else {
            return Run::Slots(0..0);
        };
        let probe = Some(key);
        match self.strategy {
            JoinStrategy::Nested => Run::Listed((0..self.right.len())
                .filter(|&slot| self.right[slot].as_ref() == probe).collect()),
            JoinStrategy::Seek => {
                let start = self.right.partition_point(|slot| slot.as_ref() < probe);
                let end = start + self.right[start..].partition_point(|slot| slot.as_ref() <= probe);
                Run::Slots(start..end)
            },
            JoinStrategy::Merge => {
                let mut start = self.cursor.get();
                if start > 0 && self.right[start - 1].as_ref() >= probe {
                    start = self.right.partition_point(|slot| slot.as_ref() < probe);
                }
                while start < self.right.len() && self.right[start].as_ref() < probe {
                    start += 1;
                }
                self.cursor.set(start);
                let end = start + self.right[start..].partition_point(|slot| slot.as_ref() <= probe);
                Run::Slots(start..end)
            },
            JoinStrategy::Sorted => {
                let start = self.order.partition_point(|&slot| self.right[slot].as_ref() < probe);
                let end = start + self.order[start..].partition_point(|&slot| self.right[slot].as_ref() <= probe);
                Run::Ordinals(&self.order[start..end])
            },
        }
    }

    pub fn matches(&self, left_ordinal: usize) -> impl Iterator<Item = usize> + '_ {
        let run = self.run(left_ordinal);
        (0..run.len()).map_while(move |nth| run.get(nth))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JOIN_SCRATCH_BYTES, JoinAccess, JoinAccessInputs, JoinInputs, JoinMatches, JoinStrategy, ProbeAccess,
        ProbeInputs, join_access, join_strategy, probe_access, sorted_workspace,
    };

    #[test]
    fn a_hot_probe_reads_its_run_and_later_probes_batch_again() {
        let mut inputs = ProbeInputs::fresh(1024, 1024);
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // The straddling probe of a truncated window rebatches from itself.
        inputs.batched(true);
        inputs.unsettled = 1023;
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // That batch settled nothing: a hot key reads its run.
        inputs.batched(false);
        assert_eq!(probe_access(inputs), ProbeAccess::Run);
        // After the hot run settles, the next probe batches again.
        inputs.ran();
        inputs.unsettled = 1022;
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        // A second hot key in a row waits for three runs.
        inputs.batched(false);
        for _ in 0..3 {
            assert_eq!(probe_access(inputs), ProbeAccess::Run);
            inputs.ran();
        }
        assert_eq!(probe_access(inputs), ProbeAccess::Batch);
        assert_eq!(probe_access(ProbeInputs::fresh(1, 1024)), ProbeAccess::Run);
        assert_eq!(probe_access(ProbeInputs::fresh(5, 1)), ProbeAccess::Run);
        assert_eq!(probe_access(ProbeInputs { misses: u32::MAX, ..ProbeInputs::fresh(5, 5) }), ProbeAccess::Run);
    }

    /// Paired histories: a hot key first or last in the window, and a window
    /// of hot keys, cost bounded reads and never one read per later probe.
    #[test]
    fn reads_stay_near_the_runs_for_any_skew() {
        const WINDOW: usize = 1024;
        let pages = |run: usize| run.div_ceil(WINDOW).max(1);
        // Reads for one request over committed fanouts in probe order.
        let reads = |fanout: &[usize]| {
            let (mut at, mut reads) = (0, 0);
            let mut inputs = ProbeInputs::fresh(fanout.len(), WINDOW);
            while at < fanout.len() {
                inputs.unsettled = fanout.len() - at;
                match probe_access(inputs) {
                    ProbeAccess::Batch => {
                        reads += 1;
                        // A window settles each probe whose run ends before its last row.
                        let (mut rows, start) = (0, at);
                        while at < fanout.len() && rows + fanout[at] < WINDOW { rows += fanout[at]; at += 1; }
                        inputs.batched(at > start);
                    },
                    ProbeAccess::Run => { reads += pages(fanout[at]); at += 1; inputs.ran() },
                }
            }
            reads
        };
        let mut first = vec![1; 1000];
        first[0] = 1025;
        assert_eq!(reads(&first), 4);
        let mut last = vec![1; 1000];
        last[999] = 1025;
        assert_eq!(reads(&last), 3);
        let mut hot = vec![3000; 100];
        hot.extend([1; 10]);
        let runs: usize = hot.iter().map(|&run| pages(run)).sum();
        assert!(reads(&hot) <= runs + (usize::BITS - hot.len().leading_zeros()) as usize);
        assert_eq!(reads(&[1; 1000]), 1);
    }

    fn pairs(left: &[Option<&str>], right: &[Option<&str>], bytes: usize) -> (JoinStrategy, Vec<(usize, usize)>) {
        let plan = JoinMatches::new(left, right, bytes);
        let found = (0..left.len()).flat_map(|l| plan.matches(l).map(move |r| (l, r))).collect();
        (plan.strategy(), found)
    }

    #[test]
    fn every_strategy_preserves_duplicate_and_null_slots_in_right_order() {
        let mut keys = vec![Some("hot"); 1024];
        keys[1] = None;
        keys[4] = Some("cold");
        let mut ordered = keys.clone();
        ordered.sort();
        for (left, right) in [(16, 1024), (1024, 16), (1024, 1024), (5, 65)] {
            let (strategy, direct) = pairs(&keys[..left], &keys[..right], 0);
            assert_eq!(direct.len(), (left - 2) * (right - 2) + 1, "{strategy:?}");
            let (sorted, indexed) = pairs(&keys[..left], &keys[..right], JOIN_SCRATCH_BYTES);
            assert_eq!(direct, indexed, "{sorted:?}");
            // Reordering the right input reorders ordinals, not the left-major shape.
            let (seek, merged) = pairs(&ordered[..left], &ordered[..right], 0);
            assert!(matches!(seek, JoinStrategy::Seek | JoinStrategy::Merge | JoinStrategy::Nested));
            let (nested, scanned) = {
                let plan = JoinMatches { strategy: JoinStrategy::Nested, ..JoinMatches::new(&ordered[..left], &ordered[..right], 0) };
                (plan.strategy(), (0..left).flat_map(|l| plan.matches(l).map(move |r| (l, r))).collect::<Vec<_>>())
            };
            assert_eq!(nested, JoinStrategy::Nested);
            assert_eq!(merged, scanned);
        }
    }

    #[test]
    fn merge_restarts_when_the_caller_resumes_behind_its_cursor() {
        let left = [Some("a"), Some("b"), Some("b"), Some("c")];
        let right = [None, Some("a"), Some("b"), Some("b"), Some("c")];
        let plan = JoinMatches::new(&left, &right, 0);
        assert_eq!(plan.strategy(), JoinStrategy::Merge);
        assert_eq!(plan.matches(3).collect::<Vec<_>>(), [4]);
        assert_eq!(plan.matches(1).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(plan.matches(2).collect::<Vec<_>>(), [2, 3]);
        assert_eq!(plan.matches(0).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn search_cost_order_and_workspace_choose_only_admissible_strategies() {
        let inputs = |left, right, left_ordered, right_ordered| JoinInputs { left, right, left_ordered, right_ordered };
        let bytes = JOIN_SCRATCH_BYTES;
        assert_eq!(join_strategy(inputs(0, 64, true, true), bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(2, 4, false, false), bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(64, 1024, false, true), 0), JoinStrategy::Seek);
        assert_eq!(join_strategy(inputs(1024, 1024, true, true), 0), JoinStrategy::Merge);
        assert_eq!(join_strategy(inputs(1024, 1024, false, false), bytes), JoinStrategy::Sorted);
        assert_eq!(join_strategy(inputs(1024, 1024, false, false), sorted_workspace(1024) - 1), JoinStrategy::Nested);
        assert_eq!(join_strategy(inputs(64, 1024, false, false), bytes), JoinStrategy::Sorted);
        assert_eq!(join_strategy(inputs(usize::MAX, 64, false, false), bytes), JoinStrategy::Nested);
        let mut left = [Some("b"), None, Some("a")];
        assert!(!JoinInputs::of(&left, &[]).left_ordered);
        left.swap(0, 2);
        assert!(JoinInputs::of(&left, &[Some("a"), None]).left_ordered);
        assert!(!JoinInputs::of(&left, &[Some("a"), None]).right_ordered);
    }

    #[test]
    fn access_reads_existence_only_for_unstaged_measurable_semi_and_anti() {
        let semi = JoinAccessInputs {
            rows: false, per_row: false, unique_point: false, staged: false, measurable: true, residual: false,
        };
        assert_eq!(join_access(semi), JoinAccess::Existence);
        // A staged right write must be read with its overlay.
        assert_eq!(join_access(JoinAccessInputs { staged: true, ..semi }), JoinAccess::Batch);
        // A key the reader cannot measure in the clear is never counted.
        assert_eq!(join_access(JoinAccessInputs { measurable: false, ..semi }), JoinAccess::Batch);
        // Rows are needed: inner and left never use existence.
        assert_eq!(join_access(JoinAccessInputs { rows: true, ..semi }), JoinAccess::Batch);
        // Per-row disclosure reads points on a unique key without a residual,
        // and exact-prefix runs on a non-unique key or with a residual predicate;
        // it never selects membership batches or grouped existence.
        let point = JoinAccessInputs { per_row: true, unique_point: true, ..semi };
        for staged in [false, true] {
            for rows in [false, true] {
                assert_eq!(join_access(JoinAccessInputs { staged, rows, ..point }), JoinAccess::Points);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, unique_point: false, ..point }), JoinAccess::Runs);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, residual: true, ..point }), JoinAccess::Runs);
                assert_eq!(join_access(JoinAccessInputs { staged, rows, unique_point: false, residual: true, ..point }), JoinAccess::Runs);
            }
        }
        // On a clear relation, a residual predicate is tested by the batched range's own read.
        assert_eq!(join_access(JoinAccessInputs { residual: true, ..semi }), JoinAccess::Batch);
    }

    #[test]
    fn access_from_properties_never_uses_existence_under_per_row_disclosure() {
        use crate::{algebra::{Disclosure, Properties, ValidTime}, query::equijoin::Mode};
        let public = Properties::index_scan(vec!["k".into()], false, ValidTime::Atemporal, Disclosure::PUBLIC, false, None);
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &public, false, false, false)),
            JoinAccess::Existence
        );
        let scoped = Properties::index_scan(
            vec!["k".into()],
            false,
            ValidTime::Atemporal,
            Disclosure { per_row_admitted: true, ..Disclosure::PUBLIC },
            false,
            None,
        );
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &scoped, false, false, false)),
            JoinAccess::Runs
        );
        assert_eq!(
            join_access(JoinAccessInputs::from_properties(Mode::Anti, &scoped, true, false, false)),
            JoinAccess::Points
        );
    }

    #[test]
    fn adaptive_right_window_shrinks_for_wide_rows_and_keeps_one_row_minimum() {
        use super::{RightWindow, RightWindowInputs, adaptive_right_window};
        let mb = 1u64 << 20;
        // Narrow/unknown rows use the caller cap while capping per-window bytes at half the read budget.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 64 * mb, max_rows: 1024, observed_row_bytes: None, max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 1024, target_bytes: 8 * mb },
        );
        // Wide observed rows shrink row count deterministically without consulting hidden data.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 64 * mb, max_rows: 1024, observed_row_bytes: Some(1 * mb), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 8, target_bytes: 8 * mb },
        );
        // Tighter workspace headroom dominates when smaller than half the read budget.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 4 * mb, max_rows: 1024, observed_row_bytes: Some(512 << 10), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 4, target_bytes: 2 * mb },
        );
        // A single row wider than target_bytes still requests 1 row so it either fits remaining_bytes or refuses.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 10 * mb, max_rows: 1024, observed_row_bytes: Some(8 * mb), max_read_bytes: 16 * mb,
            }),
            RightWindow { rows: 1, target_bytes: 5 * mb },
        );
        // Zero headroom or zero max_rows never panics or yields rows == 0.
        assert_eq!(
            adaptive_right_window(RightWindowInputs {
                remaining_bytes: 0, max_rows: 0, observed_row_bytes: Some(1024), max_read_bytes: 0,
            }),
            RightWindow { rows: 1, target_bytes: 0 },
        );
    }
}
