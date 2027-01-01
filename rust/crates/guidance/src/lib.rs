//! Zero-dependency coverage guidance, numeric extremity tracking, surgical fault mutators,
//! branch lineage shrinking, and frontier corpus persistence for Antithesis-style multiverse DST.
//!
//! Shared across both `rtdb-embedded` (`vopr_tree`) and `rtdb-sim` (`sim_tree`) without
//! introducing any crate-graph edges.
//!
//! When the opt-in `sancov` Cargo feature is enabled together with LLVM's `sancov-module` pass
//! (`-C passes=sancov-module -C llvm-args=-sanitizer-coverage-level=3
//!   -C llvm-args=-sanitizer-coverage-trace-pc-guard`), this module exports the in-process
//! `__sanitizer_cov_trace_pc_guard_init` and `__sanitizer_cov_trace_pc_guard` hooks backed by a
//! lock-free 64 KiB edge bitmap. Default and production builds do not emit those symbols.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(feature = "sancov"), forbid(unsafe_code))]

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    fmt::Write as _,
    path::Path,
    str::FromStr,
};

#[cfg(feature = "sancov")]
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, Ordering};

#[forbid(unsafe_code)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod guidance_step;
#[forbid(unsafe_code)]
pub mod replay;

use crate::guidance_step::{
    DeduperAction, DeduperWeightKind, EdgeMergeKind, ExtremityUpdate,
};

/// 64 KiB AFL++-style edge bitmap size (must be a power of two).
pub const EDGE_BITMAP_SIZE: usize = 65_536;

/// Standard extremity metric names shared across multiverse explorers.
pub const METRIC_MAX_UNCOLLECTED_TOMBSTONES: &str = "max_uncollected_tombstones";
pub const METRIC_MAX_BRANCH_DEPTH: &str = "max_branch_depth";
pub const METRIC_MAX_PINNED_CUTS: &str = "max_pinned_cuts";
pub const METRIC_MAX_PENDING_WAL_TAIL: &str = "max_pending_wal_tail";
pub const METRIC_MAX_SKEW_MICROS: &str = "max_skew_micros";
pub const METRIC_MAX_RETRIES: &str = "max_retries";
pub const METRIC_MAX_SIMDISK_CRASHES: &str = "max_simdisk_crashes";
pub const METRIC_MIN_QUORUM_HEADROOM: &str = "min_quorum_headroom";

/// AFL++ 8-bit logarithmic hit-count bucket classification.
#[inline]
pub const fn afl_bucket(count: u8) -> u8 {
    guidance_step::afl_bucket(count)
}

/// Novelty discovered when merging a branch's edge trace into the global coverage bitmap.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct EdgeNovelty {
    pub new_edges: usize,
    pub new_buckets: usize,
    pub score: f64,
}

impl EdgeNovelty {
    #[inline]
    pub const fn is_novel(self) -> bool {
        guidance_step::edge_is_novel(self.new_edges, self.new_buckets)
    }
}

/// 64 KiB AFL++-style 8-bit edge bitmap supporting both semantic state-transition edges and
/// in-process LLVM `sancov` PC-guard edge counters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EdgeBitmap {
    bytes: Box<[u8; EDGE_BITMAP_SIZE]>,
}

impl Default for EdgeBitmap {
    fn default() -> Self {
        Self::new()
    }
}

impl EdgeBitmap {
    #[allow(clippy::expect_used, reason = "The allocation has exactly `EDGE_BITMAP_SIZE` bytes.")]
    pub fn new() -> Self {
        Self {
            bytes: vec![0u8; EDGE_BITMAP_SIZE]
                .into_boxed_slice()
                .try_into()
                .expect("EDGE_BITMAP_SIZE matches allocation"),
        }
    }

    pub fn clear(&mut self) {
        self.bytes.fill(0);
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The mask keeps the index below `EDGE_BITMAP_SIZE`, a power of two.")]
    pub fn record_edge(&mut self, edge_id: u32) {
        let idx = (mix_u32(edge_id) as usize) & (EDGE_BITMAP_SIZE - 1);
        self.bytes[idx] = self.bytes[idx].saturating_add(1);
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The mask keeps the index below `EDGE_BITMAP_SIZE`, a power of two.")]
    pub fn record_transition(&mut self, prev_location: u32, cur_location: u32) {
        let edge = (mix_u32(prev_location) >> 1) ^ mix_u32(cur_location);
        let idx = (edge as usize) & (EDGE_BITMAP_SIZE - 1);
        self.bytes[idx] = self.bytes[idx].saturating_add(1);
    }

    /// Merges raw hit counts from `trace` into `self` (which stores AFL++ bucket bitmasks) and
    /// returns the novelty discovered.
    pub fn merge_and_score(&mut self, trace: &Self) -> EdgeNovelty {
        let mut novelty = EdgeNovelty::default();
        for (dst, &raw) in self.bytes.iter_mut().zip(trace.bytes.iter()) {
            let (next, kind) = guidance_step::merge_edge_slot(*dst, raw);
            *dst = next;
            match kind {
                EdgeMergeKind::Unchanged => {}
                EdgeMergeKind::NewEdge => {
                    novelty.new_edges += 1;
                    novelty.new_buckets += 1;
                    novelty.score += 4.0;
                }
                EdgeMergeKind::NewBucket => {
                    novelty.new_buckets += 1;
                    novelty.score += 1.0;
                }
            }
        }
        novelty
    }

    /// Number of distinct edge slots with at least one recorded hit/bucket.
    pub fn covered_edges(&self) -> usize {
        self.bytes.iter().filter(|&&b| b != 0).count()
    }

    /// Total number of distinct `(edge, logarithmic_bucket)` pairs covered.
    pub fn covered_buckets(&self) -> usize {
        self.bytes.iter().map(|&b| b.count_ones() as usize).sum()
    }

    /// Deterministic FNV-1a digest of all non-zero bitmap entries.
    pub fn digest(&self) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for (idx, &b) in self.bytes.iter().enumerate() {
            if b != 0 {
                h ^= ((idx as u64) << 8) | u64::from(b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        h
    }

    pub fn as_slice(&self) -> &[u8; EDGE_BITMAP_SIZE] {
        &self.bytes
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8; EDGE_BITMAP_SIZE] {
        &mut self.bytes
    }
}

#[inline]
const fn mix_u32(mut x: u32) -> u32 {
    x ^= x >> 16;
    x = x.wrapping_mul(0x7feb_352d);
    x ^= x >> 15;
    x = x.wrapping_mul(0x846c_a68b);
    x ^ (x >> 16)
}

// -------------------------------------------------------------------------------------------------
// In-process LLVM SanitizerCoverage (`sancov`) PC-guard runtime hooks (opt-in `sancov` feature).
// -------------------------------------------------------------------------------------------------

#[cfg(feature = "sancov")]
static SANCOV_MAP: [AtomicU8; EDGE_BITMAP_SIZE] = [const { AtomicU8::new(0) }; EDGE_BITMAP_SIZE];
#[cfg(feature = "sancov")]
static SANCOV_GUARD_COUNT: AtomicU32 = AtomicU32::new(1);
#[cfg(feature = "sancov")]
static SANCOV_RECORDING: AtomicBool = AtomicBool::new(true);

/// LLVM SanitizerCoverage module initializer (`-sanitizer-coverage-trace-pc-guard`).
///
/// Assigns unique non-zero guard IDs to every basic-block / edge guard slot in `[start, stop)`.
///
/// # Safety
/// Before the module runs, LLVM lends exclusive access to each initialized,
/// aligned `u32` guard reachable from `start` up to but excluding `stop`.
// SAFETY: this crate alone defines LLVM's trace-pc-guard initializer with its two-pointer C ABI.
#[cfg(feature = "sancov")]
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub unsafe extern "C" fn __sanitizer_cov_trace_pc_guard_init(start: *mut u32, stop: *mut u32) {
    #[forbid(unsafe_code)]
    let mut cur = {
        if !guidance_step::guard_range_present(start.is_null(), stop.is_null()) {
            return;
        }
        start
    };
    while cur < stop {
        // SAFETY: LLVM lends this initialized slot exclusively. The cursor
        // advances one aligned guard at a time and never borrows the end slot.
        let guard = unsafe { &mut *cur };
        #[forbid(unsafe_code)]
        {
            if guidance_step::guards_initialized(cur == start, *guard) {
                return;
            }
            *guard = next_guard_id();
            cur = cur.wrapping_add(1);
        }
    }
}

#[cfg(feature = "sancov")]
fn next_guard_id() -> u32 {
    let id = SANCOV_GUARD_COUNT.fetch_add(1, Ordering::Relaxed);
    if id == 0 { SANCOV_GUARD_COUNT.fetch_add(1, Ordering::Relaxed) } else { id }
}

/// LLVM SanitizerCoverage edge hook (`-sanitizer-coverage-trace-pc-guard`).
///
/// Lock-free, allocation-free, and calls no crate-local helpers so LLVM instrumentation of other
/// functions in this crate can never recurse into this hook.
///
/// `Option<&u32>` has the nullable pointer ABI.
/// LLVM lends the initialized slot read-only for the duration of the hit.
// SAFETY: this is the sole definition of LLVM's trace-pc-guard edge hook.
#[cfg(feature = "sancov")]
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn __sanitizer_cov_trace_pc_guard(guard: Option<&u32>) {
    #[forbid(unsafe_code)]
    {
        let (true, Some(mut x @ 1..)) = (SANCOV_RECORDING.load(Ordering::Relaxed), guard.copied()) else { return };
        x ^= x >> 16;
        x = x.wrapping_mul(0x7feb_352d);
        x ^= x >> 15;
        x = x.wrapping_mul(0x846c_a68b);
        x ^= x >> 16;
        let idx = (x as usize) & (EDGE_BITMAP_SIZE - 1);
        let Some(slot) = SANCOV_MAP.get(idx) else { return };
        let prev = slot.load(Ordering::Relaxed);
        if prev < u8::MAX {
            slot.store(prev.wrapping_add(1), Ordering::Relaxed);
        }
    }
}

/// Returns `true` when compiled with the opt-in `rtdb-guidance/sancov` feature.
pub const fn sancov_is_compiled() -> bool {
    cfg!(feature = "sancov")
}

/// Number of LLVM PC-guard slots registered in this process (0 when `sancov` is disabled or no
/// instrumented translation units were linked).
pub fn sancov_guard_count() -> u32 {
    #[cfg(feature = "sancov")]
    {
        SANCOV_GUARD_COUNT.load(Ordering::Relaxed).saturating_sub(1)
    }
    #[cfg(not(feature = "sancov"))]
    {
        0
    }
}

/// Enables or pauses live `sancov` recording into the global edge map.
pub fn sancov_set_recording(_enabled: bool) {
    #[cfg(feature = "sancov")]
    {
        SANCOV_RECORDING.store(_enabled, Ordering::Relaxed);
    }
}

/// Clears the global `sancov` edge map before running a simulation branch.
pub fn sancov_reset() {
    #[cfg(feature = "sancov")]
    {
        let prev = SANCOV_RECORDING.swap(false, Ordering::AcqRel);
        for slot in &SANCOV_MAP {
            slot.store(0, Ordering::Relaxed);
        }
        SANCOV_RECORDING.store(prev, Ordering::Release);
    }
}

/// Snapshots the live `sancov` edge counts into `dest` (saturating add) and optionally clears
/// the global map. Returns the number of non-zero `sancov` slots captured.
pub fn sancov_snapshot_into(_dest: &mut EdgeBitmap, _clear: bool) -> usize {
    #[cfg(feature = "sancov")]
    {
        let prev = SANCOV_RECORDING.swap(false, Ordering::AcqRel);
        let mut captured = 0usize;
        for (out, slot) in _dest.as_mut_slice().iter_mut().zip(&SANCOV_MAP) {
            let count = if _clear {
                slot.swap(0, Ordering::Relaxed)
            } else {
                slot.load(Ordering::Relaxed)
            };
            captured += usize::from(count != 0);
            *out = out.saturating_add(count);
        }
        SANCOV_RECORDING.store(prev, Ordering::Release);
        captured
    }
    #[cfg(not(feature = "sancov"))]
    {
        0
    }
}

// -------------------------------------------------------------------------------------------------
// Numeric Extremity Guidance (`ExtremityTracker`)
// -------------------------------------------------------------------------------------------------

/// Tracks high-water (`record_max`) and low-water (`record_min`) numeric extremities across
/// explored multiverse states, rewarding branches that push system invariants toward extremes
/// (e.g. max uncollected tombstones, max branch depth, max pinned cuts, max pending WAL tail,
/// max clock skew, max retries).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExtremityTracker {
    max_watermarks: BTreeMap<String, i64>,
    min_watermarks: BTreeMap<String, i64>,
}

impl ExtremityTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a candidate maximum value for `metric`. Returns a positive novelty score whenever
    /// a new maximum watermark is reached (or `0.0` otherwise).
    pub fn record_max(&mut self, metric: &str, value: i64) -> f64 {
        let prev = self.max_watermarks.get(metric).copied();
        match guidance_step::extremity_max_step(prev, value) {
            ExtremityUpdate::Initial => {
                self.max_watermarks.insert(metric.to_owned(), value);
                Self::initial_max_score(value)
            }
            ExtremityUpdate::Improved => {
                let delta = prev.map_or(0, |old| i128::from(value) - i128::from(old)) as f64;
                self.max_watermarks.insert(metric.to_owned(), value);
                1.5 + delta.ln_1p()
            }
            ExtremityUpdate::Unchanged => 0.0,
        }
    }

    fn initial_max_score(value: i64) -> f64 {
        if value > 0 { 2.0 + (value as f64).ln_1p() * 0.25 } else { 0.5 }
    }

    /// Records a candidate minimum value for `metric`. Returns a positive novelty score whenever
    /// a new minimum watermark is reached (or `0.0` otherwise).
    pub fn record_min(&mut self, metric: &str, value: i64) -> f64 {
        let prev = self.min_watermarks.get(metric).copied();
        match guidance_step::extremity_min_step(prev, value) {
            ExtremityUpdate::Initial => {
                self.min_watermarks.insert(metric.to_owned(), value);
                1.0
            }
            ExtremityUpdate::Improved => {
                let delta = prev.map_or(0, |old| i128::from(old) - i128::from(value)) as f64;
                self.min_watermarks.insert(metric.to_owned(), value);
                1.5 + delta.ln_1p()
            }
            ExtremityUpdate::Unchanged => 0.0,
        }
    }

    /// Merges another tracker's watermarks into `self`, returning total novelty gained.
    pub fn merge(&mut self, other: &Self) -> f64 {
        let mut novelty = 0.0;
        for (k, &v) in &other.max_watermarks {
            novelty += self.record_max(k, v);
        }
        for (k, &v) in &other.min_watermarks {
            novelty += self.record_min(k, v);
        }
        novelty
    }

    pub fn max_watermarks(&self) -> &BTreeMap<String, i64> {
        &self.max_watermarks
    }

    pub fn min_watermarks(&self) -> &BTreeMap<String, i64> {
        &self.min_watermarks
    }
}

// -------------------------------------------------------------------------------------------------
// 64-bit Semantic State-Hash Deduplication (`StateDeduper`)
// -------------------------------------------------------------------------------------------------

/// Default bounded table capacity for [`StateDeduper`].
pub const DEFAULT_STATE_DEDUPER_CAPACITY: usize = 65_536;

/// Default maximum observations of an identical semantic state before
/// [`StateDeduper::observe`] marks `skip_frontier = true`.
pub const DEFAULT_MAX_VISITS_PER_STATE: u32 = 2;

#[inline]
const fn splitmix64_mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Maps a non-negative integer into a coarse logarithmic bucket:
/// `0 -> 0`, `1 -> 1`, `2..=3 -> 2`, `4..=7 -> 3`, `8..=15 -> 4`, etc.
#[inline]
pub const fn log2_bucket(value: u64) -> u64 {
    if value == 0 {
        0
    } else {
        (64 - value.leading_zeros()) as u64
    }
}

/// Zero-dependency 64-bit FNV-1a + SplitMix64 builder for canonical semantic state digests.
#[derive(Clone, Copy, Debug)]
pub struct SemanticHasher {
    state: u64,
}

impl Default for SemanticHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl SemanticHasher {
    pub const fn new() -> Self {
        Self {
            state: 0xcbf2_9ce4_8422_2325,
        }
    }

    #[inline]
    pub fn write_u64(&mut self, value: u64) {
        self.state ^= value;
        self.state = self.state.wrapping_mul(0x0000_0100_0000_01b3);
    }

    #[inline]
    pub fn write_bool(&mut self, value: bool) {
        self.write_u64(u64::from(value));
    }

    #[inline]
    pub const fn finish(self) -> u64 {
        splitmix64_mix(self.state)
    }
}

/// Result of observing one 64-bit canonical semantic state digest in [`StateDeduper`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StateNovelty {
    /// True on the first observation of this canonical semantic state.
    pub is_new: bool,
    /// Cumulative number of observations of this semantic state (`1` on first visit).
    pub visit_count: u32,
    /// Novelty multiplier in `[0.0, 1.0]`: `1.0` on first visit, decaying sharply
    /// (`1.0 / (visit_count * visit_count)`) on repeat visits, and `0.0` once suppressed.
    pub weight: f64,
    /// True once `visit_count > max_visits_per_state`, signalling callers to suppress frontier
    /// admission instead of wasting CoW branch budget on duplicate structural states.
    pub skip_frontier: bool,
}

/// Deterministic, zero-dependency 64-bit semantic state-hash deduplicator with bounded FIFO storage.
///
/// Uses [`BTreeMap`] + [`VecDeque`] so eviction order, novelty weights, and [`Self::digest`] are
/// 100% deterministic across runs and platforms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateDeduper {
    visits: BTreeMap<u64, u32>,
    insertion_order: VecDeque<u64>,
    max_entries: usize,
    max_visits_per_state: u32,
    unique_states: u64,
    suppressed_duplicates: u64,
}

impl Default for StateDeduper {
    fn default() -> Self {
        Self::new()
    }
}

impl StateDeduper {
    /// Creates a deduplicator with [`DEFAULT_STATE_DEDUPER_CAPACITY`] and
    /// [`DEFAULT_MAX_VISITS_PER_STATE`].
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_STATE_DEDUPER_CAPACITY, DEFAULT_MAX_VISITS_PER_STATE)
    }

    /// Creates a deduplicator with explicit bounded capacity and per-state visit ceiling
    /// (both clamped to at least `1`).
    pub fn with_limits(max_entries: usize, max_visits_per_state: u32) -> Self {
        Self {
            visits: BTreeMap::new(),
            insertion_order: VecDeque::new(),
            max_entries: guidance_step::clamp_deduper_capacity(max_entries),
            max_visits_per_state: guidance_step::clamp_max_visits(max_visits_per_state),
            unique_states: 0,
            suppressed_duplicates: 0,
        }
    }

    fn evict_if_full(&mut self) {
        while guidance_step::deduper_should_evict(self.visits.len(), self.max_entries) {
            let Some(oldest) = self.insertion_order.pop_front() else {
                break;
            };
            self.visits.remove(&oldest);
        }
    }

    /// Records an observation of canonical 64-bit semantic state `digest`.
    pub fn observe(&mut self, digest: u64) -> StateNovelty {
        let prev = self.visit_count(digest);
        match guidance_step::deduper_observe_step(prev, self.max_visits_per_state) {
            DeduperAction::FirstVisit => {
                self.evict_if_full();
                self.visits.insert(digest, 1);
                self.insertion_order.push_back(digest);
                self.unique_states = self.unique_states.saturating_add(1);
                StateNovelty { is_new: true, visit_count: 1, weight: 1.0, skip_frontier: false }
            }
            DeduperAction::Decay { visit_count } => {
                self.visits.insert(digest, visit_count);
                let c = f64::from(visit_count);
                StateNovelty { is_new: false, visit_count, weight: 1.0 / (c * c), skip_frontier: false }
            }
            DeduperAction::Suppress { visit_count } => {
                self.visits.insert(digest, visit_count);
                self.suppressed_duplicates = self.suppressed_duplicates.saturating_add(1);
                StateNovelty { is_new: false, visit_count, weight: 0.0, skip_frontier: true }
            }
        }
    }

    /// Returns the current novelty weight in `[0.0, 1.0]` for `digest` without mutating counts.
    pub fn weight_for(&self, digest: u64) -> f64 {
        let count = self.visit_count(digest);
        match guidance_step::deduper_weight_kind(count, self.max_visits_per_state) {
            DeduperWeightKind::Full => 1.0,
            DeduperWeightKind::Decayed => {
                let cf = f64::from(count);
                1.0 / (cf * cf)
            }
            DeduperWeightKind::Suppressed => 0.0,
        }
    }

    /// Returns the observed visit count for `digest` (`0` if unseen or evicted).
    pub fn visit_count(&self, digest: u64) -> u32 {
        self.visits.get(&digest).copied().unwrap_or(0)
    }

    /// Total number of distinct semantic states discovered (`is_new == true`).
    #[inline]
    pub fn unique_states(&self) -> u64 {
        self.unique_states
    }

    /// Total number of duplicate observations suppressed past `max_visits_per_state`.
    #[inline]
    pub fn suppressed_duplicates(&self) -> u64 {
        self.suppressed_duplicates
    }

    /// Number of semantic state digests currently retained in bounded storage.
    #[inline]
    pub fn tracked_states(&self) -> usize {
        self.visits.len()
    }

    /// Deterministic 64-bit digest over unique count, suppressed count, and retained state visit
    /// counts for bit-for-bit replay verification.
    pub fn digest(&self) -> u64 {
        let mut hasher = SemanticHasher::new();
        hasher.write_u64(self.unique_states);
        hasher.write_u64(self.suppressed_duplicates);
        hasher.write_u64(self.visits.len() as u64);
        for (&state_digest, &count) in &self.visits {
            hasher.write_u64(state_digest);
            hasher.write_u64(u64::from(count));
        }
        hasher.finish()
    }
}

// -------------------------------------------------------------------------------------------------
// Targeted Surgical Fault-Schedule Mutators & Multi-Depth BranchLineage Shrinking
// -------------------------------------------------------------------------------------------------

/// Structured surgical fault-schedule mutation applied when branching a multiverse snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FaultMutation {
    CrashBeforeFsync,
    DropCommitAck,
    DelayQuorumPastLease,
    PartitionDuringRepair,
    BitflipUnflushedTail,
    FlipBuggifySite,
    RandomDiverge,
}

impl FaultMutation {
    pub const ALL: [Self; 7] = [
        Self::CrashBeforeFsync,
        Self::DropCommitAck,
        Self::DelayQuorumPastLease,
        Self::PartitionDuringRepair,
        Self::BitflipUnflushedTail,
        Self::FlipBuggifySite,
        Self::RandomDiverge,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CrashBeforeFsync => "CrashBeforeFsync",
            Self::DropCommitAck => "DropCommitAck",
            Self::DelayQuorumPastLease => "DelayQuorumPastLease",
            Self::PartitionDuringRepair => "PartitionDuringRepair",
            Self::BitflipUnflushedTail => "BitflipUnflushedTail",
            Self::FlipBuggifySite => "FlipBuggifySite",
            Self::RandomDiverge => "RandomDiverge",
        }
    }

    #[inline]
    pub const fn tag(self) -> u32 {
        guidance_step::mutation_tag(self as u8)
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "Verus proves `fault_mutation_slot` is strictly below `ALL.len()`.")]
    pub const fn from_index(idx: usize) -> Self {
        Self::ALL[guidance_step::fault_mutation_slot(idx)]
    }
}

impl fmt::Display for FaultMutation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FaultMutation {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL.into_iter().find(|mutation| mutation.as_str() == s)
            .ok_or_else(|| format!("unknown FaultMutation: {s}"))
    }
}

/// One recursive branching decision along a multiverse timeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BranchStep {
    pub depth: u32,
    pub step_offset: u32,
    pub mutation: FaultMutation,
    pub child_seed: u64,
}

/// Complete deterministic lineage from a root seed through recursive mid-run CoW branch hops.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BranchLineage {
    pub root_seed: u64,
    pub steps: Vec<BranchStep>,
}

impl BranchLineage {
    pub fn root(root_seed: u64) -> Self {
        Self {
            root_seed,
            steps: Vec::new(),
        }
    }

    pub fn extend(&self, step: BranchStep) -> Self {
        let mut steps = self.steps.clone();
        steps.push(step);
        Self {
            root_seed: self.root_seed,
            steps,
        }
    }

    pub fn depth(&self) -> u32 {
        self.steps.len() as u32
    }

    pub fn format_replay(&self) -> String {
        let mut out = format!("root={:#018x}", self.root_seed);
        for step in &self.steps {
            let _ = write!(
                out,
                " -> d{}:{}@{}(seed={:#018x})",
                step.depth, step.mutation, step.step_offset, step.child_seed
            );
        }
        out
    }
}

/// Deterministically shrinks a multi-depth failing [`BranchLineage`] down to a 1-minimal
/// reproducing fault sequence using hierarchical ddmin (`replay::reduce_hierarchical`).
///
/// `max_trials = 0` allows unlimited trials for exact 1-minimality.
pub fn shrink_lineage<Failure, Error>(
    lineage: &BranchLineage,
    first_failure: &Failure,
    max_trials: usize,
    mut replay_fn: impl FnMut(&BranchLineage) -> Result<Option<Failure>, Error>,
) -> Result<BranchLineage, Error>
where
    Failure: PartialEq,
{
    let root_seed = lineage.root_seed;
    let reduced_steps = replay::reduce_hierarchical(
        lineage.steps.clone(),
        first_failure,
        max_trials,
        |subset| {
            let candidate = BranchLineage {
                root_seed,
                steps: subset.to_vec(),
            };
            replay_fn(&candidate)
        },
    )?;
    Ok(BranchLineage {
        root_seed,
        steps: reduced_steps,
    })
}

// -------------------------------------------------------------------------------------------------
// Persistent Frontier Corpus (dependency-free deterministic JSON import/export & bounded merge)
// -------------------------------------------------------------------------------------------------

/// Current schema version for serialized multiverse frontier corpora.
pub const FRONTIER_CORPUS_VERSION: u32 = 1;

/// One persisted interesting frontier lineage exported by `vopr_tree` or `sim_tree`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrontierRecord {
    pub suite: String,
    pub depth: u32,
    pub rarity_score_milli: u64,
    pub feature_mask: u64,
    pub edge_count: u64,
    pub lineage: BranchLineage,
}

/// Bounded persistent corpus of high-value multiverse lineages shared across runs and S3 sync.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrontierCorpus {
    pub version: u32,
    pub records: Vec<FrontierRecord>,
}

impl Default for FrontierCorpus {
    fn default() -> Self {
        Self::new()
    }
}

impl FrontierCorpus {
    pub fn new() -> Self {
        Self {
            version: FRONTIER_CORPUS_VERSION,
            records: Vec::new(),
        }
    }

    /// Deterministically merges `other` into `self`, deduplicating identical lineages and keeping
    /// the top `max_entries` ranked by `(rarity_score_milli, depth, edge_count, feature_mask, root_seed)`.
    pub fn merge_bounded(&mut self, other: Self, max_entries: usize) {
        for record in other.records {
            self.merge_record(record);
        }
        self.records.sort_by(|a, b| {
            b.rarity_score_milli
                .cmp(&a.rarity_score_milli)
                .then_with(|| b.depth.cmp(&a.depth))
                .then_with(|| b.edge_count.cmp(&a.edge_count))
                .then_with(|| b.feature_mask.count_ones().cmp(&a.feature_mask.count_ones()))
                .then_with(|| a.suite.cmp(&b.suite))
                .then_with(|| a.lineage.root_seed.cmp(&b.lineage.root_seed))
                .then_with(|| a.lineage.steps.len().cmp(&b.lineage.steps.len()))
        });
        if guidance_step::corpus_should_truncate(self.records.len(), max_entries) {
            self.records.truncate(max_entries);
        }
    }

    fn merge_record(&mut self, record: FrontierRecord) {
        let found = self.records.iter_mut().find(|r| {
            guidance_step::same_branch(r.suite == record.suite, r.lineage == record.lineage)
        });
        if let Some(existing) = found {
            existing.rarity_score_milli = existing.rarity_score_milli.max(record.rarity_score_milli);
            existing.feature_mask |= record.feature_mask;
            existing.edge_count = existing.edge_count.max(record.edge_count);
            existing.depth = existing.depth.max(record.depth);
        } else {
            self.records.push(record);
        }
    }

    pub fn records_for_suite(&self, suite: &str) -> Vec<&FrontierRecord> {
        self.records.iter().filter(|r| r.suite == suite).collect()
    }

    /// Encodes the corpus as canonical pretty JSON without external serialization crates.
    pub fn to_json_string(&self) -> String {
        let mut out = format!("{{\n  \"version\": {},\n  \"records\": [", self.version);
        for (i, rec) in self.records.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            write_record_json(&mut out, rec);
        }
        if !self.records.is_empty() {
            out.push_str("\n  ");
        }
        out.push_str("]\n}\n");
        out
    }

    /// Decodes a canonical JSON frontier corpus produced by [`Self::to_json_string`] or
    /// `dev/run-dst-fleet.py`.
    pub fn from_json_str(input: &str) -> Result<Self, String> {
        let mut parser = JsonParser::new(input);
        parser.parse_corpus()
    }

    pub fn load_from_path(path: &Path) -> Result<Self, String> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read frontier corpus {}: {e}", path.display()))?;
        Self::from_json_str(&content)
    }

    pub fn save_to_path(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "failed to create frontier directory {}: {e}",
                    parent.display()
                )
            })?;
        }
        std::fs::write(path, self.to_json_string())
            .map_err(|e| format!("failed to write frontier corpus {}: {e}", path.display()))
    }
}

fn write_record_json(out: &mut String, rec: &FrontierRecord) {
    out.push_str(&format!(
        "\n    {{\n      \"suite\": \"{}\",\n      \"depth\": {},\n      \"rarity_score_milli\": {},\n      \"feature_mask\": {},\n      \"edge_count\": {},\n      \"root_seed\": {},\n      \"steps\": [",
        escape_json(&rec.suite),
        rec.depth,
        rec.rarity_score_milli,
        rec.feature_mask,
        rec.edge_count,
        rec.lineage.root_seed,
    ));
    for (j, step) in rec.lineage.steps.iter().enumerate() {
        if j > 0 {
            out.push(',');
        }
        write_step_json(out, step);
    }
    if !rec.lineage.steps.is_empty() {
        out.push_str("\n      ");
    }
    out.push_str("]\n    }");
}

fn write_step_json(out: &mut String, step: &BranchStep) {
    out.push_str(&format!(
        "\n        {{\"depth\": {}, \"step_offset\": {}, \"mutation\": \"{}\", \"child_seed\": {}}}",
        step.depth,
        step.step_offset,
        step.mutation.as_str(),
        step.child_seed,
    ));
}

const JSON_ESCAPES: [(char, char); 5] = [('"', '"'), ('\\', '\\'), ('\n', 'n'), ('\r', 'r'), ('\t', 't')];

fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if let Some((_, code)) = JSON_ESCAPES.iter().find(|(plain, _)| *plain == ch) {
            out.push('\\');
            out.push(*code);
        } else {
            out.push(ch);
        }
    }
    out
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<char> {
        self.bytes.get(self.pos).map(|&b| b as char)
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += 1;
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if !guidance_step::is_json_whitespace(b) {
                break;
            }
            self.pos += 1;
        }
    }

    fn consume_comma(&mut self) {
        self.skip_ws();
        if self.peek() == Some(',') {
            self.bump();
        }
    }

    fn consume_if(&mut self, expected: char) -> bool {
        self.skip_ws();
        if self.peek() == Some(expected) {
            self.bump();
            true
        } else {
            false
        }
    }

    fn expect_char(&mut self, expected: char) -> Result<(), String> {
        self.skip_ws();
        match self.bump() {
            Some(c) if c == expected => Ok(()),
            other => Err(format!(
                "expected '{expected}' at byte {}, got {other:?}",
                self.pos
            )),
        }
    }

    fn decode_escape(&mut self) -> Result<char, String> {
        let other = self.bump();
        JSON_ESCAPES.into_iter().find(|(_, code)| Some(*code) == other)
            .map(|(plain, _)| plain)
            .ok_or_else(|| format!("unsupported escape \\{other:?}"))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.expect_char('"')?;
        let mut out = String::new();
        while let Some(c) = self.bump() {
            match c {
                '"' => return Ok(out),
                '\\' => out.push(self.decode_escape()?),
                other => out.push(other),
            }
        }
        Err("unterminated JSON string".into())
    }

    fn parse_u64(&mut self) -> Result<u64, String> {
        self.skip_ws();
        let start = self.pos;
        while matches!(self.peek(), Some('0'..='9')) {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(format!("expected unsigned integer at byte {start}"));
        }
        let digits = self.bytes.get(start..self.pos).ok_or("the number ends after the input")?;
        std::str::from_utf8(digits)
            .map_err(|e| e.to_string())?
            .parse::<u64>()
            .map_err(|e| format!("invalid u64: {e}"))
    }

    fn skip_object(&mut self) -> Result<(), String> {
        self.bump();
        while !self.consume_if('}') {
            self.parse_string()?;
            self.expect_char(':')?;
            self.skip_value()?;
            self.consume_comma();
        }
        Ok(())
    }

    fn skip_array(&mut self) -> Result<(), String> {
        self.bump();
        while !self.consume_if(']') {
            self.skip_value()?;
            self.consume_comma();
        }
        Ok(())
    }

    fn skip_primitive(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if guidance_step::is_json_value_delimiter(b) {
                break;
            }
            self.pos += 1;
        }
    }

    fn skip_value(&mut self) -> Result<(), String> {
        self.skip_ws();
        let next = self.peek().ok_or_else(|| String::from("unexpected EOF while skipping JSON value"))?;
        match next {
            '"' => self.parse_string().map(|_| ()),
            '{' => self.skip_object(),
            '[' => self.skip_array(),
            _ => {
                self.skip_primitive();
                Ok(())
            }
        }
    }

    fn parse_corpus(&mut self) -> Result<FrontierCorpus, String> {
        self.expect_char('{')?;
        let mut version = FRONTIER_CORPUS_VERSION;
        let mut records = Vec::new();
        while !self.consume_if('}') {
            let key = self.parse_string()?;
            self.expect_char(':')?;
            self.apply_corpus_field(&key, &mut version, &mut records)?;
            self.consume_comma();
        }
        Ok(FrontierCorpus { version, records })
    }

    fn apply_corpus_field(&mut self, key: &str, version: &mut u32, records: &mut Vec<FrontierRecord>) -> Result<(), String> {
        match key {
            "version" => self.parse_u64().map(|value| *version = value as u32),
            "records" => self.parse_records().map(|value| *records = value),
            _ => self.skip_value(),
        }
    }

    fn parse_records(&mut self) -> Result<Vec<FrontierRecord>, String> {
        self.expect_char('[')?;
        let mut records = Vec::new();
        while !self.consume_if(']') {
            records.push(self.parse_record()?);
            self.consume_comma();
        }
        Ok(records)
    }

    fn parse_steps(&mut self) -> Result<Vec<BranchStep>, String> {
        self.expect_char('[')?;
        let mut steps = Vec::new();
        while !self.consume_if(']') {
            steps.push(self.parse_step()?);
            self.consume_comma();
        }
        Ok(steps)
    }

    fn apply_step_field(&mut self, key: &str, step: &mut BranchStep) -> Result<(), String> {
        match key {
            "depth" => self.parse_u64().map(|value| step.depth = value as u32),
            "step_offset" => self.parse_u64().map(|value| step.step_offset = value as u32),
            "mutation" => self.parse_string().and_then(|name| FaultMutation::from_str(&name)).map(|value| step.mutation = value),
            "child_seed" => self.parse_u64().map(|value| step.child_seed = value),
            _ => self.skip_value(),
        }
    }

    fn parse_step(&mut self) -> Result<BranchStep, String> {
        self.expect_char('{')?;
        let mut step = BranchStep {
            depth: 0,
            step_offset: 0,
            mutation: FaultMutation::RandomDiverge,
            child_seed: 0,
        };
        while !self.consume_if('}') {
            let key = self.parse_string()?;
            self.expect_char(':')?;
            self.apply_step_field(&key, &mut step)?;
            self.consume_comma();
        }
        Ok(step)
    }

    fn apply_record_field(&mut self, key: &str, record: &mut FrontierRecord) -> Result<(), String> {
        match key {
            "suite" => record.suite = self.parse_string()?,
            "depth" => record.depth = self.parse_u64()? as u32,
            "root_seed" => record.lineage.root_seed = self.parse_u64()?,
            "steps" => record.lineage.steps = self.parse_steps()?,
            _ => return self.apply_record_metrics(key, record),
        }
        Ok(())
    }

    fn apply_record_metrics(&mut self, key: &str, record: &mut FrontierRecord) -> Result<(), String> {
        match key {
            "rarity_score_milli" => record.rarity_score_milli = self.parse_u64()?,
            "feature_mask" => record.feature_mask = self.parse_u64()?,
            "edge_count" => record.edge_count = self.parse_u64()?,
            _ => self.skip_value()?,
        }
        Ok(())
    }

    fn parse_record(&mut self) -> Result<FrontierRecord, String> {
        self.expect_char('{')?;
        let mut record = FrontierRecord {
            suite: String::new(),
            depth: 0,
            rarity_score_milli: 0,
            feature_mask: 0,
            edge_count: 0,
            lineage: BranchLineage::root(0),
        };
        while !self.consume_if('}') {
            let key = self.parse_string()?;
            self.expect_char(':')?;
            self.apply_record_field(&key, &mut record)?;
            self.consume_comma();
        }
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutation_names_and_tags_follow_the_corpus_order() {
        for (mutation, tag) in FaultMutation::ALL.into_iter().zip(1..=7) {
            assert_eq!(mutation.tag(), tag);
            assert_eq!(mutation.as_str().parse::<FaultMutation>(), Ok(mutation));
        }
        assert!("unknown".parse::<FaultMutation>().is_err());
    }

    #[test]
    fn json_escape_table_round_trips_the_supported_alphabet() {
        let plain = "\"\\\n\r\t";
        let encoded = format!("\"{}\"", escape_json(plain));
        assert_eq!(encoded, r#""\"\\\n\r\t""#);
        assert_eq!(JsonParser::new(&encoded).parse_string(), Ok(plain.to_owned()));
        assert!(JsonParser::new(r#""\x""#).parse_string().is_err());
    }

    #[test]
    fn edge_bitmap_scores_new_edges_and_logarithmic_buckets() {
        let mut global = EdgeBitmap::new();
        let mut trace_a = EdgeBitmap::new();
        trace_a.record_edge(10);
        trace_a.record_transition(10, 20);

        let nov_a = global.merge_and_score(&trace_a);
        assert_eq!(nov_a.new_edges, 2);
        assert_eq!(nov_a.new_buckets, 2);
        assert!(nov_a.score > 0.0);

        // Identical trace adds zero novelty.
        let nov_repeat = global.merge_and_score(&trace_a);
        assert!(!nov_repeat.is_novel());
        assert_eq!(nov_repeat.score, 0.0);

        // Higher logarithmic hit bucket on an already-covered edge adds bucket novelty.
        let mut trace_b = EdgeBitmap::new();
        for _ in 0..8 {
            trace_b.record_edge(10);
        }
        let nov_b = global.merge_and_score(&trace_b);
        assert_eq!(nov_b.new_edges, 0);
        assert_eq!(nov_b.new_buckets, 1);
        assert_eq!(global.covered_edges(), 2);
        assert_eq!(global.covered_buckets(), 3);
    }

    #[test]
    fn extremity_tracker_rewards_strict_max_and_min_watermarks() {
        let mut tracker = ExtremityTracker::new();
        let first = tracker.record_max(METRIC_MAX_BRANCH_DEPTH, 2);
        assert!(first > 0.0);
        assert_eq!(tracker.record_max(METRIC_MAX_BRANCH_DEPTH, 2), 0.0);
        assert_eq!(tracker.record_max(METRIC_MAX_BRANCH_DEPTH, 1), 0.0);
        let higher = tracker.record_max(METRIC_MAX_BRANCH_DEPTH, 5);
        assert!(higher > 0.0);

        let first_min = tracker.record_min(METRIC_MIN_QUORUM_HEADROOM, 3);
        assert!(first_min > 0.0);
        assert_eq!(tracker.record_min(METRIC_MIN_QUORUM_HEADROOM, 4), 0.0);
        let lower = tracker.record_min(METRIC_MIN_QUORUM_HEADROOM, 1);
        assert!(lower > 0.0);
        assert_eq!(tracker.max_watermarks()[METRIC_MAX_BRANCH_DEPTH], 5);
        assert_eq!(tracker.min_watermarks()[METRIC_MIN_QUORUM_HEADROOM], 1);
    }

    #[test]
    fn state_deduper_decays_weight_and_suppresses_duplicates_past_limit() {
        let mut deduper = StateDeduper::with_limits(16, 2);
        let h1 = 0x1111_2222_3333_4444u64;
        let h2 = 0xAAAA_BBBB_CCCC_DDDDu64;

        let v1 = deduper.observe(h1);
        assert!(v1.is_new);
        assert_eq!(v1.visit_count, 1);
        assert_eq!(v1.weight, 1.0);
        assert!(!v1.skip_frontier);
        assert_eq!(deduper.unique_states(), 1);
        assert_eq!(deduper.suppressed_duplicates(), 0);

        let v2 = deduper.observe(h1);
        assert!(!v2.is_new);
        assert_eq!(v2.visit_count, 2);
        assert_eq!(v2.weight, 0.25);
        assert!(!v2.skip_frontier);
        assert_eq!(deduper.unique_states(), 1);
        assert_eq!(deduper.suppressed_duplicates(), 0);

        let v3 = deduper.observe(h1);
        assert!(!v3.is_new);
        assert_eq!(v3.visit_count, 3);
        assert_eq!(v3.weight, 0.0);
        assert!(v3.skip_frontier);
        assert_eq!(deduper.unique_states(), 1);
        assert_eq!(deduper.suppressed_duplicates(), 1);

        let v4 = deduper.observe(h1);
        assert_eq!(v4.visit_count, 4);
        assert!(v4.skip_frontier);
        assert_eq!(deduper.suppressed_duplicates(), 2);
        assert_eq!(deduper.weight_for(h1), 0.0);
        assert_eq!(deduper.visit_count(h1), 4);

        let other = deduper.observe(h2);
        assert!(other.is_new);
        assert_eq!(other.weight, 1.0);
        assert!(!other.skip_frontier);
        assert_eq!(deduper.unique_states(), 2);
        assert_eq!(deduper.weight_for(h2), 1.0);
    }

    #[test]
    fn state_deduper_bounded_eviction_and_digest_are_deterministic() {
        let mut a = StateDeduper::with_limits(3, 2);
        let mut b = StateDeduper::with_limits(3, 2);

        for &digest in &[10u64, 20, 30, 10, 10, 40, 20, 50] {
            assert_eq!(a.observe(digest), b.observe(digest));
        }
        assert_eq!(a.tracked_states(), 3);
        assert_eq!(a.unique_states(), 5);
        assert_eq!(a.suppressed_duplicates(), 1);
        assert_eq!(a.visit_count(10), 0);
        assert_eq!(a.visit_count(30), 1);
        assert_eq!(a.visit_count(40), 1);
        assert_eq!(a.visit_count(50), 1);
        assert_eq!(a.digest(), b.digest());
        assert_ne!(a.digest(), StateDeduper::with_limits(3, 2).digest());
    }

    #[test]
    fn semantic_hasher_and_log2_bucket_are_canonical_and_deterministic() {
        assert_eq!(log2_bucket(0), 0);
        assert_eq!(log2_bucket(1), 1);
        assert_eq!(log2_bucket(2), 2);
        assert_eq!(log2_bucket(3), 2);
        assert_eq!(log2_bucket(4), 3);
        assert_eq!(log2_bucket(7), 3);
        assert_eq!(log2_bucket(8), 4);

        let mut h1 = SemanticHasher::new();
        h1.write_u64(42);
        h1.write_bool(true);
        let mut h2 = SemanticHasher::new();
        h2.write_u64(42);
        h2.write_bool(true);
        let mut h3 = SemanticHasher::new();
        h3.write_u64(42);
        h3.write_bool(false);

        assert_eq!(h1.finish(), h2.finish());
        assert_ne!(h1.finish(), h3.finish());
    }

    #[test]
    fn shrink_lineage_minimizes_multi_depth_fault_sequence_deterministically() {
        let lineage = BranchLineage {
            root_seed: 0xDEAD_BEEF,
            steps: vec![
                BranchStep {
                    depth: 1,
                    step_offset: 10,
                    mutation: FaultMutation::RandomDiverge,
                    child_seed: 101,
                },
                BranchStep {
                    depth: 2,
                    step_offset: 20,
                    mutation: FaultMutation::CrashBeforeFsync,
                    child_seed: 202,
                },
                BranchStep {
                    depth: 3,
                    step_offset: 30,
                    mutation: FaultMutation::FlipBuggifySite,
                    child_seed: 303,
                },
                BranchStep {
                    depth: 4,
                    step_offset: 40,
                    mutation: FaultMutation::DelayQuorumPastLease,
                    child_seed: 404,
                },
                BranchStep {
                    depth: 5,
                    step_offset: 50,
                    mutation: FaultMutation::DropCommitAck,
                    child_seed: 505,
                },
                BranchStep {
                    depth: 6,
                    step_offset: 60,
                    mutation: FaultMutation::PartitionDuringRepair,
                    child_seed: 606,
                },
            ],
        };

        let predicate = |candidate: &BranchLineage| -> Result<Option<&'static str>, ()> {
            let crash_pos = candidate
                .steps
                .iter()
                .position(|s| s.mutation == FaultMutation::CrashBeforeFsync);
            let ack_pos = candidate
                .steps
                .iter()
                .position(|s| s.mutation == FaultMutation::DropCommitAck);
            match (crash_pos, ack_pos) {
                (Some(c), Some(a)) if c < a => Ok(Some("lost-ack-after-crash")),
                _ => Ok(None),
            }
        };

        let shrunk = shrink_lineage(&lineage, &"lost-ack-after-crash", 0, predicate).unwrap();
        assert_eq!(shrunk.root_seed, 0xDEAD_BEEF);
        assert_eq!(shrunk.steps.len(), 2);
        assert_eq!(shrunk.steps[0].mutation, FaultMutation::CrashBeforeFsync);
        assert_eq!(shrunk.steps[1].mutation, FaultMutation::DropCommitAck);
    }

    #[test]
    fn frontier_corpus_round_trips_json_and_merges_bounded_deterministically() {
        let mut a = FrontierCorpus::new();
        a.records.push(FrontierRecord {
            suite: "sim_tree".into(),
            depth: 3,
            rarity_score_milli: 4_500,
            feature_mask: 0b10110,
            edge_count: 142,
            lineage: BranchLineage {
                root_seed: 42,
                steps: vec![
                    BranchStep {
                        depth: 1,
                        step_offset: 4,
                        mutation: FaultMutation::CrashBeforeFsync,
                        child_seed: 99,
                    },
                    BranchStep {
                        depth: 2,
                        step_offset: 8,
                        mutation: FaultMutation::BitflipUnflushedTail,
                        child_seed: 100,
                    },
                ],
            },
        });
        let json = a.to_json_string();
        let decoded = FrontierCorpus::from_json_str(&json).unwrap();
        assert_eq!(decoded, a);

        let mut b = FrontierCorpus::new();
        b.records.push(FrontierRecord {
            suite: "vopr_tree".into(),
            depth: 4,
            rarity_score_milli: 9_200,
            feature_mask: 0b11111,
            edge_count: 310,
            lineage: BranchLineage::root(77),
        });
        b.records.push(FrontierRecord {
            suite: "sim_tree".into(),
            depth: 1,
            rarity_score_milli: 500,
            feature_mask: 0b1,
            edge_count: 10,
            lineage: BranchLineage::root(1),
        });

        let mut merged = a.clone();
        merged.merge_bounded(b, 2);
        assert_eq!(merged.records.len(), 2);
        assert_eq!(merged.records[0].suite, "vopr_tree");
        assert_eq!(merged.records[1].suite, "sim_tree");
        assert_eq!(merged.records[1].lineage.root_seed, 42);
    }

    #[test]
    #[cfg_attr(feature = "sancov", allow(unsafe_code))]
    fn sancov_hooks_report_compile_status_and_capture_guards_when_enabled() {
        let mut bitmap = EdgeBitmap::new();
        let _ = sancov_snapshot_into(&mut bitmap, false);
        assert_eq!(sancov_is_compiled(), cfg!(feature = "sancov"));
        #[cfg(feature = "sancov")]
        {
            // Simulate LLVM PC-guard init + edge hits directly to verify lock-free hook semantics.
            sancov_reset();
            sancov_set_recording(true);
            let mut guards = [0u32; 4];
            let initialize = |slots: &mut [u32]| {
                let range = slots.as_mut_ptr_range();
                // SAFETY: the slice lends its initialized slots exclusively through the call.
                unsafe { __sanitizer_cov_trace_pc_guard_init(range.start, range.end) };
            };
            initialize(&mut guards[..0]);
            assert_eq!(guards, [0; 4]);
            let mut section = [0; 3];
            initialize(&mut section[1..2]);
            assert_ne!(section[1], 0);
            assert_eq!((section[0], section[2]), (0, 0));
            initialize(&mut guards);
            let initialized = guards;
            initialize(&mut guards);
            assert_eq!(guards, initialized);
            __sanitizer_cov_trace_pc_guard(None);
            __sanitizer_cov_trace_pc_guard(Some(&0));
            for g in &guards {
                assert_ne!(*g, 0);
                __sanitizer_cov_trace_pc_guard(Some(g));
            }
            let mut snap = EdgeBitmap::new();
            let captured = sancov_snapshot_into(&mut snap, true);
            assert!(captured >= 4, "expected >= 4 captured guards, got {captured}");
            assert!(snap.covered_edges() >= 4);
            eprintln!(
                "sancov runtime verified: guard_count={} captured_edges={} covered_edges={}",
                sancov_guard_count(),
                captured,
                snap.covered_edges()
            );
        }
    }
}
