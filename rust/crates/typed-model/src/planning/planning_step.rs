//! Pure verified decision steps for `planning.rs`.
//!
//! Covers join-access and probe-access selection, adaptive right-window sizing,
//! snapshot fanout/skew/multiplier estimation, materialized and table target
//! validation, join-order determination, subset-DP tie breaking, scan/group/rank
//! strategy selection, and receipt well-formedness guards.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum rejected alternatives in a `PlanReceipt` (matches `planning::MAX_REJECTED_ALTERNATIVES`).
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;
/// Maximum relationships in one multiway join order (matches `join_chain::MAX_RELATIONSHIPS`).
pub const MAX_RELATIONSHIPS: usize = 7;
/// Maximum join key columns on one table target (matches `equijoin::MAX_JOIN_KEYS`).
pub const MAX_JOIN_KEYS: usize = 8;
/// Maximum rows in one join side window (matches `equijoin::SIDE_LIMIT`).
pub const SIDE_LIMIT: usize = 1024;
/// Minimum conservative encoded width of an unobserved row (matches `planning::MIN_UNOBSERVED_ROW_BYTES`).
pub const MIN_UNOBSERVED_ROW_BYTES: u64 = 64;

/// Pure tag mirroring `planning::JoinAccess`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinAccessTag {
    Existence,
    Points,
    Runs,
    Batch,
}

/// How a batched right side reads the next probe of a left
/// window that no batched right window has settled. Either access returns the probe's run in right
/// index order, so the choice changes reads, never pairs, their order, a
/// resume position or the probes the read set covers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// Validation verdict for a `JoinOrderTarget::Table` descriptor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TableTargetVerdict {
    Ok,
    EmptyIndex,
    BadKeyCount,
    EmptyKeyCol,
    EmptyFilterCol,
    MaterializedShape,
}

/// Validation verdict for a `JoinOrderTarget::Materialized` descriptor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MaterializedCardVerdict {
    Ok,
    UnkeyedWithStats,
    DistinctExceedsRows,
    FanoutOutOfRange,
    ZeroDistinctWithFanout,
    DistinctPlusFanoutExceedsRows,
}

/// Decision verdict for `ValidatedJoinOrder::determine`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OrderDetermineVerdict {
    Fixed,
    Scope,
    Temporal,
    CostDisallowed,
    SingleOrder,
    SingleOrderByBarriers,
    Staged,
    NeedsSnapshot,
}

/// Decision verdict for the ordered-index branch of `plan_scan`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScanOrderedVerdict {
    Skip,
    UnitFilter,
    Staged,
    ReadsExpiry,
    DisallowedScope,
    UseOrdered,
    MissingIndex,
}

/// Decision verdict for `plan_rank` on `RankKind::Vector`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VectorRankVerdict {
    ExactRequested,
    DisallowedByScope,
    EmptyPlaces,
    NoActiveRouter,
    Approximate,
}

/// Chooses right-side join access while respecting per-row scope admission, residuals, staging, and measurability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Points <==> (per_row && unique_point && !residual),
        out is Runs <==> (per_row && !(unique_point && !residual)),
        out is Existence <==> (!per_row && !residual && !rows && !staged && measurable),
        out is Batch <==> (!per_row && (residual || rows || staged || !measurable)),
))]
pub fn choose_join_access(
    rows: bool,
    per_row: bool,
    unique_point: bool,
    staged: bool,
    measurable: bool,
    residual: bool,
) -> JoinAccessTag {
    if per_row {
        if unique_point && !residual {
            JoinAccessTag::Points
        } else {
            JoinAccessTag::Runs
        }
    } else if residual {
        JoinAccessTag::Batch
    } else if !rows && !staged && measurable {
        JoinAccessTag::Existence
    } else {
        JoinAccessTag::Batch
    }
}

/// What the caller observed about an unsettled probe, all from admitted
/// reads of this request. No statistic is consulted, so an absent or stale
/// estimate cannot steer the choice and a scoped reader learns nothing that
/// its own reads did not return. Nothing here enters a position or seal: a
/// resumed request starts again from `ProbeInputs::fresh`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ProbeInputs {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.unsettled == unsettled, out.room == room, out.misses == 0, out.runs == 0,
    ))]
    pub fn fresh(unsettled: usize, room: usize) -> Self { Self { unsettled, room, misses: 0, runs: 0 } }

    /// Records a batched window. It settled at least one probe, or it
    /// proved its first probe hot.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).unsettled == old(self).unsettled, final(self).room == old(self).room,
        final(self).runs == 0,
        final(self).misses as int == if settled_any { 0int } else if old(self).misses == u32::MAX {
            u32::MAX as int
        } else { old(self).misses + 1 },
    ))]
    pub fn batched(&mut self, settled_any: bool) {
        self.misses = if settled_any { 0 } else { self.misses.saturating_add(1) };
        self.runs = 0;
    }

    /// Records a settled run.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).unsettled == old(self).unsettled, final(self).room == old(self).room,
        final(self).misses == old(self).misses,
        final(self).runs as int == if old(self).runs == usize::MAX { usize::MAX as int } else { old(self).runs + 1 },
    ))]
    pub fn ran(&mut self) { self.runs = self.runs.saturating_add(1); }
}

#[cfg(verus_keep_ghost)]
verus! {
/// The low `misses` bits set, capped at the width of the run counter.
pub open spec fn runs_before_batch(misses: u32) -> int {
    if misses >= usize::BITS { usize::MAX as int } else { usize::MAX as int - (usize::MAX << misses) as int }
}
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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Batch <==> inputs.unsettled >= 2 && inputs.room >= 2 && inputs.runs >= runs_before_batch(inputs.misses),
        out is Run <==> inputs.unsettled < 2 || inputs.room < 2 || inputs.runs < runs_before_batch(inputs.misses),
))]
pub fn probe_access(inputs: ProbeInputs) -> ProbeAccess {
    let ProbeInputs { unsettled, room, misses, runs } = inputs;
    let backoff = if misses >= usize::BITS { usize::MAX } else { usize::MAX - (usize::MAX << misses) };
    if unsettled < 2 || room < 2 || runs < backoff {
        ProbeAccess::Run
    } else {
        ProbeAccess::Batch
    }
}

/// Exact disclosed inputs for sizing one right-side equality join window.
/// Consults no hidden rows or global statistics, and never enters a cursor or seal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    1 <= out.rows <= SIDE_LIMIT,
    1 <= inputs.max_rows <= SIDE_LIMIT ==> out.rows <= inputs.max_rows,
    out.target_bytes <= inputs.remaining_bytes,
    out.target_bytes == 0 <==> inputs.remaining_bytes == 0,
    inputs.max_read_bytes >= 2 ==> out.target_bytes <= inputs.max_read_bytes / 2,
))]
pub fn adaptive_right_window(inputs: RightWindowInputs) -> RightWindow {
    let target_bytes = adaptive_target_bytes(inputs.remaining_bytes, inputs.max_read_bytes);
    let rows = adaptive_window_rows(target_bytes, inputs.observed_row_bytes, inputs.max_rows);
    RightWindow { rows, target_bytes }
}

/// Computes the disclosed-row byte target for one adaptive right-side join window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= remaining_bytes,
        (max_read_bytes / 2u64 > 0u64) ==> out <= max_read_bytes / 2u64,
        (remaining_bytes > 0u64) ==> out >= 1u64,
        (remaining_bytes == 0u64) ==> out == 0u64,
))]
pub fn adaptive_target_bytes(remaining_bytes: u64, max_read_bytes: u64) -> u64 {
    let read_half = max_read_bytes / 2;
    let mem_half = remaining_bytes / 2;
    if read_half > 0 && mem_half > 0 {
        if mem_half <= read_half { mem_half } else { read_half }
    } else if mem_half > 0 {
        mem_half
    } else if read_half > 0 {
        let low = if remaining_bytes <= read_half { remaining_bytes } else { read_half };
        let floor = if remaining_bytes <= 1 { remaining_bytes } else { 1 };
        if low >= floor { low } else { floor }
    } else if remaining_bytes <= 1 {
        remaining_bytes
    } else {
        1
    }
}

/// Computes the clamped adaptive right-window row limit (`1..=SIDE_LIMIT`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize && out <= SIDE_LIMIT,
        (max_rows >= 1usize && max_rows <= SIDE_LIMIT) ==> out <= max_rows,
))]
pub fn adaptive_window_rows(
    target_bytes: u64,
    observed_row_bytes: Option<u64>,
    max_rows: usize,
) -> usize {
    let cap: usize = if max_rows < 1 {
        1
    } else if max_rows > SIDE_LIMIT {
        SIDE_LIMIT
    } else {
        max_rows
    };
    let width: u64 = match observed_row_bytes {
        Some(bytes) if bytes > 0 => bytes,
        _ => MIN_UNOBSERVED_ROW_BYTES,
    };
    let raw: u64 = target_bytes / width;
    let cap_u64 = cap as u64;
    if raw < 1 {
        1
    } else if raw > cap_u64 {
        cap
    } else {
        raw as usize
    }
}

/// A positive observed domain takes precedence over a uniqueness inference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (distinct matches Some(d) && d > 0) ==> out == distinct,
        (distinct == None || distinct == Some(0u64)) ==> out == (if unique { Some(rows) } else { None }),
))]
pub const fn right_domain(distinct: Option<u64>, rows: u64, unique: bool) -> Option<u64> {
    match distinct {
        Some(d) if d > 0 => Some(d),
        _ if unique => Some(rows),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out == (!domain && !selectivity && !unkeyed),
))]
pub const fn match_evidence(domain: bool, selectivity: bool, unkeyed: bool) -> bool {
    domain || selectivity || unkeyed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= mean, out >= skew, out == mean || out == skew,
))]
pub const fn adjusted_fanout(mean: u64, skew: u64) -> u64 {
    if skew > mean { skew } else { mean }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rows * 1_000 <= u64::MAX ==> out == rows * 1_000,
        rows * 1_000 > u64::MAX ==> out == u64::MAX,
))]
pub const fn unkeyed_fanout(rows: u64) -> u64 {
    if rows <= u64::MAX / 1_000 { rows * 1_000 } else { u64::MAX }
}

/// Computes measured mean fanout in milli-rows (`1_000 == 1.0x`) without fabricating defaults.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        committed_rows == 0u64 ==> out == Some(0u64),
        committed_rows > 0u64 && (effective_distinct matches Some(ndv) && ndv > 0u64)
            ==> (out matches Some(r) && r >= 1u64),
        committed_rows > 0u64 && !(effective_distinct matches Some(ndv) && ndv > 0u64)
            ==> out is None,
))]
pub const fn mean_fanout_milli_calc(
    committed_rows: u64,
    effective_distinct: Option<u64>,
) -> Option<u64> {
    if committed_rows == 0 {
        return Some(0);
    }
    match effective_distinct {
        Some(ndv) if ndv > 0 => {
            let scaled = if committed_rows <= u64::MAX / 1_000 {
                committed_rows * 1_000
            } else {
                u64::MAX
            };
            let ratio = scaled / ndv;
            Some(if ratio == 0 { 1 } else { ratio })
        }
        _ => None,
    }
}

/// Computes the exact second-moment heavy-hitter skew lower bound (`max_key_fanout^2 * 1000 / rows`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        committed_rows == 0u64 ==> out == 0u64,
        !(max_key_fanout matches Some(f) && f > 1u64) ==> out == 0u64,
))]
pub const fn skew_fanout_bound_milli(committed_rows: u64, max_key_fanout: Option<u64>) -> u64 {
    if committed_rows == 0 {
        return 0;
    }
    match max_key_fanout {
        Some(fmax) if fmax > 1 => {
            let f128 = fmax as u128;
            let sq = match f128.checked_mul(f128) {
                Some(v) => v,
                None => u128::MAX,
            };
            let scaled = match sq.checked_mul(1_000u128) {
                Some(v) => v,
                None => u128::MAX,
            };
            let bound = scaled / (committed_rows as u128);
            if bound > u64::MAX as u128 { u64::MAX } else { bound as u64 }
        }
        _ => 0,
    }
}

/// Checks strict step-level usability of `RelationStats` with zero fabricated defaults.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (stale || staged || !public_clear_atemporal || !prov_admissible || committed_rows is None)
            ==> !out,
        (!stale && !staged && public_clear_atemporal && prov_admissible && committed_rows == Some(0u64))
            ==> out,
        (!stale && !staged && public_clear_atemporal && prov_admissible
            && (committed_rows matches Some(r) && r > 0u64) && (unique || unkeyed))
            ==> out,
        (!stale && !staged && public_clear_atemporal && prov_admissible
            && (committed_rows matches Some(r) && r > 0u64) && !unique && !unkeyed && sketches_dropped)
            ==> !out,
        (!stale && !staged && public_clear_atemporal && prov_admissible
            && (committed_rows matches Some(r) && r > 0u64) && !unique && !unkeyed && !sketches_dropped)
            ==> (out <==> (if is_inner_or_left { has_distinct || has_mean_fanout } else { has_distinct || has_selectivity })),
))]
pub const fn step_stats_usable(
    stale: bool,
    staged: bool,
    public_clear_atemporal: bool,
    prov_admissible: bool,
    committed_rows: Option<u64>,
    unique: bool,
    unkeyed: bool,
    sketches_dropped: bool,
    is_inner_or_left: bool,
    has_distinct: bool,
    has_mean_fanout: bool,
    has_selectivity: bool,
) -> bool {
    if stale || staged || !public_clear_atemporal || !prov_admissible {
        return false;
    }
    let Some(rows) = committed_rows else {
        return false;
    };
    if rows == 0 || unique || unkeyed {
        return true;
    }
    if sketches_dropped {
        return false;
    }
    if is_inner_or_left {
        has_distinct || has_mean_fanout
    } else {
        has_distinct || has_selectivity
    }
}

/// Clamps optional selectivity basis points into `0..=10_000` (defaulting to `10_000`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 10_000u64,
        selectivity_bps is None ==> out == 10_000u64,
        selectivity_bps matches Some(bps) ==> (bps <= 10_000u16 ==> out == bps as u64),
        selectivity_bps matches Some(bps) ==> (bps > 10_000u16 ==> out == 10_000u64),
))]
pub const fn multiplier_clamp_bps(selectivity_bps: Option<u16>) -> u64 {
    match selectivity_bps {
        Some(bps) => {
            if bps > 10_000 { 10_000 } else { bps as u64 }
        }
        None => 10_000,
    }
}

/// Computes key-domain match probability in milli-units (`1..=1_000`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1u64 && out <= 1_000u64,
        !(left_domain matches Some(l) && right_ndv matches Some(r) && l > 0u64 && r < l) ==> out == 1_000u64,
))]
pub const fn match_prob_milli(left_domain: Option<u64>, right_ndv: Option<u64>) -> u64 {
    match (left_domain, right_ndv) {
        (Some(l), Some(r)) if l > 0 && r < l => {
            let num = match (r as u128).checked_mul(1_000u128) {
                Some(v) => v,
                None => u128::MAX,
            };
            let p = num / (l as u128);
            if p == 0 {
                1
            } else if p > 1_000 {
                1_000
            } else {
                p as u64
            }
        }
        _ => 1_000,
    }
}

/// Computes expected output multiplier for `Mode::Semi` or `Mode::Anti` joins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        match_prob <= 1_000u64,
        sel_bps <= 10_000u64,
    ensures
        !has_evidence ==> out is None,
        has_evidence ==> (out matches Some(v) && v <= 1_000u64),
        (has_evidence && !is_anti && sel_bps == 0u64) ==> out == Some(0u64),
        (has_evidence && is_anti && sel_bps == 0u64) ==> out == Some(1_000u64),
))]
pub const fn semi_or_anti_multiplier(
    is_anti: bool,
    has_evidence: bool,
    match_prob: u64,
    sel_bps: u64,
) -> Option<u64> {
    if !has_evidence {
        return None;
    }
    let prod = if sel_bps == 0 {
        0u64
    } else {
        match match_prob.checked_mul(sel_bps) {
            Some(v) => v,
            None => u64::MAX,
        }
    };
    let scaled = prod / 10_000;
    let capped = if scaled > 1_000 { 1_000 } else { scaled };
    if is_anti {
        Some(1_000 - capped)
    } else {
        Some(capped)
    }
}

/// Computes expected output multiplier for `Mode::Inner` or `Mode::Left` joins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        match_prob <= 1_000u64,
        sel_bps <= 10_000u64,
    ensures
        is_left ==> out >= 1_000u64,
        (!is_left && sel_bps > 0u64) ==> out >= 1u64,
        (!is_left && sel_bps == 0u64) ==> out == 0u64,
))]
pub const fn inner_or_left_multiplier(
    is_left: bool,
    fanout: u64,
    match_prob: u64,
    sel_bps: u64,
) -> u64 {
    if !is_left && sel_bps == 0 {
        return 0;
    }
    let p1 = match (fanout as u128).checked_mul(match_prob as u128) {
        Some(v) => v,
        None => u128::MAX,
    };
    let p2 = match p1.checked_mul(sel_bps as u128) {
        Some(v) => v,
        None => u128::MAX,
    };
    let prod = p2 / 10_000_000u128;
    let raw = if prod > u64::MAX as u128 { u64::MAX } else { prod as u64 };
    if is_left {
        if raw < 1_000 { 1_000 } else { raw }
    } else if raw == 0 {
        1
    } else {
        raw
    }
}

/// Validates a `JoinOrderTarget::Table` descriptor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is EmptyIndex <==> !index_nonempty,
        out is BadKeyCount <==> (index_nonempty && !(1usize <= key_cols_len && key_cols_len <= MAX_JOIN_KEYS)),
        out is EmptyKeyCol <==> (index_nonempty && 1usize <= key_cols_len && key_cols_len <= MAX_JOIN_KEYS && !all_key_cols_nonempty),
        out is EmptyFilterCol <==> (index_nonempty && 1usize <= key_cols_len && key_cols_len <= MAX_JOIN_KEYS && all_key_cols_nonempty && !filter_col_valid),
        out is MaterializedShape <==> (index_nonempty && 1usize <= key_cols_len && key_cols_len <= MAX_JOIN_KEYS && all_key_cols_nonempty && filter_col_valid && is_materialized_shape),
        out is Ok <==> (index_nonempty && 1usize <= key_cols_len && key_cols_len <= MAX_JOIN_KEYS && all_key_cols_nonempty && filter_col_valid && !is_materialized_shape),
))]
pub fn table_target_shape_valid(
    index_nonempty: bool,
    key_cols_len: usize,
    all_key_cols_nonempty: bool,
    filter_col_valid: bool,
    is_materialized_shape: bool,
) -> TableTargetVerdict {
    if !index_nonempty {
        TableTargetVerdict::EmptyIndex
    } else if key_cols_len < 1 || key_cols_len > MAX_JOIN_KEYS {
        TableTargetVerdict::BadKeyCount
    } else if !all_key_cols_nonempty {
        TableTargetVerdict::EmptyKeyCol
    } else if !filter_col_valid {
        TableTargetVerdict::EmptyFilterCol
    } else if is_materialized_shape {
        TableTargetVerdict::MaterializedShape
    } else {
        TableTargetVerdict::Ok
    }
}

/// Validates cardinality consistency of a `JoinOrderTarget::Materialized` descriptor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_unkeyed ==> (out is UnkeyedWithStats <==> (distinct_keys is Some || max_key_fanout is Some)),
        is_unkeyed ==> (out is Ok <==> (distinct_keys is None && max_key_fanout is None)),
        !is_unkeyed ==> (
            (out is DistinctExceedsRows <==> (distinct_keys matches Some(d) && d > rows))
            && (out is Ok ==> (
                !(distinct_keys matches Some(d) && d > rows)
                && !(max_key_fanout matches Some(f) && (f == 0u64 || f > rows))
                && !(distinct_keys == Some(0u64) && max_key_fanout is Some)
                && !(distinct_keys matches Some(d) && max_key_fanout matches Some(f)
                    && d > 0u64 && (d as int) + (f as int) - 1int > (rows as int))
            ))
        ),
))]
pub fn materialized_cardinality_valid(
    is_unkeyed: bool,
    rows: u64,
    distinct_keys: Option<u64>,
    max_key_fanout: Option<u64>,
) -> MaterializedCardVerdict {
    if is_unkeyed {
        if distinct_keys.is_some() || max_key_fanout.is_some() {
            MaterializedCardVerdict::UnkeyedWithStats
        } else {
            MaterializedCardVerdict::Ok
        }
    } else {
        if let Some(d) = distinct_keys {
            if d > rows {
                return MaterializedCardVerdict::DistinctExceedsRows;
            }
        }
        if let Some(f) = max_key_fanout {
            if f == 0 || f > rows {
                return MaterializedCardVerdict::FanoutOutOfRange;
            }
        }
        if let Some(0) = distinct_keys {
            if max_key_fanout.is_some() {
                return MaterializedCardVerdict::ZeroDistinctWithFanout;
            }
        }
        if let (Some(d), Some(f)) = (distinct_keys, max_key_fanout) {
            if d > 0 && (d as u128) + (f as u128) - 1u128 > (rows as u128) {
                return MaterializedCardVerdict::DistinctPlusFanoutExceedsRows;
            }
        }
        MaterializedCardVerdict::Ok
    }
}

/// Checks whether a join names `1..=MAX_RELATIONSHIPS` steps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1usize <= n && n <= MAX_RELATIONSHIPS),
))]
pub fn relationship_count_valid(n: usize) -> bool {
    n >= 1 && n <= MAX_RELATIONSHIPS
}

/// Checks whether `PlanReceipt::push_rejected` should append a candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current_len < MAX_REJECTED_ALTERNATIVES && !already_contains),
))]
pub fn receipt_push_admitted(current_len: usize, already_contains: bool) -> bool {
    current_len < MAX_REJECTED_ALTERNATIVES && !already_contains
}

/// Checks whether a rejected candidate fits its receipt domain and does not contradict `chosen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            domain_compat
            && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
        ),
))]
pub fn may_reject_candidate(
    domain_compat: bool,
    same_strategy: bool,
    chosen_is_ordered_seek: bool,
    reason_is_cost_or_budget: bool,
) -> bool {
    domain_compat && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
}

/// Decides whether a subset-DP transition improves on the existing best entry for `next_mask`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !existing_reachable
            || cand_work < existing_work
            || (cand_work == existing_work && cand_tie_lt)
        ),
))]
pub fn dp_candidate_better(
    existing_reachable: bool,
    cand_work: u128,
    existing_work: u128,
    cand_tie_lt: bool,
) -> bool {
    !existing_reachable || cand_work < existing_work || (cand_work == existing_work && cand_tie_lt)
}

/// Decides whether a validated join order resolves statically or requires snapshot statistics.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fixed <==> fixed,
        out is Scope <==> (!fixed && (covers_hidden || !public_clear)),
        out is Temporal <==> (!fixed && !covers_hidden && public_clear && !all_atemporal),
        out is CostDisallowed <==> (!fixed && !covers_hidden && public_clear && all_atemporal && !allow_cost),
        out is SingleOrderByBarriers <==> (
            !fixed && !covers_hidden && public_clear && all_atemporal && allow_cost
            && !multiple_orders && multiple_parent_only
        ),
        out is SingleOrder <==> (
            !fixed && !covers_hidden && public_clear && all_atemporal && allow_cost
            && !multiple_orders && !multiple_parent_only
        ),
        out is Staged <==> (
            !fixed && !covers_hidden && public_clear && all_atemporal && allow_cost
            && multiple_orders && any_staged
        ),
        out is NeedsSnapshot <==> (
            !fixed && !covers_hidden && public_clear && all_atemporal && allow_cost
            && multiple_orders && !any_staged
        ),
))]
pub fn join_order_determine_verdict(
    fixed: bool,
    covers_hidden: bool,
    public_clear: bool,
    all_atemporal: bool,
    allow_cost: bool,
    multiple_orders: bool,
    multiple_parent_only: bool,
    any_staged: bool,
) -> OrderDetermineVerdict {
    if fixed {
        OrderDetermineVerdict::Fixed
    } else if covers_hidden || !public_clear {
        OrderDetermineVerdict::Scope
    } else if !all_atemporal {
        OrderDetermineVerdict::Temporal
    } else if !allow_cost {
        OrderDetermineVerdict::CostDisallowed
    } else if !multiple_orders {
        if multiple_parent_only {
            OrderDetermineVerdict::SingleOrderByBarriers
        } else {
            OrderDetermineVerdict::SingleOrder
        }
    } else if any_staged {
        OrderDetermineVerdict::Staged
    } else {
        OrderDetermineVerdict::NeedsSnapshot
    }
}

/// Decides the ordered-index branch of `plan_scan` before falling back to unit/columnar/place scans.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> !is_rows_or_agg,
        out is UnitFilter <==> (is_rows_or_agg && has_unit_filter),
        out is Staged <==> (is_rows_or_agg && !has_unit_filter && staged),
        out is ReadsExpiry <==> (is_rows_or_agg && !has_unit_filter && !staged && reads_expiry),
        out is DisallowedScope <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && !clear_fields_only),
        out is UseOrdered <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && has_plan),
        out is MissingIndex <==> (is_rows_or_agg && !has_unit_filter && !staged && !reads_expiry && clear_fields_only && !has_plan),
))]
pub fn scan_ordered_verdict(
    is_rows_or_agg: bool,
    has_unit_filter: bool,
    staged: bool,
    reads_expiry: bool,
    clear_fields_only: bool,
    has_plan: bool,
) -> ScanOrderedVerdict {
    if !is_rows_or_agg {
        ScanOrderedVerdict::Skip
    } else if has_unit_filter {
        ScanOrderedVerdict::UnitFilter
    } else if staged {
        ScanOrderedVerdict::Staged
    } else if reads_expiry {
        ScanOrderedVerdict::ReadsExpiry
    } else if !clear_fields_only {
        ScanOrderedVerdict::DisallowedScope
    } else if has_plan {
        ScanOrderedVerdict::UseOrdered
    } else {
        ScanOrderedVerdict::MissingIndex
    }
}

/// Decides the physical vector ranking strategy for `plan_rank`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExactRequested <==> exact_requested,
        out is DisallowedByScope <==> (!exact_requested && (per_row || !clear_fields_only)),
        out is EmptyPlaces <==> (!exact_requested && !per_row && clear_fields_only && empty_places),
        out is NoActiveRouter <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && (router_forced_exact || !has_active_router)),
        out is Approximate <==> (!exact_requested && !per_row && clear_fields_only && !empty_places && !router_forced_exact && has_active_router),
))]
pub fn vector_rank_verdict(
    exact_requested: bool,
    per_row: bool,
    clear_fields_only: bool,
    empty_places: bool,
    router_forced_exact: bool,
    has_active_router: bool,
) -> VectorRankVerdict {
    if exact_requested {
        VectorRankVerdict::ExactRequested
    } else if per_row || !clear_fields_only {
        VectorRankVerdict::DisallowedByScope
    } else if empty_places {
        VectorRankVerdict::EmptyPlaces
    } else if router_forced_exact || !has_active_router {
        VectorRankVerdict::NoActiveRouter
    } else {
        VectorRankVerdict::Approximate
    }
}

/// Checks whether an estimated group fold fits within the remaining retained memory budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match (estimated_bytes, remaining_bytes) {
            (Some(bytes), Some(remaining)) => bytes <= remaining,
            _ => true,
        },
))]
pub fn retain_budget_fits(estimated_bytes: Option<u64>, remaining_bytes: Option<u64>) -> bool {
    match (estimated_bytes, remaining_bytes) {
        (Some(bytes), Some(remaining)) => bytes <= remaining,
        _ => true,
    }
}

/// Checks whether either in-memory join probe input is empty (`CompleteZero` fast path).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left == 0usize || right == 0usize),
))]
pub fn join_probe_empty(left: usize, right: usize) -> bool {
    left == 0 || right == 0
}

/// Computes the per-probe overhead multiplier in milli-units for an `IndexShape` tag (`0..=5`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1_000u64,
        shape_tag == 0u8 ==> out == 1_000u64,
        shape_tag == 1u8 ==> out == 1_150u64,
        shape_tag == 2u8 ==> out == 1_250u64,
        shape_tag == 3u8 ==> out == 1_500u64,
        shape_tag == 4u8 ==> out == 2_000u64,
        shape_tag >= 5u8 ==> out == 1_000u64 + (if committed_rows > 100_000u64 { 100_000u64 } else { committed_rows }) * 1_000u64,
))]
pub const fn probe_overhead_by_shape(shape_tag: u8, committed_rows: u64) -> u64 {
    match shape_tag {
        0 => 1_000,
        1 => 1_150,
        2 => 1_250,
        3 => 1_500,
        4 => 2_000,
        _ => {
            let capped = if committed_rows > 100_000 { 100_000 } else { committed_rows };
            1_000 + capped * 1_000
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn observed_domain_precedes_uniqueness_and_fanout_saturates() {
    assert_eq!(right_domain(Some(2), 9, true), Some(2));
    assert_eq!(right_domain(Some(0), 9, true), Some(9));
    assert_eq!(right_domain(None, 9, false), None);
    assert!(match_evidence(false, false, true));
    assert_eq!(adjusted_fanout(9, 10), 10);
    let last = u64::MAX / 1_000;
    assert_eq!(unkeyed_fanout(last), last * 1_000);
    assert_eq!(unkeyed_fanout(last + 1), u64::MAX);
}
