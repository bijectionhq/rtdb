//! Pure verified decision steps and state machines for `typed::query::ranked`.
//!
//! Covers checked page/cursor/footprint/metadata/described byte estimation,
//! ranked score validity, order-dependent hit limits, first-batch hydration sizing,
//! equal-prefix cursor inclusion rules, hit memory charges, recall bound indexing,
//! and page-byte capacity calculation.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/read` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Fixed per-hit structural overhead accounted on materialized ranked and row pages.
pub(crate) const RANKED_HIT_OVERHEAD: u64 = 192;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankOrder {
    Ascending,
    Descending,
    Fused,
    Spatial,
}

/// The order of a projected page at an adapter boundary.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RankedPageOrder {
    Text,
    Vector,
    SpatialDistance,
    SpatialRegion,
    Fused,
}

/// Region order is hidden by projection. Other rankings can check the visible predecessor.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ProjectedStep {
    Region { repeated: bool, fresh: bool },
    Ordered(Option<bool>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ascending) == (order is Vector),
    (out is Descending) == (order is Text),
    (out is Spatial) == (order is SpatialDistance || order is SpatialRegion),
    (out is Fused) == (order is Fused),
))]
pub(super) fn page_order(order: RankedPageOrder) -> RankOrder {
    match order {
        RankedPageOrder::Text => RankOrder::Descending,
        RankedPageOrder::Vector => RankOrder::Ascending,
        RankedPageOrder::SpatialDistance | RankedPageOrder::SpatialRegion => RankOrder::Spatial,
        RankedPageOrder::Fused => RankOrder::Fused,
    }
}

/// A distance tie may hide version order, but cannot repeat a slice or the cursor itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (fresh && !repeated && ordered)))]
// lean-link: served_page = RTDB.Read.PageLaws.distanceHit
pub(super) fn distance_hit(fresh: bool, repeated: bool, ordered: bool) -> bool {
    ordered && fresh && !repeated
}

/// A missing continuation cannot excuse an invalid lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (prior != Some(false) && advanced != Some(false)),
))]
pub(super) fn projected_bounds(prior: Option<bool>, advanced: Option<bool>) -> bool {
    prior.unwrap_or(true) && advanced.unwrap_or(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match step {
        ProjectedStep::Region { repeated, fresh } => !repeated && fresh,
        ProjectedStep::Ordered(later) => later != Some(false),
    },
))]
pub(super) fn projected_hit(step: ProjectedStep) -> bool {
    match step {
        ProjectedStep::Region { repeated, fresh } => fresh && !repeated,
        ProjectedStep::Ordered(later) => later.unwrap_or(true),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.projectedEnd
pub open spec fn projected_end_spec(region: bool, resume: Option<Option<bool>>) -> bool {
    region || resume == None || resume == Some(Some(true))
}
}

/// The outer option is a continuation, the inner one a last visible hit to compare with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == projected_end_spec(order is SpatialRegion, resume),
))]
pub(super) fn projected_end(order: RankedPageOrder, resume: Option<Option<bool>>) -> bool {
    match order {
        RankedPageOrder::SpatialRegion => true,
        RankedPageOrder::SpatialDistance | RankedPageOrder::Text
        | RankedPageOrder::Vector | RankedPageOrder::Fused => matches!(resume, None | Some(Some(true))),
    }
}

/// Pure tag mirroring `After`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterKind {
    Version,
    Row,
    Slice,
}

/// Computes `held_bytes + 192` in `u64`, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == held_bytes as int + RANKED_HIT_OVERHEAD as int),
        out is Some <==> held_bytes as int + RANKED_HIT_OVERHEAD as int <= u64::MAX as int,
))]
pub(crate) fn hit_page_bytes(held_bytes: usize) -> Option<u64> {
    (held_bytes as u64).checked_add(RANKED_HIT_OVERHEAD)
}

/// Computes checked cursor byte estimate `header + id_len + place_len + schema_len + name_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == header as int + id_len as int + place_len as int
                + schema_len as int + name_len as int
        ),
        out is None ==> (
            header as int + id_len as int + place_len as int
                + schema_len as int + name_len as int > u64::MAX as int
        ),
))]
pub(crate) fn cursor_position_bytes(
    header: usize,
    id_len: usize,
    place_len: usize,
    schema_len: usize,
    name_len: usize,
) -> Option<u64> {
    let table_len = match (schema_len as u64).checked_add(name_len as u64) {
        Some(v) => v,
        None => return None,
    };
    let id_place = match (id_len as u64).checked_add(place_len as u64) {
        Some(v) => v,
        None => return None,
    };
    let pos_heap = match id_place.checked_add(table_len) {
        Some(v) => v,
        None => return None,
    };
    (header as u64).checked_add(pos_heap)
}

/// Computes checked base bytes `struct_size + schema_len + name_len` for a `ReadFootprint`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == struct_size as int + schema_len as int + name_len as int
        ),
        out is None ==> (
            struct_size as int + schema_len as int + name_len as int > u64::MAX as int
        ),
))]
pub(crate) fn footprint_base_bytes(
    struct_size: usize,
    schema_len: usize,
    name_len: usize,
) -> Option<u64> {
    let with_schema = match (struct_size as u64).checked_add(schema_len as u64) {
        Some(v) => v,
        None => return None,
    };
    with_schema.checked_add(name_len as u64)
}

/// Adds one `ReadFootprint` place or family entry (`entry_len + 24`) to `total`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (next as int == total as int + entry_len as int + 24),
        out is None ==> (total as int + entry_len as int + 24 > u64::MAX as int),
))]
pub(crate) fn footprint_entry_bytes(total: u64, entry_len: usize) -> Option<u64> {
    let with_entry = match total.checked_add(entry_len as u64) {
        Some(v) => v,
        None => return None,
    };
    with_entry.checked_add(24)
}

/// Adds `256` bytes to `total` when a `ReadFootprint` carries a derived footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_derived ==> (out == Some(total)),
        has_derived ==> (
            (out matches Some(next) ==> next as int == total as int + 256)
            && (out is None ==> total as int + 256 > u64::MAX as int)
        ),
))]
pub(crate) fn footprint_derived_bytes(total: u64, has_derived: bool) -> Option<u64> {
    if has_derived {
        total.checked_add(256)
    } else {
        Some(total)
    }
}

/// Computes `base + freq_len * elem_size` for `RankedPageMeta` text frequency statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == base as int + freq_len as int * elem_size as int),
        out is None ==> (base as int + freq_len as int * elem_size as int > u64::MAX as int),
))]
pub(crate) fn meta_frequencies_bytes(
    base: u64,
    freq_len: usize,
    elem_size: usize,
) -> Option<u64> {
    let freq_bytes = match (freq_len as u64).checked_mul(elem_size as u64) {
        Some(v) => v,
        None => return None,
    };
    base.checked_add(freq_bytes)
}

/// Adds `fixed_size + name_len + extra` to `total` for a `Described` schema item.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (
            next as int == total as int + fixed_size as int + name_len as int + extra as int
        ),
        out is None ==> (
            total as int + fixed_size as int + name_len as int + extra as int > u64::MAX as int
        ),
))]
pub(crate) fn described_item_bytes(
    total: u64,
    fixed_size: usize,
    name_len: usize,
    extra: u64,
) -> Option<u64> {
    let a = match total.checked_add(fixed_size as u64) {
        Some(v) => v,
        None => return None,
    };
    let b = match a.checked_add(name_len as u64) {
        Some(v) => v,
        None => return None,
    };
    b.checked_add(extra)
}

/// Computes the saturating heap byte size of a `RankedPosition` key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (id_len as int + place_len as int + schema_len as int + name_len as int <= u64::MAX as int)
            ==> (out as int == id_len as int + place_len as int + schema_len as int + name_len as int),
        (id_len as int + place_len as int + schema_len as int + name_len as int > u64::MAX as int)
            ==> (out == u64::MAX),
))]
pub(crate) fn position_heap_total_bytes(
    id_len: usize,
    place_len: usize,
    schema_len: usize,
    name_len: usize,
) -> u64 {
    let a = (id_len as u64).saturating_add(place_len as u64);
    let b = a.saturating_add(schema_len as u64);
    b.saturating_add(name_len as u64)
}

/// Whether a ranked score is valid (finite and non-negative).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (is_finite && non_negative),
))]
pub fn ranked_score_valid(is_finite: bool, non_negative: bool) -> bool {
    is_finite && non_negative
}

/// Fused hits carry the table of their leg. A region ranks by cell alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (score_valid && (!region || zero) && table == fused
        && 0 < id && id <= cap && 0 < place && place <= cap),
))]
// lean-link: served_page = RTDB.Read.PageLaws.rankedIdentity
pub(crate) fn ranked_identity(
    score_valid: bool, region: bool, zero: bool, table: bool, fused: bool,
    id: usize, place: usize, cap: usize,
) -> bool {
    score_valid && (zero || !region) && fused == table
        && id != 0 && place != 0 && id <= cap && place <= cap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (valid && (region || cell == 0))))]
// lean-link: served_page = RTDB.Read.PageLaws.rankedPosition
pub(crate) fn ranked_position(valid: bool, region: bool, cell: u64) -> bool {
    (cell == 0 || region) && valid
}

/// This compares two bound cursors. The position seal changes with the hit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (prior_valid && same_cut && same_generation && later),
))]
// lean-link: served_page = RTDB.Read.PageLaws.rankedSuccessor
pub(crate) fn ranked_successor(prior_valid: bool, same_cut: bool, same_generation: bool, later: bool) -> bool {
    same_cut && same_generation && prior_valid && later
}

/// Selects the maximum hit cap for a `RankedWindow` (`max_answer_rows` for spatial, `max_ranked_hits` otherwise).
#[cfg_attr(verus_keep_ghost, verus_spec(most =>
    ensures
        is_spatial ==> (most == max_answer_rows),
        !is_spatial ==> (most == max_ranked_hits),
))]
pub(crate) fn ranked_order_max_hits(
    is_spatial: bool,
    max_answer_rows: usize,
    max_ranked_hits: usize,
) -> usize {
    if is_spatial {
        max_answer_rows
    } else {
        max_ranked_hits
    }
}

/// Computes the first hydration batch length (`available` for temporal reads, `min(limit + 1, available)` otherwise).
#[cfg_attr(verus_keep_ghost, verus_spec(len =>
    ensures
        len <= available,
        temporal ==> (len == available),
        !temporal ==> (
            len as int == if limit as int + 1 <= available as int {
                limit as int + 1
            } else {
                available as int
            }
        ),
))]
pub fn first_batch_window_len(limit: usize, available: usize, temporal: bool) -> usize {
    if temporal {
        available
    } else {
        let want = limit.saturating_add(1);
        if want <= available { want } else { available }
    }
}

/// Whether an equal-prefix text posting may still enter the window given the continuation cursor kind.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        (after_kind is Row) ==> !ok,
        (after_kind is Slice) ==> (ok <==> match start { Some(from) => from > cursor_valid_from, None => true }),
        (after_kind is Version) ==> (ok <==> match start { Some(from) => from >= cursor_valid_from, None => true }),
))]
pub fn may_include_equal_prefix(
    after_kind: AfterKind,
    start: Option<i64>,
    cursor_valid_from: i64,
) -> bool {
    match after_kind {
        AfterKind::Row => false,
        AfterKind::Slice => match start {
            Some(from) => from > cursor_valid_from,
            None => true,
        },
        AfterKind::Version => match start {
            Some(from) => from >= cursor_valid_from,
            None => true,
        },
    }
}

/// Computes the saturating memory charge `3 * hit_size + pos_size + key_bytes + image_bytes` for one admitted hit.
#[cfg_attr(verus_keep_ghost, verus_spec(bytes =>
    ensures
        (3 * hit_size as int + pos_size as int + key_bytes as int + image_bytes as int <= u64::MAX as int)
            ==> (bytes as int == 3 * hit_size as int + pos_size as int + key_bytes as int + image_bytes as int),
        (3 * hit_size as int + pos_size as int + key_bytes as int + image_bytes as int > u64::MAX as int)
            ==> (bytes == u64::MAX),
))]
pub fn hit_charge_bytes(
    hit_size: usize,
    pos_size: usize,
    key_bytes: u64,
    image_bytes: u64,
) -> u64 {
    let hits = (hit_size as u64).saturating_mul(3);
    let overhead = hits.saturating_add(pos_size as u64);
    overhead.saturating_add(key_bytes).saturating_add(image_bytes)
}

/// Returns the 0-based index `required - 1` of the recall-certifying hit, or `None` when not enough hits are held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (required == 0 || held_len < required) ==> (out is None),
        (required > 0 && held_len >= required) ==> (out == Some((required - 1) as usize)),
))]
pub fn recall_bound_index(required: usize, held_len: usize) -> Option<usize> {
    if required == 0 || held_len < required {
        None
    } else {
        Some(required - 1)
    }
}

/// Computes the remaining page-byte capacity after deducting the irrevocable footprint bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (max_page_bytes is None) ==> (out is None),
        max_page_bytes matches Some(_) && footprint_bytes is None ==> (out == Some(0u64)),
        max_page_bytes matches Some(cap) ==> (footprint_bytes matches Some(fp) ==> (
            out == Some(if cap >= fp { (cap - fp) as u64 } else { 0u64 })
        )),
))]
pub fn page_byte_capacity(
    max_page_bytes: Option<u64>,
    footprint_bytes: Option<u64>,
) -> Option<u64> {
    match max_page_bytes {
        None => None,
        Some(cap) => match footprint_bytes {
            Some(fp) => Some(cap.saturating_sub(fp)),
            None => Some(0),
        },
    }
}

#[test]
fn row_charge_includes_the_hit_header_and_rejects_overflow() {
    assert_eq!(hit_page_bytes(0), Some(192));
    assert_eq!(hit_page_bytes(10), Some(202));
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(hit_page_bytes(usize::MAX - 192), Some(u64::MAX));
        assert_eq!(hit_page_bytes(usize::MAX - 191), None);
    }
}

#[test]
fn distance_ties_need_a_fresh_slice_distinct_from_the_cursor() {
    assert!(distance_hit(true, false, true));
    assert!(!distance_hit(false, false, true));
    assert!(!distance_hit(true, true, true));
    assert!(!distance_hit(true, false, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(n) => n as int == total + fixed + name + digest + failure,
        None => total + fixed + name + digest + failure > u64::MAX,
    },
))]
pub(super) fn stage_bytes(total: u64, fixed: usize, name: usize, digest: usize, failure: u64) -> Option<u64> {
    let extra = match (digest as u64).checked_add(failure) {
        Some(n) => n,
        None => return None,
    };
    described_item_bytes(total, fixed, name, extra)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (candidate matches Some(step) && match step {
        ProjectedStep::Region { repeated, fresh } => !repeated && fresh,
        ProjectedStep::Ordered(later) => later != Some(false),
    }),
))]
pub(super) fn page_hit(candidate: Option<ProjectedStep>) -> bool {
    match candidate { Some(step) => projected_hit(step), None => false }
}
