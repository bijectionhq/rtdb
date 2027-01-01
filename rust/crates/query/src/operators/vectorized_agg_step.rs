//! Pure verified decision steps and state machines for `query::operators::vectorized_agg`.
//!
//! Covers flat storage sizing and growth deltas, emitted text nullability and byte bounds,
//! exact-float fraction growth accounting, f64 tie-break row initialization, and parallel
//! global/grouped aggregation eligibility, spill bounds, and merge reservation sizing.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/query` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Nullability classification of an emitted UTF-8 extremum column.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextNullability {
    AllNull,
    Nullable,
    NonNull,
}

/// Computes `count * elem_bytes` without overflow for flat columnar accumulator storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == count as int * elem_bytes as int,
        out is None ==> count as int * elem_bytes as int > usize::MAX as int,
))]
pub fn flat_pair_bytes(count: usize, elem_bytes: usize) -> Option<usize> {
    count.checked_mul(elem_bytes)
}

/// Computes `count * elem_bytes + extra_bytes` without overflow for accumulator storage with heap bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == count as int * elem_bytes as int + extra_bytes as int,
        out is None ==> count as int * elem_bytes as int + extra_bytes as int > usize::MAX as int,
))]
pub fn flat_plus_extra_bytes(count: usize, elem_bytes: usize, extra_bytes: usize) -> Option<usize> {
    let base = match count.checked_mul(elem_bytes) {
        Some(v) => v,
        None => return None,
    };
    base.checked_add(extra_bytes)
}

/// Returns how many additional groups `ensure` must allocate, or `None` when `current >= target`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (current >= target) ==> (out is None),
        (current < target) ==> (out == Some((target - current) as usize)),
))]
pub fn ensure_growth_needed(current: usize, target: usize) -> Option<usize> {
    if current >= target {
        None
    } else {
        Some(target - current)
    }
}

/// Classifies the logical nullability of an emitted text extremum column from its non-null count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (present == 0usize) ==> (out is AllNull),
        (present > 0usize && present < total) ==> (out is Nullable),
        (present > 0usize && present >= total) ==> (out is NonNull),
))]
pub fn text_emit_nullability(present: usize, total: usize) -> TextNullability {
    if present == 0 {
        TextNullability::AllNull
    } else if present < total {
        TextNullability::Nullable
    } else {
        TextNullability::NonNull
    }
}

/// Whether total emitted UTF-8 payload fits inside 32-bit Arrow `StringArray` offsets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> total_bytes <= i32::MAX as usize,
))]
pub fn text_emit_total_valid(total_bytes: usize) -> bool {
    total_bytes <= i32::MAX as usize
}

/// Computes the saturating memory charge for emitting a `StringArray` of `count` entries and `total_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let bitmap: int = (count as int) / 8 + if (count as int) % 8 == 0 { 0int } else { 1int };
            let exact: int = total_bytes as int + (count as int + 1) * (offset_size as int) + bitmap + 512;
            (exact <= usize::MAX as int ==> out as int == exact)
                && (exact > usize::MAX as int ==> out == usize::MAX)
        }),
))]
pub fn text_emit_charge_bytes(total_bytes: usize, count: usize, offset_size: usize) -> usize {
    let offset_count = match count.checked_add(1) {
        Some(v) => v,
        None => {
            if offset_size == 0 {
                let bitmap = (count / 8) + if count % 8 == 0 { 0 } else { 1 };
                let s1 = match total_bytes.checked_add(bitmap) {
                    Some(v) => v,
                    None => return usize::MAX,
                };
                return match s1.checked_add(512) {
                    Some(v) => v,
                    None => usize::MAX,
                };
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert((count as int + 1) * (offset_size as int) > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        count as int + 1 > usize::MAX as int,
                        offset_size >= 1;
            }
            return usize::MAX;
        }
    };
    let offsets = match offset_count.checked_mul(offset_size) {
        Some(v) => v,
        None => return usize::MAX,
    };
    let bitmap = (count / 8) + if count % 8 == 0 { 0 } else { 1 };
    let s1 = match total_bytes.checked_add(offsets) {
        Some(v) => v,
        None => return usize::MAX,
    };
    let s2 = match s1.checked_add(bitmap) {
        Some(v) => v,
        None => return usize::MAX,
    };
    match s2.checked_add(512) {
        Some(v) => v,
        None => usize::MAX,
    }
}

/// Non-negative increase in `LinearSum` retained fraction bytes after adding or merging a contributor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (after > before) ==> out == after - before,
        (after <= before) ==> out == 0usize,
))]
pub fn fraction_growth(before: usize, after: usize) -> usize {
    if after > before {
        after - before
    } else {
        0
    }
}

/// Initial winner-row sentinel for an `f64` extremum group: `0` when already populated by an earlier batch,
/// `usize::MAX` when empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_valid ==> out == 0usize,
        !is_valid ==> out == usize::MAX,
))]
pub fn f64_answer_row(is_valid: bool) -> usize {
    if is_valid {
        0
    } else {
        usize::MAX
    }
}

/// Whether global parallel morsel aggregation may run on the current batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (targets_nonempty && should_parallelize && all_arrow && all_suit),
))]
pub fn global_parallel_eligible(
    targets_nonempty: bool,
    should_parallelize: bool,
    all_arrow: bool,
    all_suit: bool,
) -> bool {
    targets_nonempty && should_parallelize && all_arrow && all_suit
}

/// Whether grouped two-phase parallel morsel aggregation may run on the current batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            should_parallelize
            && !(spill_allowance == Some(0usize))
            && all_arrow
            && can_bind
            && all_suit
        ),
))]
pub fn grouped_parallel_eligible(
    should_parallelize: bool,
    spill_allowance: Option<usize>,
    all_arrow: bool,
    can_bind: bool,
    all_suit: bool,
) -> bool {
    let spill_ok = match spill_allowance {
        Some(0) => false,
        _ => true,
    };
    should_parallelize && spill_ok && all_arrow && can_bind && all_suit
}

/// Per-worker conservative spill cap (`allowance / 2`) when a group-spill allowance is configured.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match spill_allowance {
            Some(a) => out == Some((a / 2) as usize),
            None => out is None,
        },
))]
pub fn per_worker_spill_cap(spill_allowance: Option<usize>) -> Option<usize> {
    match spill_allowance {
        Some(a) => Some(a / 2),
        None => None,
    }
}

/// Checks whether a newly admitted worker-local group received the exact next sequential local group id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lgid == existing_len,
))]
pub fn worker_group_id_sequential(lgid: usize, existing_len: usize) -> bool {
    lgid == existing_len
}

/// Conservative check whether merging worker local groups could exceed `allowance`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let per_group: int = 192 + 64 * (num_aggs as int) + 32 * (key_cols as int);
            let exact: int = (total_local_groups as int) * per_group + (key_bytes as int);
            out <==> exact > (allowance as int)
        }),
))]
pub fn grouped_spill_exceeds_allowance(
    total_local_groups: usize,
    num_aggs: usize,
    key_cols: usize,
    key_bytes: usize,
    allowance: usize,
) -> bool {
    let aggs_part = match num_aggs.checked_mul(64) {
        Some(v) => v,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let per_group: int = 192 + 64 * (num_aggs as int) + 32 * (key_cols as int);
                assert(total_local_groups > 0 ==> (total_local_groups as int) * per_group > usize::MAX as int)
                    by (nonlinear_arith)
                    requires per_group > usize::MAX as int;
            }
            return total_local_groups > 0 || key_bytes > allowance;
        }
    };
    let keys_part = match key_cols.checked_mul(32) {
        Some(v) => v,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let per_group: int = 192 + 64 * (num_aggs as int) + 32 * (key_cols as int);
                assert(total_local_groups > 0 ==> (total_local_groups as int) * per_group > usize::MAX as int)
                    by (nonlinear_arith)
                    requires per_group > usize::MAX as int;
            }
            return total_local_groups > 0 || key_bytes > allowance;
        }
    };
    let s1 = match 192usize.checked_add(aggs_part) {
        Some(v) => v,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let per_group: int = 192 + 64 * (num_aggs as int) + 32 * (key_cols as int);
                assert(total_local_groups > 0 ==> (total_local_groups as int) * per_group > usize::MAX as int)
                    by (nonlinear_arith)
                    requires per_group > usize::MAX as int;
            }
            return total_local_groups > 0 || key_bytes > allowance;
        }
    };
    let est_per_group = match s1.checked_add(keys_part) {
        Some(v) => v,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let per_group: int = 192 + 64 * (num_aggs as int) + 32 * (key_cols as int);
                assert(total_local_groups > 0 ==> (total_local_groups as int) * per_group > usize::MAX as int)
                    by (nonlinear_arith)
                    requires per_group > usize::MAX as int;
            }
            return total_local_groups > 0 || key_bytes > allowance;
        }
    };
    let groups_bytes = match total_local_groups.checked_mul(est_per_group) {
        Some(v) => v,
        None => return true,
    };
    let est_new = match groups_bytes.checked_add(key_bytes) {
        Some(v) => v,
        None => return true,
    };
    est_new > allowance
}

/// Computes the saturating merge scratch reservation in bytes for Phase 2 P-way group merge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let best_rows: int = (global_groups as int + total_local_groups as int) * (f64_extrema as int);
            let exact: int = (total_local_groups as int) * (u32_size as int)
                + (worker_count as int) * (worker_overhead as int)
                + best_rows * (usize_size as int);
            (exact <= usize::MAX as int ==> out as int == exact)
                && (exact > usize::MAX as int ==> out == usize::MAX)
        }),
))]
pub fn merge_reservation_bytes(
    total_local_groups: usize,
    worker_count: usize,
    global_groups: usize,
    f64_extrema: usize,
    u32_size: usize,
    worker_overhead: usize,
    usize_size: usize,
) -> usize {
    let map_bytes = match total_local_groups.checked_mul(u32_size) {
        Some(v) => v,
        None => return usize::MAX,
    };
    let worker_bytes = match worker_count.checked_mul(worker_overhead) {
        Some(v) => v,
        None => return usize::MAX,
    };
    let combined_groups = match global_groups.checked_add(total_local_groups) {
        Some(v) => v,
        None => {
            if f64_extrema == 0 || usize_size == 0 {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(((global_groups as int + total_local_groups as int) * (f64_extrema as int)) * (usize_size as int) == 0)
                        by (nonlinear_arith)
                        requires f64_extrema == 0 || usize_size == 0;
                }
                return match map_bytes.checked_add(worker_bytes) {
                    Some(v) => v,
                    None => usize::MAX,
                };
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((global_groups as int + total_local_groups as int) * (f64_extrema as int)) * (usize_size as int) > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        global_groups as int + total_local_groups as int > usize::MAX as int,
                        f64_extrema >= 1,
                        usize_size >= 1;
            }
            return usize::MAX;
        }
    };
    let best_rows = match combined_groups.checked_mul(f64_extrema) {
        Some(v) => v,
        None => {
            if usize_size == 0 {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(((global_groups as int + total_local_groups as int) * (f64_extrema as int)) * (usize_size as int) == 0)
                        by (nonlinear_arith)
                        requires usize_size == 0;
                }
                return match map_bytes.checked_add(worker_bytes) {
                    Some(v) => v,
                    None => usize::MAX,
                };
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((global_groups as int + total_local_groups as int) * (f64_extrema as int)) * (usize_size as int) > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        (combined_groups as int) * (f64_extrema as int) > usize::MAX as int,
                        combined_groups as int == global_groups as int + total_local_groups as int,
                        usize_size >= 1;
            }
            return usize::MAX;
        }
    };
    let tie_bytes = match best_rows.checked_mul(usize_size) {
        Some(v) => v,
        None => return usize::MAX,
    };
    let s1 = match map_bytes.checked_add(worker_bytes) {
        Some(v) => v,
        None => return usize::MAX,
    };
    match s1.checked_add(tie_bytes) {
        Some(v) => v,
        None => usize::MAX,
    }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> bits == u64::MAX,
))]
pub(crate) fn full_mask(bits: u64) -> bool {
    bits == u64::MAX
}

/// The caller visits the lowest set lane before continuing with this remainder.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bits == 0,
    out matches Some(rest) ==> rest == (bits & ((bits - 1) as u64)),
))]
pub(crate) fn mask_remainder(bits: u64) -> Option<u64> {
    if bits == 0 { None } else { Some(bits & (bits - 1)) }
}

#[test]
fn aggregate_mask_walk_keeps_the_high_lane_until_its_turn() {
    let high = 1u64 << 63;
    assert!(full_mask(u64::MAX));
    assert!(!full_mask(high | 1));
    assert_eq!(mask_remainder(high | 1), Some(high));
    assert_eq!(mask_remainder(high), Some(0));
    assert_eq!(mask_remainder(0), None);
}

/// Settle the primitive array and its column overhead in the existing reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        array_bytes + 256 <= usize::MAX ==> out == array_bytes + 256,
        array_bytes + 256 > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn primitive_charge(array_bytes: usize) -> usize {
    match array_bytes.checked_add(256) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[test]
fn primitive_column_overhead_saturates_at_the_byte_limit() {
    assert_eq!(primitive_charge(0), 256);
    assert_eq!(primitive_charge(usize::MAX - 257), usize::MAX - 1);
    assert_eq!(primitive_charge(usize::MAX - 256), usize::MAX);
    assert_eq!(primitive_charge(usize::MAX - 255), usize::MAX);
}
