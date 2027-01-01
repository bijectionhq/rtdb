//! Pure Verus-verified state machines and decision rules for `guidance/src/lib.rs`:
//! AFL++ logarithmic hit-count bucketing, edge-slot novelty merges, bounded semantic state
//! deduplication, numeric extremity watermarks, corpus truncation, and JSON tokenization guards.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/guidance` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of merging one raw edge hit count into a global AFL++ bucket bitmask.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeMergeKind {
    Unchanged,
    NewEdge,
    NewBucket,
}

/// Decision produced by observing a canonical semantic state digest in `StateDeduper`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeduperAction {
    FirstVisit,
    Decay { visit_count: u32 },
    Suppress { visit_count: u32 },
}

/// Weight tier for a semantic state's current visit count.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeduperWeightKind {
    Full,
    Decayed,
    Suppressed,
}

/// Whether a candidate numeric metric value establishes or improves an extremity watermark.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtremityUpdate {
    Initial,
    Improved,
    Unchanged,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn afl_bucket_spec(count: u8) -> u8 {
    if count == 0 {
        0u8
    } else if count == 1 {
        1u8
    } else if count == 2 {
        2u8
    } else if count == 3 {
        4u8
    } else if count <= 7 {
        8u8
    } else if count <= 15 {
        16u8
    } else if count <= 31 {
        32u8
    } else if count <= 127 {
        64u8
    } else {
        128u8
    }
}

pub open spec fn is_json_ws_spec(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r'
}

} // verus!

/// AFL++ 8-bit logarithmic hit-count bucket classification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == afl_bucket_spec(count),
        (out == 0u8) <==> (count == 0u8),
))]
pub const fn afl_bucket(count: u8) -> u8 {
    if count == 0 {
        0
    } else if count == 1 {
        1
    } else if count == 2 {
        2
    } else if count == 3 {
        4
    } else if count <= 7 {
        8
    } else if count <= 15 {
        16
    } else if count <= 31 {
        32
    } else if count <= 127 {
        64
    } else {
        128
    }
}

/// Merges a raw edge hit count into a global bucket bitmask, returning `(next_mask, kind)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        raw == 0 ==> (out.0 == dst && (out.1 is Unchanged)),
        (raw > 0 && dst == 0) ==> (out.0 == afl_bucket_spec(raw) && (out.1 is NewEdge)),
        (raw > 0 && dst != 0 && (dst & afl_bucket_spec(raw)) == 0)
            ==> (out.0 == (dst | afl_bucket_spec(raw)) && (out.1 is NewBucket)),
        (raw > 0 && dst != 0 && (dst & afl_bucket_spec(raw)) != 0)
            ==> (out.0 == dst && (out.1 is Unchanged)),
))]
pub fn merge_edge_slot(dst: u8, raw: u8) -> (u8, EdgeMergeKind) {
    if raw == 0 {
        return (dst, EdgeMergeKind::Unchanged);
    }
    let bucket = afl_bucket(raw);
    if dst == 0 {
        (bucket, EdgeMergeKind::NewEdge)
    } else if (dst & bucket) == 0 {
        (dst | bucket, EdgeMergeKind::NewBucket)
    } else {
        (dst, EdgeMergeKind::Unchanged)
    }
}

/// Whether an edge merge discovered at least one new edge or logarithmic bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(novel =>
    ensures
        novel == (new_edges > 0 || new_buckets > 0),
))]
pub const fn edge_is_novel(new_edges: usize, new_buckets: usize) -> bool {
    new_edges > 0 || new_buckets > 0
}

/// Clamps a deduplicator entry capacity to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        limit == 0 ==> out == 1,
        limit > 0 ==> out == limit,
))]
pub fn clamp_deduper_capacity(limit: usize) -> usize {
    if limit == 0 { 1 } else { limit }
}

/// Clamps a per-state visit ceiling to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        limit == 0 ==> out == 1,
        limit > 0 ==> out == limit,
))]
pub fn clamp_max_visits(limit: u32) -> u32 {
    if limit == 0 { 1 } else { limit }
}

/// Transitions a semantic state's observation count under `max_visits`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        max_visits >= 1,
    ensures
        prev_count == 0 ==> (out is FirstVisit),
        (prev_count > 0 && prev_count < u32::MAX && prev_count + 1 > max_visits)
            ==> (out matches DeduperAction::Suppress { visit_count } && visit_count == prev_count + 1),
        (prev_count > 0 && prev_count < u32::MAX && prev_count + 1 <= max_visits)
            ==> (out matches DeduperAction::Decay { visit_count } && visit_count == prev_count + 1),
        (prev_count == u32::MAX && u32::MAX > max_visits)
            ==> (out matches DeduperAction::Suppress { visit_count } && visit_count == u32::MAX),
        (prev_count == u32::MAX && u32::MAX <= max_visits)
            ==> (out matches DeduperAction::Decay { visit_count } && visit_count == u32::MAX),
))]
pub fn deduper_observe_step(prev_count: u32, max_visits: u32) -> DeduperAction {
    if prev_count == 0 {
        DeduperAction::FirstVisit
    } else {
        let next = if prev_count < u32::MAX { prev_count + 1 } else { u32::MAX };
        if next > max_visits {
            DeduperAction::Suppress { visit_count: next }
        } else {
            DeduperAction::Decay { visit_count: next }
        }
    }
}

/// Whether inserting a new state requires evicting the oldest FIFO entry first.
#[cfg_attr(verus_keep_ghost, verus_spec(evict =>
    requires
        max_entries >= 1,
    ensures
        evict == (tracked >= max_entries),
))]
pub fn deduper_should_evict(tracked: usize, max_entries: usize) -> bool {
    tracked >= max_entries
}

/// Classifies the novelty weight tier for a state's observed visit count.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    requires
        max_visits >= 1,
    ensures
        (visit_count <= 1) ==> (kind is Full),
        (visit_count > 1 && visit_count <= max_visits) ==> (kind is Decayed),
        (visit_count > max_visits) ==> (kind is Suppressed),
))]
pub fn deduper_weight_kind(visit_count: u32, max_visits: u32) -> DeduperWeightKind {
    if visit_count <= 1 {
        DeduperWeightKind::Full
    } else if visit_count <= max_visits {
        DeduperWeightKind::Decayed
    } else {
        DeduperWeightKind::Suppressed
    }
}

/// Evaluates a candidate maximum watermark observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (prev is None) ==> (out is Initial),
        (prev matches Some(p) && candidate > p) ==> (out is Improved),
        (prev matches Some(p) && candidate <= p) ==> (out is Unchanged),
))]
pub fn extremity_max_step(prev: Option<i64>, candidate: i64) -> ExtremityUpdate {
    match prev {
        None => ExtremityUpdate::Initial,
        Some(p) => {
            if candidate > p {
                ExtremityUpdate::Improved
            } else {
                ExtremityUpdate::Unchanged
            }
        }
    }
}

/// Evaluates a candidate minimum watermark observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (prev is None) ==> (out is Initial),
        (prev matches Some(p) && candidate < p) ==> (out is Improved),
        (prev matches Some(p) && candidate >= p) ==> (out is Unchanged),
))]
pub fn extremity_min_step(prev: Option<i64>, candidate: i64) -> ExtremityUpdate {
    match prev {
        None => ExtremityUpdate::Initial,
        Some(p) => {
            if candidate < p {
                ExtremityUpdate::Improved
            } else {
                ExtremityUpdate::Unchanged
            }
        }
    }
}

/// Whether a merged frontier corpus exceeds a positive `max_entries` cap and must truncate.
#[cfg_attr(verus_keep_ghost, verus_spec(trunc =>
    ensures
        trunc == (max_entries > 0 && len > max_entries),
))]
pub fn corpus_should_truncate(len: usize, max_entries: usize) -> bool {
    max_entries > 0 && len > max_entries
}

/// Maps an arbitrary mutation index into `[0, 7)` for `FaultMutation::ALL`.
#[cfg_attr(verus_keep_ghost, verus_spec(slot =>
    ensures
        slot < 7,
        slot == idx % 7,
))]
pub const fn fault_mutation_slot(idx: usize) -> usize {
    idx % 7
}

/// Whether byte `b` is JSON whitespace (`' '`, `'\t'`, `'\n'`, `'\r'`).
#[cfg_attr(verus_keep_ghost, verus_spec(ws =>
    ensures
        ws == is_json_ws_spec(b),
))]
pub fn is_json_whitespace(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r'
}

/// Whether byte `b` terminates a primitive JSON token while skipping an unknown field value.
#[cfg_attr(verus_keep_ghost, verus_spec(delim =>
    ensures
        delim == (b == b',' || b == b'}' || b == b']' || is_json_ws_spec(b)),
))]
pub fn is_json_value_delimiter(b: u8) -> bool {
    b == b',' || b == b'}' || b == b']' || is_json_whitespace(b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!start_null && !stop_null),
))]
pub(super) fn guard_range_present(start_null: bool, stop_null: bool) -> bool {
    !start_null && !stop_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first && id != 0),
))]
pub(super) fn guards_initialized(first: bool, id: u32) -> bool {
    first && id != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (suite && lineage),
))]
pub(super) fn same_branch(suite: bool, lineage: bool) -> bool {
    suite && lineage
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinal as int + 1,
))]
pub const fn mutation_tag(ordinal: u8) -> u32 {
    ordinal as u32 + 1
}
