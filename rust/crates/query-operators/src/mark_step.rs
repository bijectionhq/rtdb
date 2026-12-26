//! Pure verified decision steps and state machines for `query-operators::mark`.
//!
//! Covers build-key metadata sizing, key-backing reuse bounds, batch membership
//! key validity, spill row-limit transitions, mark/probe/places reservation sizing,
//! probe-vs-candidate column routing, mark key type admission and pair ordering,
//! and held-frame / turn termination bounds.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/query-operators` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which side of a `MarkRow` a column index refers to, and its local column offset.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MarkRowSide {
    Probe(usize),
    Candidate(usize),
}

/// Pure tag classifying a `LogicalType` leaf for `mark_keys` admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MarkKeyTypeTag {
    Null,
    Timestamp,
    List,
    Utf8OrBinary,
    NumericOrBool,
    Other,
}

/// Computes `field_size * 8 + logical_bytes + 512`, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == field_size as int * 8 + logical_bytes as int + 512),
        out is None ==> (field_size as int * 8 + logical_bytes as int + 512 > usize::MAX as int),
))]
pub(crate) fn build_key_metadata_bytes(field_size: usize, logical_bytes: usize) -> Option<usize> {
    let scaled = match field_size.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    let with_logical = match scaled.checked_add(logical_bytes) {
        Some(v) => v,
        None => return None,
    };
    with_logical.checked_add(512)
}

/// Whether an existing Arrow backing reservation may be reused instead of compacting.
#[cfg_attr(verus_keep_ghost, verus_spec(reuse =>
    ensures
        reuse <==> (backing as int <= if visible as int * 2 + 4096 > usize::MAX as int {
            usize::MAX as int
        } else {
            visible as int * 2 + 4096
        }),
))]
pub(crate) fn should_reuse_key_backing(backing: usize, visible: usize) -> bool {
    let doubled = match visible.checked_mul(2) {
        Some(v) => v,
        None => usize::MAX,
    };
    let threshold = match doubled.checked_add(4096) {
        Some(v) => v,
        None => usize::MAX,
    };
    backing <= threshold
}

/// Whether a `(probe, candidate)` equality key pair qualifies for `BatchMembership`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (probe_scalar && candidate_scalar && equality_ok),
))]
pub(crate) fn batch_membership_key_valid(
    probe_scalar: bool,
    candidate_scalar: bool,
    equality_ok: bool,
) -> bool {
    probe_scalar && candidate_scalar && equality_ok
}

/// Checked addition `current + batch_len` into a signed `i64` build row counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        current >= 0i64,
    ensures
        out matches Some(total) ==> (total >= current && total as int == current as int + batch_len as int),
        out is None ==> (current as int + batch_len as int > i64::MAX as int),
))]
pub(crate) fn build_row_count_next(current: i64, batch_len: usize) -> Option<i64> {
    let add_u64 = batch_len as u64;
    if add_u64 > i64::MAX as u64 {
        return None;
    }
    let add = add_u64 as i64;
    current.checked_add(add)
}

/// Whether the accumulated build row count exceeds the in-memory join build row limit.
#[cfg_attr(verus_keep_ghost, verus_spec(exceeds =>
    ensures
        exceeds <==> (count > limit),
))]
pub(crate) fn build_exceeds_row_limit(count: i64, limit: i64) -> bool {
    count > limit
}

/// Computes `batch_len + 256` bytes to reserve for one batch's mark boolean column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == batch_len as int + 256),
        out is None ==> (batch_len as int + 256 > usize::MAX as int),
))]
pub(crate) fn mark_batch_reservation_bytes(batch_len: usize) -> Option<usize> {
    batch_len.checked_add(256)
}

/// Computes `frame_count * (2 * batch_size) + 256` for buffered spilled probe frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == frame_count as int * (2 * batch_size as int) + 256),
        out is None ==> (frame_count as int * (2 * batch_size as int) + 256 > usize::MAX as int),
))]
pub(crate) fn probe_queue_reservation_bytes(frame_count: usize, batch_size: usize) -> Option<usize> {
    let pair_size = match batch_size.checked_mul(2) {
        Some(v) => v,
        None => {
            if frame_count == 0 {
                return Some(256);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(frame_count as int * (2 * batch_size as int) + 256 > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        frame_count >= 1usize,
                        2 * batch_size as int > usize::MAX as int;
            }
            return None;
        }
    };
    let queued = match frame_count.checked_mul(pair_size) {
        Some(v) => v,
        None => return None,
    };
    queued.checked_add(256)
}

/// Routes a combined row column index to either the probe batch or the candidate batch.
#[cfg_attr(verus_keep_ghost, verus_spec(side =>
    ensures
        (index < probe_width) ==> (side == MarkRowSide::Probe(index)),
        (index >= probe_width) ==> (side == MarkRowSide::Candidate((index - probe_width) as usize)),
))]
pub(crate) fn mark_row_side_index(index: usize, probe_width: usize) -> MarkRowSide {
    if index < probe_width {
        MarkRowSide::Probe(index)
    } else {
        MarkRowSide::Candidate(index - probe_width)
    }
}

/// Whether a leaf/container type tag is admitted by `mark_keys` at top-level (`!child`) or list element (`child`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        (tag is Null) ==> ok,
        (tag is Utf8OrBinary) ==> ok,
        (tag is Timestamp) ==> (ok == !child),
        (tag is List) ==> (ok == !child),
        (tag is NumericOrBool) ==> (ok == child),
        (tag is Other) ==> !ok,
))]
pub(crate) fn mark_key_admitted(tag: MarkKeyTypeTag, child: bool) -> bool {
    match tag {
        MarkKeyTypeTag::Null | MarkKeyTypeTag::Utf8OrBinary => true,
        MarkKeyTypeTag::Timestamp | MarkKeyTypeTag::List => !child,
        MarkKeyTypeTag::NumericOrBool => child,
        MarkKeyTypeTag::Other => false,
    }
}

/// Orders a pair of schema column positions into `(probe_col, build_col - probe_width)` if they span the split.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((p, b)) ==> (
            p < probe_width
            && ((left < right && p == left && b + probe_width == right)
                || (left >= right && p == right && b + probe_width == left))
        ),
        out is None ==> !(
            (if left < right { left } else { right }) < probe_width
            && (if left < right { right } else { left }) >= probe_width
        ),
))]
pub(crate) fn order_mark_key_pair(
    left: usize,
    right: usize,
    probe_width: usize,
) -> Option<(usize, usize)> {
    let (probe, build) = if left < right { (left, right) } else { (right, left) };
    if probe < probe_width && build >= probe_width {
        Some((probe, build - probe_width))
    } else {
        None
    }
}

/// Computes `pages_len * usize_size + 256` for page start-offset storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == pages_len as int * usize_size as int + 256),
        out is None ==> (pages_len as int * usize_size as int + 256 > usize::MAX as int),
))]
pub(crate) fn places_reservation_bytes(pages_len: usize, usize_size: usize) -> Option<usize> {
    let table = match pages_len.checked_mul(usize_size) {
        Some(v) => v,
        None => return None,
    };
    table.checked_add(256)
}

/// Whether `held_frames` should read another frame into the current held turn.
#[cfg_attr(verus_keep_ghost, verus_spec(more =>
    ensures
        more <==> (end < frames && (end == start || (rows < row_limit && bytes < share))),
))]
pub(crate) fn held_frames_continue(
    end: usize,
    start: usize,
    frames: usize,
    rows: i64,
    row_limit: i64,
    bytes: usize,
    share: usize,
) -> bool {
    end < frames && (end == start || (rows < row_limit && bytes < share))
}

/// Returns the one-eighth memory share allotted to held build frames.
#[cfg_attr(verus_keep_ghost, verus_spec(share =>
    ensures
        share as int == limit_bytes as int / 8,
        share <= limit_bytes,
))]
pub(crate) fn held_frames_memory_share(limit_bytes: usize) -> usize {
    limit_bytes / 8
}

/// Computes `batch_len * 2 + 256` bytes to reserve for the final marked output column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == batch_len as int * 2 + 256),
        out is None ==> (batch_len as int * 2 + 256 > usize::MAX as int),
))]
pub(crate) fn marked_output_reservation_bytes(batch_len: usize) -> Option<usize> {
    let doubled = match batch_len.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    doubled.checked_add(256)
}

/// Whether appended temporary key columns must be projected away before attaching the mark column.
#[cfg_attr(verus_keep_ghost, verus_spec(strip =>
    ensures
        strip <==> (original_len < current_len),
))]
pub(crate) fn needs_key_column_strip(original_len: usize, current_len: usize) -> bool {
    original_len < current_len
}

/// Whether a probe batch has finished all turns over a build partition's frames.
#[cfg_attr(verus_keep_ghost, verus_spec(done =>
    ensures
        done <==> (next >= frames || all_settled),
))]
pub(crate) fn parts_turn_finished(next: usize, frames: usize, all_settled: bool) -> bool {
    next >= frames || all_settled
}
