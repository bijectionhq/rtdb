//! Pure verified decision steps carved from `index/src/section.rs`.
//!
//! Covers expiry summary row bounds, restamp key-replacement gating, valid-slice width and
//! window clipping, section encoding prefix/header packing, restart planning and directory
//! order validation, payload block framing, delta sizing and base selection, delta header and
//! mask validation, and version/weight admission.
//!
//! `verification/verus/cell_idx_engine_steps` mounts this file and `rust/crates/index` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which base `BlockWriter::write` encodes a payload against.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaBase {
    Literal,
    Anchor,
    Previous,
}

/// Classification of the leading tag byte read by `BlockReader::read`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadTag {
    Literal,
    DeltaAnchor(u8),
    DeltaPrevious(u8),
    Invalid,
}

/// Validates expiry summary measure width and checked `i64`-bounded row sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        left_width != right_width ==> out is None,
        (left_width == right_width
            && (left_rows as int) + (right_rows as int) >= i64::MIN as int
            && (left_rows as int) + (right_rows as int) <= i64::MAX as int)
            ==> (out matches Some(s) && (s as int) == (left_rows as int) + (right_rows as int)),
        ((left_rows as int) + (right_rows as int) < i64::MIN as int
            || (left_rows as int) + (right_rows as int) > i64::MAX as int)
            ==> out is None,
))]
pub fn add_expiry_rows(
    left_width: usize,
    right_width: usize,
    left_rows: i128,
    right_rows: i128,
) -> Option<i128> {
    if left_width != right_width {
        return None;
    }
    if right_rows > 0 && left_rows > i128::MAX - right_rows {
        return None;
    }
    if right_rows < 0 && left_rows < i128::MIN - right_rows {
        return None;
    }
    let sum = left_rows + right_rows;
    if sum >= i64::MIN as i128 && sum <= i64::MAX as i128 {
        Some(sum)
    } else {
        None
    }
}

/// Whether restamping an entry in a sliced section must rewrite the version embedded in its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (sliced && entry_version == old_position),
))]
pub fn restamp_needs_key_replace(sliced: bool, entry_version: u64, old_position: u64) -> bool {
    sliced && entry_version == old_position
}

/// Non-negative width of a half-open valid-time slice `[from, to)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        to > from ==> (out as int) == (to as int) - (from as int),
        to <= from ==> out == 0,
))]
pub fn slice_width(from: i64, to: i64) -> i128 {
    let diff = (to as i128) - (from as i128);
    if diff > 0 { diff } else { 0 }
}

/// Intersection endpoints of `[from, to)` clipped to `[win_from, win_to)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if from > win_from { from } else { win_from },
        out.1 == if to < win_to { to } else { win_to },
))]
pub fn slice_within_bounds(from: i64, to: i64, win_from: i64, win_to: i64) -> (i64, i64) {
    let lo = if from > win_from { from } else { win_from };
    let hi = if to < win_to { to } else { win_to };
    (lo, hi)
}

/// Shared key prefix length written for an entry: always zero on a restart entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if restart { 0usize } else { shared },
))]
pub fn encoded_shared_prefix(restart: bool, shared: usize) -> usize {
    if restart { 0 } else { shared }
}

/// Packs the 7-bit shared prefix length and 1-bit sign flag into the section entry header byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        shared <= 127 ==> (out as int) == (shared as int) * 2 + if is_plus { 1int } else { 0int },
        shared > 127 ==> (out as int) == 254 + if is_plus { 1int } else { 0int },
))]
pub fn entry_header_byte(shared: usize, is_plus: bool) -> u8 {
    let clamped: u8 = if shared > 127 { 127 } else { shared as u8 };
    clamped * 2 + if is_plus { 1 } else { 0 }
}

/// Decides whether `RestartPlan` opens a restart at `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_last ==> out,
        has_last ==> (out == (!continuing && index >= last && index - last >= interval)),
))]
pub fn restart_fires(
    has_last: bool,
    last: usize,
    index: usize,
    continuing: bool,
    interval: usize,
) -> bool {
    if !has_last {
        true
    } else {
        !continuing && index >= last && index - last >= interval
    }
}

/// Computes the byte offset where the entry stream ends and the restart directory begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        record_size == 0 ==> out is None,
        out matches Some(end) ==> end >= entries_start && end <= body_len,
        (record_size > 0
            && restarts <= usize::MAX as u64
            && (restarts as int) * (record_size as int) <= body_len as int
            && (body_len as int) - (restarts as int) * (record_size as int) >= entries_start as int)
            ==> (out matches Some(end) && (end as int) == (body_len as int) - (restarts as int) * (record_size as int)),
))]
pub fn restart_table_end(
    body_len: usize,
    restarts: u64,
    record_size: usize,
    entries_start: usize,
) -> Option<usize> {
    if record_size == 0 || restarts > usize::MAX as u64 {
        return None;
    }
    let count = restarts as usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(body_len as int, record_size as int);
        let q = (body_len as int) / (record_size as int);
        let r = (body_len as int) % (record_size as int);
        assert(((count as int) <= q) <==> ((count as int) * (record_size as int) <= (body_len as int))) by (nonlinear_arith)
            requires
                record_size > 0usize,
                body_len as int == (record_size as int) * q + r,
                0 <= r < record_size as int;
    }
    if count > body_len / record_size {
        return None;
    }
    let table = count * record_size;
    let end = body_len - table;
    if end >= entries_start {
        Some(end)
    } else {
        None
    }
}

/// Validates that restart count emptiness matches entry count emptiness and the first restart starts at `(0, entries_start)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (((count == 0) == (restarts == 0))
            && (!has_first || (first_index == 0 && first_offset == entries_start))),
))]
pub fn restart_header_valid(
    count: u64,
    restarts: u64,
    has_first: bool,
    first_index: u64,
    first_offset: usize,
    entries_start: usize,
) -> bool {
    ((count == 0) == (restarts == 0))
        && (!has_first || (first_index == 0 && first_offset == entries_start))
}

/// Validates strict index/offset monotonicity and bounds for one restart directory entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (index < count
            && offset >= entries_start
            && offset < end
            && (!has_prev || (index > prev_index && offset > prev_offset))),
))]
pub fn restart_entry_in_order(
    index: u64,
    offset: usize,
    count: u64,
    entries_start: usize,
    end: usize,
    has_prev: bool,
    prev_index: u64,
    prev_offset: usize,
) -> bool {
    index < count
        && offset >= entries_start
        && offset < end
        && (!has_prev || (index > prev_index && offset > prev_offset))
}

/// A restart entry must store its whole key (zero shared prefix in the upper 7 header bits).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (header < 2u8),
))]
pub fn restart_key_header_valid(header: u8) -> bool {
    header < 2
}

/// Advances `BlockFrame` state, returning `(continuing, next_remaining)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (remaining != 0 && matches_place) ==> (out.0 && out.1 == remaining - 1),
        !(remaining != 0 && matches_place) && has_place ==> (!out.0 && out.1 == 31u8),
        !(remaining != 0 && matches_place) && !has_place ==> (!out.0 && out.1 == 0u8),
))]
pub fn block_frame_next(remaining: u8, matches_place: bool, has_place: bool) -> (bool, u8) {
    if remaining != 0 && matches_place {
        (true, remaining - 1)
    } else if has_place {
        (false, 31)
    } else {
        (false, 0)
    }
}

/// Checks whether a payload delta fits within 1..=64 bytes and is strictly shorter than a literal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (payload_len != base_len || payload_len == 0 || payload_len > 64 || changed > payload_len) ==> out is None,
        out matches Some(sz) ==> sz < payload_len && sz == ((payload_len + 7) / 8) + changed,
        (payload_len == base_len && payload_len >= 1 && payload_len <= 64 && changed <= payload_len
            && ((payload_len + 7) / 8) + changed < payload_len)
            ==> (out matches Some(sz) && sz == ((payload_len + 7) / 8) + changed),
))]
pub fn delta_size_fits(payload_len: usize, base_len: usize, changed: usize) -> Option<usize> {
    if payload_len != base_len || payload_len == 0 || payload_len > 64 || changed > payload_len {
        return None;
    }
    let bitmap_bytes = (payload_len + 7) / 8;
    let size = bitmap_bytes + changed;
    if size < payload_len { Some(size) } else { None }
}

/// Chooses the shortest payload encoding for a block slot, preferring the anchor on ties.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !continuing ==> out is Literal,
        (continuing && (anchor_size matches Some(a) && (prev_size matches Some(p) && p < a))) ==> out is Previous,
        (continuing && (anchor_size matches Some(a)
            && !(prev_size matches Some(p) && p < a))) ==> out is Anchor,
        (continuing && anchor_size is None && prev_size is Some) ==> out is Previous,
        (continuing && anchor_size is None && prev_size is None) ==> out is Literal,
))]
pub fn choose_delta_base(
    continuing: bool,
    anchor_size: Option<usize>,
    prev_size: Option<usize>,
) -> DeltaBase {
    if !continuing {
        return DeltaBase::Literal;
    }
    match (anchor_size, prev_size) {
        (Some(anchor), Some(prev)) => {
            if prev < anchor {
                DeltaBase::Previous
            } else {
                DeltaBase::Anchor
            }
        }
        (Some(_), None) => DeltaBase::Anchor,
        (None, Some(_)) => DeltaBase::Previous,
        (None, None) => DeltaBase::Literal,
    }
}

/// Decodes a payload tag byte into literal, anchor-delta, previous-delta, or invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        tag == 0u8 ==> out is Literal,
        (tag != 0u8 && !continuing) ==> out is Invalid,
        (tag >= 128u8 && continuing) ==> (out matches PayloadTag::DeltaPrevious(b) && b == tag - 128u8),
        (tag > 0u8 && tag < 128u8 && continuing) ==> (out matches PayloadTag::DeltaAnchor(b) && b == tag),
))]
pub fn classify_payload_tag(tag: u8, continuing: bool) -> PayloadTag {
    if tag == 0 {
        PayloadTag::Literal
    } else if !continuing {
        PayloadTag::Invalid
    } else if tag >= 128 {
        PayloadTag::DeltaPrevious(tag - 128)
    } else {
        PayloadTag::DeltaAnchor(tag)
    }
}

/// Validates that a delta's base width is at most 64 bytes and matches the encoded bitmap byte count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (width <= 64 && bitmap_bytes == if width == 0 { 0int } else { (width + 7) / 8 }),
))]
pub fn delta_header_valid(width: usize, bitmap_bytes: usize) -> bool {
    if width > 64 {
        return false;
    }
    let expected = if width == 0 { 0 } else { (width + 7) / 8 };
    bitmap_bytes == expected
}

/// Validates that a delta mask has no out-of-range bits and encodes strictly fewer bytes than the base width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (width <= 64 && bitmap_bytes <= 8 && changes <= 64 && high_bits_zero && bitmap_bytes + changes < width),
))]
pub fn delta_mask_valid(
    width: usize,
    bitmap_bytes: usize,
    high_bits_zero: bool,
    changes: usize,
) -> bool {
    width <= 64 && bitmap_bytes <= 8 && changes <= 64 && high_bits_zero && bitmap_bytes + changes < width
}

/// Whether an entry version passes the erase mask and optional admitted-version filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!hidden && (!has_admitted || in_admitted)),
))]
pub fn version_admitted(hidden: bool, has_admitted: bool, in_admitted: bool) -> bool {
    !hidden && (!has_admitted || in_admitted)
}

/// Entry contribution weight after applying admission gating.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if weight > 0 && admitted { weight } else { 0i128 },
))]
pub fn entry_amount(weight: i128, admitted: bool) -> i128 {
    if weight > 0 && admitted { weight } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_key && same_version,
))]
pub fn same_run(same_key: bool, same_version: bool) -> bool {
    same_key && same_version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures prefix is None ==> out == key, prefix matches Some(p) ==> out == p,
))]
pub fn digest_place<'a>(prefix: Option<&'a [u8]>, key: &'a [u8]) -> &'a [u8] {
    match prefix { Some(place) => place, None => key }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width >= 64 || (mask >> width) == 0,
))]
pub fn within_width(mask: u64, width: usize) -> bool {
    width >= 64 || (mask >> width) == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> anchor is None && previous is None,
        anchor matches Some(a) ==> !(previous matches Some(p) && p.1 < a.1) ==> out == Some((false, a.0)),
        previous matches Some(p) ==> !(anchor matches Some(a) && a.1 <= p.1) ==> out == Some((true, p.0)),
))]
pub fn delta_plan(anchor: Option<(u64, usize)>, previous: Option<(u64, usize)>) -> Option<(bool, u64)> {
    let a = match anchor { Some((_, size)) => Some(size), None => None };
    let p = match previous { Some((_, size)) => Some(size), None => None };
    match (choose_delta_base(true, a, p), anchor, previous) {
        (DeltaBase::Anchor, Some((mask, _)), _) => Some((false, mask)),
        (DeltaBase::Previous, _, Some((mask, _))) => Some((true, mask)),
        (DeltaBase::Literal, _, _) | (DeltaBase::Anchor, None, _) | (DeltaBase::Previous, _, None) => None,
    }
}
