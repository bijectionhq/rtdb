//! Pure Verus-verified geometry, framing, eviction, and recovery state-machine decisions
//! for `read-tiers/src/disk_cache.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/read-tiers` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MAXIMUM_REGION_BYTES: u64 = 64 * 1024 * 1024;
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MINIMUM_REGION_BYTES: u64 = 4 * 1024;
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const RECORD_HEADER_BYTES: usize = 32;
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
/// Local records and tombstones can name longer keys than the peer protocol admits.
pub const MAX_CACHE_RECORD_KEY_BYTES: usize = 4096;
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const CHECKSUM_BYTES: u64 = 4;

/// Action chosen by one step of the second-chance FIFO region eviction loop.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictAction {
    Stop,
    RequeueActive,
    SkipMissing,
    CoolHot,
    Evict,
}

/// Whether the requested disk cache capacity is positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (maximum_bytes > 0),
))]
pub fn open_capacity_valid(maximum_bytes: u64) -> bool {
    maximum_bytes > 0
}

/// Fits region, block, and extent geometry to `capacity`, returning `None` when the resulting
/// region falls below `MINIMUM_REGION_BYTES`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (capacity / 16 < MINIMUM_REGION_BYTES),
        out matches Some((blk, ext, reg)) ==> (
            reg >= MINIMUM_REGION_BYTES
            && reg <= MAXIMUM_REGION_BYTES
            && reg == (if capacity / 16 <= MAXIMUM_REGION_BYTES { capacity / 16 } else { MAXIMUM_REGION_BYTES })
            && 1 <= blk && blk <= reg / 4
            && blk <= ext && ext <= reg / 4
            && ext % blk == 0
        ),
))]
pub fn fit_geometry(capacity: u64, block_bytes: u64, extent_bytes: u64) -> Option<(u64, u64, u64)> {
    let raw_region = capacity / 16;
    let region = if raw_region <= MAXIMUM_REGION_BYTES { raw_region } else { MAXIMUM_REGION_BYTES };
    if region < MINIMUM_REGION_BYTES {
        return None;
    }
    let quarter = region / 4;
    let block = if block_bytes < 1 {
        1
    } else if block_bytes > quarter {
        quarter
    } else {
        block_bytes
    };
    let clamped_extent = if extent_bytes < block {
        block
    } else if extent_bytes > quarter {
        quarter
    } else {
        extent_bytes
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= block && block <= quarter);
        assert(block <= clamped_extent && clamped_extent <= quarter);
        let q: int = (clamped_extent as int) / (block as int);
        let (e, b) = (clamped_extent as int, block as int);
        vstd::arithmetic::div_mod::lemma_div_non_zero(e, b);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(e, b);
        vstd::arithmetic::mul::lemma_mul_is_commutative(b, q);
        vstd::arithmetic::mul::lemma_mul_inequality(1, q, b);
        vstd::arithmetic::div_mod::lemma_mod_multiples_basic(q, b);
        assert(b <= q * b <= e && (q * b) % b == 0);
    }
    let extent = (clamped_extent / block) * block;
    Some((block, extent, region))
}

/// Resolves and bounds a cached read range against object `length` and `maximum_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((s, e)) ==> (
            s == (if has_range { start } else { 0u64 })
            && e == (if has_range { end } else { length })
            && s <= e && e <= length && e - s <= maximum_bytes
        ),
        out.is_some() <==> (
            if has_range {
                start <= end && end <= length && end - start <= maximum_bytes
            } else {
                length <= maximum_bytes
            }
        ),
))]
pub fn cached_range_bounds(
    has_range: bool,
    start: u64,
    end: u64,
    length: u64,
    maximum_bytes: u64,
) -> Option<(u64, u64)> {
    let s = if has_range { start } else { 0 };
    let e = if has_range { end } else { length };
    if s <= e && e <= length && e - s <= maximum_bytes {
        Some((s, e))
    } else {
        None
    }
}

/// Computes total on-disk payload + per-block CRC32 checksum bytes without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        block_bytes > 0,
    ensures
        out matches Some(total) ==> (
            total >= length
            && (length == 0 ==> total == 0)
            && (length > 0 ==> total as int == length as int + (((length as int - 1) / block_bytes as int) + 1) * CHECKSUM_BYTES as int)
        ),
        out.is_none() <==> (
            length > 0 && length as int + (((length as int - 1) / block_bytes as int) + 1) * CHECKSUM_BYTES as int > u64::MAX as int
        ),
))]
pub fn block_storage_len(length: u64, block_bytes: u64) -> Option<u64> {
    if length == 0 {
        return Some(0);
    }
    let blocks = (length - 1) / block_bytes + 1;
    let checksums = blocks.checked_mul(CHECKSUM_BYTES)?;
    length.checked_add(checksums)
}

/// Whether an object with `key_length` and `block_storage` fits within `maximum_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(fits =>
    ensures
        fits == (
            key_length <= MAX_CACHE_RECORD_KEY_BYTES
            && ((RECORD_HEADER_BYTES + key_length) as u64) <= maximum_bytes
            && (block_storage matches Some(blocks) && blocks <= maximum_bytes - ((RECORD_HEADER_BYTES + key_length) as u64))
        ),
))]
pub fn keep_fits_cache(key_length: usize, block_storage: Option<u64>, maximum_bytes: u64) -> bool {
    if key_length > MAX_CACHE_RECORD_KEY_BYTES {
        return false;
    }
    let header_bytes = (RECORD_HEADER_BYTES + key_length) as u64;
    if header_bytes > maximum_bytes {
        return false;
    }
    match block_storage {
        Some(blocks) => blocks <= maximum_bytes - header_bytes,
        None => false,
    }
}

/// Whether appending `record_bytes` to an active region of `active_size` exceeds `region_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(seal =>
    ensures
        seal <==> (active_size as int + record_bytes as int > region_bytes as int),
))]
pub fn should_seal_active(active_size: u64, record_bytes: u64, region_bytes: u64) -> bool {
    active_size > region_bytes || record_bytes > region_bytes - active_size
}

/// One step of second-chance FIFO region eviction.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Stop <==> (is_active && fifo_len_after_pop == 0),
        action is RequeueActive <==> (is_active && fifo_len_after_pop > 0),
        action is SkipMissing <==> (!is_active && !exists),
        action is CoolHot <==> (!is_active && exists && is_hot),
        action is Evict <==> (!is_active && exists && !is_hot),
))]
pub fn evict_step(
    is_active: bool,
    fifo_len_after_pop: usize,
    exists: bool,
    is_hot: bool,
) -> EvictAction {
    if is_active {
        if fifo_len_after_pop == 0 {
            EvictAction::Stop
        } else {
            EvictAction::RequeueActive
        }
    } else if !exists {
        EvictAction::SkipMissing
    } else if is_hot {
        EvictAction::CoolHot
    } else {
        EvictAction::Evict
    }
}

/// Computes the next staged-byte total if `current + length` stays within `maximum_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == current as int + length as int && total <= maximum_bytes),
        out.is_none() <==> (current as int + length as int > maximum_bytes as int),
))]
pub fn stage_capacity_next(current: u64, length: u64, maximum_bytes: u64) -> Option<u64> {
    match current.checked_add(length) {
        Some(total) if total <= maximum_bytes => Some(total),
        _ => None,
    }
}

/// Whether a tombstone record key length is within `(0, MAX_CACHE_RECORD_KEY_BYTES]`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (key_len > 0 && key_len <= MAX_CACHE_RECORD_KEY_BYTES),
))]
pub fn valid_tombstone_key_len(key_len: usize) -> bool {
    key_len > 0 && key_len <= MAX_CACHE_RECORD_KEY_BYTES
}

/// Whether an invalidation key is admitted for tombstone persistence.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (key_len <= MAX_CACHE_RECORD_KEY_BYTES),
))]
pub fn invalidate_key_admitted(key_len: usize) -> bool {
    key_len <= MAX_CACHE_RECORD_KEY_BYTES
}

/// Whether a recovered region record header has valid sequence, key length, and block size.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (
            seq != u64::MAX
            && key_len > 0
            && key_len <= MAX_CACHE_RECORD_KEY_BYTES
            && block_bytes > 0
            && block_bytes <= MAXIMUM_REGION_BYTES / 4
        ),
))]
pub fn valid_recovered_header(seq: u64, key_len: usize, block_bytes: u64) -> bool {
    seq != u64::MAX
        && key_len > 0
        && key_len <= MAX_CACHE_RECORD_KEY_BYTES
        && block_bytes > 0
        && block_bytes <= MAXIMUM_REGION_BYTES / 4
}

/// Advances the monotonic `next_seq` watermark past a recovered record sequence `seq`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        seq < u64::MAX,
    ensures
        out >= next_seq,
        out >= seq + 1,
        out == next_seq || out == seq + 1,
))]
pub fn advance_recovered_seq(next_seq: u64, seq: u64) -> u64 {
    let candidate = seq + 1;
    if next_seq >= candidate { next_seq } else { candidate }
}

/// Whether a recovered record should replace the stored index entry for its key.
#[cfg_attr(verus_keep_ghost, verus_spec(replace =>
    ensures
        replace == (is_live && (!has_prev || seq > prev_seq)),
))]
pub fn recovered_entry_replaces(is_live: bool, has_prev: bool, prev_seq: u64, seq: u64) -> bool {
    is_live && (!has_prev || seq > prev_seq)
}

/// Computes `(first_block, file_offset)` for a verified range read starting at `range_start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        block_bytes > 0,
    ensures
        out matches Some((blk, off)) ==> (
            blk == range_start / block_bytes
            && off as int == loc_offset as int + (blk as int) * (block_bytes as int + CHECKSUM_BYTES as int)
        ),
        out.is_none() <==> (
            block_bytes as int + CHECKSUM_BYTES as int > u64::MAX as int
            || loc_offset as int + ((range_start / block_bytes) as int) * (block_bytes as int + CHECKSUM_BYTES as int) > u64::MAX as int
        ),
))]
pub fn record_block_offset(loc_offset: u64, range_start: u64, block_bytes: u64) -> Option<(u64, u64)> {
    let first_block = range_start / block_bytes;
    let stride = block_bytes.checked_add(CHECKSUM_BYTES)?;
    let delta = first_block.checked_mul(stride)?;
    let offset = loc_offset.checked_add(delta)?;
    Some((first_block, offset))
}

/// Whether a completed `Keep` write matches the currently buffered entry for its key.
#[cfg_attr(verus_keep_ghost, verus_spec(matches_entry =>
    ensures
        matches_entry == (has_entry && entry_seq == seq),
))]
pub fn keep_buffered_matches(has_entry: bool, entry_seq: u64, seq: u64) -> bool {
    has_entry && entry_seq == seq
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> used > limit && queued > 0,
))]
pub(crate) fn eviction_pending(used: u64, limit: u64, queued: usize) -> bool {
    used > limit && queued != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(action is Stop),
))]
pub(crate) fn continue_eviction(action: EvictAction) -> bool {
    !matches!(action, EvictAction::Stop)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> actual == expected,
))]
pub(crate) fn header_intact(actual: u32, expected: u32) -> bool {
    actual == expected
}
