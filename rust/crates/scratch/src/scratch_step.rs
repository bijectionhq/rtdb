//! Pure verified quota, framing size, block slicing, seek arithmetic, and local-directory sweep rules for `rtdb-scratch`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Plaintext bytes per sealed scratch block (64 KiB).
pub const SCRATCH_BLOCK_BYTES_U64: u64 = 64 * 1024;

/// Exact sealed byte size required to store `plaintext_bytes` with `overhead` bytes per block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        plaintext_bytes == 0 ==> out == Some(0u64),
        out matches Some(s) ==> s >= plaintext_bytes,
        (plaintext_bytes > 0 && (SCRATCH_BLOCK_BYTES_U64 as int) + (overhead as int) > u64::MAX as int)
            ==> out is None,
        (plaintext_bytes > 0 && (SCRATCH_BLOCK_BYTES_U64 as int) + (overhead as int) <= u64::MAX as int) ==> (
            match out {
                Some(s) => s as int == (plaintext_bytes as int / SCRATCH_BLOCK_BYTES_U64 as int)
                    * (SCRATCH_BLOCK_BYTES_U64 as int + overhead as int)
                    + (if plaintext_bytes as int % SCRATCH_BLOCK_BYTES_U64 as int == 0 {
                        0int
                    } else {
                        plaintext_bytes as int % SCRATCH_BLOCK_BYTES_U64 as int + overhead as int
                    }),
                None => (plaintext_bytes as int / SCRATCH_BLOCK_BYTES_U64 as int)
                    * (SCRATCH_BLOCK_BYTES_U64 as int + overhead as int)
                    + (if plaintext_bytes as int % SCRATCH_BLOCK_BYTES_U64 as int == 0 {
                        0int
                    } else {
                        plaintext_bytes as int % SCRATCH_BLOCK_BYTES_U64 as int + overhead as int
                    }) > u64::MAX as int,
            }
        ),
))]
pub fn sealed_size_for(plaintext_bytes: u64, overhead: u64) -> Option<u64> {
    if plaintext_bytes == 0 {
        return Some(0);
    }
    if overhead > u64::MAX - SCRATCH_BLOCK_BYTES_U64 {
        return None;
    }
    let full_blocks: u128 = (plaintext_bytes / SCRATCH_BLOCK_BYTES_U64) as u128;
    let rem: u128 = (plaintext_bytes % SCRATCH_BLOCK_BYTES_U64) as u128;
    let full_sealed: u128 = SCRATCH_BLOCK_BYTES_U64 as u128 + overhead as u128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(full_blocks <= (u64::MAX / SCRATCH_BLOCK_BYTES_U64) as u128);
        assert(full_sealed <= u64::MAX as u128);
        assert(full_blocks * full_sealed <= ((u64::MAX / SCRATCH_BLOCK_BYTES_U64) as u128) * (u64::MAX as u128))
            by (nonlinear_arith)
            requires
                full_blocks <= (u64::MAX / SCRATCH_BLOCK_BYTES_U64) as u128,
                full_sealed <= u64::MAX as u128,
        ;
        assert(full_blocks * full_sealed >= full_blocks * (SCRATCH_BLOCK_BYTES_U64 as u128))
            by (nonlinear_arith)
            requires
                full_sealed >= SCRATCH_BLOCK_BYTES_U64 as u128,
        ;
    }
    let full_bytes: u128 = full_blocks * full_sealed;
    let tail_bytes: u128 = if rem == 0 { 0 } else { rem + overhead as u128 };
    let total: u128 = full_bytes + tail_bytes;
    if total <= u64::MAX as u128 {
        Some(total as u64)
    } else {
        None
    }
}

/// Checks whether adding `delta` sealed bytes to `used` stays within `limit` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) <==> (used as int) + (delta as int) <= (limit as int),
        out matches Some(total) ==> (total as int) == (used as int) + (delta as int),
))]
pub fn quota_admitted(used: u64, delta: u64, limit: u64) -> Option<u64> {
    if used <= limit && delta <= limit - used {
        Some(used + delta)
    } else {
        None
    }
}

/// Additional sealed bytes required when a file's sealed target grows from `already_charged` to `total_sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total_sealed > already_charged ==> out == total_sealed - already_charged,
        total_sealed <= already_charged ==> out == 0,
))]
pub fn growth_delta(total_sealed: u64, already_charged: u64) -> u64 {
    if total_sealed > already_charged {
        total_sealed - already_charged
    } else {
        0
    }
}

/// Whether retiring a scratch temp file releases its quota charge (deleted or already absent).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (close_ok || not_found),
))]
pub fn retire_releases_charge(close_ok: bool, not_found: bool) -> bool {
    close_ok || not_found
}

/// Whether the on-disk scratch file extent matches its charged sealed byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual_bytes == charged_bytes),
))]
pub fn extent_matches(actual_bytes: u64, charged_bytes: u64) -> bool {
    actual_bytes == charged_bytes
}

/// Expected plaintext byte count for a scratch block starting at `block_start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        block_start >= plaintext_len ==> out == 0,
        block_start < plaintext_len ==> (
            out <= block_bytes
            && out <= plaintext_len - block_start
            && (plaintext_len - block_start >= block_bytes ==> out == block_bytes)
            && (plaintext_len - block_start < block_bytes ==> out == plaintext_len - block_start)
        ),
))]
pub fn block_slice_len(plaintext_len: u64, block_start: u64, block_bytes: u64) -> u64 {
    if block_start >= plaintext_len {
        0
    } else {
        let remaining = plaintext_len - block_start;
        if remaining >= block_bytes {
            block_bytes
        } else {
            remaining
        }
    }
}

/// Whether an authenticated opened scratch block has its exact expected plaintext length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (opened_len == expected_plain),
))]
pub fn opened_block_matches(opened_len: u64, expected_plain: u64) -> bool {
    opened_len == expected_plain
}

/// Computes a signed relative seek offset from `base`, rejecting underflow below 0 or overflow above `u64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(target) <==> (0 <= (base as int) + (delta as int) && (base as int) + (delta as int) <= u64::MAX as int),
        out matches Some(target) ==> (target as int) == (base as int) + (delta as int),
))]
pub fn seek_target(base: u64, delta: i64) -> Option<u64> {
    if delta >= 0 {
        let step = delta as u64;
        if step <= u64::MAX - base {
            Some(base + step)
        } else {
            None
        }
    } else {
        let step = (-(delta + 1)) as u64 + 1;
        if step <= base {
            Some(base - step)
        } else {
            None
        }
    }
}

/// Number of plaintext bytes from `available` to append into the current block buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        buffer_len >= block_bytes ==> out == 0,
        buffer_len < block_bytes ==> (
            out <= available
            && out <= block_bytes - buffer_len
            && (available <= block_bytes - buffer_len ==> out == available)
            && (available > block_bytes - buffer_len ==> out == block_bytes - buffer_len)
        ),
))]
pub fn write_chunk_take(available: usize, buffer_len: usize, block_bytes: usize) -> usize {
    if buffer_len >= block_bytes {
        0
    } else {
        let space = block_bytes - buffer_len;
        if available <= space {
            available
        } else {
            space
        }
    }
}

/// Whether a candidate local directory has real directory + file metadata and the exact RTDB owner mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_dir && owner_is_file && mark_matches),
))]
pub fn abandoned_entry_valid(is_dir: bool, owner_is_file: bool, mark_matches: bool) -> bool {
    is_dir && owner_is_file && mark_matches
}

/// Whether an I/O error while inspecting a candidate abandoned directory is skipped rather than propagated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_not_found || is_permission_denied),
))]
pub fn abandoned_error_ignored(is_not_found: bool, is_permission_denied: bool) -> bool {
    is_not_found || is_permission_denied
}

/// Whether an I/O error while removing a scratch directory entry is ignored (already gone).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == is_not_found,
))]
pub fn remove_error_ignored(is_not_found: bool) -> bool {
    is_not_found
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> buffered == capacity,
))]
pub fn flush_due(buffered: usize, capacity: usize) -> bool {
    buffered == capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_owner,
))]
pub fn remove_before_owner(is_owner: bool) -> bool {
    !is_owner
}
