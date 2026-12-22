//! Locate all possible owners of a position from one sparse block.
//! The block contains a known number of packets and records. Every packet
//! holds between one and MAX_APPEND_RECORDS consecutive records.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{BATCH_SEAL_BYTES, MAX_APPEND_RECORDS};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const CAP: u64 = MAX_APPEND_RECORDS as u64;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) proof fn capacity()
    ensures CAP == 4096,
{
    crate::append_claim::plain_batch_fits();
}

pub(super) open spec fn shape(count: int, span: int, offset: int) -> bool {
    0 < count <= span <= count * CAP && 0 <= offset < span
}

pub(super) open spec fn known(count: int, span: int, offset: int, birth: bool) -> bool {
    shape(count, span, offset) && (birth ==> span - 1 <= (count - 1) * CAP)
}

pub(super) open spec fn low(count: int, span: int, offset: int) -> int {
    let full = offset / (CAP as int);
    let spare = count - 1 - (span - 1 - offset);
    if full >= spare { full } else { spare }
}

pub(super) open spec fn high(count: int, span: int, offset: int) -> int {
    let full = (span - 1 - offset) / (CAP as int);
    let spare = count - 1 - full;
    if offset <= spare { offset } else { spare }
}

pub(super) open spec fn stop(high: int, remaining: int, limit: int) -> int {
    if high + limit <= remaining { high + limit } else { remaining }
}

pub(super) open spec fn earliest(count: int, span: int, offset: int, birth: bool) -> int {
    if !birth { low(count, span, offset) }
    else if offset == 0 { 0 }
    else { 1 + low(count - 1, span - 1, offset - 1) }
}

pub(super) open spec fn latest(count: int, span: int, offset: int, birth: bool) -> int {
    if !birth { high(count, span, offset) }
    else if offset == 0 { 0 }
    else { 1 + high(count - 1, span - 1, offset - 1) }
}

pub(super) proof fn bounds(count: int, span: int, offset: int)
    requires shape(count, span, offset),
    ensures 0 <= low(count, span, offset) <= high(count, span, offset) < count,
{
    capacity();
    let right = span - 1 - offset;
    assert(offset / (CAP as int) + right / (CAP as int) < count);
}
}

/// A prefix or suffix outside the selected block must itself be
/// realizable. Only a zero-length interval can hold zero packets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 0 { span == 0 && !birth }
        else { known(count as int, span as int, 0, birth) },
))]
pub(super) fn fits(count: u32, span: u64, birth: bool) -> bool {
    if count == 0 { return span == 0 && !birth; }
    let n = u64::from(count);
    #[cfg(verus_keep_ghost)]
    proof! { capacity(); }
    if span < n || span > n * CAP { return false; }
    !birth || span - 1 <= (n - 1) * CAP
}

/// Return the skip and read count relative to the beginning of the
/// selected block. Remaining includes this block and all later packets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (count <= remaining && shape(count as int, span as int, offset as int)),
        out matches Some((skip, len)) ==> {
            let first = low(count as int, span as int, offset as int);
            let last = high(count as int, span as int, offset as int);
            &&& skip == first < count
            &&& skip + len <= remaining
            &&& (len == 0) == (limit == 0)
            &&& limit > 0 ==> skip + len == stop(last, remaining as int, limit as int)
        },
))]
pub(super) fn needed(count: u32, span: u64, offset: u64, remaining: u32, limit: usize) -> Option<(u32, u32)> {
    let n = u64::from(count);
    #[cfg(verus_keep_ghost)]
    proof! { capacity(); }
    if count > remaining || !fits(count, span, false) || offset >= span {
        return None;
    }
    let right = span - 1 - offset;
    #[cfg(verus_keep_ghost)]
    proof! { bounds(count as int, span as int, offset as int); }
    let first = (offset / CAP).max((n - 1).saturating_sub(right)) as u32;
    let last = offset.min(n - 1 - right / CAP) as u32;
    let len = if limit == 0 { 0 }
        else if limit >= (remaining - last) as usize { remaining - first }
        else { last - first + limit as u32 };
    Some((first, len))
}

/// A birth occupies a singleton packet. Its position determines a
/// second boundary even when the sparse index has no stored entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (count <= remaining && known(count as int, span as int, offset as int, birth)),
        out matches Some((skip, len)) ==> {
            let first = earliest(count as int, span as int, offset as int, birth);
            let last = latest(count as int, span as int, offset as int, birth);
            &&& skip == first < count
            &&& skip + len <= remaining
            &&& (len == 0) == (limit == 0)
            &&& limit > 0 ==> skip + len == stop(last, remaining as int, limit as int)
        },
))]
pub(super) fn select(
    count: u32, span: u64, offset: u64, remaining: u32, limit: usize, birth: bool,
) -> Option<(u32, u32)> {
    if !birth { return needed(count, span, offset, remaining, limit); }
    if count > remaining || !fits(count, span, true) || offset >= span {
        return None;
    }
    if offset == 0 {
        return Some((0, limit.min(remaining as usize) as u32));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        capacity();
        assert(span - 1 <= (count - 1) * 4096);
        assert(shape(count - 1, span - 1, offset - 1));
    }
    let (skip, len) = needed(count - 1, span - 1, offset - 1, remaining - 1, limit)?;
    Some((skip + 1, len))
}

/// Absolute byte interval for an ordinal window in the fixed-width seal
/// array. The same calculation gives the end of the pack when writing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let next = stop(first as int, count as int, limit as int);
        &&& out.is_some() == (first < count && base + next * BATCH_SEAL_BYTES <= u64::MAX)
        &&& out matches Some((start, end)) ==> {
            &&& start == base + first * BATCH_SEAL_BYTES
            &&& end == base + next * BATCH_SEAL_BYTES
            &&& end - start == (next - first) * 184
        }
    }),
))]
pub(super) fn extent(base: u64, count: u32, first: u32, limit: usize) -> Option<(u64, u64)> {
    if first >= count { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { crate::batch_wire::sizes(); }
    let size = BATCH_SEAL_BYTES as u64;
    let len = limit.min((count - first) as usize) as u64;
    let start = base.checked_add(u64::from(first) * size)?;
    Some((start, start.checked_add(len * size)?))
}
