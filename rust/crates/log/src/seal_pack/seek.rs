//! Locate all possible owners of a position from one sparse block.
//! The block contains a known number of packets and records. Every packet
//! holds between one and MAX_APPEND_RECORDS consecutive records.

#![allow(unexpected_cfgs)]

use super::header::{Header, INDEX_STRIDE};
use logkeeper_contract::{BATCH_SEAL_BYTES, Lsn, MAX_APPEND_RECORDS};
use std::ops::Range;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

pub(super) const CAP: u64 = MAX_APPEND_RECORDS as u64;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

pub(super) open spec fn admissible(count: int, span: int, birth: bool) -> bool {
    if count == 0 { span == 0 && !birth } else { known(count, span, 0, birth) }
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == admissible(count as int, span as int, birth),
))]
pub(super) fn fits(count: u32, span: u64, birth: bool) -> bool {
    if count == 0 { return span == 0 && !birth; }
    let n = u64::from(count);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { capacity(); }
    if span < n || span > n * CAP { return false; }
    !birth || span - 1 <= (n - 1) * CAP
}

/// Return the skip and read count relative to the beginning of the
/// selected block. Remaining includes this block and all later packets.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { capacity(); }
    if count > remaining || !fits(count, span, false) || offset >= span {
        return None;
    }
    let right = span - 1 - offset;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { crate::batch_wire::sizes(); }
    let size = BATCH_SEAL_BYTES as u64;
    let len = limit.min((count - first) as usize) as u64;
    let start = base.checked_add(u64::from(first) * size)?;
    Some((start, start.checked_add(len * size)?))
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
impl Header {
    pub(super) open spec fn selected(
        &self, words: Seq<[u8; 4]>, position: Lsn, block: u32, a: u32, b: u32,
    ) -> bool {
        &&& words.len() + 1 == self.sparse().count
        &&& block < self.sparse().count
        &&& a <= position.0 - self.first.0 < b <= self.frames()
        &&& self.sparse().piece(words, 0, block as int) == Some((a, b))
    }

    pub(super) open spec fn plan(
        &self, position: Lsn, max: usize, block: u32, a: u32, b: u32, out: Option<Range<u64>>,
    ) -> bool {
        let start = 256 * block;
        let remaining = self.count - start;
        let n = if remaining < 256 { remaining } else { 256int };
        let span = b - a;
        let offset = position.0 - self.first.0 - a;
        let birth = self.birth && block == 0;
        let base = self.payload_start() + self.opening_bytes + 184 * start;
        &&& out.is_some() == (
            admissible(start, a as int, self.birth && block > 0) &&
            admissible(remaining - n, self.frames() - b, false) &&
            known(n, span, offset, birth))
        &&& out matches Some(r) ==> {
            &&& r.start == base + 184 * earliest(n, span, offset, birth)
            &&& r.end == if max == 0 { r.start as int } else {
                base + 184 * stop(latest(n, span, offset, birth), remaining, max as int)
            }
            &&& base <= r.start <= r.end <= self.size()
        }
    }

    pub(super) open spec fn sought(
        &self, words: Seq<[u8; 4]>, position: Lsn, max: usize, out: Option<Range<u64>>,
    ) -> bool {
        (out.is_some() ||
            (self.first.0 <= position.0 <= self.last.0 && self.sparse().feasible(words))) ==>
        exists|j: u32, a: u32, b: u32| #[trigger] self.selected(words, position, j, a, b)
            && self.plan(position, max, j, a, b, out)
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Header {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            self.bounds(), block < self.sparse().count,
            before <= position.0 - self.first.0 < through <= self.frames(),
        ensures self.plan(position, max, block, before, through, out),
    ))]
    fn block_range(
        &self, position: Lsn, max: usize, block: u32, before: u32, through: u32,
    ) -> Option<Range<u64>> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            self.limits();
            crate::batch_wire::sizes();
            assert(block * 256 < self.count);
        }
        let ordinal = block * INDEX_STRIDE;
        let remaining = self.count - ordinal;
        let count = remaining.min(INDEX_STRIDE);
        let suffix = self.last.0 - self.first.0 + 1 - u64::from(through);
        if !fits(ordinal, u64::from(before), self.birth && block > 0)
            || !fits(remaining - count, suffix, false)
        {
            return None;
        }
        let span = u64::from(through - before);
        let offset = position.0 - self.first.0 - u64::from(before);
        let (skip, len) = select(count, span, offset, remaining, max, self.birth && block == 0)?;
        let (start, end) = extent(self.seals_start(), self.count, ordinal + skip, len as usize)?;
        Some(start..end)
    }

    /// The table only locates a candidate block. Prefix, block and
    /// suffix must all admit the declared number of signed packets.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.bounds(),
        ensures self.sought(words@, position, max, out),
    ))]
    pub(super) fn seek(&self, words: &[[u8; 4]], position: Lsn, max: usize) -> Option<Range<u64>> {
        if position.0 < self.first.0 || position.0 > self.last.0 { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { self.limits(); }
        let target = (position.0 - self.first.0) as u32;
        let (block, a, b) = self.indexed().locate(words, target)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(self.selected(words@, position, block, a, b)); }
        self.block_range(position, max, block, a, b)
    }
}
