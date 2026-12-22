//! Both the sparse packet index and the opening offsets describe a
//! partition of [0, total]. The header already supplies both endpoints.
//! Only the count - 1 interior cuts occupy bytes in the pack.

#![allow(unexpected_cfgs)]

use logkeeper_law::big_endian::{bytes32, read32};
#[cfg(verus_keep_ghost)]
use {logkeeper_law::big_endian, vstd::prelude::*};

#[derive(Clone, Copy)]
pub(super) struct Cuts {
    pub(super) count: u32,
    pub(super) total: u32,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Cuts {
    pub(super) open spec fn required(self, from: int, to: int, i: int) -> bool {
        0 < i < self.count && from <= i <= to + 1
    }

    // Every piece is nonempty. An interior cut must leave room for
    // all pieces on either side, even on a partial read.
    pub(super) open spec fn possible(self, i: int, n: int) -> bool {
        &&& 0 <= i <= self.count
        &&& i <= n && n + (self.count - i) <= self.total
        &&& i == 0 ==> n == 0
        &&& i == self.count ==> n == self.total
    }

    pub(super) open spec fn position(self, words: Seq<[u8; 4]>, first: int, i: int) -> Option<u32> {
        let j = i - 1 - first;
        if i < 0 || i > self.count || self.total < self.count { None }
        else if i == 0 { Some(0) }
        else if i == self.count { Some(self.total) }
        else if 0 <= j < words.len() {
            let at = big_endian::value32(words[j]@);
            if self.possible(i, at as int) { Some(at) } else { None }
        } else { None }
    }

    pub(super) open spec fn feasible(self, words: Seq<[u8; 4]>) -> bool {
        &&& self.total >= self.count > 0
        &&& words.len() + 1 == self.count
        &&& forall|j: int| 0 <= j < words.len() ==>
            self.possible(j + 1, big_endian::value32(#[trigger] words[j]@) as int)
    }

    pub(super) open spec fn piece(self, words: Seq<[u8; 4]>, first: int, i: int) -> Option<(u32, u32)> {
        if i < 0 || i >= self.count { None }
        else {
            match (self.position(words, first, i), self.position(words, first, i + 1)) {
                (Some(a), Some(b)) if a < b => Some((a, b)),
                _ => None,
            }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cuts {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.count > 0 { (self.count - 1) * 4 } else { 0int },
    ))]
    pub(super) fn bytes(&self) -> u64 {
        u64::from(self.count.saturating_sub(1)) * 4
    }

    /// The half-open range of stored word ordinals needed for the
    /// inclusive interval of piece numbers [from, to].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (from <= to < self.count),
        out matches Some((a, b)) ==> {
            &&& a == if from == 0 { 0int } else { from - 1 }
            &&& b == if to + 1 == self.count { to as int } else { to + 1 }
            &&& 0 <= a <= b < self.count
            &&& (b == a) == (self.count == 1)
            &&& forall|i: int| #[trigger] self.required(from as int, to as int, i)
                == (a <= i - 1 < b)
        },
    ))]
    pub(super) fn span(&self, from: u32, to: u32) -> Option<(u32, u32)> {
        if from > to || to >= self.count { return None; }
        Some((from.saturating_sub(1), (to + 1).min(self.count - 1)))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.position(words@, first as int, i as int)
    ))]
    fn cut(&self, words: &[[u8; 4]], first: u32, i: u32) -> Option<u32> {
        if i > self.count || self.total < self.count { return None; }
        if i == 0 { return Some(0); }
        if i == self.count { return Some(self.total); }
        let j = (i - 1).checked_sub(first)? as usize;
        if j >= words.len() { return None; }
        let value = read32(&words[j]);
        if value < i || value > self.total - (self.count - i) { return None; }
        Some(value)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.piece(words@, first as int, i as int),
        out matches Some((a, b)) ==> a < b <= self.total,
    ))]
    pub(super) fn interval(&self, words: &[[u8; 4]], first: u32, i: u32) -> Option<(u32, u32)> {
        if i >= self.count { return None; }
        let a = self.cut(words, first, i)?;
        let b = self.cut(words, first, i + 1)?;
        if a >= b { return None; }
        Some((a, b))
    }

    /// Find a block containing a zero-based record ordinal. The sparse
    /// table only directs the read. The signed packets must still prove
    /// coverage of the requested position before admission.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.feasible(words@) && target < self.total ==> out.is_some(),
        out matches Some((block, a, b)) ==> {
            &&& words@.len() + 1 == self.count
            &&& block < self.count
            &&& a <= target < b <= self.total
            &&& self.piece(words@, 0, block as int) == Some((a, b))
        },
    ))]
    pub(super) fn locate(&self, words: &[[u8; 4]], target: u32) -> Option<(u32, u32, u32)> {
        if self.count == 0 || target >= self.total || words.len() != (self.count - 1) as usize {
            return None;
        }
        let mut lo = 0;
        let mut hi = words.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                lo <= hi <= words@.len(),
                words@.len() + 1 == self.count,
                target < self.total,
                lo > 0 ==> big_endian::value32(words@[lo - 1]@) <= target,
                hi < words@.len() ==> target < big_endian::value32(words@[hi as int]@),
            decreases hi - lo,
        ))]
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if read32(&words[mid]) <= target { lo = mid + 1; }
            else { hi = mid; }
        }
        let block = lo as u32;
        let (a, b) = self.interval(words, 0, block)?;
        Some((block, a, b))
    }

    /// An end for piece i - 1. Check but never serialize the final end.
    #[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures
        ok == (i > 0 && self.possible(i as int, end as int)),
        final(out)@ == if ok && i < self.count { old(out)@ + big_endian::word32(end) } else { old(out)@ },
    ))]
    pub(super) fn append(&self, out: &mut Vec<u8>, i: u32, end: u32) -> bool {
        if i == 0 || i > self.count || self.total < self.count { return false; }
        if i == self.count { return end == self.total; }
        if end < i || end > self.total - (self.count - i) { return false; }
        out.extend_from_slice(&bytes32(end));
        true
    }
}
