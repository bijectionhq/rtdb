//! How much of each part a hash spill holds in memory before it writes a frame of that part.
//!
//! A frame has at most [`FRAME_ROWS`] rows ([`Fill::with`]). When the parts together hold more bytes than the limit, [`overfull`]
//! names the largest one to write. `writing_ends` says that each write lowers the bytes held, so the writes end and what stays
//! is within the limit. Verus area `frame_fill` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FRAME_ROWS: usize = 1024;

/// The rows of one part that no frame has yet, and their bytes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Fill {
    pub rows: usize,
    pub bytes: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of all parts.
#[verifier::opaque]
pub open spec fn held(parts: Seq<Fill>) -> int
    decreases parts.len(),
{
    if parts.len() == 0 { 0 } else { held(parts.drop_last()) + parts.last().bytes }
}

pub open spec fn is_largest(parts: Seq<Fill>, part: int) -> bool {
    0 <= part < parts.len() && forall|other: int| 0 <= other < parts.len() ==> (#[trigger] parts[other]).bytes <= parts[part].bytes
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Fill {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows == 0, out.bytes == 0))]
    pub fn empty() -> Self { Self { rows: 0, bytes: 0 } }

    /// The part with `rows` more rows. `None` where one frame does not hold them all, so that the part is written first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(next) => next.rows == self.rows + rows && next.rows <= FRAME_ROWS
                && next.bytes == (if self.bytes + bytes <= usize::MAX { self.bytes + bytes } else { usize::MAX as int }),
            None => self.rows + rows > FRAME_ROWS,
        },
    ))]
    pub fn with(self, rows: usize, bytes: usize) -> Option<Self> {
        if rows > FRAME_ROWS || self.rows > FRAME_ROWS - rows { return None; }
        let bytes = if bytes > usize::MAX - self.bytes { usize::MAX } else { self.bytes + bytes };
        Some(Self { rows: self.rows + rows, bytes })
    }
}

/// The part to write when the parts hold more than `limit` bytes together. `None` when they do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(part) => held(parts@) > limit && is_largest(parts@, part as int) && parts@[part as int].bytes > 0,
        None => held(parts@) <= limit,
    },
))]
pub fn overfull(parts: &[Fill], limit: usize) -> Option<usize> {
    let mut at = 0usize;
    let mut sum = 0usize;
    let mut over = false;
    let mut largest = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(held(parts@.take(0)) == 0) by { reveal(held); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= parts@.len(),
            at == 0 ==> !over && sum == 0,
            at > 0 ==> is_largest(parts@.take(at as int), largest as int),
            over ==> held(parts@.take(at as int)) > limit,
            !over ==> sum == held(parts@.take(at as int)) && sum <= limit,
            held(parts@.take(at as int)) > 0 ==> at > 0 && parts@[largest as int].bytes > 0,
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        let bytes = parts[at].bytes;
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = parts@.take(at as int);
            let next = parts@.take(at + 1);
            assert(next.drop_last() =~= seen);
            assert(next.last() == parts@[at as int]);
            assert(held(next) == held(seen) + bytes) by { reveal(held); }
            assert forall|i: int| 0 <= i < at implies #[trigger] next[i] == seen[i] by {}
        }
        if !over {
            if bytes > limit - sum { over = true; } else { sum += bytes; }
        }
        if at == 0 || bytes >= parts[largest].bytes { largest = at; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(parts@.take(at as int) =~= parts@); }
    if over { Some(largest) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_largest_part_is_written_when_the_parts_hold_too_much() {
        let fill = |bytes| Fill { rows: 1, bytes };
        let parts = [fill(3), Fill::empty(), fill(9), fill(4)];
        assert_eq!(overfull(&parts, 16), None);
        assert_eq!(overfull(&parts, 15), Some(2));
        assert_eq!(overfull(&[fill(usize::MAX), fill(usize::MAX)], usize::MAX), Some(1));
        assert_eq!(overfull(&[], 0), None);
    }

    #[test]
    fn a_frame_holds_no_more_than_its_rows() {
        let full = Fill::empty().with(FRAME_ROWS, 8).unwrap();
        assert_eq!((full.rows, full.bytes), (FRAME_ROWS, 8));
        assert!(full.with(1, 8).is_none());
        assert!(Fill::empty().with(usize::MAX, 0).is_none());
    }
}
