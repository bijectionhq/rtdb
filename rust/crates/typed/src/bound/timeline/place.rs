//! The digits of an instant, and the ranges of instants that share the first of them.
//!
//! `verification/verus/timeline_tree` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::scan::At;

/// The digits of an instant: one of four bits, then ten of six.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DEPTHS: u8 = 11;

/// The range of instants that share the digits before `depth`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Place {
    pub depth: u8,
    pub first: At,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bits that a range at `depth` leaves free.
pub open spec fn free(depth: int) -> u64 {
    if depth <= 0 { u64::MAX } else if depth <= 10 { u64::MAX >> ((6 * depth - 2) as u64) } else { 0 }
}

/// The digits of `at` before `depth`.
pub open spec fn prefix(at: u64, depth: int) -> u64 { at & !free(depth) }

/// The digit of `at` at `depth`.
pub open spec fn digit(at: u64, depth: int) -> u64 {
    if depth <= 0 { (at >> 60u64) & 0xF } else { (at >> ((60 - 6 * depth) as u64)) & 0x3F }
}

impl Place {
    pub open spec fn proper(self) -> bool { self.depth <= DEPTHS && prefix(self.first.0, self.depth as int) == self.first.0 }

    pub open spec fn key(self) -> int { self.depth * 0x1_0000_0000_0000_0000 + self.first.0 }

    /// Whether this range lies in the range of `at` at `depth`.
    pub open spec fn below(self, depth: int, at: u64) -> bool {
        self.depth >= depth && prefix(self.first.0, depth) == prefix(at, depth)
    }
}

/// Two instants that agree before `depth` agree before the next digit exactly if they have the same digit, and otherwise
/// the digit orders them.
pub(super) proof fn next_digit(a: u64, b: u64, depth: int)
    requires 0 <= depth < DEPTHS, prefix(a, depth) == prefix(b, depth),
    ensures
        prefix(a, depth + 1) == prefix(b, depth + 1) <==> digit(a, depth) == digit(b, depth),
        digit(a, depth) < digit(b, depth) ==> a < b,
{
    if depth == 0 {
        assert(((a & !(0xffff_ffff_ffff_ffffu64 >> 4u64)) == (b & !(0xffff_ffff_ffff_ffffu64 >> 4u64)))
            <==> (((a >> 60u64) & 0xF) == ((b >> 60u64) & 0xF))) by (bit_vector);
        assert(((a >> 60u64) & 0xF) < ((b >> 60u64) & 0xF) ==> a < b) by (bit_vector);
    } else if depth < 10 {
        let r = (6 * depth - 2) as u64;
        let q = (6 * (depth + 1) - 2) as u64;
        let l = (60 - 6 * depth) as u64;
        assert(((a & !(0xffff_ffff_ffff_ffffu64 >> q)) == (b & !(0xffff_ffff_ffff_ffffu64 >> q)))
            <==> (((a >> l) & 0x3F) == ((b >> l) & 0x3F))) by (bit_vector)
            requires
                4u64 <= r <= 52u64, q == r + 6, l == 58 - r,
                (a & !(0xffff_ffff_ffff_ffffu64 >> r)) == (b & !(0xffff_ffff_ffff_ffffu64 >> r));
        assert(((a >> l) & 0x3F) < ((b >> l) & 0x3F) ==> a < b) by (bit_vector)
            requires
                4u64 <= r <= 52u64, l == 58 - r,
                (a & !(0xffff_ffff_ffff_ffffu64 >> r)) == (b & !(0xffff_ffff_ffff_ffffu64 >> r));
    } else {
        assert(((a & !0u64) == (b & !0u64)) <==> (((a >> 0u64) & 0x3F) == ((b >> 0u64) & 0x3F))) by (bit_vector)
            requires (a & !(0xffff_ffff_ffff_ffffu64 >> 58u64)) == (b & !(0xffff_ffff_ffff_ffffu64 >> 58u64));
        assert(((a >> 0u64) & 0x3F) < ((b >> 0u64) & 0x3F) ==> a < b) by (bit_vector)
            requires (a & !(0xffff_ffff_ffff_ffffu64 >> 58u64)) == (b & !(0xffff_ffff_ffff_ffffu64 >> 58u64));
    }
}

proof fn one_digit_less(a: u64, b: u64, depth: int)
    requires 0 <= depth < DEPTHS, prefix(a, depth + 1) == prefix(b, depth + 1),
    ensures prefix(a, depth) == prefix(b, depth),
{
    if depth == 0 {
        assert((a & !0xffff_ffff_ffff_ffffu64) == (b & !0xffff_ffff_ffff_ffffu64)) by (bit_vector);
    } else if depth < 10 {
        let r = (6 * depth - 2) as u64;
        let q = (6 * (depth + 1) - 2) as u64;
        assert((a & !(0xffff_ffff_ffff_ffffu64 >> r)) == (b & !(0xffff_ffff_ffff_ffffu64 >> r))) by (bit_vector)
            requires
                4u64 <= r <= 52u64, q == r + 6,
                (a & !(0xffff_ffff_ffff_ffffu64 >> q)) == (b & !(0xffff_ffff_ffff_ffffu64 >> q));
    } else {
        assert((a & !(0xffff_ffff_ffff_ffffu64 >> 58u64)) == (b & !(0xffff_ffff_ffff_ffffu64 >> 58u64))) by (bit_vector)
            requires (a & !0u64) == (b & !0u64);
    }
}

/// Instants that agree before a digit agree before every earlier one.
pub(super) proof fn agree_before(a: u64, b: u64, depth: int, deeper: int)
    requires 0 <= depth <= deeper <= DEPTHS, prefix(a, deeper) == prefix(b, deeper),
    ensures prefix(a, depth) == prefix(b, depth),
    decreases deeper - depth,
{
    if depth < deeper {
        one_digit_less(a, b, deeper - 1);
        agree_before(a, b, depth, deeper - 1);
    }
}

/// The first instant of a range has the digits of every instant in it, and a range has no gap.
pub(super) proof fn range_of(at: u64, depth: int)
    requires 0 <= depth <= DEPTHS,
    ensures
        prefix(prefix(at, depth), depth) == prefix(at, depth),
        prefix(at, depth) <= at <= (prefix(at, depth) | free(depth)),
        depth == DEPTHS ==> prefix(at, depth) == at,
        depth == 0 ==> prefix(at, depth) == 0,
        forall|other: u64| #[trigger] prefix(other, depth) == prefix(at, depth)
            <==> prefix(at, depth) <= other <= (prefix(at, depth) | free(depth)),
{
    if depth == 0 {
        assert((at & !0xffff_ffff_ffff_ffffu64) == 0 && (0u64 & !0xffff_ffff_ffff_ffffu64) == 0
            && (0u64 | 0xffff_ffff_ffff_ffffu64) == 0xffff_ffff_ffff_ffffu64) by (bit_vector);
        assert forall|other: u64| #[trigger] prefix(other, depth) == prefix(at, depth)
            <==> prefix(at, depth) <= other <= (prefix(at, depth) | free(depth)) by {
            assert((other & !0xffff_ffff_ffff_ffffu64) == 0) by (bit_vector);
        }
    } else if depth <= 10 {
        let r = (6 * depth - 2) as u64;
        let f = u64::MAX >> r;
        assert(((at & !f) & !f) == (at & !f) && (at & !f) <= at && at <= ((at & !f) | f)) by (bit_vector);
        assert forall|other: u64| #[trigger] prefix(other, depth) == prefix(at, depth)
            <==> prefix(at, depth) <= other <= (prefix(at, depth) | free(depth)) by {
            assert(((other & !f) == (at & !f)) <==> ((at & !f) <= other && other <= ((at & !f) | f))) by (bit_vector)
                requires 4u64 <= r <= 58u64, f == 0xffff_ffff_ffff_ffffu64 >> r;
        }
    } else {
        assert((at & !0u64) == at && (at | 0u64) == at) by (bit_vector);
        assert forall|other: u64| #[trigger] prefix(other, depth) == prefix(at, depth)
            <==> prefix(at, depth) <= other <= (prefix(at, depth) | free(depth)) by {
            assert((other & !0u64) == other) by (bit_vector);
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl At {
    /// The digit at `depth`, below [`DEPTHS`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires depth < DEPTHS, ensures out == digit(self.0, depth as int)))]
    pub(super) fn digit(self, depth: u8) -> u64 {
        if depth == 0 { (self.0 >> 60u64) & 0xF } else { (self.0 >> (60 - 6 * depth as u64)) & 0x3F }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Place {
    pub const ROOT: Self = Self { depth: 0, first: At(0) };

    /// The bits of an instant the range leaves free.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == free(depth as int)))]
    fn free(depth: u8) -> u64 {
        if depth == 0 { u64::MAX } else if depth <= 10 { u64::MAX >> (6 * depth as u64 - 2) } else { 0 }
    }

    /// The range at `depth` that holds `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires depth <= DEPTHS,
        ensures out.proper(), out.depth == depth, out.first.0 == prefix(at.0, depth as int),
    ))]
    pub(super) fn of(depth: u8, at: At) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { range_of(at.0, depth as int); }
        Self { depth, first: At(at.0 & !Self::free(depth)) }
    }

    /// The range at the first digit two different instants disagree in.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires a.0 != b.0,
        ensures
            out.proper(), out.depth < DEPTHS, digit(a.0, out.depth as int) != digit(b.0, out.depth as int),
            out.first.0 == prefix(a.0, out.depth as int), out.first.0 == prefix(b.0, out.depth as int),
    ))]
    pub(super) fn meet(a: At, b: At) -> Self {
        let mut depth = 0u8;
        #[cfg(verus_keep_ghost)]
        proof! {
            range_of(a.0, 0);
            range_of(b.0, 0);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant depth < DEPTHS, prefix(a.0, depth as int) == prefix(b.0, depth as int), a.0 != b.0,
            decreases DEPTHS - depth,
        ))]
        while a.digit(depth) == b.digit(depth) {
            #[cfg(verus_keep_ghost)]
            proof! {
                next_digit(a.0, b.0, depth as int);
                range_of(a.0, DEPTHS as int);
                range_of(b.0, DEPTHS as int);
            }
            depth += 1;
        }
        Self::of(depth, a)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.proper(),
        ensures
            self.first.0 <= out.0,
            forall|at: u64| #[trigger] prefix(at, self.depth as int) == self.first.0 <==> self.first.0 <= at <= out.0,
    ))]
    pub(super) fn last(self) -> At {
        #[cfg(verus_keep_ghost)]
        proof! { range_of(self.first.0, self.depth as int); }
        At(self.first.0 | Self::free(self.depth))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.proper(),
        ensures out == (prefix(at.0, self.depth as int) == self.first.0),
    ))]
    pub(super) fn contains(self, at: At) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { range_of(self.first.0, self.depth as int); }
        self.first.0 <= at.0 && at.0 <= self.last().0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.depth == 0 && self.first.0 == 0)))]
    pub(super) fn is_root(self) -> bool { self.depth == 0 && self.first.0 == 0 }

    /// The range that a stored child names, `None` where `first` is not its first instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (Place { depth, first }).proper(), out matches Some(place) ==> place == (Place { depth, first }),
    ))]
    pub(super) fn stored(depth: u8, first: At) -> Option<Self> {
        if depth <= DEPTHS && Self::of(depth, first).first.0 == first.0 { Some(Self { depth, first }) } else { None }
    }

    /// The place as one number, in the order of depth and then of time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.key()))]
    pub(super) fn to_key(self) -> u128 { self.depth as u128 * 0x1_0000_0000_0000_0000 + self.first.0 as u128 }

    /// The place whose [`Self::to_key`] is `key`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures key < 256 * 0x1_0000_0000_0000_0000 ==> out.key() == key))]
    pub(super) fn from_key(key: u128) -> Self {
        Self { depth: (key / 0x1_0000_0000_0000_0000) as u8, first: At((key % 0x1_0000_0000_0000_0000) as u64) }
    }
}
