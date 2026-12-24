//! The positions among which a version is still looked for. Versions grow with the positions of one log, so each frame that is
//! read rules out one side.
//!
//! `verification/verus/version_search` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The positions among which a version is still looked for.
#[derive(Clone, Copy)]
pub(crate) struct Window { low: u64, high: u64 }

#[cfg(verus_keep_ghost)]
verus! {
impl Window {
    pub(crate) closed spec fn holds(self, at: int) -> bool { self.low <= at <= self.high }

    pub(crate) closed spec fn size(self) -> nat { if self.high < self.low { 0 } else { (self.high - self.low + 1) as nat } }

    pub(crate) closed spec fn wf(self) -> bool { self.low >= 1 }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Window {
    /// None from position 0, which no log has.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> first == 0,
            out matches Some(all) ==> all.wf() && forall|at: int| #[trigger] all.holds(at) <==> first <= at <= last,
    ))]
    pub(crate) fn new(first: u64, last: u64) -> Option<Self> {
        if first == 0 { None } else { Some(Self { low: first, high: last }) }
    }

    /// The position to read next, or none once every one is judged.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(at) ==> self.holds(at as int),
            out is None ==> forall|at: int| !#[trigger] self.holds(at),
    ))]
    pub(crate) fn middle(self) -> Option<u64> {
        if self.low > self.high { None } else { Some(self.low + (self.high - self.low) / 2) }
    }

    /// The version lies above `at`, or `at` is released, which only older positions are. None after the last number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(), self.holds(at as int),
        ensures
            out is None <==> at == u64::MAX,
            out matches Some(rest) ==> rest.wf() && rest.size() < self.size()
                && forall|other: int| #[trigger] rest.holds(other) <==> self.holds(other) && other > at,
    ))]
    pub(crate) fn above(self, at: u64) -> Option<Self> {
        if at == u64::MAX { None } else { Some(Self { low: at + 1, high: self.high }) }
    }

    /// The version lies below `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(), self.holds(at as int),
        ensures
            out.wf() && out.size() < self.size(),
            forall|other: int| #[trigger] out.holds(other) <==> self.holds(other) && other < at,
    ))]
    pub(crate) fn below(self, at: u64) -> Self { Self { low: self.low, high: at.saturating_sub(1) } }
}
