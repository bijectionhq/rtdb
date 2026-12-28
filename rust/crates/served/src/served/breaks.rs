//! Whether the served log works. A break begins with an open or an append and ends only with one that succeeds.
//!
//! `verification/verus/served_break` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An open or an append of the served log that began and has not succeeded.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Break<C> {
    /// The number advances with each new break until it reaches `u64::MAX`.
    pub number: u64,
    /// The code of the last refusal, `None` where nothing was answered yet.
    pub code: Option<C>,
}

#[derive(Clone, Copy)]
pub(super) struct Breaks<C> {
    begun: u64,
    now: Option<Break<C>>,
    /// An open or an append succeeded once.
    worked: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<C> Breaks<C> {
    pub(super) closed spec fn begun(self) -> int { self.begun as int }

    pub(super) closed spec fn standing(self) -> Option<Break<C>> { self.now }

    pub(super) closed spec fn has_worked(self) -> bool { self.worked }

    /// The break that stands is the last one that began.
    pub(super) closed spec fn wf(self) -> bool { self.now matches Some(now) ==> now.number == self.begun }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C: Copy> Breaks<C> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.wf(), out.standing() is None, !out.has_worked(), out.begun() == 0,
    ))]
    pub(super) const fn new() -> Self { Self { begun: 0, now: None, worked: false } }

    /// An open or an append begins. One that follows a break belongs to it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out.wf(),
            out.has_worked() == self.has_worked(),
            self.standing() is Some ==> out.standing() == self.standing() && out.begun() == self.begun(),
            self.standing() is None ==> (out.standing() matches Some(now) && now.code is None && now.number == out.begun())
                && out.begun() == if self.begun() < u64::MAX { self.begun() + 1 } else { u64::MAX as int },
    ))]
    pub(super) fn begin(self) -> Self {
        if self.now.is_some() { return self; }
        let begun = self.begun.saturating_add(1);
        Self { begun, now: Some(Break { number: begun, code: None }), worked: self.worked }
    }

    /// It succeeded.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.wf(), out.standing() is None, out.has_worked(), out.begun() == self.begun(),
    ))]
    pub(super) fn succeeded(self) -> Self { Self { begun: self.begun, now: None, worked: true } }

    /// It was refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out.wf(), out.begun() == self.begun(), out.has_worked() == self.has_worked(),
            self.standing() is None <==> out.standing() is None,
            out.standing() matches Some(now) ==> now.code == Some(code) && self.standing() == Some(Break { number: now.number, code: self.standing()->0.code }),
    ))]
    pub(super) fn refused(self, code: C) -> Self {
        let now = match self.now {
            Some(standing) => Some(Break { number: standing.number, code: Some(code) }),
            None => None,
        };
        Self { begun: self.begun, now, worked: self.worked }
    }

    /// The break that stands. One that an attempt in flight has only begun counts too: a keeper that never answers gives no
    /// refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.standing()))]
    pub(super) fn now(self) -> Option<Break<C>> { self.now }

    /// Whether the log took an open or an append, and refused none since. One in flight says nothing against it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.has_worked() && !(self.standing() matches Some(now) && now.code is Some)),
    ))]
    pub(super) fn works(self) -> bool {
        self.worked && match self.now {
            Some(standing) => standing.code.is_none(),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Breaks;

    #[test]
    fn a_new_break_at_the_counter_limit_keeps_the_number_and_clears_the_refusal() {
        let log = Breaks { begun: u64::MAX - 1, now: None, worked: true };
        let refused = log.begin().refused(1u8);
        assert_eq!(refused.now().unwrap().number, u64::MAX);
        let next = refused.succeeded().begin();
        let standing = next.now().unwrap();
        assert_eq!(standing.number, u64::MAX);
        assert_eq!(standing.code, None);
        assert!(next.works());
    }
}
