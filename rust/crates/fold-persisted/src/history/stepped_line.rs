//! The last `N` changes of a register along one version line, for a register that each change takes one step further.
//!
//! The owner keeps the register at both ends: before the first change kept (the base) and after the last one (the head).
//! A cut between them is the base with the changes that it reaches applied. A cut below [`SteppedLine::since`] has no
//! answer. A new change pushes out the oldest one when the line is full, and the owner applies that one to the base.
//!
//! The Verus area `stepped_line` mounts this file. Its laws say that no readable cut then changes its answer.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::value_line::ValueLine;
#[cfg(verus_keep_ghost)]
use super::value_line::reached;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SteppedLine<C, const N: usize> {
    /// The first cut that the line answers.
    since: Version,
    changes: ValueLine<C>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C, const N: usize> Default for SteppedLine<C, N> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.since() == 0, out.view().len() == 0, out.wf() <==> 0 < N,
    ))]
    fn default() -> Self { Self::new() }
}

/// Where a cut finds the register.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reach {
    /// The line no longer reaches back to the cut.
    Retired,
    /// The cut reaches every change, so the head answers it.
    Head,
    /// The cut reaches this many of the changes, and not all.
    First(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Changes<C> = Seq<(Version, C)>;

/// The register after `changes`, from `base` on.
#[verifier::opaque]
pub open spec fn stepped<S, C>(base: S, changes: Changes<C>, step: spec_fn(S, C) -> S) -> S
    decreases changes.len(),
{
    if changes.len() == 0 { base } else { step(stepped(base, changes.drop_last(), step), changes.last().1) }
}

/// The changes that a cut at `through` reaches.
#[verifier::opaque]
pub open spec fn upto<C>(changes: Changes<C>, through: u64) -> Changes<C>
    decreases changes.len(),
{
    if changes.len() == 0 || changes.last().0.0 <= through { changes } else { upto(changes.drop_last(), through) }
}

pub proof fn reached_are_upto<C>(changes: Changes<C>, through: u64, count: int)
    requires reached(changes, through, count),
    ensures upto(changes, through) == changes.take(count),
    decreases changes.len(),
{
    reveal(upto);
    if changes.len() == 0 {
        assert(changes.take(count) =~= changes);
    } else {
        assert(changes[changes.len() - 1] == changes.last());
        if changes.last().0.0 <= through {
            assert(changes.take(count) =~= changes);
        } else {
            let rest = changes.drop_last();
            assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0.0 <= through <==> i < count) by {
                assert(rest[i] == changes[i]);
            }
            reached_are_upto(rest, through, count);
            assert(rest.take(count) =~= changes.take(count));
        }
    }
}

impl<C, const N: usize> SteppedLine<C, N> {
    pub closed spec fn since(self) -> u64 { self.since.0 }

    pub closed spec fn view(self) -> Changes<C> { self.changes.view() }

    /// At most `N` changes, none before the first cut answered. A line without a change answers every cut.
    pub closed spec fn wf(self) -> bool {
        &&& 0 < N
        &&& self.changes.wf()
        &&& self.changes.view().len() <= N
        &&& self.changes.view().len() == 0 ==> self.since.0 == 0
        &&& forall|i: int| 0 <= i < self.changes.view().len() ==> self.since.0 <= (#[trigger] self.changes.view()[i]).0.0
    }

    /// A change at `at` comes no later than the newest one.
    pub open spec fn joins(self, at: u64) -> bool { self.view().len() > 0 && at <= self.view().last().0.0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C, const N: usize> SteppedLine<C, N> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.since() == 0, out.view().len() == 0, out.wf() <==> 0 < N,
    ))]
    pub fn new() -> Self { Self { since: Version(0), changes: ValueLine::new() } }

    /// A stored line. None where it holds more changes than it may, one before `since`, or a `since` that no change gave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < N, changes.wf(),
        ensures match out {
            Some(line) => line.wf() && line.since() == since.0 && line.view() == changes.view(),
            None => changes.view().len() > N || (changes.view().len() == 0 && since.0 != 0)
                || (changes.view().len() > 0 && changes.view()[0].0.0 < since.0),
        },
    ))]
    pub fn restored(since: Version, changes: ValueLine<C>) -> Option<Self> {
        let count = changes.entries().len();
        if count > N { return None; }
        if count == 0 {
            if since.0 != 0 { return None; }
        } else if changes.entries()[0].0.0 < since.0 {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < changes.view().len() implies since.0 <= (#[trigger] changes.view()[i]).0.0 by {
                if i > 0 { assert(changes.view()[0].0.0 < changes.view()[i].0.0); }
            }
        }
        Some(Self { since, changes })
    }

    /// The first cut that the line answers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.since()))]
    pub fn first_cut(&self) -> Version { self.since }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.view()))]
    pub fn changes(&self) -> &[(Version, C)] { self.changes.entries() }

    /// Where a cut at `through` finds the register.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures match out {
            Reach::Retired => through.0 < self.since(),
            Reach::Head => self.since() <= through.0 && upto(self.view(), through.0) == self.view(),
            Reach::First(count) => self.since() <= through.0 && count < self.view().len()
                && upto(self.view(), through.0) == self.view().take(count as int),
        },
    ))]
    pub fn reach(&self, through: Version) -> Reach {
        if through.0 < self.since.0 { return Reach::Retired; }
        let count = self.changes.reaching(through);
        #[cfg(verus_keep_ghost)]
        proof! { reached_are_upto(self.changes.view(), through.0, count as int); }
        if count == self.changes.entries().len() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.changes.view().take(count as int) =~= self.changes.view()); }
            return Reach::Head;
        }
        Reach::First(count)
    }

    /// The newest change, where one at `at` comes no later and so belongs to it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(newest) => self.joins(at.0) && *newest == self.view().last().1,
        None => !self.joins(at.0),
    }))]
    pub fn joined(&self, at: Version) -> Option<&C> {
        match self.changes.last() {
            Some(newest) => if at.0 <= newest.0.0 { Some(&newest.1) } else { None },
            None => None,
        }
    }

    /// Puts `change` in the place of the newest one, at its version.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).since() == old(self).since(),
            old(self).view().len() == 0 ==> final(self).view() == old(self).view(),
            old(self).view().len() > 0 ==>
                final(self).view() == old(self).view().drop_last().push((old(self).view().last().0, change)),
    ))]
    pub fn restate(&mut self, change: C) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.changes.view(); }
        self.changes.restate_last(change);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < self.changes.view().len()
                implies self.since.0 <= (#[trigger] self.changes.view()[i]).0.0 by {
                assert(self.changes.view()[i].0 == whole[i].0);
            }
        }
    }

    /// Enters a later change, and gives the oldest one where it had to make room. The line then answers from the version
    /// of that one on. A change that comes no later than the newest is not entered ([`Self::joined`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            old(self).joins(at.0) ==>
                out is None && final(self).view() == old(self).view() && final(self).since() == old(self).since(),
            !old(self).joins(at.0) && old(self).view().len() < N ==>
                out is None && final(self).view() == old(self).view().push((at, change))
                    && final(self).since() == old(self).since(),
            !old(self).joins(at.0) && old(self).view().len() >= N ==>
                old(self).view().len() > 0 && out == Some(old(self).view()[0].1)
                    && final(self).view() == old(self).view().skip(1).push((at, change))
                    && final(self).since() == old(self).view()[0].0.0,
    ))]
    pub fn enter(&mut self, at: Version, change: C) -> Option<C> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.changes.view(); }
        if self.joined(at).is_some() { return None; }
        let mut left = None;
        if self.changes.entries().len() >= N {
            if let Some((through, oldest)) = self.changes.forget_first(1) {
                self.since = through;
                left = Some(oldest);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let kept = self.changes.view();
            if kept.len() > 0 { assert(kept.last() == whole.last()); }
        }
        let entered = self.changes.enter(at, change);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entered);
            assert forall|i: int| 0 <= i < self.changes.view().len()
                implies self.since.0 <= (#[trigger] self.changes.view()[i]).0.0 by {
                if whole.len() > 0 {
                    assert(whole[whole.len() - 1] == whole.last());
                    assert(whole[0].0.0 <= whole.last().0.0);
                    if i < self.changes.view().len() - 1 {
                        if whole.len() >= N { assert(self.changes.view()[i] == whole[i + 1]); }
                        else { assert(self.changes.view()[i] == whole[i]); }
                    }
                }
            }
        }
        let _ = entered;
        left
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn default_starts_at_genesis_without_an_invented_change() {
        let line = SteppedLine::<u64, 1>::default();
        assert_eq!(line.first_cut(), Version(0));
        assert!(line.changes().is_empty());
        assert_eq!(line.reach(Version(0)), Reach::Head);
        let empty = SteppedLine::<u64, 0>::default();
        assert_eq!(empty.first_cut(), Version(0));
        assert!(empty.changes().is_empty());
    }

    #[test]
    fn a_full_line_gives_up_its_oldest_change_and_answers_from_there() {
        let mut line = SteppedLine::<u64, 2>::new();
        assert_eq!(line.reach(Version(0)), Reach::Head);
        assert_eq!((line.enter(Version(3), 30), line.enter(Version(5), 50)), (None, None));
        for (cut, reach) in [(2, Reach::First(0)), (3, Reach::First(1)), (4, Reach::First(1)), (5, Reach::Head), (9, Reach::Head)] {
            assert_eq!(line.reach(Version(cut)), reach);
        }
        assert_eq!((line.joined(Version(5)), line.joined(Version(4)), line.joined(Version(6))), (Some(&50), Some(&50), None));
        assert_eq!(line.enter(Version(4), 40), None);
        line.restate(51);
        assert_eq!(line.changes(), [(Version(3), 30), (Version(5), 51)]);
        assert_eq!((line.enter(Version(8), 80), line.first_cut()), (Some(30), Version(3)));
        assert_eq!((line.reach(Version(2)), line.reach(Version(3))), (Reach::Retired, Reach::First(0)));
    }

    #[test]
    fn a_stored_line_that_no_step_gives_is_refused() {
        let changes = |versions: &[u64]| {
            let mut line = ValueLine::new();
            for at in versions { assert!(line.enter(Version(*at), ())); }
            line
        };
        let restored = |since, versions: &[u64]| SteppedLine::<(), 2>::restored(Version(since), changes(versions));
        assert!(restored(0, &[]).is_some() && restored(4, &[4, 6]).is_some());
        assert!(restored(4, &[]).is_none(), "only a change moves the first cut");
        assert!(restored(5, &[4, 6]).is_none());
        assert!(restored(0, &[1, 2, 3]).is_none());
    }
}
