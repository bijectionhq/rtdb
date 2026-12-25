//! A setting that is always in force along a version line, and the time at which each value was set.
//!
//! A cut reads the newest value set at or below its position, and the oldest one kept before that. A value leaves once its
//! successor was set strictly before the read floor. Two positions can have one time, so a successor set at the floor
//! itself keeps the value: a cut at the floor can lie below the successor.
//!
//! The Verus area `declared_line` mounts this file. Its law `a_readable_cut_keeps_its_value` is that of
//! `RTDB.Erase.DeclarationHistory`.

#![allow(unexpected_cfgs)]

use rtdb_value::{coord::Version, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub use super::value_line::PastCut;
use super::value_line::ValueLine;
#[cfg(verus_keep_ghost)]
use super::value_line::{entered, standing};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Declared<T> {
    pub at: Version,
    pub time: Timestamp,
    pub value: T,
}

/// The oldest value kept and the later ones by strictly rising version.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DeclaredLine<T> {
    oldest: Declared<T>,
    later: ValueLine<(Timestamp, T)>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Later<T> = Seq<(Version, (Timestamp, T))>;

/// The first `count` of the later values were set before `floor`, and the next one was not.
pub open spec fn passed<T>(later: Later<T>, floor: i64, count: int) -> bool {
    &&& 0 <= count <= later.len()
    &&& forall|i: int| 0 <= i < count ==> (#[trigger] later[i]).1.0.0 < floor
    &&& count < later.len() ==> floor <= later[count].1.0.0
}

pub open spec fn in_force<T>(oldest: T, later: Later<T>, through: u64) -> T {
    match standing(later, through) {
        Some(entry) => entry.1.1,
        None => oldest,
    }
}

impl<T> DeclaredLine<T> {
    pub closed spec fn oldest(&self) -> Declared<T> { self.oldest }

    pub closed spec fn later(&self) -> Later<T> { self.later.view() }

    pub closed spec fn wf(&self) -> bool {
        &&& self.later.wf()
        &&& self.later.view().len() > 0 ==> self.oldest.at.0 < self.later.view()[0].0.0
    }

    pub open spec fn reads(&self, through: u64) -> T { in_force(self.oldest().value, self.later(), through) }

    pub open spec fn newest_at(&self) -> u64 {
        if self.later().len() == 0 { self.oldest().at.0 } else { self.later().last().0.0 }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> DeclaredLine<T> {
    /// The value in force from `at` on, and at every cut before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wf(), out.oldest() == (Declared { at, time, value }), out.later().len() == 0,
    ))]
    pub fn starting(at: Version, time: Timestamp, value: T) -> Self {
        Self { oldest: Declared { at, time, value }, later: ValueLine::new() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.oldest()))]
    pub fn first(&self) -> &Declared<T> { &self.oldest }

    /// The values after the first, each with the time at which it was set.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.later()))]
    pub fn replacing(&self) -> &[(Version, (Timestamp, T))] { self.later.entries() }

    /// The value that a cut at `through` reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.wf(), ensures *out == self.reads(through.0)))]
    pub fn at(&self, through: Version) -> &T {
        match self.later.at(through) {
            Some(entry) => &entry.1,
            None => &self.oldest.value,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures *out == if self.later().len() == 0 { self.oldest().value } else { self.later().last().1.1 },
    ))]
    pub fn newest(&self) -> &T {
        match self.later.last() {
            Some(entry) => &entry.1.1,
            None => &self.oldest.value,
        }
    }

    /// The version from which the newest value is in force.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.newest_at()))]
    pub fn since(&self) -> Version {
        match self.later.last_version() {
            Some(last) => last,
            None => self.oldest.at,
        }
    }

    /// Sets `value` from `at` on. A value that was set at `at` itself is replaced, and a version below the newest one is
    /// refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            out is Err <==> at.0 < old(self).newest_at(),
            out is Err ==> *final(self) == *old(self),
            out is Ok ==> final(self).newest_at() == at.0 && final(self).reads(at.0) == value,
            out is Ok && at.0 > old(self).newest_at() ==>
                forall|through: u64| through < at.0 ==> #[trigger] final(self).reads(through) == old(self).reads(through),
    ))]
    pub fn set(&mut self, at: Version, time: Timestamp, value: T) -> Result<(), PastCut> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self.later.view(); }
        match self.later.last_version() {
            Some(last) => {
                if at.0 < last.0 { return Err(PastCut); }
                if at.0 == last.0 {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        entered(held.drop_last(), (held.last().0, (time, value)), at.0);
                        assert(held[held.len() - 1] == held.last());
                    }
                    self.later.restate_last((time, value));
                    #[cfg(verus_keep_ghost)]
                    proof! { if held.len() > 1 { assert(self.later.view()[0] == held[0]); } }
                    return Ok(());
                }
            }
            None => {
                if at.0 < self.oldest.at.0 { return Err(PastCut); }
                if at.0 == self.oldest.at.0 {
                    self.oldest = Declared { at, time, value };
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(standing(held, at.0) is None); }
                    return Ok(());
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            entered(held, (at, (time, value)), at.0);
            assert forall|through: u64| through < at.0 implies
                #[trigger] standing(held.push((at, (time, value))), through) == standing(held, through)
            by { entered(held, (at, (time, value)), through); }
        }
        let entered = self.later.enter(at, (time, value));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(entered);
            if held.len() > 0 { assert(self.later.view()[0] == held[0]); }
        }
        let _ = entered;
        Ok(())
    }

    /// How many values have a successor that was set before `floor`, up to the first that has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures passed(self.later(), floor.0, out as int)))]
    pub fn superseded(&self, floor: Timestamp) -> usize {
        let later = self.later.entries();
        let mut count: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                later@ == self.later(),
                count <= later@.len(),
                forall|i: int| 0 <= i < count ==> (#[trigger] later@[i]).1.0.0 < floor.0,
            decreases later@.len() - count,
        ))]
        while count < later.len() {
            if floor.0 <= later[count].1.0.0 { return count; }
            count += 1;
        }
        count
    }

    /// Drops the values that no cut readable from `floor` on is in force under.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            exists|count: int| #[trigger] passed(old(self).later(), floor.0, count)
                && final(self).later() == old(self).later().skip(count)
                && final(self).oldest().value
                    == if count == 0 { old(self).oldest().value } else { old(self).later()[count - 1].1.1 },
    ))]
    pub fn forget_below(&mut self, floor: Timestamp) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self.later.view(); }
        let count = self.superseded(floor);
        #[cfg(verus_keep_ghost)]
        proof! { assert(passed(held, floor.0, count as int)); }
        if let Some((at, (time, value))) = self.later.forget_first(count) {
            self.oldest = Declared { at, time, value };
            #[cfg(verus_keep_ghost)]
            proof! {
                if count < held.len() {
                    assert(self.later.view()[0] == held[count as int]);
                    assert(held[count - 1].0.0 < held[count as int].0.0);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { if count == 0 { assert(held.skip(0) =~= held); } }
    }

    /// The line of a child born at `cap`: what was set by then. The oldest value kept stands at every cut before it, so it
    /// is in force from the birth on where nothing was set by then.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            forall|through: u64| through <= cap.0 ==> #[trigger] final(self).reads(through) == old(self).reads(through),
            final(self).reads(u64::MAX) == old(self).reads(cap.0),
    ))]
    pub fn rewind(&mut self, cap: Version) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self.later.view(); }
        self.later.rewind(cap);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|through: u64| through <= cap.0 implies
                #[trigger] standing(self.later.view(), through) == standing(held, through) by {}
            assert(standing(self.later.view(), u64::MAX) == standing(held, cap.0));
            if self.later.view().len() > 0 { assert(self.later.view()[0] == held[0]); }
        }
        if self.oldest.at.0 > cap.0 {
            self.oldest.at = Version(0);
            self.oldest.time = Timestamp(i64::MIN);
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn line() -> DeclaredLine<char> {
        let mut line = DeclaredLine::starting(Version(0), Timestamp(0), 'a');
        line.set(Version(4), Timestamp(40), 'b').unwrap();
        line.set(Version(6), Timestamp(40), 'c').unwrap();
        line.set(Version(9), Timestamp(90), 'd').unwrap();
        line
    }

    #[test]
    fn a_cut_reads_the_newest_value_at_or_below_it() {
        let line = line();
        for (cut, value) in [(0, 'a'), (3, 'a'), (4, 'b'), (5, 'b'), (6, 'c'), (8, 'c'), (9, 'd'), (u64::MAX, 'd')] {
            assert_eq!(line.at(Version(cut)), &value);
        }
        assert_eq!(line.newest(), &'d');
    }

    #[test]
    fn a_value_at_one_version_is_replaced_and_an_earlier_version_is_refused() {
        let mut held = line();
        assert_eq!(held.set(Version(8), Timestamp(80), 'x'), Err(PastCut));
        assert_eq!(held, line());
        held.set(Version(9), Timestamp(91), 'x').unwrap();
        assert_eq!((held.at(Version(8)), held.newest(), held.replacing().len()), (&'c', &'x', 3));
        let mut first = DeclaredLine::starting(Version(3), Timestamp(0), 'a');
        assert_eq!(first.set(Version(2), Timestamp(0), 'x'), Err(PastCut));
        first.set(Version(3), Timestamp(0), 'x').unwrap();
        assert_eq!(first, DeclaredLine::starting(Version(3), Timestamp(0), 'x'));
    }

    #[test]
    fn a_value_leaves_once_its_successor_was_set_before_the_floor() {
        for (floor, left) in [(0, 3), (40, 3), (41, 1), (90, 1), (91, 0)] {
            let mut held = line();
            held.forget_below(Timestamp(floor));
            assert_eq!(held.replacing().len(), left, "{floor}");
            assert_eq!(held.newest(), &'d');
        }
        let mut held = line();
        held.forget_below(Timestamp(41));
        assert_eq!((held.first().at, held.at(Version(0)), held.at(Version(7))), (Version(6), &'c', &'c'));
    }

    #[test]
    fn a_child_starts_with_what_was_in_force_at_its_birth() {
        let mut child = line();
        child.rewind(Version(5));
        assert_eq!((child.at(Version(3)), child.newest(), child.replacing().len()), (&'a', &'b', 1));
        let mut trimmed = line();
        trimmed.forget_below(Timestamp(41));
        trimmed.rewind(Version(5));
        assert_eq!(trimmed, DeclaredLine::starting(Version(0), Timestamp::MIN, 'c'));
    }
}
