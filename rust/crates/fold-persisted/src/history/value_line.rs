//! A value that changes along one version line.
//!
//! Each entry holds from its version until the version of the next one, so a cut reads the last entry at or below it. A
//! restore drops the entries above its cap ([`ValueLine::rewind`]), and a raised floor drops those that no cut from the
//! floor on reads ([`ValueLine::trim_below`]). Neither changes what a cut that stays readable answers.
//!
//! The entries are private and their versions rise strictly, so an owner repeats neither the search nor the order check.
//! The Verus area `value_line` mounts this file. In area `fold` a line is a `FoldableLog`: one that was trimmed and
//! then folds the later records answers as the whole line does.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{algebra::cut, coord::Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Entries by strictly rising version, each with the value from there on.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ValueLine<T> {
    entries: Vec<(Version, T)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Default for ValueLine<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.view().len() == 0, out.wf(),
    ))]
    fn default() -> Self { Self::new() }
}

/// What a value does to a line whose values rise with their versions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Rise {
    /// It enters above every value and version that the line holds.
    Higher,
    /// The line already holds as much.
    Held,
    /// It would raise the value of a version that has one.
    Twice,
    /// Its version is no version, or lies below the last one.
    Late,
}

/// A line has an entry above the cut that it should end by, or above the version that a new entry names.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PastCut;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn rising<T>(entries: Seq<(Version, T)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> (#[trigger] entries[i]).0.0 < (#[trigger] entries[j]).0.0
}

/// An unbroken part of a line is a line.
pub proof fn part_rises<T>(entries: Seq<(Version, T)>, from: int, to: int)
    requires rising(entries), 0 <= from <= to <= entries.len(),
    ensures rising(entries.subrange(from, to)),
{
    let part = entries.subrange(from, to);
    assert forall|i: int, j: int| 0 <= i < j < part.len() implies (#[trigger] part[i]).0.0 < (#[trigger] part[j]).0.0 by {
        assert(part[i] == entries[from + i]);
        assert(part[j] == entries[from + j]);
    }
}

/// An entry above the last one keeps the versions rising.
pub proof fn entry_rises<T>(entries: Seq<(Version, T)>, entry: (Version, T))
    requires rising(entries), entries.len() == 0 || entries.last().0.0 < entry.0.0,
    ensures rising(entries.push(entry)),
{
    let next = entries.push(entry);
    assert forall|i: int, j: int| 0 <= i < j < next.len() implies (#[trigger] next[i]).0.0 < (#[trigger] next[j]).0.0 by {
        assert(next[i] == entries[i]);
        assert(entries[entries.len() - 1] == entries.last());
        if j < entries.len() {
            assert(next[j] == entries[j]);
        } else {
            assert(next[j] == entry);
            if i < entries.len() - 1 { assert(entries[i].0.0 < entries[entries.len() - 1].0.0); }
        }
    }
}

/// The first `count` entries are those at or below `through`.
pub open spec fn reached<T>(entries: Seq<(Version, T)>, through: u64, count: int) -> bool {
    &&& 0 <= count <= entries.len()
    &&& forall|i: int| 0 <= i < entries.len() ==> ((#[trigger] entries[i]).0.0 <= through <==> i < count)
}

/// The entry that a cut at `through` reads.
#[verifier::opaque]
pub open spec fn standing<T>(entries: Seq<(Version, T)>, through: u64) -> Option<(Version, T)>
    decreases entries.len(),
{
    if entries.len() == 0 { None }
    else if entries.last().0.0 <= through { Some(entries.last()) }
    else { standing(entries.drop_last(), through) }
}

pub proof fn reached_stands<T>(entries: Seq<(Version, T)>, through: u64, count: int)
    requires reached(entries, through, count),
    ensures standing(entries, through) == if count == 0 { None } else { Some(entries[count - 1]) },
    decreases entries.len(),
{
    reveal(standing);
    if entries.len() > 0 {
        let last = entries.len() - 1;
        assert(entries[last] == entries.last());
        if entries.last().0.0 > through {
            let rest = entries.drop_last();
            assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0.0 <= through <==> i < count) by {
                assert(rest[i] == entries[i]);
            }
            reached_stands(rest, through, count);
            if count > 0 { assert(rest[count - 1] == entries[count - 1]); }
        }
    }
}

/// Two cuts with the same entries at or below them read the same one.
proof fn same_side<T>(entries: Seq<(Version, T)>, a: u64, b: u64)
    requires forall|i: int| 0 <= i < entries.len() ==> ((#[trigger] entries[i]).0.0 <= a <==> entries[i].0.0 <= b),
    ensures standing(entries, a) == standing(entries, b),
    decreases entries.len(),
{
    reveal(standing);
    if entries.len() > 0 {
        assert(entries[entries.len() - 1] == entries.last());
        let rest = entries.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0.0 <= a <==> rest[i].0.0 <= b) by {
            assert(rest[i] == entries[i]);
        }
        same_side(rest, a, b);
    }
}

pub open spec fn lower(a: u64, b: u64) -> u64 { if a <= b { a } else { b } }

/// A line rewound to `cap` reads as the whole line does no further than `cap`.
pub proof fn rewound<T>(entries: Seq<(Version, T)>, cap: u64, count: int, through: u64)
    requires reached(entries, cap, count),
    ensures standing(entries.take(count), through) == standing(entries, lower(through, cap)),
    decreases entries.len(),
{
    reveal(standing);
    if entries.len() == 0 {
        assert(entries.take(count) =~= entries);
    } else if entries.last().0.0 <= cap {
        assert(entries[entries.len() - 1] == entries.last());
        assert(entries.take(count) =~= entries);
        same_side(entries, through, lower(through, cap));
    } else {
        assert(entries[entries.len() - 1] == entries.last());
        let rest = entries.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0.0 <= cap <==> i < count) by {
            assert(rest[i] == entries[i]);
        }
        rewound(rest, cap, count, through);
        assert(rest.take(count) =~= entries.take(count));
    }
}

/// The last entry decides from its version on.
pub proof fn entered<T>(entries: Seq<(Version, T)>, entry: (Version, T), through: u64)
    ensures standing(entries.push(entry), through)
        == if entry.0.0 <= through { Some(entry) } else { standing(entries, through) },
{
    reveal(standing);
    assert(entries.push(entry).last() == entry);
    assert(entries.push(entry).drop_last() =~= entries);
}

/// The entries that a cut from `floor` on can read.
#[verifier::opaque]
pub open spec fn kept<T>(entries: Seq<(Version, T)>, floor: u64) -> Seq<(Version, T)>
    decreases entries.len(),
{
    if entries.len() == 0 { entries }
    else if entries.last().0.0 <= floor { seq![entries.last()] }
    else { kept(entries.drop_last(), floor).push(entries.last()) }
}

/// They answer every such cut as the whole line does, and end where it ends.
pub proof fn kept_reads<T>(entries: Seq<(Version, T)>, floor: u64, through: u64)
    requires floor <= through,
    ensures
        standing(kept(entries, floor), through) == standing(entries, through),
        kept(entries, floor).len() == 0 <==> entries.len() == 0,
        entries.len() > 0 ==> kept(entries, floor).last() == entries.last(),
    decreases entries.len(),
{
    reveal(kept);
    reveal(standing);
    if entries.len() > 0 {
        if entries.last().0.0 > floor {
            let rest = entries.drop_last();
            kept_reads(rest, floor, through);
            entered(kept(rest, floor), entries.last(), through);
        } else {
            assert(kept(entries, floor).last() == entries.last());
        }
    }
}

/// They are the entries from the one in force at the floor on.
pub proof fn kept_from<T>(entries: Seq<(Version, T)>, floor: u64, count: int)
    requires reached(entries, floor, count),
    ensures kept(entries, floor) == if count == 0 { entries } else { entries.skip(count - 1) },
    decreases entries.len(),
{
    reveal(kept);
    if entries.len() > 0 {
        let last = entries.len() - 1;
        assert(entries[last] == entries.last());
        if entries.last().0.0 <= floor {
            assert(count == entries.len());
            assert(seq![entries.last()] =~= entries.skip(last));
        } else {
            let rest = entries.drop_last();
            assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0.0 <= floor <==> i < count) by {
                assert(rest[i] == entries[i]);
            }
            kept_from(rest, floor, count);
            if count == 0 {
                assert(rest.push(entries.last()) =~= entries);
            } else {
                assert(rest.skip(count - 1).push(entries.last()) =~= entries.skip(count - 1));
            }
        }
    }
}

/// What [`ValueLine::rise`] answers.
pub open spec fn rise_of(entries: Seq<(Version, u64)>, at: u64, value: u64) -> Rise {
    if at == 0 { Rise::Late }
    else if entries.len() == 0 { Rise::Higher }
    else if at < entries.last().0.0 { Rise::Late }
    else if value <= entries.last().1 { Rise::Held }
    else if at == entries.last().0.0 { Rise::Twice }
    else { Rise::Higher }
}

impl<T> ValueLine<T> {
    pub closed spec fn view(self) -> Seq<(Version, T)> { self.entries@ }

    pub open spec fn wf(self) -> bool { rising(self.view()) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> ValueLine<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wf(), out.view().len() == 0))]
    pub fn new() -> Self { Self { entries: Vec::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.view().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.view()))]
    pub fn entries(&self) -> &[(Version, T)] { self.entries.as_slice() }

    /// How many entries stand at or below `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures reached(self.view(), through.0, out as int),
    ))]
    pub fn reaching(&self, through: Version) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < self.entries@.len() && (#[trigger] self.entries@[j]).0.0 <= through.0
                implies (#[trigger] self.entries@[i]).0.0 <= through.0 by {}
        }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (entry.0.0 <= through.0)))]
            |entry: &(Version, T)| -> bool { entry.0.0 <= through.0 }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|entry: (Version, T)| entry.0.0 <= through.0) }
        let reached = cut::partition_point(self.entries.as_slice(), test);
        reached
    }

    /// The entry that a cut at `through` reads, none below the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures match out {
            Some(entry) => standing(self.view(), through.0) == Some(*entry),
            None => standing(self.view(), through.0) is None,
        },
    ))]
    pub fn entry_at(&self, through: Version) -> Option<&(Version, T)> {
        let count = self.reaching(through);
        #[cfg(verus_keep_ghost)]
        proof! { reached_stands(self.entries@, through.0, count as int); }
        if count == 0 { return None; }
        Some(&self.entries[count - 1])
    }

    /// The value in force at `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures match out {
            Some(value) => standing(self.view(), through.0) matches Some(entry) && entry.1 == *value,
            None => standing(self.view(), through.0) is None,
        },
    ))]
    pub fn at(&self, through: Version) -> Option<&T> {
        match self.entry_at(through) {
            Some(entry) => Some(&entry.1),
            None => None,
        }
    }

    /// The version from which the value in force at `through` holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures match out {
            Some(from) => standing(self.view(), through.0) matches Some(entry) && entry.0 == from,
            None => standing(self.view(), through.0) is None,
        },
    ))]
    pub fn since(&self, through: Version) -> Option<Version> {
        match self.entry_at(through) {
            Some(entry) => Some(entry.0),
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(entry) => self.view().len() > 0 && *entry == self.view().last(),
        None => self.view().len() == 0,
    }))]
    pub fn last(&self) -> Option<&(Version, T)> {
        let count = self.entries.len();
        if count == 0 { return None; }
        Some(&self.entries[count - 1])
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.view().len() == 0 { None } else { Some(self.view().last().0) },
    ))]
    pub fn last_version(&self) -> Option<Version> {
        let count = self.entries.len();
        if count == 0 { return None; }
        Some(self.entries[count - 1].0)
    }

    /// Refuses a line with an entry above `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out is Ok <==> forall|i: int| 0 <= i < self.view().len() ==> (#[trigger] self.view()[i]).0.0 <= through.0,
    ))]
    pub fn ends_by(&self, through: Version) -> Result<(), PastCut> {
        let count = self.reaching(through);
        if count == self.entries.len() { return Ok(()); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.view()[count as int].0.0 > through.0); }
        Err(PastCut)
    }

    /// Enters `value` from `at` on. Answers false, and changes nothing, where the line already reaches `at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            out == (old(self).view().len() == 0 || old(self).view().last().0.0 < at.0),
            final(self).view() == if out { old(self).view().push((at, value)) } else { old(self).view() },
    ))]
    pub fn enter(&mut self, at: Version, value: T) -> bool {
        match self.last_version() {
            Some(last) if at.0 <= last.0 => false,
            _ => {
                #[cfg(verus_keep_ghost)]
                proof! { entry_rises(self.entries@, (at, value)); }
                self.entries.push((at, value));
                true
            }
        }
    }

    /// Enters `value` from `at` on, or keeps the entry that already stands at `at`. Refuses a version below the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            out is Err <==> old(self).view().len() > 0 && at.0 < old(self).view().last().0.0,
            out is Ok ==> final(self).view().len() > 0 && final(self).view().last().0.0 == at.0,
            out is Ok && !(old(self).view().len() > 0 && at.0 == old(self).view().last().0.0)
                ==> final(self).view() == old(self).view().push((at, value)),
            out is Err || (old(self).view().len() > 0 && at.0 == old(self).view().last().0.0)
                ==> final(self).view() == old(self).view(),
    ))]
    pub fn enter_or_keep(&mut self, at: Version, value: T) -> Result<(), PastCut> {
        match self.last_version() {
            Some(last) => {
                if at.0 < last.0 { return Err(PastCut); }
                if at.0 == last.0 { return Ok(()); }
            }
            None => {}
        }
        let entered = self.enter(at, value);
        #[cfg(verus_keep_ghost)]
        proof! { assert(entered); }
        let _ = entered;
        Ok(())
    }

    /// Gives the last entry another value from its own version on.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            old(self).view().len() == 0 ==> final(self).view() == old(self).view(),
            old(self).view().len() > 0 ==>
                final(self).view() == old(self).view().drop_last().push((old(self).view().last().0, value)),
    ))]
    pub fn restate_last(&mut self, value: T) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.entries@; }
        if let Some((at, _)) = self.entries.pop() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let last = whole.len() - 1;
                assert(whole[last] == whole.last());
                part_rises(whole, 0, last);
                assert(whole.drop_last() =~= whole.subrange(0, last));
                assert(self.entries@ =~= whole.drop_last());
                if last > 0 {
                    assert(self.entries@.last() == whole[last - 1]);
                    assert(whole[last - 1].0.0 < whole[last].0.0);
                }
                entry_rises(self.entries@, (at, value));
            }
            self.entries.push((at, value));
        }
    }

    /// Drops every entry above `cap`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            exists|count: int| #[trigger] reached(old(self).view(), cap.0, count)
                && final(self).view() == old(self).view().take(count),
            forall|through: u64| #[trigger] standing(final(self).view(), through)
                == standing(old(self).view(), lower(through, cap.0)),
    ))]
    pub fn rewind(&mut self, cap: Version) {
        let count = self.reaching(cap);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.entries@; }
        self.entries.truncate(count);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.entries@ =~= whole.take(count as int));
            part_rises(whole, 0, count as int);
            assert(self.entries@ =~= whole.subrange(0, count as int));
            assert forall|through: u64| #[trigger] standing(whole.take(count as int), through)
                == standing(whole, lower(through, cap.0)) by { rewound(whole, cap.0, count as int, through); }
        }
    }

    /// Drops the first `count` entries, and gives the last one of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(), count <= old(self).view().len(),
        ensures
            final(self).wf(),
            final(self).view() == old(self).view().skip(count as int),
            out == if count == 0 { None } else { Some(old(self).view()[count - 1]) },
    ))]
    pub fn forget_first(&mut self, count: usize) -> Option<(Version, T)> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.entries@; }
        let left = self.entries.split_off(count);
        let last = self.entries.pop();
        self.entries = left;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.entries@ =~= whole.skip(count as int));
            part_rises(whole, count as int, whole.len() as int);
            assert(self.entries@ =~= whole.subrange(count as int, whole.len() as int));
        }
        last
    }

    /// The one value that every cut from `floor` on reads. None where a later entry gives some of them another one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out matches Some(value) ==> forall|at: u64| floor.0 <= at
                ==> (#[trigger] standing(self.view(), at) matches Some(entry) && entry.1 == *value),
            out is None ==> self.view().len() == 0 || self.view().last().0.0 > floor.0,
    ))]
    pub fn only_from(&self, floor: Version) -> Option<&T> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u64| self.view().len() > 0 && self.view().last().0.0 <= at
                implies #[trigger] standing(self.view(), at) == Some(self.view().last()) by { reveal(standing); }
        }
        match self.last() {
            Some(entry) => if entry.0.0 <= floor.0 { Some(&entry.1) } else { None },
            None => None,
        }
    }

    /// Whether [`Self::trim_below`] would drop an entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out <==> kept(self.view(), floor.0).len() < self.view().len(),
            !out ==> kept(self.view(), floor.0) == self.view(),
    ))]
    pub fn trims(&self, floor: Version) -> bool {
        let count = self.reaching(floor);
        #[cfg(verus_keep_ghost)]
        proof! {
            kept_from(self.view(), floor.0, count as int);
            assert(self.view().skip(0) =~= self.view());
        }
        count > 1
    }

    /// Drops every entry that no cut from `floor` on reads. The one in force at the floor stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures final(self).wf(), final(self).view() == kept(old(self).view(), floor.0),
    ))]
    pub fn trim_below(&mut self, floor: Version) {
        let count = self.reaching(floor);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.entries@; }
        #[cfg(verus_keep_ghost)]
        proof! { kept_from(whole, floor.0, count as int); assert(whole.skip(0) =~= whole); }
        if count > 1 {
            let kept = self.entries.split_off(count - 1);
            self.entries = kept;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.entries@ =~= whole.skip(count - 1));
                part_rises(whole, count - 1, whole.len() as int);
                assert(self.entries@ =~= whole.subrange(count - 1, whole.len() as int));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValueLine<u64> {
    /// What `value` at `at` does to a line whose values rise with their versions.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rise_of(self.view(), at.0, value)))]
    pub fn rise(&self, at: Version, value: u64) -> Rise {
        if at.0 == 0 { return Rise::Late; }
        let count = self.entries.len();
        if count == 0 { return Rise::Higher; }
        let last = self.entries[count - 1].0.0;
        if at.0 < last { return Rise::Late; }
        if value <= self.entries[count - 1].1 { return Rise::Held; }
        if at.0 == last { Rise::Twice } else { Rise::Higher }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn line(versions: &[u64]) -> ValueLine<u64> {
        let mut line = ValueLine::new();
        for at in versions { assert!(line.enter(Version(*at), at * 10)); }
        line
    }

    #[test]
    fn default_has_no_value_at_any_cut_before_the_first_write() {
        let mut line = ValueLine::<u64>::default();
        assert!(line.is_empty());
        assert_eq!(line.at(Version(u64::MAX)), None);
        assert!(line.enter(Version(1), 42));
        assert_eq!(line.at(Version(0)), None);
        assert_eq!(line.at(Version(1)), Some(&42));
    }

    #[test]
    fn a_cut_reads_the_last_entry_at_or_below_it() {
        let line = line(&[2, 5, 9]);
        for (cut, from) in [(0, None), (1, None), (2, Some(2)), (4, Some(2)), (5, Some(5)), (8, Some(5)), (9, Some(9)), (u64::MAX, Some(9))] {
            assert_eq!(line.since(Version(cut)), from.map(Version));
            assert_eq!(line.at(Version(cut)).copied(), from.map(|at| at * 10));
        }
    }

    #[test]
    fn a_rewind_and_a_trim_change_no_answer_that_stays_readable() {
        let whole = line(&[2, 5, 9]);
        for bound in 0..11 {
            let (mut rewound, mut trimmed) = (whole.clone(), whole.clone());
            rewound.rewind(Version(bound));
            trimmed.trim_below(Version(bound));
            assert_eq!(whole.trims(Version(bound)), trimmed.entries().len() < whole.entries().len());
            assert_eq!(rewound.ends_by(Version(bound)), Ok(()));
            for cut in 0..11 {
                assert_eq!(rewound.at(Version(cut)), whole.at(Version(cut.min(bound))));
                if bound <= cut { assert_eq!(trimmed.at(Version(cut)), whole.at(Version(cut))); }
            }
        }
        let mut trimmed = whole;
        trimmed.trim_below(Version(8));
        assert_eq!(trimmed.entries(), [(Version(5), 50), (Version(9), 90)]);
        assert_eq!(trimmed.ends_by(Version(8)), Err(PastCut));
    }

    #[test]
    fn one_value_stands_from_a_floor_that_no_later_entry_passes() {
        let line = line(&[2, 5]);
        assert_eq!([4, 5, 9].map(|floor| line.only_from(Version(floor)).copied()), [None, Some(50), Some(50)]);
    }

    #[test]
    fn an_entry_never_goes_back() {
        let mut line = line(&[2, 5]);
        assert!(!line.enter(Version(5), 1) && !line.enter(Version(4), 1));
        assert_eq!(line.last_version(), Some(Version(5)));
        line.restate_last(7);
        assert_eq!(line.entries(), [(Version(2), 20), (Version(5), 7)]);
    }

    #[test]
    fn an_entry_below_the_last_one_is_refused_and_one_beside_it_is_kept() {
        let mut held = line(&[2, 5]);
        assert_eq!(held.enter_or_keep(Version(4), 1), Err(PastCut));
        assert_eq!(held.enter_or_keep(Version(5), 1), Ok(()));
        assert_eq!(held, line(&[2, 5]));
        assert_eq!(held.enter_or_keep(Version(6), 60), Ok(()));
        assert_eq!(held, line(&[2, 5, 6]));
    }

    #[test]
    fn a_rising_line_takes_only_a_higher_value_at_a_later_version() {
        let line = line(&[2, 5]);
        for ((at, value), rise) in [
            ((0, 90), Rise::Late), ((4, 90), Rise::Late), ((5, 50), Rise::Held), ((6, 49), Rise::Held),
            ((5, 51), Rise::Twice), ((6, 51), Rise::Higher),
        ] {
            assert_eq!(line.rise(Version(at), value), rise);
        }
        assert_eq!(ValueLine::new().rise(Version(1), 0), Rise::Higher);
    }
}
