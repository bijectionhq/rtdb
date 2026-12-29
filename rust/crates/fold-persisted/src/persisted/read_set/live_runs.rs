//! The live keys of a range that a walk has still to take, one run for each live segment. The Verus area is `primary_walk`.
//!
//! The next key of every run stands ready, so the next key of all of them is the first of those ([`first_head`]). A key
//! leaves only as the first of its run ([`LiveRuns::advance`]).

#![allow(unexpected_cfgs)]

use super::waiting::first_head;

#[cfg(verus_keep_ghost)]
use super::waiting::{comes, comes_before_what_does_not};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

/// The payload of a live key and the identity that it names.
pub type LiveKey<'k> = (&'k [u8], [u8; 16]);

/// The reader admitted one live key, with the bytes of a key that waits from then on. A key leaves its run only against one of
/// these, so none is taken without a charge.
pub struct Charged { waits: Option<usize> }

/// Runs of live keys, each in the direction of the walk.
pub struct LiveRuns<'k, L> {
    reverse: bool,
    runs: Vec<L>,
    /// The next key of each of `runs`.
    heads: Vec<Option<LiveKey<'k>>>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No key comes before an earlier one.
pub open spec fn ascends(reverse: bool, keys: Seq<LiveKey<'_>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < keys.len() ==> !comes(reverse, (#[trigger] keys[j]).0@, (#[trigger] keys[i]).0@)
}

/// What the caller promises of a run: it is an iterator that keeps the rules of one, it ends, and its keys ascend.
#[verifier::prophetic]
pub open spec fn is_run<'k, L: Iterator<Item = LiveKey<'k>>>(reverse: bool, run: L) -> bool {
    &&& IteratorSpec::obeys_prophetic_iter_laws(&run)
    &&& IteratorSpec::decrease(&run) is Some
    &&& ascends(reverse, IteratorSpec::remaining(&run))
}

/// The keys that a run has left, the one that stands ready first.
#[verifier::prophetic]
pub open spec fn behind<'k, L: Iterator<Item = LiveKey<'k>>>(head: Option<LiveKey<'k>>, run: L) -> Seq<LiveKey<'k>> {
    match head { Some(head) => seq![head] + IteratorSpec::remaining(&run), None => Seq::empty() }
}

#[verifier::opaque]
pub open spec fn total(count: nat, each: spec_fn(int) -> nat) -> nat
    decreases count,
{
    if count == 0 { 0 } else { total((count - 1) as nat, each) + each(count - 1) }
}

proof fn one_part_changes_a_total(count: nat, before: spec_fn(int) -> nat, after: spec_fn(int) -> nat, at: int)
    requires forall|i: int| 0 <= i < count && i != at ==> #[trigger] after(i) == before(i),
    ensures
        0 <= at < count ==> total(count, after) + before(at) == total(count, before) + after(at),
        !(0 <= at < count) ==> total(count, after) == total(count, before),
    decreases count,
{
    reveal(total);
    if count > 0 {
        one_part_changes_a_total((count - 1) as nat, before, after, at);
        if at != count - 1 { assert(after(count - 1) == before(count - 1)); }
    }
}

spec fn ready(heads: Seq<Option<LiveKey<'_>>>) -> spec_fn(int) -> nat { |i: int| if heads[i] is Some { 1nat } else { 0nat } }

spec fn steps<L: Iterator>(runs: Seq<L>) -> spec_fn(int) -> nat { |i: int| IteratorSpec::decrease(&runs[i])->Some_0 }

impl Charged {
    pub closed spec fn waits(self) -> Option<usize> { self.waits }
}

impl<'k, L: Iterator<Item = LiveKey<'k>>> LiveRuns<'k, L> {
    pub closed spec fn reverse(self) -> bool { self.reverse }

    pub closed spec fn count(self) -> nat { self.heads@.len() }

    /// The keys of `run` that were not taken.
    #[verifier::prophetic]
    pub closed spec fn left(self, run: int) -> Seq<LiveKey<'k>> { behind(self.heads@[run], self.runs@[run]) }

    #[verifier::prophetic]
    pub closed spec fn stands(self) -> bool {
        &&& self.heads@.len() == self.runs@.len()
        &&& forall|run: int| 0 <= run < self.runs@.len() ==> is_run(self.reverse, #[trigger] self.runs@[run])
        &&& forall|run: int| 0 <= run < self.runs@.len() ==> ascends(self.reverse, #[trigger] self.left(run))
    }

    /// How many runs have a key ready, and how many steps all of them have left. Each step of a walk makes this less.
    pub closed spec fn open(self) -> nat { total(self.heads@.len(), ready(self.heads@)) }

    pub closed spec fn moves(self) -> nat { total(self.runs@.len(), steps(self.runs@)) }
}

/// A walk took a live key between the two.
pub open spec fn is_less<'k, L: Iterator<Item = LiveKey<'k>>>(after: LiveRuns<'k, L>, before: LiveRuns<'k, L>) -> bool {
    after.open() < before.open() || (after.open() == before.open() && after.moves() < before.moves())
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Charged {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.waits() == waits))]
    pub fn of(waits: Option<usize>) -> Self { Self { waits } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'k, L: Iterator<Item = LiveKey<'k>>> LiveRuns<'k, L> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|run: int| 0 <= run < runs@.len() ==> is_run(reverse, #[trigger] runs@[run]),
        ensures
            out.stands(), out.reverse() == reverse, out.count() == runs@.len(),
            forall|run: int| 0 <= run < runs@.len() ==> #[trigger] out.left(run) == IteratorSpec::remaining(&runs@[run]),
    ))]
    pub fn new(reverse: bool, runs: Vec<L>) -> Self {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost given = runs@; }
        let mut runs = runs;
        let mut heads: Vec<Option<LiveKey<'k>>> = Vec::new();
        let mut at = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= runs@.len(), runs@.len() == given.len(), heads@.len() == at,
                forall|run: int| 0 <= run < given.len() ==> is_run(reverse, #[trigger] given[run]),
                forall|run: int| 0 <= run < given.len() ==> is_run(reverse, #[trigger] runs@[run]),
                forall|run: int| 0 <= run < at
                    ==> behind(#[trigger] heads@[run], runs@[run]) == IteratorSpec::remaining(&given[run]),
                forall|run: int| at <= run < given.len() ==> #[trigger] runs@[run] == given[run],
            decreases runs@.len() - at,
        ))]
        while at < runs.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = runs@; }
            let run = &mut runs[at];
            let head = run.next();
            heads.push(head);
            #[cfg(verus_keep_ghost)]
            proof! {
                let i = at as int;
                assert(runs@ =~= before.update(i, runs@[i]));
                assert(behind(head, runs@[i]) =~= IteratorSpec::remaining(&before[i]));
                assert(is_run(reverse, before[i]));
                assert(ascends(reverse, IteratorSpec::remaining(&runs@[i])));
                assert forall|run: int| 0 <= run < given.len() implies is_run(reverse, #[trigger] runs@[run]) by {
                    if run != i { assert(runs@[run] == before[run]); }
                }
                assert forall|run: int| 0 <= run <= i implies
                    behind(#[trigger] heads@[run], runs@[run]) == IteratorSpec::remaining(&given[run]) by {
                    if run != i { assert(runs@[run] == before[run]); }
                }
            }
            at += 1;
        }
        let out = Self { reverse, runs, heads };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|run: int| 0 <= run < given.len() implies #[trigger] out.left(run) == IteratorSpec::remaining(&given[run]) by {
                assert(behind(out.heads@[run], out.runs@[run]) == IteratorSpec::remaining(&given[run]));
            }
            assert forall|run: int| 0 <= run < given.len() implies ascends(reverse, #[trigger] out.left(run)) by {
                assert(is_run(reverse, given[run]));
            }
        }
        out
    }

    /// The next live key, with the run that holds it. No key that is left comes before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures match out {
            None => forall|run: int| 0 <= run < self.count() ==> (#[trigger] self.left(run)).len() == 0,
            Some(next) => {
                &&& next.0 < self.count()
                &&& self.left(next.0 as int).len() > 0
                &&& self.left(next.0 as int)[0] == (next.1, next.2)
                &&& forall|run: int, i: int| 0 <= run < self.count() && 0 <= i < self.left(run).len()
                    ==> !comes(self.reverse(), (#[trigger] self.left(run)[i]).0@, next.1@)
            },
        },
    ))]
    pub fn next(&self) -> Option<(usize, &'k [u8], [u8; 16])> {
        let run = match first_head(self.reverse, self.heads.as_slice()) {
            Some(run) => run,
            None => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let reverse = self.reverse;
            let first = self.heads@[run as int]->Some_0;
            assert(self.left(run as int)[0] == first);
            assert forall|other: int, i: int| 0 <= other < self.count() && 0 <= i < self.left(other).len()
                implies !comes(reverse, (#[trigger] self.left(other)[i]).0@, first.0@) by {
                let keys = self.left(other);
                assert(self.heads@[other] is Some);
                assert(keys[0] == self.heads@[other]->Some_0);
                assert(!comes(reverse, keys[0].0@, first.0@));
                if i > 0 && comes(reverse, keys[i].0@, first.0@) {
                    comes_before_what_does_not(reverse, keys[i].0@, first.0@, keys[0].0@);
                    assert(ascends(reverse, keys));
                }
            }
        }
        match &self.heads[run] {
            Some(head) => Some((run, head.0, head.1)),
            None => None,
        }
    }

    /// Takes the next key of `run`, against its charge.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(), run < old(self).count(), old(self).left(run as int).len() > 0,
        ensures
            final(self).stands(), final(self).reverse() == old(self).reverse(), final(self).count() == old(self).count(),
            final(self).left(run as int) == old(self).left(run as int).drop_first(),
            forall|other: int| 0 <= other < old(self).count() && other != run
                ==> #[trigger] final(self).left(other) == old(self).left(other),
            is_less(*final(self), *old(self)),
    ))]
    pub fn advance(&mut self, run: usize, _charged: Charged) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
            let ghost i = run as int;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(is_run(before.reverse, before.runs@[i]));
            assert(before.heads@[i] is Some);
        }
        let taken = &mut self.runs[run];
        let next = taken.next();
        self.heads[run] = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            let held = IteratorSpec::remaining(&before.runs@[i]);
            assert(self.runs@ =~= before.runs@.update(i, self.runs@[i]));
            assert(self.heads@ =~= before.heads@.update(i, next));
            assert(before.left(i).drop_first() =~= held);
            assert(self.left(i) =~= held);
            assert(ascends(self.reverse, held));
            assert forall|other: int| 0 <= other < before.count() && other != i implies #[trigger] self.left(other) == before.left(other) by {
                assert(self.runs@[other] == before.runs@[other] && self.heads@[other] == before.heads@[other]);
            }
            assert forall|other: int| 0 <= other < self.runs@.len() implies is_run(self.reverse, #[trigger] self.runs@[other]) by {
                if other != i { assert(self.runs@[other] == before.runs@[other]); }
            }
            assert forall|other: int| 0 <= other < self.runs@.len() implies ascends(self.reverse, #[trigger] self.left(other)) by {
                if other != i { assert(self.left(other) == before.left(other)); }
            }
            one_part_changes_a_total(self.heads@.len(), ready(before.heads@), ready(self.heads@), i);
            one_part_changes_a_total(self.runs@.len(), steps(before.runs@), steps(self.runs@), i);
            assert(ready(before.heads@)(i) == 1);
        }
    }
}
