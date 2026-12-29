//! Tests that must run one after another, written as one condition or each on its own.
//!
//! A test that can fail must run after those of an earlier stage. [`in_order`] writes one condition: the tests of a stage
//! beside each other, and each stage behind those before it. It holds each test once, so a condition does not grow when it
//! is taken apart and written again. [`by_stage`] gives it the stages. [`held_before`] says how many earlier tests one must
//! hold when it stands on its own, and bounds what that costs: `n` tests are written at most `n * n` times. [`rising`] says
//! which tests go above when some of them have to. Verus area
//! `test_stages` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

/// The non-empty tests of one stage, standing beside each other.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stage<T> {
    pub first: T,
    pub rest: Vec<T>,
}

/// Non-empty stages standing one behind another.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Ordered<T> {
    pub first: Stage<T>,
    pub behind: Vec<Stage<T>>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> Stage<T> {
    /// The tests of this stage in order.
    pub open spec fn all(self) -> Seq<T> {
        seq![self.first] + self.rest@
    }
}

impl<T> Ordered<T> {
    /// The tests of each stage, in order.
    pub open spec fn stages(self) -> Seq<Seq<T>> {
        seq![self.first.all()] + self.behind@.map_values(|s: Stage<T>| s.all())
    }
}

pub open spec fn stage_seqs<T>(stages: Seq<(usize, Vec<T>)>) -> Seq<Seq<T>> {
    stages.map_values(|s: (usize, Vec<T>)| s.1@)
}

/// Each stage has a test, and two neighbours are two stages.
pub open spec fn apart<T>(stages: Seq<(usize, Vec<T>)>) -> bool {
    &&& forall|at: int| 0 <= at < stages.len() ==> (#[trigger] stages[at]).1@.len() > 0
    &&& forall|at: int| 0 < at < stages.len() ==> stages[at - 1].0 != (#[trigger] stages[at]).0
}

pub open spec fn in_stage<T>(stage: usize, tests: Seq<T>) -> Seq<(usize, T)> {
    tests.map_values(|test: T| (stage, test))
}

/// The tests of all stages in order, each with its stage.
#[verifier::opaque]
pub open spec fn flat<T>(stages: Seq<(usize, Vec<T>)>) -> Seq<(usize, T)>
    decreases stages.len(),
{
    if stages.len() == 0 {
        Seq::empty()
    } else {
        flat(stages.drop_last()) + in_stage(stages.last().0, stages.last().1@)
    }
}

/// How often the first `count` tests are written, each with the ones that it holds.
#[verifier::opaque]
pub open spec fn written(held: Seq<usize>, count: nat) -> nat
    decreases count,
{
    if count == 0 { 0 } else { written(held, (count - 1) as nat) + held[count - 1] as nat + 1 }
}

proof fn written_at_most_squared(held: Seq<usize>, count: nat)
    requires
        count <= held.len(),
        forall|at: int| 0 <= at < held.len() ==> #[trigger] held[at] <= at,
    ensures
        written(held, count) <= count * count,
    decreases count,
{
    reveal(written);
    if count > 0 {
        let less = (count - 1) as nat;
        written_at_most_squared(held, less);
        assert(held[count - 1] <= less);
        assert(count * count == less * less + 2 * less + 1) by (nonlinear_arith)
            requires count == less + 1;
    }
}

} // verus!

/// The tests as ordered stages that hold each of them once: those of a stage beside each other, and each stage behind those
/// before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> tests@.len() == 0,
        out matches Some(condition) ==> exists|stages: Seq<(usize, Vec<T>)>|
            #[trigger] flat(stages) == tests@ && apart(stages) && stages.len() > 0 && condition.stages() == stage_seqs(stages),
))]
pub fn in_order<T>(tests: Vec<(usize, T)>) -> Option<Ordered<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost asked = tests@; }
    let stages = by_stage(tests);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = stages@;
        let ghost mut count: int = 0;
    }
    let mut whole: Option<Ordered<T>> = None;
    let mut waiting = stages.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            apart(all),
            whole is None <==> count == 0,
            whole matches Some(condition) ==> condition.stages() == stage_seqs(all.take(count)),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some((_, tests)) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(tests == all[count].1);
            assert(tests@.len() > 0);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prev = whole; }
        if let Some(stage) = one_stage(tests) {
            whole = Some(match whole {
                None => Ordered { first: stage, behind: Vec::new() },
                Some(mut before) => {
                    before.behind.push(stage);
                    before
                }
            });
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(whole is Some);
            let condition = whole.unwrap();
            assert(all.take(count + 1).drop_last() =~= all.take(count));
            assert(all.take(count + 1).last() == all[count]);
            if count == 0 {
                assert(condition.stages() =~= seq![all[0].1@]);
            } else {
                let before = prev.unwrap();
                assert(condition.stages() =~= before.stages().push(all[count].1@));
            }
            assert(stage_seqs(all.take(count + 1)) =~= stage_seqs(all.take(count)).push(all[count].1@));
            assert(whole matches Some(condition) && condition.stages() =~= stage_seqs(all.take(count + 1)));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        assert(flat(all) == asked);
        reveal(flat);
        if all.len() > 0 {
            assert(flat(all) =~= flat(all.drop_last()) + in_stage(all.last().0, all.last().1@));
            assert(all[all.len() - 1].1@.len() > 0);
        } else {
            assert(flat(all).len() == 0);
        }
    }
    whole
}

/// The tests beside each other, each once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> tests@.len() == 0,
        out matches Some(stage) ==> stage.all() == tests@,
))]
pub fn one_stage<T>(tests: Vec<T>) -> Option<Stage<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
    }
    let mut stage: Option<Stage<T>> = None;
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            stage is None <==> count == 0,
            stage matches Some(condition) ==> condition.all() == all.take(count),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        stage = Some(match stage {
            None => Stage { first: test, rest: Vec::new() },
            Some(mut before) => {
                before.rest.push(test);
                before
            }
        });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1).drop_last() =~= all.take(count));
            assert(all.take(count + 1).last() == all[count]);
            assert(stage matches Some(condition) && condition.all() =~= all.take(count + 1));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    stage
}

/// The tests by stage: neighbours of one stage are together, and nothing is lost, added or moved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        flat(out@) == tests@,
        apart(out@),
))]
pub fn by_stage<T>(tests: Vec<(usize, T)>) -> Vec<(usize, Vec<T>)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
    }
    let mut stages: Vec<(usize, Vec<T>)> = Vec::new();
    let mut current: usize = 0;
    let mut held: Vec<T> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        assert(flat(stages@) + in_stage(current, held@) =~= all.take(0)) by { reveal(flat); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            flat(stages@) + in_stage(current, held@) == all.take(count),
            apart(stages@),
            held@.len() == 0 ==> stages@.len() == 0,
            stages@.len() > 0 ==> stages@.last().0 != current,
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some((stage, test)) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert((stage, test) == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        if stage != current {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = stages@;
                let ghost closed = held;
                let ghost its = current;
            }
            if held.len() != 0 { stages.push((current, held)); }
            held = Vec::new();
            #[cfg(verus_keep_ghost)]
            proof! {
                if closed@.len() != 0 {
                    assert(stages@.drop_last() =~= before);
                    assert(stages@.last() == (its, closed));
                } else {
                    assert(in_stage(its, closed@) =~= Seq::<(usize, T)>::empty());
                }
                assert(flat(stages@) =~= flat(before) + in_stage(its, closed@)) by { reveal(flat); }
                assert(apart(stages@));
            }
            current = stage;
            #[cfg(verus_keep_ghost)]
            proof! { assert(flat(stages@) + in_stage(current, held@) =~= all.take(count)); }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = held@; }
        held.push(test);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(in_stage(current, held@) =~= in_stage(current, earlier).push((stage, test)));
            assert(all.take(count + 1) =~= all.take(count).push(all[count]));
            assert(flat(stages@) + in_stage(current, held@) =~= all.take(count + 1));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = stages@;
        let ghost closed = held;
    }
    if held.len() != 0 { stages.push((current, held)); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        if closed@.len() != 0 {
            assert(stages@.drop_last() =~= before);
            assert(stages@.last() == (current, closed));
        } else {
            assert(in_stage(current, closed@) =~= Seq::<(usize, T)>::empty());
        }
        assert(flat(stages@) =~= all) by { reveal(flat); }
        assert(apart(stages@));
    }
    stages
}

/// For each test how many of those before it, from the first on, it must hold when it stands on its own. `tests` says of
/// each its stage, in rising order, and whether it can fail. One that cannot holds none, and one that can holds each test
/// of an earlier stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|low: int, high: int| 0 <= low <= high < tests@.len() ==> (#[trigger] tests@[low]).0 <= (#[trigger] tests@[high]).0,
    ensures
        out@.len() == tests@.len(),
        forall|at: int| 0 <= at < out@.len() ==> #[trigger] out@[at] <= at,
        forall|at: int, earlier: int| 0 <= earlier < at < tests@.len() && tests@[at].1 ==>
            ((earlier < #[trigger] out@[at]) <==> (#[trigger] tests@[earlier]).0 < tests@[at].0),
        forall|at: int| 0 <= at < tests@.len() && !tests@[at].1 ==> #[trigger] out@[at] == 0,
        written(out@, out@.len()) <= out@.len() * out@.len(),
))]
pub fn held_before(tests: &[(usize, bool)]) -> Vec<usize> {
    let mut held: Vec<usize> = Vec::new();
    // The first test of the stage that `at` stands in.
    let mut first = 0;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= at <= tests@.len(),
            held@.len() == at,
            forall|low: int, high: int| 0 <= low <= high < tests@.len() ==> (#[trigger] tests@[low]).0 <= (#[trigger] tests@[high]).0,
            forall|other: int| first <= other < at ==> (#[trigger] tests@[other]).0 == tests@[at - 1].0,
            forall|other: int| 0 <= other < first ==> (#[trigger] tests@[other]).0 < tests@[at - 1].0,
            at > 0 ==> first < at,
            forall|k: int| 0 <= k < at ==> #[trigger] held@[k] <= k,
            forall|k: int, earlier: int| 0 <= earlier < k < at && tests@[k].1 ==>
                ((earlier < #[trigger] held@[k]) <==> (#[trigger] tests@[earlier]).0 < tests@[k].0),
            forall|k: int| 0 <= k < at && !tests@[k].1 ==> #[trigger] held@[k] == 0,
        decreases tests@.len() - at,
    ))]
    while at < tests.len() {
        if at > 0 && tests[at - 1].0 != tests[at].0 { first = at; }
        held.push(if tests[at].1 { first } else { 0 });
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { written_at_most_squared(held@, held@.len()); }
    held
}

/// A test by its stage, whether it has to rise, and whether it can fail.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rising {
    pub stage: usize,
    pub must: bool,
    pub fails: bool,
}

/// Which tests rise when a selection is taken apart, so that some of its tests run above and the rest beneath them, first.
/// Beneath, a test runs also for the rows that a risen one leaves out. So one that can fail stays there only if it stands
/// in an earlier stage than each test that has to rise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == tests@.len(),
        forall|at: int| 0 <= at < tests@.len() && tests@[at].must ==> #[trigger] out@[at],
        forall|at: int, up: int| 0 <= at < tests@.len() && 0 <= up < tests@.len()
            && !(#[trigger] out@[at]) && tests@[at].fails && (#[trigger] tests@[up]).must ==> tests@[at].stage < tests@[up].stage,
        forall|at: int| 0 <= at < tests@.len() && #[trigger] out@[at] ==> tests@[at].must || tests@[at].fails,
))]
pub fn rising(tests: &[Rising]) -> Vec<bool> {
    let mut lowest: Option<usize> = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= tests@.len(),
            forall|up: int| 0 <= up < at && (#[trigger] tests@[up]).must ==> (lowest matches Some(low) && low <= tests@[up].stage),
        decreases tests@.len() - at,
    ))]
    while at < tests.len() {
        let test = tests[at];
        if test.must {
            lowest = match lowest {
                Some(low) => Some(if test.stage < low { test.stage } else { low }),
                None => Some(test.stage),
            };
        }
        at += 1;
    }
    let mut rise: Vec<bool> = Vec::with_capacity(tests.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= tests@.len(),
            rise@.len() == at,
            forall|up: int| 0 <= up < tests@.len() && (#[trigger] tests@[up]).must ==> (lowest matches Some(low) && low <= tests@[up].stage),
            forall|i: int| 0 <= i < at ==> #[trigger] rise@[i] == (tests@[i].must
                || (tests@[i].fails && (lowest matches Some(low) && low <= tests@[i].stage))),
        decreases tests@.len() - at,
    ))]
    while at < tests.len() {
        let test = tests[at];
        let behind = match lowest {
            Some(low) => low <= test.stage,
            None => false,
        };
        rise.push(test.must || (test.fails && behind));
        at += 1;
    }
    rise
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_test_stands_in_its_stage_once() {
        assert_eq!(by_stage(vec![(0, 'a'), (0, 'b'), (2, 'c'), (3, 'd'), (3, 'e')]),
            [(0, vec!['a', 'b']), (2, vec!['c']), (3, vec!['d', 'e'])]);
        assert_eq!(by_stage(vec![(1, 'a')]), [(1, vec!['a'])]);
        assert!(by_stage(Vec::<(usize, char)>::new()).is_empty());
    }

    #[test]
    fn a_test_that_can_fail_holds_those_of_the_earlier_stages() {
        let tests = [(0, true), (0, false), (1, true), (1, true), (4, false), (4, true)];
        assert_eq!(held_before(&tests), [0, 0, 2, 2, 0, 4]);
        assert!(held_before(&[]).is_empty());
    }

    #[test]
    fn a_test_that_can_fail_rises_with_those_that_it_may_run_behind() {
        let of = |stage, must, fails| Rising { stage, must, fails };
        assert_eq!(rising(&[of(0, false, true), of(1, false, true), of(1, true, false), of(2, false, true), of(2, false, false)]),
            [false, true, true, true, false]);
        assert_eq!(rising(&[of(0, false, true), of(1, false, true)]), [false, false]);
    }
}
