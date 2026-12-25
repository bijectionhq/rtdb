//! Which relationship of a join runs next. One that ran before a relation it reads would match nothing, and its rows would be
//! missing.
//!
//! `verification/verus/run_order` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A relationship: how much it widens its input, and the relationships that run before it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Step {
    pub widens: u8,
    pub needs: Vec<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The relationship has not run, and all that it needs has.
pub(super) open spec fn may_run(steps: Seq<Step>, ran: Seq<usize>, at: int) -> bool {
    &&& forall|i: int| 0 <= i < ran.len() ==> #[trigger] ran[i] != at
    &&& forall|n: int| 0 <= n < steps[at].needs@.len() ==> has_run(ran, #[trigger] steps[at].needs@[n])
}

pub open spec fn has_run(ran: Seq<usize>, at: usize) -> bool { exists|i: int| 0 <= i < ran.len() && #[trigger] ran[i] == at }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_run(ran@, at)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
fn holds(ran: &[usize], at: usize) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= ran@.len(), forall|i: int| 0 <= i < next ==> #[trigger] ran@[i] != at,
        decreases ran@.len() - next,
    ))]
    while next < ran.len() {
        if ran[next] == at { return true; }
        next += 1;
    }
    false
}

/// Whether the relationship at `at` can run now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < steps@.len(),
    ensures out == may_run(steps@, ran@, at as int),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
fn ready(steps: &[Step], ran: &[usize], at: usize) -> bool {
    if holds(ran, at) {
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = choose|i: int| 0 <= i < ran@.len() && #[trigger] ran@[i] == at;
            assert(ran@[i] == at);
        }
        return false;
    }
    let needs = &steps[at].needs;
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at < steps@.len(), needs@ == steps@[at as int].needs@, next <= needs@.len(),
            forall|n: int| 0 <= n < next ==> has_run(ran@, #[trigger] needs@[n]),
        decreases needs@.len() - next,
    ))]
    while next < needs.len() {
        if !holds(ran, needs[next]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!has_run(ran@, steps@[at as int].needs@[next as int])); }
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(!has_run(ran@, at)); }
    true
}

/// The relationship to run after those of `ran`: of all that can run, the first of those that widen their input least. None
/// where no other can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(at) => at < steps@.len() && may_run(steps@, ran@, at as int)
            && forall|other: int| 0 <= other < steps@.len() && #[trigger] may_run(steps@, ran@, other)
                ==> steps@[at as int].widens < steps@[other].widens || (steps@[at as int].widens == steps@[other].widens && at <= other),
        None => forall|at: int| 0 <= at < steps@.len() ==> !#[trigger] may_run(steps@, ran@, at),
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn next(steps: &[Step], ran: &[usize]) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= steps@.len(),
            match best {
                Some(best) => best < at && may_run(steps@, ran@, best as int)
                    && forall|other: int| 0 <= other < at && #[trigger] may_run(steps@, ran@, other)
                        ==> steps@[best as int].widens < steps@[other].widens
                            || (steps@[best as int].widens == steps@[other].widens && best <= other),
                None => forall|other: int| 0 <= other < at ==> !#[trigger] may_run(steps@, ran@, other),
            },
        decreases steps@.len() - at,
    ))]
    while at < steps.len() {
        let better = match best { Some(best) => steps[at].widens < steps[best].widens, None => true };
        if better && ready(steps, ran, at) { best = Some(at); }
        at += 1;
    }
    best
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_relationship_waits_for_what_it_needs() {
        let step = |widens, needs: &[usize]| Step { widens, needs: needs.to_vec() };
        let steps = [step(2, &[]), step(0, &[0]), step(1, &[])];
        assert_eq!([next(&steps, &[]), next(&steps, &[2]), next(&steps, &[2, 0]), next(&steps, &[2, 0, 1])], [Some(2), Some(0), Some(1), None]);
        assert_eq!(next(&[step(0, &[1]), step(0, &[0])], &[]), None);
    }
}
