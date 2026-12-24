//! The sealed spans of a ledger after one more seal.
//!
//! The ends of the old spans and of the new one cut the lineages into stretches, and each stretch had one state. A stretch
//! that loses its seal lets a fenced writer in again. The Verus area is `fence_mark`.

#![allow(unexpected_cfgs)]

use super::mark::sealed_at;
#[cfg(verus_keep_ghost)]
use super::mark::sealed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lineages between two neighbouring cuts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stretch {
    /// The receipt of the seal that holds them.
    pub(super) old: Option<u64>,
    /// The new seal takes them.
    pub(super) covered: bool,
}

/// The stretches from `from` up to `to`, sealed under one receipt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Run {
    pub(super) from: usize,
    pub(super) to: usize,
    pub(super) at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The receipt of a stretch after the new seal.
pub(super) open spec fn after(stretch: Stretch, at: u64, join: bool) -> Option<u64> {
    if stretch.covered { Some(sealed(stretch.old, at, join)) } else { stretch.old }
}

pub(super) open spec fn covers(run: Run, stretch: int) -> bool { run.from <= stretch < run.to }

pub(super) open spec fn seals(runs: Seq<Run>, stretch: int) -> bool {
    exists|r: int| 0 <= r < runs.len() && covers(#[trigger] runs[r], stretch)
}

/// `runs` say exactly what holds for the first `n` stretches, in order and with no two that could be one.
pub(super) open spec fn describes(runs: Seq<Run>, stretches: Seq<Stretch>, n: int, at: u64, join: bool) -> bool {
    &&& forall|r: int| 0 <= r < runs.len() ==> (#[trigger] runs[r]).from < runs[r].to <= n
    &&& forall|r: int, i: int| 0 <= r < runs.len() && #[trigger] covers(runs[r], i)
        ==> after(stretches[i], at, join) == Some(runs[r].at)
    &&& forall|i: int| 0 <= i < n && after(#[trigger] stretches[i], at, join) is Some ==> seals(runs, i)
    &&& forall|r: int, s: int| 0 <= r < s < runs.len() ==> (#[trigger] runs[r]).to <= (#[trigger] runs[s]).from
    &&& forall|r: int, s: int| 0 <= r < runs.len() && s == r + 1 && s < runs.len()
        ==> (#[trigger] runs[r]).to < (#[trigger] runs[s]).from || runs[r].at != runs[s].at
}

}

/// The sealed runs of `stretches` after a seal at `at`.
#[cfg_attr(verus_keep_ghost, verifier::rlimit(60))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures describes(out@, stretches@, stretches@.len() as int, at, join)))]
pub(super) fn sealed_runs(stretches: &[Stretch], at: u64, join: bool) -> Vec<Run> {
    let mut runs: Vec<Run> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= stretches@.len(),
            describes(runs@, stretches@, next as int, at, join),
        decreases stretches@.len() - next,
    ))]
    while next < stretches.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = runs@; }
        let stretch = stretches[next];
        let held = if stretch.covered { Some(sealed_at(stretch.old, at, join)) } else { stretch.old };
        if let Some(held) = held {
            let from = match runs.pop() {
                Some(last) => {
                    if last.to == next && last.at == held {
                        last.from
                    } else {
                        runs.push(last);
                        next
                    }
                }
                None => next,
            };
            runs.push(Run { from, to: next + 1, at: held });
            #[cfg(verus_keep_ghost)]
            proof! {
                let end = runs@.len() - 1;
                assert forall|r: int| 0 <= r < end implies runs@[r] == before[r] by {}
                assert forall|i: int| 0 <= i < next + 1 && after(#[trigger] stretches@[i], at, join) is Some
                    implies seals(runs@, i) by
                {
                    if i == next {
                        assert(covers(runs@[end], i));
                    } else {
                        let r = choose|r: int| 0 <= r < before.len() && covers(#[trigger] before[r], i);
                        assert(covers(runs@[r], i));
                    }
                }
                assert forall|r: int, i: int| 0 <= r < runs@.len() && #[trigger] covers(runs@[r], i)
                    implies after(stretches@[i], at, join) == Some(runs@[r].at) by
                {
                    if r < end { assert(covers(before[r], i)); }
                    else if i != next { assert(covers(before[end], i)); }
                }
            }
        }
        next += 1;
    }
    runs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seal_keeps_every_old_one_and_joins_neighbours_of_one_receipt() {
        let stretch = |old, covered| Stretch { old, covered };
        let run = |from, to, at| Run { from, to, at };
        let held = [stretch(Some(3), false), stretch(Some(3), true), stretch(None, true), stretch(None, false), stretch(Some(9), false)];
        assert_eq!(sealed_runs(&held, 9, false), [run(0, 2, 3), run(2, 3, 9), run(4, 5, 9)]);
        assert_eq!(sealed_runs(&held, 9, true), [run(0, 1, 3), run(1, 3, 9), run(4, 5, 9)]);
        assert!(sealed_runs(&[stretch(None, false)], 9, false).is_empty());
    }
}
