//! The bounds that the summary of a cold manifest keeps for all its runs.
//!
//! A read opens a manifest only where the bounds of its summary may hold what it looks for, so a run outside them is never
//! read. The Verus area `cold_skip` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bounds of one run, or of several together.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Span {
    pub(super) least_from: i64,
    pub(super) most_from: i64,
    pub(super) least_recency: i64,
    pub(super) recency: i64,
    /// The newest erase that every run has settled.
    pub(super) settled: u64,
    /// The newest version at which a run ends.
    pub(super) through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Span {
    /// These bounds hold for the run whose own bounds are `run`.
    pub(super) open spec fn encloses(self, run: Self) -> bool {
        &&& self.least_from <= run.least_from && run.most_from <= self.most_from
        &&& self.least_recency <= run.least_recency && run.recency <= self.recency
        &&& self.settled <= run.settled
        &&& run.through <= self.through
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Span {
    /// The bounds of both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.encloses(self), out.encloses(other),
        out.settled == self.settled || out.settled == other.settled,
        out.through == self.through || out.through == other.through,
    ))]
    fn joined(self, other: Self) -> Self {
        Self {
            least_from: if other.least_from < self.least_from { other.least_from } else { self.least_from },
            most_from: if self.most_from < other.most_from { other.most_from } else { self.most_from },
            least_recency: if other.least_recency < self.least_recency { other.least_recency } else { self.least_recency },
            recency: if self.recency < other.recency { other.recency } else { self.recency },
            settled: if other.settled < self.settled { other.settled } else { self.settled },
            through: if self.through < other.through { other.through } else { self.through },
        }
    }

    /// The bounds of all `runs`, or none where there is no run. Some run has settled no later erase than all have, and some run
    /// ends at `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            None => runs@.len() == 0,
            Some(all) => {
                &&& forall|i: int| 0 <= i < runs@.len() ==> all.encloses(#[trigger] runs@[i])
                &&& exists|i: int| 0 <= i < runs@.len() && (#[trigger] runs@[i]).settled == all.settled
                &&& exists|i: int| 0 <= i < runs@.len() && (#[trigger] runs@[i]).through == all.through
            }
        },
    ))]
    pub(super) fn of_all(runs: &[Self]) -> Option<Self> {
        if runs.is_empty() { return None; }
        let mut all = runs[0];
        let mut next = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= next <= runs@.len(),
                forall|i: int| 0 <= i < next ==> all.encloses(#[trigger] runs@[i]),
                exists|i: int| 0 <= i < next && (#[trigger] runs@[i]).settled == all.settled,
                exists|i: int| 0 <= i < next && (#[trigger] runs@[i]).through == all.through,
            decreases runs@.len() - next,
        ))]
        while next < runs.len() {
            all = all.joined(runs[next]);
            next += 1;
        }
        Some(all)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_bounds_of_all_runs_hold_for_the_first_and_the_last() {
        let run = |least_from, most_from, least_recency, recency, settled, through| Span { least_from, most_from, least_recency, recency, settled, through };
        let runs = [run(5, 6, 5, 9, 4, 20), run(1, 3, 2, 30, 7, 10), run(4, 8, 4, 8, 3, 15)];
        assert_eq!(Span::of_all(&runs), Some(run(1, 8, 2, 30, 3, 20)));
        assert_eq!(Span::of_all(&runs[1..2]), Some(runs[1]));
        assert_eq!(Span::of_all(&[]), None);
    }
}
