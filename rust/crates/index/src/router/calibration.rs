//! Activation identity and the conditions under which a calibration may narrow a probe.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::router_rules;

/// Exact neighbour ranks on a bounded sample at one generation's activation cut.
/// Each trial records the probe-order position of each exact cosine neighbour's leaf.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct RouterCalibration {
    pub(super) activated_at: Version,
    pub(super) trials: Vec<Vec<u16>>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl RouterCalibration {
    pub closed spec fn cut(self) -> u64 { self.activated_at.0 }

    pub closed spec fn measured(self) -> bool { self.trials@.len() > 0 }

    /// Every trial before `past` meets recall on at most the first `limit` neighbours.
    #[verifier::opaque]
    spec fn all_met(self, past: int, limit: usize, bits: u64, cells: int) -> bool
        decreases past,
    {
        if past <= 0 { true } else {
            let trial = self.trials@[past - 1]@;
            let count = if limit < trial.len() { limit as int } else { trial.len() as int };
            self.all_met(past - 1, limit, bits, cells)
                && router_rules::meets_recall(trial.subrange(0, count), bits, cells)
        }
    }

    pub(super) closed spec fn enough(self, limit: usize, bits: u64, leaves: usize, cells: int) -> bool {
        if self.measured() && limit > 0 && 0 < bits <= 0x3ff0_0000_0000_0000 {
            self.all_met(self.trials@.len() as int, limit, bits, cells)
        } else {
            leaves <= cells
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RouterCalibration {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.cut()))]
    pub fn activated_at(&self) -> Version { self.activated_at }

    /// This calibration without its trials, so [`Self::cells`] asks for every leaf.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.cut() == self.cut(), !out.measured(),
    ))]
    pub fn without_trials(self) -> Self {
        Self { activated_at: self.activated_at, trials: Vec::new() }
    }

    /// Positive binary64 values through one have unsigned encodings in the interval (0, 1.0.to_bits()].
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> self.measured() && limit > 0 && 0 < bits <= 0x3ff0_0000_0000_0000,
    ))]
    pub(super) fn uses_trials(&self, limit: usize, bits: u64) -> bool {
        !self.trials.is_empty() && limit != 0 && bits != 0 && bits <= 0x3ff0_0000_0000_0000
    }

    /// The smallest budget sufficient for every trial, or all leaves when calibration cannot be used.
    #[allow(clippy::indexing_slicing, reason = "The loop guard bounds the trial index.")]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|cells: int| 0 <= cells ==>
            (#[trigger] self.enough(limit, bits, leaves, cells) <==> out <= cells),
    ))]
    pub(super) fn cell_budget(&self, limit: usize, bits: u64, leaves: usize) -> usize {
        if !self.uses_trials(limit, bits) { return leaves; }
        let mut budget = 0usize;
        let mut at = 0usize;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: int| #[trigger] self.all_met(0, limit, bits, cells) by {
                reveal(RouterCalibration::all_met);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.trials@.len(),
                0 < bits <= 0x3ff0_0000_0000_0000,
                forall|cells: int| 0 <= cells ==>
                    (#[trigger] self.all_met(at as int, limit, bits, cells) <==> budget <= cells),
            decreases self.trials@.len() - at,
        ))]
        while at < self.trials.len() {
            let trial = &self.trials[at];
            let count = if limit < trial.len() { limit } else { trial.len() };
            let (nearest, _) = trial.as_slice().split_at(count);
            let needed = router_rules::trial_cells(nearest, bits);
            let next = if needed > budget { needed } else { budget };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(nearest@ =~= trial@.subrange(0, count as int));
                assert forall|cells: int| 0 <= cells implies
                    (#[trigger] self.all_met(at + 1, limit, bits, cells) <==> next <= cells) by {
                    reveal(RouterCalibration::all_met);
                    assert(self.all_met(at as int, limit, bits, cells) == (budget <= cells));
                    assert(router_rules::meets_recall(nearest@, bits, cells) == (needed <= cells));
                }
            }
            budget = next;
            at += 1;
        }
        budget
    }
}
