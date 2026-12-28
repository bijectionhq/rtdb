//! Activation identity and the conditions under which a calibration may narrow a probe.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exact neighbour ranks on a bounded sample at one generation's activation cut.
/// Each trial records the probe-order position of each exact cosine neighbour's leaf.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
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
}
