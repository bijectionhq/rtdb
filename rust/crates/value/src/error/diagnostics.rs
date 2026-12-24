#![allow(unexpected_cfgs)]

use std::time::Duration;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Structured, typed diagnostics carried by an `Anomaly`.
/// `retry_after` sets the floor of a `Retry::Later` wait.
/// Unknown prior use of a key requires resolution before retry.
/// Limit and default outcome effect are facts of the kind.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub struct Diagnostics {
    pub retry_after: Option<Duration>,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))]
    pub(super) prior_use_unknown: bool,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub(super) busy_code: Option<String>,
}

impl Diagnostics {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.prior_use_unknown,
    ))]
    pub(super) fn prior_use_unknown(&self) -> bool {
        self.prior_use_unknown
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).prior_use_unknown,
            final(self).retry_after == old(self).retry_after,
            final(self).busy_code == old(self).busy_code,
    ))]
    pub(super) fn mark_prior_use_unknown(&mut self) {
        self.prior_use_unknown = true;
    }
}
