#![allow(unexpected_cfgs)]

use std::time::Duration;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Structured, typed diagnostics carried by an `Anomaly`.
/// `retry_after` sets the floor of a `Retry::Later` wait.
/// Unknown prior use of a key requires resolution before retry.
/// Limit and default outcome effect are facts of the kind.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub struct Diagnostics {
    pub retry_after: Option<Duration>,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))]
    pub(super) prior_use_unknown: bool,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    pub(super) busy_code: Option<String>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Diagnostics {
    pub closed spec fn retry_after_spec(self) -> Option<Duration> { self.retry_after }

    pub closed spec fn blank(self) -> bool {
        self.retry_after is None && !self.prior_use_unknown && self.busy_code is None
    }

    pub(super) proof fn blank_fields(&self)
        ensures self.blank() == (self.retry_after is None && !self.prior_use_unknown && self.busy_code is None),
    {}
}
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on fresh diagnostics.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Diagnostics {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.blank()))]
    fn default() -> Self {
        Self { retry_after: None, prior_use_unknown: false, busy_code: None }
    }
}

impl Diagnostics {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.retry_after_spec(),
    ))]
    pub(super) fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).retry_after_spec() == Some(retry_after),
            final(self).prior_use_unknown == old(self).prior_use_unknown,
            final(self).busy_code == old(self).busy_code,
    ))]
    pub(super) fn set_retry_after(&mut self, retry_after: Duration) {
        self.retry_after = Some(retry_after);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(self).busy_code,
            final(self).retry_after_spec() == old(self).retry_after_spec(),
            final(self).prior_use_unknown == old(self).prior_use_unknown,
            final(self).busy_code is None,
    ))]
    pub(super) fn take_busy_code(&mut self) -> Option<String> {
        self.busy_code.take()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).retry_after_spec() == old(self).retry_after_spec(),
            final(self).prior_use_unknown == old(self).prior_use_unknown,
            final(self).busy_code == busy_code,
    ))]
    pub(super) fn set_busy_code(&mut self, busy_code: Option<String>) {
        self.busy_code = busy_code;
    }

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
