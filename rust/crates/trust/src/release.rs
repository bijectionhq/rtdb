//! The authority to release one answer page to a client transport.
//!
//! Every handoff of answer bytes to a client transport consumes an [`AnswerRelease`] by value: the pgwire grant
//! handoff and the HTTP/2 connection egress admission. Its fields are private and Trust mints it only from an
//! authority the release-path checker (`verification/authz/policy.json`) reviews: an exact capability Permit consumed
//! after it advances, or a configured account's read decision. The architecture record is
//! `dev/architecture/read.md`, "Answer release authority".

use std::time::Duration;

use rtdb_effects::{Tick, WallTime};

/// The authority to put one answer page on a client transport, bounded by each window its authorities carry.
#[must_use = "an answer release is consumed by the handoff it authorizes"]
pub struct AnswerRelease {
    bounds: Vec<ReleaseWindow>,
}

/// The transport window one consumed authority leaves: `allowance` from one monotonic and wall clock sample.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReleaseWindow {
    pub sampled: Tick,
    pub wall: WallTime,
    pub allowance: Duration,
}

impl AnswerRelease {
    pub(crate) fn bounded(window: ReleaseWindow) -> Self {
        Self { bounds: vec![window] }
    }

    /// Mints the release of a configured account's read, which `rtdb-auth`'s `ConfiguredRead` consumes to call.
    /// A configured grant carries no window of its own, so the release is live for as long as the handoff's grant.
    /// The release-path checker treats this mint as a release effect, admitted only inside that reviewed consumer.
    pub fn for_configured_read() -> Self {
        Self { bounds: Vec::new() }
    }

    /// The release of one page that reads under both `self` and `other`, bounded by every window of each.
    pub fn and(mut self, other: Self) -> Self {
        self.bounds.extend(other.bounds);
        self
    }

    /// The windows this release would bound its transport by, without consuming it.
    pub fn windows(&self) -> &[ReleaseWindow] {
        &self.bounds
    }

    /// Consumes the release into the windows its transport must not outlive.
    pub fn into_bounds(self) -> Vec<ReleaseWindow> {
        self.bounds
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::{Tick, WallTime};

    use super::{AnswerRelease, ReleaseWindow};

    fn window(sampled: Tick, allowance: u64) -> ReleaseWindow {
        ReleaseWindow { sampled, wall: WallTime::from_micros(1), allowance: Duration::from_secs(allowance) }
    }

    #[test]
    fn a_joint_release_keeps_every_window_of_both_authorities() {
        let at = Tick::from_std(std::time::Instant::now());
        let joint = AnswerRelease::bounded(window(at, 5)).and(AnswerRelease::for_configured_read()).and(AnswerRelease::bounded(window(at, 2)));
        assert_eq!(joint.windows(), [window(at, 5), window(at, 2)]);
        assert_eq!(joint.into_bounds(), vec![window(at, 5), window(at, 2)]);
    }

    #[test]
    fn a_configured_release_carries_no_window() {
        assert!(AnswerRelease::for_configured_read().into_bounds().is_empty());
    }
}
