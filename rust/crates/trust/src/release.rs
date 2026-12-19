//! The authority to release one answer page to a client transport.
//!
//! Every handoff of answer bytes to a client transport consumes an [`AnswerRelease`] by value: the pgwire grant
//! handoff and the HTTP/2 connection egress admission. Its fields are private and Trust mints it only from an
//! authority the release-path checker (`verification/authz/policy.json`) reviews: an exact capability Permit consumed
//! after it advances, a configured account's read decision or an authenticated relay peer. The architecture record is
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

    /// Mints a configured release inside the reviewed account and fence enrollment consumers.
    /// A configured grant carries no window of its own, so the release is live for as long as the handoff's grant.
    /// The release-path checker treats this mint as a release effect, admitted only inside those reviewed consumers.
    pub fn for_configured_read() -> Self {
        Self { bounds: Vec::new() }
    }

    /// Consumes the serving connection's proof for this answer. Neither the wire deadline nor
    /// either certificate clock can extend the local thirty-second answer window.
    /// The wall time left before the wire deadline is counted out on the monotonic clock at the slowest rate X-5 admits
    /// ([`rtdb_effects::within_true_span`]), so a write in progress, which ends only on that clock, still ends by the
    /// wire deadline up to this host's wall clock error: no relay hop re-arms its origin's window.
    #[cfg(feature = "relay")]
    pub fn relayed(
        peer: rtdb_identity::network_caps::RelayPeer, until_nanos: u64, sampled: Tick, wall: WallTime,
    ) -> Option<Self> {
        let (deadline, not_after) = peer.into_bounds();
        let until = std::time::UNIX_EPOCH.checked_add(Duration::from_nanos(until_nanos))?;
        let left = WallTime::from_system_time(until.min(not_after)).duration_since(wall)?;
        let allowance = rtdb_effects::within_true_span(left)
            .min(deadline.checked_duration_since(sampled)?)
            .min(Duration::from_secs(30));
        if allowance.is_zero() || wall == WallTime::MIN || wall == WallTime::MAX {
            return None;
        }
        Some(Self::bounded(ReleaseWindow { sampled, wall, allowance }))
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
