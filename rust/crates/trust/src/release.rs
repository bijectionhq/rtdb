//! The authority to release one answer page to a client transport.
//!
//! Every handoff of answer bytes to a client transport consumes an [`AnswerRelease`] by value: the pgwire grant
//! handoff and the HTTP/2 connection egress admission. Its fields are private and Trust mints it only from an
//! authority the release-path checker (`verification/authz/policy.json`) reviews: an exact capability Permit consumed
//! after it advances, a configured account's read decision or an authenticated relay peer. The architecture record is
//! `dev/architecture/read.md`, "Answer release authority".

use std::{sync::Arc, time::Duration};

use logkeeper_effects::{Monotonic, SuspendSample, Tick};

/// The authority to put one answer page on a client transport, bounded by each window its authorities carry.
///
/// ```compile_fail,E0624
/// let _ = rtdb_trust::release::AnswerRelease::for_configured_read();
/// ```
///
/// ```compile_fail,E0451
/// let release = rtdb_trust::release::AnswerRelease { bounds: Vec::new() };
/// ```
///
/// ```compile_fail,E0624
/// fn mint(window: rtdb_trust::release::ReleaseWindow) { let _ = rtdb_trust::release::AnswerRelease::bounded(window); }
/// ```
#[must_use = "an answer release is consumed by the handoff it authorizes"]
pub struct AnswerRelease {
    bounds: Vec<ReleaseWindow>,
}

/// The transport window one consumed authority leaves: `allowance` from one scheduling tick and, read beside it, the
/// clock that counts a host suspend ([`SuspendSample`]): the wall clock for an authority whose end is a wall-defined
/// instant, the port's suspend-counting clock for a relayed answer, which no wall clock reads.
pub struct ReleaseWindow {
    pub sampled: Tick,
    pub clock: SuspendSample,
    pub allowance: Duration,
    pub(crate) relay_owner: Option<Arc<dyn Monotonic>>,
}

impl ReleaseWindow {
    /// A relay count only has meaning on the port which received the reply.
    pub fn applies_to(&self, port: &Arc<dyn Monotonic>) -> bool {
        self.relay_owner.as_ref().is_none_or(|owner| Arc::ptr_eq(owner, port))
    }
}

impl AnswerRelease {
    pub(crate) fn bounded(window: ReleaseWindow) -> Self {
        Self { bounds: vec![window] }
    }

    /// Mints a configured release inside the reviewed account and fence enrollment consumers.
    /// A configured grant carries no window of its own, so the release is live for as long as the handoff's grant.
    /// The release-path checker treats this mint as a release effect, admitted only inside those reviewed consumers.
    pub(crate) fn for_configured_read() -> Self {
        Self { bounds: Vec::new() }
    }

    /// Consumes the serving connection's proof for this answer, judged by the keeper witness the answer carries
    /// (Lean `Logkeeper.WitnessedTime.Relay`): the origin's witness carried forward by the true time this host's count
    /// since its `anchor` (sampled before it sent the request) can stand for, released only while Logkeeper's rule
    /// says "not yet", and only while the peer's certificate, a catalog
    /// `Credential` pending at its `not_after`, is live on that same carried witness
    /// ([`rtdb_domain::relay::release_allowance`], Lean `Logkeeper.Catalog.Credential.relay_use_precedes_end`).
    /// No host wall clock judges the answer or the certificate's end, and no relay hop re-arms its origin's window.
    /// The window is monotonic-only (`SuspendSample::ThroughSuspend`), at most one local thirty-second answer window,
    /// and `None` on a port that cannot count a host suspend.
    #[cfg(feature = "relay")]
    pub fn relayed(
        peer: rtdb_identity::network_caps::RelayPeer, witness: &rtdb_domain::relay::relay_witness::RelayWitness,
        anchor: &logkeeper_effects::RelayAnchor, monotonic: &Arc<dyn Monotonic>,
    ) -> Option<Self> {
        let (sampled, through_suspend, counted) = anchor.observe(monotonic)?;
        let allowance = rtdb_domain::relay::release_allowance(witness, counted, peer.credential_fence_us())?
            .min(Duration::from_secs(30));
        Some(Self::bounded(ReleaseWindow { sampled, clock: SuspendSample::ThroughSuspend(through_suspend), allowance, relay_owner: Some(Arc::clone(monotonic)) }))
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

    use logkeeper_effects::{SuspendSample, Tick, WallTime};

    use super::{AnswerRelease, ReleaseWindow};

    fn window(sampled: Tick, allowance: u64) -> ReleaseWindow {
        ReleaseWindow { sampled, clock: SuspendSample::Wall(WallTime::from_micros(1)), allowance: Duration::from_secs(allowance), relay_owner: None }
    }

    #[test]
    fn a_joint_release_keeps_every_window_of_both_authorities() {
        let at = Tick::from_std(std::time::Instant::now());
        let joint = AnswerRelease::bounded(window(at, 5)).and(AnswerRelease::for_configured_read()).and(AnswerRelease::bounded(window(at, 2)));
        let fields = |w: &ReleaseWindow| (w.sampled, w.clock, w.allowance);
        let expected = [fields(&window(at, 5)), fields(&window(at, 2))];
        assert_eq!(joint.windows().iter().map(fields).collect::<Vec<_>>(), expected);
        assert_eq!(joint.into_bounds().iter().map(fields).collect::<Vec<_>>(), expected);
    }

    #[test]
    fn a_configured_release_carries_no_window() {
        assert!(AnswerRelease::for_configured_read().into_bounds().is_empty());
    }
}
