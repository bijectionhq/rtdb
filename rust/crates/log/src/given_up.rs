//! The permission to return a hidden head to its parked base over a restore that reserved a segment.
//!
//! A wrong value drops a restore whose record may stand. So a declared loss makes one from its verified certificate, a settled
//! restore gives its own decision for one, and `RestoreClaim::give_up` takes it by value.

use {logkeeper_contract::{HeadVersion, EvidenceVerifier}, logkeeper_proto::{LossCertificate, Cause, SegmentRef}};

use crate::database_scope::Decided;

#[must_use]
pub(crate) struct GivenUp(());

impl GivenUp {
    /// The restore's own `segment` is lost: Logkeeper's rule accepts `certificate` for it.
    /// Fresh evidence: the round that this call made.
    pub(crate) fn by_loss(
        certificate: &LossCertificate, segment: &SegmentRef, version: HeadVersion, verifier: &dyn EvidenceVerifier,
    ) -> Result<Self, Cause> {
        certificate.verify(segment, version, verifier.now()).map(|()| Self(()))
    }

    /// The restore was settled before, and its holder ends it.
    pub(crate) fn by_decision(_: Decided) -> Self { Self(()) }

    #[cfg(test)]
    pub(crate) fn assumed() -> Self { Self(()) }
}
