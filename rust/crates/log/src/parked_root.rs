//! The root that a park seals, and the end of the log that it was compared with.
//!
//! A head that goes `Cold` names one position and the keeper chain there, and the keepers may then drop the records
//! below it. So the end is compared first: a park compares the end that its fence recovered with the image that the
//! root was cut from, and a restore compares the packet that holds its record with that record's own acknowledgement.
//! The receipt of a restore keeps that second comparison with its evidence ([`KeptEnd`]).
//! Only those two comparisons make a [`ComparedEnd`], and every seal that parks takes one inside a [`ParkedRoot`].

use bytes::Bytes;
use logkeeper::seal_plan::{FenceRecovery, RecoveredTip};
use logkeeper_contract::{
    BatchSeal, Checkpoint, CheckpointEvidence, Cut, Digest32, FenceCertificate, EvidenceVerifier, Lsn, NO_ROOT, Next, ReadResult,
    SegmentId, SegmentRef,
};
use rtdb_value::error::Result;

use crate::database_scope::{DatabaseLog, fenced_end};
use crate::segment_log::ImageEnd;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closing;

use closing::{Fence, Packet, Place};

/// The end of a segment and the keeper chain there, as a fence certificate that holds a quorum of signed replies gives
/// them ([`fenced_end`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveredEnd {
    segment: SegmentId,
    base: Lsn,
    end: Lsn,
    chain: Digest32,
}

impl RecoveredEnd {
    pub fn of(verifier: &dyn EvidenceVerifier, segment: &SegmentRef, certificate: FenceCertificate) -> Result<Self> {
        let (end, chain) = fenced_end(verifier, segment, certificate)?;
        Ok(Self { segment: segment.id, base: segment.genesis.base, end, chain })
    }

    pub fn end(&self) -> Lsn { self.end }

    /// This end, when `image` can hold the records up to it ([`ImageEnd::admits_end`]).
    pub fn compared(self, image: &ImageEnd) -> Option<ComparedEnd> {
        image.admits_end(self.segment, self.base, self.end, &self.chain)
            .then_some(ComparedEnd { through: self.end, chain: self.chain })
    }
}

/// An end of the log, and the keeper chain there, that a park or a restore compared before it cut or sealed a root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComparedEnd {
    through: Lsn,
    chain: Digest32,
}

impl ComparedEnd {
    pub fn through(&self) -> Lsn { self.through }

    pub fn chain(&self) -> Digest32 { self.chain }

    /// An end that a test names itself, with no comparison.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn assumed(through: Lsn, chain: Digest32) -> Self { Self { through, chain } }
}

impl DatabaseLog {
    /// The end of the one-record packet that a restore committed on `segment` at `at`, with its seal. The keepers' seal
    /// must follow `previous`, end at `at` and stand on `chain`, the chain that the acknowledgement and the fence gave.
    /// `None` when it differs.
    pub async fn restored_end(
        &self, segment: &SegmentRef, previous: Lsn, at: Lsn, chain: Digest32,
    ) -> ReadResult<Option<(ComparedEnd, BatchSeal)>> {
        let seal = self.segments.seal_holding(segment, at).await?;
        let packet = Packet { previous_last: seal.previous_last.0, last: seal.last.0, fenced_chain: seal.chain == chain };
        if !closing::is_the_packet(packet, Place { previous: previous.0, at: at.0 }) { return Ok(None); }
        Ok(Some((ComparedEnd { through: at, chain }, seal)))
    }
}

/// The end of a restore's private segment as the restore's receipt keeps it: the restore's packet with the writer's signature,
/// and the fence that closed the segment over it with a quorum's. With it the restore is parked without asking those keepers
/// again. It is a sealed checkpoint that names no root, so Logkeeper's own rule checks it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptEnd {
    end: ComparedEnd,
    seal: BatchSeal,
    fence: Checkpoint,
}

impl KeptEnd {
    /// `None` when `fence` is not a quorum's fence of `segment` over the one packet that follows `previous` and ends at `at`.
    /// `evident` judges the replies of the fence, as fresh or as kept evidence.
    fn of(
        segment: &SegmentRef, previous: Lsn, at: Lsn, fence: Checkpoint, evident: impl FnOnce(&Checkpoint) -> bool,
    ) -> Option<Self> {
        let CheckpointEvidence::Sealed { genesis, tip: Some(seal), .. } = &fence.evidence else { return None };
        let seal = *seal;
        let closing = Fence {
            rooted: fence.has_root(), own_segment: *genesis == segment.genesis.header(), through: fence.through.0,
        };
        let packet = Packet { previous_last: seal.previous_last.0, last: seal.last.0, fenced_chain: seal.chain == fence.chain };
        let closes = closing::closes(closing, packet, Place { previous: previous.0, at: at.0 });
        (closes && evident(&fence)).then_some(Self { end: ComparedEnd { through: at, chain: seal.chain }, seal, fence })
    }

    pub fn end(&self) -> ComparedEnd { self.end }

    pub fn seal(&self) -> BatchSeal { self.seal }

    pub fn bytes(&self) -> Vec<u8> { self.fence.bytes() }

    /// What Logkeeper's plan of a park takes from a fence that it ran itself.
    pub(crate) fn recovery(&self) -> Option<FenceRecovery> {
        let CheckpointEvidence::Sealed { fence_certificate, .. } = &self.fence.evidence else { return None };
        Some(FenceRecovery {
            cut: Cut { through: self.end.through, chain: self.end.chain, last_masking: self.fence.last_masking },
            tip: RecoveredTip::Latest(Some(self.seal)),
            certificate: fence_certificate.clone(),
        })
    }
}

impl DatabaseLog {
    /// The compared `end` of a restore's `segment`, with the evidence that a receipt keeps.
    /// Fresh evidence: the fence of this restore.
    pub fn keep_end(
        &self, segment: &SegmentRef, end: ComparedEnd, seal: BatchSeal, certificate: FenceCertificate,
    ) -> Option<KeptEnd> {
        let fence = Checkpoint::sealed(
            segment, end.through, end.chain, NO_ROOT, segment.genesis.masking_base, certificate, Some(seal),
        );
        KeptEnd::of(segment, seal.previous_last, end.through, fence, |fence| {
            fence.verify_evidence_now(self.verifier.now()).is_ok()
        })
    }

    /// The end that a restore's receipt keeps, checked again for `segment` as if the fence had just answered.
    /// Kept evidence.
    pub fn kept_end(&self, segment: &SegmentRef, previous: Lsn, at: Lsn, kept: &[u8]) -> Option<KeptEnd> {
        KeptEnd::of(segment, previous, at, Checkpoint::decode(kept)?, |fence| {
            fence.verify_evidence(self.verifier.as_ref()).is_ok()
        })
    }
}

/// What a park seals: the encoded root, exact at an end that was compared.
///
/// This crate cannot read the root's bytes, so [`Self::cut`] takes their position from the caller. Only the writer's
/// `CutRoot::park` calls it, on a root that only the writer cuts, and a source rule refuses any other caller.
#[derive(Clone, Debug)]
pub struct ParkedRoot {
    root: Bytes,
    last_masking: Lsn,
    end: ComparedEnd,
}

impl ParkedRoot {
    /// `None` when `root`, exact at `through`, was cut at another position than `end`.
    pub fn cut(root: Bytes, through: Lsn, last_masking: Lsn, end: ComparedEnd) -> Option<Self> {
        closing::ends_there(through.0, end.through.0).then_some(Self { root, last_masking, end })
    }

    pub(crate) fn through(&self) -> Lsn { self.end.through }

    /// The seal that parks the head on this root. The log gives the root its basis.
    pub(crate) fn into_next(self) -> Next {
        Next::Park { root: self.root, through: self.end.through, chain: self.end.chain, last_masking: self.last_masking }
    }

    /// A root that a test parks on with no comparison.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn assumed(root: Bytes, through: Lsn, chain: Digest32, last_masking: Lsn) -> Self {
        Self { root, last_masking, end: ComparedEnd::assumed(through, chain) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHAIN: Digest32 = [7; 32];

    fn recovered(end: u64) -> RecoveredEnd { RecoveredEnd { segment: SegmentId(3), base: Lsn(4), end: Lsn(end), chain: CHAIN } }

    #[test]
    fn a_fence_is_compared_with_the_image_before_it_can_park() {
        assert_eq!(recovered(6).compared(&ImageEnd::Opened), Some(ComparedEnd { through: Lsn(6), chain: CHAIN }));
        assert_eq!(recovered(6).compared(&ImageEnd::Unnamed), None, "no packet names what this image took");
        assert!(recovered(3).compared(&ImageEnd::Unnamed).is_some(), "a segment that ends below its base holds no record");
    }

    #[test]
    fn a_root_parks_only_at_the_end_that_was_compared() {
        let end = ComparedEnd::assumed(Lsn(6), CHAIN);
        assert!(ParkedRoot::cut(Bytes::new(), Lsn(5), Lsn(0), end).is_none());
        let next = ParkedRoot::cut(Bytes::from_static(b"root"), Lsn(6), Lsn(2), end).unwrap().into_next();
        assert!(matches!(next, Next::Park { through: Lsn(6), chain: CHAIN, last_masking: Lsn(2), .. }));
    }
}
