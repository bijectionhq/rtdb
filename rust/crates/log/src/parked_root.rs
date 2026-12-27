//! The root that a park seals, and the end of the log that it was compared with.
//!
//! A sealed head names one position and the keeper chain there, and the keepers may then drop the records
//! below it. So the end is compared first: a park compares the end that its fence recovered with the image that the
//! root was cut from, and a restore compares the packet that holds its record with that record's own acknowledgement.
//! The receipt of a restore keeps that second comparison with its evidence ([`KeptEnd`]).
//! Only those two comparisons make a [`ComparedEnd`], and every seal that parks takes one inside a [`ParkedRoot`].

use {logkeeper_contract::{BatchSeal, Checkpoint, CheckpointEvidence, Digest32, FenceCertificate, EvidenceVerifier, Lsn, NO_ROOT, SegmentId}, logkeeper_proto::{Next, ReadResult, SealedCut, SegmentRef}};
use rtdb_value::error::Result;

use crate::database_scope::{DatabaseLog, fenced_end, kept_fenced_end};
use crate::proven_root::ProvenRoot;
use crate::segment_log::ImageEnd;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rewind_step;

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
        let seal = self.segments().seal_holding(segment, at).await?;
        let packet = Packet { previous_last: seal.previous_last.0, last: seal.last.0, fenced_chain: seal.chain == chain };
        if !closing::is_the_packet(packet, Place { previous: previous.0, at: at.0 }) { return Ok(None); }
        Ok(Some((ComparedEnd { through: at, chain }, seal)))
    }
}

/// The one packet of a restore, bound to the quorum fence that closed the private segment over it. It is what the receipt
/// of the restore keeps. The park itself fences the segment again: a fenced segment ends where it did, so both give one end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptEnd {
    end: ComparedEnd,
    seal: BatchSeal,
    /// The fence, as a checkpoint that names no root.
    fence: Checkpoint,
}

impl KeptEnd {
    /// Match the authenticated cut to this restore's segment and packet.
    fn of(segment: &SegmentRef, previous: Lsn, at: Lsn, fence: Checkpoint) -> Option<Self> {
        let CheckpointEvidence::Sealed { genesis, tip: Some(seal), .. } = &fence.evidence else { return None };
        let seal = *seal;
        let closing = Fence { own_segment: *genesis == segment.genesis.header(), through: fence.through.0 };
        let packet = Packet { previous_last: seal.previous_last.0, last: seal.last.0, fenced_chain: seal.chain == fence.chain };
        closing::closes(closing, packet, Place { previous: previous.0, at: at.0 })
            .then_some(Self { end: ComparedEnd { through: at, chain: seal.chain }, seal, fence })
    }

    pub fn end(&self) -> ComparedEnd { self.end }

    pub fn seal(&self) -> BatchSeal { self.seal }

    pub fn bytes(&self) -> Vec<u8> { self.fence.bytes() }
}

impl DatabaseLog {
    /// The compared `end` of a restore's `segment`, with the evidence that a receipt keeps. The fence is of this moment, so
    /// only live trust vouches for it.
    pub fn keep_end(
        &self, segment: &SegmentRef, end: ComparedEnd, seal: BatchSeal, certificate: FenceCertificate,
    ) -> Option<KeptEnd> {
        if fenced_end(self.verifier.as_ref(), segment, certificate.clone()).ok()? != (end.through, end.chain) { return None; }
        let fence = Checkpoint::sealed(segment.genesis.header(), end.through, end.chain, NO_ROOT, certificate, Some(seal));
        fence.verify_evidence_now(self.verifier.now()).ok()?;
        KeptEnd::of(segment, seal.previous_last, end.through, fence)
    }

    /// Reopen the stored end under the trust anchors for retained evidence.
    pub fn kept_end(&self, segment: &SegmentRef, previous: Lsn, at: Lsn, kept: &[u8]) -> Option<KeptEnd> {
        let fence = Checkpoint::decode(kept)?;
        let CheckpointEvidence::Sealed { fence_certificate, .. } = &fence.evidence else { return None };
        let recovered = kept_fenced_end(self.verifier.as_ref(), segment, fence_certificate).ok()?;
        if recovered != (fence.through, fence.chain) { return None; }
        fence.verify_evidence(self.verifier.as_ref()).ok()?;
        KeptEnd::of(segment, previous, at, fence)
    }
}

/// What a park seals: the digest of a root that was read back, exact at an end that was compared, and the masking frontier
/// that the head shows with it.
///
/// Only the writer's `CutRoot::store` calls [`Self::cut`], on a root that only the writer cuts, and a source rule refuses any
/// other caller.
#[derive(Clone, Debug)]
pub struct ParkedRoot {
    opaque_root_digest: Digest32,
    last_masking: Lsn,
    end: ComparedEnd,
}

impl ParkedRoot {
    /// `None` when `root` was cut at another position than `end`, or over another chain.
    pub fn cut(root: &ProvenRoot, last_masking: Lsn, end: ComparedEnd) -> Option<Self> {
        let cut = root.cut();
        closing::ends_there(cut.through.0, end.through.0, cut.chain == end.chain)
            .then_some(Self { opaque_root_digest: cut.opaque_root_digest, last_masking, end })
    }

    pub(crate) fn through(&self) -> Lsn { self.end.through }

    /// The last record at or below the end that masks earlier ones. The head's annex takes it with the park.
    pub(crate) fn last_masking(&self) -> Lsn { self.last_masking }

    /// A rewind masks the packet it just committed. An inherited masking
    /// position belongs to a stamp and cannot finish a rewind.
    pub(crate) fn matches_rewind(&self, kept: &KeptEnd) -> bool {
        rewind_step::ends_rewind(self.end == kept.end(), self.last_masking.0, self.end.through.0)
    }

    /// The seal that parks the head on this root.
    pub(crate) fn into_next(self) -> Next {
        Next::Park { cut: SealedCut {
            through: self.end.through, chain: self.end.chain, opaque_root_digest: self.opaque_root_digest,
        } }
    }

    /// A root that a test parks on with no comparison.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn assumed(root: bytes::Bytes, through: Lsn, chain: Digest32, last_masking: Lsn) -> Self {
        Self { opaque_root_digest: logkeeper_contract::root_digest(&root), last_masking, end: ComparedEnd::assumed(through, chain) }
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
        let db = crate::memory::named("cell", "pool").db(uuid::Uuid::from_u128(1));
        let root = |through, chain| ProvenRoot::assumed(db.clone(), Lsn(through), chain, b"root");
        assert!(ParkedRoot::cut(&root(5, CHAIN), Lsn(0), end).is_none());
        assert!(ParkedRoot::cut(&root(6, [8; 32]), Lsn(0), end).is_none());
        let proven = root(6, CHAIN);
        let parked = ParkedRoot::cut(&proven, Lsn(2), end).unwrap();
        assert_eq!(parked.last_masking(), Lsn(2));
        assert!(matches!(parked.into_next(), Next::Park { cut } if cut == *proven.cut()));
    }
}
