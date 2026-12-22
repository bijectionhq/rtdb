//! The root that a park seals, and the end of the log that it was compared with.
//!
//! A head that goes `Cold` names one position and the keeper chain there, and the keepers may then drop the records
//! below it. So the end is compared first: a park compares the end that its fence recovered with the image that the
//! root was cut from, and a restore compares the packet that holds its record with that record's own acknowledgement.
//! Only those two comparisons make a [`ComparedEnd`], and every seal that parks takes one inside a [`ParkedRoot`].

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Digest32, FenceCertificate, IdentityVerifier, Lsn, Next, ReadResult, SegmentId, SegmentRef};
use rtdb_value::error::Result;

use crate::database_scope::{DatabaseLog, fenced_end};
use crate::segment_log::ImageEnd;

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
    pub fn of(verifier: &dyn IdentityVerifier, segment: &SegmentRef, certificate: FenceCertificate) -> Result<Self> {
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
        if seal.previous_last != previous || seal.last != at || seal.chain != chain { return Ok(None); }
        Ok(Some((ComparedEnd { through: at, chain }, seal)))
    }
}

/// What a park seals: the encoded root, exact at an end that was compared.
///
/// This crate cannot read the root's bytes, so [`Self::cut`] takes their position from the caller. Only the writer's
/// `CutRoot::park` calls it, and a source rule refuses any other caller.
#[derive(Clone, Debug)]
pub struct ParkedRoot {
    root: Bytes,
    last_masking: Lsn,
    end: ComparedEnd,
}

impl ParkedRoot {
    /// `None` when `root`, exact at `through`, was cut at another position than `end`.
    pub fn cut(root: Bytes, through: Lsn, last_masking: Lsn, end: ComparedEnd) -> Option<Self> {
        (through == end.through).then_some(Self { root, last_masking, end })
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
