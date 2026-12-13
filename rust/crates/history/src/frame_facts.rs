//! Base vocabulary for facts projected from one authenticated frame.

use logkeeper_contract::{BatchSeal, Lsn, PlainCommitmentPath, SegmentGenesis};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::certificate::Invalid;
use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};
use crate::lineage::{Birth, ForkOrigin, LossStart};

/// A signed opening bound to the position at which the writer sealed it.
#[derive(Debug)]
pub struct VerifiedOpening {
    at: Lsn,
    opening: FrameOpening,
    singleton_birth_of: Option<[u8; 16]>,
}

impl VerifiedOpening {
    pub fn verify(
        at: Lsn, opening: FrameOpening, genesis: &SegmentGenesis, seal: &BatchSeal, path: &PlainCommitmentPath,
    ) -> std::result::Result<Self, Invalid> {
        crate::writer_evidence::authenticate_frame(genesis, seal, &opening, path, at)?;
        let singleton_birth_of = (opening.header.is_genesis() && genesis.base == at && seal.last == at
            && seal.previous_last == genesis.predecessor_end() && path.index == 0)
            .then(|| genesis.db.db.0.to_be_bytes());
        Ok(Self { at, opening, singleton_birth_of })
    }

    pub fn at(&self) -> Lsn { self.at }

    pub fn opens_birth_of(&self, database: [u8; 16]) -> bool {
        self.singleton_birth_of == Some(database)
    }
    pub fn opening(&self) -> &FrameOpening { &self.opening }
    pub fn into_opening(self) -> FrameOpening { self.opening }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineKind {
    /// Home, ordinal zero.
    Anchor,
    /// Home, higher ordinal.
    Home,
    /// Another stream, including Control.
    Off,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinePosition {
    pub version: Version,
    pub kind: LineKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameClock {
    Untimed,
    Batch(Timestamp),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceTime {
    Skip,
    Batch(i64),
    Pending(i64),
    Terminal { original: Lsn },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreCommitment {
    pub at: Lsn,
    pub version: Version,
    pub digest: [u8; 32],
}

pub trait FrameFacts: Send + Sync {
    fn line(&self, frame: &VerifiedOpening) -> Result<LinePosition>;
    fn clock(&self, frame: &VerifiedOpening) -> Result<FrameClock>;
    fn restore_commitment(&self, frame: &VerifiedOpening) -> Result<Option<RestoreCommitment>>;
    fn fence_time(&self, frame: &VerifiedOpening) -> Result<FenceTime>;
    /// The lineage identity from an authenticated birth frame.
    fn birth(&self, frame: &VerifiedOpening) -> Result<Option<crate::lineage::Birth>>;

    /// The first independent version named by a signed loss successor birth.
    fn succession_first(&self, frame: &VerifiedOpening) -> Result<Option<Version>>;
}

pub struct AlignedFacts;

impl FrameFacts for AlignedFacts {
    fn line(&self, frame: &VerifiedOpening) -> Result<LinePosition> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        Ok(LinePosition { version: header.coordinates()?.version(frame.at())?, kind: LineKind::Anchor })
    }

    fn clock(&self, frame: &VerifiedOpening) -> Result<FrameClock> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        Ok(header.system_time()?.map_or(FrameClock::Untimed, FrameClock::Batch))
    }

    fn restore_commitment(&self, frame: &VerifiedOpening) -> Result<Option<RestoreCommitment>> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        let FrameHeader::Continuing(next) = header else { return Ok(None) };
        let Some(digest) = next.restore_digest().filter(|_| next.time == ContinuingTime::Untimed) else { return Ok(None) };
        Ok(Some(RestoreCommitment { at: frame.at(), version: next.coordinates.version(frame.at())?, digest }))
    }

    fn fence_time(&self, frame: &VerifiedOpening) -> Result<FenceTime> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        Ok(match header {
            FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Committed(time), .. }) => FenceTime::Batch(time.0),
            _ => FenceTime::Skip,
        })
    }

    fn birth(&self, frame: &VerifiedOpening) -> Result<Option<crate::lineage::Birth>> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        Ok(header.birth())
    }

    fn succession_first(&self, frame: &VerifiedOpening) -> Result<Option<Version>> {
        require_aligned(&frame.opening().header)?;
        let FrameHeader::Genesis { birth: Birth::Forked(fork), coordinates, .. } = &frame.opening().header else {
            return Ok(None);
        };
        if !matches!(fork.origin(), ForkOrigin::SucceedsLoss { start: LossStart::At(_), .. })
            || !frame.opens_birth_of(fork.child().0)
        {
            return Ok(None);
        }
        Ok(coordinates.version(frame.at()).ok().filter(|first| first.0 > frame.at().0))
    }
}

fn require_aligned(header: &FrameHeader) -> Result<()> {
    if header.requires_extension() {
        return Err(Anomaly::from_code(crate::errors::FRAME_EXTENSION_UNSUPPORTED, "The frame requires an installed extension"));
    }
    Ok(())
}
