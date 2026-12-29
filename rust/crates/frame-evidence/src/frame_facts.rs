//! Base vocabulary for facts projected from one authenticated frame.

use {logkeeper_contract::{BatchSeal, Lsn, Replication}, logkeeper_proto::SegmentGenesis};
use rtdb_storage_encoding::coord::{Lsn as HomeLsn, Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::certificate::Invalid;
use crate::writer_evidence::BatchOpening;
use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};

/// A signed opening bound to the position at which the writer sealed it.
#[derive(Debug)]
pub struct VerifiedOpening {
    at: HomeLsn,
    opening: FrameOpening,
}

impl VerifiedOpening {
    pub fn verify(
        at: Lsn, opening: FrameOpening, payload: &bytes::Bytes, genesis: &SegmentGenesis, seal: &BatchSeal, path: &BatchOpening,
        replication: Replication,
    ) -> std::result::Result<Self, Invalid> {
        crate::writer_evidence::authenticate_frame(genesis, seal, &opening, payload, path, at, replication)?;
        Ok(Self { at: HomeLsn(at.0), opening })
    }

    pub fn at(&self) -> HomeLsn { self.at }

    pub fn opening(&self) -> &FrameOpening { &self.opening }
    pub fn into_opening(self) -> FrameOpening { self.opening }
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
    pub at: HomeLsn,
    pub version: Version,
    pub digest: [u8; 32],
}

pub trait FrameFacts: Send + Sync {
    fn home_version(&self, frame: &VerifiedOpening) -> Result<Version>;
    fn clock(&self, frame: &VerifiedOpening) -> Result<FrameClock>;
    fn restore_commitment(&self, frame: &VerifiedOpening) -> Result<Option<RestoreCommitment>>;
    fn fence_time(&self, frame: &VerifiedOpening) -> Result<FenceTime>;
    /// The lineage identity from an authenticated birth frame.
    fn birth(&self, frame: &VerifiedOpening) -> Result<Option<rtdb_history::lineage::Birth>>;
    /// The regional import an authenticated birth frame opens at its own position, `None` for any other frame.
    fn imported(&self, frame: &VerifiedOpening) -> Result<Option<rtdb_history::lineage::Imported>>;
}

pub struct AlignedFacts;

impl FrameFacts for AlignedFacts {
    fn home_version(&self, frame: &VerifiedOpening) -> Result<Version> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        header.coordinates()?.version(frame.at())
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

    fn birth(&self, frame: &VerifiedOpening) -> Result<Option<rtdb_history::lineage::Birth>> {
        let header = &frame.opening().header;
        require_aligned(header)?;
        Ok(header.birth())
    }

    fn imported(&self, frame: &VerifiedOpening) -> Result<Option<rtdb_history::lineage::Imported>> {
        let Some(birth) = self.birth(frame)?.and_then(rtdb_history::lineage::Birth::forked) else { return Ok(None) };
        Ok(birth.open_import(frame.at().0, frame.opening().header.coordinates()?.place()))
    }
}

fn require_aligned(header: &FrameHeader) -> Result<()> {
    if header.requires_extension() {
        return Err(Anomaly::from_code(crate::errors::FRAME_EXTENSION_UNSUPPORTED, "The frame requires an installed extension"));
    }
    Ok(())
}
