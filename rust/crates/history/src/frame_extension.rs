//! Decodes the authenticated opening and required schema of a history frame.

use logkeeper_contract::{BatchSeal, Lsn, PlainCommitmentPath, SegmentGenesis};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, behind_schema}};

use crate::{
    Entry,
    admission::SchemaInventory,
    certificate::OpenedFrame,
    frame_header::{ContinuingTime, FrameHeader, FrameOpening},
    mark_fold::segment_genesis_digest,
};

pub trait FrameExtension: Send + Sync {
    fn decode_header(&self, encoded: &[u8]) -> Result<FrameHeader>;
    fn open(&self, encoded: &[u8], witness: FrameWitness<'_>) -> Result<OpenedFrame>;
    fn decode_record(&self, record: &Framed, inventory: &SchemaInventory) -> Result<Entry>;
}

pub struct FrameWitness<'a> {
    pub genesis: &'a SegmentGenesis,
    pub seal: &'a BatchSeal,
    pub at: Lsn,
    pub path: &'a PlainCommitmentPath,
}

/// The aligned opening and history decoder shared by one-log readers.
pub struct AlignedFrames;

impl FrameExtension for AlignedFrames {
    fn decode_header(&self, encoded: &[u8]) -> Result<FrameHeader> {
        let header = FrameHeader::decode(encoded)?;
        require_aligned(&header)?;
        Ok(header)
    }

    fn open(&self, encoded: &[u8], witness: FrameWitness<'_>) -> Result<OpenedFrame> {
        let opening = FrameOpening::decode(encoded)?;
        let FrameWitness { genesis, seal, at, path } = witness;
        let database = genesis.db.db.0.to_be_bytes();
        if !opening.matches_seal(genesis, seal, at, path)?
            || opening.header.birth().is_some_and(|birth| {
                birth.database().0 != database || path.index != 0 || seal.last != at || genesis.base != at
                    || (birth.created().is_some() && !matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty))
            })
        {
            return Err(Anomaly::from_code(crate::errors::FRAME_HEADER, "The frame opening does not match the seal"));
        }
        let header = opening.header;
        require_aligned(&header)?;
        Ok(OpenedFrame {
            at: at.0,
            version: header.coordinates().version(at)?.0,
            header,
            database,
            segment: genesis.id().0.to_be_bytes(),
            genesis_digest: segment_genesis_digest(&genesis.bytes()),
        })
    }

    fn decode_record(&self, record: &Framed, inventory: &SchemaInventory) -> Result<Entry> {
        if record.family() != Entry::NAME || !inventory.reads(record.family(), record.schema()) {
            return Err(behind_schema(record.family(), record.schema()));
        }
        let entry: Entry = record.decode()?;
        for section in entry.sections() {
            if !inventory.reads(section.family(), section.schema()) {
                return Err(behind_schema(section.family(), section.schema()));
            }
        }
        Ok(entry)
    }
}

fn require_aligned(header: &FrameHeader) -> Result<()> {
    header.coordinates().require_aligned()?;
    if header.placed() || header.control().is_some()
        || matches!(header, FrameHeader::Continuing(next) if matches!(next.time, ContinuingTime::Pending(_) | ContinuingTime::Terminal(_)))
    {
        return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, "The frame requires an opening extension"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame_header::{ContinuingHeader, FrameCoordinates};

    #[test]
    fn aligned_frame_decoder_preserves_offsets_and_refuses_an_extension() {
        let base = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::aligned(17),
            digest: [3; 32],
            placed: false,
            tenancy: None,
            commitment: None,
        };
        let header = FrameHeader::Continuing(base.clone());
        assert_eq!(AlignedFrames.decode_header(&header.encode().unwrap()).unwrap(), header);
        let extension = FrameHeader::Continuing(ContinuingHeader { placed: true, ..base });
        assert_eq!(AlignedFrames.decode_header(&extension.encode().unwrap()).unwrap_err().code,
            crate::errors::SHARD_FRAME_UNSUPPORTED);
    }
}
