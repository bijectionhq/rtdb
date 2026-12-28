//! The body of a log record: the public opening of its frame beside the ciphertext that an erase destroys.
//!
//! The payload tag of the log covers both. An opening alone therefore proves nothing of a commit, and a packet stays
//! provable after the keys of its records are gone, because the ciphertext stays.

use bytes::Bytes;
use rtdb_value::{canonical, error::{Anomaly, Result}};

use crate::frame_header::{CONTINUING_FRAME_OVERHEAD_MAX, FRAME_OVERHEAD_MAX, FrameHeader, FrameOpening};

const RECORD: &[u8; 12] = b"RTDB-RECORD\x04";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredFrame {
    pub opening: FrameOpening,
    pub ciphertext: Bytes,
}

impl StoredFrame {
    pub fn decode(body: &Bytes) -> Result<Self> {
        let rest = body.strip_prefix(RECORD).ok_or_else(invalid)?;
        let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
        let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| invalid())?;
        let (opening, ciphertext) = rest.split_at_checked(length).ok_or_else(invalid)?;
        Ok(Self { opening: FrameOpening::decode(opening)?, ciphertext: body.slice_ref(ciphertext) })
    }

    /// Only an opening that reads back as itself is written, and only within the room that a record leaves for it.
    pub fn encode(&self) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        if !canonical::decodes_to(&self.opening, &opening, |bytes| FrameOpening::decode(bytes).ok(), |read, own| read == own) {
            return Err(invalid());
        }
        let overhead = RECORD.len() + 4 + opening.len();
        if overhead > self.overhead_limit() { return Err(invalid()); }
        let length = u32::try_from(opening.len()).map_err(|_| invalid())?;
        let mut bytes = Vec::with_capacity(overhead + self.ciphertext.len());
        bytes.extend_from_slice(RECORD);
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(&opening);
        bytes.extend_from_slice(&self.ciphertext);
        Ok(bytes.into())
    }

    fn overhead_limit(&self) -> usize {
        match &self.opening.header {
            header if header.is_genesis() => FRAME_OVERHEAD_MAX,
            // An idle frame carries the evidence of its time, and the limit of a whole record bounds it.
            FrameHeader::Continuing(_) if self.opening.header.idle_witness().is_some() => usize::MAX,
            _ => CONTINUING_FRAME_OVERHEAD_MAX,
        }
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::STORED_FRAME, "Invalid committed log frame opening")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates};

    fn frame() -> StoredFrame {
        StoredFrame {
            opening: FrameOpening {
                header: FrameHeader::Continuing(ContinuingHeader {
                    segment: logkeeper_contract::SegmentId(3), idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                    coordinates: FrameCoordinates::default(), digest: [7; 32], commitment: None,
                }),
                record_leaf: [9; 32],
            },
            ciphertext: Bytes::from_static(b"sealed"),
        }
    }

    #[test]
    fn a_body_reads_back_and_a_cut_or_foreign_one_is_refused() {
        let bytes = frame().encode().unwrap();
        assert_eq!(StoredFrame::decode(&bytes).unwrap(), frame());
        for end in 0..bytes.len() - b"sealed".len() {
            assert!(StoredFrame::decode(&bytes.slice(..end)).is_err(), "{end}");
        }
        let mut foreign = bytes.to_vec();
        foreign[11] = 3;
        assert_eq!(StoredFrame::decode(&foreign.into()).unwrap_err().code, crate::errors::STORED_FRAME);
    }
}
