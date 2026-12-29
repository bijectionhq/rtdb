//! The body of a log record: the public opening of its frame beside the ciphertext that an erase destroys.
//!
//! The payload tag of the log covers both. An opening alone therefore proves nothing of a commit, and a packet stays
//! provable after the keys of its records are gone, because the ciphertext stays.

use bytes::{Buf, Bytes};
use rtdb_value::{canonical, error::{Anomaly, Result}};

use crate::frame_header::{CONTINUING_FRAME_OVERHEAD_MAX, FRAME_OVERHEAD_MAX, FrameOpening};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;

const RECORD: &[u8; 12] = b"RTDB-RECORD\x04";
pub const FRAME_FORMAT: &[u8] = b"rtdb/frame/v1\0";
pub const FRAME_HEADER_BYTES: usize = FRAME_FORMAT.len() + 16 + 8 + 8 + 8;

/// Logkeeper's opaque record tag (`SHA-256("logkeeper/opaque/v1\0" || payload)`), which a `BatchSeal` folds.
pub fn opaque_tag(payload: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new_with_prefix(b"logkeeper/opaque/v1\0");
    hash.update(payload);
    hash.finalize().into()
}

/// One appended RTDB record envelope (`rtdb/frame/v1\0 || database || at || version || epoch || StoredFrame`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendedPayload {
    pub database: [u8; 16],
    pub at: u64,
    pub version: u64,
    pub epoch: u64,
    pub stored: StoredFrame,
}

impl AppendedPayload {
    pub fn encode(&self) -> Result<Bytes> {
        let body = self.stored.encode()?;
        Ok(encode_frame_bytes(self.database, self.at, self.version, self.epoch, &body))
    }

    pub fn decode(payload: &Bytes) -> Result<Self> {
        let (database, at, version, epoch, body) = decode_frame_bytes(payload)?;
        let stored = StoredFrame::decode(&body)?;
        Ok(Self { database, at, version, epoch, stored })
    }
}

pub fn encode_frame_bytes(database: [u8; 16], at: u64, version: u64, epoch: u64, body: &[u8]) -> Bytes {
    record_step::frame_bytes(
        FRAME_FORMAT, &database, &at.to_be_bytes(), &version.to_be_bytes(), &epoch.to_be_bytes(), body,
    ).into()
}

pub fn decode_frame_bytes(bytes: &Bytes) -> Result<([u8; 16], u64, u64, u64, Bytes)> {
    if !record_step::frame_header_fits(bytes.len(), FRAME_HEADER_BYTES, bytes.starts_with(FRAME_FORMAT)) {
        return Err(invalid());
    }
    let mut rest = bytes.slice(FRAME_FORMAT.len()..);
    let mut database = [0u8; 16];
    rest.copy_to_slice(&mut database);
    let at = rest.get_u64();
    let version = rest.get_u64();
    let epoch = rest.get_u64();
    Ok((database, at, version, epoch, rest))
}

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
        let (opening, ciphertext) = record_step::split_opening(rest, length).ok_or_else(invalid)?;
        Ok(Self { opening: FrameOpening::decode(opening)?, ciphertext: body.slice_ref(ciphertext) })
    }

    /// Only an opening that reads back as itself is written, and only within the room that a record leaves for it.
    pub fn encode(&self) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        let canonical = canonical::decodes_to(
            &self.opening, &opening, |bytes| FrameOpening::decode(bytes).ok(), |read, own| read == own,
        );
        let header = &self.opening.header;
        let limit = record_step::overhead_limit(
            header.is_genesis(), header.idle_witness().is_some(), FRAME_OVERHEAD_MAX, CONTINUING_FRAME_OVERHEAD_MAX,
        );
        let length = record_step::opening_length(canonical, RECORD.len() + 4, opening.len(), limit).ok_or_else(invalid)?;
        Ok(record_step::record_bytes(RECORD, &length.to_be_bytes(), &opening, &self.ciphertext).into())
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::STORED_FRAME, "Invalid committed log frame opening")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader};

    #[test]
    fn only_a_canonical_opening_within_the_selected_limit_is_written() {
        use record_step::{opening_length, overhead_limit};
        assert_eq!(overhead_limit(true, false, 64, 32), 64);
        assert_eq!(overhead_limit(false, true, 64, 32), usize::MAX);
        let limit = overhead_limit(false, false, 64, 32);
        assert_eq!(opening_length(true, 16, 16, limit), Some(16));
        assert_eq!(opening_length(true, 16, 17, limit), None);
        assert_eq!(opening_length(false, 16, 16, limit), None);
        assert_eq!(opening_length(true, 16, 0, 15), None);
    }

    #[test]
    fn the_length_excludes_the_prefix_and_an_empty_ciphertext_is_valid() {
        let mut stored = frame();
        stored.ciphertext = Bytes::new();
        let opening = stored.opening.encode().unwrap();
        let bytes = stored.encode().unwrap();
        assert_eq!(&bytes[..12], RECORD);
        assert_eq!(&bytes[12..16], &(opening.len() as u32).to_be_bytes());
        assert_eq!(&bytes[16..], &opening[..]);
        assert_eq!(StoredFrame::decode(&bytes).unwrap(), stored);
        assert!(StoredFrame::decode(&bytes.slice(..bytes.len() - 1)).is_err());
    }

    #[test]
    fn frame_header_is_big_endian_and_may_end_at_the_last_byte() {
        let header = encode_frame_bytes([7; 16], 1, 2, 3, &[]);
        assert_eq!(header.len(), FRAME_HEADER_BYTES);
        assert_eq!(&header[FRAME_FORMAT.len() + 16..], &[0, 0, 0, 0, 0, 0, 0, 1,
            0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3]);
        assert_eq!(decode_frame_bytes(&header).unwrap(), ([7; 16], 1, 2, 3, Bytes::new()));
        assert!(decode_frame_bytes(&header.slice(..FRAME_HEADER_BYTES - 1)).is_err());
        let mut foreign = header.to_vec();
        foreign[0] ^= 1;
        assert!(decode_frame_bytes(&foreign.into()).is_err());
        let full = encode_frame_bytes([7; 16], 1, 2, 3, b"body");
        assert_eq!(decode_frame_bytes(&full).unwrap().4, Bytes::from_static(b"body"));
    }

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
