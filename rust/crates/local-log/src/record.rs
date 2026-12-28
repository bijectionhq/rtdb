//! One record of the log: a salt, the public header of the frame, and the frame.
//!
//! The commitment of the record is that of the header and a hidden leaf. So whoever gets the header and the leaf can check
//! what kind of decision stands at which version, and learns nothing of the body.
use std::io;

use bijection_effects::Entropy;
use bytes::Bytes;
use logkeeper_contract::{Lsn, Record, SegmentId};
use rtdb_frame_evidence::{decision_log::{Decision, Tip}, frame_header::{FrameHeader, FrameOpening, LocalHeader, LocalPlace, hiding_digest, record_leaf, verify_record_opening}};
use rtdb_storage_encoding::coord::Version;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod record_step;

/// The most that a record is longer than its frame.
pub(crate) const OVERHEAD: usize = 32 + 4 + 256;

const OPENING: &[u8] = b"rtdb/embedded/opening/v1\0";

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

/// What the first record of a segment says: the segment goes on from `tip`.
pub(crate) fn opening_body(tip: Tip) -> Vec<u8> { [OPENING, &tip.sequence.to_be_bytes()].concat() }

pub(crate) fn compose(
    segment: SegmentId, at: Lsn, tip: Tip, place: LocalPlace, body: &[u8], entropy: &dyn Entropy,
) -> io::Result<(Record, FrameOpening)> {
    let mut salt = [0; 32];
    entropy.fill_bytes(&mut salt).map_err(|error| io::Error::other(format!("{error:?}")))?;
    let header = LocalHeader::new(segment, at, tip.version, tip.ordinal, place, hiding_digest(&salt, body))
        .ok_or_else(|| invalid("the decision cannot stand there"))?;
    let opening = FrameOpening { header: FrameHeader::Local(header), record_leaf: record_leaf(&salt, body) };
    let header = opening.header.encode().map_err(io::Error::other)?;
    let length = u32::try_from(header.len()).map_err(io::Error::other)?;
    let bytes = record_step::record_bytes(&salt, &length.to_be_bytes(), &header, body);
    if !record_step::frame_fits(bytes.len(), body.len(), OVERHEAD) { return Err(invalid("the frame header is too long")); }
    Ok((Record::new(bytes, opening.commitment().map_err(io::Error::other)?), opening))
}

/// A record whose header, leaf and body agree with its commitment.
pub(crate) struct Frame {
    pub(crate) place: LocalPlace,
    pub(crate) version: Version,
    pub(crate) ordinal: u32,
    pub(crate) opening: FrameOpening,
    body: Bytes,
}

impl Frame {
    pub(crate) fn read(segment: SegmentId, at: Lsn, record: &Record) -> io::Result<Self> {
        let malformed = || invalid("malformed log record");
        let parts = record_step::record_parts(&record.bytes).ok_or_else(malformed)?;
        let (salt, body) = (parts.salt.first_chunk::<32>().ok_or_else(malformed)?, parts.body);
        let decoded = FrameHeader::decode(parts.header).map_err(io::Error::other)?;
        let FrameHeader::Local(local) = &decoded else { return Err(malformed()) };
        let (place, ordinal, named) = (local.place(), local.ordinal(), local.segment());
        let version = local.coordinates().version(at).map_err(io::Error::other)?;
        let opening = FrameOpening { header: decoded, record_leaf: record_leaf(salt, body) };
        if !record_step::frame_stands(named.0, segment.0, verify_record_opening(&opening, salt, body))
            || opening.commitment().map_err(io::Error::other)? != record.plain_commit
        {
            return Err(invalid("the record does not open its commitment"));
        }
        let body = record.bytes.slice_ref(body);
        Ok(Self { place, version, ordinal, opening, body })
    }

    /// The tip that a segment goes on from, if this is its first record.
    pub(crate) fn opens(&self) -> io::Result<Tip> {
        let stated = self.body.strip_prefix(OPENING).and_then(|bytes| <[u8; 8]>::try_from(bytes).ok());
        let sequence = record_step::opening_sequence(
            matches!(self.place, LocalPlace::Opening), stated.map(u64::from_be_bytes),
        ).ok_or_else(|| invalid("the segment has no opening"))?;
        Ok(Tip { sequence, version: self.version, ordinal: self.ordinal })
    }

    /// The decision behind `prior`, if this record is one.
    pub(crate) fn follows(&self, prior: Tip) -> io::Result<Decision<'_>> {
        let LocalPlace::Decision(kind) = self.place else { return Err(invalid("an opening inside a segment")) };
        Decision::new(prior, kind, self.version, &self.body).filter(|decision| decision.next().ordinal == self.ordinal)
            .ok_or_else(|| invalid("the decision does not follow the one before it"))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_frame_evidence::frame_header::DecisionKind;

    use super::*;

    const SEGMENT: SegmentId = SegmentId(7);
    const PRIOR: Tip = Tip { sequence: 4, version: Version(3), ordinal: 1 };

    #[test]
    fn a_record_reads_back_at_its_own_place_only() {
        let entropy = rtdb_effects::system::effects().entropy().clone();
        let next = PRIOR.after(DecisionKind::Answers, Version(3)).unwrap();
        let place = LocalPlace::Decision(DecisionKind::Answers);
        let (record, opening) = compose(SEGMENT, Lsn(9), next, place, b"body", entropy.as_ref()).unwrap();
        let frame = Frame::read(SEGMENT, Lsn(9), &record).unwrap();
        assert_eq!(frame.opening, opening);
        let decision = frame.follows(PRIOR).unwrap();
        assert_eq!((decision.kind(), decision.next(), decision.body()), (DecisionKind::Answers, next, b"body".as_slice()));
        assert!(frame.opens().is_err());
        assert!(frame.follows(next).is_err());
        assert!(Frame::read(SegmentId(8), Lsn(9), &record).is_err());
        assert!(Frame::read(SEGMENT, Lsn(10), &record).is_ok_and(|moved| moved.follows(PRIOR).is_err()));

        let mut other = record.bytes.to_vec();
        *other.last_mut().unwrap() ^= 1;
        assert!(Frame::read(SEGMENT, Lsn(9), &Record::new(other, record.plain_commit)).is_err());
    }

    #[test]
    fn an_opening_names_the_tip_that_its_segment_goes_on_from() {
        let entropy = rtdb_effects::system::effects().entropy().clone();
        let (record, _) =
            compose(SEGMENT, Lsn(1), PRIOR, LocalPlace::Opening, &opening_body(PRIOR), entropy.as_ref()).unwrap();
        let frame = Frame::read(SEGMENT, Lsn(1), &record).unwrap();
        assert_eq!(frame.opens().unwrap(), PRIOR);
        assert!(frame.follows(PRIOR).is_err());
    }
}
