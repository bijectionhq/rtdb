//! Canonical little-endian records of the served journal. Fixed widths
//! let the decoder check the entire shape before touching any payload.

use super::rows::ServedRecord;
use logkeeper_contract::{LogId, Lsn, SegmentId};
#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_step;
#[cfg(verus_keep_ghost)]
pub use codec_step::{id_bytes, id_value};
pub use codec_step::SERVED_FORMAT;
use codec_step::{END_LEN, HEADER_LEN, Shape, put_id, put_word, read_id, read_word};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn encoded(record: ServedRecord) -> Seq<u8> {
    let (kind, db, segment, body) = match record {
        ServedRecord::Claim { db, segment, base, position } =>
            (0u8, db, segment, spec_u64_to_le_bytes(base.0) + spec_u64_to_le_bytes(position.0)),
        ServedRecord::Kept { db, segment, through } =>
            (1u8, db, segment, spec_u64_to_le_bytes(through.0)),
        ServedRecord::Revoked { db, segment, frontier } =>
            (2u8, db, segment, spec_u64_to_le_bytes(frontier.0)),
    };
    seq![2u8, kind] + id_bytes(db.0) + id_bytes(segment.0) + body
}

pub open spec fn decoded(bytes: Seq<u8>) -> Option<ServedRecord> {
    if bytes.len() < 42 || bytes[0] != 2 {
        None
    } else {
        let db = LogId(id_value(bytes.subrange(2, 18)));
        let segment = SegmentId(id_value(bytes.subrange(18, 34)));
        let first = Lsn(spec_u64_from_le_bytes(bytes.subrange(34, 42)));
        if bytes[1] == 0 && bytes.len() == 50 {
            Some(ServedRecord::Claim {
                db, segment, base: first, position: Lsn(spec_u64_from_le_bytes(bytes.subrange(42, 50))),
            })
        } else if bytes[1] == 1 && bytes.len() == 42 {
            Some(ServedRecord::Kept { db, segment, through: first })
        } else if bytes[1] == 2 && bytes.len() == 42 {
            Some(ServedRecord::Revoked { db, segment, frontier: first })
        } else {
            None
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == encoded(*self)))]
    pub fn encode(&self) -> Vec<u8> {
        let shape = match self {
            Self::Claim { .. } => Shape::Claim,
            Self::Kept { .. } => Shape::Kept,
            Self::Revoked { .. } => Shape::Revoked,
        };
        let mut out = Vec::with_capacity(codec_step::length(shape));
        out.push(SERVED_FORMAT);
        out.push(codec_step::kind(shape));
        put_id(&mut out, self.db().0);
        put_id(&mut out, self.segment().0);
        match self {
            Self::Claim { base, position, .. } => {
                put_word(&mut out, base.0);
                put_word(&mut out, position.0);
            }
            Self::Kept { through, .. } => put_word(&mut out, through.0),
            Self::Revoked { frontier, .. } => put_word(&mut out, frontier.0),
        }
        out
    }

    /// Reject another format, an unknown kind or any missing or trailing byte.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decoded(bytes@)))]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if !codec_step::holds_fields(bytes.len()) || !codec_step::is_served(bytes[0]) {
            return None;
        }
        let Some(shape) = codec_step::shape(bytes[1], bytes.len()) else {
            return None;
        };
        let db = LogId(read_id(&bytes[2..18]));
        let segment = SegmentId(read_id(&bytes[18..HEADER_LEN]));
        let first = Lsn(read_word(&bytes[HEADER_LEN..END_LEN]));
        match shape {
            Shape::Claim => Some(Self::Claim { db, segment, base: first, position: Lsn(read_word(&bytes[END_LEN..])) }),
            Shape::Kept => Some(Self::Kept { db, segment, through: first }),
            Shape::Revoked => Some(Self::Revoked { db, segment, frontier: first }),
        }
    }
}
