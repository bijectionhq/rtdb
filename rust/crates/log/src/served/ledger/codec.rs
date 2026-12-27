//! Canonical little-endian records of the served journal. Fixed widths
//! let the decoder check the entire shape before touching any payload.

use super::rows::ServedRecord;
use logkeeper_contract::{DbId, Lsn, SegmentId};
#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes, spec_u64_to_le_bytes_to_open};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The served log's record format. The first byte of every record.
pub const SERVED_FORMAT: u8 = 2;

const CLAIM: u8 = 0;
const KEPT: u8 = 1;
const REVOKED: u8 = 2;

/// Format, kind, database, segment, then one or two positions.
const HEADER_LEN: usize = 1 + 1 + 16 + 16;
const END_LEN: usize = HEADER_LEN + 8;
const CLAIM_LEN: usize = END_LEN + 8;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn id_bytes(id: u128) -> Seq<u8> {
    spec_u64_to_le_bytes(id as u64) + spec_u64_to_le_bytes((id >> 64) as u64)
}

pub open spec fn id_value(bytes: Seq<u8>) -> u128 {
    (spec_u64_from_le_bytes(bytes.subrange(0, 8)) as u128) |
        ((spec_u64_from_le_bytes(bytes.subrange(8, 16)) as u128) << 64)
}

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
        let db = DbId(id_value(bytes.subrange(2, 18)));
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

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + spec_u64_to_le_bytes(n)
))]
fn put_word(out: &mut Vec<u8>, n: u64) {
    #[cfg(verus_keep_ghost)]
    proof! { spec_u64_to_le_bytes_to_open(n); }
    out.extend_from_slice(&[
        (n & 0xff) as u8,
        ((n >> 8) & 0xff) as u8,
        ((n >> 16) & 0xff) as u8,
        ((n >> 24) & 0xff) as u8,
        ((n >> 32) & 0xff) as u8,
        ((n >> 40) & 0xff) as u8,
        ((n >> 48) & 0xff) as u8,
        ((n >> 56) & 0xff) as u8,
    ]);
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + id_bytes(id)
))]
fn put_id(out: &mut Vec<u8>, id: u128) {
    put_word(out, id as u64);
    put_word(out, (id >> 64) as u64);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 8,
    ensures out == spec_u64_from_le_bytes(bytes@),
))]
fn read_word(bytes: &[u8]) -> u64 {
    let mut field = [0; 8];
    field.copy_from_slice(bytes);
    u64::from_le_bytes(field)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 16,
    ensures out == id_value(bytes@),
))]
fn read_id(bytes: &[u8]) -> u128 {
    let low = read_word(&bytes[..8]);
    let high = read_word(&bytes[8..]);
    (low as u128) | ((high as u128) << 64)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == encoded(*self)))]
    pub fn encode(&self) -> Vec<u8> {
        let (kind, len) = match self {
            Self::Claim { .. } => (CLAIM, CLAIM_LEN),
            Self::Kept { .. } => (KEPT, END_LEN),
            Self::Revoked { .. } => (REVOKED, END_LEN),
        };
        let mut out = Vec::with_capacity(len);
        out.push(SERVED_FORMAT);
        out.push(kind);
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
        if bytes.len() < END_LEN || bytes[0] != SERVED_FORMAT {
            return None;
        }
        match (bytes[1], bytes.len()) {
            (CLAIM, CLAIM_LEN) | (KEPT, END_LEN) | (REVOKED, END_LEN) => {}
            _ => return None,
        }
        let db = DbId(read_id(&bytes[2..18]));
        let segment = SegmentId(read_id(&bytes[18..HEADER_LEN]));
        let first = Lsn(read_word(&bytes[HEADER_LEN..END_LEN]));
        match bytes[1] {
            CLAIM => Some(Self::Claim { db, segment, base: first, position: Lsn(read_word(&bytes[END_LEN..])) }),
            KEPT => Some(Self::Kept { db, segment, through: first }),
            _ => Some(Self::Revoked { db, segment, frontier: first }),
        }
    }
}
