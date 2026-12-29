//! Canonical little-endian records of the served journal. Fixed widths
//! let the decoder check the entire shape before touching any payload.

#[cfg(verus_keep_ghost)]
use super::rows::record_key;
use super::rows::ServedRecord;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes, spec_u64_to_le_bytes_to_open};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const SERVED_FORMAT: u8 = 3;

/// Format, kind, database, epoch, then one or two positions.
const EPOCH_AT: usize = 1 + 1 + 16;
const FIRST_AT: usize = EPOCH_AT + 8;
const END_LEN: usize = FIRST_AT + 8;
const CLAIM_LEN: usize = END_LEN + 8;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn encoded(record: ServedRecord) -> Seq<u8> {
    let (kind, body) = match record {
        ServedRecord::Claim { base, position, .. } =>
            (0u8, spec_u64_to_le_bytes(base.0) + spec_u64_to_le_bytes(position.0)),
        ServedRecord::Kept { through, .. } => (1u8, spec_u64_to_le_bytes(through.0)),
        ServedRecord::Revoked { frontier, .. } => (2u8, spec_u64_to_le_bytes(frontier.0)),
    };
    seq![3u8, kind] + record_key(record).0.0@ + spec_u64_to_le_bytes(record_key(record).1.0) + body
}

pub open spec fn word_at(bytes: Seq<u8>, at: int) -> u64 {
    spec_u64_from_le_bytes(bytes.subrange(at, at + 8))
}

/// The bytes have exactly the shape of one record, and a claim names a served range.
pub open spec fn is_record(bytes: Seq<u8>) -> bool {
    bytes.len() >= 34 && bytes[0] == 3 && {
        ||| bytes[1] == 0 && bytes.len() == 42 && 0 < word_at(bytes, 26) <= word_at(bytes, 34)
        ||| (bytes[1] == 1 || bytes[1] == 2) && bytes.len() == 34
    }
}

pub open spec fn reads_as(bytes: Seq<u8>, record: ServedRecord) -> bool {
    &&& record_key(record).0.0@ == bytes.subrange(2, 18)
    &&& record_key(record).1.0 == word_at(bytes, 18)
    &&& match record {
        ServedRecord::Claim { base, position, .. } =>
            bytes[1] == 0 && base.0 == word_at(bytes, 26) && position.0 == word_at(bytes, 34),
        ServedRecord::Kept { through, .. } => bytes[1] == 1 && through.0 == word_at(bytes, 26),
        ServedRecord::Revoked { frontier, .. } => bytes[1] == 2 && frontier.0 == word_at(bytes, 26),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ =~= old(out)@ + spec_u64_to_le_bytes(n)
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 8,
    ensures out == spec_u64_from_le_bytes(bytes@),
))]
fn read_word(bytes: &[u8]) -> u64 {
    let mut field = [0; 8];
    field.copy_from_slice(bytes);
    u64::from_le_bytes(field)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= encoded(*self)))]
    pub fn encode(&self) -> Vec<u8> {
        let (kind, length) = match self {
            Self::Claim { .. } => (0, CLAIM_LEN),
            Self::Kept { .. } => (1, END_LEN),
            Self::Revoked { .. } => (2, END_LEN),
        };
        let mut out = Vec::with_capacity(length);
        out.push(SERVED_FORMAT);
        out.push(kind);
        let db = self.db();
        out.extend_from_slice(&db.0);
        put_word(&mut out, self.epoch().0);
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

    /// Reject another format, an unknown kind, any missing or trailing byte, and a claim without a served range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> is_record(bytes@),
        out matches Some(record) ==> reads_as(bytes@, record),
    ))]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < END_LEN || bytes[0] != SERVED_FORMAT {
            return None;
        }
        let mut database = [0; 16];
        database.copy_from_slice(&bytes[2..EPOCH_AT]);
        let db = DatabaseId(database);
        let epoch = WriterEpoch(read_word(&bytes[EPOCH_AT..FIRST_AT]));
        let first = Lsn(read_word(&bytes[FIRST_AT..END_LEN]));
        match (bytes[1], bytes.len()) {
            (0, CLAIM_LEN) => {
                let position = Lsn(read_word(&bytes[END_LEN..CLAIM_LEN]));
                if first.0 > 0 && first.0 <= position.0 {
                    Some(Self::Claim { db, epoch, base: first, position })
                } else {
                    None
                }
            }
            (1, END_LEN) => Some(Self::Kept { db, epoch, through: first }),
            (2, END_LEN) => Some(Self::Revoked { db, epoch, frontier: first }),
            _ => None,
        }
    }
}
