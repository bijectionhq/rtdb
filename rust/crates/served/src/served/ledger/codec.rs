use bytes::{Buf, BufMut};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
use super::ServedRecord;

pub(super) const SERVED_FORMAT: u8 = 3;

impl ServedRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(42);
        body.put_u8(SERVED_FORMAT);
        let tag = match self {
            Self::Claim { .. } => 0,
            Self::Kept { .. } => 1,
            Self::Revoked { .. } => 2,
        };
        body.put_u8(tag);
        body.put_slice(&self.db().0);
        body.put_u64_le(self.epoch().0);
        match self {
            Self::Claim { base, position, .. } => {
                body.put_u64_le(base.0);
                body.put_u64_le(position.0);
            }
            Self::Kept { through, .. } => body.put_u64_le(through.0),
            Self::Revoked { frontier, .. } => body.put_u64_le(frontier.0),
        }
        body
    }

    pub fn decode(mut body: &[u8]) -> Option<Self> {
        if body.len() < 34 || body.get_u8() != SERVED_FORMAT { return None; }
        let kind = body.get_u8();
        let mut database = [0; 16];
        body.copy_to_slice(&mut database);
        let db = DatabaseId(database);
        let epoch = WriterEpoch(body.get_u64_le());
        let at = Lsn(body.get_u64_le());
        match (kind, body.remaining()) {
            (0, 8) => {
                let position = Lsn(body.get_u64_le());
                (at.0 > 0 && at <= position).then_some(Self::Claim { db, epoch, base: at, position })
            }
            (1, 0) => Some(Self::Kept { db, epoch, through: at }),
            (2, 0) => Some(Self::Revoked { db, epoch, frontier: at }),
            _ => None,
        }
    }
}
