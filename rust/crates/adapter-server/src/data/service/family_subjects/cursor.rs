//! The continuation wire format for family discovery and member reads.

use prost::Message;
use rtdb_cell::pool_reads::FamilyRoster;
use rtdb_typed::model::MAX_KEY_BYTES;
use rtdb_value::coord::DatabaseId;
use tonic::Status;

use super::{member_error, member_position, proto};

const COORDINATE_BYTES: usize = 24;
pub(super) const MAX_MEMBERS: usize = ((1 << 20) - 6 * MAX_KEY_BYTES) / COORDINATE_BYTES;

pub(super) struct Cursor {
    pub(super) members: Vec<(DatabaseId, u64)>,
    pub(super) intaken: usize,
    pub(super) current: usize,
    pub(super) position: Option<proto::FamilyMemberPosition>,
}

pub(super) enum Progress {
    Discover(FamilyRoster),
    Read(Cursor),
}

impl Progress {
    pub(super) fn encode(&self, context: &[u8; 32]) -> Result<Vec<u8>, Status> {
        let mut bytes = context.to_vec();
        match self {
            Self::Discover(roster) => {
                bytes.push(0);
                bytes.extend(roster.encode().map_err(member_error)?);
            }
            Self::Read(cursor) => {
                bytes.push(1);
                cursor.encode(&mut bytes);
            }
        }
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8], context: &[u8; 32], root: DatabaseId) -> Option<Self> {
        let (found, bytes) = bytes.split_first_chunk::<32>()?;
        if found != context { return None; }
        let (phase, payload) = bytes.split_first()?;
        match phase {
            0 => FamilyRoster::decode(payload, root).map(Self::Discover),
            1 => Cursor::decode(payload).map(Self::Read),
            _ => None,
        }
    }
}

impl Cursor {
    fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&(self.members.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&(self.intaken as u32).to_be_bytes());
        bytes.extend_from_slice(&(self.current as u32).to_be_bytes());
        for (database, position) in &self.members {
            bytes.extend_from_slice(&database.0);
            bytes.extend_from_slice(&position.to_be_bytes());
        }
        if let Some(position) = &self.position {
            position
                .encode(bytes)
                .expect("a Vec has capacity for a member position");
        }
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (count, bytes) = bytes.split_first_chunk::<4>()?;
        let (intaken, bytes) = bytes.split_first_chunk::<4>()?;
        let (current, bytes) = bytes.split_first_chunk::<4>()?;
        let count = u32::from_be_bytes(*count) as usize;
        let intaken = u32::from_be_bytes(*intaken) as usize;
        let current = u32::from_be_bytes(*current) as usize;
        if count > MAX_MEMBERS || intaken > count || current > count
            || intaken < count && current != 0
        {
            return None;
        }
        let (entries, position) = bytes.split_at_checked(count.checked_mul(COORDINATE_BYTES)?)?;
        let members = entries
            .chunks_exact(COORDINATE_BYTES)
            .map(|entry| {
                (
                    DatabaseId(entry[..16].try_into().unwrap()),
                    u64::from_be_bytes(entry[16..].try_into().unwrap()),
                )
            })
            .collect::<Vec<_>>();
        if !members.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return None;
        }
        let position = if position.is_empty() {
            None
        } else {
            if intaken != count || current == count { return None; }
            let position = proto::FamilyMemberPosition::decode(position).ok()?;
            member_position(position.clone()).ok()?;
            Some(position)
        };
        Some(Self {
            members,
            intaken,
            current,
            position,
        })
    }

    pub(super) fn advance(&mut self, position: Option<proto::FamilyMemberPosition>) {
        if position.is_none() {
            self.current += 1;
        }
        self.position = position;
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn cursor_keeps_every_intake_ceiling_and_exclusive_candidate() {
        let members = vec![(DatabaseId([1; 16]), 20), (DatabaseId([2; 16]), 5)];
        let mut cursor = Cursor {
            members: members.clone(),
            intaken: members.len(),
            current: 0,
            position: None,
        };
        cursor.advance(None);
        let after = proto::FamilyMemberPosition {
            table: 1, part: 0, suffix: Bytes::from_static(&[1]), place: Bytes::from_static(b"place"),
        };
        cursor.advance(Some(after.clone()));
        let sealed = Progress::Read(cursor).encode(&[3; 32]).unwrap();
        let root = DatabaseId([1; 16]);
        let Progress::Read(cursor) = Progress::decode(&sealed, &[3; 32], root).unwrap() else { unreachable!() };
        assert_eq!(cursor.current, 1);
        assert_eq!(cursor.members, members);
        assert_eq!(cursor.position, Some(after));
        assert!(Progress::decode(&sealed, &[4; 32], root).is_none());
    }

    #[test]
    fn read_cursor_keeps_the_existing_wire_layout() {
        let root = DatabaseId([6; 16]);
        let context = [2; 32];
        let encoded = Progress::Read(Cursor {
            members: vec![(root, 25)],
            intaken: 1,
            current: 0,
            position: None,
        }).encode(&context).unwrap();

        let mut wire = context.to_vec();
        wire.extend_from_slice(&[1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0]);
        wire.extend_from_slice(&[6; 16]);
        wire.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 25]);
        assert_eq!(encoded, wire);
        let Progress::Read(cursor) = Progress::decode(&wire, &context, root).unwrap() else { unreachable!() };
        assert_eq!(cursor.members, vec![(root, 25)]);
        assert_eq!(cursor.intaken, 1);
        assert_eq!(cursor.current, 0);
        assert_eq!(cursor.position, None);
    }
}
