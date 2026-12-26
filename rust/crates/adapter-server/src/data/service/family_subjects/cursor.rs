//! The continuation wire format for family discovery and member reads.

mod stored;

use prost::Message;
use rtdb_value::{codec::{CanonicalCodec, Committed, read_image}, framing::Framing};
use stored::{Coordinate, Header};
use rtdb_cell::pool_reads::FamilyRoster;
use rtdb_typed::model::MAX_KEY_BYTES;
use rtdb_value::coord::DatabaseId;
use tonic::Status;

use super::{incomplete, member_error, member_position, member_step::{COORDINATE_BYTES, Phase, advance_member, read_header, read_phase, write_header, write_phase}, proto};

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
        let bytes = match self {
            Self::Discover(roster) => {
                let mut bytes = Framing::new(&write_phase(context, Phase::Discover));
                bytes.fixed(&roster.encode().map_err(member_error)?);
                bytes
            }
            Self::Read(cursor) => {
                let mut bytes = Framing::new(&write_phase(context, Phase::Read));
                cursor.encode(&mut bytes)?;
                bytes
            }
        };
        Ok(bytes.into_bytes())
    }

    pub(super) fn decode(bytes: &[u8], context: &[u8; 32], root: DatabaseId) -> Option<Self> {
        let (phase, payload) = read_phase(bytes, *context)?;
        match phase {
            Phase::Discover => FamilyRoster::decode(payload, root).map(Self::Discover),
            Phase::Read => Cursor::decode(payload).map(Self::Read),
        }
    }
}

impl Cursor {
    fn encode(&self, bytes: &mut Framing) -> Result<(), Status> {
        let (count, intaken, current) = write_header(
            self.members.len(), MAX_MEMBERS, self.intaken, self.current, self.position.is_some(),
        ).ok_or_else(incomplete)?;
        Header { count, intaken, current }.commit(bytes);
        for (database, position) in &self.members {
            Coordinate { database: database.0, position: *position }.commit(bytes);
        }
        if let Some(position) = &self.position {
            bytes.fixed(&position.encode_to_vec());
        }
        Ok(())
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (header, bytes) = Header::restore(bytes).ok()?;
        let (span, intaken, current) = read_header(
            header.count, MAX_MEMBERS, header.intaken, header.current, bytes.len(),
        )?;
        let (entries, position) = bytes.split_at_checked(span)?;
        let members = entries
            .chunks_exact(COORDINATE_BYTES)
            .map(|entry| {
                let coordinate = read_image::<Coordinate>(entry).ok()?;
                Some((DatabaseId(coordinate.database), coordinate.position))
            })
            .collect::<Option<Vec<_>>>()?;
        if !members.is_sorted_by(|(before, _), (after, _)| before < after) {
            return None;
        }
        let position = if position.is_empty() {
            None
        } else {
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

    pub(super) fn advance(&mut self, position: Option<proto::FamilyMemberPosition>) -> Result<(), Status> {
        (self.current, self.position) = advance_member(self.members.len(), self.current, position).ok_or_else(incomplete)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::super::member_step::{coordinate_span, phase, phase_tag};
    use super::*;

    #[test]
    fn a_drained_cursor_never_skips_another_member_or_emits_a_position() {
        let mut cursor = Cursor {
            members: vec![(DatabaseId([1; 16]), 20)],
            intaken: 1,
            current: 0,
            position: None,
        };
        cursor.advance(None).unwrap();
        assert!(cursor.advance(None).is_err());
        assert_eq!(cursor.current, 1);
        assert_eq!(write_header(1, 1, 1, 1, true), None);
        assert_eq!(write_header(2, 1, 0, 0, false), None);
        assert_eq!(write_header(2, 2, 1, 1, false), None);
        assert_eq!(read_header(2, 2, 1, 0, 48), Some((48, 1, 0)));
        assert_eq!(read_header(2, 2, 1, 0, 49), None);
    }

    #[test]
    fn a_repeated_or_reversed_member_invalidates_the_cursor() {
        for second in [1, 2] {
            let mut wire = Framing::new(&[2; 32]);
            wire.tag(phase_tag(Phase::Read));
            Header { count: 2, intaken: 2, current: 0 }.commit(&mut wire);
            for byte in [2, second] {
                Coordinate { database: [byte; 16], position: 0 }.commit(&mut wire);
            }
            assert!(Progress::decode(&wire.into_bytes(), &[2; 32], DatabaseId([2; 16])).is_none());
        }
    }

    #[test]
    fn cursor_keeps_every_intake_ceiling_and_exclusive_candidate() {
        let members = vec![(DatabaseId([1; 16]), 20), (DatabaseId([2; 16]), 5)];
        let mut cursor = Cursor {
            members: members.clone(),
            intaken: members.len(),
            current: 0,
            position: None,
        };
        cursor.advance(None).unwrap();
        let after = proto::FamilyMemberPosition {
            table: Some(1), part: Some(0), suffix: Bytes::from_static(&[1]), place: Bytes::from_static(b"place"),
        };
        cursor.advance(Some(after.clone())).unwrap();
        let sealed = Progress::Read(cursor).encode(&[3; 32]).unwrap();
        let root = DatabaseId([1; 16]);
        let Progress::Read(cursor) = Progress::decode(&sealed, &[3; 32], root).unwrap() else { unreachable!() };
        assert_eq!(cursor.current, 1);
        assert_eq!(cursor.members, members);
        assert_eq!(cursor.position, Some(after));
        assert!(Progress::decode(&sealed, &[4; 32], root).is_none());
    }

    #[test]
    fn both_phase_prefixes_keep_the_entire_suffix_and_require_every_context_byte() {
        let context = [9; 32];
        for value in [Phase::Discover, Phase::Read] {
            let mut wire = write_phase(&context, value).to_vec();
            for end in 0..wire.len() {
                assert!(read_phase(&wire[..end], context).is_none());
            }
            assert!(read_phase(&wire, context).unwrap().1.is_empty());
            wire.extend_from_slice(&[0, 1, 255]);
            let (opened, payload) = read_phase(&wire, context).unwrap();
            assert_eq!(phase_tag(opened), phase_tag(value));
            assert_eq!(payload, &[0, 1, 255]);
            for index in 0..32 {
                wire[index] ^= 1;
                assert!(read_phase(&wire, context).is_none());
                wire[index] ^= 1;
            }
            wire[32] = 2;
            assert!(read_phase(&wire, context).is_none());
        }
    }

    #[test]
    fn only_known_phases_round_trip_in_the_same_context() {
        let context = [2; 32];
        let mut other = context;
        other[31] ^= 1;
        for tag in 0..=u8::MAX {
            assert!(phase(other, context, tag).is_none());
            assert_eq!(phase(context, context, tag).map(phase_tag), (tag <= 1).then_some(tag));
        }
    }

    #[test]
    fn a_position_requires_complete_intake_and_a_member_left_to_scan() {
        assert_eq!(coordinate_span(2, 2, 1, 0, 48), Some(48));
        assert_eq!(coordinate_span(2, 2, 1, 0, 49), None);
        assert_eq!(coordinate_span(2, 2, 2, 1, 49), Some(48));
        assert_eq!(coordinate_span(2, 2, 2, 2, 49), None);
        assert_eq!(coordinate_span(2, 2, 2, 0, 47), None);
        assert_eq!(coordinate_span(usize::MAX, usize::MAX, 0, 0, usize::MAX), None);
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
        for end in 0..wire.len() {
            assert!(Progress::decode(&wire[..end], &context, root).is_none());
        }
        let Progress::Read(cursor) = Progress::decode(&wire, &context, root).unwrap() else { unreachable!() };
        assert_eq!(cursor.members, vec![(root, 25)]);
        assert_eq!(cursor.intaken, 1);
        assert_eq!(cursor.current, 0);
        assert_eq!(cursor.position, None);
    }
}
