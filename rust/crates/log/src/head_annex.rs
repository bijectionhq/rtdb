use bytes::Bytes;

use logkeeper_contract::Lsn;

use crate::{deadline::{RowDeadlineAppend, RowDeadlineRoots}, restorable_floor::RestorableFloor};

const TAG: &[u8] = b"rtdb/head-annex/v3\0";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct HeadAnnex {
    pub(crate) floor: RestorableFloor,
    pub(crate) row_deadlines: RowDeadlineRoots,
    pub(crate) row_deadline_append: Option<RowDeadlineAppend>,
}

impl HeadAnnex {
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() { return Some(Self::default()); }
        let (position, mut remaining) = bytes.strip_prefix(TAG)?.split_first_chunk::<8>()?;
        let position = u64::from_be_bytes(*position);
        let time_micros = read_optional(&mut remaining)?.map(i64::from_be_bytes);
        let row_deadlines = read_roots(&mut remaining)?;
        let (&order, rest) = remaining.split_first()?;
        remaining = rest;
        let row_deadline_append = match order {
            0 => None,
            1 => {
                let (at, rest) = remaining.split_first_chunk::<8>()?;
                let (plain_commit, rest) = rest.split_first_chunk::<32>()?;
                remaining = rest;
                let at = Lsn(u64::from_be_bytes(*at));
                let next = read_roots(&mut remaining)?;
                Some(RowDeadlineAppend::new(at, *plain_commit, next)?)
            }
            _ => return None,
        };
        let value = Self { floor: RestorableFloor { position, time_micros }, row_deadlines, row_deadline_append };
        (remaining.is_empty() && (position != 0 || time_micros.is_none()) && value != Self::default()).then_some(value)
    }

    pub(crate) fn encode(self) -> Bytes {
        if self == Self::default() { return Bytes::new(); }
        let mut bytes = TAG.to_vec();
        bytes.extend_from_slice(&self.floor.position.to_be_bytes());
        put_optional(&mut bytes, self.floor.time_micros.map(i64::to_be_bytes));
        put_roots(&mut bytes, self.row_deadlines);
        bytes.push(u8::from(self.row_deadline_append.is_some()));
        if let Some(append) = self.row_deadline_append {
            bytes.extend_from_slice(&append.at().0.to_be_bytes());
            bytes.extend_from_slice(&append.plain_commit());
            put_roots(&mut bytes, append.next());
        }
        bytes.into()
    }
}

fn read_roots(input: &mut &[u8]) -> Option<RowDeadlineRoots> {
    Some(RowDeadlineRoots { slots: read_optional(input)?, fired: read_optional(input)? })
}

fn put_roots(bytes: &mut Vec<u8>, roots: RowDeadlineRoots) {
    put_optional(bytes, roots.slots);
    put_optional(bytes, roots.fired);
}

fn read_optional<const N: usize>(input: &mut &[u8]) -> Option<Option<[u8; N]>> {
    let (&tag, remaining) = input.split_first()?;
    *input = remaining;
    match tag {
        0 => Some(None),
        1 => {
            let (value, remaining) = input.split_first_chunk::<N>()?;
            *input = remaining;
            Some(Some(*value))
        }
        _ => None,
    }
}

fn put_optional<const N: usize>(bytes: &mut Vec<u8>, value: Option<[u8; N]>) {
    bytes.push(u8::from(value.is_some()));
    if let Some(value) = value {
        bytes.extend_from_slice(&value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_head_annex_round_trips_and_refuses_the_floor_only_encoding() {
        let value = HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(-1) },
            row_deadlines: RowDeadlineRoots { slots: Some([1; 32]), fired: Some([2; 32]) },
            row_deadline_append: RowDeadlineAppend::new(Lsn(10), [3; 32], RowDeadlineRoots { slots: Some([4; 32]), fired: Some([5; 32]) }),
        };
        let encoded = value.encode();
        assert!(encoded.len() <= logkeeper_contract::MAX_HEAD_ANNEX);
        assert_eq!(HeadAnnex::decode(&encoded), Some(value));
        assert_eq!(HeadAnnex::decode(&encoded[..encoded.len() - 1]), None);
        let mut trailing = encoded.to_vec();
        trailing.push(0);
        assert_eq!(HeadAnnex::decode(&trailing), None);

        let mut floor_only = b"rtdb/restorable-floor/v1\0".to_vec();
        floor_only.extend_from_slice(&9u64.to_be_bytes());
        assert_eq!(HeadAnnex::decode(&floor_only), None);

        let previous = [b"rtdb/head-annex/v2\0".as_slice(), &encoded[TAG.len()..]].concat();
        assert_eq!(HeadAnnex::decode(&previous), None);

        let old_annex = [b"rtdb/head-annex/v1\0".as_slice(), &encoded[TAG.len()..TAG.len() + 83]].concat();
        assert_eq!(HeadAnnex::decode(&old_annex), None);
    }
}
