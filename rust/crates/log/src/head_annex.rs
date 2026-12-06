use bytes::Bytes;

use crate::{deadline::RowDeadlineRoots, restorable_floor::RestorableFloor};

const TAG: &[u8] = b"rtdb/head-annex/v1\0";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct HeadAnnex {
    pub(crate) floor: RestorableFloor,
    pub(crate) row_deadlines: RowDeadlineRoots,
}

impl HeadAnnex {
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() { return Some(Self::default()); }
        let (position, mut remaining) = bytes.strip_prefix(TAG)?.split_first_chunk::<8>()?;
        let position = u64::from_be_bytes(*position);
        let time_micros = read_optional(&mut remaining)?.map(i64::from_be_bytes);
        let slots = read_optional(&mut remaining)?;
        let fired = read_optional(&mut remaining)?;
        let value = Self { floor: RestorableFloor { position, time_micros }, row_deadlines: RowDeadlineRoots { slots, fired } };
        (remaining.is_empty() && (position != 0 || time_micros.is_none()) && value != Self::default()).then_some(value)
    }

    pub(crate) fn encode(self) -> Bytes {
        if self == Self::default() { return Bytes::new(); }
        let mut bytes = TAG.to_vec();
        bytes.extend_from_slice(&self.floor.position.to_be_bytes());
        put_optional(&mut bytes, self.floor.time_micros.map(i64::to_be_bytes));
        put_optional(&mut bytes, self.row_deadlines.slots);
        put_optional(&mut bytes, self.row_deadlines.fired);
        bytes.into()
    }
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
    }
}
