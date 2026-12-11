use bytes::Bytes;

use logkeeper_contract::Lsn;

use crate::{WitnessedDeadline, deadline::{RowDeadlineAppend, RowDeadlineRoots}, restorable_floor::RestorableFloor};

const TAG: &[u8] = b"rtdb/head-annex/v4\0";

/// Owner-sectioned head annex carried by Logkeeper heads (Pass C §3.1, §4; Amendment 7 keeps
/// row-deadline roots alongside `RestorableFloor` and the opaque control-plane `Standing` section).
///
/// `rtdb-log` frames and transports `control` without interpreting control-plane state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeadAnnex {
    pub floor: RestorableFloor,
    /// Collection settled every historical copy strictly below this database position.
    pub collected_before: u64,
    /// A clean pass has released the copies below this bound. Previously issued leases can still be active.
    pub collection_candidate: Option<(u64, WitnessedDeadline)>,
    pub row_deadlines: RowDeadlineRoots,
    pub row_deadline_append: Option<RowDeadlineAppend>,
    /// The final slot root of a terminal or split head, available only as retained fork evidence.
    pub retained_deadline_slots: Option<[u8; 32]>,
    /// Opaque control-plane section owned by `rtdb-cell` (encodes `Standing`).
    pub control: Bytes,
}

impl HeadAnnex {
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() {
            return Some(Self::default());
        }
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
                let (commitment, rest) = rest.split_first_chunk::<32>()?;
                remaining = rest;
                let at = Lsn(u64::from_be_bytes(*at));
                let next = read_roots(&mut remaining)?;
                Some(RowDeadlineAppend::new(at, *commitment, next)?)
            }
            _ => return None,
        };
        let (control_len, rest) = remaining.split_first_chunk::<2>()?;
        let control_len = u16::from_be_bytes(*control_len) as usize;
        let (control, rest) = rest.split_at_checked(control_len)?;
        let (rest, retained_deadline_slots) = match rest.len() {
            32 | 40 | 56 => {
                let (tail, retained) = rest.split_at(rest.len() - 32);
                (tail, Some(retained.try_into().ok()?))
            }
            _ => (rest, None),
        };
        let (collected_before, collection_candidate) = match rest {
            [] => (0, None),
            bytes if bytes.len() == 8 => {
                let before = u64::from_be_bytes(bytes.try_into().ok()?);
                if before == 0 { return None; }
                (before, None)
            }
            bytes => {
                let (before, bytes) = bytes.split_first_chunk::<8>()?;
                let (candidate, until) = bytes.split_first_chunk::<8>()?;
                let before = u64::from_be_bytes(*before);
                let candidate = u64::from_be_bytes(*candidate);
                if candidate <= before || candidate > position { return None; }
                (before, Some((candidate, WitnessedDeadline::from_micros(i64::from_be_bytes(until.try_into().ok()?)))))
            }
        };
        if collected_before > position {
            return None;
        }
        let value = Self {
            floor: RestorableFloor { position, time_micros },
            collected_before,
            collection_candidate,
            row_deadlines,
            row_deadline_append,
            retained_deadline_slots,
            control: Bytes::copy_from_slice(control),
        };
        ((position != 0 || time_micros.is_none()) && value != Self::default()).then_some(value)
    }

    pub fn encode(&self) -> Bytes {
        if *self == Self::default() {
            return Bytes::new();
        }
        let control_len = u16::try_from(self.control.len()).expect("control annex section fits u16");
        let mut bytes = TAG.to_vec();
        bytes.extend_from_slice(&self.floor.position.to_be_bytes());
        put_optional(&mut bytes, self.floor.time_micros.map(i64::to_be_bytes));
        put_roots(&mut bytes, self.row_deadlines);
        bytes.push(u8::from(self.row_deadline_append.is_some()));
        if let Some(append) = self.row_deadline_append {
            bytes.extend_from_slice(&append.at().0.to_be_bytes());
            bytes.extend_from_slice(&append.commitment());
            put_roots(&mut bytes, append.next());
        }
        bytes.extend_from_slice(&control_len.to_be_bytes());
        bytes.extend_from_slice(&self.control);
        if self.collected_before != 0 || self.collection_candidate.is_some() {
            bytes.extend_from_slice(&self.collected_before.to_be_bytes());
        }
        if let Some((candidate, until)) = self.collection_candidate {
            bytes.extend_from_slice(&candidate.to_be_bytes());
            bytes.extend_from_slice(&until.as_micros().to_be_bytes());
        }
        if let Some(retained) = self.retained_deadline_slots {
            bytes.extend_from_slice(&retained);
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
    fn the_head_annex_v4_round_trips_control_section_and_refuses_older_versions() {
        let value = HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(-1) },
            collected_before: 0,
            collection_candidate: None,
            row_deadlines: RowDeadlineRoots { slots: Some([1; 32]), fired: Some([2; 32]) },
            row_deadline_append: RowDeadlineAppend::new(
                Lsn(10),
                [3; 32],
                RowDeadlineRoots { slots: Some([4; 32]), fired: Some([5; 32]) },
            ),
            retained_deadline_slots: Some([6; 32]),
            control: Bytes::from_static(b"standing-payload"),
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

        for legacy in [b"rtdb/head-annex/v3\0".as_slice(), b"rtdb/head-annex/v2\0".as_slice(), b"rtdb/head-annex/v1\0".as_slice()] {
            let old = [legacy, &encoded[TAG.len()..]].concat();
            assert_eq!(HeadAnnex::decode(&old), None);
        }
    }

    #[test]
    fn the_collection_bound_round_trips_and_cannot_exceed_the_restorable_floor() {
        let mut annex = HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(19) },
            collected_before: 7,
            ..HeadAnnex::default()
        };
        assert_eq!(HeadAnnex::decode(&annex.encode()), Some(annex.clone()));
        annex.collected_before = 10;
        assert_eq!(HeadAnnex::decode(&annex.encode()), None);
        annex.collected_before = 0;
        assert_eq!(HeadAnnex::decode(&annex.encode()), Some(annex));
    }
}
