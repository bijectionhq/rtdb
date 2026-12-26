//! Bounded keeper annex for a head that names immutable control evidence.

use super::*;
use rtdb_value::field::array as take;

const TAG: &[u8] = b"rtdb/head-annex/v10";
const FLOOR_TIME: u16 = 1 << 0;
const FLOOR_LSN: u16 = 1 << 1;
const CEILING: u16 = 1 << 2;
const SLOTS: u16 = 1 << 3;
const FIRED: u16 = 1 << 4;
const RETAINED_SLOTS: u16 = 1 << 7;
const NEUTRAL: u16 = 1 << 8;
const CONTROL: u16 = 1 << 9;
const PENDING_APPEND: u16 = 1 << 10;
/// Only the End of a drop has it. Such an annex has no open slots, whose room the digest takes.
const END_ORDER: u16 = 1 << 11;
const KNOWN: u16 = (1 << 12) - 1;
const MAX_BYTES: usize = 238;
const _: () = assert!(TAG.len() + 219 <= MAX_BYTES);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlDigest {
    pub kind: ControlKind,
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NeutralDigest {
    pub digest: [u8; 32],
    pub pending_append: bool,
}

fn optional<const N: usize>(input: &mut &[u8], flags: u16, flag: u16) -> Option<Option<[u8; N]>> {
    if flags & flag == 0 { Some(None) } else { take(input).map(Some) }
}

pub(super) fn body(bytes: &[u8]) -> Option<&[u8]> { bytes.strip_prefix(TAG) }

pub(super) fn decode(mut input: &[u8]) -> Option<HeadAnnex> {
    let flags = u16::from_be_bytes(take(&mut input)?);
    if !control::valid_flags(
        flags & !KNOWN != 0, flags & CONTROL != 0, flags & PENDING_APPEND != 0, flags & NEUTRAL != 0,
    ) {
        return None;
    }
    let position = u64::from_be_bytes(take(&mut input)?);
    let time_micros = optional(&mut input, flags, FLOOR_TIME)?.map(i64::from_be_bytes);
    let floor_lsn = optional(&mut input, flags, FLOOR_LSN)?.map(u64::from_be_bytes).map(Lsn);
    let version_ceiling = optional(&mut input, flags, CEILING)?.map(u64::from_be_bytes).map(Version);
    let row_deadlines = RowDeadlineRoots {
        slots: optional(&mut input, flags, SLOTS)?,
        fired: optional(&mut input, flags, FIRED)?,
    };
    let (collected_before, collection_candidate, mut input) = collection::read(input, position, flags)?;
    let retained_deadline_slots = optional(&mut input, flags, RETAINED_SLOTS)?;
    let neutral_digest = optional(&mut input, flags, NEUTRAL)?.map(|digest| NeutralDigest {
        digest, pending_append: flags & PENDING_APPEND != 0,
    });
    let end_order = optional(&mut input, flags, END_ORDER)?.map(EndOrder::named);
    let [kind] = take(&mut input)?;
    let kind = control::decode(kind)?;
    let control_digest = Some(ControlDigest { kind, digest: take(&mut input)? });
    if !control::valid_order(kind, end_order.is_some(), row_deadlines.slots.is_some()) {
        return None;
    }
    if !control::complete(input.len(), position, floor_lsn.is_some(), time_micros.is_some()) {
        return None;
    }
    Some(HeadAnnex {
        floor: RestorableFloor { position, time_micros }, floor_lsn, version_ceiling,
        row_deadlines, collected_before, collection_candidate, retained_deadline_slots,
        neutral_digest, control_digest, end_order,
        ..HeadAnnex::default()
    })
}

pub(super) fn encode(annex: &HeadAnnex, control: ControlDigest) -> Bytes {
    let mut flags = CONTROL;
    // The flags stand before the fields that set them, so the fields are written apart.
    let mut out = Vec::with_capacity(MAX_BYTES);
    out.extend_from_slice(&annex.floor.position.to_be_bytes());

    fn write<const N: usize>(out: &mut Vec<u8>, flags: &mut u16, flag: u16, value: Option<[u8; N]>) {
        if let Some(value) = value {
            *flags |= flag;
            out.extend_from_slice(&value);
        }
    }

    write(&mut out, &mut flags, FLOOR_TIME, annex.floor.time_micros.map(i64::to_be_bytes));
    write(&mut out, &mut flags, FLOOR_LSN, annex.floor_lsn.map(|at| at.0.to_be_bytes()));
    write(&mut out, &mut flags, CEILING, annex.version_ceiling.map(|ceiling| ceiling.0.to_be_bytes()));
    write(&mut out, &mut flags, SLOTS, annex.row_deadlines.slots);
    write(&mut out, &mut flags, FIRED, annex.row_deadlines.fired);
    flags |= collection::append(&mut out, annex.collected_before, annex.collection_candidate);
    write(&mut out, &mut flags, RETAINED_SLOTS, annex.retained_deadline_slots);
    if let Some(neutral) = annex.neutral_digest {
        flags |= NEUTRAL;
        if neutral.pending_append { flags |= PENDING_APPEND; }
        out.extend_from_slice(&neutral.digest);
    }
    write(&mut out, &mut flags, END_ORDER, annex.end_order.map(|order| *order.bytes()));
    out.push(control.kind.wire());
    out.extend_from_slice(&control.digest);
    let out = [TAG, &flags.to_be_bytes(), out.as_slice()].concat();
    debug_assert!(out.len() <= MAX_BYTES);
    out.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_annex_has_238_bytes_with_every_section_present() {
        let annex = HeadAnnex {
            floor: RestorableFloor { position: 99, time_micros: Some(-3) }, floor_lsn: Some(Lsn(100)),
            version_ceiling: Some(Version(200)),
            row_deadlines: RowDeadlineRoots { slots: Some([1; 32]), fired: Some([2; 32]) },
            collected_before: 70, collection_candidate: Some((85, WitnessedDeadline::from_micros(15))),
            retained_deadline_slots: Some([3; 32]),
            neutral_digest: Some(NeutralDigest { digest: [4; 32], pending_append: true }),
            control_digest: Some(ControlDigest { kind: ControlKind::Standing, digest: [5; 32] }),
            ..HeadAnnex::default()
        };
        for kind in [ControlKind::Standing, ControlKind::Move, ControlKind::Terminal, ControlKind::Resume] {
            let annex = HeadAnnex { control_digest: Some(ControlDigest { kind, digest: [5; 32] }), ..annex.clone() };
            let bytes = annex.encode().unwrap();
            assert_eq!(bytes.len(), 238);
            assert_eq!(HeadAnnex::decode(&bytes), Some(annex));
            let mut corrupted = bytes.to_vec();
            corrupted[205] = 0xff;
            assert!(HeadAnnex::decode(&corrupted).is_none());
        }
    }

    #[test]
    fn only_the_end_of_a_drop_shows_an_order_and_it_takes_the_room_of_the_open_slots() {
        let ended = HeadAnnex {
            floor: RestorableFloor { position: 99, time_micros: Some(-3) }, floor_lsn: Some(Lsn(100)),
            version_ceiling: Some(Version(200)),
            row_deadlines: RowDeadlineRoots { slots: None, fired: Some([2; 32]) },
            collected_before: 70, collection_candidate: Some((85, WitnessedDeadline::from_micros(15))),
            retained_deadline_slots: Some([3; 32]),
            neutral_digest: Some(NeutralDigest { digest: [4; 32], pending_append: false }),
            control_digest: Some(ControlDigest { kind: ControlKind::Terminal, digest: [5; 32] }),
            end_order: Some(EndOrder::named([6; 32])),
            ..HeadAnnex::default()
        };
        let bytes = ended.encode().unwrap();
        assert_eq!(bytes.len(), MAX_BYTES);
        assert_eq!(HeadAnnex::decode(&bytes), Some(ended.clone()));
        let standing = ControlDigest { kind: ControlKind::Standing, digest: [5; 32] };
        let slots = RowDeadlineRoots { slots: Some([1; 32]), fired: None };
        for annex in [
            HeadAnnex { control_digest: Some(standing), ..ended.clone() },
            HeadAnnex { row_deadlines: slots, ..ended.clone() },
        ] {
            assert!(annex.encode().is_err());
            let written = encode(&annex, annex.control_digest.unwrap());
            assert_eq!(HeadAnnex::decode(&written), None);
        }
        assert!(HeadAnnex { control_digest: None, ..ended }.encode().is_err(), "a head without a selected record");
    }
}
