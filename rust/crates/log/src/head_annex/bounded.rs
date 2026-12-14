//! Bounded keeper annex for a head that names immutable control evidence.

use super::*;

const TAG: &[u8] = b"rtdb/head-annex/v10";
const FLOOR_TIME: u16 = 1 << 0;
const FLOOR_LSN: u16 = 1 << 1;
const CEILING: u16 = 1 << 2;
const SLOTS: u16 = 1 << 3;
const FIRED: u16 = 1 << 4;
const COLLECTED: u16 = 1 << 5;
const CANDIDATE: u16 = 1 << 6;
const RETAINED_SLOTS: u16 = 1 << 7;
const NEUTRAL: u16 = 1 << 8;
const CONTROL: u16 = 1 << 9;
const PENDING_APPEND: u16 = 1 << 10;
const KNOWN: u16 = (1 << 11) - 1;
const MAX_BYTES: usize = 238;
const _: () = assert!(TAG.len() + 219 <= MAX_BYTES);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ControlKind {
    Standing = 1,
    Move = 2,
    Terminal = 3,
    Resume = 4,
}

impl ControlKind {
    fn decode(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Standing),
            2 => Some(Self::Move),
            3 => Some(Self::Terminal),
            4 => Some(Self::Resume),
            _ => None,
        }
    }
}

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

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (value, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*value)
}

fn optional<const N: usize>(input: &mut &[u8], flags: u16, flag: u16) -> Option<Option<[u8; N]>> {
    if flags & flag == 0 { Some(None) } else { take(input).map(Some) }
}

pub(super) fn body(bytes: &[u8]) -> Option<&[u8]> { bytes.strip_prefix(TAG) }

pub(super) fn decode(mut input: &[u8]) -> Option<HeadAnnex> {
    let flags = u16::from_be_bytes(take(&mut input)?);
    if flags & !KNOWN != 0 || flags & CONTROL == 0 || flags & PENDING_APPEND != 0 && flags & NEUTRAL == 0 {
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
    let collected = optional(&mut input, flags, COLLECTED)?.map(u64::from_be_bytes);
    let collected_before = collected.unwrap_or(0);
    let collection_candidate = optional::<16>(&mut input, flags, CANDIDATE)?
        .map(|pair| {
            let (at, until) = pair.split_at(8);
            let at = u64::from_be_bytes(at.try_into().expect("eight bytes"));
            let until = i64::from_be_bytes(until.try_into().expect("eight bytes"));
            (at, WitnessedDeadline::from_micros(until))
        });
    let retained_deadline_slots = optional(&mut input, flags, RETAINED_SLOTS)?;
    let neutral_digest = optional(&mut input, flags, NEUTRAL)?.map(|digest| NeutralDigest {
        digest, pending_append: flags & PENDING_APPEND != 0,
    });
    let [kind] = take(&mut input)?;
    let control_digest = Some(ControlDigest { kind: ControlKind::decode(kind)?, digest: take(&mut input)? });
    if !input.is_empty() || position == 0 && (floor_lsn.is_some() || time_micros.is_some())
        || collected != (collected_before != 0 || collection_candidate.is_some()).then_some(collected_before)
        || collected_before > position
        || collection_candidate.is_some_and(|(at, _)| at <= collected_before || at > position)
    {
        return None;
    }
    Some(HeadAnnex {
        floor: RestorableFloor { position, time_micros }, floor_lsn, version_ceiling,
        row_deadlines, collected_before, collection_candidate, retained_deadline_slots,
        neutral_digest, control_digest,
        ..HeadAnnex::default()
    })
}

pub(super) fn encode(annex: &HeadAnnex, control: ControlDigest) -> Bytes {
    let mut flags = CONTROL;
    let mut out = Vec::with_capacity(MAX_BYTES);
    out.extend_from_slice(TAG);
    out.extend_from_slice(&[0; 2]);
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
    if annex.collected_before != 0 || annex.collection_candidate.is_some() {
        flags |= COLLECTED;
        out.extend_from_slice(&annex.collected_before.to_be_bytes());
    }
    if let Some((at, deadline)) = annex.collection_candidate {
        flags |= CANDIDATE;
        out.extend_from_slice(&at.to_be_bytes());
        out.extend_from_slice(&deadline.as_micros().to_be_bytes());
    }
    write(&mut out, &mut flags, RETAINED_SLOTS, annex.retained_deadline_slots);
    if let Some(neutral) = annex.neutral_digest {
        flags |= NEUTRAL;
        if neutral.pending_append { flags |= PENDING_APPEND; }
        out.extend_from_slice(&neutral.digest);
    }
    out.push(control.kind as u8);
    out.extend_from_slice(&control.digest);
    out[TAG.len()..TAG.len() + 2].copy_from_slice(&flags.to_be_bytes());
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
}
