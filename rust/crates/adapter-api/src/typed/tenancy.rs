//! Additive Data wire operands for an ordered tenancy edit.

use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Bytes;

use rtdb_typed::{model::MAX_KEY_BYTES, tenancy::{SeatEdit, SetTenancy, TenancyClaim, TenancyMatch, TenancySeat, digest}};
use rtdb_value::cell::KeyHashRange;
use tonic::Status;

use super::{fences, invalid, proto};

fn range(wire: &proto::CoordinateRange) -> Result<KeyHashRange, Status> {
    KeyHashRange::new(wire.start, wire.end).ok_or_else(|| invalid("a tenancy range must lie within one place"))
}

fn span_range(wire: Option<&proto::CoordinateRange>) -> Result<KeyHashRange, Status> {
    range(wire.ok_or_else(|| invalid("a tenancy span requires a range"))?)
}

fn participant(value: &[u8]) -> Result<[u8; 32], Status> {
    if !(1..=MAX_KEY_BYTES).contains(&value.len()) {
        return Err(invalid("a tenancy participant requires a bounded nonempty name"));
    }
    Ok(digest(value))
}

fn family(value: &[u8]) -> Result<Vec<u8>, Status> {
    if !(1..=MAX_KEY_BYTES).contains(&value.len()) || value.contains(&0) {
        return Err(invalid("a tenancy family requires a bounded nonempty family name"));
    }
    Ok(value.to_vec())
}

fn tenure(value: u64) -> Result<NonZeroU64, Status> {
    NonZeroU64::new(value).ok_or_else(|| invalid("a tenancy tenure must be a positive version"))
}

/// A selected tenancy page and the retained version a continuation names.
pub struct TenancyQuery {
    pub database: [u8; 16],
    pub table: rtdb_typed::model::TableName,
    pub family: Vec<u8>,
    pub window: KeyHashRange,
    pub at: Option<u64>,
    pub limit: NonZeroUsize,
}

impl TryFrom<&proto::ReadTenancyRequest> for TenancyQuery {
    type Error = Status;

    fn try_from(wire: &proto::ReadTenancyRequest) -> Result<Self, Status> {
        let database = wire.database_id.as_ref().try_into().map_err(|_| invalid("a tenancy read requires a database id"))?;
        let table = super::table(wire.table.as_ref())?;
        let family = family(&wire.family)?;
        let mut window = span_range(wire.window.as_ref())?;
        let mut at = wire.at;
        if let Some(after) = &wire.after {
            let (version, start) = tenancy_cursor(after).ok_or_else(|| invalid("invalid tenancy cursor"))?;
            if at.is_some_and(|at| at != version) || start <= window.start() {
                return Err(invalid("the tenancy cursor does not advance this window at its requested version"));
            }
            window = KeyHashRange::new(start, window.end()).ok_or_else(|| invalid("the tenancy cursor is outside the window"))?;
            at = Some(version);
        }
        let limit = match wire.limit {
            0 => 128,
            1..=1024 => wire.limit as usize,
            _ => return Err(invalid("a tenancy page may request at most 1024 spans")),
        };
        Ok(Self { database, table, family, window, at, limit: NonZeroUsize::new(limit).expect("a positive limit") })
    }
}

/// Encodes the exclusive end of the last returned span at the selected version.
pub fn encode_tenancy_cursor(version: u64, next: u32) -> Bytes {
    let mut bytes = [0; 12];
    bytes[..8].copy_from_slice(&version.to_be_bytes());
    bytes[8..].copy_from_slice(&next.to_be_bytes());
    Bytes::copy_from_slice(&bytes)
}

pub(crate) fn tenancy_cursor(bytes: &[u8]) -> Option<(u64, u32)> {
    let (version, next) = bytes.split_first_chunk::<8>()?;
    Some((u64::from_be_bytes(*version), u32::from_be_bytes(next.try_into().ok()?)))
}

pub fn claim(wire: &proto::TenancyClaim) -> Result<TenancyClaim, Status> {
    Ok(TenancyClaim {
        table: super::table(wire.table.as_ref())?,
        family: family(&wire.family)?,
        expected: TenancyMatch {
            range: span_range(wire.range.as_ref())?,
            participant: participant(&wire.participant)?,
            tenure: tenure(wire.tenure)?,
        },
    })
}

pub fn set_tenancy(wire: &proto::SetTenancy) -> Result<SetTenancy, Status> {
    let table = super::table(wire.table.as_ref())?;
    let family = family(&wire.family)?;
    if wire.decision.len() != 32 {
        return Err(invalid("a tenancy decision requires 32 bytes"));
    }
    let replaced = wire.replaced.iter().map(|old| Ok(TenancyMatch {
        range: span_range(old.range.as_ref())?,
        participant: participant(&old.participant)?,
        tenure: tenure(old.tenure)?,
    })).collect::<Result<_, Status>>()?;
    let seats = wire.seats.iter().map(|seat| Ok(TenancySeat {
        range: span_range(seat.range.as_ref())?,
        participant: participant(&seat.participant)?,
        claims_required: seat.claims_required,
    })).collect::<Result<_, Status>>()?;
    let vacate = wire.vacate.iter().map(range).collect::<Result<_, _>>()?;
    let issued_under = wire.issued_under.as_ref().map(|issuer| fences::issuer(Some(issuer))).transpose()?;
    Ok(SetTenancy {
        table, family, issued_under,
        edit: SeatEdit { replaced, seats, vacate, decision: digest(&wire.decision) },
    })
}

#[cfg(test)]
#[test]
fn read_tenancy_cursor_pins_the_version_and_rejects_an_outside_coordinate() {
    let mut request = proto::ReadTenancyRequest {
        database_id: Bytes::from_static(&[1; 16]),
        table: Some(proto::Table { schema: "app".into(), name: "sliced".into() }),
        family: Bytes::from_static(b"tenant"),
        window: Some(proto::CoordinateRange { start: 5, end: 15 }),
        after: Some(encode_tenancy_cursor(9, 10)),
        ..Default::default()
    };
    let decoded = TenancyQuery::try_from(&request).unwrap();
    assert_eq!(decoded.at, Some(9));
    assert_eq!(decoded.window, KeyHashRange::new(10, 15).unwrap());
    request.at = Some(8);
    assert!(TenancyQuery::try_from(&request).is_err());
    request.at = None;
    request.after = Some(encode_tenancy_cursor(9, 15));
    assert!(TenancyQuery::try_from(&request).is_err());
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use rtdb_typed::fence::{FenceIssuer, FenceLineage};
    use rtdb_value::coord::DatabaseId;

    use super::*;

    #[test]
    fn tenancy_claims_keep_the_reserved_tags_and_hash_the_participant() {
        let wire = proto::TenancyClaim {
            table: Some(proto::Table { schema: "app".into(), name: "custody".into() }),
            family: b"custody".as_slice().into(),
            range: Some(proto::CoordinateRange { start: u32::MAX, end: 1 << 32 }),
            participant: b"participant".as_slice().into(),
            tenure: 9,
        };
        let submit = proto::SubmitRequest { tenancy_claims: vec![wire.clone()], ..Default::default() };
        let part = proto::PublicationPart { tenancy_claims: vec![wire.clone()], ..Default::default() };
        assert_eq!(submit.encode_to_vec()[..2], [0xc2, 0x01]);
        assert_eq!(part.encode_to_vec()[0], 0x3a);
        let decoded = claim(&wire).unwrap();
        assert_eq!(decoded.family.as_slice(), b"custody");
        assert_eq!(decoded.expected.participant, digest(b"participant"));
        assert_eq!(decoded.expected.range.start(), u32::MAX);
        assert!(claim(&proto::TenancyClaim { tenure: 0, ..wire.clone() }).is_err());
        assert!(claim(&proto::TenancyClaim { family: b"custody\0member".as_slice().into(), ..wire }).is_err());
    }

    #[test]
    fn set_tenancy_decodes_its_own_mutation_and_hashes_client_bytes() {
        let issuer = FenceIssuer { generation: NonZeroU64::MIN, store_epoch: 0, lineage: FenceLineage::first(DatabaseId([4; 16])) };
        let span = proto::CoordinateRange { start: 17, end: 1 << 32 };
        let value = proto::SetTenancy {
            table: Some(proto::Table { schema: "app".into(), name: "custody".into() }),
            family: b"custody".as_slice().into(),
            replaced: vec![proto::TenancyCas { range: Some(span), participant: b"old".as_slice().into(), tenure: 3 }],
            seats: vec![proto::TenancySeat { range: Some(span), participant: b"new".as_slice().into(), claims_required: true }],
            decision: vec![9; 32].into(), issued_under: Some(fences::issuer_to_wire(issuer)),
            ..Default::default()
        };
        let envelope = proto::Mutation { op: Some(proto::mutation::Op::SetTenancy(value.clone())) };
        assert_eq!(envelope.encode_to_vec()[..2], [0xba, 0x01]);
        let decoded = set_tenancy(&value).unwrap();
        assert_eq!(decoded.issued_under, Some(issuer));
        assert_eq!(decoded.edit.replaced[0].participant, digest(b"old"));
        assert_eq!(decoded.edit.seats[0].participant, digest(b"new"));
        assert_eq!(decoded.edit.seats[0].range.end(), 1 << 32);
        assert_eq!(decoded.edit.decision, digest(&[9; 32]));
        assert!(set_tenancy(&proto::SetTenancy { family: b"invalid\0member".as_slice().into(), ..value.clone() }).is_err());
        assert_eq!(set_tenancy(&proto::SetTenancy { issued_under: None, ..value }).unwrap().issued_under, None);
    }
}
