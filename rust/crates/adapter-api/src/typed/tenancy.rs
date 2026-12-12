//! Additive Data wire operands for an ordered tenancy edit.

use std::num::NonZeroU64;

use rtdb_typed::{model::MAX_KEY_BYTES, tenancy::{SeatEdit, SetTenancy, TenancyMatch, TenancySeat, digest}};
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

pub fn set_tenancy(wire: &proto::SetTenancy) -> Result<SetTenancy, Status> {
    let table = super::table(wire.table.as_ref())?;
    if !(1..=MAX_KEY_BYTES).contains(&wire.family.len()) || wire.family.contains(&0) {
        return Err(invalid("a tenancy family requires a bounded nonempty family name"));
    }
    if wire.decision.len() != 32 {
        return Err(invalid("a tenancy decision requires 32 bytes"));
    }
    let replaced = wire.replaced.iter().map(|old| Ok(TenancyMatch {
        range: span_range(old.range.as_ref())?,
        participant: participant(&old.participant)?,
        tenure: NonZeroU64::new(old.tenure).ok_or_else(|| invalid("a tenancy tenure must be a positive version"))?,
    })).collect::<Result<_, Status>>()?;
    let seats = wire.seats.iter().map(|seat| Ok(TenancySeat {
        range: span_range(seat.range.as_ref())?,
        participant: participant(&seat.participant)?,
        claims_required: seat.claims_required,
    })).collect::<Result<_, Status>>()?;
    let vacate = wire.vacate.iter().map(range).collect::<Result<_, _>>()?;
    let issued_under = wire.issued_under.as_ref().map(|issuer| fences::issuer(Some(issuer))).transpose()?;
    Ok(SetTenancy {
        table, family: wire.family.to_vec(), issued_under,
        edit: SeatEdit { replaced, seats, vacate, decision: digest(&wire.decision) },
    })
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use rtdb_typed::fence::{FenceIssuer, FenceLineage};
    use rtdb_value::coord::DatabaseId;

    use super::*;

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
