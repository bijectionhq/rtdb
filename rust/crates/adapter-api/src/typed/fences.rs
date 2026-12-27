//! Additive rtdb.data.v1 tenure-fence values and mutation operands.

use std::{collections::BTreeSet, num::NonZeroU64};

use bytes::Bytes;
use rtdb_typed::fence::{
    issued::{IssuedForm, issued_form, issued_of},
    FenceClaim, FenceId, FenceIncarnation, FenceIssuer, FenceKey, FenceLineage, FenceNamespace,
    FenceSpan, FenceState, FenceUpper, FenceValue, FenceWrite, LineageStamp,
};
use rtdb_value::coord::{DatabaseId, Version};
use rtdb_wire::status::Status;

use crate::{carried, data::v1 as proto, status::{field_refused, invalid_request_status}, told::{field::present, reach::Reach}};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_step;
use fences_step::ToldValue;

fn fixed<const N: usize>(encoded: &[u8]) -> Result<[u8; N], Status> {
    encoded.first_chunk().copied().filter(|_| fences_step::exact_width(encoded.len(), N))
        .ok_or_else(|| invalid_request_status("Invalid tenure fence field width"))
}

fn invalid() -> Status {
    invalid_request_status("Invalid tenure fence operand")
}

pub fn lineage(encoded: &[u8]) -> Result<FenceLineage, Status> {
    Ok(FenceLineage::from_bytes(fixed(encoded)?))
}

pub fn incarnation(encoded: &[u8]) -> Result<FenceIncarnation, Status> {
    Ok(FenceIncarnation::from_bytes(fixed(encoded)?))
}

pub fn issuer(wire: Option<&proto::Lineage>) -> Result<FenceIssuer, Status> {
    let wire = wire.ok_or_else(invalid)?;
    issued_of(carried::issuer(wire)).map(FenceIssuer::from).map_err(field_refused)
}

pub fn issuer_to_wire(issuer: FenceIssuer) -> proto::Lineage {
    let issued = issuer.issued();
    let IssuedForm { store_epoch, generation, lineage } = issued_form(&issued);
    proto::Lineage { generation, lineage: Bytes::copy_from_slice(lineage), store_epoch }
}

pub fn id(wire: Option<&proto::FenceId>) -> Result<FenceId, Status> {
    let wire = wire.ok_or_else(invalid)?;
    let carried::FenceForm { namespace, key } = carried::fence(wire);
    Ok(FenceId { namespace: FenceNamespace(fixed(namespace)?), key: FenceKey::from_bytes(fixed(key)?) })
}

pub fn id_to_wire(id: FenceId) -> proto::FenceId {
    proto::FenceId {
        namespace: Bytes::copy_from_slice(&id.namespace.0),
        key: Bytes::copy_from_slice(&id.key.bytes()),
    }
}

pub fn claims(wire: &[proto::FenceClaim]) -> Result<Vec<FenceClaim>, Status> {
    wire.iter().map(|claim| Ok(FenceClaim {
        fence: id(claim.fence.as_ref())?,
        value: NonZeroU64::new(claim.value).ok_or_else(invalid)?,
    })).collect()
}

pub fn claim_to_wire(claim: FenceClaim) -> proto::FenceClaim {
    proto::FenceClaim { fence: Some(id_to_wire(claim.fence)), value: claim.value.get() }
}

pub fn submit_premises(
    mut request: proto::SubmitRequest, claims: &[FenceClaim], expected: Option<FenceIncarnation>,
) -> proto::SubmitRequest {
    request.fence_claims = claims.iter().copied().map(claim_to_wire).collect();
    request.conditions = request.held_conditions();
    request.incarnation = Some(proto::submit_request::Incarnation::of(expected.map(|incarnation| Bytes::copy_from_slice(&incarnation.bytes()))));
    request
}

pub fn value(wire: Option<&proto::FenceValue>) -> Result<FenceValue, Status> {
    use proto::fence_value::V;
    let (at, sealed) = match wire.and_then(|wire| wire.v.as_ref()) {
        Some(V::At(at)) => (Some(*at), false),
        Some(V::Sealed(_)) => (None, true),
        None => (None, false),
    };
    match fences_step::told_value(at, sealed) {
        ToldValue::At(at) => FenceValue::at(at).ok_or_else(invalid),
        ToldValue::Sealed => Ok(FenceValue::Sealed),
        ToldValue::Refused => Err(invalid()),
    }
}

pub fn value_to_wire(value: FenceValue) -> proto::FenceValue {
    use proto::fence_value::V;
    proto::FenceValue { v: Some(match value {
        FenceValue::At(at) => V::At(at.get()),
        FenceValue::Sealed => V::Sealed(proto::Empty {}),
    }) }
}

pub fn state(wire: &proto::FenceState) -> Result<FenceState, Status> {
    Ok(FenceState {
        fence: id(wire.fence.as_ref())?,
        value: value(wire.value.as_ref())?,
        raised_at: Version(fences_step::positive(wire.raised_at).ok_or_else(invalid)?),
    })
}

pub fn state_to_wire(state: FenceState) -> proto::FenceState {
    proto::FenceState {
        fence: Some(id_to_wire(state.fence)),
        value: Some(value_to_wire(state.value)),
        raised_at: state.raised_at.0,
    }
}

pub fn ledger_ids(wire: &[Bytes]) -> Result<BTreeSet<DatabaseId>, Status> {
    let ids = wire.iter().map(|id| fixed(id).map(DatabaseId)).collect::<Result<BTreeSet<_>, _>>()?;
    if !fences_step::none_repeated(ids.len(), wire.len()) {
        return Err(invalid());
    }
    Ok(ids)
}

pub fn stamp(wire: &proto::LineageStamp) -> Result<LineageStamp, Status> {
    wire.whole().map_err(field_refused)?;
    LineageStamp::new(issuer(wire.stamp.as_ref())?, ledger_ids(&wire.sealed_ids)?, lineage(&wire.sealed_below)?)
        .ok_or_else(invalid)
}

pub fn stamp_to_wire(stamp: &LineageStamp, ledger: bool) -> proto::LineageStamp {
    proto::LineageStamp {
        stamp: Some(issuer_to_wire(stamp.issuer())),
        sealed_ids: stamp.sealed_ids().iter().map(|id| Bytes::copy_from_slice(&id.0)).collect(),
        sealed_below: Bytes::copy_from_slice(&stamp.sealed_below().bytes()),
        ledger: Some(ledger),
        listed: None,
    }.counted()
}

/// The write of a stamp, which says whether the ledger itself carries it.
pub fn stamp_write(wire: &proto::LineageStamp) -> Result<FenceWrite, Status> {
    let ledger = present("lineage_stamp.ledger", wire.ledger).map_err(field_refused)?;
    Ok(FenceWrite::Stamp { stamp: stamp(wire)?, ledger })
}

pub fn raise(wire: &proto::RaiseFence) -> Result<FenceWrite, Status> {
    Ok(FenceWrite::Raise {
        key: FenceKey::from_bytes(fixed(&wire.key)?),
        value: value(wire.value.as_ref())?,
        issued_under: wire.issued_under.as_ref().map(|observed| issuer(Some(observed))).transpose()?,
    })
}

pub fn seal(wire: &proto::SealFenceRange) -> Result<FenceWrite, Status> {
    let carried::RangeForm { from, to } = carried::fence_range(wire);
    let upper = match to.ok_or_else(invalid)? {
        Reach::To(to) => FenceUpper::To(lineage(to)?),
        Reach::Everything => FenceUpper::IdEnd,
    };
    Ok(FenceWrite::Seal {
        span: FenceSpan::new(lineage(from)?, upper).ok_or_else(invalid)?,
        issued_under: issuer(wire.issued_under.as_ref())?,
    })
}

/// The bytes of a span's end, or `None` where it goes on to the end of the identifiers.
fn upper_bytes(upper: FenceUpper) -> Option<[u8; 28]> {
    match upper {
        FenceUpper::To(to) => Some(to.bytes()),
        FenceUpper::IdEnd => None,
    }
}

pub fn confirm(wire: &proto::ConfirmFences) -> Result<FenceWrite, Status> {
    let from = lineage(&wire.from)?;
    if !fences_step::confirms_end(upper_bytes(from.upper()).as_ref().map(<[u8; 28]>::as_slice), &wire.to) {
        return Err(invalid());
    }
    Ok(FenceWrite::Confirm { lineage: from, issued_under: issuer(wire.issued_under.as_ref())? })
}

pub fn mutation_to_wire(write: &FenceWrite) -> proto::mutation::Op {
    use proto::mutation::Op;
    match write {
        FenceWrite::Raise { key, value, issued_under } => Op::RaiseFence(proto::RaiseFence {
            key: Bytes::copy_from_slice(&key.bytes()),
            value: Some(value_to_wire(*value)),
            issued_under: issued_under.map(issuer_to_wire),
        }),
        FenceWrite::Seal { span, issued_under } => Op::SealFenceRange(proto::SealFenceRange {
            from: Bytes::copy_from_slice(&span.from().bytes()),
            upper: Some(match span.upper() {
                FenceUpper::To(to) => proto::seal_fence_range::Upper::To(Bytes::copy_from_slice(&to.bytes())),
                FenceUpper::IdEnd => proto::seal_fence_range::Upper::IdEnd(proto::Empty {}),
            }),
            issued_under: Some(issuer_to_wire(*issued_under)),
        }),
        FenceWrite::Confirm { lineage, issued_under } => Op::ConfirmFences(proto::ConfirmFences {
            from: Bytes::copy_from_slice(&lineage.bytes()),
            to: Bytes::from(fences_step::written_end(upper_bytes(lineage.upper()).as_ref().map(<[u8; 28]>::as_slice))),
            issued_under: Some(issuer_to_wire(*issued_under)),
        }),
        FenceWrite::Stamp { stamp, ledger } => Op::LineageStamp(stamp_to_wire(stamp, *ledger)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn tenure_fence_wire_retains_positive_values_and_issued_store_edition() {
        let lineage = FenceLineage { ledger: DatabaseId([6; 16]), marker: 32, epoch: 5 };
        let issued_under = FenceIssuer { store_epoch: 7, generation: NonZeroU64::MIN, lineage };
        let key = FenceKey { lineage, slot: 2 };
        let original = FenceWrite::Raise { key, value: FenceValue::at(5).unwrap(), issued_under: Some(issued_under) };
        let encoded = proto::Mutation { op: Some(mutation_to_wire(&original)), bound_debits: Vec::new() }.encode_to_vec();
        assert_eq!(encoded[0], 14 << 3 | 2);
        let Some(proto::mutation::Op::RaiseFence(mut wire)) = proto::Mutation::decode(encoded.as_slice()).unwrap().op
        else { panic!("raise_fence") };
        assert_eq!(raise(&wire).unwrap(), original);
        wire.value = Some(proto::FenceValue { v: Some(proto::fence_value::V::At(0)) });
        assert!(raise(&wire).is_err());
    }

    #[test]
    fn an_issuer_or_a_stamp_that_leaves_a_field_out_is_refused_by_its_name() {
        let lineage = FenceLineage { ledger: DatabaseId([6; 16]), marker: 32, epoch: 5 };
        let first = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
        let wire = issuer_to_wire(first);
        assert_eq!(issuer(Some(&wire)).unwrap(), first);
        let refused = |wire: proto::Lineage| issuer(Some(&wire)).unwrap_err().message().to_owned();
        assert_eq!(refused(proto::Lineage { store_epoch: None, ..wire.clone() }), "issuer.store_epoch is missing");
        assert_eq!(refused(proto::Lineage { generation: None, ..wire.clone() }), "issuer.generation is missing");
        assert_eq!(refused(proto::Lineage { generation: Some(0), ..wire }), "issuer.generation is zero");
        let stamp = LineageStamp::new(first, BTreeSet::new(), lineage).unwrap();
        let sent = stamp_to_wire(&stamp, false);
        assert_eq!(stamp_write(&sent).unwrap(), FenceWrite::Stamp { stamp, ledger: false });
        let silent = proto::LineageStamp { ledger: None, ..sent };
        assert_eq!(stamp_write(&silent).unwrap_err().message(), "lineage_stamp.ledger is missing");
        let mut lost = stamp_to_wire(&LineageStamp::new(first, [DatabaseId([7; 16])].into(), lineage).unwrap(), false);
        lost.sealed_ids.clear();
        assert_eq!(stamp_write(&lost).unwrap_err().message(), "lineage_stamp.listed has another number of entries than its sender counted");
    }

    #[test]
    fn retired_mutations_do_not_alias_fence_operands() {
        for bytes in [[0x9a, 0x01, 0x00], [0xda, 0x01, 0x00]] {
            let mutation = proto::Mutation::decode(bytes.as_slice()).unwrap();
            assert!(mutation.op.is_none());
        }
        let applied = proto::Applied::decode([0x62, 0x00, 0x6a, 0x00].as_slice()).unwrap();
        assert_eq!(applied.fences, [proto::FenceState::default()]);
        assert_eq!(applied.encode_to_vec(), [0x62, 0x00]);
    }
}
