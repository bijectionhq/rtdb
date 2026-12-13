//! Additive rtdb.data.v1 tenure-fence values and mutation operands.

use std::{collections::BTreeSet, num::NonZeroU64};

use bytes::Bytes;
use rtdb_typed::fence::{
    FenceClaim, FenceId, FenceIncarnation, FenceIssuer, FenceKey, FenceLineage, FenceNamespace,
    FenceSpan, FenceState, FenceUpper, FenceValue, FenceWrite, LineageStamp,
};
use rtdb_value::coord::{DatabaseId, Version};
use tonic::Status;

use crate::{data::v1 as proto, status::invalid_request_status};

fn fixed<const N: usize>(encoded: &[u8]) -> Result<[u8; N], Status> {
    encoded.try_into().map_err(|_| invalid_request_status("Invalid tenure fence field width"))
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
    Ok(FenceIssuer {
        store_epoch: wire.store_epoch,
        generation: NonZeroU64::new(wire.generation).ok_or_else(invalid)?,
        lineage: lineage(&wire.lineage)?,
    })
}

pub fn issuer_to_wire(issuer: FenceIssuer) -> proto::Lineage {
    proto::Lineage {
        generation: issuer.generation.get(),
        lineage: Bytes::copy_from_slice(&issuer.lineage.bytes()),
        store_epoch: issuer.store_epoch,
    }
}

pub fn id(wire: Option<&proto::FenceId>) -> Result<FenceId, Status> {
    let wire = wire.ok_or_else(invalid)?;
    Ok(FenceId {
        namespace: FenceNamespace(fixed(&wire.namespace)?),
        key: FenceKey::from_bytes(fixed(&wire.key)?),
    })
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
    request.expected_incarnation = expected.map(|incarnation| Bytes::copy_from_slice(&incarnation.bytes()));
    request
}

pub fn value(wire: Option<&proto::FenceValue>) -> Result<FenceValue, Status> {
    use proto::fence_value::V;
    match wire.and_then(|wire| wire.v.as_ref()) {
        Some(V::At(at)) => FenceValue::at(*at).ok_or_else(invalid),
        Some(V::Sealed(_)) => Ok(FenceValue::Sealed),
        None => Err(invalid()),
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
        raised_at: Version(NonZeroU64::new(wire.raised_at).ok_or_else(invalid)?.get()),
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
    if ids.len() != wire.len() {
        return Err(invalid());
    }
    Ok(ids)
}

pub fn stamp(wire: &proto::LineageStamp) -> Result<LineageStamp, Status> {
    LineageStamp::new(issuer(wire.stamp.as_ref())?, ledger_ids(&wire.sealed_ids)?, lineage(&wire.sealed_below)?)
        .ok_or_else(invalid)
}

pub fn stamp_to_wire(stamp: &LineageStamp, ledger: bool) -> proto::LineageStamp {
    proto::LineageStamp {
        stamp: Some(issuer_to_wire(stamp.issuer())),
        sealed_ids: stamp.sealed_ids().iter().map(|id| Bytes::copy_from_slice(&id.0)).collect(),
        sealed_below: Bytes::copy_from_slice(&stamp.sealed_below().bytes()),
        ledger,
    }
}

pub fn raise(wire: &proto::RaiseFence) -> Result<FenceWrite, Status> {
    Ok(FenceWrite::Raise {
        key: FenceKey::from_bytes(fixed(&wire.key)?),
        value: value(wire.value.as_ref())?,
        issued_under: wire.issued_under.as_ref().map(|observed| issuer(Some(observed))).transpose()?,
    })
}

pub fn seal(wire: &proto::SealFenceRange) -> Result<FenceWrite, Status> {
    use proto::seal_fence_range::Upper;
    let upper = match wire.upper.as_ref() {
        Some(Upper::To(to)) => FenceUpper::To(lineage(to)?),
        Some(Upper::IdEnd(_)) => FenceUpper::IdEnd,
        None => return Err(invalid()),
    };
    Ok(FenceWrite::Seal {
        span: FenceSpan::new(lineage(&wire.from)?, upper).ok_or_else(invalid)?,
        issued_under: issuer(wire.issued_under.as_ref())?,
    })
}

pub fn operator_seal(wire: &proto::OperatorSealFenceRange) -> Result<FenceWrite, Status> {
    wire.id_end.as_ref().ok_or_else(invalid)?;
    Ok(FenceWrite::OperatorSeal { namespace: FenceNamespace(fixed(&wire.namespace)?) })
}

pub fn confirm(wire: &proto::ConfirmFences) -> Result<FenceWrite, Status> {
    let from = lineage(&wire.from)?;
    let end = match from.upper() {
        FenceUpper::To(to) => wire.to.as_ref() == to.bytes().as_slice(),
        FenceUpper::IdEnd => wire.to.is_empty(),
    };
    if !end {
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
            to: match lineage.upper() {
                FenceUpper::To(to) => Bytes::copy_from_slice(&to.bytes()),
                FenceUpper::IdEnd => Bytes::new(),
            },
            issued_under: Some(issuer_to_wire(*issued_under)),
        }),
        FenceWrite::Stamp { stamp, ledger } => Op::LineageStamp(stamp_to_wire(stamp, *ledger)),
        FenceWrite::OperatorSeal { namespace } => Op::OperatorSealFenceRange(proto::OperatorSealFenceRange {
            namespace: Bytes::copy_from_slice(&namespace.0),
            id_end: Some(proto::Empty {}),
        }),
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
    fn tenure_fence_wire_keeps_distinct_escrow_and_fence_tags() {
        let escrow = proto::Mutation {
            op: Some(proto::mutation::Op::EscrowTenure(proto::EscrowTenure::default())),
            bound_debits: Vec::new(),
        }.encode_to_vec();
        assert_eq!(escrow, [0x9a, 0x01, 0x00]);
        let applied = proto::Applied {
            fences: vec![proto::FenceState::default()],
            escrow: Some(proto::EscrowReceipt::default()),
            ..Default::default()
        };
        assert_eq!(applied.encode_to_vec(), [0x62, 0x00, 0x6a, 0x00]);
    }
}
