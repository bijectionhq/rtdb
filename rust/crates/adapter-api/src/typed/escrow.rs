//! External tenure request and receipt codecs for the native data protocol.

use bytes::Bytes;
use rtdb_typed::escrow;
use tonic::Status;

use super::{bound_group, bound_group_to_wire, invalid, proto};

pub fn escrow_denied_to_wire(cause: escrow::Refusal) -> proto::refusal::EscrowDenied {
    use proto::refusal::escrow_denied::{Kind, SettlementReason};
    use escrow::Refusal;

    let (kind, reason) = match cause {
        Refusal::Unauthorized => (Kind::Unauthorized, None),
        Refusal::Fenced => (Kind::Fenced, None),
        Refusal::Exhausted => (Kind::Exhausted, None),
        Refusal::Invalid => (Kind::Invalid, None),
        Refusal::ReceiptUnknown => (Kind::ReceiptUnknown, None),
        Refusal::SettlementRequired { reason } => {
            let reason = match reason {
                escrow::SettlementReason::NotLending => SettlementReason::NotLending,
                escrow::SettlementReason::DueCharges => SettlementReason::DueCharges,
            };
            (Kind::SettlementRequired, Some(reason as i32))
        }
    };
    proto::refusal::EscrowDenied { kind: kind as i32, reason }
}

pub fn escrow_denied_from_wire(wire: &proto::refusal::EscrowDenied) -> Result<escrow::Refusal, Status> {
    use proto::refusal::escrow_denied::{Kind, SettlementReason};
    use escrow::Refusal;

    match (Kind::try_from(wire.kind), wire.reason) {
        (Ok(Kind::Unauthorized), None) => Ok(Refusal::Unauthorized),
        (Ok(Kind::Fenced), None) => Ok(Refusal::Fenced),
        (Ok(Kind::Exhausted), None) => Ok(Refusal::Exhausted),
        (Ok(Kind::Invalid), None) => Ok(Refusal::Invalid),
        (Ok(Kind::ReceiptUnknown), None) => Ok(Refusal::ReceiptUnknown),
        (Ok(Kind::SettlementRequired), Some(reason)) => match SettlementReason::try_from(reason) {
            Ok(SettlementReason::NotLending) => Ok(Refusal::SettlementRequired { reason: escrow::SettlementReason::NotLending }),
            Ok(SettlementReason::DueCharges) => Ok(Refusal::SettlementRequired { reason: escrow::SettlementReason::DueCharges }),
            _ => Err(invalid("An escrow settlement refusal needs a recognized reason")),
        },
        _ => Err(invalid("Invalid escrow refusal")),
    }
}

pub fn escrow_movement_to_wire(movement: &escrow::Movement) -> proto::EscrowTenure {
    use proto::escrow_tenure::{AbandonCharge, Action, Issue, Redeem, Release, SettleCapacity};
    let request = movement.request;
    let action = match request.action {
        escrow::Action::Issue { holder, units, fence } => Action::Issue(Issue {
            holder: Bytes::copy_from_slice(&holder), units, fence: Some(super::fences::id_to_wire(fence)),
        }),
        escrow::Action::Redeem { reservation, units, fence } => Action::Redeem(Redeem {
            reservation: Bytes::copy_from_slice(&reservation), units, fence: Some(super::fences::id_to_wire(fence)),
        }),
        escrow::Action::SettleCapacity { units } => Action::SettleCapacity(SettleCapacity { units }),
        escrow::Action::Release(escrow::ChargeRef { reservation, original_claim, original_incarnation }) => Action::Release(Release {
            reservation: Bytes::copy_from_slice(&reservation), original_claim: Some(super::fences::claim_to_wire(original_claim)), original_incarnation: Bytes::copy_from_slice(&original_incarnation.bytes()),
        }),
        escrow::Action::AbandonCharge(escrow::ChargeRef { reservation, original_claim, original_incarnation }) => Action::AbandonCharge(AbandonCharge {
            reservation: Bytes::copy_from_slice(&reservation), original_claim: Some(super::fences::claim_to_wire(original_claim)), original_incarnation: Bytes::copy_from_slice(&original_incarnation.bytes()),
        }),
    };
    proto::EscrowTenure {
        bound: Some(bound_group_to_wire(&movement.bound)), issuer: Bytes::copy_from_slice(&request.account.issuer),
        account: Bytes::copy_from_slice(&request.account.account), declaration_generation: request.declaration_generation.get(), action: Some(action),
    }
}

pub fn escrow_movement_from_wire(wire: &proto::EscrowTenure) -> Result<escrow::Movement, Status> {
    use proto::escrow_tenure::Action;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow identity has 32 bytes"));
    let charge = |reservation: &[u8], original_claim: Option<&proto::FenceClaim>, original_incarnation: &[u8]| -> Result<escrow::ChargeRef, Status> {
        let claim = original_claim.ok_or_else(|| invalid("Missing original escrow claim"))?;
        let original_claim = super::fences::claims(std::slice::from_ref(claim))?.remove(0);
        let original_incarnation = super::fences::incarnation(original_incarnation)?;
        Ok(escrow::ChargeRef { reservation: identity(reservation)?, original_claim, original_incarnation })
    };
    let action = match wire.action.as_ref().ok_or_else(|| invalid("Missing escrow action"))? {
        Action::Issue(issue) => escrow::Action::Issue { holder: identity(&issue.holder)?, units: issue.units, fence: super::fences::id(issue.fence.as_ref())? },
        Action::Redeem(redeem) => escrow::Action::Redeem {
            reservation: identity(&redeem.reservation)?, units: redeem.units, fence: super::fences::id(redeem.fence.as_ref())?,
        },
        Action::SettleCapacity(settle) => escrow::Action::SettleCapacity { units: settle.units },
        Action::Release(release) => escrow::Action::Release(charge(&release.reservation, release.original_claim.as_ref(), &release.original_incarnation)?),
        Action::AbandonCharge(abandon) => escrow::Action::AbandonCharge(charge(&abandon.reservation, abandon.original_claim.as_ref(), &abandon.original_incarnation)?),
    };
    let declaration_generation = std::num::NonZeroU64::new(wire.declaration_generation)
        .ok_or_else(|| invalid("An escrow declaration generation must be positive"))?;
    Ok(escrow::Movement {
        bound: bound_group(wire.bound.as_ref().ok_or_else(|| invalid("Missing escrow bound"))?)?,
        request: escrow::Request {
            account: escrow::AccountId { issuer: identity(&wire.issuer)?, account: identity(&wire.account)? },
            declaration_generation, action,
        },
    })
}

pub fn escrow_receipt_to_wire(receipt: escrow::Receipt) -> proto::EscrowReceipt {
    use proto::escrow_receipt::{Abandoned, CapacitySettled, Issued, Outcome, Redeemed, Released};
    let outcome = match receipt {
        escrow::Receipt::Issued { units } => Outcome::Issued(Issued { units }),
        escrow::Receipt::Redeemed { reservation, units } => Outcome::Redeemed(Redeemed { reservation: Bytes::copy_from_slice(&reservation), units }),
        escrow::Receipt::Abandoned { reservation, units } => Outcome::Abandoned(Abandoned { reservation: Bytes::copy_from_slice(&reservation), units }),
        escrow::Receipt::CapacitySettled { fits } => Outcome::CapacitySettled(CapacitySettled { fits }),
        escrow::Receipt::Released { reservation, returned } => Outcome::Released(Released { reservation: Bytes::copy_from_slice(&reservation), returned }),
    };
    proto::EscrowReceipt { outcome: Some(outcome) }
}

pub fn escrow_receipt_from_wire(wire: &proto::EscrowReceipt) -> Result<escrow::Receipt, Status> {
    use proto::escrow_receipt::Outcome;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow reservation has 32 bytes"));
    match wire.outcome.as_ref().ok_or_else(|| invalid("Missing escrow receipt"))? {
        Outcome::Issued(issued) if issued.units != 0 => Ok(escrow::Receipt::Issued { units: issued.units }),
        Outcome::Redeemed(redeemed) if redeemed.units != 0 => Ok(escrow::Receipt::Redeemed {
            reservation: identity(&redeemed.reservation)?, units: redeemed.units,
        }),
        Outcome::Abandoned(abandoned) if abandoned.units != 0 => Ok(escrow::Receipt::Abandoned {
            reservation: identity(&abandoned.reservation)?, units: abandoned.units,
        }),
        Outcome::CapacitySettled(settled) => Ok(escrow::Receipt::CapacitySettled { fits: settled.fits }),
        Outcome::Released(released) => Ok(escrow::Receipt::Released {
            reservation: identity(&released.reservation)?, returned: released.returned,
        }),
        Outcome::Issued(_) | Outcome::Redeemed(_) | Outcome::Abandoned(_) => Err(invalid("An escrow charge or issuance receipt must be positive")),
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn the_settlement_reason_has_its_assigned_wire_tag() {
        for (reason, tag) in [(escrow::SettlementReason::NotLending, 1), (escrow::SettlementReason::DueCharges, 2)] {
            let refusal = escrow::Refusal::SettlementRequired { reason };
            let wire = escrow_denied_to_wire(refusal);
            assert_eq!(wire.encode_to_vec(), [8, 7, 16, tag]);
            assert_eq!(escrow_denied_from_wire(&wire).unwrap(), refusal);
        }
    }

    #[test]
    fn malformed_or_legacy_escrow_denials_are_rejected() {
        for (kind, reason) in [(7, None), (7, Some(0)), (7, Some(3)), (3, Some(1)), (5, None)] {
            assert!(escrow_denied_from_wire(&proto::refusal::EscrowDenied { kind, reason }).is_err());
        }
    }
}
