//! External tenure request and receipt codecs for the native data protocol.

use bytes::Bytes;
use rtdb_typed::escrow;
use tonic::Status;

use super::{bound_group, bound_group_to_wire, invalid, proto};

pub fn escrow_movement_to_wire(movement: &escrow::Movement) -> proto::EscrowTenure {
    use proto::escrow_tenure::{Action, Issue, Reclaim, Redeem, Release, SettleCapacity};
    let request = movement.request;
    let action = match request.action {
        escrow::Action::Issue { holder, units } => Action::Issue(Issue { holder: Bytes::copy_from_slice(&holder), units }),
        escrow::Action::Redeem { reservation, units } => Action::Redeem(Redeem { reservation: Bytes::copy_from_slice(&reservation), units }),
        escrow::Action::Reclaim => Action::Reclaim(Reclaim {}),
        escrow::Action::SettleCapacity { units } => Action::SettleCapacity(SettleCapacity { units }),
        escrow::Action::Release { reservation } => Action::Release(Release { reservation: Bytes::copy_from_slice(&reservation) }),
    };
    proto::EscrowTenure {
        bound: Some(bound_group_to_wire(&movement.bound)), issuer: Bytes::copy_from_slice(&request.account.issuer),
        account: Bytes::copy_from_slice(&request.account.account), generation: request.generation, action: Some(action),
    }
}

pub fn escrow_movement_from_wire(wire: &proto::EscrowTenure) -> Result<escrow::Movement, Status> {
    use proto::escrow_tenure::Action;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow identity has 32 bytes"));
    let action = match wire.action.as_ref().ok_or_else(|| invalid("Missing escrow action"))? {
        Action::Issue(issue) if issue.units != 0 => escrow::Action::Issue { holder: identity(&issue.holder)?, units: issue.units },
        Action::Redeem(redeem) if redeem.units != 0 => escrow::Action::Redeem { reservation: identity(&redeem.reservation)?, units: redeem.units },
        Action::Reclaim(_) => escrow::Action::Reclaim,
        Action::SettleCapacity(settle) if settle.units != 0 => escrow::Action::SettleCapacity { units: settle.units },
        Action::Release(release) => escrow::Action::Release { reservation: identity(&release.reservation)? },
        Action::Issue(_) | Action::Redeem(_) | Action::SettleCapacity(_) => return Err(invalid("An escrow charge or issuance must be positive")),
    };
    if wire.generation == 0 {
        return Err(invalid("An escrow tenure must be positive"));
    }
    Ok(escrow::Movement {
        bound: bound_group(wire.bound.as_ref().ok_or_else(|| invalid("Missing escrow bound"))?)?,
        request: escrow::Request {
            account: escrow::AccountId { issuer: identity(&wire.issuer)?, account: identity(&wire.account)? },
            generation: wire.generation, action,
        },
    })
}

pub fn escrow_receipt_to_wire(receipt: escrow::Receipt) -> proto::EscrowReceipt {
    use proto::escrow_receipt::{CapacitySettled, Issued, Outcome, Reclaimed, Redeemed, Released};
    let outcome = match receipt {
        escrow::Receipt::Issued { units, expires } => Outcome::Issued(Issued { units, expires_micros: expires }),
        escrow::Receipt::Redeemed { reservation, units } => Outcome::Redeemed(Redeemed { reservation: Bytes::copy_from_slice(&reservation), units }),
        escrow::Receipt::Reclaimed { returned, seal } => Outcome::Reclaimed(Reclaimed {
            returned,
            seal: seal.map(|seal| proto::escrow_receipt::reclaimed::Seal {
                generation: seal.generation, reservations: Bytes::copy_from_slice(&seal.reservations),
            }),
        }),
        escrow::Receipt::CapacitySettled { fits } => Outcome::CapacitySettled(CapacitySettled { fits }),
        escrow::Receipt::Released { reservation, returned } => Outcome::Released(Released { reservation: Bytes::copy_from_slice(&reservation), returned }),
    };
    proto::EscrowReceipt { outcome: Some(outcome) }
}

pub fn escrow_receipt_from_wire(wire: &proto::EscrowReceipt) -> Result<escrow::Receipt, Status> {
    use proto::escrow_receipt::Outcome;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow reservation has 32 bytes"));
    match wire.outcome.as_ref().ok_or_else(|| invalid("Missing escrow receipt"))? {
        Outcome::Issued(issued) if issued.units != 0 => Ok(escrow::Receipt::Issued { units: issued.units, expires: issued.expires_micros }),
        Outcome::Redeemed(redeemed) if redeemed.units != 0 => Ok(escrow::Receipt::Redeemed {
            reservation: identity(&redeemed.reservation)?, units: redeemed.units,
        }),
        Outcome::Reclaimed(reclaimed) => Ok(escrow::Receipt::Reclaimed {
            returned: reclaimed.returned,
            seal: reclaimed.seal.as_ref().map(|seal| {
                if seal.generation == 0 {
                    return Err(invalid("An escrow seal needs a positive generation"));
                }
                Ok::<_, Status>(escrow::ReclaimSeal { generation: seal.generation, reservations: identity(&seal.reservations)? })
            }).transpose()?,
        }),
        Outcome::CapacitySettled(settled) => Ok(escrow::Receipt::CapacitySettled { fits: settled.fits }),
        Outcome::Released(released) => Ok(escrow::Receipt::Released {
            reservation: identity(&released.reservation)?, returned: released.returned,
        }),
        Outcome::Issued(_) | Outcome::Redeemed(_) => Err(invalid("An escrow charge or issuance receipt must be positive")),
    }
}
