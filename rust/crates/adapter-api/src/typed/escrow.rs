//! External tenure refusal codec for the native data protocol.

use rtdb_typed::escrow;
use tonic::Status;

use super::{invalid, proto};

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
