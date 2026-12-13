use prost::{Message, Oneof};
use rtdb_value::{error::Result, reservation::Requirement};

use super::invalid;
use crate::log_record::reservation::{ReservationEvent, ReservationRecord};

#[derive(Message)]
struct Empty {}

/// SHARD-v2 R40: one event of home's reservation book, for the turn `sequence`.
#[derive(Message)]
pub(super) struct Reservation {
    #[prost(uint64, tag = "1")]
    sequence: u64,
    #[prost(oneof = "WireReservation", tags = "2, 3, 4, 5")]
    event: Option<WireReservation>,
}

#[derive(Oneof)]
enum WireReservation {
    #[prost(message, tag = "2")]
    Reserved(WireReserved),
    #[prost(message, tag = "3")]
    Ended(Empty),
    #[prost(message, tag = "4")]
    Lapsed(Empty),
    #[prost(message, tag = "5")]
    Redeemed(WireRedeemed),
}

#[derive(Message)]
struct WireReserved {
    #[prost(bytes = "vec", tag = "1")]
    principal: Vec<u8>,
    // Reserved under R68: tag 2, "class".
    #[prost(int64, tag = "3")]
    lapse: i64,
    #[prost(bytes = "vec", tag = "4")]
    footprint: Vec<u8>,
    #[prost(bytes = "vec", tag = "5")]
    requirement: Vec<u8>,
}

#[derive(Message)]
struct WireRedeemed {
    #[prost(message, optional, tag = "1")]
    turn: Option<WireReserved>,
    #[prost(uint64, tag = "2")]
    predecessor: u64,
    #[prost(bytes = "vec", tag = "3")]
    attempt: Vec<u8>,
    #[prost(uint64, tag = "4")]
    lease_micros: u64,
}

pub(super) fn encode(record: &ReservationRecord) -> Reservation {
    let ReservationRecord { sequence, event } = record;
    Reservation {
        sequence: *sequence,
        event: Some(match event {
            ReservationEvent::Reserved { principal, requirement, lapse, footprint } => WireReservation::Reserved(WireReserved {
                principal: principal.to_vec(), requirement: requirement.encode(), lapse: *lapse, footprint: footprint.clone(),
            }),
            ReservationEvent::Redeemed { principal, requirement, lapse, footprint, predecessor, attempt, lease_micros } => {
                WireReservation::Redeemed(WireRedeemed {
                    turn: Some(WireReserved { principal: principal.to_vec(), requirement: requirement.encode(), lapse: *lapse, footprint: footprint.clone() }),
                    predecessor: *predecessor, attempt: attempt.to_vec(), lease_micros: *lease_micros,
                })
            }
            ReservationEvent::Ended => WireReservation::Ended(Empty {}),
            ReservationEvent::Lapsed => WireReservation::Lapsed(Empty {}),
        }),
    }
}

pub(super) fn decode(reservation: Reservation) -> Result<ReservationRecord> {
    if reservation.sequence == 0 {
        return Err(invalid("A reservation turn has a sequence above 0"));
    }
    let event = match reservation.event.ok_or_else(|| invalid("A reservation record must contain an event"))? {
        WireReservation::Reserved(reserved) => ReservationEvent::Reserved {
            principal: reserved.principal.try_into().map_err(|_| invalid("A reservation's principal has 32 bytes"))?,
            requirement: Requirement::decode(&reserved.requirement).map_err(|_| invalid("A reservation requires a canonical R68 requirement"))?,
            lapse: reserved.lapse,
            footprint: reserved.footprint,
        },
        WireReservation::Ended(_) => ReservationEvent::Ended,
        WireReservation::Lapsed(_) => ReservationEvent::Lapsed,
        WireReservation::Redeemed(redeemed) => {
            let turn = redeemed.turn.ok_or_else(|| invalid("A redemption carries its granted turn"))?;
            if redeemed.lease_micros == 0 { return Err(invalid("A redemption grants a positive lease")); }
            ReservationEvent::Redeemed {
                principal: turn.principal.try_into().map_err(|_| invalid("A reservation's principal has 32 bytes"))?,
                requirement: Requirement::decode(&turn.requirement).map_err(|_| invalid("A redemption requires a canonical R68 requirement"))?,
                lapse: turn.lapse, footprint: turn.footprint, predecessor: redeemed.predecessor,
                attempt: redeemed.attempt.try_into().map_err(|_| invalid("A redemption's attempt has 32 bytes"))?,
                lease_micros: redeemed.lease_micros,
            }
        }
    };
    Ok(ReservationRecord { sequence: reservation.sequence, event })
}
