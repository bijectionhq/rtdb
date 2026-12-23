use prost::{Message, Oneof};
use rtdb_value::error::Result;

use crate::log_record::invalid;
use crate::log_record::reservation::{ReservationEvent, ReservationRecord};

#[derive(Message)]
struct Empty {}

/// SHARD-v2 R40: one event of home's reservation book, for the turn `sequence`.
#[derive(Message)]
pub(in crate::log_record) struct Reservation {
    #[prost(uint64, optional, tag = "1")]
    sequence: Option<u64>,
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
    #[prost(bytes = "vec", optional, tag = "1")]
    principal: Option<Vec<u8>>,
    // Reserved: tag 2 (class), tag 5 (requirement).
    #[prost(sint64, optional, tag = "3")]
    lapse: Option<i64>,
    #[prost(bytes = "vec", optional, tag = "4")]
    footprint: Option<Vec<u8>>,
}

#[derive(Message)]
struct WireRedeemed {
    #[prost(message, optional, tag = "1")]
    turn: Option<WireReserved>,
    #[prost(uint64, optional, tag = "2")]
    predecessor: Option<u64>,
    #[prost(bytes = "vec", optional, tag = "3")]
    attempt: Option<Vec<u8>>,
    #[prost(uint64, optional, tag = "4")]
    lease_micros: Option<u64>,
}

/// Refuses what [`decode`] refuses: a turn without a sequence, and a redemption without a lease.
pub(in crate::log_record) fn encode(record: &ReservationRecord) -> Result<Reservation> {
    let ReservationRecord { sequence, event } = record;
    if *sequence == 0 { return Err(invalid("A dedicated turn requires a sequence above zero")); }
    if matches!(event, ReservationEvent::Redeemed { lease_micros: 0, .. }) {
        return Err(invalid("A redemption grants a positive lease"));
    }
    Ok(Reservation {
        sequence: Some(*sequence),
        event: Some(match event {
            ReservationEvent::Reserved { principal, lapse, footprint } => WireReservation::Reserved(WireReserved {
                principal: Some(principal.to_vec()), lapse: Some(*lapse), footprint: Some(footprint.clone()),
            }),
            ReservationEvent::Redeemed { principal, lapse, footprint, predecessor, attempt, lease_micros } => {
                WireReservation::Redeemed(WireRedeemed {
                    turn: Some(WireReserved { principal: Some(principal.to_vec()), lapse: Some(*lapse), footprint: Some(footprint.clone()) }),
                    predecessor: Some(*predecessor), attempt: Some(attempt.to_vec()), lease_micros: Some(*lease_micros),
                })
            }
            ReservationEvent::Ended => WireReservation::Ended(Empty {}),
            ReservationEvent::Lapsed => WireReservation::Lapsed(Empty {}),
        }),
    })
}

pub(in crate::log_record) fn decode(reservation: Reservation) -> Result<ReservationRecord> {
    let sequence = reservation.sequence.filter(|sequence| *sequence > 0)
        .ok_or_else(|| invalid("A dedicated turn requires a sequence above zero"))?;
    let event = match reservation.event.ok_or_else(|| invalid("A dedicated turn edit requires an event"))? {
        WireReservation::Reserved(reserved) => {
            let (principal, lapse, footprint) = stock(reserved)?;
            ReservationEvent::Reserved { principal, lapse, footprint }
        }
        WireReservation::Ended(_) => ReservationEvent::Ended,
        WireReservation::Lapsed(_) => ReservationEvent::Lapsed,
        WireReservation::Redeemed(redeemed) => {
            let turn = redeemed.turn.ok_or_else(|| invalid("A redemption carries its granted turn"))?;
            let (principal, lapse, footprint) = stock(turn)?;
            ReservationEvent::Redeemed {
                principal, lapse, footprint,
                predecessor: redeemed.predecessor.ok_or_else(|| invalid("A redemption requires its ordered predecessor"))?,
                attempt: redeemed.attempt.and_then(|attempt| attempt.try_into().ok())
                    .ok_or_else(|| invalid("A redemption requires a 32-byte attempt digest"))?,
                lease_micros: redeemed.lease_micros.filter(|lease| *lease > 0)
                    .ok_or_else(|| invalid("A redemption grants a positive lease"))?,
            }
        }
    };
    Ok(ReservationRecord { sequence, event })
}

fn stock(turn: WireReserved) -> Result<([u8; 32], i64, Vec<u8>)> {
    let principal = turn.principal.and_then(|id| id.try_into().ok())
        .ok_or_else(|| invalid("A dedicated turn requires a 32-byte principal"))?;
    let lapse = turn.lapse.ok_or_else(|| invalid("A dedicated turn requires a lapse"))?;
    let footprint = turn.footprint.ok_or_else(|| invalid("A dedicated turn requires a footprint"))?;
    Ok((principal, lapse, footprint))
}
