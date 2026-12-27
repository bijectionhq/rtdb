//! The refusals of the reservation book, as a caller meets them (SHARD-v2 R40).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reservation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reservation_w41_step;
use reservation_w41_step::{Fixed, ended_span, fixed_refusal};

use rtdb_value::{error::Anomaly, timestamp::Timestamp};

/// Which refusal it is, for the rules of the two step modules. Up to four its text is fixed.
fn reservation_refusal_tag(refusal: &rtdb_typed_model::reservation::Refusal) -> u8 {
    use rtdb_typed_model::reservation::Refusal;
    match refusal {
        Refusal::Disabled => 0,
        Refusal::EmptyFootprint | Refusal::InvalidFootprint => 1,
        Refusal::SequenceExhausted => 2,
        Refusal::InvalidTicket => 3,
        Refusal::Expired => 4,
        Refusal::StockExhausted(_) => 5,
        Refusal::Restored { .. } => 6,
        Refusal::Succeeded(_) => 7,
    }
}

fn static_reservation_refusal(tag: u8) -> Anomaly {
    use rtdb_value::error::{FaultKind, Kind};
    let (code, message) = match fixed_refusal(tag) {
        Fixed::Disabled => (crate::errors::RESERVATION_DISABLED, "The ordering owner takes no reservation"),
        Fixed::Footprint => (crate::errors::RESERVATION_FOOTPRINT, "The reservation's footprint cannot be held"),
        Fixed::Sequence => (Kind::Fault(FaultKind::Internal).code(), "The reservation sequence is exhausted"),
        Fixed::Ticket => (crate::errors::RESERVATION_INVALID, "The ordering owner holds no live turn for the ticket"),
        Fixed::Lapsed => (crate::errors::RESERVATION_EXPIRED, "The reserved turn lapsed before its decision"),
    };
    Anomaly::from_code(code, message)
}

fn reservation_stock_exhausted(exhaustion: rtdb_value::error::ReservationStockExhaustion) -> Anomaly {
    use rtdb_value::error::{ConflictKind, Kind, ReservationStock};
    let stock = if reservation_step::stock_exhausted_is_count(matches!(exhaustion.stock, ReservationStock::Count)) {
        "count"
    } else {
        "lease time"
    };
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)).code(),
        format!("The dedicated turn exceeds the database {stock} limit"),
    )
}

/// The refusal of the ordering owner's reservation `refusal` (SHARD-v2 R40, K1), as a typed error: a lapsed turn ends
/// `Expired` with no effect, and a full book reports the exhausted reservation stock.
pub fn reservation_refused(refusal: rtdb_typed_model::reservation::Refusal) -> Anomaly {
    use rtdb_typed_model::reservation::Refusal;
    let tag = reservation_refusal_tag(&refusal);
    match reservation_step::reservation_refusal_form(tag) {
        reservation_step::ReservationRefusalForm::StaticCode => static_reservation_refusal(tag),
        reservation_step::ReservationRefusalForm::StockExhausted => match refusal {
            Refusal::StockExhausted(exhaustion) => reservation_stock_exhausted(exhaustion),
            _ => static_reservation_refusal(tag),
        },
        reservation_step::ReservationRefusalForm::Restored => match refusal {
            Refusal::Restored { database, fence } => reservation_restored(database, fence.marker, fence.cap, fence.cap_time),
            _ => static_reservation_refusal(tag),
        },
        reservation_step::ReservationRefusalForm::Succeeded => match refusal {
            Refusal::Succeeded(succession) => reservation_succeeded(succession),
            _ => static_reservation_refusal(tag),
        },
    }
}

/// A stale reservation cannot order a fresh keyed write and leaves the key's prior use unknown.
pub fn reservation_order_refusal(error: Anomaly) -> Anomaly {
    if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone)) {
        error.with_prior_use_unknown()
    } else {
        error
    }
}

/// The refusal of a reservation ticket, turn or deciding conflict of `database` from an incarnation the in-place restore whose
/// marker is `marker`, at the cut `cap` (time `cap_time`), ended (SHARD-v2 R60 §3).
pub fn reservation_restored(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Anomaly {
    Anomaly::undone_by(
        crate::errors::RESERVATION_RESTORED, "The reservation belongs to an incarnation an in-place restore ended",
        database, marker, cap, cap_time,
    )
}

/// The refusal at the successor of a reservation ticket or deciding conflict of the database it succeeded (SHARD-v2 R60 §3).
pub fn reservation_succeeded(succession: rtdb_typed_model::reservation::Succession) -> Anomaly {
    let predecessor: String = succession.predecessor.iter().map(|byte| format!("{byte:02x}")).collect();
    let (marker, cap) = ended_span(succession.cut);
    Anomaly::undone_by(
        crate::errors::RESERVATION_SUCCEEDED, "The reservation belongs to a database a new database succeeded",
        succession.successor, marker, cap, succession.cut_time,
    )
    .with_context("predecessor", predecessor.into())
}

/// The answer to a submission deferred behind an earlier live reservation it yields to (SHARD-v2 R40): no effect is held, and
/// the submission is ordered again once that turn ends or at `until`, when it lapses.
pub fn reservation_deferred(until: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RESERVATION_DEFERRED, "The submission yields to an earlier reservation's turn")
        .with_context("until-micros", until.0.into())
}
