//! Tickets, authenticated conflicts and refusals of the ordering owner.

use bincode::Options;
use rtdb_index_witness::witness::DerivedFootprint;
use rtdb_storage_encoding::hash::Digest;
use rtdb_typed_model::{filter::Predicate, summary_witness::SummaryWitness};
use rtdb_value::codec::{CanonicalCodec, image};
use serde::{Deserialize, Serialize};
use ticket::{AfterConflict, ConflictId, Refusal, Succession, Ticket};

pub mod ticket;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod conflict_step;
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Limits {
    pub attempt_lease_micros: std::num::NonZeroU64,
}

/// A hosted decision's authenticated input for the next attempt's reservation.
/// The adapter seals these bytes under a database-bound purpose before returning them to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecidingConflict {
    pub database: [u8; 16],
    pub principal: Digest,
    pub scope: Digest,
    pub incarnation: u64,
    pub position: u64,
    pub attempt: Digest,
    pub guard: usize,
}

impl DecidingConflict {
    pub const HEADER_BYTES: usize = conflict_step::header_bytes();

    /// Bounds encoding work and keeps the raw footprint out of the public reply.
    pub fn encode(&self, footprint: &[u8]) -> Result<Vec<u8>, Refusal> {
        let guard = conflict_step::encode_guard(self.guard, footprint.len() as u64, MAX_FOOTPRINT_BYTES)
            .ok_or(Refusal::InvalidFootprint)?;
        let mut bytes = image(&stored::ConflictHeader {
            database: self.database,
            principal: self.principal,
            scope: self.scope,
            incarnation: self.incarnation,
            position: self.position,
            attempt: self.attempt,
            guard,
        });
        bytes.extend_from_slice(footprint);
        Ok(bytes)
    }

    /// Decodes a conflict payload after the caller has authenticated its seal and purpose.
    pub fn decode(bytes: &[u8]) -> Result<(Self, &[u8]), Refusal> {
        let (header, footprint) = stored::ConflictHeader::restore(bytes).map_err(|_| Refusal::InvalidFootprint)?;
        let guard = conflict_step::decode_guard(header.guard, footprint.len() as u64, MAX_FOOTPRINT_BYTES)
            .ok_or(Refusal::InvalidFootprint)?;
        let evidence = Self {
            database: header.database,
            principal: header.principal,
            scope: header.scope,
            incarnation: header.incarnation,
            position: header.position,
            attempt: header.attempt,
            guard,
        };
        Ok((evidence, footprint))
    }
}

impl AfterConflict {
    /// Constructs the hosted reservation input from the authenticated deciding attempt.
    pub fn admitted(evidence: DecidingConflict, footprint: Vec<Footprint>) -> Self {
        Self::new(evidence.database, evidence.principal, evidence.incarnation, Ok(footprint))
            .redeeming(ConflictId { predecessor: evidence.position, attempt: evidence.attempt })
    }

    /// The footprint the reservation will hold, or why the attempt has none.
    pub fn footprint(&self) -> Result<&[Footprint], Refusal> { self.footprint.as_deref().map_err(|refusal| *refusal) }
}

/// The most bytes of one reservation's encoded footprint a durable record carries or a decode reads.
pub const MAX_FOOTPRINT_BYTES: u64 = conflict_step::footprint_limit();

/// One guard of a conflicting attempt, as a reservation holds it: the rows a predicate selects, or a signed dependency.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Footprint {
    Predicate(Predicate),
    Signed { predicate: Predicate, dependency: DerivedFootprint<SummaryWitness> },
}

impl Footprint {
    fn codec() -> impl bincode::Options { bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(MAX_FOOTPRINT_BYTES) }

    /// The canonical bytes of a reservation's footprint, which home's durable book carries as a record (SHARD-v2 R40): a
    /// footprint that does not fit [`MAX_FOOTPRINT_BYTES`] has none, and is refused [`Refusal::InvalidFootprint`].
    pub fn encode_all(footprint: &[Footprint]) -> Result<Vec<u8>, Refusal> {
        Self::codec().serialize(footprint).map_err(|_| Refusal::InvalidFootprint)
    }

    /// The footprint [`Footprint::encode_all`] encoded; bytes that are not exactly one are refused [`Refusal::InvalidFootprint`].
    pub fn decode_all(bytes: &[u8]) -> Result<Vec<Footprint>, Refusal> {
        Self::codec().deserialize(bytes).map_err(|_| Refusal::InvalidFootprint)
    }

    pub fn predicate(&self) -> &Predicate {
        match self {
            Self::Predicate(predicate) | Self::Signed { predicate, .. } => predicate,
        }
    }
}

#[derive(Default)]
pub struct Order<'a> {
    pub attempt: Option<&'a Ticket>,
}

/// An owned [`Order`] carrying the submission’s optional ticket.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Turn {
    pub attempt: Option<Ticket>,
}

impl Turn {
    /// The order this turn submits under.
    pub fn order(&self) -> Order<'_> { Order { attempt: self.attempt.as_ref() } }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
pub use order::reservation_order_refusal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reservation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reservation_w41_step;
use reservation_w41_step::{Fixed, ended_span, fixed_refusal};

use rtdb_value::{error::Anomaly, timestamp::Timestamp};

/// Which refusal it is, for the rules of the two step modules. Up to four its text is fixed.
fn reservation_refusal_tag(refusal: &Refusal) -> u8 {
    match refusal {
        Refusal::Disabled => 0,
        Refusal::EmptyFootprint | Refusal::InvalidFootprint => 1,
        Refusal::SequenceExhausted => 2,
        Refusal::InvalidTicket => 3,
        Refusal::Expired => 4,
        Refusal::Restored { .. } => 5,
        Refusal::Succeeded(_) => 6,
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

/// The refusal of the ordering owner's reservation `refusal` (SHARD-v2 R40, K1), as a typed error: a lapsed turn ends
/// `Expired` with no effect.
pub fn reservation_refused(refusal: Refusal) -> Anomaly {
    let tag = reservation_refusal_tag(&refusal);
    match reservation_step::reservation_refusal_form(tag) {
        reservation_step::ReservationRefusalForm::StaticCode => static_reservation_refusal(tag),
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

/// The refusal of a reservation ticket, turn or deciding conflict of `database` from an incarnation the in-place restore whose
/// marker is `marker`, at the cut `cap` (time `cap_time`), ended (SHARD-v2 R60 §3).
pub fn reservation_restored(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Anomaly {
    Anomaly::undone_by(
        crate::errors::RESERVATION_RESTORED, "The reservation belongs to an incarnation an in-place restore ended",
        database, marker, cap, cap_time,
    )
}

/// The refusal at the successor of a reservation ticket or deciding conflict of the database it succeeded (SHARD-v2 R60 §3).
pub fn reservation_succeeded(succession: Succession) -> Anomaly {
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
