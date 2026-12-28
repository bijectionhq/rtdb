//! Durable events of a database's reservation book.

use prost::Message;
use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_value::error::Result;

use super::{invalid, wire::reservation as wire};

/// One durable reservation event at its turn sequence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReservationRecord {
    pub sequence: u64,
    pub event: ReservationEvent,
}

/// What home's [`ReservationRecord`] records of one turn of the database's reservation book (SHARD-v2 R40).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReservationEvent {
    /// The turn was reserved: the principal it belongs to, the instant it lapses (the earlier
    /// of the caller's deadline and the attempt lease, in system microseconds) and the guard footprint it holds, in the typed
    /// layer's canonical encoding, which this layer carries opaque. A turn whose lapse is at or before the frame's own is a
    /// refusal at reserve, so none is written.
    Reserved { principal: [u8; 32], lapse: i64, footprint: Vec<u8> },
    /// A hosted conflict is consumed in the same record that grants its turn and records its charged lease.
    Redeemed {
        principal: [u8; 32], lapse: i64, footprint: Vec<u8>,
        predecessor: u64, attempt: [u8; 32], lease_micros: u64,
    },
    /// The turn ended because its attempt settled.
    Ended,
    /// The turn ended because it lapsed unsettled, judged on the witnessed or keeper time home's effects port gives.
    Lapsed,
}

impl Schema for ReservationRecord {
    const NAME: &'static str = "rtdb.fold.DedicatedTurnEdit";
    const ID: SchemaId = SchemaId(*b"RTDB dedicated turn section v1\0\0");

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(wire::encode(self)?.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = wire::Reservation::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        if !rtdb_value::canonical::is_encoding(bytes, &wire.encode_to_vec()) {
            return Err(invalid("Noncanonical dedicated turn edit"));
        }
        wire::decode(wire)
    }
}
