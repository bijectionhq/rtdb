//! What a recovery point is told of each object that it reaches.

use rtdb_blob::key::ObjectKey;
use rtdb_value::error::Anomaly;

/// What the object that names a stored object records of its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The SHA-256 digest of the bytes as stored.
    Stored([u8; 32]),
    /// The SHA-256 digest of the bytes that the unit opens to.
    Opened([u8; 32]),
    /// The same, for a unit that an erase can puncture while it is still named.
    OpenedUntilErased([u8; 32]),
    /// No digest. The seal, whose key is bound to the object's name, is all there is to check.
    SealAlone,
}

/// A stored object that a root reaches, with what the object that names it records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    pub key: ObjectKey,
    pub recorded: Recorded,
}

/// What became of one object of a recovery point.
#[derive(Debug)]
#[must_use]
pub enum Shipment {
    /// The recovery history holds the recorded bytes.
    Held,
    /// It does not, and sending again changes nothing. The point that needs the object is incomplete.
    Missing(Anomaly),
}
