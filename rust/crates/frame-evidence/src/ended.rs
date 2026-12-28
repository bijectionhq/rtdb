//! Evidence that a database can no longer publish another erase.

use uuid::Uuid;

use crate::unborn::UnbornFenceReceipt;

/// A database whose log ended, or a reservation whose birth was fenced.
///
/// ```compile_fail
/// let ended = rtdb_frame_evidence::ended::EndedIssuer(uuid::Uuid::nil());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EndedIssuer(Uuid);

impl EndedIssuer {
    pub fn from_unborn(receipt: &UnbornFenceReceipt) -> Self { Self(receipt.child.db) }

    /// Only a type that was made from the state of an ended log calls this, in its conversion into an issuer. This crate
    /// stands below the log, so it cannot name that state.
    pub fn attested(database: Uuid) -> Self { Self(database) }

    pub fn database(self) -> Uuid { self.0 }
}
