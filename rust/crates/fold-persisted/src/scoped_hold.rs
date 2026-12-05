use serde::{Deserialize, Serialize};

use rtdb_value::{id::{EntityId, Iid, TableRef}, timestamp::Timestamp, position::WireBasis as Basis};

/// A projected hold on a publication row: as fold metadata holds it, the row's [`PublicationAddress`]; as a request
/// names it, a [`PublicationRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedHold<P = PublicationAddress> {
    pub id: [u8; 16],
    pub owner: [u8; 32],
    pub basis: Basis,
    pub valid_at: Timestamp,
    pub expires_at: Timestamp,
    pub publication: P,
    pub publication_written: Basis,
}

/// The publication row a hold request names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRow {
    pub table: TableRef,
    pub id: EntityId,
}

/// The publication row as fold metadata holds it: its table's catalog oid and its keyed iid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationAddress {
    pub table: u32,
    pub iid: Iid,
}

pub type HoldRequest = ScopedHold<PublicationRow>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScopedHoldCommand {
    Retain(HoldRequest),
    Release { id: [u8; 16], owner: [u8; 32] },
}

impl ScopedHoldCommand {
    pub fn id(&self) -> [u8; 16] {
        match self {
            Self::Retain(hold) => hold.id,
            Self::Release { id, .. } => *id,
        }
    }

    pub fn owner(&self) -> [u8; 32] {
        match self {
            Self::Retain(hold) => hold.owner,
            Self::Release { owner, .. } => *owner,
        }
    }
}

#[cfg(test)]
#[test]
fn scoped_hold_release_retains_its_serialized_owner_and_identity() {
    let command = ScopedHoldCommand::Release { id: [4; 16], owner: [7; 32] };
    let encoded = serde_json::to_value(&command).unwrap();
    assert_eq!(encoded, serde_json::json!({"Release": {"id": vec![4; 16], "owner": vec![7; 32]}}));
    assert_eq!(serde_json::from_value::<ScopedHoldCommand>(encoded).unwrap(), command);
}
