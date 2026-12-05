use serde::{Deserialize, Serialize};
use rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp, position::WireBasis as Basis};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinnedCheckpointIdentity {
    pub basis: Basis,
    pub pin: [u8; 16],
    pub manifest_sha256: [u8; 32],
    pub until: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedCheckpointTarget {
    pub database_id: [u8; 16],
    pub request: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedCheckpointReservation {
    pub source: PinnedCheckpointIdentity,
    pub target: ManagedCheckpointTarget,
    pub reserved_at: Basis,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeDependentCustodyScope {
    pub reservation: ManagedCheckpointReservation,
    pub destination: Basis,
    pub source_enrolled_at: Basis,
    pub group: [u8; 16],
    pub checkpoint_group_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDependentRead {
    pub scope: NativeDependentCustodyScope,
    pub destination_generation: u64,
    pub branch: String,
    pub branch_created: Basis,
    pub table: TableRef,
    pub id: EntityId,
    pub valid_at: Timestamp,
    pub placement: [u8; 16],
    pub occurrence: [u8; 32],
    pub application_key: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDependentSourceGeneration {
    pub pinned_source: Basis,
    pub writer_epoch: u64,
    pub key_generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependentCustodyReceipt {
    pub key: [u8; 32],
    pub evidence_sha256: [u8; 32],
}
