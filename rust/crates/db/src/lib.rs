mod acknowledged;
mod commissioning;
mod head;
pub use head::{FormatFloor, InstallRefusal};
mod journal;
pub use commissioning::ActivationScope;
mod multi;
mod placement;
mod replay;

pub use journal::{RETAINED_RECORD_CHARGE_UPPER_BOUND, TimedOriginal, TimedOriginalProof};
pub use multi::{
    AppliedWatch, DeploymentRetirement, ExactMirrorView, ExactQuorumHeadProbe, ExactQuorumMirror, GenerationChecker, MultiDatabase, MultiOptions, Parked, Role, RotationReceipt, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, WritePipeline,
};
pub use multi::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use multi::{KeeperClock, KeeperTime, ReleasedHolding, RetirementReadback};
pub use rtdb_stream_journal::JournalId;
pub use multi::StoreReadTurn;
pub use placement::{Assigned, Rendezvous, WriterAssignment, discover_nodes, preferred};

#[cfg(test)]
pub(crate) fn fixture_genesis(database: uuid::Uuid) -> rtdb_stream_journal::Genesis {
    rtdb_stream_journal::Genesis::new(bytes::Bytes::copy_from_slice(database.as_bytes()))
}

mod serving_authority;
pub use serving_authority::{ServingAuthority, ServingPermit};
