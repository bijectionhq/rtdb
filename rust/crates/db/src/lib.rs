mod acknowledged;
mod commissioning;
mod journal;
pub use commissioning::ActivationScope;
mod multi;
mod placement;
mod replay;

pub use journal::{RETAINED_RECORD_CHARGE_UPPER_BOUND, TimedOriginal, TimedOriginalProof};
pub use multi::{
    AppliedWatch, BackupFileRelocation, BackupObjectReadback, CheckpointRef, GenerationChecker, HoldRef, DeploymentRetirement, InstalledBackup, MultiDatabase, MultiOptions, NativeCheckpointInstallation, NativeDependentCarrier, NativeDependentOriginal, PinnedExport, PortableBackup, PreparedAttachmentReadback, PreparedAttachments, PreparedBackupFiles, PreparedCheckpointCache, PreparedCheckpointOffer, PreparedDelta, PreparedRecoveryBackup, PreparedReplaySource, RankedBuild, RecoveryBackup, SalvageEvidence, SalvageSource, SalvagedBackup, RankedFiles, RankedPublication, Role, RotationReceipt, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, VerifiedBackup, WritePipeline,
};
pub use multi::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use multi::{JOURNAL_CHECKPOINT_RECORDS, KeeperClock, KeeperTime, ReleasedHolding, RetirementReadback};
pub use multi::FundedServing;
pub use rtdb_stream_journal::{JournalId, WriterRoster};
pub use multi::OrderedWriterIdentity;
pub use multi::StoreReadTurn;
pub use multi::{SqlCheckpoint, SqlRunSource, SqlRunView};
#[cfg(feature = "dst")]
pub use multi::CheckpointTrimGate;
pub use placement::{Assigned, Rendezvous, WriterAssignment, discover_nodes, preferred};
pub use replay::{AppliedEffects, ChangeHistory, CheckpointSource};

#[cfg(test)]
pub(crate) fn fixture_genesis(database: uuid::Uuid) -> rtdb_stream_journal::Genesis {
    rtdb_stream_journal::Genesis::new(bytes::Bytes::copy_from_slice(database.as_bytes()))
}

mod serving_authority;
pub use serving_authority::{ServingAuthority, ServingPermit};
