mod commissioning;
mod journal;
pub use commissioning::ActivationScope;
mod multi;
mod placement;
mod replay;

pub use journal::{JournalBatchAppender, NewStream, StreamAuthentication, TimedOriginal, TimedOriginalProof};
pub use multi::{
    AppliedWatch, AuthenticatedCut, BackupFileRelocation, BackupObjectReadback, CheckpointRef, HoldRef, ClassicInstallation, DeploymentRetirement, InstallationAnchor, InstalledBackup, MultiDatabase, MultiOptions, NativeCheckpointInstallation, NativeDependentCarrier, NativeDependentOriginal, PinnedExport, PortableBackup, RankedBuild, RecoveryBackup, SalvageSource, SalvagedBackup, RankedFiles, RankedPublication, Role, RotationReceipt, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, VerifiedBackup, WritePipeline, classic_import_basis,
};
pub use multi::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use rtdb_stream_journal::JournalId;
pub use multi::StoreReadTurn;
pub use stream_logkeeper::stream::consensus::authenticated::CatalogRoot;
pub use placement::{Assigned, Rendezvous, WriterAssignment, discover_nodes, preferred};
pub use replay::{AppliedEffects, ChangeHistory, CheckpointSource};

/// P0 shim: removed by P9. The stream a consensus or reference journal
/// names after a database. A writer-driven journal binds streams in its root
/// stream instead.
pub fn legacy_stream(database: uuid::Uuid) -> legacy_journal::StreamId {
    legacy_journal::StreamId(u128::from_be_bytes(*database.as_bytes()))
}

mod serving_authority;
pub use serving_authority::{ServingAuthority, ServingPermit};
