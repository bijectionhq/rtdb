mod admission;
mod admission_step;
mod appender;
mod crash_log;
mod replay_floor;
mod driver;
pub mod flush;
mod logs;
mod open;
mod maintenance_class;
mod promotion;
mod progress;
mod quarantine;
mod readback_identity;
mod replay_progress;
mod state;
mod sequencer;
mod serving;

pub use rtdb_tx::project_held_replica;

pub fn verify_archived_transaction(
    message: &rtdb_format::log::proto::ResolvedTx,
    predecessor: rtdb_types::TransactionKey,
    memory: &std::sync::Arc<rtdb_columnar::MemoryBudget>,
    lineage_keys: &rtdb_types::LineageKeys,
) -> rtdb_types::Result<()> {
    rtdb_tx::decode_replica(message, Some(predecessor), memory, lineage_keys).map(|_| ())
}
pub use flush::{FlushPolicy, PublicationStores, flush_cut, write_root};
pub use admission_step::{Admission, TermFence, TermPosition, Verdict};
pub use open::{RootPublished, RecoveredPartition, Replay, open_from_root};
pub use driver::{CommittedErasure, ExternalReceipt, DatabaseEffects, DriverStatus, InstalledPrefix, RecoverableExternalToken, ReplicationClock, ReplicationConfig, REPLAY_BOUNDED, ReplicationDriver, ReplicationHandle, Role, ServingSearchBuilder, TermHandle};
pub use logs::{PartitionLogs, ReplicaMetadata, ReplicaReceipt, ReplicaRecord};
pub use quarantine::{DEFAULT_QUARANTINE_TTL, INSTALL_REFUSED, MAX_QUARANTINE_TTL, QUARANTINED, Quarantines};
pub use progress::{AppliedProgress, AppliedTransaction, ProgressMonitor};
pub use serving::{CHANGE_FEED_COMPACTED, ChangedBatch, FileChanges, NATIVE_READ_FEATURES, NATIVE_WRITE_FEATURES, NativeCheckpointAuthority, NativeServingAuthority, NativeServingHandle, NativeServingScope, NativeServingView, project_scoped_receipt};
