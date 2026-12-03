mod admission;
mod admission_step;
mod appender;
mod catalog_cut;
mod crash_log;
mod replay_floor;
mod driver;
mod fact_history;
pub mod flush;
mod applied_prefix;
mod logs;
mod open;
mod maintenance_class;
mod promotion;
mod progress;
mod quarantine;
mod readback_identity;
mod recovery_promotion;
mod replay_progress;
mod retirement_receipt;
mod state;
mod sequencer;
mod serving;

pub use rtdb_tx::project_held_replica;

pub fn verify_archived_transaction(
    message: &rtdb_format::log::proto::ResolvedTx,
    predecessor: rtdb_types::TransactionKey,
    memory: &std::sync::Arc<rtdb_columnar::MemoryBudget>,
) -> rtdb_types::Result<()> {
    rtdb_tx::decode_replica(message, Some(predecessor), memory).map(|_| ())
}
pub use flush::{FlushPolicy, flush_cut, write_root};
pub use admission_step::{Admission, TermFence, TermPosition, Verdict};
pub use open::{Announced, RecoveredPartition, Replay, open_from_root};
pub use driver::{CommittedErasure, ExternalReceipt, DatabaseEffects, DriverStatus, InstalledPrefix, RecoverableExternalToken, ReplicationClock, ReplicationConfig, REPLAY_BOUNDED, ReplicationDriver, ReplicationHandle, Role, ServingSearchBuilder, TermHandle};
pub use logs::{PartitionLogs, ReplicaMetadata, ReplicaReceipt, ReplicaRecord};
pub use quarantine::{DEFAULT_QUARANTINE_TTL, INSTALL_REFUSED, MAX_QUARANTINE_TTL, QUARANTINED, Quarantines};
pub use progress::{AppliedProgress, AppliedTransaction, ProgressMonitor};
pub use serving::{CHANGE_FEED_COMPACTED, ChangedBatch, classic_inline_receipts, NATIVE_READ_FEATURES, NATIVE_WRITE_FEATURES, NativeCheckpointAuthority, NativeServingAuthority, NativeServingHandle, NativeServingScope, NativeServingView};
