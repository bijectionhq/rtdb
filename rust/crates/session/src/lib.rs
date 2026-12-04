//! SQL session state and the ports that open a node’s reads and writes.

pub mod cut;
pub mod host_date;
pub mod serving;
pub mod retained_changes;
pub mod node_runtime;

pub mod ranked_ivf;
pub use ranked_ivf::RankedIvf;

mod workload;
pub use workload::{AppointmentAccess, Workload, WorkloadAction, WorkloadReply, WorkloadRequest};

mod scoped_writer;
pub use scoped_writer::{NativeWrite, RowVisibility, TransactionWriter};

pub mod query_arguments;
mod query_view;
pub use query_view::{QueryFiles, QueryHead, QueryView};

mod custody_scan;
pub use custody_scan::{CustodyScan, check_custody_delivery, open_custody_payload};

mod placed_session;
pub use placed_session::{PlacedSession, REOPEN_WAIT};

mod applied_time;
pub use applied_time::await_applied_time;

mod role_memberships;
pub use role_memberships::{MembershipRead, role_memberships};

mod visibility;
pub use visibility::{ROW_VISIBILITY, ScopedLabels, ScopedQuery, ServingScope};

#[cfg(test)]
mod sql_snapshots;

mod scan_dispatch;
pub use scan_dispatch::ScanDispatch;

mod adapter;
pub use adapter::{Adapter, AdapterAttachment, AdapterReceipt};

mod adapter_read;
pub use adapter_read::{ADAPTER_READ_BYTES, AdapterOrigin, AdapterPage, AdapterRange, AdapterReadDelivery, AdapterReadEvidence, AdapterReadGrant, AdapterRow, AdapterReader, AdapterRows, AdapterScanWork, AdapterWork, read_adapter_ranges};
mod adapter_changes;
pub use adapter_changes::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, ExpiredRestore, read_adapter_changes};

mod view_cache;
pub use view_cache::FreshViewCoalescer;

mod feed_batches;
pub use feed_batches::{AppliedBatch, BatchWrite, batch_store_touches, read_applied_batches};

mod feed;
pub use feed::{ChangeGroup, ChangeImages, ChangeKind, ChangeOrder, ChangePage, ChangeRow, ChangeSource, Changes, CustodyContributors, Feed, WorkloadFeed, WorkloadReadCut, CHANGE_IMAGE_READ_BYTES, append_change_rows, change_page, history_event_time, point_histories};

pub mod auth;
mod placed_write;
pub use placed_write::{PlacedBatchRead, PlacedWrite, PlacedWriteHost, open_placed_write, submit_placed_write};

mod open_write;
pub use open_write::{OpenWrite, OpenWriteBackend};

mod write_retry;
pub use write_retry::{FirstAttempt, ResolveAttempt, ResolvedWrite, RetryKey, Writer, complete_write, interactive_conflicts};

mod control;
pub use control::{ControlArguments, ControlExecutionOptions, ControlFrontend, ControlKind, ControlResult, SessionControl, control_schema, transaction_settings};

mod placed_connection;
pub use placed_connection::{NativeSessionService, PlacedSessionHost};

mod connection_host;
pub use connection_host::NativeSessionHost;

mod inputs;
pub use inputs::{BoundSqlArguments, IngestDocuments, PutDocuments, UploadedSqlArguments};

mod native;
pub use native::{DurableRange, FundedMutationClock, MAX_DURABLE_RANGE_BYTES, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES, NativeSession, NativeSessionBackend};

mod shared_plan_entries;
mod shared_plans;
mod statement;
pub mod statement_batch;
mod statement_read;
pub use statement_read::{ReadCpuAllowance, ResultCursor, StatementRead};
pub use shared_plans::SharedPlans;
pub use statement::{AdmittedSqlControl, PreparedSql, ResultSignaturePolicy, StatementOptions, prepare_query, prepare_query_at_snapshot};

mod capture_context;
pub use capture_context::{CatalogReadCut, open_captured_context};

mod capture;
#[cfg(test)]
mod capture_tests;
pub use capture::{CaptureResidency, HeldQueryRead, LogQueryCapture, QueryCapture, TransactionCapture};

pub mod restart;
pub mod placed_receipts;
mod store_changes;
pub use store_changes::{StoreChangedKeys, StoreChanges};
mod store_read;
pub use store_read::{changed_store_keys, closure_sensitive_store_ranges, require_store_closure_ready, require_unlabelled_store, store_page, store_size_snapshot, store_touches};

mod follower_read;
pub use follower_read::{FollowerStoreDelivery, MultiFollowerProgress, read_follower_store_batch};

mod store_watch;
pub use store_watch::{StoreTouches, StoreWatch, StoreWatchResult};

mod expression_effects;
pub use expression_effects::{install_expression_effects, install_host_expression_environment};

use rtdb_types::Instant;
use rtdb_tx::{SubmittedTx, TransactionResult, UserMetadata};
use rtdb_types::{Timestamp, TxId};

#[derive(Clone, Debug, Default)]
pub enum OptionUpdate<T> { #[default] Unchanged, Clear, Set(T) }
impl<T: Clone> OptionUpdate<T> {
    pub fn apply(&self, old: &Option<T>) -> Option<T> {
        match self { Self::Unchanged => old.clone(), Self::Clear => None, Self::Set(value) => Some(value.clone()) }
    }
    pub fn is_unchanged(&self) -> bool { matches!(self, Self::Unchanged) }
}

#[derive(Clone, Debug, Default)]
pub struct ReadOnlySettings {
    pub snapshot_token: OptionUpdate<String>,
    pub snapshot_time: OptionUpdate<Timestamp>,
    pub clock_time: OptionUpdate<Instant>,
    pub await_token: OptionUpdate<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ReadWriteSettings {
    pub system_time: OptionUpdate<Timestamp>,
    pub user_metadata: OptionUpdate<UserMetadata>,
    pub asynchronous: OptionUpdate<bool>,
}

#[derive(Clone, Debug)]
pub enum AccessSettings { ReadOnly(ReadOnlySettings), ReadWrite(ReadWriteSettings) }

#[derive(Clone, Debug, Default)]
pub struct TransactionSettings {
    pub access: Option<AccessSettings>,
    pub timezone: OptionUpdate<String>,
}

/// A trusted frontend's one-command key and exclusive submission cutoff in UTC microseconds.
/// The key is 32 hexadecimal digits followed by `/0`.
/// The frontend supplies the same permit on the initial submission and each retry.
pub struct ReplaySubmissionPermit {
    pub key: String,
    pub not_after: Timestamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitMode { Sync, Async }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionStatus { Idle, Pending, Reading, Writing, Failed, Closed }

#[derive(Clone, Debug)]
pub enum CommitResult { NoTransaction, Submitted(SubmittedTx), Executed(TransactionResult) }

#[derive(Clone, Debug)]
pub enum LastSubmittedTx { Submitted(SubmittedTx), Executed(TransactionResult) }
impl LastSubmittedTx {
    pub fn tx_id(&self) -> TxId { match self { Self::Submitted(tx) => tx.tx_id, Self::Executed(tx) => tx.tx_key().tx_id } }
}

#[derive(Clone, Debug, Default)]
pub struct AutonomousTxOptions {
    pub database: Option<String>,
    pub default_timezone: Option<String>,
    pub system_time: Option<Timestamp>,
    pub user_metadata: Option<UserMetadata>,
}

mod state;
pub use state::{IDEMPOTENCY_KEY_PARAMETER, PLACED_TOKEN_PREFIX, QueryBasis, Session, SessionCapture, SessionParametersHandle, SessionService, TransactionWrite, is_placed_token, snapshot_unretained};

mod lease;
pub use lease::{Leased, Lookup, Registry, lease_duration};

mod client;
pub use client::{Caller, CallerOwner, ClientSession, ClientSessionBackend, ClientSessionError, ResourceOwner, SessionPlacement, StoreReadLease};

mod client_keys;
pub use client_keys::ClientSessionKeys;
