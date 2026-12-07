mod state;
mod client;
mod client_keys;
mod native;
mod control;
mod open_write;
mod placed_connection;
mod placed_session;
mod placed_write;
mod placed_route;
mod write_retry;
mod connection_host;
pub mod placed_receipts;

pub use state::{IDEMPOTENCY_KEY_PARAMETER, PLACED_TOKEN_PREFIX, QueryBasis, Session, SessionCapture, SessionParametersHandle, SessionService, TransactionWrite, is_placed_token, snapshot_unretained};
pub use client::{Caller, CallerOwner, ClientSession, ClientSessionBackend, ClientSessionError, ResourceOwner, SessionPlacement, StoreReadLease};
pub use client_keys::ClientSessionKeys;
pub use native::{DurableRange, FundedMutationClock, MAX_DURABLE_RANGE_BYTES, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES, NativeSession, NativeSessionBackend};
pub use control::{ControlArguments, ControlExecutionOptions, ControlFrontend, ControlKind, ControlResult, SessionControl, control_schema, transaction_settings};
pub use open_write::{OpenWrite, OpenWriteBackend};
pub use placed_connection::{NativeSessionService, PlacedSessionHost};
pub use placed_session::{PlacedSession, REOPEN_WAIT};
pub use placed_write::{PlacedBatchRead, PlacedWrite, PlacedWriteHost, open_placed_write, submit_placed_write};
pub use write_retry::{FirstAttempt, ResolveAttempt, ResolvedWrite, RetryKey, Writer, complete_write, interactive_conflicts};
pub use connection_host::NativeSessionHost;

use rtdb_value::instant_text::Instant;
use rtdb_tx::transaction_api::submission::UserMetadata;
use rtdb_format::transaction_result::{SubmittedTx, TransactionResult};
use rtdb_value::{timestamp::Timestamp, position::TxId};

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
