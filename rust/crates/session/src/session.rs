//! One client session, owned by one frontend task (Pass N §3.1, §4): its settings and transaction ([`SessionState`]) and
//! the placement of its database that serves them, with the vocabulary of its transaction settings and outcomes.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_result;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod option_update;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_w35_step;
mod state;
pub use commit_result::CommitResult;
pub use option_update::OptionUpdate;
pub use state::{FailedBy, FailedTxn, ReadTxn, SessionState, TxnState, WriteTxn};

use std::sync::Arc;

use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_storage_encoding::position::TransactionKey;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};
use tokio_util::sync::CancellationToken;

use crate::{QueryCapture, node_runtime::Database, query_basis::QueryBasis, statement_settings::token_step::{Asks, Stands, at_admission}};
use rtdb_storage_encoding::instant_text::Instant;
use rtdb_tx_contract::transaction_api::submission::UserMetadata;
use rtdb_value::timestamp::Timestamp;
use crate::placement::SessionPlacement;

/// One client session, owned by one frontend task (a pgwire connection, a Flight lease entry, a native call or an ffi
/// handle): its settings and transaction ([`SessionState`]) and the placement of its database that serves them.
pub struct Session {
    pub(crate) state: SessionState,
}

impl Session {
    pub(crate) fn new(service: Arc<SessionPlacement>, database: impl Into<String>, timezone: &str, statement_timeout: Option<std::time::Duration>, parent: &CancellationToken) -> Result<Self> {
        let state = SessionState::new(service, database, timezone, statement_timeout, parent)?;
        Ok(Self { state })
    }

    /// Waits up to the reopen wait window for a reopen of the session's database to attach the replacement, so
    /// that a command arriving while the reopen has no attachment runs on the replacement.
    pub async fn reopen_settled(&self) {
        self.state.service.reopen_settled(self.state.database()).await;
    }

    pub fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { Some(self.state.service.shared_plans()) }

    /// The database id of the attachment admitted for this session.
    pub fn database_id(&self) -> Result<[u8; 16]> { self.state.service.database_id() }

    /// Refuses, before any input is read, a write this session's principal cannot make on its database.
    pub fn authorize_write(&self) -> Result<()> { self.state.service.authorize_write() }

    /// Ends the session (see [`SessionState::close`]).
    pub fn close(self) { self.state.close(); }

    pub fn state(&self) -> &SessionState { &self.state }
    pub fn state_mut(&mut self) -> &mut SessionState { &mut self.state }

    /// The release of one answer page of this session's database, under its principal's current Read admission.
    pub async fn check_read_access(&self, cancellation: &CancellationToken) -> Result<()> {
        self.state.service.check_read_access(cancellation).await
    }

    /// Re-admits a captured result for release by the session that produced it.
    pub async fn check_retained_delivery(
        &self, read: &crate::StatementRead, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.state.service.admit_retained_statement(read, cancellation).await?;
        read.check_delivery().await
    }

    pub async fn query_context(&mut self) -> Result<Arc<QueryContext>> {
        let cancellation = self.state.cancellation().clone();
        let basis = self.state.read_basis().await?;
        self.state.query_admission(None, &basis, None, &cancellation).await?.open(Default::default())
    }

    pub async fn query_sql(&mut self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        rtdb_storage_encoding::client_input::validate_client_parameters(&arguments)?;
        let cancellation = self.state.cancellation().clone();
        let mut basis = self.state.read_basis().await?;
        let parsed = crate::statement::one_statement(sql, self.state.service.memory())?;
        let selector = parsed.snapshot_selector()?;
        select_snapshot(&selector, &arguments, &mut basis)?;
        let claim_reads = basis.capture.as_ref().and_then(QueryCapture::claim_reads).cloned();
        let admission = self.state.query_admission(None, &basis, None, &cancellation).await?;
        let binding = admission.binding();
        let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), search_path: self.state.settings().search_path().to_vec(), default_timezone: binding.timezone.to_owned(), generate_series_end_exclusive: binding.generate_series_end_exclusive };
        let (prepared, context) = crate::statement::prepare_query_at_snapshot(parsed, admission, &options, &arguments, basis.resume_token.as_deref())?;
        if let Some(reads) = &claim_reads {
            reads.record(prepared.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
        }
        prepared.execute_column_rows(context, arguments).await
    }
    pub async fn query_xtql(&mut self, source: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        rtdb_storage_encoding::client_input::validate_client_parameters(&arguments)?;
        let cancellation = self.state.cancellation().clone();
        let basis = self.state.read_basis().await?;
        let claim_reads = basis.capture.as_ref().and_then(QueryCapture::claim_reads).cloned();
        let admission = self.state.query_admission(None, &basis, None, &cancellation).await?;
        let binding = admission.binding();
        binding.check_cancelled()?;
        let options = rtdb_xtql::CompileOptions { parameter_types: arguments.iter().map(|value| rtdb_columnar::execution_type(&value.logical_type())).collect(), parameter_indices: None, named_parameters: Default::default(), default_timezone: binding.timezone.to_owned() };
        let prepared = rtdb_xtql::compile_in(source, binding.catalog, &options, binding.memory)?;
        let query = PreparedQuery::from_prepared(prepared, binding.memory)?;
        let context = admission.open(Default::default())?;
        if let Some(reads) = &claim_reads {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
        }
        query.execute_column_rows(context, arguments).await
    }
}

/// Puts the snapshot that the statement asks for in the place of the one that its session reads at.
fn select_snapshot(
    selector: &rtdb_plan::QuerySettings, arguments: &[Value], basis: &mut QueryBasis<QueryCapture<Database>>,
) -> Result<()> {
    if !session_w35_step::selects_snapshot(selector.snapshot_token.is_some(), selector.snapshot_time.is_some()) {
        return Ok(());
    }
    let selected = crate::statement_settings::resolve_settings(
        selector, rtdb_eval::Parameters::Values(arguments), &basis.timezone, basis.current_time,
    )?;
    let asks = Asks::of(selected.snapshot_token.as_ref().map(Option::is_some));
    match at_admission(asks, basis.capture.as_ref().and_then(QueryCapture::claim_reads).is_some()) {
        Stands::Admitted => {}
        Stands::Asked => {
            basis.capture = None;
            basis.snapshot = Default::default();
            basis.resume_token = selected.snapshot_token.flatten();
        }
        Stands::Refused => return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN,
            "A SQL snapshot token cannot replace a read-write transaction's capture")),
    }
    basis.snapshot_time = rtdb_storage_encoding::tighter_limit::tighter_limit(basis.snapshot_time, selected.snapshot_time);
    Ok(())
}

#[derive(Clone, Default)]
pub struct ReadOnlySettings {
    pub snapshot_token: OptionUpdate<String>,
    pub snapshot_time: OptionUpdate<Timestamp>,
    pub clock_time: OptionUpdate<Instant>,
    pub await_token: OptionUpdate<String>,
}

/// Prints the times alone and leaves both tokens out.
impl std::fmt::Debug for ReadOnlySettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadOnlySettings")
            .field("snapshot_time", &self.snapshot_time)
            .field("clock_time", &self.clock_time)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ReadWriteSettings {
    /// The client retry key the transaction is declared with; fixed before its first statement (Pass N §3.1).
    pub key: Option<crate::txn::ClientKey>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// A projection of the session's [`TxnState`] for frontends: `Pending` is a read transaction its first statement has not
/// pinned yet.
pub enum TransactionStatus { Idle, Pending, Reading, Writing, Failed }

impl CommitResult {
    /// The result of a commit that was not aborted. An aborted one is an error, also where no reason was kept, and also
    /// where the caller did not ask to wait for the outcome.
    pub fn applied(self) -> Result<Self> {
        self.check_outcome().map_err(|tx| tx.error().cloned().unwrap_or_else(|| {
            Anomaly::from_code(crate::errors::COMMIT_MODE, "The transaction was aborted, and no reason was kept")
        }))
    }
}

#[derive(Clone, Debug, Default)]
pub struct AutonomousTxOptions {
    pub database: Option<String>,
    pub default_timezone: Option<String>,
    pub system_time: Option<Timestamp>,
    pub user_metadata: Option<UserMetadata>,
}

#[cfg(test)]
mod tests {
    use super::{AccessSettings, OptionUpdate, ReadOnlySettings, TransactionSettings, TxnState};

    #[test]
    fn the_replacement_transaction_is_idle() {
        let txn = TxnState::default();
        assert!(matches!(txn, TxnState::Idle));
        assert!(!txn.is_open());
    }

    #[test]
    fn printed_read_settings_leave_out_both_tokens() {
        let settings = TransactionSettings {
            access: Some(AccessSettings::ReadOnly(ReadOnlySettings {
                snapshot_token: OptionUpdate::Set("sealed-snapshot".into()),
                await_token: OptionUpdate::Set("awaited-commit".into()),
                ..Default::default()
            })),
            ..Default::default()
        };
        let printed = format!("{settings:?}");
        assert!(printed.contains("clock_time: Unchanged"), "{printed}");
        assert!(!printed.contains("sealed-snapshot") && !printed.contains("awaited-commit"), "{printed}");
    }

    #[test]
    fn an_omitted_update_preserves_the_previous_setting() {
        struct WithoutDefault;
        assert!(matches!(OptionUpdate::<WithoutDefault>::default(), OptionUpdate::Unchanged));
        let timezone = TransactionSettings::default().timezone;
        let previous = Some(String::from("Europe/Paris"));
        assert_eq!(timezone.apply(&previous), previous);
        assert_eq!(timezone.apply(&None), None);
    }
}
