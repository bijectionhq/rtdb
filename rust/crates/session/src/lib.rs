#![recursion_limit = "256"]
//! SQL session state and the ports that open a node’s reads and writes.

pub mod admission;
pub use admission::{Admitted, AdmittedStatus, Ports, ServiceAdmission, admit, check_attachment};

pub mod connection;
pub mod cut;
pub mod host;
pub mod session;
pub mod serving;
pub mod node_runtime;

mod scoped_writer;
pub use scoped_writer::{NativeWrite, TransactionWriter};

mod applied_time;
pub use applied_time::await_applied_time;

mod role_memberships;
pub use role_memberships::{MembershipRead, role_memberships};

mod visibility;
pub use visibility::{ROW_VISIBILITY, ServingScope};

pub mod snapshot_token;
pub mod statement_settings;
pub mod sql_preparation;

mod scan_dispatch;
pub use scan_dispatch::ScanDispatch;



mod inputs;
pub use inputs::{BoundSqlArguments, IngestDocuments, PutDocuments, ReadableSqlArgumentSchema, UploadedSqlArguments};

mod shared_plan_entries;
mod shared_plans;
mod statement;
pub mod statement_batch;
mod statement_read;
pub use statement_read::{ReadCpuAllowance, ResultCursor, Schema, StatementAdmission, StatementBinding, StatementPreparation, StatementRead};
pub use rtdb_tx::resolution::ReturnedRows;
pub use shared_plans::SharedPlans;
pub use statement::{AdmittedSqlControl, PreparedSql, StatementOptions, prepare_query};

mod capture_context;
pub use capture_context::open_captured_context;

mod capture;
pub use capture::{AdmittedQuery, LogQueryCapture, QueryCapture, TransactionCapture, admitted_snapshot};

pub mod metadata;
pub mod portable;
pub mod restart;
pub mod settings;
pub mod txn;
pub mod errors;

/// Adapts [`rtdb_auth::Authenticator`] to [`rtdb_tx::transaction_api::TransactionAuthorization`]
/// without coupling `rtdb-auth` to `rtdb-tx`.
pub struct AuthenticatorRoleAuthorization(pub std::sync::Arc<rtdb_auth::Authenticator>);

impl rtdb_tx::transaction_api::TransactionAuthorization for AuthenticatorRoleAuthorization {
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> rtdb_value::error::Result<()> {
        self.0.check_role_membership(database, principal)
    }
}
