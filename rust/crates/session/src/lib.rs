//! SQL session state and the ports that open a node’s reads and writes.

mod admission;
pub use admission::{Admitted, AdmittedStatus, Ports, admit, check_attachment};

pub mod connection;
pub mod custody;
pub mod cut;
pub mod feeds;
pub mod host_date;
pub mod serving;
pub mod node_runtime;

mod workload;
pub use workload::{AppointmentAccess, WorkloadAction, WorkloadReply, WorkloadRequest};

mod scoped_writer;
pub use scoped_writer::{NativeWrite, TransactionWriter};

pub mod query_arguments;
mod query_view;
pub use query_view::{QueryFiles, QueryHead, QueryView};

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
pub use adapter::{Adapter, AdapterAttachment, AdapterLifecycleAttachment};


mod inputs;
pub use rtdb_resolve::WriteOperation;
pub use inputs::{BoundSqlArguments, IngestDocuments, PutDocuments, UploadedSqlArguments};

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

mod expression_effects;
pub use expression_effects::{install_expression_effects, install_host_expression_environment};
