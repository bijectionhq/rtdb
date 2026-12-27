#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
//! SQL session state and the ports that open a node’s reads and writes.

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
pub use admission::{Admitted, ReplicaAdmission, ServiceAdmission, catalog_not_admitted, check_attachment};

pub mod analytical;
pub use analytical::{
    AnalyticalStatementSettings, IidRange, OpenedStatelessRead, PartitionSliceSpec,
    StatelessAnalyticalPort, StatelessDatabaseGrant,
};

pub mod connection;
pub mod host;
pub mod key_births;
pub mod session;
pub mod serving;
pub mod node_runtime;

mod scoped_writer;
pub use scoped_writer::{NativeWrite, TransactionWriter};

mod visibility;
pub use visibility::ServingScope;

pub mod snapshot_token;
pub mod statement_settings;
pub mod sql_preparation;

mod scan_dispatch;
pub use scan_dispatch::ScanDispatch;



mod inputs;
pub use inputs::{BoundSqlArguments, IngestDocuments, PutDocuments, ReadableSqlArgumentSchema, UploadedSqlArguments};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod shared_plan_entries;
mod shared_plans;
mod statement;
pub mod statement_batch;
mod statement_read;
mod statement_time;
pub use statement_time::StatementTime;
pub use statement_read::{MaterializedDelivery, ReadCpuAllowance, ResultCursor, Schema, StatementAdmission, StatementBinding, StatementPreparation, StatementRead};
pub use rtdb_tx_contract::returned_rows::ReturnedRows;
pub use rtdb_query::{ExternalComparison, ExternalFilter, ExternalPartition, ExternalScan, ExternalTableName, ExternalTableSource, ExternalTables, HeldJudgement};
pub use shared_plans::{CachedSqlRead, SharedPlans};
pub use rtdb_sql::written_schema;
pub use statement::{AdmittedSqlControl, PreparedSql, StatementOptions, prepare_query};

mod capture_context;
pub use capture_context::open_captured_context;

mod capture;
pub use capture::{AdmittedQuery, HeldWatch, LogQueryCapture, QueryCapture, TransactionCapture, admitted_snapshot, judge_in_rounds};

pub mod metadata;
pub mod portable;
pub mod restart;
pub mod settings;
pub mod txn;
pub mod errors;
