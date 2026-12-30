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
    StatelessAnalyticalPort, AnalyticalReadPermit,
};

pub mod attached_session;
pub mod caller;
pub mod connection;
pub mod host;
pub mod key_births;
pub mod placement;
pub mod query_basis;
pub mod session;
pub mod session_control;
pub mod session_write;
pub mod serving;
pub mod node_runtime;

mod scoped_writer;
pub use scoped_writer::{NativeWrite, TransactionWriter};


pub mod snapshot_token;
pub mod statement_settings;
pub mod sql_preparation;

mod scan_dispatch;
pub use scan_dispatch::ScanDispatch;



mod inputs;
pub use inputs::{BoundSqlArguments, IngestDocuments, PutDocuments, ReadableSqlArgumentSchema, UploadedSqlArguments};

mod delivery;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod shared_plan_entries;
mod shared_plan_key;
mod shared_plans;
mod statement;
mod statement_admission;
pub mod statement_batch;
mod statement_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_read_step;
mod statement_time;
pub use delivery::{MaterializedDelivery, StatementRead};
pub use statement_admission::{ReadCpuAllowance, StatementAdmission};
pub use statement_time::StatementTime;
pub use statement_read::{ResultCursor, Schema, StatementBinding, StatementPreparation};
pub use rtdb_query::{ExternalComparison, ExternalFilter, ExternalPartition, ExternalScan, ExternalTableName, ExternalTableSource, ExternalTables, HeldJudgement};
pub use shared_plans::{CachedSqlRead, SharedPlans};
pub use rtdb_sql::written_schema;
pub use statement::{AdmittedSqlControl, PreparedSql, StatementOptions, prepare_query};

mod capture_context;
pub use capture_context::open_captured_context;

mod engine_snapshot;
pub use engine_snapshot::admitted_snapshot;

mod capture;
pub use capture::{AdmittedQuery, HeldWatch, LogQueryCapture, QueryCapture, TransactionCapture, judge_in_rounds};

pub mod metadata;
pub mod portable;
pub mod restart;
pub mod settings;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod txn;
pub mod errors;
