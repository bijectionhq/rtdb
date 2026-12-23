//! RTDB-native black-box acceptance suite (Pass H §3.5, D4–D8, D43–D48).
//!
//! Architecture (one object, one role):
//! - Value types: [`AcceptanceTier`], [`ClientExecutor`], [`AcceptanceCase`], [`CaseInput`], [`ServedInput`],
//!   [`RecoveryScenario`], [`TestOutcome`], [`CaseResult`], [`RunSummary`].
//! - Passive catalogs and executors: SQL SLT corpus discovery and comparison, the pgwire client, client-driver
//!   command/report adapters, bitemporal history cases, `Deployment::Local` kill-and-restart recovery cases, and the
//!   [`BlackBoxExecutor`] that drives them all; [`ServiceProcess`] is the passive handle on one launched RTDB process
//!   group.
//! - Active [`AcceptanceRun`]: provides each case's RTDB service and selects over case completion, per-case timeout,
//!   unexpected service exit, and cancellation.
#![forbid(unsafe_code)]

mod case;
mod clients;
mod execute;
mod pgwire;
mod recovery_fixture;
mod runner;
mod service;
mod slt;
mod tiers;

pub use case::{
    AcceptanceCase, AcceptanceTier, CaseInput, CaseResult, ClientExecutor, RecoveryDeployment, RecoveryScenario, RunSummary, ServedInput,
    TestOutcome,
};
pub use clients::{ClientCommand, Endpoint, PgwireTls, ServiceEndpoints, build_command, parse_report, run_client};
pub use execute::{BlackBoxExecutor, run_history, run_slt_script};
pub use pgwire::{Column, PgSession, QueryError, ResultSet};
pub use runner::{AcceptanceRun, BinaryConfig, CaseExecutor, RunError, ServiceLaunch};
pub use service::{Launch, ReadyProtocol, ServiceProcess};
pub use slt::{
    ColumnType, QueryExpectation, RowSortMode, SLT_ENGINE, SltRecord, check_query, parse_slt, render_rows,
};
pub use tiers::{bitemporal_history_cases, client_driver_cases, recovery_lifecycle_cases, sql_cases};
