//! RTDB-native black-box acceptance suite (Pass H §3.5, D4–D8, D43–D48).
//!
//! Architecture (one object, one role):
//! - Value types: [`AcceptanceTier`], [`ClientExecutor`], [`AcceptanceCase`], [`CaseInput`],
//!   [`ExpectedObservation`], [`TestOutcome`], [`CaseResult`], [`RunSummary`].
//! - Passive catalogs and executors: SQL/XTQL SLT corpus discovery, client-driver command/report
//!   adapters, bitemporal history cases, `Deployment::Local` kill-and-restart recovery cases, and
//!   real Kafka/PostgreSQL ingest mapping cases.
//! - Active [`AcceptanceRun`]: owns the single RTDB binary's process group and selects over case
//!   completion, per-case timeout, child exit, and cancellation.

mod case;
mod clients;
mod runner;
mod slt;
mod tiers;

pub use case::{
    AcceptanceCase, AcceptanceTier, CaseInput, CaseResult, ClientExecutor, ExpectedObservation,
    IngestMappingSpec, IngestSource, MissingFieldPolicy, RunSummary, TestOutcome, ValidFromSource,
};
pub use clients::{ClientCommand, ServiceEndpoints, build_command, parse_report, run_client};
pub use runner::{AcceptanceRun, BinaryConfig, CaseExecutor, RunError};
pub use slt::{RowSortMode, SltRecord, compare_rows, parse_slt};
pub use tiers::{
    bitemporal_history_cases, client_driver_cases, ingest_cases, recovery_lifecycle_cases,
    sql_xtql_cases,
};
