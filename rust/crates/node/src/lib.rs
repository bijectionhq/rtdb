#![recursion_limit = "256"]

mod session;
mod sql_snapshots;
mod catalog;
mod config;
mod database;
mod node;
mod runtime;
mod metrics;
mod health;
pub use health::{HealthChecks, HealthResponse};
#[cfg(feature = "pg-source")]
mod postgres;
#[cfg(feature = "pg-source")]
pub use postgres::{PostgresCredential, PostgresIndexerFactory, PostgresSourceFactory};
#[cfg(feature = "kafka-connect")]
mod kafka_connect;
#[cfg(feature = "kafka-connect")]
pub use kafka_connect::{KafkaConnectSourceFactory, KafkaCredential, KafkaIndexerFactory};

pub use session::{LogQueryCapture, QueryCapture, TransactionCapture};
pub use sql_write::OpenWrite;
mod placed_receipts;
pub use placed_receipts::{AwaitAuthority, ClosedEpochRecovery, PlacedReceiptCodec, ProtectedReadIndex, ReplicaReadIndex};
pub use catalog::{DatabaseCatalog, PlacementAt, PlacementToken};
pub use config::*;
pub use database::{ApplicationPlacement, Database};
pub mod serving;
mod multi_serving;
mod sql_write;
pub use rtdb_db::ReclaimedKeys;
pub use rtdb_db::{EraseKey, EraseReach, EraseRows, EraseSeal, EraseSelector, ErasedRows, WriterSeal};
pub use multi_serving::{FollowerStoreDelivery, MultiFollower, MultiFollowerProgress, MultiServing, MultiWriteAdmission, MultiWriteRoute, WriterWorkGate};
#[cfg(any(test, feature = "testing"))]
pub use multi_serving::cell::TestCell;
pub use node::{DurableRange, FundedMutationClock, MAX_DURABLE_RANGE_BYTES, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES};
pub use node::{SearchFileFormat, default_artefact_kinds};
pub use node::{PlacedOpenPermit, REOPEN_WAIT, Reopen};
#[cfg(feature = "search")]
pub use rtdb_search::nearest;
pub use node::{REPLICA_BEHIND, NativeSession, Node, NodeDriver, NodeServices};

mod statement;
pub use statement::{PreparedSql, ResultSignaturePolicy};
mod control;
pub use control::{ControlExecutionOptions, ControlFrontend, ControlResult, control_schema, transaction_settings};

/// The stack each runtime worker gets: a query's operators and expressions nest with the depth of the statement,
/// and stack overflow aborts the process rather than failing the query. It is reserved, not committed, up front.
pub const WORKER_STACK_BYTES: usize = 16 << 20;

mod signed_time;
pub use signed_time::{CertifiedDecisionClock, FixedWitnesses};
pub use rtdb_tx::{DecisionClock, DecisionObservation};
