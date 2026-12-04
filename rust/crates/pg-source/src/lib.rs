mod config;
mod decoder;
#[cfg(feature = "ingest")]
mod driver;
#[cfg(feature = "ingest")]
mod indexer;
#[cfg(feature = "ingest")]
mod metrics;
mod snapshot;
mod stream;
mod token;
mod vector_types;
mod wire;

#[cfg(feature = "ingest")]
mod factory;
#[cfg(feature = "ingest")]
pub use factory::{PostgresCredential, PostgresIndexerFactory, PostgresSourceFactory};

pub use config::{CONFIG_TYPE, DIRECT_MIRROR_TYPE, Remote, SourceConfig, SslMode};
pub use decoder::{ArrowChanges, ArrowPgTransaction, Decoder, PgTransaction, RowKind, RowOperation};
#[cfg(feature = "ingest")]
pub use driver::{ReconnectPolicy, SourceDriver, SourceObserver, SourcePhase, SourceStatus, upstream_past};
#[cfg(feature = "ingest")]
pub use indexer::{DirectMirror, PgChange, PgIndexer};
#[cfg(feature = "ingest")]
pub use metrics::{SourceAssignmentMetrics, SourceMetrics, SourceMetricsFactory};
pub use rtdb_pg_codec::read_text;
pub use token::{ConfirmationState, Lsn};

#[cfg(test)]
#[cfg(feature = "ingest")]
mod integration;
