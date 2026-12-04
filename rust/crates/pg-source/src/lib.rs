mod config;
mod decoder;
#[cfg(feature = "replication-ingest")]
mod driver;
#[cfg(feature = "replication-ingest")]
mod indexer;
#[cfg(feature = "replication-ingest")]
mod metrics;
#[cfg(feature = "replication-ingest")]
mod registry_metrics;
mod snapshot;
mod stream;
mod token;
mod vector_types;
mod wire;

pub use config::{CONFIG_TYPE, DIRECT_MIRROR_TYPE, Remote, SourceConfig, SslMode};
pub use decoder::{ArrowChanges, ArrowPgTransaction, Decoder, PgTransaction, RowKind, RowOperation};
#[cfg(feature = "replication-ingest")]
pub use driver::{ReconnectPolicy, SourceDriver, SourceObserver, SourcePhase, SourceStatus};
#[cfg(feature = "replication-ingest")]
pub use indexer::{DirectMirror, PgIndexer};
#[cfg(feature = "replication-ingest")]
pub use metrics::{SourceAssignmentMetrics, SourceMetrics, SourceMetricsFactory};
pub use rtdb_pg_codec::read_text;
pub use token::{ConfirmationState, Lsn, ResumeToken};

#[cfg(all(test, feature = "replication-ingest"))]
mod integration;
