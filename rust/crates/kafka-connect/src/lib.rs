mod config;
mod converter;
mod numeric;
mod data;
#[cfg(feature = "connect-ingest")]
mod docs;
#[cfg(feature = "connect-ingest")]
mod driver;
#[cfg(feature = "connect-ingest")]
mod plugins;
mod transforms;
mod avro;
mod json_schema;
mod json_value;
mod json_decimal;
pub(crate) mod registry;
pub mod transport;
mod header;
mod schema_graph;
use rtdb_java_date::java_date as legacy_calendar;
use rtdb_java_date::DatePattern;
#[cfg(test)]
mod date_environment;

#[cfg(feature = "connect-ingest")]
mod factory;
#[cfg(feature = "connect-ingest")]
pub use factory::{KafkaConnectSourceFactory, KafkaCredential, KafkaIndexerFactory};

pub use config::{ConnectConfig, PluginSpec, SourceConfig, TransformSpec, DOCS_TYPE, SOURCE_TYPE, proto};
pub use data::{ConnectData, ConnectField, ConnectSchema, SchemaKind, SinkRecord};
pub use schema_graph::SchemaReference;
pub use rtdb_java_date::{DateClock,DateEnvironment,DateEnvironmentInput,LOCALE_DATA_SHA256};
#[cfg(feature = "connect-ingest")]
pub use docs::{DocsIndexer, RecordIndexer};
#[cfg(feature = "connect-ingest")]
pub use driver::{SourceDriver, SourceIdentity, SourceObserver, SourceOptions, SourceRegistration, SourceStatus, resume_offset, watermarks};
#[cfg(feature = "connect-ingest")]
pub use plugins::{ConversionContext, Converter, ConverterFactory, PluginRegistry, Predicate, PredicateFactory, Transform, TransformFactory, TransformChain};

fn error(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("xtdb.kafka-connect-source/{code}"), message.to_string())
}

pub mod cluster;
