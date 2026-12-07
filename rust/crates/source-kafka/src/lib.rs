//! Kafka external source adapter with a pure-Rust async fetch-only wire client and immutable-id
//! Schema Registry client over `rtdb-outbound` (Pass F §1.2, §1.7, §1.8, §3.1, §3.4, M11, M13,
//! M17, M18, M19, M21, M22, D5, X12–X12'''').
//!
//! Replaces `rtdb-kafka`, `rtdb-kafka-connect`, `rdkafka`, OpenSSL, `reqwest`, `BrokerTransport`,
//! `LatestCache`, and consumer-group membership. Never depends on `rtdb-tx` or `rtdb-unit-store`.

pub mod client;
pub mod kind;
pub mod reader;
pub mod registry;
pub mod settings;

pub use kind::KafkaSourceKind;
pub use settings::KafkaSourceSettings;
