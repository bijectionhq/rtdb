//! Pure-Rust async fetch-only Kafka wire client over `rtdb-outbound` (Pass F M18, I10-14, I10-26).

pub mod compression;
pub mod sasl;
pub mod wire;

pub use wire::{
    BrokerConnection, BrokerNode, FetchedRecord, PartitionMetadata, TopicMetadata,
};
