//! Key management crate (Pass L §3.3, X13): publication keyrings, dense per-database generation
//! series, lineage derivation, `KeyService`, `FaultyKeyService`, and `KeyRetirement`.
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod bucket;
pub(crate) use service::{unwrap_wrapped_key, wrap_with_key};
pub mod claims;
pub mod compartment;
#[cfg(test)]
mod contract;
pub mod database_keys;
pub mod database_secret;
pub mod family_head;
#[cfg(any(test, feature = "test-support"))]
pub mod faulty;
pub use family_head::recovery::Generation;
pub mod key_state;
pub mod keyrings;
pub mod lineage;
pub mod memory;
pub mod names;
pub mod pool_lineage;
pub mod service;
pub mod tokens;

pub use bucket::{
    BucketKeyService, BucketPosture, DomainKey, KeyBucket, KeyPosture, Medium, RegionalGenerations, StorageDomain,
};
pub use compartment::{
    CompartmentKeyScope, compartment_key_space, compartment_keyring_id,
    is_database_series_retired_in_all_regions, is_generation_retired_in_all_regions,
};
#[cfg(any(test, feature = "test-support"))]
pub use faulty::FaultyKeyService;
pub use service::{
    ErasureRequirement, GenerationState, KeyFailure, KeyRetirement, KeyService,
    Qualification, ServiceId, DataKey, qualify_key_service, random_key, record_key_failure,
};

pub mod errors;
