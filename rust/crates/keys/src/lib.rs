//! Key management crate (Pass L §3.3, X13): publication keyrings, dense per-database generation
//! series, lineage derivation, `KeyService`, `FaultyKeyService`, and `KeyRetirement`.

pub mod bucket;
pub(crate) use service::{unwrap_wrapped_key, wrap_with_key};
pub mod claims;
pub mod contract;
pub mod database_keys;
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
#[cfg(any(test, feature = "test-support"))]
pub use faulty::FaultyKeyService;
pub use service::{
    ErasureRequirement, GenerationState, KeyFailure, KeyRetirement, KeyService,
    Qualification, ServiceId, DataKey, qualify_key_service, random_key, record_key_failure,
};

pub mod errors;
