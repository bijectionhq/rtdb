//! Key management crate (Pass L §3.3, X13): publication keyrings, dense per-database generation
//! series, lineage derivation, `KeyService`, `FaultyKeyService`, and `KeyRetirement`.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod bucket;
pub(crate) use service::{unwrap_wrapped_key, wrap_with_key};
pub mod compartment;
#[cfg(any(test, feature = "test-support"))]
pub mod contract;
#[cfg(feature = "key-home")]
pub mod custody;
pub mod database_keys;
#[cfg(any(test, feature = "test-support"))]
pub mod faulty;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_state;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_key_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kek_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_run;
pub mod keyrings;
pub mod keystore;
pub mod lineage;
mod media;
pub mod memory;
pub mod names;
#[cfg(feature = "key-home")]
pub mod pool_keys;
#[cfg(feature = "key-home")]
pub use pool_keys::PoolKeyPurpose;
#[cfg(feature = "key-home")]
pub mod pool_lineage;
pub mod service;
#[cfg(feature = "key-home")]
pub mod session_state;
pub mod tokens;
pub mod unit;

pub use bucket::{BucketKeyService, Medium, RegionalGenerations};
pub use media::{BucketPosture, KeyBucket};
#[cfg(any(test, feature = "test-support"))]
pub use faulty::FaultyKeyService;
pub use service::{
    GenerationState, KeyFailure, KeyRetirement, KeyService,
    Qualification, ServiceId, DataKey, data_key, random_key, record_key_failure,
};
pub use keystore::{KeyPosture, Keystore, WrapContext};

pub mod errors;
