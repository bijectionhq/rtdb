//! Key management crate (Pass L §3.3, X13): publication keyrings, dense per-database generation
//! series, lineage derivation, `SecretVault`, `KeyService`, `FaultyKeyService`, and `KeyRetirement`.

#[cfg(test)]
extern crate self as rtdb_keys;

pub mod aad;
pub mod aead;
pub mod bucket;
pub mod claim_reads;
pub mod claims;
pub mod database_keys;
pub mod envelope;
pub mod key_state;
pub mod keyrings;
pub mod lineage;
pub mod pool_lineage;
pub mod secret_vault;
pub mod service;
pub mod sources;
pub mod tokens;

pub use aead::random_key;
pub use bucket::{
    BucketKeyService, BucketPosture, DomainKey, KeyBucket, KeyPosture, Medium, StorageDomain,
};
pub use envelope::{
    Context, DataKey, Generation, Plaintext, SealedRecord, ServicePlaintext, invalid_envelope,
    open, open_in_generation, open_with_service, record_key_failure, seal, seal_record,
    seal_with_service, sealed_record_size_bound, sealed_service_record_size_bound,
    stored_frame_digest,
};
pub use service::{
    ErasureRequirement, FaultyKeyService, GenerationState, KeyFailure, KeyRetirement, KeyService,
    Qualification, qualify_key_service, unwrap_wrapped_key, wrap_with_key, wrapped_data_key_size,
};

#[cfg(test)]
mod local_key_service {
    rtdb_testkit::local_key_service_fixture!();
}

#[cfg(test)]
mod test_keyrings {
    rtdb_testkit::keyring_fixtures!(crate::keyrings);
}

#[cfg(test)]
mod crypt_tests;
#[cfg(test)]
mod record_tests;
