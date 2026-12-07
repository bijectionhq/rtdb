//! Storage-layer key adapters and re-exports from `rtdb-keys`.

mod custody;
pub mod due_signing;
pub mod lineage;
pub mod lineage_secrets;
pub mod token_keys;
pub mod tokens;

pub use custody::{CustodyKeys, CustodyVault, custody_payload_bytes};
pub use rtdb_keys::{
    BucketKeyService, BucketPosture, Context, DataKey, DomainKey, ErasureRequirement,
    FaultyKeyService, Generation, GenerationState, KeyBucket, KeyFailure, KeyPosture,
    KeyRetirement, KeyService, Medium, Plaintext, Qualification, SealedRecord, ServicePlaintext,
    StorageDomain, aad, aead, bucket, database_keys, envelope, invalid_envelope, key_state, open,
    open_in_generation, open_with_service, pool_lineage, qualify_key_service, random_key,
    record_key_failure, seal, seal_record, seal_with_service, sealed_record_size_bound,
    sealed_service_record_size_bound, service, stored_frame_digest, unwrap_wrapped_key,
    wrap_with_key, wrapped_data_key_size,
};

#[cfg(test)]
mod local_key_service {
    rtdb_testkit::local_key_service_fixture!();
}
