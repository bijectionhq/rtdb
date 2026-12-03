//! Database key generations and authenticated storage and journal envelopes.

mod aead;
pub mod bucket;
mod custody;
pub mod custody_provider;
mod envelope;
mod framed_key;
pub mod key_state;
mod key_table;
pub mod receiver_clock;
mod service;
mod source;
pub mod store_watch_drain;
pub use source::SourceAdmissionKey;
pub mod tokens;

use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Incarnation};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use custody::{CustodyKeys, CustodyVault};
pub use envelope::{
    ServicePlaintext, open_in_generation, open_with_object_key, open_with_service,
    seal_with_service, sealed_service_record_size_bound, unwrap_object_key,
};
pub use bucket::{
    BucketKeyService, BucketPosture, DomainKey, KeyBucket, KeyPosture, Medium, StorageDomain,
};
pub use framed_key::{open_framed_key, prepare_framed_key};
pub use key_table::{KeyTable, object_context};
pub use rtdb_types::kernel::{KeyName as ServiceGeneration, ObjectName};
pub use service::{
    Destroyed, DestructionGrant, ErasureRequirement, KeyFailure, KeyService, LocalKeyService,
    Qualification, condemned_generation, qualify_key_service, unwrap_wrapped_key, wrap_with_key,
    wrapped_data_key_size,
};

pub type DataKey = Zeroizing<[u8; 32]>;

#[derive(
    Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub database: Uuid,
    pub number: u64,
}

/// Custody of a staged successor's generation for one verified installation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryKeyHold {
    pub authority: Uuid,
    pub authority_sha256: [u8; 32],
    pub operation: Uuid,
    pub generation: Generation,
    pub installation_sha256: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Context {
    File {
        epoch: u64,
        seq: u64,
    },
    Manifest {
        epoch: u64,
        seq: u64,
    },
    Journal {
        lsn: u64,
    },
    CustodyValue {
        binding: [u8; 32],
    },
    PortableBackup {
        header_digest: [u8; 32],
    },
    KeyTable {
        epoch: u64,
        seq: u64,
    },
    Source {
        position: u64,
    },
    Kafka {
        term: u64,
        sequence: u64,
    },
    Crash {
        object_digest: [u8; 32],
    },
    /// The caller assigns this identity before the broker assigns an offset.
    SourceAdmission {
        id: [u8; 16],
    },
    Object {
        producer: [u8; 32],
        sequence: u64,
    },
    ManifestKeyTable {
        producer: [u8; 32],
        sequence: u64,
    },
    FramedObject {
        producer: [u8; 32],
        sequence: u64,
    },
}

mod aad;

impl Context {
    fn aad(self, generation: Generation) -> Vec<u8> {
        self.bind(aad::prefix(
            generation.database.as_bytes(),
            generation.number,
        ))
    }

    fn service_aad(self, generation: ServiceGeneration) -> Vec<u8> {
        self.bind(aad::service_prefix(
            &generation.domain.0,
            generation.generation,
        ))
    }

    fn bind(self, mut bytes: Vec<u8>) -> Vec<u8> {
        match self {
            Self::File { epoch, seq } | Self::Manifest { epoch, seq } => {
                bytes.push(if matches!(self, Self::File { .. }) {
                    1
                } else {
                    2
                });
                bytes.extend_from_slice(&epoch.to_be_bytes());
                bytes.extend_from_slice(&seq.to_be_bytes());
            }
            Self::Journal { lsn } => {
                aad::bind_journal(&mut bytes, lsn);
            }
            Self::CustodyValue { binding } => {
                bytes.push(4);
                bytes.extend_from_slice(&binding);
            }
            Self::PortableBackup { header_digest } => {
                bytes.push(5);
                bytes.extend_from_slice(&header_digest);
            }
            Self::KeyTable { epoch, seq } => aad::bind_coordinate(&mut bytes, 6, epoch, seq),
            Self::Source { position } => aad::bind_position(&mut bytes, 7, position),
            Self::Kafka { term, sequence } => aad::bind_coordinate(&mut bytes, 8, term, sequence),
            Self::Crash { object_digest } => aad::bind_identity(&mut bytes, 9, &object_digest),
            Self::SourceAdmission { id } => aad::bind_identity(&mut bytes, 10, &id),
            Self::Object { producer, sequence } => {
                aad::bind_name(&mut bytes, 11, &producer, sequence)
            }
            Self::ManifestKeyTable { producer, sequence } => {
                aad::bind_name(&mut bytes, 12, &producer, sequence)
            }
            Self::FramedObject { producer, sequence } => {
                aad::bind_name(&mut bytes, 13, &producer, sequence)
            }
        }
        bytes
    }
}

/// Seal once and keep the returned bytes for retries of the same journal append or object put.
/// The data key is generated here and wrapped by `keys` under the record's AAD.
pub async fn seal(
    keys: &dyn KeyService,
    generation: ServiceGeneration,
    context: Context,
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    seal_record(keys, generation, context, plaintext)
        .await
        .map(SealedRecord::into_bytes)
}

/// The service's wrapping bound lets the append reserve its envelope before allocation.
pub fn sealed_record_size_bound(keys: &dyn KeyService, plaintext_bytes: usize) -> Option<usize> {
    sealed_service_record_size_bound(keys, plaintext_bytes)
}

pub struct SealedRecord(Vec<u8>);

impl SealedRecord {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

pub async fn seal_record(
    keys: &dyn KeyService,
    generation: ServiceGeneration,
    context: Context,
    plaintext: &[u8],
) -> Result<SealedRecord> {
    seal_with_service(keys, generation, context, plaintext).await
}

/// Hashes the stored bytes, including both the envelope header and ciphertext.
pub fn stored_frame_digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// An opened record; `generation` is the P5 generation its data key was wrapped under.
pub type Plaintext = ServicePlaintext;

/// Encrypts an immutable object whose data key is held and transferred separately.
pub fn seal_detached(
    generation: Generation,
    context: Context,
    plaintext: &[u8],
) -> Result<(DataKey, Vec<u8>)> {
    let key = aead::random_key()?;
    let ciphertext = aead::seal(&key, &context.aad(generation), plaintext)?;
    Ok((key, ciphertext))
}

pub fn open_detached(
    generation: Generation,
    context: Context,
    key: &DataKey,
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    aead::open(key, &context.aad(generation), ciphertext)
}

/// Opens a record sealed in `domain`. A destroyed generation reads as `erased_under_view`.
pub async fn open(
    keys: &dyn KeyService,
    domain: Incarnation,
    context: Context,
    envelope: &[u8],
) -> Result<Plaintext> {
    let number = envelope::Envelope::parse(aad::SERVICE_HEADER, envelope)?.number;
    let generation = ServiceGeneration {
        domain,
        generation: number,
    };
    open_in_generation(keys, generation, context, envelope)
        .await
        .map_err(record_key_failure)
}

/// A destroyed generation is erasure, not a fault, for a reader.
fn record_key_failure(failure: KeyFailure) -> Anomaly {
    match failure {
        KeyFailure::Destroyed => erased_under_view(),
        failure => failure.into(),
    }
}

fn invalid_envelope() -> Anomaly {
    Anomaly::fault("rtdb.crypt/invalid-envelope", "Invalid encrypted envelope")
}

pub fn erased_under_view() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::NotFound,
        "rtdb/erased-under-view",
        "The view requires an erased key generation",
    )
}

#[cfg(test)]
mod record_tests;
#[cfg(test)]
mod tests;
