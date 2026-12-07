use rtdb_budget::kernel::{DatabaseId, KeyName as ServiceGeneration};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    aad, aead,
    service::{KeyFailure, KeyService},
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Context {
    File { epoch: u64, seq: u64 },
    Manifest { epoch: u64, seq: u64 },
    LogRecord { lsn: u64 },
    CustodyValue { binding: [u8; 32] },
    PortableBackup { header_digest: [u8; 32] },
    KeyTable { epoch: u64, seq: u64 },
    Source { position: u64 },
    Kafka { term: u64, sequence: u64 },
    Crash { object_digest: [u8; 32] },
    /// The caller assigns this identity before the broker assigns an offset.
    SourceAdmission { id: [u8; 16] },
    Object { producer: [u8; 32], sequence: u64 },
    ManifestKeyTable { producer: [u8; 32], sequence: u64 },
    FramedObject { producer: [u8; 32], sequence: u64 },
    PlacedReclaim { register: [u8; 32], revision: u64 },
}

impl Context {
    pub fn aad(self, generation: Generation) -> Vec<u8> {
        self.bind(aad::prefix(
            generation.database.as_bytes(),
            generation.number,
        ))
    }

    pub fn service_aad(self, generation: ServiceGeneration) -> Vec<u8> {
        self.bind(aad::service_prefix(
            &generation.domain.0,
            generation.generation,
        ))
    }

    fn bind(self, mut bytes: Vec<u8>) -> Vec<u8> {
        match self {
            Self::File { epoch, seq } | Self::Manifest { epoch, seq } => {
                bytes.push(if matches!(self, Self::File { .. }) { 1 } else { 2 });
                bytes.extend_from_slice(&epoch.to_be_bytes());
                bytes.extend_from_slice(&seq.to_be_bytes());
            }
            Self::LogRecord { lsn } => aad::bind_log(&mut bytes, lsn),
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
            Self::Object { producer, sequence } => aad::bind_name(&mut bytes, 11, &producer, sequence),
            Self::ManifestKeyTable { producer, sequence } => {
                aad::bind_name(&mut bytes, 12, &producer, sequence)
            }
            Self::FramedObject { producer, sequence } => {
                aad::bind_name(&mut bytes, 13, &producer, sequence)
            }
            Self::PlacedReclaim { register, revision } => {
                aad::bind_name(&mut bytes, 14, &register, revision)
            }
        }
        bytes
    }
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

pub fn invalid_envelope() -> Anomaly {
    Anomaly::fault("rtdb.crypt/invalid-envelope", "Invalid encrypted envelope")
}

pub(crate) fn erased_under_view() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::NotFound,
        "rtdb/erased-under-view",
        "The view requires an erased key generation",
    )
}

/// A destroyed generation is erasure, not a fault, for a reader.
pub fn record_key_failure(failure: KeyFailure) -> Anomaly {
    match failure {
        KeyFailure::Destroyed => erased_under_view(),
        failure => failure.into(),
    }
}

/// Seal once and keep the returned bytes for retries of the same log append or object put.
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

pub fn sealed_record_size_bound(keys: &dyn KeyService, plaintext_bytes: usize) -> Option<usize> {
    sealed_service_record_size_bound(keys, plaintext_bytes)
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

/// Opens a record sealed in `domain`. A destroyed generation reads as `erased_under_view`.
pub async fn open(
    keys: &dyn KeyService,
    domain: DatabaseId,
    context: Context,
    envelope: &[u8],
) -> Result<Plaintext> {
    let number = Envelope::parse(aad::SERVICE_HEADER, envelope)?.number;
    let generation = ServiceGeneration { domain, generation: number };
    open_in_generation(keys, generation, context, envelope)
        .await
        .map_err(record_key_failure)
}

pub(crate) struct Envelope<'a> {
    pub(crate) number: u64,
    pub(crate) wrapped: &'a [u8],
    pub(crate) ciphertext: &'a [u8],
}

impl<'a> Envelope<'a> {
    pub(crate) fn parse(header: &[u8; 6], envelope: &'a [u8]) -> Result<Self> {
        let input = envelope.strip_prefix(header).ok_or_else(invalid_envelope)?;
        let (number, input) = input
            .split_first_chunk::<8>()
            .ok_or_else(invalid_envelope)?;
        let (wrapped_len, input) = input
            .split_first_chunk::<4>()
            .ok_or_else(invalid_envelope)?;
        let (wrapped, ciphertext) = input
            .split_at_checked(u32::from_be_bytes(*wrapped_len) as usize)
            .ok_or_else(invalid_envelope)?;
        Ok(Self {
            number: u64::from_be_bytes(*number),
            wrapped,
            ciphertext,
        })
    }

    pub(crate) fn encode(
        header: &[u8; 6],
        number: u64,
        wrapped: &[u8],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>> {
        let wrapped_len = u32::try_from(wrapped.len()).map_err(|_| invalid_envelope())?;
        let mut bytes = Vec::with_capacity(header.len() + 12 + wrapped.len() + ciphertext.len());
        bytes.extend_from_slice(header);
        bytes.extend_from_slice(&number.to_be_bytes());
        bytes.extend_from_slice(&wrapped_len.to_be_bytes());
        bytes.extend_from_slice(wrapped);
        bytes.extend_from_slice(ciphertext);
        Ok(bytes)
    }
}

pub fn sealed_service_record_size_bound(
    keys: &dyn KeyService,
    plaintext_bytes: usize,
) -> Option<usize> {
    let wrapped = keys.max_wrapped_key_bytes()?;
    u32::try_from(wrapped).ok()?;
    (aad::SERVICE_HEADER.len() + 12)
        .checked_add(wrapped)?
        .checked_add(aead::sealed_size(plaintext_bytes)?)
}

pub struct ServicePlaintext {
    pub generation: ServiceGeneration,
    pub bytes: Zeroizing<Vec<u8>>,
}

pub async fn seal_with_service(
    keys: &dyn KeyService,
    generation: ServiceGeneration,
    context: Context,
    plaintext: &[u8],
) -> Result<SealedRecord> {
    let data_key = aead::random_key()?;
    let aad = context.service_aad(generation);
    let wrapped = keys.wrap(generation, &data_key, &aad).await?;
    check_wrapped_size(keys, wrapped.len())?;
    let ciphertext = aead::seal(&data_key, &aad, plaintext)?;
    Envelope::encode(
        aad::SERVICE_HEADER,
        generation.generation,
        &wrapped,
        &ciphertext,
    )
    .map(SealedRecord)
}

pub async fn open_with_service(
    keys: &dyn KeyService,
    domain: DatabaseId,
    context: Context,
    envelope: &[u8],
) -> Result<ServicePlaintext> {
    let envelope = Envelope::parse(aad::SERVICE_HEADER, envelope)?;
    let generation = ServiceGeneration { domain, generation: envelope.number };
    open_envelope(keys, generation, context, envelope)
        .await
        .map_err(Into::into)
}

/// The expected generation comes from the authenticated root that authorizes this read.
pub async fn open_in_generation(
    keys: &dyn KeyService,
    expected: ServiceGeneration,
    context: Context,
    envelope: &[u8],
) -> std::result::Result<ServicePlaintext, KeyFailure> {
    let envelope =
        Envelope::parse(aad::SERVICE_HEADER, envelope).map_err(KeyFailure::InvalidEnvelope)?;
    if envelope.number != expected.generation {
        return Err(KeyFailure::InvalidEnvelope(invalid_envelope()));
    }
    open_envelope(keys, expected, context, envelope).await
}

async fn open_envelope(
    keys: &dyn KeyService,
    generation: ServiceGeneration,
    context: Context,
    envelope: Envelope<'_>,
) -> std::result::Result<ServicePlaintext, KeyFailure> {
    let aad = context.service_aad(generation);
    check_wrapped_size(keys, envelope.wrapped.len())?;
    let key = keys.unwrap(generation, envelope.wrapped, &aad).await?;
    let bytes = aead::open(&key, &aad, envelope.ciphertext).map_err(KeyFailure::InvalidEnvelope)?;
    Ok(ServicePlaintext { generation, bytes })
}

pub(crate) fn check_wrapped_size(
    keys: &dyn KeyService,
    bytes: usize,
) -> std::result::Result<(), KeyFailure> {
    if keys.max_wrapped_key_bytes().is_some_and(|max| bytes > max) {
        return Err(KeyFailure::InvalidEnvelope(invalid_envelope()));
    }
    Ok(())
}
