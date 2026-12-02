//! Database key generations and authenticated storage and journal envelopes.

mod aead;
mod custody;
pub mod custody_provider;
mod file;
mod local;
pub mod receiver_clock;
mod source;
pub mod store_watch_drain;
pub use source::SourceAdmissionKey;
pub mod tokens;

use async_trait::async_trait;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use file::FileKms;
pub use local::LocalKms;
pub use custody::CustodyVault;

pub type DataKey = Zeroizing<[u8; 32]>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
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

/// Custody for generation keys.
/// Creation, retirement and destruction are idempotent for the same generation and deadline.
/// Implementations enforce deadlines on each unwrap.
/// Implementations serving durable databases preserve retirement and destruction across restart.
#[async_trait]
pub trait Kms: Send + Sync {
    fn protects_replay_keys(&self) -> bool { false }
    fn supports_durable_generation_retirement(&self) -> bool { false }
    async fn generation_destroyed(&self, _generation: Generation) -> Result<bool> { Ok(false) }

    async fn create(&self, generation: Generation) -> Result<()>;
    async fn wrap(&self, generation: Generation, key: &DataKey, context: &[u8]) -> Result<Vec<u8>>;
    async fn unwrap(
        &self,
        generation: Generation,
        wrapped: &[u8],
        context: &[u8],
    ) -> Result<DataKey>;
    /// Stops new wraps and authorizes unwrap until the exclusive UTC microsecond deadline.
    async fn retire(&self, generation: Generation, unreadable_by: i64) -> Result<()>;
    async fn check_readable(&self, generation: Generation) -> Result<()>;
    async fn destroy(&self, generation: Generation) -> Result<()>;

    /// Retains a generation that has never entered retirement.
    async fn retain_recovery_key(&self, _hold: RecoveryKeyHold) -> Result<()> {
        Err(recovery_key_hold_unsupported())
    }
    /// Reopens the original hold without provisioning or extending custody.
    async fn require_recovery_key(&self, _hold: RecoveryKeyHold) -> Result<()> {
        Err(recovery_key_hold_unsupported())
    }
    /// Settles exactly this hold after the owning recovery has reached its terminal decision.
    async fn release_recovery_key(&self, _hold: RecoveryKeyHold) -> Result<()> {
        Err(recovery_key_hold_unsupported())
    }
}

fn recovery_key_hold_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.crypt/recovery-key-hold", "This key provider cannot retain a recovery generation")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Context {
    File { epoch: u64, seq: u64 },
    Manifest { epoch: u64, seq: u64 },
    Journal { lsn: u64 },
    CustodyValue { binding: [u8; 32] },
    PortableBackup { header_digest: [u8; 32] },
    KeyTable { epoch: u64, seq: u64 },
    Source { position: u64 },
    Kafka { term: u64, sequence: u64 },
    Crash { object_digest: [u8; 32] },
    /// The caller assigns this identity before the broker assigns an offset.
    SourceAdmission { id: [u8; 16] },
}

mod aad;
use aad::HEADER;

impl Context {
    fn aad(self, generation: Generation) -> Vec<u8> {
        let mut bytes = aad::prefix(generation.database.as_bytes(), generation.number);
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
        }
        bytes
    }
}

/// Seal once and keep the returned bytes for retries of the same journal append or object put.
pub async fn seal(
    kms: &dyn Kms,
    generation: Generation,
    context: Context,
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let data_key = aead::random_key()?;
    let aad = context.aad(generation);
    let wrapped = kms.wrap(generation, &data_key, &aad).await?;
    let wrapped_len = u32::try_from(wrapped.len()).map_err(|_| invalid_envelope())?;
    let ciphertext = aead::seal(&data_key, &aad, plaintext)?;

    let mut bytes = Vec::with_capacity(HEADER.len() + 12 + wrapped.len() + ciphertext.len());
    bytes.extend_from_slice(HEADER);
    bytes.extend_from_slice(&generation.number.to_be_bytes());
    bytes.extend_from_slice(&wrapped_len.to_be_bytes());
    bytes.extend_from_slice(&wrapped);
    bytes.extend_from_slice(&ciphertext);
    Ok(bytes)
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
    kms: &dyn Kms,
    generation: Generation,
    context: Context,
    plaintext: &[u8],
) -> Result<SealedRecord> {
    seal(kms, generation, context, plaintext).await.map(SealedRecord)
}

/// Hashes the stored bytes, including both the envelope header and ciphertext.
pub fn stored_frame_digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub struct Plaintext {
    pub generation: Generation,
    pub bytes: Zeroizing<Vec<u8>>,
}

/// Encrypts an immutable object whose data key is held and transferred separately.
pub fn seal_detached(generation: Generation, context: Context, plaintext: &[u8]) -> Result<(DataKey, Vec<u8>)> {
    let key = aead::random_key()?;
    let ciphertext = aead::seal(&key, &context.aad(generation), plaintext)?;
    Ok((key, ciphertext))
}

pub fn open_detached(
    generation: Generation, context: Context, key: &DataKey, ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    aead::open(key, &context.aad(generation), ciphertext)
}

/// Opening checks custody again after authentication.
/// A caller that defers delivery must check readability at delivery time.
pub async fn open(
    kms: &dyn Kms,
    database: Uuid,
    context: Context,
    envelope: &[u8],
) -> Result<Plaintext> {
    let input = envelope.strip_prefix(HEADER).ok_or_else(invalid_envelope)?;
    let (number, input) = input
        .split_first_chunk::<8>()
        .ok_or_else(invalid_envelope)?;
    let (wrapped_len, input) = input
        .split_first_chunk::<4>()
        .ok_or_else(invalid_envelope)?;
    let (wrapped, ciphertext) = input
        .split_at_checked(u32::from_be_bytes(*wrapped_len) as usize)
        .ok_or_else(invalid_envelope)?;
    let generation = Generation {
        database,
        number: u64::from_be_bytes(*number),
    };
    let aad = context.aad(generation);
    let key = kms.unwrap(generation, wrapped, &aad).await?;
    let bytes = aead::open(&key, &aad, ciphertext)?;
    kms.check_readable(generation).await?;
    Ok(Plaintext { generation, bytes })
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
mod tests;
#[cfg(test)]
mod record_tests;
