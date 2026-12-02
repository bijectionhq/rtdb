use rtdb_types::Result;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    Context, DataKey, Generation, HEADER, KeyService, Plaintext, SealedRecord, aead,
    invalid_envelope,
};

pub(super) struct Envelope<'a> {
    pub(super) generation: Generation,
    pub(super) wrapped: &'a [u8],
    pub(super) ciphertext: &'a [u8],
}

impl<'a> Envelope<'a> {
    pub(super) fn parse(database: Uuid, envelope: &'a [u8]) -> Result<Self> {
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
        Ok(Self {
            generation: Generation {
                database,
                number: u64::from_be_bytes(*number),
            },
            wrapped,
            ciphertext,
        })
    }

    pub(super) fn encode(
        generation: Generation,
        wrapped: &[u8],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>> {
        let wrapped_len = u32::try_from(wrapped.len()).map_err(|_| invalid_envelope())?;
        let mut bytes = Vec::with_capacity(HEADER.len() + 12 + wrapped.len() + ciphertext.len());
        bytes.extend_from_slice(HEADER);
        bytes.extend_from_slice(&generation.number.to_be_bytes());
        bytes.extend_from_slice(&wrapped_len.to_be_bytes());
        bytes.extend_from_slice(wrapped);
        bytes.extend_from_slice(ciphertext);
        Ok(bytes)
    }
}

pub async fn seal_with_service(
    keys: &dyn KeyService,
    generation: Generation,
    context: Context,
    plaintext: &[u8],
) -> Result<SealedRecord> {
    let data_key = aead::random_key()?;
    let aad = context.aad(generation);
    let wrapped = keys.wrap(generation, &data_key, &aad).await?;
    let ciphertext = aead::seal(&data_key, &aad, plaintext)?;
    Envelope::encode(generation, &wrapped, &ciphertext).map(SealedRecord)
}

pub async fn open_with_service(
    keys: &dyn KeyService,
    database: Uuid,
    context: Context,
    envelope: &[u8],
) -> Result<Plaintext> {
    let envelope = Envelope::parse(database, envelope)?;
    let aad = context.aad(envelope.generation);
    let key = keys
        .unwrap(envelope.generation, envelope.wrapped, &aad)
        .await?;
    let bytes = aead::open(&key, &aad, envelope.ciphertext)?;
    Ok(Plaintext {
        generation: envelope.generation,
        bytes,
    })
}

pub async fn unwrap_object_key(
    keys: &dyn KeyService,
    database: Uuid,
    context: Context,
    envelope: &[u8],
) -> Result<(Generation, DataKey)> {
    let envelope = Envelope::parse(database, envelope)?;
    let key = keys
        .unwrap(
            envelope.generation,
            envelope.wrapped,
            &context.aad(envelope.generation),
        )
        .await?;
    Ok((envelope.generation, key))
}

/// A rewrapped key opens the original ciphertext with the AAD of its birth generation.
pub fn open_with_object_key(
    birth: Generation,
    context: Context,
    key: &DataKey,
    envelope: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    let envelope = Envelope::parse(birth.database, envelope)?;
    if envelope.generation != birth {
        return Err(invalid_envelope());
    }
    aead::open(key, &context.aad(birth), envelope.ciphertext)
}
