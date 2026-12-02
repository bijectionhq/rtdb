use rtdb_types::{Result, kernel::Incarnation};
use zeroize::Zeroizing;

use crate::{
    Context, DataKey, KeyFailure, KeyService, SealedRecord, ServiceGeneration, aad, aead,
    invalid_envelope,
};

pub(super) struct Envelope<'a> {
    pub(super) number: u64,
    pub(super) wrapped: &'a [u8],
    pub(super) ciphertext: &'a [u8],
}

impl<'a> Envelope<'a> {
    pub(super) fn parse(header: &[u8; 6], envelope: &'a [u8]) -> Result<Self> {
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

    pub(super) fn encode(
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
    domain: Incarnation,
    context: Context,
    envelope: &[u8],
) -> Result<ServicePlaintext> {
    let envelope = Envelope::parse(aad::SERVICE_HEADER, envelope)?;
    let generation = ServiceGeneration {
        domain,
        generation: envelope.number,
    };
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

pub async fn unwrap_object_key(
    keys: &dyn KeyService,
    domain: Incarnation,
    context: Context,
    envelope: &[u8],
) -> Result<(ServiceGeneration, DataKey)> {
    let envelope = Envelope::parse(aad::SERVICE_HEADER, envelope)?;
    let generation = ServiceGeneration {
        domain,
        generation: envelope.number,
    };
    check_wrapped_size(keys, envelope.wrapped.len())?;
    let key = keys
        .unwrap(
            generation,
            envelope.wrapped,
            &context.service_aad(generation),
        )
        .await?;
    Ok((generation, key))
}

pub(super) fn check_wrapped_size(
    keys: &dyn KeyService,
    bytes: usize,
) -> std::result::Result<(), KeyFailure> {
    if keys.max_wrapped_key_bytes().is_some_and(|max| bytes > max) {
        return Err(KeyFailure::InvalidEnvelope(invalid_envelope()));
    }
    Ok(())
}

/// A rewrapped key opens the original ciphertext with the AAD of its birth generation.
pub fn open_with_object_key(
    birth: ServiceGeneration,
    context: Context,
    key: &DataKey,
    envelope: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    let envelope = Envelope::parse(aad::SERVICE_HEADER, envelope)?;
    if envelope.number != birth.generation {
        return Err(invalid_envelope());
    }
    aead::open(key, &context.service_aad(birth), envelope.ciphertext)
}
