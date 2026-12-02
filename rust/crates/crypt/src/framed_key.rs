use rtdb_types::Result;

use crate::{
    Context, DataKey, KeyFailure, KeyService, ObjectName, ServiceGeneration, aead,
    envelope::{Envelope, check_wrapped_size},
    invalid_envelope,
};

const HEADER: &[u8; 6] = b"RTDBF\x01";

/// Generates a data key for an allocated object whose ciphertext has independently readable frames.
pub async fn prepare_framed_key(
    service: &dyn KeyService,
    birth: ServiceGeneration,
    object: ObjectName,
) -> Result<(DataKey, Vec<u8>)> {
    let key = aead::random_key()?;
    let aad = framed_context(object).service_aad(birth);
    let wrapped = service.wrap(birth, &key, &aad).await?;
    check_wrapped_size(service, wrapped.len())?;
    let header = Envelope::encode(HEADER, birth.generation, &wrapped, &[])?;
    Ok((key, header))
}

/// The object's authenticated reference supplies its birth generation.
pub async fn open_framed_key(
    service: &dyn KeyService,
    birth: ServiceGeneration,
    object: ObjectName,
    header: &[u8],
) -> std::result::Result<DataKey, KeyFailure> {
    let envelope = Envelope::parse(HEADER, header).map_err(KeyFailure::InvalidEnvelope)?;
    if envelope.number != birth.generation || !envelope.ciphertext.is_empty() {
        return Err(KeyFailure::InvalidEnvelope(invalid_envelope()));
    }
    let aad = framed_context(object).service_aad(birth);
    check_wrapped_size(service, envelope.wrapped.len())?;
    service.unwrap(birth, envelope.wrapped, &aad).await
}

fn framed_context(object: ObjectName) -> Context {
    Context::FramedObject {
        producer: object.incarnation.0,
        sequence: object.seq,
    }
}
