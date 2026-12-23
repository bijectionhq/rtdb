//! Canonical CBOR payloads for writer certificates and replacement births.

use std::{convert::Infallible, num::NonZeroU64};

use minicbor::{Decoder, Encoder, encode::Error};
use rtdb_crypto::signed::{Signable, SigningDomain};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{
    Bucket, CertificateBody, Generation, HeadIdentity, IssuerMark, Object, RegionalKey,
    cell::{BirthBinding, RegionLoss, WriterFence},
};

type Cbor = Encoder<Vec<u8>>;

impl Signable for CertificateBody {
    const DOMAIN: SigningDomain = SigningDomain::DatabaseCertificate;
    const MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

    #[allow(clippy::expect_used, reason = "A `Vec` takes every write, and a shortened payload must never be signed or stored.")]
    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Encoder::new(Vec::new());
        self.encode(&mut out).expect("Vec write");
        out.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Decoder::new(bytes);
        array(&mut input, 9)?;
        let decoded = Self {
            bucket: decode_bucket(&mut input)?,
            writer_epoch: nonzero(&mut input)?,
            through: input.u64().ok()?,
            through_version: input.u64().ok()?,
            through_time: Timestamp(input.i64().ok()?),
            bucket_time: Timestamp(input.i64().ok()?),
            base: decode_object(&mut input)?,
            suffix: list(&mut input, decode_object)?,
            certified: {
                array(&mut input, 2)?;
                HeadIdentity {
                    revision: input.u64().ok()?,
                    digest: fixed(&mut input)?,
                }
            },
        };
        (input.position() == bytes.len()).then_some(decoded)
    }
}

impl CertificateBody {
    fn encode(&self, out: &mut Cbor) -> Result<(), Error<Infallible>> {
        out.array(9)?;
        encode_bucket(out, &self.bucket)?;
        out.u64(self.writer_epoch.get())?
            .u64(self.through)?
            .u64(self.through_version)?
            .i64(self.through_time.0)?
            .i64(self.bucket_time.0)?;
        encode_object(out, &self.base)?;
        out.array(self.suffix.len() as u64)?;
        for object in &self.suffix {
            encode_object(out, object)?;
        }
        out.array(2)?
            .u64(self.certified.revision)?
            .bytes(&self.certified.digest)?;
        Ok(())
    }
}

fn encode_bucket(out: &mut Cbor, bucket: &Bucket) -> Result<(), Error<Infallible>> {
    out.array(9)?
        .str(&bucket.domain)?
        .bytes(bucket.database.as_bytes())?
        .bytes(bucket.founder.as_bytes())?
        .str(&bucket.class)?
        .u64(bucket.epoch.get())?
        .i64(bucket.start.0)?
        .i64(bucket.expires_at.0)?
        .array(2)?;
    for key in &bucket.regional_keys {
        out.array(2)?.str(&key.region)?;
        encode_generation(out, key.generation)?;
    }
    encode_generation(out, bucket.escrow)
}

fn encode_generation(out: &mut Cbor, generation: Generation) -> Result<(), Error<Infallible>> {
    out.array(2)?
        .bytes(generation.database.as_bytes())?
        .u64(generation.number)?;
    Ok(())
}

fn encode_object(out: &mut Cbor, object: &Object) -> Result<(), Error<Infallible>> {
    out.array(5)?
        .str(&object.locator)?
        .bytes(&object.sha256)?
        .u64(object.size.get())?
        .u64(object.first)?
        .u64(object.last)?;
    Ok(())
}

fn decode_bucket(input: &mut Decoder<'_>) -> Option<Bucket> {
    array(input, 9)?;
    Some(Bucket {
        domain: input.str().ok()?.to_owned(),
        database: uuid(input)?,
        founder: uuid(input)?,
        class: input.str().ok()?.to_owned(),
        epoch: nonzero(input)?,
        start: Timestamp(input.i64().ok()?),
        expires_at: Timestamp(input.i64().ok()?),
        regional_keys: {
            array(input, 2)?;
            [decode_regional_key(input)?, decode_regional_key(input)?]
        },
        escrow: decode_generation(input)?,
    })
}

fn decode_regional_key(input: &mut Decoder<'_>) -> Option<RegionalKey> {
    array(input, 2)?;
    Some(RegionalKey {
        region: input.str().ok()?.to_owned(),
        generation: decode_generation(input)?,
    })
}

fn decode_generation(input: &mut Decoder<'_>) -> Option<Generation> {
    array(input, 2)?;
    Some(Generation {
        database: uuid(input)?,
        number: input.u64().ok()?,
    })
}

fn decode_object(input: &mut Decoder<'_>) -> Option<Object> {
    array(input, 5)?;
    Some(Object {
        locator: input.str().ok()?.to_owned(),
        sha256: fixed(input)?,
        size: nonzero(input)?,
        first: input.u64().ok()?,
        last: input.u64().ok()?,
    })
}

pub(super) fn decode_mark(input: &mut Decoder<'_>) -> Option<IssuerMark> {
    array(input, 3)?;
    Some(IssuerMark {
        issuer: uuid(input)?,
        position: input.u64().ok()?,
        chain: fixed(input)?,
    })
}

impl Signable for BirthBinding {
    const DOMAIN: SigningDomain = SigningDomain::DeclaredLossBirth;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    #[allow(clippy::expect_used, reason = "A `Vec` takes every write, and a shortened payload must never be signed or stored.")]
    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Encoder::new(Vec::new());
        let loss = &self.fence.loss;
        out.array(7)
            .and_then(|out| {
                out.array(3)?
                    .array(6)?
                    .bytes(loss.operation.as_bytes())?
                    .str(&loss.source_cell)?
                    .str(&loss.replacement_cell)?
                    .str(&loss.partner_region)?
                    .bytes(&loss.manifest_digest)?
                    .u64(loss.expected_writer_generation.get())?
                    .u64(self.fence.generation.get())?
                    .i64(self.fence.reader_expires_at.0)?
                    .bytes(self.source_database.as_bytes())?
                    .u64(self.covered_position)?
                    .u64(self.covered_version)?
                    .bytes(&self.database_certificate_digest)?
                    .bytes(self.replacement_database.as_bytes())?
                    .bytes(&self.replacement_birth_digest)
            })
            .expect("Vec write");
        out.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Decoder::new(bytes);
        array(&mut input, 7)?;
        array(&mut input, 3)?;
        array(&mut input, 6)?;
        let loss = RegionLoss {
            operation: uuid(&mut input)?,
            source_cell: input.str().ok()?.to_owned(),
            replacement_cell: input.str().ok()?.to_owned(),
            partner_region: input.str().ok()?.to_owned(),
            manifest_digest: fixed(&mut input)?,
            expected_writer_generation: nonzero(&mut input)?,
        };
        let birth = Self {
            fence: WriterFence {
                loss,
                generation: nonzero(&mut input)?,
                reader_expires_at: Timestamp(input.i64().ok()?),
            },
            source_database: uuid(&mut input)?,
            covered_position: input.u64().ok()?,
            covered_version: input.u64().ok()?,
            database_certificate_digest: fixed(&mut input)?,
            replacement_database: uuid(&mut input)?,
            replacement_birth_digest: fixed(&mut input)?,
        };
        (input.position() == bytes.len()).then_some(birth)
    }
}

pub(super) fn array(input: &mut Decoder<'_>, fields: u64) -> Option<()> {
    (input.array().ok()? == Some(fields)).then_some(())
}

pub(super) fn list<T>(input: &mut Decoder<'_>, read: fn(&mut Decoder<'_>) -> Option<T>) -> Option<Vec<T>> {
    let count = input.array().ok()??;
    let mut list = Vec::new();
    for _ in 0..count {
        list.push(read(input)?);
    }
    Some(list)
}

/// The id of a database, an issuer or a loss. The nil one names none, and no certificate, image or birth is written with it.
pub(super) fn uuid(input: &mut Decoder<'_>) -> Option<Uuid> {
    Some(Uuid::from_bytes(fixed(input)?)).filter(|id| !id.is_nil())
}

pub(super) fn nonzero(input: &mut Decoder<'_>) -> Option<NonZeroU64> {
    NonZeroU64::new(input.u64().ok()?)
}

pub(super) fn fixed<const N: usize>(input: &mut Decoder<'_>) -> Option<[u8; N]> {
    input.bytes().ok()?.try_into().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replacement_birth_that_names_a_nil_id_does_not_open() {
        let birth = |[operation, source, replacement]: [u128; 3]| BirthBinding {
            fence: WriterFence {
                loss: RegionLoss {
                    operation: Uuid::from_u128(operation), source_cell: "source".into(), replacement_cell: "replacement".into(),
                    partner_region: "west".into(), manifest_digest: [17; 32], expected_writer_generation: NonZeroU64::MIN,
                },
                generation: NonZeroU64::MIN, reader_expires_at: Timestamp(60),
            },
            source_database: Uuid::from_u128(source), covered_position: 7, covered_version: 7,
            database_certificate_digest: [1; 32], replacement_database: Uuid::from_u128(replacement), replacement_birth_digest: [2; 32],
        }.encode_cbor();
        assert!(BirthBinding::decode_cbor(&birth([1, 2, 3])).is_some());
        for nil in [[0, 2, 3], [1, 0, 3], [1, 2, 0]] { assert!(BirthBinding::decode_cbor(&birth(nil)).is_none(), "{nil:?}"); }
    }
}
