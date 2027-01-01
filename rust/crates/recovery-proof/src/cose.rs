//! Canonical CBOR payloads for writer certificates and replacement births.

use std::num::NonZeroU64;

use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::signed::{Signable, SigningDomain};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cose_step;
use cose_step::{Message, Part, Rows};

use crate::{
    Bucket, CertificateBody, Generation, HeadIdentity, HeldRows, IssuerMark, Object, RegionalKey,
    cell::{BirthBinding, RegionLoss, WriterFence},
};

impl Signable for CertificateBody {
    const DOMAIN: SigningDomain = SigningDomain::DatabaseCertificate;
    const MAX_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        self.encode(&mut out);
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        array(&mut input, cose_step::message_fields(Message::Certificate))?;
        let decoded = Self {
            bucket: decode_bucket(&mut input)?,
            writer_epoch: nonzero(&mut input)?,
            through: input.u64()?,
            through_version: input.u64()?,
            open_erase: decode_open_erase(&mut input)?,
            held_rows: decode_held_rows(&mut input)?,
            through_time: Timestamp(input.i64()?),
            bucket_time: Timestamp(input.i64()?),
            base: decode_object(&mut input)?,
            suffix: list(&mut input, decode_object)?,
            certified: {
                part(&mut input, Part::HeadIdentity)?;
                HeadIdentity {
                    revision: input.u64()?,
                    digest: fixed(&mut input)?,
                }
            },
        };
        input.finished().then_some(decoded)
    }
}

impl CertificateBody {
    fn encode(&self, out: &mut Writer) {
        out.array(cose_step::message_fields(Message::Certificate));
        encode_bucket(out, &self.bucket);
        out.u64(self.writer_epoch.get())
            .u64(self.through)
            .u64(self.through_version);
        match self.open_erase {
            Some(erase) => out.u64(erase),
            None => out.null(),
        };
        out.u64(held_word(self.held_rows));
        out.i64(self.through_time.0)
            .i64(self.bucket_time.0);
        encode_object(out, &self.base);
        out.array(cose_step::item_count(self.suffix.len()));
        for object in &self.suffix {
            encode_object(out, object);
        }
        out.array(cose_step::part_fields(Part::HeadIdentity))
            .u64(self.certified.revision)
            .bytes(&self.certified.digest);
    }
}

fn held_word(held: HeldRows) -> u64 {
    cose_step::rows_word(match held {
        HeldRows::NotKnown => Rows::NotKnown,
        HeldRows::None => Rows::Free,
        HeldRows::Some => Rows::Held,
    })
}

fn decode_held_rows(input: &mut Reader<'_>) -> Option<HeldRows> {
    Some(match cose_step::rows_of(input.u64()?)? {
        Rows::NotKnown => HeldRows::NotKnown,
        Rows::Free => HeldRows::None,
        Rows::Held => HeldRows::Some,
    })
}

fn decode_open_erase(input: &mut Reader<'_>) -> Option<Option<u64>> {
    let absent = input.absent()?;
    let read = if absent { None } else { input.u64() };
    cose_step::open_erase(absent, read)
}

fn encode_bucket(out: &mut Writer, bucket: &Bucket) {
    out.array(cose_step::part_fields(Part::Bucket))
        .str(&bucket.domain)
        .bytes(bucket.database.as_bytes())
        .bytes(bucket.founder.as_bytes())
        .str(&bucket.class)
        .u64(bucket.epoch.get())
        .i64(bucket.start.0)
        .i64(bucket.expires_at.0)
        .array(cose_step::part_fields(Part::RegionalKeys));
    for key in &bucket.regional_keys {
        out.array(cose_step::part_fields(Part::RegionalKey)).str(&key.region);
        encode_generation(out, key.generation);
    }
    encode_generation(out, bucket.escrow)
}

fn encode_generation(out: &mut Writer, generation: Generation) {
    out.array(cose_step::part_fields(Part::Generation))
        .bytes(generation.database.as_bytes())
        .u64(generation.number);
}

fn encode_object(out: &mut Writer, object: &Object) {
    out.array(cose_step::part_fields(Part::Object))
        .str(&object.locator)
        .bytes(&object.sha256)
        .u64(object.size.get())
        .u64(object.first)
        .u64(object.last);
}

fn decode_bucket(input: &mut Reader<'_>) -> Option<Bucket> {
    part(input, Part::Bucket)?;
    Some(Bucket {
        domain: input.str()?.to_owned(),
        database: uuid(input)?,
        founder: uuid(input)?,
        class: input.str()?.to_owned(),
        epoch: nonzero(input)?,
        start: Timestamp(input.i64()?),
        expires_at: Timestamp(input.i64()?),
        regional_keys: {
            part(input, Part::RegionalKeys)?;
            [decode_regional_key(input)?, decode_regional_key(input)?]
        },
        escrow: decode_generation(input)?,
    })
}

fn decode_regional_key(input: &mut Reader<'_>) -> Option<RegionalKey> {
    part(input, Part::RegionalKey)?;
    Some(RegionalKey {
        region: input.str()?.to_owned(),
        generation: decode_generation(input)?,
    })
}

fn decode_generation(input: &mut Reader<'_>) -> Option<Generation> {
    part(input, Part::Generation)?;
    Some(Generation {
        database: uuid(input)?,
        number: input.u64()?,
    })
}

fn decode_object(input: &mut Reader<'_>) -> Option<Object> {
    part(input, Part::Object)?;
    Some(Object {
        locator: input.str()?.to_owned(),
        sha256: fixed(input)?,
        size: nonzero(input)?,
        first: input.u64()?,
        last: input.u64()?,
    })
}

pub fn decode_mark(input: &mut Reader<'_>) -> Option<IssuerMark> {
    part(input, Part::IssuerMark)?;
    Some(IssuerMark {
        issuer: uuid(input)?,
        position: input.u64()?,
        chain: fixed(input)?,
    })
}

impl Signable for BirthBinding {
    const DOMAIN: SigningDomain = SigningDomain::DeclaredLossBirth;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        let loss = &self.fence.loss;
        out.array(cose_step::message_fields(Message::Birth))
            .array(cose_step::part_fields(Part::WriterFence))
            .array(cose_step::part_fields(Part::RegionLoss))
            .bytes(loss.operation.as_bytes())
            .str(&loss.source_cell)
            .str(&loss.replacement_cell)
            .str(&loss.partner_region)
            .bytes(&loss.manifest_digest)
            .u64(loss.expected_writer_generation.get())
            .u64(self.fence.generation.get())
            .bytes(self.source_database.as_bytes())
            .u64(self.covered_position)
            .u64(self.covered_version)
            .bytes(&self.database_certificate_digest)
            .bytes(self.replacement_database.as_bytes())
            .bytes(&self.replacement_birth_digest);
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        array(&mut input, cose_step::message_fields(Message::Birth))?;
        part(&mut input, Part::WriterFence)?;
        part(&mut input, Part::RegionLoss)?;
        let loss = RegionLoss {
            operation: uuid(&mut input)?,
            source_cell: input.str()?.to_owned(),
            replacement_cell: input.str()?.to_owned(),
            partner_region: input.str()?.to_owned(),
            manifest_digest: fixed(&mut input)?,
            expected_writer_generation: nonzero(&mut input)?,
        };
        let birth = Self {
            fence: WriterFence {
                loss,
                generation: nonzero(&mut input)?,
            },
            source_database: uuid(&mut input)?,
            covered_position: input.u64()?,
            covered_version: input.u64()?,
            database_certificate_digest: fixed(&mut input)?,
            replacement_database: uuid(&mut input)?,
            replacement_birth_digest: fixed(&mut input)?,
        };
        input.finished().then_some(birth)
    }
}

pub fn array(input: &mut Reader<'_>, fields: u64) -> Option<()> {
    cose_step::has_fields(input.array()?, fields).then_some(())
}

fn part(input: &mut Reader<'_>, part: Part) -> Option<()> {
    array(input, cose_step::part_fields(part))
}

pub fn list<T>(input: &mut Reader<'_>, read: fn(&mut Reader<'_>) -> Option<T>) -> Option<Vec<T>> {
    let count = input.array()?;
    let mut list = Vec::new();
    while cose_step::awaits_item(list.len(), count) {
        list.push(read(input)?);
    }
    Some(list)
}

/// The id of a database, an issuer or a loss. The nil one names none, and no certificate, image or birth is written with it.
pub fn uuid(input: &mut Reader<'_>) -> Option<Uuid> {
    let id: [u8; 16] = fixed(input)?;
    cose_step::is_named(&id).then(|| Uuid::from_bytes(id))
}

pub fn nonzero(input: &mut Reader<'_>) -> Option<NonZeroU64> {
    NonZeroU64::new(input.u64()?)
}

pub fn fixed<const N: usize>(input: &mut Reader<'_>) -> Option<[u8; N]> {
    let bytes = input.bytes()?;
    if cose_step::fills(bytes.len(), N) { bytes.try_into().ok() } else { None }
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
                generation: NonZeroU64::MIN,
            },
            source_database: Uuid::from_u128(source), covered_position: 7, covered_version: 7,
            database_certificate_digest: [1; 32], replacement_database: Uuid::from_u128(replacement), replacement_birth_digest: [2; 32],
        }.encode_cbor();
        assert!(BirthBinding::decode_cbor(&birth([1, 2, 3])).is_some());
        for nil in [[0, 2, 3], [1, 0, 3], [1, 2, 0]] { assert!(BirthBinding::decode_cbor(&birth(nil)).is_none(), "{nil:?}"); }
    }
}
