//! Attestation of a verified recovery certificate projection for one outstanding Data read.

use std::{convert::Infallible, num::NonZeroU64};

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use rtdb_crypto::{SignatureAlgorithm, signed::{Signable, Signed, SigningDomain}};
use rtdb_keys::family_head::{HeadIdentity, recovery::{CertificateReadReport, VerifiedCertificateRead}};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::{
    coord::DatabaseId,
    error::{Anomaly, IncorrectKind, Kind, Result},
};
use rtdb_domain::{
    names::{CellName, PoolName},
};
use sha2::{Digest, Sha256};

use crate::data::v1 as proto;

/// Trusted route and request coordinates for the outstanding read.
#[derive(Clone, Copy)]
pub struct ReadContext<'a> {
    pub cell: &'a CellName,
    pub pool: &'a PoolName,
    pub route_generation: NonZeroU64,
    pub challenge: [u8; 32],
    pub database: DatabaseId,
    pub writer_epoch: NonZeroU64,
}

/// Project the checked certificate and sign it with the serving pool's current signer.
pub fn seal(opened: &VerifiedCertificateRead, context: ReadContext<'_>, signer: &PoolSigner) -> Result<proto::RecoveryCertificateRead> {
    let mut read = proto::RecoveryCertificateRead {
        sealed_certificate: Bytes::copy_from_slice(opened.certificate()),
        certified_head: Some(encode_certified_head(&opened.report())),
        checked_family_head: Some(encode_family_head(opened.checked_head())),
        witnessed_now_micros: opened.witnessed_now().0,
        route_generation: context.route_generation.get(),
        seal: Bytes::new(),
    };
    seal_projection(&mut read, context, signer)?;
    Ok(read)
}

/// Project the authenticated database and bucket coordinates shared by both recovery reads.
pub fn encode_certified_head(opened: &CertificateReadReport) -> proto::RecoveryCertifiedHead {
    let bucket = &opened.bucket;
    let cut = opened.cut;
    proto::RecoveryCertifiedHead {
        cut: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&cut.basis.database_id()),
            position: cut.basis.position(),
            time_micros: Some(cut.system_time.0),
        }),
        writer_epoch: opened.writer_epoch.get(),
        storage_domain: bucket.domain.clone(),
        founder_id: Bytes::copy_from_slice(bucket.founder.as_bytes()),
        retention_class: bucket.class.clone(),
        format_epoch: bucket.epoch.get(),
        bucket_start_micros: bucket.start.0,
        bucket_end_micros: opened.bucket_end.0,
        bucket_expires_at_micros: bucket.expires_at.0,
        regional_keys: bucket.regional_keys.iter().map(|key| proto::RecoveryCertificateRegionalKey {
            region: key.region.clone(), generation: key.generation.number,
        }).collect(),
        escrow_generation: bucket.escrow.number,
        certified_family_head: Some(encode_family_head(opened.certified_head)),
        covered_log_position: opened.covered_log_position,
        bucket_time_micros: opened.bucket_time.0,
    }
}

fn seal_projection(read: &mut proto::RecoveryCertificateRead, context: ReadContext<'_>, signer: &PoolSigner) -> Result<()> {
    let statement = Statement::from_read(read, context, signer.version()).ok_or_else(invalid)?;
    read.seal = Signed::sign(&statement, signer)?.into_bytes().into();
    Ok(())
}

/// Authenticate the response against the independently selected slot and outstanding read.
/// Dispatch also requires the installation policy, current bucket eligibility and exact live generations.
pub fn verify(read: &proto::RecoveryCertificateRead, context: ReadContext<'_>, slot: &PoolSignerSlot) -> Result<()> {
    if slot.key().algorithm() != SignatureAlgorithm::Ed25519 {
        return Err(invalid());
    }
    let expected = Statement::from_read(read, context, slot.version()).ok_or_else(invalid)?;
    let signed = Signed::<Statement>::from_bytes(&read.seal)?.verify(slot.key())?;
    if signed != expected {
        return Err(invalid());
    }
    Ok(())
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid recovery certificate read attestation")
}

#[derive(Debug, Eq, PartialEq)]
struct Statement {
    activation: u64,
    cell: String,
    pool: String,
    route_generation: u64,
    challenge: [u8; 32],
    checked: HeadIdentity,
    now: i64,
    certified: Certified,
    sealed_digest: [u8; 32],
}

impl Statement {
    fn from_read(read: &proto::RecoveryCertificateRead, context: ReadContext<'_>, activation: u64) -> Option<Self> {
        let certified = Certified::from_head(read.certified_head.as_ref()?)?;
        let checked = from_family(read.checked_family_head.as_ref()?)?;
        if activation == 0 || read.sealed_certificate.is_empty() || read.route_generation != context.route_generation.get()
            || certified.database != context.database.0 || certified.writer_epoch != context.writer_epoch.get()
            || checked.revision < certified.family.revision
            || (checked.revision == certified.family.revision && checked != certified.family)
            || !(certified.bucket_time..certified.expires_at).contains(&read.witnessed_now_micros)
        {
            return None;
        }
        Some(Self {
            activation,
            cell: context.cell.as_str().into(),
            pool: context.pool.as_str().into(),
            route_generation: read.route_generation,
            challenge: context.challenge,
            checked,
            now: read.witnessed_now_micros,
            certified,
            sealed_digest: Sha256::digest(&read.sealed_certificate).into(),
        })
    }
}

impl Signable for Statement {
    const DOMAIN: SigningDomain = SigningDomain::RecoveryCertificateRead;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        encoder.array(9).and_then(|wire| {
            wire.u64(self.activation)?.str(&self.cell)?.str(&self.pool)?
                .u64(self.route_generation)?.bytes(&self.challenge)?;
            put_family(wire, self.checked)?;
            wire.i64(self.now)?;
            self.certified.encode(wire)?;
            wire.bytes(&self.sealed_digest)
        }).expect("Vec write");
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut wire = Decoder::new(bytes);
        if wire.array().ok()? != Some(9) { return None; }
        let statement = Self {
            activation: wire.u64().ok()?,
            cell: wire.str().ok()?.into(),
            pool: wire.str().ok()?.into(),
            route_generation: wire.u64().ok()?,
            challenge: wire.bytes().ok()?.try_into().ok()?,
            checked: read_family(&mut wire)?,
            now: wire.i64().ok()?,
            certified: Certified::decode(&mut wire)?,
            sealed_digest: wire.bytes().ok()?.try_into().ok()?,
        };
        (wire.position() == bytes.len()).then_some(statement)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Certified {
    database: [u8; 16],
    version: u64,
    cut_time: i64,
    bucket_time: i64,
    writer_epoch: u64,
    domain: String,
    founder: [u8; 16],
    class: String,
    format_epoch: u64,
    start: i64,
    end: i64,
    expires_at: i64,
    regional_keys: [RegionalKey; 2],
    escrow: u64,
    family: HeadIdentity,
    log_position: u64,
}

#[derive(Debug, Eq, PartialEq)]
struct RegionalKey {
    region: String,
    generation: u64,
}

impl Certified {
    fn from_head(head: &proto::RecoveryCertifiedHead) -> Option<Self> {
        let cut = head.cut.as_ref()?;
        let database = DatabaseId::from_slice(&cut.database_id)?;
        let founder = DatabaseId::from_slice(&head.founder_id)?;
        let cut_time = cut.time_micros?;
        let [first, second] = head.regional_keys.as_slice() else { return None; };
        if database == DatabaseId::default() || founder == DatabaseId::default() || head.format_epoch == 0
            || head.storage_domain.is_empty() || head.retention_class.is_empty()
            || first.region.is_empty() || first.region >= second.region
            || first.generation == 0 || second.generation == 0 || head.escrow_generation == 0
            || cut_time > head.bucket_time_micros
            || !(head.bucket_start_micros..head.bucket_end_micros).contains(&head.bucket_time_micros)
            || head.bucket_end_micros > head.bucket_expires_at_micros
        {
            return None;
        }
        Some(Self {
            database: database.0,
            version: cut.position,
            cut_time,
            bucket_time: head.bucket_time_micros,
            writer_epoch: head.writer_epoch,
            domain: head.storage_domain.clone(),
            founder: founder.0,
            class: head.retention_class.clone(),
            format_epoch: head.format_epoch,
            start: head.bucket_start_micros,
            end: head.bucket_end_micros,
            expires_at: head.bucket_expires_at_micros,
            regional_keys: [first, second].map(|key| RegionalKey { region: key.region.clone(), generation: key.generation }),
            escrow: head.escrow_generation,
            family: from_family(head.certified_family_head.as_ref()?)?,
            log_position: head.covered_log_position,
        })
    }

    fn encode(&self, wire: &mut Encoder<Vec<u8>>) -> std::result::Result<(), minicbor::encode::Error<Infallible>> {
        wire.array(14)?.array(3)?.bytes(&self.database)?.u64(self.version)?.i64(self.cut_time)?;
        wire.u64(self.writer_epoch)?.str(&self.domain)?.bytes(&self.founder)?.str(&self.class)?.u64(self.format_epoch)?;
        wire.i64(self.start)?.i64(self.end)?.i64(self.expires_at)?.array(2)?;
        for key in &self.regional_keys {
            wire.array(2)?.str(&key.region)?.u64(key.generation)?;
        }
        wire.u64(self.escrow)?;
        put_family(wire, self.family)?;
        wire.u64(self.log_position)?.i64(self.bucket_time)?;
        Ok(())
    }

    fn decode(wire: &mut Decoder<'_>) -> Option<Self> {
        if wire.array().ok()? != Some(14) || wire.array().ok()? != Some(3) { return None; }
        Some(Self {
            database: wire.bytes().ok()?.try_into().ok()?,
            version: wire.u64().ok()?,
            cut_time: wire.i64().ok()?,
            writer_epoch: wire.u64().ok()?,
            domain: wire.str().ok()?.into(),
            founder: wire.bytes().ok()?.try_into().ok()?,
            class: wire.str().ok()?.into(),
            format_epoch: wire.u64().ok()?,
            start: wire.i64().ok()?,
            end: wire.i64().ok()?,
            expires_at: wire.i64().ok()?,
            regional_keys: {
                if wire.array().ok()? != Some(2) { return None; }
                [RegionalKey::decode(wire)?, RegionalKey::decode(wire)?]
            },
            escrow: wire.u64().ok()?,
            family: read_family(wire)?,
            log_position: wire.u64().ok()?,
            bucket_time: wire.i64().ok()?,
        })
    }
}

impl RegionalKey {
    fn decode(wire: &mut Decoder<'_>) -> Option<Self> {
        if wire.array().ok()? != Some(2) { return None; }
        Some(Self { region: wire.str().ok()?.into(), generation: wire.u64().ok()? })
    }
}

fn from_family(head: &proto::RecoveryFamilyHead) -> Option<HeadIdentity> {
    Some(HeadIdentity { revision: NonZeroU64::new(head.revision)?.get(), digest: head.digest.as_ref().try_into().ok()? })
}

pub fn encode_family_head(head: HeadIdentity) -> proto::RecoveryFamilyHead {
    proto::RecoveryFamilyHead { revision: head.revision, digest: Bytes::copy_from_slice(&head.digest) }
}

fn put_family(wire: &mut Encoder<Vec<u8>>, head: HeadIdentity) -> std::result::Result<(), minicbor::encode::Error<Infallible>> {
    wire.array(2)?.u64(head.revision)?.bytes(&head.digest)?;
    Ok(())
}

fn read_family(wire: &mut Decoder<'_>) -> Option<HeadIdentity> {
    if wire.array().ok()? != Some(2) { return None; }
    Some(HeadIdentity { revision: wire.u64().ok()?, digest: wire.bytes().ok()?.try_into().ok()? })
}

#[cfg(test)]
mod tests;
