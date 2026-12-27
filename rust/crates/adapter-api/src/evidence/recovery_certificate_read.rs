//! Attestation of a verified recovery certificate projection for one outstanding Data read.

use std::num::NonZeroU64;

use bytes::Bytes;
use rtdb_crypto::cbor::{Reader, Writer};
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
use super::recovery_certificate::CertifiedDatabase;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_step;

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
            position: Some(cut.basis.position()),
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod surviving_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_certificate_read_w38_step;

/// The two kinds of admission cannot stand in for one another.
pub enum LiveWriter {}
pub enum SurvivingRegion {}

/// Coordinates of a verified admission. Only the authenticated read and
/// manifest reopening paths below can produce this witness.
pub struct RecoveryProjection<Source> {
    certified: Certified,
    witnessed: i64,
    digest: [u8; 32],
    source: std::marker::PhantomData<Source>,
}

impl<S> RecoveryProjection<S> {
    pub fn database(&self) -> [u8; 16] { self.certified.database }
    pub fn position(&self) -> u64 { self.certified.version }
    pub fn cut_time(&self) -> i64 { self.certified.cut_time }
    pub fn bucket_time(&self) -> i64 { self.certified.bucket_time }
    pub fn writer_epoch(&self) -> u64 { self.certified.writer_epoch }
    pub fn regional_keys(&self) -> impl Iterator<Item = (&str, u64)> {
        self.certified.regional_keys.iter().map(|key| (key.region.as_str(), key.generation))
    }
    pub fn window(&self) -> (i64, i64, i64) {
        (self.certified.start, self.certified.end, self.certified.expires_at)
    }
    pub fn witnessed(&self) -> i64 { self.witnessed }
    pub fn digest(&self) -> [u8; 32] { self.digest }
}

/// Authenticate the outstanding challenge before disclosing its projection.
pub fn live_coverage(
    read: &proto::RecoveryCertificateRead, context: ReadContext<'_>, slot: &PoolSignerSlot, region: &str,
) -> Result<RecoveryProjection<LiveWriter>> {
    verify(read, context, slot)?;
    let certified = Certified::from_head(read.certified_head.as_ref().ok_or_else(invalid)?).ok_or_else(invalid)?;
    if !certified.regional_keys.iter().any(|key| key.region == region) { return Err(invalid()); }
    Ok(RecoveryProjection {
        certified, witnessed: read.witnessed_now_micros,
        digest: Sha256::digest(&read.sealed_certificate).into(), source: std::marker::PhantomData,
    })
}

/// Reopen all signed coordinates, including the logical version, physical
/// log position, ordered keys and family continuity, against this Cell cut.
pub fn surviving_coverage(
    cut: &super::recovery_certificate::VerifiedCellCut<'_>, database: uuid::Uuid,
    reply: &crate::operator::v1::SurvivingRecoveryCertificate,
) -> Result<RecoveryProjection<SurvivingRegion>> {
    let selected = cut.certified(database)?;
    let head = reply.certified_head.as_ref().ok_or_else(invalid)?;
    let digest: [u8; 32] = Sha256::digest(&reply.sealed_certificate).into();
    let same = surviving_step::same_cut(&certified_cut(&selected, &database), &reopened_cut(head, &digest)?);
    if !recovery_certificate_read_w38_step::is_reopened(reply.sealed_certificate.len(), same) { return Err(invalid()); }
    require_continuity(head, reply)?;
    let certified = Certified::from_head(head).ok_or_else(invalid)?;
    if !certificate_step::is_witnessed(selected.witnessed_now().0, certified.bucket_time, certified.expires_at) {
        return Err(invalid());
    }
    Ok(RecoveryProjection {
        certified, witnessed: selected.witnessed_now().0, digest, source: std::marker::PhantomData,
    })
}

/// What the manifest of the lost Cell certified for `database`.
fn certified_cut<'a>(selected: &CertifiedDatabase<'a>, database: &'a uuid::Uuid) -> surviving_step::CertifiedCut<'a> {
    let expected = selected.cut();
    let bucket = &expected.bucket;
    surviving_step::CertifiedCut {
        certificate: &expected.certificate_digest, database: database.as_bytes(),
        version: expected.covered_version, log_position: expected.covered_position,
        time: expected.covered_time.0, writer_epoch: expected.writer_epoch.get(),
        domain: bucket.domain.as_bytes(), founder: bucket.founder.as_bytes(), class: bucket.class.as_bytes(),
        format_epoch: bucket.epoch.get(), bucket_time: expected.bucket_time.0, bucket_start: bucket.start.0,
        bucket_end: selected.bucket_end().0, bucket_expires: bucket.expires_at.0, escrow: bucket.escrow.number,
        keys: bucket.regional_keys.iter().map(|key| (key.region.as_bytes(), key.generation.number)).collect(),
    }
}

/// What the surviving region reopened, where `digest` is that of the certificate it sent.
fn reopened_cut<'a>(head: &'a proto::RecoveryCertifiedHead, digest: &'a [u8; 32]) -> Result<surviving_step::CertifiedCut<'a>> {
    let logical = head.cut.as_ref().ok_or_else(invalid)?;
    Ok(surviving_step::CertifiedCut {
        certificate: digest, database: logical.database_id.as_ref(),
        version: logical.position.ok_or_else(invalid)?, log_position: head.covered_log_position,
        time: logical.time_micros.ok_or_else(invalid)?, writer_epoch: head.writer_epoch,
        domain: head.storage_domain.as_bytes(), founder: head.founder_id.as_ref(), class: head.retention_class.as_bytes(),
        format_epoch: head.format_epoch, bucket_time: head.bucket_time_micros, bucket_start: head.bucket_start_micros,
        bucket_end: head.bucket_end_micros, bucket_expires: head.bucket_expires_at_micros, escrow: head.escrow_generation,
        keys: head.regional_keys.iter().map(|key| (key.region.as_bytes(), key.generation)).collect(),
    })
}

/// Refuses a reply whose checked family head does not continue the certified one.
fn require_continuity(head: &proto::RecoveryCertifiedHead, reply: &crate::operator::v1::SurvivingRecoveryCertificate) -> Result<()> {
    let certified = head.certified_family_head.as_ref().ok_or_else(invalid)?;
    let checked = reply.checked_family_head.as_ref().ok_or_else(invalid)?;
    let whole = recovery_certificate_read_w38_step::are_digests(certified.digest.len(), checked.digest.len());
    let earlier = surviving_step::FamilyHead { revision: certified.revision, digest: certified.digest.as_ref() };
    let later = surviving_step::FamilyHead { revision: checked.revision, digest: checked.digest.as_ref() };
    if !whole || !surviving_step::family_continues(&earlier, &later) { return Err(invalid()); }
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
        let stated = certificate_step::Route {
            generation: read.route_generation, database: &certified.database, writer_epoch: certified.writer_epoch,
        };
        let asked = certificate_step::Route {
            generation: context.route_generation.get(), database: &context.database.0, writer_epoch: context.writer_epoch.get(),
        };
        let now = certificate_step::attested_time(
            (activation, read.sealed_certificate.len()), stated, asked,
            certificate_step::Family { revision: checked.revision, digest: &checked.digest },
            certificate_step::Family { revision: certified.family.revision, digest: &certified.family.digest },
            (certified.bucket_time, certified.expires_at), read.witnessed_now_micros,
        )?;
        Some(Self {
            activation,
            cell: context.cell.as_str().into(),
            pool: context.pool.as_str().into(),
            route_generation: read.route_generation,
            challenge: context.challenge,
            checked,
            now,
            certified,
            sealed_digest: Sha256::digest(&read.sealed_certificate).into(),
        })
    }
}

impl Signable for Statement {
    const DOMAIN: SigningDomain = SigningDomain::RecoveryCertificateRead;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|wire| {
            wire.array(9).u64(self.activation).str(&self.cell).str(&self.pool)
                .u64(self.route_generation).bytes(&self.challenge);
            put_family(wire, self.checked);
            wire.i64(self.now);
            self.certified.encode(wire);
            wire.bytes(&self.sealed_digest)
        })
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut wire = Reader::new(bytes);
        expect_items(&mut wire, 9)?;
        let statement = Self {
            activation: wire.u64()?,
            cell: wire.str()?.into(),
            pool: wire.str()?.into(),
            route_generation: wire.u64()?,
            challenge: wire.bytes()?.try_into().ok()?,
            checked: read_family(&mut wire)?,
            now: wire.i64()?,
            certified: Certified::decode(&mut wire)?,
            sealed_digest: wire.bytes()?.try_into().ok()?,
        };
        wire.finished().then_some(statement)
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
        let cut = head.cut.as_ref()?.told().ok()?;
        let database = DatabaseId(cut.database);
        let founder = DatabaseId::from_slice(&head.founder_id)?;
        let cut_time = cut.time_micros?;
        let [first, second] = head.regional_keys.as_slice() else { return None; };
        if !certificate_step::names_parties(database == DatabaseId::default(), founder == DatabaseId::default())
            || !is_sound(head, first, second, cut_time)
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

    fn encode(&self, wire: &mut Writer) {
        wire.array(14).array(3).bytes(&self.database).u64(self.version).i64(self.cut_time);
        wire.u64(self.writer_epoch).str(&self.domain).bytes(&self.founder).str(&self.class).u64(self.format_epoch);
        wire.i64(self.start).i64(self.end).i64(self.expires_at).array(2);
        for key in &self.regional_keys {
            wire.array(2).str(&key.region).u64(key.generation);
        }
        wire.u64(self.escrow);
        put_family(wire, self.family);
        wire.u64(self.log_position).i64(self.bucket_time);
    }

    fn decode(wire: &mut Reader<'_>) -> Option<Self> {
        expect_items(wire, 14)?;
        expect_items(wire, 3)?;
        Some(Self {
            database: wire.bytes()?.try_into().ok()?,
            version: wire.u64()?,
            cut_time: wire.i64()?,
            writer_epoch: wire.u64()?,
            domain: wire.str()?.into(),
            founder: wire.bytes()?.try_into().ok()?,
            class: wire.str()?.into(),
            format_epoch: wire.u64()?,
            start: wire.i64()?,
            end: wire.i64()?,
            expires_at: wire.i64()?,
            regional_keys: {
                expect_items(wire, 2)?;
                [RegionalKey::decode(wire)?, RegionalKey::decode(wire)?]
            },
            escrow: wire.u64()?,
            family: read_family(wire)?,
            log_position: wire.u64()?,
            bucket_time: wire.i64()?,
        })
    }
}

impl RegionalKey {
    fn decode(wire: &mut Reader<'_>) -> Option<Self> {
        expect_items(wire, 2)?;
        Some(Self { region: wire.str()?.into(), generation: wire.u64()? })
    }
}

/// Whether the names, the numbers and the times of a head fit each other.
fn is_sound(
    head: &proto::RecoveryCertifiedHead, first: &proto::RecoveryCertificateRegionalKey, second: &proto::RecoveryCertificateRegionalKey,
    cut_time: i64,
) -> bool {
    certificate_step::names_bucket(head.storage_domain.len(), head.retention_class.len())
        && certificate_step::regions_ascend(first.region.len(), first.region < second.region)
        && certificate_step::are_numbered(head.format_epoch, first.generation, second.generation, head.escrow_generation)
        && certificate_step::bucket_holds(
            cut_time, head.bucket_start_micros, head.bucket_time_micros, head.bucket_end_micros, head.bucket_expires_at_micros,
        )
}

/// Reads the head of a list of `wanted` items.
fn expect_items(wire: &mut Reader<'_>, wanted: u64) -> Option<()> {
    certificate_step::has_items(wire.array(), wanted).then_some(())
}

fn from_family(head: &proto::RecoveryFamilyHead) -> Option<HeadIdentity> {
    Some(HeadIdentity { revision: certificate_step::stated_revision(head.revision)?, digest: head.digest.as_ref().try_into().ok()? })
}

pub fn encode_family_head(head: HeadIdentity) -> proto::RecoveryFamilyHead {
    proto::RecoveryFamilyHead { revision: head.revision, digest: Bytes::copy_from_slice(&head.digest) }
}

fn put_family(wire: &mut Writer, head: HeadIdentity) {
    wire.array(2).u64(head.revision).bytes(&head.digest);
}

fn read_family(wire: &mut Reader<'_>) -> Option<HeadIdentity> {
    expect_items(wire, 2)?;
    Some(HeadIdentity { revision: wire.u64()?, digest: wire.bytes()?.try_into().ok()? })
}

#[cfg(test)]
mod tests;
