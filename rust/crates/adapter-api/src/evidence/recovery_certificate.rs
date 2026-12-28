//! E2 evidence for a whole-Cell recovery cut and an installed replacement birth, as RTDB's own processes read it.
//! A caller holds the certificate as an opaque [`super::recovery_envelope::RecoveryCertificateEnvelope`].
//!
//! Obtain the key-home view independently through a fresh quorum-confirmed ReadIndex.
//! A view reconstructed from the Cell response cannot establish freshness or generation liveness.
//! A consumer projects each database's recovery certificate from [`VerifiedCellCut::certified`] alone:
//! its cut, writer epoch, regional generations, bucket start, end and expiry, witness time and certificate digest.
//! A [`wire::CoveredCut`] advertisement carries none of the bucket or witness fields and stands in for none of them.

use rtdb_value::error::public;
use std::{collections::BTreeMap, num::NonZeroU64};

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_crypto::PublicKey;
use rtdb_recovery_proof::{Bucket, ClosureLink, Generation, IssuerMark, RegionalKey, Window};
use rtdb_value::{
    error::{Anomaly, Code, IncorrectKind, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use uuid::Uuid;

use crate::{carried::{self, RegionLossForm}, admin::observation::v1 as wire};
use super::{
    observation::{Asked, Stale},
    recovery_certificate_step::{self, HeldRowsTag, StaleCause},
};

/// The head is signed as it must be, and it answers another request or is too old. The caller asks again.
pub const REGIONAL_HEAD_NOT_CURRENT: Code =
    Code::new("rtdb.adapter/regional-head-not-current", Kind::Incorrect(IncorrectKind::Invalid));

pub use rtdb_recovery_proof::HeldRows;
pub use rtdb_recovery_proof::{
    cell::{AdmittedLoss, BirthBinding, CellCertificate, CellCoverageRead, CellManifest, CellRecoveryRead, CellRecoveryView, DatabaseCut, DeclaredLossBirth, LiveBucket, ReaderGrant, RegionLoss, WriterFence, WriterGeneration},
    verified::{CertifiedDatabase, VerifiedCellCut, VerifiedCoverage, verify_cell_cut, verify_latest_cell_cut},
};

/// The head includes the exact route, register version, current cut and original singleton.
#[derive(PartialEq, Eq)]
struct RegionalHead {
    activation: u64,
    digest: [u8; 32],
}

impl Signable for RegionalHead {
    const DOMAIN: SigningDomain = SigningDomain::RegionalHead;
    const MAX_PAYLOAD_BYTES: usize = 64;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|out| out.array(2).u64(self.activation).bytes(&self.digest))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        if !recovery_certificate_step::regional_head_cbor_arity_ok(input.array()?) { return None; }
        let activation = input.u64()?;
        let digest = input.bytes()?.try_into().ok()?;
        input.finished().then_some(Self { activation, digest })
    }
}

impl RegionalHead {
    fn observed(head: &wire::HeadEvidence, activation: u64) -> Self {
        let mut unsigned = head.clone();
        unsigned.regional_seal = Bytes::new();
        Self { activation, digest: message_digest(&unsigned) }
    }
}

/// The challenge that a request carries, and the server's clock just before it observed the head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observation {
    pub challenge: [u8; 32],
    pub at: Timestamp,
}

/// Seals `head`, with the challenge and the time only for a request that carried one. A reader of an earlier version sends
/// none, and its check covers the fields it knows, so it must not receive the two.
pub fn seal_regional_head(head: &mut wire::HeadEvidence, observation: Option<Observation>, signer: &PoolSigner) -> Result<()> {
    head.challenge = observation.map(|asked| Bytes::copy_from_slice(&asked.challenge));
    head.observed_at_micros = observation.map(|asked| asked.at.0);
    let observed = RegionalHead::observed(head, signer.version());
    head.regional_seal = Signed::sign(&observed, signer)?.into_detached()?.into();
    Ok(())
}

/// Verifies that the pool signer of `slot` stated this head observation for `cell` and `pool`, in answer to `asked` and
/// within its limits of time.
pub fn verify_regional_head(
    head: &wire::HeadEvidence, cell: &str, pool: &str, slot: &PoolSignerSlot, asked: &Asked,
) -> Result<()> {
    let scope = head.scope.as_ref().ok_or_else(invalid)?;
    if !recovery_certificate_step::regional_head_scope_matches(scope.cell == cell, scope.pool == pool) {
        return Err(invalid());
    }
    let observed = RegionalHead::observed(head, slot.version());
    Signed::<RegionalHead>::attach(&observed, &head.regional_seal)?.verify(slot.key())?;
    asked.judge(head.challenge.as_deref(), head.observed_at_micros.map(Timestamp)).map_err(not_current)
}

fn stale_cause(stale: Stale) -> StaleCause {
    match stale {
        Stale::Unanswered => StaleCause::Unanswered,
        Stale::OtherChallenge => StaleCause::OtherChallenge,
        Stale::Undated => StaleCause::Undated,
        Stale::TooOld => StaleCause::TooOld,
        Stale::Ahead => StaleCause::Ahead,
    }
}

fn not_current(stale: Stale) -> Anomaly {
    let message = match recovery_certificate_step::stale_cause_ordinal(stale_cause(stale)) {
        0 => "The regional head carries no challenge, so it may be an old one",
        1 => "The regional head answers another request",
        2 => "The regional head states no time of its observation",
        3 => "The regional head was observed too long ago",
        _ => "The regional head was observed at a time too far ahead of this clock",
    };
    Anomaly::from_code(REGIONAL_HEAD_NOT_CURRENT, message)
}

pub fn decode(wire: &wire::CellRecoveryCertificate) -> Result<CellCertificate> {
    let manifest = required(&wire.manifest)?;
    Ok(CellCertificate {
        manifest: CellManifest {
            cell: manifest.source_cell.clone(),
            source_region: manifest.source_region.clone(),
            partner_region: manifest.partner_region.clone(),
            prefix: manifest.prefix.clone(),
            barrier: nonzero(manifest.barrier)?,
            census: Timestamp(manifest.census_micros),
            databases: manifest.databases.iter().map(database_cut).collect::<Result<_>>()?,
            behind: decode_behind(&manifest.behind)?,
        },
        before: mark(required(&wire.before)?)?,
        successors: wire
            .successors
            .iter()
            .map(|link| {
                Ok(ClosureLink {
                    before: mark(required(&link.before)?)?,
                    position: link.position,
                    effect: digest(&link.effect_digest)?,
                })
            })
            .collect::<Result<_>>()?,
    })
}

fn decode_behind(wire: &[wire::RecoveryBehind]) -> Result<BTreeMap<Uuid, Option<Timestamp>>> {
    let behind = wire.iter().map(|entry| Ok((uuid(&entry.database_id)?, entry.census_micros.map(Timestamp))))
        .collect::<Result<Vec<_>>>()?;
    if !behind.is_sorted_by(|(a, _), (b, _)| a < b) {
        return Err(invalid());
    }
    Ok(behind.into_iter().collect())
}

pub fn encode(certificate: &CellCertificate) -> wire::CellRecoveryCertificate {
    let manifest = &certificate.manifest;
    wire::CellRecoveryCertificate {
        manifest: Some(wire::CellRecoveryManifest {
            source_cell: manifest.cell.clone(),
            source_region: manifest.source_region.clone(),
            partner_region: manifest.partner_region.clone(),
            prefix: manifest.prefix.clone(),
            barrier: manifest.barrier.get(),
            databases: manifest.databases.iter().map(encode_database_cut).collect(),
            behind: manifest.behind.iter().map(|(database, kept)| wire::RecoveryBehind {
                database_id: bytes(database.as_bytes()),
                census_micros: kept.map(|census| census.0),
            }).collect(),
            census_micros: manifest.census.0,
        }),
        before: Some(encode_mark(&certificate.before)),
        successors: certificate
            .successors
            .iter()
            .map(|link| wire::RecoveryIssuerLink {
                before: Some(encode_mark(&link.before)),
                position: link.position,
                effect_digest: bytes(&link.effect),
            })
            .collect(),
    }
}

/// Check an advertisement against the latest independently verified whole-Cell cut. Its witness time is the server's word:
/// the independent view has its own.
pub fn verify_covered_cut(wire: &wire::CoveredCut, coverage: &VerifiedCoverage<'_>, database: Uuid) -> Result<u64> {
    let cut = coverage.cut();
    let expected = recoverable(cut, database)?;
    let stated = recovery_certificate_step::Coverage {
        manifest: wire.manifest_digest.as_ref(),
        certificate: wire.database_certificate_digest.as_ref(),
        position: wire.covered_position,
        version: wire.covered_version,
        census: wire.census_micros,
    };
    if !recovery_certificate_step::covered_cut_matches(
        stated, &cut.digest(), &expected.certificate_digest,
        expected.covered_position, expected.covered_version, census_micros(cut, database)?,
    ) {
        return Err(invalid());
    }
    Ok(expected.covered_position)
}

fn recoverable<'a>(cut: &VerifiedCellCut<'a>, database: Uuid) -> Result<&'a DatabaseCut> {
    let entry = cut.database(database)?;
    if entry.open_erase.is_some() {
        return Err(Anomaly::from_code(
            public::INCOMPLETE_HISTORY.code(), "An open erase of whole rows keeps the image of the database from being imported",
        ));
    }
    Ok(entry)
}

/// The census time of the pass that certified the cut of `database`. The cut holds whatever was committed by then.
fn census_micros(cut: &VerifiedCellCut<'_>, database: Uuid) -> Result<i64> {
    cut.manifest().census_of(database).map(|census| census.0).ok_or_else(invalid)
}

/// What a loss of the region leaves of `database`. Refused while an open erase of whole rows keeps its image from being
/// imported: the data is copied, and a loss brings none of it back.
pub fn covered_cut(coverage: &VerifiedCoverage<'_>, database: Uuid) -> Result<wire::CoveredCut> {
    let cut = coverage.cut();
    let entry = recoverable(cut, database)?;
    let manifest = cut.digest();
    let form = recovery_certificate_step::coverage_fields(
        &manifest, &entry.certificate_digest, entry.covered_position, entry.covered_version, census_micros(cut, database)?,
    );
    Ok(wire::CoveredCut {
        covered_position: form.position,
        covered_version: form.version,
        manifest_digest: bytes(form.manifest),
        database_certificate_digest: bytes(form.certificate),
        census_micros: form.census,
        witnessed_micros: cut.witnessed_now().0,
    })
}

pub fn decode_loss(wire: &wire::RegionLoss) -> Result<RegionLoss> {
    let RegionLossForm {
        operation, source_cell, replacement_cell, partner_region, manifest_digest, expected_writer_generation,
    } = carried::region_loss(wire);
    Ok(RegionLoss {
        operation: uuid(operation)?,
        source_cell: source_cell.to_owned(),
        replacement_cell: replacement_cell.to_owned(),
        partner_region: partner_region.to_owned(),
        manifest_digest: digest(manifest_digest)?,
        expected_writer_generation: nonzero(expected_writer_generation)?,
    })
}

pub fn encode_loss(loss: &RegionLoss) -> wire::RegionLoss {
    wire::RegionLoss {
        operation_id: bytes(loss.operation.as_bytes()),
        source_cell: loss.source_cell.clone(),
        replacement_cell: loss.replacement_cell.clone(),
        partner_region: loss.partner_region.clone(),
        manifest_digest: bytes(&loss.manifest_digest),
        expected_writer_generation: loss.expected_writer_generation.get(),
    }
}

pub fn decode_fence(wire: &wire::RegionLossWriterFence) -> Result<WriterFence> {
    Ok(WriterFence {
        loss: decode_loss(required(&wire.loss)?)?,
        generation: nonzero(wire.writer_generation)?,
    })
}

pub fn encode_fence(fence: &WriterFence) -> wire::RegionLossWriterFence {
    wire::RegionLossWriterFence {
        loss: Some(encode_loss(&fence.loss)),
        writer_generation: fence.generation.get(),
    }
}

pub fn decode_grant(wire: &wire::RegionLossReaderGrant) -> Result<ReaderGrant> {
    Ok(ReaderGrant {
        fence: decode_fence(required(&wire.fence)?)?,
        expires_at: moment(wire.reader_expires_at_micros)?,
    })
}

pub fn encode_grant(grant: &ReaderGrant) -> wire::RegionLossReaderGrant {
    wire::RegionLossReaderGrant {
        fence: Some(encode_fence(&grant.fence)),
        reader_expires_at_micros: grant.expires_at.0,
    }
}

/// The grant that the fence has in `view`. Its loss may have renewed the grant since the fence was read.
pub fn verify_writer_fence(
    wire: &wire::RegionLossWriterFence,
    expected: &RegionLoss,
    certificate: &CellCertificate,
    view: &CellRecoveryView,
) -> Result<ReaderGrant> {
    let fence = decode_fence(wire)?;
    if !recovery_certificate_step::writer_fence_loss_matches(fence.loss == *expected) {
        return Err(invalid());
    }
    let cut = verify_cell_cut(certificate, &expected.source_cell, view)?;
    fence.verify(&cut, view).cloned()
}

/// Decodes the declared-loss birth of a replacement database, and verifies nothing. The signature is checked by
/// `DeclaredLossBirth::verify_installation`, and its fence by [`verify_writer_fence`].
pub fn decode_birth(wire: &wire::DeclaredLossBirth) -> Result<DeclaredLossBirth> {
    Ok(DeclaredLossBirth {
        binding: BirthBinding {
            fence: decode_fence(required(&wire.fence)?)?,
            source_database: uuid(&wire.source_database_id)?,
            covered_position: wire.covered_position,
            covered_version: wire.covered_version,
            database_certificate_digest: digest(&wire.database_certificate_digest)?,
            replacement_database: uuid(&wire.replacement_database_id)?,
            replacement_birth_digest: digest(&wire.replacement_birth_digest)?,
        },
        signature: wire.signature.to_vec(),
    })
}

pub fn encode_birth(birth: &DeclaredLossBirth) -> wire::DeclaredLossBirth {
    let binding = &birth.binding;
    wire::DeclaredLossBirth {
        fence: Some(encode_fence(&binding.fence)),
        source_database_id: bytes(binding.source_database.as_bytes()),
        covered_position: binding.covered_position,
        covered_version: binding.covered_version,
        database_certificate_digest: bytes(&binding.database_certificate_digest),
        replacement_database_id: bytes(binding.replacement_database.as_bytes()),
        replacement_birth_digest: bytes(&binding.replacement_birth_digest),
        signature: bytes(&birth.signature),
    }
}

/// Verify the replacement's provenance against the selected certificate and current key-home view.
/// The replacement key and birth digest are selected independently from the authenticated replacement installation.
pub fn verify_declared_loss_birth(
    wire: &wire::DeclaredLossBirth,
    certificate: &CellCertificate,
    view: &CellRecoveryView,
    expected: BirthExpectation<'_>,
) -> Result<DeclaredLossBirth> {
    let birth = decode_birth(wire)?;
    if !recovery_certificate_step::declared_loss_birth_matches(
        birth.binding.fence.loss == *expected.loss,
        birth.binding.source_database == expected.source_database,
    ) {
        return Err(invalid());
    }
    let cut = verify_cell_cut(certificate, &expected.loss.source_cell, view)?;
    birth.verify(
        &cut,
        view,
        &expected.loss.replacement_cell,
        expected.replacement_database,
        expected.replacement_birth_digest,
        expected.replacement_signer,
    )?;
    Ok(birth)
}

pub struct BirthExpectation<'a> {
    pub loss: &'a RegionLoss,
    pub source_database: Uuid,
    pub replacement_database: Uuid,
    pub replacement_birth_digest: [u8; 32],
    pub replacement_signer: &'a PublicKey,
}

fn database_cut(wire: &wire::RecoveryDatabaseCut) -> Result<DatabaseCut> {
    Ok(DatabaseCut {
        bucket: decode_bucket(required(&wire.bucket)?)?,
        writer_epoch: nonzero(wire.writer_epoch)?,
        covered_position: wire.covered_position,
        covered_version: wire.covered_version,
        open_erase: wire.open_erase,
        held_rows: match wire::RecoveryHeldRows::try_from(wire.held_rows).map_err(|_| invalid())? {
            wire::RecoveryHeldRows::NotKnown => HeldRows::NotKnown,
            wire::RecoveryHeldRows::None => HeldRows::None,
            wire::RecoveryHeldRows::Some => HeldRows::Some,
        },
        covered_time: Timestamp(wire.covered_time_micros),
        bucket_time: Timestamp(wire.bucket_time_micros),
        certificate_locator: wire.certificate_locator.clone(),
        certificate_digest: digest(&wire.database_certificate_digest)?,
    })
}

fn decode_bucket(bucket: &wire::RecoveryBucket) -> Result<Bucket> {
    let database = uuid(&bucket.database_id)?;
    if !recovery_certificate_step::bucket_regional_key_count_ok(bucket.regional_keys.len()) {
        return Err(invalid());
    }
    let [first, second] = bucket.regional_keys.as_slice() else {
        return Err(invalid());
    };
    Ok(Bucket {
        domain: bucket.domain.clone(),
        database,
        founder: uuid(&bucket.founder_id)?,
        class: bucket.retention_class.clone(),
        epoch: nonzero(bucket.format_epoch)?,
        start: Timestamp(bucket.start_micros),
        expires_at: Timestamp(bucket.expires_at_micros),
        regional_keys: [first, second].map(|key| RegionalKey {
            region: key.region.clone(),
            generation: Generation { database, number: key.generation },
        }),
        escrow: Generation { database, number: bucket.escrow_generation },
    })
}

fn encode_database_cut(cut: &DatabaseCut) -> wire::RecoveryDatabaseCut {
    wire::RecoveryDatabaseCut {
        bucket: Some(encode_bucket(&cut.bucket)),
        writer_epoch: cut.writer_epoch.get(),
        covered_position: cut.covered_position,
        covered_version: cut.covered_version,
        open_erase: cut.open_erase,
        held_rows: {
            let tag = match cut.held_rows {
                HeldRows::NotKnown => HeldRowsTag::NotKnown,
                HeldRows::None => HeldRowsTag::None,
                HeldRows::Some => HeldRowsTag::Some,
            };
            (match recovery_certificate_step::held_rows_tag_ordinal(tag) {
                0 => wire::RecoveryHeldRows::NotKnown,
                1 => wire::RecoveryHeldRows::None,
                _ => wire::RecoveryHeldRows::Some,
            }) as i32
        },
        covered_time_micros: cut.covered_time.0,
        bucket_time_micros: cut.bucket_time.0,
        certificate_locator: cut.certificate_locator.clone(),
        database_certificate_digest: bytes(&cut.certificate_digest),
    }
}

fn encode_bucket(bucket: &Bucket) -> wire::RecoveryBucket {
    wire::RecoveryBucket {
        domain: bucket.domain.clone(),
        database_id: bytes(bucket.database.as_bytes()),
        founder_id: bytes(bucket.founder.as_bytes()),
        retention_class: bucket.class.clone(),
        format_epoch: bucket.epoch.get(),
        start_micros: bucket.start.0,
        expires_at_micros: bucket.expires_at.0,
        regional_keys: bucket
            .regional_keys
            .iter()
            .map(|key| wire::RecoveryRegionalKey { region: key.region.clone(), generation: key.generation.number })
            .collect(),
        escrow_generation: bucket.escrow.number,
    }
}

/// Decode a view carried on an independently authenticated surviving operator connection.
pub fn decode_view(wire: &wire::CellRecoveryView) -> Result<CellRecoveryView> {
    Ok(CellRecoveryView {
        cell: wire.source_cell.clone(),
        head: mark(required(&wire.head)?)?,
        now: moment(wire.witnessed_now_micros)?,
        latest: wire.latest_manifest_digest.as_ref().map(|value| digest(value)).transpose()?,
        live_buckets: wire
            .live_buckets
            .iter()
            .map(|live| {
                Ok(LiveBucket {
                    bucket: decode_bucket(required(&live.bucket)?)?,
                    window: Window {
                        width_micros: nonzero(live.width_micros)?,
                        window_micros: nonzero(live.window_micros)?,
                    },
                    restorable_floor: rtdb_storage_encoding::coord::Version(live.restorable_floor.ok_or_else(invalid)?),
                })
            })
            .collect::<Result<_>>()?,
        writer: decode_writer(required(&wire.writer)?)?,
    })
}

pub fn encode_view(view: &CellRecoveryView) -> wire::CellRecoveryView {
    wire::CellRecoveryView {
        source_cell: view.cell.clone(),
        head: Some(encode_mark(&view.head)),
        witnessed_now_micros: view.now.0,
        latest_manifest_digest: view.latest.map(|value| bytes(&value)),
        live_buckets: view
            .live_buckets
            .iter()
            .map(|live| wire::RecoveryLiveBucket {
                bucket: Some(encode_bucket(&live.bucket)),
                width_micros: live.window.width_micros.get(),
                window_micros: live.window.window_micros.get(),
                restorable_floor: Some(live.restorable_floor.0),
            })
            .collect(),
        writer: Some(encode_writer(&view.writer)),
    }
}

fn decode_writer(wire: &wire::cell_recovery_view::Writer) -> Result<WriterGeneration> {
    use wire::cell_recovery_view::Writer;
    Ok(match wire {
        Writer::ReaderGrant(grant) => WriterGeneration::Retired(decode_grant(grant)?),
        Writer::ServingWriter(serving) => WriterGeneration::Serving {
            generation: nonzero(serving.generation)?,
            admitted_loss: serving.admitted_loss.as_ref().map(|admitted| Ok::<_, Anomaly>(AdmittedLoss {
                loss: decode_loss(required(&admitted.loss)?)?,
                reader_expires_at: moment(admitted.reader_expires_at_micros)?,
            })).transpose()?,
        },
    })
}

fn encode_writer(writer: &WriterGeneration) -> wire::cell_recovery_view::Writer {
    use wire::cell_recovery_view::Writer;
    match writer {
        WriterGeneration::Retired(grant) => Writer::ReaderGrant(encode_grant(grant)),
        WriterGeneration::Serving { generation, admitted_loss } => Writer::ServingWriter(wire::RecoveryServingWriter {
            generation: generation.get(),
            admitted_loss: admitted_loss.as_ref().map(|admitted| wire::RecoveryAdmittedLoss {
                loss: Some(encode_loss(&admitted.loss)),
                reader_expires_at_micros: admitted.reader_expires_at.0,
            }),
        }),
    }
}

fn mark(wire: &wire::RecoveryIssuerMark) -> Result<IssuerMark> {
    Ok(IssuerMark { issuer: uuid(&wire.issuer_id)?, position: wire.position, chain: digest(&wire.chain_digest)? })
}

fn encode_mark(mark: &IssuerMark) -> wire::RecoveryIssuerMark {
    wire::RecoveryIssuerMark {
        issuer_id: bytes(mark.issuer.as_bytes()),
        position: mark.position,
        chain_digest: bytes(&mark.chain),
    }
}

fn required<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(invalid)
}
fn digest(bytes: &[u8]) -> Result<[u8; 32]> {
    if !recovery_certificate_step::digest_len_valid(bytes.len()) {
        return Err(invalid());
    }
    bytes.try_into().map_err(|_| invalid())
}
/// A witnessed time or an expiry, which lies after 1970. One that was left out would say that every reader is gone, or that no
/// bucket has expired.
fn moment(micros: i64) -> Result<Timestamp> {
    if recovery_certificate_step::witnessed_moment_valid(micros) { Ok(Timestamp(micros)) } else { Err(invalid()) }
}
fn nonzero(number: u64) -> Result<NonZeroU64> {
    if !recovery_certificate_step::nonzero_u64_valid(number) {
        return Err(invalid());
    }
    NonZeroU64::new(number).ok_or_else(invalid)
}
fn uuid(bytes: &[u8]) -> Result<Uuid> {
    let parsed = Uuid::from_slice(bytes).map_err(|_| invalid())?;
    if !recovery_certificate_step::uuid_bytes_valid(bytes.len(), parsed.is_nil()) {
        return Err(invalid());
    }
    Ok(parsed)
}
fn bytes(value: &[u8]) -> Bytes {
    Bytes::copy_from_slice(value)
}
fn invalid() -> Anomaly {
    rtdb_frame_evidence::certificate::Invalid::Malformed.anomaly()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use prost::Message as _;
    use rtdb_crypto::Signer;
    use rtdb_value::error::NotFoundKind;

    pub(crate) fn cut(database: u128) -> DatabaseCut {
        let id = Uuid::from_u128(database);
        DatabaseCut {
            open_erase: None,
            held_rows: HeldRows::NotKnown,
            bucket: Bucket {
                database: id,
                domain: "source".into(),
                founder: Uuid::from_u128(99),
                class: "week".into(),
                epoch: NonZeroU64::MIN,
                start: Timestamp(10),
                expires_at: Timestamp(40),
                regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
                    region: region.into(),
                    generation: Generation { database: id, number },
                }),
                escrow: Generation { database: id, number: 3 },
            },
            writer_epoch: NonZeroU64::MIN,
            covered_position: database as u64 + 10,
            covered_version: database as u64 + 10,
            covered_time: Timestamp(18),
            bucket_time: Timestamp(18),
            certificate_locator: format!("recovery/source/1/{database}/certificate"),
            certificate_digest: [database as u8; 32],
        }
    }

    pub(crate) fn observed() -> (CellCertificate, CellRecoveryView) { observed_of(vec![cut(1), cut(2)]) }

    pub(crate) fn observed_of(databases: Vec<DatabaseCut>) -> (CellCertificate, CellRecoveryView) {
        let manifest = CellManifest {
            cell: "source".into(),
            source_region: "east".into(),
            partner_region: "west".into(),
            prefix: "recovery/source/1".into(),
            barrier: NonZeroU64::MIN,
            census: Timestamp(19),
            databases,
            behind: BTreeMap::new(),
        };
        let before = IssuerMark { issuer: Uuid::from_u128(88), position: 100, chain: [5; 32] };
        let manifest_digest = manifest.digest().unwrap();
        let published = ClosureLink { before, position: 101, effect: manifest_digest }.after().unwrap();
        let successor = ClosureLink { before: published, position: 102, effect: [6; 32] };
        let live_buckets = manifest
            .databases
            .iter()
            .map(|cut| LiveBucket {
                bucket: cut.bucket.clone(),
                window: Window {
                    width_micros: NonZeroU64::new(10).unwrap(),
                    window_micros: NonZeroU64::new(30).unwrap(),
                },
                restorable_floor: rtdb_storage_encoding::coord::Version(2),
            })
            .collect();
        let view = CellRecoveryView {
            cell: manifest.cell.clone(),
            head: successor.after().unwrap(),
            now: Timestamp(22),
            latest: Some(manifest_digest),
            live_buckets,
            writer: WriterGeneration::Serving { generation: NonZeroU64::MIN, admitted_loss: None },
        };
        (CellCertificate { manifest, before, successors: vec![successor] }, view)
    }

    #[test]
    fn fenced_database_evidence_requires_the_exact_settled_loss() {
        use rtdb_recovery_proof::verified::verify_fenced_database_cut;

        let (certificate, mut view) = observed();
        let manifest = certificate.manifest.digest().unwrap();
        let database = Uuid::from_u128(1);
        assert!(verify_fenced_database_cut(&certificate, "source", manifest, database, &view).is_err());
        let fence = |generation| WriterFence {
            loss: RegionLoss {
                operation: Uuid::from_u128(3),
                source_cell: "source".into(),
                replacement_cell: "partner".into(),
                partner_region: "west".into(),
                manifest_digest: manifest,
                expected_writer_generation: NonZeroU64::MIN,
            },
            generation: NonZeroU64::new(generation).unwrap(),
        };
        let grant = |generation| ReaderGrant { fence: fence(generation), expires_at: Timestamp(25) };
        view.writer = WriterGeneration::Retired(grant(2));
        let opened = verify_fenced_database_cut(&certificate, "source", manifest, database, &view).unwrap();
        assert_eq!(opened.database().bucket.database, database);
        assert_eq!((opened.fence(), opened.grant()), (&fence(2), &grant(2)));
        assert!(verify_fenced_database_cut(&certificate, "source", [0; 32], database, &view).is_err());
        view.writer = WriterGeneration::Retired(grant(3));
        assert!(verify_fenced_database_cut(&certificate, "source", manifest, database, &view).is_err());
    }

    #[test]
    fn the_wire_view_carries_the_serving_generation_its_admitted_loss_or_the_settled_fence() {
        let (certificate, mut view) = observed();
        let loss = RegionLoss {
            operation: Uuid::from_u128(5),
            source_cell: "source".into(),
            replacement_cell: "partner".into(),
            partner_region: "west".into(),
            manifest_digest: certificate.manifest.digest().unwrap(),
            expected_writer_generation: NonZeroU64::new(7).unwrap(),
        };
        let admitted = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(30) };
        for writer in [
            WriterGeneration::Serving { generation: NonZeroU64::new(7).unwrap(), admitted_loss: None },
            WriterGeneration::Serving { generation: NonZeroU64::new(7).unwrap(), admitted_loss: Some(admitted) },
            WriterGeneration::Retired(ReaderGrant {
                fence: WriterFence { loss, generation: NonZeroU64::new(8).unwrap() }, expires_at: Timestamp(30),
            }),
        ] {
            view.writer = writer.clone();
            let reopened = wire::CellRecoveryView::decode(encode_view(&view).encode_to_vec().as_slice()).unwrap();
            assert_eq!(decode_view(&reopened).unwrap().writer, writer);
        }
        let mut silent = encode_view(&view);
        silent.writer = None;
        assert!(decode_view(&silent).is_err(), "a view must name its writer generation");
        let mut lost = encode_view(&view);
        lost.live_buckets[0].restorable_floor = None;
        assert!(decode_view(&lost).is_err(), "a bucket says from where it can be restored");
        assert!(decode_view(&wire::CellRecoveryView { witnessed_now_micros: 0, ..encode_view(&view) }).is_err());
        let mut lost = encode_view(&view);
        let Some(wire::cell_recovery_view::Writer::ReaderGrant(grant)) = &mut lost.writer else { panic!("a retired writer") };
        grant.reader_expires_at_micros = 0;
        assert!(decode_view(&lost).is_err(), "a lost expiry never says that the readers are gone");
        let mut unborn = encode_view(&view);
        unborn.writer = Some(wire::cell_recovery_view::Writer::ServingWriter(wire::RecoveryServingWriter { generation: 0, admitted_loss: None }));
        assert!(decode_view(&unborn).is_err());
    }

    #[test]
    fn a_database_with_an_open_erase_of_whole_rows_is_advertised_as_not_covered() {
        let (certificate, view) = observed_of(vec![cut(1), DatabaseCut { open_erase: Some(5), ..cut(2) }]);
        let reopened = wire::CellRecoveryCertificate::decode(encode(&certificate).encode_to_vec().as_slice()).unwrap();
        let decoded = decode(&reopened).unwrap();
        assert_eq!(decoded, certificate, "the wire form keeps the open erase");
        let cut = verify_latest_cell_cut(&decoded, "source", &view).unwrap();
        let (covered, open) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let advert = covered_cut(&cut, covered).unwrap();
        assert!(verify_covered_cut(&advert, &cut, covered).is_ok());
        assert!(matches!(covered_cut(&cut, open), Err(error) if error.has_detail(public::INCOMPLETE_HISTORY)));
        let claimed = wire::CoveredCut { covered_position: 12, covered_version: 12, ..advert };
        assert!(verify_covered_cut(&claimed, &cut, open).is_err(), "nobody can claim the coverage of a cut that no import accepts");
    }

    #[test]
    fn coverage_binds_both_digests_and_independent_coordinates_after_protobuf() {
        let (certificate, view) = observed_of(vec![DatabaseCut { covered_version: 7, ..cut(1) }]);
        let verified = verify_latest_cell_cut(&certificate, "source", &view).unwrap();
        let db = Uuid::from_u128(1);
        let encoded = covered_cut(&verified, db).unwrap().encode_to_vec();
        let advert = wire::CoveredCut::decode(encoded.as_slice()).unwrap();
        assert_eq!((advert.covered_position, advert.covered_version), (11, 7));
        assert_eq!(verify_covered_cut(&advert, &verified, db).unwrap(), 11);
        let mut changed = advert.database_certificate_digest.to_vec();
        changed[31] ^= 1;
        for other in [
            wire::CoveredCut { covered_position: 7, ..advert.clone() },
            wire::CoveredCut { covered_version: 11, ..advert.clone() },
            wire::CoveredCut { manifest_digest: advert.database_certificate_digest.clone(), ..advert.clone() },
            wire::CoveredCut { database_certificate_digest: changed.into(), ..advert.clone() },
            wire::CoveredCut { manifest_digest: advert.manifest_digest.slice(..31), ..advert.clone() },
            wire::CoveredCut { census_micros: advert.witnessed_micros, ..advert.clone() },
        ] {
            assert!(verify_covered_cut(&other, &verified, db).is_err());
        }
        let other_clock = wire::CoveredCut { witnessed_micros: i64::MAX, ..advert };
        assert_eq!(verify_covered_cut(&other_clock, &verified, db).unwrap(), 11);
    }

    #[test]
    fn wire_recovery_rejects_an_omitted_database_stale_chain_and_destroyed_or_expired_generation() {
        let (certificate, view) = observed();
        let wire = encode(&certificate);
        let reopened = wire::CellRecoveryCertificate::decode(wire.encode_to_vec().as_slice()).unwrap();
        let decoded = decode(&reopened).unwrap();
        assert_eq!(decoded, certificate);
        let mut view = decode_view(&encode_view(&view)).unwrap();
        let cut = verify_latest_cell_cut(&decoded, "source", &view).unwrap();
        let database = Uuid::from_u128(2);
        let advert = covered_cut(&cut, database).unwrap();
        assert_eq!(verify_covered_cut(&advert, &cut, database).unwrap(), 12);
        assert_eq!((advert.covered_version, advert.census_micros, advert.witnessed_micros), (12, 19, 22));
        let fresher = wire::CoveredCut { census_micros: 20, ..advert.clone() };
        assert!(verify_covered_cut(&fresher, &cut, database).is_err(), "an advert cannot claim a younger cut");
        assert!(verify_covered_cut(&advert, &cut, Uuid::from_u128(1)).is_err());
        let certified = cut.cut().certified(database).unwrap();
        assert_eq!(certified.cut(), &certificate.manifest.databases[1]);
        assert_eq!((certified.bucket_end(), certified.witnessed_now()), (Timestamp(20), Timestamp(22)));
        assert!(cut.cut().certified(Uuid::from_u128(3)).is_err());

        let mut forged = wire.clone();
        forged.manifest.as_mut().unwrap().databases.pop();
        assert!(verify_cell_cut(&decode(&forged).unwrap(), "source", &view).is_err());
        let mut torn = wire.clone();
        torn.successors.clear();
        assert!(verify_cell_cut(&decode(&torn).unwrap(), "source", &view).is_err());
        let mut other_key = wire;
        other_key.manifest.as_mut().unwrap().databases[1].bucket.as_mut().unwrap().regional_keys[1].generation += 1;
        assert!(verify_cell_cut(&decode(&other_key).unwrap(), "source", &view).is_err());

        let first = Uuid::from_u128(1);
        let refused = |view: &CellRecoveryView, kind| {
            let cut = verify_cell_cut(&decoded, "source", view).unwrap();
            assert_eq!(cut.database(database).unwrap_err().code.public_code(), kind);
            assert_eq!(cut.database(first).unwrap().covered_version, 11, "one database takes no cut from another");
        };
        view.live_buckets[1].restorable_floor = rtdb_storage_encoding::coord::Version(13);
        refused(&view, public::CUT_RETIRED.code());
        view.live_buckets[1].restorable_floor = rtdb_storage_encoding::coord::Version(12);
        view.now = Timestamp(40);
        assert!(verify_cell_cut(&decoded, "source", &view).is_err());
        view.now = Timestamp(39);
        assert!(verify_cell_cut(&decoded, "source", &view).is_ok());
        view.live_buckets.pop();
        refused(&view, Kind::NotFound(NotFoundKind::KeyExpired).code());
    }

    #[test]
    fn a_database_that_a_pass_missed_states_the_time_of_its_own_cut() {
        let (mut certificate, mut view) = observed();
        let (behind, unknown) = (Uuid::from_u128(2), Uuid::from_u128(3));
        certificate.manifest.behind = [(behind, Some(Timestamp(18))), (unknown, None)].into();
        certificate.successors.clear();
        let digest = certificate.manifest.digest().unwrap();
        view.head = ClosureLink { before: certificate.before, position: 101, effect: digest }.after().unwrap();
        view.latest = Some(digest);
        let wire = encode(&certificate);
        let decoded = decode(&wire).unwrap();
        assert_eq!(decoded, certificate);
        let cut = verify_latest_cell_cut(&decoded, "source", &view).unwrap();
        let census = |database| covered_cut(&cut, database).map(|advert| advert.census_micros);
        assert_eq!((census(Uuid::from_u128(1)).unwrap(), census(behind).unwrap()), (19, 18));
        assert!(census(unknown).unwrap_err().has_detail(public::INCOMPLETE_HISTORY));
        assert!(decoded.manifest.names(unknown), "a database without a cut is still named");

        let mut twice = wire;
        let manifest = twice.manifest.as_mut().unwrap();
        manifest.behind.push(manifest.behind[1].clone());
        assert!(decode(&twice).is_err());
        let mut claimed = certificate.manifest.clone();
        claimed.behind.insert(unknown, Some(Timestamp(18)));
        assert!(claimed.digest().is_err(), "a manifest cannot name a cut that it does not hold");
    }

    #[test]
    fn regional_head_requires_the_enrolled_pool_and_the_unmodified_observation() {
        let pool = PoolSigner::new(1, &[19; 32]);
        let other = PoolSigner::new(1, &[20; 32]);
        let mut head = wire::HeadEvidence {
            version: 3,
            scope: Some(crate::v1::tables::ServingScope { cell: "partner".into(), pool: "p".into(), ..Default::default() }),
            ..Default::default()
        };
        let asked = Asked { challenge: [5; 32], now: Timestamp(1_000), max_age_micros: 100, max_ahead_micros: 10 };
        seal_regional_head(&mut head, Some(Observation { challenge: [5; 32], at: Timestamp(950) }), &pool).unwrap();
        let verify = |head: &wire::HeadEvidence, signer: &PoolSigner| {
            verify_regional_head(head, "partner", "p", &signer.slot(), &asked)
        };
        verify(&head, &pool).unwrap();
        assert!(verify(&head, &other).is_err());
        head.version += 1;
        assert!(verify(&head, &pool).is_err());
    }

    #[test]
    fn a_regional_head_counts_only_for_its_own_request_and_within_the_limits_of_time() {
        let pool = PoolSigner::new(1, &[19; 32]);
        let sealed = |observation| {
            let mut head = wire::HeadEvidence {
                version: 3,
                scope: Some(crate::v1::tables::ServingScope { cell: "partner".into(), pool: "p".into(), ..Default::default() }),
                ..Default::default()
            };
            seal_regional_head(&mut head, observation, &pool).unwrap();
            head
        };
        let asked = Asked { challenge: [5; 32], now: Timestamp(1_000), max_age_micros: 100, max_ahead_micros: 10 };
        let verify = |head: &wire::HeadEvidence| {
            verify_regional_head(head, "partner", "p", &pool.slot(), &asked)
        };
        let answer = |challenge, at| sealed(Some(Observation { challenge, at: Timestamp(at) }));
        verify(&answer([5; 32], 950)).unwrap();
        for stale in [sealed(None), answer([6; 32], 950), answer([5; 32], 899), answer([5; 32], 1_011)] {
            assert_eq!(verify(&stale).unwrap_err().code, REGIONAL_HEAD_NOT_CURRENT);
        }
        let mut redated = answer([5; 32], 899);
        redated.observed_at_micros = Some(950);
        assert!(verify(&redated).is_err(), "the seal covers the time");
        let mut replayed = answer([6; 32], 950);
        replayed.challenge = Some(Bytes::copy_from_slice(&[5; 32]));
        assert!(verify(&replayed).is_err(), "the seal covers the challenge");
        let plain = sealed(None);
        assert_eq!((plain.challenge, plain.observed_at_micros), (None, None), "an earlier reader knows neither field");
    }

    #[test]
    fn wire_recovery_birth_authenticates_the_installed_birth_and_refuses_an_empty_marker() {
        let (certificate, mut view) = observed();
        let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
        let fence = WriterFence {
            loss: RegionLoss {
                operation: Uuid::from_u128(10),
                source_cell: "source".into(),
                replacement_cell: "replacement".into(),
                partner_region: "west".into(),
                manifest_digest: cut.digest(),
                expected_writer_generation: NonZeroU64::MIN,
            },
            generation: NonZeroU64::new(2).unwrap(),
        };
        view.writer = WriterGeneration::Retired(ReaderGrant { fence: fence.clone(), expires_at: Timestamp(35) });
        let signer = PoolSigner::new(1, &[19; 32]);
        let replacement = Uuid::from_u128(3);
        let committed_digest = [7; 32];
        let binding = BirthBinding {
            fence,
            source_database: Uuid::from_u128(2),
            covered_position: 12,
            covered_version: 12,
            database_certificate_digest: [2; 32],
            replacement_database: replacement,
            replacement_birth_digest: committed_digest,
        };
        let birth = binding.sign(&cut, &signer).unwrap();
        let wire = encode_birth(&birth);
        let verify = |wire: &wire::DeclaredLossBirth, digest| {
            verify_declared_loss_birth(
                wire,
                &certificate,
                &view,
                BirthExpectation {
                    loss: &birth.binding.fence.loss,
                    source_database: Uuid::from_u128(2),
                    replacement_database: replacement,
                    replacement_birth_digest: digest,
                    replacement_signer: signer.public_key(),
                },
            )
        };
        assert_eq!(verify(&wire, committed_digest).unwrap(), birth);
        assert!(verify(&wire, [8; 32]).is_err());
        let mut reversioned = wire.clone();
        reversioned.covered_version += 1;
        assert!(verify(&reversioned, committed_digest).is_err(), "the signed logical version is bound");
        let mut forged = wire;
        forged.covered_position += 1;
        assert!(verify(&forged, committed_digest).is_err());
        let old = wire::RestoreCutEvidence::decode([0x3a, 0].as_slice()).unwrap();
        let Some(wire::restore_cut_evidence::Proof::DeclaredLossBirth(old)) = old.proof else {
            panic!("expected birth arm");
        };
        assert!(verify(&old, committed_digest).is_err());
    }
}

use prost::Message;
use sha2::{Digest, Sha256};

fn message_digest(request: &impl Message) -> [u8; 32] {
    Sha256::digest(request.encode_to_vec()).into()
}
