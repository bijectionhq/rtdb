//! The certified cut and the certificate that `rtdb.admin.v1.RegionAdmin.FailoverRegion` answers.
use std::num::NonZeroU64;

use rtdb_crypto::PublicKey;
use rtdb_recovery_proof::{
    cell::{ReaderGrant, RegionLoss, WriterFence}, verified::VerifiedCoverage,
    failover::{FailedOver, Failover, FailoverEnd, SignedFailover, TakenOver},
};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_wire::admin::v1::{self as wire, failed_over_database::{IdSpent, Outcome, Serves}};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failover_w40_step;

/// What a lost Cell can be taken over from. Every other database that its census named is told by its id.
pub fn encode_certified_cut(coverage: &VerifiedCoverage<'_>, attestation: Vec<u8>) -> wire::CertifiedCut {
    let cut = coverage.cut();
    let manifest = cut.manifest();
    let databases: Vec<_> = super::recovery_envelope::restorable(cut).map(|database| wire::CertifiedDatabase {
        database_id: database.bucket.database.as_bytes().to_vec(),
        covered_version: database.covered_version,
        covered_micros: database.covered_time.0,
        image_ends_micros: database.bucket.expires_at.0,
    }).collect();
    let named: std::collections::BTreeSet<_> =
        manifest.databases.iter().map(|database| database.bucket.database).chain(manifest.behind.keys().copied()).collect();
    let lost_database_ids = named.iter().map(|id| id.as_bytes().to_vec())
        .filter(|id| databases.iter().all(|kept| kept.database_id != *id)).collect();
    wire::CertifiedCut {
        lost_cell: manifest.cell.clone(),
        source_region: manifest.source_region.clone(),
        partner_region: manifest.partner_region.clone(),
        manifest_digest: cut.digest().to_vec(),
        witnessed_micros: cut.witnessed_now().0,
        databases,
        lost_database_ids,
        attestation,
    }
}

/// Only the requested database and its version are consumed from the signed projection.
pub fn verify_cut(
    cut: &wire::CertifiedCut, replacement: &str, challenge: &[u8; 16], source: &[u8; 16], key: &PublicKey,
) -> Result<([u8; 32], u64)> {
    let manifest = digest(&cut.manifest_digest)?;
    let points = cut.databases.iter().map(|entry| {
        let database = entry.database_id.as_slice().try_into().map_err(|_| malformed())?;
        Ok((database, entry.covered_version))
    }).collect::<Result<Vec<([u8; 16], u64)>>>()?;
    let mut matching = points.iter().filter(|(id, _)| id == source);
    let first = matching.next().map(|point| point.1);
    let version = failover_w40_step::unique_version(first, matching.next().is_some()).ok_or_else(malformed)?;
    rtdb_recovery_proof::failover::CutObservation::new(&cut.lost_cell, replacement, challenge, &manifest, points.into_iter())
        .verify(&cut.attestation, key)?;
    Ok((manifest, version))
}

pub fn encode_failover(signed: &SignedFailover) -> wire::FailoverCertificate {
    let SignedFailover { failover: Failover { grant: ReaderGrant { fence, expires_at }, databases }, signature, control_spki } = signed;
    let WriterFence { loss, generation } = fence;
    wire::FailoverCertificate {
        operation_id: loss.operation.as_bytes().to_vec(),
        lost_cell: loss.source_cell.clone(),
        replacement_cell: loss.replacement_cell.clone(),
        partner_region: loss.partner_region.clone(),
        manifest_digest: loss.manifest_digest.to_vec(),
        expected_writer_generation: loss.expected_writer_generation.get(),
        writer_generation: generation.get(),
        images_readable_until_micros: expires_at.0,
        databases: databases.iter().map(encode_database).collect(),
        control_spki: control_spki.clone(),
        signature: signature.clone(),
    }
}

fn encode_database(FailedOver { source, replacement, end }: &FailedOver) -> wire::FailedOverDatabase {
    wire::FailedOverDatabase {
        lost_database_id: source.as_bytes().to_vec(),
        replacement_database_id: replacement.as_bytes().to_vec(),
        outcome: Some(match end {
            FailoverEnd::IdSpent => Outcome::IdSpent(IdSpent {}),
            FailoverEnd::Serves(taken) => Outcome::Serves(Serves {
                covered_version: taken.covered_version,
                covered_position: taken.covered_position,
                database_certificate_digest: taken.database_certificate_digest.to_vec(),
                replacement_birth_digest: taken.replacement_birth_digest.to_vec(),
                birth_signature: taken.signature.clone(),
            }),
        }),
    }
}

/// Reads a certificate, and verifies nothing. [`SignedFailover::verify`] checks who signed it.
pub fn decode_failover(certificate: &wire::FailoverCertificate) -> Result<SignedFailover> {
    let wire::FailoverCertificate {
        operation_id, lost_cell, replacement_cell, partner_region, manifest_digest, expected_writer_generation, writer_generation,
        images_readable_until_micros, databases, control_spki, signature,
    } = certificate;
    Ok(SignedFailover {
        failover: Failover {
            grant: ReaderGrant {
                fence: WriterFence {
                    loss: RegionLoss {
                        operation: id(operation_id)?,
                        source_cell: lost_cell.clone(),
                        replacement_cell: replacement_cell.clone(),
                        partner_region: partner_region.clone(),
                        manifest_digest: digest(manifest_digest)?,
                        expected_writer_generation: generation(*expected_writer_generation)?,
                    },
                    generation: generation(*writer_generation)?,
                },
                expires_at: Timestamp(*images_readable_until_micros),
            },
            databases: databases.iter().map(decode_database).collect::<Result<_>>()?,
        },
        signature: signature.clone(),
        control_spki: control_spki.clone(),
    })
}

fn decode_database(database: &wire::FailedOverDatabase) -> Result<FailedOver> {
    let wire::FailedOverDatabase { lost_database_id, replacement_database_id, outcome } = database;
    Ok(FailedOver {
        source: id(lost_database_id)?,
        replacement: id(replacement_database_id)?,
        end: match outcome.as_ref().ok_or_else(malformed)? {
            Outcome::IdSpent(IdSpent {}) => FailoverEnd::IdSpent,
            Outcome::Serves(serves) => FailoverEnd::Serves(TakenOver {
                covered_position: serves.covered_position,
                covered_version: serves.covered_version,
                database_certificate_digest: digest(&serves.database_certificate_digest)?,
                replacement_birth_digest: digest(&serves.replacement_birth_digest)?,
                signature: serves.birth_signature.clone(),
            }),
        },
    })
}

/// Admits a certificate under the key of the replacement Cell's Control. Take that key from the trust history of the Cell and
/// never from the certificate.
pub fn verify_failover_certificate(certificate: &wire::FailoverCertificate, control: &PublicKey) -> Result<SignedFailover> {
    let signed = decode_failover(certificate)?;
    signed.verify(control)?;
    Ok(signed)
}

fn id(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| failover_w40_step::is_named(id.as_u128())).ok_or_else(malformed)
}

fn digest(bytes: &[u8]) -> Result<[u8; 32]> { bytes.try_into().map_err(|_| malformed()) }

fn generation(number: u64) -> Result<NonZeroU64> { NonZeroU64::new(number).ok_or_else(malformed) }

fn malformed() -> Anomaly { rtdb_frame_evidence::certificate::Invalid::Malformed.anomaly() }

#[cfg(test)]
mod tests {
    use rtdb_crypto::Signer as _;
    use rtdb_crypto::evidence::PoolSigner;

    use super::*;

    #[test]
    fn only_a_single_source_entry_selects_a_version() {
        use failover_w40_step::unique_version;
        assert_eq!(unique_version(None, false), None);
        assert_eq!(unique_version(Some(0), false), Some(0));
        assert_eq!(unique_version(Some(11), true), None);
    }

    #[test]
    fn a_certified_cut_tells_what_an_import_accepts_and_names_every_other_database() {
        use crate::evidence::recovery_certificate::{DatabaseCut, tests::{cut, observed_of}, verify_latest_cell_cut};
        let (certificate, view) = observed_of(vec![cut(1), DatabaseCut { open_erase: Some(3), ..cut(2) }]);
        let coverage = verify_latest_cell_cut(&certificate, "source", &view).unwrap();
        let signer = PoolSigner::new(1, &[19; 32]);
        let observation = rtdb_recovery_proof::failover::CutObservation::latest(&coverage, "partner", &[1; 16]);
        let signature = rtdb_crypto::signed::Signed::sign(&observation, &signer).unwrap().into_detached().unwrap();
        let told = encode_certified_cut(&coverage, signature);
        let database = Uuid::from_u128(1).into_bytes();
        let verify = |cut, challenge| verify_cut(cut, "partner", challenge, &database, signer.public_key());
        assert_eq!(verify(&told, &[1; 16]).unwrap(), (coverage.cut().digest(), 11));
        assert!(verify(&told, &[2; 16]).is_err());
        let mut changed = told.clone();
        changed.databases[0].covered_version += 1;
        assert!(verify(&changed, &[1; 16]).is_err());
        assert_eq!(told.manifest_digest, certificate.manifest.digest().unwrap());
        assert_eq!((told.partner_region.as_str(), told.witnessed_micros), ("west", view.now.0));
        assert_eq!(told.databases, [wire::CertifiedDatabase {
            database_id: Uuid::from_u128(1).as_bytes().to_vec(), covered_version: 11, covered_micros: 18, image_ends_micros: 40,
        }]);
        assert_eq!(told.lost_database_ids, [Uuid::from_u128(2).as_bytes().to_vec()], "no import accepts the image of an open erase");
    }

    #[test]
    fn a_certificate_passes_the_wire_whole_and_opens_under_its_signer_alone() {
        let key = PoolSigner::new(1, &[19; 32]);
        let other = PoolSigner::new(1, &[20; 32]);
        let signed = Failover {
            grant: ReaderGrant {
                fence: WriterFence {
                    loss: RegionLoss {
                        operation: Uuid::from_u128(1), source_cell: "source".into(), replacement_cell: "partner".into(),
                        partner_region: "west".into(), manifest_digest: [17; 32], expected_writer_generation: NonZeroU64::MIN,
                    },
                    generation: NonZeroU64::new(2).unwrap(),
                },
                expires_at: Timestamp(900),
            },
            databases: vec![
                FailedOver { source: Uuid::from_u128(3), replacement: Uuid::from_u128(4), end: FailoverEnd::Serves(TakenOver {
                    covered_position: 7, covered_version: 5, database_certificate_digest: [1; 32], replacement_birth_digest: [2; 32],
                    signature: vec![9; 80],
                }) },
                FailedOver { source: Uuid::from_u128(5), replacement: Uuid::from_u128(6), end: FailoverEnd::IdSpent },
            ],
        }.sign(&key).unwrap();
        let certificate = encode_failover(&signed);
        assert_eq!(verify_failover_certificate(&certificate, key.public_key()).unwrap(), signed);
        assert!(verify_failover_certificate(&certificate, other.public_key()).is_err());
        let swapped = wire::FailoverCertificate { databases: certificate.databases.iter().rev().cloned().collect(), ..certificate };
        assert!(verify_failover_certificate(&swapped, key.public_key()).is_err());
    }
}
