//! The certificate of `rtdb.admin.v1.RegionAdmin.FailoverRegion`.
use std::num::NonZeroU64;

use rtdb_crypto::PublicKey;
use rtdb_keys::family_head::recovery::{
    cell::{ReaderGrant, RegionLoss, WriterFence},
    failover::{FailedOver, Failover, FailoverEnd, SignedFailover, TakenOver},
};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_wire::admin::v1::{self as wire, failed_over_database::{IdSpent, Outcome, Serves}};
use uuid::Uuid;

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
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil()).ok_or_else(malformed)
}

fn digest(bytes: &[u8]) -> Result<[u8; 32]> { bytes.try_into().map_err(|_| malformed()) }

fn generation(number: u64) -> Result<NonZeroU64> { NonZeroU64::new(number).ok_or_else(malformed) }

fn malformed() -> Anomaly { rtdb_history::certificate::Invalid::Malformed.anomaly() }

#[cfg(test)]
mod tests {
    use rtdb_crypto::Signer as _;
    use rtdb_trust::capability::PoolSigner;

    use super::*;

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
