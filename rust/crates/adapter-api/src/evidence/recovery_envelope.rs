//! The one form in which a recovery certificate leaves RTDB, and its one verifier.
//!
//! A certificate says what a loss leaves. A hosted Cell and an embedded database prove it in different ways, and a caller
//! needs neither: it keeps the envelope, passes it back unread, and learns from [`verify_recovery_certificate`] which
//! databases can be restored and where.
//!
//! The caller obtains the trust roots apart from the certificate. A root that came with the envelope proves nothing.

#[path = "recovery_envelope_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_envelope_step;

use bytes::Bytes;
use prost::Message as _;
use rtdb_frame_evidence::{certificate::{EvidenceVerifier, Invalid}, frame_header::LOCAL_CELL, writer_evidence::admit_segment};
use rtdb_recovery_proof::{cell::{CellCertificate, DatabaseCut}, verified::{VerifiedCellCut, verify_cell_cut}};
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use self::recovery_envelope_step::LogStanding;
use super::{certificate, commit, recovery_certificate};
use crate::{peer::observation::v1 as cell, v1::tables as proto};

// Embedded evidence never enters the public descriptor.
#[derive(Clone, PartialEq, prost::Message)]
struct EmbeddedEvidence {
    #[prost(message, optional, tag = "1")]
    frame: Option<proto::owner_frame::Sealed>,
    #[prost(message, optional, tag = "2")]
    commit: Option<proto::CommitProof>,
}

/// How the bytes of an envelope prove what they say. A changed encoding takes a new kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryProofKind {
    /// The manifest of a whole Cell, on the chain that a key-home quorum witnesses.
    HostedQuorum,
    /// A committed frame in the log of one embedded database.
    SingleLog,
}

/// A recovery certificate that only RTDB reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryCertificateEnvelope {
    kind: RecoveryProofKind,
    bytes: Bytes,
}

/// What the caller trusts without the certificate. Each kind of proof has its own root, so a caller that expects a quorum
/// never accepts the word of a single log.
#[derive(Clone, Copy)]
pub enum RecoveryTrustRoots<'a> {
    /// The Cell that was asked for, and a fresh view of its key home from an authenticated surviving operator connection.
    HostedQuorum { cell: &'a str, view: &'a cell::CellRecoveryView },
    /// The database that was asked for, and the authority that certifies its writer.
    SingleLog { database: Uuid, writers: &'a dyn EvidenceVerifier },
}

/// How far one database can be restored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryPoint {
    pub database: Uuid,
    pub position: u64,
    pub version: u64,
    /// `None` where the proof signs no time for this version.
    pub time: Option<Timestamp>,
}

/// What a certificate proves under the caller's trust roots. Only [`verify_recovery_certificate`] makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedRecovery {
    digest: [u8; 32],
    points: Vec<RecoveryPoint>,
}

impl VerifiedRecovery {
    /// Names what was certified: the manifest of a hosted Cell, which a declared loss names, or the frame of a single log.
    pub fn digest(&self) -> [u8; 32] { self.digest }

    /// Every database that the certificate restores. One that is absent cannot be restored from it.
    pub fn points(&self) -> &[RecoveryPoint] { &self.points }
}

impl RecoveryCertificateEnvelope {
    pub fn kind(&self) -> RecoveryProofKind { self.kind }

    pub fn hosted_quorum(certificate: &CellCertificate) -> Self {
        let bytes = recovery_certificate::encode(certificate).encode_to_vec().into();
        Self { kind: RecoveryProofKind::HostedQuorum, bytes }
    }

    pub fn single_log(frame: proto::owner_frame::Sealed, commit: Option<proto::CommitProof>) -> Self {
        let proof = EmbeddedEvidence { frame: Some(frame), commit };
        Self { kind: RecoveryProofKind::SingleLog, bytes: proof.encode_to_vec().into() }
    }

    /// The Cell certificate for RTDB's own control plane, which judges it against the live key home. Verifies nothing.
    pub fn open_hosted_quorum(&self) -> Result<CellCertificate> {
        match self.kind {
            RecoveryProofKind::HostedQuorum => {
                let wire = cell::CellRecoveryCertificate::decode(self.bytes.clone()).map_err(|_| Invalid::Malformed.anomaly())?;
                recovery_certificate::decode(&wire)
            }
            RecoveryProofKind::SingleLog => Err(Invalid::Downgrade.anomaly()),
        }
    }

    pub fn to_wire(&self) -> proto::RecoveryCertificateEnvelope {
        let kind = match self.kind {
            RecoveryProofKind::HostedQuorum => proto::RecoveryProofKind::HostedQuorum,
            RecoveryProofKind::SingleLog => proto::RecoveryProofKind::SingleLog,
        };
        proto::RecoveryCertificateEnvelope { kind: kind.into(), proof: self.bytes.clone() }
    }

    pub fn from_wire(wire: &proto::RecoveryCertificateEnvelope) -> Result<Self> {
        let kind = match proto::RecoveryProofKind::try_from(wire.kind) {
            Ok(proto::RecoveryProofKind::HostedQuorum) => RecoveryProofKind::HostedQuorum,
            Ok(proto::RecoveryProofKind::SingleLog) => RecoveryProofKind::SingleLog,
            Ok(proto::RecoveryProofKind::Unspecified) | Err(_) => return Err(Invalid::Malformed.anomaly()),
        };
        Ok(Self { kind, bytes: wire.proof.clone() })
    }
}

/// Verifies a recovery certificate of either kind against roots that the caller obtained apart from it.
///
/// A hosted certificate need not be the newest one: it must lie on the chain that the view witnesses, and each point must
/// still be restorable at the time of the view. A single log's frame must come from the certified writer of the embedded
/// database, show a version, and be committed.
pub fn verify_recovery_certificate(
    envelope: &RecoveryCertificateEnvelope, trust_roots: RecoveryTrustRoots<'_>,
) -> Result<VerifiedRecovery> {
    match (envelope.kind, trust_roots) {
        (RecoveryProofKind::HostedQuorum, RecoveryTrustRoots::HostedQuorum { cell, view }) => {
            verify_hosted_quorum(&envelope.open_hosted_quorum()?, cell, view)
        }
        (RecoveryProofKind::SingleLog, RecoveryTrustRoots::SingleLog { database, writers }) => {
            let proof = EmbeddedEvidence::decode(envelope.bytes.clone()).map_err(|_| Invalid::Malformed.anomaly())?;
            verify_single_log(&proof, database, writers)
        }
        (RecoveryProofKind::HostedQuorum, RecoveryTrustRoots::SingleLog { .. })
        | (RecoveryProofKind::SingleLog, RecoveryTrustRoots::HostedQuorum { .. }) => Err(Invalid::Downgrade.anomaly()),
    }
}

/// The cuts that an import accepts at the time of the view.
pub(super) fn restorable<'a>(cut: &VerifiedCellCut<'a>) -> impl Iterator<Item = &'a DatabaseCut> {
    cut.living().filter(|(entry, _)| recovery_envelope_step::is_restorable(entry.open_erase)).map(|(entry, _)| entry)
}

fn verify_hosted_quorum(certificate: &CellCertificate, cell: &str, view: &cell::CellRecoveryView) -> Result<VerifiedRecovery> {
    let view = recovery_certificate::decode_view(view)?;
    let cut = verify_cell_cut(certificate, cell, &view)?;
    let points = restorable(&cut).map(|entry| RecoveryPoint {
        database: entry.bucket.database,
        position: entry.covered_position,
        version: entry.covered_version,
        time: Some(entry.covered_time),
    }).collect();
    Ok(VerifiedRecovery { digest: cut.digest(), points })
}

fn verify_single_log(
    proof: &EmbeddedEvidence, database: Uuid, writers: &dyn EvidenceVerifier,
) -> Result<VerifiedRecovery> {
    let sealed = certificate::required(&proof.frame)?;
    let frame = certificate::sealed_frame(certificate::required(&sealed.sealed)?, certificate::required(&sealed.frame)?)?;
    let named = &frame.genesis.log_ref;
    admit_segment(
        LOCAL_CELL.as_bytes(), database.as_bytes(), named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(),
        Invalid::Identity.anomaly(), || frame.verify_writer(writers).map_err(Invalid::anomaly),
    )?;
    let opened = frame.open().map_err(Invalid::anomaly)?;
    // The commit is read only for a frame that shows a version.
    let committed = opened.header.witnesses_version().then(|| -> Result<bool> {
        let evidence = commit::verify_at(
            &frame.commit_verifier(writers), proof.commit.as_ref(), *database.as_bytes(), opened.version, opened.header.digest(),
        ).map_err(Invalid::anomaly)?;
        Ok(evidence.is_committed())
    }).transpose()?;
    match recovery_envelope_step::log_standing(committed) {
        LogStanding::Recoverable => {}
        LogStanding::Versionless => return Err(Invalid::SingleLog.anomaly()),
        LogStanding::Uncommitted => return Err(Invalid::Downgrade.anomaly()),
    }
    let point = RecoveryPoint { database, position: opened.at, version: opened.version, time: opened.header.system_time()? };
    Ok(VerifiedRecovery { digest: opened.header.digest(), points: vec![point] })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::recovery_certificate::{encode_view, tests::{cut, observed, observed_of}};

    fn wired(envelope: &RecoveryCertificateEnvelope) -> RecoveryCertificateEnvelope {
        let bytes = envelope.to_wire().encode_to_vec();
        RecoveryCertificateEnvelope::from_wire(&proto::RecoveryCertificateEnvelope::decode(bytes.as_slice()).unwrap()).unwrap()
    }

    #[test]
    fn a_hosted_certificate_names_its_points_under_the_view_of_its_own_cell() {
        let (certificate, view) = observed();
        let view = encode_view(&view);
        let envelope = wired(&RecoveryCertificateEnvelope::hosted_quorum(&certificate));
        assert_eq!(envelope.open_hosted_quorum().unwrap(), certificate);
        let recovered = verify_recovery_certificate(&envelope, RecoveryTrustRoots::HostedQuorum { cell: "source", view: &view }).unwrap();
        assert_eq!(recovered.digest(), certificate.manifest.digest().unwrap());
        let point = |database: u128, at| RecoveryPoint {
            database: Uuid::from_u128(database), position: at, version: at, time: Some(Timestamp(18)),
        };
        assert_eq!(recovered.points(), [point(1, 11), point(2, 12)]);
        assert!(verify_recovery_certificate(&envelope, RecoveryTrustRoots::HostedQuorum { cell: "partner", view: &view }).is_err());
    }

    #[test]
    fn a_hosted_certificate_off_the_witnessed_chain_is_refused() {
        let (mut certificate, view) = observed();
        let view = encode_view(&view);
        certificate.manifest.databases.pop();
        let forged = wired(&RecoveryCertificateEnvelope::hosted_quorum(&certificate));
        assert!(verify_recovery_certificate(&forged, RecoveryTrustRoots::HostedQuorum { cell: "source", view: &view }).is_err());
    }

    #[test]
    fn a_database_with_an_open_erase_of_whole_rows_has_no_recovery_point() {
        let (certificate, view) = observed_of(vec![cut(1), DatabaseCut { open_erase: Some(5), ..cut(2) }]);
        let view = encode_view(&view);
        let envelope = RecoveryCertificateEnvelope::hosted_quorum(&certificate);
        let recovered = verify_recovery_certificate(&envelope, RecoveryTrustRoots::HostedQuorum { cell: "source", view: &view }).unwrap();
        assert_eq!(recovered.points().iter().map(|point| point.database).collect::<Vec<_>>(), [Uuid::from_u128(1)]);
    }

    #[test]
    fn an_envelope_of_no_known_kind_is_refused() {
        let known = RecoveryCertificateEnvelope::hosted_quorum(&observed().0).to_wire();
        for kind in [0, 3] {
            assert!(RecoveryCertificateEnvelope::from_wire(&proto::RecoveryCertificateEnvelope { kind, ..known.clone() }).is_err());
        }
    }
}
