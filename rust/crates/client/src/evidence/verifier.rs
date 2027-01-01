//! The judge of evidence that was kept. It asks nobody.
use prost::Message;
use rtdb_history::proof;
use rtdb_client_api::{CommitProof, CommitReceipt, CutRecord, VerifiedCut};
use super::FailoverRegion;
use rtdb_adapter_api::{
    v1::tables as proto,
    evidence::{
        certificate::PageRecord, cut::CutStanding,
        failover::verify_failover_certificate, floors,
    },
};
use rtdb_client_api::evidence::{ErasureCertificate, ErasureProof, ErasureStatus};
use rtdb_frame_evidence::certificate::Invalid;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Version};
use rtdb_value::error::{Anomaly, public};
use rtdb_wire::admin::v1::{self as admin, failed_over_database::Outcome as TakenOver};

use super::{TrustBundle, PoolKey, unproven};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verifier_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verifier_w45_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verifier_w49_step;
use verifier_w40_step::Takeover;

/// Judges kept evidence of one cell under what the caller believes about the cell.
///
/// It reads no clock and asks no server, so it says that a statement was made and not that it still holds.
#[derive(Clone, Debug)]
pub struct EvidenceVerifier {
    anchors: TrustBundle,
}

impl EvidenceVerifier {
    pub fn new(anchors: TrustBundle) -> Self { Self { anchors } }

    /// Checks the exact record and the writer's committed prefix independently of the serving connection.
    pub fn commit_proof(&self, database: DatabaseId, version: Version, proof: &CommitProof) -> Result<VerifiedCut, Anomaly> {
        self.verified_page(database, version, proof).map(|(verified, _)| verified)
    }

    pub(crate) fn verified_page(
        &self, database: DatabaseId, version: Version, proof: &CommitProof,
    ) -> Result<(VerifiedCut, proto::ReadPage), Anomaly> {
        let bytes = proof::open(proof::HOSTED_CUT_V1, proof.as_bytes()).ok_or_else(malformed)?;
        let page: proto::ReadPage = read(&bytes)?;
        if !verifier_w45_step::canonical(&page.encode_to_vec(), &bytes) { return Err(malformed()); }
        let verified = Self::read_cut(&self.anchors, database, &page)?;
        if !verifier_w45_step::at_version(verified.cut().basis.version().0, version.0) { return Err(malformed()); }
        if !verified.is_committed() { return Err(unproven(Invalid::Downgrade.anomaly())); }
        Ok((verified, page))
    }

    /// Online reads and kept proofs use the same frame and keeper checks.
    /// A signed idle bound cannot authenticate the recorded time of an earlier transaction.
    pub(super) fn read_cut(
        anchors: &TrustBundle, database: DatabaseId, page: &proto::ReadPage,
    ) -> Result<VerifiedCut, Anomaly> {
        let cut = super::cut(database, page.cut.as_ref().ok_or_else(malformed)?)?;
        let verifier = anchors.replies(database);
        let record = verified_record(verifier.page_record(page).map_err(unproven)?)?;
        let signed = page.signed_cut.as_ref().map(|_| verifier.read_page(page)).transpose().map_err(unproven)?;
        let committed = signed.map(|signed| signed.standing == CutStanding::Committed);
        Ok(VerifiedCut::new(cut.into(), record, super::evidence_w40_step::shows_committed(committed)))
    }

    /// Reconstructs the expected decision from the caller's submission, never from the proof.
    pub fn decision(
        &self, database: DatabaseId, owner: crate::OwnerId, submit: &rtdb_submit::submit::Submit,
        proof: &CommitProof, require_keeper_quorum: bool,
    ) -> Result<CommitReceipt, Anomaly> {
        let bytes = proof::open(proof::DECISION_V1, proof.as_bytes()).ok_or_else(malformed)?;
        let reply: rtdb_adapter_api::v1::Receipt = read(&bytes)?;
        if !verifier_w45_step::canonical(&reply.encode_to_vec(), &bytes) { return Err(malformed()); }
        super::from_database(database, &reply.database_id)?;
        let mut message = rtdb_adapter_api::typed::submit_to_wire(submit, database, "", None, None).map_err(|_| malformed())?;
        message.require_keeper_quorum = require_keeper_quorum;
        let expected = rtdb_adapter_api::evidence::request::DecisionRequest::submit(&message)?;
        let handle = super::HandleEvidence { anchors: self.anchors.clone(), owner };
        handle.decision(database, &expected, &reply)?.ok_or_else(malformed)
    }

    /// Verify a kept proof against the requested database, erasure and pool trust anchors.
    pub fn erasure_certificate(
        &self, database: DatabaseId, erasure: [u8; 16], proof: &ErasureProof,
    ) -> Result<ErasureCertificate, Anomaly> {
        let reply = read(proof.as_bytes())?;
        let (certificate, _) = self.by_a_pool(|key| {
            self.anchors.replies(database).erasure_certificate(&reply, &erasure, key.pool.as_str(), &key.signer)
        })?;
        let status = match proto::erasure_certificate::Status::try_from(certificate.status.ok_or_else(malformed)?).map_err(|_| malformed())? {
            proto::erasure_certificate::Status::Pending => ErasureStatus::Pending,
            proto::erasure_certificate::Status::Destroyed => ErasureStatus::Destroyed,
        };
        Ok(ErasureCertificate {
            erasure_id: erasure, erased_at_micros: certificate.erased_at_micros.ok_or_else(malformed)?, status, proof: proof.clone(),
        })
    }

    /// The signer of a pool stated this answer to a raise of the floor of `database`. The caller reads the answer itself.
    pub(crate) fn raised_floor(&self, database: DatabaseId, raised: &proto::RaisedFloor) -> Result<(), Anomaly> {
        self.by_a_pool(|key| {
            let seal = floors::verify_raise(raised, &database.0, &key.signer)?;
            self.in_scope(key, &seal.cell, &seal.pool)
        })
    }

    /// The signer of a pool stated this floor. The caller compares the database that the floor names.
    pub(crate) fn retained_floor(&self, retained: &proto::RetainedFloor) -> Result<(), Anomaly> {
        self.by_a_pool(|key| {
            let seal = floors::verify_retained(retained, &key.signer)?;
            self.in_scope(key, &seal.cell, &seal.pool)
        })
    }

    pub(crate) fn region_cut(
        &self, order: &FailoverRegion, cut: &admin::CertifiedCut, challenge: &[u8; 16],
    ) -> Result<([u8; 32], u64), Anomaly> {
        self.anchors.control_keys.iter().find_map(|key| {
            rtdb_adapter_api::evidence::failover::verify_cut(
                cut, self.anchors.cell.as_str(), challenge, &order.lost.0, key,
            ).ok()
        }).ok_or_else(|| unproven(Invalid::Identity.anomaly()))
    }

    fn check_takeover(&self, certificate: &admin::FailoverCertificate) -> Result<(), Anomaly> {
        // The certificate names a key itself, which proves nothing. Only the keys of the anchors count.
        let signed = self.anchors.control_keys.iter().any(|key| {
            certificate.control_spki.as_slice() == key.spki() && verify_failover_certificate(certificate, key).is_ok()
        });
        match verifier_w40_step::takeover(signed, certificate.replacement_cell == self.anchors.cell.as_str()) {
            Takeover::Unsigned => Err(unproven(Invalid::Downgrade.anomaly())),
            Takeover::Elsewhere => Err(unproven(Invalid::Identity.anomaly())),
            Takeover::Admitted => Ok(()),
        }
    }

    pub(crate) fn restored_cut(&self, order: &FailoverRegion, certificate: &admin::FailoverCertificate, observed: Version) -> Result<Cut, Anomaly> {
        self.check_takeover(certificate)?;
        let [database] = certificate.databases.as_slice() else { return Err(malformed()) };
        let loss = verifier_w49_step::same_loss(
            &certificate.operation_id, &order.loss, certificate.lost_cell.as_bytes(), order.lost_cell.as_str().as_bytes(),
        );
        if !verifier_w40_step::answers_request(
            loss,
            database.lost_database_id == order.lost.0, database.replacement_database_id == order.replacement.0,
        ) {
            return Err(unproven(Invalid::Identity.anomaly()));
        }
        replacement_cut(order, database.outcome.as_ref().ok_or_else(malformed)?, observed)
    }

    /// What holds under one of the pool keys. A seal names its pool only inside, so each key is tried.
    pub(crate) fn by_a_pool<T>(&self, judge: impl Fn(&PoolKey) -> Result<T, Anomaly>) -> Result<T, Anomaly> {
        let mut refused = Invalid::Downgrade.anomaly();
        for key in &self.anchors.pool_keys {
            match judge(key) {
                Ok(proven) => return Ok(proven),
                Err(anomaly) => refused = anomaly,
            }
        }
        Err(unproven(refused))
    }

    fn in_scope(&self, key: &PoolKey, cell: &str, pool: &str) -> Result<(), Anomaly> {
        let (cell, pool) = (cell == self.anchors.cell.as_str(), pool == key.pool.as_str());
        if verifier_w40_step::is_in_scope(cell, pool) { Ok(()) } else { Err(Invalid::Identity.anomaly()) }
    }
}

/// The cut that the replacement serves, which has to be the observed one.
fn replacement_cut(order: &FailoverRegion, outcome: &TakenOver, observed: Version) -> Result<Cut, Anomaly> {
    match outcome {
        TakenOver::Serves(serves) => {
            if !verifier_w45_step::at_version(serves.covered_version, observed.0) {
                return Err(super::malformed().with_prior_use_unknown());
            }
            Ok(Cut::new(order.replacement.0, serves.covered_version))
        }
        TakenOver::IdSpent(_) => Err(Anomaly::from_code(
            public::ID_TAKEN.code(), "The replacement identity was spent before birth. Choose a fresh identity",
        ).with_prior_use_unknown()),
    }
}

fn verified_record(record: PageRecord) -> Result<CutRecord, Anomaly> {
    match record {
        PageRecord::Empty => Ok(CutRecord::Empty),
        PageRecord::Frame { digest, signs_time: true } => Ok(CutRecord::Frame { digest }),
        PageRecord::Frame { signs_time: false, .. } => Err(unproven(Invalid::Judge.anomaly())),
        PageRecord::Birth { digest, .. } => Ok(CutRecord::Birth { digest }),
    }
}

fn malformed() -> Anomaly { unproven(Invalid::Malformed.anomaly()) }

fn read<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, Anomaly> { M::decode(bytes).map_err(|_| malformed()) }

#[cfg(test)]
mod tests {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use rtdb_adapter_api::evidence::failover;
    use rtdb_crypto::Signer as _;
    use rtdb_domain::names::{CellName, PoolName};
    use rtdb_crypto::evidence::PoolSigner;

    use super::*;

    const DATABASE: DatabaseId = DatabaseId([7; 16]);

    fn anchors(cell: &str) -> TrustBundle { bundle(cell, &[]) }

    fn bundle(cell: &str, keys: &[&[u8]]) -> TrustBundle {
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let pem = ca.self_signed(&KeyPair::generate().unwrap()).unwrap().pem();
        let mut out = rtdb_crypto::cbor::Writer::new();
        out.array(5).str(cell).bytes(pem.as_bytes()).bytes(pem.as_bytes()).array(0).array(keys.len() as u64);
        for key in keys { out.bytes(key); }
        TrustBundle::from_bytes(CellName::try_from(cell.to_owned()).unwrap(), &out.finish()).unwrap()
    }

    fn key(pool: &str, signer: &PoolSigner) -> PoolKey {
        PoolKey::told(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from(pool.to_owned()).unwrap(), signer.slot())
    }

    #[test]
    fn sdk_uses_commissioned_receipt_owners_and_requires_https() {
        use crate::{Connections, HandleEvidence};
        let cell = anchors("cell");
        assert!(Connections::connect("http://cell.example", &cell, None).is_err());
        let local = |incarnation| HandleEvidence::account(cell.clone(), "reader", &[incarnation; 16]).owner;
        assert_ne!(local(1), local(2));
        let member = HandleEvidence::member(cell, [7; 32]);
        assert_ne!(member.owner, HandleEvidence::member(anchors("other"), [7; 32]).owner);
        assert_eq!(member.owner, HandleEvidence::member(anchors("cell"), [7; 32]).owner);
    }

    #[test]
    fn a_verified_cut_requires_the_recorded_timestamp_to_be_bound() {
        let digest = [7; 32];
        assert!(verified_record(PageRecord::Frame { digest, signs_time: false }).is_err());
        assert_eq!(verified_record(PageRecord::Frame { digest, signs_time: true }).unwrap(), CutRecord::Frame { digest });
    }

    #[test]
    fn anchors_take_no_pool_key_of_another_cell() {
        assert!(anchors("other").with_pool_key(key("pool", &PoolSigner::new(1, &[7; 32]))).is_err());
    }

    #[test]
    fn a_takeover_is_signed_by_the_control_that_the_anchors_name() {
        use admin::failed_over_database::{IdSpent, Serves};
        let (control, other) = (PoolSigner::new(1, &[19; 32]), PoolSigner::new(1, &[20; 32]));
        let ended = |lost: u8, replacement: u8, outcome| admin::FailedOverDatabase {
            lost_database_id: vec![lost; 16], replacement_database_id: vec![replacement; 16], outcome: Some(outcome),
        };
        let unsigned = admin::FailoverCertificate {
            operation_id: vec![1; 16], lost_cell: "lost".into(), replacement_cell: "cell".into(), partner_region: "west".into(),
            manifest_digest: vec![2; 32], expected_writer_generation: 1, writer_generation: 2, images_readable_until_micros: 900,
            databases: vec![
                ended(3, 4, TakenOver::Serves(Serves {
                    covered_version: 5, covered_position: 7, database_certificate_digest: vec![1; 32],
                    replacement_birth_digest: vec![2; 32], birth_signature: vec![9; 80],
                })),
            ],
            ..Default::default()
        };
        let signed = failover::encode_failover(&failover::decode_failover(&unsigned).unwrap().failover.sign(&control).unwrap());
        let order = FailoverRegion {
            loss: [1; 16], lost_cell: CellName::try_from("lost".to_owned()).unwrap(),
            lost: DatabaseId([3; 16]), replacement: DatabaseId([4; 16]),
        };
        let under = |cell, signer: &PoolSigner| {
            EvidenceVerifier::new(bundle(cell, &[signer.public_key().spki()]))
        };
        let judge = under("cell", &control);
        assert_eq!(judge.restored_cut(&order, &signed, Version(5)).unwrap(), Cut::new(order.replacement.0, 5));
        assert_eq!(judge.restored_cut(&order, &signed, Version(4)), Err(crate::evidence::malformed().with_prior_use_unknown()));
        for altered in [
            admin::FailoverCertificate { signature: Vec::new(), ..signed.clone() },
            admin::FailoverCertificate { control_spki: other.spki(), ..signed.clone() },
            admin::FailoverCertificate { manifest_digest: vec![6; 32], ..signed.clone() },
        ] {
            assert!(judge.restored_cut(&order, &altered, Version(5)).is_err());
        }
        for different in [
            FailoverRegion { loss: [8; 16], ..order.clone() },
            FailoverRegion { lost_cell: CellName::try_from("other".to_owned()).unwrap(), ..order.clone() },
            FailoverRegion { lost: DATABASE, ..order.clone() },
            FailoverRegion { replacement: DATABASE, ..order.clone() },
        ] {
            assert!(judge.restored_cut(&different, &signed, Version(5)).is_err());
        }
        assert!(under("cell", &other).restored_cut(&order, &signed, Version(5)).is_err());
        assert!(under("elsewhere", &control).restored_cut(&order, &signed, Version(5)).is_err());
        assert!(EvidenceVerifier::new(anchors("cell")).restored_cut(&order, &signed, Version(5)).is_err());
        let spent = ended(3, 4, TakenOver::IdSpent(IdSpent {}));
        for databases in [vec![spent.clone()], vec![spent.clone(), spent]] {
            let other = admin::FailoverCertificate { databases, ..unsigned.clone() };
            let signed = failover::encode_failover(&failover::decode_failover(&other).unwrap().failover.sign(&control).unwrap());
            assert!(judge.restored_cut(&order, &signed, Version(5)).is_err());
        }
    }
}
