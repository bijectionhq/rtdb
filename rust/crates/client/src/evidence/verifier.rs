//! The judge of evidence that was kept. It asks nobody.
use prost::Message;
use rtdb_history::proof;
use rtdb_client_api::{CommitProof, CommitReceipt, CutRecord, VerifiedCut};
use crate::admin::{FailoverRegion, RestoredDatabase};
use rtdb_adapter_api::{
    v1::tables as proto,
    evidence::{
        certificate::PageRecord, cut::CutStanding,
        failover::verify_failover_certificate, floors, lineage::LineageEvidence,
    },
};
use rtdb_client_api::evidence::{
    Ancestry, FloorInventory, FloorStatement, Inherited, Lineage, LineageEnvelope,
    PastRestore, ErasureCertificate, ErasureProof, ErasureStatus, UndoneFloor,
    VerifiedFloorInventory, VerifiedLineage,
};
use {rtdb_frame_evidence::{certificate::Invalid, frame_header::RestoredControlFields}, rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, LossStart}};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Version};
use rtdb_value::{error::{Anomaly, public}, timestamp::Timestamp};
use rtdb_wire::admin::v1::{self as admin, failed_over_database::Outcome as TakenOver};

use super::{CellTrustAnchors, PoolKey, unproven};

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
    anchors: CellTrustAnchors,
}

impl EvidenceVerifier {
    pub fn new(anchors: CellTrustAnchors) -> Self { Self { anchors } }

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
        anchors: &CellTrustAnchors, database: DatabaseId, page: &proto::ReadPage,
    ) -> Result<VerifiedCut, Anomaly> {
        let cut = crate::answers::cut(database, page.cut.as_ref().ok_or_else(malformed)?)?;
        let verifier = anchors.replies(database);
        let record = verified_record(verifier.page_record(page).map_err(unproven)?)?;
        let signed = page.signed_cut.as_ref().map(|_| verifier.read_page(page)).transpose().map_err(unproven)?;
        let committed = signed.map(|signed| signed.standing == CutStanding::Committed);
        Ok(VerifiedCut::new(cut.into(), record, super::evidence_w40_step::shows_committed(committed)))
    }

    /// Reconstructs the expected decision from the caller's submission, never from the proof.
    pub fn decision(
        &self, database: DatabaseId, owner: crate::OwnerId, submit: &rtdb_typed_model::submit::Submit,
        proof: &CommitProof, require_keeper_quorum: bool,
    ) -> Result<CommitReceipt, Anomaly> {
        let bytes = proof::open(proof::DECISION_V1, proof.as_bytes()).ok_or_else(malformed)?;
        let reply: proto::SubmitReply = read(&bytes)?;
        if !verifier_w45_step::canonical(&reply.encode_to_vec(), &bytes) { return Err(malformed()); }
        crate::answers::from_database(database, &reply.database_id)?;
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

    /// What a restore of `database` could reach when the statement was made.
    pub fn floor_inventory(&self, database: DatabaseId, statement: &FloorStatement) -> Result<VerifiedFloorInventory, Anomaly> {
        self.floors(database, &read(statement.as_bytes())?)
    }

    pub(crate) fn floors(&self, database: DatabaseId, stated: &proto::RestorableFloors) -> Result<VerifiedFloorInventory, Anomaly> {
        self.by_a_pool(|key| {
            let seal = floors::verify(stated, &key.signer)?;
            self.in_scope(key, &seal.cell, &seal.pool)
        })?;
        let inventory = floors::admit_inventory(&database.0, stated).map_err(unproven)?;
        Ok(VerifiedFloorInventory::new(FloorInventory {
            database,
            retained: Version(inventory.own.position),
            restorable: Version(inventory.live.floor),
            undone: inventory.retired.iter().map(|undone| {
                Ok(UndoneFloor { floor: Version(undone.floor), through: Version(undone.retired_cap.ok_or_else(malformed)?) })
            }).collect::<Result<_, Anomaly>>()?,
            descendants: inventory.targets.into_iter().map(DatabaseId).collect(),
        }))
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

    /// Where `database` comes from and which restores it went through. The CAs of the cell suffice for it, without a pool key.
    pub fn lineage(&self, database: DatabaseId, envelope: &LineageEnvelope) -> Result<VerifiedLineage, Anomaly> {
        self.descent(database, &read(envelope.as_bytes())?)
    }

    pub(crate) fn descent(&self, database: DatabaseId, evidence: &LineageEvidence) -> Result<VerifiedLineage, Anomaly> {
        let shown = self.anchors.replies(database).lineage(evidence).map_err(unproven)?;
        Ok(VerifiedLineage::new(Lineage {
            database,
            ancestry: ancestry(shown.birth),
            immutable: false,
            born_at: shown.born_at,
            birth: shown.birth_digest,
            restores: shown.restores.iter().map(past_restore).collect::<Result<_, _>>()?,
            restores_known_from: evidence.floor.map(Version),
        }))
    }

    /// Checks a saved regional proof against the original order and the exact inherited cut.
    /// Control certifies the replacement birth. Only a separate read can certify a later page.
    pub fn verify_failover(&self, order: &FailoverRegion, cut: Cut, proof: &CommitProof) -> Result<(), Anomaly> {
        let bytes = proof::open(proof::REGIONAL_RESTORE_V1, proof.as_bytes()).ok_or_else(malformed)?;
        let certificate: admin::FailoverCertificate = read(&bytes)?;
        if !verifier_w45_step::canonical(&certificate.encode_to_vec(), &bytes) { return Err(malformed()); }
        if self.restored_cut(order, &certificate)? != cut { return Err(malformed()); }
        Ok(())
    }

    pub(crate) fn restored(
        &self, order: &FailoverRegion, certificate: &admin::FailoverCertificate,
    ) -> Result<RestoredDatabase, Anomaly> {
        let cut = self.restored_cut(order, certificate)?;
        let proof = CommitProof::from_bytes(proof::wrap(proof::REGIONAL_RESTORE_V1, certificate.encode_to_vec()));
        Ok(RestoredDatabase { database_id: order.replacement, cut, proof })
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

    fn restored_cut(&self, order: &FailoverRegion, certificate: &admin::FailoverCertificate) -> Result<Cut, Anomaly> {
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
        match database.outcome.as_ref().ok_or_else(malformed)? {
            TakenOver::Serves(serves) => Ok(Cut::new(order.replacement.0, serves.covered_version)),
            TakenOver::IdSpent(_) => Err(Anomaly::from_code(
                public::ID_TAKEN.code(), "The replacement identity was spent before birth. Choose a fresh identity",
            ).with_prior_use_unknown()),
        }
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

fn ancestry(birth: Birth) -> Ancestry {
    let Some(fork) = birth.forked() else { return Ancestry::Created };
    match fork.origin() {
        ForkOrigin::Branch { from } => Ancestry::Forked { from: inherited(from) },
        ForkOrigin::SucceedsLoss { lost, start } => Ancestry::Succeeds {
            lost,
            from: match start {
                LossStart::Empty => None,
                LossStart::At(from) => Some(inherited(from)),
            },
        },
    }
}

fn inherited(from: ForkPoint) -> Inherited {
    Inherited {
        database: DatabaseId(from.cut.basis.database_id()), version: from.cut.basis.version(),
        time: from.time_micros().map(Timestamp), filtered: false,
    }
}

fn past_restore(fields: &RestoredControlFields) -> Result<PastRestore, Anomaly> {
    Ok(PastRestore {
        at: fields.marker_version, through: fields.cap_position, time: fields.cap_time_micros.map(Timestamp),
        restored_at: Timestamp(fields.restore_time_micros.ok_or_else(malformed)?),
    })
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use rtdb_adapter_api::evidence::failover;
    use rtdb_crypto::Signer as _;
    use rtdb_domain::names::{CellName, PoolName};
    use rtdb_trust::capability::PoolSigner;

    use super::*;

    const DATABASE: DatabaseId = DatabaseId([7; 16]);

    fn anchors(cell: &str) -> CellTrustAnchors {
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let pem = ca.self_signed(&KeyPair::generate().unwrap()).unwrap().pem();
        CellTrustAnchors::from_pem(CellName::try_from(cell.to_owned()).unwrap(), pem.as_bytes(), pem.as_bytes()).unwrap()
    }

    fn key(pool: &str, signer: &PoolSigner) -> PoolKey {
        PoolKey::told(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from(pool.to_owned()).unwrap(), signer.slot())
    }

    fn believing(keys: impl IntoIterator<Item = PoolKey>) -> EvidenceVerifier {
        EvidenceVerifier::new(keys.into_iter().fold(anchors("cell"), |anchors, key| anchors.with_pool_key(key).unwrap()))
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
    fn floors_hold_under_the_key_of_their_pool_and_for_their_database() {
        let (former, today) = (PoolSigner::new(1, &[7; 32]), PoolSigner::new(2, &[8; 32]));
        let cut = |position| Some(proto::Cut { database_id: DATABASE.0.to_vec().into(), position: Some(position), time_micros: Some(5) });
        let mut stated = proto::RestorableFloors {
            head_version: 3, database_floor: cut(4),
            incarnations: vec![proto::IncarnationFloor {
                incarnation: Some(proto::Incarnation { opened: Some(proto::incarnation::Opened::Birth(proto::Empty {})) }),
                retired: None, floor: cut(4),
            }],
            ..Default::default()
        };
        floors::seal(&mut stated, "cell", "pool", &former).unwrap();
        let kept = FloorStatement::from_bytes(stated.encode_to_vec());

        let proven = believing([key("pool", &today), key("pool", &former)]).floor_inventory(DATABASE, &kept).unwrap();
        assert_eq!((proven.facts().retained, proven.facts().restorable), (Version(4), Version(4)));
        assert!(believing([]).floor_inventory(DATABASE, &kept).is_err());
        assert!(believing([key("pool", &today)]).floor_inventory(DATABASE, &kept).is_err());
        assert!(believing([key("other", &former)]).floor_inventory(DATABASE, &kept).is_err(), "the seal names another pool");
        assert!(believing([key("pool", &former)]).floor_inventory(DatabaseId([8; 16]), &kept).is_err());
        let edited = proto::RestorableFloors { head_version: 9, ..stated };
        assert!(believing([key("pool", &former)]).floor_inventory(DATABASE, &FloorStatement::from_bytes(edited.encode_to_vec())).is_err());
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
            EvidenceVerifier::new(anchors(cell).with_control_key(signer.public_key().spki()).unwrap())
        };
        let judge = under("cell", &control);
        let restored = judge.restored(&order, &signed).unwrap();
        assert_eq!(restored.database_id, order.replacement);
        assert_eq!(restored.cut, Cut::new(order.replacement.0, 5));
        assert!(judge.verify_failover(&order, restored.cut, &restored.proof).is_ok());
        assert!(judge.verify_failover(&order, Cut::new(order.replacement.0, 7), &restored.proof).is_err());
        assert!(judge.verify_failover(&order, Cut::new(order.lost.0, 5), &restored.proof).is_err());
        assert!(judge.commit_proof(order.replacement, Version(5), &restored.proof).is_err());
        for altered in [
            admin::FailoverCertificate { signature: Vec::new(), ..signed.clone() },
            admin::FailoverCertificate { control_spki: other.spki(), ..signed.clone() },
            admin::FailoverCertificate { manifest_digest: vec![6; 32], ..signed.clone() },
        ] {
            let altered = CommitProof::from_bytes(proof::wrap(proof::REGIONAL_RESTORE_V1, altered.encode_to_vec()));
            assert!(judge.verify_failover(&order, restored.cut, &altered).is_err());
        }
        for different in [
            FailoverRegion { loss: [8; 16], ..order.clone() },
            FailoverRegion { lost_cell: CellName::try_from("other".to_owned()).unwrap(), ..order.clone() },
            FailoverRegion { lost: DATABASE, ..order.clone() },
            FailoverRegion { replacement: DATABASE, ..order.clone() },
        ] {
            assert!(judge.verify_failover(&different, restored.cut, &restored.proof).is_err());
        }
        assert!(under("cell", &other).restored(&order, &signed).is_err());
        assert!(under("elsewhere", &control).restored(&order, &signed).is_err());
        assert!(believing([]).restored(&order, &signed).is_err());
        let spent = ended(3, 4, TakenOver::IdSpent(IdSpent {}));
        for databases in [vec![spent.clone()], vec![spent.clone(), spent]] {
            let other = admin::FailoverCertificate { databases, ..unsigned.clone() };
            let signed = failover::encode_failover(&failover::decode_failover(&other).unwrap().failover.sign(&control).unwrap());
            assert!(judge.restored(&order, &signed).is_err());
        }
    }
}
