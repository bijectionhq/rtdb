//! The judge of evidence that was kept. It asks nobody.
use prost::Message;
use rtdb_history::proof;
use rtdb_client_api::{CommitProof, CommitReceipt, VerifiedCut};
use rtdb_adapter_api::{
    data::v1 as proto,
    evidence::{
        database_end::{self, AskedDatabase, EndStatedByPool, StatedCause}, failover::verify_failover_certificate, floors, lineage::LineageEvidence,
        purge::{self, AcceptedAssurance},
    },
    typed::purge::SettledPurge,
};
use rtdb_client_api::evidence::{
    Ancestry, DatabaseEnd, EndCause, Ending, FloorInventory, FloorStatement, Inherited, Lineage, LineageEnvelope,
    PastRestore, Purge, PurgeReceipt, Recovered, Recovery, RecoveryCertificate, RecoveryEnd, UndoneFloor, VerifiedDatabaseEnd,
    VerifiedFloorInventory, VerifiedLineage, VerifiedPurgeReceipt, VerifiedRecoveryCertificate,
};
use {rtdb_frame_evidence::{certificate::Invalid, frame_header::RestoredControlFields}, rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, LineagePolicy, LossStart}};
use rtdb_value::{coord::{DatabaseId, Version}, error::Anomaly, timestamp::Timestamp};
use rtdb_wire::admin::v1::{self as admin, failed_over_database::Outcome as TakenOver};

use super::{CellTrustAnchors, PoolKey, unproven};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verifier_w40_step;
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
        if page.encode_to_vec() != bytes { return Err(malformed()); }
        let cut = crate::answers::cut(database, page.cut.as_ref().ok_or_else(malformed)?)?;
        if cut.basis.version() != version { return Err(malformed()); }
        let verifier = self.anchors.replies(database);
        let record = super::record_of(verifier.page_record(&page).map_err(unproven)?);
        let _committed = verifier.read_page(&page).and_then(|signed| signed.committed()).map_err(unproven)?;
        Ok((VerifiedCut::new(cut, record, true), page))
    }

    /// Reconstructs the expected decision from the caller's submission, never from the proof.
    pub fn decision(
        &self, database: DatabaseId, owner: crate::OwnerId, submit: &rtdb_typed_model::submit::Submit,
        proof: &CommitProof, require_keeper_quorum: bool,
    ) -> Result<CommitReceipt, Anomaly> {
        let bytes = proof::open(proof::DECISION_V1, proof.as_bytes()).ok_or_else(malformed)?;
        let reply: proto::SubmitReply = read(&bytes)?;
        if reply.encode_to_vec() != bytes { return Err(malformed()); }
        crate::answers::from_database(database, &reply.database_id)?;
        let mut message = rtdb_adapter_api::typed::submit_to_wire(submit, database, "", None, None).map_err(|_| malformed())?;
        message.require_keeper_quorum = require_keeper_quorum;
        let expected = rtdb_adapter_api::evidence::request::DecisionRequest::submit(&message)?;
        let handle = super::HandleEvidence { anchors: self.anchors.clone(), owner };
        handle.decision(database, &expected, &reply)?.ok_or_else(malformed)
    }

    /// That `erasure`, which `database` was asked about, is carried out. A pool that kept its keys locally shows none.
    pub fn purge_receipt(&self, database: DatabaseId, erasure: [u8; 16], receipt: &PurgeReceipt) -> Result<VerifiedPurgeReceipt, Anomaly> {
        self.purged(database, erasure, &read(receipt.as_bytes())?)
    }

    pub(crate) fn purged(
        &self, database: DatabaseId, erasure: [u8; 16], reply: &proto::EraseStatusReply,
    ) -> Result<VerifiedPurgeReceipt, Anomaly> {
        let (receipt, issuer) = self.by_a_pool(|key| {
            self.anchors.replies(database).purged_erase(
                reply, &erasure, key.pool.as_str(), &key.signer, AcceptedAssurance::DistributedAttested,
            )
        })?;
        let settled = SettledPurge::from_wire(receipt).map_err(|_| malformed())?;
        Ok(VerifiedPurgeReceipt::new(Purge {
            database,
            issuer: DatabaseId(issuer),
            erasure: settled.erasure(),
            erased: settled.erased(),
            requested_at: receipt.requested_micros.map(Timestamp),
            purged_at: Timestamp(receipt.purged_micros),
            erase_by: Timestamp(receipt.deadline_micros),
            databases: receipt.databases.iter().map(|id| DatabaseId::from_slice(id).ok_or_else(malformed)).collect::<Result<_, _>>()?,
            held: receipt.held.ok_or_else(malformed)?,
            regions_stated_destroyed: settled.lost_regions().iter().map(|lost| lost.region.clone()).collect(),
            retired_floor: settled.retired().map(|retired| Version(retired.floor)),
            digest: purge::receipt_digest(receipt),
        }))
    }

    /// How `database` ended. `birth_key` is the feed key of its birth, where its creator named one: an id can be born twice.
    ///
    /// The statement can answer the request of somebody else, and be old.
    pub fn database_end(
        &self, database: DatabaseId, birth_key: Option<&[u8]>, statement: &DatabaseEnd,
    ) -> Result<VerifiedDatabaseEnd, Anomaly> {
        self.ended(database, birth_key, statement.as_bytes(), None)
    }

    /// `challenge` is the one of a request of this moment, which only an answer to that request carries.
    pub(crate) fn ended(
        &self, database: DatabaseId, birth_key: Option<&[u8]>, statement: &[u8], challenge: Option<[u8; 32]>,
    ) -> Result<VerifiedDatabaseEnd, Anomaly> {
        let about = AskedDatabase { database: database.uuid(), birth_key: birth_key.unwrap_or(&database.0) };
        let stated = self.by_a_pool(|key| {
            database_end::verify_kept_end_statement(statement, self.anchors.cell.as_str(), key.pool.as_str(), &key.signer, about)
        })?.stated_then;
        if !verifier_w40_step::answers_request(challenge.map(|asked| asked == stated.challenge)) {
            return Err(unproven(Anomaly::from_code(database_end::DATABASE_END_NOT_CURRENT, "The statement of the end answers another request")));
        }
        Ok(VerifiedDatabaseEnd::new(ending(database, stated)))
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
            immutable: shown.birth.lineage_policy() == LineagePolicy::Immutable,
            born_at: shown.born_at,
            birth: shown.birth_digest,
            restores: shown.restores.iter().map(past_restore).collect::<Result<_, _>>()?,
            restores_known_from: evidence.floor.map(Version),
        }))
    }

    /// Which databases the cell of the anchors took over from a lost cell. It needs a key of the cell's Control
    /// ([`CellTrustAnchors::with_control_key`]).
    pub fn recovery_certificate(&self, certificate: &RecoveryCertificate) -> Result<VerifiedRecoveryCertificate, Anomaly> {
        self.recovered(&read(certificate.as_bytes())?)
    }

    pub(crate) fn recovered(&self, certificate: &admin::FailoverCertificate) -> Result<VerifiedRecoveryCertificate, Anomaly> {
        // The certificate names a key itself, which proves nothing. Only the keys of the anchors count.
        let signed = self.anchors.control_keys.iter().any(|key| verify_failover_certificate(certificate, key).is_ok());
        match verifier_w40_step::takeover(signed, certificate.replacement_cell == self.anchors.cell.as_str()) {
            Takeover::Unsigned => return Err(unproven(Invalid::Downgrade.anomaly())),
            Takeover::Elsewhere => return Err(unproven(Invalid::Identity.anomaly())),
            Takeover::Admitted => {}
        }
        Ok(VerifiedRecoveryCertificate::new(Recovery {
            loss: certificate.operation_id.as_slice().try_into().map_err(|_| malformed())?,
            lost_cell: certificate.lost_cell.clone(),
            replacement_cell: certificate.replacement_cell.clone(),
            partner_region: certificate.partner_region.clone(),
            cut: certificate.manifest_digest.as_slice().try_into().map_err(|_| malformed())?,
            images_readable_until: Timestamp(certificate.images_readable_until_micros),
            databases: certificate.databases.iter().map(taken_over).collect::<Result<_, _>>()?,
        }))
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

    /// Verifies that the erase is still owed, or that its proof was given up.
    pub(crate) fn unfinished_erase(
        &self, database: DatabaseId, erasure: [u8; 16], reply: &proto::EraseStatusReply,
    ) -> Result<(), Anomaly> {
        let replies = self.anchors.replies(database);
        self.by_a_pool(|key| match &reply.outcome {
            Some(proto::erase_status_reply::Outcome::Unproven(_)) => {
                replies.unproven_erase(reply, &erasure, key.pool.as_str(), &key.signer).map(drop)
            }
            _ => replies.pending_erase(reply, &erasure, key.pool.as_str(), &key.signer).map(drop),
        })
    }

    fn in_scope(&self, key: &PoolKey, cell: &str, pool: &str) -> Result<(), Anomaly> {
        let (cell, pool) = (cell == self.anchors.cell.as_str(), pool == key.pool.as_str());
        if verifier_w40_step::is_in_scope(cell, pool) { Ok(()) } else { Err(Invalid::Identity.anomaly()) }
    }
}

fn malformed() -> Anomaly { unproven(Invalid::Malformed.anomaly()) }

fn read<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, Anomaly> { M::decode(bytes).map_err(|_| malformed()) }

fn ending(database: DatabaseId, stated: EndStatedByPool) -> Ending {
    Ending {
        database,
        cause: end_cause(stated.cause),
        head_version: stated.head_version,
        position: stated.position,
        recorded_at: stated.recorded_at,
        observed_at: stated.observed_at,
    }
}

fn end_cause(stated: StatedCause) -> EndCause {
    match stated {
        StatedCause::Dropped { unreadable_by, dropped_at, .. } => EndCause::Dropped { unreadable_by, dropped_at },
        StatedCause::Ended => EndCause::Ended,
        StatedCause::Lost { successor, shared } => EndCause::Lost {
            successor: successor.into(), shared: shared.map(|shared| Version(shared.position)),
        },
    }
}

fn taken_over(ended: &admin::FailedOverDatabase) -> Result<Recovered, Anomaly> {
    let database = |id: &[u8]| DatabaseId::from_slice(id).ok_or_else(malformed);
    Ok(Recovered {
        lost: database(&ended.lost_database_id)?,
        replacement: database(&ended.replacement_database_id)?,
        end: match ended.outcome.as_ref().ok_or_else(malformed)? {
            TakenOver::Serves(serves) => RecoveryEnd::Serves { covered: Version(serves.covered_version) },
            TakenOver::IdSpent(_) => RecoveryEnd::IdSpent,
        },
    })
}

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
        time: from.time_micros().map(Timestamp), filtered: from.filter.is_some(),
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
    fn an_end_is_about_one_birth_and_answers_one_challenge() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let stated = EndStatedByPool {
            cell: "cell".into(), pool: "pool".into(), database: DATABASE.uuid(),
            birth_key_digest: database_end::birth_key_digest(DATABASE.uuid(), &DATABASE.0), cause: StatedCause::Ended,
            head_version: 6, position: 5, recorded_at: None, challenge: [3; 32], observed_at: Timestamp(9),
        };
        let signed = database_end::sign_database_end(stated, &signer).unwrap();
        let judge = believing([key("pool", &signer)]);
        let kept = DatabaseEnd::from_bytes(signed.clone());
        let proven = judge.database_end(DATABASE, None, &kept).unwrap();
        assert_eq!((proven.facts().cause, proven.facts().position), (EndCause::Ended, 5));
        assert!(judge.database_end(DATABASE, Some(b"another birth"), &kept).is_err());
        assert!(judge.database_end(DatabaseId([8; 16]), None, &kept).is_err());
        assert!(judge.ended(DATABASE, None, &signed, Some([3; 32])).is_ok());
        assert!(judge.ended(DATABASE, None, &signed, Some([4; 32])).is_err());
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
                ended(5, 6, TakenOver::IdSpent(IdSpent {})),
            ],
            ..Default::default()
        };
        let signed = failover::encode_failover(&failover::decode_failover(&unsigned).unwrap().failover.sign(&control).unwrap());
        let kept = RecoveryCertificate::from_bytes(signed.encode_to_vec());
        let under = |cell, signer: &PoolSigner| {
            EvidenceVerifier::new(anchors(cell).with_control_key(signer.public_key().spki()).unwrap()).recovery_certificate(&kept)
        };

        let proven = under("cell", &control).unwrap();
        assert_eq!((proven.facts().lost_cell.as_str(), proven.facts().cut), ("lost", [2; 32]));
        assert_eq!(proven.facts().databases, [
            Recovered { lost: DatabaseId([3; 16]), replacement: DatabaseId([4; 16]), end: RecoveryEnd::Serves { covered: Version(5) } },
            Recovered { lost: DatabaseId([5; 16]), replacement: DatabaseId([6; 16]), end: RecoveryEnd::IdSpent },
        ]);
        assert!(under("cell", &other).is_err());
        assert!(under("elsewhere", &control).is_err(), "another cell took over");
        assert!(believing([]).recovery_certificate(&kept).is_err(), "the key that the certificate names proves nothing");
    }
}
