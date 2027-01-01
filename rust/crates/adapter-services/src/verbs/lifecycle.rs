//! The checks of the lifecycle verbs: create, drop, fork, attach, restore, the terminal seal, bound sources and
//! suspension, and the receipts they answer with.

use rtdb_adapter_api::carried;
use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use rtdb_storage_encoding::coord::Lsn;
use prost::Message;
use rtdb_cell_registers::records::{Db, ScopeRef};
use rtdb_frame_evidence::frame_facts::FrameFacts;
use rtdb_storage_encoding::coord::{TerminalCut, Version};
use rtdb_value::error::Anomaly;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, proto, seal_evidence::{self, OpenedEvidence},
    status::{internal_status, limit_exceeded_status, status_from_anomaly},
};
use crate::protocol::fields::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

fn names_cut(asked: Option<&proto::NamedCut>, told: Option<&proto::Cut>) -> bool {
    match (asked, told) {
        (Some(asked), Some(told)) => receipt_step::cut_matches(
            asked.database_id == told.database_id, asked.position, told.position, asked.time_micros, told.time_micros,
        ),
        _ => false,
    }
}

pub(crate) fn matching_scope(answer: Option<&proto::ServingScope>, asked: Option<&proto::ScopeRef>) -> Result<(), Status> {
    let asked = asked.ok_or_else(|| internal("adapter request omitted its scope reference"))?;
    let actual = serving_scope_reply(answer, &asked.database_id)?;
    if actual != asked { return Err(internal("adapter reply names another scope reference")); }
    Ok(())
}

fn names_frame(record: &proto::read_cut_evidence::Record, opened: &OpenedEvidence) -> bool {
    seal_evidence::same_evidence_bytes(record.frame_digest.as_ref(), opened.opening.opening().header.digest().as_slice())
}

/// Whether `anchor` names the frame that a fence opened, or the genesis where it opened none.
fn is_anchored(anchor: Option<&proto::read_cut_evidence::Anchor>, opened: Option<&OpenedEvidence>) -> bool {
    use proto::read_cut_evidence::Anchor;

    let (genesis, same_frame) = match (anchor, opened) {
        (Some(Anchor::Genesis(_)), _) => (true, false),
        (Some(Anchor::Record(record)), Some(opened)) => (false, names_frame(record, opened)),
        _ => (false, false),
    };
    receipt_step::anchor_fits(opened.is_some(), genesis, same_frame)
}

/// A receipt answers the scope asked, under the retry key asked when one was, and fixes its fence cut in the scope's
/// database with an exact seal that verifies with nothing else ([`sealed_version`]).
pub(crate) fn suspension_receipt(
    receipt: &proto::SuspensionReceipt, asked: Option<&proto::ScopeRef>, retry_key: Option<&[u8]>, facts: &dyn FrameFacts,
) -> Result<Version, Status> {
    let asked = asked.ok_or_else(|| internal("adapter request omitted its scope reference"))?;
    matching_scope(receipt.scope.as_ref(), Some(asked))?;
    use receipt_step::Suspension;
    match receipt_step::suspension(retry_key.map(|key| key == receipt.retry_key.as_ref()), receipt.fence_head_version) {
        Suspension::WrongKey => return Err(internal("adapter suspend answered another scope or retry key")),
        Suspension::MissingHead => return Err(internal("adapter suspension receipt has no matching fence head version")),
        Suspension::CheckFence => {}
    }
    let database = asked.database_id.as_ref();
    let evidence = receipt.cut_evidence.as_ref().ok_or_else(|| internal("adapter suspension receipt has no cut evidence"))?;
    let fence = sealed_version(receipt.fence_cut.as_ref(), receipt.sealed.as_ref(), evidence.frame.as_ref(), database, facts)?;
    require_evidence(is_anchored(evidence.anchor.as_ref(), fence.opened.as_ref()),
        || internal("adapter suspension receipt names another frame than its fence"))?;
    Ok(fence.version)
}

/// A resumption answers the suspension of the scope asked, under the retry key asked, with a successor epoch above the
/// suspended one at a head at or after the fence cut, sealed exactly as the fence is.
pub(crate) fn resumption_receipt(
    receipt: &proto::ResumptionReceipt, asked: &proto::ResumeRequest, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let suspension = receipt.suspension.as_ref().ok_or_else(|| internal("adapter resume names no suspension"))?;
    let fence = suspension_receipt(suspension, asked.scope.as_ref(), None, facts)?;
    let scope = asked.scope.as_ref().ok_or_else(|| internal("adapter resume names no scope"))?;
    let successor = serving_scope_reply(receipt.successor.as_ref(), &scope.database_id)?;
    let expected = asked.expected_head.as_ref().ok_or_else(|| internal("adapter resume names no expected head"))?;
    let resumed = receipt.resumed_cut.as_ref();
    if !receipt_step::resumes(
        receipt.retry_key == asked.retry_key, successor.writer_epoch, scope.writer_epoch,
        resumed.and_then(|cut| cut.position), fence.0, names_cut(Some(expected), resumed),
    ) {
        return Err(internal("adapter resume answered another scope, key or cut"));
    }
    sealed_version(receipt.resumed_cut.as_ref(), receipt.sealed.as_ref(), receipt.resumed_frame.as_ref(), &scope.database_id, facts)
        .map(|_| ())
}

/// The cut of a receipt, with the frame that states its version. No batch holds a cut at zero, so it has none.
struct SealedVersion {
    version: Version,
    opened: Option<OpenedEvidence>,
}

/// The version that `cut` names in `database`. Above zero, an exact seal with its genesis inlined verifies on its own, and the
/// frame that it opens states exactly this version. The seal names log positions, so the cut is never compared with it. A
/// missing cut, seal or frame is refused, and never read as zero.
fn sealed_version(
    cut: Option<&proto::Cut>, sealed: Option<&proto::SealEvidence>, frame: Option<&proto::FrameEvidence>, database: &[u8],
    facts: &dyn FrameFacts,
) -> Result<SealedVersion, Status> {
    let unproved = || internal("adapter receipt has no exact seal and frame of its cut");
    let version = cut.and_then(|cut| cut.told().ok()).filter(|cut| cut.database.as_slice() == database)
        .map(|cut| Version(cut.position)).ok_or_else(unproved)?;
    if !receipt_step::proof_fits(version.0, sealed.is_some(), frame.is_some()) { return Err(unproved()); }
    let opened = sealed.zip(frame)
        .map(|(sealed, frame)| seal_evidence::exact_version_frame(database, version, sealed, frame, facts).map_err(|_| unproved()))
        .transpose()?;
    Ok(SealedVersion { version, opened })
}

pub(crate) fn restore_done(
    done: &proto::RestoreDone, scope: ScopeRef, to: TerminalCut,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let database = *scope.database_id.0.as_bytes();
    let predecessor = serving_scope_reply(done.predecessor.as_ref(), &database)?;
    let successor = serving_scope_reply(done.successor.as_ref(), &database)?;
    let placement = done.predecessor.as_ref().zip(done.successor.as_ref())
        .map(|(before, after)| (before.pool == after.pool, before.cell == after.cell));
    let invalid = || internal("adapter restore returned invalid scopes or cut evidence");
    let valid_scope = receipt_step::restore_scope(scope.writer_epoch, predecessor.writer_epoch, placement);
    let proof = receipt_step::restore_proof(
        predecessor.writer_epoch, successor.writer_epoch,
        done.restored.as_ref(), done.cut_evidence.as_ref(), done.marker_evidence.as_ref(),
    );
    match receipt_step::scoped_restore(valid_scope, proof) {
        receipt_step::RestoreProof::Unchanged => Ok(()),
        receipt_step::RestoreProof::Cold(marker, evidence, marker_evidence) => {
            let cut = evidence.surviving_cut.as_ref().ok_or_else(invalid)?;
            require_evidence(receipt_step::restores_cut(
                cut.database_id.as_ref() == database.as_slice(), to.position, cut.position, to.time_micros, cut.time_micros,
            ), invalid)?;
            let successor = done.successor.as_ref().ok_or_else(invalid)?;
            cold_restore_marker(marker, evidence, marker_evidence, cut, successor, &database, facts)
        }
        receipt_step::RestoreProof::Invalid => Err(invalid()),
    }
}

fn invalid_restore_evidence() -> Status {
    internal("adapter restore's marker or surviving cut evidence is invalid")
}

fn exact_restore_source(
    exact: &proto::ReadCutEvidence, frame: Option<&proto::FrameEvidence>, cut: &proto::Cut, version: Version,
    database: &[u8], source_through: Lsn, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;
    let invalid = invalid_restore_evidence;
    if !receipt_step::proof_fits(version.0, exact.sealed.is_some(), frame.is_some()) {
        return Err(invalid());
    }
    let Some(frame) = frame else { return read_provenance(cut, Some(exact), true); };
    let sealed = exact.sealed.as_ref().ok_or_else(invalid)?;
    let Some(Anchor::Record(record)) = &exact.anchor else { return Err(invalid()); };
    let opened = seal_evidence::exact_version_frame(database, version, sealed, frame, facts).map_err(|_| invalid())?;
    require_evidence(receipt_step::source_frame(names_frame(record, &opened), opened.at().0, source_through.0), invalid)
}

fn restore_source(
    evidence: &proto::RestoreCutEvidence, cut: &proto::Cut, successor: &proto::ServingScope, database: &[u8],
    facts: &dyn FrameFacts,
) -> Result<(Version, Lsn), Status> {
    use proto::restore_cut_evidence::Proof;
    let invalid = invalid_restore_evidence;
    let version = Version(cut.told().map_err(|_| invalid())?.position);
    let source_through = Lsn(evidence.source_through);
    let proof = evidence.proof.as_ref().ok_or_else(invalid)?;
    let frame = evidence.exact_frame.as_ref();
    require_evidence(receipt_step::source_shape(matches!(proof, Proof::Exact(_)), frame.is_some()), invalid)?;
    match proof {
        Proof::Exact(exact) => exact_restore_source(exact, frame, cut, version, database, source_through, facts)?,
        Proof::DeclaredLossBirth(proof) => {
            let birth = rtdb_adapter_api::evidence::recovery_certificate::decode_birth(proof).map_err(|_| invalid())?;
            require_evidence(receipt_step::loss_source(
                birth.binding.replacement_database.as_bytes() == database, birth.binding.fence.loss.replacement_cell == successor.cell,
                birth.binding.covered_version, version.0, source_through.0,
            ), invalid)?;
        }
        Proof::ForkBirth(birth) => {
            require_evidence(fork_birth_proves(cut, birth), invalid)?;
            let (_, opened) = seal_evidence::opened_fork_birth(birth).map_err(|_| invalid())?;
            require_evidence(receipt_step::source_covers(opened.at().0, source_through.0), invalid)?;
        }
    }
    Ok((version, source_through))
}

fn cold_restore_marker(
    marker: &proto::ChangesRestored,
    evidence: &proto::RestoreCutEvidence,
    marker_evidence: &proto::RestoreMarkerEvidence,
    cut: &proto::Cut,
    successor: &proto::ServingScope,
    database: &[u8],
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;
    let invalid = invalid_restore_evidence;
    let (version, source_through) = restore_source(evidence, cut, successor, database, facts)?;
    let restored = carried::restored(marker).ok_or_else(invalid)?;
    let marker_cut = marker_evidence.cut.as_ref().ok_or_else(invalid)?;
    outcome_cut(Some(marker_cut), database)?;
    let exact = marker_evidence.exact.as_ref().ok_or_else(invalid)?;
    let Some(Anchor::Record(record)) = &exact.anchor else { return Err(invalid()); };
    let sealed = exact.sealed.as_ref().ok_or_else(invalid)?;
    let frame = exact.frame.as_ref().ok_or_else(invalid)?;
    let opening = marker_evidence.opening.as_ref().ok_or_else(invalid)?;
    let (signed, opened) = seal_evidence::verify_restored_opening(database, sealed, frame, opening, facts).map_err(|_| invalid())?;
    let identity = receipt_step::marker_identity(
        successor.pool == opened.pool(), successor.cell == opened.cell(),
    );
    let ordered = receipt_step::marker_follows(
        source_through.0, opened.at().0, evidence.source_root.len(), identity, names_frame(record, &opened),
    );
    let versions = receipt_step::marker_versions(
        (signed.cap_position.0, signed.marker_version.0, signed.cap_time_micros),
        (restored.cap, restored.at, restored.cap_time),
        (version.0, cut.time_micros), (marker_cut.position, marker_cut.time_micros),
    );
    require_evidence(receipt_step::marker_agrees(ordered, versions), invalid)
}

#[cfg(test)]
mod restore_tests {
    use super::*;
    use crate::protocol::decode::cell::{DecodedRestore, LifecycleDecodeError};
    use crate::protocol::seal_evidence::test_log::{digest, restored};
    use rtdb_frame_evidence::frame_header::RestoredControlFields;

    /// The exact evidence of the record of a restore, and its opening.
    async fn marker_evidence(fields: RestoredControlFields, cut: proto::Cut) -> proto::RestoreMarkerEvidence {
        use proto::read_cut_evidence::{Anchor, Record};

        let proto::SealedRestore { sealed, frame, opening } = restored(rtdb_storage_encoding::coord::DatabaseId([1; 16]), fields, [1; 32]).await;
        let frame_digest = digest(sealed.as_ref().unwrap(), frame.as_ref().unwrap());
        let anchor = Some(Anchor::Record(Record { frame_digest }));
        proto::RestoreMarkerEvidence {
            cut: Some(cut), exact: Some(proto::ReadCutEvidence { frame, anchor, sealed, certificate: None }), opening,
        }
    }

    #[test]
    fn a_restore_of_one_log_encodes_none_of_the_fields_of_a_restore_of_shards() {
        use prost::Message as _;

        let reference = proto::ScopeRef { database_id: vec![1; 16].into(), writer_epoch: 7 };
        let scope = proto::ServingScope::placed(reference, "p", "c");
        let done = proto::RestoreDone { predecessor: Some(scope.clone()), successor: Some(scope.clone()), ..Default::default() };
        let mut expected = Vec::new();
        prost::encoding::message::encode(3, &scope, &mut expected);
        prost::encoding::message::encode(4, &scope, &mut expected);
        assert_eq!(done.encode_to_vec(), expected);
        assert_eq!(proto::RestoreDone::decode(expected.as_slice()).unwrap(), done);
    }

    #[test]
    fn legacy_restore_by_time_without_a_scope_is_refused() {
        use prost::Message as _;

        let mut legacy = vec![0x0a, 16];
        legacy.extend_from_slice(&[1; 16]);
        legacy.extend_from_slice(&[0x12, 16]);
        legacy.extend_from_slice(&[2; 16]);
        legacy.extend_from_slice(&[0x18, 20]);
        let request = proto::RestoreRequest::decode(legacy.as_slice()).unwrap();
        assert!(matches!(DecodedRestore::try_from(request), Err(LifecycleDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument));
    }

    #[tokio::test]
    async fn a_rewind_advances_the_epoch_and_proves_the_requested_cut() {
        let database_id: bytes::Bytes = vec![1; 16].into();
        let reference = proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 7 };
        let to = proto::Cut { database_id, position: Some(0), time_micros: None };
        let asked = DecodedRestore::try_from(proto::RestoreRequest {
            scope: Some(reference.clone()),
            to: Some(proto::NamedCut { database_id: to.database_id.clone(), position: Some(0), time_micros: None }),
            retry_key: vec![8; 16].into(),
            suspension_retry_key: vec![9; 16].into(),
            fence_cut: Some(proto::NamedCut { database_id: to.database_id.clone(), position: Some(12), time_micros: None }),
            mode: proto::LifecycleMode::Order.into(),
        }).unwrap();
        let scope = proto::ServingScope::placed(reference.clone(), "pool", "cell");
        let mut done = proto::RestoreDone { predecessor: Some(scope.clone()), successor: Some(scope), ..Default::default() };
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        done.successor.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch += 1;
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.restored = Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None });
        done.cut_evidence = Some(proto::RestoreCutEvidence {
            surviving_cut: Some(to.clone()), source_through: 8, source_root: vec![2; 32].into(), proof: None, exact_frame: None,
        });
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.cut_evidence.as_mut().unwrap().proof = Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
            frame: None,
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), sealed: None, certificate: None,
        }));
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.restored.as_mut().unwrap().at = Some(52);
        done.marker_evidence = Some(marker_evidence(RestoredControlFields {
            marker_position: Lsn(9), marker_version: Version(52), cap_position: Version(0),
            cap_time_micros: None, previous_marker: None, restore_time_micros: Some(500),
        }, proto::Cut { position: Some(52), ..to.clone() }).await);
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        let other_cut = TerminalCut { position: 1, ..asked.target };
        assert!(restore_done(&done, asked.scope, other_cut, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        let earlier = ScopeRef { writer_epoch: 6, ..asked.scope };
        assert!(restore_done(&done, earlier, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        let later = ScopeRef { writer_epoch: 8, ..asked.scope };
        assert!(restore_done(&done, later, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.cut_evidence.as_mut().unwrap().source_through = 51;
        assert!(restore_done(&done, asked.scope, asked.target, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    }

    #[tokio::test]
    async fn a_single_log_cold_restore_opens_exact_without_an_extension() {
        use prost::Message as _;
        use rtdb_frame_evidence::frame_facts::AlignedFacts;

        let db = Db(uuid::Uuid::from_bytes([1; 16]));
        let asked = ScopeRef { database_id: db, writer_epoch: 7 };
        let scope = |writer_epoch| proto::ServingScope::placed(
            proto::ScopeRef { database_id: db.0.as_bytes().to_vec().into(), writer_epoch }, "pool", "cell",
        );
        let cut = |position| proto::Cut { database_id: db.0.as_bytes().to_vec().into(), position: Some(position), time_micros: None };
        let done = proto::RestoreDone {
            predecessor: Some(scope(7)),
            successor: Some(scope(8)),
            restored: Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None }),
            cut_evidence: Some(proto::RestoreCutEvidence {
                surviving_cut: Some(cut(0)),
                source_through: 8,
                source_root: vec![2; 32].into(),
                proof: Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
                    anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})),
                    ..Default::default()
                })),
                exact_frame: None,
            }),
            marker_evidence: Some(marker_evidence(RestoredControlFields {
                marker_position: Lsn(9), marker_version: Version(9), cap_position: Version(0),
                cap_time_micros: None, previous_marker: None, restore_time_micros: Some(500),
            }, cut(9)).await),
            ..Default::default()
        };
        let wire = done.encode_to_vec();
        let mut expected = Vec::new();
        prost::encoding::message::encode(1, done.restored.as_ref().unwrap(), &mut expected);
        prost::encoding::message::encode(3, done.predecessor.as_ref().unwrap(), &mut expected);
        prost::encoding::message::encode(4, done.successor.as_ref().unwrap(), &mut expected);
        prost::encoding::message::encode(5, done.cut_evidence.as_ref().unwrap(), &mut expected);
        prost::encoding::message::encode(6, done.marker_evidence.as_ref().unwrap(), &mut expected);
        assert_eq!(wire, expected);

        let target = TerminalCut { position: 0, time_micros: None };
        let mut read = proto::RestoreDone::decode(wire.as_slice()).unwrap();
        restore_done(&read, asked, target, &AlignedFacts).unwrap();
        read.marker_evidence.as_mut().unwrap().cut = Some(cut(10));
        assert!(restore_done(&read, asked, target, &AlignedFacts).is_err());
    }
}

#[cfg(test)]
mod suspension_tests {
    use rtdb_frame_evidence::{frame_facts::AlignedFacts, frame_header::FrameCoordinates};
    use rtdb_log::CommittedPacket;
    use rtdb_storage_encoding::coord::DatabaseId;

    use super::*;
    use crate::protocol::seal_evidence::test_log::{PacketWriter, Shown, covering, digest, shown};

    const DATABASE: [u8; 16] = [1; 16];

    fn scope(writer_epoch: u64) -> proto::ScopeRef {
        proto::ScopeRef { database_id: DATABASE.to_vec().into(), writer_epoch }
    }

    fn placed(writer_epoch: u64) -> proto::ServingScope {
        proto::ServingScope::placed(scope(writer_epoch), "p", "c")
    }

    fn cut(position: u64) -> proto::Cut {
        proto::Cut { database_id: DATABASE.to_vec().into(), position: Some(position), time_micros: (position > 0).then_some(position as i64 * 100) }
    }

    fn named(position: u64) -> proto::NamedCut {
        let proto::Cut { database_id, position, time_micros } = cut(position);
        proto::NamedCut { database_id, position, time_micros }
    }

    /// The batch (3, 7] that ends at the fence, and the batch (7, 9] after it, on a log of its own. The versions of the database
    /// lie 100 above its log positions, as after an import.
    async fn batches() -> (CommittedPacket, CommittedPacket) {
        let (mut log, _) = PacketWriter::created(DatabaseId(DATABASE), FrameCoordinates::aligned(100)).await;
        log.commit_group(3, None).await;
        (log.commit_group(7, None).await, log.commit_group(9, None).await)
    }

    fn receipt(fence: u64, proof: Option<Shown>) -> proto::SuspensionReceipt {
        use proto::read_cut_evidence::{Anchor, Record};

        let anchor = proof.as_ref().map_or(Anchor::Genesis(proto::Empty {}), |(sealed, frame)| Anchor::Record(Record {
            frame_digest: digest(sealed, frame),
        }));
        let (sealed, frame) = proof.unzip();
        proto::SuspensionReceipt {
            scope: Some(placed(4)), retry_key: vec![9; 16].into(), fence_cut: Some(cut(fence)),
            cut_evidence: Some(proto::ReadCutEvidence { frame, anchor: Some(anchor), sealed: None, certificate: None }), sealed,
            fence_head_version: 6,
        }
    }

    fn checked(receipt: &proto::SuspensionReceipt, scope: &proto::ScopeRef, key: &[u8]) -> bool {
        suspension_receipt(receipt, Some(scope), Some(key), &AlignedFacts).is_ok()
    }

    #[tokio::test]
    async fn a_suspension_receipt_proves_the_version_of_its_fence_with_nothing_else() {
        let (fence, _) = batches().await;
        let (scope, later, key) = (scope(4), scope(5), [9; 16]);
        let good = receipt(107, Some(shown(&fence, 7)));
        assert!(checked(&good, &scope, &key));
        assert!(checked(&receipt(105, Some(shown(&fence, 5))), &scope, &key), "a fence inside the batch");
        assert!(!checked(&good, &later, &key));
        assert!(!checked(&good, &scope, &[8; 16]));

        for told in [7, 106, 108] {
            assert!(!checked(&receipt(told, Some(shown(&fence, 7))), &scope, &key), "{told} is not the version of the frame");
        }
        let (sealed, frame) = shown(&fence, 7);
        let stranger = shown(&batches().await.0, 7);
        assert!(!checked(&receipt(107, Some((sealed.clone(), stranger.1))), &scope, &key), "a frame of another segment");
        let [id, _, seal] = sealed.batch_fields().unwrap();
        let forged = proto::SealEvidence { proof: Some(proto::CommitProof::batch(id, stranger.0.batch_fields().unwrap()[1], seal)), ..sealed.clone() };
        assert!(!checked(&receipt(107, Some((forged, frame.clone()))), &scope, &key), "a seal under another segment key");
        assert!(!checked(&receipt(107, Some((covering(&sealed), frame.clone()))), &scope, &key));
        let bare = proto::SealEvidence { proof: None, ..sealed.clone() };
        assert!(!checked(&receipt(107, Some((bare, frame))), &scope, &key), "an exact seal inlines its genesis");

        let mut frameless = good.clone();
        frameless.cut_evidence.as_mut().unwrap().frame = None;
        assert!(!checked(&frameless, &scope, &key), "a seal alone does not state a version");
        let mut other_anchor = good.clone();
        other_anchor.cut_evidence.as_mut().unwrap().anchor =
            Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![3; 32].into() }));
        assert!(!checked(&other_anchor, &scope, &key));
        assert!(!checked(&proto::SuspensionReceipt { fence_cut: None, ..good }, &scope, &key), "a missing fence is not zero");
        assert!(!checked(&receipt(107, None), &scope, &key), "a fence above zero is sealed");
        assert!(checked(&receipt(0, None), &scope, &key), "no batch holds position zero");
        assert!(!checked(&proto::SuspensionReceipt { fence_cut: None, ..receipt(0, None) }, &scope, &key));
    }

    #[tokio::test]
    async fn a_resumption_names_a_later_epoch_at_or_past_the_fence_with_its_own_exact_seal() {
        let (fenced, after) = batches().await;
        let asked_at = |at: u64| proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![8; 16].into(), expected_head: Some(named(at)),
            suspension_retry_key: vec![9; 16].into(),
        };
        let asked = asked_at(107);
        let resumed = |successor: u64, at: u64, proof: Option<Shown>| {
            let (sealed, resumed_frame) = proof.unzip();
            proto::ResumptionReceipt {
                suspension: Some(receipt(107, Some(shown(&fenced, 7)))),
                successor: Some(placed(successor)), retry_key: asked.retry_key.clone(), resumed_cut: Some(cut(at)), sealed, resumed_frame,
            }
        };
        let checked = |receipt: &proto::ResumptionReceipt, asked: &proto::ResumeRequest| resumption_receipt(receipt, asked, &AlignedFacts).is_ok();
        let fence = || Some(shown(&fenced, 7));
        let erased = || Some(shown(&after, 9));
        assert!(checked(&resumed(6, 107, fence()), &asked));
        assert!(checked(&resumed(6, 109, erased()), &asked_at(109)), "erases moved the head past the fence");
        assert!(!checked(&resumed(6, 109, erased()), &asked), "the resumed cut must match expected_head");
        assert!(!checked(&resumed(6, 9, erased()), &asked_at(9)), "a log position is no version");
        assert!(!checked(&resumed(4, 107, fence()), &asked), "the suspended epoch is retired");
        assert!(!checked(&resumed(6, 106, Some(shown(&fenced, 6))), &asked_at(106)), "a head below the fence");
        assert!(!checked(&resumed(6, 109, None), &asked_at(109)), "the resumed head is sealed exactly");
        assert!(!checked(&resumed(6, 109, fence()), &asked_at(109)), "a seal of the fence is not one of the resumed head");
        let mut frameless = resumed(6, 107, fence());
        frameless.resumed_frame = None;
        assert!(!checked(&frameless, &asked), "a seal alone does not state a version");
    }

    /// The suspension has its first writer sign the birth, which the fence then names.
    #[tokio::test]
    async fn a_database_that_never_had_a_writer_is_suspended_resumed_and_restored_by_the_scope_that_it_was_told() {
        use crate::protocol::decode::cell::{DecodedRestore, DecodedResume, DecodedSuspend};

        let told = proto::ServingScope::placed(scope(0), "p", "c");
        let asked = told.r#ref.clone();
        let (key, suspension_key) = (bytes::Bytes::from(vec![8; 16]), bytes::Bytes::from(vec![9; 16]));

        let suspend = DecodedSuspend::try_from(&proto::SuspendRequest { scope: asked.clone(), retry_key: suspension_key.clone() }).unwrap();
        assert_eq!(suspend.scope.writer_epoch, 0);
        let (_, birth) = PacketWriter::created(DatabaseId(DATABASE), FrameCoordinates::default()).await;
        let suspended = proto::SuspensionReceipt { scope: Some(told.clone()), ..receipt(1, Some(shown(&birth, 1))) };
        assert_eq!(suspension_receipt(&suspended, asked.as_ref(), Some(&suspension_key[..]), &AlignedFacts).unwrap(), Version(1));

        let restore = DecodedRestore::try_from(proto::RestoreRequest {
            scope: asked.clone(), to: Some(named(1)), retry_key: key.clone(), suspension_retry_key: suspension_key.clone(),
            fence_cut: Some(named(1)), mode: proto::LifecycleMode::Order.into(),
        }).unwrap();
        let kept = proto::RestoreDone { predecessor: Some(told.clone()), successor: Some(told), ..Default::default() };
        restore_done(&kept, restore.scope, restore.target, &AlignedFacts).unwrap();

        let request = proto::ResumeRequest {
            scope: asked, retry_key: key.clone(), expected_head: Some(named(1)), suspension_retry_key: suspension_key,
        };
        assert_eq!(DecodedResume::try_from(&request).unwrap().scope, suspend.scope);
        let (sealed, frame) = shown(&birth, 1);
        let resumed = |successor| proto::ResumptionReceipt {
            suspension: Some(suspended.clone()), successor: Some(placed(successor)), retry_key: key.clone(), resumed_cut: Some(cut(1)),
            sealed: Some(sealed.clone()), resumed_frame: Some(frame.clone()),
        };
        resumption_receipt(&resumed(2), &request, &AlignedFacts).unwrap();
        assert!(resumption_receipt(&resumed(0), &request, &AlignedFacts).is_err(), "a resumption has a writer");
        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: None, retry_key: key }).is_err());
    }

    #[test]
    fn a_request_of_an_earlier_build_that_names_a_log_position_is_refused() {
        use prost::Message as _;
        use crate::protocol::decode::cell::DecodedResume;

        /// `ResumeRequest` as it was, with its cut under number 3.
        #[derive(Clone, PartialEq, prost::Message)]
        struct Earlier {
            #[prost(message, optional, tag = "3")]
            expected_head: Option<proto::Cut>,
        }

        let asked = proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: None, suspension_retry_key: vec![7; 16].into(),
        };
        let mut bytes = asked.encode_to_vec();
        Earlier { expected_head: Some(cut(7)) }.encode(&mut bytes).unwrap();
        let read = proto::ResumeRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(read.expected_head, None);
        assert!(DecodedResume::try_from(&read).is_err_and(|error| error.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn suspension_decoders_admit_a_scope_and_retry_key_and_bind_resume_to_the_same_database() {
        use crate::protocol::decode::cell::{DecodedResume, DecodedSuspend};

        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into() }).is_ok());
        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: None, retry_key: vec![9; 16].into() }).is_err());
        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 4].into() }).is_err());
        let asked = proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: Some(named(7)), suspension_retry_key: vec![7; 16].into(),
        };
        let resume = DecodedResume::try_from(&asked).unwrap();
        assert_eq!(resume.suspension_retry_key.as_ref(), [7; 16]);
        assert!(DecodedResume::try_from(&proto::ResumeRequest { suspension_retry_key: Default::default(), ..asked.clone() }).is_err(),
            "a resume names the order that began the suspension");
        assert_eq!(resume.scope.writer_epoch, 4);
        assert_eq!(resume.scope.database_id.0.as_bytes().as_slice(), scope(4).database_id.as_ref());
        assert!(DecodedResume::try_from(&proto::ResumeRequest { expected_head: None, ..asked.clone() }).is_err());
        assert_eq!(DecodedResume::try_from(&proto::ResumeRequest {
            expected_head: Some(proto::NamedCut { position: None, ..named(7) }), ..asked.clone()
        }).unwrap_err().message(), "expected_head: position is missing", "a head that was not named is not the empty database");
        assert!(DecodedResume::try_from(&proto::ResumeRequest {
            expected_head: Some(proto::NamedCut { database_id: vec![9; 16].into(), position: Some(7), time_micros: Some(700) }),
            ..asked
        }).is_err_and(|error| error.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn suspension_matching_uses_the_reference_and_requires_placement_in_replies() {
        let reference = scope(4);
        let placed_elsewhere = proto::ServingScope::placed(reference.clone(), "other-pool", "other-cell");
        assert!(matching_scope(Some(&placed_elsewhere), Some(&reference)).is_ok());
        assert!(matching_scope(Some(&placed_elsewhere), Some(&scope(5))).is_err());
        let empty = proto::ServingScope::placed(reference.clone(), "", "");
        assert!(matching_scope(Some(&empty), Some(&reference)).is_err());
    }

}
