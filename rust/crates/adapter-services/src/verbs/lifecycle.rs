//! The checks of the lifecycle verbs: create, drop, fork, attach, restore, the terminal seal, bound sources and
//! suspension, and the receipts they answer with.

use rtdb_adapter_api::carried;
use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use rtdb_log::physical::Lsn;
use prost::Message;
use rtdb_cell_registers::records::{Db, ScopeRef};
use rtdb_frame_evidence::frame_facts::FrameFacts;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_value::coord::{TerminalCut, Version};
use rtdb_value::error::Anomaly;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status, status_from_anomaly},
};
use crate::protocol::fields::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

fn birth_refused(refused: seal_evidence::SealRefused) -> Status {
    match refused {
        seal_evidence::SealRefused::OtherReplication => status_from_anomaly(
            Anomaly::from_code(rtdb_frame_evidence::errors::REPLICATION_DIFFERS, "Another replication policy than this one wrote the birth evidence"),
            // The pool answered that it created the database.
            RefusalEffect::MayHaveApplied,
        ),
        _ => internal("adapter create has invalid birth evidence"),
    }
}

pub(crate) fn created(
    created: &proto::Created, database_id: &[u8], expected_feed_key: &[u8], lineage_policy: rtdb_history::lineage::LineagePolicy,
    replication: rtdb_log::physical::Replication,
) -> Result<(), Status> {
    if created.database_id.as_ref() != database_id {
        return Err(internal("adapter create answered another database"));
    }
    let scope_ref = serving_scope_reply(created.scope.as_ref(), database_id)?;
    let scope = created.scope.as_ref()
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))?;
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(evidence)) }) = &created.birth else {
        return Err(internal("adapter create omitted the sealed birth evidence"));
    };
    let (birth, genesis) = seal_evidence::verify_created_birth_with_replication(evidence, replication)
        .map_err(birth_refused)?;
    let (database, writer_epoch) = birth.created().ok_or_else(|| internal("adapter create has invalid birth evidence"))?;
    let same_subject = database.0.as_slice() == database_id && birth.lineage_policy() == lineage_policy;
    let same_place = genesis.log_ref.cluster.as_str() == scope.cell.as_str() && genesis.log_ref.owner.group.as_str() == scope.pool.as_str();
    let same_key = genesis.feed_key.as_bytes() == expected_feed_key;
    if !receipt_step::names_birth(same_subject, writer_epoch.0, scope_ref.writer_epoch, same_place, same_key) {
        return Err(internal("adapter create birth evidence names another decision"));
    }
    Ok(())
}

/// Whether `told` is the cut that the order named, with its time. An order that names none is answered by none.
fn names_cut(asked: Option<&proto::NamedCut>, told: Option<&proto::Cut>) -> bool {
    match (asked, told) {
        (Some(asked), Some(told)) => receipt_step::cut_matches(
            asked.database_id == told.database_id, asked.position, told.position, asked.time_micros, told.time_micros,
        ),
        _ => false,
    }
}

/// A seal answers the decision asked for. Above version zero the exact seal and the frame that it opens prove the final cut.
pub(crate) fn terminal_sealed(
    sealed: &proto::TerminalSealed, asked: &proto::SealTerminalRequest, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    if sealed.database_id != asked.database_id || sealed.cause != asked.cause.as_ref().map(proto::terminal_sealed::Cause::from)
        || sealed.capture_digest != asked.capture_digest || !names_cut(asked.expected_head.as_ref(), sealed.r#final.as_ref())
        || sealed.retain_for.is_none() || sealed.retain_for != asked.retain_for
    {
        return Err(internal("adapter seal_terminal answered another decision"));
    }
    sealed_version(sealed.r#final.as_ref(), sealed.sealed.as_ref(), sealed.frame.as_ref(), &sealed.database_id, facts).map(drop)
}

pub(crate) fn exact_custody_seal(sealed: &proto::SealEvidence, at: u64) -> Result<WriterSeal, Status> {
    let (writer, verified) = verified_exact_seal(sealed)?;
    if !verified.holds(Lsn(at)) {
        return Err(internal("adapter receipt seal is not an exact seal of its cut"));
    }
    Ok(writer)
}

pub(crate) fn forked(
    forked: &crate::cell::lifecycle::ForkedChild,
    child: Db,
    parent: Db,
    cut: rtdb_value::coord::TerminalCut,
    filtered: bool,
) -> Result<(), Status> {
    serving_scope_reply(Some(&forked.scope), child.0.as_bytes())?;
    if forked.child != child {
        return Err(internal("adapter fork answered another decision"));
    }
    let birth = seal_evidence::verify_fork_birth(&forked.birth).map_err(|_| internal("adapter fork has invalid birth evidence"))?;
    let point = birth.branch().ok_or_else(|| internal("adapter fork birth evidence has no branch point"))?;
    if birth.child().0 != *child.0.as_bytes()
        || point.cut.basis.database.0 != *parent.0.as_bytes() || point.cut.basis.version() != Version(cut.position)
        || point.time_micros() != cut.time_micros || point.filter.is_some() != filtered
    {
        return Err(internal("adapter fork birth evidence names another decision"));
    }
    Ok(())
}

pub(crate) fn attached(attached: &proto::Created, child_id: &[u8]) -> Result<(), Status> {
    if attached.database_id.as_ref() != child_id {
        return Err(internal("adapter attach answered another child"));
    }
    serving_scope_reply(attached.scope.as_ref(), child_id)?;
    let scope = attached.scope.as_ref()
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))?;
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(evidence)) }) = &attached.birth else {
        return Err(internal("adapter attach omitted the sealed child birth"));
    };
    let (birth, genesis) = seal_evidence::verify_fork_birth_with_genesis(evidence)
        .map_err(|_| internal("adapter attach has invalid birth evidence"))?;
    let (same_child, same_cell) = (birth.child().0.as_slice() == child_id, genesis.log_ref.cluster.as_str() == scope.cell.as_str());
    if !receipt_step::names_child(same_child, birth.branch().is_some(), same_cell) {
        return Err(internal("adapter attach birth evidence names another decision"));
    }
    Ok(())
}

pub(crate) fn matching_scope(answer: Option<&proto::ServingScope>, asked: Option<&proto::ScopeRef>) -> Result<(), Status> {
    let asked = asked.ok_or_else(|| internal("adapter request omitted its scope reference"))?;
    let actual = serving_scope_reply(answer, &asked.database_id)?;
    if actual != asked { return Err(internal("adapter reply names another scope reference")); }
    Ok(())
}

/// Whether `anchor` names the frame that a fence opened, or the genesis where it opened none.
fn is_anchored(anchor: Option<&proto::read_cut_evidence::Anchor>, opened: Option<&rtdb_frame_evidence::frame_facts::VerifiedOpening>) -> bool {
    use proto::read_cut_evidence::Anchor;

    let (genesis, same_frame) = match (anchor, opened) {
        (Some(Anchor::Genesis(_)), _) => (true, false),
        (Some(Anchor::Record(record)), Some(opened)) => (false, record.frame_digest.as_ref() == opened.opening().header.digest().as_slice()),
        _ => (false, false),
    };
    receipt_step::anchor_fits(opened.is_some(), genesis, same_frame)
}

/// A receipt answers the scope asked, under the retry key asked when one was, and fixes its fence cut in the scope's
/// database with an exact seal that verifies with nothing else ([`sealed_version`]).
pub(crate) fn suspension_receipt(
    receipt: &proto::SuspensionReceipt, asked: Option<&proto::ScopeRef>, retry_key: Option<&[u8]>, facts: &dyn FrameFacts,
) -> Result<Version, Status> {
    matching_scope(receipt.scope.as_ref(), asked)?;
    if !receipt_step::key_answers(retry_key.map(|key| key == &receipt.retry_key[..])) {
        return Err(internal("adapter suspend answered another scope or retry key"));
    }
    let database: &[u8] = asked.map_or(&[], |scope| &scope.database_id[..]);
    if !receipt_step::fence_stands(receipt.fence_head_version, asked.map(|scope| scope.writer_epoch)) {
        return Err(internal("adapter suspension receipt has no matching fence head version"));
    }
    let evidence = receipt.cut_evidence.as_ref().ok_or_else(|| internal("adapter suspension receipt has no cut evidence"))?;
    let fence = sealed_version(receipt.fence_cut.as_ref(), receipt.sealed.as_ref(), evidence.frame.as_ref(), database, facts)?;
    if !is_anchored(evidence.anchor.as_ref(), fence.opened.as_ref()) { return Err(internal("adapter suspension receipt names another frame than its fence")); }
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
    if receipt.retry_key != asked.retry_key || !receipt_step::succeeds(successor.writer_epoch, scope.writer_epoch)
        || !receipt_step::reaches_fence(resumed.and_then(|cut| cut.position), fence.0) || !names_cut(Some(expected), resumed)
    {
        return Err(internal("adapter resume answered another scope, key or cut"));
    }
    sealed_version(receipt.resumed_cut.as_ref(), receipt.sealed.as_ref(), receipt.resumed_frame.as_ref(), &scope.database_id, facts)
        .map(|_| ())
}

/// The cut of a receipt, with the frame that states its version. No batch holds a cut at zero, so it has none.
struct SealedVersion {
    version: Version,
    opened: Option<rtdb_frame_evidence::frame_facts::VerifiedOpening>,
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
    let opened = match sealed.zip(frame) {
        None => None,
        Some((sealed, frame)) => {
            verified_exact_seal(sealed)?;
            Some(seal_evidence::exact_version_frame(database, version, sealed, frame, facts).map_err(|_| unproved())?)
        }
    };
    Ok(SealedVersion { version, opened })
}

pub(crate) fn restore_done(
    done: &proto::RestoreDone, scope: ScopeRef, to: TerminalCut, keeps: bool,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let database = *scope.database_id.0.as_bytes();
    let predecessor = serving_scope_reply(done.predecessor.as_ref(), &database)?;
    let successor = serving_scope_reply(done.successor.as_ref(), &database)?;
    let placement = done.predecessor.as_ref().zip(done.successor.as_ref())
        .is_some_and(|(predecessor, successor)| predecessor.pool == successor.pool && predecessor.cell == successor.cell);
    let retained = done.kept_database_id.as_ref().map(|kept| (kept.len(), kept.as_ref() == database.as_slice()));
    let invalid = || internal("adapter restore returned invalid scopes or cut evidence");
    if !receipt_step::restore_scope(scope.writer_epoch, predecessor.writer_epoch, placement, keeps, retained) {
        return Err(invalid());
    }
    match receipt_step::restore_proof(
        predecessor.writer_epoch, successor.writer_epoch,
        done.restored.as_ref(), done.cut_evidence.as_ref(), done.marker_evidence.as_ref(),
    ) {
        receipt_step::RestoreProof::Unchanged => Ok(()),
        receipt_step::RestoreProof::Cold(marker, evidence, marker_evidence) => {
            let cut = evidence.surviving_cut.as_ref().filter(|cut| receipt_step::restores_cut(
                cut.database_id.as_ref() == database.as_slice(), to.position, cut.position, to.time_micros, cut.time_micros,
            )).ok_or_else(invalid)?;
            let successor = done.successor.as_ref().ok_or_else(invalid)?;
            cold_restore_marker(marker, evidence, marker_evidence, cut, successor, &database, facts)
        }
        receipt_step::RestoreProof::Invalid => Err(invalid()),
    }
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
    use proto::{read_cut_evidence::Anchor, restore_cut_evidence::Proof};

    let invalid = || internal("adapter restore's marker or surviving cut evidence is invalid");
    let version = Version(cut.told().map_err(|_| invalid())?.position);
    let source_through = Lsn(evidence.source_through);
    match (evidence.proof.as_ref(), evidence.exact_frame.as_ref()) {
        (Some(Proof::Exact(exact)), Some(frame)) if receipt_step::proof_fits(version.0, exact.sealed.is_some(), true) => {
            let sealed = exact.sealed.as_ref().ok_or_else(invalid)?;
            let Some(Anchor::Record(record)) = &exact.anchor else { return Err(invalid()); };
            let opened = seal_evidence::exact_version_frame(database, version, sealed, frame, facts).map_err(|_| invalid())?;
            if record.frame_digest.as_ref() != opened.opening().header.digest().as_slice() || opened.at() > source_through {
                return Err(invalid());
            }
        }
        (Some(Proof::Exact(exact)), None) if receipt_step::proof_fits(version.0, exact.sealed.is_some(), false) => {
            read_provenance(cut, Some(exact), true)?;
        }
        (Some(Proof::DeclaredLossBirth(proof)), None) => {
            let birth = rtdb_adapter_api::evidence::recovery_certificate::decode_birth(proof).map_err(|_| invalid())?;
            if !receipt_step::loss_source(
                birth.binding.replacement_database.as_bytes() == database, birth.binding.fence.loss.replacement_cell == successor.cell,
                birth.binding.covered_version, version.0, source_through.0,
            ) {
                return Err(invalid());
            }
        }
        (Some(Proof::ForkBirth(birth)), None) if fork_birth_proves(cut, birth) => {
            let (_, genesis) = seal_evidence::verify_fork_birth_with_genesis(birth).map_err(|_| invalid())?;
            if genesis.predecessor_end() > source_through {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    let restored = carried::restored(marker).ok_or_else(invalid)?;
    let marker_cut = marker_evidence.cut.as_ref().ok_or_else(invalid)?;
    outcome_cut(Some(marker_cut), database)?;
    let exact = marker_evidence.exact.as_ref().ok_or_else(invalid)?;
    let Some(Anchor::Record(record)) = &exact.anchor else { return Err(invalid()); };
    let sealed = exact.sealed.as_ref().ok_or_else(invalid)?;
    let frame = exact.frame.as_ref().ok_or_else(invalid)?;
    let opening = marker_evidence.opening.as_ref().ok_or_else(invalid)?;
    let (signed, _) = seal_evidence::verify_restored_opening(database, sealed, frame, opening, facts).map_err(|_| invalid())?;
    let marker_lsn = signed.marker_position;
    let writer = exact_custody_seal(sealed, marker_lsn.0).map_err(|_| invalid())?;
    let batch = writer.seal.ok_or_else(invalid)?;
    let opened = seal_evidence::verify_frame(frame, sealed, marker_lsn).map_err(|_| invalid())?;
    if !receipt_step::marker_batch(
        source_through.0, marker_lsn.0, writer.genesis.base.0, batch.previous_last.0, batch.last.0,
        evidence.source_root.len(),
        successor.pool == writer.genesis.log_ref.owner.group.as_str() && successor.cell == writer.genesis.log_ref.cluster.as_str(),
        record.frame_digest.as_ref() == opened.opening().header.digest().as_slice(),
    ) || !receipt_step::marker_versions(
        (signed.cap_position.0, signed.marker_version.0, signed.cap_time_micros),
        (restored.cap, restored.at, restored.cap_time),
        (version.0, cut.time_micros), (marker_cut.position, marker_cut.time_micros),
    ) {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod restore_tests {
    use super::*;
    use crate::protocol::decode::cell::{DecodedRestore, LifecycleDecodeError};

    fn restore_genesis(signer: &logkeeper_contract::Signer, database: [u8; 16]) -> logkeeper_contract::SegmentGenesis {
        use crate::protocol::seal_evidence::tests::{empty, genesis, seal};
        use logkeeper_contract::{Checkpoint, CheckpointEvidence, ClusterId, FeedKey, LogId, Predecessor, chain_base};

        let mut source = genesis(signer, 1, empty());
        source.log_ref.log = LogId(u128::from_be_bytes(database));
        source.feed_key = FeedKey::for_log(source.log_ref.log);
        source.log_ref.owner = logkeeper_testkit::test_group("p");
        source.log_ref.cluster = ClusterId::new("c").unwrap();
        let source = logkeeper_testkit::bind_writer(source);
        let seal = seal(signer, &source, 0, 8, chain_base(source.id()), [8; 32], 8);
        let predecessor = Predecessor::Checkpoint(Box::new(Checkpoint {
            log_ref: source.log_ref.clone(), through: seal.last, chain: seal.chain, opaque_root_digest: [2; 32],
            evidence: CheckpointEvidence::Committed { genesis: source.header(), batch_seal: seal },
        }));
        let mut marker = genesis(signer, 9, predecessor);
        marker.log_ref = source.log_ref;
        marker.feed_key = source.feed_key;
        logkeeper_testkit::bind_writer(marker)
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

    #[test]
    fn a_rewind_advances_the_epoch_and_proves_the_requested_cut() {
        let database_id: bytes::Bytes = vec![1; 16].into();
        let reference = proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 7 };
        let to = proto::Cut { database_id, position: Some(0), time_micros: None };
        let asked = DecodedRestore::try_from(proto::RestoreRequest {
            custody_edep: None,
            scope: Some(reference.clone()),
            to: Some(proto::NamedCut { database_id: to.database_id.clone(), position: Some(0), time_micros: None }),
            retry_key: vec![8; 16].into(),
            keep_undone: None,
            suspension_retry_key: vec![9; 16].into(),
            fence_cut: Some(proto::NamedCut { database_id: to.database_id.clone(), position: Some(12), time_micros: None }),
            mode: proto::LifecycleMode::Order.into(),
        }).unwrap();
        let scope = proto::ServingScope::placed(reference.clone(), "p", "c");
        let mut done = proto::RestoreDone { predecessor: Some(scope.clone()), successor: Some(scope), ..Default::default() };
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        assert!(restore_done(&done, asked.scope, asked.target, true, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.successor.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch += 1;
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.restored = Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None });
        done.cut_evidence = Some(proto::RestoreCutEvidence {
            surviving_cut: Some(to.clone()), source_through: 8, source_root: vec![2; 32].into(), proof: None, exact_frame: None,
        });
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.cut_evidence.as_mut().unwrap().proof = Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
            frame: None,
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), sealed: None, certificate: None,
        }));
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        use crate::protocol::seal_evidence::tests::sealed_aligned_restore_entry;
        use logkeeper_contract::Signer;
        use rtdb_frame_evidence::frame_header::RestoredControlFields;
        let signer = Signer::generate().unwrap();
        let segment = restore_genesis(&signer, [1; 16]);
        let signed = sealed_aligned_restore_entry(&signer, &segment, RestoredControlFields {
            marker_position: Lsn(9), marker_version: Version(52), cap_position: Version(0),
            cap_time_micros: None, previous_marker: None, restore_time_micros: Some(500),
        }, [1; 32]);
        done.restored.as_mut().unwrap().at = Some(52);
        done.marker_evidence = Some(proto::RestoreMarkerEvidence {
            cut: Some(proto::Cut { position: Some(52), ..to.clone() }),
            exact: Some(proto::ReadCutEvidence {
                frame: signed.frame,
                anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![3; 32].into() })),
                sealed: signed.sealed,
                certificate: None,
            }),
            opening: signed.opening,
        });
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        let other_cut = TerminalCut { position: 1, ..asked.target };
        assert!(restore_done(&done, asked.scope, other_cut, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        let earlier = ScopeRef { writer_epoch: 6, ..asked.scope };
        assert!(restore_done(&done, earlier, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_ok());
        let later = ScopeRef { writer_epoch: 8, ..asked.scope };
        assert!(restore_done(&done, later, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
        done.cut_evidence.as_mut().unwrap().source_through = 51;
        assert!(restore_done(&done, asked.scope, asked.target, false, &rtdb_frame_evidence::frame_facts::AlignedFacts).is_err());
    }

    #[test]
    fn a_single_log_cold_restore_opens_exact_without_an_extension() {
        use crate::protocol::seal_evidence::tests::sealed_aligned_restore_entry;
        use logkeeper_contract::Signer;
        use prost::Message as _;
        use rtdb_frame_evidence::{frame_facts::AlignedFacts, frame_header::RestoredControlFields};

        let db = Db(uuid::Uuid::from_bytes([1; 16]));
        let asked = ScopeRef { database_id: db, writer_epoch: 7 };
        let scope = |writer_epoch| proto::ServingScope::placed(
            proto::ScopeRef { database_id: db.0.as_bytes().to_vec().into(), writer_epoch }, "p", "c",
        );
        let cut = |position| proto::Cut { database_id: db.0.as_bytes().to_vec().into(), position: Some(position), time_micros: None };
        let signer = Signer::generate().unwrap();
        let segment = restore_genesis(&signer, *db.0.as_bytes());
        let sealed = sealed_aligned_restore_entry(&signer, &segment, RestoredControlFields {
            marker_position: Lsn(9), marker_version: Version(9), cap_position: Version(0),
            cap_time_micros: None, previous_marker: None, restore_time_micros: Some(500),
        }, [1; 32]);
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
            marker_evidence: Some(proto::RestoreMarkerEvidence {
                cut: Some(cut(9)),
                exact: Some(proto::ReadCutEvidence {
                    frame: sealed.frame,
                    anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![3; 32].into() })),
                    sealed: sealed.sealed,
                    ..Default::default()
                }),
                opening: sealed.opening,
            }),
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
        restore_done(&read, asked, target, false, &AlignedFacts).unwrap();
        read.marker_evidence.as_mut().unwrap().cut = Some(cut(10));
        assert!(restore_done(&read, asked, target, false, &AlignedFacts).is_err());
    }


}

#[cfg(test)]
mod seal_terminal_tests {
    use rtdb_frame_evidence::writer_evidence::VerifiedSeal;
    use super::*;
    use crate::protocol::decode::cell::{DecodedFork, DecodedSealTerminal, LifecycleDecodeError};

    /// A fork order decoded by a composition that installs the placed cut verifier.
    pub(super) fn decoded_fork(request: &proto::ForkRequest) -> Result<DecodedFork, tonic::Status> {
        DecodedFork::decode(request)
    }
    use crate::cell::lifecycle::ForkedChild;
    use rtdb_frame_evidence::frame_facts::AlignedFacts;

    fn terminal_sealed(sealed: &proto::TerminalSealed, asked: &proto::SealTerminalRequest) -> Result<(), tonic::Status> {
        super::terminal_sealed(sealed, asked, &AlignedFacts)
    }

    fn told(asked: &proto::NamedCut) -> proto::Cut {
        proto::Cut { database_id: asked.database_id.clone(), position: asked.position, time_micros: asked.time_micros }
    }

    fn answered(asked: &proto::SealTerminalRequest, proof: Option<(proto::SealEvidence, proto::FrameEvidence)>) -> proto::TerminalSealed {
        let (sealed, frame) = proof.unzip();
        proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.as_ref().map(told),
            capture_digest: asked.capture_digest.clone(),
            sealed,
            frame,
            retain_for: asked.retain_for,
        }
    }

    fn request() -> proto::SealTerminalRequest {
        proto::SealTerminalRequest {
            database_id: vec![1; 16].into(),
            cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![2; 16].into())),
            expected_head: Some(proto::NamedCut { database_id: vec![1; 16].into(), position: Some(4), time_micros: Some(40) }),
            capture_digest: vec![7; 32].into(),
            retry_key: vec![9; 16].into(),
            mode: proto::LifecycleMode::Order as i32,
            retain_for: Some(0),
        }
    }

    #[test]
    fn a_seal_terminal_names_two_databases_a_digest_and_the_head_it_expects() {
        assert!(DecodedSealTerminal::try_from(&request()).is_ok());
        assert!(DecodedSealTerminal::try_from(&proto::SealTerminalRequest { capture_digest: vec![7; 31].into(), ..request() }).is_err());
        assert!(DecodedSealTerminal::try_from(&proto::SealTerminalRequest { expected_head: None, ..request() }).is_err());
        assert!(DecodedSealTerminal::try_from(&proto::SealTerminalRequest { cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![1; 16].into())), ..request() }).is_err());
        assert!(DecodedSealTerminal::try_from(&proto::SealTerminalRequest { retry_key: vec![9; 8].into(), ..request() }).is_err());
    }

    #[test]
    fn terminal_decode_preserves_the_explicit_source_cut_and_ordered_child_digests() {
        let asked = proto::SealTerminalRequest {
            cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
                children: vec![
                    proto::SplitChild { database_id: vec![4; 16].into(), filter_digest: vec![9; 32].into() },
                    proto::SplitChild { database_id: vec![2; 16].into(), filter_digest: vec![8; 32].into() },
                ],
                source: Some(proto::Cut { database_id: vec![3; 16].into(), position: Some(3), time_micros: Some(31) }),
            })),
            retain_for: Some(8),
            ..request()
        };
        let decoded = DecodedSealTerminal::try_from(&asked).unwrap();
        let evidence = decoded.evidence();
        let db = |id| Db(uuid::Uuid::from_bytes([id; 16]));
        assert_eq!(evidence.database, db(1));
        assert_eq!(evidence.capture_digest, [7; 32]);
        assert_eq!(evidence.cut_version, Version(4));
        assert_eq!(evidence.cut_time_micros, Some(40));
        assert_eq!(evidence.retain_for, 8);
        assert_eq!(evidence.split_source.unwrap().database, db(3));
        assert_eq!(evidence.split_source.unwrap().cut, TerminalCut { position: 3, time_micros: Some(31) });
        assert_eq!(evidence.split_children, vec![(db(4), [9; 32]), (db(2), [8; 32])]);
    }

    #[test]
    fn a_single_split_child_requires_a_positive_timed_source() {
        let ask = |source| proto::SealTerminalRequest {
            cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
                children: vec![proto::SplitChild { database_id: vec![2; 16].into(), filter_digest: vec![8; 32].into() }],
                source,
            })),
            ..request()
        };
        let source = proto::Cut { database_id: vec![3; 16].into(), position: Some(2), time_micros: Some(20) };
        assert!(DecodedSealTerminal::try_from(&ask(Some(source.clone()))).is_ok());
        assert!(DecodedSealTerminal::try_from(&ask(None)).is_err());
        for invalid in [
            proto::Cut { position: Some(0), ..source.clone() },
            proto::Cut { time_micros: None, ..source.clone() },
            proto::Cut { database_id: vec![0; 16].into(), ..source },
        ] {
            assert!(DecodedSealTerminal::try_from(&ask(Some(invalid))).is_err());
        }
    }

    #[test]
    fn a_terminal_wire_message_requires_explicit_retention() {
        let legacy = proto::SealTerminalRequest { retain_for: None, ..request() };
        let decoded = proto::SealTerminalRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
        assert!(matches!(DecodedSealTerminal::try_from(&decoded),
            Err(LifecycleDecodeError::Malformed(status)) if status.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn a_seal_answers_only_the_decision_asked_for() {
        let mut asked = request();
        asked.expected_head.as_mut().unwrap().position = Some(0);
        let sealed = answered(&asked, None);
        assert!(terminal_sealed(&sealed, &asked).is_ok());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: None, ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: Some(1), ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { cause: Some(proto::terminal_sealed::Cause::SuccessorDatabaseId(vec![3; 16].into())), ..sealed.clone() }, &asked).is_err());
        let moved = Some(proto::Cut { position: Some(5), ..told(&asked.expected_head.clone().unwrap()) });
        assert!(terminal_sealed(&proto::TerminalSealed { r#final: moved, ..sealed }, &asked).is_err());
    }

    #[test]
    fn a_terminal_receipt_proves_the_version_of_its_final_cut_with_nothing_else() {
        use crate::protocol::seal_evidence::tests::{empty, genesis, sealed_frame};
        use logkeeper_contract::Signer;

        let writer = Signer::generate().unwrap();
        let segment = genesis(&writer, 1, empty());
        let parent = segment.log_ref.log.0.to_be_bytes();
        let split = proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
            children: [4, 2].map(|child| proto::SplitChild { database_id: vec![child; 16].into(), filter_digest: vec![9; 32].into() }).to_vec(),
            source: None,
        });
        for cause in [request().cause.unwrap(), split] {
            for distance in [0, 100] {
                let asked = |database: &[u8], version| proto::SealTerminalRequest {
                    database_id: database.to_vec().into(), cause: Some(cause.clone()),
                    expected_head: Some(proto::NamedCut { database_id: database.to_vec().into(), position: Some(version), time_micros: Some(40) }),
                    ..request()
                };
                let proof = |previous, last, at| sealed_frame(&writer, &segment, previous, last, at, distance as i64);
                let good = asked(&parent, 4 + distance);
                let (sealed, frame) = proof(2, 5, 4);
                let holds = |asked: &proto::SealTerminalRequest, sealed: Option<&proto::SealEvidence>, frame: Option<&proto::FrameEvidence>| {
                    let receipt = proto::TerminalSealed { sealed: sealed.cloned(), frame: frame.cloned(), ..answered(asked, None) };
                    terminal_sealed(&receipt, asked).is_ok()
                };
                assert!(holds(&good, Some(&sealed), Some(&frame)), "the cut lies inside the batch (2, 5]");
                for version in [0, 3 + distance, 5 + distance] {
                    assert!(!holds(&asked(&parent, version), Some(&sealed), Some(&frame)), "the frame states another version than {version}");
                }
                assert!(!holds(&asked(&[6; 16], 4 + distance), Some(&sealed), Some(&frame)), "the seal of another database");
                assert!(!holds(&good, Some(&sealed), None));
                assert!(!holds(&good, None, Some(&frame)));
                assert!(!holds(&good, None, None));
                assert!(!holds(&good, Some(&proof(0, 2, 2).0), Some(&frame)), "the seal of another batch");
                let covering = proto::SealEvidence { kind: proto::SealKind::Covering.into(), ..sealed.clone() };
                assert!(!holds(&good, Some(&covering), Some(&frame)));
                let stripped = proto::SealEvidence { proof: None, ..sealed.clone() };
                assert!(!holds(&good, Some(&stripped), Some(&frame)));
                let [id, genesis, seal] = sealed.batch_fields().unwrap();
                let mut forged = seal.to_vec();
                *forged.last_mut().unwrap() ^= 1;
                assert!(!holds(&good, Some(&proto::SealEvidence { proof: Some(proto::CommitProof::batch(id, genesis, &forged)), ..sealed.clone() }), Some(&frame)));
            }
        }
    }

    #[test]
    fn a_fork_carries_an_exact_seal_of_the_batch_holding_its_cut_that_verifies_alone() {
        use crate::protocol::seal_evidence::{self, tests::{empty, genesis, seal}};
        use logkeeper_contract::{Signer, chain_base, chain_link};

        let writer = Signer::generate().unwrap();
        let segment = genesis(&writer, 1, empty());
        let two = chain_link(&chain_base(segment.id()), &[2; 32]);
        let batch = seal(&writer, &segment, 2, 5, two, chain_link(&two, &[5; 32]), 5);
        let exact = seal_evidence::seal_evidence(&segment, Some(&batch), proto::SealKind::Exact);
        let (held, alone) = seal_evidence::decode(&exact).unwrap();
        let verified = VerifiedSeal::verify(&held, &alone.unwrap()).unwrap();
        assert!(verified.holds(Lsn(4)) && !verified.holds(Lsn(2)), "the seal alone proves which batch held the cut");
        let earlier = seal(&writer, &segment, 0, 2, chain_base(segment.id()), two, 2);
        let other_batch = seal_evidence::seal_evidence(&segment, Some(&earlier), proto::SealKind::Exact);

        let fork = |position, parent_seal| proto::ForkRequest {
            purpose: proto::ForkPurpose::Branch.into(),
            child_database_id: vec![3; 16].into(),
            parent_cut: Some(proto::Cut { database_id: segment.log_ref.log.0.to_be_bytes().to_vec().into(), position: Some(position), time_micros: Some(10) }),
            parent_seal: Some(parent_seal),
            retry_key: vec![9; 32].into(),
            bound_to: Some(proto::fork_request::BoundTo::ParentsAudience(proto::Empty {})),
            inherits: Some(proto::fork_request::Inherits::Filter(proto::ForkFilter { entries: vec![proto::ForkFilterEntry {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                selector: Some(proto::Selector { kind: Some(proto::selector::Kind::Family(vec![0xff].into())) }),
                ids: Some(proto::fork_filter_entry::Ids::EveryId(proto::Empty {})),
            }] })),
            mode: proto::ForkMode::Order.into(), ..Default::default()
        };
        let reply = |fork: &proto::ForkRequest| ForkedChild {
            child: Db(uuid::Uuid::from_bytes([3; 16])),
            scope: proto::ServingScope::placed(proto::ScopeRef { database_id: fork.child_database_id.clone(), writer_epoch: 1 }, "p", "c"),
            birth: seal_evidence::tests::birth_evidence(
                [3; 16], fork.parent_cut.as_ref().unwrap().database_id.as_ref().try_into().unwrap(),
                fork.parent_cut.as_ref().unwrap().position.unwrap(), Some(10),
                Some(rtdb_history::fork_scope::ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), &[0xff]).unwrap()),
            ),
            audience_salt: None,
        };
        let requested = fork(3, exact.clone());
        let receipt = reply(&requested);
        let decoded = decoded_fork(&requested).unwrap();
        assert!(forked(&receipt, decoded.child, decoded.parent, decoded.cut, true).is_ok());
        assert!(forked(&receipt, decoded.child, decoded.parent, decoded.cut, false).is_err());
        assert!(decoded_fork(&fork(3, other_batch)).is_ok());
        assert!(decoded_fork(&fork(5, exact)).is_ok());
    }

}

#[cfg(test)]
mod suspension_tests {
    use logkeeper_contract::Signer;
    use rtdb_frame_evidence::frame_facts::AlignedFacts;

    use super::*;
    use crate::protocol::seal_evidence::tests::{empty, genesis, sealed_frame};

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

    /// The versions of the database lie this far above its log positions, as after an import.
    const DISTANCE: u64 = 100;

    fn segment(writer: &Signer) -> logkeeper_contract::SegmentGenesis {
        let mut segment = genesis(writer, 1, empty());
        segment.log_ref.log = logkeeper_contract::LogId(u128::from_be_bytes(DATABASE));
        segment.feed_key = logkeeper_contract::FeedKey::for_log(segment.log_ref.log);
        logkeeper_testkit::bind_writer(segment)
    }

    type Proof = (proto::SealEvidence, proto::FrameEvidence);

    /// The frame at log position `at` under the exact seal of the batch `(previous_last, last]`, genesis inlined.
    fn exact(writer: &Signer, previous_last: u64, last: u64, at: u64) -> Proof {
        sealed_frame(writer, &segment(writer), previous_last, last, at, DISTANCE as i64)
    }

    fn receipt(fence: u64, proof: Option<Proof>) -> proto::SuspensionReceipt {
        use proto::read_cut_evidence::{Anchor, Record};

        let (sealed, frame) = proof.unzip();
        let anchor = frame.as_ref().map_or(Anchor::Genesis(proto::Empty {}), |frame| Anchor::Record(Record {
            frame_digest: rtdb_frame_evidence::frame_header::FrameHeader::decode(&frame.header).unwrap().digest().to_vec().into(),
        }));
        proto::SuspensionReceipt {
            scope: Some(placed(4)), retry_key: vec![9; 16].into(), fence_cut: Some(cut(fence)),
            cut_evidence: Some(proto::ReadCutEvidence { frame, anchor: Some(anchor), sealed: None, certificate: None }), sealed,
            fence_head_version: 6,
        }
    }

    fn checked(receipt: &proto::SuspensionReceipt, scope: &proto::ScopeRef, key: &[u8]) -> bool {
        suspension_receipt(receipt, Some(scope), Some(key), &AlignedFacts).is_ok()
    }

    #[test]
    fn a_suspension_receipt_proves_the_version_of_its_fence_with_nothing_else() {
        let writer = Signer::generate().unwrap();
        let (scope, later, key) = (scope(4), scope(5), [9; 16]);
        let good = receipt(107, Some(exact(&writer, 3, 7, 7)));
        assert!(checked(&good, &scope, &key));
        assert!(checked(&receipt(105, Some(exact(&writer, 3, 7, 5))), &scope, &key), "a fence inside the batch");
        assert!(!checked(&good, &later, &key));
        assert!(!checked(&good, &scope, &[8; 16]));

        for told in [7, 106, 108] {
            assert!(!checked(&receipt(told, Some(exact(&writer, 3, 7, 7))), &scope, &key), "{told} is not the version of the frame");
        }
        let (sealed, frame) = exact(&writer, 3, 7, 7);
        let stranger = exact(&Signer::generate().unwrap(), 3, 7, 7);
        assert!(!checked(&receipt(107, Some((sealed.clone(), stranger.1))), &scope, &key), "a frame of another segment");
        let [id, _, seal] = sealed.batch_fields().unwrap();
        let forged = proto::SealEvidence { proof: Some(proto::CommitProof::batch(id, stranger.0.batch_fields().unwrap()[1], seal)), ..sealed.clone() };
        assert!(!checked(&receipt(107, Some((forged, frame.clone()))), &scope, &key), "a seal under another segment key");
        let covering = proto::SealEvidence { kind: proto::SealKind::Covering as i32, ..sealed.clone() };
        assert!(!checked(&receipt(107, Some((covering, frame.clone()))), &scope, &key));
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

    #[test]
    fn a_resumption_names_a_later_epoch_at_or_past_the_fence_with_its_own_exact_seal() {
        let writer = Signer::generate().unwrap();
        let asked_at = |at: u64| proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![8; 16].into(), expected_head: Some(named(at)),
            suspension_retry_key: vec![9; 16].into(),
        };
        let asked = asked_at(107);
        let resumed = |successor: u64, at: u64, proof: Option<Proof>| {
            let (sealed, resumed_frame) = proof.unzip();
            proto::ResumptionReceipt {
                suspension: Some(receipt(107, Some(exact(&writer, 3, 7, 7)))),
                successor: Some(placed(successor)), retry_key: asked.retry_key.clone(), resumed_cut: Some(cut(at)), sealed, resumed_frame,
            }
        };
        let checked = |receipt: &proto::ResumptionReceipt, asked: &proto::ResumeRequest| resumption_receipt(receipt, asked, &AlignedFacts).is_ok();
        let fence = || Some(exact(&writer, 3, 7, 7));
        let erased = || Some(exact(&writer, 7, 9, 9));
        assert!(checked(&resumed(6, 107, fence()), &asked));
        assert!(checked(&resumed(6, 109, erased()), &asked_at(109)), "erases moved the head past the fence");
        assert!(!checked(&resumed(6, 109, erased()), &asked), "the resumed cut must match expected_head");
        assert!(!checked(&resumed(6, 9, erased()), &asked_at(9)), "a log position is no version");
        assert!(!checked(&resumed(4, 107, fence()), &asked), "the suspended epoch is retired");
        assert!(!checked(&resumed(6, 106, Some(exact(&writer, 3, 7, 6))), &asked_at(106)), "a head below the fence");
        assert!(!checked(&resumed(6, 109, None), &asked_at(109)), "the resumed head is sealed exactly");
        assert!(!checked(&resumed(6, 109, fence()), &asked_at(109)), "a seal of the fence is not one of the resumed head");
        let mut frameless = resumed(6, 107, fence());
        frameless.resumed_frame = None;
        assert!(!checked(&frameless, &asked), "a seal alone does not state a version");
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
        use crate::protocol::decode::cell::{DecodedReadSuspension, DecodedResume, DecodedSuspend};

        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into() }).is_ok());
        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: None, retry_key: vec![9; 16].into() }).is_err());
        assert!(DecodedSuspend::try_from(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 4].into() }).is_err());
        assert!(DecodedReadSuspension::try_from(&proto::ReadSuspensionRequest { scope: Some(proto::ScopeRef { database_id: vec![1; 3].into(), writer_epoch: 4 }) }).is_err());
        assert!(DecodedReadSuspension::try_from(&proto::ReadSuspensionRequest { scope: Some(scope(0)) }).is_err());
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

    #[test]
    fn fork_request_validation_enforces_typed_disjoint_entries_and_the_entry_cap() {
        use super::seal_terminal_tests::decoded_fork;
        let writer = Signer::generate().unwrap();
        let parent_seal = sealed_frame(&writer, &genesis(&writer, 1, empty()), 0, 4, 4, 0).0;
        use proto::{fork_filter_entry::Ids, fork_request::{BoundTo, Inherits}, id_range::End};
        let base = |entries| proto::ForkRequest {
            purpose: proto::ForkPurpose::Branch.into(),
            custody_edep: None,
            statement: None, bound_to: Some(BoundTo::ParentsAudience(proto::Empty {})),
            retry_key: [1_i64.to_be_bytes().as_slice(), &[9; 24]].concat().into(),
            mode: proto::ForkMode::Order.into(),
            parent_cut: Some(proto::Cut {
                database_id: 7_u128.to_be_bytes().to_vec().into(),
                position: Some(3),
                time_micros: Some(10),
            }),
            parent_seal: Some(parent_seal.clone()),
            child_database_id: vec![3; 16].into(),
            feed_key: Default::default(),
            inherits: Some(Inherits::Filter(proto::ForkFilter { entries })),
        };
        let table = || Some(proto::Table { schema: "app".into(), name: "rows".into() });
        let family = |bytes: &[u8]| Some(proto::Selector { kind: Some(proto::selector::Kind::Family(bytes.to_vec().into())) });
        let places = |places: &[&[u8]]| Some(proto::Selector { kind: Some(proto::selector::Kind::Places(proto::selector::Places {
            places: places.iter().map(|place| place.to_vec().into()).collect(),
        })) });
        let ids = |start: &[u8], end: Option<&[u8]>| Some(proto::IdRange {
            start: Some(start.to_vec().into()),
            end: Some(end.map_or(End::Unbounded(proto::Empty {}), |bytes| End::Before(bytes.to_vec().into()))),
        });
        let entry = |selector, ids: Option<proto::IdRange>| proto::ForkFilterEntry {
            table: table(), selector, ids: Some(ids.map_or(Ids::EveryId(proto::Empty {}), Ids::Range)),
        };

        let whole = proto::ForkRequest { inherits: Some(Inherits::EveryRow(proto::Empty {})), ..base(Vec::new()) };
        assert!(decoded_fork(&whole).is_ok(), "the whole database is asked for by name");
        assert_eq!(decoded_fork(&base(Vec::new())).unwrap_err().code(), tonic::Code::InvalidArgument, "an empty filter is not the whole database");
        assert!(decoded_fork(&base(vec![
            entry(family(b"acct"), None),
            entry(places(&[b"home"]), ids(b"a", Some(b"b"))),
            entry(places(&[b"home"]), ids(b"c", None)),
        ])).is_ok());

        let max_entries: Vec<_> = (0..rtdb_history::fork_scope::MAX_FORK_FILTER_ENTRIES)
            .map(|i| entry(family(&[b'f', i as u8 + 1]), None))
            .collect();
        assert!(decoded_fork(&base(max_entries.clone())).is_ok());
        let mut too_many = max_entries;
        too_many.push(entry(family(b"last"), None));
        assert_eq!(decoded_fork(&base(too_many)).unwrap_err().code(), tonic::Code::InvalidArgument);

        for invalid in [
            vec![entry(family(b"a"), None), entry(places(&[b"a\0x"]), None)],
            vec![entry(family(b"a"), None), entry(family(b"a"), None)],
            vec![entry(places(&[b"p"]), ids(b"a", Some(b"c"))), entry(places(&[b"p"]), ids(b"b", None))],
            vec![entry(places(&[b"p"]), ids(b"a", Some(b"b"))), entry(places(&[b"p"]), ids(b"b", None))],
            vec![entry(places(&[b"p"]), ids(b"b", Some(b"b")))],
            vec![entry(places(&[b"p", b"p"]), None)],
            vec![entry(places(&[]), None)],
            vec![entry(family(b"a\0"), None)],
            vec![entry(None, None)],
            vec![proto::ForkFilterEntry { table: None, ..entry(family(b"a"), None) }],
            vec![proto::ForkFilterEntry { ids: None, ..entry(family(b"a"), None) }],
            vec![entry(places(&[b"p"]), ids(b"b", None).map(|range| proto::IdRange { end: None, ..range }))],
            vec![entry(places(&[b"p"]), ids(b"b", None).map(|range| proto::IdRange { start: None, ..range }))],
        ] {
            assert_eq!(decoded_fork(&base(invalid)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }
}
