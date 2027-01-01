use rtdb_fold_persisted::history::DbHead;
use bytes::Bytes;
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_history::lineage::{Restored, restore::{ExactRestoreCut, RestoreCutProof}};
use rtdb_log::{CommittedPacket, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authentic_step;

/// Whether the surviving cut of a restore to the birth floor is the cut this database was born at: the one its folded
/// ancestry records or, with no ancestor, the version `line_start` its own log continues. That is zero for a database
/// that inherits nothing and the certified cut for a regional replacement.
pub(crate) fn matches_folded_basis(meta: &DbHead, proof: &RestoreCutProof, version: Version, line_start: Version) -> bool {
    let evidence = match proof {
        RestoreCutProof::Genesis | RestoreCutProof::Exact(_) => basis::Basis::Local,
        RestoreCutProof::ForkBirth(_) => basis::Basis::ForkBirth,
        RestoreCutProof::DeclaredLoss => basis::Basis::DeclaredLoss,
    };
    basis::agrees(evidence, meta.succeeds_loss().is_some(), meta.inherited_birth_version().map(|at| at.0), line_start.0, version.0)
}

/// Whether the cut that a restore in `sections` names is proven. An entry that restores nothing has nothing to prove.
///
/// Without a log, only a cut that needs no committed frame is proven.
pub(crate) fn proves_restore(sections: &rtdb_history::Entry, log: Option<&dyn RtdbLog>) -> Result<bool> {
    let Some(restored) = sections.decode_section::<Restored>()? else { return Ok(true) };
    let Some(scope) = restored.scope_change else { return Ok(true) };
    let Some(proof) = &scope.proof else { return Ok(false) };
    is_authentic(proof, scope.database, restored.position, scope.cut_time_micros, log)
}

/// Refuses a proof that does not bind the cut at `version` of `database`.
pub fn authenticates_restore(
    proof: &RestoreCutProof, database: [u8; 16], version: Version, time_micros: Option<i64>, log: &dyn RtdbLog,
) -> Result<()> {
    if is_authentic(proof, database, version, time_micros, Some(log))? { return Ok(()); }
    Err(Anomaly::from_code(rtdb_history::errors::INVALID_RESTORE, "The restore proof does not bind its surviving cut"))
}

fn is_authentic(
    proof: &RestoreCutProof, database: [u8; 16], version: Version, time_micros: Option<i64>, log: Option<&dyn RtdbLog>,
) -> Result<bool> {
    match (proof, log) {
        (RestoreCutProof::Genesis, _) => Ok(authentic_step::is_empty_cut(version.0, time_micros.is_some())),
        (RestoreCutProof::DeclaredLoss, _) => Ok(true),
        (RestoreCutProof::Exact(exact), Some(log)) => is_committed_cut(exact, database, version, log),
        (RestoreCutProof::ForkBirth(packet), Some(log)) => is_committed_birth(packet, database, version, time_micros, log),
        (RestoreCutProof::Exact(_) | RestoreCutProof::ForkBirth(_), None) => Ok(false),
    }
}

/// The packet in `bytes`, where the log confirms that it committed it in `database`.
fn committed(bytes: &[u8], database: [u8; 16], log: &dyn RtdbLog) -> Result<Option<CommittedPacket>> {
    let Ok(packet) = CommittedPacket::decode(Bytes::copy_from_slice(bytes)) else { return Ok(None) };
    if packet.database().0 != database { return Ok(None); }
    match packet.verify(log) {
        Ok(_) => Ok(Some(packet)),
        Err(StorageRefusal::IntegrityFault | StorageRefusal::Invalid) => Ok(None),
        Err(refusal) => Err(refusal.anomaly()),
    }
}

/// Whether `exact` holds a committed packet of `database` with the frame that it names, and that frame ends at `version`.
fn is_committed_cut(exact: &ExactRestoreCut, database: [u8; 16], version: Version, log: &dyn RtdbLog) -> Result<bool> {
    if !authentic_step::may_have_frame(version.0) { return Ok(false); }
    let Some(packet) = committed(&exact.seal.sealed, database, log)? else { return Ok(false) };
    let Some(frame) = packet.frames().iter().find(|frame| frame.cut.version == version) else { return Ok(false) };
    Ok(authentic_step::cut_frame_matches(compared_frame(exact, &frame.body)?))
}

/// Whether the frame in `body` is the one that `exact` holds. None where its digest is not the sealed one.
fn compared_frame(exact: &ExactRestoreCut, body: &Bytes) -> Result<Option<bool>> {
    let opening = StoredFrame::decode(body)?.opening;
    if opening.header.digest() != exact.seal.frame_digest { return Ok(None); }
    Ok(Some(opening.encode()? == exact.frame))
}

/// Whether `packet` holds the committed first frame of `database`, and that birth forked at `version` and `time_micros`.
fn is_committed_birth(
    packet: &[u8], database: [u8; 16], version: Version, time_micros: Option<i64>, log: &dyn RtdbLog,
) -> Result<bool> {
    let Some(packet) = committed(packet, database, log)? else { return Ok(false) };
    let Some(frame) = packet.frame(Lsn(1)) else { return Ok(false) };
    let header = StoredFrame::decode(&frame.body)?.opening.header;
    // A header that this build does not read is refused as such, not taken for one without a birth.
    header.coordinates()?;
    let Some(fork) = header.birth().and_then(|birth| birth.forked()) else { return Ok(false) };
    let point = fork.point().map(|point| (point.cut.basis.version().0, point.time_micros()));
    Ok(authentic_step::birth_matches(fork.child().0 == database, point, version.0, time_micros))
}

#[cfg(test)]
use rtdb_history::lineage::restore::RestoredCutSeal;

#[cfg(test)]
#[test]
fn the_digest_and_encoded_opening_must_both_match() {
    assert!(!authentic_step::cut_frame_matches(None));
    assert!(!authentic_step::cut_frame_matches(Some(false)));
    assert!(authentic_step::cut_frame_matches(Some(true)));
}

#[cfg(test)]
#[test]
fn a_birth_binds_the_child_version_and_optional_time() {
    let point = Some((4, Some(-1)));
    assert!(authentic_step::birth_matches(true, point, 4, Some(-1)));
    assert!(!authentic_step::birth_matches(false, point, 4, Some(-1)));
    assert!(!authentic_step::birth_matches(true, point, 4, None));
    assert!(!authentic_step::birth_matches(true, point, 5, Some(-1)));
    assert!(authentic_step::birth_matches(true, None, 0, None));
    assert!(!authentic_step::birth_matches(true, None, 0, Some(0)));
}

#[cfg(test)]
#[test]
fn a_structural_restore_record_still_requires_log_evidence() {
    let database = [3; 16];
    let judge = |proof: &RestoreCutProof, version, time| is_authentic(proof, database, Version(version), time, None).unwrap();
    assert!(judge(&RestoreCutProof::Genesis, 0, None));
    assert!(!judge(&RestoreCutProof::Genesis, 1, None));
    let broken_seal = RestoreCutProof::Exact(ExactRestoreCut {
        seal: RestoredCutSeal { frame_digest: [4; 32], sealed: vec![5; 16] },
        frame: Vec::new(),
    });
    assert!(!judge(&broken_seal, 1, Some(0)));
    assert!(!judge(&RestoreCutProof::ForkBirth(Vec::new()), 0, None));
}

#[cfg(test)]
#[test]
fn a_fork_restore_proof_matches_the_folded_version_above_the_birth_lsn() {
    use rtdb_catalog::page_names::database_id;
    use rtdb_catalog::publish::ForkEdge;
    use uuid::Uuid;

    let parent = [1; 16];
    let meta = DbHead::genesis([2; 16])
        .with_edge(ForkEdge { predecessor: database_id(Uuid::from_bytes(parent)), through: rtdb_storage_encoding::coord::Lsn(7), frontier: Version(47), evidence: [0; 32] })
        .with_ancestors(parent, 47, &DbHead::genesis(parent));
    let proof = RestoreCutProof::ForkBirth(Vec::new());

    assert!(matches_folded_basis(&meta, &proof, Version(47), Version(40)));
    assert!(!matches_folded_basis(&meta, &proof, Version(7), Version(40)));
    assert!(!matches_folded_basis(&meta, &proof, Version(46), Version(40)));
    assert!(!matches_folded_basis(&meta, &RestoreCutProof::DeclaredLoss, Version(47), Version(40)));
    assert!(!matches_folded_basis(&DbHead::genesis(parent), &proof, Version(40), Version(40)));
    let successor = meta.succeeding_loss(parent);
    assert!(!matches_folded_basis(&successor, &proof, Version(47), Version(40)));
    assert!(matches_folded_basis(&successor, &RestoreCutProof::DeclaredLoss, Version(47), Version(40)));
    assert!(!matches_folded_basis(&successor, &RestoreCutProof::DeclaredLoss, Version(7), Version(40)));
    assert!(!matches_folded_basis(&successor, &RestoreCutProof::DeclaredLoss, Version(40), Version(40)), "an ancestor's cut decides");

    let replacement = DbHead::genesis([3; 16]).succeeding_loss(parent);
    assert!(!matches_folded_basis(&replacement, &proof, Version(9), Version(9)));
    assert!(matches_folded_basis(&replacement, &RestoreCutProof::DeclaredLoss, Version(9), Version(9)), "its certified cut");
    assert!(!matches_folded_basis(&replacement, &RestoreCutProof::DeclaredLoss, Version(0), Version(9)));
}
