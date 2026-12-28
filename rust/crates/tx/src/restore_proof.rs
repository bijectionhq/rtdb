use rtdb_fold_persisted::history::DbHead;
use rtdb_frame_evidence::frame_facts::FrameFacts;
use rtdb_history::lineage::restore::{ExactRestoreCut, RestoreCutProof};
use rtdb_log::{physical::Replication, sealed_frame::{FrameProof, SealedBirth, SealedFrame}, writer_seal::WriterSeal};
use rtdb_storage_encoding::coord::Version;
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

pub fn authenticates_restore(
    proof: &RestoreCutProof, database: [u8; 16], version: Version, time_micros: Option<i64>, facts: &dyn FrameFacts,
    replication: Replication,
) -> Result<()> {
    let invalid = || Anomaly::from_code(rtdb_history::errors::INVALID_RESTORE, "The restore proof does not bind its surviving cut");
    let authentic = match proof {
        RestoreCutProof::Genesis => authentic_step::is_empty_cut(version.0, time_micros.is_some()),
        RestoreCutProof::Exact(exact) => is_signed_cut(exact, database, version, facts, replication)?,
        RestoreCutProof::ForkBirth(proof) => SealedBirth::authenticates_fork_birth(proof, database, version, time_micros, facts, replication)?,
        RestoreCutProof::DeclaredLoss => true,
    };
    if authentic { Ok(()) } else { Err(invalid()) }
}

/// Whether `exact` holds the signed frame of `database` that ends at `version`. Evidence that does not decode holds none.
fn is_signed_cut(
    exact: &ExactRestoreCut, database: [u8; 16], version: Version, facts: &dyn FrameFacts, replication: Replication,
) -> Result<bool> {
    let (Some(witness), Ok(frame)) = (WriterSeal::decode(&exact.seal.sealed), FrameProof::decode(&exact.frame, replication)) else {
        return Ok(false);
    };
    let sealed = SealedFrame { witness, frame, commit: Default::default() };
    Ok(authentic_step::may_have_frame(version.0)
        && sealed.witness.genesis.log_ref.log.0.to_be_bytes() == database
        && sealed.digest() == exact.seal.frame_digest
        && sealed.home_version(facts)? == version)
}

#[cfg(test)]
use rtdb_history::lineage::restore::RestoredCutSeal;

#[cfg(test)]
#[test]
fn a_structural_restore_record_still_requires_log_evidence() {
    let database = [3; 16];
    let genesis = RestoreCutProof::Genesis;
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    assert!(authenticates_restore(&genesis, database, Version(0), None, facts, Replication::Standard).is_ok());
    assert!(authenticates_restore(&genesis, database, Version(1), None, facts, Replication::Standard).is_err());
    let broken_seal = RestoreCutProof::Exact(ExactRestoreCut {
        seal: RestoredCutSeal { frame_digest: [4; 32], sealed: vec![5; 16] },
        frame: Vec::new(),
    });
    assert!(authenticates_restore(&broken_seal, database, Version(1), Some(0), facts, Replication::Standard).is_err());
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
