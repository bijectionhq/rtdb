use rtdb_fold_persisted::history::DbHead;
use rtdb_history::lineage::restore::RestoreCutProof;
use rtdb_log::{sealed_frame::{FrameProof, SealedBirth, SealedFrame}, writer_seal::WriterSeal};
use rtdb_value::coord::Version;

pub(crate) fn matches_folded_basis(meta: &DbHead, proof: &RestoreCutProof, version: Version) -> bool {
    match proof {
        RestoreCutProof::ForkBirth(_) => meta.succeeds_loss().is_none()
            && meta.inherited_birth_version() == Some(version),
        RestoreCutProof::DeclaredLoss => meta.succeeds_loss().is_some()
            && version == meta.inherited_birth_version().unwrap_or_default(),
        _ => true,
    }
}

pub fn authenticates_restore(proof: &RestoreCutProof, database: [u8; 16], version: Version, time_micros: Option<i64>) -> bool {
    match proof {
        RestoreCutProof::Genesis => version == Version(0) && time_micros.is_none(),
        RestoreCutProof::Exact(exact) => {
            let (Some(witness), Ok(frame)) = (WriterSeal::decode(&exact.seal.sealed), FrameProof::decode(&exact.frame)) else {
                return false;
            };
            let sealed = SealedFrame { witness, frame };
            version != Version(0)
                && sealed.witness.genesis.db.db.0.to_be_bytes() == database
                && sealed.digest() == exact.seal.frame_digest
                && sealed.version().is_ok_and(|bound| bound == version)
        }
        RestoreCutProof::ForkBirth(proof) => SealedBirth::authenticates_fork_birth(proof, database, version.0, time_micros),
        RestoreCutProof::DeclaredLoss => true,
    }
}

#[cfg(test)]
use rtdb_history::lineage::restore::{ExactRestoreCut, RestoredCutSeal};

#[cfg(test)]
#[test]
fn a_structural_restore_record_still_requires_log_evidence() {
    let database = [3; 16];
    let genesis = RestoreCutProof::Genesis;
    assert!(authenticates_restore(&genesis, database, Version(0), None));
    assert!(!authenticates_restore(&genesis, database, Version(1), None));
    let broken_seal = RestoreCutProof::Exact(ExactRestoreCut {
        seal: RestoredCutSeal { frame_digest: [4; 32], sealed: vec![5; 16] },
        frame: Vec::new(),
    });
    assert!(!authenticates_restore(&broken_seal, database, Version(1), Some(0)));
}

#[cfg(test)]
#[test]
fn a_fork_restore_proof_matches_the_folded_version_above_the_birth_lsn() {
    use rtdb_fold_persisted::catalog::{database_id, publish::ForkEdge};
    use uuid::Uuid;

    let parent = [1; 16];
    let meta = DbHead::genesis([2; 16])
        .with_edge(ForkEdge { predecessor: database_id(Uuid::from_bytes(parent)), through: rtdb_value::coord::Lsn(7), evidence: [0; 32] })
        .with_ancestors(parent, 47, &DbHead::genesis(parent));
    let proof = RestoreCutProof::ForkBirth(Vec::new());

    assert!(matches_folded_basis(&meta, &proof, Version(47)));
    assert!(!matches_folded_basis(&meta, &proof, Version(7)));
    assert!(!matches_folded_basis(&meta, &proof, Version(46)));
    let successor = meta.succeeding_loss(parent);
    assert!(!matches_folded_basis(&successor, &proof, Version(47)));
    assert!(matches_folded_basis(&successor, &RestoreCutProof::DeclaredLoss, Version(47)));
    assert!(!matches_folded_basis(&successor, &RestoreCutProof::DeclaredLoss, Version(7)));
}
