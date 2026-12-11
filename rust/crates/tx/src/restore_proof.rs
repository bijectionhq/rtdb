use rtdb_history::lineage::restore::RestoreCutProof;
use rtdb_log::{sealed_frame::{FrameProof, SealedBirth, SealedFrame}, writer_seal::WriterSeal};
use rtdb_value::coord::Version;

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
