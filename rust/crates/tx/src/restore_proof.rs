use rtdb_format::log_record::restore::RestoreCutProof;
use rtdb_log::{scoped_head::DeclaredLossBasis, sealed_frame::SealedBirth, writer_seal::WriterSeal};

pub fn authenticates_restore(proof: &RestoreCutProof, database: [u8; 16], position: u64, time_micros: Option<i64>) -> bool {
    match proof {
        RestoreCutProof::Genesis => position == 0 && time_micros.is_none(),
        RestoreCutProof::Exact(exact) => WriterSeal::authenticates_exact(&exact.sealed, database, position),
        RestoreCutProof::ForkBirth(proof) => SealedBirth::authenticates_fork_birth(proof, database, position, time_micros),
        RestoreCutProof::DeclaredLoss(loss) => loss.predecessor != database
            && DeclaredLossBasis::covers_bytes(loss.predecessor, &loss.basis, position),
    }
}

#[cfg(test)]
use rtdb_format::log_record::restore::RestoredCutSeal;

#[cfg(test)]
#[test]
fn a_structural_restore_record_still_requires_log_evidence() {
    let database = [3; 16];
    let genesis = RestoreCutProof::Genesis;
    assert!(authenticates_restore(&genesis, database, 0, None));
    assert!(!authenticates_restore(&genesis, database, 1, None));
    let broken_seal = RestoreCutProof::Exact(RestoredCutSeal { frame_digest: [4; 32], sealed: vec![5; 16] });
    assert!(!authenticates_restore(&broken_seal, database, 1, Some(0)));
}
