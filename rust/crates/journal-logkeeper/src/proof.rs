//! Signed history and signed time, verified against a journal's configured
//! anchor. Proofs never carry their own root of trust.

use journal_history::attest;
use sha2::{Digest, Sha256};

use crate::{JournalError, Lsn, Result, StreamId};

pub use journal_history::attest::{
    Anchor as JournalTrustAnchor, AnchorSet, Archive, Authority, Cut, Inclusion, VerifiedArchive,
    VerifiedChain, VerifiedCut, VerifiedLeaf, verify_archive, verify_authority,
};
pub use journal_history::stamp::{MemberBound, Stamp, VerifiedStamps, verify_stamps};

/// Authenticates a prefix of the log `stream` of exactly `size` records.
pub fn verify_cut(
    anchor: &JournalTrustAnchor,
    stream: StreamId,
    size: Lsn,
    proof: &Cut,
) -> Result<VerifiedCut> {
    let cut = attest::verify_cut(anchor, proof).map_err(|_| JournalError::Corrupted)?;
    if cut.chain().log() != stream || cut.end() != size {
        return Err(JournalError::Corrupted);
    }
    Ok(cut)
}

/// Authenticates the requested prefix and returns the full digest of its
/// genesis. The digest stays fixed as the authority chain advances.
pub fn verify_cut_with_genesis(
    anchor: &JournalTrustAnchor,
    stream: StreamId,
    size: Lsn,
    proof: &Cut,
) -> Result<(VerifiedCut, [u8; 32])> {
    let cut = verify_cut(anchor, stream, size, proof)?;
    let digest = proof
        .authority
        .genesis
        .digest()
        .map_err(|_| JournalError::Corrupted)?;
    Ok((cut, digest))
}

/// Verifies that the log permanently ended at `size`.
pub fn verify_end(
    anchor: &JournalTrustAnchor,
    stream: StreamId,
    size: Lsn,
    proof: &Cut,
) -> Result<VerifiedCut> {
    let cut = verify_cut(anchor, stream, size, proof)?;
    if cut.chain().end() != Some(size) {
        return Err(JournalError::Corrupted);
    }
    Ok(cut)
}

/// Verifies a record read at `at` against a previously authenticated cut.
pub fn verify_inclusion(
    anchor: &JournalTrustAnchor,
    cut: &VerifiedCut,
    at: Lsn,
    bytes: &[u8],
    proof: &Inclusion,
) -> Result<VerifiedLeaf> {
    let prefix = &proof.cut.proof;
    if prefix.end != cut.end() || &prefix.root != cut.root() {
        return Err(JournalError::Corrupted);
    }
    let leaf = attest::verify_inclusion(anchor, proof).map_err(|_| JournalError::Corrupted)?;
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if leaf.stream() != cut.chain().stream() || leaf.at() != at || leaf.payload_sha256() != &digest
    {
        return Err(JournalError::Corrupted);
    }
    Ok(leaf)
}
