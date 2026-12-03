use journal_history::{JournalId, attest};
use sha2::{Digest, Sha256};

use super::{Genesis, JournalError, Lsn, Result, StreamId};

pub use journal_history::attest::{
    Anchor as JournalTrustAnchor, AnchorSet, Archive, Authority, Cut, Inclusion, VerifiedArchive,
    VerifiedChain, VerifiedCut, VerifiedLeaf, verify_archive, verify_authority,
};
pub use journal_history::stamp::{
    MemberBound, Stamp, VerifiedStamps, verify_stamps, verify_stamps_any,
};

/// Authenticate a cut at a virtual position through the preceding segment authorities.
/// The caller supplies the configured regional anchor set. Each authority names its journal in that set.
/// Supply the predecessors in order from the first segment to the segment before `proof`.
/// The predecessor list is empty for a first-segment cut.
pub fn verify_cut(
    anchors: &AnchorSet,
    log: StreamId,
    size: Lsn,
    predecessors: &[Authority],
    proof: &Cut,
) -> Result<VerifiedCut> {
    let mut previous = None;
    for authority in predecessors {
        let segment = authority
            .genesis
            .stream_id()
            .map_err(|_| JournalError::Corrupted)?;
        previous = Some(
            attest::verify_successor(anchors, previous.as_ref(), segment, authority)
                .map_err(|_| JournalError::Corrupted)?,
        );
    }
    let anchor = journal_anchor(anchors, proof.authority.genesis.journal)?;
    let cut = attest::verify_cut(anchor, proof).map_err(|_| JournalError::Corrupted)?;
    let chain = cut.chain();
    if chain.log() != log || cut.end() != size {
        return Err(JournalError::Corrupted);
    }
    match previous {
        Some(previous) => attest::chain_link_ok(&previous, chain.genesis(), anchors)
            .map_err(|_| JournalError::Corrupted)?,
        None if chain.genesis().prev.is_some() => return Err(JournalError::Corrupted),
        None => {}
    }
    Ok(cut)
}

/// Return the full digest of the virtual log's authenticated root genesis.
pub fn verify_cut_with_genesis(
    anchors: &AnchorSet,
    log: StreamId,
    size: Lsn,
    predecessors: &[Authority],
    proof: &Cut,
) -> Result<(VerifiedCut, [u8; 32])> {
    let (cut, root) = verify_cut_with_root(anchors, log, size, predecessors, proof)?;
    Ok((cut, Sha256::digest(root.bytes()).into()))
}

/// Return the canonical genesis that authenticated the virtual log's identity.
pub fn verify_cut_with_root(
    anchors: &AnchorSet,
    log: StreamId,
    size: Lsn,
    predecessors: &[Authority],
    proof: &Cut,
) -> Result<(VerifiedCut, Genesis)> {
    let cut = verify_cut(anchors, log, size, predecessors, proof)?;
    let first = predecessors.first().unwrap_or(&proof.authority);
    let root = first.genesis.root().ok_or(JournalError::Corrupted)?;
    Ok((cut, root))
}

/// Verify that the virtual log ended at the requested size.
pub fn verify_end(
    anchors: &AnchorSet,
    log: StreamId,
    size: Lsn,
    predecessors: &[Authority],
    proof: &Cut,
) -> Result<VerifiedCut> {
    let cut = verify_cut(anchors, log, size, predecessors, proof)?;
    if cut.chain().ended() != Some(size) {
        return Err(JournalError::Corrupted);
    }
    Ok(cut)
}

/// Verify the exact selected record against its previously authenticated segment cut.
pub fn verify_inclusion(
    anchors: &AnchorSet,
    cut: &VerifiedCut,
    at: Lsn,
    bytes: &[u8],
    proof: &Inclusion,
) -> Result<VerifiedLeaf> {
    let prefix = &proof.cut.proof;
    if prefix.end != cut.end() || &prefix.root != cut.root() {
        return Err(JournalError::Corrupted);
    }
    let anchor = journal_anchor(anchors, cut.chain().journal())?;
    let leaf = attest::verify_inclusion(anchor, proof).map_err(|_| JournalError::Corrupted)?;
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if leaf.stream() != cut.chain().stream() || leaf.at() != at || leaf.payload_sha256() != &digest
    {
        return Err(JournalError::Corrupted);
    }
    Ok(leaf)
}

fn journal_anchor(anchors: &AnchorSet, journal: JournalId) -> Result<&JournalTrustAnchor> {
    anchors.get(journal).ok_or(JournalError::Corrupted)
}

#[cfg(test)]
#[path = "proof_tests.rs"]
mod tests;
