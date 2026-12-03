use kernel_history::attest;
use sha2::{Digest, Sha256};

use super::{JournalError, Lsn, Result, StreamId};

pub use kernel_history::attest::stamp::{MemberBound, Stamp, VerifiedStamps, verify_stamps};
pub use kernel_history::attest::{
    Anchor as JournalTrustAnchor, Archive, Authority, Cut, Inclusion, VerifiedArchive,
    VerifiedChain, VerifiedCut, VerifiedLeaf, verify_archive, verify_authority,
};

/// Authenticate the requested prefix against the journal's configured anchor.
pub fn verify_cut(
    anchor: &JournalTrustAnchor,
    stream: StreamId,
    size: Lsn,
    proof: &Cut,
) -> Result<VerifiedCut> {
    let cut = attest::verify_cut(anchor, proof).map_err(|_| JournalError::Corrupted)?;
    if cut.chain().stream() != stream || cut.end() != size {
        return Err(JournalError::Corrupted);
    }
    Ok(cut)
}

/// Authenticate the requested prefix and return the full digest of its genesis.
/// The digest stays fixed as the authority chain advances.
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

/// Verify that the authority chain permanently ended at the requested size.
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

/// Verify a read record at `at` against the previously authenticated cut.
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

#[cfg(test)]
mod tests {
    use kernel_history::{
        JournalId, KeeperId, LinkIndex, Signer,
        attest::{
            Certificate, CertifiedCut, CertifiedLink, Committed, JournalProof, Leaf, Link,
            RosterEntry,
            merkle::{Hasher, Sha256Tree},
            sign_round,
        },
        kernel::{self, LinkKind, Member, Params, QUIET_MIN_MS, Tenure},
    };

    use super::*;

    #[test]
    fn cut_verification_binds_genesis_end_and_the_selected_read_bytes() {
        let payload = b"one committed record";
        let leaf = Leaf::new(payload);
        let root = Sha256Tree::leaf(&leaf.bytes());
        let keys = [1, 2, 3].map(|seed| Signer::from_seed(&[seed; 32]));
        let roster = keys
            .iter()
            .enumerate()
            .map(|(slot, signer)| RosterEntry {
                member: Member {
                    keeper: KeeperId(slot as u128 + 1),
                    key: signer.public_key(),
                },
                zone: format!("zone-{slot}"),
                attestation: None,
            })
            .collect();
        let params = Params {
            n: 3,
            quiet_ms: QUIET_MIN_MS,
            quota_bytes: 4096,
            max_record_bytes: 512,
            max_batch_bytes: 2048,
        };
        let anchor = JournalTrustAnchor::new(JournalId(1), params, roster).unwrap();
        let genesis = kernel::Genesis {
            nonce: 31,
            ..anchor.genesis().clone()
        };
        let stream = genesis.stream_id().unwrap();
        let sign = |statement: Committed| Certificate {
            statement,
            shares: keys[..2]
                .iter()
                .enumerate()
                .flat_map(|(slot, signer)| {
                    sign_round(signer, KeeperId(slot as u128 + 1), &[statement])
                })
                .collect(),
        };
        let certified_link = |index, previous, at, kind, root| {
            let link = Link {
                stream,
                index: LinkIndex(index),
                previous,
                entry: kernel::Link { epoch: 1, at, kind },
            };
            let mut proof = CertifiedLink {
                link,
                root,
                shares: vec![],
            };
            proof.shares = sign(proof.statement().unwrap()).shares;
            proof
        };
        let seal = certified_link(
            1,
            genesis.digest().unwrap(),
            Lsn(0),
            LinkKind::Seal {
                proposal: 1,
                tenure: Tenure::Writer,
            },
            Sha256Tree::empty(),
        );
        let end = certified_link(2, seal.link.digest().unwrap(), Lsn(1), LinkKind::End, root);
        let live_head = Committed {
            size: 1,
            root,
            ..seal.statement().unwrap()
        };
        let end_head = end.statement().unwrap();
        let cut = |links, statement| Cut {
            authority: Authority {
                journal: JournalProof::default(),
                genesis: genesis.clone(),
                links,
            },
            proof: CertifiedCut {
                head: sign(statement),
                end: Lsn(1),
                root,
                path: vec![],
            },
        };
        let live = cut(vec![seal.clone()], live_head);
        let (live_cut, genesis_digest) =
            verify_cut_with_genesis(&anchor, stream, Lsn(1), &live).unwrap();
        assert_eq!(genesis_digest, genesis.digest().unwrap());
        assert_eq!(
            verify_cut_with_genesis(&anchor, stream, Lsn(0), &live),
            Err(JournalError::Corrupted)
        );
        assert_eq!(
            verify_end(&anchor, stream, Lsn(1), &live),
            Err(JournalError::Corrupted)
        );

        let ended = cut(vec![seal, end], end_head);
        let (_, ended_genesis_digest) =
            verify_cut_with_genesis(&anchor, stream, Lsn(1), &ended).unwrap();
        assert_eq!(ended_genesis_digest, genesis_digest);
        let prefix = verify_end(&anchor, stream, Lsn(1), &ended).unwrap();
        assert_ne!(prefix.chain().digest(), live_cut.chain().digest());
        let inclusion = Inclusion {
            cut: ended,
            at: Lsn(1),
            leaf,
            path: vec![],
        };
        let verified = verify_inclusion(&anchor, &prefix, Lsn(1), payload, &inclusion).unwrap();
        assert_eq!(verified.at(), Lsn(1));
        assert_eq!(
            verify_inclusion(&anchor, &prefix, Lsn(1), b"different bytes", &inclusion),
            Err(JournalError::Corrupted)
        );
    }
}
