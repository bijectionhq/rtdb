//! A checkpoint bound to a fence decision or the retirement of an unborn database.

#[path = "fence_evidence_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_evidence_w29_step;

use {logkeeper_contract::{Checkpoint, CheckpointEvidence, EvidenceVerifier}, logkeeper_proto::DurablePoint};

use crate::certificate::Invalid;
use fence_evidence_w29_step as step;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceClaim {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub through: u64,
    pub chain: [u8; 32],
}

/// A canonical checkpoint matching the supplied decision coordinates.
/// This structural binding alone makes no assertion about the signers.
#[derive(Debug)]
pub struct FencedCheckpoint(Checkpoint);

impl FencedCheckpoint {
    pub fn bind(claim: FenceClaim, writer_epoch: u64, bytes: &[u8]) -> Result<Self, Invalid> {
        let checkpoint = Checkpoint::decode(bytes).ok_or(Invalid::Malformed)?;
        if !step::checkpoint_matches(
            (claim.writer_epoch, u128::from_be_bytes(claim.database), claim.through),
            (writer_epoch, checkpoint.log_ref.log.0, checkpoint.through.0),
            checkpoint.bytes() == bytes, matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }),
            checkpoint.genesis().log_ref == checkpoint.log_ref, checkpoint.chain == claim.chain,
        ) {
            return Err(Invalid::Seal);
        }
        Ok(Self(checkpoint))
    }

    /// Whether a parked head that states `opaque_root_digest` and carries `proof` ([`durable_point_bytes`]) stands on this
    /// very fence. Bytes that are no such proof bind nothing, and neither does a checkpoint without a root.
    pub fn binds_head(&self, opaque_root_digest: &[u8], proof: &[u8]) -> bool {
        step::head_matches(self.0.has_root(), opaque_root_digest, &self.0.opaque_root_digest, proof, || self.0.bytes())
    }

    pub fn into_checkpoint(self) -> Checkpoint {
        self.0
    }
}

/// The proof of a head as RTDB's wire carries it, in the form of Logkeeper's head record: a zero for the empty log, or a one
/// and the canonical bytes of the checkpoint.
pub fn durable_point_bytes(point: &DurablePoint) -> Vec<u8> {
    match point {
        DurablePoint::Empty => step::point_bytes(None),
        DurablePoint::Checkpoint(checkpoint) => step::point_bytes(Some(&checkpoint.bytes())),
    }
}

/// A bound checkpoint authenticated under the caller's trusted cell identities.
/// Keepers certify the position and chain. RTDB supplies the epoch separately.
#[derive(Debug)]
pub struct VerifiedFence(Checkpoint);

impl VerifiedFence {
    pub fn verify(
        cell: &str, identities: &dyn EvidenceVerifier, claim: FenceClaim, writer_epoch: u64, bytes: &[u8],
    ) -> Result<Self, Invalid> {
        let checkpoint = FencedCheckpoint::bind(claim, writer_epoch, bytes)?.into_checkpoint();
        if checkpoint.log_ref.cluster.as_str() != cell {
            return Err(Invalid::Identity);
        }
        checkpoint.verify_evidence(identities).map_err(|_| Invalid::Seal)?;
        Ok(Self(checkpoint))
    }

    pub fn cell(&self) -> &str {
        self.0.log_ref.cluster.as_str()
    }

    pub(crate) fn anchor(&self) -> (u128, u64) {
        (self.0.genesis().id().0, self.0.through.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use {logkeeper_contract::{
    ClusterId, ED25519, FenceCertificate, GroupId, IdentitySignature, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn, Member, NO_ROOT,
    NodeId, OwnerGroup, ScopeId, Signer, StoreIncarnation, Zone,
}, logkeeper_proto::{Predecessor, SegmentGenesis}};
    use rtdb_domain::placement::{PoolId, Scope};
    use rtdb_domain::birth::FeedKey;

    fn parked(through: u64) -> Checkpoint {
        let log_ref = LogRef {
            cluster: ClusterId::new("cell").unwrap(),
            owner: GroupId::new(ScopeId::new("domain").unwrap(), OwnerGroup::new("pool").unwrap()),
            log: LogId(7),
        };
        let genesis = SegmentGenesis {
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: log_ref.clone(),
            writer: [1; 32],
            writer_node: NodeId(1),
            writer_binding: IdentitySignature::new(logkeeper_contract::SignerCredential::CertChain(Vec::new()), ED25519, Vec::new()).unwrap(),
            segment_key: Signer::from_seed(&[5; 32]).public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: [2; 32] },
            members: (1..=3).map(|n| Member {
                keeper: KeeperId(n), zone: Zone::new(format!("z{n}")).unwrap(), store: StoreIncarnation::volatile(KeeperId(n)),
            }).collect(),
            nonce: 1,
            last_allowed: Lsn(100),
        };
        Checkpoint {
            log_ref, through: Lsn(through), chain: [3; 32], opaque_root_digest: [4; 32],
            evidence: CheckpointEvidence::Sealed {
                genesis: genesis.header(), fence_certificate: FenceCertificate { replies: Vec::new() }, tip: None,
            },
        }
    }

    fn proof_of(checkpoint: Checkpoint) -> Vec<u8> { durable_point_bytes(&DurablePoint::Checkpoint(Box::new(checkpoint))) }

    #[test]
    fn durable_points_use_distinct_tags_and_the_complete_checkpoint() {
        assert_eq!(durable_point_bytes(&DurablePoint::Empty), [0]);
        let checkpoint = parked(9);
        let mut bytes = vec![1];
        bytes.extend(checkpoint.bytes());
        assert_eq!(proof_of(checkpoint), bytes);
    }

    #[test]
    fn a_fence_requires_the_claimed_cut_and_a_live_writer_epoch() {
        let checkpoint = parked(9);
        let bytes = checkpoint.bytes();
        let claim = FenceClaim { database: 7u128.to_be_bytes(), writer_epoch: 2, through: 9, chain: checkpoint.chain };
        assert!(FencedCheckpoint::bind(claim, 2, &bytes).is_ok());
        for (claim, epoch) in [
            (claim, 1),
            (FenceClaim { writer_epoch: 0, ..claim }, 0),
            (FenceClaim { database: 8u128.to_be_bytes(), ..claim }, 2),
            (FenceClaim { through: 8, ..claim }, 2),
            (FenceClaim { chain: [5; 32], ..claim }, 2),
        ] {
            assert!(matches!(FencedCheckpoint::bind(claim, epoch, &bytes), Err(Invalid::Seal)));
        }
    }

    #[test]
    fn a_fence_binds_the_head_that_carries_its_own_checkpoint_and_root() {
        let fence = FencedCheckpoint(parked(9));
        assert!(fence.binds_head(&[4; 32], &proof_of(parked(9))));
    }

    #[test]
    fn a_fence_binds_no_head_of_another_root() {
        let fence = FencedCheckpoint(parked(9));
        for digest in [&[5; 32][..], &[4; 31], &[]] { assert!(!fence.binds_head(digest, &proof_of(parked(9)))); }
        // The proof names the other root too, so only the fence disagrees.
        assert!(!fence.binds_head(&[5; 32], &proof_of(Checkpoint { opaque_root_digest: [5; 32], ..parked(9) })));
        let bare = || Checkpoint { opaque_root_digest: NO_ROOT, ..parked(9) };
        assert!(!FencedCheckpoint(bare()).binds_head(&NO_ROOT, &proof_of(bare())), "a bare seal names no root to stand on");
    }

    #[test]
    fn a_fence_binds_no_head_with_another_checkpoint() {
        let fence = FencedCheckpoint(parked(9));
        for other in [parked(8), Checkpoint { chain: [6; 32], ..parked(9) }] {
            assert!(!fence.binds_head(&[4; 32], &proof_of(other)));
        }
        assert!(!fence.binds_head(&[4; 32], &durable_point_bytes(&DurablePoint::Empty)));
    }

    #[test]
    fn a_fence_binds_no_head_with_a_malformed_proof() {
        let fence = FencedCheckpoint(parked(9));
        let proof = proof_of(parked(9));
        let trailing = [proof.as_slice(), &[0]].concat();
        let retagged = [&[2][..], &proof[1..]].concat();
        for malformed in [&[][..], &[1], &proof[1..], &proof[..proof.len() - 1], trailing.as_slice(), retagged.as_slice()] {
            assert!(!fence.binds_head(&[4; 32], malformed));
        }
    }

}
