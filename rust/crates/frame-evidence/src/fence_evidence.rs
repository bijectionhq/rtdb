//! A checkpoint bound to a fence decision or the retirement of an unborn database.

#[path = "fence_evidence_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_evidence_w29_step;

use logkeeper_contract::{Checkpoint, CheckpointEvidence, DurablePoint, EvidenceVerifier};

use crate::{certificate::Invalid, unborn::UnbornFenceReceipt};
use fence_evidence_w29_step as step;

/// Selection contents and digests can identify erased rows. Only the fact
/// that a filter was used survives retirement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkSource {
    pub parent: [u8; 16],
    pub cut: rtdb_value::coord::TerminalCut,
    pub filtered: bool,
}

/// The non-erased portion of a keyed order. The directory key supplies
/// the child. Born members already carry their own source and feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkClaim {
    pub key: [u8; 32],
    pub source: ForkSource,
    pub feed_key: Option<[u8; 32]>,
}

/// A resolution on an authenticated exchange answers only this target.
/// Unlike the hosted wire, the family directory uses fixed-width feed keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkTarget {
    pub child: [u8; 16],
    pub claim: ForkClaim,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkDisposition {
    NeverAdmitted,
    Discarded,
    Spent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publication {
    Excluded,
    Possible,
}

impl ForkTarget {
    /// A spent identity alone cannot rule out a previous attachment.
    /// No conclusion about a different target is available at all.
    pub fn resolve(self, expected: Self, disposition: ForkDisposition) -> Option<Publication> {
        if !step::resolves(self == expected, names_fork(&self.child, &self.claim.source.parent)) { return None; }
        Some(match disposition {
            ForkDisposition::NeverAdmitted | ForkDisposition::Discarded => Publication::Excluded,
            ForkDisposition::Spent => Publication::Possible,
        })
    }
}

fn names_fork(child: &[u8; 16], parent: &[u8; 16]) -> bool {
    step::names_fork(child == parent, *parent == [0; 16], *child == [0; 16])
}

/// Bind the authenticated home to the original request, including the
/// requested feed before replacing an omitted feed with the child id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscardOrder<'a> {
    pub cell: &'a str,
    pub pool: &'a str,
    pub child: [u8; 16],
    pub feed_key: &'a [u8],
    pub retry_key: [u8; 32],
    pub source: ForkSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digests {
    pub reservation: [u8; 32],
    pub decision: [u8; 32],
}

/// A local fence is read from the recovered directory under its family
/// lock. It never presents bytes purporting to be a Logkeeper receipt.
pub enum DiscardFence<'a> {
    LocalUnborn(ForkClaim),
    RetiredUnborn(&'a [u8]),
    Ended { head_version: u64, position: u64, unreadable_by: i64, birth: DiscardBirth },
}

pub enum DiscardBirth {
    BeforeSeal,
    Sealed { filtered: bool },
    Control { source: ForkSource, first_frame: u64 },
}

/// Structural admission of an already authenticated reply. The hosted
/// caller opens the signed birth, the local caller opens the native closure.
#[derive(Debug)]
pub struct AdmittedDiscard<'a>(DiscardOrder<'a>);

impl<'a> AdmittedDiscard<'a> {
    pub fn order(&self) -> DiscardOrder<'a> { self.0 }
}

impl<'a> DiscardOrder<'a> {
    pub fn digests(&self) -> Digests {
        use sha2::{Digest, Sha256};
        let stamp = self.source.cut.time_micros;
        let reservation: [u8; 32] = Sha256::new()
            .chain_update(b"rtdb/fork-reservation/v2\0")
            .chain_update((self.cell.len() as u64).to_be_bytes())
            .chain_update(self.cell.as_bytes())
            .chain_update((self.pool.len() as u64).to_be_bytes())
            .chain_update(self.pool.as_bytes())
            .chain_update(self.source.parent)
            .chain_update(self.source.cut.position.to_be_bytes())
            .chain_update([u8::from(stamp.is_some())])
            .chain_update(stamp.unwrap_or_default().to_be_bytes())
            .chain_update([u8::from(self.source.filtered)])
            .chain_update(self.child)
            .chain_update(self.feed_key)
            .chain_update(self.retry_key)
            .finalize()
            .into();
        let decision = Sha256::new()
            .chain_update(b"rtdb/fork-discard/v2\0")
            .chain_update(reservation)
            .finalize()
            .into();
        Digests { reservation, decision }
    }

    pub fn admit(self, supplied: Digests, fence: DiscardFence<'_>) -> Result<AdmittedDiscard<'a>, Invalid> {
        if !self.stands(supplied) { return Err(Invalid::Identity); }
        match fence {
            DiscardFence::LocalUnborn(claim) => self.require_claim(claim)?,
            DiscardFence::RetiredUnborn(bytes) => verify_unborn(
                bytes, self.cell, self.pool, self.child, rtdb_domain::birth::feed_key(self.feed_key, &self.child),
                supplied.reservation, supplied.decision,
            )?,
            DiscardFence::Ended { head_version, position, unreadable_by, birth } => require_ended(&rtdb_domain::birth::EndedFork {
                head_version, position, unreadable_by, parent_cut: self.source.cut.position, birth: self.ended_birth(birth)?,
            })?,
        }
        Ok(AdmittedDiscard(self))
    }

    fn stands(&self, supplied: Digests) -> bool {
        step::order_stands(
            self.cell.is_empty(), self.pool.is_empty(), names_fork(&self.child, &self.source.parent), supplied == self.digests(),
        )
    }

    fn require_claim(&self, claim: ForkClaim) -> Result<(), Invalid> {
        let own_feed = claim.feed_key.as_ref().map(|feed| feed.as_slice() == self.feed_key);
        if !step::claim_answers(claim.key == self.retry_key, claim.source == self.source, own_feed) { return Err(Invalid::Identity); }
        Ok(())
    }

    /// The birth that the fence tells of, under what the order inherits. A control frame names its own source.
    fn ended_birth(&self, birth: DiscardBirth) -> Result<rtdb_domain::birth::EndedBirth, Invalid> {
        use rtdb_domain::birth::EndedBirth;
        let inherits_all = !self.source.filtered;
        Ok(match birth {
            DiscardBirth::BeforeSeal => EndedBirth::BeforeSeal,
            DiscardBirth::Sealed { filtered } => EndedBirth::Sealed { inherits_all, filtered },
            DiscardBirth::Control { source, first_frame } => {
                if source != self.source { return Err(Invalid::Identity); }
                EndedBirth::Control { inherits_all, filtered: source.filtered, first_frame }
            }
        })
    }
}

fn require_ended(ended: &rtdb_domain::birth::EndedFork) -> Result<(), Invalid> {
    if !rtdb_domain::birth::ended_as_ordered(ended) { return Err(Invalid::Identity); }
    Ok(())
}

/// Open the exact head-slot receipt under the reservation that the caller ordered.
/// The wire names the pool within the cell. The receipt carries its storage domain too.
pub fn verify_unborn(
    bytes: &[u8], cell: &str, pool: &str, child: [u8; 16], feed_key: &[u8],
    reservation: [u8; 32], decision: [u8; 32],
) -> Result<(), Invalid> {
    let fence = UnbornFenceReceipt::decode(bytes).ok_or(Invalid::Malformed)?;
    if fence.bytes() != bytes
        || fence.child.cell.as_str() != cell
        || fence.child.pool.name.as_str() != pool
        || fence.child.db.into_bytes() != child
        || fence.feed_key.as_bytes() != feed_key
        || fence.reservation != reservation
        || fence.decision != decision
    {
        return Err(Invalid::Identity);
    }
    Ok(())
}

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
    use logkeeper_contract::{
        ClusterId, ED25519, FeedKey, FenceCertificate, GroupId, IdentitySignature, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn, Member, NO_ROOT, NodeId,
        OwnerGroup, Predecessor, ScopeId, SegmentGenesis, Signer, StoreIncarnation, Zone,
    };
    use rtdb_domain::placement::{PoolId, Scope};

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
            feed_key: FeedKey::for_log(log_ref.log),
            writer: [1; 32],
            writer_node: NodeId(1),
            writer_binding: IdentitySignature::new(Vec::new(), ED25519, Vec::new()).unwrap(),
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

    #[test]
    fn only_a_resolution_for_the_exact_target_can_exclude_publication() {
        let source = ForkSource {
            parent: [1; 16], filtered: true, cut: rtdb_value::coord::TerminalCut { position: 3, time_micros: Some(0) },
        };
        let claim = ForkClaim { key: [2; 32], source, feed_key: Some([3; 32]) };
        let target = ForkTarget { child: [4; 16], claim };
        assert_eq!(target.resolve(target, ForkDisposition::Spent), Some(Publication::Possible));
        for disposition in [ForkDisposition::NeverAdmitted, ForkDisposition::Discarded] {
            assert_eq!(target.resolve(target, disposition), Some(Publication::Excluded));
            let other = ForkClaim { source: ForkSource { filtered: false, ..source }, ..claim };
            assert_eq!(target.resolve(ForkTarget { claim: other, ..target }, disposition), None);
        }
        let order = DiscardOrder {
            cell: "cell", pool: "pool", child: target.child, feed_key: &[3; 32], retry_key: claim.key, source,
        };
        let digests = order.digests();
        let mut changed = order;
        changed.source.cut.time_micros = None;
        assert!(order.admit(digests, DiscardFence::LocalUnborn(claim)).is_ok());
        assert!(changed.admit(digests, DiscardFence::LocalUnborn(claim)).is_err());
        assert!(changed.admit(changed.digests(), DiscardFence::LocalUnborn(claim)).is_err());
        assert!(order.admit(digests, DiscardFence::RetiredUnborn(&digests.decision)).is_err());
        let ended = |birth| DiscardFence::Ended { head_version: 1, position: 5, unreadable_by: 6, birth };
        let control = |first_frame| ended(DiscardBirth::Control { source, first_frame });
        assert_eq!(order.admit(digests, control(4)).unwrap().order(), order);
        assert!(order.admit(digests, control(3)).is_err());
        assert!(order.admit(digests, ended(DiscardBirth::BeforeSeal)).is_err());
        assert!(order.admit(digests, ended(DiscardBirth::Sealed { filtered: false })).is_err());
    }

    #[test]
    fn unborn_retirement_requires_the_whole_original_reservation() {
        let name = |text: &str| text.to_owned();
        let fence = UnbornFenceReceipt {
            child: Scope {
                cell: name("cell").try_into().unwrap(),
                pool: PoolId::new(name("domain").try_into().unwrap(), name("pool").try_into().unwrap()),
            }.db(uuid::Uuid::from_u128(7)),
            feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
            reservation: [1; 32],
            decision: [2; 32],
        };
        let bytes = fence.bytes();
        let check = |cell: &str, pool: &str, child: u128, key: &[u8], reservation, decision| {
            verify_unborn(&bytes, cell, pool, child.to_be_bytes(), key, reservation, decision)
        };
        assert!(check("cell", "pool", 7, b"reserved", [1; 32], [2; 32]).is_ok());
        assert!(check("other", "pool", 7, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "other", 7, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 8, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"other", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"reserved", [9; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"reserved", [1; 32], [9; 32]).is_err());
    }
}
