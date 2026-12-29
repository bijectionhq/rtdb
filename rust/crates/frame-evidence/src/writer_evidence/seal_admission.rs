//! The genesis and checkpoint supply the identity, bounds and key for a seal.
//! The packet_cover area models header identity and checks admission for any callable seed and signature functions.

#![allow(unexpected_cfgs)]

use {logkeeper_contract::{
    BatchSeal, Checkpoint, CheckpointEvidence, Digest32, Lsn, SegmentHeader, SegmentId, SignKind,
}, logkeeper_proto::SegmentGenesis};
use super::{SealVerificationError, VerifiedSeal};

#[cfg(all(verus_keep_ghost, packet_cover_model))]
use super::{at_checkpoint, shown, unshown};
#[cfg(all(verus_keep_ghost, packet_cover_model))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, packet_cover_model))]
verus! {
/// What `VerifiedSeal::verify` answers. The segment is one that `identify` names for this genesis, and the key, the base
/// and the cutoff are those of the genesis.
pub open spec fn checked_under<
    I: Fn(&SegmentGenesis) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
>(
    genesis: &SegmentGenesis, seal: &BatchSeal, out: Result<VerifiedSeal, SealVerificationError>,
    identify: I, initial: C, verify: F,
) -> bool {
    exists|segment: SegmentId| #[trigger] identify.ensures((genesis,), segment) && match out {
        Ok(verified) => {
            &&& verified.value() == *seal && verified.tip().segment == segment
            &&& shown(seal, segment, genesis.base, genesis.last_allowed, &genesis.segment_key, initial, verify)
        },
        Err(SealVerificationError::BadSignature) => seal.verification(segment, &genesis.segment_key, verify, false),
        Err(SealVerificationError::BadSpan) =>
            !seal.fits(genesis.base, genesis.last_allowed) || seal.different_seed(genesis.base, segment, initial),
    }
}

/// The batch that a committed checkpoint ends with. A fenced one names none here.
pub open spec fn committed_batch(checkpoint: &Checkpoint) -> Option<&BatchSeal> {
    match &checkpoint.evidence {
        CheckpointEvidence::Committed { batch_seal, .. } => Some(batch_seal),
        CheckpointEvidence::Sealed { .. } => None,
    }
}

/// What `VerifiedSeal::for_checkpoint` answers: whether the seal is shown under the checkpoint's own header, and is the
/// packet at its cut.
pub open spec fn opened_under<
    I: Fn(&SegmentHeader) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
>(
    seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn, out: bool, identify: I, initial: C, verify: F,
) -> bool {
    let header = checkpoint.header();
    exists|kept: VerifiedSeal| #[trigger] identify.ensures((&header,), kept.tip().segment) && kept.value() == *seal && {
        let cut = at_checkpoint(kept, at, checkpoint.through, checkpoint.chain, committed_batch(checkpoint));
        if out {
            cut && shown(seal, kept.tip().segment, header.base, header.last_allowed, &header.segment_key, initial, verify)
        } else {
            !cut || unshown(seal, kept.tip().segment, header.base, header.last_allowed, &header.segment_key, initial, verify)
        }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, packet_cover_model), verus_verify)]
impl VerifiedSeal {
    /// Check a seal under the genesis of its segment: the segment, the key, the base and the cutoff are all the genesis's.
    #[cfg_attr(all(verus_keep_ghost, packet_cover_model), verus_spec(out =>
        requires
            forall|segment: SegmentId| #[trigger] chain_base.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &genesis.segment_key, verify_signature),
        ensures checked_under(genesis, seal, out, SegmentGenesis::id, chain_base, verify_signature),
    ))]
    pub(in super::super) fn verify_with<
        C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(genesis: &SegmentGenesis, seal: &BatchSeal, chain_base: C, verify_signature: F) -> Result<Self, SealVerificationError> {
        Self::verified_by(genesis, seal, SegmentGenesis::id, chain_base, verify_signature)
    }

    #[cfg_attr(all(verus_keep_ghost, packet_cover_model), verus_spec(out =>
        requires
            identify.requires((genesis,)),
            forall|segment: SegmentId| #[trigger] initial.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &genesis.segment_key, verify),
        ensures checked_under(genesis, seal, out, identify, initial, verify),
    ))]
    fn verified_by<
        I: Fn(&SegmentGenesis) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(genesis: &SegmentGenesis, seal: &BatchSeal, identify: I, initial: C, verify: F) -> Result<Self, SealVerificationError> {
        let segment = identify(genesis);
        #[cfg(all(verus_keep_ghost, packet_cover_model))]
        proof! { assert(seal.can_verify(segment, &genesis.segment_key, verify)); }
        Self::checked(segment, genesis.base, genesis.last_allowed, &genesis.segment_key, seal, initial, verify)
    }

    /// Authenticate a retained packet under the checkpoint header and
    /// compare its complete batch identity when the cut is committed.
    /// Callers separately authenticate the checkpoint itself.
    #[cfg_attr(all(verus_keep_ghost, packet_cover_model), verus_spec(out =>
        requires
            forall|segment: SegmentId| #[trigger] chain_base.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &checkpoint.header().segment_key, verify_signature),
        ensures opened_under(seal, checkpoint, at, out, SegmentHeader::id, chain_base, verify_signature),
    ))]
    pub(in super::super) fn for_checkpoint_with<
        C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn, chain_base: C, verify_signature: F) -> bool {
        Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)
    }

    #[cfg_attr(all(verus_keep_ghost, packet_cover_model), verus_spec(out =>
        requires
            identify.requires((&checkpoint.header(),)),
            forall|segment: SegmentId| #[trigger] initial.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &checkpoint.header().segment_key, verify),
        ensures opened_under(seal, checkpoint, at, out, identify, initial, verify),
    ))]
    fn opens_by<
        I: Fn(&SegmentHeader) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn, identify: I, initial: C, verify: F) -> bool {
        let header = checkpoint.genesis();
        let committed = match &checkpoint.evidence {
            CheckpointEvidence::Committed { batch_seal, .. } => Some(batch_seal),
            CheckpointEvidence::Sealed { .. } => None,
        };
        let segment = identify(header);
        #[cfg(all(verus_keep_ghost, packet_cover_model))]
        proof! {
            let kept = VerifiedSeal { segment, seal: *seal };
            assert(kept.tip().segment == segment);
            assert(identify.ensures((&checkpoint.header(),), kept.tip().segment));
            assert(seal.can_verify(segment, &header.segment_key, verify));
        }
        Self::checked_for_checkpoint(
            segment, header.base, header.last_allowed, &header.segment_key, seal,
            at, checkpoint.through, &checkpoint.chain, committed, initial, verify,
        )
    }
}
