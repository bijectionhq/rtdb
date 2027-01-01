//! Shared checks of a writer's segment, signed batches, and frame openings.

use logkeeper_contract::{BatchSeal, Checkpoint, Digest32, Lsn, MAX_APPEND_RECORDS, Replication, SegmentGenesis, SegmentId, chain_base};

use crate::{errors::Invalid, frame_header::{FrameHeader, FrameOpening, malformed}};

/// R79 §3.2: the domain-separated SHA-256 of a segment's canonical genesis bytes.
pub fn segment_genesis_digest(genesis: &[u8]) -> Digest32 {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new_with_prefix(b"rtdb/owner-genesis/v1\0");
    hash.update(genesis);
    hash.finalize().into()
}

// `frame_header::placement::open_receipt` states the batch limit as a number, because its proof mounts that file alone.
const _: () = assert!(MAX_APPEND_RECORDS == 4096);

/// Where a frame sits in its batch, beside every tag that the batch's seal folds. Logkeeper signs one sequential digest of
/// a batch's tags and keeps no inclusion path, so a frame opens against its seal only with all the tags of its batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchOpening {
    pub index: u64,
    pub tags: Vec<[u8; 32]>,
}

impl BatchOpening {
    /// The opening of the only frame of its batch.
    pub fn alone(tag: Digest32) -> Self { Self { index: 0, tags: vec![tag] } }

    /// The fields of wire evidence. Refuses more tags than one batch can hold. Decoding verifies nothing.
    pub fn decode<S: AsRef<[u8]>>(index: u64, tags: &[S]) -> Result<Self, Invalid> {
        if !check::tag_count_fits(tags.len(), MAX_APPEND_RECORDS) { return Err(Invalid::Malformed); }
        let tags = tags.iter().map(|tag| tag.as_ref().try_into().map_err(|_| Invalid::Malformed)).collect::<Result<_, _>>()?;
        Ok(Self { index, tags })
    }

    /// Whether `commitment` is the tag at this index and the tags fold to the seal's batch digest. The caller
    /// authenticates the seal and binds the position separately.
    pub fn opens(&self, seal: &BatchSeal, commitment: &Digest32) -> bool {
        check::opens_tag(self.index, &self.tags, commitment, |tags| seal.matches_tag_slice(tags))
    }
}

impl FrameOpening {
    /// Checks the writer's seal and the appended `payload` carrying this opening at the supplied position in the named segment.
    /// Logkeeper folds `opaque_tag(payload)` into `BatchSeal.batch_digest`, so `payload` must decode to this exact opening
    /// for `genesis`'s database and `at`.
    pub fn matches_seal(
        &self, genesis: &SegmentGenesis, seal: &BatchSeal, at: Lsn, payload: &bytes::Bytes, path: &BatchOpening,
        replication: logkeeper_contract::Replication,
    ) -> rtdb_value::error::Result<bool> {
        let Ok(parsed) = crate::stored_frame::AppendedPayload::decode(payload) else { return Ok(false); };
        if !self.header.payload_step(
            u128::from_be_bytes(parsed.database), genesis.log_ref.log.0,
            parsed.at, rtdb_storage_encoding::coord::Lsn(at.0), parsed.stored.opening == *self, parsed.version,
        ) {
            return Ok(false);
        }
        canonical_header(&self.header)?;
        let tag = crate::stored_frame::opaque_tag(payload);
        Ok(crate::writer_evidence::sealed_at(
            self.header.segment().0, genesis.id().0, self.batch_position(genesis, seal, path.index).map(|position| position.0), at.0,
            genesis.well_formed_with_replication(replication), &tag,
            |tag| {
                let header = genesis.header();
                check::seal_checks(
                    path.opens(seal, tag),
                    || header.well_formed_with_replication(replication),
                    || logkeeper_contract::signed_seals::within(seal, header.base, header.last_allowed, header.id(), &header.segment_key),
                )
            },
        ))
    }
}

fn canonical_header(header: &FrameHeader) -> rtdb_value::error::Result<()> {
    let encoded = header.encode()?;
    if FrameHeader::decode(&encoded)? != *header { return Err(malformed()); }
    Ok(())
}

/// Authenticates the frame opening and its appended payload at its physical position without interpreting the header.
pub(crate) fn authenticate_frame(
    genesis: &SegmentGenesis, seal: &BatchSeal, opening: &FrameOpening, payload: &bytes::Bytes, path: &BatchOpening, at: Lsn,
    replication: Replication,
) -> Result<(), Invalid> {
    if !opening.matches_seal(genesis, seal, at, payload, path, replication).map_err(|_| Invalid::Malformed)? {
        return Err(Invalid::Seal);
    }
    Ok(())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod check;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod path;
pub use batch::{BatchRelation, VerifiedBatch};
pub use check::{CommitEvidence, TimedVersion, admit_segment, at_cut, check, open_at_cut};
pub(crate) use check::{by_writer, certifies, sealed_at};
pub use commit::{Continuation, Standing, Unsettled, attests, settle, shown};
pub use path::{BatchEnd, SealVerificationError, VerifiedSeal, admits_replay};

impl VerifiedSeal {
    /// Check the seal under its genesis with Logkeeper's chain seed and signature verifier.
    pub fn verify(genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<Self, SealVerificationError> {
        Self::verify_with(genesis, seal, logkeeper_contract::chain_base, logkeeper_contract::verify_signature)
    }

    /// Authenticate a retained packet under the checkpoint header and compare its complete batch identity at a committed cut.
    /// Callers separately authenticate the checkpoint itself.
    pub fn for_checkpoint(seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn) -> bool {
        Self::for_checkpoint_with(seal, checkpoint, at, logkeeper_contract::chain_base, logkeeper_contract::verify_signature)
    }
}

impl BatchEnd {
    /// The point before `genesis`'s first batch, which that batch's seal names as its `previous`.
    pub fn genesis(genesis: &SegmentGenesis) -> Self {
        let segment = genesis.id();
        BatchEnd {
            segment,
            last: genesis.predecessor_end(),
            chain: chain_base(segment),
        }
    }
}

/// The replication policy under which the supplied genesis is well formed.
pub(crate) fn segment_replication(genesis: &SegmentGenesis) -> Result<Replication, Invalid> {
    check::select_replication(
        genesis.well_formed_with_replication(Replication::Standard),
        || genesis.well_formed_with_replication(Replication::LocalSingleKeeper),
    ).ok_or(Invalid::Malformed)
}

/// A hosted segment bound to the supplied database and segment identifiers.
/// Only `decode_history` also authenticates the writer under the caller's cell authority.
pub struct WriterSegment(SegmentGenesis, Replication);

impl WriterSegment {
    /// Check only shape and identity. Use [`Self::decode_history`] to authenticate the writer.
    pub fn decode(database: [u8; 16], segment: [u8; 16], bytes: &[u8]) -> Result<Self, Invalid> {
        let genesis = SegmentGenesis::decode(bytes).ok_or(Invalid::Malformed)?;
        // WriterSegment opens hosted receipts. Local decisions use SealedFrame
        // and must establish the kind of decision before naming a version.
        if crate::frame_header::is_local_cell(&genesis.log_ref.cluster) { return Err(Invalid::Downgrade); }
        let replication = segment_replication(&genesis)?;
        if !crate::frame_header::commitment::segment_identity_matches(
            &genesis.id().0.to_be_bytes(), &segment, &genesis.log_ref.log.0.to_be_bytes(), &database,
        ) {
            return Err(Invalid::Identity);
        }
        Ok(Self(genesis, replication))
    }

    pub fn cell(&self) -> &str {
        self.0.log_ref.cluster.as_str()
    }
    pub fn pool(&self) -> &str {
        self.0.log_ref.owner.group.as_str()
    }
    pub fn before_first_batch(&self) -> u64 {
        self.0.predecessor_end().0
    }
    pub fn first_position(&self) -> u64 {
        self.0.base.0
    }
    pub fn genesis_chain(&self) -> [u8; 32] {
        chain_base(self.0.id())
    }
    /// Whether this is the first segment of its log. A created and an inherited log both begin with one.
    pub fn opens_log(&self) -> bool {
        crate::frame_header::commitment::is_create_segment(
            matches!(self.0.predecessor, logkeeper_contract::Predecessor::Empty { .. }),
            self.first_position(),
        )
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<VerifiedBatch, Invalid> {
        let batch = BatchSeal::decode(bytes).ok_or(Invalid::Malformed)?;
        let seal = VerifiedSeal::verify(&self.0, &batch).map_err(|_| Invalid::Seal)?;
        Ok(VerifiedBatch {
            database: self.0.log_ref.log.0.to_be_bytes(),
            seal,
        })
    }

    pub fn verify_exact(&self, position: u64, bytes: &[u8]) -> Result<VerifiedBatch, Invalid> {
        let batch = self.verify(bytes)?;
        if !crate::frame_header::commitment::holds_exact_position(position, batch.holds(position)) {
            return Err(Invalid::Seal);
        }
        Ok(batch)
    }

    pub fn starts_with(&self, batch: &VerifiedBatch) -> bool {
        crate::frame_header::commitment::segment_starts_with(
            batch.seal.segment_id().0, self.0.id().0, batch.previous_end(), self.before_first_batch(),
            &batch.seal.seal().previous, &self.genesis_chain(),
        )
    }

    pub(crate) fn genesis(&self) -> &SegmentGenesis { &self.0 }
    pub(crate) fn replication(&self) -> Replication { self.1 }
}

/// The chain point before the first batch of a named segment.
pub fn genesis_chain(segment: [u8; 16]) -> [u8; 32] {
    chain_base(SegmentId(u128::from_be_bytes(segment)))
}

impl VerifiedBatch {
    pub(crate) fn signed_seal(&self) -> &BatchSeal { self.seal.seal() }
    pub fn database(&self) -> [u8; 16] {
        self.database
    }
    pub fn segment(&self) -> [u8; 16] {
        self.seal.segment_id().0.to_be_bytes()
    }
    pub fn signed_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.seal.seal().put(&mut bytes);
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_opening_keeps_whole_tags_and_the_batch_limit() {
        assert_eq!(BatchOpening::decode(0, &[[7; 32]]), Ok(BatchOpening::alone([7; 32])));
        assert_eq!(BatchOpening::decode(0, &[&[7; 31][..]]), Err(Invalid::Malformed));
        assert!(BatchOpening::decode(0, &vec![[7; 32]; MAX_APPEND_RECORDS]).is_ok());
        assert_eq!(BatchOpening::decode(0, &vec![[7; 32]; MAX_APPEND_RECORDS + 1]), Err(Invalid::Malformed));
    }
}
