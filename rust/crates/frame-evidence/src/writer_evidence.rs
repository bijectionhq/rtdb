//! Shared checks of a writer's segment, signed batches, and frame openings.

use logkeeper_contract::{BatchSeal, Checkpoint, Digest32, Lsn, MAX_APPEND_RECORDS, Replication, SegmentId, chain_base};
use logkeeper_proto::SegmentGenesis;

use crate::{certificate::{Invalid, OpenedFrame}, frame_facts::VerifiedOpening, frame_header::{FrameOpening, open_receipt}};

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
    /// Authenticate a historical segment in the caller's cell and database.
    /// The writer binding names the issuing pool. A later move changes where
    /// to ask for a frame, but cannot change that signed binding. The caller
    /// still checks the requested cut and any independently held birth or feed.
    pub fn decode_history(
        cell: &str, database: [u8; 16], segment: [u8; 16], bytes: &[u8], trust: &dyn crate::certificate::EvidenceVerifier,
    ) -> Result<Self, Invalid> {
        let writer = Self::decode(database, segment, bytes)?;
        let named = &writer.0.log_ref;
        admit_segment(
            cell.as_bytes(), &database, named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(),
            Invalid::Identity, || crate::certificate::verify_writer(&writer.0, trust),
        )?;
        Ok(writer)
    }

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
            matches!(self.0.predecessor, logkeeper_proto::Predecessor::Empty { .. }),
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

    /// Opens a receipt from a verified writer batch. Unlike a single-log
    /// read certificate, the receipt can name the segment's birth.
    ///
    /// The segment brings its own key: [`Self::verify_writer`] says whether the cell certified it.
    pub fn open_frame(
        &self, batch: &VerifiedBatch, payload: &[u8],
        index: u64, tags: &[[u8; 32]],
    ) -> Result<OpenedFrame, Invalid> {
        let seal = batch.seal.seal();
        let payload_bytes = bytes::Bytes::copy_from_slice(payload);
        let verified = open_receipt(
            self.0.id().0, batch.seal.segment_id().0, payload, index, tags, Invalid::Seal, Invalid::Malformed,
            |bytes, index| {
                let parsed = crate::stored_frame::AppendedPayload::decode(&bytes::Bytes::copy_from_slice(bytes)).ok()?;
                if !parsed.stored.opening.header.matches_cell(false) { return None; }
                let canonical = parsed.encode().ok()?.to_vec();
                let at = parsed.stored.opening.batch_position(&self.0, seal, index).map(|p| p.0);
                Some((parsed.stored.opening, canonical, at))
            },
            |opening, at, index, tags| {
                let path = BatchOpening { index, tags: tags.to_vec() };
                VerifiedOpening::verify(Lsn(at), opening, &payload_bytes, &self.0, seal, &path, self.1)
            },
        )?;
        OpenedFrame::from_authenticated(verified.at(), verified.into_opening().header, batch.database())
    }
}

/// The chain point before the first batch of a named segment.
pub fn genesis_chain(segment: [u8; 16]) -> [u8; 32] {
    chain_base(SegmentId(u128::from_be_bytes(segment)))
}

impl VerifiedBatch {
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
