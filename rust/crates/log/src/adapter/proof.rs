//! Version one carries an exact opening under a writer seal that commits through the selected frame.
//! The decoder never treats a signature alone as evidence of commitment.

use bytes::Bytes;
use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, EvidenceVerifier, PlainCommitmentPath, Replication};
use logkeeper_proto::SegmentRef;
use rtdb_frame_evidence::{
    certificate::{MAX_GENESIS_BYTES, SealedFrame}, commit_proof, frame_header::FrameOpening,
};
use rtdb_storage_encoding::{byte_reader::Reader, coord::Cut};

use super::{CommitStreamItem, LogCursor, StorageRefusal};
use crate::{sealed_frame::FrameProof, writer_seal::WriterSeal};

const MAGIC: &[u8] = b"rtdb/commit-proof/v1\0";

/// Opaque evidence suitable for caching or transport.
/// Bytes supplied by a peer are untrusted until [`super::RtdbLog::verify`] opens them.
#[derive(Clone, PartialEq, Eq)]
pub struct CommitProof(Bytes);

impl CommitProof {
    pub fn from_bytes(bytes: Bytes) -> Self { Self(bytes) }

    pub fn bytes(&self) -> &Bytes { &self.0 }

    pub(super) fn encode(
        segment: &SegmentRef, seal: BatchSeal, opening: FrameOpening, path: PlainCommitmentPath, policy: Replication,
    ) -> Result<Self, StorageRefusal> {
        let witness = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
        let signed = witness.bytes().ok_or(StorageRefusal::InvalidFrame)?;
        let size = u32::try_from(signed.len()).map_err(|_| StorageRefusal::InvalidFrame)?;
        let frame = FrameProof::new(opening, path, policy).encode().map_err(StorageRefusal::Storage)?;
        Ok(Self([MAGIC, &size.to_be_bytes(), &signed, &frame].concat().into()))
    }

    fn decode(&self, policy: Replication) -> Option<SealedFrame> {
        let mut reader = Reader::new(self.0.strip_prefix(MAGIC)?);
        let size = reader.u32_be().ok()? as usize;
        if size > MAX_GENESIS_BYTES + BATCH_SEAL_BYTES { return None; }
        let witness = WriterSeal::decode(reader.take(size).ok()?)?;
        let frame = FrameProof::decode(reader.left(), policy).ok()?;
        Some(SealedFrame {
            genesis: witness.genesis, seal: witness.seal?, opening: frame.opening, path: frame.path,
        })
    }

    pub(super) fn open(
        self, segment: &SegmentRef, cursor: LogCursor, verifier: &dyn EvidenceVerifier,
    ) -> Result<CommitStreamItem, StorageRefusal> {
        let frame = self.decode(verifier.now().replication()).ok_or(StorageRefusal::InvalidFrame)?;
        if frame.genesis != segment.genesis { return Err(StorageRefusal::WrongStream); }
        frame.verify_writer(verifier).map_err(|_| StorageRefusal::InvalidFrame)?;
        let opened = frame.open().map_err(|_| StorageRefusal::InvalidFrame)?;
        if opened.at != cursor.next.0 || opened.database != cursor.database.0 {
            return Err(StorageRefusal::WrongStream);
        }
        let evidence = frame.committed(&commit_proof::CommitProof::default(), verifier)
            .map_err(|_| StorageRefusal::InvalidFrame)?;
        if !evidence.is_committed() { return Err(StorageRefusal::Unproven); }
        Ok(CommitStreamItem {
            cut: Cut::new(opened.database, opened.version),
            digest: opened.header.digest(),
            next: LogCursor { next: cursor.next.next().ok_or(StorageRefusal::InvalidFrame)?, ..cursor },
            proof: self,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_foreign_versions_and_truncated_or_oversized_witnesses() {
        for bytes in [
            b"rtdb/commit-proof/v2\0".to_vec(),
            MAGIC.to_vec(),
            [MAGIC, &u32::MAX.to_be_bytes()].concat(),
            [MAGIC, &4u32.to_be_bytes(), &[1, 2, 3]].concat(),
        ] {
            assert!(CommitProof::from_bytes(bytes.into()).decode(Replication::Standard).is_none());
        }
    }
}
