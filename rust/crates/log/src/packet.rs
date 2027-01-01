//! One committed packet, kept whole with the proof of its commit.
//!
//! The proof is opaque and covers the complete payloads in order. So whoever claims a frame keeps every frame that was
//! appended with it, and asks the log about all of them.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};

use crate::{AppendBatch, CommitProof, Frame, LogCursor, RtdbLog, StorageRefusal, VerifiedAppend, adapter_step};

const FORMAT: &[u8] = b"rtdb/packet/v1\0";

/// Holding one verifies nothing until [`Self::verify`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedPacket {
    database: DatabaseId,
    first: Lsn,
    last: Lsn,
    frames: Vec<Frame>,
    proof: CommitProof,
}

impl CommittedPacket {
    pub fn new(first: Lsn, frames: Vec<Frame>, proof: CommitProof) -> Result<Self, StorageRefusal> {
        let database = frames.first().ok_or(StorageRefusal::Invalid)?.cut.database;
        let count = u64::try_from(frames.len()).map_err(|_| StorageRefusal::Invalid)?;
        let one_database = frames.iter().all(|frame| frame.cut.database == database);
        let last = adapter_step::packet_last(first.0, count, one_database).ok_or(StorageRefusal::Invalid)?;
        Ok(Self { database, first, last: Lsn(last), frames, proof })
    }

    /// The packet that `append` acknowledged. The frames are the ones that were sent.
    pub fn acknowledged(append: &VerifiedAppend, frames: Vec<Frame>) -> Result<Self, StorageRefusal> {
        let packet = Self::new(append.at(), frames, append.proof().clone())?;
        let cursor = append.cursor();
        if !adapter_step::packet_cursor(packet.last.0, cursor.through().0, packet.database == cursor.database()) {
            return Err(StorageRefusal::Invalid);
        }
        Ok(packet)
    }

    pub fn database(&self) -> DatabaseId { self.database }
    pub fn first(&self) -> Lsn { self.first }
    pub fn last(&self) -> Lsn { self.last }
    pub fn frames(&self) -> &[Frame] { &self.frames }
    pub fn proof(&self) -> &CommitProof { &self.proof }

    pub fn frame(&self, at: Lsn) -> Option<&Frame> {
        let offset = adapter_step::packet_offset(self.first.0, self.last.0, at.0)?;
        self.frames.get(usize::try_from(offset).ok()?)
    }

    /// The canonical appended payload at `at` and its opening against the packet's batch seal.
    pub fn frame_opening(&self, at: Lsn) -> Option<(Bytes, rtdb_frame_evidence::writer_evidence::BatchOpening)> {
        let offset = adapter_step::packet_offset(self.first.0, self.last.0, at.0)?;
        let batch = AppendBatch::new(self.first, &self.frames).ok()?;
        let (payload, index) = adapter_step::opening_payload(&batch.payloads, offset)?;
        let tags = batch.payloads.iter().map(|bytes| rtdb_frame_evidence::stored_frame::opaque_tag(bytes)).collect();
        Some((payload.clone(), rtdb_frame_evidence::writer_evidence::BatchOpening { index, tags }))
    }

    /// The sealed frame at `at` under the batch seal carried by this packet's commit proof.
    pub fn certificate_frame(&self, at: Lsn) -> Result<rtdb_frame_evidence::certificate::SealedFrame, StorageRefusal> {
        let (genesis, seal) = self.proof.sealed_batch().ok_or(StorageRefusal::IntegrityFault)?;
        crate::refusal_step::certificate_result(self.frame_opening(at).map(|(payload, path)| {
            rtdb_frame_evidence::certificate::SealedFrame::from_payload(genesis, seal, payload, path)
        }))
    }

    /// Asks the log whether exactly these frames were committed at these positions.
    pub fn verify(&self, log: &dyn RtdbLog) -> Result<LogCursor, StorageRefusal> {
        let batch = AppendBatch::new(self.first, &self.frames)?;
        let cursor = log.verify_payloads(&batch, &self.proof)?;
        if !adapter_step::packet_cursor(self.last.0, cursor.through().0, self.database == cursor.database()) {
            return Err(StorageRefusal::IntegrityFault);
        }
        Ok(cursor)
    }

    pub fn encode(&self) -> Result<Bytes, StorageRefusal> {
        let batch = AppendBatch::new(self.first, &self.frames)?;
        let count = adapter_step::packet_size(batch.payloads.len()).ok_or(StorageRefusal::Invalid)?;
        let mut bytes = BytesMut::new();
        bytes.put_slice(FORMAT);
        bytes.put_slice(&batch.database.0);
        bytes.put_u64(self.first.0);
        bytes.put_u32(count);
        for payload in &batch.payloads {
            bytes.put_u32(adapter_step::packet_size(payload.len()).ok_or(StorageRefusal::Invalid)?);
            bytes.put_slice(payload);
        }
        bytes.put_u32(self.proof.kind as u32);
        bytes.put_slice(&self.proof.bytes);
        Ok(bytes.freeze())
    }

    /// The frames share the memory of `bytes`.
    pub fn decode(mut bytes: Bytes) -> Result<Self, StorageRefusal> {
        const FIXED: usize = FORMAT.len() + 16 + 8 + 4;
        if !adapter_step::frame_held(bytes.len(), FIXED, bytes.starts_with(FORMAT)) {
            return Err(StorageRefusal::IntegrityFault);
        }
        bytes.advance(FORMAT.len());
        let mut database = [0; 16];
        bytes.copy_to_slice(&mut database);
        let (database, first, count) = (DatabaseId(database), bytes.get_u64(), bytes.get_u32());
        let mut frames = Vec::new();
        for index in 0..u64::from(count) {
            frames.push(read_frame(&mut bytes, database, first, index)?);
        }
        let proof = read_proof(bytes)?;
        Self::new(Lsn(first), frames, proof).map_err(StorageRefusal::damaged)
    }
}

fn read_frame(bytes: &mut Bytes, database: DatabaseId, first: u64, index: u64) -> Result<Frame, StorageRefusal> {
    let size = bytes.try_get_u32().map_err(StorageRefusal::damaged)?;
    let (at, length) = adapter_step::payload_extent(first, index, size, bytes.len())
        .ok_or(StorageRefusal::IntegrityFault)?;
    Frame::decode(database, Lsn(at), bytes.split_to(length))
}

fn read_proof(mut bytes: Bytes) -> Result<CommitProof, StorageRefusal> {
    let kind = bytes.try_get_u32().map_err(StorageRefusal::damaged)?;
    CommitProof::from_wire(kind, bytes).ok_or(StorageRefusal::IntegrityFault)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProofKind;
    use rtdb_storage_encoding::coord::{Cut, WriterEpoch};

    fn frame(version: u64) -> Frame {
        Frame { cut: Cut::new([2; 16], version), epoch: WriterEpoch(3), body: Bytes::from_static(b"body") }
    }

    fn packet() -> CommittedPacket {
        let proof = CommitProof { kind: ProofKind::Append, bytes: Bytes::from_static(b"proof") };
        CommittedPacket::new(Lsn(7), vec![frame(4), frame(5)], proof).unwrap()
    }

    #[test]
    fn a_packet_names_its_own_positions_and_reads_back() {
        let packet = packet();
        assert_eq!((packet.first(), packet.last()), (Lsn(7), Lsn(8)));
        assert_eq!(packet.frame(Lsn(8)), Some(&frame(5)));
        assert_eq!((packet.frame(Lsn(6)), packet.frame(Lsn(9))), (None, None));
        assert_eq!(CommittedPacket::decode(packet.encode().unwrap()), Ok(packet));
    }

    #[test]
    fn opening_pairs_the_requested_payload_with_its_slot_and_all_tags() {
        let packet = packet();
        let batch = AppendBatch::new(packet.first(), packet.frames()).unwrap();
        let (payload, path) = packet.frame_opening(Lsn(8)).unwrap();
        assert_eq!(payload, batch.payloads[1]);
        assert_eq!(path.index, 1);
        let tags: Vec<_> = batch.payloads.iter().map(|bytes| rtdb_frame_evidence::stored_frame::opaque_tag(bytes)).collect();
        assert_eq!(path.tags, tags);
        assert!(adapter_step::opening_payload(&batch.payloads, u64::MAX).is_none());
        assert!(packet.frame_opening(Lsn(6)).is_none());
        assert!(packet.frame_opening(Lsn(9)).is_none());
    }

    #[test]
    fn certificate_distinguishes_missing_openings_from_damaged_evidence() {
        use crate::refusal_step::certificate_result;
        assert_eq!(certificate_result::<u8, ()>(None), Err(StorageRefusal::Invalid));
        assert_eq!(certificate_result::<u8, ()>(Some(Err(()))), Err(StorageRefusal::IntegrityFault));
        assert_eq!(certificate_result::<u8, ()>(Some(Ok(7))), Ok(7));
        assert!(matches!(packet().certificate_frame(Lsn(9)), Err(StorageRefusal::IntegrityFault)));
    }

    #[test]
    fn a_damaged_packet_or_one_without_its_proof_is_refused() {
        let bytes = packet().encode().unwrap();
        for end in 0..=bytes.len() - b"proof".len() {
            assert_eq!(CommittedPacket::decode(bytes.slice(..end)), Err(StorageRefusal::IntegrityFault), "{end}");
        }
        let mut moved = bytes.to_vec();
        moved[FORMAT.len() + 16 + 7] ^= 1;
        assert_eq!(CommittedPacket::decode(moved.into()), Err(StorageRefusal::IntegrityFault));
    }

    #[test]
    fn a_packet_is_never_empty_never_of_two_databases_and_never_past_the_last_position() {
        let proof = packet().proof;
        let other = Frame { cut: Cut::new([3; 16], 5), ..frame(5) };
        for (first, frames) in [(Lsn(7), vec![]), (Lsn(7), vec![frame(4), other]), (Lsn(u64::MAX), vec![frame(4), frame(5)]), (Lsn(0), vec![frame(4)])] {
            assert_eq!(CommittedPacket::new(first, frames, proof.clone()), Err(StorageRefusal::Invalid));
        }
    }
}
