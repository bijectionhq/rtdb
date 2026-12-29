//! A record is one opaque RTDB frame. A control frame may repeat the previous version.
//! The record position belongs to the stream and never comes from the version.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_frame_evidence::stored_frame::FRAME_FORMAT;
pub use rtdb_frame_evidence::stored_frame::FRAME_HEADER_BYTES;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, WriterEpoch};

use crate::{StorageRefusal, adapter_step};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub cut: Cut,
    pub epoch: WriterEpoch,
    pub body: Bytes,
}

impl Frame {
    fn encode(&self, at: Lsn) -> Bytes {
        let mut bytes = BytesMut::with_capacity(FRAME_HEADER_BYTES + self.body.len());
        bytes.put_slice(FRAME_FORMAT);
        bytes.put_slice(&self.cut.database_id());
        bytes.put_u64(at.0);
        bytes.put_u64(self.cut.version().0);
        bytes.put_u64(self.epoch.0);
        bytes.put_slice(&self.body);
        bytes.freeze()
    }

    pub(crate) fn decode(database: DatabaseId, at: Lsn, mut bytes: Bytes) -> Result<Self, StorageRefusal> {
        if !adapter_step::frame_held(bytes.len(), FRAME_HEADER_BYTES, bytes.starts_with(FRAME_FORMAT)) {
            return Err(StorageRefusal::IntegrityFault);
        }
        bytes.advance(FRAME_FORMAT.len());
        let mut id = [0; 16];
        bytes.copy_to_slice(&mut id);
        if !adapter_step::frame_stands(id == database.0, bytes.get_u64(), at.0) {
            return Err(StorageRefusal::IntegrityFault);
        }
        let cut = Cut::new(id, bytes.get_u64());
        Ok(Self { cut, epoch: WriterEpoch(bytes.get_u64()), body: bytes })
    }
}

/// A packet binds every position before submission. Verification uses the same canonical bytes.
#[derive(Clone, Debug)]
pub struct AppendBatch {
    pub(crate) database: DatabaseId,
    pub(crate) at: Lsn,
    epoch: WriterEpoch,
    pub(crate) payloads: Vec<Bytes>,
}

impl AppendBatch {
    pub fn new(at: Lsn, frames: &[Frame]) -> Result<Self, StorageRefusal> {
        let first = frames.first().ok_or(StorageRefusal::Invalid)?;
        let database = first.cut.database;
        let mut payloads = Vec::with_capacity(frames.len());
        for (index, frame) in frames.iter().enumerate() {
            if !adapter_step::joins_batch(frame.cut.database == database, frame.epoch == first.epoch) {
                return Err(StorageRefusal::Invalid);
            }
            let offset = u64::try_from(index).map_err(|_| StorageRefusal::Invalid)?;
            let position = adapter_step::batch_position(at.0, offset).ok_or(StorageRefusal::Invalid)?;
            payloads.push(frame.encode(Lsn(position)));
        }
        Ok(Self { database, at, epoch: first.epoch, payloads })
    }

    pub fn epoch(&self) -> WriterEpoch { self.epoch }
    pub fn at(&self) -> Lsn { self.at }
    pub fn database(&self) -> DatabaseId { self.database }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame() -> Frame {
        Frame { cut: Cut::new([2; 16], 9), epoch: WriterEpoch(3), body: Bytes::from_static(b"control") }
    }

    #[test]
    fn controls_at_one_version_have_distinct_positions() {
        let batch = AppendBatch::new(Lsn(17), &[frame(), frame()]).unwrap();
        let body = batch.payloads[1].clone();
        assert_ne!(body, batch.payloads[0]);
        assert_eq!(Frame::decode(batch.database, Lsn(18), body.clone()), Ok(frame()));
        assert!(Frame::decode(batch.database, Lsn(17), body.clone()).is_err());
        assert!(Frame::decode(DatabaseId([4; 16]), Lsn(18), body.clone()).is_err());
        for end in 0..FRAME_HEADER_BYTES {
            assert!(Frame::decode(batch.database, Lsn(18), body.slice(..end)).is_err());
        }
    }

    #[test]
    fn packet_cannot_overflow_or_cross_database_or_epoch() {
        let mut other = frame();
        other.cut = Cut::new([3; 16], 9);
        assert!(AppendBatch::new(Lsn(1), &[frame(), other]).is_err());
        assert!(AppendBatch::new(Lsn(1), &[frame(), Frame { epoch: WriterEpoch(8), ..frame() }]).is_err());
        assert!(AppendBatch::new(Lsn(u64::MAX), &[frame(), frame()]).is_err());
        assert!(AppendBatch::new(Lsn(0), &[frame()]).is_err());
        assert!(AppendBatch::new(Lsn(1), &[]).is_err());
    }
}
