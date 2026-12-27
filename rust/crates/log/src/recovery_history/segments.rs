use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use logkeeper::{FencedExport, KeeperInspection, KeeperPort};
use logkeeper_contract::{Digest32, EvidenceVerifier, FenceCertificate, LogId, LogRef, Lsn, Predecessor, Refusal, SegmentId, SegmentRef};
use rtdb_blob::ObjectKey;
use rtdb_value::error::Result;

use super::{RecoveryHistory, ship_step::{self, CHUNK_RECORDS, Supply, may_ship}};

// Only this publication certifies that Logkeeper also checked every plain
// commitment. Keep the same object names so retirement fences every writer.
const SEGMENT_TAG: &[u8] = b"rtdb/recovery-segment/v2\0";

/// Bound both the slots and the number of simultaneous provider calls per segment.
const RETIRE_CHUNKS: u64 = 64;
const RETIRE_RECORDS: u64 = RETIRE_CHUNKS * CHUNK_RECORDS;

/// A passive shipper over verified ciphertext and the cell's recovery history bucket.
#[derive(Clone)]
pub struct SegmentShipper {
    keepers: KeeperInspection,
    history: RecoveryHistory,
}

impl SegmentShipper {
    pub fn new(port: Arc<dyn KeeperPort>, history: RecoveryHistory) -> Self {
        Self { keepers: KeeperInspection::new(port), history }
    }

    /// The installed successor supplies the fence of this predecessor.
    /// Logkeeper checks the fenced ciphertext chain and the signed commitments
    /// before RTDB encodes their original bytes into recovery objects.
    pub async fn ship_predecessor(
        &self, segment: &SegmentRef, successor: &SegmentRef, verifier: &dyn EvidenceVerifier,
    ) -> Result<()> {
        let Predecessor::Segment { id, base, end, chain, members, fence, .. } = &successor.genesis.predecessor
        else { return Err(crate::log_error(Refusal::InvalidBasis)); };
        crate::same_policy(verifier, successor.members())?;
        let replication = verifier.now().replication();
        let sound = successor.consistent() && successor.genesis.well_formed_with_replication(replication);
        let linked = ship_step::predecessor(
            segment.log_ref().same_log(successor.log_ref()), segment.id.0, id.0,
            segment.genesis.base.0, base.0, members.as_slice() == segment.members(),
        );
        if !linked { return Err(crate::log_error(Refusal::InvalidBasis)); }
        let source = self.keepers.ciphertext(segment, fence, verifier).map_err(crate::log_error)?;
        if !may_ship(sound, linked, (source.end(), source.chain()) == (*end, *chain)) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }

        let keys = SegmentKeys::new(segment.log_ref().log, *id);
        let manifest = keys.manifest()?;
        let encoded = manifest_bytes(segment, *end, chain, fence)?;
        if self.history.already_shipped(&manifest, &encoded, false).await? {
            return Ok(());
        }
        self.publish(source, (base, end), &keys, manifest, encoded).await
    }

    /// RTDB owns object extents and their durable encoding. The same partition is used by retirement, including the final
    /// short chunk. The manifest follows the last chunk.
    async fn publish(
        &self, source: FencedExport<'_>, (base, end): (&Lsn, &Lsn), keys: &SegmentKeys, manifest: ObjectKey, encoded: Bytes,
    ) -> Result<()> {
        let mut ranges = chunks(*base, *end)?;
        let mut export = source.authenticate(CHUNK_RECORDS as u32).await.map_err(crate::log_error)?;
        loop {
            let slot = ranges.next();
            let records = export.next_chunk().await.map_err(crate::log_error)?;
            let ((first, last), records) = match ship_step::supply(slot, records) {
                Supply::Chunk(range, records) => (range, records),
                Supply::Complete => break,
                Supply::Missing | Supply::Extra => return Err(crate::log_error(Refusal::Corrupted)),
            };
            let start = records.first().map(|(at, _)| at.0);
            let finish = records.last().map(|(at, _)| at.0);
            if !ship_step::exported(first.0, last.0, start, finish, records.len()) {
                return Err(crate::log_error(Refusal::Corrupted));
            }
            let mut bytes = BytesMut::new();
            for (offset, (position, record)) in records.into_iter().enumerate() {
                if !ship_step::export_slot(first.0, offset, position.0) {
                    return Err(crate::log_error(Refusal::Corrupted));
                }
                let length = ship_step::wire_length(record.bytes.len()).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
                bytes.put_u32(length);
                bytes.extend_from_slice(&record.plain_commit);
                bytes.extend_from_slice(&record.bytes);
            }
            self.history.ship(&keys.chunk(first)?, bytes.freeze()).await?;
        }
        self.history.ship(&manifest, encoded).await?;
        Ok(())
    }

    /// One window of the exact journal extent. A prefix marker is itself an irreversible empty
    /// tombstone, published only after every chunk through that boundary has acknowledged deletion.
    /// No marker is needed for the final window, whose receipt is the settled journal row.
    pub(crate) async fn retire(&self, log: &LogRef, id: SegmentId, base: Lsn, end: Lsn) -> Result<bool> {
        let span = ship_step::extent(base.0, end.0, crate::seal_pack::MAX_RECORDS)
            .ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
        let keys = SegmentKeys::new(log.log, id);
        self.history.retire(&keys.manifest()?).await?;
        if span.len() == 0 { return Ok(true); }

        // Every marker implies all its predecessors. At most ten probes even for a full segment.
        let last = (span.len() - 1) / RETIRE_RECORDS;
        let (mut window, mut high) = (0, last);
        while window < high {
            let mid = window + (high - window) / 2;
            match self.history.read(&keys.retired_prefix(base, end, mid)?).await {
                Err(rtdb_blob::error::Error::ErasedUnderView) => window = mid + 1,
                Ok(None) => high = mid,
                Ok(Some(_)) => return Err(crate::log_error(Refusal::Corrupted)),
                Err(error) => return Err(error.into()),
            }
        }
        let first = Lsn(base.0 + window * RETIRE_RECORDS);
        let work = chunks(first, end)?.take(RETIRE_CHUNKS as usize);
        futures::stream::iter(work).map(|(start, _)| {
            let key = keys.chunk(start);
            async move { self.history.retire(&key?).await }
        }).buffered(4).try_collect::<Vec<_>>().await?;
        if window == last { return Ok(true); }
        self.history.retire(&keys.retired_prefix(base, end, window)?).await?;
        Ok(false)
    }
}

/// The object that names the end of a shipped segment and carries what proves it: its genesis and its fence.
fn manifest_bytes(segment: &SegmentRef, end: Lsn, chain: &Digest32, fence: &FenceCertificate) -> Result<Bytes> {
    let genesis = segment.genesis.bytes();
    let mut encoded = Vec::from(SEGMENT_TAG);
    encoded.put_u64(end.0);
    encoded.extend_from_slice(chain);
    encoded.put_u32(ship_step::wire_length(genesis.len()).ok_or_else(|| crate::log_error(Refusal::Corrupted))?);
    encoded.extend_from_slice(&genesis);
    fence.put(&mut encoded);
    Ok(Bytes::from(encoded))
}

struct SegmentKeys(String);

impl SegmentKeys {
    fn new(log: LogId, segment: SegmentId) -> Self {
        Self(format!("log/{:032x}/segments/{:032x}", log.0, segment.0))
    }

    fn manifest(&self) -> rtdb_blob::error::Result<ObjectKey> {
        ObjectKey::new(format!("{}/manifest", self.0))
    }

    fn retired_prefix(&self, base: Lsn, end: Lsn, window: u64) -> rtdb_blob::error::Result<ObjectKey> {
        let through = base.0 + ((window + 1) * RETIRE_RECORDS - 1);
        ObjectKey::new(format!("{}/retired/{:016x}-{:016x}/{through:016x}", self.0, base.0, end.0))
    }

    fn chunk(&self, first: Lsn) -> rtdb_blob::error::Result<ObjectKey> {
        ObjectKey::new(format!("{}/chunks/{:016x}", self.0, first.0))
    }
}

fn chunks(base: Lsn, end: Lsn) -> Result<impl Iterator<Item = (Lsn, Lsn)>> {
    let mut rest = ship_step::extent(base.0, end.0, crate::seal_pack::MAX_RECORDS)
        .ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
    Ok(std::iter::from_fn(move || ship_step::take_chunk(&mut rest).map(|(first, last)| (Lsn(first), Lsn(last)))))
}

#[cfg(test)]
mod tests;
